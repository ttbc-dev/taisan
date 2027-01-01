//! Contract fixtures for the remote executor endpoint (#377):
//! lifecycle, replay, stop, reconnect, restart, and refusal cases
//! proven against a scripted process table — no live remote host,
//! matching the task's fixture rule. The only real channel the suite
//! exercises is a local `UnixStream` pair between the coordinator-side
//! adapter and the endpoint's session loop.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::json;
use workloop_core::domain::{
    ExecutionId, InvocationId, InvocationRole, ProcessIdentity, sha256_hex,
};
use workloop_core::executor::{
    CollectionEntry, EXECUTOR_PROTOCOL_V1, EnvelopeError, ExecutorChunkV1, ExecutorCommandV1,
    ExecutorIdentity, ExecutorReceiptV1, ExecutorTransferV1, OperationKind, TransferItemV1,
    collection_digest, endpoint_identity_digest, executor_canonical_json, item_content_digest,
    launch_config_digest,
};
use workloop_core::identity::AdapterId;
use workloop_core::ports::ProbeOutcome;
use workloop_core::provenance::{SelfEffectAuthority, checkpoint_effect_digest};
use workloop_core::worker_v2::{
    GoalRef, RequestBase, RequestBudget, RequiredCapabilities, SpecRef, TaskBody,
    WORKER_REQUEST_V2_FORMAT, WireRepository, WorkerRequestV2, WorkspaceGrant,
};
use workloop_exec::adapter::WorkerDeclaration;
use workloop_exec::scripted::{ScriptedProcessControl, SpawnPlan};
use workloop_exec::self_effect;
use workloop_executor::adapter::RemoteExecutor;
use workloop_executor::auth::CredentialDelivery;
use workloop_executor::config::{CoordinatorEndpoint, EndpointConfig};
use workloop_executor::service::ExecutorService;
use workloop_executor::state::{EndpointState, OpRecord, ProcessRecord, StopProof};

const INSTALLATION: &str = "inst-fixture";
const ENDPOINT: &str = "ep-fixture";
const ENDPOINT_CRED: &[u8] = b"endpoint-credential-fixture";
const COORDINATOR_CRED: &[u8] = b"coordinator-credential-fixture";
const PROFILE: &str = workloop_core::worker::FIXTURE_ISOLATION_PROFILE_ID;

/// The declaration the scripted `describe` probe answers — the same
/// shape the fixture worker emits over `--wire v2`.
const DECLARATION: &str = r#"{
    "format_version": "taisan.worker.declaration/1",
    "adapter": "workloop-fixture-worker",
    "adapter_version": "1.0.0",
    "runtime": {"product": "fixture-runtime", "version": "fixture-1.0.0"},
    "protocol_versions": ["taisan.worker.request/2", "taisan.worker.report/2"],
    "roles": ["coding", "fix", "invariant_check", "review"],
    "capabilities": ["workspace_write", "workspace_read_only", "artifact_json", "process_control"],
    "resume": "unsupported",
    "checkpoints": "workspace_commits",
    "runtime_artifact_store": null,
    "local_retries": "runtime_internal"
}"#;

fn declaration_surface() -> WorkerDeclaration {
    WorkerDeclaration {
        adapter: AdapterId::new("workloop-fixture-worker").expect("adapter id"),
        adapter_version: "1.0.0".into(),
        runtime_product: "fixture-runtime".into(),
        runtime_version: "fixture-1.0.0".into(),
        protocol_versions: vec![
            "taisan.worker.request/2".into(),
            "taisan.worker.report/2".into(),
        ],
        roles: vec![
            "coding".into(),
            "fix".into(),
            "invariant_check".into(),
            "review".into(),
        ],
        capabilities: vec![
            "workspace_write".into(),
            "workspace_read_only".into(),
            "artifact_json".into(),
            "process_control".into(),
        ],
        declared_surface: json!({
            "resume": "unsupported",
            "checkpoints": "workspace_commits",
            "runtime_artifact_store": null,
            "local_retries": "runtime_internal",
        }),
    }
}

static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

fn test_dir(name: &str) -> PathBuf {
    let n = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "taisan-executor-test-{name}-{}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("test dir");
    dir
}

fn write_credentials(dir: &Path) {
    std::fs::write(dir.join("endpoint.cred"), ENDPOINT_CRED).expect("endpoint cred");
    std::fs::write(dir.join("coordinator.cred"), COORDINATOR_CRED).expect("coordinator cred");
}

fn endpoint_config(dir: &Path) -> EndpointConfig {
    EndpointConfig {
        installation_id: INSTALLATION.into(),
        endpoint_id: ENDPOINT.into(),
        state_root: dir.join("state"),
        socket_path: dir.join("executor.sock"),
        endpoint_credential_file: dir.join("endpoint.cred"),
        coordinator_credential_file: dir.join("coordinator.cred"),
        worker_argv: vec!["fixture-worker".into()],
        isolation_profile_id: PROFILE.into(),
        supported_protocols: vec![EXECUTOR_PROTOCOL_V1.into()],
        max_clock_offset_ms: 0,
        max_one_way_delay_ms: 0,
        max_state_bytes: 256 * 1024 * 1024,
        max_concurrent_invocations: 1,
        verification: None,
        worker_model_api_hosts: Vec::new(),
    }
}

fn coordinator_binding() -> CoordinatorEndpoint {
    CoordinatorEndpoint {
        installation_id: INSTALLATION.into(),
        endpoint_id: ENDPOINT.into(),
        expected_identity_digest: endpoint_identity_digest(ENDPOINT_CRED),
        endpoint_credential: ENDPOINT_CRED.to_vec(),
        coordinator_credential: COORDINATOR_CRED.to_vec(),
        allowed_protocols: vec![EXECUTOR_PROTOCOL_V1.into()],
    }
}

struct Fixture {
    service: ExecutorService,
    port: ScriptedProcessControl,
    _dir: PathBuf,
    state: EndpointState,
}

fn fixture(name: &str) -> Fixture {
    let dir = test_dir(name);
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = ScriptedProcessControl::new();
    port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let service =
        ExecutorService::boot_with_port(config, Arc::new(port.clone())).expect("service boots");
    let state = EndpointState::open(dir.join("state")).expect("state");
    Fixture {
        service,
        port,
        _dir: dir,
        state,
    }
}

/// A fixture endpoint carrying a worker model-API egress allowlist —
/// the §7 governance surface (`worker_model_egress` capability +
/// the prepare-time subset gate).
fn egress_fixture(name: &str, hosts: &[&str]) -> Fixture {
    let dir = test_dir(name);
    write_credentials(&dir);
    let mut config = endpoint_config(&dir);
    config.worker_model_api_hosts = hosts.iter().map(|s| s.to_string()).collect();
    let port = ScriptedProcessControl::new();
    port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let service =
        ExecutorService::boot_with_port(config, Arc::new(port.clone())).expect("service boots");
    let state = EndpointState::open(dir.join("state")).expect("state");
    Fixture {
        service,
        port,
        _dir: dir,
        state,
    }
}

fn launch_config(deadline_unix_seconds: i64) -> serde_json::Value {
    json!({
        "profile_id": PROFILE,
        "work_id": "w-fixture",
        "workspace_grant": "writable",
        "workspace_git": false,
        "worker_binding": {
            "adapter": "workloop-fixture-worker",
            "adapter_version": "1.0.0",
            "runtime_version": "fixture-1.0.0",
            "capability_digest": declaration_surface().capability_digest(),
        },
        "required_capabilities": [],
        "limits": {
            "max_input_bytes": 1048576,
            "max_output_bytes": 1048576,
            "max_item_count": 32,
            "operation_timeout_ms": 60000
        },
        "deadline_unix_seconds": deadline_unix_seconds,
        "stop_grace_ms": 250,
        "runtime_auth_mount": false
    })
}

fn launch_config_digest_of(config: &serde_json::Value) -> String {
    launch_config_digest(&executor_canonical_json(config).expect("canonical"))
}

fn now_seconds() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

const REQUEST_ID: &str = "e-7:inv:2";
const INVOCATION_ID: &str = "inv-41";

fn request_body() -> Vec<u8> {
    br#"{"format_version":"taisan.worker.request/2","work":"fixture"}"#.to_vec()
}

fn request_digest() -> String {
    sha256_hex("taisan.test.request", &request_body())
}

fn identity(service: &ExecutorService) -> ExecutorIdentity {
    ExecutorIdentity {
        installation_id: INSTALLATION.into(),
        endpoint_id: ENDPOINT.into(),
        endpoint_identity_digest: endpoint_identity_digest(ENDPOINT_CRED),
        bound_incarnation_id: service.incarnation().to_string(),
        request_id: REQUEST_ID.into(),
        invocation_id: INVOCATION_ID.into(),
        request_digest: request_digest(),
    }
}

fn prepare_payload(launch_config: &serde_json::Value) -> serde_json::Value {
    let body = request_body();
    json!({
        "launch_config": launch_config,
        "launch_config_digest": launch_config_digest_of(launch_config),
        "items": [
            {
                "item_id": "request",
                "dest": "request",
                "path": "",
                "digest": item_content_digest(&body),
                "bytes": body.len(),
                "data_b64": workloop_executor::auth::base64_nopad_encode(&body),
            },
            {
                "item_id": "input-1",
                "dest": "input",
                "path": "inputs/seed.txt",
                "digest": item_content_digest(b"seed"),
                "bytes": 4,
                "data_b64": workloop_executor::auth::base64_nopad_encode(b"seed"),
            }
        ]
    })
}

/// Issue a command in-process (no session) and parse the receipt.
fn issue(
    service: &ExecutorService,
    op_id: &str,
    kind: OperationKind,
    payload: serde_json::Value,
) -> Result<ExecutorReceiptV1, EnvelopeError> {
    let command =
        ExecutorCommandV1::new(identity(service), op_id, kind, payload).expect("command seals");
    issue_command(service, &command)
}

fn issue_command(
    service: &ExecutorService,
    command: &ExecutorCommandV1,
) -> Result<ExecutorReceiptV1, EnvelopeError> {
    let bytes = service.handle(command)?;
    ExecutorReceiptV1::parse(&bytes)
}

fn issue_raw(
    service: &ExecutorService,
    command: &ExecutorCommandV1,
) -> Result<Vec<u8>, EnvelopeError> {
    service.handle(command)
}

fn prepare(service: &ExecutorService, op: &str, deadline: i64) -> ExecutorReceiptV1 {
    let config = launch_config(deadline);
    issue(
        service,
        op,
        OperationKind::Prepare,
        prepare_payload(&config),
    )
    .expect("prepare receipt parses")
}

fn start(service: &ExecutorService, op: &str, deadline: i64) -> ExecutorReceiptV1 {
    let config = launch_config(deadline);
    issue(
        service,
        op,
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &request_digest()[..16]),
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("start receipt parses")
}

// ---------------------------------------------------------------------
// Lifecycle
// ---------------------------------------------------------------------

/// The wire item digest is pinned to the contract §6 tag: fixtures that
/// build digests through the same function on both sides stay green even
/// if the tag drifts, so the `\0`-terminated convention is pinned here.
#[test]
fn wire_item_digest_matches_the_contract_tag() {
    assert_eq!(
        item_content_digest(b"seed"),
        "91ae14cf9e9a6874edd62e56b6717907035547ce1e62781ff47d077e73c48775"
    );
}

#[test]
fn full_lifecycle_over_one_session() {
    let fx = fixture("lifecycle");
    let request_dir = fx.state.request_path(REQUEST_ID);
    // One deadline shared by prepare and start: the launch_config_digest
    // must name byte-identical content on both commands.
    let deadline = now_seconds() + 3600;

    let receipt = prepare(&fx.service, "op-prepare", deadline);
    assert_eq!(receipt.result["status"], "prepared");
    let prepared_id = receipt.result["prepared_id"].as_str().unwrap().to_string();

    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start(&fx.service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "started");
    let evidence = receipt.result["process"]["evidence_ref"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(prepared_id.starts_with("prep-"));

    // A second start names the recorded state, never a second tree.
    let receipt = start(&fx.service, "op-start-again", deadline);
    assert_eq!(receipt.result["status"], "started");
    assert_eq!(receipt.result["process"]["evidence_ref"], evidence);
    assert_eq!(fx.port.spawn_calls(), 1);

    let receipt = issue(
        &fx.service,
        "op-observe-1",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");
    assert_eq!(receipt.result["status"], "running");

    // The Worker writes its report and exits.
    std::fs::create_dir_all(request_dir.join("out")).expect("out dir");
    std::fs::write(
        request_dir.join("out/report.json"),
        br#"{"format_version":"taisan.worker.report/2","status":"completed"}"#,
    )
    .expect("report");
    std::fs::write(request_dir.join("out/runtime.log"), b"log line\n").expect("log");
    fx.port.exit_all(0);

    let receipt = issue(
        &fx.service,
        "op-observe-2",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");
    assert_eq!(receipt.result["status"], "stopped");
    assert!(receipt.result["proof"]["proof_digest"].is_string());
    let proof_receipt_digest = receipt.receipt_digest.clone();

    // collect names the stop-proof receipt that authorizes it.
    let receipt = issue(
        &fx.service,
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": proof_receipt_digest}),
    )
    .expect("collect");
    assert_eq!(receipt.result["status"], "collected");
    let collection_id = receipt.result["collection_id"]
        .as_str()
        .unwrap()
        .to_string();
    let declared_collection_digest = receipt.result["collection_digest"]
        .as_str()
        .unwrap()
        .to_string();
    let item_ids: Vec<&str> = receipt.result["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["item_id"].as_str().unwrap())
        .collect();
    assert!(item_ids.contains(&"report.json"));
    assert!(item_ids.contains(&"runtime.log"));

    // The collection digests re-derive from the wire items exactly as
    // the coordinator's materialize step re-verifies them — a divergent
    // tag convention must fail here, not at a real endpoint.
    let mut entries: Vec<CollectionEntry> = Vec::new();
    for item in receipt.result["items"].as_array().unwrap() {
        let body = workloop_executor::auth::base64_nopad_decode(item["data_b64"].as_str().unwrap())
            .expect("item body decodes");
        let digest = item_content_digest(&body);
        assert_eq!(item["bytes"].as_u64().unwrap(), body.len() as u64);
        assert_eq!(item["content_digest"].as_str().unwrap(), digest);
        entries.push(CollectionEntry {
            item_id: item["item_id"].as_str().unwrap().to_string(),
            bytes: body.len() as u64,
            content_digest: digest,
            source: item["source"].as_str().unwrap_or("worker").to_string(),
        });
    }
    entries.sort_by(|a, b| a.item_id.cmp(&b.item_id));
    assert_eq!(
        collection_digest(&entries).expect("collection digest"),
        declared_collection_digest
    );

    let receipt = issue(
        &fx.service,
        "op-ack",
        OperationKind::Acknowledge,
        json!({"collection_id": collection_id, "collection_digest": declared_collection_digest}),
    )
    .expect("acknowledge");
    assert_eq!(receipt.result["status"], "acknowledged");
    // The tombstone released the bodies; metadata stays.
    assert!(!request_dir.join("out").exists());
    assert!(request_dir.join("binding.json").exists());
    assert!(request_dir.join("ack.json").exists());
}

// ---------------------------------------------------------------------
// #888: durable invocation lifecycle evidence
// ---------------------------------------------------------------------

fn lifecycle_prepare(
    fx: &Fixture,
    body: &[u8],
    op: &str,
    config: &serde_json::Value,
) -> ExecutorReceiptV1 {
    issue_v2(
        &fx.service,
        body,
        op,
        OperationKind::Prepare,
        json!({
            "launch_config": config,
            "launch_config_digest": launch_config_digest_of(config),
            "items": [{
                "item_id": "request",
                "dest": "request",
                "path": "",
                "digest": item_content_digest(body),
                "bytes": body.len(),
                "data_b64": workloop_executor::auth::base64_nopad_encode(body),
            }]
        }),
    )
    .expect("prepare receipt")
}

fn lifecycle_start(
    fx: &Fixture,
    body: &[u8],
    op: &str,
    config: &serde_json::Value,
    prepared: &ExecutorReceiptV1,
) -> ExecutorReceiptV1 {
    issue_v2(
        &fx.service,
        body,
        op,
        OperationKind::Start,
        json!({
            "prepared_id": prepared.result["prepared_id"],
            "launch_config_digest": launch_config_digest_of(config),
        }),
    )
    .expect("start receipt")
}

#[test]
fn normal_completion_persists_lifecycle_evidence_and_retains_it_after_ack() {
    let fx = fixture("lifecycle-normal");
    let deadline = now_seconds() + 3600;
    let body = v2_request_body(&"0".repeat(40));
    let config = launch_config(deadline);
    let prepared = lifecycle_prepare(&fx, &body, "op-prepare", &config);
    assert_eq!(prepared.result["status"], "prepared");
    assert_eq!(
        prepared.result["lifecycle"]["phase"], "prepared",
        "prepare persists the initial durable lifecycle snapshot"
    );
    fx.port.push_plan(SpawnPlan::Resident);
    let started = lifecycle_start(&fx, &body, "op-start", &config, &prepared);
    assert_eq!(started.result["status"], "started");
    let lc = started.result["lifecycle"]
        .as_object()
        .expect("start receipt carries lifecycle evidence");
    assert_eq!(lc["format_version"], "taisan.invocation.lifecycle/1");
    assert_eq!(lc["request_id"], REQUEST_ID);
    assert_eq!(lc["invocation_id"], INVOCATION_ID);
    assert_eq!(lc["execution_id"], EXECUTION_ID);
    assert_eq!(lc["role"], "coding");
    assert_eq!(lc["phase"], "running");
    assert_eq!(lc["observer"]["kind"], "executor");
    assert!(lc["process"]["leader_pid"].as_i64().is_some());
    assert!(lc["started_at_unix_seconds"].as_i64().is_some());

    let request_dir = fx.state.request_path(REQUEST_ID);
    std::fs::create_dir_all(request_dir.join("out")).unwrap();
    std::fs::write(
        request_dir.join("out/report.json"),
        br#"{"format_version":"taisan.worker.report/2","status":"completed"}"#,
    )
    .unwrap();
    std::fs::write(request_dir.join("out/runtime.log"), b"log line\n").unwrap();
    fx.port.exit_all(0);

    let stopped = issue_v2(
        &fx.service,
        &body,
        "op-observe",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");
    assert_eq!(stopped.result["status"], "stopped");
    let lc = &stopped.result["lifecycle"];
    assert_eq!(lc["phase"], "stopped");
    assert_eq!(lc["termination"]["exit_status"]["state"], "exited");
    assert_eq!(lc["termination"]["exit_status"]["code"], 0);
    assert_eq!(lc["termination"]["timeout"]["state"], "not_timed_out");
    assert_eq!(lc["report"]["state"], "present");
    assert_eq!(lc["log"]["state"], "present");
    assert_eq!(
        lc["artifact"]["state"]["state"], "missing",
        "a writable run with no handoff member records artifact custody missing, never success"
    );
    let kinds: Vec<&str> = lc["milestones"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["kind"].as_str())
        .collect();
    assert!(kinds.contains(&"process_spawned"));
    assert!(kinds.contains(&"process_exited"));
    assert!(kinds.contains(&"stop_proof_committed"));

    let proof = stopped.receipt_digest.clone();
    let collected = issue_v2(
        &fx.service,
        &body,
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": proof}),
    )
    .expect("collect");
    assert_eq!(collected.result["status"], "collected");
    assert_eq!(collected.result["lifecycle"]["phase"], "collected");
    assert_eq!(
        collected.result["lifecycle"]["collection"]["state"],
        "collected"
    );
    let collection_id = collected.result["collection_id"]
        .as_str()
        .unwrap()
        .to_string();
    let digest = collected.result["collection_digest"]
        .as_str()
        .unwrap()
        .to_string();
    let ack = issue_v2(
        &fx.service,
        &body,
        "op-ack",
        OperationKind::Acknowledge,
        json!({"collection_id": collection_id, "collection_digest": digest}),
    )
    .expect("acknowledge");
    assert_eq!(ack.result["status"], "acknowledged");
    assert_eq!(ack.result["lifecycle"]["phase"], "acknowledged");
    assert_eq!(
        ack.result["lifecycle"]["collection"]["state"],
        "acknowledged"
    );
    // Lifecycle metadata survives body reclamation and re-verifies on read.
    assert!(!request_dir.join("out").exists());
    assert!(request_dir.join("lifecycle.json").exists());
    let persisted = fx.state.lifecycle(REQUEST_ID).unwrap().expect("lifecycle");
    assert_eq!(persisted.validate(), Ok(()));
    assert_eq!(
        persisted.phase,
        workloop_core::lifecycle_evidence::LifecyclePhase::Acknowledged
    );
}

#[test]
fn abnormal_termination_distinguishes_worker_exit_from_absent_report_and_artifact() {
    let fx = fixture("lifecycle-abnormal");
    let deadline = now_seconds() + 3600;
    let body = v2_request_body(&"0".repeat(40));
    let config = launch_config(deadline);
    let prepared = lifecycle_prepare(&fx, &body, "op-prepare", &config);
    fx.port.push_plan(SpawnPlan::Resident);
    let started = lifecycle_start(&fx, &body, "op-start", &config, &prepared);
    assert_eq!(started.result["status"], "started");
    fx.port.exit_all(7);

    let stopped = issue_v2(
        &fx.service,
        &body,
        "op-observe",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");
    assert_eq!(stopped.result["status"], "stopped");
    let lc = &stopped.result["lifecycle"];
    assert_eq!(lc["phase"], "stopped");
    assert_eq!(lc["termination"]["exit_status"]["state"], "exited");
    assert_eq!(lc["termination"]["exit_status"]["code"], 7);
    assert_eq!(lc["report"]["state"], "absent");
    assert_eq!(lc["log"]["state"], "absent");
    assert_eq!(lc["artifact"]["state"]["state"], "missing");
    assert_eq!(lc["artifact"]["handoff"]["state"], "absent");
    let kinds: Vec<&str> = lc["milestones"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["kind"].as_str())
        .collect();
    assert!(kinds.contains(&"process_exited"));
    assert!(kinds.contains(&"report_absent_at_exit"));

    let collected = issue_v2(
        &fx.service,
        &body,
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": stopped.receipt_digest}),
    )
    .expect("collect");
    assert_eq!(collected.result["status"], "incomplete");
    assert_eq!(collected.result["reason"], "collection_incomplete");
    assert_eq!(
        collected.result["lifecycle"]["collection"]["state"],
        "incomplete"
    );
    assert_eq!(
        collected.result["lifecycle"]["report"]["state"], "absent",
        "missing evidence is never filled in by collection"
    );
}

#[test]
fn timeout_termination_is_recorded_as_timeout_with_explicit_unknown_exit() {
    let fx = fixture("lifecycle-timeout");
    let deadline = now_seconds() + 2;
    let body = v2_request_body(&"0".repeat(40));
    let config = launch_config(deadline);
    let prepared = lifecycle_prepare(&fx, &body, "op-prepare", &config);
    fx.port.push_plan(SpawnPlan::Resident);
    let started = lifecycle_start(&fx, &body, "op-start", &config, &prepared);
    assert_eq!(started.result["status"], "started");
    while now_ms() <= deadline * 1000 {
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    let stopped = issue_v2(
        &fx.service,
        &body,
        "op-observe",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");
    assert_eq!(stopped.result["status"], "stopped");
    assert_eq!(stopped.result["proof"]["manner"], "signaled");
    let lc = &stopped.result["lifecycle"];
    assert_eq!(lc["termination"]["timeout"]["state"], "timed_out");
    assert_eq!(
        lc["termination"]["exit_status"]["state"], "unknown",
        "a signaled leader exposes exit status as explicit unknown, never a fabricated code"
    );
    assert_eq!(lc["interruption"]["state"], "deadline_enforced");
    let kinds: Vec<&str> = lc["milestones"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["kind"].as_str())
        .collect();
    assert!(kinds.contains(&"deadline_enforced"));
    assert!(kinds.contains(&"stop_proof_committed"));
}

#[test]
fn executor_restart_during_an_invocation_is_recorded_without_losing_prior_evidence() {
    let dir = test_dir("lifecycle-restart");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let deadline = now_seconds() + 3600;
    let body = v2_request_body(&"0".repeat(40));
    let launch = launch_config(deadline);
    let port = ScriptedProcessControl::new();
    port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let service = ExecutorService::boot_with_port(config.clone(), Arc::new(port.clone()))
        .expect("service boots");
    let state = EndpointState::open(dir.join("state")).unwrap();
    let fx = Fixture {
        service,
        port,
        _dir: dir.clone(),
        state,
    };
    let prepared = lifecycle_prepare(&fx, &body, "op-prepare", &launch);
    fx.port.push_plan(SpawnPlan::Resident);
    let started = lifecycle_start(&fx, &body, "op-start", &launch, &prepared);
    assert_eq!(started.result["status"], "started");
    let old_incarnation = fx.service.incarnation().to_string();

    let new_port = ScriptedProcessControl::new();
    new_port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let restarted = ExecutorService::boot_with_port(config, Arc::new(new_port.clone()))
        .expect("restarted service boots");
    assert_ne!(restarted.incarnation(), old_incarnation);
    let lifecycle = fx
        .state
        .lifecycle(REQUEST_ID)
        .unwrap()
        .expect("lifecycle survives restart");
    match &lifecycle.interruption {
        workloop_core::lifecycle_evidence::InterruptionEvidence::ExecutorRestart {
            previous_incarnation_id,
            observer_incarnation_id,
            ..
        } => {
            assert_eq!(previous_incarnation_id, &old_incarnation);
            assert_eq!(observer_incarnation_id, restarted.incarnation());
        }
        other => panic!("expected executor restart interruption, got {other:?}"),
    }
    let kinds: Vec<String> = lifecycle
        .milestones
        .iter()
        .map(|m| format!("{:?}", m.kind))
        .collect();
    assert!(kinds.iter().any(|k| k == "ProcessSpawned"));
    assert!(kinds.iter().any(|k| k == "ExecutorRestartObserved"));
    assert!(
        lifecycle
            .process
            .as_ref()
            .and_then(|p| p.leader_pid)
            .is_some(),
        "the pre-restart process identity is preserved"
    );
}

/// #888 shadow: a crash between the durable spawn ProcessRecord and
/// the post-launch lifecycle write leaves lifecycle evidence at
/// Starting with no process identity. The next executor incarnation's
/// restart sweep must restore that identity from the already-durable
/// ProcessRecord instead of leaving the evidence process-less.
#[test]
fn restart_recovery_restores_spawned_process_identity_into_lifecycle() {
    let dir = test_dir("lifecycle-restart-process-recovery");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let deadline = now_seconds() + 3600;
    let body = v2_request_body(&"0".repeat(40));
    let launch = launch_config(deadline);
    let port = ScriptedProcessControl::new();
    port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let service = ExecutorService::boot_with_port(config.clone(), Arc::new(port.clone()))
        .expect("service boots");
    let old_incarnation = service.incarnation().to_string();
    let state = EndpointState::open(dir.join("state")).unwrap();
    let fx = Fixture {
        service,
        port,
        _dir: dir.clone(),
        state,
    };
    let prepared = lifecycle_prepare(&fx, &body, "op-prepare", &launch);
    assert_eq!(prepared.result["status"], "prepared");

    // Crash point: start intent committed (`live_unknown`) and the
    // durable spawn ProcessRecord written, but lifecycle evidence is
    // still Starting without the process identity because the service
    // died before its post-launch update.
    let mut record = fx.state.request(REQUEST_ID).unwrap().unwrap();
    let now = now_seconds();
    workloop_executor::lifecycle::update(&fx.state, &record, &old_incarnation, now, |lc| {
        workloop_executor::lifecycle::note_start_intent(lc, now);
    })
    .unwrap();
    record.state = "live_unknown".into();
    fx.state.put_request(&record).unwrap();
    let identity_digest = "i".repeat(64);
    let process = ProcessRecord {
        evidence_ref: "proc-fixture-recovery".into(),
        identity_digest: identity_digest.clone(),
        leader: ProcessIdentity {
            pid: 4242,
            started_at: "lstart-4242".into(),
            pgid: Some(4242),
        },
        descendants: vec![],
        snapshot_digest: "s".repeat(64),
        leader_exit_code: None,
        local_deadline_unix_ms: deadline * 1000,
    };
    fx.state.put_process(REQUEST_ID, &process).unwrap();
    let before_restart = fx.state.lifecycle(REQUEST_ID).unwrap().unwrap();
    assert_eq!(
        before_restart.phase,
        workloop_core::lifecycle_evidence::LifecyclePhase::Starting
    );
    assert!(before_restart.process.is_none());

    let new_port = ScriptedProcessControl::new();
    new_port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let restarted = ExecutorService::boot_with_port(config, Arc::new(new_port))
        .expect("restarted service boots");
    assert_ne!(restarted.incarnation(), old_incarnation);
    let lifecycle = fx
        .state
        .lifecycle(REQUEST_ID)
        .unwrap()
        .expect("lifecycle survives restart");
    let recovered = lifecycle
        .process
        .as_ref()
        .expect("restart recovery restores the durable ProcessRecord identity");
    assert_eq!(
        recovered.evidence_ref.as_deref(),
        Some("proc-fixture-recovery")
    );
    assert_eq!(recovered.leader_pid, Some(4242));
    assert_eq!(recovered.leader_started_at.as_deref(), Some("lstart-4242"));
    assert_eq!(recovered.leader_pgid, Some(4242));
    assert_eq!(
        recovered.identity_digest.as_deref(),
        Some(identity_digest.as_str())
    );
    assert_eq!(recovered.descendant_count, 0);
    assert!(matches!(
        lifecycle.interruption,
        workloop_core::lifecycle_evidence::InterruptionEvidence::ExecutorRestart { .. }
    ));
    assert_eq!(
        lifecycle.observer,
        workloop_core::lifecycle_evidence::LifecycleObserver::Executor {
            endpoint_id: ENDPOINT.into(),
            incarnation_id: restarted.incarnation().to_string(),
        },
        "restart recovery stamps the serving incarnation as observer"
    );
    let kinds: Vec<String> = lifecycle
        .milestones
        .iter()
        .map(|m| format!("{:?}", m.kind))
        .collect();
    assert!(kinds.iter().any(|k| k == "ExecutorRestartObserved"));
}

/// #888 shadow: a terminal lifecycle snapshot whose process identity
/// was lost by a failed diagnostic write must still be repaired from
/// the durable ProcessRecord on restart, without regressing its
/// settled phase, interruption, or milestone history.
#[test]
fn restart_recovery_repairs_terminal_lifecycle_process_identity() {
    let dir = test_dir("lifecycle-terminal-process-repair");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let deadline = now_seconds() + 3600;
    let body = v2_request_body(&"0".repeat(40));
    let launch = launch_config(deadline);
    let port = ScriptedProcessControl::new();
    port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let service = ExecutorService::boot_with_port(config.clone(), Arc::new(port.clone()))
        .expect("service boots");
    let old_incarnation = service.incarnation().to_string();
    let state = EndpointState::open(dir.join("state")).unwrap();
    let fx = Fixture {
        service,
        port,
        _dir: dir.clone(),
        state,
    };
    let prepared = lifecycle_prepare(&fx, &body, "op-prepare", &launch);
    assert_eq!(prepared.result["status"], "prepared");
    let mut record = fx.state.request(REQUEST_ID).unwrap().unwrap();
    record.state = "stopped".into();
    fx.state.put_request(&record).unwrap();
    let identity_digest = "i".repeat(64);
    let process = ProcessRecord {
        evidence_ref: "proc-terminal-repair".into(),
        identity_digest,
        leader: ProcessIdentity {
            pid: 5252,
            started_at: "lstart-5252".into(),
            pgid: Some(5252),
        },
        descendants: vec![],
        snapshot_digest: "s".repeat(64),
        leader_exit_code: Some(Some(0)),
        local_deadline_unix_ms: deadline * 1000,
    };
    fx.state.put_process(REQUEST_ID, &process).unwrap();
    let now = now_seconds();
    let out_dir = fx.state.request_path(REQUEST_ID).join("out");
    workloop_executor::lifecycle::update(&fx.state, &record, &old_incarnation, now, |lc| {
        workloop_executor::lifecycle::note_stopped(lc, &out_dir, "exit", Some(0), now);
    })
    .unwrap();
    let before_restart = fx.state.lifecycle(REQUEST_ID).unwrap().unwrap();
    assert_eq!(
        before_restart.phase,
        workloop_core::lifecycle_evidence::LifecyclePhase::Stopped
    );
    assert!(before_restart.process.is_none());

    let new_port = ScriptedProcessControl::new();
    new_port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let restarted = ExecutorService::boot_with_port(config, Arc::new(new_port))
        .expect("restarted service boots");
    assert_ne!(restarted.incarnation(), old_incarnation);
    let lifecycle = fx.state.lifecycle(REQUEST_ID).unwrap().unwrap();
    let repaired = lifecycle
        .process
        .as_ref()
        .expect("terminal restart recovery restores durable process identity");
    assert_eq!(
        repaired.evidence_ref.as_deref(),
        Some("proc-terminal-repair")
    );
    assert_eq!(repaired.leader_pid, Some(5252));
    assert_eq!(lifecycle.phase, before_restart.phase);
    assert_eq!(lifecycle.interruption, before_restart.interruption);
    assert_eq!(lifecycle.milestones, before_restart.milestones);
    assert_eq!(
        lifecycle.observer,
        workloop_core::lifecycle_evidence::LifecycleObserver::Executor {
            endpoint_id: ENDPOINT.into(),
            incarnation_id: restarted.incarnation().to_string(),
        },
        "terminal repair stamps the serving incarnation as observer"
    );
}

/// #888 shadow: a durable stop proof is terminal lifecycle authority.
/// Observe/stop replay and restart must repair a crash window where
/// `put_stop_proof` landed before `note_stopped`, converging to
/// Stopped instead of returning with nonterminal lifecycle or later
/// marking the proved request Interrupted.
#[test]
fn durable_stop_proof_repairs_unsettled_lifecycle_on_replay_and_restart() {
    let fx = fixture("lifecycle-stopproof-replay");
    let deadline = now_seconds() + 3600;
    let body = v2_request_body(&"0".repeat(40));
    let launch = launch_config(deadline);
    let prepared = lifecycle_prepare(&fx, &body, "op-prepare", &launch);
    fx.port.push_plan(SpawnPlan::Resident);
    let started = lifecycle_start(&fx, &body, "op-start", &launch, &prepared);
    assert_eq!(started.result["status"], "started");
    let record = fx.state.request(REQUEST_ID).unwrap().unwrap();
    let process = fx.state.process(REQUEST_ID).unwrap().unwrap();
    let proof = StopProof {
        manner: "exit".into(),
        leader_identity_digest: process.identity_digest.clone(),
        snapshot_digest: process.snapshot_digest.clone(),
        incarnation_id: record.bound_incarnation_id.clone(),
        proven_at_unix_seconds: now_seconds(),
        proving_operation_id: "op-unsettled-proof".into(),
        proof_digest: "p".repeat(64),
    };
    fx.state.put_stop_proof(REQUEST_ID, &proof).unwrap();
    assert_ne!(
        fx.state.lifecycle(REQUEST_ID).unwrap().unwrap().phase,
        workloop_core::lifecycle_evidence::LifecyclePhase::Stopped
    );

    let observed = issue_v2(
        &fx.service,
        &body,
        "op-observe-repair",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");
    assert_eq!(observed.result["status"], "stopped");
    let lifecycle = fx.state.lifecycle(REQUEST_ID).unwrap().unwrap();
    assert_eq!(
        lifecycle.phase,
        workloop_core::lifecycle_evidence::LifecyclePhase::Stopped,
        "durable stop-proof replay repairs nonterminal lifecycle evidence"
    );
    assert!(matches!(
        lifecycle.interruption,
        workloop_core::lifecycle_evidence::InterruptionEvidence::StopProven { .. }
    ));
    assert!(
        lifecycle.milestones.iter().any(|m| m.kind
            == workloop_core::lifecycle_evidence::LifecycleMilestoneKind::StopProofCommitted)
    );

    // Restart variant: the durable proof must win over restart marking.
    let dir = test_dir("lifecycle-stopproof-restart");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = ScriptedProcessControl::new();
    port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let service = ExecutorService::boot_with_port(config.clone(), Arc::new(port.clone()))
        .expect("service boots");
    let state = EndpointState::open(dir.join("state")).unwrap();
    let fx2 = Fixture {
        service,
        port,
        _dir: dir.clone(),
        state,
    };
    let old_incarnation = fx2.service.incarnation().to_string();
    let prepared = lifecycle_prepare(&fx2, &body, "op-prepare", &launch);
    fx2.port.push_plan(SpawnPlan::Resident);
    let started = lifecycle_start(&fx2, &body, "op-start", &launch, &prepared);
    assert_eq!(started.result["status"], "started");
    let record = fx2.state.request(REQUEST_ID).unwrap().unwrap();
    let process = fx2.state.process(REQUEST_ID).unwrap().unwrap();
    let proof = StopProof {
        manner: "exit".into(),
        leader_identity_digest: process.identity_digest.clone(),
        snapshot_digest: process.snapshot_digest.clone(),
        incarnation_id: record.bound_incarnation_id.clone(),
        proven_at_unix_seconds: now_seconds(),
        proving_operation_id: "op-unsettled-proof".into(),
        proof_digest: "p".repeat(64),
    };
    fx2.state.put_stop_proof(REQUEST_ID, &proof).unwrap();
    let new_port = ScriptedProcessControl::new();
    new_port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let restarted = ExecutorService::boot_with_port(config, Arc::new(new_port))
        .expect("restarted service boots");
    let lifecycle = fx2.state.lifecycle(REQUEST_ID).unwrap().unwrap();
    assert_eq!(
        lifecycle.phase,
        workloop_core::lifecycle_evidence::LifecyclePhase::Stopped,
        "restart repairs from the durable stop proof instead of marking Interrupted"
    );
    assert!(
        !matches!(
            lifecycle.interruption,
            workloop_core::lifecycle_evidence::InterruptionEvidence::ExecutorRestart { .. }
        ),
        "no ExecutorRestart interruption overrides durable stop proof"
    );
    assert!(
        lifecycle.milestones.iter().any(|m| m.kind
            == workloop_core::lifecycle_evidence::LifecycleMilestoneKind::StopProofCommitted)
    );
    assert_eq!(
        lifecycle.observer,
        workloop_core::lifecycle_evidence::LifecycleObserver::Executor {
            endpoint_id: ENDPOINT.into(),
            incarnation_id: restarted.incarnation().to_string(),
        },
        "stop-proof repair on a restarted endpoint stamps the serving incarnation"
    );
    assert_eq!(
        lifecycle.bound_incarnation_id.as_deref(),
        Some(old_incarnation.as_str()),
        "the binding keeps the replaced incarnation while the observer advances"
    );

    // The repaired snapshot rides a receipt emitted by the restarted
    // incarnation, so the coordinator's observer==responder binding
    // accepts it instead of dropping the crash-window repair.
    let command = ExecutorCommandV1::new(
        ExecutorIdentity {
            installation_id: INSTALLATION.into(),
            endpoint_id: ENDPOINT.into(),
            endpoint_identity_digest: endpoint_identity_digest(ENDPOINT_CRED),
            bound_incarnation_id: old_incarnation.clone(),
            request_id: REQUEST_ID.into(),
            invocation_id: INVOCATION_ID.into(),
            request_digest: sha256_hex("taisan.test.request", &body),
        },
        "op-observe-restarted",
        OperationKind::Observe,
        json!({}),
    )
    .expect("restarted observe command seals");
    let receipt = issue_command(&restarted, &command).expect("restarted observe receipt");
    assert_eq!(receipt.responder_incarnation_id, restarted.incarnation());
    assert_eq!(
        receipt.result["lifecycle"]["observer"]["incarnation_id"].as_str(),
        Some(restarted.incarnation()),
        "the receipt carries the repaired Stopped evidence under the responding incarnation"
    );
    assert_eq!(receipt.result["lifecycle"]["phase"], "stopped");
    assert_eq!(
        receipt.result["lifecycle"]["bound_incarnation_id"].as_str(),
        Some(old_incarnation.as_str())
    );
}

/// #888 shadow: even when the durable lifecycle snapshot still carries
/// the dead incarnation as observer (a terminal record that restart
/// recovery does not rewrite), the receipt emitted by the restarted
/// incarnation stamps its own observer identity on the attached
/// snapshot so the coordinator's observer==responder binding accepts it.
#[test]
fn restarted_receipt_stamps_observer_on_unrepaired_terminal_record() {
    let dir = test_dir("lifecycle-receipt-observer-stamp");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let deadline = now_seconds() + 3600;
    let body = v2_request_body(&"0".repeat(40));
    let launch = launch_config(deadline);
    let port = ScriptedProcessControl::new();
    port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let service = ExecutorService::boot_with_port(config.clone(), Arc::new(port.clone()))
        .expect("service boots");
    let old_incarnation = service.incarnation().to_string();
    let state = EndpointState::open(dir.join("state")).unwrap();
    let fx = Fixture {
        service,
        port,
        _dir: dir.clone(),
        state,
    };
    let prepared = lifecycle_prepare(&fx, &body, "op-prepare", &launch);
    assert_eq!(prepared.result["status"], "prepared");
    fx.port.push_plan(SpawnPlan::Resident);
    let started = lifecycle_start(&fx, &body, "op-start", &launch, &prepared);
    assert_eq!(started.result["status"], "started");
    let mut record = fx.state.request(REQUEST_ID).unwrap().unwrap();
    record.state = "stopped".into();
    fx.state.put_request(&record).unwrap();
    let now = now_seconds();
    let out_dir = fx.state.request_path(REQUEST_ID).join("out");
    workloop_executor::lifecycle::update(&fx.state, &record, &old_incarnation, now, |lc| {
        workloop_executor::lifecycle::note_stopped(lc, &out_dir, "exit", Some(0), now);
    })
    .unwrap();
    let before_restart = fx.state.lifecycle(REQUEST_ID).unwrap().unwrap();
    assert_eq!(
        before_restart.observer,
        workloop_core::lifecycle_evidence::LifecycleObserver::Executor {
            endpoint_id: ENDPOINT.into(),
            incarnation_id: old_incarnation.clone(),
        }
    );

    let new_port = ScriptedProcessControl::new();
    new_port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let restarted = ExecutorService::boot_with_port(config, Arc::new(new_port))
        .expect("restarted service boots");
    assert_ne!(restarted.incarnation(), old_incarnation);
    let durable = fx.state.lifecycle(REQUEST_ID).unwrap().unwrap();
    assert_eq!(
        durable.observer,
        workloop_core::lifecycle_evidence::LifecycleObserver::Executor {
            endpoint_id: ENDPOINT.into(),
            incarnation_id: old_incarnation.clone(),
        },
        "the terminal record with an existing process is not rewritten by restart recovery"
    );

    let command = ExecutorCommandV1::new(
        ExecutorIdentity {
            installation_id: INSTALLATION.into(),
            endpoint_id: ENDPOINT.into(),
            endpoint_identity_digest: endpoint_identity_digest(ENDPOINT_CRED),
            bound_incarnation_id: old_incarnation.clone(),
            request_id: REQUEST_ID.into(),
            invocation_id: INVOCATION_ID.into(),
            request_digest: sha256_hex("taisan.test.request", &body),
        },
        "op-observe-unrepaired",
        OperationKind::Observe,
        json!({}),
    )
    .expect("restarted observe command seals");
    let receipt = issue_command(&restarted, &command).expect("restarted observe receipt");
    assert_eq!(receipt.responder_incarnation_id, restarted.incarnation());
    assert_eq!(
        receipt.result["lifecycle"]["observer"]["incarnation_id"].as_str(),
        Some(restarted.incarnation()),
        "receipt attachment stamps the responding incarnation even without a durable repair"
    );
}

/// #888 shadow: leader exit with surviving recorded descendants is
/// not final exit — absence and artifact custody stay open until all
/// identities stop, and present output later settles custody.
#[test]
fn leader_exit_with_surviving_descendant_does_not_finalize_lifecycle_inventory() {
    let fx = fixture("lifecycle-surviving-descendant");
    let deadline = now_seconds() + 3600;
    let body = v2_request_body(&"0".repeat(40));
    let config = launch_config(deadline);
    let prepared = lifecycle_prepare(&fx, &body, "op-prepare", &config);
    fx.port.push_plan(SpawnPlan::Resident);
    let started = lifecycle_start(&fx, &body, "op-start", &config, &prepared);
    assert_eq!(started.result["status"], "started");
    let leader = fx.port.spawned()[0].pid;
    let descendant = fx.port.adopt_child_in_group(leader, "descendant-writer");
    fx.port.exit(leader, 0);

    let observed = issue_v2(
        &fx.service,
        &body,
        "op-observe-leader-exit",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");
    assert_eq!(observed.result["status"], "exited");
    let lc = &observed.result["lifecycle"];
    assert_eq!(lc["phase"], "exited");
    assert_eq!(
        lc["report"]["state"], "not_observed",
        "absence while recorded descendants still live is not final"
    );
    assert_eq!(
        lc["artifact"]["state"]["state"], "awaiting_worker",
        "leader exit does not finalize artifact custody Missing"
    );
    let kinds: Vec<&str> = lc["milestones"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["kind"].as_str())
        .collect();
    assert!(!kinds.contains(&"report_absent_at_exit"));
    assert!(!kinds.contains(&"handoff_absent_at_exit"));

    let request_dir = fx.state.request_path(REQUEST_ID);
    std::fs::create_dir_all(request_dir.join("out")).unwrap();
    std::fs::write(request_dir.join("out/handoff.json"), b"handoff").unwrap();
    fx.port.exit(descendant, 0);
    let stopped = issue_v2(
        &fx.service,
        &body,
        "op-observe-final-exit",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");
    assert_eq!(stopped.result["status"], "stopped");
    let lc = &stopped.result["lifecycle"];
    assert_eq!(lc["artifact"]["handoff"]["state"], "present");
    assert_eq!(
        lc["artifact"]["state"]["state"], "handoff_observed",
        "final exit records the present handoff custody"
    );
}

#[test]
fn interrupted_report_write_is_present_not_absent_and_evidence_is_redacted() {
    let fx = fixture("lifecycle-report-write");
    let deadline = now_seconds() + 3600;
    let body = v2_request_body(&"0".repeat(40));
    let config = launch_config(deadline);
    let prepared = lifecycle_prepare(&fx, &body, "op-prepare", &config);
    fx.port.push_plan(SpawnPlan::Resident);
    let _ = lifecycle_start(&fx, &body, "op-start", &config, &prepared);
    let request_dir = fx.state.request_path(REQUEST_ID);
    std::fs::create_dir_all(request_dir.join("out")).unwrap();
    let partial = br#"{"format_version":"taisan.worker.report/2","secret":"SECRET-TOKEN-888""#;
    std::fs::write(request_dir.join("out/report.json"), partial).unwrap();
    fx.port.exit_all(1);

    let stopped = issue_v2(
        &fx.service,
        &body,
        "op-observe",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");
    assert_eq!(stopped.result["status"], "stopped");
    let lc = &stopped.result["lifecycle"];
    assert_eq!(lc["report"]["state"], "present");
    assert_eq!(lc["report"]["bytes"], partial.len() as u64);
    assert_ne!(lc["report"]["state"], "absent");
    let serialized = serde_json::to_string(lc).unwrap();
    assert!(
        !serialized.contains("SECRET-TOKEN-888"),
        "worker report content never enters lifecycle evidence: {serialized}"
    );
    let file = std::fs::read_to_string(request_dir.join("lifecycle.json")).unwrap();
    assert!(!file.contains("SECRET-TOKEN-888"));
}

#[test]
fn duplicate_observe_and_collect_reconciliation_is_idempotent() {
    let fx = fixture("lifecycle-duplicate");
    let deadline = now_seconds() + 3600;
    let body = v2_request_body(&"0".repeat(40));
    let config = launch_config(deadline);
    let prepared = lifecycle_prepare(&fx, &body, "op-prepare", &config);
    fx.port.push_plan(SpawnPlan::Resident);
    let _ = lifecycle_start(&fx, &body, "op-start", &config, &prepared);
    let request_dir = fx.state.request_path(REQUEST_ID);
    std::fs::create_dir_all(request_dir.join("out")).unwrap();
    std::fs::write(
        request_dir.join("out/report.json"),
        br#"{"format_version":"taisan.worker.report/2","status":"completed"}"#,
    )
    .unwrap();
    fx.port.exit_all(0);

    let command = ExecutorCommandV1::new(
        v2_identity(&fx.service, &body),
        "op-observe",
        OperationKind::Observe,
        json!({}),
    )
    .unwrap();
    let first = issue_raw(&fx.service, &command).expect("first observe");
    let second = issue_raw(&fx.service, &command).expect("replayed observe");
    assert_eq!(first, second, "replayed receipt bytes stay identical");
    let stopped = ExecutorReceiptV1::parse(&first).unwrap();
    let lifecycle_after_stop = fx.state.lifecycle(REQUEST_ID).unwrap().unwrap();

    let collect = issue_v2(
        &fx.service,
        &body,
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": stopped.receipt_digest}),
    )
    .expect("collect");
    assert_eq!(collect.result["status"], "collected");
    let lifecycle_after_collect = fx.state.lifecycle(REQUEST_ID).unwrap().unwrap();
    let replayed_collect = issue_v2(
        &fx.service,
        &body,
        "op-collect-2",
        OperationKind::Collect,
        json!({"stop_proof_receipt": stopped.receipt_digest}),
    )
    .expect("second collect");
    assert_eq!(
        replayed_collect.result["collection_id"],
        collect.result["collection_id"]
    );
    let lifecycle_after_replay = fx.state.lifecycle(REQUEST_ID).unwrap().unwrap();
    assert_eq!(
        lifecycle_after_collect.revision, lifecycle_after_replay.revision,
        "idempotent recollection does not grow lifecycle evidence"
    );
    assert!(lifecycle_after_replay.revision >= lifecycle_after_stop.revision);
}

#[test]
fn late_stop_request_never_regresses_settled_lifecycle_phase() {
    let fx = fixture("lifecycle-late-stop");
    let deadline = now_seconds() + 3600;
    let body = v2_request_body(&"0".repeat(40));
    let config = launch_config(deadline);
    let prepared = lifecycle_prepare(&fx, &body, "op-prepare", &config);
    fx.port.push_plan(SpawnPlan::Resident);
    let _ = lifecycle_start(&fx, &body, "op-start", &config, &prepared);
    let request_dir = fx.state.request_path(REQUEST_ID);
    std::fs::create_dir_all(request_dir.join("out")).unwrap();
    std::fs::write(
        request_dir.join("out/report.json"),
        br#"{"format_version":"taisan.worker.report/2","status":"completed"}"#,
    )
    .unwrap();
    fx.port.exit_all(0);
    let stopped = issue_v2(
        &fx.service,
        &body,
        "op-observe",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");
    assert_eq!(stopped.result["status"], "stopped");
    assert_eq!(stopped.result["lifecycle"]["phase"], "stopped");

    let late = issue_v2(
        &fx.service,
        &body,
        "op-stop-late",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("late stop");
    assert_eq!(late.result["status"], "stopped");
    assert_eq!(
        late.result["lifecycle"]["phase"], "stopped",
        "a late stop request must not regress the settled stopped phase"
    );
    assert_ne!(
        late.result["lifecycle"]["interruption"]["state"], "stop_requested",
        "settled stop interruption is not overwritten by a late request"
    );

    let collected = issue_v2(
        &fx.service,
        &body,
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": stopped.receipt_digest}),
    )
    .expect("collect");
    let collection_id = collected.result["collection_id"]
        .as_str()
        .unwrap()
        .to_string();
    let digest = collected.result["collection_digest"]
        .as_str()
        .unwrap()
        .to_string();
    let ack = issue_v2(
        &fx.service,
        &body,
        "op-ack",
        OperationKind::Acknowledge,
        json!({"collection_id": collection_id, "collection_digest": digest}),
    )
    .expect("ack");
    assert_eq!(ack.result["lifecycle"]["phase"], "acknowledged");
    let after_ack_stop = issue_v2(
        &fx.service,
        &body,
        "op-stop-after-ack",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("stop after ack");
    assert_eq!(
        after_ack_stop.result["lifecycle"]["phase"], "acknowledged",
        "a stop after acknowledgement never regresses the settled phase"
    );
}

#[test]
fn known_not_started_launch_refusal_records_refused_phase() {
    let fx = fixture("lifecycle-refused");
    let deadline = now_seconds() + 3600;
    let body = v2_request_body(&"0".repeat(40));
    let config = launch_config(deadline);
    let prepared = lifecycle_prepare(&fx, &body, "op-prepare", &config);
    fx.port.push_plan(SpawnPlan::Refused {
        reason: "no capacity".into(),
    });
    let refused = lifecycle_start(&fx, &body, "op-start-1", &config, &prepared);
    assert_eq!(refused.result["status"], "known_not_started");
    assert_eq!(
        refused.result["lifecycle"]["phase"], "refused",
        "known_not_started is a refused phase, not Prepared"
    );
    assert_eq!(
        refused.result["lifecycle"]["termination"]["exit_status"]["state"],
        "not_applicable"
    );
    assert_eq!(
        refused.result["lifecycle"]["termination"]["timeout"]["state"],
        "not_timed_out"
    );
    assert!(
        refused.result["lifecycle"]["milestones"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["kind"] == "launch_refused")
    );

    // A refused launch left the constructed workspace behind; the
    // retry path rebuilds it from staging (the fixture is uncontained).
    let _ = std::fs::remove_dir_all(fx.state.request_path(REQUEST_ID).join("workspace"));
    fx.port.push_plan(SpawnPlan::Resident);
    let started = lifecycle_start(&fx, &body, "op-start-2", &config, &prepared);
    assert_eq!(started.result["status"], "started");
    assert_eq!(started.result["lifecycle"]["phase"], "running");
    assert_eq!(
        started.result["lifecycle"]["termination"]["exit_status"]["state"], "not_observed",
        "an admitted retry resets termination evidence for the live process"
    );
}

#[test]
fn worker_planted_out_bundle_never_counts_as_collected_custody() {
    let fx = fixture("lifecycle-planted-bundle");
    let deadline = now_seconds() + 3600;
    let body = v2_request_body(&"0".repeat(40));
    let config = launch_config(deadline);
    let prepared = lifecycle_prepare(&fx, &body, "op-prepare", &config);
    fx.port.push_plan(SpawnPlan::Resident);
    let _ = lifecycle_start(&fx, &body, "op-start", &config, &prepared);
    let request_dir = fx.state.request_path(REQUEST_ID);
    std::fs::create_dir_all(request_dir.join("out")).unwrap();
    std::fs::write(
        request_dir.join("out/report.json"),
        br#"{"format_version":"taisan.worker.report/2","status":"completed"}"#,
    )
    .unwrap();
    // A worker-planted file at the untrusted out path is never the
    // executor's retained object bundle.
    std::fs::write(
        request_dir.join("out/objects.bundle"),
        b"untrusted worker bytes",
    )
    .unwrap();
    fx.port.exit_all(0);
    let stopped = issue_v2(
        &fx.service,
        &body,
        "op-observe",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");
    assert_eq!(stopped.result["status"], "stopped");
    assert_ne!(
        stopped.result["lifecycle"]["artifact"]["objects_bundle"]["state"],
        "present"
    );
    let collected = issue_v2(
        &fx.service,
        &body,
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": stopped.receipt_digest}),
    )
    .expect("collect");
    assert_eq!(collected.result["status"], "collected");
    assert_ne!(
        collected.result["lifecycle"]["artifact"]["objects_bundle"]["state"], "present",
        "out/objects.bundle is not the collected bundle"
    );
    assert_eq!(
        collected.result["lifecycle"]["artifact"]["state"]["state"], "missing",
        "planted out bundle cannot flip artifact custody to collected"
    );
}

#[test]
fn collection_carried_objects_bundle_is_observed_from_request_dir() {
    use workloop_core::lifecycle_evidence::{
        ArtifactCustodyState, InvocationLifecycle, LifecycleObserver, OutputEvidence,
    };
    let dir = test_dir("lifecycle-bundle-positive");
    let request_dir = dir.join("req");
    std::fs::create_dir_all(request_dir.join("out")).unwrap();
    std::fs::write(request_dir.join("out/report.json"), b"report").unwrap();
    std::fs::write(request_dir.join("out/handoff.json"), b"handoff").unwrap();
    std::fs::write(request_dir.join("objects.bundle"), b"REAL-BUNDLE").unwrap();
    // A planted out/objects.bundle is ignored even when the item is carried.
    std::fs::write(request_dir.join("out/objects.bundle"), b"FAKE-OUT").unwrap();

    let mut lifecycle = InvocationLifecycle::prepared(
        LifecycleObserver::Executor {
            endpoint_id: ENDPOINT.into(),
            incarnation_id: "inc-test".into(),
        },
        REQUEST_ID,
        INVOCATION_ID,
        Some(EXECUTION_ID.into()),
        Some("w-fixture".into()),
        Some(InvocationRole::Coding),
        "worker",
        Some("inc-test".into()),
        true,
        100,
    );
    let items = vec![
        "report.json".to_string(),
        "handoff.json".to_string(),
        "objects.bundle".to_string(),
    ];
    workloop_executor::lifecycle::note_collection_collected(
        &mut lifecycle,
        "col-1",
        &"d".repeat(64),
        items.len() as u64,
        &request_dir,
        &items,
        101,
    );
    assert_eq!(
        lifecycle.artifact.objects_bundle,
        OutputEvidence::Present {
            bytes: b"REAL-BUNDLE".len() as u64
        },
        "the executor-owned request-dir bundle is recorded when the collection carries it"
    );
    assert_eq!(lifecycle.report, OutputEvidence::Present { bytes: 6 });
    assert_eq!(lifecycle.artifact.state, ArtifactCustodyState::Collected);

    // When the collection does not carry the bundle, even an existing
    // request-dir bundle is not reported as collected custody.
    let mut without_bundle = InvocationLifecycle::prepared(
        LifecycleObserver::Executor {
            endpoint_id: ENDPOINT.into(),
            incarnation_id: "inc-test".into(),
        },
        REQUEST_ID,
        INVOCATION_ID,
        Some(EXECUTION_ID.into()),
        Some("w-fixture".into()),
        Some(InvocationRole::Coding),
        "worker",
        Some("inc-test".into()),
        true,
        100,
    );
    workloop_executor::lifecycle::note_collection_collected(
        &mut without_bundle,
        "col-2",
        &"e".repeat(64),
        1,
        &request_dir,
        &["report.json".to_string()],
        101,
    );
    assert_eq!(
        without_bundle.artifact.objects_bundle,
        OutputEvidence::NotObserved,
        "an un-carried bundle is never observed"
    );
    assert_eq!(
        without_bundle.artifact.state,
        ArtifactCustodyState::Missing {
            reason: "collection carried no artifact custody members".into()
        }
    );
}

/// #888 shadow: a corrupt/unwritable lifecycle record is diagnostic
/// evidence only — it must never turn a start into `unknown` after the
/// live_unknown intent committed, wedging the single execution slot.
#[test]
fn corrupt_lifecycle_evidence_after_prepare_never_blocks_start() {
    let fx = fixture("lifecycle-corrupt-start");
    let deadline = now_seconds() + 3600;
    let body = v2_request_body(&"0".repeat(40));
    let config = launch_config(deadline);
    let prepared = lifecycle_prepare(&fx, &body, "op-prepare", &config);
    assert_eq!(prepared.result["status"], "prepared");
    let request_dir = fx.state.request_path(REQUEST_ID);
    std::fs::write(
        request_dir.join("lifecycle.json"),
        b"not a sealed lifecycle record",
    )
    .unwrap();

    fx.port.push_plan(SpawnPlan::Resident);
    let started = lifecycle_start(&fx, &body, "op-start", &config, &prepared);
    assert_eq!(
        started.result["status"], "started",
        "a corrupt lifecycle record must not abort the start or wedge live_unknown"
    );
    assert_eq!(
        fx.state.request(REQUEST_ID).unwrap().unwrap().state,
        "started"
    );
    assert!(fx.state.process(REQUEST_ID).unwrap().is_some());
}

/// The prepare-side sibling: an unwritable lifecycle target is
/// diagnostic too; the operational binding and prepared receipt must
/// still commit and start must still launch.
#[test]
fn unwritable_lifecycle_evidence_never_blocks_prepare_or_start() {
    let fx = fixture("lifecycle-unwritable");
    let request_dir = fx.state.request_path(REQUEST_ID);
    std::fs::create_dir_all(request_dir.join("lifecycle.json")).unwrap();
    let deadline = now_seconds() + 3600;
    let body = v2_request_body(&"0".repeat(40));
    let config = launch_config(deadline);
    let prepared = lifecycle_prepare(&fx, &body, "op-prepare", &config);
    assert_eq!(
        prepared.result["status"], "prepared",
        "a lifecycle write failure must not change the prepare verdict"
    );
    assert!(fx.state.request(REQUEST_ID).unwrap().is_some());

    fx.port.push_plan(SpawnPlan::Resident);
    let started = lifecycle_start(&fx, &body, "op-start", &config, &prepared);
    assert_eq!(started.result["status"], "started");
    assert!(fx.state.process(REQUEST_ID).unwrap().is_some());
}

/// #888 shadow: a worker-planted symlink at `out` must not re-root
/// lifecycle member inspection onto host paths and report host file
/// metadata as output evidence.
#[test]
fn symlinked_out_directory_never_reports_host_output_evidence() {
    let fx = fixture("lifecycle-out-symlink");
    let deadline = now_seconds() + 3600;
    let body = v2_request_body(&"0".repeat(40));
    let config = launch_config(deadline);
    let prepared = lifecycle_prepare(&fx, &body, "op-prepare", &config);
    fx.port.push_plan(SpawnPlan::Resident);
    let _ = lifecycle_start(&fx, &body, "op-start", &config, &prepared);
    let request_dir = fx.state.request_path(REQUEST_ID);
    let host = fx._dir.join("host-out");
    std::fs::create_dir_all(&host).unwrap();
    for name in [
        "report.json",
        "runtime.log",
        "handoff.json",
        "artifact.json",
    ] {
        std::fs::write(host.join(name), b"host-bytes").unwrap();
    }
    let out_dir = request_dir.join("out");
    match std::fs::symlink_metadata(&out_dir) {
        Ok(meta) if meta.is_dir() => std::fs::remove_dir_all(&out_dir).unwrap(),
        Ok(_) => std::fs::remove_file(&out_dir).unwrap(),
        Err(_) => std::fs::create_dir_all(&request_dir).unwrap(),
    }
    std::os::unix::fs::symlink(&host, &out_dir).unwrap();
    fx.port.exit_all(0);

    let stopped = issue_v2(
        &fx.service,
        &body,
        "op-observe",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");
    assert_eq!(stopped.result["status"], "stopped");
    let lc = &stopped.result["lifecycle"];
    assert_eq!(lc["report"]["state"], "unsafe");
    assert_eq!(lc["log"]["state"], "unsafe");
    assert_eq!(lc["artifact"]["handoff"]["state"], "unsafe");
    assert_eq!(lc["artifact"]["artifact_member"]["state"], "unsafe");
    assert_eq!(lc["artifact"]["state"]["state"], "missing");
}

/// #888 shadow: a late collect after acknowledgement/body reclamation
/// must never regress the durable acknowledged collection evidence.
#[test]
fn late_collect_after_acknowledge_never_regresses_lifecycle_evidence() {
    let fx = fixture("lifecycle-collect-after-ack");
    let deadline = now_seconds() + 3600;
    let body = v2_request_body(&"0".repeat(40));
    let config = launch_config(deadline);
    let prepared = lifecycle_prepare(&fx, &body, "op-prepare", &config);
    fx.port.push_plan(SpawnPlan::Resident);
    let _ = lifecycle_start(&fx, &body, "op-start", &config, &prepared);
    let request_dir = fx.state.request_path(REQUEST_ID);
    std::fs::create_dir_all(request_dir.join("out")).unwrap();
    std::fs::write(
        request_dir.join("out/report.json"),
        br#"{"format_version":"taisan.worker.report/2","status":"completed"}"#,
    )
    .unwrap();
    fx.port.exit_all(0);
    let stopped = issue_v2(
        &fx.service,
        &body,
        "op-observe",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");
    let collected = issue_v2(
        &fx.service,
        &body,
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": stopped.receipt_digest}),
    )
    .expect("collect");
    let collection_id = collected.result["collection_id"]
        .as_str()
        .unwrap()
        .to_string();
    let digest = collected.result["collection_digest"]
        .as_str()
        .unwrap()
        .to_string();
    let ack = issue_v2(
        &fx.service,
        &body,
        "op-ack",
        OperationKind::Acknowledge,
        json!({"collection_id": collection_id, "collection_digest": digest}),
    )
    .expect("ack");
    assert_eq!(ack.result["status"], "acknowledged");
    let before = fx.state.lifecycle(REQUEST_ID).unwrap().unwrap();
    assert_eq!(
        before.collection,
        workloop_core::lifecycle_evidence::CollectionEvidence::Acknowledged {
            collection_id,
            collection_digest: digest,
        }
    );

    let late = issue_v2(
        &fx.service,
        &body,
        "op-collect-late",
        OperationKind::Collect,
        json!({"stop_proof_receipt": stopped.receipt_digest}),
    )
    .expect("late collect");
    assert_eq!(
        late.result["status"], "unknown",
        "reclaimed bodies answer the late collect unknown"
    );
    let after = fx.state.lifecycle(REQUEST_ID).unwrap().unwrap();
    assert_eq!(
        after, before,
        "a late collect failure/unknown never overwrites acknowledged evidence"
    );
}

/// #888 shadow: a retention sweep over a record left `collected` by a
/// torn acknowledgement tail (lifecycle already Acknowledged) must not
/// overwrite acknowledged collection identity/digest with Reclaimed.
#[test]
fn late_retention_reclaim_after_torn_ack_keeps_acknowledged_lifecycle_evidence() {
    let fx = fixture("lifecycle-reclaim-after-ack");
    let (collected, _proof) = drive_to_collected(&fx, br#"{"stage":"settle"}"#);
    assert_eq!(collected.result["status"], "collected");
    let collection_id = collected.result["collection_id"]
        .as_str()
        .unwrap()
        .to_string();
    let collection_digest = collected.result["collection_digest"]
        .as_str()
        .unwrap()
        .to_string();
    let ack = issue(
        &fx.service,
        "op-ack",
        OperationKind::Acknowledge,
        json!({"collection_id": collection_id, "collection_digest": collection_digest}),
    )
    .expect("ack");
    assert_eq!(ack.result["status"], "acknowledged");
    let acked = fx.state.lifecycle(REQUEST_ID).unwrap().unwrap();
    assert_eq!(
        acked.collection,
        workloop_core::lifecycle_evidence::CollectionEvidence::Acknowledged {
            collection_id,
            collection_digest,
        }
    );

    // Simulate op_acknowledge's best-effort request-state write failing:
    // the durable record stays `collected` for the retention sweep while
    // lifecycle evidence has already advanced to Acknowledged.
    let mut record = fx.state.request(REQUEST_ID).unwrap().unwrap();
    record.state = "collected".into();
    fx.state.put_request(&record).unwrap();
    let mut collection = fx.state.collection(REQUEST_ID).unwrap().unwrap();
    collection.collected_at_unix_seconds = now_seconds() - 90_000;
    fx.state.put_collection(REQUEST_ID, &collection).unwrap();
    let _ = issue(
        &fx.service,
        "op-observe-retention",
        OperationKind::Observe,
        json!({}),
    )
    .expect("retention sweep observe");
    let after = fx.state.lifecycle(REQUEST_ID).unwrap().unwrap();
    assert_eq!(
        after, acked,
        "a late retention sweep must not overwrite acknowledged collection evidence"
    );
}

/// #888 shadow: retention reclamation writes lifecycle evidence once,
/// and late collect attempts after reclamation/acknowledgement cannot
/// regress the settled collection outcome.
#[test]
fn reclaimed_collection_is_idempotent_and_not_regressed_by_late_collect() {
    let fx = fixture("lifecycle-reclaim-idempotent");
    let request_dir = fx.state.request_path(REQUEST_ID);
    let (collected, proof) = drive_to_collected(&fx, br#"{"stage":"settle"}"#);
    assert_eq!(collected.result["status"], "collected");
    let collection_id = collected.result["collection_id"]
        .as_str()
        .unwrap()
        .to_string();
    let digest = collected.result["collection_digest"]
        .as_str()
        .unwrap()
        .to_string();

    let mut collection = fx.state.collection(REQUEST_ID).unwrap().unwrap();
    collection.collected_at_unix_seconds = now_seconds() - 90_000;
    fx.state.put_collection(REQUEST_ID, &collection).unwrap();
    let _ = issue(
        &fx.service,
        "op-observe-retention-1",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");
    assert!(!request_dir.join("out").exists());
    let first = fx.state.lifecycle(REQUEST_ID).unwrap().unwrap();
    assert_eq!(
        first.collection,
        workloop_core::lifecycle_evidence::CollectionEvidence::Reclaimed {
            collection_id: Some(collection_id.clone()),
            reason: "retention_expired".into(),
        }
    );
    assert_eq!(
        first.phase,
        workloop_core::lifecycle_evidence::LifecyclePhase::Collected
    );

    // A later ticker sweep over the same already-reclaimed state must
    // not rewrite lifecycle.json or advance the revision.
    std::thread::sleep(std::time::Duration::from_millis(1100));
    let _ = issue(
        &fx.service,
        "op-observe-retention-2",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");
    let second = fx.state.lifecycle(REQUEST_ID).unwrap().unwrap();
    assert_eq!(
        second, first,
        "repeated retention sweeps must be idempotent, not rewrite forever"
    );

    // Late collect after reclamation must not overwrite Reclaimed.
    let late = issue(
        &fx.service,
        "op-collect-after-reclaim",
        OperationKind::Collect,
        json!({"stop_proof_receipt": proof}),
    )
    .expect("late collect");
    assert_eq!(late.result["status"], "unknown");
    let after_late = fx.state.lifecycle(REQUEST_ID).unwrap().unwrap();
    assert_eq!(after_late, first);

    let ack = issue(
        &fx.service,
        "op-ack",
        OperationKind::Acknowledge,
        json!({"collection_id": collection_id, "collection_digest": digest}),
    )
    .expect("ack");
    assert_eq!(ack.result["status"], "acknowledged");
    let acked = fx.state.lifecycle(REQUEST_ID).unwrap().unwrap();
    assert_eq!(
        acked.phase,
        workloop_core::lifecycle_evidence::LifecyclePhase::Acknowledged
    );
    assert_eq!(acked.collection, first.collection);

    // A late collect after acknowledgement cannot regress the phase or
    // collection either.
    let late_after_ack = issue(
        &fx.service,
        "op-collect-after-ack",
        OperationKind::Collect,
        json!({"stop_proof_receipt": proof}),
    )
    .expect("late collect after ack");
    assert_eq!(late_after_ack.result["status"], "unknown");
    let unchanged = fx.state.lifecycle(REQUEST_ID).unwrap().unwrap();
    assert_eq!(unchanged, acked);
}

/// #888 shadow: an observe during stop escalation must not regress a
/// Stopping lifecycle back to Running or append RunningObserved after
/// StopRequested.
#[test]
fn observe_during_stop_escalation_keeps_stopping_lifecycle_phase() {
    let fx = fixture("lifecycle-stop-observe");
    let deadline = now_seconds() + 3600;
    let body = v2_request_body(&"0".repeat(40));
    let mut config = launch_config(deadline);
    config["stop_grace_ms"] = json!(50);
    let prepared = lifecycle_prepare(&fx, &body, "op-prepare", &config);
    fx.port.push_plan(SpawnPlan::Resident);
    let started = lifecycle_start(&fx, &body, "op-start", &config, &prepared);
    assert_eq!(started.result["status"], "started");
    let leader = fx.port.spawned()[0].pid;
    fx.port.set_survives_signal(leader, true);

    let stop = issue_v2(
        &fx.service,
        &body,
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("request stop");
    assert_eq!(stop.result["status"], "stop_requested");
    let stopping = fx.state.lifecycle(REQUEST_ID).unwrap().unwrap();
    assert_eq!(
        stopping.phase,
        workloop_core::lifecycle_evidence::LifecyclePhase::Stopping
    );

    let observed = issue_v2(
        &fx.service,
        &body,
        "op-observe",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");
    assert_eq!(observed.result["status"], "running");
    let after = fx.state.lifecycle(REQUEST_ID).unwrap().unwrap();
    assert_eq!(
        after.phase,
        workloop_core::lifecycle_evidence::LifecyclePhase::Stopping,
        "an observe during stop escalation must not regress Stopping to Running"
    );
    assert_eq!(after.interruption, stopping.interruption);
    let kinds: Vec<_> = after.milestones.iter().map(|m| m.kind).collect();
    let stop_idx = kinds
        .iter()
        .rposition(|k| {
            *k == workloop_core::lifecycle_evidence::LifecycleMilestoneKind::StopRequested
        })
        .expect("StopRequested milestone settled");
    assert!(
        !kinds[stop_idx + 1..]
            .contains(&workloop_core::lifecycle_evidence::LifecycleMilestoneKind::RunningObserved),
        "RunningObserved must never follow StopRequested: {kinds:?}"
    );
}

/// #888 shadow: a known_not_started launch already settled the Refused
/// phase; a later stopping of the prepared residue records its durable
/// stop proof but must not overwrite the Refused lifecycle evidence.
#[test]
fn refused_launch_stays_refused_after_stop_proof() {
    let fx = fixture("lifecycle-refused-stop");
    let deadline = now_seconds() + 3600;
    let body = v2_request_body(&"0".repeat(40));
    let config = launch_config(deadline);
    let prepared = lifecycle_prepare(&fx, &body, "op-prepare", &config);
    fx.port.push_plan(SpawnPlan::Refused {
        reason: "no capacity".into(),
    });
    let refused = lifecycle_start(&fx, &body, "op-start-1", &config, &prepared);
    assert_eq!(refused.result["status"], "known_not_started");
    let before = fx.state.lifecycle(REQUEST_ID).unwrap().unwrap();
    assert_eq!(
        before.phase,
        workloop_core::lifecycle_evidence::LifecyclePhase::Refused
    );

    let stop = issue_v2(
        &fx.service,
        &body,
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("request stop after refusal");
    assert_eq!(stop.result["status"], "stopped");
    let after = fx.state.lifecycle(REQUEST_ID).unwrap().unwrap();
    assert_eq!(
        after.phase,
        workloop_core::lifecycle_evidence::LifecyclePhase::Refused,
        "a stop proof over a refused launch must not regress Refused to Stopped"
    );
    assert!(!after.milestones.iter().any(|m| {
        m.kind == workloop_core::lifecycle_evidence::LifecycleMilestoneKind::StopProofCommitted
    }));
    let before_collect = after.clone();
    let collect = issue_v2(
        &fx.service,
        &body,
        "op-collect-after-refused",
        OperationKind::Collect,
        json!({"stop_proof_receipt": stop.receipt_digest}),
    )
    .expect("collect after refused");
    let collect_status = collect.result["status"].as_str().unwrap_or("unknown");
    assert!(
        matches!(
            collect_status,
            "collected" | "incomplete" | "invalid" | "unknown" | "refused"
        ),
        "collect answers its closed status vocabulary: {collect_status}"
    );
    let after_collect = fx.state.lifecycle(REQUEST_ID).unwrap().unwrap();
    assert_eq!(
        after_collect, before_collect,
        "late collection outcomes never mutate a launch-refused lifecycle record"
    );
}

// ---------------------------------------------------------------------
// Replay and fencing
// ---------------------------------------------------------------------

#[test]
fn identical_replay_returns_the_stored_receipt_bytes() {
    let fx = fixture("replay");
    let deadline = now_seconds() + 3600;
    let config = launch_config(deadline);
    let command = ExecutorCommandV1::new(
        identity(&fx.service),
        "op-prepare",
        OperationKind::Prepare,
        prepare_payload(&config),
    )
    .expect("command");

    let first = issue_raw(&fx.service, &command).expect("first receipt");
    let replayed = issue_raw(&fx.service, &command).expect("replay receipt");
    assert_eq!(first, replayed, "the stored receipt replays byte-for-byte");
}

#[test]
fn same_operation_id_with_different_bytes_conflicts() {
    let fx = fixture("conflict");
    let deadline = now_seconds() + 3600;
    let mut config = launch_config(deadline);
    let first = ExecutorCommandV1::new(
        identity(&fx.service),
        "op-prepare",
        OperationKind::Prepare,
        prepare_payload(&config),
    )
    .expect("command");
    let receipt = issue_command(&fx.service, &first).expect("receipt");
    assert_eq!(receipt.result["status"], "prepared");

    config["stop_grace_ms"] = json!(999);
    let different = ExecutorCommandV1::new(
        identity(&fx.service),
        "op-prepare",
        OperationKind::Prepare,
        prepare_payload(&config),
    )
    .expect("command");
    let receipt = issue_command(&fx.service, &different).expect("receipt");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "conflicting_replay");
}

#[test]
fn durable_stop_intent_refuses_a_late_start() {
    let fx = fixture("stop-intent");
    let deadline = now_seconds() + 3600;
    let receipt = prepare(&fx.service, "op-prepare", deadline);
    assert_eq!(receipt.result["status"], "prepared");

    // A stop on a never-started request is terminal proof, not an
    // unknown: `prepared` plus the durable intent the stop itself
    // committed can never produce a writer, so the answer is the
    // bound `stopped` proof that closes the residue (#756).
    let receipt = issue(
        &fx.service,
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("stop");
    assert_eq!(receipt.result["status"], "stopped");
    assert_eq!(
        receipt.result["proof"]["incarnation_id"],
        fx.service.incarnation()
    );
    assert_eq!(receipt.result["proof"]["manner"], "never_started");

    let record = fx.state.request(REQUEST_ID).expect("read").expect("record");
    assert_eq!(record.state, "stopped");

    let receipt = start(&fx.service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(fx.port.spawn_calls(), 0);
}

/// The never-started proof is durable evidence: a later `observe`
/// replays it verbatim under the bound incarnation — the
/// coordinator's terminal-adoption path reads it like any `stopped`
/// receipt (#756).
#[test]
fn an_observe_replays_the_never_started_proof() {
    let fx = fixture("stop-intent-observe");
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    let receipt = issue(
        &fx.service,
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("stop");
    assert_eq!(receipt.result["status"], "stopped");

    let receipt =
        issue(&fx.service, "op-observe", OperationKind::Observe, json!({})).expect("observe");
    assert_eq!(receipt.result["status"], "stopped");
    assert_eq!(receipt.result["proof"]["manner"], "never_started");
    assert_eq!(
        receipt.result["proof"]["incarnation_id"],
        fx.service.incarnation()
    );
    assert_eq!(fx.port.spawn_calls(), 0);
}

#[test]
fn concurrent_invocation_refuses_the_single_slot() {
    let fx = fixture("one-slot");
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start(&fx.service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "started");

    // A second request binding to the live incarnation prepares fine…
    let config = launch_config(deadline);
    let other_identity = ExecutorIdentity {
        request_id: "e-9:inv:9".into(),
        invocation_id: "inv-42".into(),
        request_digest: sha256_hex("taisan.test.request", b"other"),
        ..identity(&fx.service)
    };
    let prepare2 = ExecutorCommandV1::new(
        other_identity.clone(),
        "op-prepare-2",
        OperationKind::Prepare,
        prepare_payload(&config),
    )
    .expect("command");
    let receipt = issue_command(&fx.service, &prepare2).expect("receipt");
    assert_eq!(receipt.result["status"], "prepared");

    // …but its start cannot occupy the taken slot.
    fx.port.push_plan(SpawnPlan::Resident);
    let start2 = ExecutorCommandV1::new(
        other_identity,
        "op-start-2",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &sha256_hex("taisan.test.request", b"other")[..16]),
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("command");
    let receipt = issue_command(&fx.service, &start2).expect("receipt");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "limit_exceeded");
    assert_eq!(fx.port.spawn_calls(), 1);
}

/// A `refused:limit_exceeded` start answer is the slot's transient
/// busy status (docs/remote-executor.md §2.3), never the operation's
/// verdict: it is not sealed on the operation, the request record
/// stays `prepared`, and replaying the same command re-runs
/// admission — the start admits once the slot frees, where a stored
/// busy answer could only ever replay `refused`.
#[test]
fn a_busy_start_answer_is_transient_and_re_admitted() {
    let fx = fixture("busy-start");
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start(&fx.service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "started");

    // A second request prepares fine; its start meets the taken slot.
    let config = launch_config(deadline);
    let other_identity = ExecutorIdentity {
        request_id: "e-9:inv:9".into(),
        invocation_id: "inv-42".into(),
        request_digest: sha256_hex("taisan.test.request", b"other"),
        ..identity(&fx.service)
    };
    let prepare2 = ExecutorCommandV1::new(
        other_identity.clone(),
        "op-prepare-2",
        OperationKind::Prepare,
        prepare_payload(&config),
    )
    .expect("command");
    let receipt = issue_command(&fx.service, &prepare2).expect("receipt");
    assert_eq!(receipt.result["status"], "prepared");
    let start2 = ExecutorCommandV1::new(
        other_identity,
        "op-start-2",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &sha256_hex("taisan.test.request", b"other")[..16]),
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("command");
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = issue_command(&fx.service, &start2).expect("receipt");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "limit_exceeded");

    // The busy answer was never sealed: the operation stands
    // unanswered and the staged launch is retained — the record stays
    // `prepared` for the admission a replay re-runs.
    let op = fx
        .state
        .operation("e-9:inv:9", "op-start-2")
        .expect("read")
        .expect("op record");
    assert!(
        op.receipt_body_b64.is_none(),
        "a transient answer is never stored"
    );
    let record = fx
        .state
        .request("e-9:inv:9")
        .expect("read")
        .expect("record");
    assert_eq!(record.state, "prepared");

    // While the slot stays taken, the identical command re-derives
    // the busy answer — admission runs, not a receipt lookup.
    let receipt = issue_command(&fx.service, &start2).expect("receipt");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "limit_exceeded");
    assert_eq!(fx.port.spawn_calls(), 1);

    // Once the slot frees, the same bytes admit.
    let receipt = issue(
        &fx.service,
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("stop");
    assert_eq!(receipt.result["status"], "stopped");
    let receipt = issue_command(&fx.service, &start2).expect("receipt");
    assert_eq!(
        receipt.result["status"], "started",
        "the replayed start re-ran admission and admitted"
    );
}

#[test]
fn a_corrupt_binding_record_fails_the_slot_check_closed() {
    let fx = fixture("corrupt-slot");
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);

    // One unreadable binding record aborts the slot-check scan; the
    // start must refuse rather than let a second Invocation slip past
    // the execution-slot bound.
    let corrupt = fx.state.request_path("corrupt-request");
    std::fs::create_dir_all(&corrupt).expect("corrupt dir");
    std::fs::write(corrupt.join("binding.json"), b"{ not json").expect("corrupt");

    let config = launch_config(deadline);
    let receipt = issue(
        &fx.service,
        "op-start",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &request_digest()[..16]),
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("receipt");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "unavailable");
    assert_eq!(fx.port.spawn_calls(), 0);
}

// ---------------------------------------------------------------------
// Bounded concurrent invocations (#696)
// ---------------------------------------------------------------------

/// A fixture endpoint admitting `limit` concurrent live request
/// records — Worker and `verify-task/1` share the one slot pool.
fn slotted_fixture(name: &str, limit: u32) -> Fixture {
    let dir = test_dir(name);
    write_credentials(&dir);
    let mut config = endpoint_config(&dir);
    config.max_concurrent_invocations = limit;
    let port = ScriptedProcessControl::new();
    port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let service =
        ExecutorService::boot_with_port(config, Arc::new(port.clone())).expect("service boots");
    let state = EndpointState::open(dir.join("state")).expect("state");
    Fixture {
        service,
        port,
        _dir: dir,
        state,
    }
}

/// A second request's identity over one session — the request and
/// Invocation ids plus the digest of its own request body.
fn peer_identity(
    service: &ExecutorService,
    request_id: &str,
    invocation_id: &str,
    body_seed: &[u8],
) -> ExecutorIdentity {
    ExecutorIdentity {
        request_id: request_id.into(),
        invocation_id: invocation_id.into(),
        request_digest: sha256_hex("taisan.test.request", body_seed),
        ..identity(service)
    }
}

fn prepare_peer(
    service: &ExecutorService,
    identity: &ExecutorIdentity,
    op: &str,
    deadline: i64,
) -> ExecutorReceiptV1 {
    let command = ExecutorCommandV1::new(
        identity.clone(),
        op,
        OperationKind::Prepare,
        prepare_payload(&launch_config(deadline)),
    )
    .expect("command");
    issue_command(service, &command).expect("prepare receipt")
}

fn start_peer(
    service: &ExecutorService,
    identity: &ExecutorIdentity,
    body_seed: &[u8],
    op: &str,
    deadline: i64,
) -> ExecutorReceiptV1 {
    let command = ExecutorCommandV1::new(
        identity.clone(),
        op,
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &sha256_hex("taisan.test.request", body_seed)[..16]),
            "launch_config_digest": launch_config_digest_of(&launch_config(deadline)),
        }),
    )
    .expect("command");
    issue_command(service, &command).expect("start receipt")
}

/// With `max_concurrent_invocations = 2` two requests hold live
/// records at once — each under its own request directory — while a
/// third start meets the saturated bound with the slot-scoped
/// `limit_exceeded` answer (#696).
#[test]
fn two_invocations_share_the_endpoint_under_a_configured_limit() {
    let fx = slotted_fixture("two-slots", 2);
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start(&fx.service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "started");

    let peer1 = peer_identity(&fx.service, "e-9:inv:9", "inv-42", b"peer-one");
    let receipt = prepare_peer(&fx.service, &peer1, "op-prepare-2", deadline);
    assert_eq!(receipt.result["status"], "prepared");
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start_peer(&fx.service, &peer1, b"peer-one", "op-start-2", deadline);
    assert_eq!(
        receipt.result["status"], "started",
        "the second slot admits the peer: {}",
        receipt.result
    );
    assert_eq!(fx.port.spawn_calls(), 2);
    // Each live record keeps its own workspace and out directories.
    let request_dirs: Vec<PathBuf> = ["e-7:inv:2", "e-9:inv:9"]
        .iter()
        .map(|r| fx.state.request_path(r))
        .collect();
    assert!(request_dirs[0] != request_dirs[1]);

    // The third contender meets the saturated bound — slot-scoped,
    // distinguishable from any other `limit_exceeded`.
    let peer2 = peer_identity(&fx.service, "e-10:inv:10", "inv-43", b"peer-two");
    let receipt = prepare_peer(&fx.service, &peer2, "op-prepare-3", deadline);
    assert_eq!(receipt.result["status"], "prepared");
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start_peer(&fx.service, &peer2, b"peer-two", "op-start-3", deadline);
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "limit_exceeded");
    assert_eq!(
        receipt.result["limit_scope"], "execution_slots",
        "slot saturation is distinguishable from other limit_exceeded refusals"
    );
    assert_eq!(fx.port.spawn_calls(), 2);
}

/// The slot pool is shared across task kinds (#696): under the bound
/// a Worker request and a `verify-task/1` run hold live records at
/// once — a third request of either kind meets the saturated bound.
#[test]
fn a_worker_and_a_verify_run_share_the_slot_pool() {
    let dir = test_dir("worker-verify-pool");
    write_credentials(&dir);
    let mut config = verify_endpoint_config(&dir);
    config.max_concurrent_invocations = 2;
    let (service, port, _state) = verify_fixture(&dir, config);
    let deadline = now_seconds() + 3600;

    // A Worker request takes one slot.
    let _ = prepare(&service, "op-prepare", deadline);
    port.push_plan(SpawnPlan::Resident);
    let receipt = start(&service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "started");

    // A verify task takes the other.
    let (produced, bundle) = source_bundle(&dir, "verify-source");
    let task_bytes = verify_task_body(
        VERIFY_ARTIFACT,
        "",
        &produced,
        vec![vec!["cargo".to_string(), "test".to_string()]],
        vec![],
    );
    let verify_config = verify_launch_config(deadline);
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-verify-prepare",
        OperationKind::Prepare,
        verify_prepare_payload(&task_bytes, &bundle, &verify_config),
    )
    .expect("verify prepare");
    assert_eq!(receipt.result["status"], "prepared");
    let prepared_id = receipt.result["prepared_id"].clone();
    port.push_plan(SpawnPlan::Resident);
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-verify-start",
        OperationKind::Start,
        json!({
            "prepared_id": prepared_id,
            "launch_config_digest": launch_config_digest_of(&verify_config),
        }),
    )
    .expect("verify start");
    assert_eq!(
        receipt.result["status"], "started",
        "the verify run shares the bounded pool: {}",
        receipt.result
    );
    assert_eq!(port.spawn_calls(), 2);

    // A third start of either kind meets the saturated bound.
    let peer = peer_identity(&service, "e-9:inv:9", "inv-42", b"peer-three");
    let receipt = prepare_peer(&service, &peer, "op-prepare-3", deadline);
    assert_eq!(receipt.result["status"], "prepared");
    port.push_plan(SpawnPlan::Resident);
    let receipt = start_peer(&service, &peer, b"peer-three", "op-start-3", deadline);
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "limit_exceeded");
    assert_eq!(receipt.result["limit_scope"], "execution_slots");
    assert_eq!(port.spawn_calls(), 2);
}

/// A recorded start verdict `refused`/`limit_exceeded` naming a bound
/// other than `execution_slots` is durable — contract §4 scopes the
/// transient busy answer to the execution-slot bound alone: the
/// replay fence returns the sealed receipt verbatim instead of
/// re-running admission over it (#696 review).
#[test]
fn a_foreign_scope_refusal_replays_its_sealed_verdict() {
    let fx = fixture("foreign-scope-verdict");
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    let command = ExecutorCommandV1::new(
        identity(&fx.service),
        "op-start",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &request_digest()[..16]),
            "launch_config_digest": launch_config_digest_of(&launch_config(deadline)),
        }),
    )
    .expect("command");

    // The durable verdict a bound other than the execution slots
    // seals on the recorded operation.
    let verdict = ExecutorReceiptV1::new(
        identity(&fx.service),
        fx.service.incarnation().to_string(),
        command.operation_id.clone(),
        command.operation_kind,
        command.payload_digest.clone(),
        command.command_digest.clone(),
        json!({
            "status": "refused",
            "reason": "limit_exceeded",
            "limit_scope": "verify_task_bytes"
        }),
    )
    .expect("verdict");
    let verdict_bytes = verdict.to_canonical_bytes().expect("verdict bytes");
    fx.state
        .put_operation(
            &command.request_id,
            &workloop_executor::state::OpRecord {
                operation_id: command.operation_id.clone(),
                operation_kind: command.operation_kind.as_str().into(),
                command_body_b64: workloop_executor::auth::base64_nopad_encode(
                    &command.to_canonical_bytes().expect("command bytes"),
                ),
                command_digest: command.command_digest.clone(),
                receipt_body_b64: Some(workloop_executor::auth::base64_nopad_encode(
                    &verdict_bytes,
                )),
                receipt_digest: Some(verdict.receipt_digest.clone()),
            },
        )
        .expect("seed the recorded verdict");

    // The identical command replays the sealed verdict byte-for-byte —
    // admission never re-runs over a durable refusal and no spawn is
    // spent.
    let bytes = issue_raw(&fx.service, &command).expect("receipt");
    assert_eq!(
        bytes, verdict_bytes,
        "a foreign-scope refusal is the operation's verdict — replayed verbatim"
    );
    assert_eq!(fx.port.spawn_calls(), 0);
}

/// A `prepared` record whose stored start receipt is an ambiguous
/// durable refusal — a foreign-scope `limit_exceeded` verdict (contract
/// §4.1's fail-closed rows) — occupies an execution slot: the
/// coordinator probe counts it possibly-live, so the endpoint refuses a
/// peer start with the slot-scoped saturation answer instead of
/// admitting over it (#696 review).
#[test]
fn an_ambiguous_stored_start_refusal_holds_the_endpoint_slot() {
    let fx = fixture("ambiguous-refusal-slot");
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    seed_start_receipt(
        &fx,
        "op-start",
        Some(json!({
            "status": "refused",
            "reason": "limit_exceeded",
            "limit_scope": "verify_task_bytes"
        })),
    );
    // A later transient saturation receipt must not release the slot
    // the earlier ambiguous verdict holds.
    seed_start_receipt(
        &fx,
        "op-start-2-z",
        Some(json!({
            "status": "refused",
            "reason": "limit_exceeded",
            "limit_scope": "execution_slots"
        })),
    );

    // A peer's start meets the occupied slot — the record is durable
    // and possibly-live, so admission refuses rather than spawning a
    // second Invocation over it.
    let peer = peer_identity(&fx.service, "e-9:inv:9", "inv-42", b"peer-one");
    let _ = prepare_peer(&fx.service, &peer, "op-prepare-2", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start_peer(&fx.service, &peer, b"peer-one", "op-start-2", deadline);
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "limit_exceeded");
    assert_eq!(receipt.result["limit_scope"], "execution_slots");
    assert_eq!(fx.port.spawn_calls(), 0);
}

/// Seed one recorded start operation on a prepared request: `result`
/// seals a receipt with that result; `None` seals a receipt body that
/// cannot decode (the corrupt shape the occupancy scan fails closed
/// over).
fn seed_start_receipt(fx: &Fixture, op: &str, result: Option<serde_json::Value>) {
    let deadline = now_seconds() + 3600;
    let command = ExecutorCommandV1::new(
        identity(&fx.service),
        op,
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &request_digest()[..16]),
            "launch_config_digest": launch_config_digest_of(&launch_config(deadline)),
        }),
    )
    .expect("command");
    let receipt_body = match result {
        Some(result) => {
            let verdict = ExecutorReceiptV1::new(
                identity(&fx.service),
                fx.service.incarnation().to_string(),
                command.operation_id.clone(),
                command.operation_kind,
                command.payload_digest.clone(),
                command.command_digest.clone(),
                result,
            )
            .expect("verdict");
            Some((
                workloop_executor::auth::base64_nopad_encode(
                    &verdict.to_canonical_bytes().expect("verdict bytes"),
                ),
                verdict.receipt_digest.clone(),
            ))
        }
        None => Some(("!!!not-base64!!!".into(), "digest".into())),
    };
    fx.state
        .put_operation(
            &command.request_id,
            &OpRecord {
                operation_id: command.operation_id.clone(),
                operation_kind: command.operation_kind.as_str().into(),
                command_body_b64: workloop_executor::auth::base64_nopad_encode(
                    &command.to_canonical_bytes().expect("command bytes"),
                ),
                command_digest: command.command_digest.clone(),
                receipt_body_b64: receipt_body.as_ref().map(|(body, _)| body.clone()),
                receipt_digest: receipt_body.map(|(_, digest)| digest),
            },
        )
        .expect("seed the recorded start receipt");
}

/// A fresh start operation id for a prepared request whose prior start
/// carries an ambiguous durable refusal (a foreign-scope
/// `limit_exceeded` verdict) returns the recorded verdict verbatim and
/// never re-runs admission over it — no second process is created. The
/// scan covers every receipt-bearing start operation, so the verdict
/// is answered even when a lexicographically later receipt (here the
/// transient saturation shape) exists (contract §4 one-start slot,
/// §4.1 never-re-admit rows, #696 review).
#[test]
fn a_fresh_start_id_replays_an_ambiguous_durable_refusal() {
    let fx = fixture("fresh-start-ambiguous");
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    seed_start_receipt(
        &fx,
        "op-start",
        Some(json!({
            "status": "refused",
            "reason": "limit_exceeded",
            "limit_scope": "verify_task_bytes"
        })),
    );
    // A later transient saturation receipt must not hide the earlier
    // ambiguous verdict.
    seed_start_receipt(
        &fx,
        "op-start-2-z",
        Some(json!({
            "status": "refused",
            "reason": "limit_exceeded",
            "limit_scope": "execution_slots"
        })),
    );

    // A fresh start id answers the recorded verdict verbatim — no
    // admission re-run, no spawn.
    let fresh = ExecutorCommandV1::new(
        identity(&fx.service),
        "op-start-3",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &request_digest()[..16]),
            "launch_config_digest": launch_config_digest_of(&launch_config(deadline)),
        }),
    )
    .expect("command");
    let receipt = issue_command(&fx.service, &fresh).expect("receipt");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "limit_exceeded");
    assert_eq!(
        receipt.result["limit_scope"], "verify_task_bytes",
        "the earlier ambiguous verdict answers verbatim"
    );
    assert_eq!(fx.port.spawn_calls(), 0);
}

/// A corrupt receipt anywhere in the start ledger fails the fresh
/// start id closed to `unknown` — never the ambiguous verdict, never a
/// re-admission (#696 review).
#[test]
fn a_corrupt_start_receipt_answers_a_fresh_start_id_unknown() {
    let fx = fixture("corrupt-fresh-start");
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    seed_start_receipt(
        &fx,
        "op-start",
        Some(json!({
            "status": "refused",
            "reason": "limit_exceeded",
            "limit_scope": "verify_task_bytes"
        })),
    );
    seed_start_receipt(&fx, "op-start-2-z", None);

    let fresh = ExecutorCommandV1::new(
        identity(&fx.service),
        "op-start-3",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &request_digest()[..16]),
            "launch_config_digest": launch_config_digest_of(&launch_config(deadline)),
        }),
    )
    .expect("command");
    let receipt = issue_command(&fx.service, &fresh).expect("receipt");
    assert_eq!(receipt.result["status"], "unknown");
    assert_eq!(receipt.result["reason"], "unavailable");
    assert_eq!(fx.port.spawn_calls(), 0);
}

/// A prepared record whose stored start receipt cannot decode is
/// corrupt — the occupancy scan fails closed: a peer start is refused
/// with the slot-scoped saturation answer, never admitted over an
/// unproven writer (#696 review).
#[test]
fn a_corrupt_stored_start_receipt_holds_the_endpoint_slot_fail_closed() {
    let fx = fixture("corrupt-receipt-slot");
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    // A transient saturation receipt alone would release the slot; the
    // later corrupt receipt fails it closed.
    seed_start_receipt(
        &fx,
        "op-start",
        Some(json!({
            "status": "refused",
            "reason": "limit_exceeded",
            "limit_scope": "execution_slots"
        })),
    );
    seed_start_receipt(&fx, "op-start-2-z", None);

    let peer = peer_identity(&fx.service, "e-9:inv:9", "inv-42", b"peer-one");
    let _ = prepare_peer(&fx.service, &peer, "op-prepare-2", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start_peer(&fx.service, &peer, b"peer-one", "op-start-2", deadline);
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "limit_exceeded");
    assert_eq!(receipt.result["limit_scope"], "execution_slots");
    assert_eq!(fx.port.spawn_calls(), 0);
}

/// Concurrent arrivals cannot exceed the configured bound (#696):
/// admission (occupancy scan plus the `live_unknown` commit) is
/// serialized on the service lock, so racing starts admit at most
/// the configured slots.
#[test]
fn concurrent_starts_cannot_exceed_the_configured_limit() {
    let fx = slotted_fixture("racing-starts", 2);
    let deadline = now_seconds() + 3600;
    let service = Arc::new(fx.service);

    let identities: Vec<ExecutorIdentity> = (0..3)
        .map(|i| {
            let seed = format!("race-{i}").into_bytes();
            let identity = peer_identity(
                &service,
                &format!("e-{i}:inv:{i}"),
                &format!("inv-race-{i}"),
                &seed,
            );
            let receipt = prepare_peer(&service, &identity, &format!("op-prepare-{i}"), deadline);
            assert_eq!(receipt.result["status"], "prepared");
            identity
        })
        .collect();
    // Every start races on a Resident plan — the scripted port never
    // runs out of plans mid-race.
    fx.port.push_plan(SpawnPlan::Resident);
    fx.port.push_plan(SpawnPlan::Resident);
    fx.port.push_plan(SpawnPlan::Resident);

    let mut outcomes = Vec::new();
    std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for (i, identity) in identities.iter().enumerate() {
            let service = Arc::clone(&service);
            let seed = format!("race-{i}").into_bytes();
            let op = format!("op-start-{i}");
            handles.push(scope.spawn(move || start_peer(&service, identity, &seed, &op, deadline)));
        }
        for handle in handles {
            outcomes.push(handle.join().expect("start thread"));
        }
    });

    let started = outcomes
        .iter()
        .filter(|r| r.result["status"] == "started")
        .count();
    let refused = outcomes
        .iter()
        .filter(|r| r.result["status"] == "refused" && r.result["reason"] == "limit_exceeded")
        .count();
    assert_eq!(started, 2, "exactly the bound admits: {outcomes:?}");
    assert_eq!(refused, 1, "the loser meets slot saturation: {outcomes:?}");
    assert_eq!(fx.port.spawn_calls(), 2);
}

/// An unproven launch outcome (`live_unknown` — the durable start
/// intent whose spawn answer was never proven) still occupies its
/// slot under the bound (#696): occupancy counts durable state, not
/// answered receipts.
#[test]
fn an_unproven_start_holds_its_slot_under_the_bound() {
    let fx = slotted_fixture("unproven-slot", 2);
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Unknown {
        reason: "spawn outcome lost".into(),
    });
    let receipt = start(&fx.service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "unknown");
    assert_eq!(
        fx.state.request(REQUEST_ID).unwrap().unwrap().state,
        "live_unknown",
        "the durable start intent stands unproven"
    );

    // The unproven record counts: one slot is gone, one remains.
    let peer1 = peer_identity(&fx.service, "e-9:inv:9", "inv-42", b"peer-one");
    let _ = prepare_peer(&fx.service, &peer1, "op-prepare-2", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start_peer(&fx.service, &peer1, b"peer-one", "op-start-2", deadline);
    assert_eq!(receipt.result["status"], "started");
    let peer2 = peer_identity(&fx.service, "e-10:inv:10", "inv-43", b"peer-two");
    let _ = prepare_peer(&fx.service, &peer2, "op-prepare-3", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start_peer(&fx.service, &peer2, b"peer-two", "op-start-3", deadline);
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "limit_exceeded");
    assert_eq!(fx.port.spawn_calls(), 2);
}

/// A restart changes the incarnation, never the occupancy (#696): a
/// record bound to the previous boot that still reads live counts
/// against the new incarnation's slots — the same fail-closed
/// reading the coordinator's probe holds.
#[test]
fn a_restart_counts_the_prior_incarnations_live_record() {
    let dir = test_dir("restart-occupancy");
    write_credentials(&dir);
    let mut config = endpoint_config(&dir);
    config.max_concurrent_invocations = 2;
    let port = ScriptedProcessControl::new();
    port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let service = ExecutorService::boot_with_port(config.clone(), Arc::new(port.clone()))
        .expect("service boots");
    let deadline = now_seconds() + 3600;

    let _ = prepare(&service, "op-prepare", deadline);
    port.push_plan(SpawnPlan::Resident);
    let receipt = start(&service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "started");
    let first_incarnation = service.incarnation().to_string();
    drop(service);

    // The new incarnation inherits the live record: one slot stays
    // taken, the other still admits — the bound degrades, never
    // silently opens.
    let service2 =
        ExecutorService::boot_with_port(config, Arc::new(port.clone())).expect("service reboots");
    assert_ne!(
        service2.incarnation(),
        first_incarnation,
        "a fresh boot mints a new incarnation"
    );
    let peer1 = peer_identity(&service2, "e-9:inv:9", "inv-42", b"peer-one");
    let _ = prepare_peer(&service2, &peer1, "op-prepare-2", deadline);
    port.push_plan(SpawnPlan::Resident);
    let receipt = start_peer(&service2, &peer1, b"peer-one", "op-start-2", deadline);
    assert_eq!(
        receipt.result["status"], "started",
        "the free slot still admits: {}",
        receipt.result
    );
    let peer2 = peer_identity(&service2, "e-10:inv:10", "inv-43", b"peer-two");
    let _ = prepare_peer(&service2, &peer2, "op-prepare-3", deadline);
    port.push_plan(SpawnPlan::Resident);
    let receipt = start_peer(&service2, &peer2, b"peer-two", "op-start-3", deadline);
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "limit_exceeded");
    assert_eq!(port.spawn_calls(), 2);
}

/// A proven stop frees exactly the holder's own slot under the bound
/// (#696): with two live records one `request_stop` admits a fresh
/// start while the other slot stays held.
#[test]
fn a_proven_stop_frees_one_slot_under_the_bound() {
    let fx = slotted_fixture("stop-frees-one", 2);
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start(&fx.service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "started");
    let peer1 = peer_identity(&fx.service, "e-9:inv:9", "inv-42", b"peer-one");
    let _ = prepare_peer(&fx.service, &peer1, "op-prepare-2", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start_peer(&fx.service, &peer1, b"peer-one", "op-start-2", deadline);
    assert_eq!(receipt.result["status"], "started");

    // The stop proof on the first request frees exactly one slot.
    let receipt = issue(
        &fx.service,
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("stop");
    assert_eq!(receipt.result["status"], "stopped");

    let peer2 = peer_identity(&fx.service, "e-10:inv:10", "inv-43", b"peer-two");
    let _ = prepare_peer(&fx.service, &peer2, "op-prepare-3", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start_peer(&fx.service, &peer2, b"peer-two", "op-start-3", deadline);
    assert_eq!(
        receipt.result["status"], "started",
        "the freed slot admits the queued start: {}",
        receipt.result
    );
    // And the bound still holds: a fourth contender is refused while
    // both slots are live again.
    let peer3 = peer_identity(&fx.service, "e-11:inv:11", "inv-44", b"peer-three");
    let _ = prepare_peer(&fx.service, &peer3, "op-prepare-4", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start_peer(&fx.service, &peer3, b"peer-three", "op-start-4", deadline);
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "limit_exceeded");
    assert_eq!(fx.port.spawn_calls(), 3);
}

/// Overlapping Invocations under the bound keep their own workspace,
/// output, credential staging, and stop/reclaim lifecycle (#696):
/// stopping and reclaiming the first request seals only its own
/// record and removes only its own bodies — the sibling's process,
/// staged credential, and lifecycle stay intact.
#[test]
fn overlapping_invocations_keep_isolated_resources_and_cleanup() {
    let fx = slotted_fixture("overlap-isolation", 2);
    let deadline = now_seconds() + 3600;
    let config = launch_config(deadline);
    let launch_digest = launch_config_digest_of(&config);

    // Request A holds slot one with its own staged credential.
    let _ = prepare(&fx.service, "op-prepare", deadline);
    let ack = fx.service.handle_credential(&CredentialDelivery::new(
        REQUEST_ID,
        INVOCATION_ID,
        &launch_digest,
        b"secret-a",
    ));
    assert_eq!(ack.status, "staged");
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start(&fx.service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "started");

    // Request B holds slot two with its own credential.
    let peer = peer_identity(&fx.service, "e-9:inv:9", "inv-42", b"peer-one");
    let _ = prepare_peer(&fx.service, &peer, "op-prepare-2", deadline);
    let ack = fx.service.handle_credential(&CredentialDelivery::new(
        "e-9:inv:9",
        "inv-42",
        &launch_digest,
        b"secret-b",
    ));
    assert_eq!(ack.status, "staged");
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start_peer(&fx.service, &peer, b"peer-one", "op-start-2", deadline);
    assert_eq!(receipt.result["status"], "started");

    let dir_a = fx.state.request_path(REQUEST_ID);
    let dir_b = fx.state.request_path("e-9:inv:9");
    assert!(dir_a != dir_b, "each Invocation has its own request dir");
    let auth_a = dir_a.join("runtime-auth");
    let auth_b = dir_b.join("runtime-auth");
    assert_eq!(std::fs::read(&auth_a).expect("a credential"), b"secret-a");
    assert_eq!(std::fs::read(&auth_b).expect("b credential"), b"secret-b");
    for (dir, marker) in [(&dir_a, "a"), (&dir_b, "b")] {
        for name in ["workspace", "out"] {
            std::fs::create_dir_all(dir.join(name)).expect("sibling dirs");
            std::fs::write(dir.join(name).join(marker), marker).expect("marker");
        }
    }

    // Stopping A proves its writer gone and frees only its slot; B's
    // record, process observation, credential, and workspace stay.
    let receipt = issue(
        &fx.service,
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("stop");
    assert_eq!(receipt.result["status"], "stopped");
    assert_eq!(
        fx.state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "stopped"
    );
    assert_eq!(
        fx.state
            .request("e-9:inv:9")
            .expect("peer request")
            .expect("peer record")
            .state,
        "started",
        "stopping one overlapping Invocation never stops its sibling"
    );
    let observe = ExecutorCommandV1::new(
        peer.clone(),
        "op-observe-2",
        OperationKind::Observe,
        json!({}),
    )
    .expect("command");
    let receipt = issue_command(&fx.service, &observe).expect("observe");
    assert_eq!(
        receipt.result["status"], "running",
        "the sibling process is still live: {}",
        receipt.result
    );

    // Reclaiming A's bodies removes only A's workspace/out/credential.
    fx.state.reclaim_bodies(REQUEST_ID).expect("reclaim a");
    assert!(!auth_a.exists(), "A's staged credential is reclaimed");
    assert!(!dir_a.join("workspace").exists());
    assert!(!dir_a.join("out").exists());
    assert_eq!(
        std::fs::read(&auth_b).expect("b credential intact"),
        b"secret-b"
    );
    assert!(dir_b.join("workspace").join("b").is_file());
    assert!(dir_b.join("out").join("b").is_file());
    assert_eq!(fx.port.spawn_calls(), 2);
}

/// The configured bound refuses zero at load (#696): a bound that
/// admits no Invocation can never be honored — it fails closed in
/// configuration, not at the first refused start.
#[test]
fn a_zero_concurrency_bound_refuses_at_load() {
    let dir = test_dir("zero-bound");
    write_credentials(&dir);
    let mut config = endpoint_config(&dir);
    config.max_concurrent_invocations = 0;
    let err = config.validate().expect_err("zero bound refuses");
    assert!(
        err.to_string().contains("max_concurrent_invocations"),
        "the refusal names the member: {err}"
    );
}

// ---------------------------------------------------------------------
// Reconnect and restart
// ---------------------------------------------------------------------

#[test]
fn reconnect_recovers_durable_state_without_reissue() {
    let dir = test_dir("reconnect");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = ScriptedProcessControl::new();
    port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let service =
        Arc::new(ExecutorService::boot_with_port(config, Arc::new(port.clone())).expect("service"));

    // Session 1: authenticate, prepare, start.
    let (mut end, client) = std::os::unix::net::UnixStream::pair().expect("pair");
    let served = {
        let service = Arc::clone(&service);
        std::thread::spawn(move || service.serve_stream(&mut end))
    };
    let mut adapter =
        RemoteExecutor::connect(client, &coordinator_binding(), now_ms()).expect("session opens");
    assert_eq!(adapter.view().bound_incarnation_id, service.incarnation());

    let deadline = now_seconds() + 3600;
    let config = launch_config(deadline);
    let receipt = adapter
        .issue(
            "op-prepare",
            OperationKind::Prepare,
            REQUEST_ID,
            INVOCATION_ID,
            &request_digest(),
            prepare_payload(&config),
        )
        .expect("prepare");
    assert_eq!(receipt.result["status"], "prepared");
    port.push_plan(SpawnPlan::Resident);
    let receipt = adapter
        .issue(
            "op-start",
            OperationKind::Start,
            REQUEST_ID,
            INVOCATION_ID,
            &request_digest(),
            json!({
                "prepared_id": format!("prep-{}", &request_digest()[..16]),
                "launch_config_digest": launch_config_digest_of(&config),
            }),
        )
        .expect("start");
    assert_eq!(receipt.result["status"], "started");
    drop(adapter);
    served
        .join()
        .expect("session ended cleanly")
        .expect("stream");

    // Session 2: the Invocation's evidence is still reachable — the
    // transport session's death meant nothing to it.
    let (mut end, client) = std::os::unix::net::UnixStream::pair().expect("pair");
    let served = {
        let service = Arc::clone(&service);
        std::thread::spawn(move || service.serve_stream(&mut end))
    };
    let mut adapter =
        RemoteExecutor::connect(client, &coordinator_binding(), now_ms()).expect("session opens");
    let receipt = adapter
        .issue(
            "op-observe",
            OperationKind::Observe,
            REQUEST_ID,
            INVOCATION_ID,
            &request_digest(),
            json!({}),
        )
        .expect("observe");
    assert_eq!(receipt.result["status"], "running");
    drop(adapter);
    served.join().expect("session ended").expect("stream");
}

#[test]
fn restart_rekeys_incarnation_and_keeps_typed_evidence() {
    let dir = test_dir("restart");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = ScriptedProcessControl::new();
    port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let service =
        ExecutorService::boot_with_port(config.clone(), Arc::new(port.clone())).expect("service");
    let first_incarnation = service.incarnation().to_string();

    // A request prepared but never started under the first incarnation.
    let deadline = now_seconds() + 3600;
    let receipt = prepare(&service, "op-prepare", deadline);
    assert_eq!(receipt.result["status"], "prepared");

    // Reboot: a fresh service over the same state root mints a new
    // incarnation. The settlement sweep (#758) closes the dead
    // incarnation's `prepared` record — its start intent can never
    // commit, so custody is provably absent — and the observe replays
    // the durable `never_started` proof bound to the dead incarnation.
    // A new incarnation may not create a start for the bound request
    // either — typed refusal, never a liveness guess.
    let service2 =
        ExecutorService::boot_with_port(config, Arc::new(port.clone())).expect("service reboots");
    assert_ne!(service2.incarnation(), first_incarnation);

    let id = ExecutorIdentity {
        bound_incarnation_id: first_incarnation.clone(),
        ..identity(&service2)
    };
    let command = ExecutorCommandV1::new(id, "op-observe", OperationKind::Observe, json!({}))
        .expect("command");
    let receipt = issue_command(&service2, &command).expect("receipt");
    assert_eq!(receipt.result["status"], "stopped");
    assert_eq!(receipt.result["proof"]["manner"], "never_started");
    assert_eq!(receipt.result["proof"]["incarnation_id"], first_incarnation);

    let id = ExecutorIdentity {
        bound_incarnation_id: first_incarnation,
        ..identity(&service2)
    };
    let command = ExecutorCommandV1::new(
        id,
        "op-start-again",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &request_digest()[..16]),
            "launch_config_digest": launch_config_digest_of(&launch_config(deadline)),
        }),
    )
    .expect("command");
    let receipt = issue_command(&service2, &command).expect("receipt");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "incarnation_mismatch");
    assert_eq!(port.spawn_calls(), 0);
}

#[test]
fn durable_stop_proof_survives_incarnation_change() {
    let dir = test_dir("restart-proof");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = ScriptedProcessControl::new();
    port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let service =
        ExecutorService::boot_with_port(config.clone(), Arc::new(port.clone())).expect("service");
    let first_incarnation = service.incarnation().to_string();

    let deadline = now_seconds() + 3600;
    let _ = prepare(&service, "op-prepare", deadline);
    port.push_plan(SpawnPlan::Resident);
    let _ = start(&service, "op-start", deadline);
    let receipt = issue(&service, "op-stop", OperationKind::RequestStop, json!({})).expect("stop");
    assert_eq!(receipt.result["status"], "stopped");

    // Reboot and observe: durable proof answers, no inspection needed.
    let service2 =
        ExecutorService::boot_with_port(config, Arc::new(port)).expect("service reboots");
    let id = ExecutorIdentity {
        bound_incarnation_id: first_incarnation,
        ..identity(&service2)
    };
    let command = ExecutorCommandV1::new(id, "op-observe", OperationKind::Observe, json!({}))
        .expect("command");
    let receipt = issue_command(&service2, &command).expect("receipt");
    assert_eq!(receipt.result["status"], "stopped");
    assert_eq!(
        receipt.result["proof"]["incarnation_id"].as_str().unwrap(),
        receipt.bound_incarnation_id
    );
}

// ---------------------------------------------------------------------
// Refusals
// ---------------------------------------------------------------------

#[test]
fn undeclared_required_capability_is_refused() {
    let fx = fixture("capability");
    let mut config = launch_config(now_seconds() + 3600);
    config["required_capabilities"] = json!(["cpu_hard_limit"]);
    let receipt = issue(
        &fx.service,
        "op-prepare",
        OperationKind::Prepare,
        prepare_payload(&config),
    )
    .expect("receipt");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "capability_missing");
}

#[test]
fn read_only_grant_without_containment_is_refused() {
    let fx = fixture("read-only");
    let mut config = launch_config(now_seconds() + 3600);
    config["workspace_grant"] = json!("read_only");
    let receipt = issue(
        &fx.service,
        "op-prepare",
        OperationKind::Prepare,
        prepare_payload(&config),
    )
    .expect("receipt");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "capability_missing");
}

// ---------------------------------------------------------------------
// §7 worker boundary: model-API egress governance + provider staging
// ---------------------------------------------------------------------

/// The `worker_model_egress` capability is honest: declared only when
/// the endpoint configures a model-API allowlist AND the profile can
/// contain the proxy mount — an empty allowlist denies every Worker
/// egress declaration, and an allowlisted but uncontained endpoint
/// still cannot claim the grant.
#[test]
fn worker_model_egress_capability_is_honest() {
    let fx = fixture("egress-honesty-off");
    assert!(
        !fx.service
            .declared_capabilities()
            .iter()
            .any(|c| c == "worker_model_egress"),
        "no allowlist, no egress capability"
    );
    // The fixture profile carries no sandbox primitive: the allowlist
    // alone can never produce the proxy-mounted grant the capability
    // names, so it stays undeclared.
    let fx = egress_fixture("egress-honesty-on", &["api.model.example"]);
    assert!(
        !fx.service
            .declared_capabilities()
            .iter()
            .any(|c| c == "worker_model_egress"),
        "an uncontained endpoint never claims worker egress"
    );
}

/// The `verify_writable_paths` capability (#672) is honest on the
/// same rule the rest of the contained set follows: it declares only
/// when the endpoint configures a verification section AND the
/// profile carries a sandbox primitive — an uncontained endpoint can
/// never produce the per-command writable binds the capability names,
/// so a task carrying the declaration refuses at negotiation instead
/// of silently running read-only.
#[test]
fn verify_writable_paths_capability_is_honest() {
    // No [verification] section — the capability stays undeclared even
    // though the profile is the fixture one.
    let fx = fixture("verify-wp-cap-off");
    assert!(
        !fx.service
            .declared_capabilities()
            .iter()
            .any(|c| c == "verify_writable_paths"),
        "no verification section, no writable-path capability"
    );
    // [verification] configured but the fixture profile carries no
    // sandbox primitive — the grant is unenforceable, undeclared.
    let dir = test_dir("verify-wp-cap-uncontained");
    write_credentials(&dir);
    let (service, _port, _state) = verify_fixture(&dir, verify_endpoint_config(&dir));
    assert!(
        !service
            .declared_capabilities()
            .iter()
            .any(|c| c == "verify_writable_paths"),
        "an uncontained endpoint never claims writable verification"
    );
    // [verification] + the default bwrap profile — the capability
    // declares.
    let dir = test_dir("verify-wp-cap-on");
    write_credentials(&dir);
    let mut config = verify_endpoint_config(&dir);
    config.isolation_profile_id = workloop_core::worker::DEFAULT_ISOLATION_PROFILE_ID.into();
    let (service, _port, _state) = verify_fixture(&dir, config);
    assert!(
        service
            .declared_capabilities()
            .iter()
            .any(|c| c == "verify_writable_paths"),
        "a contained verifying endpoint declares the capability"
    );
}

/// A malformed worker model-API allowlist fails config validation at
/// boot — the endpoint never runs a gate whose own rule set it could
/// not parse (bare lowercase hosts, sorted and deduplicated).
#[test]
fn a_malformed_worker_model_api_allowlist_fails_boot() {
    let dir = test_dir("worker-egress-bad-allowlist");
    write_credentials(&dir);
    // Entries the CONNECT proxy could only ever deny — a port, a
    // scheme, a path, a wildcard, an unsorted set — refuse at the load
    // boundary, never as allowlist members that can match nothing.
    for hosts in [
        vec!["api.example:443"],
        vec!["https://api.example"],
        vec!["api.example/path"],
        vec!["*.api.example"],
        vec!["b.example", "a.example"],
    ] {
        let mut config = endpoint_config(&dir);
        config.worker_model_api_hosts = hosts.iter().map(|s| s.to_string()).collect();
        let port = ScriptedProcessControl::new();
        match ExecutorService::boot_with_port(config, Arc::new(port)) {
            Err(e) => assert!(
                e.contains("worker model-API host"),
                "unexpected error for {hosts:?}: {e}"
            ),
            Ok(_) => panic!("allowlist {hosts:?} must refuse boot"),
        }
    }
}

/// A worker launch's declared model-API hosts must live inside the
/// endpoint's configured allowlist — an unlisted host refuses the
/// whole request at prepare, never degrades to a no-egress launch.
#[test]
fn a_worker_launch_refuses_unlisted_model_api_hosts() {
    let fx = egress_fixture("worker-egress-unlisted", &["api.model.example"]);
    let mut config = launch_config(now_seconds() + 3600);
    config["model_api_hosts"] = json!(["unlisted.example"]);
    let receipt = issue(
        &fx.service,
        "op-prepare",
        OperationKind::Prepare,
        prepare_payload(&config),
    )
    .expect("receipt");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "capability_missing");
}

/// An allowlisted declaration still refuses on an uncontained
/// endpoint: the egress grant is a containment mechanism, so the
/// subset gate passing cannot produce a launch — the prepare answers
/// `capability_missing`, and `worker_model_egress` is absent from the
/// honest capability set.
#[test]
fn a_worker_launch_inside_the_allowlist_still_refuses_uncontained() {
    let fx = egress_fixture("worker-egress-ok", &["api.model.example"]);
    let mut config = launch_config(now_seconds() + 3600);
    config["model_api_hosts"] = json!(["api.model.example"]);
    config["required_capabilities"] = json!(["worker_model_egress"]);
    let receipt = issue(
        &fx.service,
        "op-prepare",
        OperationKind::Prepare,
        prepare_payload(&config),
    )
    .expect("receipt");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "capability_missing");
    assert!(
        !fx.service
            .declared_capabilities()
            .iter()
            .any(|c| c == "worker_model_egress"),
        "an uncontained endpoint never claims worker egress"
    );
}

/// A non-string `model_api_hosts` element is a malformed declaration,
/// not a narrowed one — the prepare refuses `input_invalid` instead of
/// silently dropping the element the endpoint was asked to enforce.
#[test]
fn a_worker_launch_refuses_a_non_string_model_api_host() {
    let fx = egress_fixture("worker-egress-non-string", &["api.model.example"]);
    let mut config = launch_config(now_seconds() + 3600);
    config["model_api_hosts"] = json!(["api.model.example", 7]);
    let receipt = issue(
        &fx.service,
        "op-prepare",
        OperationKind::Prepare,
        prepare_payload(&config),
    )
    .expect("receipt");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "input_invalid");
}

/// Declared model-API egress requires containment: on an endpoint
/// whose profile carries no sandbox primitive a launch naming hosts
/// refuses at prepare `capability_missing` — the proxy mount is a
/// containment mechanism, never an uncontained grant, so the refusal
/// lands before any input is staged.
#[test]
fn model_api_egress_without_containment_refuses_at_prepare() {
    let fx = egress_fixture("worker-egress-uncontained", &["api.model.example"]);
    let deadline = now_seconds() + 3600;
    let mut config = launch_config(deadline);
    config["model_api_hosts"] = json!(["api.model.example"]);
    let receipt = issue(
        &fx.service,
        "op-prepare",
        OperationKind::Prepare,
        prepare_payload(&config),
    )
    .expect("receipt");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "capability_missing");
}

/// A `provider`-destined prepare item stages at the fixed
/// `provider-config` name — the declared path is never consulted, and
/// at most one such item may cross.
#[test]
fn a_provider_item_stages_at_the_fixed_name() {
    let fx = fixture("provider-stage");
    let config = launch_config(now_seconds() + 3600);
    let mut payload = prepare_payload(&config);
    let doc = br#"{"format_version":"taisan.worker.bindings/1","model":"model-a"}"#;
    payload["items"].as_array_mut().unwrap().push(json!({
        "item_id": "provider-config",
        "dest": "provider",
        "path": "anything/at/all",
        "digest": item_content_digest(doc),
        "bytes": doc.len(),
        "data_b64": workloop_executor::auth::base64_nopad_encode(doc),
    }));
    let receipt =
        issue(&fx.service, "op-prepare", OperationKind::Prepare, payload).expect("receipt");
    assert_eq!(receipt.result["status"], "prepared");
    assert_eq!(
        std::fs::read(
            fx.state
                .request_path(REQUEST_ID)
                .join("prepared/provider-config")
        )
        .expect("provider contract staged at the fixed name"),
        doc
    );
}

#[test]
fn foreign_endpoint_identity_is_refused() {
    let fx = fixture("identity");
    let deadline = now_seconds() + 3600;
    let config = launch_config(deadline);
    let id = ExecutorIdentity {
        endpoint_identity_digest: "0".repeat(64),
        ..identity(&fx.service)
    };
    let command = ExecutorCommandV1::new(
        id,
        "op-prepare",
        OperationKind::Prepare,
        prepare_payload(&config),
    )
    .expect("command");
    let receipt = issue_command(&fx.service, &command).expect("receipt");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "endpoint_identity_mismatch");
}

#[test]
fn tampered_item_body_is_refused_before_staging() {
    let fx = fixture("tamper");
    let deadline = now_seconds() + 3600;
    let config = launch_config(deadline);
    let mut payload = prepare_payload(&config);
    payload["items"][1]["data_b64"] =
        json!(workloop_executor::auth::base64_nopad_encode(b"tampered"));
    let receipt =
        issue(&fx.service, "op-prepare", OperationKind::Prepare, payload).expect("receipt");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "input_invalid");
}

#[test]
fn start_with_drifting_worker_binding_is_refused() {
    let fx = fixture("drift");
    // Prepare and start must name the same launch configuration bytes:
    // a second `now_seconds()` call can cross a second boundary and
    // turn this binding-drift test into a request-identity mismatch.
    let deadline = now_seconds() + 3600;
    let mut drifted = launch_config(deadline);
    drifted["worker_binding"]["runtime_version"] = json!("fixture-9.9.9");
    let receipt = issue(
        &fx.service,
        "op-prepare",
        OperationKind::Prepare,
        prepare_payload(&drifted),
    )
    .expect("receipt");
    assert_eq!(receipt.result["status"], "prepared");

    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = issue(
        &fx.service,
        "op-start",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &request_digest()[..16]),
            "launch_config_digest": launch_config_digest_of(&drifted),
        }),
    )
    .expect("receipt");
    assert_eq!(receipt.result["status"], "known_not_started");
    assert_eq!(receipt.result["reason"], "configuration_mismatch");
    assert_eq!(fx.port.spawn_calls(), 0);
}

#[test]
fn a_dead_leader_still_enforces_the_deadline_on_surviving_descendants() {
    let fx = fixture("deadline-descendants");
    // Far enough out to start, close enough to expire in-test.
    let deadline = now_seconds() + 2;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start(&fx.service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "started");
    let leader = fx.port.spawned()[0].pid;

    // The leader exits but an in-group descendant survives — the case
    // the deadline sweep and the Exited observation used to skip.
    fx.port.adopt_child_in_group(leader, "descendant-writer");
    fx.port.exit(leader, 0);
    while now_ms() <= deadline * 1000 {
        std::thread::sleep(std::time::Duration::from_millis(25));
    }

    let receipt =
        issue(&fx.service, "op-observe", OperationKind::Observe, json!({})).expect("observe");
    // The endpoint enforces the bound itself: the surviving member is
    // stopped and the durable record frees the execution slot.
    assert_eq!(receipt.result["status"], "stopped");
    let record = fx.state.request(REQUEST_ID).expect("read").expect("record");
    assert_eq!(record.state, "stopped");
    assert!(fx.port.signals().iter().any(|s| s.pgid == Some(leader)));
}

/// A recorded group id is ours only while its owner slot carries the
/// recorded leader's start: once the tree is gone the number can be
/// recycled by an unrelated process, and a record persisted across a
/// restart is exactly the arbitrarily stale shape the deadline sweep
/// escalates — an unverified `kill(-pgid)` would reach the foreign
/// family. The owner slot attributes the group instead: no signal is
/// delivered, yet the stale record still earns its stop proof and
/// frees the execution slot.
#[test]
fn the_sweep_never_signals_a_recycled_process_group() {
    let fx = fixture("recycled-group");
    let deadline = now_seconds() + 2;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start(&fx.service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "started");
    let leader = fx.port.spawned()[0].pid;

    // The recorded tree is gone and the leader's number was recycled
    // by an unrelated process — now the group leader of a family the
    // launch never spawned (`recycle_as` makes it its own pgid).
    fx.port.exit_all(0);
    let foreign_dir = fx._dir.join("foreign");
    std::fs::create_dir_all(&foreign_dir).expect("foreign dir");
    fx.port.recycle_as(leader, "foreign-daemon", &foreign_dir);
    while now_ms() <= deadline * 1000 {
        std::thread::sleep(std::time::Duration::from_millis(25));
    }

    // The sweep escalates the stale record: the recycled group is
    // attributed foreign, no signal reaches it, and the record still
    // proves stopped and releases the execution slot.
    let receipt =
        issue(&fx.service, "op-observe", OperationKind::Observe, json!({})).expect("observe");
    assert_eq!(receipt.result["status"], "stopped");
    let record = fx.state.request(REQUEST_ID).expect("read").expect("record");
    assert_eq!(record.state, "stopped");
    assert!(
        fx.port
            .signals()
            .iter()
            .all(|s| s.pid != Some(leader) && s.pgid != Some(leader)),
        "a recycled process group is foreign — no signal may reach it: {:?}",
        fx.port.signals()
    );
}

/// A group enumeration that cannot be read cannot authorize the
/// group signal: with the process table unreadable the sweep must
/// not `kill(-pgid)` — the recorded leader is still covered by
/// `signal_verified`, and the stop proof waits for a readable table
/// (fail-closed on both counts). Once the table reads again the
/// sweep converges and the record proves stopped.
#[test]
fn the_sweep_does_not_signal_a_group_it_cannot_enumerate() {
    let fx = fixture("group-enumeration-fails");
    let deadline = now_seconds() + 2;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start(&fx.service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "started");
    let leader = fx.port.spawned()[0].pid;

    fx.port
        .set_group_members_error(Some("process table unreadable".into()));
    while now_ms() <= deadline * 1000 {
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    let receipt =
        issue(&fx.service, "op-observe", OperationKind::Observe, json!({})).expect("observe");
    assert_eq!(receipt.result["status"], "unknown");
    assert!(
        fx.port.signals().iter().all(|s| s.pgid != Some(leader)),
        "an unreadable group enumeration must never authorize kill(-pgid): {:?}",
        fx.port.signals()
    );
    assert_eq!(
        fx.state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "started",
        "no stop proof on an unreadable table — the sweep retries"
    );

    // Verified per-identity signals already killed the leader; once
    // the enumeration reads again the sweep converges and the record
    // proves stopped.
    fx.port.set_group_members_error(None);
    let receipt = issue(
        &fx.service,
        "op-observe-2",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");
    assert_eq!(receipt.result["status"], "stopped");
}

/// The KILL phase gates the group signal on the same attribution as
/// TERM: with the group recycled and a recorded descendant still
/// running past the grace, escalation reaches only re-verified
/// identities — the foreign family is never signalled, and the
/// survivor keeps the record unproven.
#[test]
fn the_kill_phase_never_signals_a_recycled_process_group() {
    let fx = fixture("recycled-group-kill");
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start(&fx.service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "started");
    let leader = fx.port.spawned()[0].pid;

    // A post-snapshot descendant still runs (the stop-time snapshot
    // merge records it) while the group id was recycled by a foreign
    // leader: TERM and KILL may reach only the recorded identities.
    let child = fx.port.adopt_child(leader);
    fx.port.set_survives_signal(child, true);
    fx.port.exit(leader, 0);
    let foreign_dir = fx._dir.join("foreign");
    std::fs::create_dir_all(&foreign_dir).expect("foreign dir");
    fx.port.recycle_as(leader, "foreign-daemon", &foreign_dir);

    let receipt = issue(
        &fx.service,
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("stop");
    assert_eq!(receipt.result["status"], "stop_requested");
    assert!(
        fx.port.signals().iter().all(|s| s.pgid != Some(leader)),
        "the KILL phase must not signal a recycled group: {:?}",
        fx.port.signals()
    );
    assert!(
        fx.port.signals().iter().any(|s| s.pid == Some(child)),
        "a recorded survivor is still covered per-identity"
    );
    assert!(
        fx.state.stop_proof(REQUEST_ID).expect("proof").is_none(),
        "a live recorded member defeats the stop proof"
    );
}

#[test]
fn expired_deadline_refuses_the_start() {
    let fx = fixture("deadline-past");
    let config = launch_config(now_seconds() - 60);
    let receipt = issue(
        &fx.service,
        "op-prepare",
        OperationKind::Prepare,
        prepare_payload(&config),
    )
    .expect("receipt");
    assert_eq!(receipt.result["status"], "prepared");

    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = issue(
        &fx.service,
        "op-start",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &request_digest()[..16]),
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("receipt");
    assert_eq!(receipt.result["status"], "known_not_started");
    assert_eq!(fx.port.spawn_calls(), 0);
}

// ---------------------------------------------------------------------
// Collect / acknowledge authorization
// ---------------------------------------------------------------------

#[test]
fn collect_requires_the_proven_stop_and_acknowledge_conflicts() {
    let fx = fixture("collect-gate");
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let _ = start(&fx.service, "op-start", deadline);

    // Live Invocation: no stop proof exists.
    let receipt = issue(
        &fx.service,
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": "0".repeat(64)}),
    )
    .expect("receipt");
    assert_eq!(receipt.result["status"], "invalid");
    assert_eq!(receipt.result["reason"], "collection_invalid");

    // Acknowledge without a collection is refused.
    let receipt = issue(
        &fx.service,
        "op-ack",
        OperationKind::Acknowledge,
        json!({"collection_id": "col-none", "collection_digest": "0".repeat(64)}),
    )
    .expect("receipt");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "collection_incomplete");
}

#[test]
fn acknowledge_of_a_different_collection_conflicts() {
    let fx = fixture("ack-conflict");
    let request_dir = fx.state.request_path(REQUEST_ID);
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let _ = start(&fx.service, "op-start", deadline);
    std::fs::create_dir_all(request_dir.join("out")).expect("out");
    std::fs::write(request_dir.join("out/report.json"), b"{}").expect("report");
    let receipt = issue(
        &fx.service,
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("stop");
    assert_eq!(receipt.result["status"], "stopped");

    let receipt = issue(
        &fx.service,
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": receipt.receipt_digest}),
    )
    .expect("collect");
    assert_eq!(receipt.result["status"], "collected");

    let receipt = issue(
        &fx.service,
        "op-ack",
        OperationKind::Acknowledge,
        json!({"collection_id": "col-foreign", "collection_digest": "f".repeat(64)}),
    )
    .expect("ack");
    assert_eq!(receipt.result["status"], "conflict");
    assert_eq!(receipt.result["reason"], "acknowledgement_conflict");
}

#[test]
fn an_overbound_output_member_is_refused_and_reclaimed() {
    let fx = fixture("output-bound");
    let request_dir = fx.state.request_path(REQUEST_ID);
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let _ = start(&fx.service, "op-start", deadline);
    std::fs::create_dir_all(request_dir.join("out")).expect("out");
    // Over the launch's max_output_bytes (1 MiB) — refused before the
    // body is buffered, and the retained bodies are reclaimed so the
    // storage bound holds on disk.
    std::fs::write(
        request_dir.join("out/report.json"),
        vec![b'x'; 2 * 1024 * 1024],
    )
    .expect("report");
    let receipt = issue(
        &fx.service,
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("stop");
    assert_eq!(receipt.result["status"], "stopped");

    let receipt = issue(
        &fx.service,
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": receipt.receipt_digest}),
    )
    .expect("collect");
    assert_eq!(receipt.result["status"], "incomplete");
    assert_eq!(receipt.result["reason"], "limit_exceeded");
    assert!(!request_dir.join("out").exists());
}

/// An over-bound gather's refusal is durable (#650): the reclaimed
/// `out/` cannot be re-gathered, so a replayed collect or a
/// chunked-pull `declare` must re-derive `limit_exceeded` — never
/// `collection_incomplete` — from the tombstone the refusal left.
#[test]
fn an_overbound_reclaim_replays_limit_exceeded() {
    let fx = fixture("output-bound-replay");
    let request_dir = fx.state.request_path(REQUEST_ID);
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let _ = start(&fx.service, "op-start", deadline);
    std::fs::create_dir_all(request_dir.join("out")).expect("out");
    std::fs::write(
        request_dir.join("out/report.json"),
        vec![b'x'; 2 * 1024 * 1024],
    )
    .expect("report");
    let receipt = issue(
        &fx.service,
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("stop");
    assert_eq!(receipt.result["status"], "stopped");
    let proof = receipt.receipt_digest.clone();

    let receipt = issue(
        &fx.service,
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": proof}),
    )
    .expect("collect");
    assert_eq!(receipt.result["status"], "incomplete");
    assert_eq!(receipt.result["reason"], "limit_exceeded");
    assert!(!request_dir.join("out").exists());

    // A fresh collect — new op id, same verdict: the reclaimed tree
    // is a produced-but-undeliverable output, never an absent one.
    let receipt = issue(
        &fx.service,
        "op-collect-again",
        OperationKind::Collect,
        json!({"stop_proof_receipt": proof}),
    )
    .expect("collect again");
    assert_eq!(receipt.result["status"], "incomplete");
    assert_eq!(receipt.result["reason"], "limit_exceeded");

    // The pull's `declare` re-derives the same verdict — the
    // coordinator seals `limit_exceeded` and pauses for repair
    // instead of misclassifying the collection as absent.
    let receipt = issue(
        &fx.service,
        "op-collect-declare",
        OperationKind::Collect,
        json!({"stop_proof_receipt": proof, "transfer": {"phase": "declare"}}),
    )
    .expect("declare");
    assert_eq!(receipt.result["status"], "incomplete");
    assert_eq!(receipt.result["reason"], "limit_exceeded");
}

#[test]
fn produced_output_shares_the_endpoint_storage_bound() {
    // #670's prepare boundary refuses a declared output bound that can
    // never fit beside the request's own final staged bytes, so the
    // fixture seals a small `max_output_bytes` that prepares — and a
    // produced body that overruns the effective
    // `min(max_output_bytes, max_state_bytes - staged)` bound the
    // collect path still derives.
    let fx = fixture_with_state_bound("state-bound", 8192);
    let request_dir = fx.state.request_path(REQUEST_ID);

    let deadline = now_seconds() + 3600;
    let mut config = launch_config(deadline);
    config["limits"]["max_output_bytes"] = json!(2048);
    let receipt = issue(
        &fx.service,
        "op-prepare",
        OperationKind::Prepare,
        prepare_payload(&config),
    )
    .expect("prepare");
    assert_eq!(receipt.result["status"], "prepared");
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = issue(
        &fx.service,
        "op-start",
        OperationKind::Start,
        json!({
            "prepared_id": receipt.result["prepared_id"],
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("start");
    assert_eq!(receipt.result["status"], "started");
    std::fs::create_dir_all(request_dir.join("out")).expect("out");
    std::fs::write(request_dir.join("out/report.json"), vec![b'x'; 4096]).expect("report");
    let receipt = issue(
        &fx.service,
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("stop");
    assert_eq!(receipt.result["status"], "stopped");

    let receipt = issue(
        &fx.service,
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": receipt.receipt_digest}),
    )
    .expect("collect");
    assert_eq!(receipt.result["status"], "incomplete");
    assert_eq!(receipt.result["reason"], "limit_exceeded");
}

/// A fixture whose endpoint storage bound is `bound` bytes.
fn fixture_with_state_bound(name: &str, bound: u64) -> Fixture {
    let dir = test_dir(name);
    write_credentials(&dir);
    let mut config = endpoint_config(&dir);
    config.max_state_bytes = bound;
    let port = ScriptedProcessControl::new();
    port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let service =
        ExecutorService::boot_with_port(config, Arc::new(port.clone())).expect("service boots");
    let state = EndpointState::open(dir.join("state")).expect("state");
    Fixture {
        service,
        port,
        _dir: dir,
        state,
    }
}

/// #670 — the endpoint storage bound covers the produced output a
/// request retains beside its staged input (`gather_collection`
/// clamps to `min(max_output_bytes, max_state - staged)`). A request
/// whose sealed output bound cannot fit beside its own — now final —
/// input bytes can never honor its limits, so `prepare` refuses it
/// before any request record, prepared tree, or process exists. The
/// boundary reads the actual staged input bytes plus the declared
/// output bound — saturating, never wrapping.
#[test]
fn an_output_bound_that_cannot_fit_beside_its_input_refuses_at_prepare() {
    // The launch's 1 MiB output bound plus any nonzero staged input
    // overruns a 1 MiB endpoint bound.
    let fx = fixture_with_state_bound("prepare-bound", 1024 * 1024);
    let receipt = prepare(&fx.service, "op-prepare", now_seconds() + 3600);
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "limit_exceeded");
    // The refusal predates every effect: no durable request record,
    // no staged tree, no Worker ever spawns.
    assert!(
        fx.state.request(REQUEST_ID).unwrap().is_none(),
        "a refused prepare commits no request record"
    );
    assert!(!fx.state.request_path(REQUEST_ID).join("prepared").exists());
    assert_eq!(fx.port.spawn_calls(), 0, "a refused prepare never spawns");
}

/// The same boundary admits a request whose declared output bound
/// fits beside its staged input — the check refuses only what the
/// endpoint could never honor, never a configuration that was always
/// valid (#670).
#[test]
fn an_output_bound_that_fits_beside_its_input_prepares() {
    // 1 MiB output bound + the small staged set fits under
    // 1 MiB + 64 KiB.
    let fx = fixture_with_state_bound("prepare-bound-fits", 1024 * 1024 + 64 * 1024);
    let receipt = prepare(&fx.service, "op-prepare", now_seconds() + 3600);
    assert_eq!(
        receipt.result["status"], "prepared",
        "prepare refused: {}",
        receipt.result
    );
}

/// The chunked-input path crosses the same boundary at `finalize` —
/// the single stage-and-commit seam — so an over-capacity declaration
/// is refused there identically, never deferred to a paid run (#670).
#[test]
fn a_chunked_prepare_refuses_the_same_capacity_mismatch_at_finalize() {
    let fx = fixture_with_state_bound("prepare-bound-chunked", 1024 * 1024);
    let deadline = now_seconds() + 3600;
    let config = launch_config(deadline);
    let request = request_body();
    let input = b"chunked-input".to_vec();
    let manifest = test_manifest(
        "tr-in-bound",
        REQUEST_ID,
        &[
            ("request", "request.json", &request),
            ("input-seed.txt", "input/seed.txt", &input),
        ],
    );
    let receipt = send_declare(&fx.service, "op-declare", &manifest, &config);
    assert_eq!(receipt.result["status"], "pending");
    for (item_id, _, body) in [
        ("request", "", request.as_slice()),
        ("input-seed.txt", "", input.as_slice()),
    ] {
        for (n, (chunk, bytes)) in
            workloop_exec::remote_transfer::item_chunks(&manifest, item_id, body)
                .into_iter()
                .enumerate()
        {
            let receipt = send_chunk(
                &fx.service,
                &format!("op-chunk-{item_id}-{n}"),
                &chunk,
                bytes,
                &config,
            );
            assert_eq!(receipt.result["status"], "pending");
        }
    }
    let receipt = send_finalize(&fx.service, "op-finalize", &manifest, &config);
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "limit_exceeded");
    assert!(
        fx.state.request(REQUEST_ID).unwrap().is_none(),
        "a refused finalize commits no request record"
    );
    assert_eq!(fx.port.spawn_calls(), 0, "a refused finalize never spawns");
}

/// #670 D6 — an over-bound gather's refusal tombstones durable
/// diagnostic identity before `out/` is reclaimed: the request and
/// Invocation ids, the over-bound member, and the measured size
/// against the applied bound — so the verdict a replay re-derives is
/// attributable, never just a bare detail string. A whitelist member
/// over-bound never reached the manifest, so the tombstone claims no
/// commits.
#[test]
fn an_overbound_refusal_tombstones_the_verdict_identity() {
    let fx = fixture("overbound-tombstone");
    let request_dir = fx.state.request_path(REQUEST_ID);
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let _ = start(&fx.service, "op-start", deadline);
    std::fs::create_dir_all(request_dir.join("out")).expect("out");
    std::fs::write(
        request_dir.join("out/report.json"),
        vec![b'x'; 2 * 1024 * 1024],
    )
    .expect("report");
    let receipt = issue(
        &fx.service,
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("stop");

    let receipt = issue(
        &fx.service,
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": receipt.receipt_digest}),
    )
    .expect("collect");
    assert_eq!(receipt.result["status"], "incomplete");
    assert_eq!(receipt.result["reason"], "limit_exceeded");

    let marker: serde_json::Value = serde_json::from_slice(
        &std::fs::read(request_dir.join("collection-over-bound")).expect("tombstone"),
    )
    .expect("tombstone parses");
    assert_eq!(
        marker["format_version"],
        "taisan.executor.collection-over-bound/1"
    );
    assert_eq!(marker["request_id"], REQUEST_ID);
    assert_eq!(marker["invocation_id"], INVOCATION_ID);
    assert_eq!(marker["member"], "report.json");
    assert_eq!(marker["member_bytes"], 2 * 1024 * 1024);
    // The launch's sealed output bound — the endpoint storage bound
    // never tightened it for this request.
    assert_eq!(marker["output_bound_bytes"], 1024 * 1024);
    assert_eq!(marker["remaining_bound_bytes"], 1024 * 1024);
    assert!(marker.get("claimed_base_commit").is_none());
    assert!(marker.get("claimed_produced_commit").is_none());
    assert!(!request_dir.join("out").exists());
}

/// #670 D6 — the tombstone persists *before* `out/` reclaims: when
/// the marker write cannot land, the produced tree stays in place and
/// every later collect re-derives the identical `limit_exceeded`
/// verdict — a lost marker can never degrade the permanent refusal
/// into `collection_incomplete` over a stripped tree. Once writes
/// land again the next collect tombstones first and only then
/// reclaims, and the verdict keeps replaying.
#[test]
#[cfg(unix)]
fn an_overbound_verdict_survives_a_failed_tombstone_write() {
    use std::os::unix::fs::PermissionsExt;
    let fx = fixture("overbound-tombstone-write-fail");
    let request_dir = fx.state.request_path(REQUEST_ID);
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let _ = start(&fx.service, "op-start", deadline);
    std::fs::create_dir_all(request_dir.join("out")).expect("out");
    std::fs::write(
        request_dir.join("out/report.json"),
        vec![b'x'; 2 * 1024 * 1024],
    )
    .expect("report");
    let receipt = issue(
        &fx.service,
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("stop");
    let proof = receipt.receipt_digest.clone();

    // The request dir cannot accept the marker — the verdict is
    // returned anyway and `out/` is deliberately retained.
    let original = std::fs::metadata(&request_dir).unwrap().permissions();
    let mut read_only = original.clone();
    read_only.set_mode(0o500);
    std::fs::set_permissions(&request_dir, read_only).unwrap();

    let receipt = issue(
        &fx.service,
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": proof}),
    )
    .expect("collect");
    assert_eq!(receipt.result["status"], "incomplete");
    assert_eq!(receipt.result["reason"], "limit_exceeded");
    assert!(
        request_dir.join("out/report.json").exists(),
        "a lost tombstone write never reclaims the produced tree"
    );
    assert!(!request_dir.join("collection-over-bound").exists());

    // Writes land again: the next collect re-derives the identical
    // verdict, tombstones it, and only then reclaims.
    std::fs::set_permissions(&request_dir, original).unwrap();
    let receipt = issue(
        &fx.service,
        "op-collect-again",
        OperationKind::Collect,
        json!({"stop_proof_receipt": proof}),
    )
    .expect("collect again");
    assert_eq!(receipt.result["status"], "incomplete");
    assert_eq!(receipt.result["reason"], "limit_exceeded");
    assert!(request_dir.join("collection-over-bound").exists());
    assert!(!request_dir.join("out").exists());
}

/// #670 D6 — when the manifest parsed far enough to name commits,
/// the tombstone records them under `claimed_*`: the worker's own
/// declaration, never the verified artifact identity the custody
/// check would have produced — that check never ran. The bundle
/// body's measured size and the remaining bound sit beside them so
/// the refusal is attributable end to end.
#[test]
fn an_overbound_bundle_refusal_tombstones_the_claimed_commits() {
    let dir = test_dir("overbound-commits");
    write_credentials(&dir);
    let (base, bundle) = source_bundle(&dir, "source");
    let body = v2_request_body(&base);
    let mut config = launch_config(now_seconds() + 3600);
    config["workspace_git"] = json!(true);
    // Report and handoff fit an 8 KiB output bound; the produced
    // object closure cannot.
    config["limits"]["max_output_bytes"] = json!(8192);
    let payload = json!({
        "launch_config": config,
        "launch_config_digest": launch_config_digest_of(&config),
        "items": [
            {
                "item_id": "request",
                "dest": "request",
                "path": "",
                "digest": item_content_digest(&body),
                "bytes": body.len(),
                "data_b64": workloop_executor::auth::base64_nopad_encode(&body),
            },
            {
                "item_id": "source-bundle",
                "dest": "workspace",
                "path": "source.bundle",
                "digest": item_content_digest(&bundle),
                "bytes": bundle.len(),
                "data_b64": workloop_executor::auth::base64_nopad_encode(&bundle),
            },
        ],
    });
    let port = ScriptedProcessControl::new();
    port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let service = ExecutorService::boot_with_port(endpoint_config(&dir), Arc::new(port.clone()))
        .expect("service");
    let state = EndpointState::open(dir.join("state")).expect("state");
    let request_dir = state.request_path(REQUEST_ID);

    let receipt = issue_v2(
        &service,
        &body,
        "op-prepare",
        OperationKind::Prepare,
        payload,
    )
    .expect("prepare");
    assert_eq!(receipt.result["status"], "prepared");
    port.push_plan(SpawnPlan::Resident);
    let receipt = issue_v2(
        &service,
        &body,
        "op-start",
        OperationKind::Start,
        json!({
            "prepared_id": receipt.result["prepared_id"],
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("start");
    assert_eq!(receipt.result["status"], "started");

    // The worker's produced tree: a large incompressible blob on the
    // managed branch — the produced commit the manifest will claim.
    // Chained content digests give deterministic but uncompressible
    // bytes, so the object bundle stays over the 8 KiB bound.
    let ws = request_dir.join("workspace");
    let mut blob = Vec::new();
    let mut counter = 0u64;
    while blob.len() < 48 * 1024 {
        let hex = item_content_digest(&counter.to_le_bytes());
        for pair in hex.as_bytes().chunks(2) {
            blob.push(u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap());
        }
        counter += 1;
    }
    std::fs::write(ws.join("big.bin"), &blob).expect("blob");
    git(&ws, &["config", "user.email", "fixture@example"]);
    git(&ws, &["config", "user.name", "fixture"]);
    git(&ws, &["checkout", "-B", "work/w-fixture"]);
    git(&ws, &["add", "."]);
    git(&ws, &["commit", "-qm", "produced"]);
    let produced = git(&ws, &["rev-parse", "HEAD"]);

    std::fs::create_dir_all(request_dir.join("out")).expect("out");
    std::fs::write(
        request_dir.join("out/report.json"),
        b"{\"status\":\"success\"}",
    )
    .expect("report");
    let handoff = json!({
        "format_version": "taisan.remote.handoff/1",
        "request_id": REQUEST_ID,
        "invocation_id": INVOCATION_ID,
        "repository": {"host": "fixture", "repository": "repo"},
        "base_commit": base,
        "produced_commit": produced,
        "artifacts": []
    });
    std::fs::write(
        request_dir.join("out/handoff.json"),
        serde_json::to_vec(&handoff).unwrap(),
    )
    .expect("handoff");

    let receipt = issue_v2(
        &service,
        &body,
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("stop");
    assert_eq!(receipt.result["status"], "stopped");

    let receipt = issue_v2(
        &service,
        &body,
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": receipt.receipt_digest}),
    )
    .expect("collect");
    assert_eq!(receipt.result["status"], "incomplete");
    assert_eq!(receipt.result["reason"], "limit_exceeded");

    let marker: serde_json::Value = serde_json::from_slice(
        &std::fs::read(request_dir.join("collection-over-bound")).expect("tombstone"),
    )
    .expect("tombstone parses");
    assert_eq!(marker["member"], "objects.bundle");
    assert_eq!(marker["claimed_base_commit"], base);
    assert_eq!(marker["claimed_produced_commit"], produced);
    assert!(
        marker["member_bytes"].as_u64().unwrap()
            > marker["remaining_bound_bytes"].as_u64().unwrap(),
        "the tombstone records the measured body over the remaining bound"
    );
    assert!(!request_dir.join("out").exists());
}

/// The chunked-output pull (#650, contract §6): a collection past
/// the inline collect budget cannot ride a receipt, but the same
/// durable record serves it — `declare` commits the collection and
/// names its manifest, `chunk` legs pull bounded slices under the
/// declared coordinates, and `finalize` seals the same collection a
/// bare `collect` would have.
#[test]
fn a_collection_over_the_inline_bound_serves_by_chunked_pull() {
    let fx = fixture("collect-pull");
    let request_dir = fx.state.request_path(REQUEST_ID);
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let _ = start(&fx.service, "op-start", deadline);
    std::fs::create_dir_all(request_dir.join("out")).expect("out");
    // Past the 737,280-byte inline collect budget, under the launch's
    // 1 MiB output bound — the inv-40 class: producible, retained,
    // but too large for any receipt.
    let report: Vec<u8> = (0..800_000u32).map(|i| (i % 251) as u8).collect();
    let log = b"log tail\n".to_vec();
    std::fs::write(request_dir.join("out/report.json"), &report).expect("report");
    std::fs::write(request_dir.join("out/runtime.log"), &log).expect("log");
    let receipt = issue(
        &fx.service,
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("stop");
    assert_eq!(receipt.result["status"], "stopped");
    let proof = receipt.receipt_digest.clone();

    // The inline path still refuses — the collection's own bound
    // never moved; the pull path exists to serve it.
    let receipt = issue(
        &fx.service,
        "op-collect-inline",
        OperationKind::Collect,
        json!({"stop_proof_receipt": proof}),
    )
    .expect("collect");
    assert_eq!(receipt.result["status"], "incomplete");
    assert_eq!(receipt.result["reason"], "limit_exceeded");

    // `declare` commits the durable collection and answers the
    // manifest its retained bodies serve under.
    let receipt = issue(
        &fx.service,
        "op-collect-declare",
        OperationKind::Collect,
        json!({"stop_proof_receipt": proof, "transfer": {"phase": "declare"}}),
    )
    .expect("declare");
    assert_eq!(receipt.result["status"], "pending");
    let manifest = receipt.result["manifest"].clone();
    assert_eq!(
        manifest["transfer_id"],
        json!(format!("tr-out-{REQUEST_ID}"))
    );
    let transfer_id = manifest["transfer_id"].as_str().unwrap().to_string();
    let collection_id = manifest["collection_id"].as_str().unwrap().to_string();
    let chunk_size = manifest["chunk_size"].as_u64().unwrap();
    let items = manifest["items"].as_array().unwrap();
    let declared_report = items
        .iter()
        .find(|i| i["item_id"] == json!("report.json"))
        .expect("report declared");
    assert_eq!(declared_report["bytes"], json!(report.len() as u64));
    assert_eq!(
        declared_report["digest"],
        json!(item_content_digest(&report))
    );
    let declared_log = items
        .iter()
        .find(|i| i["item_id"] == json!("runtime.log"))
        .expect("log declared");
    assert_eq!(declared_log["bytes"], json!(log.len() as u64));

    // Pull every declared item — the report needs several chunk legs
    // under the manifest's bound, the log fits one.
    let mut legs = 0;
    for (item_id, body) in [("report.json", &report), ("runtime.log", &log)] {
        let mut offset = 0u64;
        while offset < body.len() as u64 {
            let want = (body.len() as u64 - offset).min(chunk_size);
            let receipt = issue(
                &fx.service,
                &format!("op-collect-chunk-{legs}"),
                OperationKind::Collect,
                json!({
                    "stop_proof_receipt": proof,
                    "transfer": {
                        "phase": "chunk",
                        "transfer_id": transfer_id,
                        "collection_id": collection_id,
                        "item_id": item_id,
                        "offset": offset,
                        "bytes": want,
                    }
                }),
            )
            .expect("chunk");
            assert_eq!(receipt.result["status"], "pending");
            let served = workloop_executor::auth::base64_nopad_decode(
                receipt.result["data_b64"].as_str().unwrap(),
            )
            .expect("chunk body decodes");
            let end = offset as usize + want as usize;
            assert_eq!(served, body[offset as usize..end].to_vec());
            let chunk = &receipt.result["chunk"];
            assert_eq!(chunk["item_id"], json!(item_id));
            assert_eq!(chunk["offset"], json!(offset));
            assert_eq!(chunk["bytes"], json!(served.len() as u64));
            assert_eq!(
                chunk["chunk_digest"],
                json!(workloop_core::executor::chunk_body_digest(&served))
            );
            offset += served.len() as u64;
            legs += 1;
        }
    }
    assert!(legs > 1, "the pull took multiple chunk legs: {legs}");

    // `finalize` seals the collection — descriptors only, no bodies:
    // the coordinator already holds them under its transfer store.
    let receipt = issue(
        &fx.service,
        "op-collect-finalize",
        OperationKind::Collect,
        json!({
            "stop_proof_receipt": proof,
            "transfer": {"phase": "finalize", "manifest": manifest}
        }),
    )
    .expect("finalize");
    assert_eq!(receipt.result["status"], "collected");
    assert_eq!(receipt.result["collection_id"], json!(collection_id));
    let mut entries: Vec<CollectionEntry> = Vec::new();
    for item in receipt.result["items"].as_array().unwrap() {
        assert!(
            item.get("data_b64").is_none(),
            "a finalize seal carries no inline body"
        );
        entries.push(CollectionEntry {
            item_id: item["item_id"].as_str().unwrap().to_string(),
            bytes: item["bytes"].as_u64().unwrap(),
            content_digest: item["content_digest"].as_str().unwrap().to_string(),
            source: item["source"].as_str().unwrap().to_string(),
        });
    }
    assert_eq!(
        receipt.result["collection_digest"],
        json!(collection_digest(&entries).unwrap())
    );

    // A re-issued declare replays the sealed record's manifest
    // byte-identically — the collection is already durable.
    let receipt = issue(
        &fx.service,
        "op-collect-declare-again",
        OperationKind::Collect,
        json!({"stop_proof_receipt": proof, "transfer": {"phase": "declare"}}),
    )
    .expect("declare replay");
    assert_eq!(receipt.result["status"], "pending");
    assert_eq!(receipt.result["manifest"], manifest);
}

/// Every pull coordinate is checked against the manifest the durable
/// record re-derives (#650): a foreign transfer or collection
/// conflicts, an undeclared item or out-of-range slice is
/// `collection_invalid`, a malformed phase or payload is
/// `input_invalid` under `invalid`, and a finalize manifest the
/// record does not re-derive can never seal it.
#[test]
fn collect_transfer_legs_refuse_foreign_coordinates() {
    let fx = fixture("collect-pull-refusals");
    let request_dir = fx.state.request_path(REQUEST_ID);
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let _ = start(&fx.service, "op-start", deadline);
    std::fs::create_dir_all(request_dir.join("out")).expect("out");
    std::fs::write(request_dir.join("out/report.json"), b"{}").expect("report");
    let receipt = issue(
        &fx.service,
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("stop");
    assert_eq!(receipt.result["status"], "stopped");
    let proof = receipt.receipt_digest.clone();

    let collect = |op: &str, transfer: serde_json::Value| {
        issue(
            &fx.service,
            op,
            OperationKind::Collect,
            json!({"stop_proof_receipt": proof, "transfer": transfer}),
        )
        .expect("receipt")
    };

    // An unknown phase and a chunk missing its coordinates are
    // malformed ops — `input_invalid` under `invalid` (collect's
    // closed vocabulary has no `refused`), never dispatched.
    let receipt = collect("op-bad-phase", json!({"phase": "peek"}));
    assert_eq!(receipt.result["status"], "invalid");
    assert_eq!(receipt.result["reason"], "input_invalid");
    let receipt = collect("op-bare-chunk", json!({"phase": "chunk"}));
    assert_eq!(receipt.result["status"], "invalid");
    assert_eq!(receipt.result["reason"], "input_invalid");

    let receipt = collect("op-declare", json!({"phase": "declare"}));
    assert_eq!(receipt.result["status"], "pending");
    let manifest = receipt.result["manifest"].clone();
    let transfer_id = manifest["transfer_id"].as_str().unwrap().to_string();
    let collection_id = manifest["collection_id"].as_str().unwrap().to_string();
    let chunk_size = manifest["chunk_size"].as_u64().unwrap();
    let chunk = |op: &str, item_id: &str, offset: u64, bytes: u64| {
        collect(
            op,
            json!({
                "phase": "chunk",
                "transfer_id": transfer_id,
                "collection_id": collection_id,
                "item_id": item_id,
                "offset": offset,
                "bytes": bytes,
            }),
        )
    };

    // A foreign transfer id or collection id names a different
    // session — the endpoint's replay vocabulary, not an invalid op.
    let receipt = collect(
        "op-chunk-foreign-tr",
        json!({
            "phase": "chunk",
            "transfer_id": "tr-out-foreign",
            "collection_id": collection_id,
            "item_id": "report.json",
            "offset": 0,
            "bytes": 2,
        }),
    );
    assert_eq!(receipt.result["status"], "invalid");
    assert_eq!(receipt.result["reason"], "conflicting_replay");
    let receipt = collect(
        "op-chunk-foreign-col",
        json!({
            "phase": "chunk",
            "transfer_id": transfer_id,
            "collection_id": "col-foreign",
            "item_id": "report.json",
            "offset": 0,
            "bytes": 2,
        }),
    );
    assert_eq!(receipt.result["status"], "invalid");
    assert_eq!(receipt.result["reason"], "conflicting_replay");

    // An undeclared item, a slice over the declared end, a zero
    // request, and a request over the manifest's chunk bound are all
    // `collection_invalid` — the endpoint may serve fewer bytes than
    // asked, never more.
    let receipt = chunk("op-chunk-undeclared", "nope.bin", 0, 1);
    assert_eq!(receipt.result["status"], "invalid");
    assert_eq!(receipt.result["reason"], "collection_invalid");
    let receipt = chunk("op-chunk-over-end", "report.json", 1, 2);
    assert_eq!(receipt.result["status"], "invalid");
    assert_eq!(receipt.result["reason"], "collection_invalid");
    let receipt = chunk("op-chunk-zero", "report.json", 0, 0);
    assert_eq!(receipt.result["status"], "invalid");
    assert_eq!(receipt.result["reason"], "collection_invalid");
    let receipt = chunk("op-chunk-over-size", "report.json", 0, chunk_size + 1);
    assert_eq!(receipt.result["status"], "invalid");
    assert_eq!(receipt.result["reason"], "collection_invalid");

    // A finalize manifest the durable record does not re-derive
    // byte-identically conflicts — never seals a different set.
    let mut foreign = manifest.clone();
    foreign["chunk_size"] = json!(chunk_size + 1);
    let receipt = collect(
        "op-finalize-foreign",
        json!({"phase": "finalize", "manifest": foreign}),
    );
    assert_eq!(receipt.result["status"], "invalid");
    assert_eq!(receipt.result["reason"], "conflicting_replay");

    // A finalize member that is not a manifest at all is malformed.
    let receipt = collect(
        "op-finalize-bad",
        json!({"phase": "finalize", "manifest": {"no": "fields"}}),
    );
    assert_eq!(receipt.result["status"], "invalid");
    assert_eq!(receipt.result["reason"], "input_invalid");
}

#[test]
fn acknowledge_reclaims_the_worker_scratch_tree() {
    let fx = fixture("scratch-reclaim");
    let request_dir = fx.state.request_path(REQUEST_ID);
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let _ = start(&fx.service, "op-start", deadline);
    // isolation::prepare built the worker HOME/TMPDIR/gitconfig here.
    assert!(request_dir.join("scratch").is_dir());
    std::fs::create_dir_all(request_dir.join("out")).expect("out");
    std::fs::write(request_dir.join("out/report.json"), b"{}").expect("report");
    fx.port.exit_all(0);

    let receipt =
        issue(&fx.service, "op-observe", OperationKind::Observe, json!({})).expect("observe");
    assert_eq!(receipt.result["status"], "stopped");
    let receipt = issue(
        &fx.service,
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": receipt.receipt_digest}),
    )
    .expect("collect");
    assert_eq!(receipt.result["status"], "collected");
    let collection_id = receipt.result["collection_id"]
        .as_str()
        .unwrap()
        .to_string();
    let collection_digest = receipt.result["collection_digest"]
        .as_str()
        .unwrap()
        .to_string();
    let receipt = issue(
        &fx.service,
        "op-ack",
        OperationKind::Acknowledge,
        json!({"collection_id": collection_id, "collection_digest": collection_digest}),
    )
    .expect("ack");
    assert_eq!(receipt.result["status"], "acknowledged");
    assert!(!request_dir.join("scratch").exists());
}

// ---------------------------------------------------------------------
// #667 — `collected`-record retention: past `collected_at` plus the
// retention bound the deadline sweep reclaims the staged bodies
// without fabricating an acknowledgement tombstone, and a late
// `acknowledge` still lands; inside the bound the staged set is
// untouched.
// ---------------------------------------------------------------------

#[test]
fn a_collected_record_past_retention_reclaims_bodies_and_late_acknowledge_lands() {
    let fx = fixture("collected-retention");
    let request_dir = fx.state.request_path(REQUEST_ID);
    let (receipt, _proof) = drive_to_collected(&fx, br#"{"stage":"settle"}"#);
    assert_eq!(receipt.result["status"], "collected");
    let collection_id = receipt.result["collection_id"]
        .as_str()
        .unwrap()
        .to_string();
    let collection_digest = receipt.result["collection_digest"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(request_dir.join("out").is_dir());

    // Age the durable collection past the retention bound — the
    // sweep's clock is the endpoint's own.
    let mut collection = fx.state.collection(REQUEST_ID).unwrap().unwrap();
    collection.collected_at_unix_seconds = now_seconds() - 90_000;
    fx.state.put_collection(REQUEST_ID, &collection).unwrap();

    // Any command runs the sweep first: retention reclaims the
    // staged bodies, commits no tombstone, and the record stays
    // `collected`.
    let _ = issue(
        &fx.service,
        "op-observe-2",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");
    assert!(
        !request_dir.join("out").exists(),
        "staged bodies reclaimed by the retention sweep"
    );
    assert!(request_dir.join("collection.json").exists());
    assert!(request_dir.join("binding.json").exists());
    assert!(
        !request_dir.join("ack.json").exists(),
        "the sweep never fabricates an acknowledgement tombstone"
    );
    assert_eq!(
        fx.state.request(REQUEST_ID).unwrap().unwrap().state,
        "collected"
    );

    // A second sweep is idempotent — the partially-reclaimed dir
    // re-runs cleanly.
    let _ = issue(
        &fx.service,
        "op-observe-3",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");

    // A late acknowledge still digests against the durable
    // collection identity, commits its tombstone, and answers
    // `acknowledged`.
    let receipt = issue(
        &fx.service,
        "op-ack",
        OperationKind::Acknowledge,
        json!({"collection_id": collection_id, "collection_digest": collection_digest}),
    )
    .expect("ack");
    assert_eq!(receipt.result["status"], "acknowledged");
    assert!(request_dir.join("ack.json").exists());
    assert_eq!(
        fx.state.request(REQUEST_ID).unwrap().unwrap().state,
        "acknowledged"
    );
}

#[test]
fn a_collected_record_inside_retention_keeps_bodies() {
    let fx = fixture("collected-retention-fresh");
    let request_dir = fx.state.request_path(REQUEST_ID);
    let (receipt, _proof) = drive_to_collected(&fx, br#"{"stage":"settle"}"#);
    assert_eq!(receipt.result["status"], "collected");
    assert!(request_dir.join("out").is_dir());

    // Inside the bound the sweep leaves the staged set intact and
    // the record `collected`.
    let _ = issue(
        &fx.service,
        "op-observe-2",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");
    assert!(request_dir.join("out").is_dir());
    assert!(!request_dir.join("ack.json").exists());
    assert_eq!(
        fx.state.request(REQUEST_ID).unwrap().unwrap().state,
        "collected"
    );
}

// ---------------------------------------------------------------------
// Session authentication
// ---------------------------------------------------------------------

#[test]
fn wrong_credential_closes_the_session() {
    let dir = test_dir("auth");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = ScriptedProcessControl::new();
    let service =
        Arc::new(ExecutorService::boot_with_port(config, Arc::new(port)).expect("service"));
    let (mut end, client) = std::os::unix::net::UnixStream::pair().expect("pair");
    let served = {
        let service = Arc::clone(&service);
        std::thread::spawn(move || service.serve_stream(&mut end))
    };
    let mut binding = coordinator_binding();
    binding.coordinator_credential = b"forged".to_vec();
    let outcome = RemoteExecutor::connect(client, &binding, now_ms());
    assert!(
        outcome.is_err(),
        "a forged credential never opens a session"
    );
    served.join().expect("session ended").expect_err("refused");
}

#[test]
fn credential_delivery_stages_and_binds() {
    let dir = test_dir("credential");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = ScriptedProcessControl::new();
    port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let service =
        Arc::new(ExecutorService::boot_with_port(config.clone(), Arc::new(port)).expect("service"));
    let (mut end, client) = std::os::unix::net::UnixStream::pair().expect("pair");
    let served = {
        let service = Arc::clone(&service);
        std::thread::spawn(move || service.serve_stream(&mut end))
    };
    let mut adapter =
        RemoteExecutor::connect(client, &coordinator_binding(), now_ms()).expect("session");

    // A prepared request the credential binds to — staging is bound
    // to the launch-config digest, independent of the mount flag.
    let mut config_json = launch_config(now_seconds() + 3600);
    config_json["runtime_auth_mount"] = json!(false);
    let receipt = adapter
        .issue(
            "op-prepare",
            OperationKind::Prepare,
            REQUEST_ID,
            INVOCATION_ID,
            &request_digest(),
            prepare_payload(&config_json),
        )
        .expect("prepare");
    assert_eq!(receipt.result["status"], "prepared");

    let ack = adapter
        .deliver_credential(
            REQUEST_ID,
            INVOCATION_ID,
            &launch_config_digest_of(&config_json),
            b"runtime-secret",
        )
        .expect("ack");
    assert_eq!(ack.status, "staged");
    let staged = service_fixture_state(&dir)
        .request_path(REQUEST_ID)
        .join("runtime-auth");
    assert_eq!(
        std::fs::read(&staged).expect("credential"),
        b"runtime-secret"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&staged)
                .expect("credential metadata")
                .permissions()
                .mode()
                & 0o777,
            0o600,
            "the staged credential is owner-only from creation"
        );
    }

    drop(adapter);
    served.join().expect("session ended").expect("stream");
}

/// An uncontained endpoint refuses `runtime_auth_mount` at prepare —
/// the mount is a containment mechanism the profile cannot provide —
/// and never advertises `runtime_auth_delivery` in its honest
/// capability set.
#[test]
fn an_uncontained_endpoint_refuses_runtime_auth_at_prepare() {
    let fx = fixture("uncontained-runtime-auth");
    assert!(
        !fx.service
            .declared_capabilities()
            .iter()
            .any(|c| c == "runtime_auth_delivery"),
        "an uncontained endpoint never claims runtime-auth delivery"
    );
    let mut config = launch_config(now_seconds() + 3600);
    config["runtime_auth_mount"] = json!(true);
    let receipt = issue(
        &fx.service,
        "op-prepare",
        OperationKind::Prepare,
        prepare_payload(&config),
    )
    .expect("receipt");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "capability_missing");
}

/// The staged `runtime-auth` file's retention ends with the terminal
/// answer, not with a stop proof that requires a process record: a
/// refused start, a proven-not-started start, and a `prepared` record
/// whose bound deadline has passed each drop the file.
#[test]
fn staged_credentials_are_removed_after_start_refusal_or_prepare_expiry() {
    // (a) A refused start — the durable answer is terminal for the
    // request, so the staged secret's retention ends with it.
    let fx = fixture("cred-refused-start");
    let deadline = now_seconds() + 3600;
    let config = launch_config(deadline);
    let receipt = issue(
        &fx.service,
        "op-prepare",
        OperationKind::Prepare,
        prepare_payload(&config),
    )
    .expect("receipt");
    assert_eq!(receipt.result["status"], "prepared");
    let staged = fx.state.request_path(REQUEST_ID).join("runtime-auth");
    let ack = fx.service.handle_credential(&CredentialDelivery::new(
        REQUEST_ID,
        INVOCATION_ID,
        &launch_config_digest_of(&config),
        b"runtime-secret",
    ));
    assert_eq!(ack.status, "staged");
    assert!(staged.is_file(), "the credential is staged");

    let receipt = issue(
        &fx.service,
        "op-start",
        OperationKind::Start,
        json!({
            "prepared_id": "prep-wrong",
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("receipt");
    assert_eq!(receipt.result["status"], "refused");
    assert!(
        !staged.exists(),
        "a refused start releases the staged credential"
    );

    // (b) A start that can prove no process exists releases the same
    // way — here a staged provider contract the launch's re-validation
    // refuses, a `known_not_started` independent of the deadline sweep.
    let fx = fixture("cred-not-started");
    let deadline = now_seconds() + 3600;
    let config = launch_config(deadline);
    let mut payload = prepare_payload(&config);
    let doc = b"not-a-bindings-document";
    payload["items"].as_array_mut().unwrap().push(json!({
        "item_id": "provider-config",
        "dest": "provider",
        "path": "provider-config",
        "digest": item_content_digest(doc),
        "bytes": doc.len(),
        "data_b64": workloop_executor::auth::base64_nopad_encode(doc),
    }));
    let receipt =
        issue(&fx.service, "op-prepare", OperationKind::Prepare, payload).expect("receipt");
    assert_eq!(receipt.result["status"], "prepared");
    let staged = fx.state.request_path(REQUEST_ID).join("runtime-auth");
    let ack = fx.service.handle_credential(&CredentialDelivery::new(
        REQUEST_ID,
        INVOCATION_ID,
        &launch_config_digest_of(&config),
        b"runtime-secret",
    ));
    assert_eq!(ack.status, "staged");
    let receipt = issue(
        &fx.service,
        "op-start",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &request_digest()[..16]),
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("receipt");
    assert_eq!(receipt.result["status"], "known_not_started");
    assert!(
        !staged.exists(),
        "a proven-not-started answer releases the staged credential"
    );

    // (c) A `prepared` request whose bound deadline has passed can
    // never launch — the sweep's next pass drops the staged secret
    // without waiting on an acknowledgement that may never arrive.
    let fx = fixture("cred-prepared-expiry");
    let deadline = now_seconds() + 2;
    let config = launch_config(deadline);
    let receipt = issue(
        &fx.service,
        "op-prepare",
        OperationKind::Prepare,
        prepare_payload(&config),
    )
    .expect("receipt");
    assert_eq!(receipt.result["status"], "prepared");
    let staged = fx.state.request_path(REQUEST_ID).join("runtime-auth");
    let ack = fx.service.handle_credential(&CredentialDelivery::new(
        REQUEST_ID,
        INVOCATION_ID,
        &launch_config_digest_of(&config),
        b"runtime-secret",
    ));
    assert_eq!(ack.status, "staged");
    while now_ms() <= deadline * 1000 {
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    // Any incoming op ticks the deadline sweep.
    let _ = issue(&fx.service, "op-observe", OperationKind::Observe, json!({}));
    assert!(
        !staged.exists(),
        "an expired prepared request's staged credential is swept"
    );
}

/// A `prepared` record bound to a dead incarnation can never launch —
/// no incarnation may adopt a bound request — so the settlement sweep
/// (#758) closes it to a `never_started` proof on the first pass and
/// the staged credential's retention ends with that proof, the same
/// removal point a live-bound record reaches at stop proof.
#[test]
fn a_prepared_record_bound_to_a_dead_incarnation_releases_its_staged_credential() {
    let dir = test_dir("cred-dead-incarnation");
    write_credentials(&dir);
    let port = ScriptedProcessControl::new();
    port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let service_a = ExecutorService::boot_with_port(endpoint_config(&dir), Arc::new(port.clone()))
        .expect("service boots");
    let incarnation_a = service_a.incarnation().to_string();

    let deadline = now_seconds() + 3;
    let config = launch_config(deadline);
    let receipt = issue(
        &service_a,
        "op-prepare",
        OperationKind::Prepare,
        prepare_payload(&config),
    )
    .expect("receipt");
    assert_eq!(receipt.result["status"], "prepared");
    let staged = service_fixture_state(&dir)
        .request_path(REQUEST_ID)
        .join("runtime-auth");
    let ack = service_a.handle_credential(&CredentialDelivery::new(
        REQUEST_ID,
        INVOCATION_ID,
        &launch_config_digest_of(&config),
        b"runtime-secret",
    ));
    assert_eq!(ack.status, "staged");
    assert!(staged.is_file(), "the credential is staged");
    drop(service_a);

    // The reboot mints a fresh incarnation; the record stays bound to
    // the dead one — and the first command's settlement pass closes
    // it: `prepared` can never produce a writer (its start intent can
    // never commit), so the `never_started` proof lands and the staged
    // credential's retention ends with it.
    let service_b = ExecutorService::boot_with_port(endpoint_config(&dir), Arc::new(port))
        .expect("service reboots");
    assert_ne!(service_b.incarnation(), incarnation_a);
    let _ = issue(
        &service_b,
        "op-observe-1",
        OperationKind::Observe,
        json!({}),
    );
    let proof = service_fixture_state(&dir)
        .stop_proof(REQUEST_ID)
        .expect("proof")
        .expect("never_started proof");
    assert_eq!(proof.manner, "never_started");
    assert_eq!(
        proof.incarnation_id, incarnation_a,
        "the proof binds the dead incarnation the record is bound to"
    );
    assert!(
        !staged.exists(),
        "a prepared record bound to a dead incarnation releases its staged credential at settlement"
    );
}

fn service_fixture_state(dir: &Path) -> EndpointState {
    EndpointState::open(dir.join("state")).expect("state")
}

// ---------------------------------------------------------------------
// Deadline enforcement (executor-side)
// ---------------------------------------------------------------------

#[test]
fn the_executor_enforces_the_authorized_runtime_itself() {
    let fx = fixture("deadline-enforce");
    // Far enough out to start, close enough to expire in-test. The
    // deadline is checked after start, not raced against the second
    // boundary the way a `now_seconds() + 1` window was.
    let deadline = now_seconds() + 2;
    let config = launch_config(deadline);
    let receipt = issue(
        &fx.service,
        "op-prepare",
        OperationKind::Prepare,
        prepare_payload(&config),
    )
    .expect("receipt");
    assert_eq!(receipt.result["status"], "prepared");

    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = issue(
        &fx.service,
        "op-start",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &request_digest()[..16]),
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("receipt");
    assert_eq!(receipt.result["status"], "started");

    while now_ms() <= deadline * 1000 {
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    let receipt =
        issue(&fx.service, "op-observe", OperationKind::Observe, json!({})).expect("observe");
    // The executor stopped it under the bound deadline — the worker
    // got the full signaled-escalation proof, no coordinator needed.
    assert_eq!(receipt.result["status"], "stopped");
    assert_eq!(receipt.result["proof"]["manner"], "signaled");
}

// ---------------------------------------------------------------------
// Start fencing after stop intent and unproven outcomes
// ---------------------------------------------------------------------

#[test]
fn a_delayed_start_after_stop_intent_is_refused_not_replayed() {
    let fx = fixture("stop-then-start");
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start(&fx.service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "started");

    let receipt = issue(
        &fx.service,
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("stop");
    assert_eq!(receipt.result["status"], "stopped");

    // A delayed start on a fresh operation id must be refused by the
    // durable stop intent — the recorded process evidence may not
    // answer `started` for an Invocation already proven stopped.
    let receipt = start(&fx.service, "op-start-late", deadline);
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(
        receipt.result["reason"], "request_identity_mismatch",
        "the durable stop intent refuses the delayed start"
    );
    assert_eq!(fx.port.spawn_calls(), 1);
}

#[test]
fn a_second_start_after_an_unknown_outcome_stays_unknown() {
    let fx = fixture("unknown-then-start");
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    // Identity capture failed after a possible spawn — the record
    // advances to `live_unknown` and the workspace now exists.
    fx.port.push_plan(SpawnPlan::Unknown {
        reason: "identity capture failed".into(),
    });
    let receipt = start(&fx.service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "unknown");

    // A second start with a new operation id must replay the recorded
    // `unknown` — never re-dispatch (a second writer) and never
    // answer `known_not_started` (durable state cannot prove no
    // process exists).
    let receipt = start(&fx.service, "op-start-2", deadline);
    assert_eq!(receipt.result["status"], "unknown");
    assert_eq!(receipt.result["reason"], "process_identity_unavailable");
    assert_eq!(fx.port.spawn_calls(), 1);
}

#[test]
fn a_proven_stop_advances_the_record_and_frees_the_slot() {
    let fx = fixture("slot-freed");
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start(&fx.service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "started");

    // A second request prepares while the first is live.
    let config = launch_config(deadline);
    let other_identity = ExecutorIdentity {
        request_id: "e-9:inv:9".into(),
        invocation_id: "inv-42".into(),
        request_digest: sha256_hex("taisan.test.request", b"other"),
        ..identity(&fx.service)
    };
    let prepare2 = ExecutorCommandV1::new(
        other_identity.clone(),
        "op-prepare-2",
        OperationKind::Prepare,
        prepare_payload(&config),
    )
    .expect("command");
    let receipt = issue_command(&fx.service, &prepare2).expect("receipt");
    assert_eq!(receipt.result["status"], "prepared");

    // The first Invocation exits; observe proves the stop. The proof
    // must advance the durable record — a stale `started` state would
    // pin its execution slot until collect/ack.
    fx.port.exit_all(0);
    let receipt =
        issue(&fx.service, "op-observe", OperationKind::Observe, json!({})).expect("observe");
    assert_eq!(receipt.result["status"], "stopped");
    assert_eq!(
        fx.state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "stopped"
    );

    // The freed slot admits the second request's start.
    fx.port.push_plan(SpawnPlan::Resident);
    let start2 = ExecutorCommandV1::new(
        other_identity,
        "op-start-2",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &sha256_hex("taisan.test.request", b"other")[..16]),
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("command");
    let receipt = issue_command(&fx.service, &start2).expect("receipt");
    assert_eq!(receipt.result["status"], "started");
    assert_eq!(fx.port.spawn_calls(), 2);
}

/// A `started` record bound to a dead incarnation must not hold the
/// single execution slot past its sealed deadline: the sweep is the
/// only removal path — every command to the orphaned record is refused
/// `incarnation_mismatch`, so without enforcement the slot stays wedged
/// until operator intervention (#758, production wedge behind #818).
/// Before the deadline the conservative hold stands — the dead
/// incarnation's writer may still be running inside its authorized
/// interval.
#[test]
fn a_live_record_bound_to_a_dead_incarnation_releases_the_slot_at_expiry() {
    let dir = test_dir("dead-incarnation-slot");
    write_credentials(&dir);
    let port = ScriptedProcessControl::new();
    port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let service_a = ExecutorService::boot_with_port(endpoint_config(&dir), Arc::new(port.clone()))
        .expect("service boots");
    let incarnation_a = service_a.incarnation().to_string();

    // The first request starts under the first incarnation with a
    // deadline that expires while the record is orphaned.
    let deadline = now_seconds() + 3;
    let config = launch_config(deadline);
    let receipt = issue(
        &service_a,
        "op-prepare",
        OperationKind::Prepare,
        prepare_payload(&config),
    )
    .expect("receipt");
    assert_eq!(receipt.result["status"], "prepared");
    port.push_plan(SpawnPlan::Resident);
    let receipt = issue(
        &service_a,
        "op-start",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &request_digest()[..16]),
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("receipt");
    assert_eq!(receipt.result["status"], "started");
    drop(service_a);

    // The reboot mints a fresh incarnation; the live record stays
    // bound to the dead one. No command can inspect it — observe and
    // request_stop never reach the runner's incarnation gate; the
    // request-identity check refuses them first.
    let service_b = ExecutorService::boot_with_port(endpoint_config(&dir), Arc::new(port.clone()))
        .expect("service reboots");
    assert_ne!(service_b.incarnation(), incarnation_a);
    let receipt =
        issue(&service_b, "op-observe", OperationKind::Observe, json!({})).expect("observe");
    assert_eq!(receipt.result["status"], "unknown");
    assert_eq!(receipt.result["reason"], "request_identity_mismatch");

    // A second request prepares under the live incarnation; its start
    // is refused while the orphaned record sits inside its authorized
    // deadline — the dead incarnation's writer may still be running.
    let other_identity = ExecutorIdentity {
        request_id: "e-9:inv:9".into(),
        invocation_id: "inv-42".into(),
        request_digest: sha256_hex("taisan.test.request", b"other"),
        ..identity(&service_b)
    };
    let long_deadline = now_seconds() + 3600;
    let config2 = launch_config(long_deadline);
    let prepare2 = ExecutorCommandV1::new(
        other_identity.clone(),
        "op-prepare-2",
        OperationKind::Prepare,
        prepare_payload(&config2),
    )
    .expect("command");
    let receipt = issue_command(&service_b, &prepare2).expect("receipt");
    assert_eq!(receipt.result["status"], "prepared");
    let start2 = ExecutorCommandV1::new(
        other_identity.clone(),
        "op-start-2",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &sha256_hex("taisan.test.request", b"other")[..16]),
            "launch_config_digest": launch_config_digest_of(&config2),
        }),
    )
    .expect("command");
    let receipt = issue_command(&service_b, &start2).expect("receipt");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "limit_exceeded");

    // Past the bound deadline the sweep enforces the orphaned record
    // itself — the recorded identities are unauthorized runtime under
    // any incarnation. The next handled command proves the stop,
    // advances the record, and frees the slot.
    while now_ms() <= deadline * 1000 {
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    port.push_plan(SpawnPlan::Resident);
    let start2_retry = ExecutorCommandV1::new(
        other_identity,
        "op-start-2-retry",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &sha256_hex("taisan.test.request", b"other")[..16]),
            "launch_config_digest": launch_config_digest_of(&config2),
        }),
    )
    .expect("command");
    let receipt = issue_command(&service_b, &start2_retry).expect("receipt");
    assert_eq!(
        receipt.result["status"], "started",
        "the expired dead-incarnation record must not hold the slot"
    );
    let state = service_fixture_state(&dir);
    let record = state.request(REQUEST_ID).expect("request").expect("record");
    assert_eq!(record.state, "stopped");
    assert!(
        state.stop_proof(REQUEST_ID).expect("stop proof").is_some(),
        "the sweep leaves a durable stop proof for the orphaned record"
    );
}

#[cfg(unix)]
#[test]
fn a_start_intent_that_cannot_commit_spawns_nothing() {
    use std::os::unix::fs::PermissionsExt;
    let fx = fixture("unwritable-binding");
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);

    // The durable start intent must commit before any spawn: with the
    // request's binding directory unwritable the start answers
    // `unknown`, spawns nothing, and leaves the record `prepared` so a
    // repaired store retries cleanly.
    let request_dir = fx.state.request_path(REQUEST_ID);
    let saved = std::fs::metadata(&request_dir)
        .expect("metadata")
        .permissions();
    let mut readonly = saved.clone();
    readonly.set_mode(0o555);
    std::fs::set_permissions(&request_dir, readonly).expect("readonly");
    // A privileged runner ignores the mode bits — probe for that and
    // skip rather than assert a guarantee this environment lacks.
    if std::fs::write(request_dir.join(".perm-probe"), b"x").is_ok() {
        let _ = std::fs::remove_file(request_dir.join(".perm-probe"));
        std::fs::set_permissions(&request_dir, saved).expect("restore");
        return;
    }

    let receipt = start(&fx.service, "op-start", deadline);

    std::fs::set_permissions(&request_dir, saved).expect("restore");
    assert_eq!(receipt.result["status"], "unknown");
    assert_eq!(receipt.result["reason"], "unavailable");
    assert_eq!(fx.port.spawn_calls(), 0);
    assert_eq!(
        fx.state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "prepared"
    );

    let receipt = start(&fx.service, "op-start-retry", deadline);
    assert_eq!(receipt.result["status"], "started");
    assert_eq!(fx.port.spawn_calls(), 1);
}

#[test]
fn an_unproven_start_keeps_the_execution_slot() {
    let fx = fixture("unproven-slot");
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    // Identity capture failed after a possible spawn — the outcome is
    // unproven, so the writer reservation must hold for everyone.
    fx.port.push_plan(SpawnPlan::Unknown {
        reason: "identity capture failed".into(),
    });
    let receipt = start(&fx.service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "unknown");

    // A different request's start is refused by the held slot — a
    // second writer is never admitted while the first is unproven.
    let config = launch_config(deadline);
    let other_identity = ExecutorIdentity {
        request_id: "e-9:inv:9".into(),
        invocation_id: "inv-42".into(),
        request_digest: sha256_hex("taisan.test.request", b"other"),
        ..identity(&fx.service)
    };
    let prepare2 = ExecutorCommandV1::new(
        other_identity.clone(),
        "op-prepare-2",
        OperationKind::Prepare,
        prepare_payload(&config),
    )
    .expect("command");
    let receipt = issue_command(&fx.service, &prepare2).expect("receipt");
    assert_eq!(receipt.result["status"], "prepared");

    fx.port.push_plan(SpawnPlan::Resident);
    let start2 = ExecutorCommandV1::new(
        other_identity,
        "op-start-2",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &sha256_hex("taisan.test.request", b"other")[..16]),
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("command");
    let receipt = issue_command(&fx.service, &start2).expect("receipt");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "limit_exceeded");
    assert_eq!(fx.port.spawn_calls(), 1);
}

#[test]
fn an_unverifiable_descendant_is_never_a_silent_stopped() {
    let fx = fixture("unknown-descendant");
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start(&fx.service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "started");
    let leader = fx.port.spawned()[0].pid;

    // A setsid-escaped descendant is merged into the recorded set by
    // the stop-time snapshot; its liveness read is unverifiable, so
    // nothing may report `stopped` while it is unaccounted for.
    let child = fx.port.adopt_child(leader);
    fx.port
        .set_inspect_unknown(child, Some("liveness read unavailable".into()));

    let receipt = issue(
        &fx.service,
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("stop");
    assert_eq!(receipt.result["status"], "unknown");
    assert!(
        fx.state.stop_proof(REQUEST_ID).expect("proof").is_none(),
        "no stop proof exists while a recorded identity is unverifiable"
    );
    assert_eq!(
        fx.state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "started"
    );
}

#[test]
fn an_unverifiable_group_member_is_never_a_silent_stopped() {
    let fx = fixture("unknown-group-member");
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start(&fx.service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "started");
    let leader = fx.port.spawned()[0].pid;

    // A group member adopted after the launch snapshot is only
    // visible through group_members; an unverifiable read on it must
    // keep the leader's own exit from releasing a stop proof.
    let member = fx.port.adopt_child_in_group(leader, "group-writer");
    fx.port
        .set_inspect_unknown(member, Some("liveness read unavailable".into()));
    fx.port.exit(leader, 0);

    let receipt =
        issue(&fx.service, "op-observe", OperationKind::Observe, json!({})).expect("observe");
    assert_eq!(receipt.result["status"], "unknown");
    assert!(
        fx.state.stop_proof(REQUEST_ID).expect("proof").is_none(),
        "no stop proof exists while a group member is unverifiable"
    );
    assert_eq!(
        fx.state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "started"
    );
}

// ---------------------------------------------------------------------
// Dead-incarnation settlement sweep (#758)
//
// A binding whose `bound_incarnation_id` is not the serving
// incarnation's is re-evaluated on every command: provable custody
// closes to a durable `stopped` proof bound to the dead incarnation —
// `never_started` for a `prepared` record, `exit` for a recorded
// identity set inspected gone, `swept` for an unrecorded spawn whose
// directory tree enumerates completely empty — and ambiguous custody
// stays fail-closed forever.
// ---------------------------------------------------------------------

/// A scripted process table with the declaration probe every
/// `prepare` drives.
fn scripted_port() -> ScriptedProcessControl {
    let port = ScriptedProcessControl::new();
    port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    port
}

fn booted_service(config: &EndpointConfig, port: &ScriptedProcessControl) -> ExecutorService {
    ExecutorService::boot_with_port(config.clone(), Arc::new(port.clone())).expect("service")
}

/// The identity a coordinator resends for a dead-incarnation binding:
/// the current request defaults bound to the recorded incarnation.
fn dead_identity(service: &ExecutorService, incarnation: &str) -> ExecutorIdentity {
    ExecutorIdentity {
        bound_incarnation_id: incarnation.into(),
        ..identity(service)
    }
}

/// Age a record's start-intent write past the spawn-to-visible window
/// so the custody enumeration — not the visibility bound — is the gate
/// the test exercises. The sweep anchors the window on the binding's
/// own durable write time (start intent commits before spawn).
fn backdate_binding(state: &EndpointState, request_id: &str) {
    let path = state.request_path(request_id).join("binding.json");
    std::fs::File::options()
        .write(true)
        .open(&path)
        .expect("binding file")
        .set_modified(
            std::time::SystemTime::now()
                - std::time::Duration::from_secs(
                    (workloop_exec::supervisor::UNIDENTIFIED_LAUNCH_ABSENT_SECONDS + 60) as u64,
                ),
        )
        .expect("backdate binding");
}

/// Simulate a custody enumeration that already completed empty a
/// full window ago: the durable `sweep_observed` marker the sweep
/// writes on its first complete empty pass, aged past the bound, so
/// a later empty pass is proof rather than a first observation.
fn backdate_sweep_observation(state: &EndpointState, request_id: &str) {
    let path = state.request_path(request_id).join("sweep_observed.json");
    std::fs::File::create(&path)
        .expect("observation marker")
        .set_modified(
            std::time::SystemTime::now()
                - std::time::Duration::from_secs(
                    (workloop_exec::supervisor::UNIDENTIFIED_LAUNCH_ABSENT_SECONDS + 60) as u64,
                ),
        )
        .expect("backdate observation");
}

/// The incident shape: a recorded start whose spawn outcome never
/// durably landed — `live_unknown`, no process record — on a
/// incarnation that is now dead. The request's directory tree is the
/// only working directory the launch could have spawned into; its
/// complete empty enumeration proves nothing attributable survives,
/// so the sweep closes the binding to a `swept` proof that frees the
/// single execution slot.
#[test]
fn the_sweep_settles_a_dead_incarnations_unrecorded_start_and_frees_the_slot() {
    let dir = test_dir("sweep-unrecorded");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = scripted_port();
    let service = booted_service(&config, &port);
    let first_incarnation = service.incarnation().to_string();
    let state = EndpointState::open(dir.join("state")).expect("state");

    let deadline = now_seconds() + 3600;
    let _ = prepare(&service, "op-prepare", deadline);
    port.push_plan(SpawnPlan::Unknown {
        reason: "identity capture failed".into(),
    });
    let receipt = start(&service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "unknown");
    // The spawn ran but its outcome was never recorded — and the
    // writer is gone before any incarnation can prove it.
    port.exit_all(0);
    // Past every sweep bound: the custody enumeration, not the
    // visibility windows, is the gate under test.
    backdate_binding(&state, REQUEST_ID);
    backdate_sweep_observation(&state, REQUEST_ID);

    let service2 = booted_service(&config, &port);
    assert_ne!(service2.incarnation(), first_incarnation);
    // The first command on the new incarnation runs the sweep.
    let observe = ExecutorCommandV1::new(
        dead_identity(&service2, &first_incarnation),
        "op-observe",
        OperationKind::Observe,
        json!({}),
    )
    .expect("command");
    let receipt = issue_command(&service2, &observe).expect("receipt");
    assert_eq!(receipt.result["status"], "stopped");
    assert_eq!(receipt.result["proof"]["manner"], "swept");
    assert_eq!(
        receipt.result["proof"]["incarnation_id"], first_incarnation,
        "the proof binds the incarnation that held the start — what the coordinator's terminal path releases"
    );
    let proof = state
        .stop_proof(REQUEST_ID)
        .expect("proof")
        .expect("swept proof");
    assert_eq!(proof.manner, "swept");
    assert_eq!(proof.incarnation_id, first_incarnation);
    assert_eq!(
        state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "stopped"
    );

    // The reclaimed slot admits the next request's start.
    let config = launch_config(deadline);
    let other_identity = ExecutorIdentity {
        request_id: "e-9:inv:9".into(),
        invocation_id: "inv-42".into(),
        request_digest: sha256_hex("taisan.test.request", b"other"),
        ..identity(&service2)
    };
    let prepare2 = ExecutorCommandV1::new(
        other_identity.clone(),
        "op-prepare-2",
        OperationKind::Prepare,
        prepare_payload(&config),
    )
    .expect("command");
    let receipt = issue_command(&service2, &prepare2).expect("receipt");
    assert_eq!(receipt.result["status"], "prepared");
    port.push_plan(SpawnPlan::Resident);
    let start2 = ExecutorCommandV1::new(
        other_identity,
        "op-start-2",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &sha256_hex("taisan.test.request", b"other")[..16]),
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("command");
    let receipt = issue_command(&service2, &start2).expect("receipt");
    assert_eq!(receipt.result["status"], "started");
}

/// Contract §8: the settlement sweep runs *on boot* — dead-incarnation
/// residue settles before the service answers any command, not only
/// on the first `handle` or the serve ticker's next pass.
#[test]
fn the_sweep_settles_dead_incarnation_residue_at_boot() {
    let dir = test_dir("sweep-at-boot");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = scripted_port();
    let service = booted_service(&config, &port);
    let first_incarnation = service.incarnation().to_string();
    let state = EndpointState::open(dir.join("state")).expect("state");

    let deadline = now_seconds() + 3600;
    let _ = prepare(&service, "op-prepare", deadline);
    port.push_plan(SpawnPlan::Unknown {
        reason: "identity capture failed".into(),
    });
    let receipt = start(&service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "unknown");
    port.exit_all(0);
    backdate_binding(&state, REQUEST_ID);
    backdate_sweep_observation(&state, REQUEST_ID);

    let service2 = booted_service(&config, &port);
    assert_ne!(service2.incarnation(), first_incarnation);
    // No command has ever been issued to the new incarnation — the
    // boot pass itself ran the sweep.
    let proof = state
        .stop_proof(REQUEST_ID)
        .expect("proof")
        .expect("the boot-time sweep commits the swept proof");
    assert_eq!(proof.manner, "swept");
    assert_eq!(proof.incarnation_id, first_incarnation);
    assert_eq!(
        state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "stopped"
    );
}

/// The spawn-to-visible half of the absence contract: a `live_unknown`
/// record younger than the bounded window can still sit inside the
/// fork-exec gap — argv and cwd not yet installed — so an empty
/// enumeration at that age proves nothing. The sweep keeps the slot
/// until the start-intent write outlives the bound; then the absence
/// itself must stand for the same window — a first complete empty
/// pass only stamps the durable observation, and a spawn delayed past
/// the intent window (pre-spawn work is unbounded) can never read a
/// young observation as absence.
#[test]
fn an_unrecorded_start_inside_the_visibility_window_keeps_the_slot() {
    let dir = test_dir("sweep-visibility-window");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = scripted_port();
    let service = booted_service(&config, &port);
    let first_incarnation = service.incarnation().to_string();
    let state = EndpointState::open(dir.join("state")).expect("state");

    let deadline = now_seconds() + 3600;
    let _ = prepare(&service, "op-prepare", deadline);
    port.push_plan(SpawnPlan::Unknown {
        reason: "identity capture failed".into(),
    });
    let receipt = start(&service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "unknown");
    // The dead spawn's writer — if any — is gone by the time the new
    // incarnation scans; only the spawn's age is in question.
    port.exit_all(0);

    let service2 = booted_service(&config, &port);
    let observe = |op: &str| {
        let command = ExecutorCommandV1::new(
            dead_identity(&service2, &first_incarnation),
            op,
            OperationKind::Observe,
            json!({}),
        )
        .expect("command");
        issue_command(&service2, &command).expect("receipt")
    };
    // Inside the window the empty table cannot prove the spawn never
    // became visible — no proof, the slot stays held.
    let _ = observe("op-observe");
    assert!(
        state.stop_proof(REQUEST_ID).expect("proof").is_none(),
        "a spawn inside the visibility window can never prove absent"
    );
    assert_eq!(
        state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "live_unknown"
    );

    // Once the start intent has outlived the bound, the enumeration
    // runs — but the FIRST complete empty pass only stamps the
    // observation: intent age cannot prove the spawn outlived the
    // fork-exec gap, so the absence must stand for the window too.
    backdate_binding(&state, REQUEST_ID);
    let _ = observe("op-observe-2");
    assert!(
        state.stop_proof(REQUEST_ID).expect("proof").is_none(),
        "a first empty observation is not yet proof — the window bounds spawn age, not intent age"
    );
    assert_eq!(
        state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "live_unknown"
    );

    // Once the observed absence has itself outlived the bound, the
    // same empty enumeration proves and settles.
    backdate_sweep_observation(&state, REQUEST_ID);
    let receipt = observe("op-observe-3");
    assert_eq!(receipt.result["status"], "stopped");
    assert_eq!(receipt.result["proof"]["manner"], "swept");
    assert_eq!(port.spawn_calls(), 1);
}

/// The durable proof is the commit point for the terminal state: a
/// `put_stop_proof` write that cannot land must leave the record in
/// its settle-eligible state with its staged grants held — never a
/// `stopped` record with no proof behind it, a shape no settle arm
/// ever retries and `op_collect` can never authorize. Once the write
/// lands again the next pass proves and converges.
#[test]
fn a_lost_stop_proof_write_holds_the_slot_until_the_prove_lands() {
    let dir = test_dir("sweep-lost-proof-write");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = scripted_port();
    let service = booted_service(&config, &port);
    let first_incarnation = service.incarnation().to_string();
    let state = EndpointState::open(dir.join("state")).expect("state");

    let deadline = now_seconds() + 3600;
    let _ = prepare(&service, "op-prepare", deadline);
    port.push_plan(SpawnPlan::Unknown {
        reason: "identity capture failed".into(),
    });
    let receipt = start(&service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "unknown");
    port.exit_all(0);
    backdate_binding(&state, REQUEST_ID);
    backdate_sweep_observation(&state, REQUEST_ID);

    let request_dir = state.request_path(REQUEST_ID);
    // Only the proof commit fails — a directory at its path makes the
    // atomic rename fail while every other record write still lands,
    // isolating the proof write from the advance it must gate. Planted
    // before the reboot: the boot-time sweep (contract §8) is the first
    // pass and must fail closed on the unreadable path too.
    std::fs::create_dir(request_dir.join("stop_proof.json")).expect("blocker");
    let service2 = booted_service(&config, &port);
    let observe = |op: &str| {
        let command = ExecutorCommandV1::new(
            dead_identity(&service2, &first_incarnation),
            op,
            OperationKind::Observe,
            json!({}),
        )
        .expect("command");
        issue_command(&service2, &command).expect("receipt")
    };

    let _ = observe("op-observe");
    assert!(
        state.stop_proof(REQUEST_ID).ok().flatten().is_none(),
        "the proof write could not land — none exists"
    );
    assert_eq!(
        state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "live_unknown",
        "the slot stays held while the terminal evidence is unwritten"
    );

    // The write lands again: the next pass re-runs the prove, the
    // proof commits, and the record converges to its terminal state.
    std::fs::remove_dir(request_dir.join("stop_proof.json")).expect("unblock");
    let receipt = observe("op-observe-2");
    assert_eq!(receipt.result["status"], "stopped");
    assert_eq!(receipt.result["proof"]["manner"], "swept");
    assert_eq!(
        state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "stopped"
    );
}

/// The recorded-process half of the same commit-point contract: the
/// `exit` proof's lost write keeps a `started` record — never
/// `stopped` without the proof behind it.
#[test]
fn a_lost_exit_proof_write_keeps_the_record_started() {
    let dir = test_dir("sweep-lost-exit-proof-write");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = scripted_port();
    let service = booted_service(&config, &port);
    let first_incarnation = service.incarnation().to_string();
    let state = EndpointState::open(dir.join("state")).expect("state");

    let deadline = now_seconds() + 3600;
    let _ = prepare(&service, "op-prepare", deadline);
    port.push_plan(SpawnPlan::Resident);
    let receipt = start(&service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "started");
    port.exit_all(0);

    let request_dir = state.request_path(REQUEST_ID);
    // Planted before the reboot — the boot-time sweep's prove pass is
    // the first commit attempt and must fail closed on it.
    std::fs::create_dir(request_dir.join("stop_proof.json")).expect("blocker");
    let service2 = booted_service(&config, &port);
    let observe = |op: &str| {
        let command = ExecutorCommandV1::new(
            dead_identity(&service2, &first_incarnation),
            op,
            OperationKind::Observe,
            json!({}),
        )
        .expect("command");
        issue_command(&service2, &command).expect("receipt")
    };

    let _ = observe("op-observe");
    assert!(
        state.stop_proof(REQUEST_ID).ok().flatten().is_none(),
        "the exit proof write could not land — none exists"
    );
    assert_eq!(
        state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "started",
        "the record keeps its provable state until the proof commits"
    );

    std::fs::remove_dir(request_dir.join("stop_proof.json")).expect("unblock");
    let receipt = observe("op-observe-2");
    assert_eq!(receipt.result["status"], "stopped");
    assert_eq!(receipt.result["proof"]["manner"], "exit");
    assert_eq!(
        state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "stopped"
    );
}

/// A proof no operation proved — the sweep's `swept` — must be bound
/// to the first operation that adopts it through ANY path, including
/// the unreceipted-op replay: resume answers `stopped` and binds the
/// proof's `proving_operation_id` to the replayed operation, so a
/// collect naming that operation's receipt authorizes instead of
/// dying `collection_invalid` on an empty proving id.
#[test]
fn a_replayed_request_stop_binds_a_swept_proof_to_its_operation() {
    let dir = test_dir("sweep-replayed-stop-adoption");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = scripted_port();
    let service = booted_service(&config, &port);
    let first_incarnation = service.incarnation().to_string();
    let state = EndpointState::open(dir.join("state")).expect("state");

    let deadline = now_seconds() + 3600;
    let _ = prepare(&service, "op-prepare", deadline);
    port.push_plan(SpawnPlan::Unknown {
        reason: "identity capture failed".into(),
    });
    let receipt = start(&service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "unknown");
    port.exit_all(0);
    backdate_binding(&state, REQUEST_ID);
    backdate_sweep_observation(&state, REQUEST_ID);

    let service2 = booted_service(&config, &port);
    // The incident's durable gap: the RequestStop operation committed
    // under the dead incarnation's binding but its receipt never
    // landed — the replay re-runs admission, not the effect.
    let stop_command = ExecutorCommandV1::new(
        dead_identity(&service2, &first_incarnation),
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("command");
    let op = OpRecord {
        operation_id: "op-stop".into(),
        operation_kind: OperationKind::RequestStop.as_str().into(),
        command_body_b64: workloop_executor::auth::base64_nopad_encode(
            &stop_command.to_canonical_bytes().expect("canonical"),
        ),
        command_digest: stop_command.command_digest.clone(),
        receipt_body_b64: None,
        receipt_digest: None,
    };
    state.put_operation(REQUEST_ID, &op).expect("seed op");

    // The replay itself runs the sweep first: the record settles to a
    // `swept` proof, then resume answers `stopped` — and binds the
    // proof to the operation whose receipt the coordinator carries.
    let receipt = issue_command(&service2, &stop_command).expect("receipt");
    assert_eq!(receipt.result["status"], "stopped");
    assert_eq!(receipt.result["proof"]["manner"], "swept");
    let proof = state
        .stop_proof(REQUEST_ID)
        .expect("proof")
        .expect("swept proof");
    assert_eq!(
        proof.proving_operation_id, "op-stop",
        "the replayed stop adopts the unproven proof so its receipt can authorize collection"
    );

    // The receipt this replay stored authorizes the collection.
    let request_dir = state.request_path(REQUEST_ID);
    std::fs::create_dir_all(request_dir.join("out")).expect("out");
    std::fs::write(
        request_dir.join("out/report.json"),
        br#"{"format_version":"taisan.worker.report/2","status":"completed"}"#,
    )
    .expect("report");
    let collect = ExecutorCommandV1::new(
        dead_identity(&service2, &first_incarnation),
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": receipt.receipt_digest}),
    )
    .expect("command");
    let receipt = issue_command(&service2, &collect).expect("receipt");
    assert_eq!(receipt.result["status"], "collected");
}

/// The `stopped` answer itself is backed by the committed proof:
/// when the prove's `put_stop_proof` cannot land, observe must
/// answer the transient `unavailable` and leave the record in its
/// provable state — never store a `stopped` receipt no collect can
/// authorize (the stored receipt replays byte-for-byte forever).
#[test]
fn a_lost_proof_commit_on_observe_answers_unavailable() {
    let fx = fixture("observe-lost-proof-commit");
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start(&fx.service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "started");
    fx.port.exit_all(0);

    // Only the proof commit fails — the directory blocker breaks the
    // atomic rename while the record advance could still land.
    let request_dir = fx.state.request_path(REQUEST_ID);
    std::fs::create_dir(request_dir.join("stop_proof.json")).expect("blocker");
    let receipt =
        issue(&fx.service, "op-observe", OperationKind::Observe, json!({})).expect("observe");
    assert_eq!(receipt.result["status"], "unknown");
    assert_eq!(receipt.result["reason"], "unavailable");
    assert!(
        fx.state.stop_proof(REQUEST_ID).ok().flatten().is_none(),
        "the proof write could not land — none exists"
    );
    assert_eq!(
        fx.state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "started",
        "no `stopped` answer without committed evidence — the slot stays held"
    );

    // The write lands again: a fresh operation re-runs the prove and
    // earns the real `stopped` answer.
    std::fs::remove_dir(request_dir.join("stop_proof.json")).expect("unblock");
    let receipt = issue(
        &fx.service,
        "op-observe-2",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");
    assert_eq!(receipt.result["status"], "stopped");
    assert_eq!(receipt.result["proof"]["manner"], "exit");
    assert_eq!(
        fx.state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "stopped"
    );
}

/// The same commit-point gate on the request_stop dispatch: a proof
/// commit that cannot land answers `unavailable` with the intent
/// still `requested` and the record still provable — never `proven`
/// intent plus a `stopped` record over missing evidence.
#[test]
fn a_lost_proof_commit_on_request_stop_holds_the_intent_and_slot() {
    let fx = fixture("stop-lost-proof-commit");
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start(&fx.service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "started");
    fx.port.exit_all(0);

    let request_dir = fx.state.request_path(REQUEST_ID);
    std::fs::create_dir(request_dir.join("stop_proof.json")).expect("blocker");
    let receipt = issue(
        &fx.service,
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("stop");
    assert_eq!(receipt.result["status"], "unknown");
    assert_eq!(receipt.result["reason"], "unavailable");
    assert!(
        fx.state.stop_proof(REQUEST_ID).ok().flatten().is_none(),
        "the proof write could not land — none exists"
    );
    assert_eq!(
        fx.state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "started",
        "the slot stays held while the terminal evidence is unwritten"
    );
    assert_eq!(
        fx.state
            .stop_intent(REQUEST_ID)
            .expect("intent")
            .expect("stop intent")
            .state,
        "requested",
        "the intent is not marked proven over a proof that never committed"
    );

    std::fs::remove_dir(request_dir.join("stop_proof.json")).expect("unblock");
    let receipt = issue(
        &fx.service,
        "op-stop-2",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("stop");
    assert_eq!(receipt.result["status"], "stopped");
    assert_eq!(
        fx.state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "stopped"
    );
}

/// The replay half of the answer's commit point: a durable proof
/// whose `proving_operation_id` is still unbound — the sweep's own
/// write — must not earn a `stopped` answer while the adoption
/// write cannot land; the replay answers the transient
/// `unavailable`, and the same replay binds and answers `stopped`
/// once writes land again.
#[test]
#[cfg(unix)]
fn a_replayed_stop_on_an_unbound_proof_answers_unavailable_until_it_binds() {
    use std::os::unix::fs::PermissionsExt;
    let dir = test_dir("sweep-replayed-stop-unbound");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = scripted_port();
    let service = booted_service(&config, &port);
    let first_incarnation = service.incarnation().to_string();
    let state = EndpointState::open(dir.join("state")).expect("state");

    let deadline = now_seconds() + 3600;
    let _ = prepare(&service, "op-prepare", deadline);
    port.push_plan(SpawnPlan::Unknown {
        reason: "identity capture failed".into(),
    });
    let receipt = start(&service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "unknown");
    port.exit_all(0);
    backdate_binding(&state, REQUEST_ID);
    backdate_sweep_observation(&state, REQUEST_ID);

    let service2 = booted_service(&config, &port);
    // The unreceipted RequestStop is recorded before the sweep runs.
    let stop_command = ExecutorCommandV1::new(
        dead_identity(&service2, &first_incarnation),
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("command");
    let op = OpRecord {
        operation_id: "op-stop".into(),
        operation_kind: OperationKind::RequestStop.as_str().into(),
        command_body_b64: workloop_executor::auth::base64_nopad_encode(
            &stop_command.to_canonical_bytes().expect("canonical"),
        ),
        command_digest: stop_command.command_digest.clone(),
        receipt_body_b64: None,
        receipt_digest: None,
    };
    state.put_operation(REQUEST_ID, &op).expect("seed op");

    // A command for a different request runs the sweep without any
    // operation adopting the proof: `swept` lands unbound.
    let other_identity = ExecutorIdentity {
        request_id: "e-9:inv:9".into(),
        invocation_id: "inv-42".into(),
        request_digest: sha256_hex("taisan.test.request", b"other"),
        ..identity(&service2)
    };
    let prepare2 = ExecutorCommandV1::new(
        other_identity,
        "op-prepare-2",
        OperationKind::Prepare,
        prepare_payload(&launch_config(deadline)),
    )
    .expect("command");
    let _ = issue_command(&service2, &prepare2).expect("receipt");
    assert_eq!(
        state
            .stop_proof(REQUEST_ID)
            .expect("proof")
            .expect("swept proof")
            .proving_operation_id,
        "",
        "the sweep's proof is committed but proves no operation yet"
    );

    // The request dir refuses the adoption write — the replay must
    // not answer `stopped` over a proof collect cannot authorize.
    let request_dir = state.request_path(REQUEST_ID);
    let original = std::fs::metadata(&request_dir).unwrap().permissions();
    let mut read_only = original.clone();
    read_only.set_mode(0o500);
    std::fs::set_permissions(&request_dir, read_only).unwrap();
    let receipt = issue_command(&service2, &stop_command).expect("receipt");
    assert_eq!(receipt.result["status"], "unknown");
    assert_eq!(receipt.result["reason"], "unavailable");

    // The op's `unknown` answer is durable like every receipt — the
    // resend replays it; a fresh operation id runs the adoption anew,
    // binds the proof, and earns the `stopped` collect authorizes.
    std::fs::set_permissions(&request_dir, original).unwrap();
    let receipt = issue_command(&service2, &stop_command).expect("receipt");
    assert_eq!(receipt.result["status"], "unknown");
    let stop2 = ExecutorCommandV1::new(
        dead_identity(&service2, &first_incarnation),
        "op-stop-2",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("command");
    let receipt = issue_command(&service2, &stop2).expect("receipt");
    assert_eq!(receipt.result["status"], "stopped");
    assert_eq!(receipt.result["proof"]["manner"], "swept");
    assert_eq!(
        state
            .stop_proof(REQUEST_ID)
            .expect("proof")
            .expect("swept proof")
            .proving_operation_id,
        "op-stop-2"
    );
}

/// The slot holder the sweep must never touch: a live writer bound to
/// the serving incarnation, recorded leader alive, inside its bound
/// deadline. Re-running the sweep changes nothing — no proof, no
/// signal, the record stays `started`.
#[test]
fn a_live_writer_within_its_deadline_is_never_swept() {
    let fx = fixture("sweep-live-writer");
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start(&fx.service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "started");

    let receipt =
        issue(&fx.service, "op-observe", OperationKind::Observe, json!({})).expect("observe");
    assert_eq!(receipt.result["status"], "running");
    assert!(
        fx.state.stop_proof(REQUEST_ID).expect("proof").is_none(),
        "a live writer inside its bound deadline is never released"
    );
    assert!(
        fx.port.signals().is_empty(),
        "the sweep signals nothing on a live in-deadline writer"
    );
    assert_eq!(
        fx.state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "started"
    );
}

/// The unrecorded-spawn arm's fail-closed side: the dead
/// incarnation's start left a live writer whose argv still carries
/// the launch signature — custody is attributable wherever its cwd
/// sits, so the sweep writes no proof and the slot stays held. A
/// signature scan that cannot prove completeness fails closed the
/// same way.
#[test]
fn an_unrecorded_survivor_or_incomplete_scan_keeps_the_slot() {
    let dir = test_dir("sweep-survivor");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = scripted_port();
    let service = booted_service(&config, &port);
    let first_incarnation = service.incarnation().to_string();
    let state = EndpointState::open(dir.join("state")).expect("state");

    let deadline = now_seconds() + 3600;
    let _ = prepare(&service, "op-prepare", deadline);
    port.push_plan(SpawnPlan::Unknown {
        reason: "identity capture failed".into(),
    });
    let receipt = start(&service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "unknown");
    // The writer the endpoint never recorded is still alive —
    // custody is uncertain, never absent.
    backdate_binding(&state, REQUEST_ID);

    let service2 = booted_service(&config, &port);
    // First pass: the signature enumeration cannot prove
    // completeness — a gap is never an absence.
    port.fail_next_process_scan("process table read unavailable");
    let observe = ExecutorCommandV1::new(
        dead_identity(&service2, &first_incarnation),
        "op-observe",
        OperationKind::Observe,
        json!({}),
    )
    .expect("command");
    let _ = issue_command(&service2, &observe).expect("receipt");
    assert!(
        state.stop_proof(REQUEST_ID).expect("proof").is_none(),
        "an incomplete custody enumeration never releases"
    );
    assert_eq!(
        state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "live_unknown"
    );

    // Second pass: the complete enumeration matches the survivor's
    // launch signature — ambiguous custody, still no proof.
    let observe2 = ExecutorCommandV1::new(
        dead_identity(&service2, &first_incarnation),
        "op-observe-2",
        OperationKind::Observe,
        json!({}),
    )
    .expect("command");
    let _ = issue_command(&service2, &observe2).expect("receipt");
    assert!(
        state.stop_proof(REQUEST_ID).expect("proof").is_none(),
        "a live attributable process in the request tree never releases"
    );
    assert_eq!(
        state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "live_unknown"
    );

    // The held slot still refuses a second writer.
    let config = launch_config(deadline);
    let other_identity = ExecutorIdentity {
        request_id: "e-9:inv:9".into(),
        invocation_id: "inv-42".into(),
        request_digest: sha256_hex("taisan.test.request", b"other"),
        ..identity(&service2)
    };
    let prepare2 = ExecutorCommandV1::new(
        other_identity.clone(),
        "op-prepare-2",
        OperationKind::Prepare,
        prepare_payload(&config),
    )
    .expect("command");
    let receipt = issue_command(&service2, &prepare2).expect("receipt");
    assert_eq!(receipt.result["status"], "prepared");
    port.push_plan(SpawnPlan::Resident);
    let start2 = ExecutorCommandV1::new(
        other_identity,
        "op-start-2",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &sha256_hex("taisan.test.request", b"other")[..16]),
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("command");
    let receipt = issue_command(&service2, &start2).expect("receipt");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "limit_exceeded");
    assert_eq!(port.spawn_calls(), 1);
}

/// Why the signature scan exists: the dead incarnation's writer
/// moved off its spawn directory — a chdir, or a contained tree
/// whose cwd never spelled the host path — so the request's
/// directory tree reports no occupant while the writer lives. The
/// launch's argv still signs it: no proof, slot held.
#[test]
fn an_unrecorded_survivor_outside_the_request_tree_keeps_the_slot() {
    let dir = test_dir("sweep-escaped-cwd");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = scripted_port();
    let service = booted_service(&config, &port);
    let first_incarnation = service.incarnation().to_string();
    let state = EndpointState::open(dir.join("state")).expect("state");

    let deadline = now_seconds() + 3600;
    let _ = prepare(&service, "op-prepare", deadline);
    port.push_plan(SpawnPlan::Unknown {
        reason: "identity capture failed".into(),
    });
    let receipt = start(&service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "unknown");
    // The writer moved off the request tree — the directory
    // enumeration can no longer attribute it, but its argv still
    // carries the launch signature.
    port.set_cwd(port.spawned()[0].pid, &std::env::temp_dir());
    backdate_binding(&state, REQUEST_ID);

    let service2 = booted_service(&config, &port);
    let observe = ExecutorCommandV1::new(
        dead_identity(&service2, &first_incarnation),
        "op-observe",
        OperationKind::Observe,
        json!({}),
    )
    .expect("command");
    let _ = issue_command(&service2, &observe).expect("receipt");
    assert!(
        state.stop_proof(REQUEST_ID).expect("proof").is_none(),
        "a live writer that left its launch directory never releases"
    );
    assert_eq!(
        state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "live_unknown"
    );
}

/// Every enumeration member must complete before absence is proven:
/// a failed signature scan and a failed directory scan are gaps,
/// never answers — and each pass re-enumerates, so the binding
/// settles once the whole custody picture comes back empty.
#[test]
fn an_incomplete_custody_enumeration_keeps_the_slot() {
    let dir = test_dir("sweep-incomplete");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = scripted_port();
    let service = booted_service(&config, &port);
    let first_incarnation = service.incarnation().to_string();
    let state = EndpointState::open(dir.join("state")).expect("state");

    let deadline = now_seconds() + 3600;
    let _ = prepare(&service, "op-prepare", deadline);
    port.push_plan(SpawnPlan::Unknown {
        reason: "identity capture failed".into(),
    });
    let receipt = start(&service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "unknown");
    port.exit_all(0);
    backdate_binding(&state, REQUEST_ID);
    backdate_sweep_observation(&state, REQUEST_ID);

    // Pass 1 is the boot-time sweep itself (contract §8): queue the
    // signature-scan failure for it — the pass returns before the
    // directory scan, whose queued failure survives to pass 2.
    port.fail_next_process_scan("process table read unavailable");
    port.fail_next_directory_scan("directory enumeration unavailable");
    let service2 = booted_service(&config, &port);
    let observe = |op: &str| {
        let command = ExecutorCommandV1::new(
            dead_identity(&service2, &first_incarnation),
            op,
            OperationKind::Observe,
            json!({}),
        )
        .expect("command");
        issue_command(&service2, &command).expect("receipt")
    };
    assert!(
        state.stop_proof(REQUEST_ID).expect("proof").is_none(),
        "a signature scan that cannot complete never proves absence"
    );
    // Pass 2: signatures complete empty; the directory enumeration
    // fails — still no custody picture, still no proof.
    let _ = observe("op-observe");
    assert!(
        state.stop_proof(REQUEST_ID).expect("proof").is_none(),
        "a directory scan that cannot complete never proves absence"
    );
    // Pass 3: every enumeration completes empty — the sweep settles.
    let receipt = observe("op-observe-2");
    assert_eq!(receipt.result["status"], "stopped");
    assert_eq!(receipt.result["proof"]["manner"], "swept");
}

/// A contained launch's cwd never spells the host request dir —
/// `/proc` reads the sandbox workspace root — so the host directory
/// enumeration alone cannot see a contained survivor. Under a
/// profile carrying a sandbox primitive the sweep enumerates the
/// namespace spelling too; an occupant there keeps the slot until
/// the tree is gone.
#[test]
fn a_contained_cwd_under_the_sandbox_root_keeps_the_slot() {
    let dir = test_dir("sweep-namespace-cwd");
    write_credentials(&dir);
    let mut config = endpoint_config(&dir);
    config.isolation_profile_id = workloop_core::worker::DEFAULT_ISOLATION_PROFILE_ID.into();
    let port = scripted_port();
    let service = booted_service(&config, &port);
    let first_incarnation = service.incarnation().to_string();
    let state = EndpointState::open(dir.join("state")).expect("state");

    let deadline = now_seconds() + 3600;
    let mut launch = launch_config(deadline);
    launch["profile_id"] = json!(workloop_core::worker::DEFAULT_ISOLATION_PROFILE_ID);
    let prepare = ExecutorCommandV1::new(
        identity(&service),
        "op-prepare",
        OperationKind::Prepare,
        prepare_payload(&launch),
    )
    .expect("command");
    assert_eq!(
        issue_command(&service, &prepare).expect("receipt").result["status"],
        "prepared"
    );
    // The incident shape, fabricated: the dead incarnation's start
    // outcome never durably landed — `live_unknown`, no process
    // record — and the custody evidence its OWN bound configuration
    // committed: a profile that could have launched contained, plus
    // the argv shapes its launch could have exec'd. The serving
    // profile below carries no sandbox primitive — evidence is the
    // record's, never the serving incarnation's reconstruction.
    let mut record = state.request(REQUEST_ID).expect("request").expect("record");
    record.state = "live_unknown".into();
    record.launch_signatures = Some(vec![
        "fixture-worker run --request /workspace/request.json --out /workspace/out".into(),
    ]);
    record.launch_contained_possible = true;
    state.put_request(&record).expect("record");
    backdate_binding(&state, REQUEST_ID);
    backdate_sweep_observation(&state, REQUEST_ID);
    // A live process whose cwd spells the sandbox workspace — a
    // contained tree's namespace view the host-dir scan cannot see.
    let contained = port.adopt_child_with(9999, "worker-sidecar");
    port.set_cwd(contained, Path::new("/workspace"));

    // The re-bound incarnation serves a profile WITHOUT a sandbox
    // primitive — the committed record still obliges the namespace
    // scan.
    let service2 = booted_service(&endpoint_config(&dir), &port);
    let observe = |op: &str| {
        let command = ExecutorCommandV1::new(
            dead_identity(&service2, &first_incarnation),
            op,
            OperationKind::Observe,
            json!({}),
        )
        .expect("command");
        issue_command(&service2, &command).expect("receipt")
    };
    let _ = observe("op-observe");
    assert!(
        state.stop_proof(REQUEST_ID).expect("proof").is_none(),
        "a live process under the sandbox workspace is unexplained custody"
    );
    assert_eq!(
        state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "live_unknown"
    );

    // Once the namespace occupant is gone the custody picture is
    // complete — the sweep settles.
    port.exit_all(0);
    let receipt = observe("op-observe-2");
    assert_eq!(receipt.result["status"], "stopped");
    assert_eq!(receipt.result["proof"]["manner"], "swept");
}

/// Custody evidence is the BOUND incarnation's, never the serving
/// one's: a config-only re-bind between incarnations swaps
/// `worker_argv`, so signatures rebuilt from serving config would
/// sign a launch that never ran while missing the survivor the
/// bound config actually spawned. The start-intent commit carries
/// the bound signature set — the sweep reads the record and still
/// attributes the escaped writer.
#[test]
fn a_config_rebind_keeps_custody_of_the_bound_launch() {
    let dir = test_dir("sweep-config-rebind");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = scripted_port();
    let service = booted_service(&config, &port);
    let first_incarnation = service.incarnation().to_string();
    let state = EndpointState::open(dir.join("state")).expect("state");

    let deadline = now_seconds() + 3600;
    let _ = prepare(&service, "op-prepare", deadline);
    port.push_plan(SpawnPlan::Unknown {
        reason: "identity capture failed".into(),
    });
    let receipt = start(&service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "unknown");
    // The bound incarnation committed its launch signatures with the
    // start intent.
    assert_eq!(
        state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .launch_signatures
            .as_ref()
            .map(Vec::len),
        Some(1),
        "an uncontained fixture launch commits exactly one signature shape"
    );
    // The unrecorded writer moved off the request tree — only its
    // argv signs it.
    port.set_cwd(port.spawned()[0].pid, &std::env::temp_dir());
    backdate_binding(&state, REQUEST_ID);
    backdate_sweep_observation(&state, REQUEST_ID);

    // The re-bound incarnation serves a DIFFERENT worker argv —
    // signatures rebuilt from it would match nothing the old config
    // spawned.
    let mut rebound = endpoint_config(&dir);
    rebound.worker_argv = vec!["rebound-worker".into()];
    let service2 = booted_service(&rebound, &port);
    let observe = |op: &str| {
        let command = ExecutorCommandV1::new(
            dead_identity(&service2, &first_incarnation),
            op,
            OperationKind::Observe,
            json!({}),
        )
        .expect("command");
        issue_command(&service2, &command).expect("receipt")
    };
    let _ = observe("op-observe");
    assert!(
        state.stop_proof(REQUEST_ID).expect("proof").is_none(),
        "the bound launch's signature — not the serving config's — still attributes the survivor"
    );
    assert_eq!(
        state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "live_unknown"
    );

    // Once the survivor exits the custody picture completes — the
    // sweep settles.
    port.exit_all(0);
    let receipt = observe("op-observe-2");
    assert_eq!(receipt.result["status"], "stopped");
    assert_eq!(receipt.result["proof"]["manner"], "swept");
}

/// A prove pass torn between proof commit and the release tail —
/// durable `swept`/`exit`/`signaled` proof on disk, staged credential
/// still in the request dir — leaves the grant behind while every
/// later path replays the proof. The replays repair the same release
/// tail `prove_stopped` runs: the sweep's existing-proof arm, then
/// `observe` and `request_stop` on the settled record.
#[test]
fn a_torn_stop_proof_still_releases_the_staged_credential() {
    let dir = test_dir("sweep-torn-proof");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = scripted_port();
    let service = booted_service(&config, &port);
    let first_incarnation = service.incarnation().to_string();
    let state = EndpointState::open(dir.join("state")).expect("state");

    let deadline = now_seconds() + 3600;
    let _ = prepare(&service, "op-prepare", deadline);
    port.push_plan(SpawnPlan::Unknown {
        reason: "identity capture failed".into(),
    });
    let _ = start(&service, "op-start", deadline);
    port.exit_all(0);

    // The torn pass: the durable proof committed, the staged
    // credential still on disk, the record never advanced.
    let credential = state.request_path(REQUEST_ID).join("runtime-auth");
    std::fs::write(&credential, b"staged-secret").expect("credential");
    state
        .put_stop_proof(
            REQUEST_ID,
            &StopProof {
                manner: "swept".into(),
                leader_identity_digest: String::new(),
                snapshot_digest: String::new(),
                incarnation_id: first_incarnation.clone(),
                proven_at_unix_seconds: now_seconds(),
                proving_operation_id: "op-prove".into(),
                proof_digest: "d".repeat(64),
            },
        )
        .expect("proof");

    let service2 = booted_service(&config, &port);
    let dead_observe = |op: &str| {
        let command = ExecutorCommandV1::new(
            dead_identity(&service2, &first_incarnation),
            op,
            OperationKind::Observe,
            json!({}),
        )
        .expect("command");
        issue_command(&service2, &command).expect("receipt")
    };
    // The sweep's existing-proof arm repairs the staged grants and
    // the record advance the torn pass lost.
    let receipt = dead_observe("op-observe");
    assert_eq!(receipt.result["status"], "stopped");
    assert!(
        !credential.is_file(),
        "the replay repairs the release tail a torn prove pass lost"
    );
    assert_eq!(
        state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "stopped"
    );

    // `observe` and `request_stop` on the settled record run the
    // same repair on whatever residue reappears.
    for (op, kind) in [
        ("op-observe-2", OperationKind::Observe),
        ("op-stop", OperationKind::RequestStop),
    ] {
        std::fs::write(&credential, b"staged-secret").expect("credential");
        let command = ExecutorCommandV1::new(
            dead_identity(&service2, &first_incarnation),
            op,
            kind,
            json!({}),
        )
        .expect("command");
        let receipt = issue_command(&service2, &command).expect("receipt");
        assert_eq!(receipt.result["status"], "stopped");
        assert!(
            !credential.is_file(),
            "the {kind:?} replay releases a staged credential the proof already ended"
        );
    }
}

/// Boot reconciliation: every residue the dead incarnation left
/// settles on the first pass — a `prepared` record is provably
/// never-started (its start intent can never commit now), and a
/// `started` record whose recorded leader and identity set inspected
/// gone is proven terminated.
#[test]
fn stale_bindings_settle_on_boot() {
    let dir = test_dir("sweep-boot");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = scripted_port();
    let service = booted_service(&config, &port);
    let first_incarnation = service.incarnation().to_string();
    let state = EndpointState::open(dir.join("state")).expect("state");

    let deadline = now_seconds() + 3600;
    // Request A: started under the first incarnation, leader since gone.
    let _ = prepare(&service, "op-prepare-a", deadline);
    port.push_plan(SpawnPlan::Resident);
    let receipt = start(&service, "op-start-a", deadline);
    assert_eq!(receipt.result["status"], "started");
    port.exit_all(0);

    // Request B: staged but never started — `prepared` holds the
    // reservation without any process question at all.
    let lc = launch_config(deadline);
    let b_identity = ExecutorIdentity {
        request_id: "e-9:inv:9".into(),
        invocation_id: "inv-42".into(),
        request_digest: sha256_hex("taisan.test.request", b"other"),
        ..identity(&service)
    };
    let prepare_b = ExecutorCommandV1::new(
        b_identity.clone(),
        "op-prepare-b",
        OperationKind::Prepare,
        prepare_payload(&lc),
    )
    .expect("command");
    let receipt = issue_command(&service, &prepare_b).expect("receipt");
    assert_eq!(receipt.result["status"], "prepared");

    let service2 = booted_service(&config, &port);
    // One command is enough — the sweep settles every foreign record
    // before dispatching it.
    let observe = ExecutorCommandV1::new(
        ExecutorIdentity {
            request_id: "e-9:inv:9".into(),
            invocation_id: "inv-42".into(),
            request_digest: sha256_hex("taisan.test.request", b"other"),
            ..dead_identity(&service2, &first_incarnation)
        },
        "op-observe-b",
        OperationKind::Observe,
        json!({}),
    )
    .expect("command");
    let _ = issue_command(&service2, &observe).expect("receipt");

    let proof_a = state
        .stop_proof(REQUEST_ID)
        .expect("proof")
        .expect("exit proof");
    assert_eq!(proof_a.manner, "exit");
    assert_eq!(proof_a.incarnation_id, first_incarnation);
    assert_eq!(
        state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "stopped"
    );

    let proof_b = state
        .stop_proof("e-9:inv:9")
        .expect("proof")
        .expect("never_started proof");
    assert_eq!(proof_b.manner, "never_started");
    assert_eq!(proof_b.incarnation_id, first_incarnation);
    assert_eq!(
        state
            .request("e-9:inv:9")
            .expect("request")
            .expect("record")
            .state,
        "stopped"
    );
}

/// A re-driven start for a `swept` binding converges to one answer:
/// `unknown` naming `incarnation_mismatch` — spawn was dispatched, so
/// the record can never claim never-started; the possibly-live answer
/// routes the coordinator's resend to the probe that adopts the
/// durable `swept` proof — whether the redelivery replays the
/// recorded (unreceipted) operation or mints a fresh operation id.
/// No second spawn, no second outcome.
#[test]
fn a_redelivered_start_on_a_swept_binding_replays_the_probe_answer() {
    let dir = test_dir("sweep-redelivery");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = scripted_port();
    let service = booted_service(&config, &port);
    let first_incarnation = service.incarnation().to_string();
    let state = EndpointState::open(dir.join("state")).expect("state");

    let deadline = now_seconds() + 3600;
    let _ = prepare(&service, "op-prepare", deadline);
    port.push_plan(SpawnPlan::Unknown {
        reason: "identity capture failed".into(),
    });
    let start_command = ExecutorCommandV1::new(
        dead_identity(&service, &first_incarnation),
        "op-start",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &request_digest()[..16]),
            "launch_config_digest": launch_config_digest_of(&launch_config(deadline)),
        }),
    )
    .expect("command");
    let receipt = issue_command(&service, &start_command).expect("receipt");
    assert_eq!(receipt.result["status"], "unknown");
    port.exit_all(0);

    // Model the incident's durable gap: the start operation is
    // recorded but its receipt never landed (`receipt_body: null`).
    let mut op = state
        .operation(REQUEST_ID, "op-start")
        .expect("operation")
        .expect("op record");
    op.receipt_body_b64 = None;
    op.receipt_digest = None;
    state.put_operation(REQUEST_ID, &op).expect("clear receipt");
    backdate_binding(&state, REQUEST_ID);
    backdate_sweep_observation(&state, REQUEST_ID);

    let service2 = booted_service(&config, &port);
    // Sweep the binding first (any command triggers it).
    let observe = ExecutorCommandV1::new(
        dead_identity(&service2, &first_incarnation),
        "op-observe",
        OperationKind::Observe,
        json!({}),
    )
    .expect("command");
    let _ = issue_command(&service2, &observe).expect("receipt");
    assert_eq!(
        state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "stopped"
    );

    // The resend of the recorded start operation — an unreceipted
    // replay re-runs admission, which names the settled verdict.
    let receipt = issue_command(&service2, &start_command).expect("receipt");
    assert_eq!(receipt.result["status"], "unknown");
    assert_eq!(receipt.result["reason"], "incarnation_mismatch");

    // A fresh operation id redriving the same start reaches the same
    // answer through dispatch — one settled outcome either way.
    let start_again = ExecutorCommandV1::new(
        dead_identity(&service2, &first_incarnation),
        "op-start-again",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &request_digest()[..16]),
            "launch_config_digest": launch_config_digest_of(&launch_config(deadline)),
        }),
    )
    .expect("command");
    let receipt = issue_command(&service2, &start_again).expect("receipt");
    assert_eq!(receipt.result["status"], "unknown");
    assert_eq!(receipt.result["reason"], "incarnation_mismatch");

    assert_eq!(port.spawn_calls(), 1, "no redelivery ever spawns again");
    assert_eq!(
        state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "stopped"
    );
}

/// The recorded-process variant of the settled-redelivery answer:
/// the sweep closes a dead incarnation's `started` record to an
/// `exit` proof and leaves the durable ProcessRecord behind — the
/// unreceipted replay answers `unknown` naming `incarnation_mismatch`
/// (possibly-live, so the follow-on probe adopts the `exit` proof a
/// ran writer earned), never `started` with a dead writer's identity
/// and never `refused` — the writer ran.
#[test]
fn a_redelivered_start_on_a_process_settled_binding_replays_the_probe_answer() {
    let dir = test_dir("sweep-redelivery-process");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = scripted_port();
    let service = booted_service(&config, &port);
    let first_incarnation = service.incarnation().to_string();
    let state = EndpointState::open(dir.join("state")).expect("state");

    let deadline = now_seconds() + 3600;
    let _ = prepare(&service, "op-prepare", deadline);
    port.push_plan(SpawnPlan::Resident);
    let start_command = ExecutorCommandV1::new(
        dead_identity(&service, &first_incarnation),
        "op-start",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &request_digest()[..16]),
            "launch_config_digest": launch_config_digest_of(&launch_config(deadline)),
        }),
    )
    .expect("command");
    let receipt = issue_command(&service, &start_command).expect("receipt");
    assert_eq!(receipt.result["status"], "started");
    port.exit_all(0);

    // Same durable gap: the start op is recorded, its receipt lost.
    let mut op = state
        .operation(REQUEST_ID, "op-start")
        .expect("operation")
        .expect("op record");
    op.receipt_body_b64 = None;
    op.receipt_digest = None;
    state.put_operation(REQUEST_ID, &op).expect("clear receipt");

    let service2 = booted_service(&config, &port);
    // The sweep's recorded-process arm: leader inspected gone, every
    // recorded identity stopped — `exit` proof, record `stopped`,
    // and the ProcessRecord stays as evidence.
    let observe = ExecutorCommandV1::new(
        dead_identity(&service2, &first_incarnation),
        "op-observe",
        OperationKind::Observe,
        json!({}),
    )
    .expect("command");
    let receipt = issue_command(&service2, &observe).expect("receipt");
    assert_eq!(receipt.result["status"], "stopped");
    assert_eq!(
        state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "stopped"
    );
    assert!(
        state.process(REQUEST_ID).expect("process").is_some(),
        "the recorded-process settle leaves the durable ProcessRecord"
    );

    // The unreceipted replay reaches the settled verdict — never the
    // stale process record's `started` answer, and never a
    // never-started refusal for a writer that ran.
    let receipt = issue_command(&service2, &start_command).expect("receipt");
    assert_eq!(receipt.result["status"], "unknown");
    assert_eq!(receipt.result["reason"], "incarnation_mismatch");
    assert_eq!(port.spawn_calls(), 1, "no redelivery ever spawns again");
}

/// The settled verdict outlives the `stopped` record state: the
/// durable proof is the settlement, and collect/acknowledge advance
/// the record while the proof — and the ProcessRecord the `exit`
/// settle kept as evidence — persist. A start replayed onto a
/// `collected` or `acknowledged` dead-incarnation binding still
/// answers `unknown` naming `incarnation_mismatch`, never `started`
/// from the stale dead writer's record.
#[test]
fn a_settled_binding_replays_the_verdict_past_collect_and_acknowledge() {
    let dir = test_dir("sweep-redelivery-settled");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = scripted_port();
    let service = booted_service(&config, &port);
    let first_incarnation = service.incarnation().to_string();
    let state = EndpointState::open(dir.join("state")).expect("state");

    let deadline = now_seconds() + 3600;
    let _ = prepare(&service, "op-prepare", deadline);
    port.push_plan(SpawnPlan::Resident);
    let start_command = ExecutorCommandV1::new(
        dead_identity(&service, &first_incarnation),
        "op-start",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &request_digest()[..16]),
            "launch_config_digest": launch_config_digest_of(&launch_config(deadline)),
        }),
    )
    .expect("command");
    let receipt = issue_command(&service, &start_command).expect("receipt");
    assert_eq!(receipt.result["status"], "started");
    // The writer ran and produced its report before dying with the
    // incarnation.
    let request_dir = state.request_path(REQUEST_ID);
    std::fs::create_dir_all(request_dir.join("out")).expect("out dir");
    std::fs::write(
        request_dir.join("out/report.json"),
        br#"{"format_version":"taisan.worker.report/2","status":"completed"}"#,
    )
    .expect("report");
    port.exit_all(0);

    // The incident's durable gap: the start op stands recorded, its
    // receipt lost.
    let mut op = state
        .operation(REQUEST_ID, "op-start")
        .expect("operation")
        .expect("op record");
    op.receipt_body_b64 = None;
    op.receipt_digest = None;
    state.put_operation(REQUEST_ID, &op).expect("clear receipt");

    let service2 = booted_service(&config, &port);
    // The sweep's recorded-process arm settles the binding — `exit`
    // proof, record `stopped`, ProcessRecord retained.
    let observe = ExecutorCommandV1::new(
        dead_identity(&service2, &first_incarnation),
        "op-observe",
        OperationKind::Observe,
        json!({}),
    )
    .expect("command");
    let receipt = issue_command(&service2, &observe).expect("receipt");
    assert_eq!(receipt.result["status"], "stopped");
    assert_eq!(receipt.result["proof"]["manner"], "exit");
    let proof_receipt_digest = receipt.receipt_digest.clone();

    // Drive the settled binding past `stopped`: collect, then
    // acknowledge. Neither removes the proof or the ProcessRecord.
    let collect = ExecutorCommandV1::new(
        dead_identity(&service2, &first_incarnation),
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": proof_receipt_digest}),
    )
    .expect("command");
    let receipt = issue_command(&service2, &collect).expect("receipt");
    assert_eq!(receipt.result["status"], "collected");
    let collection_id = receipt.result["collection_id"]
        .as_str()
        .unwrap()
        .to_string();
    let collection_digest = receipt.result["collection_digest"]
        .as_str()
        .unwrap()
        .to_string();

    // The unreceipted replay on the `collected` binding answers the
    // settled verdict, never the stale ProcessRecord's `started`.
    let receipt = issue_command(&service2, &start_command).expect("receipt");
    assert_eq!(receipt.result["status"], "unknown");
    assert_eq!(receipt.result["reason"], "incarnation_mismatch");

    let acknowledge = ExecutorCommandV1::new(
        dead_identity(&service2, &first_incarnation),
        "op-ack",
        OperationKind::Acknowledge,
        json!({"collection_id": collection_id, "collection_digest": collection_digest}),
    )
    .expect("command");
    let receipt = issue_command(&service2, &acknowledge).expect("receipt");
    assert_eq!(receipt.result["status"], "acknowledged");

    // The same verdict on the fully-settled `acknowledged` binding —
    // both the unreceipted replay and a fresh-operation redelivery.
    let receipt = issue_command(&service2, &start_command).expect("receipt");
    assert_eq!(receipt.result["status"], "unknown");
    assert_eq!(receipt.result["reason"], "incarnation_mismatch");
    let start_again = ExecutorCommandV1::new(
        dead_identity(&service2, &first_incarnation),
        "op-start-again",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &request_digest()[..16]),
            "launch_config_digest": launch_config_digest_of(&launch_config(deadline)),
        }),
    )
    .expect("command");
    let receipt = issue_command(&service2, &start_again).expect("receipt");
    assert_eq!(receipt.result["status"], "unknown");
    assert_eq!(receipt.result["reason"], "incarnation_mismatch");

    assert_eq!(port.spawn_calls(), 1, "no redelivery ever spawns again");
    assert_eq!(
        state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "acknowledged"
    );

    // A settled record whose proof no longer reads back still fails
    // closed: `acknowledged` is a state only a proof could produce,
    // so the replay answers the non-`never_started` verdict rather
    // than falling through to the stale ProcessRecord's `started`.
    // An unreceipted fresh operation drives the resume path —
    // `start_command`'s own verdict is already a sealed receipt by
    // now and would replay byte-for-byte without re-running the
    // guard.
    let start_corrupt = ExecutorCommandV1::new(
        dead_identity(&service2, &first_incarnation),
        "op-start-corrupt",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &request_digest()[..16]),
            "launch_config_digest": launch_config_digest_of(&launch_config(deadline)),
        }),
    )
    .expect("command");
    let receipt = issue_command(&service2, &start_corrupt).expect("receipt");
    assert_eq!(receipt.result["status"], "unknown");
    let mut op = state
        .operation(REQUEST_ID, "op-start-corrupt")
        .expect("operation")
        .expect("op record");
    op.receipt_body_b64 = None;
    op.receipt_digest = None;
    state.put_operation(REQUEST_ID, &op).expect("clear receipt");
    std::fs::write(request_dir.join("stop_proof.json"), b"{corrupt").expect("corrupt proof");
    let receipt = issue_command(&service2, &start_corrupt).expect("receipt");
    assert_eq!(receipt.result["status"], "unknown");
    assert_eq!(receipt.result["reason"], "incarnation_mismatch");
    assert_eq!(port.spawn_calls(), 1, "no redelivery ever spawns again");
}

/// A torn settle can leave the record still `started` while its
/// proof is durable — if that proof file then corrupts, sealed-state
/// corruption is never a silent absence: the replay fails closed to
/// the settled verdict instead of falling through to the retained
/// ProcessRecord's `started` with the dead writer's identity. Both
/// redelivery shapes — the unreceipted replay (resume → dispatch)
/// and a fresh operation (start_command direct) — take the fence.
#[test]
fn a_live_record_with_a_corrupt_proof_still_answers_the_settled_verdict() {
    let dir = test_dir("corrupt-proof-live-record");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = scripted_port();
    let service = booted_service(&config, &port);
    let first_incarnation = service.incarnation().to_string();
    let state = EndpointState::open(dir.join("state")).expect("state");

    let deadline = now_seconds() + 3600;
    let _ = prepare(&service, "op-prepare", deadline);
    port.push_plan(SpawnPlan::Resident);
    let start_command = ExecutorCommandV1::new(
        dead_identity(&service, &first_incarnation),
        "op-start",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &request_digest()[..16]),
            "launch_config_digest": launch_config_digest_of(&launch_config(deadline)),
        }),
    )
    .expect("command");
    let receipt = issue_command(&service, &start_command).expect("receipt");
    assert_eq!(receipt.result["status"], "started");

    // Unreceipt the start so the replay drives resume → dispatch.
    let mut op = state
        .operation(REQUEST_ID, "op-start")
        .expect("operation")
        .expect("op record");
    op.receipt_body_b64 = None;
    op.receipt_digest = None;
    state.put_operation(REQUEST_ID, &op).expect("clear receipt");

    // The torn-settle artifact: the proof file is corrupt while the
    // record still reads `started` — the ProcessRecord is retained.
    std::fs::write(
        state.request_path(REQUEST_ID).join("stop_proof.json"),
        b"{corrupt",
    )
    .expect("corrupt proof");

    let service2 = booted_service(&config, &port);
    let receipt = issue_command(&service2, &start_command).expect("receipt");
    assert_eq!(receipt.result["status"], "unknown");
    assert_eq!(receipt.result["reason"], "incarnation_mismatch");

    // The same verdict for a fresh operation id on the same binding.
    let start_again = ExecutorCommandV1::new(
        dead_identity(&service2, &first_incarnation),
        "op-start-again",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &request_digest()[..16]),
            "launch_config_digest": launch_config_digest_of(&launch_config(deadline)),
        }),
    )
    .expect("command");
    let receipt = issue_command(&service2, &start_again).expect("receipt");
    assert_eq!(receipt.result["status"], "unknown");
    assert_eq!(receipt.result["reason"], "incarnation_mismatch");

    assert_eq!(port.spawn_calls(), 1, "no redelivery ever spawns again");
    assert_eq!(
        state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "started",
        "the record is untouched — only the verdict is fenced"
    );
}

/// The `never_started` half of the settled verdict: a recorded but
/// unanswered start (its `limit_exceeded` busy answer is never
/// sealed) on a binding the sweep settled as never-ran replays
/// `refused:incarnation_mismatch` — the only answer the coordinator's
/// resend path may adopt as never-started evidence, under both
/// redelivery shapes.
#[test]
fn a_redelivered_start_on_a_never_started_binding_answers_the_settled_refusal() {
    let dir = test_dir("sweep-redelivery-never-started");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = scripted_port();
    let service = booted_service(&config, &port);
    let first_incarnation = service.incarnation().to_string();
    let state = EndpointState::open(dir.join("state")).expect("state");

    let deadline = now_seconds() + 3600;
    // The slot's live holder under the first incarnation.
    let _ = prepare(&service, "op-prepare", deadline);
    port.push_plan(SpawnPlan::Resident);
    assert_eq!(
        start(&service, "op-start", deadline).result["status"],
        "started"
    );

    // A second request prepares, then its recorded start meets the
    // taken slot: `limit_exceeded` is never sealed, so the operation
    // stands recorded and unanswered while the record stays
    // `prepared` — provably never-ran.
    let config2 = launch_config(deadline);
    let other_digest = sha256_hex("taisan.test.request", b"other");
    let other_identity = ExecutorIdentity {
        request_id: "e-9:inv:9".into(),
        invocation_id: "inv-42".into(),
        request_digest: other_digest.clone(),
        ..identity(&service)
    };
    let prepare2 = ExecutorCommandV1::new(
        other_identity.clone(),
        "op-prepare-2",
        OperationKind::Prepare,
        prepare_payload(&config2),
    )
    .expect("command");
    assert_eq!(
        issue_command(&service, &prepare2).expect("receipt").result["status"],
        "prepared"
    );
    let start2 = ExecutorCommandV1::new(
        other_identity,
        "op-start-2",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &other_digest[..16]),
            "launch_config_digest": launch_config_digest_of(&config2),
        }),
    )
    .expect("command");
    let receipt = issue_command(&service, &start2).expect("receipt");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "limit_exceeded");
    assert!(
        state
            .operation("e-9:inv:9", "op-start-2")
            .expect("op")
            .expect("recorded")
            .receipt_body_b64
            .is_none(),
        "the transient busy answer was never sealed"
    );
    port.exit_all(0);

    let service2 = booted_service(&config, &port);
    // The sweep closes both dead-incarnation records — the live
    // holder to `exit`, the prepared binding to `never_started`.
    let observe = ExecutorCommandV1::new(
        dead_identity(&service2, &first_incarnation),
        "op-observe",
        OperationKind::Observe,
        json!({}),
    )
    .expect("command");
    let _ = issue_command(&service2, &observe).expect("receipt");
    assert_eq!(
        state
            .stop_proof("e-9:inv:9")
            .expect("proof")
            .expect("never_started proof")
            .manner,
        "never_started"
    );

    // The resend of the recorded (still unanswered) start operation —
    // same bytes, dead binding — answers the never-started refusal.
    let receipt = issue_command(&service2, &start2).expect("receipt");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "incarnation_mismatch");

    // A fresh operation id redriving the same start reaches the same
    // answer through dispatch.
    let start2_again = ExecutorCommandV1::new(
        ExecutorIdentity {
            bound_incarnation_id: first_incarnation,
            request_id: "e-9:inv:9".into(),
            invocation_id: "inv-42".into(),
            request_digest: other_digest.clone(),
            ..identity(&service2)
        },
        "op-start-2-again",
        OperationKind::Start,
        json!({
            "prepared_id": format!("prep-{}", &other_digest[..16]),
            "launch_config_digest": launch_config_digest_of(&config2),
        }),
    )
    .expect("command");
    let receipt = issue_command(&service2, &start2_again).expect("receipt");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "incarnation_mismatch");

    assert_eq!(port.spawn_calls(), 1, "no redelivery ever spawns");
}

/// The incident's own consumer: after the sweep reclaims the slot a
/// dead-incarnation verify binding held, a subsequent verify
/// invocation prepares and dispatches the verifier normally.
#[test]
fn a_verify_invocation_dispatches_after_the_sweep_reclaims_the_slot() {
    let dir = test_dir("sweep-verify");
    write_credentials(&dir);
    let (produced, bundle) = source_bundle(&dir, "source");
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let task_bytes = verify_task_body(VERIFY_ARTIFACT, "", &produced, argv_set.clone(), vec![]);
    let ep_config = verify_endpoint_config(&dir);
    let port = scripted_port();
    let service = booted_service(&ep_config, &port);
    let first_incarnation = service.incarnation().to_string();
    let state = EndpointState::open(dir.join("state")).expect("state");

    let deadline = now_seconds() + 3600;
    let config = verify_launch_config(deadline);
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-prepare",
        OperationKind::Prepare,
        verify_prepare_payload(&task_bytes, &bundle, &config),
    )
    .expect("prepare");
    assert_eq!(receipt.result["status"], "prepared");

    port.push_plan(SpawnPlan::Unknown {
        reason: "identity capture failed".into(),
    });
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-start",
        OperationKind::Start,
        json!({
            "prepared_id": receipt.result["prepared_id"],
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("start");
    assert_eq!(receipt.result["status"], "unknown");
    port.exit_all(0);
    backdate_binding(&state, VERIFY_ID);
    backdate_sweep_observation(&state, VERIFY_ID);

    let service2 = booted_service(&ep_config, &port);
    // The dead-incarnation verify binding sweeps to `swept`.
    let observe = ExecutorCommandV1::new(
        ExecutorIdentity {
            bound_incarnation_id: first_incarnation.clone(),
            ..verify_identity(&service2, &task_bytes)
        },
        "op-observe",
        OperationKind::Observe,
        json!({}),
    )
    .expect("command");
    let receipt = issue_command(&service2, &observe).expect("receipt");
    assert_eq!(receipt.result["status"], "stopped");
    assert_eq!(receipt.result["proof"]["manner"], "swept");
    assert_eq!(
        state
            .request(VERIFY_ID)
            .expect("request")
            .expect("record")
            .state,
        "stopped"
    );

    // A subsequent verify invocation dispatches its verifier.
    let task2_bytes = verify_task_body("inv-v2/patch", "", &produced, argv_set, vec![]);
    let config2 = verify_launch_config(deadline);
    let identity2 = ExecutorIdentity {
        request_id: "verify/inv-v2/patch".into(),
        invocation_id: "verify/inv-v2/patch".into(),
        request_digest: sha256_hex("taisan.test.request", &task2_bytes),
        ..verify_identity(&service2, &task2_bytes)
    };
    let prepare2 = ExecutorCommandV1::new(
        identity2.clone(),
        "op-prepare-2",
        OperationKind::Prepare,
        verify_prepare_payload(&task2_bytes, &bundle, &config2),
    )
    .expect("command");
    let receipt = issue_command(&service2, &prepare2).expect("receipt");
    assert_eq!(receipt.result["status"], "prepared");

    port.push_plan(SpawnPlan::Resident);
    let start2 = ExecutorCommandV1::new(
        identity2,
        "op-start-2",
        OperationKind::Start,
        json!({
            "prepared_id": receipt.result["prepared_id"],
            "launch_config_digest": launch_config_digest_of(&config2),
        }),
    )
    .expect("command");
    let receipt = issue_command(&service2, &start2).expect("receipt");
    assert_eq!(receipt.result["status"], "started");
    let commands = port.spawned_commands();
    assert!(
        commands
            .last()
            .is_some_and(|c| c.contains("taisan-verifier") && c.contains(" run ")),
        "the verifier dispatched for the reclaimed slot: {commands:?}"
    );
}

/// The sweep is idempotent: once a binding is settled, further passes
/// change nothing — the durable proof replays, no record regresses,
/// nothing signals or respawns.
#[test]
fn the_sweep_is_idempotent_across_passes() {
    let dir = test_dir("sweep-idempotent");
    write_credentials(&dir);
    let config = endpoint_config(&dir);
    let port = scripted_port();
    let service = booted_service(&config, &port);
    let first_incarnation = service.incarnation().to_string();
    let state = EndpointState::open(dir.join("state")).expect("state");

    let deadline = now_seconds() + 3600;
    let _ = prepare(&service, "op-prepare", deadline);
    port.push_plan(SpawnPlan::Unknown {
        reason: "identity capture failed".into(),
    });
    let _ = start(&service, "op-start", deadline);
    port.exit_all(0);
    backdate_binding(&state, REQUEST_ID);
    backdate_sweep_observation(&state, REQUEST_ID);

    let service2 = booted_service(&config, &port);
    let observe = |op: &str| {
        ExecutorCommandV1::new(
            dead_identity(&service2, &first_incarnation),
            op,
            OperationKind::Observe,
            json!({}),
        )
        .expect("command")
    };
    let receipt = issue_command(&service2, &observe("op-observe")).expect("receipt");
    assert_eq!(receipt.result["status"], "stopped");
    let proof = state
        .stop_proof(REQUEST_ID)
        .expect("proof")
        .expect("swept proof");

    // A second and third pass over the settled binding: identical
    // durable state, identical answers.
    let receipt2 = issue_command(&service2, &observe("op-observe-2")).expect("receipt");
    assert_eq!(receipt2.result["status"], "stopped");
    let receipt3 = issue_command(&service2, &observe("op-observe-3")).expect("receipt");
    assert_eq!(receipt3.result["status"], "stopped");

    let proof_again = state
        .stop_proof(REQUEST_ID)
        .expect("proof")
        .expect("swept proof");
    assert_eq!(
        proof_again.proof_digest, proof.proof_digest,
        "the durable proof is written once and replays"
    );
    assert_eq!(
        state
            .request(REQUEST_ID)
            .expect("request")
            .expect("record")
            .state,
        "stopped"
    );
    assert_eq!(port.spawn_calls(), 1);
}

// ---------------------------------------------------------------------
// Worker-controlled out/ entries
// ---------------------------------------------------------------------

#[cfg(unix)]
#[test]
fn a_symlinked_out_member_is_refused_not_followed() {
    use std::os::unix::fs::symlink;
    let fx = fixture("out-symlink");
    let request_dir = fx.state.request_path(REQUEST_ID);
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let _ = start(&fx.service, "op-start", deadline);

    // The Worker controls out/: a symlinked report.json at a host
    // path would exfiltrate it into the collection.
    let out = request_dir.join("out");
    std::fs::create_dir_all(&out).expect("out");
    let sentinel = fx._dir.join("host-secret");
    std::fs::write(&sentinel, b"host-secret-bytes").expect("sentinel");
    symlink(&sentinel, out.join("report.json")).expect("symlink");

    let stop = issue(
        &fx.service,
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("stop");
    assert_eq!(stop.result["status"], "stopped");

    let receipt = issue(
        &fx.service,
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": stop.receipt_digest}),
    )
    .expect("collect");
    assert_eq!(receipt.result["status"], "invalid");
    assert_eq!(receipt.result["reason"], "collection_invalid");
    // The needle must be the sentinel's encoding under the same nopad
    // base64 `data_b64` carries — a padded literal can never occur.
    let sentinel_b64 = workloop_executor::auth::base64_nopad_encode(b"host-secret-bytes");
    assert!(
        !receipt
            .result
            .get("items")
            .and_then(|i| i.as_array())
            .is_some_and(|items| items.iter().any(|i| i["data_b64"]
                .as_str()
                .is_some_and(|b| b.contains(&sentinel_b64)))),
        "the symlink target's bytes never enter the collection"
    );

    // The same symlink at a name outside the collected whitelist is
    // never opened — a real `collected` receipt still must not carry
    // the target's bytes.
    std::fs::remove_file(out.join("report.json")).expect("remove symlink");
    std::fs::write(
        out.join("report.json"),
        br#"{"format_version":"taisan.worker.report/2","status":"completed"}"#,
    )
    .expect("report");
    symlink(&sentinel, out.join("unlisted")).expect("symlink");
    let receipt = issue(
        &fx.service,
        "op-collect-2",
        OperationKind::Collect,
        json!({"stop_proof_receipt": stop.receipt_digest}),
    )
    .expect("collect");
    assert_eq!(receipt.result["status"], "collected");
    let items = receipt.result["items"].as_array().expect("items");
    assert!(!items.is_empty());
    assert!(
        !items.iter().any(|i| i["data_b64"]
            .as_str()
            .is_some_and(|b| b.contains(&sentinel_b64))),
        "the symlink target's bytes never enter the collection"
    );
}

#[cfg(unix)]
#[test]
fn a_fifo_out_member_is_refused_before_it_can_block() {
    use std::os::unix::ffi::OsStrExt;
    let fx = fixture("out-fifo");
    let request_dir = fx.state.request_path(REQUEST_ID);
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let _ = start(&fx.service, "op-start", deadline);

    // A valid report plus a FIFO under an optional whitelist name —
    // an unguarded open would block the service lock forever.
    let out = request_dir.join("out");
    std::fs::create_dir_all(&out).expect("out");
    std::fs::write(out.join("report.json"), b"{}").expect("report");
    let fifo = out.join("runtime.log");
    let path = std::ffi::CString::new(fifo.as_os_str().as_bytes()).expect("fifo path");
    assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);

    let receipt = issue(
        &fx.service,
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("stop");
    assert_eq!(receipt.result["status"], "stopped");

    let receipt = issue(
        &fx.service,
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": receipt.receipt_digest}),
    )
    .expect("collect");
    assert_eq!(receipt.result["status"], "invalid");
    assert_eq!(receipt.result["reason"], "collection_invalid");
}

/// #672: the environment report is evidence, not authority — a
/// `verification.json` whose writable set or applied dependency
/// mounts drift from the sealed task and the launch-resolved plan
/// invalidates the collection, never produces a stored result.
#[test]
fn verify_evidence_with_a_drifted_environment_report_invalidates_the_collection() {
    let dir = test_dir("verify-drifted-env-evidence");
    write_credentials(&dir);
    let (produced, bundle) = source_bundle(&dir, "source");
    let argv_set = vec![vec!["true".to_string()]];
    let task_bytes = verify_task_body(VERIFY_ARTIFACT, "", &produced, argv_set.clone(), vec![]);
    let config = verify_launch_config(now_seconds() + 3600);
    let (service, port, state) = verify_fixture(&dir, verify_endpoint_config(&dir));
    let request_dir = state.request_path(VERIFY_ID);

    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-prepare",
        OperationKind::Prepare,
        verify_prepare_payload(&task_bytes, &bundle, &config),
    )
    .expect("prepare");
    assert_eq!(receipt.result["status"], "prepared");
    port.push_plan(SpawnPlan::Resident);
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-start",
        OperationKind::Start,
        json!({
            "prepared_id": receipt.result["prepared_id"],
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("start");
    assert_eq!(receipt.result["status"], "started");

    // The sealed task declares no writable paths and the launch bound
    // no dependency mounts — an environment report claiming either is
    // a forgery describing an environment that never existed.
    let parsed_task =
        workloop_core::executor::VerifyTaskV1::parse(&task_bytes).expect("task parses");
    let forged_env = workloop_core::executor::VerifyEnvironmentReport {
        profile_id: parsed_task.environment.profile_id.clone(),
        enforcement: "contained".into(),
        egress_hosts: parsed_task.environment.egress_hosts.clone(),
        toolchain_digest: None,
        cache_digests: vec![],
        writable_paths: vec!["dist".into()],
        dependency_mounts: vec![workloop_core::executor::VerifyDependencyMountReport {
            tree_path: "node_modules".into(),
            key_file: "package-lock.json".into(),
            key_sha256: "0".repeat(64),
            content_digest: "1".repeat(64),
        }],
    };
    std::fs::create_dir_all(request_dir.join("out")).unwrap();
    std::fs::write(
        request_dir.join("out/verification.json"),
        verify_result_body_with_env(&parsed_task, "pass", forged_env),
    )
    .unwrap();
    port.exit_all(0);

    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-observe",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");
    assert_eq!(receipt.result["status"], "stopped");
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": receipt.receipt_digest}),
    )
    .expect("collect");
    assert_eq!(receipt.result["status"], "invalid");
    assert_eq!(receipt.result["reason"], "collection_invalid");
    let diagnostic = receipt.result["diagnostic"].as_str().unwrap_or("");
    assert!(
        diagnostic.contains("environment.writable_paths")
            && diagnostic.contains("environment.dependency_mounts"),
        "the refusal names the drifted environment members: {diagnostic}"
    );
}

// ---------------------------------------------------------------------
// #381: git-managed workspaces and the exit-code wire field
// ---------------------------------------------------------------------

fn git(repo: &Path, args: &[&str]) -> String {
    let out = std::process::Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {}: {}",
        args.join(" "),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

/// A digest-bound `taisan.worker.request/2` Coding request pinned at
/// `base` — the staged `request.json` the workspace rebuild parses
/// for its pin, exactly what `dispatch_remote` materializes.
fn v2_request_body(base: &str) -> Vec<u8> {
    use workloop_core::domain::InvocationRole;
    use workloop_core::worker_v2::*;
    let goal = b"build the thing\n";
    let repository = WireRepository {
        host: "fixture".into(),
        repository: "repo".into(),
    };
    let mut request = WorkerRequestV2 {
        format_version: WORKER_REQUEST_V2_FORMAT.into(),
        request_id: REQUEST_ID.into(),
        invocation_id: INVOCATION_ID.into(),
        request_digest: String::new(),
        store_id: "store-1".into(),
        work_id: "w-fixture".into(),
        execution_id: "e-7".into(),
        role: InvocationRole::Coding,
        repository: repository.clone(),
        base: RequestBase {
            repository,
            object: base.into(),
        },
        spec: SpecRef {
            revision: 1,
            digest: "a".repeat(64),
        },
        workspace: WorkspaceGrant {
            workspace_id: "ws-w-fixture".into(),
            mount: "/workspace".into(),
            read_only: false,
        },
        budget: RequestBudget {
            deadline_unix_seconds: now_seconds() + 3600,
            max_runtime_seconds: 1800,
            max_turns: 8,
            max_report_bytes: 1 << 20,
            max_log_bytes: 1 << 20,
            max_verification_commands: 4,
            max_continuation_refs: 4,
        },
        required_capabilities: RequiredCapabilities {
            role: InvocationRole::Coding,
            protocol_versions: vec![],
            capabilities: vec![],
            resume: "unsupported".into(),
            verification_egress_hosts: vec![],
            verification_writable_paths: vec![],
        },
        continuation: vec![],
        task: TaskBody::Coding {
            goal: GoalRef {
                body_ref: "bodies/goal/g".into(),
                media_type: "text/markdown".into(),
                bytes: goal.len() as u64,
                digest: sha256_hex("goal-v1", goal),
            },
            issues: vec![],
            constraints: vec![],
            verification_argv: vec![],
        },
    };
    request.request_digest = request.digest();
    request.to_canonical_bytes()
}

/// Commands bound to the V2 request body: the endpoint binds
/// `request_digest` at prepare and every later command must carry the
/// same one, so the fixture identity re-derives it over these bytes.
fn v2_identity(service: &ExecutorService, body: &[u8]) -> ExecutorIdentity {
    ExecutorIdentity {
        installation_id: INSTALLATION.into(),
        endpoint_id: ENDPOINT.into(),
        endpoint_identity_digest: endpoint_identity_digest(ENDPOINT_CRED),
        bound_incarnation_id: service.incarnation().to_string(),
        request_id: REQUEST_ID.into(),
        invocation_id: INVOCATION_ID.into(),
        request_digest: sha256_hex("taisan.test.request", body),
    }
}

fn issue_v2(
    service: &ExecutorService,
    body: &[u8],
    op_id: &str,
    kind: OperationKind,
    payload: serde_json::Value,
) -> Result<ExecutorReceiptV1, EnvelopeError> {
    let command =
        ExecutorCommandV1::new(v2_identity(service, body), op_id, kind, payload).expect("seal");
    issue_command(service, &command)
}

/// The coordinator-exported object closure: one commit under
/// `refs/taisan/export/base`, shipped as a full (non-thin) bundle —
/// the bytes a real `source.bundle` item carries.
fn source_bundle(dir: &Path, name: &str) -> (String, Vec<u8>) {
    let src = dir.join("source");
    std::fs::create_dir_all(&src).unwrap();
    git(&src, &["init", "-b", "main"]);
    git(&src, &["config", "user.email", "fixture@example"]);
    git(&src, &["config", "user.name", "fixture"]);
    std::fs::write(src.join("seed.txt"), "base").unwrap();
    git(&src, &["add", "."]);
    git(&src, &["commit", "-qm", "base"]);
    let base = git(&src, &["rev-parse", "HEAD"]);
    git(&src, &["update-ref", "refs/taisan/export/base", &base]);
    let bundle_path = dir.join(format!("{name}.bundle"));
    git(
        &src,
        &[
            "bundle",
            "create",
            bundle_path.to_str().unwrap(),
            "refs/taisan/export/base",
        ],
    );
    (base, std::fs::read(&bundle_path).unwrap())
}

/// A `workspace_git` start rebuilds the managed tree from the
/// `source.bundle` item at the request's pinned head: the bundle
/// verifies, its recorded tip is the request base, the managed branch
/// checks out clean there, the bundle itself never lands in the
/// workspace, and overlay items apply after checkout. The launch env
/// carries the remote marker the shim reads for the remote handoff.
#[test]
fn a_git_workspace_rebuilds_at_the_pinned_head_from_the_bundle() {
    let dir = test_dir("git-workspace");
    write_credentials(&dir);
    let (base, bundle) = source_bundle(&dir, "source");
    let body = v2_request_body(&base);
    let mut config = launch_config(now_seconds() + 3600);
    config["workspace_git"] = json!(true);
    let items = json!([
        {
            "item_id": "request",
            "dest": "request",
            "path": "",
            "digest": item_content_digest(&body),
            "bytes": body.len(),
            "data_b64": workloop_executor::auth::base64_nopad_encode(&body),
        },
        {
            "item_id": "source-bundle",
            "dest": "workspace",
            "path": "source.bundle",
            "digest": item_content_digest(&bundle),
            "bytes": bundle.len(),
            "data_b64": workloop_executor::auth::base64_nopad_encode(&bundle),
        },
        {
            "item_id": "overlay",
            "dest": "workspace",
            "path": "notes/extra.txt",
            "digest": item_content_digest(b"extra"),
            "bytes": 5,
            "data_b64": workloop_executor::auth::base64_nopad_encode(b"extra"),
        },
    ]);
    let payload = json!({
        "launch_config": config,
        "launch_config_digest": launch_config_digest_of(&config),
        "items": items,
    });
    let port = ScriptedProcessControl::new();
    port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let service = ExecutorService::boot_with_port(endpoint_config(&dir), Arc::new(port.clone()))
        .expect("service");
    let state = EndpointState::open(dir.join("state")).expect("state");
    let request_dir = state.request_path(REQUEST_ID);

    let receipt = issue_v2(
        &service,
        &body,
        "op-prepare",
        OperationKind::Prepare,
        payload,
    )
    .expect("prepare receipt");
    assert_eq!(receipt.result["status"], "prepared");
    port.push_plan(SpawnPlan::Resident);
    let receipt = issue_v2(
        &service,
        &body,
        "op-start",
        OperationKind::Start,
        json!({
            "prepared_id": receipt.result["prepared_id"],
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("start receipt");
    assert_eq!(
        receipt.result["status"], "started",
        "start refused: {}",
        receipt.result
    );

    // The managed tree: git-managed, checked out clean at the exact
    // pinned head, the bundle excluded, overlay items applied.
    let ws = request_dir.join("workspace");
    assert!(ws.join(".git").is_dir(), "the workspace is git-managed");
    assert_eq!(
        git(&ws, &["rev-parse", "HEAD"]),
        base,
        "HEAD is the request's pinned base"
    );
    assert!(
        git(&ws, &["status", "--porcelain", "--untracked-files=no"]).is_empty(),
        "the managed checkout's tracked tree is clean"
    );
    assert!(ws.join("seed.txt").is_file(), "the base tree materialized");
    assert!(
        !ws.join("source.bundle").exists(),
        "the object transport never lands in the workspace"
    );
    assert!(
        ws.join("notes/extra.txt").is_file(),
        "overlay items apply after checkout"
    );
    assert!(
        git(&ws, &["remote"]).is_empty() && git(&ws, &["rev-parse", "HEAD"]) == base,
        "no remotes ride the managed tree"
    );

    // The remote marker reaches the Worker's scrubbed environment —
    // the shim keys the remote handoff off it.
    let envs = port.spawn_envs();
    assert_eq!(envs.len(), 1);
    assert!(
        envs[0]
            .vars
            .iter()
            .any(|(k, v)| k == "TAISAN_REMOTE_INVOCATION" && v == "1"),
        "the remote marker reaches the worker env"
    );
}

/// A start torn after the managed checkout but before the staged
/// overlay applied leaves a pinned, clean tree — the retry reuses the
/// checkout but must still lay the staged workspace items, the same
/// files a clean build produces.
#[test]
fn a_reused_torn_start_workspace_reapplies_staged_overlays() {
    let dir = test_dir("git-torn-reuse");
    write_credentials(&dir);
    let (base, bundle) = source_bundle(&dir, "source");
    let body = v2_request_body(&base);
    let mut config = launch_config(now_seconds() + 3600);
    config["workspace_git"] = json!(true);
    let items = json!([
        {
            "item_id": "request",
            "dest": "request",
            "path": "",
            "digest": item_content_digest(&body),
            "bytes": body.len(),
            "data_b64": workloop_executor::auth::base64_nopad_encode(&body),
        },
        {
            "item_id": "source-bundle",
            "dest": "workspace",
            "path": "source.bundle",
            "digest": item_content_digest(&bundle),
            "bytes": bundle.len(),
            "data_b64": workloop_executor::auth::base64_nopad_encode(&bundle),
        },
        {
            "item_id": "overlay",
            "dest": "workspace",
            "path": "notes/extra.txt",
            "digest": item_content_digest(b"extra"),
            "bytes": 5,
            "data_b64": workloop_executor::auth::base64_nopad_encode(b"extra"),
        },
    ]);
    let payload = json!({
        "launch_config": config,
        "launch_config_digest": launch_config_digest_of(&config),
        "items": items,
    });
    let port = ScriptedProcessControl::new();
    port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let service = ExecutorService::boot_with_port(endpoint_config(&dir), Arc::new(port.clone()))
        .expect("service");
    let state = EndpointState::open(dir.join("state")).expect("state");
    let request_dir = state.request_path(REQUEST_ID);

    let receipt = issue_v2(
        &service,
        &body,
        "op-prepare",
        OperationKind::Prepare,
        payload,
    )
    .expect("prepare receipt");
    assert_eq!(receipt.result["status"], "prepared");
    let prepared_id = receipt.result["prepared_id"].clone();

    // The first start builds the workspace and then dies at spawn —
    // `known_not_started` returns the record to `prepared`, so the
    // retry walks the workspace build again.
    port.push_plan(SpawnPlan::Refused {
        reason: "no capacity".into(),
    });
    let receipt = issue_v2(
        &service,
        &body,
        "op-start-1",
        OperationKind::Start,
        json!({
            "prepared_id": prepared_id,
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("start receipt");
    assert_eq!(
        receipt.result["status"], "known_not_started",
        "start outcome: {}",
        receipt.result
    );

    // The torn state the reuse path exists for: a pinned, clean
    // checkout whose staged overlay never ran — indistinguishable
    // from a start torn between checkout and overlay.
    let ws = request_dir.join("workspace");
    std::fs::remove_file(ws.join("notes/extra.txt")).unwrap();
    assert!(
        git(&ws, &["status", "--porcelain"]).is_empty(),
        "the torn tree still verifies pinned and clean"
    );

    port.push_plan(SpawnPlan::Resident);
    let receipt = issue_v2(
        &service,
        &body,
        "op-start-2",
        OperationKind::Start,
        json!({
            "prepared_id": prepared_id,
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("start receipt");
    assert_eq!(
        receipt.result["status"], "started",
        "start refused: {}",
        receipt.result
    );
    assert!(
        ws.join("notes/extra.txt").is_file(),
        "a reused torn tree re-applies the staged overlay"
    );
}

/// A staged bundle whose recorded tips do not pin the request's base
/// is refused at the workspace build — `known_not_started`, never a
/// workspace rebuilt at a foreign head.
#[test]
fn a_bundle_without_the_pinned_base_is_refused() {
    let dir = test_dir("git-wrong-pin");
    write_credentials(&dir);
    let (_base, bundle) = source_bundle(&dir, "source");
    // The bundle pins *some* commit, but the request names a base the
    // recorded tips do not carry.
    let body = v2_request_body(&"0".repeat(40));
    let mut config = launch_config(now_seconds() + 3600);
    config["workspace_git"] = json!(true);
    let items = json!([
        {
            "item_id": "request",
            "dest": "request",
            "path": "",
            "digest": item_content_digest(&body),
            "bytes": body.len(),
            "data_b64": workloop_executor::auth::base64_nopad_encode(&body),
        },
        {
            "item_id": "source-bundle",
            "dest": "workspace",
            "path": "source.bundle",
            "digest": item_content_digest(&bundle),
            "bytes": bundle.len(),
            "data_b64": workloop_executor::auth::base64_nopad_encode(&bundle),
        },
    ]);
    let payload = json!({
        "launch_config": config,
        "launch_config_digest": launch_config_digest_of(&config),
        "items": items,
    });
    let port = ScriptedProcessControl::new();
    let service =
        ExecutorService::boot_with_port(endpoint_config(&dir), Arc::new(port)).expect("service");

    let receipt = issue_v2(
        &service,
        &body,
        "op-prepare",
        OperationKind::Prepare,
        payload,
    )
    .expect("prepare receipt");
    assert_eq!(receipt.result["status"], "prepared");
    let receipt = issue_v2(
        &service,
        &body,
        "op-start",
        OperationKind::Start,
        json!({
            "prepared_id": receipt.result["prepared_id"],
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("start receipt");
    assert_eq!(receipt.result["status"], "known_not_started");
    assert_eq!(receipt.result["reason"], "input_invalid");
}

/// The stopped proof carries the leader's proven exit status in the
/// `proof` member — the coordinator's `Exited` fact reads it, and a
/// status-zero gate can only count what was recorded.
#[test]
fn the_stopped_proof_carries_the_leader_exit_code() {
    let fx = fixture("exit-code");
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let _ = start(&fx.service, "op-start", deadline);
    fx.port.exit_all(7);
    let receipt =
        issue(&fx.service, "op-observe", OperationKind::Observe, json!({})).expect("observe");
    assert_eq!(receipt.result["status"], "stopped");
    assert_eq!(receipt.result["proof"]["leader_exit_code"], json!(7));
}

/// A stop proven by `request_stop` carries the leader's proven exit
/// status just like the observe path — the coordinator's `Exited`
/// fact reads the durable record, not which operation proved the
/// stop, and the escalation's inspection may be the first terminal
/// evidence (a natural exit before any observe ran).
#[test]
fn a_request_stop_proof_carries_the_exited_leader_code() {
    let fx = fixture("exit-code-stop");
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let _ = start(&fx.service, "op-start", deadline);
    fx.port.exit_all(7);
    let receipt = issue(
        &fx.service,
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("stop");
    assert_eq!(receipt.result["status"], "stopped");
    assert_eq!(receipt.result["proof"]["leader_exit_code"], json!(7));
}

/// A leader the escalation ended by signal carries no proven exit
/// status — absent stays absent, and a status-zero gate can never
/// count a fabricated code.
#[test]
fn a_signaled_leader_proof_records_no_exit_code() {
    let fx = fixture("exit-code-signaled");
    let deadline = now_seconds() + 3600;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let _ = start(&fx.service, "op-start", deadline);
    let receipt = issue(
        &fx.service,
        "op-stop",
        OperationKind::RequestStop,
        json!({}),
    )
    .expect("stop");
    assert_eq!(receipt.result["status"], "stopped");
    assert_eq!(receipt.result["proof"]["leader_exit_code"], json!(null));
}

/// A stop proven by deadline enforcement — not the observe arm —
/// carries the leader's proven exit status too: a worker that exited
/// normally before its bound elapsed earns its code on the sweep
/// path. `manner: signaled` proves the proof came from the
/// escalation, never the observe arm's `exit`.
#[test]
fn a_deadline_enforced_stop_carries_the_exited_leader_code() {
    let fx = fixture("exit-code-deadline");
    // Far enough out to start, close enough to expire in-test.
    let deadline = now_seconds() + 2;
    let _ = prepare(&fx.service, "op-prepare", deadline);
    fx.port.push_plan(SpawnPlan::Resident);
    let _ = start(&fx.service, "op-start", deadline);
    // The worker exits normally before the bound elapses; no observe
    // ran, so the sweep's escalation is the first terminal evidence.
    fx.port.exit_all(0);
    while now_ms() <= deadline * 1000 {
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    let receipt =
        issue(&fx.service, "op-observe", OperationKind::Observe, json!({})).expect("observe");
    assert_eq!(receipt.result["status"], "stopped");
    assert_eq!(receipt.result["proof"]["manner"], "signaled");
    assert_eq!(receipt.result["proof"]["leader_exit_code"], json!(0));
}

// ---------------------------------------------------------------------
// Checkpoint flush self-effect gate
// ---------------------------------------------------------------------

const EXECUTION_ID: &str = "e-7";

/// A parseable `taisan.worker.request/2` body — the stamp and gate
/// read the staged request for the Execution/Invocation identity, so
/// a checkpoint-bearing collect needs a real v2 body staged at
/// prepare, not the minimal placeholder the other fixtures stage.
fn checkpoint_request_body() -> Vec<u8> {
    let repo = || WireRepository {
        host: "fixture".into(),
        repository: "repo".into(),
    };
    let request = WorkerRequestV2 {
        format_version: WORKER_REQUEST_V2_FORMAT.into(),
        request_id: REQUEST_ID.into(),
        invocation_id: INVOCATION_ID.into(),
        request_digest: "0".repeat(64),
        store_id: "store-fixture".into(),
        work_id: "w-fixture".into(),
        execution_id: EXECUTION_ID.into(),
        role: InvocationRole::Coding,
        repository: repo(),
        base: RequestBase {
            repository: repo(),
            object: "0".repeat(40),
        },
        spec: SpecRef {
            revision: 1,
            digest: "0".repeat(64),
        },
        workspace: WorkspaceGrant {
            workspace_id: "ws-w-fixture".into(),
            mount: "/workspace".into(),
            read_only: false,
        },
        budget: RequestBudget {
            deadline_unix_seconds: now_seconds() + 3600,
            max_runtime_seconds: 1800,
            max_turns: 200,
            max_report_bytes: 1 << 20,
            max_log_bytes: 1 << 25,
            max_verification_commands: 8,
            max_continuation_refs: 4,
        },
        required_capabilities: RequiredCapabilities {
            role: InvocationRole::Coding,
            protocol_versions: vec![WORKER_REQUEST_V2_FORMAT.into()],
            capabilities: vec![],
            resume: "unsupported".into(),
            verification_egress_hosts: vec![],
            verification_writable_paths: vec![],
        },
        continuation: vec![],
        task: TaskBody::Coding {
            goal: GoalRef {
                body_ref: "goal-1".into(),
                media_type: "text/markdown".into(),
                bytes: 4,
                digest: "0".repeat(64),
            },
            issues: vec![],
            constraints: vec![],
            verification_argv: vec![],
        },
    };
    serde_json::to_vec(&request).expect("request serializes")
}

/// The item digest a staged request declares — the shared
/// `item_content_digest` convention the runner verifies.
fn item_digest(bytes: &[u8]) -> String {
    workloop_core::executor::item_content_digest(bytes)
}

fn prepare_checkpoint(service: &ExecutorService, op: &str, deadline: i64) -> ExecutorReceiptV1 {
    let config = launch_config(deadline);
    let body = checkpoint_request_body();
    issue(
        service,
        op,
        OperationKind::Prepare,
        json!({
            "launch_config": config,
            "launch_config_digest": launch_config_digest_of(&config),
            "items": [
                {
                    "item_id": "request",
                    "dest": "request",
                    "path": "",
                    "digest": item_digest(&body),
                    "bytes": body.len(),
                    "data_b64": workloop_executor::auth::base64_nopad_encode(&body),
                }
            ]
        }),
    )
    .expect("prepare receipt parses")
}

/// Prepare → start → Worker writes report + checkpoint → stop → the
/// first collect. Returns the collect receipt and the stop-proof
/// digest a replayed collect names.
fn drive_to_collected(fx: &Fixture, checkpoint: &[u8]) -> (ExecutorReceiptV1, String) {
    let deadline = now_seconds() + 3600;
    let receipt = prepare_checkpoint(&fx.service, "op-prepare", deadline);
    assert_eq!(receipt.result["status"], "prepared");
    fx.port.push_plan(SpawnPlan::Resident);
    let receipt = start(&fx.service, "op-start", deadline);
    assert_eq!(receipt.result["status"], "started");

    let request_dir = fx.state.request_path(REQUEST_ID);
    std::fs::create_dir_all(request_dir.join("out")).expect("out dir");
    std::fs::write(
        request_dir.join("out/report.json"),
        br#"{"format_version":"taisan.worker.report/2","status":"completed"}"#,
    )
    .expect("report");
    std::fs::write(request_dir.join("out/checkpoint.json"), checkpoint).expect("checkpoint");
    fx.port.exit_all(0);

    let receipt =
        issue(&fx.service, "op-observe", OperationKind::Observe, json!({})).expect("observe");
    assert_eq!(receipt.result["status"], "stopped");
    let proof = receipt.receipt_digest.clone();

    let receipt = issue(
        &fx.service,
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": proof}),
    )
    .expect("collect");
    (receipt, proof)
}

/// A replayed collect re-runs the serve-time gate against the durable
/// collection — the checkpoint body is read back, stamped state is
/// re-verified, and a tampered residue fails closed.
fn collect_again(fx: &Fixture, op: &str, proof: &str) -> ExecutorReceiptV1 {
    issue(
        &fx.service,
        op,
        OperationKind::Collect,
        json!({"stop_proof_receipt": proof}),
    )
    .expect("collect")
}

fn stamp_dir_of(fx: &Fixture) -> PathBuf {
    fx.state
        .request_path(REQUEST_ID)
        .join(self_effect::SELF_EFFECT_DIR)
}

#[test]
fn checkpoint_flush_gate_serves_the_lane_stamped_checkpoint() {
    let fx = fixture("flush-gate-own");
    let checkpoint = br#"{"stage":"settle","commit":"a"}"#;
    let (receipt, _proof) = drive_to_collected(&fx, checkpoint);
    assert_eq!(receipt.result["status"], "collected");
    let item_ids: Vec<&str> = receipt.result["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["item_id"].as_str().unwrap())
        .collect();
    assert!(item_ids.contains(&"checkpoint.json"));

    // The collect-path stamp verifies under the single installation
    // key at the state root — the same authority the serve-time gate
    // loads.
    let authority = self_effect::load_authority(fx.state.root())
        .unwrap()
        .expect("collect mints the state-root key");
    self_effect::verify_checkpoint(
        &stamp_dir_of(&fx),
        &authority,
        &ExecutionId(EXECUTION_ID.into()),
        &InvocationId(INVOCATION_ID.into()),
        INVOCATION_ID,
        checkpoint,
    )
    .expect("the checkpoint stamp binds the served body");
}

#[test]
fn checkpoint_flush_gate_refuses_a_missing_stamp() {
    let fx = fixture("flush-gate-missing");
    let (receipt, proof) = drive_to_collected(&fx, br#"{"stage":"settle"}"#);
    assert_eq!(receipt.result["status"], "collected");

    // Residue of a crash between stamp and collect — or a deleted
    // marker: the body stays unserved, fail closed.
    let stamp = std::fs::read_dir(stamp_dir_of(&fx))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "json"))
        .expect("one stamp file");
    std::fs::remove_file(stamp).unwrap();

    let receipt = collect_again(&fx, "op-collect-again", &proof);
    assert_eq!(receipt.result["status"], "invalid");
    assert_eq!(receipt.result["reason"], "collection_invalid");
}

#[test]
fn checkpoint_flush_gate_refuses_a_non_binding_checkpoint_body() {
    let fx = fixture("flush-gate-digest");
    let (receipt, proof) = drive_to_collected(&fx, br#"{"stage":"settle"}"#);
    assert_eq!(receipt.result["status"], "collected");

    // Retained bytes that no longer match the stamped digest: the
    // stamp never authenticates bytes it did not bind.
    std::fs::write(
        fx.state
            .request_path(REQUEST_ID)
            .join("out/checkpoint.json"),
        br#"{"stage":"settle","commit":"tampered"}"#,
    )
    .unwrap();

    let receipt = collect_again(&fx, "op-collect-again", &proof);
    assert_eq!(receipt.result["status"], "invalid");
    assert_eq!(receipt.result["reason"], "collection_invalid");
}

#[test]
fn checkpoint_flush_gate_refuses_when_the_state_root_key_is_absent() {
    let fx = fixture("flush-gate-nokey");
    let (receipt, proof) = drive_to_collected(&fx, br#"{"stage":"settle"}"#);
    assert_eq!(receipt.result["status"], "collected");

    // Key material gone after the stamp landed (restore, migration):
    // the read path never re-mints, and the placeholder authority
    // cannot verify — fail closed, never serve unverifiable bytes.
    std::fs::remove_file(fx.state.root().join(self_effect::SELF_EFFECT_KEY_FILE)).unwrap();

    let receipt = collect_again(&fx, "op-collect-again", &proof);
    assert_eq!(receipt.result["status"], "invalid");
    assert_eq!(receipt.result["reason"], "collection_invalid");
}

#[test]
fn checkpoint_flush_gate_refuses_a_forged_known_key_stamp() {
    let fx = fixture("flush-gate-forged");
    let checkpoint = br#"{"stage":"settle"}"#;
    let (receipt, proof) = drive_to_collected(&fx, checkpoint);
    assert_eq!(receipt.result["status"], "collected");

    // Key material gone — and a stamp minted under the *published*
    // placeholder key an attacker who can reach the stamp dir could
    // compute: the gate's stand-in authority is freshly minted per
    // call, so the forged MAC/key_id never verifies.
    std::fs::remove_file(fx.state.root().join(self_effect::SELF_EFFECT_KEY_FILE)).unwrap();
    let forged = SelfEffectAuthority::new("checkpoint-flush", [0; 32]).stamp(
        &ExecutionId(EXECUTION_ID.into()),
        &InvocationId(INVOCATION_ID.into()),
        &format!("checkpoint:{INVOCATION_ID}"),
        &checkpoint_effect_digest(checkpoint),
    );
    self_effect::write_stamp(&stamp_dir_of(&fx), &forged).unwrap();

    let receipt = collect_again(&fx, "op-collect-again", &proof);
    assert_eq!(receipt.result["status"], "invalid");
    assert_eq!(receipt.result["reason"], "collection_invalid");
}

// ---------------------------------------------------------------------
// #383: `verify-task/1` requests — the supervisor-authorized
// verification boundary. A `verify/*` request stages a verify task
// body, launches the endpoint-configured verifier binary — never the
// Worker adapter — and collects `verification.json` evidence that
// re-binds to the sealed task. Fixtures run the real service with a
// scripted process table; the verifier is a spawned command line,
// never a live binary.
// ---------------------------------------------------------------------

const VERIFY_ARTIFACT: &str = "inv-v/patch";
const VERIFY_ID: &str = "verify/inv-v/patch";

fn verify_endpoint_config(dir: &Path) -> EndpointConfig {
    let mut config = endpoint_config(dir);
    config.verification = Some(workloop_executor::config::VerificationConfig {
        verifier_argv: vec!["/opt/taisan/taisan-verifier".into()],
        egress_allowlist: vec!["allowed.example".into()],
        toolchain: None,
        caches: vec![],
        dependency_mounts: vec![],
    });
    config
}

fn verify_fixture(
    dir: &Path,
    config: EndpointConfig,
) -> (ExecutorService, ScriptedProcessControl, EndpointState) {
    let port = ScriptedProcessControl::new();
    port.set_default_probe(Ok(ProbeOutcome::Exited {
        stdout: DECLARATION.as_bytes().to_vec(),
        success: true,
        exit_code: Some(0),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let service =
        ExecutorService::boot_with_port(config, Arc::new(port.clone())).expect("service boots");
    let state = EndpointState::open(dir.join("state")).expect("state");
    (service, port, state)
}

/// The staged verify task body — `verify/<artifact>` naming the
/// produced commit the staged bundle pins.
fn verify_task_body(
    artifact_id: &str,
    base: &str,
    produced: &str,
    argv_set: Vec<Vec<String>>,
    egress_hosts: Vec<String>,
) -> Vec<u8> {
    verify_task_body_with_profile(artifact_id, base, produced, argv_set, egress_hosts, PROFILE)
}

/// The same body under a caller-chosen environment profile — the
/// profile-coupling tests' foreign descriptor.
fn verify_task_body_with_profile(
    artifact_id: &str,
    base: &str,
    produced: &str,
    argv_set: Vec<Vec<String>>,
    egress_hosts: Vec<String>,
    profile_id: &str,
) -> Vec<u8> {
    let task = workloop_core::executor::VerifyTaskV1 {
        format_version: workloop_core::executor::VERIFY_TASK_V1_FORMAT.into(),
        verification_id: format!("verify/{artifact_id}"),
        artifact_id: artifact_id.into(),
        repository: workloop_core::executor::HandoffRepository {
            host: "local".into(),
            repository: artifact_id.into(),
        },
        base_commit: base.into(),
        produced_commit: produced.into(),
        argv: argv_set,
        environment: workloop_core::executor::VerifyTaskEnvironment {
            profile_id: profile_id.into(),
            egress_hosts,
            writable_paths: vec![],
        },
        bounds: workloop_core::executor::VerifyBounds {
            per_command_timeout_ms: 60_000,
            output_cap_bytes: 64 * 1024,
        },
    };
    task.to_canonical_bytes().expect("task canonicalizes")
}

fn verify_identity(service: &ExecutorService, task: &[u8]) -> ExecutorIdentity {
    ExecutorIdentity {
        installation_id: INSTALLATION.into(),
        endpoint_id: ENDPOINT.into(),
        endpoint_identity_digest: endpoint_identity_digest(ENDPOINT_CRED),
        bound_incarnation_id: service.incarnation().to_string(),
        request_id: VERIFY_ID.into(),
        invocation_id: VERIFY_ID.into(),
        request_digest: sha256_hex("taisan.test.request", task),
    }
}

fn issue_verify(
    service: &ExecutorService,
    task: &[u8],
    op_id: &str,
    kind: OperationKind,
    payload: serde_json::Value,
) -> Result<ExecutorReceiptV1, EnvelopeError> {
    let command =
        ExecutorCommandV1::new(verify_identity(service, task), op_id, kind, payload).expect("seal");
    issue_command(service, &command)
}

fn verify_launch_config(deadline: i64) -> serde_json::Value {
    json!({
        "profile_id": PROFILE,
        "work_id": "w-fixture",
        "workspace_grant": "writable",
        "workspace_git": true,
        "required_capabilities": ["artifact_verification"],
        "limits": {
            "max_input_bytes": 1048576,
            "max_output_bytes": 1048576,
            "max_item_count": 32,
            "operation_timeout_ms": 60000
        },
        "deadline_unix_seconds": deadline,
        "stop_grace_ms": 250,
        "runtime_auth_mount": false
    })
}

fn verify_prepare_payload(
    task: &[u8],
    bundle: &[u8],
    config: &serde_json::Value,
) -> serde_json::Value {
    json!({
        "launch_config": config,
        "launch_config_digest": launch_config_digest_of(config),
        "items": [
            {
                "item_id": "request",
                "dest": "request",
                "path": "request.json",
                "digest": item_content_digest(task),
                "bytes": task.len(),
                "data_b64": workloop_executor::auth::base64_nopad_encode(task),
            },
            {
                "item_id": "source-bundle",
                "dest": "workspace",
                "path": "source.bundle",
                "digest": item_content_digest(bundle),
                "bytes": bundle.len(),
                "data_b64": workloop_executor::auth::base64_nopad_encode(bundle),
            },
        ]
    })
}

/// A `verify-result/1` body binding the sealed task — every digest by
/// the verifier's own recipe.
fn verify_result_body(task: &workloop_core::executor::VerifyTaskV1, outcome: &str) -> Vec<u8> {
    use workloop_core::executor::*;
    verify_result_body_with_env(
        task,
        outcome,
        VerifyEnvironmentReport {
            profile_id: task.environment.profile_id.clone(),
            enforcement: "hygiene".into(),
            egress_hosts: task.environment.egress_hosts.clone(),
            toolchain_digest: None,
            cache_digests: vec![],
            writable_paths: vec![],
            dependency_mounts: vec![],
        },
    )
}

/// The same body under a caller-chosen environment report — the
/// drift-forgery tests' evidence recipe (#672).
fn verify_result_body_with_env(
    task: &workloop_core::executor::VerifyTaskV1,
    outcome: &str,
    environment: workloop_core::executor::VerifyEnvironmentReport,
) -> Vec<u8> {
    use workloop_core::executor::*;
    let command_set_digest = verify_command_set_digest(&task.argv).unwrap();
    let environment_digest = verify_environment_digest(
        &environment,
        &task.artifact_id,
        &task.produced_commit,
        &command_set_digest,
        &task.verification_id,
    )
    .unwrap();
    let results: Vec<VerifyCommandEvidence> = task
        .argv
        .iter()
        .map(|argv| {
            let tail = format!("{outcome} output");
            VerifyCommandEvidence {
                argv_digest: verify_argv_digest(argv).unwrap(),
                argv: argv.clone(),
                outcome: outcome.into(),
                detail: String::new(),
                exit_code: Some(if outcome == "pass" { 0 } else { 1 }),
                signal: None,
                elapsed_ms: 3,
                output_bytes: tail.len() as u64,
                output_digest: item_content_digest(tail.as_bytes()),
                output_tail: tail,
            }
        })
        .collect();
    let result = VerifyResultV1 {
        format_version: VERIFY_RESULT_V1_FORMAT.into(),
        verification_id: task.verification_id.clone(),
        artifact_id: task.artifact_id.clone(),
        repository: task.repository.clone(),
        produced_commit: task.produced_commit.clone(),
        command_set_digest,
        environment,
        environment_digest,
        status: "complete".into(),
        refusal_reason: None,
        result_set_digest: verify_result_set_digest(&results).unwrap(),
        results,
    };
    result.to_canonical_bytes().unwrap()
}

/// The whole bound lifecycle: a verify task prepares, launches the
/// endpoint's verifier binary (never the Worker adapter), and
/// collects `verification.json` evidence that re-binds to the sealed
/// task — plus the durable record carrying `task_kind: verify`.
#[test]
fn a_verify_request_lifecycle_collects_bounded_evidence() {
    let dir = test_dir("verify-lifecycle");
    write_credentials(&dir);
    let (produced, bundle) = source_bundle(&dir, "source");
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let task_bytes = verify_task_body(VERIFY_ARTIFACT, "", &produced, argv_set, vec![]);
    let config = verify_launch_config(now_seconds() + 3600);
    let (service, port, state) = verify_fixture(&dir, verify_endpoint_config(&dir));
    let request_dir = state.request_path(VERIFY_ID);

    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-prepare",
        OperationKind::Prepare,
        verify_prepare_payload(&task_bytes, &bundle, &config),
    )
    .expect("prepare");
    assert_eq!(receipt.result["status"], "prepared");
    assert_eq!(
        state.request(VERIFY_ID).unwrap().unwrap().task_kind,
        "verify",
        "the durable record carries the verify task kind"
    );

    port.push_plan(SpawnPlan::Resident);
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-start",
        OperationKind::Start,
        json!({
            "prepared_id": receipt.result["prepared_id"],
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("start");
    assert_eq!(
        receipt.result["status"], "started",
        "start refused: {}",
        receipt.result
    );

    // The verifier — not the Worker adapter — was spawned over the
    // rebuilt workspace pinned at the produced commit.
    let commands = port.spawned_commands();
    assert_eq!(commands.len(), 1);
    assert!(
        commands[0].contains("taisan-verifier") && commands[0].contains(" run "),
        "the verifier binary runs the verify task: {}",
        commands[0]
    );
    let ws = request_dir.join("workspace");
    assert!(ws.join(".git").is_dir());
    assert_eq!(git(&ws, &["rev-parse", "HEAD"]), produced);

    // The verifier exits having written its evidence.
    let parsed_task =
        workloop_core::executor::VerifyTaskV1::parse(&task_bytes).expect("task parses");
    std::fs::create_dir_all(request_dir.join("out")).unwrap();
    std::fs::write(
        request_dir.join("out/verification.json"),
        verify_result_body(&parsed_task, "pass"),
    )
    .unwrap();
    std::fs::write(request_dir.join("out/verification.log"), b"verifier log\n").unwrap();
    port.exit_all(0);

    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-observe",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");
    assert_eq!(receipt.result["status"], "stopped");
    let proof = receipt.receipt_digest.clone();

    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": proof}),
    )
    .expect("collect");
    assert_eq!(receipt.result["status"], "collected");
    let items = receipt.result["items"].as_array().unwrap();
    let ids: Vec<&str> = items
        .iter()
        .map(|i| i["item_id"].as_str().unwrap())
        .collect();
    assert!(ids.contains(&"verification.json"));
    assert!(ids.contains(&"verification.log"));
    assert!(
        !ids.contains(&"report.json"),
        "a verify run carries no worker report"
    );
    // The collected evidence re-parses and binds the sealed task.
    let evidence_item = items
        .iter()
        .find(|i| i["item_id"] == "verification.json")
        .unwrap();
    let body =
        workloop_executor::auth::base64_nopad_decode(evidence_item["data_b64"].as_str().unwrap())
            .unwrap();
    let evidence = workloop_core::executor::VerifyResultV1::parse(&body, 64).unwrap();
    assert_eq!(evidence.verification_id, VERIFY_ID);
    assert_eq!(evidence.produced_commit, produced);

    let collection_id = receipt.result["collection_id"].clone();
    let collection_digest_value = receipt.result["collection_digest"].clone();
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-ack",
        OperationKind::Acknowledge,
        json!({"collection_id": collection_id, "collection_digest": collection_digest_value}),
    )
    .expect("acknowledge");
    assert_eq!(receipt.result["status"], "acknowledged");
}

/// The §6 chunked prepare under a `verify/...` request id (#658):
/// request ids carry `/`, outside the transfer-id grammar, so the
/// declared collection binds the deterministic `col-<digest>` token
/// both peers derive — never the raw request id. The finalize commits
/// the same verify task kind and staged tree the inline shape does.
#[test]
fn a_verify_prepare_over_the_inline_bound_stages_by_chunked_transfer() {
    let dir = test_dir("verify-chunked-prepare");
    write_credentials(&dir);
    let (produced, bundle) = source_bundle(&dir, "source");
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let task_bytes = verify_task_body(VERIFY_ARTIFACT, "", &produced, argv_set, vec![]);
    let config = verify_launch_config(now_seconds() + 3600);
    let (service, _port, state) = verify_fixture(&dir, verify_endpoint_config(&dir));
    let request_dir = state.request_path(VERIFY_ID);

    let collection_id = workloop_core::executor::request_collection_id(VERIFY_ID);
    assert!(
        collection_id.starts_with("col-"),
        "a /-bearing request id derives the col- token: {collection_id}"
    );
    let manifest = test_manifest(
        &workloop_core::executor::input_transfer_id(VERIFY_ID),
        &collection_id,
        &[
            ("request", "request.json", &task_bytes),
            ("source-bundle", "source.bundle", &bundle),
        ],
    );

    // A manifest claiming a foreign collection is the same refusal a
    // mismatched request binding is — a valid token naming anything
    // but the derived identity never binds.
    let foreign = test_manifest(
        "tr-in-foreign",
        "col-foreign",
        &[("request", "request.json", &task_bytes)],
    );
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-declare-foreign",
        OperationKind::Prepare,
        transfer_payload(
            &config,
            json!({
                "phase": "declare",
                "manifest": serde_json::to_value(&foreign).unwrap(),
            }),
        ),
    )
    .expect("foreign declare");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "request_identity_mismatch");

    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-declare",
        OperationKind::Prepare,
        transfer_payload(
            &config,
            json!({
                "phase": "declare",
                "manifest": serde_json::to_value(&manifest).unwrap(),
            }),
        ),
    )
    .expect("declare");
    assert_eq!(receipt.result["status"], "pending");
    assert_eq!(receipt.result["next_offset"], 0);

    for (item_id, _, body) in [
        ("request", "", task_bytes.as_slice()),
        ("source-bundle", "", bundle.as_slice()),
    ] {
        for (n, (chunk, bytes)) in
            workloop_exec::remote_transfer::item_chunks(&manifest, item_id, body)
                .into_iter()
                .enumerate()
        {
            let receipt = issue_verify(
                &service,
                &task_bytes,
                &format!("op-chunk-{item_id}-{n}"),
                OperationKind::Prepare,
                transfer_payload(
                    &config,
                    json!({
                        "phase": "chunk",
                        "chunk": serde_json::to_value(&chunk).unwrap(),
                        "data_b64": workloop_executor::auth::base64_nopad_encode(bytes),
                    }),
                ),
            )
            .expect("chunk");
            assert_eq!(receipt.result["status"], "pending");
        }
    }
    // No request record exists until the finalize commits one.
    assert!(state.request(VERIFY_ID).unwrap().is_none());

    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-finalize",
        OperationKind::Prepare,
        transfer_payload(
            &config,
            json!({
                "phase": "finalize",
                "manifest": serde_json::to_value(&manifest).unwrap(),
            }),
        ),
    )
    .expect("finalize");
    assert_eq!(receipt.result["status"], "prepared");
    assert_eq!(
        state.request(VERIFY_ID).unwrap().unwrap().task_kind,
        "verify",
        "the chunked finalize commits the verify task kind"
    );
    assert_eq!(
        std::fs::read(request_dir.join("prepared/request.json")).unwrap(),
        task_bytes
    );
    assert_eq!(
        std::fs::read(request_dir.join("prepared/workspace-items/source.bundle")).unwrap(),
        bundle
    );
}

/// The §6 chunked collect under the verify collection (#658): the
/// durable verify collection's identities are the same derived
/// `col-`/`tr-out-` tokens the prepare direction binds, and every
/// served slice concatenates back to the retained evidence bodies.
#[test]
fn a_verify_collection_over_the_inline_bound_serves_by_chunked_pull() {
    let dir = test_dir("verify-chunked-collect");
    write_credentials(&dir);
    let (produced, bundle) = source_bundle(&dir, "source");
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let task_bytes = verify_task_body(VERIFY_ARTIFACT, "", &produced, argv_set, vec![]);
    let config = verify_launch_config(now_seconds() + 3600);
    let (service, port, state) = verify_fixture(&dir, verify_endpoint_config(&dir));
    let request_dir = state.request_path(VERIFY_ID);

    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-prepare",
        OperationKind::Prepare,
        verify_prepare_payload(&task_bytes, &bundle, &config),
    )
    .expect("prepare");
    assert_eq!(receipt.result["status"], "prepared");
    port.push_plan(SpawnPlan::Resident);
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-start",
        OperationKind::Start,
        json!({
            "prepared_id": receipt.result["prepared_id"],
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("start");
    assert_eq!(receipt.result["status"], "started");

    // A retained verifier log past the inline collect budget but
    // inside the 1 MiB output bound — producible evidence no single
    // receipt can carry.
    let parsed_task =
        workloop_core::executor::VerifyTaskV1::parse(&task_bytes).expect("task parses");
    let evidence = verify_result_body(&parsed_task, "pass");
    let log: Vec<u8> = (0..800_000u32).map(|i| (i % 251) as u8).collect();
    std::fs::create_dir_all(request_dir.join("out")).unwrap();
    std::fs::write(request_dir.join("out/verification.json"), &evidence).unwrap();
    std::fs::write(request_dir.join("out/verification.log"), &log).unwrap();
    port.exit_all(0);

    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-observe",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");
    assert_eq!(receipt.result["status"], "stopped");
    let proof = receipt.receipt_digest.clone();

    // The inline collect still refuses — the budget never moved.
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": proof}),
    )
    .expect("collect");
    assert_eq!(receipt.result["status"], "incomplete");
    assert_eq!(receipt.result["reason"], "limit_exceeded");

    // `declare` commits the durable collection and names the
    // derived-token manifest its retained bodies serve under.
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-declare",
        OperationKind::Collect,
        json!({"stop_proof_receipt": proof, "transfer": {"phase": "declare"}}),
    )
    .expect("declare");
    assert_eq!(receipt.result["status"], "pending");
    let manifest = receipt.result["manifest"].clone();
    assert_eq!(
        manifest["transfer_id"].as_str().unwrap(),
        workloop_core::executor::output_transfer_id(VERIFY_ID)
    );
    assert_eq!(
        manifest["collection_id"].as_str().unwrap(),
        workloop_core::executor::request_collection_id(VERIFY_ID)
    );
    let chunk_size = manifest["chunk_size"].as_u64().unwrap();

    // Every declared item serves in bounded slices that concatenate
    // back to the retained bodies byte-for-byte.
    for item in manifest["items"].as_array().unwrap() {
        let item_id = item["item_id"].as_str().unwrap();
        let declared = item["bytes"].as_u64().unwrap();
        let mut assembled = Vec::new();
        let mut offset = 0u64;
        while offset < declared {
            let want = (declared - offset).min(chunk_size);
            let receipt = issue_verify(
                &service,
                &task_bytes,
                &format!("op-chunk-{item_id}-{offset}"),
                OperationKind::Collect,
                json!({
                    "stop_proof_receipt": proof,
                    "transfer": {
                        "phase": "chunk",
                        "transfer_id": manifest["transfer_id"].as_str().unwrap(),
                        "collection_id": manifest["collection_id"].as_str().unwrap(),
                        "item_id": item_id,
                        "offset": offset,
                        "bytes": want,
                    },
                }),
            )
            .expect("chunk");
            assert_eq!(receipt.result["status"], "pending");
            let body = workloop_executor::auth::base64_nopad_decode(
                receipt.result["data_b64"].as_str().unwrap(),
            )
            .unwrap();
            assert_eq!(body.len() as u64, want);
            assembled.extend_from_slice(&body);
            offset += want;
        }
        let expected = match item_id {
            "verification.json" => &evidence,
            "verification.log" => &log,
            other => panic!("undeclared verify member {other}"),
        };
        assert_eq!(assembled, *expected, "{item_id} serves byte-identically");
    }

    // `finalize` under the byte-identical manifest seals the same
    // collection the inline path would have delivered — descriptors
    // only, the bodies already staged coordinator-side.
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-finalize",
        OperationKind::Collect,
        json!({
            "stop_proof_receipt": proof,
            "transfer": {"phase": "finalize", "manifest": manifest},
        }),
    )
    .expect("finalize");
    assert_eq!(receipt.result["status"], "collected");
    assert!(
        receipt.result["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|i| i.get("data_b64").is_none()),
        "the pulled seal names descriptors, not bodies"
    );
    let collection_id = receipt.result["collection_id"].clone();
    let collection_digest = receipt.result["collection_digest"].clone();
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-ack",
        OperationKind::Acknowledge,
        json!({"collection_id": collection_id, "collection_digest": collection_digest}),
    )
    .expect("acknowledge");
    assert_eq!(receipt.result["status"], "acknowledged");
}

/// An endpoint without `[verification]` refuses the task at prepare —
/// and never declares the capability the coordinator would gate on.
#[test]
fn a_verify_task_refuses_an_unprovisioned_endpoint() {
    let dir = test_dir("verify-unprovisioned");
    write_credentials(&dir);
    let (produced, bundle) = source_bundle(&dir, "source");
    let task_bytes = verify_task_body(
        VERIFY_ARTIFACT,
        "",
        &produced,
        vec![vec!["true".to_string()]],
        vec![],
    );
    let config = verify_launch_config(now_seconds() + 3600);
    // `endpoint_config` carries `verification: None`.
    let (service, _port, _state) = verify_fixture(&dir, endpoint_config(&dir));
    assert!(
        !service
            .declared_capabilities()
            .iter()
            .any(|c| c == "artifact_verification"),
        "the capability is never declared without the section"
    );
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-prepare",
        OperationKind::Prepare,
        verify_prepare_payload(&task_bytes, &bundle, &config),
    )
    .expect("prepare");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "capability_missing");
}

/// A task naming a verification identity other than the wire request
/// is an identity refusal, never a staged request.
#[test]
fn a_verify_task_refuses_a_mismatched_verification_identity() {
    let dir = test_dir("verify-mismatch");
    write_credentials(&dir);
    let (produced, bundle) = source_bundle(&dir, "source");
    // The task body names a different artifact's verification id.
    let task_bytes = verify_task_body(
        "other-artifact",
        "",
        &produced,
        vec![vec!["true".to_string()]],
        vec![],
    );
    let config = verify_launch_config(now_seconds() + 3600);
    let (service, _port, state) = verify_fixture(&dir, verify_endpoint_config(&dir));
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-prepare",
        OperationKind::Prepare,
        verify_prepare_payload(&task_bytes, &bundle, &config),
    )
    .expect("prepare");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "request_identity_mismatch");
    assert!(state.request(VERIFY_ID).unwrap().is_none());
}

/// The profile couple: the coordinator declares the profile the run
/// must answer to, and an endpoint configured for another profile
/// refuses the task at prepare — remote verification needs both
/// installations configured with the same approved profile.
#[test]
fn a_verify_task_naming_another_profile_is_refused() {
    let dir = test_dir("verify-profile");
    write_credentials(&dir);
    let (produced, bundle) = source_bundle(&dir, "source");
    let task_bytes = verify_task_body_with_profile(
        VERIFY_ARTIFACT,
        "",
        &produced,
        vec![vec!["true".to_string()]],
        vec![],
        "foreign-profile-v0.1",
    );
    let config = verify_launch_config(now_seconds() + 3600);
    let (service, _port, state) = verify_fixture(&dir, verify_endpoint_config(&dir));
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-prepare",
        OperationKind::Prepare,
        verify_prepare_payload(&task_bytes, &bundle, &config),
    )
    .expect("prepare");
    assert_eq!(receipt.result["status"], "refused");
    assert!(state.request(VERIFY_ID).unwrap().is_none());
}

/// Egress is separately governed: a declared host outside the
/// endpoint's configured allowlist refuses the whole task.
#[test]
fn a_verify_task_refuses_unlisted_egress_hosts() {
    let dir = test_dir("verify-egress");
    write_credentials(&dir);
    let (produced, bundle) = source_bundle(&dir, "source");
    let task_bytes = verify_task_body(
        VERIFY_ARTIFACT,
        "",
        &produced,
        vec![vec!["true".to_string()]],
        vec!["unlisted.example".into()],
    );
    let config = verify_launch_config(now_seconds() + 3600);
    let (service, _port, _state) = verify_fixture(&dir, verify_endpoint_config(&dir));
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-prepare",
        OperationKind::Prepare,
        verify_prepare_payload(&task_bytes, &bundle, &config),
    )
    .expect("prepare");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "capability_missing");
}

/// A verification boundary carries no credential: `runtime_auth_mount`
/// on a verify request is refused at prepare — and a record written
/// around the gate still cannot launch with it.
#[test]
fn a_verify_task_never_mounts_a_runtime_credential() {
    let dir = test_dir("verify-auth-mount");
    write_credentials(&dir);
    let (produced, bundle) = source_bundle(&dir, "source");
    let task_bytes = verify_task_body(
        VERIFY_ARTIFACT,
        "",
        &produced,
        vec![vec!["true".to_string()]],
        vec![],
    );
    let mut config = verify_launch_config(now_seconds() + 3600);
    config["runtime_auth_mount"] = json!(true);
    let (service, _port, _state) = verify_fixture(&dir, verify_endpoint_config(&dir));
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-prepare",
        OperationKind::Prepare,
        verify_prepare_payload(&task_bytes, &bundle, &config),
    )
    .expect("prepare");
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "input_invalid");
}

/// A prepare replayed byte-identically returns the recorded
/// `prepared_id` — the endpoint's replay fence makes a coordinator
/// re-mint cheap, never a second staged request.
#[test]
fn an_identical_verify_prepare_replays_the_staged_request() {
    let dir = test_dir("verify-replay");
    write_credentials(&dir);
    let (produced, bundle) = source_bundle(&dir, "source");
    let task_bytes = verify_task_body(
        VERIFY_ARTIFACT,
        "",
        &produced,
        vec![vec!["true".to_string()]],
        vec![],
    );
    let config = verify_launch_config(now_seconds() + 3600);
    let (service, _port, _state) = verify_fixture(&dir, verify_endpoint_config(&dir));
    let payload = verify_prepare_payload(&task_bytes, &bundle, &config);
    let first = issue_verify(
        &service,
        &task_bytes,
        "op-prepare",
        OperationKind::Prepare,
        payload.clone(),
    )
    .expect("prepare");
    let second = issue_verify(
        &service,
        &task_bytes,
        "op-prepare-2",
        OperationKind::Prepare,
        payload,
    )
    .expect("replay");
    assert_eq!(first.result["status"], "prepared");
    assert_eq!(second.result["status"], "prepared");
    assert_eq!(first.result["prepared_id"], second.result["prepared_id"]);
}

/// A staged bundle that cannot prove the task's pinned produced
/// commit refuses the start — the workspace is never built on a
/// commit the task did not seal.
#[test]
fn a_verify_start_refuses_a_bundle_missing_the_produced_commit() {
    let dir = test_dir("verify-wrong-commit");
    write_credentials(&dir);
    let (_produced, bundle) = source_bundle(&dir, "source");
    // A valid 40-hex commit the bundle provably does not carry.
    let foreign_commit = "1".repeat(40);
    let task_bytes = verify_task_body(
        VERIFY_ARTIFACT,
        "",
        &foreign_commit,
        vec![vec!["true".to_string()]],
        vec![],
    );
    let config = verify_launch_config(now_seconds() + 3600);
    let (service, port, _state) = verify_fixture(&dir, verify_endpoint_config(&dir));
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-prepare",
        OperationKind::Prepare,
        verify_prepare_payload(&task_bytes, &bundle, &config),
    )
    .expect("prepare");
    assert_eq!(receipt.result["status"], "prepared");
    port.push_plan(SpawnPlan::Resident);
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-start",
        OperationKind::Start,
        json!({
            "prepared_id": receipt.result["prepared_id"],
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("start");
    assert_eq!(receipt.result["status"], "known_not_started");
    assert_eq!(port.spawn_calls(), 0, "the verifier never spawned");
}

/// Evidence naming a foreign verification identity invalidates the
/// collection — the endpoint never ships a body that answers a
/// different task.
#[test]
fn verify_evidence_naming_a_foreign_identity_invalidates_the_collection() {
    let dir = test_dir("verify-foreign-evidence");
    write_credentials(&dir);
    let (produced, bundle) = source_bundle(&dir, "source");
    let argv_set = vec![vec!["true".to_string()]];
    let task_bytes = verify_task_body(VERIFY_ARTIFACT, "", &produced, argv_set.clone(), vec![]);
    let config = verify_launch_config(now_seconds() + 3600);
    let (service, port, state) = verify_fixture(&dir, verify_endpoint_config(&dir));
    let request_dir = state.request_path(VERIFY_ID);

    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-prepare",
        OperationKind::Prepare,
        verify_prepare_payload(&task_bytes, &bundle, &config),
    )
    .expect("prepare");
    assert_eq!(receipt.result["status"], "prepared");
    port.push_plan(SpawnPlan::Resident);
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-start",
        OperationKind::Start,
        json!({
            "prepared_id": receipt.result["prepared_id"],
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("start");
    assert_eq!(receipt.result["status"], "started");

    // The evidence answers a different verification identity.
    let mut foreign = workloop_core::executor::VerifyTaskV1::parse(&task_bytes).unwrap();
    foreign.verification_id = "verify/other-artifact".into();
    std::fs::create_dir_all(request_dir.join("out")).unwrap();
    std::fs::write(
        request_dir.join("out/verification.json"),
        verify_result_body(&foreign, "pass"),
    )
    .unwrap();
    port.exit_all(0);
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-observe",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");
    assert_eq!(receipt.result["status"], "stopped");
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": receipt.receipt_digest}),
    )
    .expect("collect");
    assert_eq!(receipt.result["status"], "invalid");
    assert_eq!(receipt.result["reason"], "collection_invalid");
}

// ---------------------------------------------------------------------
// Chunked input transfer (contract §6, #642): declare/chunk/finalize
// inside `prepare` ops — the wire path an oversized export rides.
// ---------------------------------------------------------------------

/// A chunked `prepare` leg's payload — the launch config every op
/// carries plus the phase member.
fn transfer_payload(config: &serde_json::Value, transfer: serde_json::Value) -> serde_json::Value {
    json!({
        "launch_config": config,
        "launch_config_digest": launch_config_digest_of(config),
        "transfer": transfer,
    })
}

/// A manifest over literal bodies — `(item_id, path, body)` rows in
/// the export's item-id grammar, chunked small enough to exercise
/// multiple segments.
fn test_manifest(
    transfer_id: &str,
    collection_id: &str,
    items: &[(&str, &str, &[u8])],
) -> ExecutorTransferV1 {
    ExecutorTransferV1::declared(
        transfer_id,
        collection_id,
        64,
        items
            .iter()
            .map(|(item_id, path, body)| TransferItemV1 {
                item_id: item_id.to_string(),
                path: path.to_string(),
                bytes: body.len() as u64,
                digest: item_content_digest(body),
            })
            .collect(),
    )
    .expect("manifest declares")
}

/// One `declare` leg.
fn send_declare(
    service: &ExecutorService,
    op: &str,
    manifest: &ExecutorTransferV1,
    config: &serde_json::Value,
) -> ExecutorReceiptV1 {
    issue(
        service,
        op,
        OperationKind::Prepare,
        transfer_payload(
            config,
            json!({
                "phase": "declare",
                "manifest": serde_json::to_value(manifest).unwrap(),
            }),
        ),
    )
    .expect("declare receipt")
}

/// One `finalize` leg.
fn send_finalize(
    service: &ExecutorService,
    op: &str,
    manifest: &ExecutorTransferV1,
    config: &serde_json::Value,
) -> ExecutorReceiptV1 {
    issue(
        service,
        op,
        OperationKind::Prepare,
        transfer_payload(
            config,
            json!({
                "phase": "finalize",
                "manifest": serde_json::to_value(manifest).unwrap(),
            }),
        ),
    )
    .expect("finalize receipt")
}

/// One `chunk` leg with an explicit header — callers build the chunk
/// so out-of-order and conflicting offsets are mintable.
fn send_chunk(
    service: &ExecutorService,
    op: &str,
    chunk: &ExecutorChunkV1,
    body: &[u8],
    config: &serde_json::Value,
) -> ExecutorReceiptV1 {
    issue(
        service,
        op,
        OperationKind::Prepare,
        transfer_payload(
            config,
            json!({
                "phase": "chunk",
                "chunk": serde_json::to_value(chunk).unwrap(),
                "data_b64": workloop_executor::auth::base64_nopad_encode(body),
            }),
        ),
    )
    .expect("chunk receipt")
}

/// A chunked `prepare` stages the exact surface an inline `prepare`
/// does — the same request record, the same `prepared/` layout.
#[test]
fn a_chunked_prepare_stages_the_inline_layout() {
    let fx = fixture("chunked-prepare");
    let deadline = now_seconds() + 3600;
    let config = launch_config(deadline);
    let request = request_body();
    let input: Vec<u8> = b"chunked-input-body".repeat(8);
    let manifest = test_manifest(
        "tr-in-test",
        REQUEST_ID,
        &[
            ("request", "request.json", &request),
            ("input-seed.txt", "input/seed.txt", &input),
            ("source-bundle", "source.bundle", b"bundle-bytes"),
        ],
    );

    let receipt = send_declare(&fx.service, "op-declare", &manifest, &config);
    assert_eq!(receipt.result["status"], "pending");
    assert_eq!(receipt.result["transfer_id"], "tr-in-test");
    assert_eq!(receipt.result["next_offset"], 0);

    // Every chunk lands `pending` with the journaled offset — the
    // transfer's only durable form mid-sequence is the staging.
    for (item_id, _, body) in [
        ("request", "", request.as_slice()),
        ("input-seed.txt", "", input.as_slice()),
        ("source-bundle", "", b"bundle-bytes".as_slice()),
    ] {
        for (n, (chunk, bytes)) in
            workloop_exec::remote_transfer::item_chunks(&manifest, item_id, body)
                .into_iter()
                .enumerate()
        {
            let receipt = send_chunk(
                &fx.service,
                &format!("op-chunk-{item_id}-{n}"),
                &chunk,
                bytes,
                &config,
            );
            assert_eq!(receipt.result["status"], "pending");
            assert_eq!(receipt.result["transfer_id"], "tr-in-test");
        }
    }
    // No request record exists until the finalize op commits one —
    // an interrupted transfer never half-binds the request.
    assert!(fx.state.request(REQUEST_ID).expect("read").is_none());

    let receipt = send_finalize(&fx.service, "op-finalize", &manifest, &config);
    assert_eq!(receipt.result["status"], "prepared");

    let request_dir = fx.state.request_path(REQUEST_ID);
    assert_eq!(
        std::fs::read(request_dir.join("prepared/request.json")).unwrap(),
        request
    );
    assert_eq!(
        std::fs::read(request_dir.join("prepared/input/seed.txt")).unwrap(),
        input
    );
    assert_eq!(
        std::fs::read(request_dir.join("prepared/workspace-items/source.bundle")).unwrap(),
        b"bundle-bytes"
    );
    // The completed transfer's spool is reclaimed — the request owns
    // the staged bodies from here on.
    assert!(!fx._dir.join("state/transfers/complete/tr-in-test").exists());
}

/// A replayed declare and a replayed chunk are the contract's resume:
/// byte-identical content answers `pending` at the journaled offset,
/// a different digest at an occupied offset refuses
/// `conflicting_replay` — and the terminal refusal retires the staged
/// prefix, which no honest sequence can still resume.
#[test]
fn a_chunked_transfer_replays_and_conflicts_by_the_contract() {
    let fx = fixture("chunked-replay");
    let config = launch_config(now_seconds() + 3600);
    let body: Vec<u8> = (0u8..200).collect();
    let manifest = test_manifest(
        "tr-in-replay",
        REQUEST_ID,
        &[
            ("request", "request.json", &request_body()),
            ("input-a", "input/a", &body),
        ],
    );
    send_declare(&fx.service, "op-declare-1", &manifest, &config);
    // A byte-identical redeclare is the resume, not a conflict.
    let receipt = send_declare(&fx.service, "op-declare-2", &manifest, &config);
    assert_eq!(receipt.result["status"], "pending");

    let (first, first_body) =
        workloop_exec::remote_transfer::item_chunks(&manifest, "input-a", &body)
            .into_iter()
            .next()
            .expect("first chunk");
    let receipt = send_chunk(&fx.service, "op-chunk-1", &first, first_body, &config);
    assert_eq!(receipt.result["status"], "pending");
    assert_eq!(receipt.result["next_offset"].as_u64().unwrap(), first.bytes);
    // The same chunk again is a replay — answered at the same offset.
    let receipt = send_chunk(&fx.service, "op-chunk-1b", &first, first_body, &config);
    assert_eq!(receipt.result["status"], "pending");
    // A different body at an occupied offset is a conflicting replay —
    // the header is well-formed over a same-size foreign body, and the
    // staged bytes disagree with it.
    let alt = vec![9u8; first.bytes as usize];
    let mut other = first.clone();
    other.chunk_digest = workloop_core::executor::chunk_body_digest(&alt);
    let receipt = send_chunk(&fx.service, "op-chunk-2", &other, &alt, &config);
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "conflicting_replay");
    // The terminal refusal retires the staging — the recorded verdict
    // ends the sender's sequence and the journaled prefix cannot be
    // resumed by it. A further op finds no declared session.
    assert!(
        !fx._dir
            .join("state/transfers/staging/tr-in-replay")
            .exists()
    );
    let (third, third_body) =
        workloop_exec::remote_transfer::item_chunks(&manifest, "input-a", &body)
            .into_iter()
            .nth(2)
            .expect("third chunk");
    let receipt = send_chunk(&fx.service, "op-chunk-3", &third, third_body, &config);
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "input_invalid");
}

/// A chunk naming an undeclared transfer, a manifest naming another
/// request's collection, and a manifest over the bound limits all
/// refuse — nothing stages for them.
#[test]
fn a_chunked_prepare_refuses_foreign_and_over_bound_transfers() {
    let fx = fixture("chunked-refusals");
    let config = launch_config(now_seconds() + 3600);
    let manifest = test_manifest(
        "tr-in-a",
        REQUEST_ID,
        &[("request", "request.json", &request_body())],
    );

    // A chunk for a transfer never declared has no staging to land in.
    let body_value = request_body();
    let (chunk, body) =
        workloop_exec::remote_transfer::item_chunks(&manifest, "request", &body_value)
            .into_iter()
            .next()
            .expect("chunk");
    let receipt = send_chunk(&fx.service, "op-chunk-undeclared", &chunk, body, &config);
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "input_invalid");

    // A manifest claiming another request's collection never binds —
    // the transfer id alone cannot graft foreign input onto this
    // request.
    let foreign = test_manifest(
        "tr-in-foreign",
        "other-request",
        &[("request", "request.json", &request_body())],
    );
    let receipt = send_declare(&fx.service, "op-declare-foreign", &foreign, &config);
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "request_identity_mismatch");

    // A manifest over the bound's declared limits refuses before a
    // single byte stages.
    let big = vec![0u8; 2 * 1024 * 1024];
    let over = test_manifest(
        "tr-in-over",
        REQUEST_ID,
        &[
            ("request", "request.json", &request_body()),
            ("source-bundle", "source.bundle", &big),
        ],
    );
    let receipt = send_declare(&fx.service, "op-declare-over", &over, &config);
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "limit_exceeded");
}

/// A finalize over an incomplete transfer is `pending` — the sender
/// resumes, never retries into a different outcome; a tampered body
/// refuses before anything stages.
#[test]
fn a_chunked_finalize_is_pending_until_every_byte_verifies() {
    let fx = fixture("chunked-incomplete");
    let config = launch_config(now_seconds() + 3600);
    let request = request_body();
    let input = vec![7u8; 128];
    let manifest = test_manifest(
        "tr-in-incomplete",
        REQUEST_ID,
        &[
            ("request", "request.json", &request),
            ("input-a", "input/a", &input),
        ],
    );
    send_declare(&fx.service, "op-declare", &manifest, &config);

    let receipt = send_finalize(&fx.service, "op-finalize-early", &manifest, &config);
    assert_eq!(receipt.result["status"], "pending");
    assert!(fx.state.request(REQUEST_ID).expect("read").is_none());

    // A chunk body the declared digest does not cover refuses — the
    // journaled offset never advances for it, and the terminal verdict
    // retires the staging.
    let (chunk, _) = workloop_exec::remote_transfer::item_chunks(&manifest, "input-a", &input)
        .into_iter()
        .next()
        .expect("first chunk");
    let tampered = vec![0u8; chunk.bytes as usize];
    let receipt = send_chunk(&fx.service, "op-chunk-tampered", &chunk, &tampered, &config);
    assert_eq!(receipt.result["status"], "refused");
    assert_eq!(receipt.result["reason"], "input_invalid");
    assert!(
        !fx._dir
            .join("state/transfers/staging/tr-in-incomplete")
            .exists()
    );
}

/// The recorded-op replay covers the chunked sequence end to end:
/// the same finalize op answers from its durable receipt, and a new
/// finalize op after the record commits replays `prepared` — never a
/// second stage.
#[test]
fn a_chunked_finalize_replays_through_the_recorded_receipt() {
    let fx = fixture("chunked-finalize-replay");
    let config = launch_config(now_seconds() + 3600);
    let request = request_body();
    let manifest = test_manifest(
        "tr-in-done",
        REQUEST_ID,
        &[("request", "request.json", &request)],
    );
    send_declare(&fx.service, "op-declare", &manifest, &config);
    let (chunk, body) = workloop_exec::remote_transfer::item_chunks(&manifest, "request", &request)
        .into_iter()
        .next()
        .expect("chunk");
    send_chunk(&fx.service, "op-chunk", &chunk, body, &config);
    let receipt = send_finalize(&fx.service, "op-finalize", &manifest, &config);
    assert_eq!(receipt.result["status"], "prepared");

    // The same op id returns the recorded receipt verbatim.
    let replay = send_finalize(&fx.service, "op-finalize", &manifest, &config);
    assert_eq!(replay.receipt_digest, receipt.receipt_digest);
    // A fresh op after the binding exists replays `prepared` — the
    // immutable-record rule, never a re-stage.
    let again = send_finalize(&fx.service, "op-finalize-again", &manifest, &config);
    assert_eq!(again.result["status"], "prepared");
}

/// A retryable fault at finalize — the store cannot traverse its own
/// staging — answers `unknown` and keeps the journaled bytes: a
/// re-issued finalize must retry against the same staged copy, not
/// find a dropped directory and wedge at `Incomplete`.
#[test]
#[cfg(unix)]
fn a_chunked_finalize_keeps_staging_through_a_retryable_fault() {
    use std::os::unix::fs::PermissionsExt;
    if unsafe { libc::geteuid() } == 0 {
        // Root ignores file modes; the fault path needs EACCES.
        return;
    }
    let fx = fixture("chunked-fault-retry");
    let config = launch_config(now_seconds() + 3600);
    let request = request_body();
    let input: Vec<u8> = b"retryable-fault-body".repeat(4);
    let manifest = test_manifest(
        "tr-in-fault",
        REQUEST_ID,
        &[
            ("request", "request.json", &request),
            ("input-a", "input/a", &input),
        ],
    );
    send_declare(&fx.service, "op-declare", &manifest, &config);
    for (item_id, body) in [
        ("request", request.as_slice()),
        ("input-a", input.as_slice()),
    ] {
        for (n, (chunk, bytes)) in
            workloop_exec::remote_transfer::item_chunks(&manifest, item_id, body)
                .into_iter()
                .enumerate()
        {
            let receipt = send_chunk(
                &fx.service,
                &format!("op-chunk-{item_id}-{n}"),
                &chunk,
                bytes,
                &config,
            );
            assert_eq!(receipt.result["status"], "pending");
        }
    }

    // The staging directory becomes untraversable between the last
    // chunk and the finalize — a retryable store fault, not a
    // verdict on the staged bytes.
    let staging = fx._dir.join("state/transfers/staging/tr-in-fault");
    let saved = std::fs::metadata(&staging).expect("staging").permissions();
    let mut locked = saved.clone();
    locked.set_mode(0o000);
    std::fs::set_permissions(&staging, locked).expect("lock staging");
    let faulted = send_finalize(&fx.service, "op-finalize-1", &manifest, &config);
    std::fs::set_permissions(&staging, saved).expect("restore staging");

    assert_eq!(faulted.result["status"], "unknown");
    assert!(
        staging.is_dir(),
        "an unknown finalize keeps the journaled staging"
    );

    // A fresh finalize op re-runs the faulted step and commits
    // against the kept bytes — the only recovery path a coordinator
    // has when the first receipt never recorded.
    let retried = send_finalize(&fx.service, "op-finalize-2", &manifest, &config);
    assert_eq!(retried.result["status"], "prepared");
}

/// A retryable `unavailable` at `runner.stage` is an unproven
/// `unknown`, not a recorded `refused` — the verdict would
/// tombstone the request and the finalize arm would drop the
/// finalized transfer, killing a fully-uploaded request on a
/// transient IO error.
#[test]
fn a_chunked_finalize_maps_a_retryable_stage_fault_to_unknown() {
    let fx = fixture("chunked-stage-fault");
    let config = launch_config(now_seconds() + 3600);
    let request = request_body();
    let manifest = test_manifest(
        "tr-stage-fault",
        REQUEST_ID,
        &[("request", "request.json", &request)],
    );
    send_declare(&fx.service, "op-declare", &manifest, &config);
    for (n, (chunk, body)) in
        workloop_exec::remote_transfer::item_chunks(&manifest, "request", &request)
            .into_iter()
            .enumerate()
    {
        send_chunk(&fx.service, &format!("op-chunk-{n}"), &chunk, body, &config);
    }

    // A torn file where `runner.stage` must create its staging dir —
    // the first durable write of the commit fails `unavailable`.
    let request_dir = fx.state.request_path(REQUEST_ID);
    std::fs::create_dir_all(&request_dir).expect("request dir");
    let blocker = request_dir.join("staging");
    std::fs::write(&blocker, b"torn").expect("blocker");
    let faulted = send_finalize(&fx.service, "op-finalize-1", &manifest, &config);
    std::fs::remove_file(&blocker).expect("clear blocker");

    assert_eq!(faulted.result["status"], "unknown");
    assert_eq!(faulted.result["reason"], "unavailable");
    assert!(
        fx._dir
            .join("state/transfers/complete/tr-stage-fault")
            .is_dir(),
        "an unknown finalize keeps the finalized transfer for the retry"
    );

    let retried = send_finalize(&fx.service, "op-finalize-2", &manifest, &config);
    assert_eq!(retried.result["status"], "prepared");
}

/// A finalize carrying a different manifest under the same
/// `transfer_id` is `conflicting_replay` — the declared manifest is
/// the session's identity, never the payload's own item set. A
/// subset manifest would otherwise commit a `prepared` tree missing
/// declared bytes.
#[test]
fn a_chunked_finalize_refuses_a_manifest_unequal_to_the_declared() {
    let fx = fixture("chunked-manifest-conflict");
    let config = launch_config(now_seconds() + 3600);
    let request = request_body();
    let workspace = b"workspace-body".to_vec();
    let manifest = test_manifest(
        "tr-mismatch",
        REQUEST_ID,
        &[
            ("request", "request.json", &request),
            ("workspace", "workspace.bin", &workspace),
        ],
    );
    send_declare(&fx.service, "op-declare", &manifest, &config);
    for (item_id, body) in [("request", &request), ("workspace", &workspace)] {
        for (n, (chunk, chunk_body)) in
            workloop_exec::remote_transfer::item_chunks(&manifest, item_id, body)
                .into_iter()
                .enumerate()
        {
            send_chunk(
                &fx.service,
                &format!("op-chunk-{item_id}-{n}"),
                &chunk,
                chunk_body,
                &config,
            );
        }
    }

    // A finalize that drops the workspace item — the payload's own
    // item set would stage a request missing declared bytes.
    let subset = test_manifest(
        "tr-mismatch",
        REQUEST_ID,
        &[("request", "request.json", &request)],
    );
    let refused = send_finalize(&fx.service, "op-finalize", &subset, &config);
    assert_eq!(refused.result["status"], "refused");
    assert_eq!(refused.result["reason"], "conflicting_replay");
    assert!(
        !fx._dir.join("state/transfers/staging/tr-mismatch").exists(),
        "a refused verdict retires the staged bytes"
    );
}

/// A finalize for a `transfer_id` that was never declared is
/// `input_invalid` — no declared session exists to prove the item
/// set against, so it can never commit.
#[test]
fn a_chunked_finalize_without_a_declare_is_refused_foreign() {
    let fx = fixture("chunked-undeclared-finalize");
    let config = launch_config(now_seconds() + 3600);
    let request = request_body();
    let manifest = test_manifest(
        "tr-undeclared",
        REQUEST_ID,
        &[("request", "request.json", &request)],
    );
    let refused = send_finalize(&fx.service, "op-finalize", &manifest, &config);
    assert_eq!(refused.result["status"], "refused");
    assert_eq!(refused.result["reason"], "input_invalid");
}

/// A real relay listen failure through the real verify pipeline:
/// the relay's listen port is bound first, so the spawned
/// `taisan-verifier __sandbox-relay` fails its bind, emits the typed
/// `TAISAN-RELAY-STATUS:listen-failed` sentinel into the command
/// log, and exits nonzero — machinery failure is `unavailable`,
/// never a genuine `fail` (#602 Stage D, L1; the same class
/// `handoff::verify` settles to the operational marker on the
/// coordinator side).
#[test]
fn a_real_relay_listen_failure_records_unavailable_not_fail() {
    use workloop_core::executor::{
        HandoffRepository, VERIFY_TASK_V1_FORMAT, VerifyBounds, VerifyResultV1,
        VerifyTaskEnvironment, VerifyTaskV1,
    };
    use workloop_executor::verify_run::{self, VerifyRun};

    let dir = test_dir("relay-listen-failure");
    let workspace = dir.join("workspace");
    let out_dir = dir.join("out");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::create_dir_all(&out_dir).unwrap();

    let blocker = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let listen = blocker.local_addr().unwrap().to_string();
    let verifier = env!("CARGO_BIN_EXE_taisan-verifier");
    let task = VerifyTaskV1 {
        format_version: VERIFY_TASK_V1_FORMAT.into(),
        verification_id: "verify/inv-t/patch".into(),
        artifact_id: "inv-t/patch".into(),
        repository: HandoffRepository {
            host: "local".into(),
            repository: "inv-t/patch".into(),
        },
        base_commit: "a".repeat(40),
        produced_commit: "b".repeat(40),
        argv: vec![vec![
            verifier.into(),
            "__sandbox-relay".into(),
            dir.join("proxy.sock").to_string_lossy().into_owned(),
            listen,
            "--".into(),
            "sh".into(),
            "-c".into(),
            "exit 0".into(),
        ]],
        environment: VerifyTaskEnvironment {
            profile_id: PROFILE.into(),
            egress_hosts: vec![],
            writable_paths: vec![],
        },
        bounds: VerifyBounds {
            per_command_timeout_ms: 30_000,
            output_cap_bytes: 64 * 1024,
        },
    };
    let task_path = dir.join("task.json");
    std::fs::write(&task_path, task.to_canonical_bytes().unwrap()).unwrap();
    let params = VerifyRun {
        task_path,
        workspace,
        out_dir: out_dir.clone(),
        enforcement: "hygiene".into(),
        toolchain: None,
        caches: vec![],
        egress_proxy: None,
        sandbox: None,
    };
    assert_eq!(verify_run::run(&params), 0);
    let bytes = std::fs::read(out_dir.join("verification.json")).unwrap();
    let result = VerifyResultV1::parse(&bytes, 64).expect("the evidence validates");
    assert_eq!(result.status, "complete");
    assert_eq!(result.results.len(), 1);
    let entry = &result.results[0];
    assert_eq!(entry.outcome, "unavailable");
    assert_eq!(entry.detail, "relay: listen-failed");
    assert_eq!(entry.exit_code, Some(2));
    drop(blocker);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #854: the endpoint verifier obeys the typed exit-code contract
/// opt-in, strips the reserved marker before executing, and records
/// exit 2/3 as distinct non-verdict outcomes while legacy argv keeps
/// every nonzero exit as `fail`.
#[test]
fn a_typed_exit_contract_marker_is_stripped_and_exit_2_3_record_distinct_outcomes() {
    use workloop_core::domain::VERIFICATION_TYPED_EXIT_CONTRACT_TOKEN;
    use workloop_core::executor::{
        HandoffRepository, VERIFY_TASK_V1_FORMAT, VerifyBounds, VerifyResultV1,
        VerifyTaskEnvironment, VerifyTaskV1,
    };
    use workloop_executor::verify_run::{self, VerifyRun};

    let dir = test_dir("typed-exit-contract");
    let workspace = dir.join("workspace");
    let out_dir = dir.join("out");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::create_dir_all(&out_dir).unwrap();
    let typed = |code: &str| {
        vec![
            VERIFICATION_TYPED_EXIT_CONTRACT_TOKEN.to_string(),
            "sh".to_string(),
            "-c".to_string(),
            format!("exit {code}"),
        ]
    };
    let declared = vec![
        typed("0"),
        typed("1"),
        typed("2"),
        typed("3"),
        typed("4"),
        vec!["sh".to_string(), "-c".to_string(), "exit 2".to_string()],
    ];
    let task = VerifyTaskV1 {
        format_version: VERIFY_TASK_V1_FORMAT.into(),
        verification_id: "verify/inv-t/patch".into(),
        artifact_id: "inv-t/patch".into(),
        repository: HandoffRepository {
            host: "local".into(),
            repository: "inv-t/patch".into(),
        },
        base_commit: "a".repeat(40),
        produced_commit: "b".repeat(40),
        argv: declared.clone(),
        environment: VerifyTaskEnvironment {
            profile_id: PROFILE.into(),
            egress_hosts: vec![],
            writable_paths: vec![],
        },
        bounds: VerifyBounds {
            per_command_timeout_ms: 30_000,
            output_cap_bytes: 64 * 1024,
        },
    };
    let task_path = dir.join("task.json");
    std::fs::write(&task_path, task.to_canonical_bytes().unwrap()).unwrap();
    let params = VerifyRun {
        task_path,
        workspace,
        out_dir: out_dir.clone(),
        enforcement: "hygiene".into(),
        toolchain: None,
        caches: vec![],
        egress_proxy: None,
        sandbox: None,
    };
    assert_eq!(verify_run::run(&params), 0);
    let bytes = std::fs::read(out_dir.join("verification.json")).unwrap();
    let result = VerifyResultV1::parse(&bytes, 64).expect("the evidence validates");
    assert_eq!(result.status, "complete");
    assert_eq!(
        result
            .results
            .iter()
            .map(|r| r.outcome.as_str())
            .collect::<Vec<_>>(),
        [
            "pass",
            "fail",
            "insufficient",
            "infrastructure_error",
            "inconclusive",
            "fail",
        ]
    );
    assert_eq!(
        result
            .results
            .iter()
            .map(|r| r.argv.clone())
            .collect::<Vec<_>>(),
        declared,
        "evidence carries the declared argv verbatim, marker included"
    );
    assert_eq!(result.results[2].exit_code, Some(2));
    assert_eq!(result.results[3].exit_code, Some(3));
    let _ = std::fs::remove_dir_all(&dir);
}

/// #672 wire compat: a verify task serialized before the member
/// existed — no `writable_paths` in `environment` — parses to the
/// empty declaration and reproduces its original behavior verbatim;
/// a malformed declaration refuses the closed member set on the same
/// grammar admission applied.
#[test]
fn a_verify_task_carries_writable_paths_or_their_absence() {
    use workloop_core::executor::VerifyTaskV1;

    let body = verify_task_body(
        VERIFY_ARTIFACT,
        &"a".repeat(40),
        &"b".repeat(40),
        vec![vec!["true".into()]],
        vec![],
    );
    // The canonical body a pre-#672 endpoint staged has no member:
    // strip it explicitly and confirm the legacy spelling parses.
    let mut value: serde_json::Value = serde_json::from_slice(&body).unwrap();
    value["environment"]
        .as_object_mut()
        .unwrap()
        .remove("writable_paths");
    let legacy = serde_json::to_vec(&value).unwrap();
    let task = VerifyTaskV1::parse(&legacy).expect("the legacy body parses");
    assert!(task.environment.writable_paths.is_empty());
    // The emitted body carries no member — a post-#672 task with an
    // empty declaration serializes byte-identical to the legacy one.
    assert_eq!(task.to_canonical_bytes().unwrap(), legacy);
    // A declared set round-trips — and a grammar violation refuses.
    let mut declared = value.clone();
    declared["environment"]["writable_paths"] = serde_json::json!(["dist"]);
    let task = VerifyTaskV1::parse(&serde_json::to_vec(&declared).unwrap()).unwrap();
    assert_eq!(task.environment.writable_paths, ["dist"]);
    for bad in ["../etc", "/abs", "a//b", ".git", "src/../x"] {
        let mut v = value.clone();
        v["environment"]["writable_paths"] = serde_json::json!([bad]);
        assert!(
            VerifyTaskV1::parse(&serde_json::to_vec(&v).unwrap()).is_err(),
            "{bad:?} refuses"
        );
    }
}

/// #672: the verifier's own honesty backstop — a task declaring
/// writable output areas under `hygiene` enforcement records refused
/// evidence, never a command verdict; the verifier never silently
/// downgrades the declaration.
#[test]
fn writable_paths_under_hygiene_record_refused_evidence() {
    use workloop_core::executor::{
        HandoffRepository, VERIFY_TASK_V1_FORMAT, VerifyBounds, VerifyResultV1,
        VerifyTaskEnvironment, VerifyTaskV1,
    };
    use workloop_executor::verify_run::{self, VerifyRun};

    let dir = test_dir("wp-hygiene-refused");
    let workspace = dir.join("workspace");
    let out_dir = dir.join("out");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::create_dir_all(&out_dir).unwrap();

    let task = VerifyTaskV1 {
        format_version: VERIFY_TASK_V1_FORMAT.into(),
        verification_id: "verify/inv-t/patch".into(),
        artifact_id: "inv-t/patch".into(),
        repository: HandoffRepository {
            host: "local".into(),
            repository: "inv-t/patch".into(),
        },
        base_commit: "a".repeat(40),
        produced_commit: "b".repeat(40),
        // `/bin/true` would pass trivially — proof the refusal is the
        // environment, not the command.
        argv: vec![vec!["/bin/true".into()]],
        environment: VerifyTaskEnvironment {
            profile_id: PROFILE.into(),
            egress_hosts: vec![],
            writable_paths: vec!["dist".into()],
        },
        bounds: VerifyBounds {
            per_command_timeout_ms: 30_000,
            output_cap_bytes: 64 * 1024,
        },
    };
    let task_path = dir.join("task.json");
    std::fs::write(&task_path, task.to_canonical_bytes().unwrap()).unwrap();
    let params = VerifyRun {
        task_path,
        workspace,
        out_dir: out_dir.clone(),
        enforcement: "hygiene".into(),
        toolchain: None,
        caches: vec![],
        egress_proxy: None,
        sandbox: None,
    };
    assert_eq!(verify_run::run(&params), 0);
    let bytes = std::fs::read(out_dir.join("verification.json")).unwrap();
    let result = VerifyResultV1::parse(&bytes, 64).expect("the evidence validates");
    assert_eq!(result.status, "refused");
    assert!(
        result
            .refusal_reason
            .as_deref()
            .unwrap_or_default()
            .contains("writable_paths_uncontained"),
        "typed refusal names the unmet guarantee: {:?}",
        result.refusal_reason
    );
    assert!(result.results.is_empty(), "no command ran");
    assert_eq!(
        result.environment.writable_paths,
        ["dist"],
        "the declared set echoes into the environment report"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// #672: a sandbox spec whose per-command prefixes do not cover the
/// whole command set refuses before any command — running command j
/// under slot i's binds would share the wrong scratch.
#[test]
fn an_incomplete_per_command_prefix_set_refuses() {
    use workloop_core::executor::{
        HandoffRepository, VERIFY_TASK_V1_FORMAT, VerifyBounds, VerifyTaskEnvironment, VerifyTaskV1,
    };
    use workloop_executor::verify_run::{SANDBOX_SPEC_FORMAT, SandboxSpec};

    let dir = test_dir("prefix-coverage");
    let workspace = dir.join("workspace");
    let out_dir = dir.join("out");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::create_dir_all(&out_dir).unwrap();

    let task = VerifyTaskV1 {
        format_version: VERIFY_TASK_V1_FORMAT.into(),
        verification_id: "verify/inv-t/patch".into(),
        artifact_id: "inv-t/patch".into(),
        repository: HandoffRepository {
            host: "local".into(),
            repository: "inv-t/patch".into(),
        },
        base_commit: "a".repeat(40),
        produced_commit: "b".repeat(40),
        argv: vec![vec!["true".into()], vec!["true".into()]],
        environment: VerifyTaskEnvironment {
            profile_id: PROFILE.into(),
            egress_hosts: vec![],
            writable_paths: vec!["dist".into()],
        },
        bounds: VerifyBounds {
            per_command_timeout_ms: 30_000,
            output_cap_bytes: 64 * 1024,
        },
    };
    let task_path = dir.join("task.json");
    std::fs::write(&task_path, task.to_canonical_bytes().unwrap()).unwrap();
    // One prefix for two commands — the spec cannot honor per-command
    // isolation, so the run refuses before launch rather than fall
    // back to the shared prefix.
    let spec = SandboxSpec {
        format: SANDBOX_SPEC_FORMAT.into(),
        argv_prefix: vec!["/usr/bin/bwrap".into()],
        argv_prefixes: vec![vec!["/usr/bin/bwrap".into()]],
        relay_exe: None,
        dependency_mounts: vec![],
    };
    let spec_path = dir.join("sandbox.json");
    spec.write(&spec_path).unwrap();
    let params = workloop_executor::verify_run::VerifyRun {
        task_path,
        workspace,
        out_dir,
        enforcement: "contained".into(),
        toolchain: None,
        caches: vec![],
        egress_proxy: None,
        sandbox: Some(spec_path),
    };
    assert_eq!(workloop_executor::verify_run::run(&params), 2);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #672: a contained spec whose environment declares writable paths —
/// or carries resolved dependency mounts — but no per-command plan
/// refuses before any command: falling back to the shared read-only
/// prefix would run the command set under an environment that cannot
/// honor the declaration the evidence echoes.
#[test]
fn a_declared_environment_without_a_per_command_plan_refuses() {
    use workloop_core::executor::{
        HandoffRepository, VERIFY_TASK_V1_FORMAT, VerifyBounds, VerifyTaskEnvironment, VerifyTaskV1,
    };
    use workloop_executor::verify_run::{SANDBOX_SPEC_FORMAT, SandboxSpec};

    for (writable, dep_mounts, label) in [
        (vec!["dist".to_string()], vec![], "declared writable paths"),
        (
            vec![],
            vec![workloop_core::executor::VerifyDependencyMountReport {
                tree_path: "node_modules".into(),
                key_file: "package-lock.json".into(),
                key_sha256: "a".repeat(64),
                content_digest: "b".repeat(64),
            }],
            "resolved dependency mounts",
        ),
    ] {
        let dir = test_dir(&format!("declared-env-{label}"));
        let workspace = dir.join("workspace");
        let out_dir = dir.join("out");
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::create_dir_all(&out_dir).unwrap();
        let task = VerifyTaskV1 {
            format_version: VERIFY_TASK_V1_FORMAT.into(),
            verification_id: "verify/inv-t/patch".into(),
            artifact_id: "inv-t/patch".into(),
            repository: HandoffRepository {
                host: "local".into(),
                repository: "inv-t/patch".into(),
            },
            base_commit: "a".repeat(40),
            produced_commit: "b".repeat(40),
            argv: vec![vec!["true".into()]],
            environment: VerifyTaskEnvironment {
                profile_id: PROFILE.into(),
                egress_hosts: vec![],
                writable_paths: writable,
            },
            bounds: VerifyBounds {
                per_command_timeout_ms: 30_000,
                output_cap_bytes: 64 * 1024,
            },
        };
        let task_path = dir.join("task.json");
        std::fs::write(&task_path, task.to_canonical_bytes().unwrap()).unwrap();
        // The legacy shape: shared prefix only, no per-command plan —
        // exactly what a pre-#672 launch would have minted.
        let spec = SandboxSpec {
            format: SANDBOX_SPEC_FORMAT.into(),
            argv_prefix: vec!["/usr/bin/bwrap".into()],
            argv_prefixes: vec![],
            relay_exe: None,
            dependency_mounts: dep_mounts,
        };
        let spec_path = dir.join("sandbox.json");
        spec.write(&spec_path).unwrap();
        let params = workloop_executor::verify_run::VerifyRun {
            task_path,
            workspace,
            out_dir,
            enforcement: "contained".into(),
            toolchain: None,
            caches: vec![],
            egress_proxy: None,
            sandbox: Some(spec_path),
        };
        assert_eq!(
            workloop_executor::verify_run::run(&params),
            2,
            "{label} without a per-command plan must refuse"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// #672: a non-contained run with a declared writable set refuses —
/// the environment cannot apply the declaration, so the evidence
/// must not echo it as applied.
#[test]
fn a_writable_declaration_under_a_planless_run_refuses() {
    use workloop_core::executor::{
        HandoffRepository, VERIFY_TASK_V1_FORMAT, VerifyBounds, VerifyTaskEnvironment, VerifyTaskV1,
    };

    let dir = test_dir("declared-env-hygiene");
    let workspace = dir.join("workspace");
    let out_dir = dir.join("out");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::create_dir_all(&out_dir).unwrap();
    let task = VerifyTaskV1 {
        format_version: VERIFY_TASK_V1_FORMAT.into(),
        verification_id: "verify/inv-t/patch".into(),
        artifact_id: "inv-t/patch".into(),
        repository: HandoffRepository {
            host: "local".into(),
            repository: "inv-t/patch".into(),
        },
        base_commit: "a".repeat(40),
        produced_commit: "b".repeat(40),
        argv: vec![vec!["true".into()]],
        environment: VerifyTaskEnvironment {
            profile_id: PROFILE.into(),
            egress_hosts: vec![],
            writable_paths: vec!["dist".into()],
        },
        bounds: VerifyBounds {
            per_command_timeout_ms: 30_000,
            output_cap_bytes: 64 * 1024,
        },
    };
    let task_path = dir.join("task.json");
    std::fs::write(&task_path, task.to_canonical_bytes().unwrap()).unwrap();
    let params = workloop_executor::verify_run::VerifyRun {
        task_path,
        workspace: workspace.clone(),
        out_dir,
        enforcement: "contained".into(),
        toolchain: None,
        caches: vec![],
        egress_proxy: None,
        sandbox: None,
    };
    assert_eq!(workloop_executor::verify_run::run(&params), 2);

    // The refusal does not hinge on the declaration: a contained run
    // with no spec at all would run commands unwrapped while the
    // report echoes `contained` — refused even when the task declares
    // no writable paths.
    let mut task = task;
    task.environment.writable_paths.clear();
    let task_path = dir.join("task-nodecl.json");
    std::fs::write(&task_path, task.to_canonical_bytes().unwrap()).unwrap();
    let params = workloop_executor::verify_run::VerifyRun {
        task_path,
        workspace,
        out_dir: dir.join("out2"),
        enforcement: "contained".into(),
        toolchain: None,
        caches: vec![],
        egress_proxy: None,
        sandbox: None,
    };
    assert_eq!(workloop_executor::verify_run::run(&params), 2);
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------
// #672 Stage B2: the real contained verify launch — a real
// `ExecutorService::boot`, the real `taisan-verifier` binary, and the
// host's real `bwrap`. Linux-only; skips where the primitive is
// absent. This is the executable counterpart of the scripted-launch
// contract above: launch_verify resolves the declared writable paths
// and provisioned dependency mounts against the produced tree and the
// staged workspace items, then runs the verifier for real.
// ---------------------------------------------------------------------

#[cfg(target_os = "linux")]
fn real_verifier_path() -> Option<PathBuf> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/debug/taisan-verifier");
    path.is_file().then_some(path)
}

/// A produced commit whose tree carries the files `files` lists —
/// the dep key file and tracked source the mount resolution reads —
/// exported as the staged `source.bundle` item.
#[cfg(target_os = "linux")]
fn verify_bundle_with_files(dir: &Path, files: &[(&str, &[u8])]) -> (String, Vec<u8>) {
    let src = dir.join("source");
    std::fs::create_dir_all(&src).unwrap();
    git(&src, &["init", "-b", "main"]);
    git(&src, &["config", "user.email", "fixture@example"]);
    git(&src, &["config", "user.name", "fixture"]);
    for (path, bytes) in files {
        let full = src.join(path);
        std::fs::create_dir_all(full.parent().unwrap()).unwrap();
        std::fs::write(&full, bytes).unwrap();
    }
    git(&src, &["add", "."]);
    git(&src, &["commit", "-qm", "produced"]);
    let produced = git(&src, &["rev-parse", "HEAD"]);
    git(
        &src,
        &["update-ref", "refs/taisan/export/produced", &produced],
    );
    let bundle_path = dir.join("produced.bundle");
    git(
        &src,
        &[
            "bundle",
            "create",
            bundle_path.to_str().unwrap(),
            "refs/taisan/export/produced",
        ],
    );
    (produced, std::fs::read(&bundle_path).unwrap())
}

/// A contained verify prepare payload with extra staged workspace
/// items — the overlay `build_verify_workspace` lays on top of the
/// produced checkout and `check_against_staged` answers for.
#[cfg(target_os = "linux")]
fn verify_prepare_payload_with_workspace(
    task: &[u8],
    bundle: &[u8],
    config: &serde_json::Value,
    workspace_items: &[(&str, &[u8])],
) -> serde_json::Value {
    let mut payload = verify_prepare_payload(task, bundle, config);
    let items = payload["items"].as_array_mut().unwrap();
    for (i, (path, bytes)) in workspace_items.iter().enumerate() {
        items.push(json!({
            "item_id": format!("ws-{i}"),
            "dest": "workspace",
            "path": path,
            "digest": item_content_digest(bytes),
            "bytes": bytes.len(),
            "data_b64": workloop_executor::auth::base64_nopad_encode(bytes),
        }));
    }
    payload
}

#[cfg(target_os = "linux")]
fn contained_verify_endpoint(dir: &Path, source_root: &Path) -> EndpointConfig {
    let mut config = endpoint_config(dir);
    config.isolation_profile_id = workloop_core::worker::DEFAULT_ISOLATION_PROFILE_ID.into();
    config.verification = Some(workloop_executor::config::VerificationConfig {
        verifier_argv: vec![
            real_verifier_path()
                .expect("verifier built")
                .to_string_lossy()
                .into_owned(),
        ],
        egress_allowlist: vec![],
        toolchain: None,
        caches: vec![],
        dependency_mounts: vec![workloop_executor::config::DependencyMountConfig {
            tree_path: "deps".into(),
            key_file: "dep.key".into(),
            source_root: source_root.to_path_buf(),
        }],
    });
    config
}

/// The full remote-side verify lifecycle over the REAL primitives:
/// prepare stages the task, bundle, and a workspace overlay; start
/// resolves `writable_paths`/`dependency_mounts` against the real
/// produced tree and the staged items, spawns the real verifier which
/// wraps the declared command in real bwrap; collect serves the
/// `verification.json` the verifier itself wrote.
#[cfg(target_os = "linux")]
#[test]
fn a_real_contained_verify_launch_applies_declared_mounts_and_staged_rules() {
    if !Path::new("/usr/bin/bwrap").is_file() || real_verifier_path().is_none() {
        eprintln!("no real bwrap/verifier on this host — real-containment verify skipped");
        return;
    }
    let dir = test_dir("verify-real-containment");
    write_credentials(&dir);
    // The produced tree: a dep key file, a tracked source file, and a
    // tracked directory — what the mount resolution reads as
    // authority.
    let dep_key: &[u8] = b"dep-lock-v1\n";
    let (produced, bundle) = verify_bundle_with_files(
        &dir,
        &[
            ("dep.key", dep_key),
            ("src/tracked.txt", b"tracked\n"),
            ("overlay/tracked.txt", b"tracked\n"),
        ],
    );
    // The installation-provisioned subtree keyed by dep.key content.
    let prov = dir.join("prov");
    let key_sha = sha256_hex("verify-dep-key", dep_key);
    std::fs::create_dir_all(prov.join(&key_sha).join("deps")).unwrap();
    std::fs::write(
        prov.join(&key_sha).join("deps/marker.txt"),
        b"dep-present\n",
    )
    .unwrap();

    let service =
        ExecutorService::boot(contained_verify_endpoint(&dir, &prov)).expect("service boots");
    let state = EndpointState::open(dir.join("state")).expect("state");

    // The declared command: reads the dep-mounted marker, writes into
    // the declared writable area, proves the tracked tree is
    // read-only, and reads the staged overlay — all inside the real
    // bwrap sandbox.
    let argv_set = vec![vec![
        "sh".into(),
        "-c".into(),
        "test -f deps/marker.txt \
         && echo produced-output > dist/out.txt \
         && echo extra > overlay/extra/new.txt \
         && ! touch src/evil.txt \
         && ! touch deps/evil.txt \
         && ! touch overlay/keep.txt \
         && cat overlay/keep.txt >/dev/null \
         && echo verify-ok"
            .into(),
    ]];
    let task_bytes = verify_task_body_with_profile(
        VERIFY_ARTIFACT,
        "",
        &produced,
        argv_set,
        vec![],
        workloop_core::worker::DEFAULT_ISOLATION_PROFILE_ID,
    );
    let mut config = verify_launch_config(now_seconds() + 3600);
    config["profile_id"] = json!(workloop_core::worker::DEFAULT_ISOLATION_PROFILE_ID);
    config["required_capabilities"] = json!(["artifact_verification", "verify_writable_paths"]);
    // The task declares writable `dist` plus `overlay/extra` — an
    // unused leaf beneath a coordinator-staged overlay directory.
    let mut task: workloop_core::executor::VerifyTaskV1 =
        workloop_core::executor::VerifyTaskV1::parse(&task_bytes).expect("task parses");
    task.environment.writable_paths = vec!["dist".into(), "overlay/extra".into()];
    let task_bytes = task.to_canonical_bytes().expect("task canonicalizes");

    let staged: &[(&str, &[u8])] = &[("overlay/keep.txt", b"staged-keep\n")];
    let request_dir = state.request_path(VERIFY_ID);
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-prepare",
        OperationKind::Prepare,
        verify_prepare_payload_with_workspace(&task_bytes, &bundle, &config, staged),
    )
    .expect("prepare");
    assert_eq!(
        receipt.result["status"], "prepared",
        "prepare refused: {}",
        receipt.result
    );

    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-start",
        OperationKind::Start,
        json!({
            "prepared_id": receipt.result["prepared_id"],
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("start");
    assert_eq!(
        receipt.result["status"], "started",
        "the real contained verify launch refused: {}",
        receipt.result
    );

    // The real verifier exits on its own — observe until the endpoint
    // records the stop. Every poll needs a fresh operation id: the
    // replay fence answers a re-issued identical command with its
    // recorded receipt instead of re-inspecting, so one fixed id can
    // only ever report the first poll's outcome. Whichever observe
    // first reports `stopped` is the stop's proving operation —
    // collect names ITS recorded receipt, not a later operation's.
    let mut proof = None;
    for i in 0..600 {
        let receipt = issue_verify(
            &service,
            &task_bytes,
            &format!("op-observe-{i}"),
            OperationKind::Observe,
            json!({}),
        )
        .expect("observe");
        if receipt.result["status"] == "stopped" {
            proof = Some(receipt.receipt_digest.clone());
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    let proof = proof.expect("the verifier never recorded a stop");
    // A fresh observe still answers the proven stop.
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-observe2",
        OperationKind::Observe,
        json!({}),
    )
    .expect("observe");
    assert_eq!(
        receipt.result["status"], "stopped",
        "verifier did not stop: {}",
        receipt.result
    );

    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-collect",
        OperationKind::Collect,
        json!({"stop_proof_receipt": proof}),
    )
    .expect("collect");
    assert_eq!(
        receipt.result["status"], "collected",
        "evidence rejected: {}",
        receipt.result
    );
    let items = receipt.result["items"].as_array().unwrap();
    let evidence_item = items
        .iter()
        .find(|i| i["item_id"] == "verification.json")
        .expect("verification.json collected");
    let body =
        workloop_executor::auth::base64_nopad_decode(evidence_item["data_b64"].as_str().unwrap())
            .unwrap();
    let evidence = workloop_core::executor::VerifyResultV1::parse(&body, 64).unwrap();
    assert_eq!(evidence.status, "complete");
    assert_eq!(evidence.produced_commit, produced);
    assert_eq!(evidence.results.len(), 1);
    assert_eq!(
        evidence.results[0].outcome, "pass",
        "the declared command did not pass under real bwrap: {:?}",
        evidence.results[0].output_tail
    );
    assert_eq!(
        evidence.environment.writable_paths,
        vec!["dist".to_string(), "overlay/extra".to_string()]
    );
    assert_eq!(evidence.environment.dependency_mounts.len(), 1);
    assert_eq!(evidence.environment.dependency_mounts[0].tree_path, "deps");
    assert_eq!(
        evidence.environment.dependency_mounts[0].key_sha256,
        key_sha
    );
    let _ = request_dir;
}

/// The staged-overlay gate over the same real launch path: a writable
/// declaration covering a coordinator-staged FILE refuses before any
/// spawn — `build_verify_workspace` staged it, `check_against_staged`
/// names the writable class.
#[cfg(target_os = "linux")]
#[test]
fn a_real_contained_verify_launch_refuses_a_writable_path_covering_a_staged_file() {
    if !Path::new("/usr/bin/bwrap").is_file() || real_verifier_path().is_none() {
        eprintln!("no real bwrap/verifier on this host — real-containment verify skipped");
        return;
    }
    let dir = test_dir("verify-real-staged-refuse");
    write_credentials(&dir);
    let dep_key: &[u8] = b"dep-lock-v1\n";
    let (produced, bundle) = verify_bundle_with_files(
        &dir,
        &[("dep.key", dep_key), ("src/tracked.txt", b"tracked\n")],
    );
    let prov = dir.join("prov");
    let key_sha = sha256_hex("verify-dep-key", dep_key);
    std::fs::create_dir_all(prov.join(&key_sha).join("deps")).unwrap();

    let service =
        ExecutorService::boot(contained_verify_endpoint(&dir, &prov)).expect("service boots");

    let argv_set = vec![vec!["sh".into(), "-c".into(), "echo never-runs".into()]];
    let task_bytes = verify_task_body_with_profile(
        VERIFY_ARTIFACT,
        "",
        &produced,
        argv_set,
        vec![],
        workloop_core::worker::DEFAULT_ISOLATION_PROFILE_ID,
    );
    let mut task: workloop_core::executor::VerifyTaskV1 =
        workloop_core::executor::VerifyTaskV1::parse(&task_bytes).expect("task parses");
    // `overlay/keep.txt` will land as a coordinator-staged file —
    // declaring it writable would shadow the staged input.
    task.environment.writable_paths = vec!["overlay/keep.txt".into()];
    let task_bytes = task.to_canonical_bytes().expect("task canonicalizes");

    let mut config = verify_launch_config(now_seconds() + 3600);
    config["profile_id"] = json!(workloop_core::worker::DEFAULT_ISOLATION_PROFILE_ID);
    config["required_capabilities"] = json!(["artifact_verification", "verify_writable_paths"]);
    let staged: &[(&str, &[u8])] = &[("overlay/keep.txt", b"staged-keep\n")];
    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-prepare",
        OperationKind::Prepare,
        verify_prepare_payload_with_workspace(&task_bytes, &bundle, &config, staged),
    )
    .expect("prepare");
    assert_eq!(receipt.result["status"], "prepared");

    let receipt = issue_verify(
        &service,
        &task_bytes,
        "op-start",
        OperationKind::Start,
        json!({
            "prepared_id": receipt.result["prepared_id"],
            "launch_config_digest": launch_config_digest_of(&config),
        }),
    )
    .expect("start");
    assert_eq!(
        receipt.result["status"], "known_not_started",
        "a writable path covering a staged file must refuse: {}",
        receipt.result
    );
    assert_eq!(receipt.result["reason"], "input_invalid");
    let diagnostic = receipt.result["diagnostic"].as_str().unwrap_or("");
    assert!(
        diagnostic.contains("writable"),
        "expected the writable-path staged-cover refusal, got: {}",
        receipt.result
    );
}
