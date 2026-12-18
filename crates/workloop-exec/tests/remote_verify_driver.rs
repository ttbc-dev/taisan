//! Remote artifact-verification drive contract (#383,
//! `docs/remote-executor.md` §5): a remote-pinned handoff's declared
//! verification argv is driven over the executor transport as a
//! supervisor-authorized `verify/<artifact_id>` request —
//! bind → prepare → start → observe → collect → record →
//! acknowledge — against a scripted `RemoteSessionFactory`.
//!
//! Fixtures prove contracts only: the endpoint is a scripted
//! `RemoteTransport` answering canned receipts — no live deploy, no
//! credentials, no spawned verifier. The coordinator side runs the
//! real `remote_verify::drive` against durable rows and a real git
//! object closure.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use workloop_core::command::{CommandBody, CommandDecision, CommandEffect, CommandRequest};
use workloop_core::domain::*;
use workloop_core::executor::{
    CollectionEntry, EXECUTOR_PROTOCOL_V1, ExecutorBinding, ExecutorBindingFields, ExecutorChunkV1,
    ExecutorCommandV1, ExecutorIdentity, ExecutorLimits, ExecutorOperation, ExecutorReceiptV1,
    ExecutorTransferV1, HandoffRepository, MAX_VERIFY_ATTEMPTS, OperationKind, TransferItemV1,
    VERIFY_RESULT_V1_FORMAT, VerificationRunRecord, VerifyCommandEvidence, VerifyEnvironmentReport,
    VerifyResultV1, VerifyTaskV1, collection_digest, input_transfer_id, item_content_digest,
    output_transfer_id, request_collection_id, verify_argv_digest, verify_command_set_digest,
    verify_environment_digest, verify_result_set_digest,
};
use workloop_core::identity::*;
use workloop_core::placement::{BoundEndpoint, PlacementTarget};
use workloop_core::store::{Effect, Store};
use workloop_core::work::{HostTemplate, WorkloopConfig, admit_queued, handle_command};
use workloop_core::worker::FIXTURE_ISOLATION_PROFILE_ID;
use workloop_core::worker_v2::{
    GoalRef, RequestBase, RequestBudget, RequiredCapabilities, SpecRef, TaskBody,
    WORKER_REQUEST_V2_FORMAT, WireRepository, WorkerRequestBody, WorkerRequestV2, WorkspaceGrant,
};
use workloop_exec::handoff::{
    self, HandoffLayout, HandoffSeed, VerifySpec, VerifySubject, artifact_ref,
};
use workloop_exec::remote_dispatch::{RemoteDispatch, RemoteDispatchError};
use workloop_exec::remote_driver::{ProtocolDriver, RemoteSessionFactory};
use workloop_exec::remote_reconcile::{CredentialDeliveryOutcome, RemoteTransport, TransportError};
use workloop_exec::remote_verify::{self, RemoteVerifyDrive};
use workloop_store::sqlite::SqliteStore;

const NOW: i64 = 1_700_000_000;
const INCARNATION: &str = "boot-1";
const EXECUTOR: &str = "executor-a";

// ---------------------------------------------------------------------
// Rig: durable rows plus a real git object closure
// ---------------------------------------------------------------------

fn tmp_root(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "workloop-remote-verify-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.canonicalize().unwrap()
}

fn git(dir: &Path, args: &[&str]) -> String {
    let out = std::process::Command::new("git")
        .arg("-C")
        .arg(dir)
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

fn repo() -> RepositoryRef {
    RepositoryRef {
        host: HostInstanceId::trusted("fixture"),
        repository: RepositoryId::trusted("repo"),
    }
}

fn config() -> WorkloopConfig {
    WorkloopConfig {
        placement: Ok(workloop_core::placement::PlacementPolicy::default()),
        host: HostTemplate {
            adapter: AdapterId::trusted("fixture"),
            repository: repo(),
            contract_version: 1,
            actors: vec![RoleBinding {
                role: ActorRole::Publication,
                actor: HostActorRef {
                    host: HostInstanceId::trusted("fixture"),
                    actor: HostActorId::trusted("pub"),
                },
                credential_ref: CredentialRef::trusted("cred"),
            }],
        },
        declared_capabilities: BTreeSet::from([
            HostCapability::RepositoryRead,
            HostCapability::PushRef,
            HostCapability::ChangeRequestCreate,
            HostCapability::ChangeRequestRead,
            HostCapability::ChecksRead,
            HostCapability::ReviewFindingsRead,
        ]),
        lanes: LanePolicy::default(),
        required_checks: vec![],
        invariant_set: None,
        invariant_sets: vec![],
        invariant_set_error: None,
        allowed_effects: AllowedEffects {
            workspace_write: true,
            host_write: false,
            network: false,
        },
        budget: ExecutionBudget::default(),
        policy: WorkPolicy::default(),
        reviewer: workloop_core::stage::Reviewer::Both,
        review_arm_revisit_seconds: 3600,
        review_arm_debounce_seconds: 300,
    }
}

/// Submit+admit so `works`/`executions` rows exist for FK integrity.
fn admit(
    store: &SqliteStore,
    key: &str,
    verification_argv: Vec<Vec<String>>,
    verification_writable_paths: Vec<String>,
) -> (WorkId, ExecutionId) {
    let req = CommandRequest {
        actor: Actor {
            kind: ActorKind::Human,
            external_id: "op".into(),
        },
        origin: Origin("cli".into()),
        idempotency_key: key.into(),
        body: CommandBody::Submit {
            intent: "produce an artifact".into(),
            sources: vec![],
            constraints: vec![],
            verification_argv,
            verification_writable_paths,
        },
    };
    let d = handle_command(store, &config(), &req, NOW).unwrap();
    let (work_id, eid) = match d {
        CommandDecision::Accepted {
            work_id, effect, ..
        } => {
            let eid = match effect {
                CommandEffect::WorkCreated { execution_id } => execution_id,
                other => panic!("unexpected effect {other:?}"),
            };
            (work_id.unwrap(), eid)
        }
        other => panic!("submit rejected: {other:?}"),
    };
    assert!(
        store
            .transact(|tx| admit_queued(tx, &config(), &eid, NOW))
            .unwrap()
            .is_some(),
        "execution admitted"
    );
    (work_id, eid)
}

/// The done invocation naming its required-artifact kind — the
/// artifact id is `<invocation>/<kind>`, so a kind pins the identity
/// the verify run derives.
fn done_invocation(eid: &ExecutionId, id: &str, kind: &str) -> Invocation {
    Invocation {
        id: InvocationId(id.into()),
        request_id: format!("{}:inv:0", eid.0),
        execution_id: eid.clone(),
        role: InvocationRole::Coding,
        state: InvocationState::Done,
        process_identity: None,
        required_artifacts: vec![RequiredArtifact {
            kind: kind.into(),
            path: "artifact.json".into(),
            expected_digest: None,
        }],
        evidence_refs: vec![],
        descendants: vec![],
    }
}

/// One acknowledged, remote-pinned artifact whose produced commit sits
/// under `refs/taisan/artifacts/<aid>` in the layout's repository —
/// the durable shape `remote_verify::drive` binds.
struct Fixture {
    root: PathBuf,
    store: SqliteStore,
    layout: HandoffLayout,
    handoff: ArtifactHandoff,
    seed: HandoffSeed,
    base: String,
    produced: String,
}

fn fixture(tag: &str, argv_set: Vec<Vec<String>>, egress: Vec<String>) -> Fixture {
    fixture_filled(tag, argv_set, egress, 0)
}

/// Unshadowable name for tests that rebind a local named `fixture`.
fn mk_fixture(tag: &str, argv_set: Vec<Vec<String>>, egress: Vec<String>) -> Fixture {
    fixture(tag, argv_set, egress)
}

/// The same fixture with `fill_bytes` of incompressible staged
/// content in the produced tree — the bundle the verify run exports
/// grows past `MAX_COMMAND_BYTES`, which is what engages the chunked
/// prepare legs (#658). xorshift bytes defeat pack compression.
fn fixture_filled(
    tag: &str,
    argv_set: Vec<Vec<String>>,
    egress: Vec<String>,
    fill_bytes: usize,
) -> Fixture {
    fixture_shaped(
        tag,
        argv_set,
        egress,
        fill_bytes,
        &format!("inv-{tag}"),
        "patch",
    )
}

/// The same fixture naming its producing invocation and required-
/// artifact kind explicitly — regression tests pin the production
/// identity (`verify/inv-454/artifact.json`, #738).
#[allow(clippy::too_many_arguments)]
fn fixture_shaped(
    tag: &str,
    argv_set: Vec<Vec<String>>,
    egress: Vec<String>,
    fill_bytes: usize,
    invocation_id: &str,
    artifact_kind: &str,
) -> Fixture {
    let root = tmp_root(tag);
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = admit(&store, &format!("k-{tag}"), argv_set.clone(), vec![]);
    let ws_root = root.join("ws");
    let ws_dir = ws_root.join(format!("ws-{}", work_id.0));
    std::fs::create_dir_all(&ws_dir).unwrap();
    git(&ws_dir, &["init", "-b", "main"]);
    git(&ws_dir, &["config", "user.email", "fixture@example"]);
    git(&ws_dir, &["config", "user.name", "fixture"]);
    std::fs::write(ws_dir.join("seed.txt"), "base").unwrap();
    git(&ws_dir, &["add", "."]);
    git(&ws_dir, &["commit", "-qm", "base"]);
    let base = git(&ws_dir, &["rev-parse", "HEAD"]);
    let branch = format!("work/{}", work_id.0);
    git(&ws_dir, &["checkout", "-qb", &branch]);
    std::fs::write(ws_dir.join("artifact.json"), "{\"ok\":true}").unwrap();
    if fill_bytes > 0 {
        let mut state = 0x9E3779B97F4A7C15u64;
        let big: Vec<u8> = (0..fill_bytes)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state >> 32) as u8
            })
            .collect();
        std::fs::write(ws_dir.join("fill.bin"), &big).unwrap();
    }
    git(&ws_dir, &["add", "."]);
    git(&ws_dir, &["commit", "-qm", "produced"]);
    let produced = git(&ws_dir, &["rev-parse", "HEAD"]);

    let repository = root.join("artifacts.git");
    git(&root, &["init", "--bare", "artifacts.git"]);

    let invocation = done_invocation(&eid, invocation_id, artifact_kind);
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertInvocation {
                invocation: invocation.clone(),
            })
        })
        .unwrap();
    let aid = format!("{}/{artifact_kind}", invocation.id.0);
    // The durable artifact ref the bundle builder resolves — the
    // produced commit is pushed under it before any drive runs.
    git(
        &ws_dir,
        &[
            "push",
            repository.to_str().unwrap(),
            &format!("{produced}:{}", artifact_ref(&aid)),
        ],
    );

    let handoff = ArtifactHandoff {
        artifact_id: aid.clone(),
        invocation_id: invocation.id.clone(),
        request_id: invocation.request_id.clone(),
        work_id: work_id.clone(),
        execution_id: eid.clone(),
        base: base.clone(),
        produced: Some(produced.clone()),
        manifest_digest: Some("ab".repeat(32)),
        state: HandoffState::Acknowledged,
        invalid_reason: None,
        attempt: 0,
        verification_placement: Some(VerificationPlacement {
            target: PlacementTarget::Remote,
            executor: EXECUTOR.into(),
        }),
        recorded_seq: 0,
    };
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            let mut row = handoff.clone();
            row.recorded_seq = seq;
            tx.apply(&Effect::UpsertHandoff {
                handoff: row,
                expected_seq: 0,
            })
        })
        .unwrap();

    let layout = HandoffLayout {
        repository: repository.clone(),
        workspace_root: ws_root,
        out_root: root.join("out"),
        state_root: None,
        verification: None,
        verification_placement: PlacementTarget::Remote,
        remote_verification_executor: Some(EXECUTOR.into()),
        remote_verify: None,
    };
    let seed = HandoffSeed {
        invocation,
        base: base.clone(),
        branch_start: String::new(),
        branch,
        work_id,
        request_digest: String::new(),
        verification_argv: argv_set,
        verification_writable_paths: vec![],
        verification_egress_hosts: egress,
    };
    Fixture {
        root,
        store,
        layout,
        handoff,
        seed,
        base,
        produced,
    }
}

fn bound_endpoint(endpoint_id: &str) -> BoundEndpoint {
    BoundEndpoint {
        installation_id: "install-a".into(),
        endpoint_id: endpoint_id.into(),
        kind: "ssh".into(),
        host: "executor.internal".into(),
        port: 22,
        expected_identity_digest: "e".repeat(64),
        endpoint_credential_ref: "env:EXECUTOR_CRED".into(),
        coordinator_credential_ref: "env:COORDINATOR_CRED".into(),
        allowed_protocols: vec![EXECUTOR_PROTOCOL_V1.into()],
        limits: limits(),
        max_concurrent_invocations: 1,
    }
}

fn limits() -> ExecutorLimits {
    ExecutorLimits {
        max_input_bytes: 64 * 1024 * 1024,
        max_output_bytes: 64 * 1024 * 1024,
        max_item_count: 4096,
        operation_timeout_ms: 120_000,
    }
}

fn drive_with(fixture: &Fixture, driver: Arc<ProtocolDriver>) -> RemoteVerifyDrive {
    drive_with_endpoint(fixture, driver, EXECUTOR)
}

/// The same drive bound to a caller-named endpoint — a config reload
/// pointing verification at another executor.
fn drive_with_endpoint(
    fixture: &Fixture,
    driver: Arc<ProtocolDriver>,
    endpoint_id: &str,
) -> RemoteVerifyDrive {
    RemoteVerifyDrive {
        port: driver as Arc<dyn RemoteDispatch>,
        endpoint: bound_endpoint(endpoint_id),
        limits: limits(),
        scratch_root: fixture.root.join("io"),
        profile_id: FIXTURE_ISOLATION_PROFILE_ID.into(),
    }
}

/// The same drive on an endpoint whose sealed
/// `max_concurrent_invocations` bound is `limit` — the descriptor the
/// slot probe counts holders against (#696).
fn drive_with_bounded_endpoint(
    fixture: &Fixture,
    driver: Arc<ProtocolDriver>,
    endpoint_id: &str,
    limit: u32,
) -> RemoteVerifyDrive {
    let mut remote = drive_with_endpoint(fixture, driver, endpoint_id);
    remote.endpoint.max_concurrent_invocations = limit;
    remote
}

/// A possibly-live peer on `endpoint_id`: an executor binding whose
/// recorded start was answered `started` under its bound incarnation —
/// the durable shape the slot probe counts one holder for (#696). The
/// holder keeps its own request row plus a `Done` Invocation so no
/// dispatch pass ever re-drives it.
fn seed_slot_holder(fixture: &Fixture, endpoint_id: &str, request_id: &str, incarnation: &str) {
    let fields = ExecutorBindingFields {
        installation_id: "install-a".into(),
        endpoint_id: endpoint_id.into(),
        endpoint_identity_digest: "e".repeat(64),
        bound_incarnation_id: incarnation.into(),
        protocol_version: EXECUTOR_PROTOCOL_V1.into(),
        capabilities_digest: "c".repeat(64),
        launch_config_digest: "d".repeat(64),
        request_id: request_id.to_string(),
        invocation_id: format!("inv-{request_id}"),
        request_digest: "f".repeat(64),
        deadline_unix_ms: (NOW + 3600) * 1000,
        limits: limits(),
    };
    let start = ExecutorCommandV1::new(
        ExecutorIdentity {
            installation_id: fields.installation_id.clone(),
            endpoint_id: fields.endpoint_id.clone(),
            endpoint_identity_digest: fields.endpoint_identity_digest.clone(),
            bound_incarnation_id: fields.bound_incarnation_id.clone(),
            request_id: fields.request_id.clone(),
            invocation_id: fields.invocation_id.clone(),
            request_digest: fields.request_digest.clone(),
        },
        format!("{request_id}:start:1"),
        OperationKind::Start,
        json!({}),
    )
    .unwrap();
    let receipt = ExecutorReceiptV1::new(
        ExecutorIdentity {
            installation_id: start.installation_id.clone(),
            endpoint_id: start.endpoint_id.clone(),
            endpoint_identity_digest: start.endpoint_identity_digest.clone(),
            bound_incarnation_id: start.bound_incarnation_id.clone(),
            request_id: start.request_id.clone(),
            invocation_id: start.invocation_id.clone(),
            request_digest: start.request_digest.clone(),
        },
        incarnation,
        start.operation_id.clone(),
        start.operation_kind,
        start.payload_digest.clone(),
        start.command_digest.clone(),
        json!({
            "status": "started",
            "process": {"evidence_ref": "ev-1", "identity_digest": "f".repeat(64)}
        }),
    )
    .unwrap();
    fixture
        .store
        .transact(|tx| {
            tx.apply(&Effect::InsertRequest {
                request: InvocationRequest {
                    resume_note: None,
                    placement: None,
                    request_id: request_id.to_string(),
                    work_id: fixture.handoff.work_id.clone(),
                    execution_id: fixture.handoff.execution_id.clone(),
                    role: InvocationRole::Coding,
                    spec_revision: 1,
                    payload: json!({}),
                    adapter_binding: None,
                },
            })?;
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId(format!("inv-{request_id}")),
                    request_id: request_id.to_string(),
                    execution_id: fixture.handoff.execution_id.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            tx.apply(&Effect::InsertExecutorBinding {
                binding: ExecutorBinding::new(fields).unwrap(),
            })?;
            tx.apply(&Effect::RecordExecutorCommand {
                operation: ExecutorOperation::new(&start).unwrap(),
            })?;
            tx.apply(&Effect::RecordExecutorReceipt {
                request_id: request_id.to_string(),
                operation_id: start.operation_id.clone(),
                receipt_body: receipt.to_canonical_bytes().unwrap(),
            })
        })
        .unwrap();
}

fn recorded(fixture: &Fixture) -> HashMap<String, VerificationResult> {
    fixture
        .store
        .transact(|tx| tx.verification_results(&fixture.handoff.artifact_id))
        .unwrap()
        .into_iter()
        .map(|r| (r.requirement.clone(), r))
        .collect()
}

fn runs(fixture: &Fixture) -> Vec<VerificationRunRecord> {
    let mut runs = fixture
        .store
        .transact(|tx| tx.verification_runs_for_artifact(&fixture.handoff.artifact_id))
        .unwrap();
    runs.sort_by_key(|r| r.updated_seq);
    runs
}

fn result_for(fixture: &Fixture, requirement: &str) -> Option<VerificationResult> {
    fixture
        .store
        .transact(|tx| tx.verification_results(&fixture.handoff.artifact_id))
        .unwrap()
        .into_iter()
        .find(|r| r.requirement == requirement)
}

// ---------------------------------------------------------------------
// The scripted transport: one endpoint incarnation answering a fixed
// result script; every command that reached the wire is recorded.
// ---------------------------------------------------------------------

struct Shared {
    script: VecDeque<Value>,
    sent: Vec<ExecutorCommandV1>,
    opens: usize,
    down: bool,
}

#[derive(Clone)]
struct ScriptedFactory {
    incarnation: Arc<Mutex<String>>,
    capabilities: Vec<String>,
    shared: Arc<Mutex<Shared>>,
}

impl ScriptedFactory {
    fn up(script: Vec<Value>) -> (Arc<ProtocolDriver>, Self) {
        Self::new(script, false, vec!["artifact_verification"])
    }

    /// The same session endpoint under a caller-named capability set —
    /// the chunked-transfer gates' descriptor (#658).
    fn capable(script: Vec<Value>, capabilities: Vec<&str>) -> (Arc<ProtocolDriver>, Self) {
        Self::new(script, false, capabilities)
    }

    fn down() -> (Arc<ProtocolDriver>, Self) {
        Self::new(Vec::new(), true, vec!["artifact_verification"])
    }

    fn new(script: Vec<Value>, down: bool, capabilities: Vec<&str>) -> (Arc<ProtocolDriver>, Self) {
        let factory = Self {
            incarnation: Arc::new(Mutex::new(INCARNATION.to_string())),
            capabilities: capabilities.iter().map(|c| c.to_string()).collect(),
            shared: Arc::new(Mutex::new(Shared {
                script: script.into(),
                sent: Vec::new(),
                opens: 0,
                down,
            })),
        };
        let driver = Arc::new(ProtocolDriver::new(Arc::new(factory.clone())));
        (driver, factory)
    }

    fn feed(&self, answers: Vec<Value>) {
        self.shared.lock().unwrap().script.extend(answers);
    }

    /// The endpoint restarts: sessions from here answer under a
    /// different responder incarnation.
    fn restart_as(&self, incarnation: &str) {
        *self.incarnation.lock().unwrap() = incarnation.to_string();
    }

    fn sent(&self) -> Vec<ExecutorCommandV1> {
        self.shared.lock().unwrap().sent.clone()
    }

    fn opens(&self) -> usize {
        self.shared.lock().unwrap().opens
    }
}

impl RemoteSessionFactory for ScriptedFactory {
    fn open(
        &self,
        _endpoint: &BoundEndpoint,
        _now_unix_ms: i64,
    ) -> Result<Box<dyn RemoteTransport>, RemoteDispatchError> {
        let mut shared = self.shared.lock().unwrap();
        if shared.down {
            return Err(RemoteDispatchError::Unavailable {
                detail: "endpoint session refused".into(),
            });
        }
        shared.opens += 1;
        Ok(Box::new(ScriptedTransport {
            incarnation: self.incarnation.lock().unwrap().clone(),
            capabilities: self.capabilities.clone(),
            shared: self.shared.clone(),
        }))
    }
}

struct ScriptedTransport {
    incarnation: String,
    capabilities: Vec<String>,
    shared: Arc<Mutex<Shared>>,
}

fn command_identity(command: &ExecutorCommandV1) -> ExecutorIdentity {
    ExecutorIdentity {
        installation_id: command.installation_id.clone(),
        endpoint_id: command.endpoint_id.clone(),
        endpoint_identity_digest: command.endpoint_identity_digest.clone(),
        bound_incarnation_id: command.bound_incarnation_id.clone(),
        request_id: command.request_id.clone(),
        invocation_id: command.invocation_id.clone(),
        request_digest: command.request_digest.clone(),
    }
}

impl RemoteTransport for ScriptedTransport {
    fn session_incarnation(&self) -> &str {
        &self.incarnation
    }

    fn protocol_version(&self) -> &str {
        EXECUTOR_PROTOCOL_V1
    }

    fn capabilities(&self) -> &[String] {
        &self.capabilities
    }

    fn issue_recorded(
        &mut self,
        command: &ExecutorCommandV1,
    ) -> Result<ExecutorReceiptV1, TransportError> {
        let mut shared = self.shared.lock().unwrap();
        shared.sent.push(command.clone());
        match shared.script.pop_front() {
            Some(result) => ExecutorReceiptV1::new(
                command_identity(command),
                self.incarnation.clone(),
                command.operation_id.clone(),
                command.operation_kind,
                command.payload_digest.clone(),
                command.command_digest.clone(),
                result,
            )
            .map_err(|e| TransportError {
                detail: format!("scripted receipt cannot seal: {e}"),
            }),
            // An exhausted script is a transport that stopped
            // answering — the bounded-fault path, not a panic.
            None => Err(TransportError {
                detail: "scripted transport fault".into(),
            }),
        }
    }

    fn deliver_credential(
        &mut self,
        _request_id: &str,
        _invocation_id: &str,
        _launch_config_digest: &str,
        _secret: &[u8],
    ) -> Result<CredentialDeliveryOutcome, TransportError> {
        Ok(CredentialDeliveryOutcome::Staged)
    }
}

// ---------------------------------------------------------------------
// Wire result builders (the endpoint's answers)
// ---------------------------------------------------------------------

fn prepared() -> Value {
    json!({"status": "prepared", "prepared_id": "prep-1"})
}

fn started() -> Value {
    json!({
        "status": "started",
        "process": {"evidence_ref": "ev-1", "identity_digest": "f".repeat(64)}
    })
}

/// The endpoint's execution-slot saturation answer — transient
/// backpressure the drive waits out, never a terminal verdict (#696).
fn refused_slot_saturation() -> Value {
    json!({
        "status": "refused",
        "reason": "limit_exceeded",
        "limit_scope": "execution_slots"
    })
}

fn running() -> Value {
    json!({"status": "running"})
}

fn stopped(incarnation: &str) -> Value {
    json!({
        "status": "stopped",
        "sequence": 1,
        "proof": {
            "incarnation_id": incarnation,
            "manner": "signal",
            "proof_digest": "p".repeat(64),
            "snapshot_digest": "s".repeat(64),
            "proven_at_unix_seconds": NOW,
        },
    })
}

fn acknowledged() -> Value {
    json!({"status": "acknowledged"})
}

/// The URL-safe no-pad base64 the receipt's inline item bodies carry.
fn b64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = *chunk.get(1).unwrap_or(&0) as u32;
        let b2 = *chunk.get(2).unwrap_or(&0) as u32;
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(ALPHABET[(n >> 18) as usize & 63] as char);
        out.push(ALPHABET[(n >> 12) as usize & 63] as char);
        if chunk.len() > 1 {
            out.push(ALPHABET[(n >> 6) as usize & 63] as char);
        }
        if chunk.len() > 2 {
            out.push(ALPHABET[n as usize & 63] as char);
        }
    }
    out
}

/// One `collected` receipt result carrying the `verification.json`
/// item — the collection digest computed exactly as the deployed
/// endpoint computes it.
fn collected(collection_id: &str, evidence: &[u8]) -> Value {
    let entries = vec![CollectionEntry {
        item_id: "verification.json".into(),
        bytes: evidence.len() as u64,
        content_digest: item_content_digest(evidence),
        source: "out/verification.json".into(),
    }];
    json!({
        "status": "collected",
        "collection_id": collection_id,
        "collection_digest": collection_digest(&entries).unwrap(),
        "items": [json!({
            "item_id": "verification.json",
            "path": "verification.json",
            "bytes": evidence.len(),
            "content_digest": item_content_digest(evidence),
            "data_b64": b64(evidence),
            "source": "out/verification.json",
        })],
    })
}

/// A `pending` answer reporting the journaled position a transfer
/// leg's `next_offset` member carries.
fn transfer_pending(transfer_id: &str, next_offset: u64) -> Value {
    json!({"status": "pending", "transfer_id": transfer_id, "next_offset": next_offset})
}

/// The declared output transfer a chunked collect pull serves — the
/// endpoint's `tr-out-` counterpart over the same derived collection.
fn verify_output_manifest(verification_id: &str, evidence: &[u8]) -> ExecutorTransferV1 {
    ExecutorTransferV1::declared(
        output_transfer_id(verification_id),
        request_collection_id(verification_id),
        384 * 1024,
        vec![TransferItemV1 {
            item_id: "verification.json".into(),
            path: "verification.json".into(),
            bytes: evidence.len() as u64,
            digest: item_content_digest(evidence),
        }],
    )
    .unwrap()
}

/// The endpoint's `declare` answer — a `pending` receipt carrying the
/// declared manifest the pull coordinates under.
fn collect_declared(manifest: &ExecutorTransferV1) -> Value {
    json!({
        "status": "pending",
        "transfer_id": manifest.transfer_id,
        "next_offset": 0,
        "manifest": manifest,
    })
}

/// A `chunk` answer — the served header plus its slice body.
fn collect_chunk(manifest: &ExecutorTransferV1, item_id: &str, offset: u64, body: &[u8]) -> Value {
    let chunk = ExecutorChunkV1::new(
        manifest.transfer_id.clone(),
        manifest.collection_id.clone(),
        item_id,
        offset,
        body,
    );
    json!({
        "status": "pending",
        "transfer_id": manifest.transfer_id,
        "next_offset": offset + body.len() as u64,
        "chunk": chunk,
        "data_b64": b64(body),
    })
}

/// The bare `collect` refusal that engages the pull — the inline
/// receipt cannot carry the collection.
fn collect_limit_exceeded() -> Value {
    json!({"status": "incomplete", "reason": "limit_exceeded", "diagnostic": "inline budget"})
}

/// A `collected` receipt carrying item descriptors only — the
/// chunked-pull finalize seal whose bodies live in the coordinator's
/// transfer store rather than `data_b64`.
fn collected_descriptors(collection_id: &str, evidence: &[u8]) -> Value {
    let entries = vec![CollectionEntry {
        item_id: "verification.json".into(),
        bytes: evidence.len() as u64,
        content_digest: item_content_digest(evidence),
        source: "out/verification.json".into(),
    }];
    json!({
        "status": "collected",
        "collection_id": collection_id,
        "collection_digest": collection_digest(&entries).unwrap(),
        "items": [json!({
            "item_id": "verification.json",
            "path": "verification.json",
            "bytes": evidence.len(),
            "content_digest": item_content_digest(evidence),
            "source": "out/verification.json",
        })],
    })
}

/// A `taisan.executor.verify-result/1` body binding one outcome per
/// declared argv — every digest computed by the same recipe the
/// endpoint's verifier uses.
fn verify_result(
    verification_id: &str,
    artifact_id: &str,
    produced: &str,
    argv_set: &[Vec<String>],
    outcome: &str,
) -> Vec<u8> {
    verify_result_with_env(
        verification_id,
        artifact_id,
        produced,
        argv_set,
        outcome,
        VerifyEnvironmentReport {
            profile_id: FIXTURE_ISOLATION_PROFILE_ID.into(),
            enforcement: "hygiene".into(),
            egress_hosts: vec![],
            toolchain_digest: None,
            cache_digests: vec![],
            writable_paths: vec![],
            dependency_mounts: vec![],
        },
        HandoffRepository {
            host: "local".into(),
            repository: artifact_id.into(),
        },
    )
}

/// The same evidence body under a caller-chosen environment report —
/// the re-binding tests' forged/drifted descriptor — naming the
/// repository `request_anchor` resolves for the subject: the local
/// artifact store's own for a body-less dispatch, the Work's bound
/// repository for an adopted head (#664).
fn verify_result_with_env(
    verification_id: &str,
    artifact_id: &str,
    produced: &str,
    argv_set: &[Vec<String>],
    outcome: &str,
    environment: VerifyEnvironmentReport,
    repository: HandoffRepository,
) -> Vec<u8> {
    let command_set_digest = verify_command_set_digest(argv_set).unwrap();
    let environment_digest = verify_environment_digest(
        &environment,
        artifact_id,
        produced,
        &command_set_digest,
        verification_id,
    )
    .unwrap();
    let results: Vec<VerifyCommandEvidence> = argv_set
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
        verification_id: verification_id.into(),
        artifact_id: artifact_id.into(),
        repository,
        produced_commit: produced.into(),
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

fn drive(fixture: &Fixture, remote: &RemoteVerifyDrive) {
    drive_at(fixture, remote, NOW)
}

/// A drive pass under an explicit clock — deadline behavior is the
/// point of the #738 tests, so the pass takes its `now`.
fn drive_at(fixture: &Fixture, remote: &RemoteVerifyDrive, now_unix_seconds: i64) {
    remote_verify::drive(
        &fixture.store,
        &fixture.layout,
        remote,
        &VerifySubject::Handoff(fixture.handoff.clone()),
        &VerifySpec::from(&fixture.seed),
        &recorded(fixture),
        now_unix_seconds,
    )
    .unwrap();
}

/// A stored v2 request body for the fixture's request — the wire
/// deadline `verification_bounds` clamps the per-command timeout to.
fn save_v2_body(fixture: &Fixture, deadline_unix_seconds: i64) {
    let repository = WireRepository {
        host: "fixture".into(),
        repository: "repo".into(),
    };
    let mut wire = WorkerRequestV2 {
        format_version: WORKER_REQUEST_V2_FORMAT.into(),
        request_id: fixture.handoff.request_id.clone(),
        invocation_id: fixture.handoff.invocation_id.0.clone(),
        request_digest: String::new(),
        store_id: fixture.store.transact(|tx| tx.store_id()).unwrap().0,
        work_id: fixture.seed.work_id.0.clone(),
        execution_id: fixture.handoff.execution_id.0.clone(),
        role: InvocationRole::Coding,
        repository: repository.clone(),
        base: RequestBase {
            repository,
            object: fixture.base.clone(),
        },
        spec: SpecRef {
            revision: 1,
            digest: fixture
                .store
                .transact(|tx| tx.spec(&fixture.seed.work_id, Some(1)))
                .unwrap()
                .unwrap()
                .digest,
        },
        workspace: WorkspaceGrant {
            workspace_id: format!("ws-{}", fixture.seed.work_id.0),
            mount: "/workspace".into(),
            read_only: false,
        },
        budget: RequestBudget {
            deadline_unix_seconds,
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
    wire.request_digest = wire.digest();
    fixture
        .store
        .transact(|tx| {
            tx.apply(&Effect::InsertWorkerRequestBody {
                body: WorkerRequestBody {
                    request_id: fixture.handoff.request_id.clone(),
                    format_version: WORKER_REQUEST_V2_FORMAT.into(),
                    canonical_body: wire.to_canonical_bytes(),
                    body_digest: wire.digest(),
                },
            })
        })
        .unwrap();
}

// ---------------------------------------------------------------------
// INV-001/INV-002/INV-012 — the bound happy path: one sealed task,
// six bound operations, terminal evidence recorded.
// ---------------------------------------------------------------------

#[test]
fn a_remote_run_binds_prepares_and_lands_terminal_evidence() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("happy", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    let evidence = verify_result(&verification_id, aid, &fixture.produced, &argv_set, "pass");
    let (driver, factory) = ScriptedFactory::up(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-1", &evidence),
        acknowledged(),
    ]);
    drive(&fixture, &drive_with(&fixture, driver));

    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.verification_id, verification_id);
    assert_eq!(run.phase, "acknowledged");
    assert_eq!(run.bound_incarnation_id, INCARNATION);
    assert_eq!(run.endpoint_id, EXECUTOR);

    // The wire saw the six bound operations in order — every command
    // names the verify request identity, not an Invocation.
    let sent = factory.sent();
    let kinds: Vec<OperationKind> = sent.iter().map(|c| c.operation_kind).collect();
    assert_eq!(
        kinds,
        vec![
            OperationKind::Prepare,
            OperationKind::Start,
            OperationKind::Observe,
            OperationKind::Collect,
            OperationKind::Acknowledge
        ]
    );
    for command in &sent {
        assert_eq!(command.request_id, verification_id);
        assert_eq!(command.invocation_id, verification_id);
    }

    // The staged request item is the verify task — it re-parses,
    // binds the artifact/produced/argv/environment, and its digest
    // is the request digest every command sealed.
    let items = sent[0].payload["items"].as_array().unwrap();
    let task_item = items.iter().find(|i| i["item_id"] == "request").unwrap();
    let task_bytes = decode_b64(task_item["data_b64"].as_str().unwrap());
    let task = VerifyTaskV1::parse(&task_bytes).unwrap();
    assert_eq!(task.verification_id, verification_id);
    assert_eq!(task.artifact_id, *aid);
    assert_eq!(task.produced_commit, fixture.produced);
    assert_eq!(task.base_commit, fixture.base);
    assert_eq!(task.argv, argv_set);
    assert_eq!(task.environment.profile_id, FIXTURE_ISOLATION_PROFILE_ID);
    assert_eq!(task.digest().unwrap(), sent[0].request_digest);

    // The workspace item is the produced object closure — a real git
    // bundle naming the artifact ref.
    let bundle_item = items
        .iter()
        .find(|i| i["item_id"] == "source-bundle")
        .unwrap();
    let bundle = decode_b64(bundle_item["data_b64"].as_str().unwrap());
    let bundle_path = fixture.root.join("staged.bundle");
    std::fs::write(&bundle_path, &bundle).unwrap();
    let listed = git(&fixture.root, &["ls-remote", bundle_path.to_str().unwrap()]);
    let resolved = listed
        .lines()
        .find_map(|line| {
            let mut parts = line.split_whitespace();
            let (sha, name) = (parts.next()?, parts.next()?);
            (name == artifact_ref(aid)).then_some(sha)
        })
        .unwrap_or_default();
    assert_eq!(resolved, fixture.produced.as_str());

    // Terminal evidence landed: Pass under the reported environment
    // digest — never the placement marker.
    let result = result_for(&fixture, "verification_argv[0]").unwrap();
    assert!(matches!(result.result, VerificationOutcome::Pass));
    assert_eq!(result.argv, argv_set[0]);
    assert_eq!(result.produced, fixture.produced);
    let parsed = VerifyResultV1::parse(&evidence, 64).unwrap();
    assert_eq!(result.environment_digest, parsed.environment_digest);

    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// URL-safe no-pad base64 decode for fixture-side assertions.
fn decode_b64(text: &str) -> Vec<u8> {
    let mut table = [255u8; 256];
    for (i, b) in b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
        .iter()
        .enumerate()
    {
        table[*b as usize] = i as u8;
    }
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() * 3 / 4);
    for chunk in bytes.chunks(4) {
        let mut n: u32 = 0;
        for (i, &c) in chunk.iter().enumerate() {
            n |= (table[c as usize] as u32) << (18 - 6 * i);
        }
        let pad = 4 - chunk.len();
        out.push((n >> 16) as u8);
        if pad < 2 {
            out.push((n >> 8) as u8);
        }
        if pad < 1 {
            out.push(n as u8);
        }
    }
    out
}

/// Terminal evidence is final: a requirement already holding a Pass
/// for this argv and produced is never re-driven — the next pass
/// sends nothing.
#[test]
fn settled_requirements_are_never_re_driven() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("settled", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    let evidence = verify_result(&verification_id, aid, &fixture.produced, &argv_set, "pass");
    let (driver, factory) = ScriptedFactory::up(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-1", &evidence),
        acknowledged(),
    ]);
    let remote = drive_with(&fixture, driver);
    drive(&fixture, &remote);
    assert!(matches!(
        result_for(&fixture, "verification_argv[0]").unwrap().result,
        VerificationOutcome::Pass
    ));

    // The settled requirement owes nothing: a second pass never even
    // opens the session (the factory is already drained anyway).
    drive(&fixture, &remote);
    let sent = factory.sent();
    assert_eq!(sent.len(), 5, "no further command reached the wire");
    assert_eq!(runs(&fixture).len(), 1, "no second attempt is minted");
    let _ = std::fs::remove_dir_all(&fixture.root);
}

// ---------------------------------------------------------------------
// INV-003 — a transport fault mid-drive leaves the run resumable:
// the start leg resends the pending attempt's recorded bytes verbatim
// (a fresh ordinal would orphan the recorded op on the endpoint's
// ledger — `unreceipted_op`'s rule, #696 review); the other kinds
// mint a fresh operation id, never a conflicting replay.
// ---------------------------------------------------------------------

#[test]
fn a_faulted_start_resends_the_pending_attempt_verbatim() {
    let argv_set = vec![vec!["make".to_string(), "check".to_string()]];
    let fixture = fixture("replay", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");

    // Pass 1: prepare lands, then the wire goes silent mid-start.
    let (driver, factory) = ScriptedFactory::up(vec![prepared()]);
    drive(&fixture, &drive_with(&fixture, driver.clone()));
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "prepared");

    // Pass 2: the same run resumes — the pending start resends its
    // recorded bytes verbatim under the same operation id, then the
    // drive completes.
    let evidence = verify_result(&verification_id, aid, &fixture.produced, &argv_set, "pass");
    factory.feed(vec![
        started(),
        stopped(INCARNATION),
        collected("col-1", &evidence),
        acknowledged(),
    ]);
    drive(&fixture, &drive_with(&fixture, driver));

    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "acknowledged");
    let sent = factory.sent();
    let starts: Vec<&ExecutorCommandV1> = sent
        .iter()
        .filter(|c| c.operation_kind == OperationKind::Start)
        .collect();
    assert_eq!(
        starts.len(),
        2,
        "the faulted start's resend reaches the wire"
    );
    assert_eq!(starts[0].operation_id, format!("{verification_id}:start:1"));
    assert_eq!(
        starts[1].operation_id, starts[0].operation_id,
        "the pending attempt replays verbatim — the endpoint's replay \
         fence re-runs admission on the one recorded op"
    );
    assert_eq!(starts[0].command_digest, starts[1].command_digest);
    assert!(matches!(
        result_for(&fixture, "verification_argv[0]").unwrap().result,
        VerificationOutcome::Pass
    ));

    let _ = std::fs::remove_dir_all(&fixture.root);
}

// ---------------------------------------------------------------------
// INV-011 — an endpoint restart loses the bound run: its possibly-live
// verifier's evidence is never adopted; a fresh attempt mints under a
// new verification identity.
// ---------------------------------------------------------------------

#[test]
fn a_foreign_incarnation_loses_the_bound_run_and_mints_a_new_identity() {
    let argv_set = vec![vec!["cargo".to_string(), "build".to_string()]];
    let fixture = fixture("incarnation", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;

    // Pass 1: the run starts under inc-1 and stays running.
    let (driver, factory) = ScriptedFactory::up(vec![prepared(), started(), running()]);
    drive(&fixture, &drive_with(&fixture, driver.clone()));
    assert_eq!(runs(&fixture).pop().unwrap().phase, "started");

    // The endpoint restarts. The next session answers under inc-2 —
    // run 1 is lost, and a fresh attempt mints as verify/<aid>/1.
    factory.restart_as("boot-2");
    let v2_id = format!("verify/{aid}/1");
    let evidence = verify_result(&v2_id, aid, &fixture.produced, &argv_set, "pass");
    factory.feed(vec![
        prepared(),
        started(),
        stopped("boot-2"),
        collected("col-2", &evidence),
        acknowledged(),
    ]);
    drive(&fixture, &drive_with(&fixture, driver));

    let all = runs(&fixture);
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].verification_id, format!("verify/{aid}"));
    assert_eq!(all[0].phase, "lost");
    assert_eq!(all[1].verification_id, v2_id);
    assert_eq!(all[1].phase, "acknowledged");
    assert_eq!(all[1].bound_incarnation_id, "boot-2");

    // The lost run's never-adopted evidence: the recorded row is the
    // second run's Pass under its own verification identity.
    let result = result_for(&fixture, "verification_argv[0]").unwrap();
    assert!(matches!(result.result, VerificationOutcome::Pass));
    let parsed = VerifyResultV1::parse(&evidence, 64).unwrap();
    assert_eq!(result.environment_digest, parsed.environment_digest);
    assert_eq!(parsed.verification_id, v2_id);

    let _ = std::fs::remove_dir_all(&fixture.root);
}

// ---------------------------------------------------------------------
// INV-012 — a refused prepare: the run goes terminal and every
// unsettled requirement records one bounded Inconclusive naming the
// bound executor — never a fabricated environment.
// ---------------------------------------------------------------------

#[test]
fn a_refused_prepare_records_bounded_inconclusive() {
    let argv_set = vec![
        vec!["cargo".to_string(), "test".to_string()],
        vec!["cargo".to_string(), "clippy".to_string()],
    ];
    let fixture = fixture("refused", argv_set, vec![]);
    let (driver, factory) = ScriptedFactory::up(vec![json!({
        "status": "refused",
        "reason": "capability_missing",
        "diagnostic": "endpoint lacks artifact_verification",
    })]);
    drive(&fixture, &drive_with(&fixture, driver));

    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "refused");
    let marker = handoff::placement_bound_marker(EXECUTOR);
    for i in 0..2 {
        let result = result_for(&fixture, &format!("verification_argv[{i}]")).unwrap();
        assert!(matches!(result.result, VerificationOutcome::Inconclusive));
        assert_eq!(result.environment_digest, marker);
        assert!(
            result.output.contains("capability_missing")
                || result.output.contains("terminated unproven"),
            "the recorded output names the bounded refusal: {}",
            result.output
        );
    }
    // One prepare reached the wire; nothing else was issued.
    assert_eq!(factory.sent().len(), 1);
    let _ = std::fs::remove_dir_all(&fixture.root);
}

// ---------------------------------------------------------------------
// Placement is the row's pin: a live run bound to another executor is
// never retargeted to the configured endpoint — it stays pending.
// ---------------------------------------------------------------------

#[test]
fn a_run_pinned_to_another_executor_is_never_retargeted() {
    let argv_set = vec![vec!["true".to_string()]];
    let fixture = fixture("retarget", argv_set, vec![]);
    let aid = &fixture.handoff.artifact_id;
    fixture
        .store
        .transact(|tx| {
            tx.apply(&Effect::UpsertVerificationRun {
                run: run_row(aid, "executor-b", "boot-9", "started"),
                expected_seq: 0,
            })
        })
        .unwrap();

    // Even with the endpoint down, a mismatched pin never reaches the
    // session call — the drive answers to the row, not the config.
    let (driver, factory) = ScriptedFactory::down();
    drive(&fixture, &drive_with(&fixture, driver));
    assert!(factory.sent().is_empty());
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.endpoint_id, "executor-b");
    assert_eq!(run.phase, "started");
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// A durable run row seeded at a chosen phase/endpoint.
fn run_row(aid: &str, endpoint: &str, incarnation: &str, phase: &str) -> VerificationRunRecord {
    VerificationRunRecord {
        verification_id: format!("verify/{aid}"),
        artifact_id: aid.into(),
        endpoint_id: endpoint.into(),
        bound_incarnation_id: incarnation.into(),
        endpoint_identity_digest: "e".repeat(64),
        protocol_version: EXECUTOR_PROTOCOL_V1.into(),
        capabilities_digest: "c".repeat(64),
        launch_config_digest: "l".repeat(64),
        request_digest: "r".repeat(64),
        deadline_unix_seconds: NOW + 3600,
        phase: phase.into(),
        stop_intent: false,
        collection_body: None,
        collection_digest: None,
        detail: None,
        updated_seq: 0,
    }
}

// ---------------------------------------------------------------------
// Evidence binds before it records: a collected body naming a foreign
// artifact is a refused run, not evidence.
// ---------------------------------------------------------------------

#[test]
fn evidence_naming_a_foreign_artifact_is_refused() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("foreign-evidence", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    // The evidence answers a different artifact's verification.
    let evidence = verify_result(
        &verification_id,
        "other-artifact",
        &fixture.produced,
        &argv_set,
        "pass",
    );
    let (driver, _factory) = ScriptedFactory::up(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-1", &evidence),
        acknowledged(),
    ]);
    drive(&fixture, &drive_with(&fixture, driver));

    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "refused");
    let result = result_for(&fixture, "verification_argv[0]").unwrap();
    assert!(matches!(result.result, VerificationOutcome::Inconclusive));
    assert_eq!(
        result.environment_digest,
        handoff::placement_bound_marker(EXECUTOR)
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

// ---------------------------------------------------------------------
// The attempt bound: three spent attempts leave the pending markers
// standing — verification never retries forever.
// ---------------------------------------------------------------------

#[test]
fn the_attempt_bound_leaves_pending_markers() {
    let argv_set = vec![vec!["true".to_string()]];
    let fixture = fixture("bound", argv_set, vec![]);
    let aid = &fixture.handoff.artifact_id;
    for attempt in 0..3usize {
        let mut row = run_row(aid, EXECUTOR, INCARNATION, "refused");
        row.verification_id = if attempt == 0 {
            format!("verify/{aid}")
        } else {
            format!("verify/{aid}/{attempt}")
        };
        fixture
            .store
            .transact(|tx| {
                tx.apply(&Effect::UpsertVerificationRun {
                    run: row.clone(),
                    expected_seq: 0,
                })
            })
            .unwrap();
    }

    let (driver, factory) = ScriptedFactory::down();
    drive(&fixture, &drive_with(&fixture, driver));
    assert!(factory.sent().is_empty());
    assert_eq!(runs(&fixture).len(), 3, "no fourth attempt is minted");
    let _ = std::fs::remove_dir_all(&fixture.root);
}

// ---------------------------------------------------------------------
// The declared input bound: an artifact closure larger than the
// launch limits' `max_input_bytes` refuses before a byte is staged —
// no prepare is minted, no memory-bound read happens, and the
// deterministic refusal never spends a second attempt identity. The
// transfer legs only lift the *wire* bound (#658); the declared
// input bound still decides what may be staged at all.
// ---------------------------------------------------------------------

#[test]
fn an_oversized_source_bundle_is_refused_before_staging() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("oversize", argv_set, vec![]);
    let aid = fixture.handoff.artifact_id.clone();

    // Re-anchor the artifact ref at a produced commit whose object
    // closure exceeds the input bound the drive declares.
    let ws_dir = fixture
        .root
        .join("ws")
        .join(format!("ws-{}", fixture.handoff.work_id.0));
    // Incompressible content — a compressible blob would shrink the
    // bundle back under the bound.
    let mut state = 0x9e3779b9u64;
    let big: Vec<u8> = (0..600 * 1024)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state & 0xff) as u8
        })
        .collect();
    std::fs::write(ws_dir.join("big.bin"), big).unwrap();
    git(&ws_dir, &["add", "."]);
    git(&ws_dir, &["commit", "-qm", "big"]);
    let produced = git(&ws_dir, &["rev-parse", "HEAD"]);
    git(
        &ws_dir,
        &[
            "push",
            "-f",
            fixture.layout.repository.to_str().unwrap(),
            &format!("{produced}:{}", artifact_ref(&aid)),
        ],
    );
    let current = fixture
        .store
        .transact(|tx| tx.artifact_handoff(&aid))
        .unwrap()
        .unwrap();
    fixture
        .store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            let mut row = current.clone();
            row.produced = Some(produced.clone());
            row.recorded_seq = seq;
            tx.apply(&Effect::UpsertHandoff {
                handoff: row,
                expected_seq: current.recorded_seq,
            })
        })
        .unwrap();
    let mut handoff = fixture.handoff.clone();
    handoff.produced = Some(produced);
    let fixture = Fixture { handoff, ..fixture };

    let (driver, factory) = ScriptedFactory::up(Vec::new());
    let mut remote = drive_with(&fixture, driver);
    remote.limits.max_input_bytes = 256 * 1024;
    drive(&fixture, &remote);

    // The run refused before any prepare minted — nothing reached the
    // wire.
    assert!(factory.sent().is_empty(), "no operation was issued");
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "refused");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    let note = detail["note"].as_str().unwrap();
    assert!(
        note.contains("exceeds the declared input bound"),
        "the refusal names the bound: {note}"
    );
    let marker = handoff::placement_bound_marker(EXECUTOR);
    let result = result_for(&fixture, "verification_argv[0]").unwrap();
    assert!(matches!(result.result, VerificationOutcome::Inconclusive));
    assert_eq!(result.environment_digest, marker);

    // The deterministic refusal never mints a second attempt — the
    // re-derived material under the same limits still refuses.
    let mut remote = drive_with(&fixture, ScriptedFactory::up(Vec::new()).0);
    remote.limits.max_input_bytes = 256 * 1024;
    drive(&fixture, &remote);
    assert_eq!(runs(&fixture).len(), 1, "no second attempt is minted");
    let _ = std::fs::remove_dir_all(&fixture.root);
}

// ---------------------------------------------------------------------
// Environment re-binding (review FIND-002): evidence reporting an
// egress set other than the task's declared set is a refused run, not
// evidence.
// ---------------------------------------------------------------------

#[test]
fn evidence_reporting_foreign_egress_invalidates_the_record() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("foreign-egress", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    // The evidence reports an egress host the task never declared.
    let evidence = verify_result_with_env(
        &verification_id,
        aid,
        &fixture.produced,
        &argv_set,
        "pass",
        VerifyEnvironmentReport {
            profile_id: FIXTURE_ISOLATION_PROFILE_ID.into(),
            enforcement: "hygiene".into(),
            egress_hosts: vec!["unlisted.example".into()],
            toolchain_digest: None,
            cache_digests: vec![],
            writable_paths: vec![],
            dependency_mounts: vec![],
        },
        HandoffRepository {
            host: "local".into(),
            repository: aid.clone(),
        },
    );
    let (driver, _factory) = ScriptedFactory::up(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-1", &evidence),
        acknowledged(),
    ]);
    drive(&fixture, &drive_with(&fixture, driver));

    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "refused");
    let result = result_for(&fixture, "verification_argv[0]").unwrap();
    assert!(matches!(result.result, VerificationOutcome::Inconclusive));
    assert_eq!(
        result.environment_digest,
        handoff::placement_bound_marker(EXECUTOR)
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// #672: the reported writable set must equal the declaration the
/// sealed task carried — evidence whose environment report drifts
/// (or forges) it binds nothing and the run refuses after the
/// collection receipt lands, the same rule foreign egress gets.
#[test]
fn evidence_reporting_a_drifted_writable_set_invalidates_the_record() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let mut fixture = fixture("drifted-wp", argv_set.clone(), vec![]);
    fixture.seed.verification_writable_paths = vec!["dist".into()];
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    // The evidence reports a different writable set than the sealed
    // task declared — whatever the endpoint actually ran, it is not
    // the environment this run's digest binds.
    for reported in [vec![], vec!["dist".to_string(), "target".to_string()]] {
        let evidence = verify_result_with_env(
            &verification_id,
            aid,
            &fixture.produced,
            &argv_set,
            "pass",
            VerifyEnvironmentReport {
                profile_id: FIXTURE_ISOLATION_PROFILE_ID.into(),
                enforcement: "contained".into(),
                egress_hosts: vec![],
                toolchain_digest: None,
                cache_digests: vec![],
                writable_paths: reported,
                dependency_mounts: vec![],
            },
            HandoffRepository {
                host: "local".into(),
                repository: aid.clone(),
            },
        );
        let (driver, _factory) = ScriptedFactory::capable(
            vec![
                prepared(),
                started(),
                stopped(INCARNATION),
                collected("col-1", &evidence),
                acknowledged(),
            ],
            vec!["artifact_verification", "verify_writable_paths"],
        );
        drive(&fixture, &drive_with(&fixture, driver));

        let run = runs(&fixture).pop().unwrap();
        assert_eq!(run.phase, "refused");
        let result = result_for(&fixture, "verification_argv[0]").unwrap();
        assert!(matches!(result.result, VerificationOutcome::Inconclusive));
        assert_eq!(
            result.environment_digest,
            handoff::placement_bound_marker(EXECUTOR)
        );
    }
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// #672 negotiation: a seed declaring writable paths reaches an
/// endpoint that declares the capability — the minted task carries
/// the declaration in `environment.writable_paths` and the launch
/// config negotiates `verify_writable_paths` — while an endpoint
/// that does not declare it never receives the launch: the
/// deterministic refusal mints unproven markers instead of a
/// degraded read-only run silently ignoring the grant.
#[test]
fn writable_paths_negotiate_before_the_launch() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    // Capable endpoint — the task mints, carries the declaration,
    // and the launch negotiates the capability.
    let mut fixture = mk_fixture("wp-negotiate", argv_set.clone(), vec![]);
    fixture.seed.verification_writable_paths = vec!["dist".into()];
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    let evidence = verify_result_with_env(
        &verification_id,
        aid,
        &fixture.produced,
        &argv_set,
        "pass",
        VerifyEnvironmentReport {
            profile_id: FIXTURE_ISOLATION_PROFILE_ID.into(),
            enforcement: "contained".into(),
            egress_hosts: vec![],
            toolchain_digest: None,
            cache_digests: vec![],
            writable_paths: vec!["dist".into()],
            dependency_mounts: vec![],
        },
        HandoffRepository {
            host: "local".into(),
            repository: aid.clone(),
        },
    );
    let (driver, factory) = ScriptedFactory::capable(
        vec![
            prepared(),
            started(),
            stopped(INCARNATION),
            collected("col-1", &evidence),
            acknowledged(),
        ],
        vec!["artifact_verification", "verify_writable_paths"],
    );
    drive(&fixture, &drive_with(&fixture, driver));
    let sent = factory.sent();
    let items = sent[0].payload["items"].as_array().unwrap();
    let task_item = items.iter().find(|i| i["item_id"] == "request").unwrap();
    let task_bytes = decode_b64(task_item["data_b64"].as_str().unwrap());
    let task = VerifyTaskV1::parse(&task_bytes).unwrap();
    assert_eq!(task.environment.writable_paths, ["dist"]);
    let required = sent[0].payload["launch_config"]["required_capabilities"]
        .as_array()
        .unwrap();
    assert!(
        required
            .iter()
            .any(|c| c.as_str() == Some("verify_writable_paths")),
        "the launch negotiates the grant: {required:?}"
    );
    // The honest run completes — declared environment, collected
    // evidence, acknowledged receipt.
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "acknowledged");
    let _ = std::fs::remove_dir_all(&fixture.root);

    // Incapable endpoint — the launch never leaves; the run refuses
    // with a deterministic marker, never a degraded read-only pass.
    let mut fx2 = mk_fixture("wp-no-cap", argv_set.clone(), vec![]);
    fx2.seed.verification_writable_paths = vec!["dist".into()];
    let (driver, factory) = ScriptedFactory::up(Vec::new());
    drive(&fx2, &drive_with(&fx2, driver));
    assert!(
        factory.sent().is_empty(),
        "no command reaches an endpoint that cannot honor the grant"
    );
    let run = runs(&fx2).pop().unwrap();
    assert_eq!(run.phase, "refused");
    assert!(
        run.detail
            .as_deref()
            .unwrap_or_default()
            .contains("verify_writable_paths"),
        "the refusal names the unmet capability: {:?}",
        run.detail
    );
    let _ = std::fs::remove_dir_all(&fx2.root);
}

/// #672 recovery: a capability-miss refusal is durable knowledge the
/// probe re-derives — while the endpoint lacks the grant no attempt
/// identity is spent, and a gained capability mints a fresh attempt
/// under its own verification identity.
#[test]
fn a_capability_miss_refusal_stands_down_then_redrives() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let mut fixture = mk_fixture("cap-miss", argv_set.clone(), vec![]);
    fixture.seed.verification_writable_paths = vec!["dist".into()];
    let aid = &fixture.handoff.artifact_id;

    // Pass 1: the endpoint lacks `verify_writable_paths` — the run
    // mints a deterministic refusal, nothing reaches the wire.
    let (driver, factory) = ScriptedFactory::capable(Vec::new(), vec!["artifact_verification"]);
    drive(&fixture, &drive_with(&fixture, driver));
    assert_eq!(runs(&fixture).len(), 1);
    assert_eq!(runs(&fixture)[0].phase, "refused");
    assert!(factory.sent().is_empty());

    // Pass 2: still incapable — the stand-down probe re-derives the
    // refusal against the live capability set: no attempt identity is
    // spent while the endpoint cannot honor the grant.
    let (driver, factory) = ScriptedFactory::capable(Vec::new(), vec!["artifact_verification"]);
    drive(&fixture, &drive_with(&fixture, driver));
    assert_eq!(
        runs(&fixture).len(),
        1,
        "the probe stands down — a still-missing capability burns no attempt"
    );
    assert!(
        factory.sent().is_empty(),
        "the stand-down spends no wire traffic beyond the session handshake"
    );

    // The endpoint gains the capability — the probe sees the refusal
    // lift and the fresh attempt mints and completes under the
    // next attempt identity (`verify/<aid>/1`).
    let verification_id = format!("verify/{aid}/1");
    let evidence = verify_result_with_env(
        &verification_id,
        aid,
        &fixture.produced,
        &argv_set,
        "pass",
        VerifyEnvironmentReport {
            profile_id: FIXTURE_ISOLATION_PROFILE_ID.into(),
            enforcement: "contained".into(),
            egress_hosts: vec![],
            toolchain_digest: None,
            cache_digests: vec![],
            writable_paths: vec!["dist".into()],
            dependency_mounts: vec![],
        },
        HandoffRepository {
            host: "local".into(),
            repository: aid.clone(),
        },
    );
    let (driver, _factory) = ScriptedFactory::capable(
        vec![
            prepared(),
            started(),
            stopped(INCARNATION),
            collected("col-1", &evidence),
            acknowledged(),
        ],
        vec!["artifact_verification", "verify_writable_paths"],
    );
    drive(&fixture, &drive_with(&fixture, driver));
    let all = runs(&fixture);
    assert_eq!(
        all.len(),
        2,
        "a gained capability re-drives under a fresh verification identity"
    );
    assert_eq!(all[1].phase, "acknowledged");
    let _ = std::fs::remove_dir_all(&fixture.root);
}

// ---------------------------------------------------------------------
// The pre-start deadline guard (review FIND-006): a run the endpoint
// never starts — a persistently faulting prepare — refuses once its
// authorized window elapses instead of retrying forever.
// ---------------------------------------------------------------------

#[test]
fn a_stuck_prepare_does_not_retry_forever() {
    let argv_set = vec![vec!["make".to_string(), "check".to_string()]];
    let fixture = fixture("stuck", argv_set, vec![]);

    // Pass 1: the wire is silent — the prepare mint persists but no
    // receipt ever lands, so the run stays `bound`.
    let (driver, factory) = ScriptedFactory::up(Vec::new());
    drive(&fixture, &drive_with(&fixture, driver.clone()));
    assert_eq!(runs(&fixture).pop().unwrap().phase, "bound");

    // The deadline elapses: the next pass refuses the run rather than
    // minting another prepare.
    let deadline = runs(&fixture).pop().unwrap().deadline_unix_seconds;
    remote_verify::drive(
        &fixture.store,
        &fixture.layout,
        &drive_with(&fixture, driver),
        &VerifySubject::Handoff(fixture.handoff.clone()),
        &VerifySpec::from(&fixture.seed),
        &recorded(&fixture),
        deadline + 1,
    )
    .unwrap();

    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "refused");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert!(
        detail["note"]
            .as_str()
            .unwrap()
            .contains("deadline elapsed"),
        "the refusal names the elapsed window"
    );
    // Exactly one prepare mint ever reached the wire — the retry loop
    // is bounded by the deadline, not by the attempt counter.
    let prepares = factory
        .sent()
        .iter()
        .filter(|c| c.operation_kind == OperationKind::Prepare)
        .count();
    assert_eq!(prepares, 1);
    let result = result_for(&fixture, "verification_argv[0]").unwrap();
    assert!(matches!(result.result, VerificationOutcome::Inconclusive));
    let _ = std::fs::remove_dir_all(&fixture.root);
}

// ---------------------------------------------------------------------
// Evidence replay (review FIND-005): a faulted acknowledge leaves the
// run `collected` — the next pass re-derives the same evidence rows
// and must not duplicate them.
// ---------------------------------------------------------------------

#[test]
fn a_retried_acknowledge_does_not_duplicate_evidence() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("ack-retry", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    // An inconclusive outcome: Pass/Fail rows were already dedup
    // keys, this exercises the identical-row replay path.
    let evidence = verify_result(
        &verification_id,
        aid,
        &fixture.produced,
        &argv_set,
        "inconclusive",
    );

    // Pass 1: collection lands, the acknowledge mint faults — the run
    // holds durable evidence but never tombstoned.
    let (driver, factory) = ScriptedFactory::up(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-1", &evidence),
    ]);
    drive(&fixture, &drive_with(&fixture, driver.clone()));
    assert_eq!(runs(&fixture).pop().unwrap().phase, "collected");
    let rows_after_collect = fixture
        .store
        .transact(|tx| tx.verification_results(aid))
        .unwrap()
        .len();
    assert_eq!(rows_after_collect, 1);

    // Pass 2: evidence re-derives — the identical row is a replay,
    // not a second record — then the acknowledge lands.
    factory.feed(vec![acknowledged()]);
    drive(&fixture, &drive_with(&fixture, driver));
    assert_eq!(runs(&fixture).pop().unwrap().phase, "acknowledged");
    let rows = fixture
        .store
        .transact(|tx| tx.verification_results(aid))
        .unwrap();
    assert_eq!(
        rows.len(),
        1,
        "a retried record lands no duplicate evidence rows"
    );
    assert!(matches!(rows[0].result, VerificationOutcome::Inconclusive));
    let _ = std::fs::remove_dir_all(&fixture.root);
}

// ---------------------------------------------------------------------
// #667 — an acknowledge that can never land is bounded: inside the
// margin the replay is unchanged; past `deadline +
// VERIFY_ACKNOWLEDGE_BOUND_SECONDS` the run settles `lost`, mints no
// further operation, and never rewrites settled evidence.
// ---------------------------------------------------------------------

#[test]
fn an_undeliverable_acknowledge_settles_lost_at_the_bound() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("ack-bound", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    let evidence = verify_result(&verification_id, aid, &fixture.produced, &argv_set, "pass");

    // Collection lands; the script ends there so the first
    // acknowledge mint faults — the wedged state the bound exists for.
    let (driver, factory) = ScriptedFactory::up(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-1", &evidence),
    ]);
    let remote = drive_with(&fixture, driver);
    drive(&fixture, &remote);
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "collected");
    let deadline = run.deadline_unix_seconds;
    let bound = deadline + remote_verify::VERIFY_ACKNOWLEDGE_BOUND_SECONDS;
    let sent_acks = || {
        factory
            .sent()
            .iter()
            .filter(|c| c.operation_kind == OperationKind::Acknowledge)
            .count()
    };
    // The first pass's mint reached the wire before faulting —
    // persist-before-send, unanswered.
    assert_eq!(sent_acks(), 1);
    // The recorded Pass is settled evidence — resolving the wedge
    // must never touch it.
    let settled = result_for(&fixture, "verification_argv[0]").unwrap();
    assert!(matches!(settled.result, VerificationOutcome::Pass));

    // Inside the bound the replay is unchanged: a conflict answer
    // keeps the run collected and mints another acknowledge.
    factory.feed(vec![json!({
        "status": "conflict",
        "reason": "acknowledgement_conflict",
    })]);
    drive_at(&fixture, &remote, bound - 1);
    assert_eq!(runs(&fixture).pop().unwrap().phase, "collected");
    assert_eq!(sent_acks(), 2);

    // At the bound the run settles `lost` — the note names the
    // undelivered acknowledge and no further mint reaches the wire.
    drive_at(&fixture, &remote, bound);
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "lost");
    let detail = run.detail.as_deref().unwrap();
    assert!(
        detail.contains("acknowledgement could not be delivered within the bound"),
        "the lost note names the undelivered acknowledge: {detail}"
    );
    assert_eq!(sent_acks(), 2, "no acknowledge mints past the bound");
    // `lost` is terminal — the live enumeration drops it — and the
    // settled Pass row is byte-identical.
    assert!(
        fixture
            .store
            .transact(|tx| tx.live_verification_runs())
            .unwrap()
            .is_empty()
    );
    let after = result_for(&fixture, "verification_argv[0]").unwrap();
    assert_eq!(after.id, settled.id);
    assert_eq!(after.result, settled.result);
    assert_eq!(after.environment_digest, settled.environment_digest);
    assert_eq!(after.output, settled.output);

    // A later pass sends nothing — every requirement is settled so
    // no fresh attempt mints either.
    drive_at(&fixture, &remote, bound + 600);
    assert_eq!(factory.sent().len(), 6);
    let _ = std::fs::remove_dir_all(&fixture.root);
}

#[test]
fn a_lost_collection_marks_unsettled_requirements_inconclusive() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("ack-lost-marker", argv_set.clone(), vec![]);
    // A body that can never parse: the run wedges `collected` on the
    // durable evidence fault, and the bound still settles it `lost`
    // with the bounded terminated-unproven marker — the wedge is
    // operator-visible, never silently absorbed.
    let evidence = b"not a verify result".to_vec();
    let (driver, _factory) = ScriptedFactory::up(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-1", &evidence),
    ]);
    let remote = drive_with(&fixture, driver);
    drive(&fixture, &remote);
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "collected");
    let bound = run.deadline_unix_seconds + remote_verify::VERIFY_ACKNOWLEDGE_BOUND_SECONDS;

    drive_at(&fixture, &remote, bound);
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "lost");
    let row = result_for(&fixture, "verification_argv[0]").unwrap();
    assert!(matches!(row.result, VerificationOutcome::Inconclusive));
    assert_eq!(
        row.environment_digest,
        handoff::placement_bound_marker(EXECUTOR)
    );
    assert!(row.output.contains("terminated unproven"));
    let _ = std::fs::remove_dir_all(&fixture.root);
}

// ---------------------------------------------------------------------
// Placement pin on the mint path (INV-010, shadow verdict F1): the
// drive answers to the executor the row pinned — a config reload
// naming another endpoint leaves every run pending, never mints under
// the reloaded one.
// ---------------------------------------------------------------------

#[test]
fn a_reloaded_endpoint_never_retargets_the_pin() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("reloaded", argv_set.clone(), vec![]);

    // Fresh artifact, executor-b drive: the pin never lets the
    // reloaded endpoint open a session, let alone mint an attempt.
    let (driver_b, factory_b) = ScriptedFactory::up(vec![prepared()]);
    drive(
        &fixture,
        &drive_with_endpoint(&fixture, driver_b, "executor-b"),
    );
    assert!(
        runs(&fixture).is_empty(),
        "no attempt mints under a foreign endpoint"
    );
    assert_eq!(
        factory_b.opens(),
        0,
        "no session opens toward the foreign endpoint"
    );

    // The pinned executor runs to a refused terminal on executor-a.
    let (driver_a, factory_a) = ScriptedFactory::up(vec![json!({
        "status": "refused",
        "reason": "capability_missing",
    })]);
    drive(&fixture, &drive_with(&fixture, driver_a));
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "refused");
    assert_eq!(run.endpoint_id, EXECUTOR);
    assert_eq!(factory_a.opens(), 1);

    // A reload to executor-b leaves even the terminal row untouched —
    // no fresh attempt binds the reloaded endpoint.
    let (driver_b2, factory_b2) = ScriptedFactory::up(vec![]);
    drive(
        &fixture,
        &drive_with_endpoint(&fixture, driver_b2, "executor-b"),
    );
    assert_eq!(
        runs(&fixture).len(),
        1,
        "no second attempt mints under the reloaded endpoint"
    );
    assert_eq!(factory_b2.opens(), 0);
    let _ = std::fs::remove_dir_all(&fixture.root);
}

// ---------------------------------------------------------------------
// Bounded material (INV-006, shadow verdict F2): a declaration the
// wire schema can never validate stays pending — no session, no run —
// and a spent request deadline mints a terminal refused run with
// bounded markers instead of faulting the pass.
// ---------------------------------------------------------------------

#[test]
fn a_declaration_outside_the_wire_bounds_is_refused() {
    let assert_refused = |fixture: &Fixture| {
        let run = runs(fixture).pop().expect("a run row exists");
        assert_eq!(run.phase, "refused");
        let detail = run.detail.as_deref().unwrap();
        assert!(
            detail.contains("\"deterministic_refusal\":true"),
            "an unvalidatable declaration is durable knowledge: {detail}"
        );
        let marker = handoff::placement_bound_marker(EXECUTOR);
        let result = result_for(fixture, "verification_argv[0]").unwrap();
        assert!(matches!(result.result, VerificationOutcome::Inconclusive));
        assert_eq!(result.environment_digest, marker);
        assert!(
            result.output.contains("terminated unproven"),
            "the bounded marker output: {}",
            result.output
        );
    };

    // An argv element over the string bound.
    let fixture_long = fixture("decl-long", vec![vec!["x".repeat(4097)]], vec![]);
    let (driver, factory) = ScriptedFactory::up(vec![prepared()]);
    drive(&fixture_long, &drive_with(&fixture_long, driver.clone()));
    assert_refused(&fixture_long);
    // The refusal is deterministic — a second pass mints nothing,
    // opens no session, and duplicates no evidence row.
    drive(&fixture_long, &drive_with(&fixture_long, driver.clone()));
    assert_eq!(runs(&fixture_long).len(), 1);
    assert_eq!(factory.opens(), 1);
    let rows = fixture_long
        .store
        .transact(|tx| tx.verification_results(&fixture_long.handoff.artifact_id))
        .unwrap();
    assert_eq!(rows.len(), 1, "no duplicate marker rows");
    let _ = std::fs::remove_dir_all(&fixture_long.root);

    // An argv over the element bound.
    let fixture_many = fixture(
        "decl-many",
        vec![(0..65).map(|i| format!("arg{i}")).collect()],
        vec![],
    );
    let (driver2, _factory2) = ScriptedFactory::up(vec![prepared()]);
    drive(&fixture_many, &drive_with(&fixture_many, driver2));
    assert_refused(&fixture_many);
    let _ = std::fs::remove_dir_all(&fixture_many.root);
}

#[test]
fn an_oversized_task_body_is_refused_before_staging() {
    // Every element is inside the shape bounds, but the canonical
    // task body exceeds MAX_VERIFY_TASK_BYTES — the prepare frame
    // could never carry it inline, so the mint lands a deterministic
    // refusal instead of a bound run faulting on send every pass.
    let args: Vec<String> = (0..40)
        .map(|i| format!("arg{i}-{}", "x".repeat(3960)))
        .collect();
    let fixture = fixture("huge-task", vec![args.clone(), args], vec![]);
    let (driver, factory) = ScriptedFactory::up(vec![prepared()]);
    drive(&fixture, &drive_with(&fixture, driver.clone()));
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "refused");
    assert!(
        run.detail
            .as_deref()
            .unwrap()
            .contains("\"deterministic_refusal\":true"),
        "an unsendable task is durable knowledge"
    );
    let marker = handoff::placement_bound_marker(EXECUTOR);
    let result = result_for(&fixture, "verification_argv[0]").unwrap();
    assert!(matches!(result.result, VerificationOutcome::Inconclusive));
    assert_eq!(result.environment_digest, marker);
    // A second pass mints nothing, opens no session, duplicates no row.
    drive(&fixture, &drive_with(&fixture, driver.clone()));
    assert_eq!(runs(&fixture).len(), 1);
    assert_eq!(factory.opens(), 1);
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// #743 regression — verify-156/157 (inv-453): a wire deadline the
/// earlier bound-chain consumption already spent clamps the
/// per-command bound to zero at mint. The refusal must classify the
/// bound honestly — `verify_task.unsatisfiable` naming
/// `per_command_timeout_ms` and the elapsed deadline — never the
/// wire-shape class `verify_task.invalid` a forged body answers to.
#[test]
fn a_spent_deadline_records_a_bounded_refusal() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("spent-deadline", argv_set.clone(), vec![]);
    // The wire deadline already passed: the per-command bound clamps
    // to zero and no validator accepts the task — the drive records
    // the bounded refusal instead of faulting the sweep pass.
    save_v2_body(&fixture, NOW - 10);

    let (driver, factory) = ScriptedFactory::up(vec![]);
    drive(&fixture, &drive_with(&fixture, driver.clone()));
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "refused");
    let detail = run.detail.as_deref().unwrap();
    assert!(
        detail.contains("\"deterministic_refusal\":true"),
        "a spent deadline is durable knowledge, not a retryable fault: {detail}"
    );
    let marker = handoff::placement_bound_marker(EXECUTOR);
    let result = result_for(&fixture, "verification_argv[0]").unwrap();
    assert!(matches!(result.result, VerificationOutcome::Inconclusive));
    assert_eq!(result.environment_digest, marker);
    assert!(
        result.output.contains("terminated unproven"),
        "the bounded marker output: {}",
        result.output
    );
    // The refusal names its honest class and the offending bound —
    // never `verify_task.invalid`, which a coordinator-produced task
    // can only reach through a spent bound, not a shape violation.
    assert!(
        result.output.contains("verify_task.unsatisfiable"),
        "the refusal class names the unsatisfiable bound: {}",
        result.output
    );
    assert!(
        result.output.contains("per_command_timeout_ms"),
        "the refusal names the offending bound: {}",
        result.output
    );
    assert!(
        result.output.contains(&(NOW - 10).to_string()),
        "the refusal names the elapsed deadline input: {}",
        result.output
    );
    assert!(
        !result.output.contains("verify_task.invalid"),
        "a spent bound is not a wire-shape violation: {}",
        result.output
    );

    // The refusal is deterministic — a second pass mints no attempt,
    // opens no session, and duplicates no evidence row.
    drive(&fixture, &drive_with(&fixture, driver.clone()));
    assert_eq!(runs(&fixture).len(), 1);
    assert_eq!(factory.opens(), 1, "only the first pass's session exists");
    let rows = fixture
        .store
        .transact(|tx| tx.verification_results(&fixture.handoff.artifact_id))
        .unwrap();
    assert_eq!(rows.len(), 1, "no duplicate marker rows");
    let _ = std::fs::remove_dir_all(&fixture.root);
}

// =====================================================================
// #658 — staged inputs past the inline `MAX_COMMAND_BYTES` frame ride
// the §6 `ExecutorTransferV1` legs; a `verify/...` request id carries
// `/`, so its collection identity is the derived `col-<digest>` token
// both peers compute. The collection side pulls over the same legs
// when the inline receipt cannot carry the evidence.
// =====================================================================

/// A produced tree the exported bundle cannot deflate below the
/// inline prepare bound — ~1.4 MiB of incompressible content.
const BIG_FILL: usize = 1400 * 1024;

/// The `transfer` phases one command kind sent, in wire order.
fn transfer_phases(sent: &[ExecutorCommandV1], kind: OperationKind) -> Vec<String> {
    sent.iter()
        .filter(|c| c.operation_kind == kind)
        .map(|c| {
            c.payload["transfer"]["phase"]
                .as_str()
                .unwrap_or_default()
                .to_string()
        })
        .collect()
}

#[test]
fn an_inline_prepare_stays_the_inline_wire_shape() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("inline-shape", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    let evidence = verify_result(&verification_id, aid, &fixture.produced, &argv_set, "pass");
    let (driver, factory) = ScriptedFactory::up(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-1", &evidence),
        acknowledged(),
    ]);
    drive(&fixture, &drive_with(&fixture, driver));
    let sent = factory.sent();
    let prepare = sent.first().expect("the prepare command");
    assert!(
        prepare.payload.get("transfer").is_none(),
        "an in-bound prepare carries no transfer member"
    );
    assert!(
        prepare.payload["items"]
            .as_array()
            .is_some_and(|i| !i.is_empty()),
        "the inline prepare carries its staged items"
    );
    assert_eq!(runs(&fixture).pop().unwrap().phase, "acknowledged");
}

#[test]
fn an_overbound_prepare_rides_the_chunked_transfer() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture_filled("chunked-prepare", argv_set.clone(), vec![], BIG_FILL);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    let evidence = verify_result(&verification_id, aid, &fixture.produced, &argv_set, "pass");
    let transfer_id = input_transfer_id(&verification_id);
    let (driver, factory) = ScriptedFactory::capable(
        vec![
            // declare, one answered chunk per declared item, finalize.
            transfer_pending(&transfer_id, 0),
            transfer_pending(&transfer_id, u64::MAX / 2),
            transfer_pending(&transfer_id, u64::MAX / 2),
            prepared(),
            started(),
            stopped(INCARNATION),
            collected("col-x", &evidence),
            acknowledged(),
        ],
        vec![
            "artifact_verification",
            "chunked_prepare",
            "chunked_collect",
        ],
    );
    drive(&fixture, &drive_with(&fixture, driver));

    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "acknowledged", "{run:?}");

    let sent = factory.sent();
    let phases = transfer_phases(&sent, OperationKind::Prepare);
    assert_eq!(phases, vec!["declare", "chunk", "chunk", "finalize"]);
    // The declare leg names the derived collection identity — the raw
    // `verify/...` request id can never seal inside the transfer-id
    // grammar.
    let declare = sent
        .iter()
        .find(|c| c.payload["transfer"]["phase"] == "declare")
        .unwrap();
    let manifest = &declare.payload["transfer"]["manifest"];
    assert_eq!(
        manifest["transfer_id"].as_str().unwrap(),
        input_transfer_id(&verification_id)
    );
    assert_eq!(
        manifest["collection_id"].as_str().unwrap(),
        request_collection_id(&verification_id)
    );
    assert!(
        manifest["collection_id"]
            .as_str()
            .unwrap()
            .starts_with("col-"),
        "the verify identity derives a col- token: {manifest}"
    );
    for command in sent
        .iter()
        .filter(|c| c.operation_kind == OperationKind::Prepare)
    {
        assert!(
            command.payload.get("items").is_none(),
            "a transfer leg carries no inline items member"
        );
    }
    // The staged task still seals the verify request: every command's
    // digest binding names the task body the finalize committed.
    assert_eq!(sent[0].request_id, verification_id);
    let result = result_for(&fixture, "verification_argv[0]").unwrap();
    assert!(matches!(result.result, VerificationOutcome::Pass));
}

#[test]
fn a_faulted_chunked_prepare_resumes_the_journaled_position() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture_filled("chunked-resume", argv_set.clone(), vec![], BIG_FILL);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    let evidence = verify_result(&verification_id, aid, &fixture.produced, &argv_set, "pass");
    let transfer_id = input_transfer_id(&verification_id);
    let (driver, factory) = ScriptedFactory::capable(
        // declare + the request item's chunk land; the bundle's first
        // chunk answers then the wire goes silent mid-sequence.
        vec![
            transfer_pending(&transfer_id, 0),
            transfer_pending(&transfer_id, u64::MAX / 2),
            transfer_pending(&transfer_id, 384 * 1024),
        ],
        vec![
            "artifact_verification",
            "chunked_prepare",
            "chunked_collect",
        ],
    );
    drive(&fixture, &drive_with(&fixture, driver.clone()));
    let first = factory.sent();
    assert_eq!(
        transfer_phases(&first, OperationKind::Prepare),
        vec!["declare", "chunk", "chunk", "chunk"],
        "declare, the request chunk, one bundle chunk, then the minted leg the fault ate"
    );
    assert_eq!(runs(&fixture).pop().unwrap().phase, "bound");

    // The next pass re-declares and resumes the bundle item at the
    // position the endpoint journaled — 384 KiB, never a resend of
    // the landed request item or the first bundle slice.
    factory.feed(vec![
        transfer_pending(&transfer_id, 384 * 1024),
        transfer_pending(&transfer_id, u64::MAX / 2),
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-x", &evidence),
        acknowledged(),
    ]);
    drive(&fixture, &drive_with(&fixture, driver));
    let second: Vec<ExecutorCommandV1> = factory.sent().into_iter().skip(first.len()).collect();
    let phases = transfer_phases(&second, OperationKind::Prepare);
    assert_eq!(phases, vec!["declare", "chunk", "finalize"], "{phases:?}");
    let resumed = second
        .iter()
        .find(|c| c.payload["transfer"]["phase"] == "chunk")
        .unwrap();
    let chunk = &resumed.payload["transfer"]["chunk"];
    assert_eq!(chunk["item_id"].as_str().unwrap(), "source-bundle");
    assert_eq!(chunk["offset"].as_u64().unwrap(), 384 * 1024);
    assert_eq!(runs(&fixture).pop().unwrap().phase, "acknowledged");
}

#[test]
fn an_overbound_prepare_without_the_capability_refuses() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture_filled("chunked-nocap", argv_set.clone(), vec![], BIG_FILL);
    // The endpoint never declared `chunked_prepare` — the over-bound
    // staged input refuses before a single leg mints: the same
    // terminal verdict the inline bound itself was, never a wire
    // shape the endpoint cannot answer.
    let (driver, factory) = ScriptedFactory::capable(vec![], vec!["artifact_verification"]);
    drive(&fixture, &drive_with(&fixture, driver));
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "refused", "{run:?}");
    assert!(
        factory.sent().is_empty(),
        "no operation mints against an endpoint that cannot answer it"
    );
    let marker = handoff::placement_bound_marker(EXECUTOR);
    let result = result_for(&fixture, "verification_argv[0]").unwrap();
    assert!(matches!(result.result, VerificationOutcome::Inconclusive));
    assert_eq!(result.environment_digest, marker);
}

// =====================================================================
// #738: staging time is priced separately from the verify window —
// the minted deadline covers staging + verify, and `bound` refuses
// against the coordinator-side staging bound sealed in the run's
// detail (`prepared` waits on the endpoint slot under the run
// deadline).
// =====================================================================

/// #738 regression — the production refusal: run
/// `verify/inv-454/artifact.json` (execution e-2159) refused with
/// "verification deadline elapsed before the remote run started"
/// after a ~13 MB source bundle's chunked staging consumed the whole
/// window the single deadline covered. With the staging budget
/// minted separately, the same shape holds `prepared` past the old
/// deadline and still reaches `started`.
#[test]
fn staging_past_the_verify_window_still_starts_the_remote_run() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    // The production identity: staged bytes that price a staging
    // window past `timeout*argv + margin` — the old single deadline.
    let fixture = fixture_shaped(
        "e2159",
        argv_set.clone(),
        vec![],
        BIG_FILL,
        "inv-454",
        "artifact.json",
    );
    let aid = &fixture.handoff.artifact_id;
    assert_eq!(aid, "inv-454/artifact.json");
    let verification_id = format!("verify/{aid}");
    let evidence = verify_result(&verification_id, aid, &fixture.produced, &argv_set, "pass");
    let transfer_id = input_transfer_id(&verification_id);
    let (driver, factory) = ScriptedFactory::capable(
        // The transfer legs all answer; the wire then goes silent —
        // the run parks `prepared` with the start leg unanswered.
        vec![
            transfer_pending(&transfer_id, 0),
            transfer_pending(&transfer_id, u64::MAX / 2),
            transfer_pending(&transfer_id, u64::MAX / 2),
            prepared(),
        ],
        vec![
            "artifact_verification",
            "chunked_prepare",
            "chunked_collect",
        ],
    );
    let remote = drive_with(&fixture, driver);
    drive_at(&fixture, &remote, NOW);
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "prepared", "{run:?}");

    // The minted budget split: the staging bound is its own window
    // and the row deadline is staging + the verify window — the
    // wire request carries no deadline in this fixture.
    let (timeout, _cap) = handoff::verification_bounds(&fixture.store, aid, NOW).unwrap();
    let verify_seconds = timeout.as_secs() as i64 * argv_set.len() as i64 + 120;
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    let prepare_deadline = detail["prepare_deadline_unix_seconds"]
        .as_i64()
        .expect("the staging bound seals on the run detail");
    assert!(
        prepare_deadline > NOW + verify_seconds,
        "the staged bytes price a staging window past the old single deadline: \
         prepare_deadline={prepare_deadline} mint={NOW} verify_window={verify_seconds}"
    );
    assert_eq!(
        run.deadline_unix_seconds,
        prepare_deadline + verify_seconds,
        "the run deadline is staging plus the verify window"
    );
    // The endpoint is launched under the same deadline the row seals.
    let sent = factory.sent();
    let declare = sent
        .iter()
        .find(|c| c.payload["transfer"]["phase"] == "declare")
        .expect("the declare leg carries the launch config");
    assert_eq!(
        declare.payload["launch_config"]["deadline_unix_seconds"].as_i64(),
        Some(run.deadline_unix_seconds)
    );

    // The clock the production refusal consumed: past the old single
    // deadline but inside the staging bound — under the pre-#738
    // shape this pass refused "verification deadline elapsed before
    // the remote run started".
    factory.feed(vec![
        started(),
        stopped(INCARNATION),
        collected("col-x", &evidence),
        acknowledged(),
    ]);
    drive_at(&fixture, &remote, NOW + verify_seconds + 1);

    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(
        run.phase, "acknowledged",
        "staging that outlives the verify window no longer spends it: {run:?}"
    );
    let result = result_for(&fixture, "verification_argv[0]").unwrap();
    assert!(matches!(result.result, VerificationOutcome::Pass));
}

/// #760 regression — the production defect: an adopted head has no
/// producing invocation, so `artifact_handoff` yields no row and the
/// bound lookup fell through to the 300 s v1 class —
/// `verify/adopted/w-143/…` runs minted `timeout_ms: 300000` and a
/// real `npm test` could never finish, leaving the requirement
/// `inconclusive` forever. The adopted provenance row is the
/// subject's own coordinator-recorded trusted declaration, so the
/// minted task carries the approved v2 class (30 min / 8 MiB). An
/// adopted subject has no wire request deadline, so nothing clamps
/// the bound — the run still seals staging plus the verify window.
#[test]
fn an_adopted_head_mints_the_v2_remote_verify_bound() {
    let argv_set = vec![vec!["npm".to_string(), "test".to_string()]];
    let fixture = fixture("adopted-bound", argv_set.clone(), vec![]);

    // The coordinator-recorded provenance row over the produced
    // commit — remote-pinned, with no handoff row and no request
    // body behind it (#382/#664).
    let aid = format!("adopted/{}/{}", fixture.seed.work_id.0, fixture.produced);
    let ws_dir = fixture
        .layout
        .workspace_root
        .join(format!("ws-{}", fixture.seed.work_id.0));
    git(
        &ws_dir,
        &[
            "push",
            fixture.layout.repository.to_str().unwrap(),
            &format!("{}:{}", fixture.produced, artifact_ref(&aid)),
        ],
    );
    let artifact = AdoptedArtifact {
        artifact_id: aid.clone(),
        work_id: fixture.seed.work_id.clone(),
        produced: fixture.produced.clone(),
        base: fixture.base.clone(),
        verification_placement: Some(VerificationPlacement {
            target: PlacementTarget::Remote,
            executor: EXECUTOR.into(),
        }),
        manifest_digest: "cd".repeat(32),
        recorded_seq: 0,
    };
    fixture
        .store
        .transact(|tx| {
            let mut row = artifact.clone();
            row.recorded_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertAdoptedArtifact { artifact: row })
        })
        .unwrap();
    assert!(
        fixture
            .store
            .transact(|tx| tx.artifact_handoff(&aid))
            .unwrap()
            .is_none(),
        "the adopted subject carries no handoff row — the #760 fall-through"
    );

    // The adopted subject's wire repository is the Work's recorded
    // binding, and the collected evidence binds against it.
    let repository = HandoffRepository {
        host: "fixture".into(),
        repository: "repo".into(),
    };
    let verification_id = format!("verify/{aid}");
    let evidence = verify_result_with_env(
        &verification_id,
        &aid,
        &fixture.produced,
        &argv_set,
        "pass",
        VerifyEnvironmentReport {
            profile_id: FIXTURE_ISOLATION_PROFILE_ID.into(),
            enforcement: "hygiene".into(),
            egress_hosts: vec![],
            toolchain_digest: None,
            cache_digests: vec![],
            writable_paths: vec![],
            dependency_mounts: vec![],
        },
        repository.clone(),
    );
    let (driver, factory) = ScriptedFactory::up(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-1", &evidence),
        acknowledged(),
    ]);
    let remote = drive_with(&fixture, driver);
    remote_verify::drive(
        &fixture.store,
        &fixture.layout,
        &remote,
        &VerifySubject::Adopted(artifact),
        &VerifySpec {
            verification_argv: argv_set.clone(),
            verification_egress_hosts: vec![],
            verification_writable_paths: vec![],
        },
        &HashMap::new(),
        NOW,
    )
    .unwrap();

    // The staged task carries the approved v2 class — the production
    // run's `timeout_ms: 300000` is now the 30 min / 8 MiB profile.
    let sent = factory.sent();
    let items = sent[0].payload["items"].as_array().unwrap();
    let task_item = items.iter().find(|i| i["item_id"] == "request").unwrap();
    let task = VerifyTaskV1::parse(&decode_b64(task_item["data_b64"].as_str().unwrap())).unwrap();
    assert_eq!(task.bounds.per_command_timeout_ms, 30 * 60 * 1000);
    assert_eq!(task.bounds.output_cap_bytes, 8 * 1024 * 1024);
    assert_eq!(
        task.repository, repository,
        "the adopted task declares the Work's bound repository"
    );

    // The sealed run deadline stays finite: the staging bound plus
    // the v2 verify window — with no wire request deadline there is
    // nothing to clamp it from above.
    let mut adopted_runs = fixture
        .store
        .transact(|tx| tx.verification_runs_for_artifact(&aid))
        .unwrap();
    adopted_runs.sort_by_key(|r| r.updated_seq);
    let run = adopted_runs.pop().expect("the adopted run row exists");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(detail["timeout_ms"].as_u64(), Some(30 * 60 * 1000));
    let (timeout, _cap) = handoff::verification_bounds(&fixture.store, &aid, NOW).unwrap();
    let verify_seconds = timeout.as_secs() as i64 * argv_set.len() as i64 + 120;
    assert_eq!(
        run.deadline_unix_seconds,
        detail["prepare_deadline_unix_seconds"]
            .as_i64()
            .expect("the staging bound seals on the run detail")
            + verify_seconds,
        "the run deadline seals staging plus the v2 verify window"
    );
    assert_eq!(run.phase, "acknowledged", "{run:?}");

    // The produced-head fixture with no stored request body keeps
    // the recorded v1 class — the widened bound never leaks sideways.
    let (v1_timeout, v1_cap) =
        handoff::verification_bounds(&fixture.store, &fixture.handoff.artifact_id, NOW).unwrap();
    assert_eq!(v1_timeout.as_secs(), 300);
    assert_eq!(v1_cap, 64 * 1024);

    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// #738: the staging bound is a real bound — a `bound` run whose
/// minted staging window elapses with the prepare unanswered refuses
/// with the staging note, retryably (`deterministic_refusal` stays
/// false), and the next pass mints a fresh attempt under its own
/// verification identity.
#[test]
fn a_staging_deadline_elapsed_refuses_retryably() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("staging-bound", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    // A wire that opens sessions but never answers a command.
    let (driver, factory) = ScriptedFactory::up(vec![]);
    let remote = drive_with(&fixture, driver);
    drive_at(&fixture, &remote, NOW);
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "bound", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    let prepare_deadline = detail["prepare_deadline_unix_seconds"]
        .as_i64()
        .expect("the staging bound seals on the run detail");
    assert!(
        prepare_deadline < run.deadline_unix_seconds,
        "the staging bound sits strictly inside the run deadline"
    );

    // The wire stays silent past the staging bound — still inside
    // the run deadline, so under the pre-#738 single deadline this
    // run would have kept waiting on the endpoint. The refusal is
    // the staging note, and the requirement's Inconclusive row names
    // the bound executor.
    drive_at(&fixture, &remote, prepare_deadline);
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "refused", "{run:?}");
    let detail = run.detail.clone().unwrap();
    assert!(
        detail.contains("verification staging deadline elapsed before the remote run started"),
        "the staging refusal names its bound: {detail}"
    );
    assert!(
        !detail.contains("\"deterministic_refusal\":true"),
        "a spent staging window is retryable, not a deterministic verdict: {detail}"
    );
    let result = result_for(&fixture, "verification_argv[0]").unwrap();
    assert!(matches!(result.result, VerificationOutcome::Inconclusive));
    assert_eq!(
        result.environment_digest,
        handoff::placement_bound_marker(EXECUTOR)
    );
    assert!(result.output.contains("staging deadline"));
    assert_eq!(
        factory.sent().len(),
        1,
        "the staging refusal mints no further wire traffic"
    );

    // Retryable: the next pass mints a fresh attempt under its own
    // verification identity, bounded like every other retry.
    drive_at(&fixture, &remote, prepare_deadline + 1);
    let all = runs(&fixture);
    assert_eq!(all.len(), 2, "a fresh attempt mints");
    assert_eq!(all[1].verification_id, format!("verify/{aid}/1"));
    assert_eq!(all[1].phase, "bound", "{:?}", all[1]);
}

/// #738: a run row minted before the split carries no
/// `prepare_deadline_unix_seconds` — the sealed row deadline stands
/// in for the staging bound, so an in-flight run across the upgrade
/// keeps exactly the anti-wedge bound it minted under.
#[test]
fn a_pre_split_run_row_keeps_the_sealed_deadline_guard() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("pre-split", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    // A `prepared` row minted under the pre-split build: no detail,
    // the row deadline covering every phase.
    let run = run_row(aid, EXECUTOR, INCARNATION, "prepared");
    fixture
        .store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            let mut row = run.clone();
            row.updated_seq = seq;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })
        })
        .unwrap();
    let (driver, _factory) = ScriptedFactory::up(vec![]);
    let remote = drive_with(&fixture, driver);

    // Inside the sealed window the drive keeps working the run.
    drive_at(&fixture, &remote, run.deadline_unix_seconds - 1);
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "prepared", "{run:?}");

    // At the sealed deadline the run refuses — the bound is the row's
    // own deadline, unchanged. The first pass spent a start ordinal
    // on a faulted send, so the refusal cannot claim the remote never
    // started: the note names the deadline alone and the row stays
    // attempt-consuming (#726).
    drive_at(&fixture, &remote, NOW + 3600);
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "refused", "{run:?}");
    let detail = run.detail.clone().unwrap();
    assert!(
        detail.contains("verification deadline elapsed"),
        "the pre-split row keeps its sealed deadline refusal: {detail}"
    );
    assert!(
        !run.refused_before_remote_start(),
        "a spent start keeps the refusal attempt-consuming: {detail}"
    );
}

/// #738 (review): the staging bound gates the `bound` phase only —
/// once the transfer lands, `prepared` waits on the endpoint's
/// execution slot under the run deadline. A run parked `prepared`
/// past its staging bound (a busy peer holding the slot, or a start
/// leg still unanswered) keeps working instead of refusing inside
/// the verify window.
#[test]
fn a_prepared_run_past_the_staging_bound_still_waits_on_the_slot() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("prepared-slot-wait", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    let evidence = verify_result(&verification_id, aid, &fixture.produced, &argv_set, "pass");
    // The prepare leg lands and the wire goes quiet — the run parks
    // `prepared` with the start leg unanswered.
    let (driver, factory) = ScriptedFactory::up(vec![prepared()]);
    let remote = drive_with(&fixture, driver);
    drive_at(&fixture, &remote, NOW);
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "prepared", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    let prepare_deadline = detail["prepare_deadline_unix_seconds"]
        .as_i64()
        .expect("the staging bound seals on the run detail");
    assert!(
        prepare_deadline < run.deadline_unix_seconds,
        "the staging bound sits strictly inside the run deadline"
    );

    // Past the staging bound but inside the run deadline — the slot
    // wait is bounded by the verify window's own deadline, not the
    // transfer's. The start leg answers and the run completes.
    factory.feed(vec![
        started(),
        stopped(INCARNATION),
        collected("col-x", &evidence),
        acknowledged(),
    ]);
    drive_at(&fixture, &remote, prepare_deadline + 1);

    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(
        run.phase, "acknowledged",
        "a parked `prepared` run outlives its staging bound: {run:?}"
    );
    let result = result_for(&fixture, "verification_argv[0]").unwrap();
    assert!(matches!(result.result, VerificationOutcome::Pass));
}

/// Bounded concurrent invocations (#696): the slot probe the drive
/// runs before minting a start counts possibly-live holders against
/// the bound endpoint's sealed `max_concurrent_invocations` — one
/// possibly-live worker peer holding one of two slots leaves the run's
/// own slot free, and the drive completes instead of recording a
/// `slot_busy` deferral.
#[test]
fn a_verify_run_shares_the_bounded_slot_with_a_worker_peer() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("shared-slot", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    let evidence = verify_result(&verification_id, aid, &fixture.produced, &argv_set, "pass");
    // One possibly-live worker peer already holds a slot on the same
    // endpoint under the bound incarnation.
    seed_slot_holder(&fixture, EXECUTOR, "held-peer", INCARNATION);
    let (driver, _factory) = ScriptedFactory::up(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-x", &evidence),
        acknowledged(),
    ]);
    let remote = drive_with_bounded_endpoint(&fixture, driver, EXECUTOR, 2);

    drive_at(&fixture, &remote, NOW);

    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(
        run.phase, "acknowledged",
        "one free slot under the bound admits the run's start: {run:?}"
    );
    let result = result_for(&fixture, "verification_argv[0]").unwrap();
    assert!(matches!(result.result, VerificationOutcome::Pass));
    assert!(
        !result.environment_digest.contains("deferred"),
        "no deferral marker was recorded: {result:?}"
    );
}

/// The same probe still parks the run once every slot the bound
/// admits is held: two possibly-live worker peers saturate a
/// `max_concurrent_invocations = 2` endpoint, and the run keeps its
/// recoverable `slot_busy` wait under the verify deadline (#696).
#[test]
fn a_saturated_bounded_endpoint_parks_the_verify_run() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("sat-slot", argv_set.clone(), vec![]);
    for holder in ["held-a", "held-b"] {
        seed_slot_holder(&fixture, EXECUTOR, holder, INCARNATION);
    }
    let (driver, _factory) = ScriptedFactory::up(vec![prepared()]);
    let remote = drive_with_bounded_endpoint(&fixture, driver, EXECUTOR, 2);

    drive_at(&fixture, &remote, NOW);

    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(
        run.phase, "prepared",
        "the saturated endpoint parks the run at the start mint: {run:?}"
    );
    let result = result_for(&fixture, "verification_argv[0]").expect("a marker row");
    assert_eq!(result.result, VerificationOutcome::Inconclusive);
    assert!(
        result.environment_digest.contains("deferred:slot_busy"),
        "the wait records the slot_busy deferral marker: {result:?}"
    );
}

/// The probe gates only a run that has not yet spent a start op —
/// once one is recorded the run's own endpoint record may sit
/// `live_unknown`, which every peer's probe already counts as a held
/// slot, so waiting on the probe would wait on itself: the
/// fresh-ordinal resend is a second start ID for the same Invocation
/// and the wire's fresh verdict is what resolves the record (the same
/// recorded-start bypass the worker dispatch path takes, #756). A
/// saturated single-slot endpoint must not park such a run.
#[test]
fn a_recorded_start_bypasses_the_slot_probe() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("spent-start-bypass", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    let evidence = verify_result(&verification_id, aid, &fixture.produced, &argv_set, "pass");
    // First pass: prepare lands, the start meets slot saturation —
    // the run stays `prepared` with one start op spent.
    let (driver, factory) = ScriptedFactory::up(vec![prepared(), refused_slot_saturation()]);
    let remote = drive_with(&fixture, driver);
    drive_at(&fixture, &remote, NOW);
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "prepared", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(detail["op_counts"]["start"], json!(1));

    // A peer then occupies the only slot — every later probe reads
    // busy, yet the recorded start resends rather than defers.
    seed_slot_holder(&fixture, EXECUTOR, "held-peer", INCARNATION);
    factory.feed(vec![
        started(),
        stopped(INCARNATION),
        collected("col-x", &evidence),
        acknowledged(),
    ]);
    drive_at(&fixture, &remote, NOW);

    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(
        run.phase, "acknowledged",
        "a spent start bypasses the probe and resends: {run:?}"
    );
    let result = result_for(&fixture, "verification_argv[0]").unwrap();
    assert!(matches!(result.result, VerificationOutcome::Pass));
    assert!(
        !result.environment_digest.contains("deferred"),
        "no deferral marker was recorded: {result:?}"
    );
}

/// The probe's admission bound is the run's mint-time seal, not the
/// drive's live descriptor: a run minted under bound 2 keeps probing
/// under 2 after a config reload narrows the descriptor to 1 — the
/// sealed-binding rule `limits` already follows (#670, #696).
#[test]
fn a_resumed_run_probes_under_its_sealed_bound() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("sealed-slot-bound", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    let evidence = verify_result(&verification_id, aid, &fixture.produced, &argv_set, "pass");
    // The run mints under a bound-2 descriptor and parks `prepared`.
    let (driver, factory) = ScriptedFactory::up(vec![prepared()]);
    let remote = drive_with_bounded_endpoint(&fixture, driver.clone(), EXECUTOR, 2);
    drive_at(&fixture, &remote, NOW);
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "prepared", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(
        detail["max_concurrent_invocations"],
        json!(2),
        "the bound seals on the run row at mint"
    );

    // A config reload narrows the live descriptor to bound 1 and a
    // peer occupies one slot — the live bound would defer, the sealed
    // bound admits.
    let remote = drive_with_bounded_endpoint(&fixture, driver, EXECUTOR, 1);
    seed_slot_holder(&fixture, EXECUTOR, "held-peer", INCARNATION);
    factory.feed(vec![
        started(),
        stopped(INCARNATION),
        collected("col-x", &evidence),
        acknowledged(),
    ]);
    drive_at(&fixture, &remote, NOW);

    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(
        run.phase, "acknowledged",
        "the mint-time sealed bound admits over the reloaded live bound: {run:?}"
    );
    let result = result_for(&fixture, "verification_argv[0]").unwrap();
    assert!(matches!(result.result, VerificationOutcome::Pass));
    assert!(
        !result.environment_digest.contains("deferred"),
        "no deferral marker was recorded: {result:?}"
    );
}

/// A pending start attempt resends byte-for-byte — the same operation
/// id and command digest every pass — so the endpoint replays
/// admission on the one recorded operation instead of accumulating an
/// unanswered op record per saturated pass (`unreceipted_op`'s
/// verbatim-replay rule, #696 review).
#[test]
fn a_pending_start_replays_verbatim() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("pending-start-replay", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    let evidence = verify_result(&verification_id, aid, &fixture.produced, &argv_set, "pass");
    // First pass: prepare lands, the start meets slot saturation —
    // the run stays `prepared` with one start op spent and its
    // canonical bytes sealed on the run row.
    let (driver, factory) = ScriptedFactory::up(vec![prepared(), refused_slot_saturation()]);
    let remote = drive_with(&fixture, driver);
    drive_at(&fixture, &remote, NOW);
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "prepared", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(detail["op_counts"]["start"], json!(1));
    assert!(
        detail["pending_start_command_body"].is_string(),
        "the pending start's verbatim bytes seal on the run row: {detail}"
    );

    // Two more saturated passes: every start the wire sees is the
    // identical command — one operation id, one command digest — and
    // no fresh ordinal mints.
    for _ in 0..2 {
        factory.feed(vec![refused_slot_saturation()]);
        drive_at(&fixture, &remote, NOW);
    }
    let sent = factory.sent();
    let starts: Vec<&ExecutorCommandV1> = sent
        .iter()
        .filter(|c| c.operation_kind == OperationKind::Start)
        .collect();
    assert_eq!(
        starts.len(),
        3,
        "one minted start plus two verbatim resends"
    );
    for resend in &starts[1..] {
        assert_eq!(resend.operation_id, starts[0].operation_id);
        assert_eq!(resend.command_digest, starts[0].command_digest);
    }
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "prepared", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(
        detail["op_counts"]["start"],
        json!(1),
        "no fresh ordinal mints while the attempt is pending: {detail}"
    );

    // The pass the slot frees, the same verbatim command admits.
    factory.feed(vec![
        started(),
        stopped(INCARNATION),
        collected("col-x", &evidence),
        acknowledged(),
    ]);
    drive_at(&fixture, &remote, NOW);
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(
        run.phase, "acknowledged",
        "the replayed start admits once the slot frees: {run:?}"
    );
    let sent = factory.sent();
    let starts: Vec<&ExecutorCommandV1> = sent
        .iter()
        .filter(|c| c.operation_kind == OperationKind::Start)
        .collect();
    assert_eq!(starts.len(), 4, "the freeing pass resends, never mints");
    assert_eq!(starts[3].operation_id, starts[0].operation_id);
}

/// #738 (review): the staging bound is the leg spend itself — an
/// endpoint that keeps answering `pending` with a rewound
/// `next_offset` can never hold `bound` past the priced transfer
/// legs, because a single drive pass's frozen `now` cannot see the
/// wall clock legs spend inside it. The attempt refuses once the
/// ordinal ledger has spent the priced legs. The bound is
/// coordinator-side only: a leg's wire deadline is the run
/// deadline the binding authorizes — the endpoint enforces only
/// the RequestRecord deadline it seals from the launch config,
/// never an operation payload's `deadline_unix_ms`.
#[test]
fn a_rewinding_endpoint_cannot_hold_staging_past_the_priced_legs() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture_filled("rewind-staging", argv_set.clone(), vec![], BIG_FILL);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    let transfer_id = input_transfer_id(&verification_id);
    // declare plus a dozen rewinding chunk answers — more than the
    // priced leg budget the staged bytes mint (request item +
    // bundle chunks + declare/finalize + slack).
    let mut script = vec![transfer_pending(&transfer_id, 0)];
    script.extend(std::iter::repeat_n(transfer_pending(&transfer_id, 0), 12));
    let (driver, factory) = ScriptedFactory::capable(
        script,
        vec![
            "artifact_verification",
            "chunked_prepare",
            "chunked_collect",
        ],
    );
    let remote = drive_with(&fixture, driver);
    drive_at(&fixture, &remote, NOW);

    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "refused", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert!(
        detail["note"]
            .as_str()
            .is_some_and(|n| n.contains("priced transfer legs")),
        "the refusal names the spent leg bound: {detail}"
    );
    assert_ne!(
        detail["deterministic_refusal"],
        json!(true),
        "a spent leg budget is retryable, not a deterministic verdict"
    );
    let sent = factory.sent();
    let prepare_ops: Vec<_> = sent
        .iter()
        .filter(|c| c.operation_kind == OperationKind::Prepare)
        .collect();
    assert!(
        prepare_ops.len() <= 11,
        "the priced leg count caps the attempt's staging spend: {}",
        prepare_ops.len()
    );
    // Every transfer leg reports the binding's deadline on the wire —
    // the same run deadline the sealed launch config carries; the
    // staging bound never rides an operation payload.
    let run_deadline_ms = run.deadline_unix_seconds * 1000;
    for command in &prepare_ops {
        assert_eq!(
            command.payload["deadline_unix_ms"],
            json!(run_deadline_ms),
            "a transfer leg's wire deadline is the binding's run deadline"
        );
        assert_eq!(
            command.payload["launch_config"]["deadline_unix_seconds"],
            json!(run.deadline_unix_seconds),
            "the launch config keeps the run deadline"
        );
    }
}

/// #738 (review): the leg budget caps an attempt's total leg count,
/// but `drive_run` reads the staging bound once per pass — a resumed
/// `bound` pass starting just before the bound could mint its whole
/// remaining budget and hold the phase for another full window past
/// the deadline. `staging_window_legs` caps the pass to the legs that
/// can still finish inside the remaining window (the fixture's
/// per-operation bound is 120 s), and the phase guard owns the refusal.
#[test]
fn a_resumed_pass_mints_only_the_legs_that_fit_the_staging_window() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture_filled("window-cap", argv_set.clone(), vec![], BIG_FILL);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    let transfer_id = input_transfer_id(&verification_id);
    // declare answers pending; chunk legs keep rewinding so an
    // uncapped pass would keep minting until the script ran out.
    let mut script = vec![transfer_pending(&transfer_id, 0)];
    script.extend(std::iter::repeat_n(transfer_pending(&transfer_id, 0), 4));
    let (driver, factory) = ScriptedFactory::capable(
        script,
        vec![
            "artifact_verification",
            "chunked_prepare",
            "chunked_collect",
        ],
    );
    let remote = drive_with(&fixture, driver);
    drive_at(&fixture, &remote, NOW);

    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "bound", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    let prepare_deadline = detail["prepare_deadline_unix_seconds"]
        .as_i64()
        .expect("the staging bound seals on the run detail");
    let prepares = || {
        factory
            .sent()
            .iter()
            .filter(|c| c.operation_kind == OperationKind::Prepare)
            .count()
    };
    let minted_first_pass = prepares();

    // Resume 300 s before the bound: floor(300/120) = 2 legs fit the
    // remaining window — the pass mints those two, then defers even
    // though the wire still answers.
    factory.feed(std::iter::repeat_n(transfer_pending(&transfer_id, 0), 8).collect());
    drive_at(&fixture, &remote, prepare_deadline - 300);
    assert_eq!(
        prepares() - minted_first_pass,
        2,
        "the pass mints only the legs that still fit the priced window"
    );
    assert_eq!(runs(&fixture).pop().unwrap().phase, "bound");

    // Inside the last op-window: no leg may mint at all — the phase
    // stays bound for the guard's own refusal.
    let before = prepares();
    drive_at(&fixture, &remote, prepare_deadline - 1);
    assert_eq!(
        prepares(),
        before,
        "a pass that cannot finish one leg inside the window mints nothing"
    );
    assert_eq!(runs(&fixture).pop().unwrap().phase, "bound");

    // At the bound itself the phase guard issues the typed refusal.
    drive_at(&fixture, &remote, prepare_deadline);
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "refused", "{run:?}");
    let detail = run.detail.clone().unwrap();
    assert!(
        detail.contains("verification staging deadline elapsed before the remote run started"),
        "the bound refusal lands once the window is gone: {detail}"
    );
}

/// #738 (review): the priced leg budget caps an attempt's total
/// staging spend regardless of wire shape. A run on the inline
/// Prepare arm mints one leg per resumed `bound` pass — without the
/// budget check that arm never refused, so a stuck endpoint could
/// hold the phase for one bounded leg per pass forever. The staged
/// request+bundle price 8 legs; the ninth mint refuses the attempt.
#[test]
fn an_inline_prepare_cannot_outspend_the_priced_leg_budget() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("inline-leg-budget", argv_set.clone(), vec![]);
    // An empty script faults every issued op — the minted leg still
    // spends the priced budget, and the run stays `bound` for the
    // next pass's retry.
    let (driver, factory) = ScriptedFactory::up(Vec::new());
    let remote = drive_with(&fixture, driver);
    let prepares = || {
        factory
            .sent()
            .iter()
            .filter(|c| c.operation_kind == OperationKind::Prepare)
            .count()
    };
    for _ in 0..12 {
        drive_at(&fixture, &remote, NOW);
        if runs(&fixture).pop().unwrap().phase == "refused" {
            break;
        }
    }

    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "refused", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert!(
        detail["note"]
            .as_str()
            .is_some_and(|n| n.contains("priced transfer legs")),
        "the refusal names the spent leg bound: {detail}"
    );
    assert_ne!(
        detail["deterministic_refusal"],
        json!(true),
        "a spent leg budget is retryable, not a deterministic verdict"
    );
    assert_eq!(
        prepares(),
        8,
        "the two staged items price 2 chunk legs + 2 + 4 slack — the ninth mint never reaches the wire"
    );
}

// =====================================================================
// #726: a run refused before the remote run ever started — the
// `bound`/`prepared` deadline miss — is transient coordinator-side
// slowness: it frees the attempt bound and the drive keeps owing the
// bounded retry. A refusal after a start ordinal was spent keeps the
// attempt — bound honesty.
// =====================================================================

/// #726: pre-launch deadline refusals never exhaust the attempt
/// bound — the production shape (`verify/inv-451/artifact.json{,/1,/2}`)
/// minted under the #721 starvation window. The raw run-row count runs
/// past `MAX_VERIFY_ATTEMPTS` while every refusal carries
/// `refused_before_remote_start`, and the drive still mints a fresh
/// attempt on the next pass.
#[test]
fn pre_launch_deadline_refusals_free_the_attempt_bound() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("prelaunch-free", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    // A wire that opens sessions but never answers a command — every
    // attempt's staging window elapses inside `bound`.
    let (driver, _factory) = ScriptedFactory::up(vec![]);
    let remote = drive_with(&fixture, driver);

    let mut now = NOW;
    for _ in 0..MAX_VERIFY_ATTEMPTS + 1 {
        // The mint pass: a fresh attempt binds under its own identity.
        drive_at(&fixture, &remote, now);
        let run = runs(&fixture).pop().expect("a run row exists");
        assert_eq!(run.phase, "bound", "{run:?}");
        let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
        let prepare_deadline = detail["prepare_deadline_unix_seconds"]
            .as_i64()
            .expect("the staging bound seals on the run detail");
        // The refusal pass: the staging window elapses with the remote
        // run never started — transient, freed.
        drive_at(&fixture, &remote, prepare_deadline);
        let run = runs(&fixture).pop().expect("a run row exists");
        assert_eq!(run.phase, "refused", "{run:?}");
        assert!(
            run.refused_before_remote_start(),
            "a pre-launch deadline refusal is freed: {run:?}"
        );
        let result = result_for(&fixture, "verification_argv[0]").unwrap();
        assert_eq!(
            result.environment_digest,
            handoff::placement_bound_marker(EXECUTOR),
            "the freed refusal still records the executor-bound marker"
        );
        now = prepare_deadline + 1;
    }

    // MAX_VERIFY_ATTEMPTS rows deep and every one freed — the bound
    // never spent, so the next pass mints a fresh attempt under its
    // own verification identity instead of standing down.
    drive_at(&fixture, &remote, now);
    let all = runs(&fixture);
    assert_eq!(
        all.len(),
        MAX_VERIFY_ATTEMPTS + 2,
        "freed refusals never exhaust the bound: {all:?}"
    );
    let fresh = all.last().unwrap();
    assert_eq!(
        fresh.verification_id,
        format!("verify/{aid}/{}", all.len() - 1),
        "the identity ordinal still counts every row"
    );
    assert_eq!(fresh.phase, "bound", "{fresh:?}");
}

/// #726 (bound honesty): a `prepared` run whose start operation was
/// already minted when its send faulted may have started remotely —
/// its deadline refusal drops the never-started claim and stays
/// attempt-consuming.
#[test]
fn a_deadline_refusal_after_a_spent_start_stays_attempt_consuming() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("spent-start", argv_set.clone(), vec![]);
    // The prepare answers, then the wire faults the start leg — the
    // ordinal is spent and persisted before send, so whether the
    // endpoint began the run is unknowable.
    let (driver, _factory) = ScriptedFactory::up(vec![prepared()]);
    let remote = drive_with(&fixture, driver);
    drive_at(&fixture, &remote, NOW);
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "prepared", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(
        detail["op_counts"]["start"].as_u64(),
        Some(1),
        "the start ordinal spent before send: {detail}"
    );

    // At the run deadline the refusal cannot claim the remote never
    // started — the note names the deadline alone and the attempt is
    // consumed.
    drive_at(&fixture, &remote, run.deadline_unix_seconds);
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "refused", "{run:?}");
    assert!(
        !run.refused_before_remote_start(),
        "a spent start keeps the refusal attempt-consuming: {run:?}"
    );
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(
        detail["note"].as_str(),
        Some("verification deadline elapsed"),
        "the note drops the never-started claim: {detail}"
    );
}

#[test]
fn a_limit_exceeded_collect_pulls_the_evidence_chunked() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("chunked-collect", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    let evidence = verify_result(&verification_id, aid, &fixture.produced, &argv_set, "pass");
    let manifest = verify_output_manifest(&verification_id, &evidence);
    let (driver, factory) = ScriptedFactory::capable(
        vec![
            prepared(),
            started(),
            stopped(INCARNATION),
            collect_limit_exceeded(),
            collect_declared(&manifest),
            collect_chunk(&manifest, "verification.json", 0, &evidence),
            collected_descriptors(&manifest.collection_id, &evidence),
            acknowledged(),
        ],
        vec![
            "artifact_verification",
            "chunked_prepare",
            "chunked_collect",
        ],
    );
    drive(&fixture, &drive_with(&fixture, driver));

    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "acknowledged", "{run:?}");
    let sent = factory.sent();
    let phases = transfer_phases(&sent, OperationKind::Collect);
    assert_eq!(
        phases,
        vec!["", "declare", "chunk", "finalize"],
        "the bare probe, then the pull legs: {phases:?}"
    );
    let result = result_for(&fixture, "verification_argv[0]").unwrap();
    assert!(
        matches!(result.result, VerificationOutcome::Pass),
        "the pulled evidence records: {result:?}"
    );
}

#[test]
fn a_limit_exceeded_collect_without_the_capability_refuses() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("collect-nocap", argv_set.clone(), vec![]);
    // `chunked_prepare` declared but `chunked_collect` absent — the
    // over-budget collection is the same terminal verdict it was
    // before the pull existed.
    let (driver, factory) = ScriptedFactory::capable(
        vec![
            prepared(),
            started(),
            stopped(INCARNATION),
            collect_limit_exceeded(),
        ],
        vec!["artifact_verification", "chunked_prepare"],
    );
    drive(&fixture, &drive_with(&fixture, driver));
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "refused", "{run:?}");
    let collects = factory
        .sent()
        .iter()
        .filter(|c| c.operation_kind == OperationKind::Collect)
        .count();
    assert_eq!(collects, 1, "only the bare probe ran");
}

#[test]
fn a_resumed_collect_pull_never_mints_on_a_non_capable_session() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("collect-pull-nocap", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    // A pull recorded in flight under a session that declared
    // `chunked_collect`: the row resumes straight into the pull on
    // the next pass, skipping the bare probe — the live session's
    // capability set is what licenses `transfer` members, never the
    // recording session's (#650 honesty rule, #658 verify pull).
    let run = VerificationRunRecord {
        verification_id: verification_id.clone(),
        artifact_id: aid.clone(),
        endpoint_id: EXECUTOR.into(),
        bound_incarnation_id: INCARNATION.into(),
        endpoint_identity_digest: "e".repeat(64),
        protocol_version: EXECUTOR_PROTOCOL_V1.into(),
        capabilities_digest: "0".repeat(64),
        launch_config_digest: "0".repeat(64),
        request_digest: "0".repeat(64),
        deadline_unix_seconds: NOW + 3600,
        phase: "stopping".into(),
        stop_intent: true,
        collection_body: None,
        collection_digest: None,
        detail: Some(json!({"stop_receipt": "d".repeat(64), "collect_pull": true}).to_string()),
        updated_seq: 0,
    };
    fixture
        .store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            let mut row = run.clone();
            row.updated_seq = seq;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })
        })
        .unwrap();
    // `chunked_prepare` declared but `chunked_collect` absent — the
    // resume mints no leg at all; the pull waits for a session that
    // can serve it, bounded by the run's deadline.
    let (driver, factory) =
        ScriptedFactory::capable(vec![], vec!["artifact_verification", "chunked_prepare"]);
    drive(&fixture, &drive_with(&fixture, driver.clone()));
    drive(&fixture, &drive_with(&fixture, driver));
    assert!(
        factory.sent().is_empty(),
        "a non-capable session sees no transfer legs: {:?}",
        factory.sent()
    );
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "stopping", "{run:?}");
}

#[test]
fn a_collect_pull_outstanding_past_the_run_deadline_refuses() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("collect-pull-overdue", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    // Same in-flight pull as the resume regression, but the run's
    // deadline — which prices staging and collection into its margin
    // — is already spent: a session that can never serve the pull
    // leaves the run waiting forever, so the collect tail refuses at
    // the deadline instead.
    let run = VerificationRunRecord {
        verification_id: verification_id.clone(),
        artifact_id: aid.clone(),
        endpoint_id: EXECUTOR.into(),
        bound_incarnation_id: INCARNATION.into(),
        endpoint_identity_digest: "e".repeat(64),
        protocol_version: EXECUTOR_PROTOCOL_V1.into(),
        capabilities_digest: "0".repeat(64),
        launch_config_digest: "0".repeat(64),
        request_digest: "0".repeat(64),
        deadline_unix_seconds: NOW - 1,
        phase: "stopping".into(),
        stop_intent: true,
        collection_body: None,
        collection_digest: None,
        detail: Some(json!({"stop_receipt": "d".repeat(64), "collect_pull": true}).to_string()),
        updated_seq: 0,
    };
    fixture
        .store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            let mut row = run.clone();
            row.updated_seq = seq;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })
        })
        .unwrap();
    let (driver, factory) =
        ScriptedFactory::capable(vec![], vec!["artifact_verification", "chunked_prepare"]);
    drive(&fixture, &drive_with(&fixture, driver));
    assert!(
        factory.sent().is_empty(),
        "a spent deadline mints nothing: {:?}",
        factory.sent()
    );
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "refused", "{run:?}");
    let result = result_for(&fixture, "verification_argv[0]").unwrap();
    assert!(matches!(result.result, VerificationOutcome::Inconclusive));
}

#[test]
fn a_served_body_failing_the_manifest_refuses_the_collection() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("collect-corrupt", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    let evidence = verify_result(&verification_id, aid, &fixture.produced, &argv_set, "pass");
    let manifest = verify_output_manifest(&verification_id, &evidence);
    // The served slice fails the descriptor the declare leg named —
    // bytes that are not the endpoint's own evidence are
    // `collection_invalid`, never recorded.
    let mut forged = evidence.clone();
    forged[0] ^= 0xFF;
    let (driver, _factory) = ScriptedFactory::capable(
        vec![
            prepared(),
            started(),
            stopped(INCARNATION),
            collect_limit_exceeded(),
            collect_declared(&manifest),
            collect_chunk(&manifest, "verification.json", 0, &forged),
        ],
        vec![
            "artifact_verification",
            "chunked_prepare",
            "chunked_collect",
        ],
    );
    drive(&fixture, &drive_with(&fixture, driver));
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "refused", "{run:?}");
    let result = result_for(&fixture, "verification_argv[0]").unwrap();
    assert!(matches!(result.result, VerificationOutcome::Inconclusive));
}

// =====================================================================
// #658 recovery: a `deterministic_refusal` row written under the old
// inline bound is durable knowledge only while the material still
// refuses — the next pass re-derives the attempt's material before it
// stands down, and a now-buildable attempt mints under its own
// verification identity.
// =====================================================================

/// A terminal `refused` row carrying the deterministic marker — the
/// shape a pre-fix pass persisted for an over-bound staged input.
fn refused_tombstone(fixture: &Fixture, verification_id: &str) {
    let run = VerificationRunRecord {
        verification_id: verification_id.into(),
        artifact_id: fixture.handoff.artifact_id.clone(),
        endpoint_id: EXECUTOR.into(),
        bound_incarnation_id: INCARNATION.into(),
        endpoint_identity_digest: "e".repeat(64),
        protocol_version: EXECUTOR_PROTOCOL_V1.into(),
        capabilities_digest: "0".repeat(64),
        launch_config_digest: "0".repeat(64),
        request_digest: "0".repeat(64),
        deadline_unix_seconds: NOW + 3600,
        phase: "refused".into(),
        stop_intent: false,
        collection_body: None,
        collection_digest: None,
        detail: Some(r#"{"deterministic_refusal":true}"#.into()),
        updated_seq: 0,
    };
    fixture
        .store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            let mut row = run.clone();
            row.updated_seq = seq;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })
        })
        .unwrap();
}

#[test]
fn a_deterministic_refusal_re_derives_and_stands_down_when_still_refused() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("detref-still", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    refused_tombstone(&fixture, &format!("verify/{aid}"));
    // The re-derived attempt still refuses — a declared input bound
    // below every staged byte — so the pass stands down before a
    // session ever opens and no second attempt mints.
    let mut drive = drive_with(&fixture, ScriptedFactory::up(vec![]).0);
    drive.limits.max_input_bytes = 1;
    remote_verify::drive(
        &fixture.store,
        &fixture.layout,
        &drive,
        &VerifySubject::Handoff(fixture.handoff.clone()),
        &VerifySpec::from(&fixture.seed),
        &recorded(&fixture),
        NOW,
    )
    .unwrap();
    assert_eq!(runs(&fixture).len(), 1, "no fresh attempt mints");
}

#[test]
fn a_deterministic_refusal_recovers_when_the_material_now_builds() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("detref-recover", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    // The pre-fix row: the >448KiB inline bound refused this bundle
    // deterministically. Under the transfer machinery the identical
    // material builds — the recovery is minting a fresh attempt, not
    // mutating the recorded refusal.
    refused_tombstone(&fixture, &format!("verify/{aid}"));
    let recovered_id = format!("verify/{aid}/1");
    let evidence = verify_result(&recovered_id, aid, &fixture.produced, &argv_set, "pass");
    let (driver, _factory) = ScriptedFactory::up(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-r", &evidence),
        acknowledged(),
    ]);
    drive(&fixture, &drive_with(&fixture, driver));
    let rows = runs(&fixture);
    assert_eq!(rows.len(), 2, "the recovered attempt mints a new row");
    let run = rows.last().unwrap();
    assert_eq!(run.verification_id, recovered_id);
    assert_eq!(run.phase, "acknowledged");
    let result = result_for(&fixture, "verification_argv[0]").unwrap();
    assert!(matches!(result.result, VerificationOutcome::Pass));
}

// #604 independent Stage C verification probes (report.md P05–P06).
// Recovered verbatim from the independent review.
#[test]
fn independent_review_terminal_result_does_not_strand_ack() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("terminal-ack-retry", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    // An inconclusive outcome: Pass/Fail rows were already dedup
    // keys, this exercises the identical-row replay path.
    let evidence = verify_result(&verification_id, aid, &fixture.produced, &argv_set, "pass");

    // Pass 1: collection lands, the acknowledge mint faults — the run
    // holds durable evidence but never tombstoned.
    let (driver, factory) = ScriptedFactory::up(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-1", &evidence),
    ]);
    drive(&fixture, &drive_with(&fixture, driver.clone()));
    assert_eq!(runs(&fixture).pop().unwrap().phase, "collected");
    let rows_after_collect = fixture
        .store
        .transact(|tx| tx.verification_results(aid))
        .unwrap()
        .len();
    assert_eq!(rows_after_collect, 1);

    // Pass 2: evidence re-derives — the identical row is a replay,
    // not a second record — then the acknowledge lands.
    factory.feed(vec![acknowledged()]);
    drive(&fixture, &drive_with(&fixture, driver));
    assert_eq!(runs(&fixture).pop().unwrap().phase, "acknowledged");
    let rows = fixture
        .store
        .transact(|tx| tx.verification_results(aid))
        .unwrap();
    assert_eq!(
        rows.len(),
        1,
        "a retried record lands no duplicate evidence rows"
    );
    assert!(matches!(rows[0].result, VerificationOutcome::Pass));
    let _ = std::fs::remove_dir_all(&fixture.root);
}

#[test]
fn independent_review_conflicting_remote_terminal_is_not_silently_ignored() {
    let argv = vec![
        vec!["cargo".into(), "test".into()],
        vec!["cargo".into(), "check".into()],
    ];
    let fixture = fixture("contradictory-terminal", argv.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let produce = |attempt: &str, outcomes: [&str; 2]| {
        let raw = verify_result(attempt, aid, &fixture.produced, &argv, "pass");
        let mut proof = VerifyResultV1::parse(&raw, 64).unwrap();
        for (item, outcome) in proof.results.iter_mut().zip(outcomes) {
            item.outcome = outcome.into();
            item.exit_code = match outcome {
                "pass" => Some(0),
                "fail" => Some(1),
                _ => None,
            };
        }
        proof.result_set_digest = verify_result_set_digest(&proof.results).unwrap();
        proof.to_canonical_bytes().unwrap()
    };
    let first = produce(&format!("verify/{aid}"), ["pass", "inconclusive"]);
    let second = produce(&format!("verify/{aid}/1"), ["fail", "pass"]);
    let (driver, factory) = ScriptedFactory::up(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-1", &first),
        acknowledged(),
    ]);
    let remote = drive_with(&fixture, driver);
    drive(&fixture, &remote);
    assert_eq!(runs(&fixture).len(), 1);
    assert_eq!(runs(&fixture)[0].phase, "acknowledged");
    assert_eq!(
        result_for(&fixture, "verification_argv[1]").unwrap().result,
        VerificationOutcome::Inconclusive
    );
    factory.feed(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-2", &second),
        acknowledged(),
    ]);
    drive(&fixture, &remote);
    let outcomes = [
        result_for(&fixture, "verification_argv[0]").unwrap().result,
        result_for(&fixture, "verification_argv[1]").unwrap().result,
    ];
    assert_ne!(
        outcomes,
        [VerificationOutcome::Pass, VerificationOutcome::Pass],
        "the second authenticated result disagrees on slot 0: {:?}; run phases {:?}",
        outcomes,
        runs(&fixture)
            .iter()
            .map(|run| &run.phase)
            .collect::<Vec<_>>()
    );
}

/// An endpoint `unavailable` outcome — the machinery could not run
/// that command (#602 Stage C, M06/M16) — records the typed
/// operational marker, never a verdict, and never takes the sibling's
/// real evidence down with it: the wire validator admits the
/// vocabulary the endpoint emits, so the bound body parses and every
/// command lands on its own slot.
#[test]
fn an_unavailable_outcome_records_the_operational_marker_and_keeps_siblings() {
    let argv = vec![
        vec!["cargo".into(), "test".into()],
        vec!["cargo".into(), "check".into()],
    ];
    let fixture = fixture("unavailable-outcome", argv.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    let raw = verify_result(&verification_id, aid, &fixture.produced, &argv, "pass");
    let mut proof = VerifyResultV1::parse(&raw, 64).unwrap();
    proof.results[1].outcome = "unavailable".into();
    proof.results[1].exit_code = None;
    proof.results[1].detail = "spawn: No such file or directory (os error 2)".into();
    proof.result_set_digest = verify_result_set_digest(&proof.results).unwrap();
    let evidence = proof.to_canonical_bytes().unwrap();
    let (driver, _factory) = ScriptedFactory::up(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-1", &evidence),
        acknowledged(),
    ]);
    drive(&fixture, &drive_with(&fixture, driver));

    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(
        run.phase, "acknowledged",
        "the bound body parses and the run settles: {run:?}"
    );
    let parsed = VerifyResultV1::parse(&evidence, 64).unwrap();
    let sibling = result_for(&fixture, "verification_argv[0]").unwrap();
    assert_eq!(sibling.result, VerificationOutcome::Pass);
    assert_eq!(
        sibling.environment_digest, parsed.environment_digest,
        "the sibling keeps its real environment, never the marker"
    );
    let unavailable = result_for(&fixture, "verification_argv[1]").unwrap();
    assert_eq!(unavailable.result, VerificationOutcome::Inconclusive);
    assert_eq!(
        unavailable.environment_digest,
        workloop_core::domain::operational_bound_marker(),
        "unavailable records the operational marker, never a verdict"
    );
    assert!(
        unavailable.output.contains("spawn:"),
        "the operational detail is durable evidence: {:?}",
        unavailable.output
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// A durably recorded collection body that can never parse still
/// terminates bounded (#602 Stage D, W1): rejecting the body and
/// ending the collection are separate contracts — the run
/// acknowledges the collection receipt (releasing the endpoint's
/// staged set), then refuses, and the same parse fault never
/// replays on a later pass.
#[test]
fn an_unparseable_collection_acknowledges_then_refuses() {
    let argv = vec![vec!["cargo".into(), "test".into()]];
    let fixture = fixture("unparseable-collect", argv.clone(), vec![]);
    let (driver, factory) = ScriptedFactory::up(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-1", b"not-a-verify-result-body"),
        acknowledged(),
    ]);
    drive(&fixture, &drive_with(&fixture, driver));

    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(
        run.phase, "refused",
        "the unparseable body settles refused, never held collected: {run:?}"
    );
    assert!(
        factory
            .sent()
            .iter()
            .any(|c| c.operation_kind == OperationKind::Acknowledge),
        "the collection receipt was acknowledged — the endpoint released its staged set"
    );
    let row = result_for(&fixture, "verification_argv[0]").expect("the terminal row");
    assert_eq!(row.result, VerificationOutcome::Inconclusive);
    assert!(
        is_bound_marker(&row.environment_digest),
        "no usable evidence — the row records the typed marker: {row:?}"
    );

    // A second pass never re-derives the same body's fault — the
    // first run is terminal; the unsettled requirement owes a bounded
    // retry under a fresh attempt identity, converging to the
    // attempt bound rather than replaying the parse forever.
    let (replay, _f2) = ScriptedFactory::up(vec![]);
    drive(&fixture, &drive_with(&fixture, replay));
    let all = runs(&fixture);
    assert_eq!(all.len(), 2, "one bounded retry mints: {all:?}");
    assert_eq!(all[0].phase, "refused", "the faulted run stays refused");
    assert_ne!(
        all[0].phase, "collected",
        "the parse fault never wedges the run"
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// #670: a run's `ExecutorLimits` seal onto its detail at mint — a
/// config reload afterwards rebinds the drive's live limits but can
/// never move the sealed run: the bound-phase rebuild re-derives the
/// minted launch config under the sealed bound, and the resume's
/// digest still names it (before the seal, the rebuild adopted live
/// limits and the endpoint refused the resume).
#[test]
fn a_verify_run_resumes_under_its_sealed_limits_after_a_bound_change() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("sealed-limits", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    let evidence = verify_result(&verification_id, aid, &fixture.produced, &argv_set, "pass");
    // Mint under a 1 MiB output bound — the transport faults the
    // prepare send, leaving the run `bound` with its limits sealed.
    let (driver, factory) = ScriptedFactory::up(vec![]);
    let mut remote = drive_with(&fixture, driver);
    remote.limits.max_output_bytes = 1024 * 1024;
    drive(&fixture, &remote);
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "bound", "{run:?}");
    let sealed_digest = run.launch_config_digest.clone();
    let minted = &factory.sent()[0];
    assert_eq!(
        minted.payload["launch_config"]["limits"]["max_output_bytes"],
        json!(1024 * 1024),
        "the minted launch config carries the minted bound"
    );

    // A config reload widens the bound — the live run keeps its seal.
    remote.limits.max_output_bytes = 64 * 1024 * 1024;
    factory.feed(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-1", &evidence),
        acknowledged(),
    ]);
    drive(&fixture, &remote);

    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "acknowledged", "{run:?}");
    assert_eq!(
        run.launch_config_digest, sealed_digest,
        "the sealed digest never moved"
    );
    let resent = &factory.sent()[1];
    assert_eq!(resent.operation_kind, OperationKind::Prepare);
    assert_eq!(
        resent.payload["launch_config"]["limits"]["max_output_bytes"],
        json!(1024 * 1024),
        "the resume rebuilds under the sealed bound, not the live one"
    );
    assert_eq!(
        resent.payload["launch_config_digest"],
        json!(sealed_digest),
        "the resumed command binds the sealed config"
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// #670: the reverse direction — a run minted under a generous bound
/// keeps it when the live config shrinks mid-pull: the chunked
/// collection's transfer bound and the materialized body's byte/item
/// checks both price against the sealed `max_output_bytes`, not the
/// endpoint's current one (before the seal, a shrunken live bound
/// refused a collect the minted run had every right to).
#[test]
fn a_verify_run_pulls_its_evidence_under_the_sealed_bound_when_live_config_shrinks() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("sealed-shrink", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    let evidence = verify_result(&verification_id, aid, &fixture.produced, &argv_set, "pass");
    let manifest = verify_output_manifest(&verification_id, &evidence);
    let (driver, factory) = ScriptedFactory::capable(
        vec![
            prepared(),
            started(),
            stopped(INCARNATION),
            collect_limit_exceeded(),
        ],
        vec![
            "artifact_verification",
            "chunked_prepare",
            "chunked_collect",
        ],
    );
    let mut remote = drive_with(&fixture, driver);
    remote.limits.max_output_bytes = 64 * 1024 * 1024;
    drive(&fixture, &remote);
    assert_ne!(
        runs(&fixture).pop().unwrap().phase,
        "refused",
        "the pull opened under the sealed bound"
    );

    // The live bound shrinks to a single byte mid-pull — the resumed
    // legs and the staged body's validation still price against the
    // sealed 64 MiB.
    remote.limits.max_output_bytes = 1;
    factory.feed(vec![
        collect_declared(&manifest),
        collect_chunk(&manifest, "verification.json", 0, &evidence),
        collected_descriptors(&manifest.collection_id, &evidence),
        acknowledged(),
    ]);
    drive(&fixture, &remote);
    assert_eq!(
        runs(&fixture).pop().unwrap().phase,
        "acknowledged",
        "the sealed bound validates the body"
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// #670: a chunked prepare resumes mid-sequence under the sealed
/// bound — a live config shrunk below the staged input cannot re-price
/// a minted run (before the seal the rebuild refused `payload_too_large`
/// on a run minted while the bound still admitted it).
#[test]
fn a_faulted_chunked_prepare_resumes_under_the_sealed_limits() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture_filled("sealed-chunked", argv_set.clone(), vec![], BIG_FILL);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    let evidence = verify_result(&verification_id, aid, &fixture.produced, &argv_set, "pass");
    let transfer_id = input_transfer_id(&verification_id);
    let (driver, factory) = ScriptedFactory::capable(
        // declare + the request item's chunk land; the bundle's first
        // chunk answers then the wire goes silent mid-sequence.
        vec![
            transfer_pending(&transfer_id, 0),
            transfer_pending(&transfer_id, u64::MAX / 2),
            transfer_pending(&transfer_id, 384 * 1024),
        ],
        vec![
            "artifact_verification",
            "chunked_prepare",
            "chunked_collect",
        ],
    );
    let mut remote = drive_with(&fixture, driver);
    remote.limits.max_input_bytes = 64 * 1024 * 1024;
    drive(&fixture, &remote);
    assert_eq!(runs(&fixture).pop().unwrap().phase, "bound");

    // The live input bound shrinks below the staged bundle mid-pull —
    // the resume rebuilds under the sealed 64 MiB, journals forward,
    // and the run completes.
    remote.limits.max_input_bytes = 1;
    factory.feed(vec![
        transfer_pending(&transfer_id, 384 * 1024),
        transfer_pending(&transfer_id, u64::MAX / 2),
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-x", &evidence),
        acknowledged(),
    ]);
    drive(&fixture, &remote);
    assert_eq!(
        runs(&fixture).pop().unwrap().phase,
        "acknowledged",
        "the sealed bound admits the resume the live bound would refuse"
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// #670: a run row minted before limits sealed onto the detail
/// resolves the fixed `ExecutorLimits::default()` — the same values
/// the old code read off the drive — so its launch config re-derives
/// byte-identically and the row drives on under any live bound.
#[test]
fn a_legacy_run_record_resumes_under_the_fixed_default_limits() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("legacy-run", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    let evidence = verify_result(&verification_id, aid, &fixture.produced, &argv_set, "pass");
    // Mint under the legacy fixed bound so the sealed launch config
    // matches what a pre-#670 build produced.
    let (driver, factory) = ScriptedFactory::up(vec![]);
    let mut remote = drive_with(&fixture, driver);
    remote.limits = ExecutorLimits::default();
    drive(&fixture, &remote);
    let mut run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "bound", "{run:?}");
    let minted_digest = run.launch_config_digest.clone();

    // Strip the seal — the shape a pre-#670 row carries.
    let mut detail: Value =
        serde_json::from_str(run.detail.as_deref().expect("the sealed detail")).unwrap();
    detail.as_object_mut().unwrap().remove("limits");
    run.detail = Some(detail.to_string());
    fixture
        .store
        .transact(|tx| {
            tx.apply(&Effect::UpsertVerificationRun {
                run: run.clone(),
                expected_seq: run.updated_seq,
            })
        })
        .unwrap();

    // A wider live bound must not move it: the default's 16 MiB
    // output limit still seals the rebuilt launch config.
    remote.limits.max_output_bytes = 64 * 1024 * 1024;
    factory.feed(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-1", &evidence),
        acknowledged(),
    ]);
    drive(&fixture, &remote);

    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "acknowledged", "{run:?}");
    assert_eq!(run.launch_config_digest, minted_digest);
    let resent = &factory.sent()[1];
    assert_eq!(
        resent.payload["launch_config"]["limits"]["max_output_bytes"],
        json!(ExecutorLimits::default().max_output_bytes),
        "the legacy row resolves the fixed default bound"
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// #670: a detail whose sealed limits no longer re-derive the sealed
/// launch config fails closed — the run is `lost`, never driven under
/// a repaired or default-fallback seal.
#[test]
fn a_run_with_a_corrupt_limits_seal_fails_closed() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("corrupt-seal", argv_set.clone(), vec![]);
    let (driver, factory) = ScriptedFactory::up(vec![]);
    let remote = drive_with(&fixture, driver);
    drive(&fixture, &remote);
    let mut run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "bound", "{run:?}");
    let minted = factory.sent().len();

    // A structurally valid but wrong seal: the detail parses and the
    // staged input still fits, yet the launch config it re-derives no
    // longer matches the sealed digest.
    let mut detail: Value =
        serde_json::from_str(run.detail.as_deref().expect("the sealed detail")).unwrap();
    detail["limits"]["max_output_bytes"] = json!(1);
    run.detail = Some(detail.to_string());
    fixture
        .store
        .transact(|tx| {
            tx.apply(&Effect::UpsertVerificationRun {
                run: run.clone(),
                expected_seq: run.updated_seq,
            })
        })
        .unwrap();

    factory.feed(vec![prepared()]);
    drive(&fixture, &remote);

    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "lost", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert!(
        detail["note"]
            .as_str()
            .unwrap_or_default()
            .contains("launch config"),
        "the lost note names the digest mismatch: {detail}"
    );
    assert_eq!(
        factory.sent().len(),
        minted,
        "no command mints under the corrupt seal"
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}
