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
use workloop_core::placement::{BoundEndpoint, PlacementBinding, PlacementTarget};
use workloop_core::projection::QueryResult;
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
use workloop_exec::supervisor::{PosixProcessControl, Supervisor};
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
    // A `prepared` row minted under the pre-split build: a valid
    // detail without the staging-bound member, the row deadline
    // covering every phase (an absent or unreadable detail is the
    // fail-closed stop-reconciliation shape, not a resumable row).
    let mut run = run_row(aid, EXECUTOR, INCARNATION, "prepared");
    run.detail = Some(
        json!({
            "limits": limits(),
            "queued_unix_seconds": NOW,
            "ready_unix_seconds": NOW,
            "op_counts": {"prepare": 1},
        })
        .to_string(),
    );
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

    // At the sealed deadline the first pass spent a start ordinal on
    // a faulted send, so the row keeps its own deadline as the bound
    // through fail-closed stop reconciliation instead of a terminal
    // refusal that would release the possibly-live slot (#891).
    drive_at(&fixture, &remote, NOW + 3600);
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "stopping", "{run:?}");
    assert!(run.stop_intent, "the deadline commits stop intent: {run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(
        detail["op_counts"]["request_stop"].as_u64(),
        Some(1),
        "the pre-split row mints ask-stop at its sealed deadline: {detail}"
    );
    assert!(
        workloop_core::capacity::run_holds_execution_slot(&run),
        "the spent start keeps the pre-split slot held fail-closed: {run:?}"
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

/// The probe gates only a genuinely unproven start: once a start is
/// recorded and its answer never landed (a faulted send may have
/// spawned), the endpoint record may sit `live_unknown`, which every
/// peer's probe already counts as a held slot, so waiting on the probe
/// would wait on itself. The pending start replays verbatim and the
/// wire's fresh verdict is what resolves the record (the same
/// recorded-start bypass the worker dispatch path takes, #756). A
/// saturated single-slot endpoint must not park such a run.
#[test]
fn a_recorded_start_bypasses_the_slot_probe() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("spent-start-bypass", argv_set.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    let evidence = verify_result(&verification_id, aid, &fixture.produced, &argv_set, "pass");
    // First pass: prepare lands, the start send faults — the run stays
    // `prepared` with one start op spent and no verified answer.
    let (driver, factory) = ScriptedFactory::up(vec![prepared()]);
    let remote = drive_with(&fixture, driver);
    drive_at(&fixture, &remote, NOW);
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "prepared", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(detail["op_counts"]["start"], json!(1));
    assert_eq!(detail["start_admission_refused"], json!(false));

    // A peer then occupies the only slot — every later probe reads
    // busy, yet the unproven start resends rather than defers.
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
        "an unproven spent start bypasses the probe and resends: {run:?}"
    );
    let result = result_for(&fixture, "verification_argv[0]").unwrap();
    assert!(matches!(result.result, VerificationOutcome::Pass));
    assert!(
        !result.environment_digest.contains("deferred"),
        "no deferral marker was recorded: {result:?}"
    );
}

/// A run whose last start was answered with verified slot saturation
/// admitted no writer, so it re-enters the ordinary slot admission:
/// a possibly-live peer holding every slot parks it with the
/// `slot_busy` wait instead of resending past the probe (#696 review).
#[test]
fn a_verified_saturated_start_reenters_the_slot_probe() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("saturated-reprobe", argv_set.clone(), vec![]);
    let (driver, factory) = ScriptedFactory::up(vec![prepared(), refused_slot_saturation()]);
    let remote = drive_with(&fixture, driver);
    drive_at(&fixture, &remote, NOW);
    let run = runs(&fixture).pop().expect("a run row exists");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(detail["start_admission_refused"], json!(true));
    let sent_before = factory.sent().len();

    // A peer then occupies the only slot: the saturated run must wait
    // instead of sending its pending start past the probe.
    seed_slot_holder(&fixture, EXECUTOR, "held-peer", INCARNATION);
    drive_at(&fixture, &remote, NOW);

    assert_eq!(
        factory.sent().len(),
        sent_before,
        "the saturated run re-enters the probe — nothing resends while the slot is held"
    );
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "prepared", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(detail["wait_reason"], "slot_busy", "{detail}");
    let result = result_for(&fixture, "verification_argv[0]").expect("a wait marker row");
    assert!(
        result.environment_digest.contains("deferred:slot_busy"),
        "the wait records the slot_busy deferral marker: {result:?}"
    );
}

/// Bounded FIFO fairness (#891, #696): a run whose last start was
/// answered verified slot saturation re-enters the queue gate, so it
/// cannot overtake an older prepared waiter on the same endpoint —
/// the older waiter stays the head and the newer saturated run waits
/// at position 2 without spending a start send.
#[test]
fn a_verified_saturated_start_waits_behind_an_older_waiter() {
    let argv = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fx = multi_fixture("saturated-fairness", &[2], argv);
    for (index, req) in fx.requests.iter().enumerate() {
        let aid = req.artifact_id.clone();
        let queue_seq = req.handoff.recorded_seq;
        fx.store
            .transact(|tx| {
                let mut row = run_row(&aid, EXECUTOR, INCARNATION, "prepared");
                row.detail = Some(
                    json!({
                        "limits": limits(),
                        "queue_seq": queue_seq,
                        "queued_unix_seconds": NOW,
                        "ready_unix_seconds": NOW,
                        "op_counts": if index == 0 {
                            json!({"prepare": 1})
                        } else {
                            json!({"prepare": 1, "start": 1})
                        },
                        "start_admission_refused": index == 1,
                    })
                    .to_string(),
                );
                row.updated_seq = tx.alloc_seq()?;
                tx.apply(&Effect::UpsertVerificationRun {
                    run: row,
                    expected_seq: 0,
                })
            })
            .unwrap();
    }
    let (driver, _endpoint) = QueueFactory::new();
    let remote = queue_remote(driver);
    drive_multi(&remote, &fx, 1, NOW);

    let run = runs_for(&fx.store, &fx.requests[1].artifact_id)
        .pop()
        .expect("a run row exists");
    assert_eq!(run.phase, "prepared", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(detail["wait_reason"], "slot_busy", "{detail}");
    assert_eq!(
        detail["queue_position"],
        json!(2),
        "the newer saturated run waits behind the older waiter: {detail}"
    );
    assert_eq!(
        detail["op_counts"]["start"],
        json!(1),
        "no pending start is resent past the older waiter: {detail}"
    );
    let _ = std::fs::remove_dir_all(&fx.root);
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

/// A start refusal that cannot prove the start never ran — here a
/// foreign-scope `limit_exceeded` — is possibly-live under contract
/// §4.1: the verify drive never terminal-refuses and releases the slot
/// on it, instead transitioning to observation-driven reconciliation
/// while holding the slot fail-closed until a bound stop proof lands.
#[test]
fn a_foreign_scope_start_refusal_holds_the_slot_fail_closed() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("foreign-scope-start", argv_set.clone(), vec![]);
    let foreign = json!({
        "status": "refused",
        "reason": "limit_exceeded",
        "limit_scope": "verify_task_bytes"
    });
    let (driver, _factory) = ScriptedFactory::up(vec![prepared(), foreign]);
    let remote = drive_with(&fixture, driver);
    drive_at(&fixture, &remote, NOW);

    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(
        run.phase, "started",
        "an ambiguous start refusal reconciles by observation, never terminal-refuses: {run:?}"
    );
    assert!(
        workloop_core::capacity::run_holds_execution_slot(&run),
        "the possibly-live run holds its endpoint slot fail-closed: {run:?}"
    );
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(
        detail["wait_reason"], "start_outcome_unproven",
        "the run records the unproven-start wait class: {detail}"
    );
    let result = result_for(&fixture, "verification_argv[0]");
    assert!(
        result
            .as_ref()
            .is_none_or(|r| r.result != VerificationOutcome::Fail),
        "no terminal refusal evidence lands over a possibly-live writer: {result:?}"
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
    assert_eq!(
        detail["wait_reason"], "slot_busy",
        "the pending replay's saturation answer still records the wait: {detail}"
    );
    let result = result_for(&fixture, "verification_argv[0]").expect("a wait marker row");
    assert!(
        result.environment_digest.contains("deferred:slot_busy"),
        "a pending attempt waiting on slot saturation still records the \
         slot_busy deferral marker: {result:?}"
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

/// A pending start resend that faults after a verified saturation
/// answer may still have reached the endpoint's admission (a lost
/// answer can mask a spawn), so the transient `start_admission_refused`
/// flag clears durably before the wire send: the run fails closed as a
/// possibly-live start holding its slot, never classified as a
/// verified never-started backpressure wait (#696 review).
#[test]
fn a_faulted_pending_start_resend_holds_the_slot_fail_closed() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("pending-start-fault", argv_set.clone(), vec![]);
    let (driver, _factory) = ScriptedFactory::up(vec![prepared(), refused_slot_saturation()]);
    let remote = drive_with(&fixture, driver);
    drive_at(&fixture, &remote, NOW);
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "prepared", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(detail["start_admission_refused"], json!(true));

    // The next pass replays the sealed start bytes; the wire faults.
    drive_at(&fixture, &remote, NOW);

    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "prepared", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(
        detail["start_admission_refused"],
        json!(false),
        "the transient flag clears before the resend so a fault fails closed: {detail}"
    );
    assert!(
        workloop_core::capacity::run_holds_execution_slot(&run),
        "a faulted resend may have spawned — the run holds its slot fail-closed"
    );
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

/// #726 + #891 (bound honesty): a `prepared` run whose start
/// operation was already minted when its send faulted may have started
/// remotely — its deadline never terminal-releases the endpoint slot.
/// It commits stop intent, mints RequestStop, and stays attempt-
/// consuming through the fail-closed stop-reconcile path.
#[test]
fn a_deadline_with_a_spent_start_reconciles_stop_without_release() {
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

    // At the run deadline the spent start cannot prove no writer
    // exists, so the run commits stop intent and asks the endpoint to
    // stop instead of terminal-refusing and releasing the slot.
    drive_at(&fixture, &remote, run.deadline_unix_seconds);
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "stopping", "{run:?}");
    assert!(run.stop_intent, "durable stop intent: {run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(
        detail["op_counts"]["request_stop"].as_u64(),
        Some(1),
        "one RequestStop minted at the deadline: {detail}"
    );
    assert_ne!(
        detail["stop_fenced"],
        json!(true),
        "not fenced before the deadline plus reconcile bound: {detail}"
    );
    assert!(
        workloop_core::capacity::run_holds_execution_slot(&run),
        "the possibly-live start keeps the endpoint slot held fail-closed: {run:?}"
    );
    assert!(
        result_for(&fixture, "verification_argv[0]").is_none(),
        "no terminal refusal marker without a bound stop proof"
    );
}

/// Shadow verdict 524869e5 FIND-021 / INV-014: a prepared run that
/// spent a non-`limit_exceeded` start ordinal is driven through stop
/// reconciliation/fencing at its deadline, never terminal-refused by
/// the top-of-loop deadline guard; a verified `limit_exceeded` start
/// proves no writer and still refuses outright.
#[test]
fn prepared_spent_start_deadline_reconciles_and_fences_while_holding_slot() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fx = fixture("prepared-spent-start-deadline", argv_set.clone(), vec![]);
    let aid = fx.handoff.artifact_id.clone();
    let deadline = NOW + 60;
    fx.store
        .transact(|tx| {
            let mut row = run_row(&aid, EXECUTOR, INCARNATION, "prepared");
            row.deadline_unix_seconds = deadline;
            row.detail = Some(
                json!({
                    "prepared_id": "prep-1",
                    "limits": limits(),
                    "queue_seq": fx.handoff.recorded_seq,
                    "queued_unix_seconds": NOW - 10,
                    "ready_unix_seconds": NOW - 10,
                    "op_counts": {"prepare": 1, "start": 1},
                })
                .to_string(),
            );
            row.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })
        })
        .unwrap();
    let (driver, factory) = ScriptedFactory::up(vec![json!({
        "status": "unknown",
        "reason": "unknown",
        "diagnostic": "no process record to stop",
    })]);
    let remote = drive_with(&fx, driver);

    drive_at(&fx, &remote, deadline);
    let run = runs(&fx).pop().expect("a run row exists");
    assert_eq!(run.phase, "stopping", "{run:?}");
    assert!(run.stop_intent, "the deadline commits stop intent: {run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(
        detail["op_counts"]["request_stop"].as_u64(),
        Some(1),
        "the deadline mints one RequestStop: {detail}"
    );
    assert_eq!(
        factory.sent().len(),
        1,
        "only the RequestStop reached the wire"
    );
    assert_eq!(factory.sent()[0].operation_kind, OperationKind::RequestStop);
    assert_ne!(
        detail["stop_fenced"],
        json!(true),
        "not fenced before the deadline plus reconcile bound: {detail}"
    );
    assert!(
        workloop_core::capacity::run_holds_execution_slot(&run),
        "the unproven start keeps the endpoint slot held fail-closed: {run:?}"
    );
    assert!(
        result_for(&fx, "verification_argv[0]").is_none(),
        "no terminal refusal marker without bound stop proof"
    );

    let fence_at = deadline + remote_verify::VERIFY_STOP_RECONCILE_BOUND_SECONDS;
    drive_at(&fx, &remote, fence_at);
    let run = runs(&fx).pop().expect("a run row exists");
    assert_eq!(run.phase, "stopping", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_ne!(
        detail["stop_fenced"],
        json!(true),
        "an Observe is minted before the fence: {detail}"
    );
    assert_eq!(
        detail["stop_observe_attempted"],
        json!(true),
        "the post-stop Observe attempt is recorded: {detail}"
    );
    assert_eq!(
        factory.sent().len(),
        2,
        "one Observe minted before the fence"
    );
    assert_eq!(factory.sent()[1].operation_kind, OperationKind::Observe);
    assert!(
        workloop_core::capacity::run_holds_execution_slot(&run),
        "the observed run still holds the slot fail-closed: {run:?}"
    );

    drive_at(&fx, &remote, fence_at + 1);
    let run = runs(&fx).pop().expect("a run row exists");
    assert_eq!(run.phase, "stopping", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(
        detail["stop_fenced"],
        json!(true),
        "past deadline + reconcile bound the mints are fenced: {detail}"
    );
    assert_eq!(
        factory.sent().len(),
        2,
        "no stop/observe mint past the fence"
    );
    assert!(
        workloop_core::capacity::run_holds_execution_slot(&run),
        "the fenced run still holds the slot fail-closed: {run:?}"
    );

    // The verified transient `refused:limit_exceeded` start proves the
    // endpoint admitted no writer, so the prepared deadline guard may
    // still refuse such a run outright.
    let refused_fx = fixture("prepared-limit-exceeded-deadline", argv_set, vec![]);
    let refused_aid = refused_fx.handoff.artifact_id.clone();
    refused_fx
        .store
        .transact(|tx| {
            let mut row = run_row(&refused_aid, EXECUTOR, INCARNATION, "prepared");
            row.deadline_unix_seconds = deadline;
            row.detail = Some(
                json!({
                    "limits": limits(),
                    "queue_seq": refused_fx.handoff.recorded_seq,
                    "queued_unix_seconds": NOW - 10,
                    "ready_unix_seconds": NOW - 10,
                    "op_counts": {"prepare": 1, "start": 1},
                    "start_admission_refused": true,
                })
                .to_string(),
            );
            row.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })
        })
        .unwrap();
    let (refused_driver, refused_factory) = ScriptedFactory::up(vec![]);
    let refused_remote = drive_with(&refused_fx, refused_driver);
    drive_at(&refused_fx, &refused_remote, deadline);
    let run = runs(&refused_fx).pop().expect("a run row exists");
    assert_eq!(run.phase, "refused", "{run:?}");
    assert!(
        !workloop_core::capacity::run_holds_execution_slot(&run),
        "a proven transient refusal admits no writer: {run:?}"
    );
    assert!(
        refused_factory.sent().is_empty(),
        "no stop op for a proven no-writer refusal"
    );
    let _ = std::fs::remove_dir_all(&fx.root);
    let _ = std::fs::remove_dir_all(&refused_fx.root);
}

/// INV-014: a prepared run whose detail cannot prove what start
/// ordinals were spent fails closed at the deadline exactly like a
/// spent unproven start: it enters stop reconciliation and holds the
/// endpoint slot without a terminal refusal.
#[test]
fn prepared_unreadable_detail_deadline_fails_closed_without_release() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    for (tag, raw_detail) in [
        ("prepared-corrupt-detail-deadline", Some("not json")),
        ("prepared-absent-detail-deadline", None),
    ] {
        let fx = fixture(tag, argv_set.clone(), vec![]);
        let aid = fx.handoff.artifact_id.clone();
        fx.store
            .transact(|tx| {
                let mut row = run_row(&aid, EXECUTOR, INCARNATION, "prepared");
                row.deadline_unix_seconds = NOW;
                row.detail = raw_detail.map(str::to_string);
                row.updated_seq = tx.alloc_seq()?;
                tx.apply(&Effect::UpsertVerificationRun {
                    run: row,
                    expected_seq: 0,
                })
            })
            .unwrap();
        let (driver, factory) = ScriptedFactory::up(vec![json!({
            "status": "unknown",
            "reason": "unknown",
            "diagnostic": "no process record to stop",
        })]);
        let remote = drive_with(&fx, driver);
        drive_at(&fx, &remote, NOW);
        let run = runs(&fx).pop().expect("a run row exists");
        assert_eq!(run.phase, "stopping", "{tag}: {run:?}");
        assert!(
            run.stop_intent,
            "{tag}: the fail-closed guard commits stop intent: {run:?}"
        );
        assert_eq!(
            factory.sent().len(),
            1,
            "{tag}: the unreadable-detail run asks the endpoint to stop once"
        );
        assert_eq!(factory.sent()[0].operation_kind, OperationKind::RequestStop);
        assert!(
            workloop_core::capacity::run_holds_execution_slot(&run),
            "{tag}: the unreadable detail keeps the slot held fail-closed: {run:?}"
        );
        assert!(
            result_for(&fx, "verification_argv[0]").is_none(),
            "{tag}: no terminal refusal marker without bound stop proof"
        );
        let _ = std::fs::remove_dir_all(&fx.root);
    }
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

/// #854: the collector records the typed exit-contract outcomes as
/// distinct terminal rows under the parsed resolved environment
/// digest — never as `Fail`, never under the operational marker —
/// while `unavailable` keeps the operational marker.
#[test]
fn typed_exit_contract_outcomes_record_distinct_rows_on_the_collector() {
    let argv = vec![
        vec![
            workloop_core::domain::VERIFICATION_TYPED_EXIT_CONTRACT_TOKEN.into(),
            "sh".into(),
            "-c".into(),
            "exit 2".into(),
        ],
        vec![
            workloop_core::domain::VERIFICATION_TYPED_EXIT_CONTRACT_TOKEN.into(),
            "sh".into(),
            "-c".into(),
            "exit 3".into(),
        ],
        vec![
            workloop_core::domain::VERIFICATION_TYPED_EXIT_CONTRACT_TOKEN.into(),
            "sh".into(),
            "-c".into(),
            "exit 0".into(),
        ],
    ];
    let fixture = fixture("typed-outcomes", argv.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let verification_id = format!("verify/{aid}");
    let raw = verify_result(&verification_id, aid, &fixture.produced, &argv, "pass");
    let mut proof = VerifyResultV1::parse(&raw, 64).unwrap();
    proof.results[0].outcome = "insufficient".into();
    proof.results[0].exit_code = Some(2);
    proof.results[1].outcome = "infrastructure_error".into();
    proof.results[1].exit_code = Some(3);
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
    assert_eq!(run.phase, "acknowledged", "{run:?}");
    let parsed = VerifyResultV1::parse(&evidence, 64).unwrap();
    for (requirement, expected) in [
        ("verification_argv[0]", VerificationOutcome::Insufficient),
        (
            "verification_argv[1]",
            VerificationOutcome::InfrastructureError,
        ),
        ("verification_argv[2]", VerificationOutcome::Pass),
    ] {
        let row = result_for(&fixture, requirement).unwrap();
        assert_eq!(row.result, expected, "{requirement}");
        assert_eq!(
            row.environment_digest, parsed.environment_digest,
            "{requirement}: a typed outcome binds the resolved environment"
        );
        assert!(!is_bound_marker(&row.environment_digest));
    }
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// #854 (shadow review round 2): the typed exit-contract outcomes are
/// non-verdicts — the collector records them under the resolved
/// environment but holds no finality over the binding: the slot stays
/// re-runnable, a post-repair verdict supersedes the typed row, a
/// recorded verdict stands over an incoming non-verdict, and only a
/// contradicting verdict (Pass vs Fail) contests the slot.
#[test]
fn typed_collector_rows_are_superseded_by_a_verdict_and_contest_pass_vs_fail() {
    let argv = vec![
        vec![
            workloop_core::domain::VERIFICATION_TYPED_EXIT_CONTRACT_TOKEN.into(),
            "sh".into(),
            "-c".into(),
            "exit 2".into(),
        ],
        vec!["cargo".into(), "test".into()],
        vec!["cargo".into(), "check".into()],
    ];
    let fixture = fixture("typed-collector-finality", argv.clone(), vec![]);
    let aid = &fixture.handoff.artifact_id;
    let produce = |attempt: &str, outcomes: [&str; 3]| {
        let raw = verify_result(attempt, aid, &fixture.produced, &argv, "pass");
        let mut proof = VerifyResultV1::parse(&raw, 64).unwrap();
        for (item, outcome) in proof.results.iter_mut().zip(outcomes) {
            item.outcome = outcome.into();
            item.exit_code = match outcome {
                "pass" => Some(0),
                "fail" => Some(1),
                "insufficient" => Some(2),
                "infrastructure_error" => Some(3),
                _ => None,
            };
        }
        proof.result_set_digest = verify_result_set_digest(&proof.results).unwrap();
        proof.to_canonical_bytes().unwrap()
    };
    let first = produce(
        &format!("verify/{aid}"),
        ["insufficient", "inconclusive", "inconclusive"],
    );
    let second = produce(&format!("verify/{aid}/1"), ["pass", "pass", "inconclusive"]);
    let third = produce(&format!("verify/{aid}/2"), ["fail", "pass", "pass"]);
    let (driver, factory) = ScriptedFactory::up(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-1", &first),
        acknowledged(),
    ]);
    let remote = drive_with(&fixture, driver);
    drive(&fixture, &remote);
    assert_eq!(
        result_for(&fixture, "verification_argv[0]").unwrap().result,
        VerificationOutcome::Insufficient
    );

    // The typed row is not settled: the drive re-runs the slot and the
    // post-repair verdict supersedes it under the same binding.
    factory.feed(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-2", &second),
        acknowledged(),
    ]);
    drive(&fixture, &remote);
    let repaired = result_for(&fixture, "verification_argv[0]").unwrap();
    assert_eq!(
        repaired.result,
        VerificationOutcome::Pass,
        "a post-repair Pass supersedes the typed non-verdict: {repaired:?}"
    );
    assert!(
        !is_conflict_bound_marker(&repaired.environment_digest),
        "the repair is never a contest: {repaired:?}"
    );
    assert_eq!(
        result_for(&fixture, "verification_argv[1]").unwrap().result,
        VerificationOutcome::Pass
    );

    // Verdict-vs-verdict contradiction still contests: the recorded
    // Pass against an incoming Fail writes the conflict marker.
    factory.feed(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-3", &third),
        acknowledged(),
    ]);
    drive(&fixture, &remote);
    let contested = result_for(&fixture, "verification_argv[0]").unwrap();
    assert_eq!(contested.result, VerificationOutcome::Inconclusive);
    assert!(
        is_conflict_bound_marker(&contested.environment_digest),
        "a contradicting Fail contests the recorded Pass: {contested:?}"
    );
    assert_eq!(
        result_for(&fixture, "verification_argv[1]").unwrap().result,
        VerificationOutcome::Pass,
        "a same-verdict re-delivery leaves the recorded Pass standing"
    );
    assert_eq!(
        result_for(&fixture, "verification_argv[2]").unwrap().result,
        VerificationOutcome::Pass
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

// =====================================================================
// #891: verification slot queue fairness, wedge recovery and durable
// queue/service metrics over a multi-Work fixture.
// =====================================================================

struct MultiRequest {
    artifact_id: String,
    handoff: ArtifactHandoff,
    seed: HandoffSeed,
    argv: Vec<Vec<String>>,
    produced: String,
}

struct MultiFixture {
    root: PathBuf,
    store: SqliteStore,
    layout: HandoffLayout,
    requests: Vec<MultiRequest>,
}

/// Admit `work_counts.len()` Works (one Execution each) with the given
/// number of acknowledged remote-verification requests per Work — the
/// six-Work / 12–14-request load shape the #891 fixture names.
fn multi_fixture(tag: &str, work_counts: &[usize], argv: Vec<Vec<String>>) -> MultiFixture {
    let root = tmp_root(tag);
    let store = SqliteStore::in_memory(work_counts.len().max(1) as u32).unwrap();
    let repository = root.join("artifacts.git");
    git(&root, &["init", "--bare", "artifacts.git"]);
    let ws = root.join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    git(&ws, &["init", "-b", "main"]);
    git(&ws, &["config", "user.email", "fixture@example"]);
    git(&ws, &["config", "user.name", "fixture"]);
    std::fs::write(ws.join("seed.txt"), "base").unwrap();
    git(&ws, &["add", "."]);
    git(&ws, &["commit", "-qm", "base"]);
    let base = git(&ws, &["rev-parse", "HEAD"]);
    std::fs::write(ws.join("artifact.json"), "{\"ok\":true}").unwrap();
    git(&ws, &["add", "."]);
    git(&ws, &["commit", "-qm", "produced"]);
    let produced = git(&ws, &["rev-parse", "HEAD"]);
    let ws_root = root.join("ws-root");
    std::fs::create_dir_all(&ws_root).unwrap();
    let mut requests = Vec::new();
    for (w_idx, count) in work_counts.iter().enumerate() {
        let (work_id, eid) = admit(&store, &format!("k-{tag}-{w_idx}"), argv.clone(), vec![]);
        for r in 0..*count {
            let inv_id = format!("inv-{tag}-{w_idx}-{r}");
            let request_id = format!("{}:inv:{}", eid.0, r);
            let aid = format!("{inv_id}/patch");
            git(
                &ws,
                &[
                    "push",
                    repository.to_str().unwrap(),
                    &format!("{produced}:{}", artifact_ref(&aid)),
                ],
            );
            let invocation = Invocation {
                id: InvocationId(inv_id),
                request_id: request_id.clone(),
                execution_id: eid.clone(),
                role: InvocationRole::Coding,
                state: InvocationState::Done,
                process_identity: None,
                required_artifacts: vec![RequiredArtifact {
                    kind: "patch".into(),
                    path: "artifact.json".into(),
                    expected_digest: None,
                }],
                evidence_refs: vec![],
                descendants: vec![],
            };
            let handoff = ArtifactHandoff {
                artifact_id: aid.clone(),
                invocation_id: invocation.id.clone(),
                request_id: request_id.clone(),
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
            let handoff = store
                .transact(|tx| {
                    if tx.request(&request_id)?.is_none() {
                        tx.apply(&Effect::InsertRequest {
                            request: InvocationRequest {
                                request_id: request_id.clone(),
                                work_id: work_id.clone(),
                                execution_id: eid.clone(),
                                role: InvocationRole::Coding,
                                spec_revision: 1,
                                payload: json!({}),
                                adapter_binding: None,
                                placement: None,
                                resume_note: None,
                            },
                        })?;
                    }
                    tx.apply(&Effect::InsertInvocation {
                        invocation: invocation.clone(),
                    })?;
                    let seq = tx.alloc_seq()?;
                    let mut row = handoff.clone();
                    row.recorded_seq = seq;
                    tx.apply(&Effect::UpsertHandoff {
                        handoff: row.clone(),
                        expected_seq: 0,
                    })?;
                    Ok::<_, workloop_core::store::StoreError>(row)
                })
                .unwrap();
            let branch = format!("work/{}", work_id.0);
            let seed = HandoffSeed {
                invocation,
                base: base.clone(),
                branch_start: String::new(),
                branch,
                work_id: work_id.clone(),
                request_digest: String::new(),
                verification_argv: argv.clone(),
                verification_writable_paths: vec![],
                verification_egress_hosts: vec![],
            };
            requests.push(MultiRequest {
                artifact_id: aid,
                handoff,
                seed,
                argv: argv.clone(),
                produced: produced.clone(),
            });
        }
    }
    let layout = HandoffLayout {
        repository,
        workspace_root: ws_root,
        out_root: root.join("out"),
        state_root: None,
        verification: None,
        verification_placement: PlacementTarget::Remote,
        remote_verification_executor: Some(EXECUTOR.into()),
        remote_verify: None,
    };
    MultiFixture {
        root,
        store,
        layout,
        requests,
    }
}

#[derive(Clone)]
struct QueueInfo {
    artifact_id: String,
    produced: String,
    argv: Vec<Vec<String>>,
    outcome: String,
}

struct QueueState {
    incarnation: String,
    info: HashMap<String, QueueInfo>,
    prepared: std::collections::HashSet<String>,
    started: std::collections::HashSet<String>,
    stopped: std::collections::HashSet<String>,
    acked: std::collections::HashSet<String>,
    active: Option<String>,
    observes: HashMap<String, u32>,
    fail_next_start: std::collections::HashSet<String>,
    sent: Vec<(String, OperationKind)>,
    spawns: HashMap<String, usize>,
    starts: HashMap<String, usize>,
    completion_order: Vec<String>,
}

/// A deterministic single-slot endpoint: one live request at a time,
/// first start while busy answers the transient `refused:
/// limit_exceeded`, duplicate starts replay `started` without spawning,
/// observe completes on the second poll, and collect serves evidence
/// built for the registered request with the same digest recipe the
/// real verifier uses.
#[derive(Clone)]
struct QueueFactory {
    state: Arc<Mutex<QueueState>>,
}

impl QueueFactory {
    fn new() -> (Arc<ProtocolDriver>, Self) {
        let factory = Self {
            state: Arc::new(Mutex::new(QueueState {
                incarnation: INCARNATION.into(),
                info: HashMap::new(),
                prepared: std::collections::HashSet::new(),
                started: std::collections::HashSet::new(),
                stopped: std::collections::HashSet::new(),
                acked: std::collections::HashSet::new(),
                active: None,
                observes: HashMap::new(),
                fail_next_start: std::collections::HashSet::new(),
                sent: Vec::new(),
                spawns: HashMap::new(),
                starts: HashMap::new(),
                completion_order: Vec::new(),
            })),
        };
        let driver = Arc::new(ProtocolDriver::new(Arc::new(factory.clone())));
        (driver, factory)
    }

    fn register(&self, verification_id: &str, info: QueueInfo) {
        self.state
            .lock()
            .unwrap()
            .info
            .insert(verification_id.to_string(), info);
    }

    fn restart_as(&self, incarnation: &str) {
        self.state.lock().unwrap().incarnation = incarnation.to_string();
    }

    fn sent(&self) -> Vec<(String, OperationKind)> {
        self.state.lock().unwrap().sent.clone()
    }

    fn spawns(&self, request_id: &str) -> usize {
        self.state
            .lock()
            .unwrap()
            .spawns
            .get(request_id)
            .copied()
            .unwrap_or(0)
    }

    fn starts(&self, request_id: &str) -> usize {
        self.state
            .lock()
            .unwrap()
            .starts
            .get(request_id)
            .copied()
            .unwrap_or(0)
    }

    fn completion_order(&self) -> Vec<String> {
        self.state.lock().unwrap().completion_order.clone()
    }
}

impl RemoteSessionFactory for QueueFactory {
    fn open(
        &self,
        _endpoint: &BoundEndpoint,
        _now_unix_ms: i64,
    ) -> Result<Box<dyn RemoteTransport>, RemoteDispatchError> {
        let incarnation = self.state.lock().unwrap().incarnation.clone();
        Ok(Box::new(QueueTransport {
            state: self.state.clone(),
            incarnation,
            capabilities: vec!["artifact_verification".into()],
        }))
    }
}

struct QueueTransport {
    state: Arc<Mutex<QueueState>>,
    incarnation: String,
    capabilities: Vec<String>,
}

impl RemoteTransport for QueueTransport {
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
        let mut state = self.state.lock().unwrap();
        let request_id = command.request_id.clone();
        state
            .sent
            .push((request_id.clone(), command.operation_kind));
        let result = match command.operation_kind {
            OperationKind::Prepare => {
                state.prepared.insert(request_id.clone());
                prepared()
            }
            OperationKind::Start => {
                if state.fail_next_start.remove(&request_id) {
                    return Err(TransportError {
                        detail: "scripted start transport fault".into(),
                    });
                }
                *state.starts.entry(request_id.clone()).or_insert(0) += 1;
                if state.started.contains(&request_id) {
                    started()
                } else if let Some(other) = &state.active {
                    if other != &request_id {
                        json!({"status": "refused", "reason": "limit_exceeded", "diagnostic": "the endpoint's single execution slot is occupied"})
                    } else {
                        started()
                    }
                } else {
                    state.active = Some(request_id.clone());
                    state.started.insert(request_id.clone());
                    *state.spawns.entry(request_id.clone()).or_insert(0) += 1;
                    started()
                }
            }
            OperationKind::Observe => {
                if state.stopped.contains(&request_id) {
                    stopped(&state.incarnation)
                } else {
                    let count = state.observes.entry(request_id.clone()).or_insert(0);
                    *count += 1;
                    if *count >= 2 {
                        state.stopped.insert(request_id.clone());
                        if state.active.as_deref() == Some(request_id.as_str()) {
                            state.active = None;
                        }
                        stopped(&state.incarnation)
                    } else if state.started.contains(&request_id) {
                        running()
                    } else {
                        json!({"status": "unknown", "reason": "unknown", "diagnostic": "no process record exists"})
                    }
                }
            }
            OperationKind::RequestStop => {
                state.stopped.insert(request_id.clone());
                if state.active.as_deref() == Some(request_id.as_str()) {
                    state.active = None;
                }
                stopped(&state.incarnation)
            }
            OperationKind::Collect => {
                if let Some(info) = state.info.get(&request_id) {
                    let evidence = verify_result(
                        &request_id,
                        &info.artifact_id,
                        &info.produced,
                        &info.argv,
                        &info.outcome,
                    );
                    collected("col-1", &evidence)
                } else {
                    json!({"status": "invalid", "reason": "collection_invalid", "diagnostic": "no registered request"})
                }
            }
            OperationKind::Acknowledge => {
                if state.acked.insert(request_id.clone()) {
                    state.completion_order.push(request_id.clone());
                }
                if state.active.as_deref() == Some(request_id.as_str()) {
                    state.active = None;
                }
                acknowledged()
            }
        };
        ExecutorReceiptV1::new(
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
        })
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

fn drive_multi(remote: &RemoteVerifyDrive, fx: &MultiFixture, index: usize, now: i64) {
    let req = &fx.requests[index];
    let recorded: HashMap<String, VerificationResult> = fx
        .store
        .transact(|tx| tx.verification_results(&req.artifact_id))
        .unwrap()
        .into_iter()
        .map(|r| (r.requirement.clone(), r))
        .collect();
    remote_verify::drive(
        &fx.store,
        &fx.layout,
        remote,
        &VerifySubject::Handoff(req.handoff.clone()),
        &VerifySpec::from(&req.seed),
        &recorded,
        now,
    )
    .unwrap();
}

fn runs_for(store: &SqliteStore, artifact_id: &str) -> Vec<VerificationRunRecord> {
    let mut runs = store
        .transact(|tx| tx.verification_runs_for_artifact(artifact_id))
        .unwrap();
    runs.sort_by_key(|r| r.updated_seq);
    runs
}

fn result_for_multi(store: &SqliteStore, artifact_id: &str) -> Option<VerificationResult> {
    store
        .transact(|tx| tx.verification_results(artifact_id))
        .unwrap()
        .into_iter()
        .next()
}

fn queue_remote(port: Arc<ProtocolDriver>) -> RemoteVerifyDrive {
    RemoteVerifyDrive {
        port: port as Arc<dyn RemoteDispatch>,
        endpoint: bound_endpoint(EXECUTOR),
        limits: limits(),
        scratch_root: std::env::temp_dir(),
        profile_id: FIXTURE_ISOLATION_PROFILE_ID.into(),
    }
}

/// #891 acceptance: 6 concurrent Works / 14 verification requests on
/// one single-slot endpoint. A healthy holder plus 13 queued requests
/// drain in FIFO enqueue order even when the sweep drives them in
/// reverse creation order; a continuously ready queue cannot be
/// overtaken by newer arrivals, every request spawns once, real
/// failures stay failures, and wait/service/utilization are durable.
#[test]
fn six_work_fourteen_request_fixture_drains_fifo_with_measured_wait_and_service() {
    let argv = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fx = multi_fixture("queue-six", &[2, 2, 2, 2, 3, 3], argv.clone());
    assert_eq!(fx.requests.len(), 14);
    let (driver, endpoint) = QueueFactory::new();
    for (index, req) in fx.requests.iter().enumerate() {
        endpoint.register(
            &format!("verify/{}", req.artifact_id),
            QueueInfo {
                artifact_id: req.artifact_id.clone(),
                produced: req.produced.clone(),
                argv: req.argv.clone(),
                outcome: if index == 12 { "fail" } else { "pass" }.into(),
            },
        );
    }
    let remote = queue_remote(driver);
    // Hold the slot with request 0, then let every other request
    // prepare in reverse order — all 13 become slot-queue waiters.
    drive_multi(&remote, &fx, 0, NOW);
    for index in (1..14).rev() {
        drive_multi(&remote, &fx, index, NOW + 1);
    }
    for req in &fx.requests[1..] {
        let run = runs_for(&fx.store, &req.artifact_id).pop().unwrap();
        assert_eq!(run.phase, "prepared", "{} queued prepared", req.artifact_id);
    }
    // Capacity projection exposes the queue positions, wait class and
    // typed wait reason — the single-slot wait is normal, not a wedge.
    let QueryResult::Found { value: view, .. } = fx
        .store
        .transact(|tx| workloop_core::projection::capacity(tx))
        .unwrap()
    else {
        panic!("capacity view");
    };
    assert_eq!(view.verification_queue.len(), 14);
    let entry_for = |artifact_id: &str| {
        view.verification_queue
            .iter()
            .find(|e| e.artifact_id == artifact_id)
            .unwrap()
    };
    let holder = entry_for(&fx.requests[0].artifact_id);
    assert!(holder.slot_holder);
    assert_eq!(holder.wait_class, "in_service");
    let first_waiter = entry_for(&fx.requests[1].artifact_id);
    assert!(!first_waiter.slot_holder);
    assert_eq!(first_waiter.wait_class, "normal_slot_wait");
    assert_eq!(first_waiter.queue_position, Some(1));
    assert_eq!(first_waiter.wait_reason.as_deref(), Some("slot_busy"));
    assert_eq!(
        entry_for(&fx.requests[13].artifact_id).queue_position,
        Some(13)
    );
    assert!(
        view.verification_queue
            .iter()
            .all(|e| e.wait_class != "wedge_orphaned_subject"),
        "ordinary single-slot wait is never classified as a wedge: {:?}",
        view.verification_queue
    );

    // Drain. The sweep deliberately drives newest-first every pass; a
    // FIFO queue still completes the requests in enqueue order.
    let mut completed = false;
    for pass in 2..200i64 {
        let now = NOW + pass;
        for index in (0..14).rev() {
            drive_multi(&remote, &fx, index, now);
        }
        let done = fx.requests.iter().all(|req| {
            runs_for(&fx.store, &req.artifact_id)
                .last()
                .is_some_and(|r| r.phase == "acknowledged")
        });
        if done {
            completed = true;
            break;
        }
    }
    assert!(completed, "every request drained within the bounded passes");
    let expected_order: Vec<String> = fx
        .requests
        .iter()
        .map(|req| format!("verify/{}", req.artifact_id))
        .collect();
    assert_eq!(
        endpoint.completion_order(),
        expected_order,
        "the slot queue completes in bounded FIFO enqueue order"
    );
    let mut max_wait = 0i64;
    let mut service_total = 0i64;
    for (index, req) in fx.requests.iter().enumerate() {
        let run = runs_for(&fx.store, &req.artifact_id).pop().unwrap();
        assert_eq!(run.phase, "acknowledged", "{run:?}");
        let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
        assert!(detail["queue_seq"].is_i64(), "{detail}");
        assert!(detail["queued_unix_seconds"].is_i64(), "{detail}");
        assert!(detail["ready_unix_seconds"].is_i64(), "{detail}");
        assert!(detail["slot_acquired_unix_seconds"].is_i64(), "{detail}");
        assert!(detail["slot_released_unix_seconds"].is_i64(), "{detail}");
        let wait = detail["queue_wait_unix_seconds"].as_i64().unwrap();
        let service = detail["service_unix_seconds"].as_i64().unwrap();
        assert!(wait >= 0 && service >= 0, "{detail}");
        max_wait = max_wait.max(wait);
        service_total += service;
        let result = result_for_multi(&fx.store, &req.artifact_id).expect("a result row");
        if index == 12 {
            assert_eq!(
                result.result,
                VerificationOutcome::Fail,
                "a real verification failure is never reported as success"
            );
        } else {
            assert_eq!(
                result.result,
                VerificationOutcome::Pass,
                "{}",
                req.artifact_id
            );
        }
        let verification_id = format!("verify/{}", req.artifact_id);
        assert_eq!(
            endpoint.spawns(&verification_id),
            1,
            "one writer per request"
        );
        assert_eq!(
            endpoint.starts(&verification_id),
            1,
            "one admission mint per request"
        );
    }
    assert!(max_wait > 0, "queue wait is measurable across the fixture");
    assert!(
        service_total > 0,
        "service time is measurable across the fixture"
    );

    // Durable aggregate metrics: no live reservation leak, full
    // utilization surface, success/failure reasons accounted.
    let QueryResult::Found { value: view, .. } = fx
        .store
        .transact(|tx| workloop_core::projection::capacity(tx))
        .unwrap()
    else {
        panic!("capacity view");
    };
    assert!(view.verification_queue.is_empty(), "no live run left");
    let metrics = &view.verification_metrics;
    assert_eq!(metrics.total_runs, 14);
    assert_eq!(metrics.acknowledged_runs, 14);
    assert_eq!(metrics.live_runs, 0);
    assert_eq!(metrics.queue_wait_runs, 14);
    assert_eq!(metrics.service_runs, 14);
    assert_eq!(metrics.queue_wait_seconds_max, max_wait);
    assert_eq!(metrics.service_seconds_total, service_total);
    assert!(metrics.observation_window_seconds > 0);
    let utilization = metrics.slot_utilization.expect("utilization measured");
    assert!(utilization > 0.0 && utilization <= 1.0, "{utilization}");
    let _ = std::fs::remove_dir_all(&fx.root);
}

/// #891 unreceipted start recovery: two prepared runs that each spent
/// a start ordinal without a receipt must not defer one another into a
/// mutual wedge. The provider re-mints under fresh ordinals, the
/// endpoint answers `limit_exceeded` for the loser (transient, never a
/// second process), and the winner's stop proof frees the slot so both
/// complete. `limit_exceeded` no longer holds the slot as possibly-
/// live, so the loser parks in the ordinary queue wait.
#[test]
fn two_unreceipted_start_runs_do_not_wedge_and_spawn_once_each() {
    let argv = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fx = multi_fixture("queue-unreceipted", &[1, 1], argv.clone());
    let (driver, endpoint) = QueueFactory::new();
    for req in &fx.requests {
        endpoint.register(
            &format!("verify/{}", req.artifact_id),
            QueueInfo {
                artifact_id: req.artifact_id.clone(),
                produced: req.produced.clone(),
                argv: req.argv.clone(),
                outcome: "pass".into(),
            },
        );
    }
    // Seed both runs prepared with a spent start ordinal and no receipt
    // (the durable shape a faulted start send leaves behind).
    for req in &fx.requests {
        let aid = &req.artifact_id;
        fx.store
            .transact(|tx| {
                let mut row = run_row(aid, EXECUTOR, INCARNATION, "prepared");
                row.detail = Some(
                    json!({
                        "prepared_id": "prep-1",
                        "op_counts": {"prepare": 1, "start": 1},
                        "limits": limits(),
                        "queue_seq": req.handoff.recorded_seq,
                        "queued_unix_seconds": NOW,
                        "ready_unix_seconds": NOW,
                    })
                    .to_string(),
                );
                row.updated_seq = tx.alloc_seq()?;
                tx.apply(&Effect::UpsertVerificationRun {
                    run: row,
                    expected_seq: 0,
                })
            })
            .unwrap();
    }
    let remote = queue_remote(driver);
    let mut completed = false;
    for pass in 0..80i64 {
        for index in (0..2).rev() {
            drive_multi(&remote, &fx, index, NOW + pass);
        }
        if fx.requests.iter().all(|req| {
            runs_for(&fx.store, &req.artifact_id)
                .last()
                .is_some_and(|r| r.phase == "acknowledged")
        }) {
            completed = true;
            break;
        }
    }
    assert!(
        completed,
        "the unproven-start pair converges, never wedges: {:?}",
        fx.requests
            .iter()
            .map(|req| runs_for(&fx.store, &req.artifact_id))
            .collect::<Vec<_>>()
    );
    for req in &fx.requests {
        let verification_id = format!("verify/{}", req.artifact_id);
        assert_eq!(endpoint.spawns(&verification_id), 1, "no duplicate spawn");
        assert_eq!(
            endpoint.starts(&verification_id),
            if req.artifact_id == fx.requests[1].artifact_id {
                1
            } else {
                2
            },
            "the loser spends one transient refusal then one admitted start"
        );
        let run = runs_for(&fx.store, &req.artifact_id).pop().unwrap();
        assert_eq!(run.phase, "acknowledged", "{run:?}");
        let result = result_for_multi(&fx.store, &req.artifact_id).unwrap();
        assert_eq!(result.result, VerificationOutcome::Pass);
    }
    let live = fx
        .store
        .transact(|tx| tx.verification_runs())
        .unwrap()
        .into_iter()
        .filter(|r| !r.is_terminal())
        .count();
    assert_eq!(live, 0, "no reservation leak after the pair settles");
    let _ = std::fs::remove_dir_all(&fx.root);
}

/// #891 dead-request recovery and wedge distinction: a live run with
/// no driveable subject is classified `wedge_orphaned_subject` in the
/// capacity view, and recovery settles it after a bound stop proof.
/// A dead incarnation loses the run without sending a stop; a
/// prepared no-start orphan settles with no writer possible.
#[test]
fn orphaned_live_runs_are_recovered_and_distinguished_from_a_normal_wait() {
    let argv = vec![vec!["true".to_string()]];
    let fx = multi_fixture("queue-orphan", &[1], argv);
    let (driver, endpoint) = QueueFactory::new();
    let remote = queue_remote(driver);
    // Orphan subjects: a handoff row whose invocation/request is gone.
    // The handoff write passes the subject gate, while the sweep can no
    // longer build a driveable seed for the live run.
    let base_handoff = fx.requests[0].handoff.clone();
    let seeds = [
        ("orphan/a", "started"),
        ("orphan/b", "prepared"),
        ("orphan/c", "started"),
    ];
    for (aid, phase) in seeds {
        fx.store
            .transact(|tx| {
                let seq = tx.alloc_seq()?;
                let mut handoff = base_handoff.clone();
                handoff.artifact_id = aid.to_string();
                handoff.request_id = format!("missing-invocation-{aid}");
                handoff.recorded_seq = seq;
                tx.apply(&Effect::UpsertHandoff {
                    handoff,
                    expected_seq: 0,
                })?;
                let mut row = run_row(aid, EXECUTOR, INCARNATION, phase);
                row.detail = Some(
                    json!({
                        "prepared_id": "prep-1",
                        "op_counts": {"prepare": 1, "start": if phase == "started" { 1 } else { 0 }},
                        "queued_unix_seconds": NOW,
                        "ready_unix_seconds": NOW,
                        "slot_acquired_unix_seconds": if phase == "started" { Some(NOW) } else { None::<i64> },
                    })
                    .to_string(),
                );
                row.updated_seq = tx.alloc_seq()?;
                tx.apply(&Effect::UpsertVerificationRun {
                    run: row,
                    expected_seq: 0,
                })
            })
            .unwrap();
    }
    let QueryResult::Found { value: view, .. } = fx
        .store
        .transact(|tx| workloop_core::projection::capacity(tx))
        .unwrap()
    else {
        panic!("capacity view");
    };
    assert_eq!(view.verification_queue.len(), 3);
    for entry in &view.verification_queue {
        assert_eq!(entry.wait_class, "wedge_orphaned_subject", "{entry:?}");
        assert_eq!(
            entry.failure_reason.as_deref(),
            Some("missing_invocation_subject")
        );
    }

    // Started orphan under the live incarnation: request_stop yields the
    // bound proof, then the run settles lost with its metrics closed.
    let run_a = runs_for(&fx.store, "orphan/a").pop().unwrap();
    remote_verify::recover_orphan_run(&fx.store, &remote, run_a, NOW + 5).unwrap();
    let run_a = runs_for(&fx.store, "orphan/a").pop().unwrap();
    assert_eq!(run_a.phase, "lost", "{run_a:?}");
    let detail: Value = serde_json::from_str(run_a.detail.as_deref().unwrap()).unwrap();
    assert!(detail["slot_released_unix_seconds"].is_i64(), "{detail}");
    assert!(detail["service_unix_seconds"].is_i64(), "{detail}");
    assert_eq!(
        endpoint
            .state
            .lock()
            .unwrap()
            .sent
            .iter()
            .filter(|(id, _)| id == "verify/orphan/a")
            .count(),
        1,
        "one bound request_stop issued"
    );

    // Prepared no-start orphan: no writer is possible, so it settles
    // without any wire command.
    let before = endpoint.sent().len();
    let run_b = runs_for(&fx.store, "orphan/b").pop().unwrap();
    remote_verify::recover_orphan_run(&fx.store, &remote, run_b, NOW + 6).unwrap();
    assert_eq!(runs_for(&fx.store, "orphan/b").pop().unwrap().phase, "lost");
    assert_eq!(
        endpoint.sent().len(),
        before,
        "no wire op for a no-writer orphan"
    );

    // Dead incarnation orphan: the endpoint answers under boot-2, so
    // the bound run is lost without issuing a stop under a foreign
    // incarnation.
    endpoint.restart_as("boot-2");
    let before = endpoint.sent().len();
    let run_c = runs_for(&fx.store, "orphan/c").pop().unwrap();
    remote_verify::recover_orphan_run(&fx.store, &remote, run_c, NOW + 7).unwrap();
    let run_c = runs_for(&fx.store, "orphan/c").pop().unwrap();
    assert_eq!(run_c.phase, "lost", "{run_c:?}");
    assert!(
        run_c
            .detail
            .as_deref()
            .unwrap_or_default()
            .contains("bound incarnation"),
        "{run_c:?}"
    );
    assert_eq!(
        endpoint.sent().len(),
        before,
        "no stop under a foreign incarnation"
    );

    let QueryResult::Found { value: view, .. } = fx
        .store
        .transact(|tx| workloop_core::projection::capacity(tx))
        .unwrap()
    else {
        panic!("capacity view");
    };
    assert!(view.verification_queue.is_empty(), "wedge queue drained");
    assert_eq!(view.verification_metrics.lost_runs, 3);
    assert_eq!(view.verification_metrics.live_runs, 0);
    assert_eq!(view.verification_metrics.service_runs, 2);
    let _ = std::fs::remove_dir_all(&fx.root);
}

/// #891 late/stale evidence: evidence bound to the old produced commit
/// is never accepted after the artifact revision moved — the run
/// settles refused with a bounded marker, never a Pass/Fail for the
/// new revision.
#[test]
fn late_evidence_for_a_stale_revision_is_refused_not_accepted() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("stale-late", argv_set.clone(), vec![]);
    let aid = fixture.handoff.artifact_id.clone();
    let verification_id = format!("verify/{aid}");
    // Pass 1: prepare + start under the old produced commit.
    let (driver, factory) = ScriptedFactory::up(vec![prepared(), started()]);
    let remote = drive_with(&fixture, driver);
    drive(&fixture, &remote);
    assert_eq!(runs(&fixture).pop().unwrap().phase, "started");

    // Move the artifact revision: a new produced commit under the same
    // artifact ref, and the handoff row updated to name it.
    let ws_dir = fixture
        .root
        .join("ws")
        .join(format!("ws-{}", fixture.handoff.work_id.0));
    std::fs::write(ws_dir.join("late.txt"), "new revision").unwrap();
    git(&ws_dir, &["add", "."]);
    git(&ws_dir, &["commit", "-qm", "new revision"]);
    let new_produced = git(&ws_dir, &["rev-parse", "HEAD"]);
    git(
        &ws_dir,
        &[
            "push",
            "-f",
            fixture.layout.repository.to_str().unwrap(),
            &format!("{new_produced}:{}", artifact_ref(&aid)),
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
            row.produced = Some(new_produced.clone());
            row.recorded_seq = seq;
            tx.apply(&Effect::UpsertHandoff {
                handoff: row,
                expected_seq: current.recorded_seq,
            })
        })
        .unwrap();
    let mut subject = fixture.handoff.clone();
    subject.produced = Some(new_produced.clone());

    // Pass 2: collect the old-revision evidence and get stopped
    // proof + acknowledge; the collector must refuse the stale body.
    let stale_evidence =
        verify_result(&verification_id, &aid, &fixture.produced, &argv_set, "pass");
    factory.feed(vec![
        stopped(INCARNATION),
        collected("col-1", &stale_evidence),
        acknowledged(),
    ]);
    remote_verify::drive(
        &fixture.store,
        &fixture.layout,
        &remote,
        &VerifySubject::Handoff(subject),
        &VerifySpec::from(&fixture.seed),
        &HashMap::new(),
        NOW,
    )
    .unwrap();
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "refused", "{run:?}");
    let result = result_for(&fixture, "verification_argv[0]").unwrap();
    assert_eq!(result.result, VerificationOutcome::Inconclusive);
    assert_eq!(result.produced, new_produced);
    assert!(
        is_bound_marker(&result.environment_digest),
        "a stale-revision body is never accepted: {result:?}"
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// #891 environment-bound reuse: a recorded terminal result from a
/// different environment declaration is not reused as settled — the
/// drive mints a fresh attempt under the current egress declaration,
/// and a real failure under that environment contests the stale Pass
/// rather than reporting success.
#[test]
fn reused_result_must_match_revision_argv_environment_and_proof_contract() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("env-reuse", argv_set.clone(), vec![]);
    let aid = fixture.handoff.artifact_id.clone();
    let verification_id = format!("verify/{aid}");
    let first_evidence =
        verify_result(&verification_id, &aid, &fixture.produced, &argv_set, "pass");
    let (driver, factory) = ScriptedFactory::up(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-1", &first_evidence),
        acknowledged(),
    ]);
    let remote = drive_with(&fixture, driver);
    drive(&fixture, &remote);
    assert!(matches!(
        result_for(&fixture, "verification_argv[0]").unwrap().result,
        VerificationOutcome::Pass
    ));
    assert_eq!(runs(&fixture).len(), 1);

    // Drift the egress declaration; the old Pass is history, not a
    // reusable terminal for the current request binding.
    let mut drifted = fixture.seed.clone();
    drifted.verification_egress_hosts = vec!["api.example.com".into()];
    let second_id = format!("verify/{aid}/1");
    let environment = VerifyEnvironmentReport {
        profile_id: FIXTURE_ISOLATION_PROFILE_ID.into(),
        enforcement: "hygiene".into(),
        egress_hosts: vec!["api.example.com".into()],
        toolchain_digest: None,
        cache_digests: vec![],
        writable_paths: vec![],
        dependency_mounts: vec![],
    };
    let second_evidence = verify_result_with_env(
        &second_id,
        &aid,
        &fixture.produced,
        &argv_set,
        "fail",
        environment,
        HandoffRepository {
            host: "local".into(),
            repository: aid.clone(),
        },
    );
    factory.feed(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-2", &second_evidence),
        acknowledged(),
    ]);
    remote_verify::drive(
        &fixture.store,
        &fixture.layout,
        &remote,
        &VerifySubject::Handoff(fixture.handoff.clone()),
        &VerifySpec::from(&drifted),
        &recorded(&fixture),
        NOW,
    )
    .unwrap();
    let all = runs(&fixture);
    assert_eq!(all.len(), 2, "a drifted environment mints a fresh attempt");
    assert_eq!(all[1].verification_id, second_id);
    assert_eq!(
        all[1].phase, "refused",
        "the acknowledged collection refused the contested evidence: {all:?}"
    );
    assert!(
        factory
            .sent()
            .iter()
            .any(|c| c.operation_kind == OperationKind::Acknowledge),
        "the collection was acknowledged before the refusal"
    );
    // The fresh run's real Fail contradicts the old Pass under the same
    // argv/produced binding: the slot records a contest, never Pass.
    let result = result_for(&fixture, "verification_argv[0]").unwrap();
    assert_eq!(result.result, VerificationOutcome::Inconclusive);
    assert!(
        workloop_core::domain::is_conflict_bound_marker(&result.environment_digest),
        "stale Pass is superseded by a contradicting fresh verdict: {result:?}"
    );
    // The fresh prepare carried the drifted egress host in its task.
    assert!(
        factory
            .sent()
            .iter()
            .filter(|c| c.operation_kind == OperationKind::Prepare)
            .count()
            >= 2
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

// =====================================================================
// #891 shadow verdict 593dae52 regressions.
// =====================================================================

/// FIND-001 / INV-001: a prepared waiter that spent a start and
/// received `refused:limit_exceeded` is a real FIFO waiter even though
/// its start ordinal is non-zero; the capacity projection must give it
/// its queue position and not offset later waiters.
#[test]
fn capacity_queue_positions_include_limit_exceeded_waiters_and_match_fifo_order() {
    let argv = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fx = multi_fixture("queue-pos-refused", &[3], argv);
    for (index, req) in fx.requests.iter().enumerate() {
        let aid = req.artifact_id.clone();
        let queue_seq = req.handoff.recorded_seq;
        fx.store
            .transact(|tx| {
                let mut row = run_row(
                    &aid,
                    EXECUTOR,
                    INCARNATION,
                    if index == 0 { "started" } else { "prepared" },
                );
                row.detail = Some(
                    json!({
                        "limits": limits(),
                        "queue_seq": queue_seq,
                        "queued_unix_seconds": NOW,
                        "ready_unix_seconds": NOW,
                        "slot_acquired_unix_seconds": if index == 0 { Some(NOW) } else { None::<i64> },
                        "op_counts": {"prepare": 1, "start": if index < 2 { 1 } else { 0 }},
                        "start_admission_refused": index == 1,
                    })
                    .to_string(),
                );
                row.updated_seq = tx.alloc_seq()?;
                tx.apply(&Effect::UpsertVerificationRun {
                    run: row,
                    expected_seq: 0,
                })
            })
            .unwrap();
    }
    let QueryResult::Found { value: view, .. } = fx
        .store
        .transact(|tx| workloop_core::projection::capacity(tx))
        .unwrap()
    else {
        panic!("capacity view");
    };
    let entry = |artifact_id: &str| {
        view.verification_queue
            .iter()
            .find(|e| e.artifact_id == artifact_id)
            .unwrap()
    };
    let holder = entry(&fx.requests[0].artifact_id);
    assert!(holder.slot_holder);
    assert_eq!(holder.wait_class, "in_service");
    let refused_start_waiter = entry(&fx.requests[1].artifact_id);
    assert!(!refused_start_waiter.slot_holder);
    assert_eq!(refused_start_waiter.wait_class, "normal_slot_wait");
    assert_eq!(
        refused_start_waiter.queue_position,
        Some(1),
        "a limit_exceeded prepared waiter holds FIFO position 1: {refused_start_waiter:?}"
    );
    let later_waiter = entry(&fx.requests[2].artifact_id);
    assert_eq!(later_waiter.wait_class, "normal_slot_wait");
    assert_eq!(
        later_waiter.queue_position,
        Some(2),
        "the later waiter shifts by one rather than collapsing to position 1: {later_waiter:?}"
    );
    let _ = std::fs::remove_dir_all(&fx.root);
}

/// FIND-002 / INV-002: the capacity wedge classification mirrors the
/// supervisor handoff driveability gates (execution, Work, request and
/// the request's bound spec), not merely invocation existence.
#[test]
fn capacity_wedge_classification_mirrors_handoff_driveability() {
    let argv = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fx = multi_fixture("queue-driveability", &[1], argv);
    let base = fx.requests[0].handoff.clone();
    let missing_aid = "orphan/missing-spec".to_string();
    let missing_invocation_aid = "orphan/missing-invocation".to_string();
    fx.store
        .transact(|tx| {
            // A handoff whose invocation, execution, Work and request
            // exist, but whose request names a spec revision that is
            // absent — handoff_seed returns None, so the sweep recovers
            // the live run as an orphan.
            tx.apply(&Effect::InsertRequest {
                request: InvocationRequest {
                    request_id: "req-missing-spec".into(),
                    work_id: base.work_id.clone(),
                    execution_id: base.execution_id.clone(),
                    role: InvocationRole::Coding,
                    spec_revision: 99,
                    payload: json!({}),
                    adapter_binding: None,
                    placement: None,
                    resume_note: None,
                },
            })?;
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("inv-missing-spec".into()),
                    request_id: "req-missing-spec".into(),
                    execution_id: base.execution_id.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            let seq = tx.alloc_seq()?;
            let mut missing_spec_handoff = base.clone();
            missing_spec_handoff.artifact_id = missing_aid.clone();
            missing_spec_handoff.request_id = "req-missing-spec".into();
            missing_spec_handoff.invocation_id = InvocationId("inv-missing-spec".into());
            missing_spec_handoff.recorded_seq = seq;
            tx.apply(&Effect::UpsertHandoff {
                handoff: missing_spec_handoff,
                expected_seq: 0,
            })?;
            let mut run = run_row(&missing_aid, EXECUTOR, INCARNATION, "prepared");
            run.detail = Some(
                json!({
                    "limits": limits(),
                    "queue_seq": seq,
                    "queued_unix_seconds": NOW,
                    "ready_unix_seconds": NOW,
                    "op_counts": {"prepare": 1},
                })
                .to_string(),
            );
            run.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run,
                expected_seq: 0,
            })?;

            let seq = tx.alloc_seq()?;
            let mut missing_invocation_handoff = base.clone();
            missing_invocation_handoff.artifact_id = missing_invocation_aid.clone();
            missing_invocation_handoff.request_id = "req-missing-invocation".into();
            missing_invocation_handoff.recorded_seq = seq;
            tx.apply(&Effect::UpsertHandoff {
                handoff: missing_invocation_handoff,
                expected_seq: 0,
            })?;
            let mut run = run_row(&missing_invocation_aid, EXECUTOR, INCARNATION, "prepared");
            run.detail = Some(
                json!({
                    "limits": limits(),
                    "queue_seq": seq,
                    "queued_unix_seconds": NOW,
                    "ready_unix_seconds": NOW,
                    "op_counts": {"prepare": 1},
                })
                .to_string(),
            );
            run.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run,
                expected_seq: 0,
            })
        })
        .unwrap();
    let QueryResult::Found { value: view, .. } = fx
        .store
        .transact(|tx| workloop_core::projection::capacity(tx))
        .unwrap()
    else {
        panic!("capacity view");
    };
    let missing_spec = view
        .verification_queue
        .iter()
        .find(|e| e.artifact_id == missing_aid)
        .unwrap();
    assert_eq!(missing_spec.wait_class, "wedge_orphaned_subject");
    assert_eq!(
        missing_spec.failure_reason.as_deref(),
        Some("missing_spec_subject")
    );
    let missing_invocation = view
        .verification_queue
        .iter()
        .find(|e| e.artifact_id == missing_invocation_aid)
        .unwrap();
    assert_eq!(missing_invocation.wait_class, "wedge_orphaned_subject");
    assert_eq!(
        missing_invocation.failure_reason.as_deref(),
        Some("missing_invocation_subject")
    );
    let _ = std::fs::remove_dir_all(&fx.root);
}

/// Shadow verdict 08d01d93 FIND-019 / INV-003: an `unknown` start
/// receipt moves to observation reconciliation, and a possibly-live
/// writer is never released without a bound stop proof. At the sealed
/// deadline the run commits stop intent and asks the endpoint to stop;
/// past deadline + reconcile bound further mints are fenced while the
/// endpoint slot stays held fail-closed (never a coordinator-side
/// terminal refusal that releases a live_unknown slot).
#[test]
fn unknown_start_without_stop_proof_fences_after_stop_attempt_while_holding_slot() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("unknown-start-deadline", argv_set.clone(), vec![]);
    let (driver, factory) = ScriptedFactory::up(vec![
        prepared(),
        json!({"status": "unknown", "reason": "process_identity_unavailable"}),
        json!({"status": "unknown", "reason": "unknown", "diagnostic": "no process record exists"}),
    ]);
    let remote = drive_with(&fixture, driver);
    drive_at(&fixture, &remote, NOW);
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "started", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(detail["start_outcome_unproven"], json!(true), "{detail}");
    let sent_before = factory.sent().len();
    assert_eq!(sent_before, 3, "prepare, start(unknown), one observe");

    // At the sealed deadline the unproven start commits stop intent
    // and mints RequestStop — an unknown start receipt never proves no
    // writer exists, so the run cannot settle terminal released.
    let deadline = run.deadline_unix_seconds;
    factory.feed(vec![json!({"status": "unknown", "reason": "unknown", "diagnostic": "no process record to stop"})]);
    drive_at(&fixture, &remote, deadline);
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "stopping", "{run:?}");
    assert!(run.stop_intent, "the deadline commits durable stop intent");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_ne!(detail["stop_fenced"], json!(true), "{detail}");
    let after_stop = factory.sent().len();
    assert_eq!(
        after_stop,
        sent_before + 1,
        "one RequestStop minted at the deadline"
    );
    assert_eq!(
        factory.sent().last().unwrap().operation_kind,
        OperationKind::RequestStop
    );
    assert!(
        workloop_core::capacity::run_holds_execution_slot(&run),
        "the unproven start keeps the endpoint slot held fail-closed"
    );

    // Past deadline + reconcile bound: one Observe is minted to try
    // to collect the bound stop proof before any fence, then the next
    // sweep fences with no further mints while the slot stays held.
    let fence_at = deadline + remote_verify::VERIFY_STOP_RECONCILE_BOUND_SECONDS;
    factory.feed(vec![json!({
        "status": "unknown",
        "reason": "unknown",
        "diagnostic": "no process record to stop",
    })]);
    drive_at(&fixture, &remote, fence_at);
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "stopping", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_ne!(detail["stop_fenced"], json!(true), "{detail}");
    assert_eq!(
        detail["stop_observe_attempted"],
        json!(true),
        "the post-stop Observe attempt is recorded: {detail}"
    );
    assert_eq!(
        factory.sent().len(),
        after_stop + 1,
        "one Observe minted before the fence"
    );
    assert_eq!(
        factory.sent().last().unwrap().operation_kind,
        OperationKind::Observe
    );
    assert!(workloop_core::capacity::run_holds_execution_slot(&run));
    drive_at(&fixture, &remote, fence_at + 1);
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "stopping", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(detail["stop_fenced"], json!(true), "{detail}");
    assert_eq!(
        factory.sent().len(),
        after_stop + 1,
        "no stop/observe mint past the fence"
    );
    assert!(
        workloop_core::capacity::run_holds_execution_slot(&run),
        "the fenced run still holds the slot fail-closed"
    );
    let QueryResult::Found { value: view, .. } = fixture
        .store
        .transact(|tx| workloop_core::projection::capacity(tx))
        .unwrap()
    else {
        panic!("capacity view");
    };
    let entry = view
        .verification_queue
        .iter()
        .find(|e| e.artifact_id == fixture.handoff.artifact_id)
        .unwrap();
    assert!(entry.slot_holder, "{entry:?}");
    assert_eq!(entry.wait_class, "fenced_stop_unproven");
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// INV-004: a normally started run whose stop proof never lands past
/// the deadline + reconcile bound stops minting stop/observe operations,
/// keeps the slot held fail-closed (no fabricated stopped proof), and
/// surfaces a fenced failure reason in the capacity projection.
#[test]
fn unproven_stop_is_fenced_past_the_bound_without_releasing_the_slot() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("stop-fence", argv_set.clone(), vec![]);
    let aid = fixture.handoff.artifact_id.clone();
    fixture
        .store
        .transact(|tx| {
            let mut row = run_row(&aid, EXECUTOR, INCARNATION, "started");
            row.deadline_unix_seconds = NOW;
            row.detail = Some(
                json!({
                    "limits": limits(),
                    "queue_seq": fixture.handoff.recorded_seq,
                    "queued_unix_seconds": NOW - 10,
                    "ready_unix_seconds": NOW - 10,
                    "slot_acquired_unix_seconds": NOW - 10,
                    "op_counts": {"prepare": 1, "start": 1},
                })
                .to_string(),
            );
            row.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })
        })
        .unwrap();
    let (driver, factory) = ScriptedFactory::up(vec![
        json!({"status": "running"}),
        json!({"status": "unknown", "reason": "unknown", "diagnostic": "no process record to stop"}),
    ]);
    let remote = drive_with(&fixture, driver);
    // At the deadline the run requests stop (endpoint answers running —
    // no proof); the next pass observes (endpoint answers unknown).
    drive_at(&fixture, &remote, NOW);
    drive_at(&fixture, &remote, NOW + 1);
    let sent = factory.sent().len();
    assert_eq!(sent, 2, "one request_stop and one observe minted");
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "stopping", "{run:?}");

    // Past deadline + reconcile bound: fenced, no further op mints and
    // the slot-holding probe still reports the run holding its slot.
    let fence_at = NOW + remote_verify::VERIFY_STOP_RECONCILE_BOUND_SECONDS;
    drive_at(&fixture, &remote, fence_at);
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "stopping", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(detail["stop_fenced"], json!(true), "{detail}");
    assert_eq!(
        factory.sent().len(),
        sent,
        "no stop/observe mint past the fence"
    );
    let QueryResult::Found { value: view, .. } = fixture
        .store
        .transact(|tx| workloop_core::projection::capacity(tx))
        .unwrap()
    else {
        panic!("capacity view");
    };
    let entry = view
        .verification_queue
        .iter()
        .find(|e| e.artifact_id == aid)
        .unwrap();
    assert!(entry.slot_holder, "fail-closed slot still held: {entry:?}");
    assert_eq!(entry.wait_class, "fenced_stop_unproven");
    assert!(
        entry
            .failure_reason
            .as_deref()
            .is_some_and(|r| r.contains("stop proof")),
        "{entry:?}"
    );
    assert!(
        workloop_core::capacity::run_holds_execution_slot(&run),
        "the fenced run keeps the slot reservation"
    );
    // A later pass mints nothing more either.
    drive_at(
        &fixture,
        &remote,
        fence_at + remote_verify::VERIFY_STOP_RECONCILE_BOUND_SECONDS,
    );
    assert_eq!(
        factory.sent().len(),
        sent,
        "permanently fenced without operator"
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// FIND-004 / INV-005: orphan recovery of a collected run shares the
/// driven acknowledge bound and settles lost past it instead of minting
/// an Acknowledge every sweep forever.
#[test]
fn orphaned_collected_run_settles_lost_at_the_acknowledge_bound() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("orphan-ack-bound", argv_set.clone(), vec![]);
    let aid = fixture.handoff.artifact_id.clone();
    fixture
        .store
        .transact(|tx| {
            let mut row = run_row(&aid, EXECUTOR, INCARNATION, "collected");
            row.deadline_unix_seconds = NOW + 3600;
            row.collection_digest = Some("digest".into());
            row.detail = Some(
                json!({
                    "limits": limits(),
                    "queue_seq": fixture.handoff.recorded_seq,
                    "queued_unix_seconds": NOW,
                    "ready_unix_seconds": NOW,
                    "slot_acquired_unix_seconds": NOW,
                    "slot_released_unix_seconds": NOW + 10,
                    "op_counts": {"prepare": 1, "start": 1, "collect": 1},
                    "stop_receipt": "d".repeat(64),
                    "collection_id": "col-1",
                    "subject_produced": fixture.produced,
                    "subject_argv_digests": [workloop_core::executor::verify_argv_digest(&argv_set[0]).unwrap()],
                })
                .to_string(),
            );
            row.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })?;
            let seq = tx.alloc_seq()?;
            let id = tx.alloc_id("verify")?;
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id,
                    artifact_id: aid.clone(),
                    requirement: "verification_argv[0]".into(),
                    argv: argv_set[0].clone(),
                    produced: fixture.produced.clone(),
                    environment_digest: workloop_core::domain::deferred_bound_marker(
                        "slot_busy",
                        EXECUTOR,
                    ),
                    result: VerificationOutcome::Inconclusive,
                    output: "pending before orphan recovery".into(),
                    recorded_seq: seq,
                },
            })
        })
        .unwrap();
    let (driver, factory) = ScriptedFactory::up(vec![json!({
        "status": "conflict",
        "reason": "acknowledgement_conflict",
    })]);
    let remote = drive_with(&fixture, driver);
    let run = runs(&fixture).pop().unwrap();
    let deadline = run.deadline_unix_seconds;
    // Inside the bound the ack attempt reaches the endpoint and stays
    // collected on conflict.
    remote_verify::recover_orphan_run(&fixture.store, &remote, run.clone(), deadline - 10).unwrap();
    assert_eq!(runs(&fixture).pop().unwrap().phase, "collected");
    let acks = || {
        factory
            .sent()
            .iter()
            .filter(|c| c.operation_kind == OperationKind::Acknowledge)
            .count()
    };
    assert_eq!(acks(), 1);

    // At deadline + VERIFY_ACKNOWLEDGE_BOUND_SECONDS the orphan settles
    // lost without minting another Acknowledge operation.
    let bound = deadline + remote_verify::VERIFY_ACKNOWLEDGE_BOUND_SECONDS;
    let run = runs(&fixture).pop().unwrap();
    remote_verify::recover_orphan_run(&fixture.store, &remote, run, bound).unwrap();
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "lost", "{run:?}");
    assert!(
        run.detail
            .as_deref()
            .unwrap_or_default()
            .contains("collection acknowledge could not be delivered within the bound"),
        "{run:?}"
    );
    assert_eq!(acks(), 1, "no extra Acknowledge mint past the bound");
    let result = result_for(&fixture, "verification_argv[0]").unwrap();
    assert_eq!(result.result, VerificationOutcome::Inconclusive);
    assert_eq!(
        result.environment_digest,
        handoff::placement_bound_marker(EXECUTOR)
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// FIND-005 / INV-006: orphan recovery replaces only pending bound
/// marker rows that match the orphan run's own recorded produced and
/// argv binding; resolved typed non-verdicts and newer-revision rows
/// are preserved, and a legacy run without recorded binding writes
/// nothing.
#[test]
fn orphan_recovery_preserves_typed_non_verdicts_and_newer_revision_rows() {
    let argv = vec![
        vec!["cargo".to_string(), "test".to_string()],
        vec!["cargo".to_string(), "clippy".to_string()],
        vec!["cargo".to_string(), "fmt".to_string()],
    ];
    let fx = multi_fixture("queue-orphan-binding", &[2], argv.clone());
    let req = &fx.requests[0];
    let aid = req.artifact_id.clone();
    let old_produced = "0".repeat(40);
    let new_produced = req.produced.clone();
    let digests: Vec<String> = argv
        .iter()
        .map(|a| workloop_core::executor::verify_argv_digest(a).unwrap())
        .collect();
    let resolved_digest = workloop_core::domain::hygiene_verification_env_digest(
        &argv[0],
        &new_produced,
        &artifact_ref(&aid),
    );
    fx.store
        .transact(|tx| {
            // Run detail binds the old revision and all three argv
            // digests.
            let mut row = run_row(&aid, EXECUTOR, INCARNATION, "prepared");
            row.detail = Some(
                json!({
                    "limits": limits(),
                    "queue_seq": req.handoff.recorded_seq,
                    "queued_unix_seconds": NOW,
                    "ready_unix_seconds": NOW,
                    "op_counts": {"prepare": 1},
                    "subject_produced": old_produced.clone(),
                    "subject_argv_digests": digests,
                })
                .to_string(),
            );
            row.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })?;
            // 0: newer revision typed non-verdict (resolved environment)
            let seq = tx.alloc_seq()?;
            let id = tx.alloc_id("verify")?;
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id,
                    artifact_id: aid.clone(),
                    requirement: "verification_argv[0]".into(),
                    argv: argv[0].clone(),
                    produced: new_produced.clone(),
                    environment_digest: resolved_digest.clone(),
                    result: VerificationOutcome::Insufficient,
                    output: "typed non-verdict newer".into(),
                    recorded_seq: seq,
                },
            })?;
            // 1: matching old binding pending deferral — overwritten
            let seq = tx.alloc_seq()?;
            let id = tx.alloc_id("verify")?;
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id,
                    artifact_id: aid.clone(),
                    requirement: "verification_argv[1]".into(),
                    argv: argv[1].clone(),
                    produced: old_produced.clone(),
                    environment_digest: workloop_core::domain::deferred_bound_marker(
                        "slot_busy",
                        EXECUTOR,
                    ),
                    result: VerificationOutcome::Inconclusive,
                    output: "deferred old".into(),
                    recorded_seq: seq,
                },
            })?;
            // 2: newer revision pending deferral — preserved
            let seq = tx.alloc_seq()?;
            let id = tx.alloc_id("verify")?;
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id,
                    artifact_id: aid.clone(),
                    requirement: "verification_argv[2]".into(),
                    argv: argv[2].clone(),
                    produced: new_produced.clone(),
                    environment_digest: workloop_core::domain::deferred_bound_marker(
                        "slot_busy",
                        EXECUTOR,
                    ),
                    result: VerificationOutcome::Inconclusive,
                    output: "deferred newer".into(),
                    recorded_seq: seq,
                },
            })?;

            // Legacy orphan without recorded subject binding: no
            // overwrite of its pending deferral row.
            let legacy_req = &fx.requests[1];
            let legacy_aid = legacy_req.artifact_id.clone();
            let mut row = run_row(&legacy_aid, EXECUTOR, INCARNATION, "prepared");
            row.detail = Some(
                json!({
                    "limits": limits(),
                    "queue_seq": legacy_req.handoff.recorded_seq,
                    "queued_unix_seconds": NOW,
                    "ready_unix_seconds": NOW,
                    "op_counts": {"prepare": 1},
                })
                .to_string(),
            );
            row.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })?;
            let seq = tx.alloc_seq()?;
            let id = tx.alloc_id("verify")?;
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id,
                    artifact_id: legacy_aid.clone(),
                    requirement: "verification_argv[0]".into(),
                    argv: argv[0].clone(),
                    produced: legacy_req.produced.clone(),
                    environment_digest: workloop_core::domain::deferred_bound_marker(
                        "slot_busy",
                        EXECUTOR,
                    ),
                    result: VerificationOutcome::Inconclusive,
                    output: "legacy pending".into(),
                    recorded_seq: seq,
                },
            })
        })
        .unwrap();
    let (driver, _factory) = ScriptedFactory::down();
    let remote = queue_remote(driver);
    let run = runs_for(&fx.store, &aid).pop().unwrap();
    remote_verify::recover_orphan_run(&fx.store, &remote, run, NOW + 5).unwrap();
    let rows: HashMap<String, VerificationResult> = fx
        .store
        .transact(|tx| tx.verification_results(&aid))
        .unwrap()
        .into_iter()
        .map(|r| (r.requirement.clone(), r))
        .collect();
    let typed = rows.get("verification_argv[0]").unwrap();
    assert_eq!(typed.result, VerificationOutcome::Insufficient);
    assert_eq!(typed.output, "typed non-verdict newer");
    assert_eq!(typed.environment_digest, resolved_digest);
    let newer_deferred = rows.get("verification_argv[2]").unwrap();
    assert_eq!(newer_deferred.output, "deferred newer");
    assert_eq!(
        newer_deferred.environment_digest,
        workloop_core::domain::deferred_bound_marker("slot_busy", EXECUTOR)
    );
    let overwritten = rows.get("verification_argv[1]").unwrap();
    assert_eq!(overwritten.result, VerificationOutcome::Inconclusive);
    assert_eq!(
        overwritten.environment_digest,
        handoff::placement_bound_marker(EXECUTOR)
    );
    assert!(
        overwritten.output.contains("orphaned verification run"),
        "{overwritten:?}"
    );

    let legacy_req = &fx.requests[1];
    let legacy_run = runs_for(&fx.store, &legacy_req.artifact_id).pop().unwrap();
    remote_verify::recover_orphan_run(&fx.store, &remote, legacy_run, NOW + 6).unwrap();
    let legacy = result_for_multi(&fx.store, &legacy_req.artifact_id).unwrap();
    assert_eq!(legacy.output, "legacy pending");
    assert_eq!(
        legacy.environment_digest,
        workloop_core::domain::deferred_bound_marker("slot_busy", EXECUTOR)
    );
    let _ = std::fs::remove_dir_all(&fx.root);
}

/// Pi review FIND-001: once an unknown-start run is observed proven
/// live (`running`/`exited`), it must no longer take the no-process
/// deadline short-circuit; it holds the slot through the stop-proof
/// flow (or the fail-closed fence) and never releases without proof.
#[test]
fn unknown_start_proven_live_holds_slot_until_bound_stop_proof_or_fence() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("unknown-start-proven-live", argv_set.clone(), vec![]);
    let (driver, factory) = ScriptedFactory::up(vec![
        prepared(),
        json!({"status": "unknown", "reason": "process_identity_unavailable"}),
        running(),
    ]);
    let remote = drive_with(&fixture, driver);
    drive_at(&fixture, &remote, NOW);
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "started", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(detail["start_outcome_unproven"], json!(false), "{detail}");
    assert!(detail["slot_acquired_unix_seconds"].is_i64(), "{detail}");

    // At the deadline it does not take the unknown-start terminal
    // refusal: it commits stop intent, requests stop, and holds the
    // slot fail-closed while no bound stopped proof has landed.
    factory.feed(vec![json!({
        "status": "unknown",
        "reason": "unknown",
        "diagnostic": "no process record to stop",
    })]);
    let deadline = run.deadline_unix_seconds;
    drive_at(&fixture, &remote, deadline);
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "stopping", "{run:?}");
    assert!(run.stop_intent, "stop intent persisted: {run:?}");
    assert!(workloop_core::capacity::run_holds_execution_slot(&run));
    let kinds: Vec<OperationKind> = factory.sent().iter().map(|c| c.operation_kind).collect();
    assert!(
        kinds.contains(&OperationKind::RequestStop),
        "stop was requested instead of terminal refusal: {kinds:?}"
    );
    let sent_before_fence = factory.sent().len();
    let fence_at = deadline + remote_verify::VERIFY_STOP_RECONCILE_BOUND_SECONDS;
    factory.feed(vec![json!({
        "status": "unknown",
        "reason": "unknown",
        "diagnostic": "no process record to stop",
    })]);
    drive_at(&fixture, &remote, fence_at);
    let run = runs(&fixture).pop().unwrap();
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_ne!(detail["stop_fenced"], json!(true), "{detail}");
    assert_eq!(detail["stop_observe_attempted"], json!(true), "{detail}");
    assert_eq!(factory.sent().len(), sent_before_fence + 1);
    assert_eq!(
        factory.sent().last().unwrap().operation_kind,
        OperationKind::Observe
    );
    assert!(workloop_core::capacity::run_holds_execution_slot(&run));
    drive_at(&fixture, &remote, fence_at + 1);
    let run = runs(&fixture).pop().unwrap();
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(detail["stop_fenced"], json!(true), "{detail}");
    assert_eq!(factory.sent().len(), sent_before_fence + 1);
    assert!(workloop_core::capacity::run_holds_execution_slot(&run));
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// Pi review FIND-003: a head prepared waiter behind a live holder
/// persists queue_position 1, never the count of later waiters + 1.
#[test]
fn slot_busy_head_waiter_persists_queue_position_one() {
    let argv = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fx = multi_fixture("queue-head-position", &[3], argv);
    for (index, req) in fx.requests.iter().enumerate() {
        let aid = req.artifact_id.clone();
        let queue_seq = req.handoff.recorded_seq;
        fx.store
            .transact(|tx| {
                let mut row = run_row(
                    &aid,
                    EXECUTOR,
                    INCARNATION,
                    if index == 0 { "started" } else { "prepared" },
                );
                row.detail = Some(
                    json!({
                        "limits": limits(),
                        "queue_seq": queue_seq,
                        "queued_unix_seconds": NOW,
                        "ready_unix_seconds": NOW,
                        "slot_acquired_unix_seconds": if index == 0 { Some(NOW) } else { None::<i64> },
                        "op_counts": {"prepare": 1, "start": if index == 0 { 1 } else { 0 }},
                    })
                    .to_string(),
                );
                row.updated_seq = tx.alloc_seq()?;
                tx.apply(&Effect::UpsertVerificationRun {
                    run: row,
                    expected_seq: 0,
                })
            })
            .unwrap();
    }
    let (driver, _endpoint) = QueueFactory::new();
    let remote = queue_remote(driver);
    drive_multi(&remote, &fx, 1, NOW);
    let head = runs_for(&fx.store, &fx.requests[1].artifact_id)
        .pop()
        .unwrap();
    let detail: Value = serde_json::from_str(head.detail.as_deref().unwrap()).unwrap();
    assert_eq!(
        detail["queue_position"],
        json!(1),
        "the head waiter behind a holder persists position 1: {detail}"
    );
    let QueryResult::Found { value: view, .. } = fx
        .store
        .transact(|tx| workloop_core::projection::capacity(tx))
        .unwrap()
    else {
        panic!("capacity view");
    };
    let position = |i: usize| {
        view.verification_queue
            .iter()
            .find(|e| e.artifact_id == fx.requests[i].artifact_id)
            .and_then(|e| e.queue_position)
    };
    assert_eq!(position(1), Some(1));
    assert_eq!(position(2), Some(2));
    let _ = std::fs::remove_dir_all(&fx.root);
}

/// Pi review FIND-002: adopted live-run orphan/wedge classification
/// mirrors the adopted drive gates and the handoff orphan path never
/// recovers an adopted run.
#[test]
fn adopted_live_run_wedge_classification_and_no_handoff_recovery() {
    let argv = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fx = multi_fixture("adopted-wedge", &[1], argv);
    let base = &fx.requests[0].handoff;
    let work_id = base.work_id.clone();
    let adopted_aid = format!("adopted/{}/{}", work_id.0, fx.requests[0].produced);
    let mismatch_aid = format!("adopted/other/{}/{}", work_id.0, fx.requests[0].produced);
    fx.store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertAdoptedArtifact {
                artifact: AdoptedArtifact {
                    artifact_id: adopted_aid.clone(),
                    work_id: work_id.clone(),
                    produced: fx.requests[0].produced.clone(),
                    base: fx.requests[0].handoff.base.clone(),
                    verification_placement: Some(VerificationPlacement {
                        target: PlacementTarget::Remote,
                        executor: EXECUTOR.into(),
                    }),
                    manifest_digest: "cd".repeat(32),
                    recorded_seq: seq,
                },
            })?;
            let mut row = run_row(&adopted_aid, EXECUTOR, INCARNATION, "started");
            row.detail = Some(
                json!({
                    "limits": limits(),
                    "queue_seq": seq,
                    "queued_unix_seconds": NOW,
                    "ready_unix_seconds": NOW,
                    "slot_acquired_unix_seconds": NOW,
                    "op_counts": {"prepare": 1, "start": 1},
                })
                .to_string(),
            );
            row.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })
        })
        .unwrap();
    let QueryResult::Found { value: view, .. } = fx
        .store
        .transact(|tx| workloop_core::projection::capacity(tx))
        .unwrap()
    else {
        panic!("capacity view");
    };
    let entry = view
        .verification_queue
        .iter()
        .find(|e| e.artifact_id == adopted_aid)
        .unwrap();
    assert_eq!(entry.wait_class, "wedge_orphaned_subject");
    assert_eq!(
        entry.failure_reason.as_deref(),
        Some("non_adopted_work_subject")
    );
    assert!(entry.slot_holder);

    // Supervisor handoff orphan path skips adopted runs: even a
    // scripted stopped answer yields no RequestStop and the live run
    // keeps its phase.
    let (driver, factory) = ScriptedFactory::up(vec![stopped(INCARNATION)]);
    let remote = queue_remote(driver.clone());
    let layout = HandoffLayout {
        repository: fx.layout.repository.clone(),
        workspace_root: fx.layout.workspace_root.clone(),
        out_root: fx.layout.out_root.clone(),
        state_root: None,
        verification: None,
        verification_placement: PlacementTarget::Remote,
        remote_verification_executor: Some(EXECUTOR.into()),
        remote_verify: Some(remote),
    };
    let sup = Supervisor::new(
        PosixProcessControl,
        fx.layout.workspace_root.clone(),
        vec!["unused".into()],
        config(),
    )
    .with_handoff(layout);
    sup.drive_handoffs_scoped(&fx.store, None, &mut || NOW, None)
        .unwrap();
    assert!(factory.sent().is_empty(), "no handoff orphan recovery op");
    assert_eq!(
        runs_for(&fx.store, &adopted_aid).pop().unwrap().phase,
        "started",
        "adopted live run is left to the adopted drive path"
    );

    // With a change-bound Work whose approved spec is absent, the
    // adopted classification names the missing spec; a mismatched
    // artifact prefix names the mismatch.
    let work = fx.store.transact(|tx| tx.work(&work_id)).unwrap().unwrap();
    let mut updated = work.clone();
    updated.version += 1;
    updated.approved_spec = 99;
    updated.change_binding = Some(Box::new(ChangeBinding {
        change: ChangeRequestRef {
            repository: repo(),
            change_request: ChangeRequestId::trusted("cr-1"),
            display_number: None,
        },
        source_branch: "src".into(),
        target_branch: "main".into(),
        head: CommitRevision::new(repo(), "a".repeat(40)).unwrap(),
        base: CommitRevision::new(repo(), "b".repeat(40)).unwrap(),
        adopted_by: Actor {
            kind: ActorKind::Human,
            external_id: "op".into(),
        },
        adopted_seq: 1,
    }));
    fx.store
        .transact(|tx| {
            tx.apply(&Effect::UpdateWork {
                work: updated,
                expected: work.version,
            })?;
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertAdoptedArtifact {
                artifact: AdoptedArtifact {
                    artifact_id: mismatch_aid.clone(),
                    work_id: work_id.clone(),
                    produced: fx.requests[0].produced.clone(),
                    base: fx.requests[0].handoff.base.clone(),
                    verification_placement: Some(VerificationPlacement {
                        target: PlacementTarget::Remote,
                        executor: EXECUTOR.into(),
                    }),
                    manifest_digest: "ef".repeat(32),
                    recorded_seq: seq,
                },
            })?;
            let mut row = run_row(&mismatch_aid, EXECUTOR, INCARNATION, "prepared");
            row.detail = Some(
                json!({
                    "limits": limits(),
                    "queue_seq": seq,
                    "queued_unix_seconds": NOW,
                    "ready_unix_seconds": NOW,
                    "op_counts": {"prepare": 1},
                })
                .to_string(),
            );
            row.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })
        })
        .unwrap();
    let QueryResult::Found { value: view, .. } = fx
        .store
        .transact(|tx| workloop_core::projection::capacity(tx))
        .unwrap()
    else {
        panic!("capacity view");
    };
    let missing_spec = view
        .verification_queue
        .iter()
        .find(|e| e.artifact_id == adopted_aid)
        .unwrap();
    assert_eq!(
        missing_spec.failure_reason.as_deref(),
        Some("missing_adopted_spec"),
        "{missing_spec:?}"
    );
    let mismatch = view
        .verification_queue
        .iter()
        .find(|e| e.artifact_id == mismatch_aid)
        .unwrap();
    assert_eq!(
        mismatch.failure_reason.as_deref(),
        Some("adopted_work_mismatch"),
        "{mismatch:?}"
    );
    let _ = std::fs::remove_dir_all(&fx.root);
}

/// Pi review round 2 FIND-010: an orphaned prepared run whose detail
/// is corrupt/missing fails closed on the slot predicate and holds the
/// endpoint slot without fabricating a no-writer settlement.
#[test]
fn orphaned_prepared_run_with_corrupt_detail_holds_slot_without_stop_proof() {
    let argv = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fx = multi_fixture("orphan-corrupt-detail", &[1], argv);
    let req = &fx.requests[0];
    let aid = req.artifact_id.clone();
    fx.store
        .transact(|tx| {
            let mut row = run_row(&aid, EXECUTOR, INCARNATION, "prepared");
            row.detail = Some("not-json".into());
            row.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })
        })
        .unwrap();
    let (driver, factory) = ScriptedFactory::up(Vec::new());
    let remote = queue_remote(driver);
    let run = runs_for(&fx.store, &aid).pop().unwrap();
    remote_verify::recover_orphan_run(&fx.store, &remote, run, NOW + 5).unwrap();
    let run = runs_for(&fx.store, &aid).pop().unwrap();
    assert_eq!(
        run.phase, "stopping",
        "corrupt detail takes the stop-proof path, never a no-writer settlement: {run:?}"
    );
    assert!(run.stop_intent, "durable stop intent persisted: {run:?}");
    assert!(
        workloop_core::capacity::run_holds_execution_slot(&run),
        "corrupt-detail prepared run keeps holding the slot"
    );
    assert_eq!(
        factory.sent().len(),
        1,
        "the fail-closed path requests stop for the possibly-live writer"
    );
    let _ = std::fs::remove_dir_all(&fx.root);
}

/// Pi review round 2 FIND-011: a prepared run with verified
/// `refused:limit_exceeded` has no writer; orphan recovery settles it
/// lost with a bounded marker and never promotes it into a stop-fenced
/// slot wedge or mints a stop operation.
#[test]
fn orphaned_limit_exceeded_prepared_run_settles_without_slot_wedge() {
    let argv = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fx = multi_fixture("orphan-limit-exceeded", &[1], argv.clone());
    let req = &fx.requests[0];
    let aid = req.artifact_id.clone();
    let digest = workloop_core::executor::verify_argv_digest(&argv[0]).unwrap();
    fx.store
        .transact(|tx| {
            let mut row = run_row(&aid, EXECUTOR, INCARNATION, "prepared");
            row.detail = Some(
                json!({
                    "limits": limits(),
                    "queue_seq": req.handoff.recorded_seq,
                    "queued_unix_seconds": NOW,
                    "ready_unix_seconds": NOW,
                    "op_counts": {"prepare": 1, "start": 1},
                    "start_admission_refused": true,
                    "subject_produced": req.produced,
                    "subject_argv_digests": [digest],
                })
                .to_string(),
            );
            row.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })?;
            let seq = tx.alloc_seq()?;
            let id = tx.alloc_id("verify")?;
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id,
                    artifact_id: aid.clone(),
                    requirement: "verification_argv[0]".into(),
                    argv: argv[0].clone(),
                    produced: req.produced.clone(),
                    environment_digest: workloop_core::domain::deferred_bound_marker(
                        "slot_busy",
                        EXECUTOR,
                    ),
                    result: VerificationOutcome::Inconclusive,
                    output: "pending limit_exceeded orphan".into(),
                    recorded_seq: seq,
                },
            })
        })
        .unwrap();
    let (driver, factory) = ScriptedFactory::up(Vec::new());
    let remote = queue_remote(driver);
    let run = runs_for(&fx.store, &aid).pop().unwrap();
    remote_verify::recover_orphan_run(&fx.store, &remote, run, NOW + 5).unwrap();
    let run = runs_for(&fx.store, &aid).pop().unwrap();
    assert_eq!(run.phase, "lost", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_ne!(detail["stop_fenced"], json!(true), "{detail}");
    assert!(
        !workloop_core::capacity::run_holds_execution_slot(&run),
        "a verified limit_exceeded preparation holds no slot"
    );
    assert!(factory.sent().is_empty(), "no stop operation minted");
    let result = result_for_multi(&fx.store, &aid).unwrap();
    assert_eq!(
        result.environment_digest,
        handoff::placement_bound_marker(EXECUTOR),
        "{result:?}"
    );
    assert!(result.output.contains("orphaned verification run"));
    let _ = std::fs::remove_dir_all(&fx.root);
}

/// Shadow verdict 4f0afda9 FIND-013 / INV-008: an orphaned prepared
/// subject is a capacity wedge, not a FIFO waiter/head; it must not
/// block a later driveable prepared waiter on the endpoint.
#[test]
fn orphaned_prepared_queue_head_does_not_block_driveable_waiter() {
    let argv = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fx = multi_fixture("queue-orphan-head", &[2], argv.clone());
    let work_id = fx.requests[0].handoff.work_id.clone();
    let orphan_aid = format!("adopted/{}/{}", work_id.0, fx.requests[0].produced);
    let driveable = &fx.requests[1];
    let driveable_aid = driveable.artifact_id.clone();
    let driveable_vid = format!("verify/{driveable_aid}");
    fx.store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertAdoptedArtifact {
                artifact: AdoptedArtifact {
                    artifact_id: orphan_aid.clone(),
                    work_id: work_id.clone(),
                    produced: fx.requests[0].produced.clone(),
                    base: fx.requests[0].handoff.base.clone(),
                    verification_placement: Some(VerificationPlacement {
                        target: PlacementTarget::Remote,
                        executor: EXECUTOR.into(),
                    }),
                    manifest_digest: "cd".repeat(32),
                    recorded_seq: seq,
                },
            })?;
            // Orphaned prepared run at a lower queue sequence than the
            // driveable waiter: if it counted as a waiter it would head
            // the queue and defer every later request forever.
            let mut row = run_row(&orphan_aid, EXECUTOR, INCARNATION, "prepared");
            row.detail = Some(
                json!({
                    "limits": limits(),
                    "queue_seq": 0,
                    "queued_unix_seconds": NOW - 50,
                    "ready_unix_seconds": NOW - 50,
                    "op_counts": {"prepare": 1},
                })
                .to_string(),
            );
            row.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })?;
            let mut row = run_row(&driveable_aid, EXECUTOR, INCARNATION, "prepared");
            row.detail = Some(
                json!({
                    "limits": limits(),
                    "queue_seq": driveable.handoff.recorded_seq,
                    "queued_unix_seconds": NOW,
                    "ready_unix_seconds": NOW,
                    "op_counts": {"prepare": 1},
                })
                .to_string(),
            );
            row.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })
        })
        .unwrap();
    let QueryResult::Found { value: view, .. } = fx
        .store
        .transact(|tx| workloop_core::projection::capacity(tx))
        .unwrap()
    else {
        panic!("capacity view");
    };
    let orphan_entry = view
        .verification_queue
        .iter()
        .find(|e| e.artifact_id == orphan_aid)
        .unwrap();
    assert_eq!(orphan_entry.wait_class, "wedge_orphaned_subject");
    assert_eq!(orphan_entry.queue_position, None);
    let waiter_entry = view
        .verification_queue
        .iter()
        .find(|e| e.artifact_id == driveable_aid)
        .unwrap();
    assert_eq!(
        waiter_entry.queue_position,
        Some(1),
        "the driveable waiter is FIFO position 1, not offset by the orphan: {waiter_entry:?}"
    );

    let (driver, endpoint) = QueueFactory::new();
    endpoint.register(
        &driveable_vid,
        QueueInfo {
            artifact_id: driveable_aid.clone(),
            produced: driveable.produced.clone(),
            argv: driveable.argv.clone(),
            outcome: "pass".into(),
        },
    );
    let remote = queue_remote(driver);
    drive_multi(&remote, &fx, 1, NOW);
    let run = runs_for(&fx.store, &driveable_aid).pop().unwrap();
    assert_eq!(
        run.phase, "started",
        "the driveable waiter is not blocked by the orphaned queue head: {run:?}"
    );
    assert_eq!(
        endpoint.spawns(&driveable_vid),
        1,
        "the driveable waiter acquired the slot and spawned"
    );
    let _ = std::fs::remove_dir_all(&fx.root);
}

/// Shadow verdict 4f0afda9 FIND-014 / INV-009: the stop-reconcile
/// fence requires an attempted RequestStop. A healthy run first
/// encountered past deadline + reconcile bound (coordinator downtime
/// / orphan discovery) still asks the endpoint to stop and adopts the
/// bound stopped proof in both the driven and orphan-recovery paths.
#[test]
fn fence_waits_for_a_stop_attempt_before_fencing_after_downtime() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    // Driven path: started run with deadline in the past, no request_stop
    // op yet, first pass happens beyond deadline + reconcile bound.
    let f1 = fixture("fence-attempt-driven", argv_set.clone(), vec![]);
    let aid = f1.handoff.artifact_id.clone();
    f1.store
        .transact(|tx| {
            let mut row = run_row(&aid, EXECUTOR, INCARNATION, "started");
            row.deadline_unix_seconds = NOW;
            row.detail = Some(
                json!({
                    "limits": limits(),
                    "queue_seq": f1.handoff.recorded_seq,
                    "queued_unix_seconds": NOW - 20,
                    "ready_unix_seconds": NOW - 20,
                    "slot_acquired_unix_seconds": NOW - 10,
                    "op_counts": {"prepare": 1, "start": 1},
                })
                .to_string(),
            );
            row.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })
        })
        .unwrap();
    let (driver, factory) = ScriptedFactory::up(vec![stopped(INCARNATION)]);
    let remote = drive_with(&f1, driver);
    let after_bound = NOW + remote_verify::VERIFY_STOP_RECONCILE_BOUND_SECONDS + 100;
    drive_at(&f1, &remote, after_bound);
    let run = runs(&f1).pop().unwrap();
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(
        detail["stop_fenced"],
        json!(false),
        "no fence before an attempted stop: {detail}"
    );
    assert!(
        detail["stop_receipt"].is_string(),
        "the healthy endpoint answered the first RequestStop: {detail}"
    );
    let kinds: Vec<OperationKind> = factory.sent().iter().map(|c| c.operation_kind).collect();
    assert!(
        kinds.contains(&OperationKind::RequestStop),
        "a RequestStop was minted on first encounter past the bound: {kinds:?}"
    );
    assert_eq!(run.phase, "refused", "{run:?}");

    // Orphan recovery path: same past-bound first encounter with no
    // attempted stop; it must mint RequestStop and adopt the proof.
    let f2 = fixture("fence-attempt-orphan", argv_set.clone(), vec![]);
    let aid2 = f2.handoff.artifact_id.clone();
    f2.store
        .transact(|tx| {
            let mut row = run_row(&aid2, EXECUTOR, INCARNATION, "started");
            row.deadline_unix_seconds = NOW;
            row.detail = Some(
                json!({
                    "limits": limits(),
                    "queue_seq": f2.handoff.recorded_seq,
                    "queued_unix_seconds": NOW - 20,
                    "ready_unix_seconds": NOW - 20,
                    "slot_acquired_unix_seconds": NOW - 10,
                    "op_counts": {"prepare": 1, "start": 1},
                })
                .to_string(),
            );
            row.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })
        })
        .unwrap();
    let (driver2, factory2) = ScriptedFactory::up(vec![stopped(INCARNATION)]);
    let remote2 = drive_with(&f2, driver2);
    let run2 = runs(&f2).pop().unwrap();
    remote_verify::recover_orphan_run(&f2.store, &remote2, run2, after_bound).unwrap();
    let run2 = runs(&f2).pop().unwrap();
    let detail2: Value = serde_json::from_str(run2.detail.as_deref().unwrap()).unwrap();
    assert_eq!(run2.phase, "lost", "{run2:?}");
    assert_eq!(
        detail2["stop_fenced"],
        json!(false),
        "orphan recovery does not fence before attempting stop: {detail2}"
    );
    assert!(
        detail2["stop_receipt"].is_string(),
        "orphan recovery adopted the stopped proof: {detail2}"
    );
    let kinds2: Vec<OperationKind> = factory2.sent().iter().map(|c| c.operation_kind).collect();
    assert!(
        kinds2.contains(&OperationKind::RequestStop),
        "orphan recovery minted RequestStop on first encounter past the bound: {kinds2:?}"
    );
    let _ = std::fs::remove_dir_all(&f1.root);
    let _ = std::fs::remove_dir_all(&f2.root);
}

/// Shadow verdict bca6aa4b FIND-015 / INV-010: fresh evidence under a
/// drifted environment replaces a stale terminal row with the same
/// verdict (updating the bound environment digest) so the drive
/// settles instead of re-minting to MAX_VERIFY_ATTEMPTS.
#[test]
fn fresh_same_verdict_under_drifted_environment_replaces_stale_terminal_and_settles() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("fresh-env-same-pass", argv_set.clone(), vec![]);
    let aid = fixture.handoff.artifact_id.clone();
    let first_id = format!("verify/{aid}");
    let first_evidence = verify_result(&first_id, &aid, &fixture.produced, &argv_set, "pass");
    let (driver, factory) = ScriptedFactory::up(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-1", &first_evidence),
        acknowledged(),
    ]);
    let remote = drive_with(&fixture, driver);
    drive(&fixture, &remote);
    let old = result_for(&fixture, "verification_argv[0]").unwrap();
    assert_eq!(old.result, VerificationOutcome::Pass);
    let old_env = old.environment_digest.clone();

    let mut drifted = fixture.seed.clone();
    drifted.verification_egress_hosts = vec!["api.example.com".into()];
    let second_id = format!("verify/{aid}/1");
    let environment = VerifyEnvironmentReport {
        profile_id: FIXTURE_ISOLATION_PROFILE_ID.into(),
        enforcement: "hygiene".into(),
        egress_hosts: vec!["api.example.com".into()],
        toolchain_digest: None,
        cache_digests: vec![],
        writable_paths: vec![],
        dependency_mounts: vec![],
    };
    let second_evidence = verify_result_with_env(
        &second_id,
        &aid,
        &fixture.produced,
        &argv_set,
        "pass",
        environment,
        HandoffRepository {
            host: "local".into(),
            repository: aid.clone(),
        },
    );
    factory.feed(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-2", &second_evidence),
        acknowledged(),
    ]);
    remote_verify::drive(
        &fixture.store,
        &fixture.layout,
        &remote,
        &VerifySubject::Handoff(fixture.handoff.clone()),
        &VerifySpec::from(&drifted),
        &recorded(&fixture),
        NOW,
    )
    .unwrap();
    let all = runs(&fixture);
    assert_eq!(
        all.len(),
        2,
        "the drifted environment mints one fresh attempt"
    );
    assert_eq!(all[1].phase, "acknowledged");
    let fresh = result_for(&fixture, "verification_argv[0]").unwrap();
    assert_eq!(fresh.result, VerificationOutcome::Pass);
    let parsed = VerifyResultV1::parse(&second_evidence, 64).unwrap();
    assert_eq!(
        fresh.environment_digest, parsed.environment_digest,
        "the fresh same-verdict result replaces the stale environment digest: {fresh:?}"
    );
    assert_ne!(fresh.environment_digest, old_env);

    // The next drive settles from the freshly bound row: no new attempt.
    let sent_before = factory.sent().len();
    remote_verify::drive(
        &fixture.store,
        &fixture.layout,
        &remote,
        &VerifySubject::Handoff(fixture.handoff.clone()),
        &VerifySpec::from(&drifted),
        &recorded(&fixture),
        NOW + 1,
    )
    .unwrap();
    assert_eq!(
        runs(&fixture).len(),
        2,
        "no attempt loop after fresh binding"
    );
    assert_eq!(factory.sent().len(), sent_before, "no new wire operation");
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// Shadow verdict bca6aa4b FIND-015 / INV-010: a fresh typed
/// non-verdict under the current drifted environment supersedes the
/// stale terminal verdict instead of preserving stale success.
#[test]
fn fresh_typed_non_verdict_under_drifted_environment_supersedes_stale_terminal() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("fresh-env-typed", argv_set.clone(), vec![]);
    let aid = fixture.handoff.artifact_id.clone();
    let first_id = format!("verify/{aid}");
    let first_evidence = verify_result(&first_id, &aid, &fixture.produced, &argv_set, "pass");
    let (driver, factory) = ScriptedFactory::up(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-1", &first_evidence),
        acknowledged(),
    ]);
    let remote = drive_with(&fixture, driver);
    drive(&fixture, &remote);
    assert_eq!(
        result_for(&fixture, "verification_argv[0]").unwrap().result,
        VerificationOutcome::Pass
    );

    let mut drifted = fixture.seed.clone();
    drifted.verification_egress_hosts = vec!["api.example.com".into()];
    let second_id = format!("verify/{aid}/1");
    let environment = VerifyEnvironmentReport {
        profile_id: FIXTURE_ISOLATION_PROFILE_ID.into(),
        enforcement: "hygiene".into(),
        egress_hosts: vec!["api.example.com".into()],
        toolchain_digest: None,
        cache_digests: vec![],
        writable_paths: vec![],
        dependency_mounts: vec![],
    };
    let raw = verify_result_with_env(
        &second_id,
        &aid,
        &fixture.produced,
        &argv_set,
        "pass",
        environment,
        HandoffRepository {
            host: "local".into(),
            repository: aid.clone(),
        },
    );
    let mut proof = VerifyResultV1::parse(&raw, 64).unwrap();
    proof.results[0].outcome = "insufficient".into();
    proof.results[0].exit_code = Some(2);
    proof.result_set_digest =
        workloop_core::executor::verify_result_set_digest(&proof.results).unwrap();
    let second_evidence = proof.to_canonical_bytes().unwrap();
    factory.feed(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-2", &second_evidence),
        acknowledged(),
    ]);
    remote_verify::drive(
        &fixture.store,
        &fixture.layout,
        &remote,
        &VerifySubject::Handoff(fixture.handoff.clone()),
        &VerifySpec::from(&drifted),
        &recorded(&fixture),
        NOW,
    )
    .unwrap();
    let fresh = result_for(&fixture, "verification_argv[0]").unwrap();
    assert_eq!(
        fresh.result,
        VerificationOutcome::Insufficient,
        "fresh typed non-verdict replaces stale Pass: {fresh:?}"
    );
    let parsed = VerifyResultV1::parse(&second_evidence, 64).unwrap();
    assert_eq!(fresh.environment_digest, parsed.environment_digest);
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// Shadow verdict 08d01d93 FIND-019 / INV-011: orphan recovery shares
/// the driven unknown-start fail-closed reconciliation. An unproven
/// start with no acquired process slot is not settled terminal
/// released at the deadline: it commits stop intent, asks the endpoint
/// to stop, and past deadline + reconcile bound fences further mints
/// while keeping the endpoint slot held.
#[test]
fn orphaned_unknown_start_reconciles_with_stop_attempt_and_fences_without_release() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("orphan-unknown-start-deadline", argv_set.clone(), vec![]);
    let aid = fixture.handoff.artifact_id.clone();
    fixture
        .store
        .transact(|tx| {
            let mut row = run_row(&aid, EXECUTOR, INCARNATION, "started");
            row.deadline_unix_seconds = NOW;
            row.detail = Some(
                json!({
                    "limits": limits(),
                    "queue_seq": fixture.handoff.recorded_seq,
                    "queued_unix_seconds": NOW - 20,
                    "ready_unix_seconds": NOW - 20,
                    "op_counts": {"prepare": 1, "start": 1},
                    "start_outcome_unproven": true,
                    "subject_produced": fixture.produced,
                    "subject_argv_digests": [workloop_core::executor::verify_argv_digest(&argv_set[0]).unwrap()],
                })
                .to_string(),
            );
            row.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })
        })
        .unwrap();
    let (driver, factory) = ScriptedFactory::up(vec![json!({
        "status": "unknown",
        "reason": "unknown",
        "diagnostic": "no process record to stop",
    })]);
    let remote = drive_with(&fixture, driver);
    let run = runs(&fixture).pop().unwrap();
    remote_verify::recover_orphan_run(&fixture.store, &remote, run, NOW).unwrap();
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "stopping", "{run:?}");
    assert!(run.stop_intent, "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_ne!(detail["stop_fenced"], json!(true), "{detail}");
    let sent = factory.sent();
    assert_eq!(sent.len(), 1, "one RequestStop minted");
    assert_eq!(sent[0].operation_kind, OperationKind::RequestStop);
    assert!(
        workloop_core::capacity::run_holds_execution_slot(&run),
        "the unproven start keeps the endpoint slot held fail-closed"
    );

    // At deadline + reconcile bound: one Observe is minted to try to
    // collect the bound stop proof, then the next sweep fences with
    // no further operation and the slot still held.
    let bound = NOW + remote_verify::VERIFY_STOP_RECONCILE_BOUND_SECONDS;
    factory.feed(vec![json!({
        "status": "unknown",
        "reason": "unknown",
        "diagnostic": "no process record to stop",
    })]);
    remote_verify::recover_orphan_run(&fixture.store, &remote, run, bound).unwrap();
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "stopping", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_ne!(detail["stop_fenced"], json!(true), "{detail}");
    assert_eq!(detail["stop_observe_attempted"], json!(true), "{detail}");
    assert_eq!(
        factory.sent().len(),
        2,
        "one Observe minted before the fence"
    );
    assert_eq!(
        factory.sent().last().unwrap().operation_kind,
        OperationKind::Observe
    );
    assert!(workloop_core::capacity::run_holds_execution_slot(&run));
    remote_verify::recover_orphan_run(&fixture.store, &remote, run, bound + 1).unwrap();
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "stopping", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(detail["stop_fenced"], json!(true), "{detail}");
    assert_eq!(factory.sent().len(), 2, "no further stop/observe mint");
    assert!(
        workloop_core::capacity::run_holds_execution_slot(&run),
        "the fenced orphan still holds the slot fail-closed"
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// Shadow verdict 08d01d93 FIND-020 / INV-013: fresh evidence over a
/// stale terminal row is written only through the guarded transaction
/// path. A terminal verdict or sticky conflict-marker row committed
/// concurrently after the snapshot is preserved/contested, never
/// overwritten by the stale-evidence shortcut.
#[test]
fn concurrent_terminal_or_conflict_row_is_not_overwritten_by_stale_fresh_evidence() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    for (label, conflict_marker) in [("conflict", true), ("terminal-fail", false)] {
        let fixture = fixture(&format!("race-{label}"), argv_set.clone(), vec![]);
        let aid = fixture.handoff.artifact_id.clone();
        let first_id = format!("verify/{aid}");
        let first_evidence = verify_result(&first_id, &aid, &fixture.produced, &argv_set, "pass");
        let (driver, factory) = ScriptedFactory::up(vec![
            prepared(),
            started(),
            stopped(INCARNATION),
            collected("col-1", &first_evidence),
            acknowledged(),
        ]);
        let remote = drive_with(&fixture, driver);
        drive(&fixture, &remote);
        assert_eq!(
            result_for(&fixture, "verification_argv[0]").unwrap().result,
            VerificationOutcome::Pass
        );
        // The stale snapshot the drive pass started from: old Pass
        // bound to the old environment/drifted declaration.
        let snapshot = recorded(&fixture);

        let mut drifted = fixture.seed.clone();
        drifted.verification_egress_hosts = vec!["api.example.com".into()];
        let second_id = format!("verify/{aid}/1");
        let environment = VerifyEnvironmentReport {
            profile_id: FIXTURE_ISOLATION_PROFILE_ID.into(),
            enforcement: "hygiene".into(),
            egress_hosts: vec!["api.example.com".into()],
            toolchain_digest: None,
            cache_digests: vec![],
            writable_paths: vec![],
            dependency_mounts: vec![],
        };
        let second_evidence = verify_result_with_env(
            &second_id,
            &aid,
            &fixture.produced,
            &argv_set,
            "pass",
            environment,
            HandoffRepository {
                host: "local".into(),
                repository: aid.clone(),
            },
        );
        // Interleave: after the snapshot, a concurrent writer commits
        // the current slot row (sticky conflict marker or a terminal
        // Fail under the same argv/produced binding), and the live
        // collected run is ready to record its fresh Pass.
        fixture
            .store
            .transact(|tx| {
                let concurrent = VerificationResult {
                    id: String::new(),
                    artifact_id: aid.clone(),
                    requirement: "verification_argv[0]".into(),
                    argv: argv_set[0].clone(),
                    produced: fixture.produced.clone(),
                    environment_digest: if conflict_marker {
                        workloop_core::domain::conflict_bound_marker()
                    } else {
                        "c".repeat(64)
                    },
                    result: if conflict_marker {
                        VerificationOutcome::Inconclusive
                    } else {
                        VerificationOutcome::Fail
                    },
                    output: "concurrent writer row".into(),
                    recorded_seq: 0,
                };
                let mut concurrent = concurrent;
                concurrent.recorded_seq = tx.alloc_seq()?;
                concurrent.id = tx.alloc_id("verify")?;
                tx.apply(&Effect::InsertVerificationResult { result: concurrent })?;

                let mut row = run_row(&aid, EXECUTOR, INCARNATION, "collected");
                row.verification_id = second_id.clone();
                row.collection_body = Some(second_evidence.clone());
                row.collection_digest = Some("d".repeat(64));
                row.deadline_unix_seconds = NOW + 3600;
                row.detail = Some(
                    json!({
                        "limits": limits(),
                        "queue_seq": fixture.handoff.recorded_seq,
                        "queued_unix_seconds": NOW - 10,
                        "ready_unix_seconds": NOW - 10,
                        "slot_acquired_unix_seconds": NOW - 10,
                        "slot_released_unix_seconds": NOW - 5,
                        "op_counts": {"prepare": 1, "start": 1, "collect": 1},
                        "stop_receipt": "d".repeat(64),
                        "collection_id": "col-2",
                        "subject_produced": fixture.produced,
                        "subject_argv_digests": [
                            workloop_core::executor::verify_argv_digest(&argv_set[0]).unwrap()
                        ],
                    })
                    .to_string(),
                );
                row.updated_seq = tx.alloc_seq()?;
                tx.apply(&Effect::UpsertVerificationRun {
                    run: row,
                    expected_seq: 0,
                })
            })
            .unwrap();

        factory.feed(vec![acknowledged()]);
        remote_verify::drive(
            &fixture.store,
            &fixture.layout,
            &remote,
            &VerifySubject::Handoff(fixture.handoff.clone()),
            &VerifySpec::from(&drifted),
            &snapshot,
            NOW,
        )
        .unwrap();
        let standing = result_for(&fixture, "verification_argv[0]").unwrap();
        assert!(
            workloop_core::domain::is_conflict_bound_marker(&standing.environment_digest),
            "{label}: concurrent row must stay contested/preserved, not be overwritten by stale fresh Pass: {standing:?}"
        );
        assert_eq!(
            standing.result,
            VerificationOutcome::Inconclusive,
            "{label}: {standing:?}"
        );
        if conflict_marker {
            assert_eq!(
                standing.output, "concurrent writer row",
                "{label}: the sticky conflict marker is preserved verbatim"
            );
        }
        let run = runs(&fixture)
            .last()
            .expect("the collected run row")
            .clone();
        assert_eq!(
            run.phase, "refused",
            "{label}: contested collected evidence refuses the run: {run:?}"
        );
        let _ = std::fs::remove_dir_all(&fixture.root);
    }
}

/// Seed a fresh fixture with one verified Pass under its initial
/// environment declaration, the baseline for drift regressions.
fn seed_passing_result(fixture: &Fixture, argv_set: &[Vec<String>]) {
    let aid = fixture.handoff.artifact_id.clone();
    let verification_id = format!("verify/{aid}");
    let evidence = verify_result(&verification_id, &aid, &fixture.produced, argv_set, "pass");
    let (driver, factory) = ScriptedFactory::up(vec![
        prepared(),
        started(),
        stopped(INCARNATION),
        collected("col-1", &evidence),
        acknowledged(),
    ]);
    let remote = drive_with(fixture, driver);
    drive(fixture, &remote);
    assert_eq!(
        result_for(fixture, "verification_argv[0]")
            .expect("the initial Pass row")
            .result,
        VerificationOutcome::Pass
    );
    assert_eq!(factory.sent().len(), 5, "the initial verified pass ran");
}

/// Shadow verdict 4ec6ebc6 FIND-024 / INV-015: after environment drift,
/// a stale Pass rejected by the reuse check must not stay the newest
/// accepted proof when the retry lands a refused/lost marker.
#[test]
fn stale_terminal_result_is_superseded_by_refusal_marker_not_left_as_proof() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("stale-refusal-marker", argv_set.clone(), vec![]);
    let aid = fixture.handoff.artifact_id.clone();
    seed_passing_result(&fixture, &argv_set);

    let mut drifted = fixture.seed.clone();
    drifted.verification_egress_hosts = vec!["api.example.com".into()];
    let (driver, _factory) = ScriptedFactory::up(vec![
        prepared(),
        json!({"status": "refused", "reason": "capability_missing", "diagnostic": "stale refusal probe"}),
    ]);
    let remote = drive_with(&fixture, driver);
    remote_verify::drive(
        &fixture.store,
        &fixture.layout,
        &remote,
        &VerifySubject::Handoff(fixture.handoff.clone()),
        &VerifySpec::from(&drifted),
        &recorded(&fixture),
        NOW,
    )
    .unwrap();
    let run = runs(&fixture)
        .into_iter()
        .find(|r| r.verification_id == format!("verify/{aid}/1"))
        .expect("the fresh refused attempt");
    assert_eq!(run.phase, "refused", "{run:?}");
    let standing = result_for(&fixture, "verification_argv[0]").expect("standing row");
    assert_eq!(
        standing.environment_digest,
        handoff::placement_bound_marker(EXECUTOR),
        "the stale Pass is superseded by the bounded refusal marker: {standing:?}"
    );
    assert_eq!(standing.result, VerificationOutcome::Inconclusive);
    assert!(
        standing.output.contains("terminated unproven"),
        "the marker names the bounded refusal: {standing:?}"
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// Shadow verdict 4ec6ebc6 FIND-024 / INV-015: when the attempt bound
/// is exhausted with a stale Pass present, the drive must supersede
/// that stale terminal row rather than return leaving it accepted.
#[test]
fn stale_terminal_result_is_superseded_when_attempt_bound_is_exhausted() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("stale-attempt-exhausted", argv_set.clone(), vec![]);
    let aid = fixture.handoff.artifact_id.clone();
    seed_passing_result(&fixture, &argv_set);
    for attempt in 1..MAX_VERIFY_ATTEMPTS {
        fixture
            .store
            .transact(|tx| {
                let mut row = run_row(&aid, EXECUTOR, INCARNATION, "acknowledged");
                row.verification_id = format!("verify/{aid}/{attempt}");
                row.updated_seq = tx.alloc_seq()?;
                tx.apply(&Effect::UpsertVerificationRun {
                    run: row,
                    expected_seq: 0,
                })
            })
            .unwrap();
    }
    assert_eq!(runs(&fixture).len(), MAX_VERIFY_ATTEMPTS);

    let mut drifted = fixture.seed.clone();
    drifted.verification_egress_hosts = vec!["api.example.com".into()];
    let (driver, factory) = ScriptedFactory::down();
    let remote = drive_with(&fixture, driver);
    remote_verify::drive(
        &fixture.store,
        &fixture.layout,
        &remote,
        &VerifySubject::Handoff(fixture.handoff.clone()),
        &VerifySpec::from(&drifted),
        &recorded(&fixture),
        NOW,
    )
    .unwrap();
    assert_eq!(
        runs(&fixture).len(),
        MAX_VERIFY_ATTEMPTS,
        "no fourth attempt is minted"
    );
    assert!(factory.sent().is_empty());
    let standing = result_for(&fixture, "verification_argv[0]").expect("standing row");
    assert_eq!(
        standing.environment_digest,
        handoff::placement_bound_marker(EXECUTOR),
        "the stale Pass is superseded by the exhaustion marker: {standing:?}"
    );
    assert_eq!(standing.result, VerificationOutcome::Inconclusive);
    assert!(
        standing.output.contains("attempts exhausted"),
        "the marker names the exhaustion: {standing:?}"
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// Shadow verdict 4ec6ebc6 FIND-024 / INV-015 (same-class sibling):
/// a transient session deferral after environment drift must also
/// supersede the stale terminal row instead of preserving it.
#[test]
fn stale_terminal_result_is_superseded_by_session_deferral_marker() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("stale-deferral-marker", argv_set.clone(), vec![]);
    seed_passing_result(&fixture, &argv_set);

    // Under the current binding the deferral marker preserves the
    // valid terminal result (and a repeated pass is idempotent).
    let (driver, factory) = ScriptedFactory::down();
    let remote = drive_with(&fixture, driver);
    remote_verify::drive(
        &fixture.store,
        &fixture.layout,
        &remote,
        &VerifySubject::Handoff(fixture.handoff.clone()),
        &VerifySpec::from(&fixture.seed),
        &recorded(&fixture),
        NOW,
    )
    .unwrap();
    assert_eq!(
        result_for(&fixture, "verification_argv[0]").unwrap().result,
        VerificationOutcome::Pass,
        "a valid same-binding terminal row is preserved by the deferral marker path"
    );
    assert_eq!(
        runs(&fixture).len(),
        1,
        "no fresh attempt on session failure"
    );
    assert!(factory.sent().is_empty());

    let mut drifted = fixture.seed.clone();
    drifted.verification_egress_hosts = vec!["api.example.com".into()];
    let (driver, factory) = ScriptedFactory::down();
    let remote = drive_with(&fixture, driver);
    remote_verify::drive(
        &fixture.store,
        &fixture.layout,
        &remote,
        &VerifySubject::Handoff(fixture.handoff.clone()),
        &VerifySpec::from(&drifted),
        &recorded(&fixture),
        NOW,
    )
    .unwrap();
    assert_eq!(
        runs(&fixture).len(),
        1,
        "no fresh attempt on session failure"
    );
    assert!(factory.sent().is_empty());
    let standing = result_for(&fixture, "verification_argv[0]").expect("standing row");
    assert_eq!(
        standing.environment_digest,
        workloop_core::domain::deferred_bound_marker("session_unavailable", EXECUTOR),
        "the stale Pass is superseded by the session deferral marker: {standing:?}"
    );
    assert_eq!(standing.result, VerificationOutcome::Inconclusive);
    assert!(
        standing.output.contains("session_unavailable"),
        "{standing:?}"
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// Shadow verdict 4ec6ebc6 FIND-023 / INV-015: after a first
/// RequestStop answered `stop_requested`, the next sweep must mint an
/// Observe and adopt its bound stopped proof instead of fencing
/// prematurely; the orphan path shares the rule.
#[test]
fn stop_requested_answer_observes_bound_proof_before_fencing() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("stop-requested-observe-driven", argv_set.clone(), vec![]);
    let aid = fixture.handoff.artifact_id.clone();
    fixture
        .store
        .transact(|tx| {
            let mut row = run_row(&aid, EXECUTOR, INCARNATION, "started");
            row.deadline_unix_seconds = NOW;
            row.detail = Some(
                json!({
                    "limits": limits(),
                    "queue_seq": fixture.handoff.recorded_seq,
                    "queued_unix_seconds": NOW - 20,
                    "ready_unix_seconds": NOW - 20,
                    "slot_acquired_unix_seconds": NOW - 10,
                    "op_counts": {"prepare": 1, "start": 1},
                })
                .to_string(),
            );
            row.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })
        })
        .unwrap();
    let (driver, factory) = ScriptedFactory::up(vec![
        json!({"status": "stop_requested"}),
        stopped(INCARNATION),
    ]);
    let remote = drive_with(&fixture, driver);
    let after_bound = NOW + remote_verify::VERIFY_STOP_RECONCILE_BOUND_SECONDS + 100;
    drive_at(&fixture, &remote, after_bound);
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "stopping", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(detail["stop_fenced"], json!(false), "{detail}");
    assert_eq!(detail["stop_observe_attempted"], json!(false), "{detail}");
    assert_eq!(factory.sent().len(), 1);
    assert_eq!(factory.sent()[0].operation_kind, OperationKind::RequestStop);
    assert!(workloop_core::capacity::run_holds_execution_slot(&run));

    drive_at(&fixture, &remote, after_bound + 1);
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "refused", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert!(
        detail["stop_receipt"].is_string(),
        "bound proof adopted: {detail}"
    );
    assert_ne!(detail["stop_fenced"], json!(true), "{detail}");
    assert_eq!(detail["stop_observe_attempted"], json!(true), "{detail}");
    assert_eq!(factory.sent().len(), 2);
    assert_eq!(factory.sent()[1].operation_kind, OperationKind::Observe);
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// Shadow verdict 4ec6ebc6 FIND-023 / INV-015 (orphan path): after a
/// RequestStop answered `stop_requested`, orphan recovery must observe
/// the bound stopped proof before any fence or terminal settlement.
#[test]
fn orphan_stop_requested_answer_observes_bound_proof_before_fencing() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("stop-requested-observe-orphan", argv_set.clone(), vec![]);
    let aid = fixture.handoff.artifact_id.clone();
    fixture
        .store
        .transact(|tx| {
            let mut row = run_row(&aid, EXECUTOR, INCARNATION, "started");
            row.deadline_unix_seconds = NOW;
            row.detail = Some(
                json!({
                    "limits": limits(),
                    "queue_seq": fixture.handoff.recorded_seq,
                    "queued_unix_seconds": NOW - 20,
                    "ready_unix_seconds": NOW - 20,
                    "slot_acquired_unix_seconds": NOW - 10,
                    "op_counts": {"prepare": 1, "start": 1},
                    "subject_produced": fixture.produced,
                    "subject_argv_digests": [
                        workloop_core::executor::verify_argv_digest(&argv_set[0]).unwrap()
                    ],
                })
                .to_string(),
            );
            row.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })
        })
        .unwrap();
    let (driver, factory) = ScriptedFactory::up(vec![
        json!({"status": "stop_requested"}),
        stopped(INCARNATION),
    ]);
    let remote = drive_with(&fixture, driver);
    let after_bound = NOW + remote_verify::VERIFY_STOP_RECONCILE_BOUND_SECONDS + 100;
    let run = runs(&fixture).pop().unwrap();
    remote_verify::recover_orphan_run(&fixture.store, &remote, run, after_bound).unwrap();
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "stopping", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(detail["stop_fenced"], json!(false), "{detail}");
    assert_eq!(detail["stop_observe_attempted"], json!(false), "{detail}");
    assert_eq!(factory.sent().len(), 1);
    assert_eq!(factory.sent()[0].operation_kind, OperationKind::RequestStop);
    assert!(workloop_core::capacity::run_holds_execution_slot(&run));

    remote_verify::recover_orphan_run(&fixture.store, &remote, run, after_bound + 1).unwrap();
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "lost", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert!(
        detail["stop_receipt"].is_string(),
        "bound proof adopted: {detail}"
    );
    assert_eq!(detail["stop_observe_attempted"], json!(true), "{detail}");
    assert_eq!(factory.sent().len(), 2);
    assert_eq!(factory.sent()[1].operation_kind, OperationKind::Observe);
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// Shadow verdict a0a397eb FIND-027 / INV-018: a prepared orphan with a
/// spent start ordinal is still possibly live even when its detail
/// carries a stop_receipt; orphan recovery must not trust that receipt
/// or settle lost, and must drop it before stop reconciliation.
#[test]
fn orphan_prepared_spent_start_with_stop_receipt_still_holds_slot() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture(
        "orphan-prepared-stale-stop-receipt",
        argv_set.clone(),
        vec![],
    );
    let aid = fixture.handoff.artifact_id.clone();
    fixture
        .store
        .transact(|tx| {
            let mut row = run_row(&aid, EXECUTOR, INCARNATION, "prepared");
            row.deadline_unix_seconds = NOW + 60;
            row.detail = Some(
                json!({
                    "limits": limits(),
                    "queue_seq": fixture.handoff.recorded_seq,
                    "queued_unix_seconds": NOW - 10,
                    "ready_unix_seconds": NOW - 10,
                    "op_counts": {"prepare": 1, "start": 1},
                    "stop_receipt": "stale".repeat(8).chars().take(64).collect::<String>(),
                    "subject_produced": fixture.produced,
                    "subject_argv_digests": [
                        workloop_core::executor::verify_argv_digest(&argv_set[0]).unwrap()
                    ],
                })
                .to_string(),
            );
            row.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })
        })
        .unwrap();
    let (driver, factory) = ScriptedFactory::up(vec![json!({
        "status": "unknown",
        "reason": "unknown",
        "diagnostic": "no process record to stop",
    })]);
    let remote = drive_with(&fixture, driver);
    let run = runs(&fixture).pop().unwrap();
    remote_verify::recover_orphan_run(&fixture.store, &remote, run, NOW).unwrap();
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "stopping", "{run:?}");
    assert!(run.stop_intent, "stop intent persisted: {run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert!(
        detail["stop_receipt"].is_null(),
        "the unvalidated stop receipt is dropped rather than inherited: {detail}"
    );
    assert_eq!(
        factory.sent().len(),
        1,
        "a RequestStop is still owed for the possibly-live writer"
    );
    assert_eq!(factory.sent()[0].operation_kind, OperationKind::RequestStop);
    assert!(
        workloop_core::capacity::run_holds_execution_slot(&run),
        "the prepared spent-start orphan keeps holding its endpoint slot: {run:?}"
    );
    assert!(
        result_for(&fixture, "verification_argv[0]").is_none(),
        "no terminal marker without a validated stopped proof"
    );

    factory.feed(vec![stopped(INCARNATION)]);
    remote_verify::recover_orphan_run(&fixture.store, &remote, run, NOW + 1).unwrap();
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "lost", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert!(
        detail["stop_receipt"].is_string(),
        "bound proof recorded: {detail}"
    );
    assert!(
        !workloop_core::capacity::run_holds_execution_slot(&run),
        "the validated stopped proof releases the lost run: {run:?}"
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// Shadow verdict a0a397eb FIND-028 / INV-019: when the drive rejected a
/// terminal Pass/Fail as stale under the current binding and minted a
/// live run, orphan recovery must supersede that stale terminal row
/// with the bounded marker instead of preserving it as accepted proof.
#[test]
fn orphan_recovery_supersedes_stale_terminal_rejected_at_live_run_mint() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("orphan-stale-terminal", argv_set.clone(), vec![]);
    seed_passing_result(&fixture, &argv_set);

    let mut drifted = fixture.seed.clone();
    drifted.verification_egress_hosts = vec!["api.example.com".into()];
    let (driver, factory) = ScriptedFactory::up(vec![prepared()]);
    let remote = drive_with(&fixture, driver);
    remote_verify::drive(
        &fixture.store,
        &fixture.layout,
        &remote,
        &VerifySubject::Handoff(fixture.handoff.clone()),
        &VerifySpec::from(&drifted),
        &recorded(&fixture),
        NOW,
    )
    .unwrap();
    let run = runs(&fixture).pop().expect("the live retry run");
    assert_eq!(run.phase, "prepared", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    let stale = detail["stale_terminal_results"]
        .as_object()
        .expect("the mint records the stale terminal row it rejected");
    assert!(
        !stale.is_empty(),
        "the rejected stale Pass is recorded on the live run: {detail}"
    );
    let stale_pass = result_for(&fixture, "verification_argv[0]").unwrap();
    assert_eq!(stale_pass.result, VerificationOutcome::Inconclusive);

    factory.feed(vec![stopped(INCARNATION)]);
    remote_verify::recover_orphan_run(&fixture.store, &remote, run, NOW + 1).unwrap();
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.phase, "lost", "{run:?}");
    let standing = result_for(&fixture, "verification_argv[0]").expect("standing row");
    assert_eq!(
        standing.environment_digest,
        handoff::placement_bound_marker(EXECUTOR),
        "the stale Pass is superseded by the orphan marker: {standing:?}"
    );
    assert_eq!(standing.result, VerificationOutcome::Inconclusive);
    assert!(
        standing.output.contains("orphaned verification run"),
        "{standing:?}"
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// Shadow verdict 5bf38343 FIND-029 / INV-020: a pin-mismatch deferral
/// answers to the subject's pinned executor, not the configured drive —
/// valid terminal evidence recorded on the pinned executor must be
/// preserved rather than re-bound against the configured endpoint and
/// superseded with a deferral marker.
#[test]
fn pin_mismatch_deferral_preserves_valid_pinned_executor_terminal_evidence() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("pin-mismatch-preserve", argv_set.clone(), vec![]);
    seed_passing_result(&fixture, &argv_set);
    let valid =
        result_for(&fixture, "verification_argv[0]").expect("the pinned executor's Pass row");
    assert_eq!(valid.result, VerificationOutcome::Pass);
    let valid_digest = valid.environment_digest.clone();

    let (driver_b, factory_b) = ScriptedFactory::down();
    drive(
        &fixture,
        &drive_with_endpoint(&fixture, driver_b, "executor-b"),
    );
    assert!(factory_b.sent().is_empty(), "no wire op on pin mismatch");
    assert_eq!(
        runs(&fixture).len(),
        1,
        "no attempt mints under the reloaded endpoint"
    );
    let standing = result_for(&fixture, "verification_argv[0]").expect("standing row");
    assert_eq!(
        standing.result,
        VerificationOutcome::Pass,
        "the pinned executor's valid terminal evidence is preserved: {standing:?}"
    );
    assert_eq!(
        standing.environment_digest, valid_digest,
        "the terminal row is not re-bound against the configured endpoint: {standing:?}"
    );
    assert!(
        !workloop_core::domain::is_bound_marker(&standing.environment_digest),
        "pin mismatch must not replace valid evidence with a deferral marker: {standing:?}"
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// FIND-029 sibling branch: a live run bound to a different endpoint
/// than the configured drive also defers on pin mismatch without
/// superseding the pinned executor's valid collected terminal evidence.
#[test]
fn live_run_pin_mismatch_defers_without_superseding_terminal_evidence() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("live-pin-mismatch-preserve", argv_set.clone(), vec![]);
    let aid = fixture.handoff.artifact_id.clone();
    seed_passing_result(&fixture, &argv_set);
    let valid =
        result_for(&fixture, "verification_argv[0]").expect("the pinned executor's Pass row");
    assert_eq!(valid.result, VerificationOutcome::Pass);
    let valid_digest = valid.environment_digest.clone();
    fixture
        .store
        .transact(|tx| {
            let mut live = run_row(&aid, "executor-b", "boot-9", "started");
            live.verification_id = format!("verify/{aid}/1");
            live.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: live,
                expected_seq: 0,
            })
        })
        .unwrap();
    let (driver, factory) = ScriptedFactory::down();
    drive(&fixture, &drive_with(&fixture, driver));
    assert!(factory.sent().is_empty());
    let run = runs(&fixture).pop().unwrap();
    assert_eq!(run.endpoint_id, "executor-b");
    assert_eq!(run.phase, "started");
    let standing = result_for(&fixture, "verification_argv[0]").unwrap();
    assert_eq!(
        standing.result,
        VerificationOutcome::Pass,
        "live-run pin mismatch preserves pinned terminal evidence: {standing:?}"
    );
    assert_eq!(
        standing.environment_digest, valid_digest,
        "the configured endpoint does not re-bind the pinned run's evidence: {standing:?}"
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// Shadow verdict 6546b6cd FIND-031 / INV-022: a pin-mismatch
/// deferral must still reject terminal evidence whose collected
/// declaration drifted from the current spec, superseding it with the
/// bounded deferral marker instead of preserving stale proof.
#[test]
fn pin_mismatch_deferral_supersedes_terminal_evidence_under_drifted_environment() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("pin-mismatch-drifted", argv_set.clone(), vec![]);
    seed_passing_result(&fixture, &argv_set);
    let mut drifted = fixture.seed.clone();
    drifted.verification_egress_hosts = vec!["api.example.com".into()];
    let (driver_b, factory_b) = ScriptedFactory::down();
    let remote_b = drive_with_endpoint(&fixture, driver_b, "executor-b");
    remote_verify::drive(
        &fixture.store,
        &fixture.layout,
        &remote_b,
        &VerifySubject::Handoff(fixture.handoff.clone()),
        &VerifySpec::from(&drifted),
        &recorded(&fixture),
        NOW,
    )
    .unwrap();
    assert!(factory_b.sent().is_empty(), "no wire op on pin mismatch");
    assert_eq!(runs(&fixture).len(), 1, "no attempt mints on mismatch");
    let standing = result_for(&fixture, "verification_argv[0]").expect("standing row");
    assert_eq!(standing.result, VerificationOutcome::Inconclusive);
    assert_eq!(
        standing.environment_digest,
        workloop_core::domain::deferred_bound_marker("pin_mismatch", EXECUTOR),
        "the stale Pass is superseded by the pinned executor's deferral marker: {standing:?}"
    );
    assert!(
        standing.output.contains("pin_mismatch")
            || standing.output.contains("deferred (pin_mismatch)"),
        "the marker names the pin mismatch: {standing:?}"
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// Shadow verdict 6546b6cd FIND-031 / INV-022 (second mismatch path):
/// a live run bound to a foreign endpoint defers against the pinned
/// executor's contract, so drifted declaration evidence is superseded
/// rather than kept as accepted proof.
#[test]
fn live_run_pin_mismatch_supersedes_terminal_evidence_under_drifted_environment() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("live-pin-mismatch-drifted", argv_set.clone(), vec![]);
    let aid = fixture.handoff.artifact_id.clone();
    seed_passing_result(&fixture, &argv_set);
    fixture
        .store
        .transact(|tx| {
            let mut live = run_row(&aid, "executor-b", "boot-9", "started");
            live.verification_id = format!("verify/{aid}/1");
            live.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: live,
                expected_seq: 0,
            })
        })
        .unwrap();
    let mut drifted = fixture.seed.clone();
    drifted.verification_egress_hosts = vec!["api.example.com".into()];
    let (driver, factory) = ScriptedFactory::down();
    let remote = drive_with(&fixture, driver);
    remote_verify::drive(
        &fixture.store,
        &fixture.layout,
        &remote,
        &VerifySubject::Handoff(fixture.handoff.clone()),
        &VerifySpec::from(&drifted),
        &recorded(&fixture),
        NOW,
    )
    .unwrap();
    assert!(factory.sent().is_empty());
    let standing = result_for(&fixture, "verification_argv[0]").expect("standing row");
    assert_eq!(standing.result, VerificationOutcome::Inconclusive);
    assert_eq!(
        standing.environment_digest,
        workloop_core::domain::deferred_bound_marker("pin_mismatch", EXECUTOR),
        "the foreign live run's stale Pass is superseded by the pinned deferral marker: {standing:?}"
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// Shadow verdict 6546b6cd FIND-032 / INV-023: a legacy resumed run
/// carrying a service interval but no queued timestamp still contributes
/// its acquired/released timestamps to the observation window, so the
/// utilization denominator cannot omit intervals the numerator sums.
#[test]
fn legacy_service_without_queued_timestamp_is_in_utilization_window() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fx = multi_fixture("legacy-util-window", &[2], argv_set);
    let legacy_aid = fx.requests[0].artifact_id.clone();
    let current_aid = fx.requests[1].artifact_id.clone();
    fx.store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            let mut legacy = run_row(&legacy_aid, EXECUTOR, INCARNATION, "acknowledged");
            legacy.detail = Some(
                json!({
                    "slot_acquired_unix_seconds": 1000,
                    "slot_released_unix_seconds": 1050,
                    "service_unix_seconds": 50,
                })
                .to_string(),
            );
            legacy.updated_seq = seq;
            tx.apply(&Effect::UpsertVerificationRun {
                run: legacy,
                expected_seq: 0,
            })?;
            let seq = tx.alloc_seq()?;
            let mut current = run_row(&current_aid, EXECUTOR, INCARNATION, "acknowledged");
            current.detail = Some(
                json!({
                    "queued_unix_seconds": 1040,
                    "ready_unix_seconds": 1040,
                    "slot_acquired_unix_seconds": 1050,
                    "slot_released_unix_seconds": 1060,
                    "queue_wait_unix_seconds": 10,
                    "service_unix_seconds": 10,
                })
                .to_string(),
            );
            current.updated_seq = seq;
            tx.apply(&Effect::UpsertVerificationRun {
                run: current,
                expected_seq: 0,
            })
        })
        .unwrap();
    let QueryResult::Found { value: view, .. } = fx
        .store
        .transact(|tx| workloop_core::projection::capacity(tx))
        .unwrap()
    else {
        panic!("capacity view");
    };
    let metrics = &view.verification_metrics;
    assert_eq!(metrics.service_seconds_total, 60);
    assert_eq!(
        metrics.observation_window_seconds, 60,
        "the window spans legacy acquired 1000 through current release 1060: {metrics:?}"
    );
    let utilization = metrics.slot_utilization.expect("utilization measured");
    assert!(
        utilization > 0.0 && utilization <= 1.0,
        "legacy service intervals stay inside the denominator: {utilization}"
    );
    let _ = std::fs::remove_dir_all(&fx.root);
}

/// Shadow verdict 8ab33f24 FIND-030 / INV-021: a legacy prepared run
/// without queue_seq must freeze its stable FIFO key before the first
/// slot-wait persist advances updated_seq, so it cannot lose position.
#[test]
fn legacy_prepared_run_freezes_queue_seq_across_wait_persists() {
    let argv = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fx = multi_fixture("legacy-waiter-seq", &[2], argv.clone());
    let holder = &fx.requests[0];
    let waiter = &fx.requests[1];
    let mut waiter_initial_seq = 0i64;
    fx.store
        .transact(|tx| {
            // Live holder on the same endpoint keeps the slot busy.
            let holder_seq = tx.alloc_seq()?;
            let mut holder_run = run_row(&holder.artifact_id, EXECUTOR, INCARNATION, "started");
            holder_run.detail = Some(
                json!({
                    "limits": limits(),
                    "queue_seq": holder.handoff.recorded_seq,
                    "queued_unix_seconds": NOW,
                    "ready_unix_seconds": NOW,
                    "slot_acquired_unix_seconds": NOW,
                    "op_counts": {"prepare": 1, "start": 1},
                })
                .to_string(),
            );
            holder_run.updated_seq = holder_seq;
            tx.apply(&Effect::UpsertVerificationRun {
                run: holder_run,
                expected_seq: 0,
            })?;

            // Legacy waiter row: valid detail predating queue_seq.
            waiter_initial_seq = tx.alloc_seq()?;
            let mut waiter_run = run_row(&waiter.artifact_id, EXECUTOR, INCARNATION, "prepared");
            waiter_run.detail = Some(
                json!({
                    "limits": limits(),
                    "queued_unix_seconds": NOW - 10,
                    "ready_unix_seconds": NOW - 10,
                    "op_counts": {"prepare": 1},
                })
                .to_string(),
            );
            waiter_run.updated_seq = waiter_initial_seq;
            tx.apply(&Effect::UpsertVerificationRun {
                run: waiter_run,
                expected_seq: 0,
            })
        })
        .unwrap();
    let (driver, _factory) = ScriptedFactory::up(vec![]);
    let remote = queue_remote(driver);
    drive_multi(&remote, &fx, 1, NOW);
    let run = runs_for(&fx.store, &waiter.artifact_id).pop().unwrap();
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(
        detail["queue_seq"].as_i64(),
        Some(waiter_initial_seq),
        "the legacy row freezes its pre-mutation updated_seq as queue_seq: {detail}"
    );
    assert!(
        run.updated_seq > waiter_initial_seq,
        "the wait persist advanced updated_seq as expected: {run:?}"
    );
    assert_eq!(
        workloop_core::capacity::verification_run_metrics(&run).queue_seq,
        Some(waiter_initial_seq),
        "the stable queue key no longer depends on mutable updated_seq"
    );
    // A second wait pass cannot reorder the row behind newer waiters.
    drive_multi(&remote, &fx, 1, NOW + 1);
    let run_again = runs_for(&fx.store, &waiter.artifact_id).pop().unwrap();
    let detail_again: Value = serde_json::from_str(run_again.detail.as_deref().unwrap()).unwrap();
    assert_eq!(
        detail_again["queue_seq"].as_i64(),
        Some(waiter_initial_seq),
        "the frozen queue key survives later passes: {detail_again}"
    );
    let _ = std::fs::remove_dir_all(&fx.root);
}

/// Shadow verdict 0d77850f FIND-033 / INV-024: a prepared verification
/// waiter behind a healthy Invocation binding on the same endpoint is
/// an ordinary single-slot wait, not `queued` — the projection now asks
/// the same fail-closed remote_slot_busy probe the drive uses.
#[test]
fn prepared_waiter_wait_class_reflects_healthy_invocation_binding_holder() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fx = fixture("wait-class-invocation-holder", argv_set, vec![]);
    let aid = fx.handoff.artifact_id.clone();
    fx.store
        .transact(|tx| {
            let mut row = run_row(&aid, EXECUTOR, INCARNATION, "prepared");
            row.deadline_unix_seconds = NOW + 3600;
            row.detail = Some(
                json!({
                    "limits": limits(),
                    "queue_seq": fx.handoff.recorded_seq,
                    "queued_unix_seconds": NOW,
                    "ready_unix_seconds": NOW,
                    "op_counts": {"prepare": 1},
                })
                .to_string(),
            );
            row.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })
        })
        .unwrap();
    let entry = || {
        let QueryResult::Found { value: view, .. } = fx
            .store
            .transact(|tx| workloop_core::projection::capacity(tx))
            .unwrap()
        else {
            panic!("capacity view");
        };
        view.verification_queue
            .into_iter()
            .find(|e| e.artifact_id == aid)
            .expect("prepared waiter entry")
    };
    let before = entry();
    assert_eq!(before.wait_class, "queued");
    assert_eq!(before.queue_position, Some(1));

    let peer_request = "peer-request:inv:holder".to_string();
    let fields = ExecutorBindingFields {
        installation_id: "install-a".into(),
        endpoint_id: EXECUTOR.into(),
        endpoint_identity_digest: "e".repeat(64),
        bound_incarnation_id: INCARNATION.into(),
        protocol_version: EXECUTOR_PROTOCOL_V1.into(),
        capabilities_digest: "c".repeat(64),
        launch_config_digest: "d".repeat(64),
        request_id: peer_request.clone(),
        invocation_id: "inv-peer".into(),
        request_digest: "f".repeat(64),
        deadline_unix_ms: (NOW + 3600) * 1000,
        limits: limits(),
    };
    let identity = ExecutorIdentity {
        installation_id: fields.installation_id.clone(),
        endpoint_id: fields.endpoint_id.clone(),
        endpoint_identity_digest: fields.endpoint_identity_digest.clone(),
        bound_incarnation_id: fields.bound_incarnation_id.clone(),
        request_id: peer_request.clone(),
        invocation_id: fields.invocation_id.clone(),
        request_digest: fields.request_digest.clone(),
    };
    let start = ExecutorCommandV1::new(
        identity.clone(),
        format!("{peer_request}:start:1"),
        OperationKind::Start,
        json!({}),
    )
    .unwrap();
    let started_receipt = ExecutorReceiptV1::new(
        identity,
        INCARNATION,
        start.operation_id.clone(),
        OperationKind::Start,
        start.payload_digest.clone(),
        start.command_digest.clone(),
        started(),
    )
    .unwrap()
    .to_canonical_bytes()
    .unwrap();
    fx.store
        .transact(|tx| {
            tx.apply(&Effect::InsertRequest {
                request: InvocationRequest {
                    resume_note: None,
                    request_id: peer_request.clone(),
                    work_id: fx.handoff.work_id.clone(),
                    execution_id: fx.handoff.execution_id.clone(),
                    role: InvocationRole::Coding,
                    spec_revision: 1,
                    payload: json!({}),
                    adapter_binding: None,
                    placement: Some(PlacementBinding {
                        executor: EXECUTOR.into(),
                        target: PlacementTarget::Local,
                        endpoint: None,
                        schema_version: 1,
                        config_digest: "0".repeat(64),
                    }),
                },
            })?;
            tx.apply(&Effect::InsertExecutorBinding {
                binding: ExecutorBinding::new(fields).unwrap(),
            })?;
            tx.apply(&Effect::RecordExecutorCommand {
                operation: ExecutorOperation::new(&start).unwrap(),
            })?;
            tx.apply(&Effect::RecordExecutorReceipt {
                request_id: peer_request.clone(),
                operation_id: start.operation_id.clone(),
                receipt_body: started_receipt,
            })
        })
        .unwrap();

    let after = entry();
    assert_eq!(
        after.wait_class, "normal_slot_wait",
        "a healthy Invocation binding holding the endpoint slot is an ordinary wait: {after:?}"
    );
    assert_eq!(after.queue_position, Some(1));
    let _ = std::fs::remove_dir_all(&fx.root);
}

/// Shadow verdict 0d77850f FIND-034 / INV-025: a deterministic
/// refusal minted directly in phase `refused` closes its terminal
/// timing with mark_terminal, so the capacity metrics count its queue
/// wait and release timestamp instead of omitting it.
#[test]
fn deterministic_refusal_marks_terminal_timing_and_queue_wait_metric() {
    let argv_set = vec![vec!["x".repeat(4097)]];
    let fixture = fixture("det-refusal-timing", argv_set, vec![]);
    let (driver, _factory) = ScriptedFactory::up(vec![]);
    drive(&fixture, &drive_with(&fixture, driver));
    let run = runs(&fixture).pop().expect("a run row exists");
    assert_eq!(run.phase, "refused");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert!(detail["queued_unix_seconds"].is_i64(), "{detail}");
    assert!(detail["slot_released_unix_seconds"].is_i64(), "{detail}");
    assert!(detail["queue_wait_unix_seconds"].is_i64(), "{detail}");
    let QueryResult::Found { value: view, .. } = fixture
        .store
        .transact(|tx| workloop_core::projection::capacity(tx))
        .unwrap()
    else {
        panic!("capacity view");
    };
    let metrics = &view.verification_metrics;
    assert_eq!(metrics.refused_runs, 1);
    assert_eq!(metrics.live_runs, 0);
    assert_eq!(
        metrics.queue_wait_runs, 1,
        "a never-prepared deterministic refusal still carries completed queue wait: {metrics:?}"
    );
    assert_eq!(metrics.service_runs, 0);
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// Shadow verdict 0d77850f FIND-035 / INV-026: a prepared run with
/// absent or undecodable detail before its deadline must fail closed
/// into stop reconciliation rather than decode to an empty op ledger,
/// mint an ordinal-0 Start, and terminal-release the slot on a
/// conflicting/refused answer.
#[test]
fn prepared_unreadable_detail_before_deadline_fails_closed_without_start_mint() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    for (tag, raw_detail) in [
        ("prepared-absent-detail-live", None),
        ("prepared-corrupt-detail-live", Some("not json")),
        ("prepared-empty-object-detail-live", Some("{}")),
        (
            "prepared-empty-opcounts-detail-live",
            Some(r#"{"op_counts":{}}"#),
        ),
    ] {
        let fx = fixture(tag, argv_set.clone(), vec![]);
        let aid = fx.handoff.artifact_id.clone();
        fx.store
            .transact(|tx| {
                let mut row = run_row(&aid, EXECUTOR, INCARNATION, "prepared");
                row.deadline_unix_seconds = NOW + 60;
                row.detail = raw_detail.map(str::to_string);
                row.updated_seq = tx.alloc_seq()?;
                tx.apply(&Effect::UpsertVerificationRun {
                    run: row,
                    expected_seq: 0,
                })?;
                let seq = tx.alloc_seq()?;
                let id = tx.alloc_id("verify")?;
                tx.apply(&Effect::InsertVerificationResult {
                    result: VerificationResult {
                        id,
                        artifact_id: aid.clone(),
                        requirement: "verification_argv[0]".into(),
                        argv: argv_set[0].clone(),
                        produced: fx.produced.clone(),
                        environment_digest: "stale-old-env".into(),
                        result: VerificationOutcome::Pass,
                        output: "stale pass".into(),
                        recorded_seq: seq,
                    },
                })
            })
            .unwrap();
        let (driver, factory) = ScriptedFactory::up(vec![json!({
            "status": "refused",
            "reason": "conflicting_replay",
        })]);
        let remote = drive_with(&fx, driver);
        drive_at(&fx, &remote, NOW);
        let run = runs(&fx).pop().expect("a run row exists");
        assert_eq!(
            run.phase, "stopping",
            "{tag}: unreadable prepared detail takes stop reconciliation: {run:?}"
        );
        assert!(
            run.stop_intent,
            "{tag}: durable stop intent persisted: {run:?}"
        );
        assert!(
            workloop_core::capacity::run_holds_execution_slot(&run),
            "{tag}: the unreadable detail keeps the slot held fail-closed: {run:?}"
        );
        let sent = factory.sent();
        assert_eq!(
            sent.len(),
            1,
            "{tag}: only the RequestStop reaches the wire: {:?}",
            sent.iter().map(|c| c.operation_kind).collect::<Vec<_>>()
        );
        assert_eq!(sent[0].operation_kind, OperationKind::RequestStop);
        assert!(
            !sent
                .iter()
                .any(|c| c.operation_kind == OperationKind::Start),
            "{tag}: no ordinal-0 Start mint over an unreadable detail"
        );
        let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
        assert_eq!(
            detail["stale_terminal_results"]["verification_argv[0]"],
            json!("stale-old-env"),
            "{tag}: the fail-closed rewrite preserves the stale-terminal map: {detail}"
        );
        let standing = result_for(&fx, "verification_argv[0]").expect("standing row");
        assert_eq!(
            standing.result,
            VerificationOutcome::Inconclusive,
            "{tag}: stale Pass superseded while replacement run is live: {standing:?}"
        );
        let _ = std::fs::remove_dir_all(&fx.root);
    }
}

/// Pi review FIND-038 / INV-024: a prepared run whose absent/corrupt
/// detail is held as possibly live by run_holds_execution_slot is a
/// slot holder (`in_service`), never a `queued` waiter with no position.
#[test]
fn prepared_corrupt_detail_holder_is_not_classified_queued() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    for (tag, raw_detail) in [
        ("prepared-corrupt-holder-class", Some("not json")),
        ("prepared-absent-holder-class", None),
    ] {
        let fx = fixture(tag, argv_set.clone(), vec![]);
        let aid = fx.handoff.artifact_id.clone();
        fx.store
            .transact(|tx| {
                let mut row = run_row(&aid, EXECUTOR, INCARNATION, "prepared");
                row.detail = raw_detail.map(str::to_string);
                row.updated_seq = tx.alloc_seq()?;
                tx.apply(&Effect::UpsertVerificationRun {
                    run: row,
                    expected_seq: 0,
                })
            })
            .unwrap();
        let QueryResult::Found { value: view, .. } = fx
            .store
            .transact(|tx| workloop_core::projection::capacity(tx))
            .unwrap()
        else {
            panic!("capacity view");
        };
        let entry = view
            .verification_queue
            .into_iter()
            .find(|e| e.artifact_id == aid)
            .expect("prepared holder entry");
        assert!(entry.slot_holder, "{tag}: {entry:?}");
        assert_eq!(
            entry.wait_class, "in_service",
            "{tag}: a fail-closed prepared holder stays in_service: {entry:?}"
        );
        assert_eq!(entry.queue_position, None);
        let _ = std::fs::remove_dir_all(&fx.root);
    }
}

/// Pi review FIND-036 / INV-019: a non-prepared live run with corrupt
/// detail still persists this pass's stale-terminal rejection map on
/// resume, and when orphan recovery later settles it lost with a bound
/// stop proof the rejected stale Pass is superseded rather than kept.
#[test]
fn corrupt_non_prepared_detail_resume_persists_stale_terminal_map_for_orphan_supersede() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fx = fixture("corrupt-nonprepared-stale-map", argv_set.clone(), vec![]);
    let aid = fx.handoff.artifact_id.clone();
    let digest = workloop_core::executor::verify_argv_digest(&argv_set[0]).unwrap();
    fx.store
        .transact(|tx| {
            let mut row = run_row(&aid, EXECUTOR, INCARNATION, "started");
            row.deadline_unix_seconds = NOW + 3600;
            // Parseable JSON object that fails RunDetail decode because
            // of a wrong-typed member, while preserving subject binding.
            row.detail = Some(
                json!({
                    "queue_seq": 424242,
                    "queued_unix_seconds": NOW,
                    "op_counts": {"prepare": 1, "start": 1},
                    "subject_produced": fx.produced,
                    "subject_argv_digests": [digest],
                    "timeout_ms": "corrupt",
                })
                .to_string(),
            );
            row.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })?;
            let seq = tx.alloc_seq()?;
            let id = tx.alloc_id("verify")?;
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id,
                    artifact_id: aid.clone(),
                    requirement: "verification_argv[0]".into(),
                    argv: argv_set[0].clone(),
                    produced: fx.produced.clone(),
                    environment_digest: "stale-old-env".into(),
                    result: VerificationOutcome::Pass,
                    output: "stale pass".into(),
                    recorded_seq: seq,
                },
            })
        })
        .unwrap();
    let (driver, _factory) = ScriptedFactory::up(vec![]);
    let remote = drive_with(&fx, driver);
    drive_at(&fx, &remote, NOW);
    let run = runs(&fx).pop().expect("resumed run row");
    assert_eq!(run.phase, "started", "{run:?}");
    let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
    assert_eq!(
        detail["stale_terminal_results"]["verification_argv[0]"],
        json!("stale-old-env"),
        "non-prepared corrupt detail keeps the rejected stale map: {detail}"
    );
    assert_eq!(detail["subject_produced"], json!(fx.produced), "{detail}");
    assert_eq!(
        detail["queue_seq"],
        json!(424242),
        "corrupt detail resume preserves the durable FIFO queue_seq: {detail}"
    );
    assert_eq!(
        detail["subject_argv_digests"][0],
        json!(workloop_core::executor::verify_argv_digest(&argv_set[0]).unwrap()),
        "{detail}"
    );

    let (driver2, factory2) = ScriptedFactory::up(vec![stopped(INCARNATION)]);
    let remote2 = drive_with(&fx, driver2);
    remote_verify::recover_orphan_run(&fx.store, &remote2, run, NOW + 1).unwrap();
    let run = runs(&fx).pop().expect("settled orphan run");
    assert_eq!(run.phase, "lost", "{run:?}");
    assert!(
        factory2
            .sent()
            .iter()
            .any(|c| c.operation_kind == OperationKind::RequestStop),
        "orphan recovery asked the endpoint to stop"
    );
    let standing = result_for(&fx, "verification_argv[0]").expect("standing row");
    assert_eq!(
        standing.environment_digest,
        handoff::placement_bound_marker(EXECUTOR),
        "orphan recovery superseded the marked stale Pass: {standing:?}"
    );
    assert_eq!(standing.result, VerificationOutcome::Inconclusive);
    let _ = std::fs::remove_dir_all(&fx.root);
}

/// Shadow verdict 324c31506218 FIND-043 / INV-027: a prepared orphan
/// whose decodable detail carries no prepare ordinal (`{}` or
/// `{"op_counts":{}}`) is still a possibly-live slot holder exactly as
/// the drive classifies it: orphan recovery takes stop reconciliation
/// and mints RequestStop instead of settling lost without bound proof,
/// and capacity reports it as an in_service holder, never a queued
/// waiter or admittable peer.
#[test]
fn prepared_empty_detail_orphan_holds_slot_without_stop_proof() {
    let argv = vec![vec!["cargo".to_string(), "test".to_string()]];
    for (tag, raw_detail) in [
        ("empty-object", "{}"),
        ("empty-opcounts", r#"{"op_counts":{}}"#),
    ] {
        // Driveable subject: capacity must classify the unproven ledger
        // as a fail-closed in_service holder, never a queued waiter.
        let fx = fixture(&format!("prepared-holder-{tag}"), argv.clone(), vec![]);
        let aid = fx.handoff.artifact_id.clone();
        fx.store
            .transact(|tx| {
                let mut row = run_row(&aid, EXECUTOR, INCARNATION, "prepared");
                row.detail = Some(raw_detail.to_string());
                row.updated_seq = tx.alloc_seq()?;
                tx.apply(&Effect::UpsertVerificationRun {
                    run: row,
                    expected_seq: 0,
                })
            })
            .unwrap();
        let QueryResult::Found { value: view, .. } = fx
            .store
            .transact(|tx| workloop_core::projection::capacity(tx))
            .unwrap()
        else {
            panic!("capacity view");
        };
        let entry = view
            .verification_queue
            .iter()
            .find(|e| e.artifact_id == aid)
            .expect("prepared holder entry");
        assert!(
            entry.slot_holder,
            "{tag}: an unproven prepare ledger is a fail-closed slot holder: {entry:?}"
        );
        assert_eq!(
            entry.wait_class, "in_service",
            "{tag}: an unproven ledger is never a queued waiter: {entry:?}"
        );
        assert_eq!(entry.queue_position, None);
        let _ = std::fs::remove_dir_all(&fx.root);

        // Orphan subject: recovery must take stop reconciliation and
        // mint RequestStop instead of settling lost without bound proof.
        let ofx = multi_fixture(&format!("orphan-{tag}"), &[1], argv.clone());
        let oaid = ofx.requests[0].artifact_id.clone();
        ofx.store
            .transact(|tx| {
                let mut row = run_row(&oaid, EXECUTOR, INCARNATION, "prepared");
                row.detail = Some(raw_detail.to_string());
                row.updated_seq = tx.alloc_seq()?;
                tx.apply(&Effect::UpsertVerificationRun {
                    run: row,
                    expected_seq: 0,
                })
            })
            .unwrap();
        let QueryResult::Found { value: view, .. } = ofx
            .store
            .transact(|tx| workloop_core::projection::capacity(tx))
            .unwrap()
        else {
            panic!("capacity view");
        };
        let entry = view
            .verification_queue
            .iter()
            .find(|e| e.artifact_id == oaid)
            .expect("orphan holder entry");
        assert!(
            entry.slot_holder,
            "{tag}: unproven ledger orphan is a fail-closed holder: {entry:?}"
        );
        assert_ne!(
            entry.wait_class, "queued",
            "{tag}: unproven ledger orphan is never a queued waiter: {entry:?}"
        );
        let (driver, factory) = ScriptedFactory::up(Vec::new());
        let remote = queue_remote(driver);
        let run = runs_for(&ofx.store, &oaid).pop().unwrap();
        remote_verify::recover_orphan_run(&ofx.store, &remote, run, NOW + 5).unwrap();
        let run = runs_for(&ofx.store, &oaid).pop().unwrap();
        assert_eq!(
            run.phase, "stopping",
            "{tag}: unproven prepare ledger takes stop reconciliation, never lost: {run:?}"
        );
        assert!(run.stop_intent, "{tag}: stop intent persisted: {run:?}");
        assert!(
            workloop_core::capacity::run_holds_execution_slot(&run),
            "{tag}: the unproven ledger keeps holding the endpoint slot"
        );
        assert_eq!(
            factory.sent().len(),
            1,
            "{tag}: the fail-closed path requests stop once"
        );
        assert_eq!(factory.sent()[0].operation_kind, OperationKind::RequestStop);
        let _ = std::fs::remove_dir_all(&ofx.root);
    }
}

/// Shadow verdict 324c31506218 FIND-044 / INV-028: prepared deadline
/// refusals after a verified `refused:limit_exceeded` admission admit no
/// writer, so they carry the durable never-started proof and never
/// consume `MAX_VERIFY_ATTEMPTS`; repeated slot-contention refusals
/// still allow a fresh attempt instead of stranding the requirement.
#[test]
fn prepared_limit_exceeded_deadline_refusals_free_the_attempt_bound() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("prepared-limit-exceeded-attempts", argv_set, vec![]);
    let aid = fixture.handoff.artifact_id.clone();
    let (driver, factory) = ScriptedFactory::up(vec![]);
    let remote = drive_with(&fixture, driver);
    let mut now = NOW;
    for _ in 0..=MAX_VERIFY_ATTEMPTS {
        factory.feed(vec![
            prepared(),
            json!({
                "status": "refused",
                "reason": "limit_exceeded",
                "diagnostic": "the endpoint's single execution slot is occupied"
            }),
        ]);
        drive_at(&fixture, &remote, now);
        let run = runs(&fixture).pop().expect("a run row exists");
        assert_eq!(run.phase, "prepared", "{run:?}");
        let detail: Value = serde_json::from_str(run.detail.as_deref().unwrap()).unwrap();
        assert_eq!(
            detail["start_admission_refused"],
            json!(true),
            "the verified transient refusal is recorded: {detail}"
        );
        drive_at(&fixture, &remote, run.deadline_unix_seconds);
        let refused = runs(&fixture).pop().expect("a run row exists");
        assert_eq!(refused.phase, "refused", "{refused:?}");
        let refused_detail: Value =
            serde_json::from_str(refused.detail.as_deref().unwrap()).unwrap();
        assert_eq!(
            refused_detail["refused_before_remote_start"],
            json!(true),
            "the prepared deadline guard writes durable never-started proof: {refused_detail}"
        );
        assert_eq!(
            refused_detail["note"],
            json!("verification deadline elapsed before the remote run started"),
            "the refusal names the never-started deadline: {refused_detail}"
        );
        assert!(
            refused.refused_before_remote_start(),
            "a limit_exceeded preparation refusal is never-started proof: {refused:?}"
        );
        now = refused.deadline_unix_seconds + 1;
    }
    // More than MAX_VERIFY_ATTEMPTS freed refusals deep, the drive still
    // mints a fresh attempt under its own identity instead of stranding
    // the requirement pending as exhausted.
    factory.feed(vec![prepared()]);
    drive_at(&fixture, &remote, now);
    let all = runs(&fixture);
    assert_eq!(
        all.len(),
        MAX_VERIFY_ATTEMPTS + 2,
        "freed slot-contention refusals never exhaust the bound: {all:?}"
    );
    let fresh = all.last().unwrap();
    assert_eq!(fresh.phase, "prepared", "{fresh:?}");
    assert_eq!(
        fresh.verification_id,
        format!("verify/{aid}/{}", all.len() - 1),
        "the identity ordinal still counts every row"
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// Shadow verdict 3660f19ad355 FIND-047 / INV-029: slot_utilization is
/// pooled over per-endpoint observation windows, the same endpoint scope
/// queue positions use, so retained overlapping service intervals from
/// different endpoints never report utilization above 1.
#[test]
fn slot_utilization_uses_per_endpoint_observation_windows() {
    let argv = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fx = multi_fixture("util-multi-endpoint", &[2], argv);
    fx.store
        .transact(|tx| {
            for (req, endpoint) in fx.requests.iter().zip(["executor-a", "executor-b"]) {
                let mut row = run_row(&req.artifact_id, endpoint, INCARNATION, "acknowledged");
                row.detail = Some(
                    json!({
                        "slot_acquired_unix_seconds": 1000,
                        "slot_released_unix_seconds": 1060,
                        "service_unix_seconds": 60,
                    })
                    .to_string(),
                );
                row.updated_seq = tx.alloc_seq()?;
                tx.apply(&Effect::UpsertVerificationRun {
                    run: row,
                    expected_seq: 0,
                })?;
            }
            Ok::<_, workloop_core::store::StoreError>(())
        })
        .unwrap();
    let QueryResult::Found { value: view, .. } = fx
        .store
        .transact(|tx| workloop_core::projection::capacity(tx))
        .unwrap()
    else {
        panic!("capacity view");
    };
    let metrics = &view.verification_metrics;
    assert_eq!(metrics.service_seconds_total, 120);
    assert_eq!(
        metrics.observation_window_seconds, 120,
        "each endpoint contributes its own slot observation window: {metrics:?}"
    );
    let utilization = metrics.slot_utilization.expect("utilization measured");
    assert!(
        (utilization - 1.0).abs() < 1e-9,
        "overlapping endpoints pool their own slot-time denominator: {utilization}"
    );
    let _ = std::fs::remove_dir_all(&fx.root);
}

/// Shadow verdict 3660f19ad355 FIND-048 / INV-030: a stale terminal
/// verdict rejected under the current binding is superseded immediately,
/// before the replacement run remains live, so it can never settle a Work
/// as proof while the fresh attempt is still in flight or wedged.
#[test]
fn stale_terminal_result_is_superseded_while_replacement_run_is_live() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("stale-superseded-live", argv_set.clone(), vec![]);
    seed_passing_result(&fixture, &argv_set);

    let mut drifted = fixture.seed.clone();
    drifted.verification_egress_hosts = vec!["api.example.com".into()];
    let (driver, _factory) = ScriptedFactory::up(vec![prepared()]);
    let remote = drive_with(&fixture, driver);
    remote_verify::drive(
        &fixture.store,
        &fixture.layout,
        &remote,
        &VerifySubject::Handoff(fixture.handoff.clone()),
        &VerifySpec::from(&drifted),
        &recorded(&fixture),
        NOW,
    )
    .unwrap();
    let run = runs(&fixture).pop().expect("replacement run");
    assert_eq!(
        run.phase, "prepared",
        "the replacement run is live: {run:?}"
    );
    let standing = result_for(&fixture, "verification_argv[0]").expect("standing row");
    assert_eq!(
        standing.result,
        VerificationOutcome::Inconclusive,
        "the stale Pass is no longer accepted proof while the retry is live: {standing:?}"
    );
    assert_eq!(
        standing.environment_digest,
        handoff::placement_bound_marker(EXECUTOR),
        "the stale Pass is superseded by the bounded marker: {standing:?}"
    );
    assert!(workloop_core::domain::is_bound_marker(
        &standing.environment_digest
    ));
    assert!(
        standing.output.contains("terminated unproven"),
        "the marker names the stale rejection: {standing:?}"
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// Shadow verdict 3660f19ad355 FIND-048 / INV-030 (early refusal path):
/// the deterministic-refusal probe returning Material::Refused mints no
/// replacement run, so the drive must still supersede the exact stale
/// terminal digest before returning instead of leaving the old Pass as
/// standing proof.
#[test]
fn stale_terminal_result_is_superseded_on_early_deterministic_refusal() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("stale-early-deterministic", argv_set.clone(), vec![]);
    let aid = fixture.handoff.artifact_id.clone();
    seed_passing_result(&fixture, &argv_set);
    fixture
        .store
        .transact(|tx| {
            let mut refused = run_row(&aid, EXECUTOR, INCARNATION, "refused");
            refused.verification_id = format!("verify/{aid}/1");
            refused.detail = Some(
                json!({
                    "deterministic_refusal": true,
                    "note": "prior deterministic refusal",
                    "op_counts": {"prepare": 1},
                })
                .to_string(),
            );
            refused.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: refused,
                expected_seq: 0,
            })
        })
        .unwrap();

    let mut drifted = fixture.seed.clone();
    drifted.verification_egress_hosts = vec!["api.example.com".into()];
    drifted.verification_writable_paths = vec!["out".into()];
    let (driver, factory) = ScriptedFactory::up(vec![]);
    let remote = drive_with(&fixture, driver);
    remote_verify::drive(
        &fixture.store,
        &fixture.layout,
        &remote,
        &VerifySubject::Handoff(fixture.handoff.clone()),
        &VerifySpec::from(&drifted),
        &recorded(&fixture),
        NOW,
    )
    .unwrap();
    assert!(
        factory.sent().is_empty(),
        "the early deterministic refusal mints no wire operation"
    );
    let standing = result_for(&fixture, "verification_argv[0]").expect("standing row");
    assert_eq!(
        standing.result,
        VerificationOutcome::Inconclusive,
        "the stale Pass is superseded even when the refusal probe mints no replacement run: {standing:?}"
    );
    assert_eq!(
        standing.environment_digest,
        handoff::placement_bound_marker(EXECUTOR),
        "the early refusal path writes the bounded stale marker: {standing:?}"
    );
    assert!(
        standing
            .output
            .contains("stale terminal verification evidence"),
        "the marker names the stale rejection: {standing:?}"
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// Pi round-7 FIND-050 / INV-030: the post-drive stale supersede must
/// target only the exact digest rejected at scan time. A concurrent
/// writer's different-digest terminal row stays untouched for the
/// guarded fresh-evidence transaction instead of being erased by the
/// still-live replacement run's stale marker.
#[test]
fn stale_terminal_result_supersede_preserves_concurrent_different_digest() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let fixture = fixture("stale-concurrent-digest", argv_set.clone(), vec![]);
    let aid = fixture.handoff.artifact_id.clone();
    seed_passing_result(&fixture, &argv_set);

    let mut drifted = fixture.seed.clone();
    drifted.verification_egress_hosts = vec!["api.example.com".into()];
    // The pass scans a stale Pass snapshot, while the current store row
    // is a different-digest terminal Fail committed concurrently.
    let snapshot = recorded(&fixture);
    let concurrent_digest = "c".repeat(64);
    fixture
        .store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            let id = tx.alloc_id("verify")?;
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id,
                    artifact_id: aid.clone(),
                    requirement: "verification_argv[0]".into(),
                    argv: argv_set[0].clone(),
                    produced: fixture.produced.clone(),
                    environment_digest: concurrent_digest.clone(),
                    result: VerificationOutcome::Fail,
                    output: "concurrent fail".into(),
                    recorded_seq: seq,
                },
            })
        })
        .unwrap();
    let (driver, _factory) = ScriptedFactory::up(vec![prepared()]);
    let remote = drive_with(&fixture, driver);
    remote_verify::drive(
        &fixture.store,
        &fixture.layout,
        &remote,
        &VerifySubject::Handoff(fixture.handoff.clone()),
        &VerifySpec::from(&drifted),
        &snapshot,
        NOW,
    )
    .unwrap();
    let run = runs(&fixture).pop().expect("replacement run");
    assert_eq!(
        run.phase, "prepared",
        "the replacement run stays live: {run:?}"
    );
    let standing = result_for(&fixture, "verification_argv[0]").expect("standing row");
    assert_eq!(
        standing.result,
        VerificationOutcome::Fail,
        "the concurrent different-digest terminal row is not overwritten: {standing:?}"
    );
    assert_eq!(
        standing.environment_digest, concurrent_digest,
        "only the exact rejected digest is eligible for stale supersede: {standing:?}"
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// Shadow verdict 147af9af4c15 FIND-052 / INV-031: a local verification
/// result from before remote placement was pinned has no verification_runs
/// row because the local runner never creates one. Wiring a remote drive
/// must preserve that Pass/Fail under the #506 preservation contract, not
/// classify it stale and supersede it.
#[test]
fn legacy_local_terminal_result_is_preserved_with_remote_drive_wired() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    for (tag, outcome) in [
        ("pass", VerificationOutcome::Pass),
        ("fail", VerificationOutcome::Fail),
    ] {
        let fixture = fixture(&format!("legacy-local-{tag}"), argv_set.clone(), vec![]);
        let aid = fixture.handoff.artifact_id.clone();
        let local_digest = workloop_core::domain::hygiene_verification_env_digest(
            &argv_set[0],
            &fixture.produced,
            &artifact_ref(&aid),
        );
        fixture
            .store
            .transact(|tx| {
                let seq = tx.alloc_seq()?;
                let id = tx.alloc_id("verify")?;
                tx.apply(&Effect::InsertVerificationResult {
                    result: VerificationResult {
                        id,
                        artifact_id: aid.clone(),
                        requirement: "verification_argv[0]".into(),
                        argv: argv_set[0].clone(),
                        produced: fixture.produced.clone(),
                        environment_digest: local_digest.clone(),
                        result: outcome.clone(),
                        output: format!("pre-pin local {tag}"),
                        recorded_seq: seq,
                    },
                })
            })
            .unwrap();
        let (driver, factory) = ScriptedFactory::up(vec![]);
        let remote = drive_with(&fixture, driver);
        drive_at(&fixture, &remote, NOW);
        assert!(
            runs(&fixture).is_empty(),
            "{tag}: no remote attempt mints for preserved local evidence"
        );
        assert!(
            factory.sent().is_empty() && factory.opens() == 0,
            "{tag}: no remote session/operation is opened"
        );
        let standing = result_for(&fixture, "verification_argv[0]").expect("standing row");
        assert_eq!(standing.result, outcome, "{tag}: {standing:?}");
        assert_eq!(
            standing.environment_digest, local_digest,
            "{tag}: the local digest is preserved, never replaced by a marker: {standing:?}"
        );
        assert!(
            !workloop_core::domain::is_bound_marker(&standing.environment_digest),
            "{tag}: preserved local evidence is not a bound marker: {standing:?}"
        );
        let _ = std::fs::remove_dir_all(&fixture.root);
    }
}

/// Shadow verdict 147af9af4c15 FIND-053 / INV-032: a mint/staging error
/// returning through `mint_run(...)?` must not bypass the stale-terminal
/// supersede for the exact rejected digest; the stale Pass/Fail cannot
/// stay standing proof just because the replacement mint failed.
#[test]
fn stale_terminal_result_is_superseded_when_mint_faults() {
    let argv_set = vec![vec!["cargo".to_string(), "test".to_string()]];
    let mut fixture = fixture("stale-mint-fault", argv_set.clone(), vec![]);
    seed_passing_result(&fixture, &argv_set);
    let mut drifted = fixture.seed.clone();
    drifted.verification_egress_hosts = vec!["api.example.com".into()];
    let blocker = fixture.root.join("out-blocker");
    std::fs::write(&blocker, "not a directory").unwrap();
    fixture.layout.out_root = blocker;
    let (driver, factory) = ScriptedFactory::up(vec![]);
    let remote = drive_with(&fixture, driver);
    let err = remote_verify::drive(
        &fixture.store,
        &fixture.layout,
        &remote,
        &VerifySubject::Handoff(fixture.handoff.clone()),
        &VerifySpec::from(&drifted),
        &recorded(&fixture),
        NOW,
    )
    .expect_err("mint staging fails under the blocked out root");
    assert!(
        matches!(err, workloop_exec::handoff::HandoffError::Io(_)),
        "the mint failure is the expected staging IO error: {err:?}"
    );
    assert_eq!(
        runs(&fixture).len(),
        1,
        "the faulted mint writes no replacement run row"
    );
    assert!(factory.sent().is_empty(), "no wire operation is issued");
    let standing = result_for(&fixture, "verification_argv[0]").expect("standing row");
    assert_eq!(
        standing.result,
        VerificationOutcome::Inconclusive,
        "the stale Pass is superseded even when the mint faults: {standing:?}"
    );
    assert_eq!(
        standing.environment_digest,
        handoff::placement_bound_marker(EXECUTOR),
        "the stale Pass is replaced by the bounded marker: {standing:?}"
    );
    assert!(
        standing
            .output
            .contains("stale terminal verification evidence"),
        "the marker names the stale rejection: {standing:?}"
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// Shadow verdict 147af9af4c15 FIND-052 / INV-031 (multi-argv partial
/// legacy state): a pinned local Pass for one requirement stays settled
/// while a sibling requirement starts a remote run, instead of becoming
/// stale once the artifact has a verification_run row.
#[test]
fn partial_legacy_local_result_survives_sibling_remote_run() {
    let argv_set = vec![
        vec!["cargo".to_string(), "test".to_string()],
        vec!["cargo".to_string(), "clippy".to_string()],
    ];
    let fixture = fixture("legacy-local-partial", argv_set.clone(), vec![]);
    let aid = fixture.handoff.artifact_id.clone();
    let local_digest = workloop_core::domain::hygiene_verification_env_digest(
        &argv_set[0],
        &fixture.produced,
        &artifact_ref(&aid),
    );
    fixture
        .store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            let id = tx.alloc_id("verify")?;
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id,
                    artifact_id: aid.clone(),
                    requirement: "verification_argv[0]".into(),
                    argv: argv_set[0].clone(),
                    produced: fixture.produced.clone(),
                    environment_digest: local_digest.clone(),
                    result: VerificationOutcome::Pass,
                    output: "pre-pin local pass".into(),
                    recorded_seq: seq,
                },
            })?;
            let env_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertArtifactVerifyEnv {
                env: ArtifactVerifyEnv {
                    artifact_id: aid.clone(),
                    requirement: "verification_argv[0]".into(),
                    environment_key: "local-environment-key".into(),
                    recorded_seq: env_seq,
                },
            })
        })
        .unwrap();
    let (driver, _factory) = ScriptedFactory::up(vec![]);
    let remote = drive_with(&fixture, driver);
    drive_at(&fixture, &remote, NOW);
    assert_eq!(
        runs(&fixture).len(),
        1,
        "the missing sibling requirement mints one remote run"
    );
    let standing = result_for(&fixture, "verification_argv[0]").expect("standing row");
    assert_eq!(standing.result, VerificationOutcome::Pass);
    assert_eq!(
        standing.environment_digest, local_digest,
        "the pinned local Pass stays settled while the sibling remote run exists"
    );
    // A second pass with the remote run still present must not classify
    // the pinned local row as stale and supersede it.
    drive_at(&fixture, &remote, NOW + 1);
    let standing = result_for(&fixture, "verification_argv[0]").expect("standing row");
    assert_eq!(standing.result, VerificationOutcome::Pass);
    assert_eq!(standing.environment_digest, local_digest);
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// Pi round-8 FIND-055 / INV-031: a stale REMOTE terminal row must not
/// be preserved as legacy local evidence just because another parsed
/// collected run exists or a pin row exists; only a digest matching the
/// local hygiene environment (or a subject with no remote runs) is local.
#[test]
fn stale_remote_terminal_result_with_parsed_sibling_run_is_superseded() {
    let argv_set = vec![
        vec!["cargo".to_string(), "test".to_string()],
        vec!["cargo".to_string(), "clippy".to_string()],
    ];
    let fixture = fixture("stale-remote-sibling-parsed", argv_set.clone(), vec![]);
    let aid = fixture.handoff.artifact_id.clone();
    let verification_id = format!("verify/{aid}");
    let parsed_evidence =
        verify_result(&verification_id, &aid, &fixture.produced, &argv_set, "pass");
    fixture
        .store
        .transact(|tx| {
            let mut run = run_row(&aid, EXECUTOR, INCARNATION, "acknowledged");
            run.collection_body = Some(parsed_evidence);
            run.collection_digest = Some("d".repeat(64));
            run.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run,
                expected_seq: 0,
            })?;
            let seq = tx.alloc_seq()?;
            let id = tx.alloc_id("verify")?;
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id,
                    artifact_id: aid.clone(),
                    requirement: "verification_argv[0]".into(),
                    argv: argv_set[0].clone(),
                    produced: fixture.produced.clone(),
                    environment_digest: "remote-stale-env".into(),
                    result: VerificationOutcome::Pass,
                    output: "stale remote pass".into(),
                    recorded_seq: seq,
                },
            })
        })
        .unwrap();
    let (driver, _factory) = ScriptedFactory::up(vec![]);
    let remote = drive_with(&fixture, driver);
    drive_at(&fixture, &remote, NOW);
    let standing = result_for(&fixture, "verification_argv[0]").expect("standing row");
    assert_eq!(
        standing.result,
        VerificationOutcome::Inconclusive,
        "remote stale Pass is not misclassified local despite parsed sibling evidence: {standing:?}"
    );
    assert_eq!(
        standing.environment_digest,
        handoff::placement_bound_marker(EXECUTOR),
        "remote stale Pass is superseded by the bounded marker: {standing:?}"
    );
    assert!(
        standing
            .output
            .contains("stale terminal verification evidence"),
        "{standing:?}"
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// Pi round-8 FIND-055 sibling case / INV-031: an unpinned legacy local
/// Pass (recognized by its hygiene digest) stays settled even when a
/// sibling remote run exists but has not yet collected parseable evidence.
#[test]
fn unpinned_legacy_local_result_survives_sibling_prepared_run() {
    let argv_set = vec![
        vec!["cargo".to_string(), "test".to_string()],
        vec!["cargo".to_string(), "clippy".to_string()],
    ];
    let fixture = fixture("legacy-local-unpinned-partial", argv_set.clone(), vec![]);
    let aid = fixture.handoff.artifact_id.clone();
    let local_digest = workloop_core::domain::hygiene_verification_env_digest(
        &argv_set[0],
        &fixture.produced,
        &artifact_ref(&aid),
    );
    fixture
        .store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            let id = tx.alloc_id("verify")?;
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id,
                    artifact_id: aid.clone(),
                    requirement: "verification_argv[0]".into(),
                    argv: argv_set[0].clone(),
                    produced: fixture.produced.clone(),
                    environment_digest: local_digest.clone(),
                    result: VerificationOutcome::Pass,
                    output: "unpinned pre-pin local pass".into(),
                    recorded_seq: seq,
                },
            })?;
            let mut run = run_row(&aid, EXECUTOR, INCARNATION, "prepared");
            run.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run,
                expected_seq: 0,
            })
        })
        .unwrap();
    let (driver, _factory) = ScriptedFactory::up(vec![]);
    let remote = drive_with(&fixture, driver);
    drive_at(&fixture, &remote, NOW);
    let standing = result_for(&fixture, "verification_argv[0]").expect("standing row");
    assert_eq!(standing.result, VerificationOutcome::Pass);
    assert_eq!(
        standing.environment_digest, local_digest,
        "the local hygiene digest stays settled with a sibling prepared run"
    );
    let _ = std::fs::remove_dir_all(&fixture.root);
}

/// Seed one pre-pin local Pass for `verification_argv[0]` under the
/// exact local hygiene environment digest (#506 preservation contract).
fn seed_legacy_local_pass(fixture: &Fixture, argv: &[String]) -> String {
    let aid = fixture.handoff.artifact_id.clone();
    let local_digest = workloop_core::domain::hygiene_verification_env_digest(
        argv,
        &fixture.produced,
        &artifact_ref(&aid),
    );
    fixture
        .store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            let id = tx.alloc_id("verify")?;
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id,
                    artifact_id: aid.clone(),
                    requirement: "verification_argv[0]".into(),
                    argv: argv.to_vec(),
                    produced: fixture.produced.clone(),
                    environment_digest: local_digest.clone(),
                    result: VerificationOutcome::Pass,
                    output: "pre-pin local pass".into(),
                    recorded_seq: seq,
                },
            })
        })
        .unwrap();
    local_digest
}

/// Shadow verdict 4ee0a20de92b FIND-058 / INV-033: a legacy pre-pin
/// local Pass is recognized as preserved on the guarded stale-supersede
/// paths too, not only in the drive scan — a sibling unresolved
/// requirement's deferral or terminal refusal marker must not overwrite
/// it.
#[test]
fn legacy_local_result_survives_sibling_deferral_and_refusal_markers() {
    let argv_set = vec![
        vec!["cargo".to_string(), "test".to_string()],
        vec!["cargo".to_string(), "clippy".to_string()],
    ];
    // Session unavailable -> record_deferral marker for the sibling.
    let fx = mk_fixture("legacy-local-sibling-deferral", argv_set.clone(), vec![]);
    let local_digest = seed_legacy_local_pass(&fx, &argv_set[0]);
    let (driver, factory) = ScriptedFactory::down();
    let remote = drive_with(&fx, driver);
    drive_at(&fx, &remote, NOW);
    assert!(factory.sent().is_empty());
    let local = result_for(&fx, "verification_argv[0]").expect("local row");
    assert_eq!(
        local.result,
        VerificationOutcome::Pass,
        "sibling deferral must not overwrite the local Pass: {local:?}"
    );
    assert_eq!(local.environment_digest, local_digest);
    let sibling = result_for(&fx, "verification_argv[1]").expect("sibling marker");
    assert_eq!(sibling.result, VerificationOutcome::Inconclusive);
    assert_eq!(
        sibling.environment_digest,
        workloop_core::domain::deferred_bound_marker("session_unavailable", EXECUTOR)
    );
    let _ = std::fs::remove_dir_all(&fx.root);

    // Deterministic terminal refusal of the sibling's oversized argv ->
    // record_terminal_inconclusive over every requirement.
    let argv_set = vec![
        vec!["cargo".to_string(), "test".to_string()],
        vec!["x".repeat(4097)],
    ];
    let fx = mk_fixture("legacy-local-sibling-refusal", argv_set.clone(), vec![]);
    let local_digest = seed_legacy_local_pass(&fx, &argv_set[0]);
    let (driver, _factory) = ScriptedFactory::up(vec![]);
    let remote = drive_with(&fx, driver);
    drive_at(&fx, &remote, NOW);
    let run = runs(&fx).pop().expect("terminal run row");
    assert_eq!(run.phase, "refused");
    let local = result_for(&fx, "verification_argv[0]").expect("local row");
    assert_eq!(
        local.result,
        VerificationOutcome::Pass,
        "sibling terminal refusal marker must not overwrite the local Pass: {local:?}"
    );
    assert_eq!(local.environment_digest, local_digest);
    let sibling = result_for(&fx, "verification_argv[1]").expect("sibling marker");
    assert_eq!(sibling.result, VerificationOutcome::Inconclusive);
    assert_eq!(
        sibling.environment_digest,
        handoff::placement_bound_marker(EXECUTOR)
    );
    let _ = std::fs::remove_dir_all(&fx.root);
}

/// Shadow verdict 4ee0a20de92b FIND-058 / INV-033 (record_evidence
/// path): fresh collected remote evidence for a sibling requirement
/// must not stale-supersede a legacy pre-pin local Pass, even when the
/// remote evidence reports the local requirement `unavailable`.
#[test]
fn legacy_local_result_survives_sibling_collected_evidence() {
    let argv_set = vec![
        vec!["cargo".to_string(), "test".to_string()],
        vec!["cargo".to_string(), "clippy".to_string()],
    ];
    let fx = mk_fixture("legacy-local-sibling-collected", argv_set.clone(), vec![]);
    let local_digest = seed_legacy_local_pass(&fx, &argv_set[0]);
    let aid = fx.handoff.artifact_id.clone();
    let verification_id = format!("verify/{aid}");
    let mut parsed = VerifyResultV1::parse(
        &verify_result(&verification_id, &aid, &fx.produced, &argv_set, "pass"),
        workloop_core::executor::MAX_VERIFY_COMMANDS as u64,
    )
    .unwrap();
    parsed.results[0].outcome = "unavailable".into();
    parsed.results[0].detail = "verifier spawn failed".into();
    parsed.result_set_digest = verify_result_set_digest(&parsed.results).unwrap();
    let body = parsed.to_canonical_bytes().unwrap();
    fx.store
        .transact(|tx| {
            let mut row = run_row(&aid, EXECUTOR, INCARNATION, "collected");
            row.verification_id = verification_id.clone();
            row.collection_body = Some(body.clone());
            row.collection_digest = Some("d".repeat(64));
            row.deadline_unix_seconds = NOW + 3600;
            row.detail = Some(
                json!({
                    "limits": limits(),
                    "queue_seq": fx.handoff.recorded_seq,
                    "queued_unix_seconds": NOW - 10,
                    "ready_unix_seconds": NOW - 10,
                    "slot_acquired_unix_seconds": NOW - 10,
                    "slot_released_unix_seconds": NOW - 5,
                    "op_counts": {"prepare": 1, "start": 1, "collect": 1},
                    "stop_receipt": "d".repeat(64),
                    "collection_id": "col-local-sibling",
                    "subject_produced": fx.produced,
                    "subject_argv_digests": [
                        workloop_core::executor::verify_argv_digest(&argv_set[0]).unwrap(),
                        workloop_core::executor::verify_argv_digest(&argv_set[1]).unwrap(),
                    ],
                })
                .to_string(),
            );
            row.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })
        })
        .unwrap();
    let (driver, _factory) = ScriptedFactory::up(vec![acknowledged()]);
    let remote = drive_with(&fx, driver);
    drive_at(&fx, &remote, NOW);
    let local = result_for(&fx, "verification_argv[0]").expect("local row");
    assert_eq!(
        local.result,
        VerificationOutcome::Pass,
        "collected sibling evidence must not overwrite the local Pass: {local:?}"
    );
    assert_eq!(local.environment_digest, local_digest);
    let sibling = result_for(&fx, "verification_argv[1]").expect("sibling row");
    assert_eq!(
        sibling.result,
        VerificationOutcome::Pass,
        "fresh remote evidence for the sibling still lands: {sibling:?}"
    );
    assert_eq!(runs(&fx).pop().unwrap().phase, "acknowledged");
    let _ = std::fs::remove_dir_all(&fx.root);
}

/// Shadow verdict 4ee0a20de92b FIND-058 / INV-033 (contradicting fresh
/// evidence contract): a legacy pre-pin local Pass stays non-stale, so
/// a fresh remote Fail for the *same* requirement reaches the ordinary
/// guarded rules and contests the slot (bounded conflict marker),
/// rather than being silently discarded as stale or leaving the local
/// Pass standing as proof.
#[test]
fn legacy_local_pass_contests_contradicting_fresh_remote_fail() {
    let argv_set = vec![
        vec!["cargo".to_string(), "test".to_string()],
        vec!["cargo".to_string(), "clippy".to_string()],
    ];
    let fx = mk_fixture("legacy-local-contradict", argv_set.clone(), vec![]);
    let local_digest = seed_legacy_local_pass(&fx, &argv_set[0]);
    let aid = fx.handoff.artifact_id.clone();
    let verification_id = format!("verify/{aid}");
    let body = verify_result(&verification_id, &aid, &fx.produced, &argv_set, "fail");
    fx.store
        .transact(|tx| {
            let mut row = run_row(&aid, EXECUTOR, INCARNATION, "collected");
            row.verification_id = verification_id.clone();
            row.collection_body = Some(body.clone());
            row.collection_digest = Some("d".repeat(64));
            row.deadline_unix_seconds = NOW + 3600;
            row.detail = Some(
                json!({
                    "limits": limits(),
                    "queue_seq": fx.handoff.recorded_seq,
                    "queued_unix_seconds": NOW - 10,
                    "ready_unix_seconds": NOW - 10,
                    "slot_acquired_unix_seconds": NOW - 10,
                    "slot_released_unix_seconds": NOW - 5,
                    "op_counts": {"prepare": 1, "start": 1, "collect": 1},
                    "stop_receipt": "d".repeat(64),
                    "collection_id": "col-local-contradict",
                    "subject_produced": fx.produced,
                    "subject_argv_digests": [
                        workloop_core::executor::verify_argv_digest(&argv_set[0]).unwrap(),
                        workloop_core::executor::verify_argv_digest(&argv_set[1]).unwrap(),
                    ],
                })
                .to_string(),
            );
            row.updated_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: row,
                expected_seq: 0,
            })
        })
        .unwrap();
    let (driver, _factory) = ScriptedFactory::up(vec![acknowledged()]);
    let remote = drive_with(&fx, driver);
    drive_at(&fx, &remote, NOW);
    let local = result_for(&fx, "verification_argv[0]").expect("standing row");
    assert_eq!(
        local.result,
        VerificationOutcome::Inconclusive,
        "a contradicting fresh remote Fail contests the local Pass instead of leaving it as proof: {local:?}"
    );
    assert!(
        workloop_core::domain::is_conflict_bound_marker(&local.environment_digest),
        "the contested slot carries the sticky conflict marker, not the old local digest {local_digest}: {local:?}"
    );
    let sibling = result_for(&fx, "verification_argv[1]").expect("sibling row");
    assert_eq!(sibling.result, VerificationOutcome::Fail);
    let _ = std::fs::remove_dir_all(&fx.root);
}
