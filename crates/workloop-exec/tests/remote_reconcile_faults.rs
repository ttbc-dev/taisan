//! Remote lifecycle reconciliation fault matrix (#378,
//! `docs/executor-transport-contract.md` §14): the coordinator-side
//! reconcile driver proven against a scripted `RemoteTransport` —
//! coordinator crash between commit and send, lost start answers,
//! endpoint re-incarnation, transport partitions, ignored signals,
//! conflicting replay, and ledger corruption. No live deployment and
//! no spawned process: every scenario is durable rows plus a scripted
//! transport, which is exactly the boundary the contract draws.

use std::collections::{BTreeSet, VecDeque};
use std::path::PathBuf;

use serde_json::{Value, json};
use workloop_core::command::{CommandBody, CommandDecision, CommandEffect, CommandRequest};
use workloop_core::domain::*;
use workloop_core::executor::{
    EXECUTOR_PROTOCOL_V1, ExecutorBinding, ExecutorBindingFields, ExecutorCommandV1,
    ExecutorIdentity, ExecutorLimits, ExecutorOperation, ExecutorReceiptV1, ExecutorReconcile,
    OperationKind,
};
use workloop_core::identity::*;
use workloop_core::lifecycle_evidence::{
    InvocationLifecycle, LifecycleMilestoneKind, LifecycleObserver, LifecyclePhase,
};
use workloop_core::observation::{
    DeliveryId, DeliveryScope, Observation, ObservationFact, RemoteFenceClass,
};
use workloop_core::store::{Effect, Store};
use workloop_core::work::{HostTemplate, WorkloopConfig, handle_command};
use workloop_exec::remote_reconcile::{
    CredentialDeliveryOutcome, RemoteTransport, StartOutcome, TransportError, ensure_started,
    reconcile_once,
};
use workloop_exec::supervisor::{
    PosixProcessControl, Supervisor, UNIDENTIFIED_LAUNCH_ABSENT_SECONDS,
};
use workloop_store::sqlite::SqliteStore;

const NOW: i64 = 1_700_000_000;
const INCARNATION: &str = "boot-1";

fn tmp_root(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "workloop-reconcile-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn config() -> WorkloopConfig {
    let repository = RepositoryRef {
        host: HostInstanceId::trusted("fixture"),
        repository: RepositoryId::trusted("repo"),
    };
    WorkloopConfig {
        host: HostTemplate {
            adapter: AdapterId::trusted("fixture"),
            repository: repository.clone(),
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
        placement: Ok(workloop_core::placement::PlacementPolicy::default()),
        reviewer: workloop_core::stage::Reviewer::Both,
        review_arm_revisit_seconds: 3600,
        review_arm_debounce_seconds: 300,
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
        // Backoff of zero keeps the bounded-retry tests on consecutive
        // passes; the held-by-backoff case seeds its own cursor.
        policy: WorkPolicy {
            transport_max_retries: 3,
            transport_backoff_seconds: vec![0],
            ..WorkPolicy::default()
        },
    }
}

// ---------------------------------------------------------------------
// Durable-row fixtures
// ---------------------------------------------------------------------

/// The durable identities of one seeded remote request.
struct Seeded {
    request_id: String,
    invocation_id: String,
    work_id: WorkId,
    execution_id: ExecutionId,
    request_digest: String,
}

/// Work + execution (queued) + request + running invocation + binding
/// — the re-adoption set a coordinator restart replays against.
fn seed(store: &SqliteStore, tag: &str, incarnation: &str) -> Seeded {
    seed_shaped(store, tag, incarnation, true)
}

/// Work + execution (queued) + request + binding — the
/// admission-deferral set: a bound request dispatch has not yet
/// launched, so no Invocation row exists.
fn seed_pending(store: &SqliteStore, tag: &str, incarnation: &str) -> Seeded {
    seed_shaped(store, tag, incarnation, false)
}

fn seed_shaped(store: &SqliteStore, tag: &str, incarnation: &str, launch: bool) -> Seeded {
    let (work_id, execution_id) = match handle_command(
        store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "op".into(),
            },
            origin: Origin("reconcile-faults".into()),
            idempotency_key: format!("remote-reconcile-{tag}"),
            body: CommandBody::Submit {
                intent: "remote work".into(),
                sources: vec![],
                constraints: vec![],
                verification_argv: vec![],
                verification_writable_paths: vec![],
            },
        },
        NOW,
    )
    .unwrap()
    {
        CommandDecision::Accepted {
            work_id: Some(work_id),
            effect:
                CommandEffect::WorkCreated { execution_id }
                | CommandEffect::ExecutionCreated { execution_id },
            ..
        } => (work_id, execution_id),
        other => panic!("expected accepted submit, got {other:?}"),
    };
    let request_id = format!("{}:inv:0", execution_id.0);
    let invocation_id = store.transact(|tx| tx.alloc_id("inv")).unwrap();
    let request_digest = "a".repeat(64);
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertRequest {
                request: InvocationRequest {
                    resume_note: None,
                    request_id: request_id.clone(),
                    work_id: work_id.clone(),
                    execution_id: execution_id.clone(),
                    role: InvocationRole::Coding,
                    spec_revision: 1,
                    payload: json!({}),
                    adapter_binding: None,
                    placement: None,
                },
            })?;
            if launch {
                tx.apply(&Effect::InsertInvocation {
                    invocation: Invocation {
                        id: InvocationId(invocation_id.clone()),
                        request_id: request_id.clone(),
                        execution_id: execution_id.clone(),
                        role: InvocationRole::Coding,
                        state: InvocationState::Running,
                        process_identity: None,
                        required_artifacts: vec![],
                        evidence_refs: vec![],
                        descendants: vec![],
                    },
                })?;
            }
            tx.apply(&Effect::InsertExecutorBinding {
                binding: ExecutorBinding::new(ExecutorBindingFields {
                    installation_id: "install-a".into(),
                    endpoint_id: "executor-a".into(),
                    endpoint_identity_digest: "e".repeat(64),
                    bound_incarnation_id: incarnation.into(),
                    protocol_version: EXECUTOR_PROTOCOL_V1.into(),
                    capabilities_digest: "c".repeat(64),
                    launch_config_digest: "d".repeat(64),
                    request_id: request_id.clone(),
                    invocation_id: invocation_id.clone(),
                    request_digest: request_digest.clone(),
                    deadline_unix_ms: (NOW + 3600) * 1000,
                    limits: ExecutorLimits {
                        max_input_bytes: 64 * 1024 * 1024,
                        max_output_bytes: 64 * 1024 * 1024,
                        max_item_count: 32,
                        operation_timeout_ms: 3_600_000,
                    },
                })
                .unwrap(),
            })?;
            Ok(())
        })
        .unwrap();
    Seeded {
        request_id,
        invocation_id,
        work_id,
        execution_id,
        request_digest,
    }
}

fn set_exec_state(store: &SqliteStore, seeded: &Seeded, to: ExecutionState) {
    let mut execution = store
        .transact(|tx| tx.execution(&seeded.execution_id))
        .unwrap()
        .unwrap();
    let expected = execution.state.clone();
    execution.state = to;
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: expected,
            })
        })
        .unwrap();
}

// ---------------------------------------------------------------------
// Command/receipt fixtures
// ---------------------------------------------------------------------

fn identity(seeded: &Seeded) -> ExecutorIdentity {
    ExecutorIdentity {
        installation_id: "install-a".into(),
        endpoint_id: "executor-a".into(),
        endpoint_identity_digest: "e".repeat(64),
        bound_incarnation_id: INCARNATION.into(),
        request_id: seeded.request_id.clone(),
        invocation_id: seeded.invocation_id.clone(),
        request_digest: seeded.request_digest.clone(),
    }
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

/// Commit a command to the operation ledger — the persist-half of
/// persist-before-send.
fn record_command(
    store: &SqliteStore,
    seeded: &Seeded,
    kind: OperationKind,
    ordinal: usize,
    payload: Value,
) -> ExecutorCommandV1 {
    let command = ExecutorCommandV1::new(
        identity(seeded),
        format!("{}:{}:{}", seeded.request_id, kind.as_str(), ordinal),
        kind,
        payload,
    )
    .unwrap();
    store
        .transact(|tx| {
            tx.apply(&Effect::RecordExecutorCommand {
                operation: ExecutorOperation::new(&command).unwrap(),
            })
        })
        .unwrap();
    command
}

/// Attach a receipt to its recorded command — the endpoint's answer,
/// durable.
fn attach_receipt(
    store: &SqliteStore,
    command: &ExecutorCommandV1,
    responder_incarnation: &str,
    result: Value,
) -> ExecutorReceiptV1 {
    let receipt = ExecutorReceiptV1::new(
        command_identity(command),
        responder_incarnation,
        command.operation_id.clone(),
        command.operation_kind,
        command.payload_digest.clone(),
        command.command_digest.clone(),
        result,
    )
    .unwrap();
    store
        .transact(|tx| {
            tx.apply(&Effect::RecordExecutorReceipt {
                request_id: command.request_id.clone(),
                operation_id: command.operation_id.clone(),
                receipt_body: receipt.to_canonical_bytes().unwrap(),
            })
        })
        .unwrap();
    receipt
}

fn seeded_start(store: &SqliteStore, seeded: &Seeded, result: Option<Value>) -> ExecutorCommandV1 {
    let command = record_command(store, seeded, OperationKind::Start, 1, json!({}));
    if let Some(result) = result {
        attach_receipt(store, &command, INCARNATION, result);
    }
    command
}

/// A recorded live writer: `start` answered `started`.
fn live_writer(store: &SqliteStore, seeded: &Seeded) {
    seeded_start(
        store,
        seeded,
        Some(json!({
            "status": "started",
            "process": {"evidence_ref": "ev-1", "identity_digest": "f".repeat(64)}
        })),
    );
}

fn prepared(store: &SqliteStore, seeded: &Seeded) {
    let command = record_command(store, seeded, OperationKind::Prepare, 1, json!({}));
    attach_receipt(
        store,
        &command,
        INCARNATION,
        json!({"status": "prepared", "prepared_id": "prep-1"}),
    );
}

// ---------------------------------------------------------------------
// The scripted transport
// ---------------------------------------------------------------------

enum Step {
    /// Answer the issued command with this result value — the fake
    /// builds the receipt from the command's own identity, as the
    /// endpoint does. A script that runs out of answers faults: an
    /// exhausted script is a transport that stopped answering.
    Answer(Value),
}

struct FakeTransport {
    responder_incarnation: String,
    script: VecDeque<Step>,
    /// Every command that reached the wire — the verbatim-replay and
    /// persist-before-send assertions read it.
    sent: Vec<ExecutorCommandV1>,
}

impl FakeTransport {
    fn new(incarnation: &str, script: Vec<Step>) -> Self {
        Self {
            responder_incarnation: incarnation.into(),
            script: script.into(),
            sent: Vec::new(),
        }
    }
}

impl RemoteTransport for FakeTransport {
    fn session_incarnation(&self) -> &str {
        &self.responder_incarnation
    }

    fn protocol_version(&self) -> &str {
        EXECUTOR_PROTOCOL_V1
    }

    fn capabilities(&self) -> &[String] {
        &[]
    }

    fn issue_recorded(
        &mut self,
        command: &ExecutorCommandV1,
    ) -> Result<ExecutorReceiptV1, TransportError> {
        self.sent.push(command.clone());
        match self.script.pop_front() {
            Some(Step::Answer(result)) => ExecutorReceiptV1::new(
                command_identity(command),
                self.responder_incarnation.clone(),
                command.operation_id.clone(),
                command.operation_kind,
                command.payload_digest.clone(),
                command.command_digest.clone(),
                result,
            )
            .map_err(|e| TransportError {
                detail: format!("scripted receipt cannot seal: {e}"),
            }),
            _ => Err(TransportError {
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
// Result builders
// ---------------------------------------------------------------------

fn running() -> Value {
    json!({
        "status": "running",
        "sequence": 1,
        "process": {"evidence_ref": "ev-1", "identity_digest": "f".repeat(64)},
    })
}

fn running_lifecycle(seeded: &Seeded) -> InvocationLifecycle {
    let mut lifecycle = InvocationLifecycle::prepared(
        LifecycleObserver::Executor {
            endpoint_id: "executor-a".into(),
            incarnation_id: INCARNATION.into(),
        },
        seeded.request_id.clone(),
        seeded.invocation_id.clone(),
        Some(seeded.execution_id.0.clone()),
        Some(seeded.work_id.0.clone()),
        Some(InvocationRole::Coding),
        "worker",
        Some(INCARNATION.into()),
        true,
        NOW,
    );
    lifecycle.set_phase(LifecyclePhase::Running);
    lifecycle.record_milestone(LifecycleMilestoneKind::RunningObserved, NOW, None);
    lifecycle.process = Some(workloop_core::lifecycle_evidence::LifecycleProcess {
        evidence_ref: Some("ev-1".into()),
        leader_pid: Some(41),
        leader_started_at: Some("start-41".into()),
        leader_pgid: Some(41),
        identity_digest: Some("f".repeat(64)),
        descendant_count: 0,
    });
    lifecycle
}

fn lifecycle_observations(store: &SqliteStore, seeded: &Seeded) -> Vec<InvocationLifecycle> {
    store
        .transact(|tx| tx.observations_for_execution(&seeded.execution_id))
        .unwrap()
        .into_iter()
        .filter_map(|o| match o.fact {
            ObservationFact::InvocationLifecycle { evidence } => Some(*evidence),
            _ => None,
        })
        .collect()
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

fn unknown(reason: &str) -> Value {
    json!({"status": "unknown", "reason": reason})
}

fn refused(reason: &str) -> Value {
    json!({"status": "refused", "reason": reason})
}

// ---------------------------------------------------------------------
// Store readers
// ---------------------------------------------------------------------

fn ops(store: &SqliteStore, request_id: &str) -> Vec<ExecutorOperation> {
    store
        .transact(|tx| tx.executor_operations_for_request(request_id))
        .unwrap()
}

fn cursor(store: &SqliteStore, request_id: &str) -> Option<ExecutorReconcile> {
    store
        .transact(|tx| tx.executor_reconcile(request_id))
        .unwrap()
}

fn inv_state(store: &SqliteStore, seeded: &Seeded) -> InvocationState {
    store
        .transact(|tx| {
            Ok(tx
                .invocations_for_execution(&seeded.execution_id)?
                .into_iter()
                .find(|i| i.id.0 == seeded.invocation_id)
                .map(|i| i.state))
        })
        .unwrap()
        .unwrap()
}

fn exec_state(store: &SqliteStore, execution_id: &ExecutionId) -> ExecutionState {
    store
        .transact(|tx| tx.execution(execution_id))
        .unwrap()
        .unwrap()
        .state
}

fn attention_reasons(store: &SqliteStore, work_id: &WorkId) -> Vec<String> {
    match store
        .transact(|tx| workloop_core::projection::work_detail(tx, work_id, NOW))
        .unwrap()
    {
        workloop_core::projection::QueryResult::Found { value: view, .. } => {
            view.attention.iter().map(|a| a.reason.clone()).collect()
        }
        _ => vec![],
    }
}

fn fence_decisions(store: &SqliteStore, work_id: &WorkId) -> Vec<String> {
    store
        .transact(|tx| tx.recovery_decisions(work_id))
        .unwrap()
        .into_iter()
        .filter(|d| d.classification == "remote_fence")
        .map(|d| d.detail)
        .collect()
}

fn rig(tag: &str) -> SqliteStore {
    SqliteStore::open(&tmp_root(tag).join("store.db"), 1).unwrap()
}

/// Land an observation under a chosen delivery id — used to poison a
/// deterministic `remote_reconcile` delivery id with different fact
/// content, so the ingest dedup refuses the real report.
fn land_observation(store: &SqliteStore, seeded: &Seeded, event_id: &str, fact: ObservationFact) {
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: Some(DeliveryId {
                        scope: DeliveryScope::Local,
                        source: "remote_reconcile".into(),
                        event_id: event_id.into(),
                    }),
                    subject_work_id: Some(seeded.work_id.clone()),
                    subject_execution_id: Some(seeded.execution_id.clone()),
                    fact,
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();
}

// =====================================================================
// The fault matrix
// =====================================================================

/// Coordinator crash between commit and send: the `start` command is
/// durable but unanswered. The restart replays the recorded bytes
/// verbatim — the endpoint answers under the original identity and the
/// writer is adopted. Never a second start, never a replacement
/// dispatch.
#[test]
fn receipt_lifecycle_evidence_is_persisted_and_duplicate_reconcile_dedupes() {
    let store = rig("lifecycle-evidence");
    let seeded = seed(&store, "lifecycle-evidence", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    live_writer(&store, &seeded);

    let mut lifecycle = InvocationLifecycle::prepared(
        LifecycleObserver::Executor {
            endpoint_id: "executor-a".into(),
            incarnation_id: INCARNATION.into(),
        },
        seeded.request_id.clone(),
        seeded.invocation_id.clone(),
        Some(seeded.execution_id.0.clone()),
        Some(seeded.work_id.0.clone()),
        Some(InvocationRole::Coding),
        "worker",
        Some(INCARNATION.into()),
        true,
        NOW,
    );
    lifecycle.set_phase(LifecyclePhase::Running);
    lifecycle.record_milestone(LifecycleMilestoneKind::ProcessSpawned, NOW, None);
    lifecycle.process = Some(workloop_core::lifecycle_evidence::LifecycleProcess {
        evidence_ref: Some("ev-1".into()),
        leader_pid: Some(41),
        leader_started_at: Some("start-41".into()),
        leader_pgid: Some(41),
        identity_digest: Some("f".repeat(64)),
        descendant_count: 0,
    });
    let lifecycle_value = serde_json::to_value(&lifecycle).unwrap();
    let running_with_lifecycle = json!({
        "status": "running",
        "sequence": 1,
        "process": {"evidence_ref": "ev-1", "identity_digest": "f".repeat(64)},
        "lifecycle": lifecycle_value,
    });

    let mut transport = FakeTransport::new(
        INCARNATION,
        vec![
            Step::Answer(running_with_lifecycle.clone()),
            // Duplicate reconciliation: a later observe carries the
            // same lifecycle snapshot under the same invocation digest.
            Step::Answer(running_with_lifecycle),
        ],
    );
    reconcile_once(&store, &config(), &mut transport, NOW).unwrap();
    reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    let observations = store
        .transact(|tx| tx.observations_for_execution(&seeded.execution_id))
        .unwrap();
    let lifecycles: Vec<_> = observations
        .iter()
        .filter_map(|o| match &o.fact {
            ObservationFact::InvocationLifecycle { evidence } => Some(evidence.as_ref().clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        lifecycles.len(),
        1,
        "identical lifecycle snapshots reconcile as one durable observation"
    );
    assert_eq!(lifecycles[0].role, Some(InvocationRole::Coding));
    assert_eq!(lifecycles[0].phase, LifecyclePhase::Running);
    assert_eq!(
        lifecycles[0].process.as_ref().and_then(|p| p.leader_pid),
        Some(41)
    );
}

/// #888 shadow: the reconcile replay stage must not discard the
/// lifecycle snapshot on a receipt it attaches while replaying an
/// unreceipted operation. The replayed observe receipt's durable
/// lifecycle evidence persists as a coordinator observation before
/// the pass mints any follow-up observe.
#[test]
fn replayed_receipt_lifecycle_snapshot_is_persisted() {
    let store = rig("lifecycle-replay");
    let seeded = seed(&store, "lifecycle-replay", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    live_writer(&store, &seeded);
    let replayed = record_command(&store, &seeded, OperationKind::Observe, 1, json!({}));
    let lifecycle = running_lifecycle(&seeded);
    let receipt = json!({
        "status": "running",
        "sequence": 2,
        "process": {"evidence_ref": "ev-1", "identity_digest": "f".repeat(64)},
        "lifecycle": serde_json::to_value(&lifecycle).unwrap(),
    });
    let mut transport = FakeTransport::new(
        INCARNATION,
        vec![Step::Answer(receipt), Step::Answer(running())],
    );

    reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(
        transport.sent.len(),
        2,
        "replayed observe then fresh observe"
    );
    assert_eq!(
        transport.sent[0].command_digest, replayed.command_digest,
        "the replay stage issued the recorded command verbatim"
    );
    let lifecycles = lifecycle_observations(&store, &seeded);
    assert_eq!(
        lifecycles.len(),
        1,
        "the replayed receipt's lifecycle snapshot is persisted"
    );
    assert_eq!(lifecycles[0].phase, LifecyclePhase::Running);
    assert!(
        lifecycles[0]
            .milestones
            .iter()
            .any(|m| m.kind == LifecycleMilestoneKind::RunningObserved)
    );
}

#[test]
fn receipt_lifecycle_failure_never_aborts_reconcile_adoption() {
    let root = tmp_root("lifecycle-failure-reconcile");
    let db = root.join("store.db");
    let store = SqliteStore::open(&db, 1).unwrap();
    let seeded = seed(&store, "lifecycle-failure-reconcile", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    live_writer(&store, &seeded);
    let lifecycle = running_lifecycle(&seeded);
    let mut result = stopped(INCARNATION);
    result["lifecycle"] = serde_json::to_value(&lifecycle).unwrap();
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail_lifecycle_insert BEFORE INSERT ON observations \
             WHEN NEW.fact LIKE '%invocation_lifecycle%' \
             BEGIN SELECT RAISE(ABORT, 'injected lifecycle observation failure'); END",
        )
        .unwrap();
    let mut transport = FakeTransport::new(INCARNATION, vec![Step::Answer(result)]);

    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(
        report.proven,
        vec![seeded.request_id.clone()],
        "a lifecycle observation failure must not abort stop-proof adoption"
    );
    assert!(report.faults.is_empty());
    assert_eq!(
        lifecycle_observations(&store, &seeded).len(),
        0,
        "the failed diagnostic lifecycle insert degrades to missing evidence"
    );
    assert_eq!(
        store
            .transact(|tx| tx.observations_for_execution(&seeded.execution_id))
            .unwrap()
            .iter()
            .filter(|o| matches!(o.fact, ObservationFact::ProcessState { .. }))
            .count(),
        1,
        "the authoritative process evidence still lands"
    );
}

/// #888 shadow: a pending request (no Invocation row yet — crash
/// between the recorded start command and the consume commit) still
/// has a request and executor binding identity. A receipt the replay
/// stage attaches for it must persist its lifecycle snapshot instead
/// of being discarded for the missing Invocation row.
#[test]
fn pending_request_replayed_receipt_lifecycle_snapshot_is_persisted() {
    let store = rig("lifecycle-pending-replay");
    let seeded = seed_pending(&store, "lifecycle-pending-replay", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    let start = seeded_start(&store, &seeded, None);
    let lifecycle = running_lifecycle(&seeded);
    let receipt = json!({
        "status": "started",
        "process": {"evidence_ref": "ev-1", "identity_digest": "f".repeat(64)},
        "lifecycle": serde_json::to_value(&lifecycle).unwrap(),
    });
    let mut transport = FakeTransport::new(
        INCARNATION,
        vec![Step::Answer(receipt), Step::Answer(running())],
    );

    reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(transport.sent.len(), 2, "replayed start then observe");
    assert_eq!(
        transport.sent[0].command_digest, start.command_digest,
        "the replay stage issued the recorded start verbatim"
    );
    assert!(
        store
            .transact(|tx| tx.invocation_for_request(&seeded.request_id))
            .unwrap()
            .is_none(),
        "the request remains pending with no Invocation row"
    );
    let lifecycles = lifecycle_observations(&store, &seeded);
    assert_eq!(
        lifecycles.len(),
        1,
        "the pending request's replayed receipt lifecycle snapshot is persisted"
    );
    assert_eq!(lifecycles[0].phase, LifecyclePhase::Running);
}

/// #888 shadow: ensure_started returns a receipt from both the
/// recorded-ledger replay path and the fresh-mint path; both must
/// persist the receipt's lifecycle snapshot under the unified
/// dedupe identity rather than dropping it on return.
#[test]
fn ensure_started_records_receipt_lifecycle_snapshot() {
    for fresh_mint in [false, true] {
        let tag = if fresh_mint {
            "lifecycle-ensure-fresh"
        } else {
            "lifecycle-ensure-replay"
        };
        let store = rig(tag);
        let seeded = seed(&store, tag, INCARNATION);
        set_exec_state(&store, &seeded, ExecutionState::Ready);
        prepared(&store, &seeded);
        let lifecycle = running_lifecycle(&seeded);
        let started = json!({
            "status": "started",
            "process": {"evidence_ref": "ev-1", "identity_digest": "f".repeat(64)},
            "lifecycle": serde_json::to_value(&lifecycle).unwrap(),
        });
        let mut transport = if fresh_mint {
            FakeTransport::new(INCARNATION, vec![Step::Answer(started)])
        } else {
            seeded_start(&store, &seeded, Some(started.clone()));
            FakeTransport::new(INCARNATION, vec![])
        };

        let outcome =
            ensure_started(&store, &config(), &mut transport, &seeded.request_id, NOW).unwrap();
        assert!(matches!(outcome, StartOutcome::Started { .. }));
        assert_eq!(
            transport.sent.len(),
            usize::from(fresh_mint),
            "a recorded start receipt is replayed without a wire send"
        );
        let lifecycles = lifecycle_observations(&store, &seeded);
        assert_eq!(
            lifecycles.len(),
            1,
            "ensure_started persists the receipt lifecycle snapshot ({tag})"
        );
        assert_eq!(lifecycles[0].phase, LifecyclePhase::Running);
        assert_eq!(
            lifecycles[0].process.as_ref().and_then(|p| p.leader_pid),
            Some(41)
        );
    }
}

/// #888 shadow: ensure_started's lifecycle-only request read is
/// diagnostic; a store failure reading the request row must not
/// abort the start question or hide the receipt's StartOutcome.
#[test]
fn ensure_started_lifecycle_request_read_failure_degrades_to_missing_evidence() {
    let root = tmp_root("lifecycle-ensure-read-failure");
    let db = root.join("store.db");
    let store = SqliteStore::open(&db, 1).unwrap();
    let seeded = seed(&store, "lifecycle-ensure-read-failure", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    let lifecycle = running_lifecycle(&seeded);
    let known_not_started = json!({
        "status": "known_not_started",
        "reason": "known_not_started",
        "lifecycle": serde_json::to_value(&lifecycle).unwrap(),
    });
    seeded_start(&store, &seeded, Some(known_not_started));
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch("ALTER TABLE invocation_requests RENAME TO invocation_requests_unreadable;")
        .unwrap();
    let mut transport = FakeTransport::new(INCARNATION, vec![]);

    let outcome =
        ensure_started(&store, &config(), &mut transport, &seeded.request_id, NOW).unwrap();

    assert!(
        matches!(outcome, StartOutcome::KnownNotStarted { .. }),
        "lifecycle-only request read failure must not hide the receipt outcome: {outcome:?}"
    );
    assert!(transport.sent.is_empty());
}

/// #888 shadow: ensure_started's recorded receipt path persists the
/// lifecycle snapshot for a pending request too, binding the missing
/// Invocation identity through the executor binding rather than
/// discarding the evidence.
#[test]
fn ensure_started_pending_request_records_receipt_lifecycle_snapshot() {
    let store = rig("lifecycle-ensure-pending");
    let seeded = seed_pending(&store, "lifecycle-ensure-pending", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    let lifecycle = running_lifecycle(&seeded);
    let started = json!({
        "status": "started",
        "process": {"evidence_ref": "ev-1", "identity_digest": "f".repeat(64)},
        "lifecycle": serde_json::to_value(&lifecycle).unwrap(),
    });
    seeded_start(&store, &seeded, Some(started));
    let mut transport = FakeTransport::new(INCARNATION, vec![]);

    let outcome =
        ensure_started(&store, &config(), &mut transport, &seeded.request_id, NOW).unwrap();

    assert!(matches!(outcome, StartOutcome::Started { .. }));
    assert!(transport.sent.is_empty());
    assert!(
        store
            .transact(|tx| tx.invocation_for_request(&seeded.request_id))
            .unwrap()
            .is_none()
    );
    let lifecycles = lifecycle_observations(&store, &seeded);
    assert_eq!(
        lifecycles.len(),
        1,
        "the pending ensure_started receipt lifecycle snapshot is persisted"
    );
    assert_eq!(lifecycles[0].phase, LifecyclePhase::Running);
}

/// #888 shadow: a different-incarnation observe probe receipt may
/// carry the endpoint's ExecutorRestart lifecycle snapshot. Even
/// when the receipt is not adoptable and the request fences, its
/// lifecycle evidence must be persisted as a coordinator observation.
#[test]
fn incarnation_change_records_executor_restart_lifecycle_snapshot() {
    let store = rig("lifecycle-incarnation");
    let seeded = seed(&store, "lifecycle-incarnation", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    live_writer(&store, &seeded);

    let mut lifecycle = InvocationLifecycle::prepared(
        LifecycleObserver::Executor {
            endpoint_id: "executor-a".into(),
            incarnation_id: "boot-2".into(),
        },
        seeded.request_id.clone(),
        seeded.invocation_id.clone(),
        Some(seeded.execution_id.0.clone()),
        Some(seeded.work_id.0.clone()),
        Some(InvocationRole::Coding),
        "worker",
        Some(INCARNATION.into()),
        true,
        NOW,
    );
    lifecycle.set_phase(LifecyclePhase::Interrupted);
    lifecycle.interruption =
        workloop_core::lifecycle_evidence::InterruptionEvidence::ExecutorRestart {
            previous_incarnation_id: INCARNATION.into(),
            observer_incarnation_id: "boot-2".into(),
            at_unix_seconds: NOW,
        };
    lifecycle.record_milestone(LifecycleMilestoneKind::ExecutorRestartObserved, NOW, None);
    let receipt = json!({
        "status": "unknown",
        "reason": "incarnation_mismatch",
        "lifecycle": serde_json::to_value(&lifecycle).unwrap(),
    });
    let mut transport = FakeTransport::new("boot-2", vec![Step::Answer(receipt)]);
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(
        report.fenced,
        vec![(
            seeded.request_id.clone(),
            RemoteFenceClass::IncarnationChanged
        )],
        "a non-adopted different-incarnation receipt still fences the possibly-live writer"
    );
    let lifecycles: Vec<_> = store
        .transact(|tx| tx.observations_for_execution(&seeded.execution_id))
        .unwrap()
        .into_iter()
        .filter_map(|o| match o.fact {
            ObservationFact::InvocationLifecycle { evidence } => Some(*evidence),
            _ => None,
        })
        .collect();
    assert_eq!(
        lifecycles.len(),
        1,
        "the different-incarnation probe lifecycle snapshot is persisted"
    );
    assert_eq!(lifecycles[0].phase, LifecyclePhase::Interrupted);
    assert!(matches!(
        lifecycles[0].interruption,
        workloop_core::lifecycle_evidence::InterruptionEvidence::ExecutorRestart { .. }
    ));
}

#[test]
fn receipt_lifecycle_identity_mismatch_and_overflow_are_rejected() {
    let store = rig("lifecycle-bounds");
    let seeded = seed(&store, "lifecycle-bounds", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    live_writer(&store, &seeded);

    let mut base = InvocationLifecycle::prepared(
        LifecycleObserver::Executor {
            endpoint_id: "executor-a".into(),
            incarnation_id: INCARNATION.into(),
        },
        seeded.request_id.clone(),
        seeded.invocation_id.clone(),
        Some(seeded.execution_id.0.clone()),
        Some(seeded.work_id.0.clone()),
        Some(InvocationRole::Coding),
        "worker",
        Some(INCARNATION.into()),
        true,
        NOW,
    );
    base.set_phase(LifecyclePhase::Running);
    base.record_milestone(LifecycleMilestoneKind::ProcessSpawned, NOW, None);
    let running = |lifecycle: &InvocationLifecycle| {
        json!({
            "status": "running",
            "sequence": 1,
            "process": {"evidence_ref": "ev-1", "identity_digest": "f".repeat(64)},
            "lifecycle": serde_json::to_value(lifecycle).unwrap(),
        })
    };

    let mut bad_execution = base.clone();
    bad_execution.execution_id = Some("e-foreign".into());
    let mut bad_work = base.clone();
    bad_work.work_id = Some("w-foreign".into());
    let mut bad_endpoint = base.clone();
    bad_endpoint.observer = LifecycleObserver::Executor {
        endpoint_id: "executor-foreign".into(),
        incarnation_id: INCARNATION.into(),
    };
    let mut bad_incarnation = base.clone();
    bad_incarnation.observer = LifecycleObserver::Executor {
        endpoint_id: "executor-a".into(),
        incarnation_id: "inc-foreign".into(),
    };
    let mut bad_bound = base.clone();
    bad_bound.bound_incarnation_id = Some("inc-foreign".into());
    let mut bad_role = base.clone();
    bad_role.role = Some(InvocationRole::Fix);
    let mut bad_task_kind = base.clone();
    bad_task_kind.task_kind = "verify".into();
    let mut bad_request_id = base.clone();
    bad_request_id.request_id = "e-foreign:inv:9".into();
    let mut bad_invocation_id = base.clone();
    bad_invocation_id.invocation_id = "inv-foreign".into();
    let mut bad_observer_kind = base.clone();
    bad_observer_kind.observer = LifecycleObserver::Supervisor;
    let mut over_bound = base.clone();
    over_bound.collection = workloop_core::lifecycle_evidence::CollectionEvidence::Invalid {
        reason: "x".repeat(workloop_core::lifecycle_evidence::MAX_LIFECYCLE_DETAIL_BYTES + 1),
    };

    for bad in [
        &bad_execution,
        &bad_work,
        &bad_endpoint,
        &bad_incarnation,
        &bad_bound,
        &bad_role,
        &bad_task_kind,
        &bad_request_id,
        &bad_invocation_id,
        &bad_observer_kind,
        &over_bound,
    ] {
        let mut transport = FakeTransport::new(INCARNATION, vec![Step::Answer(running(bad))]);
        reconcile_once(&store, &config(), &mut transport, NOW).unwrap();
        let count = store
            .transact(|tx| tx.observations_for_execution(&seeded.execution_id))
            .unwrap()
            .iter()
            .filter(|o| matches!(o.fact, ObservationFact::InvocationLifecycle { .. }))
            .count();
        assert_eq!(
            count, 0,
            "foreign/over-bound lifecycle snapshot must not persist"
        );
    }

    let mut transport = FakeTransport::new(INCARNATION, vec![Step::Answer(running(&base))]);
    reconcile_once(&store, &config(), &mut transport, NOW).unwrap();
    let lifecycles = store
        .transact(|tx| tx.observations_for_execution(&seeded.execution_id))
        .unwrap()
        .into_iter()
        .filter(|o| matches!(o.fact, ObservationFact::InvocationLifecycle { .. }))
        .count();
    assert_eq!(lifecycles, 1, "matching lifecycle snapshot persists once");
}

#[test]
fn dispatch_source_lifecycle_observation_dedupes_against_reconcile() {
    let store = rig("lifecycle-dispatch-dedupe");
    let seeded = seed(&store, "lifecycle-dispatch-dedupe", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    live_writer(&store, &seeded);

    let mut lifecycle = InvocationLifecycle::prepared(
        LifecycleObserver::Executor {
            endpoint_id: "executor-a".into(),
            incarnation_id: INCARNATION.into(),
        },
        seeded.request_id.clone(),
        seeded.invocation_id.clone(),
        Some(seeded.execution_id.0.clone()),
        Some(seeded.work_id.0.clone()),
        Some(InvocationRole::Coding),
        "worker",
        Some(INCARNATION.into()),
        true,
        NOW,
    );
    lifecycle.set_phase(LifecyclePhase::Running);
    lifecycle.record_milestone(LifecycleMilestoneKind::ProcessSpawned, NOW, None);
    lifecycle.process = Some(workloop_core::lifecycle_evidence::LifecycleProcess {
        evidence_ref: Some("ev-1".into()),
        leader_pid: Some(41),
        leader_started_at: Some("start-41".into()),
        leader_pgid: Some(41),
        identity_digest: Some("f".repeat(64)),
        descendant_count: 0,
    });
    let lifecycle_value = serde_json::to_value(&lifecycle).unwrap();
    let running_with_lifecycle = json!({
        "status": "running",
        "sequence": 1,
        "process": {"evidence_ref": "ev-1", "identity_digest": "f".repeat(64)},
        "lifecycle": lifecycle_value,
    });

    // Pre-land the lifecycle observation exactly as remote dispatch
    // persists it: one unified remote lifecycle source namespace and a
    // digest-derived event id. Reconcile must dedupe the identical
    // snapshot under that same namespace, never store it twice because
    // the caller supplied a different source label.
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: Some(DeliveryId {
                        scope: DeliveryScope::Local,
                        source: "remote_lifecycle".into(),
                        event_id: format!(
                            "rec:{}:lifecycle:{}",
                            seeded.request_id,
                            lifecycle.digest()
                        ),
                    }),
                    subject_work_id: Some(seeded.work_id.clone()),
                    subject_execution_id: Some(seeded.execution_id.clone()),
                    fact: ObservationFact::InvocationLifecycle {
                        evidence: Box::new(lifecycle.clone()),
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();

    let mut transport = FakeTransport::new(INCARNATION, vec![Step::Answer(running_with_lifecycle)]);
    reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    let lifecycles = store
        .transact(|tx| tx.observations_for_execution(&seeded.execution_id))
        .unwrap()
        .into_iter()
        .filter(|o| matches!(o.fact, ObservationFact::InvocationLifecycle { .. }))
        .count();
    assert_eq!(
        lifecycles, 1,
        "dispatch and reconcile share one lifecycle delivery source; an identical snapshot dedupes"
    );
}

#[test]
fn lost_start_answer_replays_verbatim_and_adopts() {
    let store = rig("lost-start");
    let seeded = seed(&store, "lost-start", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    let start = seeded_start(&store, &seeded, None); // unreceipted

    let mut transport = FakeTransport::new(
        INCARNATION,
        vec![
            // The replayed start answers.
            Step::Answer(json!({
                "status": "started",
                "process": {"evidence_ref": "ev-1", "identity_digest": "f".repeat(64)}
            })),
            // The reconcile-minted observe.
            Step::Answer(running()),
        ],
    );
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    // The replayed command is byte-identical to the durable record —
    // a crash between commit and send leaves the same bytes on the
    // wire a first send would have produced.
    assert_eq!(transport.sent.len(), 2);
    assert_eq!(
        transport.sent[0].command_digest, start.command_digest,
        "the start was replayed verbatim, not re-minted"
    );
    assert_eq!(transport.sent[1].operation_kind, OperationKind::Observe);
    assert_eq!(ops(&store, &seeded.request_id).len(), 3);
    assert_eq!(report.adopted, vec![seeded.request_id.clone()]);
    assert!(report.fenced.is_empty());
    assert_eq!(inv_state(&store, &seeded), InvocationState::Running);
}

/// An unreceipted start on a request with no Invocation is the
/// admission-deferral shape: the pass replays the recorded command —
/// a `refused:limit_exceeded` answer is transient backpressure sealed
/// on neither ledger — and the request stays `awaiting_dispatch` for
/// the dispatch path that owns it. No observe is minted against a
/// request that cannot have spawned, and no fault is counted.
#[test]
fn unreceipted_start_without_invocation_awaits_dispatch() {
    let store = rig("awaiting");
    let seeded = seed_pending(&store, "awaiting", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    let start = seeded_start(&store, &seeded, None); // unreceipted

    let mut transport =
        FakeTransport::new(INCARNATION, vec![Step::Answer(refused("limit_exceeded"))]);
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(transport.sent.len(), 1);
    assert_eq!(
        transport.sent[0].command_digest, start.command_digest,
        "the recorded start is resent under its one identity"
    );
    assert_eq!(report.awaiting_dispatch, vec![seeded.request_id.clone()]);
    assert!(report.faults.is_empty());
    assert!(report.fenced.is_empty());
    // The transient answer was never sealed: the start op stays
    // unreceipted and no observe was minted.
    let recorded = ops(&store, &seeded.request_id);
    assert_eq!(recorded.len(), 2);
    assert!(
        recorded
            .iter()
            .find(|o| o.operation_kind == OperationKind::Start)
            .is_some_and(|o| o.receipt_body.is_none())
    );
}

/// A start receipt a pre-upgrade build already sealed as
/// `refused:limit_exceeded` is the same transient busy status: the
/// reconcile pass reads it as an unanswered start and hands the
/// request to `awaiting_dispatch` — no `refused` fact, no observe —
/// and the start primitive's resend re-runs admission under the same
/// command bytes. The resend strips the stored busy status before the
/// send (unanswer-before-resend), and the real answer that lands
/// seals fresh.
#[test]
fn stored_transient_start_answer_resends_and_is_superseded() {
    let store = rig("transient");
    let seeded = seed_pending(&store, "transient", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    let start = seeded_start(&store, &seeded, Some(refused("limit_exceeded")));

    let mut transport = FakeTransport::new(INCARNATION, vec![]);
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(report.awaiting_dispatch, vec![seeded.request_id.clone()]);
    assert!(report.refused.is_empty());
    assert!(report.fenced.is_empty());
    assert!(
        transport.sent.is_empty(),
        "a stored busy answer is never settled on, but the pending dispatch owns its resend"
    );

    // The dispatch path's start primitive resends the recorded command
    // verbatim; the `started` answer replaces the stored busy status.
    let mut transport = FakeTransport::new(
        INCARNATION,
        vec![Step::Answer(json!({
            "status": "started",
            "process": {"evidence_ref": "ev-1", "identity_digest": "f".repeat(64)}
        }))],
    );
    let outcome =
        ensure_started(&store, &config(), &mut transport, &seeded.request_id, NOW).unwrap();
    assert!(
        matches!(outcome, StartOutcome::Started { .. }),
        "expected the resent start to admit, got {outcome:?}"
    );
    assert_eq!(transport.sent[0].command_digest, start.command_digest);
    let recorded = ops(&store, &seeded.request_id)
        .into_iter()
        .find(|o| o.operation_kind == OperationKind::Start)
        .unwrap();
    let receipt = ExecutorReceiptV1::parse(&recorded.receipt_body.unwrap()).unwrap();
    assert_eq!(
        receipt.result.get("status").and_then(|s| s.as_str()),
        Some("started"),
        "the real answer superseded the stored busy status"
    );
}

/// The coordinator restart cannot reach the endpoint at all: every
/// issue faults. Faults persist in the reconcile cursor; at
/// `transport_max_retries` the writer fences `transport_exhausted` —
/// the invocation stays an unresolved writer and the named Attention
/// carries the class.
#[test]
fn transport_partition_bounds_retry_then_fences() {
    let store = rig("partition");
    let seeded = seed(&store, "partition", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    live_writer(&store, &seeded);

    let mut transport = FakeTransport::new(INCARNATION, vec![]);
    for pass in 0..3 {
        let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();
        if pass < 2 {
            assert!(
                report.fenced.is_empty(),
                "pass {pass} must count, not fence"
            );
        }
    }
    assert_eq!(
        cursor(&store, &seeded.request_id)
            .unwrap()
            .fenced_class
            .as_deref(),
        Some("transport_exhausted")
    );
    // The fence marked the writer unknown — never released — and the
    // named Attention carries the failure class.
    assert_eq!(inv_state(&store, &seeded), InvocationState::Unknown);
    assert!(
        fence_decisions(&store, &seeded.work_id)
            .iter()
            .any(|d| d.contains("transport_exhausted")),
        "a remote_fence decision names the class"
    );
    assert_eq!(
        attention_reasons(&store, &seeded.work_id),
        vec!["remote_fence".to_string()]
    );
}

/// A fenced request is frozen: the next pass mints nothing, sends
/// nothing, and reports only the standing fence.
#[test]
fn fenced_request_mints_nothing() {
    let store = rig("fenced");
    let seeded = seed(&store, "fenced", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    live_writer(&store, &seeded);
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertExecutorReconcile {
                cursor: ExecutorReconcile {
                    request_id: seeded.request_id.clone(),
                    consecutive_faults: 0,
                    fenced_class: Some("incarnation_changed".into()),
                    next_attempt_unix_ms: 0,
                    updated_seq: 1,
                    settled: false,
                },
                expected_seq: 0,
            })
        })
        .unwrap();

    let mut transport = FakeTransport::new(INCARNATION, vec![]);
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert!(transport.sent.is_empty(), "no wire contact under a fence");
    assert_eq!(ops(&store, &seeded.request_id).len(), 1);
    assert_eq!(
        report.fenced,
        vec![(
            seeded.request_id.clone(),
            RemoteFenceClass::IncarnationChanged
        )]
    );
}

/// A fence is a freeze, not a skip: durable unreceipted work would
/// replay under any other cursor, but under a fence the replay stage
/// never runs — nothing reaches the wire (contract §14).
#[test]
fn fenced_request_replays_nothing() {
    let store = rig("fenced-replay");
    let seeded = seed(&store, "fenced-replay", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    live_writer(&store, &seeded);
    // A recorded-but-unanswered stop intent — durable work the replay
    // stage would otherwise re-issue verbatim.
    record_command(&store, &seeded, OperationKind::RequestStop, 1, json!({}));
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertExecutorReconcile {
                cursor: ExecutorReconcile {
                    request_id: seeded.request_id.clone(),
                    consecutive_faults: 0,
                    fenced_class: Some("unanswerable".into()),
                    next_attempt_unix_ms: 0,
                    updated_seq: 1,
                    settled: false,
                },
                expected_seq: 0,
            })
        })
        .unwrap();

    let mut transport = FakeTransport::new(INCARNATION, vec![]);
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert!(
        transport.sent.is_empty(),
        "a fenced request sends nothing — the recorded intent is not replayed"
    );
    assert_eq!(
        report.fenced,
        vec![(seeded.request_id.clone(), RemoteFenceClass::Unanswerable)]
    );
}

/// The crash window between the fence commit and the fact ingest: the
/// cursor is durably fenced but no `RemoteFence` observation exists.
/// The fenced gate re-reports the fact under its recorded delivery id,
/// and the named Attention surfaces on that pass.
#[test]
fn a_fence_without_its_fact_is_re_reported() {
    let store = rig("lost-fact");
    let seeded = seed(&store, "lost-fact", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    live_writer(&store, &seeded);
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertExecutorReconcile {
                cursor: ExecutorReconcile {
                    request_id: seeded.request_id.clone(),
                    consecutive_faults: 0,
                    fenced_class: Some("transport_exhausted".into()),
                    next_attempt_unix_ms: 0,
                    updated_seq: 1,
                    settled: false,
                },
                expected_seq: 0,
            })
        })
        .unwrap();

    let mut transport = FakeTransport::new(INCARNATION, vec![]);
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(
        report.fenced,
        vec![(
            seeded.request_id.clone(),
            RemoteFenceClass::TransportExhausted
        )]
    );
    assert!(transport.sent.is_empty());
    assert!(
        fence_decisions(&store, &seeded.work_id)
            .iter()
            .any(|d| d.contains("transport_exhausted")),
        "the re-reported fact lands the remote_fence decision"
    );
    assert_eq!(
        attention_reasons(&store, &seeded.work_id),
        vec!["remote_fence".to_string()]
    );

    // A second pass finds the fact already delivered — ingest dedup
    // keeps the ledger at one decision, never a repeat.
    let _ = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();
    assert_eq!(fence_decisions(&store, &seeded.work_id).len(), 1);
}

/// A stored `fenced_class` outside the closed vocabulary — corruption
/// or a value written by a future schema — is still a fence: every
/// gate fails closed on the raw stored value, the report degrades the
/// class to `record_corrupt`, and the re-reported fact names the
/// stored string while binding it in the delivery id.
#[test]
fn an_unknown_stored_fence_class_still_fences() {
    let store = rig("unknown-class");
    let seeded = seed(&store, "unknown-class", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    prepared(&store, &seeded);
    seeded_start(&store, &seeded, None); // unreceipted — would replay if unfenced
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertExecutorReconcile {
                cursor: ExecutorReconcile {
                    request_id: seeded.request_id.clone(),
                    consecutive_faults: 0,
                    fenced_class: Some("v2_fence_class".into()),
                    next_attempt_unix_ms: 0,
                    updated_seq: 1,
                    settled: false,
                },
                expected_seq: 0,
            })
        })
        .unwrap();

    let mut transport = FakeTransport::new(INCARNATION, vec![]);
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert!(
        transport.sent.is_empty(),
        "an unreadable class freezes — the recorded start never replays"
    );
    assert_eq!(
        report.fenced,
        vec![(seeded.request_id.clone(), RemoteFenceClass::RecordCorrupt)]
    );
    assert!(
        fence_decisions(&store, &seeded.work_id)
            .iter()
            .any(|d| d.contains("record_corrupt") && d.contains("v2_fence_class")),
        "the re-reported fact degrades the class but names the stored value"
    );

    // ensure_started gates on the same raw stored value.
    let outcome =
        ensure_started(&store, &config(), &mut transport, &seeded.request_id, NOW).unwrap();
    assert_eq!(outcome, StartOutcome::Fenced);
    assert!(transport.sent.is_empty());
}

/// The endpoint rebooted: the responder incarnation differs from the
/// binding's recorded incarnation while a writer may still be live.
/// The recorded-identity probe cannot prove the writer gone — the
/// reconcile fails closed into an `incarnation_changed` fence.
#[test]
fn incarnation_change_fences_a_possibly_live_writer() {
    let store = rig("incarnation");
    let seeded = seed(&store, "incarnation", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    live_writer(&store, &seeded);

    let mut transport = FakeTransport::new(
        "boot-2",
        vec![Step::Answer(unknown("incarnation_mismatch"))],
    );
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(
        report.fenced,
        vec![(
            seeded.request_id.clone(),
            RemoteFenceClass::IncarnationChanged
        )]
    );
    assert_eq!(inv_state(&store, &seeded), InvocationState::Unknown);
    assert_eq!(
        attention_reasons(&store, &seeded.work_id),
        vec!["remote_fence".to_string()]
    );
}

/// A fence landing on an Execution already in `stopping` — the normal
/// drive_stop case — still lands the `remote_fence` decision the named
/// Attention derives from: the pause path cannot move the state, so
/// the ledger carries the fence class instead.
#[test]
fn fence_on_a_stopping_execution_surfaces_the_named_attention() {
    let store = rig("fence-stopping");
    let seeded = seed(&store, "fence-stopping", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    live_writer(&store, &seeded);
    set_exec_state(&store, &seeded, ExecutionState::Stopping);

    let mut transport = FakeTransport::new(
        "boot-2",
        vec![Step::Answer(unknown("incarnation_mismatch"))],
    );
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(
        report.fenced,
        vec![(
            seeded.request_id.clone(),
            RemoteFenceClass::IncarnationChanged
        )]
    );
    assert_eq!(inv_state(&store, &seeded), InvocationState::Unknown);
    assert!(
        fence_decisions(&store, &seeded.work_id)
            .iter()
            .any(|d| d.contains("incarnation_changed")),
        "the remote_fence decision lands even when the Execution cannot be moved"
    );
    assert_eq!(
        attention_reasons(&store, &seeded.work_id),
        vec!["remote_fence".to_string()]
    );
}

/// The same ledger-only shape on a `Paused` Execution: the fence fact
/// never disturbs the recorded pause, but the decision and the named
/// Attention still land.
#[test]
fn fence_on_a_paused_execution_records_the_decision() {
    let store = rig("fence-paused");
    let seeded = seed(&store, "fence-paused", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    live_writer(&store, &seeded);
    set_exec_state(&store, &seeded, ExecutionState::Paused);

    let mut transport = FakeTransport::new(
        "boot-2",
        vec![Step::Answer(unknown("incarnation_mismatch"))],
    );
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(
        report.fenced,
        vec![(
            seeded.request_id.clone(),
            RemoteFenceClass::IncarnationChanged
        )]
    );
    assert_eq!(
        exec_state(&store, &seeded.execution_id),
        ExecutionState::Paused,
        "the recorded pause is never disturbed"
    );
    assert!(
        fence_decisions(&store, &seeded.work_id)
            .iter()
            .any(|d| d.contains("incarnation_changed"))
    );
    assert_eq!(
        attention_reasons(&store, &seeded.work_id),
        vec!["paused_judgment".to_string(), "remote_fence".to_string()],
        "the recorded pause and the fence both name their attention"
    );
}

/// A live Execution carrying a recorded desire (a human's Cancel) is
/// "held": the fence fact lands the decision on the ledger without
/// moving the state or overriding the recorded desire.
#[test]
fn fence_on_a_held_execution_records_the_decision_without_moving_it() {
    let store = rig("fence-held");
    let seeded = seed(&store, "fence-held", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    live_writer(&store, &seeded);
    store
        .transact(|tx| {
            let mut execution = tx.execution(&seeded.execution_id)?.unwrap();
            execution.desired_action = Some(DesiredAction::Cancel);
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: ExecutionState::Running,
            })
        })
        .unwrap();

    let mut transport = FakeTransport::new(
        "boot-2",
        vec![Step::Answer(unknown("incarnation_mismatch"))],
    );
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(
        report.fenced,
        vec![(
            seeded.request_id.clone(),
            RemoteFenceClass::IncarnationChanged
        )]
    );
    assert_eq!(
        exec_state(&store, &seeded.execution_id),
        ExecutionState::Running,
        "the held Execution is never moved"
    );
    assert!(
        fence_decisions(&store, &seeded.work_id)
            .iter()
            .any(|d| d.contains("incarnation_changed"))
    );
    assert_eq!(
        attention_reasons(&store, &seeded.work_id),
        vec!["remote_fence".to_string()]
    );
}

/// The same reboot with durable proof: the endpoint committed the
/// stop proof before it restarted, and the probe under the recorded
/// binding still carries it — the terminal record is adoptable under
/// any responder because only its proof binding is trusted.
#[test]
fn incarnation_change_still_adopts_a_bound_stop_proof() {
    let store = rig("incarnation-proof");
    let seeded = seed(&store, "incarnation-proof", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    live_writer(&store, &seeded);

    let mut transport = FakeTransport::new("boot-2", vec![Step::Answer(stopped(INCARNATION))]);
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(report.proven, vec![seeded.request_id.clone()]);
    assert!(report.fenced.is_empty());
    assert_eq!(inv_state(&store, &seeded), InvocationState::Done);
}

/// #888 shadow: a restarted endpoint that repairs a crash window
/// from its durable stop proof emits the Stopped snapshot under its
/// own observer incarnation. The coordinator's observer==responder
/// binding must accept that repaired snapshot and persist it instead
/// of dropping the crash-window evidence as foreign.
#[test]
fn restarted_stop_proof_repair_snapshot_is_persisted_with_new_observer() {
    let store = rig("lifecycle-stop-repair-restart");
    let seeded = seed(&store, "lifecycle-stop-repair-restart", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    live_writer(&store, &seeded);

    let mut lifecycle = InvocationLifecycle::prepared(
        LifecycleObserver::Executor {
            endpoint_id: "executor-a".into(),
            incarnation_id: "boot-2".into(),
        },
        seeded.request_id.clone(),
        seeded.invocation_id.clone(),
        Some(seeded.execution_id.0.clone()),
        Some(seeded.work_id.0.clone()),
        Some(InvocationRole::Coding),
        "worker",
        Some(INCARNATION.into()),
        true,
        NOW,
    );
    lifecycle.set_phase(LifecyclePhase::Stopped);
    lifecycle.interruption = workloop_core::lifecycle_evidence::InterruptionEvidence::StopProven {
        at_unix_seconds: NOW,
        manner: "exit".into(),
    };
    lifecycle.record_milestone(LifecycleMilestoneKind::StopProofCommitted, NOW, None);
    let mut result = stopped(INCARNATION);
    result["lifecycle"] = serde_json::to_value(&lifecycle).unwrap();
    let mut transport = FakeTransport::new("boot-2", vec![Step::Answer(result)]);

    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(report.proven, vec![seeded.request_id.clone()]);
    assert!(report.fenced.is_empty());
    let lifecycles = lifecycle_observations(&store, &seeded);
    assert_eq!(
        lifecycles.len(),
        1,
        "the repaired Stopped snapshot under the responding observer persists"
    );
    assert_eq!(lifecycles[0].phase, LifecyclePhase::Stopped);
    assert_eq!(
        lifecycles[0].observer,
        LifecycleObserver::Executor {
            endpoint_id: "executor-a".into(),
            incarnation_id: "boot-2".into(),
        }
    );
    assert!(matches!(
        lifecycles[0].interruption,
        workloop_core::lifecycle_evidence::InterruptionEvidence::StopProven { .. }
    ));
}

/// No release without proof: a `stopped` answer whose proof names a
/// different incarnation is not the recorded writer's death — it
/// counts against the bounded budget like any unverifiable answer.
#[test]
fn foreign_incarnation_proof_does_not_release() {
    let store = rig("foreign-proof");
    let seeded = seed(&store, "foreign-proof", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    live_writer(&store, &seeded);

    let mut transport = FakeTransport::new(INCARNATION, vec![Step::Answer(stopped("boot-9"))]);
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert!(report.proven.is_empty());
    assert_eq!(report.faults.len(), 1);
    assert_eq!(inv_state(&store, &seeded), InvocationState::Running);
}

/// `exited` names a leader exit with descendants unproven — the
/// reservation holds, the writer stays unresolved, and no exit fact
/// is minted.
#[test]
fn leader_exit_never_releases_the_reservation() {
    let store = rig("leader-exit");
    let seeded = seed(&store, "leader-exit", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    live_writer(&store, &seeded);

    let mut transport = FakeTransport::new(
        INCARNATION,
        vec![Step::Answer(json!({
            "status": "exited",
            "sequence": 1,
            "process": {"evidence_ref": "ev-1", "identity_digest": "f".repeat(64)},
        }))],
    );
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(report.adopted, vec![seeded.request_id.clone()]);
    assert!(report.proven.is_empty());
    assert_eq!(inv_state(&store, &seeded), InvocationState::Running);
}

/// The durable stop intent: intent → signal → inspect. `request_stop`
/// is recorded before the wire sees it; the accepted-but-unproven
/// answer leads into a fresh observe, whose bound proof settles the
/// writer.
#[test]
fn stop_intent_drives_signal_and_inspect_to_proof() {
    let store = rig("stop-drive");
    let seeded = seed(&store, "stop-drive", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    live_writer(&store, &seeded);
    set_exec_state(&store, &seeded, ExecutionState::Stopping);

    let mut transport = FakeTransport::new(
        INCARNATION,
        vec![
            Step::Answer(json!({"status": "stop_requested"})),
            Step::Answer(stopped(INCARNATION)),
        ],
    );
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(
        transport
            .sent
            .iter()
            .map(|c| c.operation_kind)
            .collect::<Vec<_>>(),
        vec![OperationKind::RequestStop, OperationKind::Observe]
    );
    assert_eq!(report.proven, vec![seeded.request_id.clone()]);
    assert_eq!(inv_state(&store, &seeded), InvocationState::Done);
}

/// A restart mid-stop: the `request_stop` command is durable but its
/// answer never arrived — the crash window between the endpoint's
/// stop and the coordinator's receipt. The replay stage re-issues the
/// recorded intent verbatim; the proof it carries settles the writer.
#[test]
fn unreceipted_stop_intent_replays_verbatim() {
    let store = rig("stop-replay");
    let seeded = seed(&store, "stop-replay", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    live_writer(&store, &seeded);
    set_exec_state(&store, &seeded, ExecutionState::Stopping);
    let stop = record_command(&store, &seeded, OperationKind::RequestStop, 1, json!({}));

    let mut transport = FakeTransport::new(INCARNATION, vec![Step::Answer(stopped(INCARNATION))]);
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(
        transport.sent[0].command_digest, stop.command_digest,
        "the durable intent was replayed, not re-minted"
    );
    assert_eq!(report.proven, vec![seeded.request_id.clone()]);
    assert_eq!(inv_state(&store, &seeded), InvocationState::Done);
}

/// Ignored signals: the endpoint accepts every intent but the writer
/// stays provably alive — `stop_requested` then `running`, pass after
/// pass. Unanswerable liveness is bounded like every other fault and
/// fences `unanswerable` at the retry bound.
#[test]
fn ignored_signals_fence_unanswerable() {
    let store = rig("ignored");
    let seeded = seed(&store, "ignored", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    live_writer(&store, &seeded);
    set_exec_state(&store, &seeded, ExecutionState::Stopping);

    let mut script = Vec::new();
    for _ in 0..3 {
        script.push(Step::Answer(json!({"status": "stop_requested"})));
        script.push(Step::Answer(running()));
    }
    let mut transport = FakeTransport::new(INCARNATION, script);
    for _ in 0..3 {
        reconcile_once(&store, &config(), &mut transport, NOW).unwrap();
    }
    assert_eq!(
        cursor(&store, &seeded.request_id)
            .unwrap()
            .fenced_class
            .as_deref(),
        Some("unanswerable")
    );
    // The fence landed on a `stopping` Execution — the named Attention
    // still surfaces through the recorded remote_fence decision.
    assert!(
        fence_decisions(&store, &seeded.work_id)
            .iter()
            .any(|d| d.contains("unanswerable")),
        "a remote_fence decision names the class"
    );
    assert_eq!(
        attention_reasons(&store, &seeded.work_id),
        vec!["remote_fence".to_string()]
    );
}

/// Unverifiable liveness under the running drive: `unknown` answers
/// bound against `transport_max_retries` and fence `unanswerable`.
#[test]
fn unknown_answers_bound_to_unanswerable_fence() {
    let store = rig("unknown");
    let seeded = seed(&store, "unknown", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    live_writer(&store, &seeded);

    let mut transport = FakeTransport::new(
        INCARNATION,
        vec![
            Step::Answer(unknown("process_identity_unavailable")),
            Step::Answer(unknown("process_identity_unavailable")),
            Step::Answer(unknown("process_identity_unavailable")),
        ],
    );
    for _ in 0..3 {
        reconcile_once(&store, &config(), &mut transport, NOW).unwrap();
    }
    assert_eq!(
        cursor(&store, &seeded.request_id)
            .unwrap()
            .fenced_class
            .as_deref(),
        Some("unanswerable")
    );
}

/// The endpoint's replay fence refuses a recorded command id with
/// different bytes: the two ledgers disagree, so the reconcile fails
/// closed into `conflicting_replay` — nothing proceeds under
/// disagreement. (A `refused` result can only travel on the ops that
/// admit it; the replayed `start` is the carry here.)
#[test]
fn conflicting_replay_fences() {
    let store = rig("conflict");
    let seeded = seed(&store, "conflict", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    prepared(&store, &seeded);
    seeded_start(&store, &seeded, None); // unreceipted — replayed below

    let mut transport = FakeTransport::new(
        INCARNATION,
        vec![Step::Answer(refused("conflicting_replay"))],
    );
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(
        report.fenced,
        vec![(
            seeded.request_id.clone(),
            RemoteFenceClass::ConflictingReplay
        )]
    );
}

/// A local replay conflict — the stop drive re-mints a durable intent
/// under an operation id the ledger already holds with different bytes
/// — is the documented `ledger_conflict` fence, and the contested
/// request never blocks the pass for the other bindings.
#[test]
fn a_conflicting_ledger_write_fences_only_the_contested_request() {
    let store = rig("ledger-conflict");
    let contested = seed(&store, "contested", INCARNATION);
    set_exec_state(&store, &contested, ExecutionState::Running);
    live_writer(&store, &contested);
    set_exec_state(&store, &contested, ExecutionState::Stopping);
    // The stop drive mints `request_stop:2` — the ledger already holds
    // that id with different bytes, so the mint conflicts.
    let colliding = record_command(
        &store,
        &contested,
        OperationKind::RequestStop,
        2,
        json!({"bogus": true}),
    );
    attach_receipt(
        &store,
        &colliding,
        INCARNATION,
        json!({"status": "stop_requested"}),
    );

    let healthy = seed(&store, "healthy", INCARNATION);
    set_exec_state(&store, &healthy, ExecutionState::Running);
    live_writer(&store, &healthy);

    let mut transport = FakeTransport::new(INCARNATION, vec![Step::Answer(running())]);
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(
        report.fenced,
        vec![(
            contested.request_id.clone(),
            RemoteFenceClass::LedgerConflict
        )]
    );
    assert_eq!(
        cursor(&store, &contested.request_id)
            .unwrap()
            .fenced_class
            .as_deref(),
        Some("ledger_conflict")
    );
    assert_eq!(
        report.adopted,
        vec![healthy.request_id.clone()],
        "the contested request never blocks the pass"
    );
}

/// A `RemoteFence` fact write the ingest refuses (its deterministic
/// delivery id already holds different content) does not abort the
/// pass: the fence itself lands durably and the failure counts
/// against the fenced request alone.
#[test]
fn a_failed_fence_fact_still_fences_and_frees_the_pass() {
    let store = rig("fact-fail");
    let contested = seed(&store, "contested", INCARNATION);
    seeded_start(&store, &contested, None); // unreceipted start
    // Poison the fence fact's deterministic delivery id — a different
    // fact under `rec:<req>:fence:conflicting_replay` makes the real
    // report a refused reuse.
    land_observation(
        &store,
        &contested,
        &format!("rec:{}:fence:conflicting_replay", contested.request_id),
        ObservationFact::RemoteFence {
            request_id: contested.request_id.clone(),
            invocation_id: None,
            class: RemoteFenceClass::Unanswerable,
            detail: "a fact other than the fence this pass emits".into(),
        },
    );

    let healthy = seed(&store, "healthy", INCARNATION);
    set_exec_state(&store, &healthy, ExecutionState::Running);
    live_writer(&store, &healthy);

    let mut transport = FakeTransport::new(
        INCARNATION,
        vec![
            // The contested request's replayed start is refused as a
            // conflicting replay — emit_fence fires.
            Step::Answer(refused("conflicting_replay")),
            Step::Answer(running()),
        ],
    );
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    // The fence is durable and reported even though its fact write was
    // refused — the refusal counts as this request's fault.
    assert_eq!(
        report.fenced,
        vec![(
            contested.request_id.clone(),
            RemoteFenceClass::ConflictingReplay
        )]
    );
    assert_eq!(
        cursor(&store, &contested.request_id)
            .unwrap()
            .fenced_class
            .as_deref(),
        Some("conflicting_replay")
    );
    assert!(
        report
            .faults
            .iter()
            .any(|(id, d)| id == &contested.request_id && d.contains("fence fact")),
        "the refused fact write reports as a per-request fault"
    );
    assert_eq!(
        report.adopted,
        vec![healthy.request_id.clone()],
        "the refused fact write never blocks the pass"
    );
}

/// A typed per-request fault — an ingest that rejects a fact the
/// reconcile pass reports — defers only its request: the pass
/// reconciles every other binding.
#[test]
fn a_rejected_fact_report_defers_only_its_request() {
    let store = rig("rejected-fact");
    let contested = seed(&store, "contested", INCARNATION);
    seeded_start(&store, &contested, None); // unreceipted start
    // Poison the LaunchRefused fact's deterministic delivery id.
    land_observation(
        &store,
        &contested,
        &format!("rec:{}:refused:capability_missing", contested.request_id),
        ObservationFact::RemoteFence {
            request_id: contested.request_id.clone(),
            invocation_id: None,
            class: RemoteFenceClass::Unanswerable,
            detail: "different content under the delivery id".into(),
        },
    );

    let healthy = seed(&store, "healthy", INCARNATION);
    set_exec_state(&store, &healthy, ExecutionState::Running);
    live_writer(&store, &healthy);

    let mut transport = FakeTransport::new(
        INCARNATION,
        vec![
            // The replayed start is refused as a launch refusal — the
            // pass reports LaunchRefused, which the poisoned ingest
            // rejects as a delivery-id reuse.
            Step::Answer(refused("capability_missing")),
            Step::Answer(running()),
        ],
    );
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert!(
        report
            .faults
            .iter()
            .any(|(id, d)| id == &contested.request_id && d.contains("rejected")),
        "the rejected ingest defers its request as a reported fault"
    );
    assert!(
        !report
            .fenced
            .iter()
            .any(|(id, _)| id == &contested.request_id),
        "a transient refusal takes no fence"
    );
    assert_eq!(
        report.adopted,
        vec![healthy.request_id.clone()],
        "one request's fault never blocks the pass"
    );
}

/// A corrupt durable row is never silently replayed: a binding whose
/// stored body no longer matches its digest fails verification and
/// fences `record_corrupt`.
#[test]
fn corrupt_binding_fences_record_corrupt() {
    let db = tmp_root("corrupt").join("store.db");
    let store = SqliteStore::open(&db, 1).unwrap();
    let seeded = seed(&store, "corrupt", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    drop(store);
    // Tamper with the durable binding body — the digest no longer
    // covers it, so `fields()` refuses the row on read.
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch("UPDATE executor_bindings SET binding_body=X'7b7d';")
        .unwrap();
    let store = SqliteStore::open(&db, 1).unwrap();

    let mut transport = FakeTransport::new(INCARNATION, vec![]);
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert!(
        transport.sent.is_empty(),
        "a corrupt row is fenced before any wire contact"
    );
    assert_eq!(
        report.fenced,
        vec![(seeded.request_id.clone(), RemoteFenceClass::RecordCorrupt)]
    );
}

/// A durable `refused` start whose reason proves the start never ran
/// needs no wire contact at all: the recorded answer resolves the
/// writer as a launch refusal and the invocation abandons.
#[test]
fn refused_start_reports_launch_refused() {
    let store = rig("refused");
    let seeded = seed(&store, "refused", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    seeded_start(&store, &seeded, Some(refused("capability_missing")));

    let mut transport = FakeTransport::new(INCARNATION, vec![]);
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert!(transport.sent.is_empty());
    assert_eq!(report.refused, vec![seeded.request_id.clone()]);
    assert_eq!(inv_state(&store, &seeded), InvocationState::Abandoned);
}

/// A bound request that was never started is dispatch's problem, not
/// reconciliation's — the pass leaves it untouched.
#[test]
fn bound_never_started_awaits_dispatch() {
    let store = rig("awaiting");
    let seeded = seed(&store, "awaiting", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);

    let mut transport = FakeTransport::new(INCARNATION, vec![]);
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert!(transport.sent.is_empty());
    assert_eq!(report.awaiting_dispatch, vec![seeded.request_id.clone()]);
}

/// The persisted backoff slot holds a request until its time — a pass
/// inside the window sends nothing.
#[test]
fn backoff_gate_holds_until_the_slot() {
    let store = rig("backoff");
    let seeded = seed(&store, "backoff", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    live_writer(&store, &seeded);
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertExecutorReconcile {
                cursor: ExecutorReconcile {
                    request_id: seeded.request_id.clone(),
                    consecutive_faults: 1,
                    fenced_class: None,
                    next_attempt_unix_ms: (NOW + 600) * 1000,
                    updated_seq: 1,
                    settled: false,
                },
                expected_seq: 0,
            })
        })
        .unwrap();

    let mut transport = FakeTransport::new(INCARNATION, vec![]);
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert!(transport.sent.is_empty());
    assert_eq!(report.held, vec![seeded.request_id.clone()]);
}

// =====================================================================
// ensure_started — the idempotent start primitive
// =====================================================================

/// `ensure_started` mints the one start a request admits — persist
/// before send — and a second call returns the recorded result
/// without touching the wire.
#[test]
fn ensure_started_mints_once_and_replays() {
    let store = rig("ensure");
    let seeded = seed(&store, "ensure", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);

    let mut transport = FakeTransport::new(
        INCARNATION,
        vec![Step::Answer(json!({
            "status": "started",
            "process": {"evidence_ref": "ev-1", "identity_digest": "f".repeat(64)}
        }))],
    );
    let first = ensure_started(&store, &config(), &mut transport, &seeded.request_id, NOW).unwrap();
    assert!(matches!(first, StartOutcome::Started { .. }));
    assert_eq!(transport.sent.len(), 1);

    // The second call is the replayed record — no wire, no second
    // start row.
    let second =
        ensure_started(&store, &config(), &mut transport, &seeded.request_id, NOW).unwrap();
    assert!(matches!(second, StartOutcome::Started { .. }));
    assert_eq!(transport.sent.len(), 1, "the recorded result replays");
    assert_eq!(
        ops(&store, &seeded.request_id)
            .iter()
            .filter(|o| o.operation_kind == OperationKind::Start)
            .count(),
        1
    );
}

/// A start committed before its answer was lost replays the recorded
/// bytes — `ensure_started` never mints a replacement.
#[test]
fn ensure_started_replays_an_unreceipted_start() {
    let store = rig("ensure-replay");
    let seeded = seed(&store, "ensure-replay", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    let start = seeded_start(&store, &seeded, None);

    let mut transport = FakeTransport::new(
        INCARNATION,
        vec![Step::Answer(json!({
            "status": "started",
            "process": {"evidence_ref": "ev-1", "identity_digest": "f".repeat(64)}
        }))],
    );
    let outcome =
        ensure_started(&store, &config(), &mut transport, &seeded.request_id, NOW).unwrap();

    assert!(matches!(outcome, StartOutcome::Started { .. }));
    assert_eq!(transport.sent[0].command_digest, start.command_digest);
    assert_eq!(transport.sent.len(), 1);
}

/// A stored `refused`/`limit_exceeded` start answer naming a bound
/// other than `execution_slots` is the operation's durable verdict —
/// contract §4 scopes the transient busy answer to the execution-slot
/// bound alone: `ensure_started` replays the sealed receipt verbatim
/// instead of stripping it and re-running admission over the wire
/// (#696 review). The outcome stays `Unknown` — an ambiguous refusal
/// cannot prove the writer never ran.
#[test]
fn ensure_started_replays_a_foreign_scope_refusal_verbatim() {
    let store = rig("ensure-foreign-scope");
    let seeded = seed(&store, "ensure-foreign-scope", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    seeded_start(
        &store,
        &seeded,
        Some(json!({
            "status": "refused",
            "reason": "limit_exceeded",
            "limit_scope": "verify_task_bytes"
        })),
    );

    let mut transport = FakeTransport::new(INCARNATION, vec![]);
    let outcome =
        ensure_started(&store, &config(), &mut transport, &seeded.request_id, NOW).unwrap();

    assert!(
        transport.sent.is_empty(),
        "the sealed durable verdict replays verbatim — nothing resends: {:?}",
        transport.sent
    );
    assert!(
        matches!(outcome, StartOutcome::Unknown { .. }),
        "an ambiguous refusal stays possibly-live, never a settled refusal: {outcome:?}"
    );
    assert!(
        ops(&store, &seeded.request_id)
            .iter()
            .find(|o| o.operation_kind == OperationKind::Start)
            .is_some_and(|o| o.receipt_body.is_some()),
        "the durable verdict is never stripped"
    );
}

/// A start under a foreign incarnation is refused before any send —
/// the reconcile pass owns the fencing decision.
#[test]
fn ensure_started_refuses_a_foreign_incarnation() {
    let store = rig("ensure-foreign");
    let seeded = seed(&store, "ensure-foreign", INCARNATION);
    prepared(&store, &seeded);

    let mut transport = FakeTransport::new("boot-2", vec![]);
    let outcome =
        ensure_started(&store, &config(), &mut transport, &seeded.request_id, NOW).unwrap();

    assert_eq!(outcome, StartOutcome::ForeignIncarnation);
    assert!(transport.sent.is_empty());
}

/// A chunked prepare's op ids do not sort by ordinal —
/// `prepare:12` precedes `prepare:9` textually — so the recorded
/// `prepared` receipt on the finalize leg must be found by issue
/// order, not by the largest id bytes. A crash between a
/// many-chunked prepare and the start mint still recovers.
#[test]
fn ensure_started_finds_prepared_past_nine_chunked_legs() {
    let store = rig("ensure-chunked");
    let seeded = seed(&store, "ensure-chunked", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    // Twelve legs: declare/chunks answered `pending`, the finalize
    // answered `prepared`. `prepare:12` sorts before `prepare:9`
    // lexicographically, so id-order picks a `pending` leg.
    for ordinal in 1..=11 {
        let command = record_command(&store, &seeded, OperationKind::Prepare, ordinal, json!({}));
        attach_receipt(
            &store,
            &command,
            INCARNATION,
            json!({"status": "pending", "transfer_id": "tr-1", "next_offset": 64}),
        );
    }
    let finalize = record_command(&store, &seeded, OperationKind::Prepare, 12, json!({}));
    attach_receipt(
        &store,
        &finalize,
        INCARNATION,
        json!({"status": "prepared", "prepared_id": "prep-1"}),
    );

    let mut transport = FakeTransport::new(
        INCARNATION,
        vec![Step::Answer(json!({
            "status": "started",
            "process": {"evidence_ref": "ev-1", "identity_digest": "f".repeat(64)}
        }))],
    );
    let outcome =
        ensure_started(&store, &config(), &mut transport, &seeded.request_id, NOW).unwrap();

    assert!(
        matches!(outcome, StartOutcome::Started { .. }),
        "the recorded prepare sequence must yield its prepared answer: {outcome:?}"
    );
    assert_eq!(transport.sent.len(), 1);
}

/// No `prepared` receipt — no start may be minted.
#[test]
fn ensure_started_requires_prepared() {
    let store = rig("ensure-unprepared");
    let seeded = seed(&store, "ensure-unprepared", INCARNATION);

    let mut transport = FakeTransport::new(INCARNATION, vec![]);
    let outcome =
        ensure_started(&store, &config(), &mut transport, &seeded.request_id, NOW).unwrap();

    assert_eq!(outcome, StartOutcome::Unprepared);
    assert!(transport.sent.is_empty());
}

/// A fenced request sends nothing through `ensure_started` either —
/// even a recorded-but-unreceipted start waits on the reconcile pass.
#[test]
fn ensure_started_refuses_a_fenced_request() {
    let store = rig("ensure-fenced");
    let seeded = seed(&store, "ensure-fenced", INCARNATION);
    prepared(&store, &seeded);
    seeded_start(&store, &seeded, None); // recorded, unanswered
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertExecutorReconcile {
                cursor: ExecutorReconcile {
                    request_id: seeded.request_id.clone(),
                    consecutive_faults: 0,
                    fenced_class: Some("transport_exhausted".into()),
                    next_attempt_unix_ms: 0,
                    updated_seq: 1,
                    settled: false,
                },
                expected_seq: 0,
            })
        })
        .unwrap();

    let mut transport = FakeTransport::new(INCARNATION, vec![]);
    let outcome =
        ensure_started(&store, &config(), &mut transport, &seeded.request_id, NOW).unwrap();

    assert_eq!(outcome, StartOutcome::Fenced);
    assert!(transport.sent.is_empty());
}

/// A bound-incarnation `stopped` proof on record closes the start
/// question: replaying the recorded `started` receipt must never
/// resurrect liveness for a writer already proven gone — the same
/// shape `writer_state` calls `Terminal`.
#[test]
fn ensure_started_never_resurrects_a_terminal_writer() {
    let store = rig("terminal-start");
    let seeded = seed(&store, "terminal-start", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    live_writer(&store, &seeded); // start + `started` receipt on record
    // A bound-incarnation `stopped` proof then lands.
    let observe = record_command(&store, &seeded, OperationKind::Observe, 1, json!({}));
    attach_receipt(&store, &observe, INCARNATION, stopped(INCARNATION));

    let mut transport = FakeTransport::new(INCARNATION, vec![]);
    let outcome =
        ensure_started(&store, &config(), &mut transport, &seeded.request_id, NOW).unwrap();

    assert_eq!(outcome, StartOutcome::Terminal);
    assert!(
        transport.sent.is_empty(),
        "the recorded start is never replayed against a terminal proof"
    );
}

/// Contract §8: a minted operation carries the absolute deadline, the
/// coordinator's send time, and the remaining budget — the payload
/// never stuffs a mint-time remainder into the absolute field.
#[test]
fn a_minted_start_carries_the_absolute_deadline_triple() {
    let store = rig("deadline-triple");
    let seeded = seed(&store, "deadline-triple", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    prepared(&store, &seeded);

    let mut transport = FakeTransport::new(
        INCARNATION,
        vec![Step::Answer(json!({
            "status": "started",
            "process": {"evidence_ref": "ev-1", "identity_digest": "f".repeat(64)}
        }))],
    );
    let outcome =
        ensure_started(&store, &config(), &mut transport, &seeded.request_id, NOW).unwrap();
    assert!(matches!(outcome, StartOutcome::Started { .. }));

    let start = ops(&store, &seeded.request_id)
        .into_iter()
        .find(|o| o.operation_kind == OperationKind::Start)
        .unwrap();
    let command = ExecutorCommandV1::parse(&start.command_body).unwrap();
    assert_eq!(
        command.payload["deadline_unix_ms"],
        json!((NOW + 3600) * 1000),
        "the absolute deadline — never the mint-time remainder"
    );
    assert_eq!(command.payload["sent_unix_ms"], json!(NOW * 1000));
    assert_eq!(command.payload["remaining_ms"], json!(3600 * 1000));
}

// =====================================================================
// The remote-bound boundary in the local loops
// =====================================================================

/// A remote-bound writer blocks the local stop-settle: with every
/// unresolved writer remote, `drive_stops` neither signals nor mints
/// the all-resolved exit fact — the reconcile pass owns the proof.
#[test]
fn remote_bound_writer_blocks_local_settle() {
    let store = rig("local-guard");
    let seeded = seed(&store, "local-guard", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Stopping);

    let sup = Supervisor::new(
        PosixProcessControl,
        tmp_root("local-guard-ws"),
        vec![],
        config(),
    );
    sup.drive_stops_scoped(&store, NOW, None, &mut || NOW, None)
        .unwrap();

    assert_eq!(
        inv_state(&store, &seeded),
        InvocationState::Running,
        "the local settle must not release a remote writer"
    );
    assert_eq!(
        exec_state(&store, &seeded.execution_id),
        ExecutionState::Stopping
    );
}

/// The stop intent a cancelled request's settle runs against.
fn set_stopping(store: &SqliteStore, seeded: &Seeded) {
    let mut execution = store
        .transact(|tx| tx.execution(&seeded.execution_id))
        .unwrap()
        .unwrap();
    let expected = execution.state.clone();
    execution.state = ExecutionState::Stopping;
    execution.desired_action = Some(DesiredAction::Cancel);
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: expected,
            })
        })
        .unwrap();
}

/// The consumed mark the dispatch gate leaves on a request whose
/// Execution stopped wanting a launch — no Invocation is ever minted.
fn tombstone(store: &SqliteStore, seeded: &Seeded) {
    store
        .transact(|tx| {
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: seeded.request_id.clone(),
            })
        })
        .unwrap();
}

fn local_supervisor(tag: &str) -> Supervisor<PosixProcessControl> {
    Supervisor::new(
        PosixProcessControl,
        tmp_root(&format!("{tag}-ws")),
        vec![],
        config(),
    )
}

/// A second request bound to the same endpoint under the same
/// Execution — the successor row a retry leaves beside the original
/// request's resolved Invocation.
fn seed_successor_request(store: &SqliteStore, seeded: &Seeded, seq: usize) -> Seeded {
    let request_id = format!("{}:inv:{}", seeded.execution_id.0, seq);
    let invocation_id = store.transact(|tx| tx.alloc_id("inv")).unwrap();
    let request_digest = "b".repeat(64);
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertRequest {
                request: InvocationRequest {
                    request_id: request_id.clone(),
                    work_id: seeded.work_id.clone(),
                    execution_id: seeded.execution_id.clone(),
                    role: InvocationRole::Coding,
                    spec_revision: 1,
                    payload: json!({}),
                    adapter_binding: None,
                    placement: None,
                    resume_note: None,
                },
            })?;
            tx.apply(&Effect::InsertExecutorBinding {
                binding: ExecutorBinding::new(ExecutorBindingFields {
                    installation_id: "install-a".into(),
                    endpoint_id: "executor-a".into(),
                    endpoint_identity_digest: "e".repeat(64),
                    bound_incarnation_id: INCARNATION.into(),
                    protocol_version: EXECUTOR_PROTOCOL_V1.into(),
                    capabilities_digest: "c".repeat(64),
                    launch_config_digest: "d".repeat(64),
                    request_id: request_id.clone(),
                    invocation_id: invocation_id.clone(),
                    request_digest: request_digest.clone(),
                    deadline_unix_ms: (NOW + 3600) * 1000,
                    limits: ExecutorLimits {
                        max_input_bytes: 64 * 1024 * 1024,
                        max_output_bytes: 64 * 1024 * 1024,
                        max_item_count: 32,
                        operation_timeout_ms: 3_600_000,
                    },
                })
                .unwrap(),
            })?;
            Ok(())
        })
        .unwrap();
    Seeded {
        request_id,
        invocation_id,
        work_id: seeded.work_id.clone(),
        execution_id: seeded.execution_id.clone(),
        request_digest,
    }
}

/// The resolved record of a request's earlier writer.
fn resolve_invocation(store: &SqliteStore, seeded: &Seeded, to: InvocationState) {
    let mut invocation = store
        .transact(|tx| tx.invocation_for_request(&seeded.request_id))
        .unwrap()
        .unwrap();
    let expected = invocation.state;
    invocation.state = to;
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateInvocation {
                invocation,
                expected_state: expected,
            })
        })
        .unwrap();
}

/// #711: a remote-bound request that recorded no start can never
/// produce a writer once its Execution stops — the durable binding
/// alone is not a live writer, so the local drive settles the
/// stopping Execution against the surviving request row.
#[test]
fn a_bound_request_without_start_or_invocation_settles_locally() {
    let store = rig("bound-only-settle");
    let seeded = seed_pending(&store, "bound-only-settle", INCARNATION);
    set_stopping(&store, &seeded);
    tombstone(&store, &seeded);

    local_supervisor("bound-only-settle")
        .drive_stops_scoped(&store, NOW, None, &mut || NOW, None)
        .unwrap();

    assert_eq!(
        exec_state(&store, &seeded.execution_id),
        ExecutionState::Cancelled,
        "no possibly-live writer exists for a request that never started"
    );
}

/// #711's guard rail: a tombstoned remote-bound request whose recorded
/// start was never answered still admits a possibly-live writer — the
/// local settle releases nothing under it; the reconcile pass owns the
/// proof.
#[test]
fn unreceipted_remote_start_without_invocation_blocks_local_settle() {
    let store = rig("unreceipted-settle-block");
    let seeded = seed_pending(&store, "unreceipted-settle-block", INCARNATION);
    seeded_start(&store, &seeded, None);
    set_stopping(&store, &seeded);
    tombstone(&store, &seeded);

    local_supervisor("unreceipted-settle-block")
        .drive_stops_scoped(&store, NOW, None, &mut || NOW, None)
        .unwrap();

    assert_eq!(
        exec_state(&store, &seeded.execution_id),
        ExecutionState::Stopping,
        "a possibly-live remote writer blocks the local settle"
    );
}

/// #711 (review): a resolved Invocation must not mask a newer tombstoned
/// remote-bound request — the guard inspects every request row no
/// Invocation covers, not only the zero-invocation case.
#[test]
fn a_resolved_invocation_does_not_mask_a_live_remote_tombstone() {
    let store = rig("masked-tombstone");
    let seeded = seed(&store, "masked-tombstone", INCARNATION);
    resolve_invocation(&store, &seeded, InvocationState::Done);
    // A newer request bound to the same endpoint recorded a start that
    // was never answered, then tombstoned without an Invocation.
    let successor = seed_successor_request(&store, &seeded, 1);
    seeded_start(&store, &successor, None);
    set_stopping(&store, &seeded);
    tombstone(&store, &successor);

    local_supervisor("masked-tombstone")
        .drive_stops_scoped(&store, NOW, None, &mut || NOW, None)
        .unwrap();

    assert_eq!(
        exec_state(&store, &seeded.execution_id),
        ExecutionState::Stopping,
        "the resolved invocation's request is not the settle's only witness"
    );
}

/// #711 (review): a request row still pending is not dispatch-finished —
/// a remote-bound one may already hold a committed binding (or a
/// prepared op) its dispatch can still mint a start under, the shape a
/// concurrent consume pass leaves between the Ready gate and the start
/// commit. The settle must wait on the durable consume mark before it
/// can release the Execution; once the mark lands with no recorded
/// start the writer question is closed and the settle proceeds.
#[test]
fn an_unconsumed_bound_request_blocks_the_stop_settle() {
    let store = rig("pending-bound-settle");
    let seeded = seed_pending(&store, "pending-bound-settle", INCARNATION);
    set_stopping(&store, &seeded);
    // No tombstone: the consume mark is the durable witness that
    // dispatch is finished, and it has not landed for this request.

    local_supervisor("pending-bound-settle")
        .drive_stops_scoped(&store, NOW, None, &mut || NOW, None)
        .unwrap();

    assert_eq!(
        exec_state(&store, &seeded.execution_id),
        ExecutionState::Stopping,
        "a request whose dispatch can still mint a start holds the settle"
    );

    // The gate's tombstone is the durable 'dispatch finished' answer:
    // no start was ever recorded under the binding, so the writer
    // question closes empty and the settle proceeds.
    tombstone(&store, &seeded);
    local_supervisor("pending-bound-settle")
        .drive_stops_scoped(&store, NOW, None, &mut || NOW, None)
        .unwrap();

    assert_eq!(
        exec_state(&store, &seeded.execution_id),
        ExecutionState::Cancelled
    );
}

/// #711's remote half of the wedge: a tombstoned request has no
/// pending dispatch left to replay its unanswered start, so the
/// reconcile pass drives the durable stop intent itself — and the
/// bound `stopped` proof it lands then lets the local settle fire.
/// The start replay's answer stays transient (`refused:limit_exceeded`
/// seals on neither ledger) so the writer reaches the gate still
/// `UnreceiptedStart`: only the consumed-residue arm
/// (`UnreceiptedStart && invocation.is_none() && !request_pending`)
/// can let the drive proceed. A never-admitted start leaves the
/// endpoint record `prepared`, so the real endpoint pairs it with the
/// fresh durable intent into a bound `never_started` proof (#756) —
/// `stopped` at `request_stop` is the answer a live endpoint gives.
#[test]
fn a_stopping_execution_drives_the_stop_for_an_unreceipted_start_without_invocation() {
    let store = rig("stop-drive-zero-inv");
    let seeded = seed_pending(&store, "stop-drive-zero-inv", INCARNATION);
    seeded_start(&store, &seeded, None);
    set_stopping(&store, &seeded);
    tombstone(&store, &seeded);

    let mut transport = FakeTransport::new(
        INCARNATION,
        vec![
            // The start replay gets a transient busy answer — sealed
            // on neither ledger, the start stands unreceipted.
            Step::Answer(refused("limit_exceeded")),
            Step::Answer(stopped(INCARNATION)),
        ],
    );
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert!(
        transport
            .sent
            .iter()
            .any(|c| c.operation_kind == OperationKind::RequestStop),
        "the possibly-live recorded start gets its durable stop intent"
    );
    assert!(
        report.awaiting_dispatch.is_empty(),
        "a consumed request has no pending dispatch to defer to"
    );

    // The bound `stopped` proof the drive recorded resolves the writer;
    // the next local pass settles the Execution against the request row.
    local_supervisor("stop-drive-zero-inv")
        .drive_stops_scoped(&store, NOW, None, &mut || NOW, None)
        .unwrap();
    assert_eq!(
        exec_state(&store, &seeded.execution_id),
        ExecutionState::Cancelled
    );
}

/// A corrupt ops ledger is never proof the writer is gone — but it is
/// also not a licence to stop enforcing everyone else's stop: the
/// settle check fails closed for the one request (that Execution
/// stays `Stopping`), and the sweep still reaches the next
/// stop-wanting Execution, the same per-request boundary the
/// reconcile driver's `record_corrupt` fence draws.
#[test]
fn a_corrupt_ledger_blocks_only_its_own_settle() {
    let db = tmp_root("corrupt-settle").join("store.db");
    let store = SqliteStore::open(&db, 1).unwrap();
    let corrupt = seed_pending(&store, "corrupt-settle-a", INCARNATION);
    seeded_start(&store, &corrupt, None);
    set_stopping(&store, &corrupt);
    tombstone(&store, &corrupt);
    let clean = seed_pending(&store, "corrupt-settle-b", INCARNATION);
    set_stopping(&store, &clean);
    tombstone(&store, &clean);
    drop(store);
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch(&format!(
            "UPDATE executor_operations SET command_body=X'7b7d' \
             WHERE request_id='{}';",
            corrupt.request_id
        ))
        .unwrap();
    let store = SqliteStore::open(&db, 1).unwrap();

    local_supervisor("corrupt-settle")
        .drive_stops_scoped(&store, NOW, None, &mut || NOW, None)
        .unwrap();

    assert_eq!(
        exec_state(&store, &corrupt.execution_id),
        ExecutionState::Stopping,
        "the corrupt ledger fails closed — that Execution cannot settle"
    );
    assert_eq!(
        exec_state(&store, &clean.execution_id),
        ExecutionState::Cancelled,
        "one corrupt row must not abort the sweep for the next Execution"
    );
}

/// A corrupt binding row is held to the same per-request rule as a
/// corrupt ops ledger: the `executor_binding` read itself fails
/// integrity, the settle check fails closed for that one request (the
/// Execution stays `Stopping`), and the sweep still reaches the next
/// stop-wanting Execution.
#[test]
fn a_corrupt_binding_blocks_only_its_own_settle() {
    let db = tmp_root("corrupt-binding").join("store.db");
    let store = SqliteStore::open(&db, 1).unwrap();
    let corrupt = seed_pending(&store, "corrupt-binding-a", INCARNATION);
    seeded_start(&store, &corrupt, None);
    set_stopping(&store, &corrupt);
    tombstone(&store, &corrupt);
    let clean = seed_pending(&store, "corrupt-binding-b", INCARNATION);
    set_stopping(&store, &clean);
    tombstone(&store, &clean);
    drop(store);
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch(&format!(
            "UPDATE executor_bindings SET binding_body=X'7b7d' \
             WHERE request_id='{}';",
            corrupt.request_id
        ))
        .unwrap();
    let store = SqliteStore::open(&db, 1).unwrap();

    local_supervisor("corrupt-binding")
        .drive_stops_scoped(&store, NOW, None, &mut || NOW, None)
        .unwrap();

    assert_eq!(
        exec_state(&store, &corrupt.execution_id),
        ExecutionState::Stopping,
        "the corrupt binding fails closed — that Execution cannot settle"
    );
    assert_eq!(
        exec_state(&store, &clean.execution_id),
        ExecutionState::Cancelled,
        "one corrupt row must not abort the sweep for the next Execution"
    );
}

// =====================================================================
// Bounded reads (#733)
// =====================================================================

/// The per-pass `executor_operations` read is what a 2.9 GB ledger
/// costs: a request whose bound terminal proof is adopted while its
/// Invocation stands resolved owes the pass nothing further. The
/// cursor records `settled`, and every later pass returns before the
/// ledger read — nothing reported, nothing sent.
#[test]
fn a_terminal_adopted_request_settles_and_later_passes_skip_the_ledger() {
    let store = rig("settle-terminal");
    let seeded = seed(&store, "settle-terminal", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Running);
    live_writer(&store, &seeded);
    let observe = record_command(&store, &seeded, OperationKind::Observe, 1, json!({}));
    attach_receipt(&store, &observe, INCARNATION, stopped(INCARNATION));
    let mut transport = FakeTransport::new(INCARNATION, vec![]);

    // The productive adoption pass resolves the writer — settling is
    // the *next* pass's job.
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();
    assert!(report.proven.contains(&seeded.request_id));
    assert_eq!(inv_state(&store, &seeded), InvocationState::Done);
    assert!(
        !cursor(&store, &seeded.request_id).is_some_and(|c| c.settled),
        "the pass that resolves the writer does not settle"
    );

    // The adoption is durable and reported — this pass settles.
    let report = reconcile_once(&store, &config(), &mut transport, NOW + 1).unwrap();
    assert!(report.proven.contains(&seeded.request_id));
    assert!(
        cursor(&store, &seeded.request_id).is_some_and(|c| c.settled),
        "a non-productive terminal adoption settles the cursor"
    );

    // Settled: the pass returns before the ledger read.
    let report = reconcile_once(&store, &config(), &mut transport, NOW + 2).unwrap();
    assert!(report.proven.is_empty());
    assert!(report.faults.is_empty());
    assert!(transport.sent.is_empty());
}

/// A fenced request never settles: the `RemoteFence` fact's
/// at-least-once repair duty outlives the terminal adoption, so the
/// ledger read — and the refence gate past it — keep running.
#[test]
fn a_fenced_request_never_settles() {
    let store = rig("fenced-no-settle");
    let seeded = seed(&store, "fenced-no-settle", INCARNATION);
    live_writer(&store, &seeded);
    let observe = record_command(&store, &seeded, OperationKind::Observe, 1, json!({}));
    attach_receipt(&store, &observe, INCARNATION, stopped(INCARNATION));
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertExecutorReconcile {
                cursor: ExecutorReconcile {
                    request_id: seeded.request_id.clone(),
                    consecutive_faults: 0,
                    fenced_class: Some("transport_exhausted".into()),
                    next_attempt_unix_ms: 0,
                    updated_seq: 1,
                    settled: false,
                },
                expected_seq: 0,
            })
        })
        .unwrap();
    let mut transport = FakeTransport::new(INCARNATION, vec![]);

    reconcile_once(&store, &config(), &mut transport, NOW).unwrap();
    reconcile_once(&store, &config(), &mut transport, NOW + 1).unwrap();

    assert!(
        !cursor(&store, &seeded.request_id).is_some_and(|c| c.settled),
        "a fenced request keeps its repair duty — never settled"
    );
    assert!(
        fence_decisions(&store, &seeded.work_id)
            .iter()
            .any(|d| d.contains("transport_exhausted")),
        "the durable terminal receipt must not strand the refence arm — \
         the fence fact is still re-reported after the adoption"
    );
}

/// Inside the persisted backoff window the pass returns before the
/// operation-ledger read: a ledger row that would fail integrity
/// verification reports `held`, never a `record_corrupt` fence (#733).
#[test]
fn a_backoff_held_request_reports_held_without_reading_the_ledger() {
    let db = tmp_root("held-before-ledger").join("store.db");
    let store = SqliteStore::open(&db, 1).unwrap();
    let seeded = seed(&store, "held-before-ledger", INCARNATION);
    live_writer(&store, &seeded);
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertExecutorReconcile {
                cursor: ExecutorReconcile {
                    request_id: seeded.request_id.clone(),
                    consecutive_faults: 1,
                    fenced_class: None,
                    next_attempt_unix_ms: (NOW + 600) * 1000,
                    updated_seq: 1,
                    settled: false,
                },
                expected_seq: 0,
            })
        })
        .unwrap();
    drop(store);
    // Tamper with a durable operation body — a pass that reads the
    // ledger fences `record_corrupt`; a pass that returns `held`
    // first never pays for the read.
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch("UPDATE executor_operations SET command_body=X'7b7d';")
        .unwrap();
    let store = SqliteStore::open(&db, 1).unwrap();

    let mut transport = FakeTransport::new(INCARNATION, vec![]);
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(report.held, vec![seeded.request_id.clone()]);
    assert!(report.fenced.is_empty());
    assert!(report.faults.is_empty());
}

// =====================================================================
// Stale-binding settlement (#756)
// =====================================================================

/// The production residue of #756: a pending request's start op
/// carries a sealed `refused:limit_exceeded` — the legacy shape rows
/// sealed before the transient-admission rule — on an incarnation the
/// endpoint no longer runs. The pass does not trust the stored busy
/// status: it resends the recorded start under the live session, and
/// the endpoint's own verdict settles the question — `refused` for a
/// record that never passed `prepared` is sealed over the stale row,
/// the writer question closes `known_not_started`-equivalent, and the
/// cursor settles. A repeated pass is a no-op.
#[test]
fn a_dead_incarnation_pending_refused_binding_settles() {
    let store = rig("dead-refused");
    let seeded = seed_pending(&store, "dead-refused", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    let start = seeded_start(&store, &seeded, Some(refused("limit_exceeded")));

    // The endpoint's durable record is still `prepared`: the answer is
    // the incarnation_mismatch a live responder gives a command bound
    // to the dead one — honest proof the admission never spawned.
    let mut transport = FakeTransport::new(
        "boot-2",
        vec![Step::Answer(refused("incarnation_mismatch"))],
    );
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(transport.sent.len(), 1);
    assert_eq!(
        transport.sent[0].command_digest, start.command_digest,
        "the recorded start is resent verbatim for the endpoint's own verdict"
    );
    assert!(report.fenced.is_empty());
    assert!(
        cursor(&store, &seeded.request_id).is_some_and(|c| c.settled),
        "the dead-incarnation binding settles on the fresh sealed verdict"
    );
    // The fresh refusal superseded the stored busy status — the stored
    // receipt itself was stripped before the resend, never replayed as
    // truth.
    let recorded = ops(&store, &seeded.request_id)
        .into_iter()
        .find(|o| o.operation_kind == OperationKind::Start)
        .unwrap();
    let receipt = ExecutorReceiptV1::parse(&recorded.receipt_body.unwrap()).unwrap();
    assert_eq!(
        receipt.result.get("reason").and_then(|r| r.as_str()),
        Some("incarnation_mismatch")
    );

    // Repeated reconciliation is idempotent: the settled cursor
    // returns before the ledger read and reports nothing.
    let report = reconcile_once(&store, &config(), &mut transport, NOW + 1).unwrap();
    assert!(report.awaiting_dispatch.is_empty());
    assert!(report.faults.is_empty());
    assert_eq!(transport.sent.len(), 1, "a settled binding sends nothing");
}

/// The feared shape behind the stored busy status: the recorded start
/// was replayed under the bound incarnation, spawned a writer, and
/// the `started` answer was lost — the stale `refused:limit_exceeded`
/// receipt remained while a writer may be live. On the dead-incarnation
/// resend the endpoint replays the recorded spawn, the `started`
/// verdict seals over the stale row, and the changed-incarnation rule
/// fences the possibly-live writer — but only after the bounded probes
/// spend the persisted fault budget, since the endpoint's own settle
/// sweep may still commit the stop proof a later probe adopts (#756,
/// #758 reviews).
#[test]
fn a_dead_incarnation_pending_start_that_spawned_fences() {
    let store = rig("dead-spawned");
    let seeded = seed_pending(&store, "dead-spawned", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    seeded_start(&store, &seeded, Some(refused("limit_exceeded")));

    let mut transport = FakeTransport::new(
        "boot-2",
        vec![
            // The resend: the endpoint's durable record holds the
            // spawned writer the lost answer hid.
            Step::Answer(json!({
                "status": "started",
                "process": {"evidence_ref": "ev-1", "identity_digest": "f".repeat(64)}
            })),
            // The bounded incarnation-change probes: no bound stop
            // proof on any of them.
            Step::Answer(running()),
            Step::Answer(running()),
            Step::Answer(running()),
            Step::Answer(running()),
        ],
    );
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(transport.sent.len(), 2);
    assert!(
        report.fenced.is_empty(),
        "the first non-adoptable probe counts a fault, never the fence"
    );
    assert_eq!(report.faults.len(), 1);
    assert!(
        !cursor(&store, &seeded.request_id).is_some_and(|c| c.settled),
        "a possibly-live writer is never settled away"
    );

    // The probes pace one shared window apart; only a fourth
    // non-adoptable answer — once the settle window the endpoint can
    // need in full has elapsed — lands the unchanged incarnation
    // fence.
    let report = reconcile_once(&store, &config(), &mut transport, NOW + 30).unwrap();
    assert!(report.fenced.is_empty());
    assert_eq!(report.faults.len(), 1);
    let report = reconcile_once(&store, &config(), &mut transport, NOW + 60).unwrap();
    assert!(report.fenced.is_empty());
    let report = reconcile_once(&store, &config(), &mut transport, NOW + 90).unwrap();

    assert_eq!(transport.sent.len(), 5);
    assert_eq!(
        report.fenced,
        vec![(
            seeded.request_id.clone(),
            RemoteFenceClass::IncarnationChanged
        )],
        "a possibly-live writer under a changed incarnation fences once the probe budget exhausts"
    );
    assert!(
        !cursor(&store, &seeded.request_id).is_some_and(|c| c.settled),
        "a possibly-live writer is never settled away"
    );
    // The stale busy status is gone — the durable start record now
    // carries the live verdict the endpoint actually gave.
    let recorded = ops(&store, &seeded.request_id)
        .into_iter()
        .find(|o| o.operation_kind == OperationKind::Start)
        .unwrap();
    let receipt = ExecutorReceiptV1::parse(&recorded.receipt_body.unwrap()).unwrap();
    assert_eq!(
        receipt.result.get("status").and_then(|s| s.as_str()),
        Some("started")
    );
}

/// The same resend under an endpoint whose record cannot prove the
/// start outcome: `unknown` seals over the stale busy status and the
/// writer stays possibly-live. The changed incarnation still answers
/// it — but only once the bounded probes spend their fault budget:
/// until then the endpoint's own settle sweep can still commit the
/// bound proof a later probe adopts (#758).
#[test]
fn a_dead_incarnation_pending_start_unproven_fences() {
    let store = rig("dead-unknown");
    let seeded = seed_pending(&store, "dead-unknown", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    seeded_start(&store, &seeded, Some(refused("limit_exceeded")));

    let mut transport = FakeTransport::new(
        "boot-2",
        vec![
            Step::Answer(unknown("process_identity_unavailable")),
            // The incarnation-change probes cannot produce a bound
            // stop proof either.
            Step::Answer(unknown("process_identity_unavailable")),
            Step::Answer(unknown("process_identity_unavailable")),
            Step::Answer(unknown("process_identity_unavailable")),
            Step::Answer(unknown("process_identity_unavailable")),
        ],
    );
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();
    assert!(report.fenced.is_empty());
    assert_eq!(report.faults.len(), 1);

    let report = reconcile_once(&store, &config(), &mut transport, NOW + 30).unwrap();
    assert!(report.fenced.is_empty());
    assert_eq!(report.faults.len(), 1);

    let report = reconcile_once(&store, &config(), &mut transport, NOW + 60).unwrap();
    assert!(report.fenced.is_empty());
    let report = reconcile_once(&store, &config(), &mut transport, NOW + 90).unwrap();
    assert_eq!(
        report.fenced,
        vec![(
            seeded.request_id.clone(),
            RemoteFenceClass::IncarnationChanged
        )]
    );
    assert!(!cursor(&store, &seeded.request_id).is_some_and(|c| c.settled));
}

/// The adoption path the bounded probes buy: the endpoint's own
/// dead-incarnation settle sweep commits the bound stop proof on its
/// shared `UNIDENTIFIED_LAUNCH_ABSENT_SECONDS` window — past the first
/// probe. A later probe under the recorded binding then adopts that
/// durable proof, and the following pass settles the cursor the
/// consume gate reads — the pending row closes as the recorded
/// placement refusal instead of parking on the named Attention (#758).
#[test]
fn a_dead_incarnation_pending_start_adopts_a_late_bound_proof() {
    let store = rig("dead-late-proof");
    let seeded = seed_pending(&store, "dead-late-proof", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    seeded_start(&store, &seeded, Some(refused("limit_exceeded")));

    let mut transport = FakeTransport::new(
        "boot-2",
        vec![
            // The resend: the endpoint's record cannot yet prove the
            // start outcome — the settle sweep's window has not
            // matured.
            Step::Answer(unknown("incarnation_mismatch")),
            // The first probe: no bound proof yet — a fault, never
            // the fence.
            Step::Answer(unknown("process_identity_unavailable")),
            // The second probe: the sweep committed the bound stop
            // proof in between — the endpoint replays durable
            // evidence across its restart.
            Step::Answer(stopped(INCARNATION)),
        ],
    );
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();
    assert_eq!(transport.sent.len(), 2, "the resend, then the first probe");
    assert!(report.fenced.is_empty());
    assert_eq!(report.faults.len(), 1);

    let report = reconcile_once(&store, &config(), &mut transport, NOW + 30).unwrap();
    assert_eq!(
        report.proven,
        vec![seeded.request_id.clone()],
        "the matured bound proof is adopted under the recorded binding"
    );
    assert!(report.fenced.is_empty());

    let report = reconcile_once(&store, &config(), &mut transport, NOW + 31).unwrap();
    assert!(
        transport.sent.len() == 3,
        "only the two probes went on the wire"
    );
    assert!(
        cursor(&store, &seeded.request_id).is_some_and(|c| c.settled),
        "the adopted terminal proof settles the pending start"
    );
    assert!(report.faults.is_empty());
    assert!(report.fenced.is_empty());
}

/// The same late adoption through the ambiguous verdict: durable
/// stop intent answers the resend `refused:request_identity_mismatch`
/// before the record is consulted, but that record can still mature
/// the bound proof — the intent-based refusal no longer fences
/// immediately, so the probe window reaches the adoption the fence
/// would have frozen out (#758).
#[test]
fn a_dead_incarnation_pending_start_with_stop_intent_adopts_a_late_bound_proof() {
    let store = rig("dead-stopintent-late");
    let seeded = seed_pending(&store, "dead-stopintent-late", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    seeded_start(&store, &seeded, Some(refused("limit_exceeded")));

    let mut transport = FakeTransport::new(
        "boot-2",
        vec![
            // The resend: durable stop intent refuses before the
            // process record is consulted.
            Step::Answer(refused("request_identity_mismatch")),
            // The first probe: the record has not settled yet.
            Step::Answer(unknown("process_identity_unavailable")),
            // The second probe: the sweep committed the bound proof.
            Step::Answer(stopped(INCARNATION)),
        ],
    );
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();
    assert_eq!(transport.sent.len(), 2, "the resend, then the first probe");
    assert!(report.fenced.is_empty());
    assert_eq!(report.faults.len(), 1);

    let report = reconcile_once(&store, &config(), &mut transport, NOW + 30).unwrap();
    assert_eq!(
        report.proven,
        vec![seeded.request_id.clone()],
        "the matured bound proof is adopted past the ambiguous verdict"
    );
    assert!(report.fenced.is_empty());

    let report = reconcile_once(&store, &config(), &mut transport, NOW + 31).unwrap();
    assert!(
        cursor(&store, &seeded.request_id).is_some_and(|c| c.settled),
        "the adopted terminal proof settles the pending start"
    );
    assert!(report.fenced.is_empty());
}

/// The pending probes pace on the persisted `next_attempt` — one
/// shared `UNIDENTIFIED_LAUNCH_ABSENT_SECONDS` window per attempt,
/// the same clock the endpoint's own settle sweep needs. A pass
/// inside the window sends nothing and reports `held`; the request
/// re-probes once the slot lands, not before (#758 review).
#[test]
fn a_dead_incarnation_pending_start_probe_is_paced_by_the_shared_window() {
    let store = rig("dead-paced");
    let seeded = seed_pending(&store, "dead-paced", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    seeded_start(&store, &seeded, Some(refused("limit_exceeded")));

    let mut transport = FakeTransport::new(
        "boot-2",
        vec![
            Step::Answer(unknown("incarnation_mismatch")),
            // The first probe: no bound proof yet — a defer, never
            // the fence.
            Step::Answer(unknown("process_identity_unavailable")),
            // The re-probe once the slot lands.
            Step::Answer(unknown("process_identity_unavailable")),
        ],
    );
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();
    assert_eq!(transport.sent.len(), 2, "the resend, then the first probe");
    assert_eq!(report.faults.len(), 1);
    assert_eq!(
        cursor(&store, &seeded.request_id)
            .unwrap()
            .next_attempt_unix_ms,
        (NOW + UNIDENTIFIED_LAUNCH_ABSENT_SECONDS) * 1000 - 1,
        "the next probe paces one shared window out — the residue marks the spent probe"
    );

    // A pass inside the window sends nothing and reports held.
    let report = reconcile_once(&store, &config(), &mut transport, NOW + 1).unwrap();
    assert_eq!(report.held, vec![seeded.request_id.clone()]);
    assert_eq!(transport.sent.len(), 2, "nothing goes on the wire early");

    // The slot lands — the probe resumes the settlement question.
    let report = reconcile_once(&store, &config(), &mut transport, NOW + 30).unwrap();
    assert_eq!(transport.sent.len(), 3, "the paced re-probe");
    assert_eq!(report.faults.len(), 1);
    assert!(report.fenced.is_empty());
}

/// The fence that lands before the proof matures is still
/// recoverable: lifting it — the operator's row write clearing
/// `fenced_class` and the spent probe count; there is no in-tree
/// lift command — re-arms the pending probe, and a late-committed
/// bound proof adopts through the same arm the fence had frozen
/// (#758 review).
#[test]
fn a_lifted_incarnation_fence_rearms_the_pending_probe_and_adopts() {
    let store = rig("dead-lifted");
    let seeded = seed_pending(&store, "dead-lifted", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    seeded_start(&store, &seeded, Some(refused("limit_exceeded")));

    let mut transport = FakeTransport::new(
        "boot-2",
        vec![
            Step::Answer(unknown("incarnation_mismatch")),
            // Probes 1–4: the proof has not matured — the fourth
            // non-adoptable answer lands the fence.
            Step::Answer(unknown("process_identity_unavailable")),
            Step::Answer(unknown("process_identity_unavailable")),
            Step::Answer(unknown("process_identity_unavailable")),
            Step::Answer(unknown("process_identity_unavailable")),
            // The re-armed probe: the sweep committed the bound proof.
            Step::Answer(stopped(INCARNATION)),
        ],
    );
    for now in [NOW, NOW + 30, NOW + 60, NOW + 90] {
        reconcile_once(&store, &config(), &mut transport, now).unwrap();
    }
    assert_eq!(
        cursor(&store, &seeded.request_id).and_then(|c| c.fenced_class),
        Some("incarnation_changed".to_string()),
        "the elapsed probe window landed the fence"
    );

    // The lift is the operator's row write — the named Attention owns
    // the resolution; clearing the fence and the spent count re-arms
    // the probe window.
    let prior = cursor(&store, &seeded.request_id).unwrap();
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertExecutorReconcile {
                cursor: ExecutorReconcile {
                    fenced_class: None,
                    consecutive_faults: 0,
                    next_attempt_unix_ms: 0,
                    updated_seq: prior.updated_seq + 1,
                    ..prior.clone()
                },
                expected_seq: prior.updated_seq,
            })
        })
        .unwrap();

    let report = reconcile_once(&store, &config(), &mut transport, NOW + 91).unwrap();
    assert_eq!(
        report.proven,
        vec![seeded.request_id.clone()],
        "the lifted fence re-arms the probe — the matured proof adopts"
    );
    assert!(report.fenced.is_empty());

    reconcile_once(&store, &config(), &mut transport, NOW + 92).unwrap();
    assert!(
        cursor(&store, &seeded.request_id).is_some_and(|c| c.settled),
        "the adopted proof settles the pending start"
    );
}

/// Wire-fault history never spends the probe window: the arm marks
/// its own defers in `next_attempt`'s sub-second residue, and every
/// other cursor writer (`count_fault` included) leaves the residue
/// zero — a pass arriving through the transport-fault path starts
/// the window fresh. The window can restart, never shorten (#758
/// review, pi FIND-010).
#[test]
fn a_dead_incarnation_pending_probe_window_restarts_after_transport_faults() {
    let store = rig("dead-window-restart");
    let seeded = seed_pending(&store, "dead-window-restart", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    seeded_start(&store, &seeded, Some(refused("limit_exceeded")));
    // Probes 1–2 answer; the script then runs dry — probe 3 faults
    // on the wire and its unreceipted row stays for the generic
    // replay stage, whose own fault clears the probe mark. The
    // default retry budget (3) stays on the wire faults only —
    // probe defers never spend it.
    let mut transport = FakeTransport::new(
        "boot-2",
        vec![
            Step::Answer(unknown("incarnation_mismatch")),
            Step::Answer(unknown("process_identity_unavailable")),
            Step::Answer(unknown("process_identity_unavailable")),
        ],
    );
    reconcile_once(&store, &config(), &mut transport, NOW).unwrap();
    assert_eq!(transport.sent.len(), 2, "the resend, then probe 1");
    assert_eq!(
        cursor(&store, &seeded.request_id)
            .unwrap()
            .next_attempt_unix_ms,
        (NOW + 30) * 1000 - 1,
        "the first defer marks one spent probe in the slot's residue"
    );

    let report = reconcile_once(&store, &config(), &mut transport, NOW + 30).unwrap();
    assert!(report.fenced.is_empty());

    // Probe 3 faults on the wire — the defer still records the arm's
    // own count.
    let report = reconcile_once(&store, &config(), &mut transport, NOW + 60).unwrap();
    assert!(report.fenced.is_empty());
    assert_eq!(
        cursor(&store, &seeded.request_id)
            .unwrap()
            .next_attempt_unix_ms,
        (NOW + 90) * 1000 - 3,
        "three arm defers mark three spent probes"
    );

    // The unreceipted probe replays through the generic arm and
    // faults again — count_fault paces it, clearing the probe mark.
    let report = reconcile_once(&store, &config(), &mut transport, NOW + 90).unwrap();
    assert!(report.fenced.is_empty());
    assert_eq!(
        cursor(&store, &seeded.request_id)
            .unwrap()
            .next_attempt_unix_ms
            % 1000,
        0,
        "a non-defer cursor write clears the spent mark — the window restarts"
    );

    // The recovered endpoint still gets the full window: the replay
    // lands and four more probes run before the fence — the fault
    // history did not shorten it.
    transport
        .script
        .extend((0..5).map(|_| Step::Answer(unknown("process_identity_unavailable"))));
    for (i, now) in [NOW + 90, NOW + 120, NOW + 150].iter().enumerate() {
        let report = reconcile_once(&store, &config(), &mut transport, *now).unwrap();
        assert!(
            report.fenced.is_empty(),
            "probe {} of the restarted window never fences early",
            i + 1
        );
    }
    let report = reconcile_once(&store, &config(), &mut transport, NOW + 180).unwrap();
    assert_eq!(
        report.fenced,
        vec![(
            seeded.request_id.clone(),
            RemoteFenceClass::IncarnationChanged
        )],
        "only the restarted window elapsing lands the fence"
    );
    assert!(!cursor(&store, &seeded.request_id).is_some_and(|c| c.settled));
}

/// The window's last slot still adopts: a proof maturing between the
/// third and fourth probes is adopted on the fourth — the adoption
/// arm runs before the fence check (#758 review, pi FIND-011).
#[test]
fn a_dead_incarnation_pending_start_adopts_on_the_final_probe_before_the_fence() {
    let store = rig("dead-final-probe");
    let seeded = seed_pending(&store, "dead-final-probe", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    seeded_start(&store, &seeded, Some(refused("limit_exceeded")));

    let mut transport = FakeTransport::new(
        "boot-2",
        vec![
            Step::Answer(unknown("incarnation_mismatch")),
            // Probes 1–3: the proof has not matured.
            Step::Answer(unknown("process_identity_unavailable")),
            Step::Answer(unknown("process_identity_unavailable")),
            Step::Answer(unknown("process_identity_unavailable")),
            // Probe 4 — the window's last slot: the sweep committed
            // the bound proof just in time.
            Step::Answer(stopped(INCARNATION)),
        ],
    );
    for (i, now) in [NOW, NOW + 30, NOW + 60].iter().enumerate() {
        let report = reconcile_once(&store, &config(), &mut transport, *now).unwrap();
        assert!(
            report.fenced.is_empty(),
            "probe {} never fences early",
            i + 1
        );
    }
    let report = reconcile_once(&store, &config(), &mut transport, NOW + 90).unwrap();
    assert_eq!(
        report.proven,
        vec![seeded.request_id.clone()],
        "the final probe adopts the proof matured inside the window"
    );
    assert!(
        report.fenced.is_empty(),
        "adoption outranks the fence on the window's last slot"
    );

    reconcile_once(&store, &config(), &mut transport, NOW + 91).unwrap();
    assert!(
        cursor(&store, &seeded.request_id).is_some_and(|c| c.settled),
        "the adopted proof settles the pending start"
    );
}

/// Only `refused:incarnation_mismatch` (or `known_not_started`)
/// proves a dead-incarnation start never ran — the endpoint checks
/// the process record and the `prepared` state before the incarnation
/// gate, so that refusal is reachable only by a record that never
/// passed `prepared`. A `refused:request_identity_mismatch` answer is
/// ambiguous instead: durable stop intent produces it *before* the
/// process record is consulted, so it cannot settle the binding — the
/// possibly-live writer takes the bounded-probe path: the record the
/// intent-based verdict hid can still mature a bound proof a later
/// probe adopts, and only the exhausted budget fences (#756, #758
/// reviews).
#[test]
fn a_dead_incarnation_pending_start_identity_refusal_fences() {
    let store = rig("dead-stopintent");
    let seeded = seed_pending(&store, "dead-stopintent", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    seeded_start(&store, &seeded, Some(refused("limit_exceeded")));

    let mut transport = FakeTransport::new(
        "boot-2",
        vec![
            Step::Answer(refused("request_identity_mismatch")),
            // The bounded probes: live, never a bound proof.
            Step::Answer(running()),
            Step::Answer(running()),
            Step::Answer(running()),
            Step::Answer(running()),
        ],
    );
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(transport.sent.len(), 2, "the resend, then the first probe");
    assert!(
        report.fenced.is_empty(),
        "an ambiguous refusal spends the probe window before fencing"
    );

    let report = reconcile_once(&store, &config(), &mut transport, NOW + 30).unwrap();
    assert!(report.fenced.is_empty());
    let report = reconcile_once(&store, &config(), &mut transport, NOW + 60).unwrap();
    assert!(report.fenced.is_empty());
    let report = reconcile_once(&store, &config(), &mut transport, NOW + 90).unwrap();

    assert_eq!(
        report.fenced,
        vec![(
            seeded.request_id.clone(),
            RemoteFenceClass::IncarnationChanged
        )],
        "an ambiguous refusal fences rather than settling"
    );
    assert!(
        !cursor(&store, &seeded.request_id).is_some_and(|c| c.settled),
        "a verdict that cannot prove never-started never settles"
    );
}

/// A resend answered `refused:limit_exceeded` naming a bound other
/// than `execution_slots`: contract §4 scopes the transient busy
/// answer to the execution-slot bound alone, so a foreign-scope
/// answer is a durable verdict — and one that cannot prove the start
/// never ran. The possibly-live writer fences rather than parking on
/// `awaiting_dispatch` for a resend the endpoint will answer the same
/// way forever (#696 review).
#[test]
fn a_dead_incarnation_pending_start_foreign_scope_refusal_fences() {
    let store = rig("dead-foreign-scope");
    let seeded = seed_pending(&store, "dead-foreign-scope", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    seeded_start(&store, &seeded, Some(refused("limit_exceeded")));

    let mut transport = FakeTransport::new(
        "boot-2",
        vec![
            Step::Answer(json!({
                "status": "refused",
                "reason": "limit_exceeded",
                "limit_scope": "verify_task_bytes"
            })),
            // The bounded probes: live, never a bound proof.
            Step::Answer(running()),
            Step::Answer(running()),
            Step::Answer(running()),
            Step::Answer(running()),
        ],
    );
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(transport.sent.len(), 2, "the resend, then the first probe");
    assert!(
        report.awaiting_dispatch.is_empty(),
        "a durable verdict is never parked for a resend: {:?}",
        report.awaiting_dispatch
    );
    assert!(
        report.fenced.is_empty(),
        "the foreign-scope refusal takes the probe-and-fence path"
    );

    let report = reconcile_once(&store, &config(), &mut transport, NOW + 30).unwrap();
    assert!(report.fenced.is_empty());
    let report = reconcile_once(&store, &config(), &mut transport, NOW + 60).unwrap();
    assert!(report.fenced.is_empty());
    let report = reconcile_once(&store, &config(), &mut transport, NOW + 90).unwrap();

    assert_eq!(
        report.fenced,
        vec![(
            seeded.request_id.clone(),
            RemoteFenceClass::IncarnationChanged
        )],
        "an ambiguous refusal fences rather than settling"
    );
    assert!(
        !cursor(&store, &seeded.request_id).is_some_and(|c| c.settled),
        "a verdict that cannot prove never-started never settles"
    );
}

/// The scope check's other half: a resend answered
/// `refused:limit_exceeded` naming `execution_slots` itself is the
/// transient busy answer — unreachable from a real dead-incarnation
/// endpoint, which never runs admission, but if it ever lands the
/// row is parked for the next pass's resend rather than fenced as a
/// verdict (#696 review).
#[test]
fn a_dead_incarnation_pending_start_slot_scope_answer_awaits_dispatch() {
    let store = rig("dead-slot-scope");
    let seeded = seed_pending(&store, "dead-slot-scope", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    seeded_start(&store, &seeded, Some(refused("limit_exceeded")));

    let mut transport = FakeTransport::new(
        "boot-2",
        vec![Step::Answer(json!({
            "status": "refused",
            "reason": "limit_exceeded",
            "limit_scope": "execution_slots"
        }))],
    );
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(transport.sent.len(), 1);
    assert_eq!(
        report.awaiting_dispatch,
        vec![seeded.request_id.clone()],
        "a slot-scoped busy answer stays transient — never a verdict"
    );
    assert!(report.fenced.is_empty());
    assert!(
        !cursor(&store, &seeded.request_id).is_some_and(|c| c.settled),
        "the transient answer seals nothing — the next pass resends"
    );
}

/// The same ambiguous verdict reached through the generic replay
/// stage: an *unreceipted* pending start under a dead incarnation is
/// resent by the ordinary replay loop — not the dead-incarnation
/// resend block — and the endpoint's
/// `refused:request_identity_mismatch` (durable stop intent, answered
/// before the process record is consulted) seals over the row. The
/// sealed verdict classifies `UnknownStart` — ambiguous under *every*
/// incarnation — so the possibly-live binding takes the ordinary
/// probe-and-fence path: the bounded bound observes, then the
/// changed-incarnation fence — never a settle (#756, #758 reviews).
#[test]
fn a_dead_incarnation_replayed_identity_refusal_fences() {
    let store = rig("dead-ambig-replay");
    let seeded = seed_pending(&store, "dead-ambig-replay", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    // Never answered: the generic replay stage owns the resend.
    seeded_start(&store, &seeded, None);

    let mut transport = FakeTransport::new(
        "boot-2",
        vec![
            Step::Answer(refused("request_identity_mismatch")),
            // The bounded probes: a live `running` answer is never a
            // bound stop proof.
            Step::Answer(running()),
            Step::Answer(running()),
            Step::Answer(running()),
            Step::Answer(running()),
        ],
    );
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(
        transport.sent.len(),
        2,
        "the replayed start, then the first bound probe"
    );
    assert!(
        report.fenced.is_empty(),
        "the ambiguous refusal spends the probe window before the fence"
    );

    let report = reconcile_once(&store, &config(), &mut transport, NOW + 30).unwrap();
    assert!(report.fenced.is_empty());
    let report = reconcile_once(&store, &config(), &mut transport, NOW + 60).unwrap();
    assert!(report.fenced.is_empty());
    let report = reconcile_once(&store, &config(), &mut transport, NOW + 90).unwrap();

    assert_eq!(
        report.fenced,
        vec![(
            seeded.request_id.clone(),
            RemoteFenceClass::IncarnationChanged
        )],
        "a replayed ambiguous refusal fences rather than settling"
    );
    assert!(
        !cursor(&store, &seeded.request_id).is_some_and(|c| c.settled),
        "the sealed ambiguous verdict never settles the binding"
    );
    let recorded = ops(&store, &seeded.request_id)
        .into_iter()
        .find(|o| o.operation_kind == OperationKind::Start)
        .unwrap();
    let receipt = ExecutorReceiptV1::parse(&recorded.receipt_body.unwrap()).unwrap();
    assert_eq!(
        receipt.result.get("reason").and_then(|r| r.as_str()),
        Some("request_identity_mismatch"),
        "the ambiguous answer sealed as the start's verdict"
    );
}

/// The same ambiguous verdict already sealed — a stored
/// `refused:request_identity_mismatch` on a dead-incarnation pending
/// start — is possibly-live, never `NeverStarted`: the pass drives
/// the bounded probes the dead-incarnation rule allows, then fences —
/// a stored refusal that is not a never-started proof cannot close
/// the writer question (#756, #758 reviews).
#[test]
fn a_dead_incarnation_stored_identity_refusal_fences() {
    let store = rig("dead-ambig-stored");
    let seeded = seed_pending(&store, "dead-ambig-stored", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    seeded_start(&store, &seeded, Some(refused("request_identity_mismatch")));

    // Each bound probe answers `running` — live, never a bound stop
    // proof — so the passes spend the probe window, and only the
    // fourth non-adoptable answer lands the fence.
    let mut transport = FakeTransport::new(
        "boot-2",
        vec![
            Step::Answer(running()),
            Step::Answer(running()),
            Step::Answer(running()),
            Step::Answer(running()),
        ],
    );
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();
    assert_eq!(transport.sent.len(), 1, "the first bound observe probe");
    assert!(report.fenced.is_empty());
    assert_eq!(report.faults.len(), 1);

    let report = reconcile_once(&store, &config(), &mut transport, NOW + 30).unwrap();
    assert!(report.fenced.is_empty());
    assert_eq!(report.faults.len(), 1);

    let report = reconcile_once(&store, &config(), &mut transport, NOW + 60).unwrap();
    assert!(report.fenced.is_empty());
    let report = reconcile_once(&store, &config(), &mut transport, NOW + 90).unwrap();
    assert_eq!(transport.sent.len(), 4, "the bounded probes");
    assert_eq!(
        report.fenced,
        vec![(
            seeded.request_id.clone(),
            RemoteFenceClass::IncarnationChanged
        )]
    );
    assert!(!cursor(&store, &seeded.request_id).is_some_and(|c| c.settled));
}

/// The narrowing holds for a recorded Invocation too: an unresolved
/// remote writer under a dead incarnation must not be *resolved* by
/// an ambiguous sealed refusal — `request_identity_mismatch` cannot
/// prove the start never ran — so the writer fences as a changed
/// incarnation instead of being reported `LaunchRefused` (#756
/// review).
#[test]
fn a_dead_incarnation_ambiguous_refusal_never_resolves_the_writer() {
    let store = rig("dead-ambig-writer");
    let seeded = seed(&store, "dead-ambig-writer", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    seeded_start(&store, &seeded, Some(refused("request_identity_mismatch")));

    let mut transport = FakeTransport::new("boot-2", vec![]);
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(
        report.fenced,
        vec![(
            seeded.request_id.clone(),
            RemoteFenceClass::IncarnationChanged
        )],
        "an ambiguous verdict fences the unresolved writer"
    );
    assert!(
        report.refused.is_empty(),
        "no LaunchRefused lands on a verdict that proves nothing"
    );
    assert_eq!(
        inv_state(&store, &seeded),
        InvocationState::Unknown,
        "the fenced writer stays unresolved — never abandoned on an ambiguous verdict"
    );
    assert!(!cursor(&store, &seeded.request_id).is_some_and(|c| c.settled));
}

/// Unanswer-before-resend: a resend of a stored
/// `refused:limit_exceeded` start strips the stored receipt before the
/// wire send. A send that then faults leaves the row unanswered —
/// possibly-live to the slot probe and the settlement paths — never
/// the stale refusal that could mask a spawn committed before its
/// answer was lost (#756).
#[test]
fn a_transient_answered_start_is_unanswered_before_its_resend() {
    let store = rig("unanswer");
    let seeded = seed_pending(&store, "unanswer", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    seeded_start(&store, &seeded, Some(refused("limit_exceeded")));

    // A transport that never answers: the send faults — but the stored
    // receipt was already stripped, so the row cannot read as refused.
    let mut transport = FakeTransport::new(INCARNATION, vec![]);
    let outcome =
        ensure_started(&store, &config(), &mut transport, &seeded.request_id, NOW).unwrap();

    assert!(matches!(outcome, StartOutcome::Unknown { .. }));
    assert_eq!(transport.sent.len(), 1);
    let recorded = ops(&store, &seeded.request_id)
        .into_iter()
        .find(|o| o.operation_kind == OperationKind::Start)
        .unwrap();
    assert!(
        recorded.receipt_body.is_none(),
        "the resendable busy status was stripped before the send"
    );
}

/// The same stored busy answer on the *bound* incarnation is still
/// dispatch's live queue: the endpoint may legitimately answer the
/// replayed start, so the binding must not settle — settlement is
/// only honest once the binding's incarnation is proven dead.
#[test]
fn a_stored_transient_answer_on_the_bound_incarnation_still_awaits_dispatch() {
    let store = rig("live-refused");
    let seeded = seed_pending(&store, "live-refused", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    seeded_start(&store, &seeded, Some(refused("limit_exceeded")));

    let mut transport = FakeTransport::new(INCARNATION, vec![]);
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(report.awaiting_dispatch, vec![seeded.request_id.clone()]);
    assert!(
        !cursor(&store, &seeded.request_id).is_some_and(|c| c.settled),
        "a still-reachable binding keeps its dispatch-owned start"
    );
}

/// A bound request that never minted a start on an incarnation the
/// endpoint no longer runs can never produce a writer: every command
/// it could replay names the dead incarnation. The pass settles the
/// provably-empty reservation.
#[test]
fn a_dead_incarnation_unstarted_binding_settles() {
    let store = rig("dead-bound");
    let seeded = seed_pending(&store, "dead-bound", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);

    let mut transport = FakeTransport::new("boot-2", vec![]);
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert!(transport.sent.is_empty());
    assert!(report.awaiting_dispatch.is_empty());
    assert!(
        cursor(&store, &seeded.request_id).is_some_and(|c| c.settled),
        "a BoundOnly binding on a dead incarnation settles"
    );
}

/// A sealed `refused` start verdict whose reason *proves* the start
/// never ran is terminal for the one start slot a request admits:
/// the refusal fact resolves the writer on the productive pass, and
/// the following pass settles the cursor — the durable record already
/// proves no writer can ever exist.
#[test]
fn a_durable_refusal_settles_once_the_writer_question_closes() {
    let store = rig("refused-settle");
    let seeded = seed(&store, "refused-settle", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    seeded_start(&store, &seeded, Some(refused("capability_missing")));

    let mut transport = FakeTransport::new(INCARNATION, vec![]);
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();
    assert_eq!(report.refused, vec![seeded.request_id.clone()]);
    assert_eq!(inv_state(&store, &seeded), InvocationState::Abandoned);
    assert!(
        !cursor(&store, &seeded.request_id).is_some_and(|c| c.settled),
        "the pass that reports the refusal does not settle"
    );

    let report = reconcile_once(&store, &config(), &mut transport, NOW + 1).unwrap();
    assert!(
        cursor(&store, &seeded.request_id).is_some_and(|c| c.settled),
        "the pass after the resolved writer settles"
    );
    assert!(report.refused.is_empty());
    assert!(report.faults.is_empty());
    assert!(transport.sent.is_empty());
}

/// A sealed `refused` verdict that *proves* the start never ran on a
/// pending request — no Invocation ever existed to tell — settles on
/// the first pass.
#[test]
fn a_pending_durable_refusal_settles() {
    let store = rig("pending-refused");
    let seeded = seed_pending(&store, "pending-refused", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    seeded_start(&store, &seeded, Some(refused("capability_missing")));

    let mut transport = FakeTransport::new(INCARNATION, vec![]);
    reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert!(transport.sent.is_empty());
    assert!(
        cursor(&store, &seeded.request_id).is_some_and(|c| c.settled),
        "a pending never-started verdict settles immediately"
    );
}

/// The ambiguity is incarnation-independent: durable stop intent
/// answers `refused:request_identity_mismatch` *before* the process
/// record is consulted, so the same verdict under the *bound*
/// incarnation is `UnknownStart` — possibly-live — never
/// `NeverStarted`. The stored refusal must neither settle the
/// binding nor resolve the writer as `LaunchRefused`; the live
/// session's observe drive owns the question (#756 review).
#[test]
fn a_stored_ambiguous_refusal_is_possibly_live_on_the_bound_incarnation() {
    let store = rig("ambig-live");
    let seeded = seed(&store, "ambig-live", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    seeded_start(&store, &seeded, Some(refused("request_identity_mismatch")));

    let mut transport = FakeTransport::new(INCARNATION, vec![Step::Answer(running())]);
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(transport.sent.len(), 1);
    assert_eq!(
        transport.sent[0].operation_kind,
        OperationKind::Observe,
        "the live session answers the writer question by probing"
    );
    assert!(
        report.refused.is_empty(),
        "an ambiguous verdict never reports LaunchRefused"
    );
    assert!(report.fenced.is_empty());
    assert_eq!(
        inv_state(&store, &seeded),
        InvocationState::Running,
        "the observed writer stays live — never abandoned"
    );
    assert!(!cursor(&store, &seeded.request_id).is_some_and(|c| c.settled));
}

/// A responder incarnation that differs from the bound one — the
/// dead-incarnation gates' whole premise — reads a stored ambiguous
/// verdict as possibly-live: the pass mints the one bound probe, the
/// scripted transport cannot answer it, and the writer fences rather
/// than settling or being refused (#756 review).
#[test]
fn an_unanswerable_session_fences_the_ambiguous_verdict() {
    let store = rig("ambig-null");
    let seeded = seed(&store, "ambig-null", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    seeded_start(&store, &seeded, Some(refused("request_identity_mismatch")));

    let mut transport = FakeTransport::new("", vec![]);
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(transport.sent.len(), 1, "the one bound probe");
    assert_eq!(
        report.fenced,
        vec![(
            seeded.request_id.clone(),
            RemoteFenceClass::IncarnationChanged
        )],
        "an unanswerable session never proves the writer gone"
    );
    assert!(report.refused.is_empty());
    assert!(!cursor(&store, &seeded.request_id).is_some_and(|c| c.settled));
}

/// A `refused:limit_exceeded` residue whose request was already
/// consumed — no dispatcher will ever re-drive it — closes through
/// the stop drive under the live incarnation: the minted
/// `request_stop` lands durable intent, the endpoint's
/// `prepared`-record proof binds the incarnation, and the binding
/// settles — the endpoint slot the probe held is freed (#756 review).
#[test]
fn a_consumed_requests_unreceipted_start_closes_through_the_stop_drive() {
    let store = rig("consumed-residue");
    let seeded = seed_pending(&store, "consumed-residue", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    seeded_start(&store, &seeded, Some(refused("limit_exceeded")));
    store
        .transact(|tx| {
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: seeded.request_id.clone(),
            })
        })
        .unwrap();

    let mut transport = FakeTransport::new(INCARNATION, vec![Step::Answer(stopped(INCARNATION))]);
    let report = reconcile_once(&store, &config(), &mut transport, NOW).unwrap();

    assert_eq!(transport.sent.len(), 1);
    assert_eq!(
        transport.sent[0].operation_kind,
        OperationKind::RequestStop,
        "a consumed request's residue is driven to its stop proof, never replayed for spawn"
    );
    assert_eq!(report.proven, vec![seeded.request_id.clone()]);
    assert!(!cursor(&store, &seeded.request_id).is_some_and(|c| c.settled));

    // The terminal proof adopted this pass; the next settles — the
    // slot the endpoint probe held is freed.
    let report = reconcile_once(&store, &config(), &mut transport, NOW + 1).unwrap();
    assert!(report.faults.is_empty());
    assert!(
        cursor(&store, &seeded.request_id).is_some_and(|c| c.settled),
        "the proved-empty residue settles once the proof is durable"
    );
}

/// A productive reset clears the probe window's spent count too:
/// the defer leaves `consecutive_faults` untouched while the spent
/// ordinal rides `next_attempt`'s residue, so a fault-only early
/// return would carry the marks across the reset — the next window
/// fencing one or more probes early (#758 review, verdict
/// 58944fbca703).
#[test]
fn a_productive_reset_clears_the_probe_residue() {
    let store = rig("reset-residue");
    let seeded = seed_pending(&store, "reset-residue", INCARNATION);
    set_exec_state(&store, &seeded, ExecutionState::Ready);
    prepared(&store, &seeded);
    seeded_start(&store, &seeded, None); // unreceipted — dispatch owns the replay
    // A window two defers deep: the defer preserves the fault count,
    // so `consecutive_faults` reads 0 with the spent ordinal still
    // live in `next_attempt`'s residue.
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertExecutorReconcile {
                cursor: ExecutorReconcile {
                    request_id: seeded.request_id.clone(),
                    consecutive_faults: 0,
                    fenced_class: None,
                    next_attempt_unix_ms: (NOW + 30) * 1000 - 2,
                    updated_seq: 1,
                    settled: false,
                },
                expected_seq: 0,
            })
        })
        .unwrap();

    let mut transport =
        FakeTransport::new(INCARNATION, vec![Step::Answer(refused("limit_exceeded"))]);
    // The slot lands — the gate opens and the transient answer sends
    // the request back to the dispatch queue, a productive step.
    let report = reconcile_once(&store, &config(), &mut transport, NOW + 30).unwrap();
    assert_eq!(report.awaiting_dispatch, vec![seeded.request_id.clone()]);
    assert_eq!(
        cursor(&store, &seeded.request_id)
            .unwrap()
            .next_attempt_unix_ms,
        0,
        "the productive reset clears the probe residue with the fault count"
    );
}
