//! Remote lifecycle reconciliation (`docs/executor-transport-contract.md`
//! §14, #378): the coordinator-side driver that re-adopts remote work
//! across restarts, disconnects, and lost answers — never dispatching a
//! replacement writer, never releasing a reservation without a durable
//! stop proof bound to the recorded incarnation.
//!
//! The invariants this module holds:
//!
//! - **Single writer.** A bound request admits one `start` command and
//!   one live writer; the `executor_operations` ledger plus the
//!   `executor_one_start` index make a second writer structurally
//!   refused. An unanswered or `unknown` start is queried under the
//!   recorded identity, never re-dispatched.
//! - **Persist-before-send.** Every command this module sends was first
//!   committed to `executor_operations`; every receipt attaches to its
//!   recorded command. A coordinator restart replays the same bytes.
//! - **Durable stop intent.** A recorded `request_stop` command is the
//!   stop intent; restart re-drives intent → signal → inspect until a
//!   `stopped` receipt carrying a proof bound to
//!   `bound_incarnation_id` is recorded.
//! - **No release without proof.** Writer release requires a `stopped`
//!   receipt whose `proof.incarnation_id` equals the binding's
//!   `bound_incarnation_id`. `running`, `exited` (leader gone,
//!   descendants unproven), `unknown`, `unavailable`, and transport
//!   faults never release the reservation.
//! - **Fail-closed fencing.** An incarnation change under a
//!   possibly-live writer, a ledger disagreement, a corrupt durable
//!   row, or an exhausted bounded budget emits a `RemoteFence` fact —
//!   the Invocation stays an unresolved writer and the named Attention
//!   carries the fence class.
//! - **Bounded retry.** Consecutive unproductive steps persist in the
//!   `executor_reconcile` cursor; `transport_max_retries` bounds them
//!   and the persisted `transport_backoff_seconds` schedule gates
//!   re-drives. A fault that never reached an operation still counts —
//!   that is what the cursor exists for.
//! - **Deadlines carry.** The absolute deadline recorded in the binding
//!   bounds every minted operation's remaining budget; replayed
//!   commands keep their original fields, so a restart can never
//!   refund runtime.

use serde_json::json;
use workloop_core::domain::{
    DesiredAction, Execution, ExecutionState, Invocation, InvocationId, InvocationRequest,
    WorkPolicy,
};
use workloop_core::executor::{
    ExecutorBinding, ExecutorBindingFields, ExecutorCommandV1, ExecutorIdentity, ExecutorOperation,
    ExecutorReceiptV1, ExecutorReconcile, OperationKind,
};
use workloop_core::observation::{
    DeliveryId, DeliveryScope, Observation, ObservationFact, ProcessStateFact, RemoteFenceClass,
};
use workloop_core::store::{Effect, Store, StoreError};
use workloop_core::work::{IngestReceipt, WorkloopConfig, handle_observation};

use crate::remote_dispatch::RemoteStore;
use crate::supervisor::ExecError;
use workloop_core::lifecycle_evidence::{InvocationLifecycle, LifecycleObserver};

/// The replay fan-out one pass admits for one request — a restart
/// behind many unreceipted operations drains them across passes, so a
/// burst cannot starve the other bound requests.
const MAX_OPS_PER_PASS: usize = 8;

/// The capability the chunked prepare path requires the endpoint to
/// declare — an endpoint that only speaks the inline wire form
/// refuses before any operation is recorded.
pub(crate) const CHUNKED_PREPARE_CAPABILITY: &str = "chunked_prepare";
/// The capability the chunked collect path requires (#650): only an
/// endpoint declaring it ever sees a `collect` op carrying a
/// `transfer` member — an older endpoint's `incomplete` stays on the
/// closed inline vocabulary.
pub(crate) const CHUNKED_COLLECT_CAPABILITY: &str = "chunked_collect";

/// The capability a verify task declaring writable output areas
/// requires (#672): only an endpoint advertising the per-command
/// scratch/mount machinery may be sent a launch naming
/// `environment.writable_paths` — the grant is negotiated, never
/// silently dropped on an older endpoint.
pub const VERIFY_WRITABLE_PATHS_CAPABILITY: &str = "verify_writable_paths";

/// The session capability a recorded op's `transfer` member was
/// minted under — a `collect` leg requires `chunked_collect`, every
/// other transfer-bearing op `chunked_prepare`. Ops on the closed
/// inline vocabulary carry no `transfer` member and need nothing;
/// an unparseable record claims none either — the replay stage
/// sends it verbatim and the parse failure surfaces downstream.
pub(crate) fn required_transfer_capability(op: &ExecutorOperation) -> Option<&'static str> {
    let command = ExecutorCommandV1::parse(&op.command_body).ok()?;
    command.payload.get("transfer")?;
    Some(if op.operation_kind == OperationKind::Collect {
        CHUNKED_COLLECT_CAPABILITY
    } else {
        CHUNKED_PREPARE_CAPABILITY
    })
}

/// The transport seam reconciliation drives: one connected endpoint
/// session. The real adapter (`workloop-executor`'s `RemoteExecutor`)
/// and the fault-matrix fixture transports both implement it — the
/// module never constructs a transport itself, so a reconcile pass is
/// provable entirely behind scripted endpoints (the issue's
/// no-live-deployment boundary).
pub trait RemoteTransport {
    /// The responder incarnation the session's hello bound. Commands
    /// still name the *recorded* binding incarnation — this answers
    /// which endpoint boot is actually answering, for the fencing
    /// comparison.
    fn session_incarnation(&self) -> &str;
    /// The protocol version the session's `hello` exchange selected —
    /// recorded verbatim on the durable executor binding at dispatch.
    fn protocol_version(&self) -> &str;
    /// The capability set the session's `hello` exchange bound,
    /// verbatim — the binding's `capabilities_digest` seals over it.
    fn capabilities(&self) -> &[String];
    /// Send a command already committed to `executor_operations` and
    /// return its verified receipt. The transport sends the recorded
    /// canonical bytes verbatim and verifies the receipt against the
    /// command before returning it.
    fn issue_recorded(
        &mut self,
        command: &ExecutorCommandV1,
    ) -> Result<ExecutorReceiptV1, TransportError>;

    /// Deliver the one-Invocation runtime credential over the
    /// authenticated session (contract §7): a session message, never
    /// an executor operation — the secret lands only in the endpoint's
    /// staged file, not in a durable receipt store. Callers deliver
    /// only after a `prepared` receipt resolves and before the `start`
    /// operation is issued.
    fn deliver_credential(
        &mut self,
        request_id: &str,
        invocation_id: &str,
        launch_config_digest: &str,
        secret: &[u8],
    ) -> Result<CredentialDeliveryOutcome, TransportError>;
}

/// The endpoint's answer to a `credential/1` session delivery
/// (contract §7): staged into the request's launch, or refused with a
/// typed reason — a terminal placement verdict, never a retry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CredentialDeliveryOutcome {
    /// The endpoint staged the secret under the bound launch
    /// configuration.
    Staged,
    /// The endpoint refused — the reason names the typed class
    /// (`request_unknown`, `not_prepared`, `secret_invalid`,
    /// `secret_oversize`, `unavailable`), never secret material.
    Refused { reason: String },
}

/// A session-level fault: the transport broke, or a receipt could not
/// be verified against its command (foreign or stale evidence). Neither
/// is an executor answer — both are bounded-retry inputs, never proof.
#[derive(Debug)]
pub struct TransportError {
    pub detail: String,
}

impl std::fmt::Display for TransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.detail)
    }
}

impl std::error::Error for TransportError {}

/// The durable-read writer classification and the endpoint-slot probe
/// live in `workloop_core::capacity` (#324): the one recorded-state
/// reading both capacity ledgers share. The admission transaction
/// probes the endpoint pool against the same snapshot as the global
/// claim; this module's reconcile verdicts classify by the same
/// predicates.
pub(crate) use workloop_core::capacity::{
    WriterState, find_receipt, possibly_live, proof_binds, receipt_proves_never_started,
    receipt_reason, refusal_proves_never_started, start_verdict_proves_never_started,
    terminal_receipt, transient_admission_refusal, writer_state,
};

/// Whether the bound endpoint's execution slots may all still be
/// occupied — the store-scoped convenience wrapper around
/// `workloop_core::capacity::remote_slot_busy`, which the admission
/// transaction runs over its own `ReadView` (#324). `limit` is the
/// caller's bound `max_concurrent_invocations` — the mint-time seal
/// the slot probe counts against (#696). `excluding` names the
/// caller's own request or verification id so a drive checking
/// mid-lifecycle never fences itself.
pub(crate) fn remote_slot_busy(
    store: &impl Store,
    endpoint_id: &str,
    excluding: &str,
    limit: u32,
) -> Result<bool, StoreError> {
    store.transact(|tx| {
        Ok(workloop_core::capacity::remote_slot_busy(
            tx,
            endpoint_id,
            excluding,
            limit,
        ))
    })
}

/// Whether a `refused` start-leg receipt is the endpoint's
/// execution-slot saturation answer (#696) — transient backpressure
/// the dispatch and verify paths wait out, never a terminal verdict.
/// The classification lives in `workloop_core::executor` so every
/// ledger layer applies the identical rule: `limit_scope` naming
/// `execution_slots`, or the absent member a pre-#696 endpoint
/// minted, is transient; a foreign scope names a different bound and
/// stays terminal.
pub(crate) fn receipt_is_slot_saturation(receipt: &ExecutorReceiptV1) -> bool {
    workloop_core::executor::receipt_is_slot_saturation(receipt)
}

/// What one reconcile pass did for each bound request.
#[derive(Debug, Default)]
pub struct ReconcileReport {
    /// Requests whose recorded live writer was (re-)adopted — a
    /// `Running` fact was recorded this pass.
    pub adopted: Vec<String>,
    /// Requests whose writer was proven gone by a bound-incarnation
    /// stop proof — an `Exited` fact was recorded this pass.
    pub proven: Vec<String>,
    /// Requests fenced this pass, with the fence class emitted.
    pub fenced: Vec<(String, RemoteFenceClass)>,
    /// Requests proven never to have started — a `LaunchRefused` fact
    /// was recorded this pass.
    pub refused: Vec<String>,
    /// Requests waiting on their persisted backoff slot.
    pub held: Vec<String>,
    /// Bound requests not yet started — dispatch owns them.
    pub awaiting_dispatch: Vec<String>,
    /// Requests that counted a bounded fault this pass (detail attached).
    pub faults: Vec<(String, String)>,
}

impl ReconcileReport {
    /// Fold one request's partial report into this pass's total — the
    /// per-binding sweep entry ([`reconcile_request`]) produces one
    /// report per call.
    pub fn merge(&mut self, other: ReconcileReport) {
        self.adopted.extend(other.adopted);
        self.proven.extend(other.proven);
        self.fenced.extend(other.fenced);
        self.refused.extend(other.refused);
        self.held.extend(other.held);
        self.awaiting_dispatch.extend(other.awaiting_dispatch);
        self.faults.extend(other.faults);
    }
}

/// The `ensure_started` answer: the recorded start outcome, queried
/// under the original request identity — an already-recorded start is
/// returned, never re-minted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartOutcome {
    /// A `started` receipt is on record for the request's start
    /// identity (freshly issued or replayed from the ledger).
    Started { evidence_ref: String },
    /// Durable proof no process exists for the recorded start.
    KnownNotStarted { reason: String },
    /// The endpoint typed a refusal for the recorded start.
    Refused { reason: String },
    /// The start's outcome is unproven — `unknown` or unanswered.
    /// The caller reconciles; a second start is never minted.
    Unknown { reason: String },
    /// The session's responder incarnation differs from the binding's
    /// recorded incarnation — the endpoint restarted; a start under it
    /// is refused, and the reconcile pass fences the writer.
    ForeignIncarnation,
    /// A bound-incarnation `stopped` proof is on record — the writer
    /// is already proven gone, so the start question is closed; the
    /// caller never re-reports liveness.
    Terminal,
    /// The request's reconcile cursor records a fence — a fenced
    /// request mints and sends nothing (contract §14); the recorded
    /// start question waits on the reconcile pass, never a wire send.
    Fenced,
    /// No executor binding exists for the request — not a remote
    /// request at all.
    Unbound,
    /// No `prepared` receipt is on record, so no `start` command may
    /// be minted — prepare belongs to dispatch.
    Unprepared,
}

// ---------------------------------------------------------------------
// Public entry points
// ---------------------------------------------------------------------

/// Reconcile one bound request over an already-open endpoint session:
/// the per-endpoint entry the remote sweep drives once per binding the
/// session owns. Behaviour is identical to [`reconcile_once`] scoped
/// to a single request — replay, adoption, stop and observe drives,
/// and fencing all run under the session's responder incarnation.
pub fn reconcile_request(
    store: &impl Store,
    config: &WorkloopConfig,
    transport: &mut dyn RemoteTransport,
    request_id: &str,
    now_unix_seconds: i64,
) -> Result<ReconcileReport, ExecError> {
    let mut report = ReconcileReport::default();
    let Some(binding) = store.transact(|tx| tx.executor_binding(request_id))? else {
        return Ok(report);
    };
    let session_incarnation = transport.session_incarnation().to_string();
    reconcile_one(
        store,
        config,
        transport,
        &session_incarnation,
        &binding,
        now_unix_seconds,
        &mut report,
    )?;
    Ok(report)
}

/// Run one reconciliation pass over every durable executor binding:
/// replay unreceipted operations verbatim, adopt recorded live
/// writers, drive durable stop intents to proof, and emit `RemoteFence`
/// facts where the bounded budget or a ledger disagreement closes the
/// request. Each bound request is reconciled independently — one
/// fenced or faulting request never blocks the pass for the others.
///
/// `transport` is one connected endpoint session; its negotiated
/// incarnation is compared against each binding's recorded
/// `bound_incarnation_id` for the fencing decision. `now_unix_seconds`
/// anchors both the persisted backoff schedule and the recorded facts.
/// The pass assumes every durable binding answers to this one session
/// — a multi-endpoint deployment must drive [`reconcile_request`] per
/// bound endpoint instead.
pub fn reconcile_once(
    store: &impl Store,
    config: &WorkloopConfig,
    transport: &mut dyn RemoteTransport,
    now_unix_seconds: i64,
) -> Result<ReconcileReport, ExecError> {
    let mut report = ReconcileReport::default();
    let bindings = store.transact(|tx| tx.executor_bindings())?;
    let session_incarnation = transport.session_incarnation().to_string();
    for binding in bindings {
        reconcile_one(
            store,
            config,
            transport,
            &session_incarnation,
            &binding,
            now_unix_seconds,
            &mut report,
        )?;
    }
    Ok(report)
}

/// The idempotent start primitive (`docs/executor-transport-contract.md`
/// §14): return the recorded start outcome for a bound request —
/// re-issuing the already-recorded start identity replays it, never
/// mints a replacement. A start recorded but unanswered is replayed
/// verbatim; absent any start record, one is minted only against a
/// recorded `prepared` receipt — persist-before-send in both cases.
pub fn ensure_started(
    store: &impl Store,
    config: &WorkloopConfig,
    transport: &mut dyn RemoteTransport,
    request_id: &str,
    now_unix_seconds: i64,
) -> Result<StartOutcome, ExecError> {
    let Some(binding) = store.transact(|tx| tx.executor_binding(request_id))? else {
        return Ok(StartOutcome::Unbound);
    };
    let fields = binding.fields().map_err(|e| {
        ExecError::Fault(format!(
            "executor binding {request_id} failed verification: {e}"
        ))
    })?;
    // A fenced request mints and sends nothing (contract §14): the
    // recorded start question waits on the reconcile pass, never a
    // wire send. The gate reads the stored value raw — a class outside
    // the closed vocabulary fails closed, never silently unfences.
    if store
        .transact(|tx| tx.executor_reconcile(request_id))?
        .is_some_and(|c| c.fenced_class.is_some())
    {
        return Ok(StartOutcome::Fenced);
    }
    if transport.session_incarnation() != fields.bound_incarnation_id {
        return Ok(StartOutcome::ForeignIncarnation);
    }
    let ops = store.transact(|tx| tx.executor_operations_for_request(request_id))?;
    // A bound-incarnation terminal record closes the start question:
    // the recorded `started` receipt never out-votes a `stopped` proof
    // (`writer_state` calls the same shape `Terminal`).
    if terminal_receipt(&ops, &fields.bound_incarnation_id).is_some() {
        return Ok(StartOutcome::Terminal);
    }
    let start = ops
        .iter()
        .find(|o| o.operation_kind == OperationKind::Start);
    let receipt = match start {
        Some(op) => match issue_or_replay(store, transport, op)? {
            Answer::Receipt(r) => Some(*r),
            Answer::Fault => {
                return Ok(StartOutcome::Unknown {
                    reason: "start answer could not be delivered".into(),
                });
            }
        },
        None => {
            // Mint the one start this request admits — only against a
            // recorded `prepared` receipt (the staged identity start
            // names). The op id is deterministic so a crashed
            // dispatch re-mints the identical command: identical
            // bytes under the same id replay, different bytes
            // conflict — never a second writer.
            let Some(prepared_id) = find_receipt(&ops, OperationKind::Prepare).and_then(|r| {
                r.result
                    .get("prepared_id")
                    .and_then(|p| p.as_str())
                    .map(str::to_string)
            }) else {
                return Ok(StartOutcome::Unprepared);
            };
            let mut payload = deadline_payload(&fields, now_unix_seconds);
            payload["prepared_id"] = json!(prepared_id);
            payload["launch_config_digest"] = json!(fields.launch_config_digest);
            let command = mint_command(&fields, OperationKind::Start, 0, payload)?;
            let op = ExecutorOperation::new(&command)
                .map_err(|e| ExecError::Fault(format!("start command cannot seal: {e}")))?;
            record_and_issue(store, transport, op)?
        }
    };
    if let Some(receipt) = &receipt
        && let Ok(Some(request)) = store.transact(|tx| tx.request(request_id))
    {
        let remote: &dyn RemoteStore = store;
        record_receipt_lifecycle(
            remote,
            &request,
            &fields.invocation_id,
            receipt,
            now_unix_seconds,
        );
    }
    let status = receipt
        .as_ref()
        .and_then(|r| r.result.get("status"))
        .and_then(|s| s.as_str())
        .unwrap_or("unknown");
    let outcome = match status {
        "started" => {
            let evidence_ref = receipt
                .as_ref()
                .and_then(|r| r.result.get("process"))
                .and_then(|p| p.get("evidence_ref"))
                .and_then(|e| e.as_str())
                .unwrap_or_default()
                .to_string();
            // Adopt immediately — a restart between receipt and the
            // next reconcile pass must not leave the proven live
            // writer unreported. The delivery id makes re-reporting
            // under the same receipt digest a recorded duplicate.
            if let Some(request) = store.transact(|tx| tx.request(request_id))?
                && let Some(invocation) =
                    store.transact(|tx| tx.invocation_for_request(request_id))?
                && invocation.state.is_unresolved_writer()
            {
                report_process(
                    store,
                    config,
                    &request,
                    invocation.id.clone(),
                    &remote_identity(&fields),
                    ProcessStateFact::Running,
                    None,
                    &format!(
                        "rec:{request_id}:running:{}",
                        receipt
                            .as_ref()
                            .map(|r| r.receipt_digest.clone())
                            .unwrap_or_default()
                    ),
                    now_unix_seconds,
                )?;
            }
            StartOutcome::Started { evidence_ref }
        }
        "known_not_started" => StartOutcome::KnownNotStarted {
            reason: receipt_reason(receipt.as_ref()),
        },
        "refused" => {
            let reason = receipt_reason(receipt.as_ref());
            // A `limit_exceeded` answer is the slot's transient
            // backpressure — the start question stays open, so the
            // outcome reads as unproven, never a durable refusal.
            // `conflicting_replay` and the ambiguous refusals read
            // the same way: none can prove the start never ran
            // (`writer_state` classifies them possibly-live too), so
            // reporting them `Refused` would let a caller close the
            // writer question on a masked spawn (#756 review).
            if receipt
                .as_ref()
                .is_some_and(|r| transient_admission_refusal(OperationKind::Start, r))
                || !refusal_proves_never_started(&reason)
            {
                StartOutcome::Unknown { reason }
            } else {
                StartOutcome::Refused { reason }
            }
        }
        _ => StartOutcome::Unknown {
            reason: receipt_reason(receipt.as_ref()),
        },
    };
    Ok(outcome)
}

// ---------------------------------------------------------------------
// Operation issue: persist-before-send and verbatim replay
// ---------------------------------------------------------------------

pub(crate) enum Answer {
    Receipt(Box<ExecutorReceiptV1>),
    Fault,
}

/// Issue one operation's recorded command — verbatim whether the row
/// has a receipt or not: a recorded receipt is durable truth returned
/// without touching the wire; an unreceipted one travels the wire as
/// the same bytes a first send would have.
pub(crate) fn issue_or_replay<S: crate::remote_dispatch::RemoteStore + ?Sized>(
    store: &S,
    transport: &mut dyn RemoteTransport,
    op: &ExecutorOperation,
) -> Result<Answer, ExecError> {
    if let Some(body) = &op.receipt_body {
        let receipt = ExecutorReceiptV1::parse(body).map_err(|e| {
            ExecError::Fault(format!(
                "recorded receipt {}/{} unparseable: {e}",
                op.request_id, op.operation_id
            ))
        })?;
        // A recorded `limit_exceeded` start answer is resendable —
        // it was never the operation's verdict, only a busy status
        // (pre-upgrade rows can hold one): replaying the command
        // re-runs the endpoint's admission rather than settling on a
        // refusal the request could never outlive.
        if !transient_admission_refusal(op.operation_kind, &receipt) {
            return Ok(Answer::Receipt(Box::new(receipt)));
        }
        // Unanswer-before-resend (#756): the stored busy status is
        // stripped durably before the wire send, so the row reads
        // unanswered — possibly-live — through the whole re-admission
        // window. A receipt left in place would outlive the resend:
        // a spawn whose `started` answer is lost would leave the
        // stale refusal masking a live writer. (Rows replayed by
        // builds predating this rule can already carry that stale
        // shape — which is why the slot probe cannot exempt a stored
        // refusal at all, and only a fresh sealed verdict closes the
        // question.)
        store.transact(&mut |tx| {
            tx.apply(&Effect::ClearExecutorReceipt {
                request_id: op.request_id.clone(),
                operation_id: op.operation_id.clone(),
            })
        })?;
    }
    let command = ExecutorCommandV1::parse(&op.command_body).map_err(|e| {
        ExecError::Fault(format!(
            "recorded command {}/{} unparseable: {e}",
            op.request_id, op.operation_id
        ))
    })?;
    match transport.issue_recorded(&command) {
        Ok(receipt) => {
            attach_receipt(store, &command, &receipt)?;
            Ok(Answer::Receipt(Box::new(receipt)))
        }
        Err(_) => Ok(Answer::Fault),
    }
}

/// Build the durable `InvocationLifecycle` observation one operation
/// receipt carries (#888), validating identity and bounds. A missing,
/// malformed, or foreign snapshot is ignored — lifecycle evidence is
/// supplemental and never fabricates an identity or blocks a receipt.
pub(crate) fn lifecycle_observation(
    request: &InvocationRequest,
    invocation_id: &str,
    receipt: &ExecutorReceiptV1,
    now_unix_seconds: i64,
) -> Option<Observation> {
    let raw = receipt.result.get("lifecycle")?.clone();
    let evidence: InvocationLifecycle = serde_json::from_value(raw).ok()?;
    if evidence.validate().is_err()
        || evidence.request_id != request.request_id
        || evidence.invocation_id != invocation_id
        || evidence.request_id != receipt.request_id
        || evidence.invocation_id != receipt.invocation_id
        || evidence.execution_id.as_deref() != Some(request.execution_id.0.as_str())
        || evidence.work_id.as_deref() != Some(request.work_id.0.as_str())
        || evidence.role.as_ref() != Some(&request.role)
        // Every receipt lifecycle snapshot adopted here belongs to a
        // worker Invocation; verification runs carry no Invocation row.
        || evidence.task_kind != "worker"
        || evidence.bound_incarnation_id.as_deref() != Some(receipt.bound_incarnation_id.as_str())
    {
        return None;
    }
    let LifecycleObserver::Executor {
        endpoint_id,
        incarnation_id,
    } = &evidence.observer
    else {
        return None;
    };
    if endpoint_id != &receipt.endpoint_id
        || incarnation_id != &receipt.responder_incarnation_id
        || request
            .placement
            .as_ref()
            .and_then(|p| p.endpoint.as_ref())
            .is_some_and(|endpoint| endpoint.endpoint_id != *endpoint_id)
    {
        return None;
    }
    let event_id = format!("rec:{}:lifecycle:{}", request.request_id, evidence.digest());
    Some(Observation {
        delivery: Some(DeliveryId {
            scope: DeliveryScope::Local,
            // One namespace for every receipt-derived lifecycle
            // snapshot, whether dispatch or reconcile observes it
            // first: the digest-derived event id then dedupes the
            // identical snapshot across both paths, as the contract
            // requires.
            source: "remote_lifecycle".into(),
            event_id,
        }),
        subject_work_id: Some(request.work_id.clone()),
        subject_execution_id: Some(request.execution_id.clone()),
        fact: ObservationFact::InvocationLifecycle {
            evidence: Box::new(evidence),
        },
        observed_unix_seconds: now_unix_seconds,
    })
}

/// Persist one lifecycle observation durably into the coordinator
/// store; an identical snapshot replay is an idempotent duplicate.
pub(crate) fn record_lifecycle_observation(
    store: &dyn RemoteStore,
    observation: &Observation,
) -> Result<(), ExecError> {
    match store.transact(&mut |tx| {
        tx.apply(&Effect::InsertObservation {
            observation: observation.clone(),
        })
    }) {
        Ok(()) => Ok(()),
        Err(StoreError::ConstraintConflict { detail })
            if detail.contains("observations.delivery_event_id") =>
        {
            Ok(())
        }
        Err(e) => Err(ExecError::Store(e)),
    }
}

/// Persist the lifecycle snapshot a receipt carries, if any. Evidence
/// is diagnostic-only: a missing, malformed, or unstorable snapshot
/// degrades to missing evidence and never aborts the receipt path.
pub(crate) fn record_receipt_lifecycle(
    store: &dyn RemoteStore,
    request: &InvocationRequest,
    invocation_id: &str,
    receipt: &ExecutorReceiptV1,
    now_unix_seconds: i64,
) {
    if let Some(observation) =
        lifecycle_observation(request, invocation_id, receipt, now_unix_seconds)
    {
        let _ = record_lifecycle_observation(store, &observation);
    }
}

pub(crate) fn attach_receipt<S: crate::remote_dispatch::RemoteStore + ?Sized>(
    store: &S,
    command: &ExecutorCommandV1,
    receipt: &ExecutorReceiptV1,
) -> Result<(), ExecError> {
    if transient_admission_refusal(command.operation_kind, receipt) {
        return Ok(());
    }
    let body = receipt
        .to_canonical_bytes()
        .map_err(|e| ExecError::Fault(format!("receipt cannot seal: {e}")))?;
    store.transact(&mut |tx| {
        tx.apply(&Effect::RecordExecutorReceipt {
            request_id: command.request_id.clone(),
            operation_id: command.operation_id.clone(),
            receipt_body: body.clone(),
        })
    })?;
    Ok(())
}

/// Commit the command first, then send it — persist-before-send in
/// one ordering a crash can never split. A transport fault leaves the
/// recorded row unreceipted for the next pass to replay.
pub(crate) fn record_and_issue<S: crate::remote_dispatch::RemoteStore + ?Sized>(
    store: &S,
    transport: &mut dyn RemoteTransport,
    op: ExecutorOperation,
) -> Result<Option<ExecutorReceiptV1>, ExecError> {
    let command = ExecutorCommandV1::parse(&op.command_body)
        .map_err(|e| ExecError::Fault(format!("minted command unparseable: {e}")))?;
    store.transact(&mut |tx| {
        tx.apply(&Effect::RecordExecutorCommand {
            operation: op.clone(),
        })
    })?;
    match transport.issue_recorded(&command) {
        Ok(receipt) => {
            attach_receipt(store, &command, &receipt)?;
            Ok(Some(receipt))
        }
        Err(_) => Ok(None),
    }
}

pub(crate) fn mint_command(
    fields: &ExecutorBindingFields,
    kind: OperationKind,
    ordinal: usize,
    payload: serde_json::Value,
) -> Result<ExecutorCommandV1, ExecError> {
    ExecutorCommandV1::new(
        ExecutorIdentity {
            installation_id: fields.installation_id.clone(),
            endpoint_id: fields.endpoint_id.clone(),
            endpoint_identity_digest: fields.endpoint_identity_digest.clone(),
            bound_incarnation_id: fields.bound_incarnation_id.clone(),
            request_id: fields.request_id.clone(),
            invocation_id: fields.invocation_id.clone(),
            request_digest: fields.request_digest.clone(),
        },
        format!("{}:{}:{}", fields.request_id, kind.as_str(), ordinal + 1),
        kind,
        payload,
    )
    .map_err(|e| ExecError::Fault(format!("{kind:?} command cannot seal: {e}")))
}

fn wants_stop(state: &ExecutionState, desired: &Option<DesiredAction>) -> bool {
    match state {
        ExecutionState::Stopping | ExecutionState::Paused => true,
        ExecutionState::Uncertain => matches!(
            desired,
            Some(DesiredAction::Cancel) | Some(DesiredAction::Fail) | Some(DesiredAction::Pause)
        ),
        s if s.is_terminal() => true,
        _ => false,
    }
}

fn wants_run(state: &ExecutionState, desired: &Option<DesiredAction>) -> bool {
    match state {
        ExecutionState::Ready | ExecutionState::Running | ExecutionState::Waiting => true,
        ExecutionState::Uncertain => desired.is_none() || *desired == Some(DesiredAction::Continue),
        _ => false,
    }
}

// ---------------------------------------------------------------------
// The per-request pass
// ---------------------------------------------------------------------

/// The conflicts contract §14 maps to `ledger_conflict`: a reconcile
/// cursor CAS loss or a refused write on the executor operation
/// ledger — a mint, a receipt attach, a binding check. A constraint
/// refusal on any other surface — an ingest-side CAS inside
/// `handle_observation`, another table's row check — is transient
/// contention, never the durable ledger disagreement the fence is
/// named for. The surface is named by the store's conflict detail,
/// the same convention `is_dedupe_conflict` uses for the observations
/// dedupe index.
pub(crate) fn is_reconcile_ledger_conflict(detail: &str) -> bool {
    [
        "executor reconcile cursor",
        "executor operation",
        "executor command",
        "executor binding",
        "executor receipt",
        "conflicting_replay",
    ]
    .iter()
    .any(|prefix| detail.starts_with(prefix))
}

/// Fold one request's reconcile outcome into the pass's per-request
/// bookkeeping: a reconcile-ledger `ConstraintConflict` is the
/// documented `ledger_conflict` fence (contract §14), a refusal on
/// any other surface or a typed fault defers this request alone, and
/// store/IO failures still propagate — they are infrastructure, not
/// one request's contention. The driven pass and the orphaned-binding
/// close share this absorption so one request's corruption can never
/// abort the sweep (#756 review).
pub(crate) fn absorb_reconcile_outcome(
    result: Result<(), ExecError>,
    store: &impl Store,
    config: &WorkloopConfig,
    request_id: &str,
    now_unix_seconds: i64,
    report: &mut ReconcileReport,
) -> Result<(), ExecError> {
    match result {
        // A reconcile-ledger write refused by the store — a cursor CAS
        // loss or a local replay conflict — is the documented
        // `ledger_conflict` fence (contract §14): the contested
        // request closes, the pass reconciles every other binding.
        Err(ExecError::Store(StoreError::ConstraintConflict { detail }))
            if is_reconcile_ledger_conflict(&detail) =>
        {
            emit_fence(
                store,
                config,
                request_id,
                RemoteFenceClass::LedgerConflict,
                &format!("reconcile write refused: {detail}"),
                now_unix_seconds,
                report,
            )
        }
        // A constraint refusal on any other surface is transient
        // contention, not a ledger disagreement: the request defers to
        // the next pass as a reported fault — it never takes a
        // permanent fence for a write the ledger did not refuse.
        Err(ExecError::Store(StoreError::ConstraintConflict { detail })) => {
            report.faults.push((
                request_id.to_string(),
                format!("reconcile write contested outside the ledger: {detail}"),
            ));
            Ok(())
        }
        // A typed per-request fault — a rejected ingest, an
        // unparseable durable row — defers this request the same way;
        // one request's fault never aborts the pass. Store and IO
        // failures still propagate: they are infrastructure, not one
        // request's contention.
        Err(ExecError::Fault(detail)) => {
            report.faults.push((request_id.to_string(), detail));
            Ok(())
        }
        other => other,
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn reconcile_one(
    store: &impl Store,
    config: &WorkloopConfig,
    transport: &mut dyn RemoteTransport,
    session_incarnation: &str,
    binding: &ExecutorBinding,
    now_unix_seconds: i64,
    report: &mut ReconcileReport,
) -> Result<(), ExecError> {
    let request_id = binding.request_id.clone();
    absorb_reconcile_outcome(
        reconcile_one_inner(
            store,
            config,
            transport,
            session_incarnation,
            binding,
            now_unix_seconds,
            report,
        ),
        store,
        config,
        &request_id,
        now_unix_seconds,
        report,
    )
}

#[allow(clippy::too_many_arguments)]
fn reconcile_one_inner(
    store: &impl Store,
    config: &WorkloopConfig,
    transport: &mut dyn RemoteTransport,
    session_incarnation: &str,
    binding: &ExecutorBinding,
    now_unix_seconds: i64,
    report: &mut ReconcileReport,
) -> Result<(), ExecError> {
    let request_id = binding.request_id.clone();
    let now_ms = now_unix_seconds.saturating_mul(1000);

    // --- durable reads --------------------------------------------------
    let fields = match binding.fields() {
        Ok(fields) => fields,
        Err(e) => {
            return emit_fence(
                store,
                config,
                &request_id,
                RemoteFenceClass::RecordCorrupt,
                &format!("executor binding failed verification: {e}"),
                now_unix_seconds,
                report,
            );
        }
    };
    // The reconcile cursor reads before the operation ledger: the two
    // cheap gates it carries decide whether the ~380KB/row bodies are
    // owed at all this pass (#733).
    let prior = store.transact(|tx| tx.executor_reconcile(&request_id))?;
    // A settled request — the durable record proves its binding can
    // never hold a live writer — owes the pass nothing; its
    // `executor_operations` rows are never read again.
    if prior.as_ref().is_some_and(|c| c.settled) {
        return Ok(());
    }
    // --- persisted backoff gate ------------------------------------------
    // The same gate as below, moved ahead of the ledger read: inside
    // the fault window the request is owed nothing, so its operation
    // bodies stay on disk. A bound stop proof landing mid-window waits
    // out the remainder — the receipt is durable, and the window is
    // the bound the fault itself bought.
    if prior
        .as_ref()
        .is_some_and(|c| c.fenced_class.is_none() && now_ms < c.next_attempt_unix_ms)
    {
        report.held.push(request_id);
        return Ok(());
    }
    let ops = match store.transact(|tx| tx.executor_operations_for_request(&request_id)) {
        Ok(ops) => ops,
        Err(e) => {
            let detail = e.to_string();
            if detail.contains("integrity") {
                return emit_fence(
                    store,
                    config,
                    &request_id,
                    RemoteFenceClass::RecordCorrupt,
                    &format!("operation ledger failed verification: {detail}"),
                    now_unix_seconds,
                    report,
                );
            }
            return Err(ExecError::Store(e));
        }
    };
    let request = store.transact(|tx| tx.request(&request_id))?;
    let invocation = store.transact(|tx| tx.invocation_for_request(&request_id))?;
    let execution = match &request {
        Some(r) => store.transact(|tx| tx.execution(&r.execution_id))?,
        None => None,
    };
    let policy = match &request {
        Some(r) => store
            .transact(|tx| tx.work(&r.work_id))?
            .map(|w| w.policy)
            .unwrap_or_default(),
        None => WorkPolicy::default(),
    };
    let max_faults = policy.transport_max_retries.max(1);

    // --- adoption: durable terminal records first ------------------------
    // A bound-incarnation proof is adoptable under any responder —
    // the endpoint replays durable evidence across restarts, and the
    // coordinator trusts only the receipt's proof binding, never the
    // session.
    if let Some(receipt) = terminal_receipt(&ops, &fields.bound_incarnation_id) {
        // Re-adoption of an already-resolved writer reports nothing
        // new — it is not the productive step the retry budget resets
        // for. Clearing `consecutive_faults` on every pass here would
        // leave a post-terminal drive (an uncollectable report, an
        // unlicensed pull leg) counting a fault the next adoption
        // always erases: retrying forever, never reaching its fence
        // (#650). Only the pass that resolves the writer is progress.
        let productive = invocation
            .as_ref()
            .is_some_and(|i| i.state.is_unresolved_writer());
        adopt_terminal(
            store,
            config,
            &request,
            &invocation,
            &fields,
            &receipt,
            now_unix_seconds,
            report,
        )?;
        if productive {
            return reset_cursor(store, &request_id, &prior);
        }
        // The terminal adoption was durable before this pass and
        // reported nothing — the request owes reconcile no further
        // reads. Fenced requests never settle: they fall through to
        // the durable-fence arm — the `RemoteFence` fact repair duty
        // outlives the adoption, and the receipt is durable, so a bare
        // return would drop the re-report on every pass.
        if prior.as_ref().is_none_or(|c| c.fenced_class.is_none()) {
            return settle_request(store, &request_id, &prior);
        }
    }

    // --- durable fence: frozen, fact at-least-once ------------------------
    // A fenced request mints and sends nothing (contract §14): no
    // replay, no new operation — it waits only on the durable terminal
    // adoption handled above. The RemoteFence fact is re-reported under
    // its recorded delivery id: a crash between the fence commit and
    // the fact write otherwise leaves the named Attention never
    // emitted, and ingest dedup makes a landed fact a recorded
    // duplicate.
    if let Some((stored_class, class)) = stored_fence(prior.as_ref()) {
        if let Some(request) = &request {
            refence_fact(
                store,
                config,
                request,
                invocation.as_ref().map(|i| i.id.clone()),
                &stored_class,
                class,
                &request_id,
                now_unix_seconds,
                report,
            )?;
        }
        report.fenced.push((request_id, class));
        return Ok(());
    }

    // --- replay: every unreceipted operation verbatim --------------------
    let mut issued = 0usize;
    for op in ops.iter().filter(|o| o.receipt_body.is_none()) {
        // Capability honesty is per session: a leg minted under an
        // extension this session does not declare never resends —
        // the owning drive's gate (the collect drive's bounded fault,
        // the dispatch path's refusal) settles it this pass (#650).
        if let Some(capability) = required_transfer_capability(op)
            && !transport.capabilities().iter().any(|c| c == capability)
        {
            continue;
        }
        if issued >= MAX_OPS_PER_PASS {
            break;
        }
        issued += 1;
        match issue_or_replay(store, transport, op)? {
            Answer::Fault => {
                return count_fault(
                    store,
                    config,
                    &request_id,
                    &prior,
                    &policy,
                    max_faults,
                    RemoteFenceClass::TransportExhausted,
                    &format!("transport fault replaying {}", op.operation_id),
                    now_unix_seconds,
                    report,
                );
            }
            Answer::Receipt(receipt) => {
                if let Some(request) = &request {
                    let remote: &dyn RemoteStore = store;
                    record_receipt_lifecycle(
                        remote,
                        request,
                        &fields.invocation_id,
                        &receipt,
                        now_unix_seconds,
                    );
                }
            }
        }
    }
    let ops = if issued > 0 {
        // Re-read after replays — receipts recorded this pass change
        // the durable picture.
        store.transact(|tx| tx.executor_operations_for_request(&request_id))?
    } else {
        ops
    };

    // --- dead-incarnation pending start: close by resend ----------------
    // A pending start (`UnreceiptedStart`, no Invocation) bound to a
    // dead incarnation is residue the pending-request dispatch can
    // never close on its own — and the stored record cannot close it
    // either: a `refused:limit_exceeded` answer sealed by a
    // pre-upgrade row was resendable without stripping, so a replay
    // may have spawned under the bound incarnation before its answer
    // was lost, leaving the stale refusal masking a possibly-live
    // writer (#756 review). Resend the recorded command under the live
    // session instead and let the endpoint's own verdict close the
    // question: the process record and the past-`prepared` states
    // answer `started`/`unknown` — possibly-live — before the
    // incarnation gate is ever reached, so `refused` naming
    // `incarnation_mismatch` (or an explicit `known_not_started`) is
    // durable proof the start never ran. The endpoint's settled
    // dead-incarnation records uphold that split (#758): only a
    // `never_started` proof earns the refusal, every other manner
    // answers `unknown` — possibly-live — so a writer that ran is
    // probed and its durable stop proof adopted, never classified
    // never-started. Every other refusal is ambiguous — durable
    // stop intent answers `request_identity_mismatch` before the
    // process record is consulted — so it takes the same
    // probe-and-fence path rather than settling.
    if session_incarnation != fields.bound_incarnation_id
        && invocation.is_none()
        && writer_state(&ops, &fields.bound_incarnation_id) == WriterState::UnreceiptedStart
    {
        let start = ops
            .iter()
            .find(|o| o.operation_kind == OperationKind::Start)
            .expect("UnreceiptedStart implies a recorded start");
        match issue_or_replay(store, transport, start)? {
            Answer::Fault => {
                return count_fault(
                    store,
                    config,
                    &request_id,
                    &prior,
                    &policy,
                    max_faults,
                    RemoteFenceClass::TransportExhausted,
                    "transport fault replaying the pending start under the dead incarnation",
                    now_unix_seconds,
                    report,
                );
            }
            Answer::Receipt(receipt) => {
                if let Some(request) = &request {
                    let remote: &dyn RemoteStore = store;
                    record_receipt_lifecycle(
                        remote,
                        request,
                        &fields.invocation_id,
                        &receipt,
                        now_unix_seconds,
                    );
                }
                // The sealed never-started verdict — reachable on a
                // dead incarnation only by a record still `prepared` —
                // closes the writer question for good.
                if receipt_proves_never_started(&receipt) {
                    return settle_request(store, &request_id, &prior);
                }
                let status = receipt.result.get("status").and_then(|s| s.as_str());
                let reason = receipt.result.get("reason").and_then(|r| r.as_str());
                match (status, reason) {
                    // A replay-fence refusal keeps its own class.
                    (Some("refused"), Some("conflicting_replay")) => {
                        return emit_fence(
                            store,
                            config,
                            &request_id,
                            RemoteFenceClass::ConflictingReplay,
                            "the endpoint refused the resent pending start as conflicting_replay",
                            now_unix_seconds,
                            report,
                        );
                    }
                    // A slot-scoped transient busy answer —
                    // unreachable under a dead incarnation, which
                    // never runs admission — is never a verdict: the
                    // row stays unanswered for the next pass's
                    // resend. A `limit_exceeded` naming any other
                    // bound is a durable verdict that cannot prove
                    // the start never ran — it fences with every
                    // other ambiguous refusal below (contract §4).
                    (Some("refused"), Some("limit_exceeded"))
                        if receipt_is_slot_saturation(&receipt) =>
                    {
                        report.awaiting_dispatch.push(request_id.clone());
                        return reset_cursor(store, &request_id, &prior);
                    }
                    // Every other answer is possibly-live —
                    // `started`/`unknown` outright, and the ambiguous
                    // refusals (`request_identity_mismatch` above all)
                    // which durable stop intent answers before the
                    // process record is consulted, so they can never
                    // prove the start never ran on their own. All take
                    // the ordinary incarnation-fence path: the bounded
                    // probes under the recorded binding may still
                    // adopt a stop proof the endpoint's own settle
                    // sweep commits — the ambiguous refusal included,
                    // whose underlying record can still mature the
                    // bound proof the intent-based verdict hid —
                    // before the fault budget exhausts into the fence.
                    _ => {
                        let ops =
                            store.transact(|tx| tx.executor_operations_for_request(&request_id))?;
                        return reconcile_driven(
                            store,
                            config,
                            transport,
                            session_incarnation,
                            &fields,
                            &ops,
                            request,
                            invocation,
                            execution,
                            prior,
                            &policy,
                            max_faults,
                            now_unix_seconds,
                            report,
                        );
                    }
                }
            }
        }
    }

    reconcile_driven(
        store,
        config,
        transport,
        session_incarnation,
        &fields,
        &ops,
        request,
        invocation,
        execution,
        prior,
        &policy,
        max_faults,
        now_unix_seconds,
        report,
    )
}

/// The state machine after every unreceipted op has been replayed:
/// fenced bookkeeping, incarnation gating, the stop drive, and the
/// observe drive.
#[allow(clippy::too_many_arguments)]
fn reconcile_driven(
    store: &impl Store,
    config: &WorkloopConfig,
    transport: &mut dyn RemoteTransport,
    session_incarnation: &str,
    fields: &ExecutorBindingFields,
    ops: &[ExecutorOperation],
    request: Option<InvocationRequest>,
    invocation: Option<Invocation>,
    execution: Option<Execution>,
    prior: Option<ExecutorReconcile>,
    policy: &WorkPolicy,
    max_faults: u32,
    now_unix_seconds: i64,
    report: &mut ReconcileReport,
) -> Result<(), ExecError> {
    let request_id = fields.request_id.clone();
    let state = writer_state(ops, &fields.bound_incarnation_id);
    let fenced = stored_fence(prior.as_ref());
    if let Some((_stored_class, class)) = fenced {
        // A fenced request only ever waits on durable terminal
        // adoption (handled before this point); no new operation is
        // minted or driven under a fence.
        report.fenced.push((request_id.clone(), class));
        return Ok(());
    }

    // --- terminal record minted inside this pass ---------------------------
    // A receipt the replay stage attached may carry the bound stop
    // proof — adopt it under the same rule the pre-replay check uses.
    if state == WriterState::Terminal {
        let receipt = terminal_receipt(ops, &fields.bound_incarnation_id)
            .expect("terminal state implies a bound proof receipt");
        adopt_terminal(
            store,
            config,
            &request,
            &invocation,
            fields,
            &receipt,
            now_unix_seconds,
            report,
        )?;
        return reset_cursor(store, &request_id, &prior);
    }

    // --- endpoint replay fence: the ledgers disagree -----------------------
    // A `refused` answer naming `conflicting_replay` is not a launch
    // refusal — it is the endpoint's replay fence telling us the two
    // ledgers disagree about a recorded operation identity. Nothing
    // proceeds under disagreement, and the writer question is
    // unanswerable: the residue stays possibly-live — the probe keeps
    // holding its slot — until an operator resolves the ledgers (#756
    // review).
    if state == WriterState::LedgerConflict {
        return emit_fence(
            store,
            config,
            &request_id,
            RemoteFenceClass::ConflictingReplay,
            "the endpoint refused a recorded operation as conflicting_replay",
            now_unix_seconds,
            report,
        );
    }

    // --- writer proven never started -------------------------------------
    if let WriterState::NeverStarted { reason } = &state {
        // Every verdict that reaches this arm already proves the
        // start never ran, under any incarnation: `writer_state`
        // classifies the ambiguous refusals (`request_identity_mismatch`
        // above all — durable stop intent answers it before the
        // process record is consulted) as `UnknownStart`, where the
        // probe-and-fence arms below keep the writer question open
        // instead (#756 review).
        if let (Some(request), Some(invocation)) = (&request, &invocation)
            && invocation.state.is_unresolved_writer()
        {
            report_fact(
                store,
                config,
                request,
                ObservationFact::LaunchRefused {
                    invocation_id: invocation.id.clone(),
                    reason: format!("remote_{reason}"),
                },
                format!("rec:{request_id}:refused:{reason}"),
                now_unix_seconds,
            )?;
            report.refused.push(request_id.clone());
            return reset_cursor(store, &request_id, &prior);
        }
        // The sealed never-started verdict is a terminal answer for
        // the one start slot a request admits: `executor_one_start`
        // allows no second mint and a recorded `refused` /
        // `known_not_started` never becomes `started`, so this binding
        // can never hold a writer. With the writer question already
        // closed — the refusal fact landed on an earlier pass, or no
        // Invocation ever existed to tell — the cursor settles like a
        // terminal adoption whose proof was already durable, and the
        // sweep stops re-reading the operation bodies (#756).
        return settle_request(store, &request_id, &prior);
    }

    // --- no possibly-live writer: nothing to reconcile --------------------
    if !possibly_live(&state) {
        // A binding whose recorded incarnation is dead can never
        // produce a writer either: every command it mints or replays
        // names the dead incarnation, so any reachable responder
        // refuses it — a `BoundOnly` or `PreparedNotStarted` row under
        // a foreign session incarnation is a provably empty
        // reservation, never dispatch's live queue. Settle it rather
        // than re-reading a dead binding's operation bodies on every
        // pass (#756).
        if session_incarnation != fields.bound_incarnation_id {
            return settle_request(store, &request_id, &prior);
        }
        report.awaiting_dispatch.push(request_id.clone());
        return reset_cursor(store, &request_id, &prior);
    }

    // --- recorded-but-unanswered start, never consumed --------------------
    // An unreceipted start on a request with no Invocation is the
    // admission-deferral shape (docs/remote-executor.md §2.3): either
    // the recorded command never ran or its only answer was a
    // transient `limit_exceeded` — never sealed on either ledger. The
    // pending-request dispatch owns the replay: driving an observe
    // here would mint probes against a queued start and burn the
    // bounded fault budget on it. A dead bound incarnation never
    // reaches here — the resend in the pass before this drive already
    // closed the start question on the endpoint's own verdict — so
    // the session and the bound incarnation agree.
    //
    // `awaiting_dispatch` is honest only while a pending dispatch
    // actually owns the replay. Once the request is consumed — a
    // placement refusal, an execution gone before it was claimed —
    // no dispatcher will ever re-drive the residue: the probe keeps
    // reading it possibly-live and the endpoint slot stays wedged
    // (#756 review). Under the live incarnation the stop drive closes
    // it instead: the durable intent fences the start slot and the
    // endpoint's `prepared`-record proof settles the binding. Under a
    // dead incarnation the residue falls through to the
    // probe-and-fence arm — a resend cannot run under the bound
    // incarnation and nothing else can prove it.
    if state == WriterState::UnreceiptedStart && invocation.is_none() {
        let request_pending = store.transact(|tx| {
            tx.pending_requests()
                .map(|rs| rs.iter().any(|r| r.request_id == request_id))
        })?;
        if request_pending {
            report.awaiting_dispatch.push(request_id.clone());
            return reset_cursor(store, &request_id, &prior);
        }
        if session_incarnation == fields.bound_incarnation_id {
            return drive_stop(
                store,
                config,
                transport,
                fields,
                ops,
                &request,
                &invocation,
                &prior,
                policy,
                max_faults,
                now_unix_seconds,
                report,
            );
        }
    }

    // --- incarnation fence -------------------------------------------------
    // A different responder cannot inspect or stop the recorded
    // identities. Only durable terminal records adopt (handled above);
    // everything else possibly-live fences.
    if session_incarnation != fields.bound_incarnation_id {
        // One probe under the recorded binding before fencing: the
        // endpoint may have committed the stop proof just before its
        // restart — a replayed observe still carries it.
        let command = mint_command(
            fields,
            OperationKind::Observe,
            count_kind(ops, OperationKind::Observe),
            deadline_payload(fields, now_unix_seconds),
        )?;
        let op = ExecutorOperation::new(&command)
            .map_err(|e| ExecError::Fault(format!("observe command cannot seal: {e}")))?;
        let receipt = record_and_issue(store, transport, op)?;
        if let Some(receipt) = &receipt {
            if let Some(request) = &request {
                let remote: &dyn RemoteStore = store;
                record_receipt_lifecycle(
                    remote,
                    request,
                    &fields.invocation_id,
                    receipt,
                    now_unix_seconds,
                );
            }
            if receipt.result.get("status").and_then(|s| s.as_str()) == Some("stopped")
                && proof_binds(receipt, &fields.bound_incarnation_id)
            {
                adopt_terminal(
                    store,
                    config,
                    &request,
                    &invocation,
                    fields,
                    receipt,
                    now_unix_seconds,
                    report,
                )?;
                return reset_cursor(store, &request_id, &prior);
            }
        }
        let detail = format!(
            "responder incarnation {session_incarnation} differs from bound \
             {} with a possibly-live writer",
            fields.bound_incarnation_id
        );
        return if invocation.is_none() {
            // A pending request's only possibly-live residue
            // is the start slot, and the endpoint settles that
            // question on its own bounded window: the
            // dead-incarnation sweep commits the durable stop
            // proof once the shared
            // `UNIDENTIFIED_LAUNCH_ABSENT_SECONDS` bounds
            // mature — the intent-age gate, then the
            // `sweep_observed` marker, two serial windows at
            // worst. Fencing on the first non-adoptable probe
            // would freeze every later mint (§14) and park
            // the request on a named Attention a
            // self-resolving answer could have spared — the
            // probe instead paces one window per attempt, and
            // only the window the endpoint's settle can need
            // in full elapsing claims the fence. The spent
            // count rides `next_attempt`'s sub-second residue
            // (`pending_probes_spent`), which only this arm
            // writes nonzero — fault history accrued through
            // any other cursor writer starts the window
            // fresh rather than spending it.
            if pending_probes_spent(prior.as_ref()) >= PENDING_PROBE_WINDOWS {
                emit_fence(
                    store,
                    config,
                    &request_id,
                    RemoteFenceClass::IncarnationChanged,
                    &detail,
                    now_unix_seconds,
                    report,
                )
            } else {
                defer_pending_probe(
                    store,
                    &request_id,
                    &prior,
                    pending_probes_spent(prior.as_ref()) + 1,
                    &detail,
                    now_unix_seconds,
                    report,
                )
            }
        } else {
            emit_fence(
                store,
                config,
                &request_id,
                RemoteFenceClass::IncarnationChanged,
                &detail,
                now_unix_seconds,
                report,
            )
        };
    }

    // --- same incarnation: the stop drive ---------------------------------
    let exec_state = execution.as_ref().map(|e| e.state.clone());
    let desired = execution.as_ref().and_then(|e| e.desired_action.clone());
    if exec_state.as_ref().is_some_and(|s| wants_stop(s, &desired)) {
        return drive_stop(
            store,
            config,
            transport,
            fields,
            ops,
            &request,
            &invocation,
            &prior,
            policy,
            max_faults,
            now_unix_seconds,
            report,
        );
    }

    // --- same incarnation: the observe drive -------------------------------
    if exec_state.as_ref().is_some_and(|s| wants_run(s, &desired)) {
        return drive_observe(
            store,
            config,
            transport,
            fields,
            ops,
            &request,
            &invocation,
            &prior,
            policy,
            max_faults,
            now_unix_seconds,
            report,
        );
    }
    // The execution neither wants the writer running nor stopped —
    // `queued` dispatch or a missing execution row; the reservation
    // holds untouched.
    Ok(())
}

/// The contract §8 deadline triple every minted operation carries: the
/// absolute authorized-runtime deadline, the coordinator's send time,
/// and the remaining budget — all measured on the coordinator's
/// monotonic clock. Replayed commands keep their original fields, so
/// the absolute deadline (never the mint-time remainder) is what a
/// restart re-derives a conservative window from.
pub(crate) fn deadline_payload(
    fields: &ExecutorBindingFields,
    now_unix_seconds: i64,
) -> serde_json::Value {
    let sent_unix_ms = now_unix_seconds * 1000;
    json!({
        "deadline_unix_ms": fields.deadline_unix_ms,
        "sent_unix_ms": sent_unix_ms,
        "remaining_ms": fields.deadline_unix_ms - sent_unix_ms,
    })
}

/// The receipt-agnostic count of recorded ops of a kind — the fresh
/// ordinal a mint derives. A mint site may use this only after
/// `unreceipted_op` came back empty for the kind: minting while a
/// pending attempt exists supersedes it into an orphan the endpoint
/// never answers.
pub(crate) fn count_kind(ops: &[ExecutorOperation], kind: OperationKind) -> usize {
    ops.iter().filter(|o| o.operation_kind == kind).count()
}

/// The recorded-but-unreceipted operation of a kind — the pending
/// attempt a drive pass replays verbatim before any fresh mint.
/// Deriving the next ordinal from `count_kind` alone counts this op
/// toward a new id, so a mint site that skipped this lookup would
/// supersede the pending attempt: the ledger accumulates orphan
/// operations and the endpoint never sees the recorded bytes.
/// Returns the first (oldest) match; a pass mints at most one op of a
/// kind and only when none is pending, so at most one exists in
/// practice — extras can only be debris recorded by an older build.
pub(crate) fn unreceipted_op(
    ops: &[ExecutorOperation],
    kind: OperationKind,
) -> Option<&ExecutorOperation> {
    ops.iter()
        .find(|o| o.operation_kind == kind && o.receipt_body.is_none())
}

/// Drive the durable stop intent: mint the `request_stop` command —
/// the durable intent itself — then a fresh observe closes the proof.
/// Replayed unreceipted intents already ran in the replay stage, so a
/// recorded-but-unanswered stop never reaches here; each pass re-drives
/// the endpoint's bounded escalation with a new intent while unproven.
/// `stop_requested` and still-live answers count as faults — an
/// ignored signal is unanswerable liveness, bounded like every other
/// fault.
#[allow(clippy::too_many_arguments)]
fn drive_stop(
    store: &impl Store,
    config: &WorkloopConfig,
    transport: &mut dyn RemoteTransport,
    fields: &ExecutorBindingFields,
    ops: &[ExecutorOperation],
    request: &Option<InvocationRequest>,
    invocation: &Option<Invocation>,
    prior: &Option<ExecutorReconcile>,
    policy: &WorkPolicy,
    max_faults: u32,
    now_unix_seconds: i64,
    report: &mut ReconcileReport,
) -> Result<(), ExecError> {
    let request_id = fields.request_id.clone();
    let stop = mint_command(
        fields,
        OperationKind::RequestStop,
        count_kind(ops, OperationKind::RequestStop),
        deadline_payload(fields, now_unix_seconds),
    )?;
    let op = ExecutorOperation::new(&stop)
        .map_err(|e| ExecError::Fault(format!("request_stop command cannot seal: {e}")))?;
    match record_and_issue(store, transport, op)? {
        Some(receipt) => {
            if let Some(request) = request {
                let remote: &dyn RemoteStore = store;
                record_receipt_lifecycle(
                    remote,
                    request,
                    &fields.invocation_id,
                    &receipt,
                    now_unix_seconds,
                );
            }
            if receipt.result.get("status").and_then(|s| s.as_str()) == Some("stopped")
                && proof_binds(&receipt, &fields.bound_incarnation_id)
            {
                adopt_terminal(
                    store,
                    config,
                    request,
                    invocation,
                    fields,
                    &receipt,
                    now_unix_seconds,
                    report,
                )?;
                return reset_cursor(store, &request_id, prior);
            }
        }
        None => {
            return count_fault(
                store,
                config,
                &request_id,
                prior,
                policy,
                max_faults,
                RemoteFenceClass::TransportExhausted,
                "transport fault issuing request_stop",
                now_unix_seconds,
                report,
            );
        }
    }
    // Inspect for the proof: a fresh observe under the same
    // incarnation answers `stopped` once the recorded identities are
    // gone.
    let observe = mint_command(
        fields,
        OperationKind::Observe,
        count_kind(ops, OperationKind::Observe),
        deadline_payload(fields, now_unix_seconds),
    )?;
    let op = ExecutorOperation::new(&observe)
        .map_err(|e| ExecError::Fault(format!("observe command cannot seal: {e}")))?;
    match record_and_issue(store, transport, op)? {
        Some(receipt) => {
            if let Some(request) = request {
                let remote: &dyn RemoteStore = store;
                record_receipt_lifecycle(
                    remote,
                    request,
                    &fields.invocation_id,
                    &receipt,
                    now_unix_seconds,
                );
            }
            if receipt.result.get("status").and_then(|s| s.as_str()) == Some("stopped")
                && proof_binds(&receipt, &fields.bound_incarnation_id)
            {
                adopt_terminal(
                    store,
                    config,
                    request,
                    invocation,
                    fields,
                    &receipt,
                    now_unix_seconds,
                    report,
                )?;
                reset_cursor(store, &request_id, prior)
            } else {
                count_fault(
                    store,
                    config,
                    &request_id,
                    prior,
                    policy,
                    max_faults,
                    RemoteFenceClass::Unanswerable,
                    "stop intent accepted but the recorded writer is not provably stopped",
                    now_unix_seconds,
                    report,
                )
            }
        }
        None => count_fault(
            store,
            config,
            &request_id,
            prior,
            policy,
            max_faults,
            RemoteFenceClass::TransportExhausted,
            "transport fault issuing observe for stop proof",
            now_unix_seconds,
            report,
        ),
    }
}

/// Drive the observe path for a writer the execution wants live:
/// a fresh observe under the bound incarnation, then adopt or count.
#[allow(clippy::too_many_arguments)]
fn drive_observe(
    store: &impl Store,
    config: &WorkloopConfig,
    transport: &mut dyn RemoteTransport,
    fields: &ExecutorBindingFields,
    ops: &[ExecutorOperation],
    request: &Option<InvocationRequest>,
    invocation: &Option<Invocation>,
    prior: &Option<ExecutorReconcile>,
    policy: &WorkPolicy,
    max_faults: u32,
    now_unix_seconds: i64,
    report: &mut ReconcileReport,
) -> Result<(), ExecError> {
    let request_id = fields.request_id.clone();
    let observe = mint_command(
        fields,
        OperationKind::Observe,
        count_kind(ops, OperationKind::Observe),
        deadline_payload(fields, now_unix_seconds),
    )?;
    let op = ExecutorOperation::new(&observe)
        .map_err(|e| ExecError::Fault(format!("observe command cannot seal: {e}")))?;
    match record_and_issue(store, transport, op)? {
        Some(receipt) => {
            if let Some(request) = request {
                let remote: &dyn RemoteStore = store;
                record_receipt_lifecycle(
                    remote,
                    request,
                    &fields.invocation_id,
                    &receipt,
                    now_unix_seconds,
                );
            }
            let status = receipt
                .result
                .get("status")
                .and_then(|s| s.as_str())
                .unwrap_or("unknown");
            match status {
                "running" | "exited" => {
                    // `exited` names a leader exit with live
                    // descendants — the reservation holds either way.
                    if status == "running"
                        && let (Some(request), Some(invocation)) = (request, invocation)
                        && invocation.state.is_unresolved_writer()
                    {
                        report_process(
                            store,
                            config,
                            request,
                            invocation.id.clone(),
                            &remote_identity(fields),
                            ProcessStateFact::Running,
                            None,
                            &format!("rec:{request_id}:running:{}", receipt.receipt_digest),
                            now_unix_seconds,
                        )?;
                    }
                    report.adopted.push(request_id.clone());
                    reset_cursor(store, &request_id, prior)
                }
                "stopped" if proof_binds(&receipt, &fields.bound_incarnation_id) => {
                    adopt_terminal(
                        store,
                        config,
                        request,
                        invocation,
                        fields,
                        &receipt,
                        now_unix_seconds,
                        report,
                    )?;
                    reset_cursor(store, &request_id, prior)
                }
                "conflict" | "refused" => {
                    let reason = receipt_reason(Some(&receipt));
                    if reason.contains("conflicting_replay") {
                        emit_fence(
                            store,
                            config,
                            &request_id,
                            RemoteFenceClass::ConflictingReplay,
                            &format!("endpoint refused a recorded command: {reason}"),
                            now_unix_seconds,
                            report,
                        )
                    } else {
                        count_fault(
                            store,
                            config,
                            &request_id,
                            prior,
                            policy,
                            max_faults,
                            RemoteFenceClass::Unanswerable,
                            &format!("observe refused: {reason}"),
                            now_unix_seconds,
                            report,
                        )
                    }
                }
                _ => count_fault(
                    store,
                    config,
                    &request_id,
                    prior,
                    policy,
                    max_faults,
                    RemoteFenceClass::Unanswerable,
                    "observe answered unknown or unavailable",
                    now_unix_seconds,
                    report,
                ),
            }
        }
        None => count_fault(
            store,
            config,
            &request_id,
            prior,
            policy,
            max_faults,
            RemoteFenceClass::TransportExhausted,
            "transport fault issuing observe",
            now_unix_seconds,
            report,
        ),
    }
}

// ---------------------------------------------------------------------
// Facts, cursor bookkeeping
// ---------------------------------------------------------------------

/// The remote process identity string reported into the process-fact
/// pipeline — `remote:<incarnation>:<request>` — stable across the
/// writer's life so the launch-acceptance gate and the stop path
/// compare the same identity a `Running` fact minted.
pub(crate) fn remote_identity(fields: &ExecutorBindingFields) -> String {
    format!(
        "remote:{}:{}",
        fields.bound_incarnation_id, fields.request_id
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn report_process(
    store: &impl Store,
    config: &WorkloopConfig,
    request: &InvocationRequest,
    invocation_id: InvocationId,
    process_identity: &str,
    state: ProcessStateFact,
    exit_code: Option<i32>,
    event_id: &str,
    now_unix_seconds: i64,
) -> Result<(), ExecError> {
    report_fact(
        store,
        config,
        request,
        ObservationFact::ProcessState {
            invocation_id,
            process_identity: process_identity.to_string(),
            state,
            exit_code,
        },
        event_id.to_string(),
        now_unix_seconds,
    )
}

pub(crate) fn report_fact(
    store: &impl Store,
    config: &WorkloopConfig,
    request: &InvocationRequest,
    fact: ObservationFact,
    event_id: String,
    now_unix_seconds: i64,
) -> Result<(), ExecError> {
    let obs = Observation {
        delivery: Some(DeliveryId {
            scope: DeliveryScope::Local,
            source: "remote_reconcile".into(),
            event_id,
        }),
        subject_work_id: Some(request.work_id.clone()),
        subject_execution_id: Some(request.execution_id.clone()),
        fact,
        observed_unix_seconds: now_unix_seconds,
    };
    match handle_observation(store, config, &obs, now_unix_seconds)? {
        IngestReceipt::Rejected(detail) => Err(ExecError::Fault(format!(
            "reconcile report rejected: {detail}"
        ))),
        _ => Ok(()),
    }
}

/// Record the proven-gone fact for a bound-incarnation stop proof:
/// the `Exited` process fact resolves the Invocation and settles the
/// Execution through the same path a local stop proof takes.
#[allow(clippy::too_many_arguments)]
pub(crate) fn adopt_terminal(
    store: &impl Store,
    config: &WorkloopConfig,
    request: &Option<InvocationRequest>,
    invocation: &Option<Invocation>,
    fields: &ExecutorBindingFields,
    receipt: &ExecutorReceiptV1,
    now_unix_seconds: i64,
    report: &mut ReconcileReport,
) -> Result<(), ExecError> {
    if let Some(request) = request {
        let remote: &dyn RemoteStore = store;
        record_receipt_lifecycle(
            remote,
            request,
            &fields.invocation_id,
            receipt,
            now_unix_seconds,
        );
    }
    if let (Some(request), Some(invocation)) = (request, invocation)
        && invocation.state.is_unresolved_writer()
    {
        // The endpoint's stopped proof carries the leader's proven
        // exit status — the only positive completion evidence a
        // status-zero gate may count. A proof without one (signal,
        // reparented, or an endpoint that never recorded it) reports
        // `None`, never a pass.
        let exit_code = receipt
            .result
            .get("proof")
            .and_then(|p| p.get("leader_exit_code"))
            .and_then(|c| c.as_i64())
            .and_then(|c| i32::try_from(c).ok());
        report_process(
            store,
            config,
            request,
            invocation.id.clone(),
            &remote_identity(fields),
            ProcessStateFact::Exited,
            exit_code,
            &format!(
                "rec:{}:exited:{}",
                fields.request_id, receipt.receipt_digest
            ),
            now_unix_seconds,
        )?;
    }
    report.proven.push(fields.request_id.clone());
    Ok(())
}

/// Mark the request settled: the durable record proves its binding
/// can never hold a live writer — a bound terminal proof adopted
/// while the Invocation stood resolved, a sealed never-started
/// verdict with the writer question closed, or a dead bound
/// incarnation under a start that provably spawned nothing (#756) —
/// so the operation ledger is never read for it again (#733). The
/// mark is bookkeeping on the same CAS cursor: a loss to a
/// concurrent cursor write defers settling to the next pass, never a
/// `ledger_conflict` fence.
pub(crate) fn settle_request(
    store: &impl Store,
    request_id: &str,
    prior: &Option<ExecutorReconcile>,
) -> Result<(), ExecError> {
    let expected = prior.as_ref().map_or(0, |c| c.updated_seq);
    match store.transact(|tx| {
        tx.apply(&Effect::UpsertExecutorReconcile {
            cursor: ExecutorReconcile {
                request_id: request_id.to_string(),
                consecutive_faults: prior.as_ref().map_or(0, |c| c.consecutive_faults),
                fenced_class: prior.as_ref().and_then(|c| c.fenced_class.clone()),
                next_attempt_unix_ms: prior.as_ref().map_or(0, |c| c.next_attempt_unix_ms),
                updated_seq: expected + 1,
                settled: true,
            },
            expected_seq: expected,
        })
    }) {
        Ok(()) | Err(StoreError::ConstraintConflict { .. }) => Ok(()),
        Err(e) => Err(ExecError::Store(e)),
    }
}

/// A productive step clears the bounded fault count; a fence survives
/// — the Attention it names stands until a human lifts it.
pub(crate) fn reset_cursor(
    store: &impl Store,
    request_id: &str,
    prior: &Option<ExecutorReconcile>,
) -> Result<(), ExecError> {
    let Some(prior) = prior else {
        return Ok(());
    };
    // Both counters gate the no-op: `next_attempt` carries the
    // pending probe's spent count in its sub-second residue, and the
    // defer leaves `consecutive_faults` untouched — a residue
    // surviving a productive reset would spend the next window's
    // probes before they ran.
    if prior.consecutive_faults == 0 && prior.next_attempt_unix_ms == 0 {
        return Ok(());
    }
    store.transact(|tx| {
        tx.apply(&Effect::UpsertExecutorReconcile {
            cursor: ExecutorReconcile {
                request_id: request_id.to_string(),
                consecutive_faults: 0,
                fenced_class: prior.fenced_class.clone(),
                next_attempt_unix_ms: 0,
                updated_seq: prior.updated_seq + 1,
                settled: prior.settled,
            },
            expected_seq: prior.updated_seq,
        })
    })?;
    Ok(())
}

/// Count one unproductive step against the durable budget; crossing
/// `transport_max_retries` emits the named fence instead.
#[allow(clippy::too_many_arguments)]
pub(crate) fn count_fault(
    store: &impl Store,
    config: &WorkloopConfig,
    request_id: &str,
    prior: &Option<ExecutorReconcile>,
    policy: &WorkPolicy,
    max_faults: u32,
    fence_class: RemoteFenceClass,
    detail: &str,
    now_unix_seconds: i64,
    report: &mut ReconcileReport,
) -> Result<(), ExecError> {
    if let Some((_stored_class, class)) = stored_fence(prior.as_ref()) {
        report.fenced.push((request_id.to_string(), class));
        return Ok(());
    }
    let faults = prior.as_ref().map_or(0, |c| c.consecutive_faults) + 1;
    if faults >= max_faults {
        return emit_fence(
            store,
            config,
            request_id,
            fence_class,
            detail,
            now_unix_seconds,
            report,
        );
    }
    let backoff = policy
        .transport_backoff_seconds
        .get(faults.saturating_sub(1) as usize)
        .or_else(|| policy.transport_backoff_seconds.last())
        .copied()
        .unwrap_or(0);
    let next_attempt = now_unix_seconds.saturating_mul(1000) + backoff as i64 * 1000;
    let expected = prior.as_ref().map_or(0, |c| c.updated_seq);
    store.transact(|tx| {
        tx.apply(&Effect::UpsertExecutorReconcile {
            cursor: ExecutorReconcile {
                request_id: request_id.to_string(),
                consecutive_faults: faults,
                fenced_class: None,
                next_attempt_unix_ms: next_attempt,
                updated_seq: expected + 1,
                settled: prior.as_ref().is_some_and(|c| c.settled),
            },
            expected_seq: expected,
        })
    })?;
    report
        .faults
        .push((request_id.to_string(), detail.to_string()));
    Ok(())
}

/// The one-window probe passes a pending request gets under a dead
/// incarnation before the `incarnation_changed` fence: the
/// endpoint's own settle can need two serial
/// `UNIDENTIFIED_LAUNCH_ABSENT_SECONDS` bounds — the intent-age
/// gate, then the `sweep_observed` marker — so probes pacing one
/// window apart span that in full plus a pass of latency, and only
/// the fourth non-adoptable answer claims the fence.
const PENDING_PROBE_WINDOWS: u32 = 3;

/// The spent probe count this arm has accumulated — the sub-second
/// residue `defer_pending_probe` leaves on `next_attempt_unix_ms`
/// as a negative offset (slot − spent), so the backoff gate still
/// opens on the slot. Every other cursor writer (`count_fault`,
/// `reset_cursor`, the operator's lift row) produces a
/// whole-milliseconds value, so a zero residue is a fresh window:
/// fault history accrued through the transport/replay paths can
/// extend the window's restart, but never shorten it below the
/// endpoint's own settle bound.
fn pending_probes_spent(prior: Option<&ExecutorReconcile>) -> u32 {
    let residue = prior.map_or(0, |c| c.next_attempt_unix_ms.rem_euclid(1000));
    if residue == 0 {
        0
    } else {
        (1000 - residue) as u32
    }
}

/// Defer the pending request's next bound probe one shared
/// `UNIDENTIFIED_LAUNCH_ABSENT_SECONDS` out — the pace the
/// endpoint's own settle sweep runs on — recording the attempt so
/// the persisted backoff gate holds the pass closed until the
/// slot. `probes_used` rides the sub-second residue of
/// `next_attempt_unix_ms` as a negative offset — `pending_probes_spent`
/// reads it back — so the pace stays readable to the backoff gate
/// while the spent count stays this arm's own. `consecutive_faults`
/// is preserved, not spent: the transport budget bounds wire faults
/// only — letting probe pacing consume it would shrink the window
/// below the endpoint's settle bound the first time a probe
/// faulted on the wire.
fn defer_pending_probe(
    store: &impl Store,
    request_id: &str,
    prior: &Option<ExecutorReconcile>,
    probes_used: u32,
    detail: &str,
    now_unix_seconds: i64,
    report: &mut ReconcileReport,
) -> Result<(), ExecError> {
    let expected = prior.as_ref().map_or(0, |c| c.updated_seq);
    let faults = prior.as_ref().map_or(0, |c| c.consecutive_faults);
    store.transact(|tx| {
        tx.apply(&Effect::UpsertExecutorReconcile {
            cursor: ExecutorReconcile {
                request_id: request_id.to_string(),
                consecutive_faults: faults,
                fenced_class: None,
                next_attempt_unix_ms: (now_unix_seconds
                    + crate::supervisor::UNIDENTIFIED_LAUNCH_ABSENT_SECONDS)
                    .saturating_mul(1000)
                    - i64::from(probes_used),
                updated_seq: expected + 1,
                settled: prior.as_ref().is_some_and(|c| c.settled),
            },
            expected_seq: expected,
        })
    })?;
    report
        .faults
        .push((request_id.to_string(), detail.to_string()));
    Ok(())
}

/// The delivery id a `RemoteFence` fact is reported under — stable so
/// a re-report dedupes against the fact the first fence emission wrote.
fn fence_event_id(request_id: &str, stored_class: &str) -> String {
    format!("rec:{request_id}:fence:{stored_class}")
}

/// A stored `fenced_class` outside the closed vocabulary is still a
/// fence: a corrupt or future-version value fails closed — the request
/// stays frozen — while the class degrades to `record_corrupt` for
/// reporting. The raw stored string rides the fact delivery id so the
/// re-report binds what the cursor actually recorded, and the fact's
/// detail names the stored value an operator must reconcile.
pub(crate) fn stored_fence(
    cursor: Option<&ExecutorReconcile>,
) -> Option<(String, RemoteFenceClass)> {
    let raw = cursor?.fenced_class.as_deref()?;
    Some((
        raw.to_string(),
        RemoteFenceClass::parse(raw).unwrap_or(RemoteFenceClass::RecordCorrupt),
    ))
}

/// Re-report the `RemoteFence` fact for an already-fenced request when
/// no observation carries its delivery id — the repair path for a
/// crash between the fence commit and the fact write (INV:
/// fence-fact-at-least-once). A landed fact makes this a no-op; a
/// re-report failure counts against this request, never the pass.
#[allow(clippy::too_many_arguments)]
pub(crate) fn refence_fact(
    store: &impl Store,
    config: &WorkloopConfig,
    request: &InvocationRequest,
    invocation_id: Option<InvocationId>,
    stored_class: &str,
    class: RemoteFenceClass,
    request_id: &str,
    now_unix_seconds: i64,
    report: &mut ReconcileReport,
) -> Result<(), ExecError> {
    let event_id = fence_event_id(request_id, stored_class);
    let delivered = store.transact(|tx| {
        Ok(tx.observations_for_work(&request.work_id)?.iter().any(|o| {
            o.delivery.as_ref().is_some_and(|d| {
                d.scope == DeliveryScope::Local
                    && d.source == "remote_reconcile"
                    && d.event_id == event_id
            })
        }))
    })?;
    if delivered {
        return Ok(());
    }
    let detail = if stored_class == class.as_str() {
        format!(
            "remote fence {} fact re-reported by a later reconcile pass",
            class.as_str()
        )
    } else {
        format!(
            "stored fenced_class '{stored_class}' is outside the closed vocabulary; fact re-reported as {}",
            class.as_str()
        )
    };
    if let Err(e) = report_fact(
        store,
        config,
        request,
        ObservationFact::RemoteFence {
            request_id: request_id.to_string(),
            invocation_id,
            class,
            detail,
        },
        event_id,
        now_unix_seconds,
    ) {
        report.faults.push((
            request_id.to_string(),
            format!("fence fact re-report failed: {e}"),
        ));
    }
    Ok(())
}

/// Emit the named fence: the cursor records the class durably first —
/// a fenced request stays fenced — then the `RemoteFence` fact moves
/// the Execution to its fail-closed hold. A crash between the two
/// leaves the cursor fenced with no fact, repaired by the fenced
/// gate's re-report on every later pass. A cursor CAS loss is a ledger
/// disagreement resolved against the durable row: the stored class
/// wins when the racing write fenced, otherwise the fence is retried
/// once and otherwise deferred to the next pass — the conflict never
/// propagates past the request that raised it, and a fact-write
/// failure counts against this request alone.
pub(crate) fn emit_fence(
    store: &impl Store,
    config: &WorkloopConfig,
    request_id: &str,
    class: RemoteFenceClass,
    detail: &str,
    now_unix_seconds: i64,
    report: &mut ReconcileReport,
) -> Result<(), ExecError> {
    let mut attempts = 0usize;
    loop {
        let prior = store.transact(|tx| tx.executor_reconcile(request_id))?;
        if let Some((stored_class, fenced)) = stored_fence(prior.as_ref()) {
            // A racing write fenced first — the durable class wins.
            // The fact is still at-least-once: a caller whose sealed
            // record is corrupt never reaches `reconcile_one_inner`'s
            // fenced gate — its `refence_fact` — so this arm repairs
            // the crash window between cursor commit and fact write
            // itself, under the same recorded delivery id.
            let request = store.transact(|tx| tx.request(request_id))?;
            if let Some(request) = request {
                let invocation = store.transact(|tx| tx.invocation_for_request(request_id))?;
                refence_fact(
                    store,
                    config,
                    &request,
                    invocation.map(|i| i.id),
                    &stored_class,
                    fenced,
                    request_id,
                    now_unix_seconds,
                    report,
                )?;
            }
            report.fenced.push((request_id.to_string(), fenced));
            return Ok(());
        }
        let expected = prior.as_ref().map_or(0, |c| c.updated_seq);
        match store.transact(|tx| {
            tx.apply(&Effect::UpsertExecutorReconcile {
                cursor: ExecutorReconcile {
                    request_id: request_id.to_string(),
                    consecutive_faults: 0,
                    fenced_class: Some(class.as_str().to_string()),
                    next_attempt_unix_ms: 0,
                    updated_seq: expected + 1,
                    // A fence un-settles: the request owes the
                    // `RemoteFence` fact's at-least-once repair on
                    // every pass until the fact lands.
                    settled: false,
                },
                expected_seq: expected,
            })
        }) {
            Ok(()) => break,
            Err(StoreError::ConstraintConflict { .. }) => {
                attempts += 1;
                if attempts >= 2 {
                    report.faults.push((
                        request_id.to_string(),
                        "reconcile cursor contested; fence deferred to the next pass".into(),
                    ));
                    return Ok(());
                }
            }
            Err(e) => return Err(e.into()),
        }
    }
    let request = store.transact(|tx| tx.request(request_id))?;
    let invocation = store.transact(|tx| tx.invocation_for_request(request_id))?;
    if let Some(request) = request
        && let Err(e) = report_fact(
            store,
            config,
            &request,
            ObservationFact::RemoteFence {
                request_id: request_id.to_string(),
                invocation_id: invocation.map(|i| i.id),
                class,
                detail: detail.to_string(),
            },
            fence_event_id(request_id, class.as_str()),
            now_unix_seconds,
        )
    {
        report.faults.push((
            request_id.to_string(),
            format!("fence fact not reported: {e}"),
        ));
    }
    report.fenced.push((request_id.to_string(), class));
    Ok(())
}
