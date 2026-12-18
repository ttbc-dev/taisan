//! Capacity reservation/release accounting (#324): the durable-read
//! classification every capacity decision shares.
//!
//! Two ledgers answer two different caps against the same recorded
//! state:
//!
//! - The **global** pool is the `capacity_slots` table; which
//!   [`crate::domain::ExecutionState`]s hold a row is the single rule
//!   [`crate::domain::ExecutionState::holds_capacity`] names.
//! - The **endpoint** pool is the bound executor's bounded set of
//!   execution slots (`docs/remote-executor.md` §2.3, sized by the
//!   sealed `max_concurrent_invocations`, one when absent): a slot is
//!   occupied by each peer binding whose recorded operations admit a
//!   possibly-live writer, or each live verification run bound to the
//!   same endpoint in a slot-holding phase. [`remote_slot_busy`] is
//!   that probe, run inside the caller's own transaction so an
//!   admission decides the global claim and the endpoint cap on one
//!   ledger snapshot.
//!
//! Writer liveness is never taken from a status label: [`writer_state`]
//! reads only durable operation records — a `stopped` receipt whose
//! proof binds the recorded incarnation, a sealed never-started
//! verdict, or the verified absence of a recorded start. An unproven
//! writer keeps both slots and is what the leak/attention surface
//! reports as retained-pending-proof.

use serde::{Deserialize, Serialize};

use crate::domain::{ADOPTED_ARTIFACT_PREFIX, WorkProvenance};
use crate::executor::{
    ExecutorLimits, ExecutorOperation, ExecutorReceiptV1, OperationKind, VerificationRunRecord,
};
use crate::store::ReadView;

/// What the durable start record proves about the remote writer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriterState {
    /// No `start` operation was ever recorded — the binding was
    /// committed but dispatch never completed a start (a crash between
    /// bind and start). Dispatch owns the next step.
    BoundOnly,
    /// A `prepared` receipt exists but no `start` was recorded —
    /// the crash window between prepare and start; dispatch owns it.
    PreparedNotStarted,
    /// A `start` command is recorded but unreceipted: it may have
    /// spawned before its answer was lost — a possibly-live writer.
    UnreceiptedStart,
    /// The start answer is recorded `unknown`: the endpoint's own
    /// record could not prove the outcome — a possibly-live writer.
    UnknownStart,
    /// A `refused:conflicting_replay` start answer — the endpoint's
    /// replay fence: the two ledgers disagree about a recorded
    /// operation identity and nothing proceeds under disagreement.
    /// The writer question is unanswerable while the records
    /// disagree — a possibly-live writer.
    LedgerConflict,
    /// A `started` receipt is recorded: the writer is live until a
    /// bound proof says otherwise.
    Live,
    /// `known_not_started` or a typed `refused`: durable proof no
    /// process exists for this start identity.
    NeverStarted { reason: String },
    /// A `stopped` receipt whose proof binds `bound_incarnation_id`:
    /// the writer is proven gone — the reservation may release.
    Terminal,
}

/// Whether the state admits a possibly-live writer — the cases that
/// keep the reservation and the fencing rules alive.
pub fn possibly_live(state: &WriterState) -> bool {
    matches!(
        state,
        WriterState::UnreceiptedStart
            | WriterState::UnknownStart
            | WriterState::LedgerConflict
            | WriterState::Live
    )
}

/// Whether every execution slot the bound endpoint admits may still be
/// occupied — the coordinator-side capacity admission `docs/
/// remote-executor.md` §2.3 assigns to every start mint. Each peer
/// bound request whose recorded ops still admit a possibly-live
/// writer, and each live verification run bound to the same endpoint
/// in a slot-holding phase, occupies one slot; the pool is busy once
/// `limit` (the bound `max_concurrent_invocations`) or more holders
/// are counted (#696). The check is conservative over recorded state
/// on purpose: deferring a start costs a pass, while racing the pool
/// spends the one start record a request admits
/// (`executor_operations` uniqueness) on a busy answer the reconcile
/// pass must then re-drive.
///
/// The probe reads inside the caller's transaction (#324): an
/// admission decides the global capacity claim and the endpoint cap
/// against the same ledger snapshot, so a saturated endpoint defers
/// only its own pool's work. `excluding` names the caller's own
/// request or verification id so a drive checking mid-lifecycle never
/// fences itself.
///
/// Every read the probe cannot satisfy answers `true` — an
/// unverifiable binding, an unparseable body, an unreadable ops or
/// run list can never disprove a possibly-live writer, so the probe
/// fails closed to busy rather than admit a start it cannot bound.
/// A zero bound can admit no slot and also answers `true` (validation
/// refuses it at configuration load). One corrupt row therefore
/// defers only this endpoint's queued work instead of aborting the
/// caller's dispatch scan; a store too dead to write still fails at
/// the caller's own deferral apply, keeping the scan's per-item versus
/// infrastructure distinction.
pub fn remote_slot_busy(
    tx: &dyn ReadView,
    endpoint_id: &str,
    excluding: &str,
    limit: u32,
) -> bool {
    if limit == 0 {
        return true;
    }
    // The endpoint-scoped read is one query, not a per-binding
    // transaction: a missing or unmappable placement comes back as a
    // same-endpoint candidate so the probe fails closed rather than
    // admit a start over a writer it cannot attribute.
    let Ok(bindings) = tx.executor_bindings_for_endpoint(endpoint_id) else {
        return true;
    };
    // A settled cursor means the durable record proves the binding
    // can never hold a live writer — an adopted bound terminal proof,
    // a sealed never-started verdict, or a dead bound incarnation —
    // so its operation bodies (the big rows, ~380 KB each) are not
    // read at all (#733, #756).
    let request_ids: Vec<String> = bindings
        .iter()
        .map(|b| b.request_id.clone())
        .filter(|id| id != excluding)
        .filter(|id| {
            !tx.executor_reconcile(id)
                .ok()
                .flatten()
                .is_some_and(|c| c.settled)
        })
        .collect();
    let mut ops_by_request: std::collections::BTreeMap<String, Vec<ExecutorOperation>> =
        std::collections::BTreeMap::new();
    if !request_ids.is_empty() {
        let Ok(ops) = tx.executor_operations_for_requests(&request_ids) else {
            return true;
        };
        for op in ops {
            ops_by_request
                .entry(op.request_id.clone())
                .or_default()
                .push(op);
        }
    }
    let mut occupied = 0u64;
    for binding in &bindings {
        if binding.request_id == excluding {
            continue;
        }
        let ops = ops_by_request
            .get(&binding.request_id)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let Ok(fields) = binding.fields() else {
            return true;
        };
        if slot_holds_writer(ops, &fields.bound_incarnation_id) {
            occupied += 1;
        }
    }
    let Ok(runs) = tx.live_verification_runs() else {
        return true;
    };
    for run in runs {
        if run.verification_id == excluding || run.endpoint_id != endpoint_id {
            continue;
        }
        if run_holds_execution_slot(&run) {
            occupied += 1;
        }
    }
    occupied >= u64::from(limit)
}

/// Whether one peer binding's recorded operations hold the endpoint's
/// single execution slot — the probe's reading of the same durable
/// start record [`writer_state`] interprets for the owning request's
/// dispatch. The probe is simply [`possibly_live`] (#756): a stored
/// `refused:limit_exceeded` start receipt leaves the start unanswered
/// for its owner — the pending dispatch replays the command — and for
/// a peer it cannot prove the spawn question either, because builds
/// predating unanswer-before-resend replayed such receipts without
/// stripping them: a resend that spawned and lost its `started`
/// answer leaves the stale refusal masking a live writer. Until a
/// fresh sealed verdict replaces it — the dispatch resend under the
/// bound incarnation, or the reconcile resend under a dead one — the
/// row holds the slot.
pub fn slot_holds_writer(ops: &[ExecutorOperation], bound_incarnation_id: &str) -> bool {
    possibly_live(&writer_state(ops, bound_incarnation_id))
}

/// The verify drive's durable run `detail`, mirrored member-for-member
/// from `remote_verify::RunDetail` — the owning schema lives in
/// `workloop-exec`, which depends on this crate, so the probe's decode
/// contract is kept here. The decision consumes only `stop_receipt`
/// and `op_counts`, but the gate it serves — an undecodable detail
/// fails closed to holding the endpoint slot — is defined over the
/// record's whole schema: a member malformed under the owning schema
/// must not turn an undecodable record into a decodable one, or a
/// corrupt `started`/`prepared` row could release the slot over a
/// possibly-live verifier (the fail-closed rewrite
/// docs/security/reviews/issue-686-smoke-replay-2026-12-11.md pins).
/// Unknown members are tolerated exactly as the owning schema
/// tolerates them — a record minted by a schema-superset build decodes
/// here as it decodes for the drive. A member added, renamed, or
/// retyped in `RunDetail` must be mirrored here;
/// `remote_verify::slot_hold_tests` binds the two member-for-member.
#[derive(Debug, Default, serde::Deserialize)]
#[serde(default)]
#[allow(dead_code)]
struct RunSlotDetail {
    prepared_id: Option<String>,
    max_concurrent_invocations: Option<u32>,
    pending_start_command_body: Option<String>,
    stop_receipt: Option<String>,
    collection_id: Option<String>,
    op_counts: std::collections::BTreeMap<String, u64>,
    timeout_ms: u64,
    output_cap: u64,
    note: Option<String>,
    deterministic_refusal: bool,
    prepare_offsets: std::collections::BTreeMap<String, u64>,
    collect_pull: bool,
    conflict: Vec<String>,
    evidence_fault: Option<String>,
    limits: Option<ExecutorLimits>,
    prepare_deadline_unix_seconds: Option<i64>,
    refused_before_remote_start: bool,
    queue_seq: Option<i64>,
    queued_unix_seconds: Option<i64>,
    ready_unix_seconds: Option<i64>,
    slot_acquired_unix_seconds: Option<i64>,
    slot_released_unix_seconds: Option<i64>,
    queue_wait_unix_seconds: Option<i64>,
    service_unix_seconds: Option<i64>,
    wait_reason: Option<String>,
    queue_position: Option<u64>,
    start_outcome_unproven: bool,
    start_admission_refused: bool,
    subject_produced: Option<String>,
    subject_argv_digests: Vec<String>,
    stop_fenced: bool,
    stop_observe_attempted: bool,
    stale_terminal_results: std::collections::BTreeMap<String, String>,
}

/// The verification queue / slot timing the run detail carries, read
/// through the same fail-closed decode the slot probe uses. A run
/// whose detail cannot decode yields no timing rather than fabricated
/// metrics; the slot-holding decision still fails closed through
/// [`run_holds_execution_slot`].
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct VerificationRunMetrics {
    pub queue_seq: Option<i64>,
    pub queued_unix_seconds: Option<i64>,
    pub ready_unix_seconds: Option<i64>,
    pub slot_acquired_unix_seconds: Option<i64>,
    pub slot_released_unix_seconds: Option<i64>,
    pub queue_wait_unix_seconds: Option<i64>,
    pub service_unix_seconds: Option<i64>,
    pub wait_reason: Option<String>,
    pub queue_position: Option<u64>,
    pub start_ops: u64,
    pub start_outcome_unproven: bool,
    pub start_admission_refused: bool,
    pub stop_fenced: bool,
    pub failure_reason: Option<String>,
}

/// Decode one run's queue/slot metrics from its durable detail — the
/// readable mirror of the owning `remote_verify::RunDetail`, never a
/// mutation path. A corrupt detail reads as an empty metric record so
/// the capacity projection cannot fabricate timing it never recorded.
pub fn verification_run_metrics(run: &VerificationRunRecord) -> VerificationRunMetrics {
    let detail = run
        .detail
        .as_deref()
        .and_then(|raw| serde_json::from_str::<RunSlotDetail>(raw).ok());
    match detail {
        Some(detail) => VerificationRunMetrics {
            queue_seq: detail.queue_seq,
            queued_unix_seconds: detail.queued_unix_seconds,
            ready_unix_seconds: detail.ready_unix_seconds,
            slot_acquired_unix_seconds: detail.slot_acquired_unix_seconds,
            slot_released_unix_seconds: detail.slot_released_unix_seconds,
            queue_wait_unix_seconds: detail.queue_wait_unix_seconds,
            service_unix_seconds: detail.service_unix_seconds,
            wait_reason: detail.wait_reason.clone(),
            queue_position: detail.queue_position,
            start_ops: detail
                .op_counts
                .get(OperationKind::Start.as_str())
                .copied()
                .unwrap_or(0),
            start_outcome_unproven: detail.start_outcome_unproven,
            start_admission_refused: detail.start_admission_refused,
            stop_fenced: detail.stop_fenced,
            failure_reason: detail.note.clone(),
        },
        None => VerificationRunMetrics::default(),
    }
}

/// Why a live verification run's artifact subject cannot be driven —
/// the single read-only driveability predicate shared by the capacity
/// projection's wedge classification and the remote-verify FIFO queue
/// audit. A driveable handoff needs the handoff row, invocation,
/// execution, Work, request and the request's bound spec; a driveable
/// adopted head needs an adopted provenance row under an
/// adopted/change-bound Work with its approved spec and matching
/// artifact prefix. `None` means the subject is driveable.
pub fn verification_subject_orphan_reason(
    tx: &dyn ReadView,
    artifact_id: &str,
) -> Result<Option<&'static str>, crate::store::StoreError> {
    match tx.artifact_handoff(artifact_id)? {
        Some(handoff) => match tx.invocation_for_request(&handoff.request_id)? {
            None => Ok(Some("missing_invocation_subject")),
            Some(invocation) => match tx.execution(&invocation.execution_id)? {
                None => Ok(Some("missing_execution_subject")),
                Some(execution) => match tx.work(&execution.work_id)? {
                    None => Ok(Some("missing_work_subject")),
                    Some(work) => match tx.request(&invocation.request_id)? {
                        None => Ok(Some("missing_request_subject")),
                        Some(request) => {
                            if tx.spec(&work.id, Some(request.spec_revision))?.is_some() {
                                Ok(None)
                            } else {
                                Ok(Some("missing_spec_subject"))
                            }
                        }
                    },
                },
            },
        },
        None => match tx.adopted_artifact(artifact_id)? {
            Some(adopted) => match tx.work(&adopted.work_id)? {
                None => Ok(Some("missing_adopted_work_subject")),
                Some(work) => {
                    if work.provenance != WorkProvenance::Adopted && work.change_binding.is_none() {
                        Ok(Some("non_adopted_work_subject"))
                    } else if artifact_id
                        .starts_with(&format!("{ADOPTED_ARTIFACT_PREFIX}{}/", work.id.0))
                    {
                        if tx.spec(&work.id, Some(work.approved_spec))?.is_some() {
                            Ok(None)
                        } else {
                            Ok(Some("missing_adopted_spec"))
                        }
                    } else {
                        Ok(Some("adopted_work_mismatch"))
                    }
                }
            },
            None => Ok(Some("missing_artifact_subject")),
        },
    }
}

/// Whether the run's endpoint request record may still hold the
/// endpoint's single execution slot — the coordinator-side admission
/// probe [`remote_slot_busy`] runs before any start mint. `started`
/// and `stopping` map to a live record until a stop receipt bound to
/// the run's incarnation proves the writer gone — the collect/record
/// tail past that proof holds no slot. A `prepared` run that already
/// spent a start op may sit `live_unknown` endpoint-side: the answer
/// was lost but the endpoint's durable start intent could still have
/// spawned the task. Later phases are proven past live. An
/// undecodable or absent detail proves nothing about the ops the run
/// spent — the answer fails closed rather than let a corrupt record
/// admit a second start over a possibly-live verifier.
pub fn run_holds_execution_slot(run: &VerificationRunRecord) -> bool {
    let detail = run
        .detail
        .as_deref()
        .map(|raw| serde_json::from_str::<RunSlotDetail>(raw).ok());
    match run.phase.as_str() {
        "started" | "stopping" => match detail {
            Some(Some(detail)) => detail.stop_receipt.is_none(),
            _ => true,
        },
        "prepared" => match detail {
            Some(Some(detail)) => {
                // Mirror the drive's prepared-ledger fail-closed rule
                // (#891): a detail with no recorded prepare ordinal
                // cannot prove what the run spent, so an empty `{}` or
                // `{"op_counts":{}}` shape holds the endpoint slot
                // regardless of start flags. A proven ledger holds no
                // slot when no start was spent, or when the last start
                // received the endpoint's verified `limit_exceeded`
                // transient backpressure answer (it admitted no
                // writer). Any other spent/unreceipted start fails
                // closed.
                let prepare_proven = detail
                    .op_counts
                    .get(OperationKind::Prepare.as_str())
                    .copied()
                    .unwrap_or(0)
                    > 0;
                if !prepare_proven {
                    true
                } else {
                    detail
                        .op_counts
                        .get(OperationKind::Start.as_str())
                        .copied()
                        .unwrap_or(0)
                        > 0
                        && !detail.start_admission_refused
                }
            }
            _ => true,
        },
        _ => false,
    }
}

/// The execution-slot bound one verification run sealed at mint —
/// the same mint-time seal the verify drive reads (#696), or the
/// documented single-slot default for a pre-#696 or undecodable
/// record.
pub fn run_max_concurrent_invocations(run: &VerificationRunRecord) -> u32 {
    run.detail
        .as_deref()
        .and_then(|raw| serde_json::from_str::<RunSlotDetail>(raw).ok())
        .and_then(|detail| detail.max_concurrent_invocations)
        .unwrap_or(1)
}

/// A `start` answer `refused`/`limit_exceeded` scoped to the
/// execution-slot bound is the slot's transient backpressure
/// (docs/remote-executor.md §2.3), never the operation's verdict:
/// neither ledger stores it — the endpoint leaves the operation
/// unanswered too — so the next replay re-runs admission under the
/// same start identity instead of replaying a busy answer the request
/// could never outlive (`executor_one_start` admits exactly one start
/// record per request). A `limit_exceeded` naming any other bound is a
/// durable verdict — both ledgers store and replay it (contract §4).
pub fn transient_admission_refusal(kind: OperationKind, receipt: &ExecutorReceiptV1) -> bool {
    kind == OperationKind::Start && crate::executor::receipt_is_slot_saturation(receipt)
}

/// The `refused` reasons that prove the start never ran — under any
/// incarnation. `incarnation_mismatch` answers only after the process
/// record and the past-`prepared` states have had their say; the
/// `bound_request` refusals (`input_invalid`, `capability_missing`,
/// `configuration_mismatch`) reject the command's identity or inputs
/// before any spawn path, so identical bytes could never have passed
/// admission. Every other refusal stays unproven: durable stop intent
/// and the prepared-set identity check both answer
/// `request_identity_mismatch` *before* the process record is
/// consulted, `process_identity_unavailable` and `unavailable`
/// decline to answer the spawn question at all, and an unrecognized
/// reason fails closed as unproven rather than settling a possibly
/// live writer (#756 review).
pub fn refusal_proves_never_started(reason: &str) -> bool {
    matches!(
        reason,
        "incarnation_mismatch" | "input_invalid" | "capability_missing" | "configuration_mismatch"
    )
}

/// Whether one `start` receipt is durable proof the writer never ran:
/// `known_not_started`, or `refused` naming one of the definitive
/// reasons [`refusal_proves_never_started`] admits. `conflicting_replay`
/// is deliberately absent — it is ledger disagreement with its own
/// fence class, never a never-started proof.
pub fn receipt_proves_never_started(receipt: &ExecutorReceiptV1) -> bool {
    let status = receipt.result.get("status").and_then(|s| s.as_str());
    let reason = receipt.result.get("reason").and_then(|r| r.as_str());
    status == Some("known_not_started")
        || (status == Some("refused") && reason.is_some_and(refusal_proves_never_started))
}

/// Whether the recorded `start` carries a sealed never-started
/// verdict — the same test [`receipt_proves_never_started`] applies
/// to the stored receipt. The pending-request dispatch consumes the
/// request on it: the binding pins the request to an incarnation the
/// endpoint no longer serves, and the recorded-start gate can never
/// dispatch it again (#756).
pub fn start_verdict_proves_never_started(ops: &[ExecutorOperation]) -> bool {
    find_receipt(ops, OperationKind::Start).is_some_and(|r| receipt_proves_never_started(&r))
}

/// The last recorded receipt of one operation kind.
pub fn find_receipt(ops: &[ExecutorOperation], kind: OperationKind) -> Option<ExecutorReceiptV1> {
    ops.iter()
        .filter(|o| o.operation_kind == kind)
        .filter_map(|o| o.receipt_body.as_ref())
        .filter_map(|body| ExecutorReceiptV1::parse(body).ok())
        .next_back()
}

/// The recorded start outcome — the single `start` slot's verdict plus
/// the terminal override a bound-incarnation stop proof carries.
pub fn writer_state(ops: &[ExecutorOperation], bound_incarnation_id: &str) -> WriterState {
    if terminal_receipt(ops, bound_incarnation_id).is_some() {
        return WriterState::Terminal;
    }
    let Some(start) = ops
        .iter()
        .find(|o| o.operation_kind == OperationKind::Start)
    else {
        return if find_receipt(ops, OperationKind::Prepare).is_some() {
            WriterState::PreparedNotStarted
        } else {
            WriterState::BoundOnly
        };
    };
    let Some(body) = &start.receipt_body else {
        return WriterState::UnreceiptedStart;
    };
    let Ok(receipt) = ExecutorReceiptV1::parse(body) else {
        return WriterState::UnknownStart;
    };
    // A stored `refused:limit_exceeded` start answer is a busy status,
    // never the operation's verdict — rows sealed before the transient
    // rule can hold one. The start stands unanswered: the pending
    // dispatch replays the command and re-runs admission.
    if transient_admission_refusal(start.operation_kind, &receipt) {
        return WriterState::UnreceiptedStart;
    }
    match receipt.result.get("status").and_then(|s| s.as_str()) {
        Some("started") => WriterState::Live,
        Some("known_not_started") => WriterState::NeverStarted {
            reason: receipt_reason(Some(&receipt)),
        },
        Some("refused") => {
            let reason = receipt_reason(Some(&receipt));
            // `conflicting_replay` is the endpoint's replay fence —
            // ledger disagreement, never a never-started proof: the
            // writer question is unanswerable while the records
            // disagree, so the binding stays possibly-live and holds
            // its endpoint slot until the conflict fence lands (#756
            // review). The definitive refusals prove the start never
            // ran; every other — `request_identity_mismatch` above
            // all — is ambiguous under *any* incarnation and reads
            // possibly-live the same way.
            if reason == "conflicting_replay" {
                WriterState::LedgerConflict
            } else if refusal_proves_never_started(&reason) {
                WriterState::NeverStarted { reason }
            } else {
                WriterState::UnknownStart
            }
        }
        _ => WriterState::UnknownStart,
    }
}

/// The recorded `stopped` receipt whose proof names the bound
/// incarnation — the only release the reservation admits.
pub fn terminal_receipt(
    ops: &[ExecutorOperation],
    bound_incarnation_id: &str,
) -> Option<ExecutorReceiptV1> {
    ops.iter()
        .filter(|o| {
            matches!(
                o.operation_kind,
                OperationKind::Observe | OperationKind::RequestStop
            )
        })
        .filter_map(|o| o.receipt_body.as_ref())
        .filter_map(|body| ExecutorReceiptV1::parse(body).ok())
        .find(|receipt| {
            receipt.result.get("status").and_then(|s| s.as_str()) == Some("stopped")
                && proof_binds(receipt, bound_incarnation_id)
        })
}

/// Whether a `stopped` receipt's proof names the bound incarnation —
/// the only stop evidence the reservation admits.
pub fn proof_binds(receipt: &ExecutorReceiptV1, bound_incarnation_id: &str) -> bool {
    receipt
        .result
        .get("proof")
        .and_then(|p| p.get("incarnation_id"))
        .and_then(|i| i.as_str())
        == Some(bound_incarnation_id)
}

/// The human-readable `reason` member one receipt carries.
pub fn receipt_reason(receipt: Option<&ExecutorReceiptV1>) -> String {
    receipt
        .and_then(|r| r.result.get("reason").and_then(|x| x.as_str()))
        .unwrap_or("unknown")
        .to_string()
}
