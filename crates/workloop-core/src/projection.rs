//! Read-only derived state over the store. Queries never refresh the host
//! or start a worker; every view is shaped from saved Work/Execution/
//! Invocation records and Observations — there is no separate card state.

use serde::{Deserialize, Serialize};

use crate::command::{CommandDecision, CommandId};
use crate::domain::*;
use crate::identity::{ChangeRequestRef, CommitRevision, HostActorRef, IssueRef};
use crate::observation::{
    ArtifactFact, HostActionStatus, ObservationFact, Outcome, ProcessStateFact, ReadRevision,
    ReadSubject,
};
use crate::store::{
    Deferral, IntakeCandidateStatus, IntakeRunState, IntakeSourceOwner, IntakeTrigger, ReadView,
    StoreError,
};
use crate::work::DEFAULT_PENDING_QUEUE_LIMIT;

/// Whether a source's evidence could actually be read. An unavailable or
/// unknown source is not evidence of a clean result — an empty finding
/// list with an unavailable review source proves nothing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Availability {
    Known,
    Unknown,
    Unavailable,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceStatus {
    pub source: String,
    pub availability: Availability,
    pub observed_unix_seconds: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum QueryResult<T> {
    Found {
        value: T,
        as_of: EventSequence,
        sources: Vec<SourceStatus>,
    },
    NotFound,
    Forbidden,
    StoreUnavailable,
}

/// Kanban-style phase derived from the current Execution — not stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkPhase {
    Queued,
    Implementing,
    Reviewing,
    Converging,
    Waiting,
    Paused,
    Stopping,
    Completed,
    Stopped,
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkSummary {
    pub work_id: WorkId,
    pub version: u64,
    pub phase: WorkPhase,
    pub current_execution_id: Option<ExecutionId>,
    pub attention_count: usize,
    pub outcome: Option<Outcome>,
    pub evidence: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkListView {
    pub items: Vec<WorkSummary>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecutionView {
    pub execution_id: ExecutionId,
    pub state: ExecutionState,
    /// `uncertain` while ownership of a writer is unproven.
    pub ownership: String,
    pub invocation_ids: Vec<InvocationId>,
    /// The execution's durable request rows explained for inspection
    /// (#379): role, executor identity, liveness class, and any
    /// dispatch-refusal code.
    pub requests: Vec<RequestView>,
    pub outcome: Option<Outcome>,
}

/// The bound endpoint's public descriptor — transport kind/host/port
/// and the authenticated identity digest. Credential references are
/// opaque provider names and never appear in inspect output.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestEndpointView {
    pub endpoint_id: String,
    pub kind: String,
    pub host: String,
    pub port: u16,
    pub expected_identity_digest: String,
}

/// One durable request row the inspect surface explains (#379): which
/// executor it is bound to, its role, whether it is still pending /
/// launched / refused, and the refusal code when it is.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestView {
    pub request_id: String,
    pub role: InvocationRole,
    /// The recorded executor identity — `local` or the bound
    /// endpoint's id. A row recorded before placement existed carries
    /// no binding; its executor is the coordinator host's local one.
    pub executor: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<RequestEndpointView>,
    /// The placement schema version + resolved-policy digest the
    /// binding was stamped with at admission; `None` on a
    /// pre-placement row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement_schema_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement_config_digest: Option<String>,
    /// `pending` while unconsumed, `launched` once an Invocation
    /// exists for the request, `refused` once a durable
    /// dispatch-refusal fact names it, and `consumed` when the row was
    /// consumed with neither (a dispatch gate that can never launch it).
    pub liveness: String,
    /// The refusal code when refused: a `request.*` dispatch-refusal
    /// code for request-integrity refusals, or the named lane class
    /// for identity/permission refusals — e.g.
    /// `reviewer_permission_unavailable` (#321).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refusal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invocation_id: Option<InvocationId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invocation_state: Option<InvocationState>,
}

/// One finding the detail pane displays: the occurrence id a
/// `JudgeFindings` decision names, plus the source-supplied key and
/// the sealed claim's human-readable text for display. Identity is
/// the occurrence id, never the display text.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct FindingView {
    pub occurrence_id: String,
    pub source_key: String,
    /// The sealed claim's finding text — display only.
    #[serde(default)]
    pub summary: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkDetailView {
    pub work_id: WorkId,
    pub version: u64,
    pub current_execution_id: Option<ExecutionId>,
    pub executions: Vec<ExecutionView>,
    /// The change request the Work opened and its latest observed head.
    pub current_change: Option<(ChangeRequestRef, Option<CommitRevision>)>,
    /// The Work's latest sealed review round's occurrences; older
    /// revisions stay in evidence.
    pub findings: Vec<FindingView>,
    /// The sealed round id those findings belong to.
    pub current_round_id: Option<String>,
    /// Cross-round convergence context for the judgment surface (#770):
    /// where the displayed sealed round sits in the Work's review/fix
    /// loop — round ordinal vs the bound, per-round and cumulative
    /// finding counts, recurring vs new finding keys, fix-account
    /// usage, and heads covered so far. `None` when the Work has no
    /// sealed round on the current target.
    #[serde(default)]
    pub review_convergence: Option<ReviewConvergence>,
    /// Judgments already recorded on the latest round's occurrence ids,
    /// each entry `occurrence_id:choice@actor` — the actor names who
    /// recorded that occurrence's effective decision (#787).
    pub judged: Vec<String>,
    pub outcome: Option<Outcome>,
    pub attention: Vec<AttentionView>,
    pub evidence: Vec<String>,
    /// The Work's review-verdict publication obligations (#312,
    /// `docs/review-publication.md`) — the queryable per-(head,
    /// verdict) `pending`/`delivered`/`superseded` state.
    #[serde(default)]
    pub publications: Vec<PublicationView>,
    /// The Work's review head-signal obligations (#334,
    /// `docs/review-signals.md`) — the queryable per-(head, artifact)
    /// `pending`/`delivered`/`superseded` state for the lifecycle
    /// signals, the upserted status comment, and resolution comments.
    #[serde(default)]
    pub signals: Vec<SignalView>,
}

/// The queryable delivery state of one publication obligation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PublicationView {
    pub publication_id: String,
    pub change_request: String,
    pub head: CommitRevision,
    pub verdict: crate::publication::PublicationVerdict,
    pub findings_count: u32,
    pub run_id: String,
    pub state: crate::publication::PublicationState,
    pub attempts: u32,
    pub last_failure: Option<String>,
    pub action_id: Option<String>,
    pub marker: String,
}

/// The queryable delivery state of one signal obligation (#334).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SignalView {
    pub signal_id: String,
    pub change_request: String,
    pub head: CommitRevision,
    /// `armed` | `running` | `settled` | `status:<state>` |
    /// `resolution:<kind>:<command_id>`.
    pub artifact: String,
    pub run_id: String,
    pub state: crate::signal::SignalStatus,
    pub attempts: u32,
    pub last_failure: Option<String>,
    pub action_id: Option<String>,
    pub marker: String,
}

/// The lifecycle of one derivable Attention version (#806). Items are
/// derived, never stored; their lifecycle is the position they hold in
/// that derivation: `open` while the decision is still owed, `resolved`
/// once the condition no longer derives at all, `acknowledged` once an
/// `attention_acks` row names the version, and `superseded` when the
/// derivation can prove the decision is no longer owed — the Work's
/// outcome is decided, the arm's obligation moved on, or the drop's
/// recorded cause resolved elsewhere. Superseded items leave the
/// actionable enumeration on read and the attention reconciler retires
/// them durably through the ordinary ack effect.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttentionSupersession {
    /// The current Execution is `Succeeded` or `Cancelled` — the Work's
    /// outcome is decided, so recorded arm drops no longer owe a
    /// re-arm decision. A `Failed` Execution keeps its items: the
    /// retry/repair decision is still open and a post-retry arm
    /// re-evaluation may still want them.
    WorkTerminal,
    /// A newer arm row exists for the same change: the review
    /// obligation was re-armed after this drop and the newest arm's
    /// own lifecycle owns the surface — at most the newest unbound
    /// drop per change can stay open.
    ArmSuperseded,
    /// A `binding_unresolvable` drop whose change now carries a
    /// durable `change_binding` — the recorded cause resolved
    /// elsewhere and the bound Work's own lifecycle owns the surface.
    BindingResolved,
    /// The arm's bound subject is dead — the bound Work is gone or
    /// carries no current Execution, which is precisely why the drop
    /// surfaces unbound. A dead subject owes no re-arm decision.
    SubjectTerminal,
}

impl AttentionSupersession {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::WorkTerminal => "work_terminal",
            Self::ArmSuperseded => "arm_superseded",
            Self::BindingResolved => "binding_resolved",
            Self::SubjectTerminal => "subject_terminal",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AttentionView {
    /// Identifies the acknowledged version; a condition change resurfaces
    /// under a different id.
    pub attention_id: String,
    /// The Work this Attention anchors to; `None` for records that carry
    /// no Work (e.g., an unbound review-arm drop). Such items acknowledge
    /// under their own scope (`att:arm:` ids ack against the arm).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_id: Option<WorkId>,
    pub reason: String,
    pub evidence: Vec<String>,
    /// The threshold that produced this Attention, where one applies.
    pub investigation_threshold_seconds: Option<u64>,
    pub next_actor: String,
    pub next_action: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SlotHolder {
    pub execution_id: ExecutionId,
    pub state: ExecutionState,
    pub since: EventSequence,
    /// How the hold reads under the accounting rule (#324).
    pub hold: SlotHold,
}

/// How a held slot resolves under the accounting rule
/// (`ExecutionState::holds_capacity`, #324) — the capacity surface's
/// leak/attention classification. A status label never releases a
/// slot, so the surface names what each retained hold is missing.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SlotHold {
    /// The hold stands on durable facts: a recorded live writer, a
    /// `waiting` record whose writer is already resolved, or a pending
    /// request still awaiting dispatch — the admission reservation
    /// working as designed.
    Occupied,
    /// The hold is legal but stands on an unproven writer — the
    /// terminal-blocked record (`stopping`/`uncertain`) or a consumed
    /// admission keeps its slot until the named proof lands.
    /// `missing_proof` names exactly what releases it.
    RetainedPendingProof { missing_proof: String },
    /// The accounting rule is violated: a state that provably holds
    /// nothing still holds a row, or no Execution record backs the
    /// hold. The slot has no live holder — a leak until repaired.
    Leak { detail: String },
}

/// One live remote-verification request on the endpoint's single
/// execution slot, with its durable queue state and timing (#891).
/// Queue wait is measured from `ready_unix_seconds` (the prepared
/// appointment) to `slot_acquired_unix_seconds`; service time from
/// acquisition to the bound stop proof's release. `wait_class`
/// separates an ordinary single-slot wait from a wedge: a prepared
/// request behind a healthy holder is `normal_slot_wait`; a live run
/// with no driveable subject is `wedge_orphaned_subject`, never a
/// silent wait.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerificationQueueEntry {
    pub verification_id: String,
    pub artifact_id: String,
    pub endpoint_id: String,
    pub phase: String,
    pub slot_holder: bool,
    pub queue_seq: Option<i64>,
    pub queue_position: Option<u64>,
    pub queue_age_events: Option<i64>,
    pub queued_unix_seconds: Option<i64>,
    pub ready_unix_seconds: Option<i64>,
    pub slot_acquired_unix_seconds: Option<i64>,
    pub slot_released_unix_seconds: Option<i64>,
    pub queue_wait_unix_seconds: Option<i64>,
    pub service_unix_seconds: Option<i64>,
    pub wait_reason: Option<String>,
    pub failure_reason: Option<String>,
    pub start_ops: u64,
    pub start_outcome_unproven: bool,
    pub wait_class: String,
}

/// Aggregate verification-queue measurements over the durable run
/// history — queue wait, service time, observation window, derived
/// slot utilization, and failure reasons (#891). Computed from the
/// recorded timestamps, never a wall-clock guess.
///
/// The queue positions are endpoint-scoped, so the observation window
/// and utilization are pooled over the same scope: the window is the
/// sum of each endpoint's recorded timestamp span, and utilization is
/// `service_seconds_total / observation_window_seconds`. Retained runs
/// from multiple endpoints (reconfiguration/pin-mismatch history)
/// therefore contribute one slot-window denominator each instead of
/// sharing one global timeline, so valid single-slot endpoints cannot
/// report utilization above 1 (#891).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct VerificationMetrics {
    pub total_runs: usize,
    pub live_runs: usize,
    pub acknowledged_runs: usize,
    pub refused_runs: usize,
    pub lost_runs: usize,
    pub queue_wait_runs: usize,
    pub queue_wait_seconds_total: i64,
    pub queue_wait_seconds_max: i64,
    pub service_runs: usize,
    pub service_seconds_total: i64,
    pub service_seconds_max: i64,
    pub observation_window_seconds: i64,
    pub slot_utilization: Option<f64>,
    pub failure_reasons: std::collections::BTreeMap<String, u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapacityView {
    pub used: usize,
    pub limit: u32,
    pub holders: Vec<SlotHolder>,
    /// Held reservations including external claims and their expiry.
    pub reservations: Vec<ResourceReservation>,
    /// Queued Executions deferred with their diagnostic.
    pub deferred: Vec<Deferral>,
    /// The leak report (#324): Execution ids whose held slot has no
    /// live holder under the accounting rule — the subset of `holders`
    /// classified [`SlotHold::Leak`]. Retained-pending-proof holds are
    /// surfaced on the holders themselves, never here: the writer
    /// question is still open on them by design.
    pub leaks: Vec<ExecutionId>,
    /// The mirror-image anomaly (#324 review): nonterminal Executions in
    /// a holding state that own no slot row — the residents the
    /// accounting rule counts but the table cannot back. Only a
    /// saturated pool at the moment of a correctness-mandatory
    /// transition produces this; the resident re-claims on a later
    /// holding-state update, so an entry here is transient — a
    /// persistent one names a resident that never updates.
    pub unbacked: Vec<ExecutionId>,
    /// Live remote-verification requests ordered by the durable FIFO
    /// slot queue (#891).
    #[serde(default)]
    pub verification_queue: Vec<VerificationQueueEntry>,
    /// Durable verification-queue and service measurements (#891).
    #[serde(default)]
    pub verification_metrics: VerificationMetrics,
}

fn store_source() -> SourceStatus {
    SourceStatus {
        source: "store".into(),
        availability: Availability::Known,
        observed_unix_seconds: None,
    }
}

/// Phase from the Work's current Execution and its latest Invocation role.
pub fn phase_of(execution: &Execution, invocations: &[Invocation]) -> WorkPhase {
    match execution.state {
        ExecutionState::Queued => WorkPhase::Queued,
        ExecutionState::Ready | ExecutionState::Running => {
            match invocations.last().map(|i| &i.role) {
                Some(InvocationRole::Review) => WorkPhase::Reviewing,
                _ => WorkPhase::Implementing,
            }
        }
        ExecutionState::Waiting => WorkPhase::Waiting,
        ExecutionState::Paused => WorkPhase::Paused,
        ExecutionState::Stopping => WorkPhase::Stopping,
        ExecutionState::Uncertain => WorkPhase::Unknown,
        ExecutionState::Succeeded => WorkPhase::Completed,
        ExecutionState::Failed | ExecutionState::Cancelled => WorkPhase::Stopped,
    }
}

/// The Work's attention-carrying Execution: the nonterminal one, else the
/// most recent (its terminal failure may still need a retry decision).
pub(crate) fn current_execution(
    tx: &dyn ReadView,
    work_id: &WorkId,
) -> Result<Option<Execution>, StoreError> {
    // A live Execution — including an in-flight cancel stop or a legacy
    // nonterminal successor — is the Work's real current state; terminal
    // intent must never hide it (#910).
    if let Some(active) = tx.active_execution(work_id)? {
        return Ok(Some(active));
    }
    let work = tx.work(work_id)?;
    let terminal_intent = work
        .as_ref()
        .is_some_and(|work| work.terminal_intent.is_some());
    let intent_seq = work.as_ref().and_then(|work| work.terminal_intent_seq);
    let executions = tx.executions_for_work(work_id)?;
    if terminal_intent {
        // Once no Execution is active, a durable Work terminal intent keeps
        // a legacy later terminal successor from reading as the Work's
        // current outcome: the cancelled record stays authoritative.
        if let Some(cancelled) = executions
            .iter()
            .rev()
            .find(|e| e.state == ExecutionState::Cancelled)
        {
            let mut cancelled = cancelled.clone();
            // The `work_terminal` Attention boundary is the Command that
            // recorded the Work terminal intent, not a later writer-stop
            // settlement: an arm drop recorded after the operator cancel
            // but before settlement is still a fresh obligation (#910).
            if let Some(intent_seq) = intent_seq
                && let Some(outcome) = cancelled.outcome.as_mut()
            {
                outcome.recorded_seq = intent_seq;
            }
            return Ok(Some(cancelled));
        }
        // A Work cancelled after its last Execution already settled has no
        // Cancelled Execution row to point at. Project that terminal outcome
        // as cancelled anyway: the Work-level intent is the authoritative
        // current state, so it reports `Stopped` and derives no actionable
        // retry/failure Attention the cancelled Work would reject.
        if let Some(mut latest) = executions.into_iter().last() {
            // The cancellation boundary is the operator's accepted cancel
            // command's committed sequence, not the prior outcome's
            // recorded_seq: an arm drop recorded after the previous
            // `failed`/`succeeded` settle but before the operator cancel is
            // still retired as `work_terminal`, while a fresh drop after
            // the cancellation remains actionable (#910).
            let recorded_seq = intent_seq
                .or_else(|| latest.outcome.as_ref().map(|outcome| outcome.recorded_seq))
                .unwrap_or_default();
            latest.state = ExecutionState::Cancelled;
            latest.desired_action = None;
            latest.terminal_code = Some("cancelled".into());
            latest.outcome = Some(Outcome {
                state: ExecutionState::Cancelled,
                code: Some("cancelled".into()),
                detail: Some("cancelled by operator".into()),
                evidence_refs: vec![],
                recorded_seq,
            });
            return Ok(Some(latest));
        }
        return Ok(None);
    }
    Ok(executions.into_iter().last())
}

/// Attention versions the saved state derives right now, before the
/// acknowledgement filter — the only ids an `acknowledge` may name.
/// Acknowledging an id the state does not currently derive could hide a
/// condition that has not surfaced yet.
pub(crate) fn derivable_attention_ids(
    tx: &dyn ReadView,
    work_id: &WorkId,
    now_unix_seconds: i64,
) -> Result<Vec<String>, StoreError> {
    Ok(derivable_attention_entries(tx, work_id, now_unix_seconds)?
        .into_iter()
        .map(|entry| entry.view.attention_id)
        .collect())
}

/// One derivable bound Attention version plus the pre-aggregation
/// acknowledgement ids that named the same condition. The
/// `review_arm_dropped` anchor changed from `<decision.id>` to
/// `<reason>:<decision.id>`; an existing `attention_acks` row written
/// under the old anchor still retires the grouped version when it
/// covers every decision the group aggregates.
pub(crate) struct DerivedAttention {
    pub(crate) view: AttentionView,
    legacy_ack_ids: Vec<String>,
    /// Durable proof, for a bound `review_arm_dropped` group on a
    /// live/Failed Execution, that its re-arm decision is no longer
    /// owed — a newer arm for the same change, or a landed binding for
    /// a `binding_unresolvable` drop. `None` keeps the item open.
    bound_supersession: Option<AttentionSupersession>,
    /// For a bound `review_arm_dropped` group, whether every decision
    /// in the group was recorded at or before the current terminal
    /// outcome's commit. A decision recorded after a `Succeeded`/
    /// `Cancelled` transition is a fresh obligation that terminal
    /// state cannot supersede; without a recorded terminal boundary
    /// the proof fails closed (`false`).
    work_terminal_proof: bool,
}

impl DerivedAttention {
    pub(crate) fn is_acknowledged(&self, acked: &[String]) -> bool {
        acked.contains(&self.view.attention_id)
            || (!self.legacy_ack_ids.is_empty()
                && self.legacy_ack_ids.iter().all(|id| acked.contains(id)))
    }
}

/// The derivable bound versions, with their reason class — the
/// bulk-acknowledge candidate set (#806).
pub(crate) fn derivable_attention_entries(
    tx: &dyn ReadView,
    work_id: &WorkId,
    now_unix_seconds: i64,
) -> Result<Vec<DerivedAttention>, StoreError> {
    let Some(execution) = current_execution(tx, work_id)? else {
        return Ok(vec![]);
    };
    attention_views(tx, work_id, &execution, now_unix_seconds)
}

/// Dropped review arms whose recorded binding cannot anchor the
/// per-work attention derivation — the set the global scan reads.
/// "Bound" means the recorded decision can actually derive: the
/// per-work loop only runs when the Work has a current Execution, so
/// a bound Work with none is covered nowhere and the arm record must
/// surface unbound instead.
fn unbound_dropped_arms(tx: &dyn ReadView) -> Result<Vec<crate::arm::ReviewArm>, StoreError> {
    let mut out = Vec::new();
    for arm in tx.dropped_arms()? {
        let bound = match &arm.bound_work_id {
            Some(w) => tx.work(w)?.is_some() && current_execution(tx, w)?.is_some(),
            None => false,
        };
        if !bound {
            out.push(arm);
        }
    }
    Ok(out)
}

/// The AttentionView an unbound dropped arm derives — one per arm,
/// identified by the arm's own scope.
fn unbound_arm_view(arm: &crate::arm::ReviewArm) -> AttentionView {
    let closed = arm
        .closed_reason
        .clone()
        .unwrap_or_else(|| "dropped".into());
    AttentionView {
        attention_id: format!("att:arm:{}:review_arm_dropped:{}", arm.arm_id, closed),
        work_id: None,
        reason: "review_arm_dropped".into(),
        evidence: vec![format!(
            "review arm {} for {} dropped: {}",
            arm.arm_id, arm.change, closed
        )],
        investigation_threshold_seconds: None,
        next_actor: "operator".into(),
        next_action:
            "investigate the dropped review arm; re-arm manually if review is still wanted".into(),
    }
}

/// Whether an unbound dropped arm's standing Attention record is
/// superseded (#806) — the drop is permanent, so the item can only
/// retire when durable state proves the decision is no longer owed:
/// the bound subject is dead, a binding landed for a
/// `binding_unresolvable` drop, or a newer arm row re-armed the change.
/// A drop none of these cover stays open — the re-arm question is
/// still genuinely undecided.
fn unbound_arm_supersession(
    tx: &dyn ReadView,
    arm: &crate::arm::ReviewArm,
) -> Result<Option<AttentionSupersession>, StoreError> {
    // The bound subject's death: `unbound_dropped_arms` only reaches a
    // bound arm whose Work is gone or carries no current Execution —
    // the obligation died with it and no re-arm decision is owed.
    if arm.bound_work_id.is_some() {
        return Ok(Some(AttentionSupersession::SubjectTerminal));
    }
    arm_supersession_for_change(tx, arm)
}

/// Durable proof for a dropped arm that its standing Attention record is
/// superseded by the change's own later state: a newer arm row re-armed
/// the change, or a landed binding resolved a `binding_unresolvable`
/// drop. `None` means the re-arm question is still genuinely undecided.
fn arm_supersession_for_change(
    tx: &dyn ReadView,
    arm: &crate::arm::ReviewArm,
) -> Result<Option<AttentionSupersession>, StoreError> {
    // The change's review obligation was picked up again after this
    // drop — a newer non-skipped arm row proves the change re-armed, so
    // the earlier dropped arm is debris regardless of what the newer
    // arm went on to do. A skipped arm (`reviewer_axis`, missing
    // capability, covered) never dispatched a review obligation and is
    // no proof the drop's question resolved.
    let superseded = tx
        .arms_for_change(&arm.change.repository, arm.change.change_request.as_str())?
        .iter()
        .any(|a| a.recorded_seq > arm.recorded_seq && a.state != crate::arm::ArmState::Skipped);
    if superseded {
        return Ok(Some(AttentionSupersession::ArmSuperseded));
    }
    // The drop's recorded cause resolved elsewhere: a durable
    // change→Work binding exists now for a `binding_unresolvable`
    // drop. The bound Work's own lifecycle owns the surface.
    if arm.closed_reason.as_deref() == Some("binding_unresolvable")
        && tx
            .change_binding(&arm.change.repository, arm.change.change_request.as_str())?
            .is_some()
    {
        return Ok(Some(AttentionSupersession::BindingResolved));
    }
    Ok(None)
}

/// Whether a bound Work's `review_arm_dropped` group is superseded by
/// the same durable proof an unbound drop uses — a newer arm row for
/// the change, or a landed binding for a `binding_unresolvable` drop.
/// The proof must cover every recorded drop decision in the group: one
/// still-owed drop keeps the item open, and a group with no matching
/// durable arm row stays open (fail-closed).
fn bound_arm_drop_supersession(
    tx: &dyn ReadView,
    work_id: &WorkId,
    execution_id: Option<&str>,
    reason: &str,
    decisions: usize,
) -> Result<Option<AttentionSupersession>, StoreError> {
    let arms: Vec<crate::arm::ReviewArm> = tx
        .arms_for_work(work_id)?
        .into_iter()
        .filter(|arm| {
            arm.state == crate::arm::ArmState::Dropped
                && arm.closed_reason.as_deref() == Some(reason)
                && arm.bound_execution_id.as_ref().map(|e| e.0.as_str()) == execution_id
        })
        .collect();
    if arms.len() != decisions {
        return Ok(None);
    }
    let mut supersession = None;
    for arm in &arms {
        let Some(proof) = arm_supersession_for_change(tx, arm)? else {
            return Ok(None);
        };
        supersession.get_or_insert(proof);
    }
    Ok(supersession)
}

/// The ack scope the dispatch-stall Attention records under (#329):
/// like a dropped arm's own id it names the condition's owner, not a
/// Work.
const DISPATCH_STALL_SCOPE: &str = "stall:dispatch_admission";

/// How far back the stall derivation reads durable `tick_report`
/// records for the newest unscoped pass. The read seam counts only
/// unscoped reports, so interleaved scoped diagnostic passes can
/// never push the deciding report out of the window — the bound is
/// margin against malformed payloads, not reach past scoped records.
const STALL_REPORT_SCAN_BOUND: usize = 32;

/// Minimal durable tick-report shape the stall derivation reads:
/// scope, start, the stall marker, and the phase statuses — unknown
/// fields ignored, a malformed payload skipped as not-a-report rather
/// than treated as evidence either way.
#[derive(Debug, Deserialize)]
struct StallReport {
    #[serde(default)]
    scope: Option<String>,
    #[serde(default)]
    started_unix_seconds: i64,
    #[serde(default)]
    stalls: Vec<String>,
    #[serde(default)]
    phases: Vec<StallPhase>,
}

/// The one phase entry the derivation inspects: whether this pass's
/// own gate evaluated it. A `skipped` entry is always a pre-gate skip
/// (`pass_aborted`/`shutdown`) — the gate never ran, so the report's
/// `stalls` list is carried-over streak state, not a fresh
/// observation.
#[derive(Debug, Deserialize)]
struct StallPhase {
    phase: String,
    status: String,
}

/// The open dispatch-stall signal (#329): the newest unscoped tick
/// report decides — one whose `stalls` names `dispatch_admission`
/// opens the signal, a later unscoped report without the marker
/// closes it, and no report means no signal. The stalled pass's start
/// anchors the episode so a resolved-and-restalled condition resurfaces
/// under a fresh attention id instead of staying under an acknowledged
/// one.
struct DispatchStall {
    scope: WorkId,
    attention_id: String,
    started_unix_seconds: i64,
}

fn dispatch_stall(tx: &dyn ReadView) -> Result<Option<DispatchStall>, StoreError> {
    for payload in tx.recent_unscoped_events(
        "tick_report",
        Some("dispatch_admission"),
        STALL_REPORT_SCAN_BOUND,
    )? {
        let Ok(report) = serde_json::from_str::<StallReport>(&payload) else {
            continue;
        };
        if report.scope.is_some() {
            continue;
        }
        // A report whose pass never reached the phase's gate carries
        // no evidence either way — the same rule the read seam applies
        // to scoped reports and the resume scan applies to pre-gate
        // skips. Its `stalls` marker is a streak left over from an
        // earlier pass; counting it would open or re-anchor a stall
        // the pass never observed (#329 review).
        if report
            .phases
            .iter()
            .find(|p| p.phase == "dispatch_admission")
            .is_none_or(|p| p.status == "skipped")
        {
            continue;
        }
        return Ok(report
            .stalls
            .iter()
            .any(|s| s == "dispatch_admission")
            .then(|| DispatchStall {
                scope: WorkId(DISPATCH_STALL_SCOPE.into()),
                attention_id: format!(
                    "att:{DISPATCH_STALL_SCOPE}:dispatch_starved:{}",
                    report.started_unix_seconds
                ),
                started_unix_seconds: report.started_unix_seconds,
            }));
    }
    Ok(None)
}

/// The AttentionView the open dispatch-stall signal derives (#329).
fn dispatch_stall_view(stall: &DispatchStall) -> AttentionView {
    AttentionView {
        attention_id: stall.attention_id.clone(),
        work_id: None,
        reason: "dispatch_starved".into(),
        evidence: vec![format!(
            "dispatch_admission deferred by tick.deadline through its starvation \
             bound; the stalled pass began at {}",
            stall.started_unix_seconds
        )],
        investigation_threshold_seconds: None,
        next_actor: "operator".into(),
        next_action: "investigate why ready dispatch starved: inspect the stalled \
            pass's tick_report and the [maintenance] sub-budgets"
            .into(),
    }
}

/// The unbound Attention versions the global scan derives right now,
/// before the acknowledgement filter, each with the scope its ack
/// records under — the arm itself, or the stalled phase's scope.
/// These are the only ids a work-less `acknowledge` may name, the
/// same derivable-only rule the Work path applies.
pub(crate) fn derivable_unbound_attention_ids(
    tx: &dyn ReadView,
) -> Result<Vec<(WorkId, String)>, StoreError> {
    Ok(derivable_unbound_attention_views(tx)?
        .into_iter()
        .map(|(scope, view)| (scope, view.attention_id))
        .collect())
}

/// The derivable unbound versions themselves, with their reason class —
/// the bulk-acknowledge candidate set for the `att:arm:` scope (#806).
pub(crate) fn derivable_unbound_attention_views(
    tx: &dyn ReadView,
) -> Result<Vec<(WorkId, AttentionView)>, StoreError> {
    let mut out: Vec<(WorkId, AttentionView)> = unbound_dropped_arms(tx)?
        .into_iter()
        .map(|arm| (WorkId(arm.arm_id.clone()), unbound_arm_view(&arm)))
        .collect();
    if let Some(stall) = dispatch_stall(tx)? {
        let view = dispatch_stall_view(&stall);
        out.push((stall.scope, view));
    }
    Ok(out)
}

/// One derivable Attention version the current state supersedes, with
/// the scope its retirement records under: the Work for bound items,
/// the arm id for unbound `att:arm:` items.
#[derive(Debug, Clone)]
pub struct SupersededAttention {
    pub scope: WorkId,
    pub attention_id: String,
    pub superseded: AttentionSupersession,
    /// `true` for a Work-bound version, `false` for an `att:arm:`
    /// item — the scope alone cannot tell them apart.
    pub bound: bool,
}

/// Attention derived from a decidable condition: paused human judgment,
/// confirmed failure with an eligible retry, or `uncertain` unresolved
/// beyond its investigation threshold. Queue/CI waits are not Attention.
/// Open means derivable, unacknowledged, and not superseded (#806).
fn derive_attention(
    tx: &dyn ReadView,
    work_id: &WorkId,
    execution: &Execution,
    now_unix_seconds: i64,
) -> Result<Vec<AttentionView>, StoreError> {
    Ok(partition_attention(tx, work_id, execution, now_unix_seconds)?.0)
}

/// The derivable set split by lifecycle (#806): the open items the
/// actionable enumeration lists, and the superseded versions the
/// attention reconciler owes a durable retirement — acked versions are
/// excluded from the retire set since they already left the surface.
/// A decided Work — `Succeeded` completed or `Cancelled`
/// operator-stopped — owes no re-arm decision for arm drops recorded
/// at or before the terminal transition (the terminal outcome's
/// `recorded_seq` is the durable boundary), so those are
/// `work_terminal` supersessions. A fresh `review_arm_dropped`
/// decision recorded after the Work already decided is a new
/// obligation terminal state cannot erase and stays open unless the
/// change's own proof supersedes it. `review_arm_dropped` is the only
/// reason that derives under a terminal Execution at all; every other
/// reason is state-gated. A live or `Failed` Execution's bound arm
/// drop still supersedes on the change's own durable proof — a newer
/// arm re-armed the change (`arm_superseded`) or a landed binding
/// resolved a `binding_unresolvable` drop (`binding_resolved`); with
/// neither proof the retry/repair decision stays open.
fn partition_attention(
    tx: &dyn ReadView,
    work_id: &WorkId,
    execution: &Execution,
    now_unix_seconds: i64,
) -> Result<(Vec<AttentionView>, Vec<SupersededAttention>), StoreError> {
    let entries = attention_views(tx, work_id, execution, now_unix_seconds)?;
    let acked = tx.attention_acks(work_id)?;
    let work_decided = matches!(
        execution.state,
        ExecutionState::Succeeded | ExecutionState::Cancelled
    ) || tx
        .work(work_id)?
        .is_some_and(|work| work.terminal_intent.is_some());
    let mut open = Vec::new();
    let mut retired = Vec::new();
    for entry in entries {
        if entry.is_acknowledged(&acked) {
            continue;
        }
        if work_decided && entry.view.reason == "review_arm_dropped" && entry.work_terminal_proof {
            retired.push(SupersededAttention {
                scope: work_id.clone(),
                attention_id: entry.view.attention_id,
                superseded: AttentionSupersession::WorkTerminal,
                bound: true,
            });
        } else if let Some(superseded) = entry.bound_supersession {
            retired.push(SupersededAttention {
                scope: work_id.clone(),
                attention_id: entry.view.attention_id,
                superseded,
                bound: true,
            });
        } else {
            open.push(entry.view);
        }
    }
    Ok((open, retired))
}

/// The Attention versions the current Execution state derives, with no
/// acknowledgement filtering.
fn attention_views(
    tx: &dyn ReadView,
    work_id: &WorkId,
    execution: &Execution,
    now_unix_seconds: i64,
) -> Result<Vec<DerivedAttention>, StoreError> {
    let execution_evidence = tx
        .observations_for_execution(&execution.id)?
        .into_iter()
        .filter(|observation| {
            // Lifecycle evidence is diagnostic history; a snapshot write
            // never changes a decision and must not resurface Attention.
            !matches!(
                observation.fact,
                ObservationFact::InvocationLifecycle { .. }
            )
        })
        .count();
    let work_evidence = tx
        .observations_for_work(work_id)?
        .into_iter()
        .filter(|observation| {
            // Per-pass bookkeeping — evidence of the read itself, not
            // new Work evidence — must not count: its per-pass record
            // would mint a new occurrence id and resurface an
            // acknowledged Attention on every pass. A merge-detection
            // check is ordering bookkeeping minted fresh every pass; a
            // scoped capability report is stamped with its Work only to
            // bound the `capability_held` re-drive (#454), and its real
            // consequences (minted intents, stage effects) carry their
            // own evidence facts.
            observation.subject_execution_id.is_none()
                && !matches!(
                    observation.fact,
                    ObservationFact::MergeCheck { .. }
                        | ObservationFact::CapabilityReport { .. }
                        | ObservationFact::InvocationLifecycle { .. }
                )
        })
        .count();
    let occurrence = format!(
        "{}:{}:{}",
        execution.id.0,
        execution.enqueued_seq,
        execution_evidence + work_evidence
    );
    // The durable Work cancellation boundary is authoritative while a
    // cancel stop is still in flight, not only after writer-stop
    // settlement records the terminal Execution outcome (#910).
    let terminal_seq = tx
        .work(work_id)?
        .and_then(|work| work.terminal_intent_seq)
        .or_else(|| execution.outcome.as_ref().map(|o| o.recorded_seq));
    let mut out: Vec<(AttentionView, Vec<String>)> = Vec::new();
    let outcome_evidence: Vec<String> = execution
        .outcome
        .as_ref()
        .map(|o| {
            o.evidence_refs
                .iter()
                .map(|r| r.id.clone())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let mut push = |reason: &str,
                    anchor: String,
                    threshold: Option<u64>,
                    action: &str,
                    evidence: Vec<String>,
                    legacy_ack_ids: Vec<String>|
     -> String {
        let attention_id = format!("att:{}:{}:{}:{}", work_id.0, reason, anchor, occurrence);
        out.push((
            AttentionView {
                attention_id: attention_id.clone(),
                work_id: Some(work_id.clone()),
                reason: reason.to_string(),
                evidence,
                investigation_threshold_seconds: threshold,
                next_actor: "operator".into(),
                next_action: action.to_string(),
            },
            legacy_ack_ids,
        ));
        attention_id
    };
    match execution.state {
        ExecutionState::Paused => {
            let anchor = execution
                .pause_reason
                .clone()
                .unwrap_or_else(|| "paused".into());
            push(
                "paused_judgment",
                anchor,
                None,
                "submit a judgment or resume",
                outcome_evidence.clone(),
                Vec::new(),
            );
        }
        ExecutionState::Failed => {
            // A `review_discharged` settle only carries the bound
            // ship's class — the arm's obligation is already closed on
            // the sealed round and retry on the vehicle is always
            // `Ineligible` (#622). The failure that still owes a
            // decision is the producing attempt's at the end of the
            // arm-ledger bound chain — a fresh arm can bind a
            // discharged vehicle, so the chain is followed past
            // discharged hops to the first non-discharged ancestor.
            // `decide_retry` admits a retry naming that producer, so
            // when it is `failed` the derivation contract's "eligible
            // retry" holds and the confirmed_failure anchors on it —
            // the retry's target. An unresolvable or non-failed
            // producer owes no decision and mints nothing.
            if execution.terminal_code.as_deref() == Some("review_discharged") {
                if let Some(bound) = crate::arm::bound_producer_id(tx, work_id, execution)?
                    && let Some(ship) = tx.execution(&bound)?
                    && ship.state == ExecutionState::Failed
                {
                    let anchor = ship
                        .outcome
                        .as_ref()
                        .map(|o| o.recorded_seq.to_string())
                        .unwrap_or_else(|| ship.id.0.clone());
                    let evidence = ship
                        .outcome
                        .as_ref()
                        .map(|o| o.evidence_refs.iter().map(|r| r.id.clone()).collect())
                        .unwrap_or_default();
                    push(
                        "confirmed_failure",
                        anchor,
                        None,
                        &format!(
                            "decide retry or repair for the failed bound ship {}",
                            ship.id.0
                        ),
                        evidence,
                        Vec::new(),
                    );
                }
            } else {
                let anchor = execution
                    .outcome
                    .as_ref()
                    .map(|o| o.recorded_seq.to_string())
                    .unwrap_or_else(|| execution.id.0.clone());
                push(
                    "confirmed_failure",
                    anchor,
                    None,
                    "decide retry or repair for the failed Execution",
                    outcome_evidence.clone(),
                    Vec::new(),
                );
            }
        }
        ExecutionState::Uncertain => {
            let threshold = execution.budget.uncertain_threshold_seconds;
            let since = execution
                .uncertain_since_unix_seconds
                .unwrap_or(now_unix_seconds);
            if now_unix_seconds - since >= threshold as i64 {
                push(
                    "uncertain_beyond_threshold",
                    format!("{since}+{threshold}"),
                    Some(threshold),
                    "investigate the unresolved writer and reconcile process evidence",
                    outcome_evidence.clone(),
                    Vec::new(),
                );
            }
        }
        _ => {}
    }
    // A conflict escalation that could not move the Execution — a held
    // pause or a stop already in flight — is recorded on the decision
    // ledger instead of the pause reason; the ledger is the only place
    // its reason and paths live, so Attention derives from it or the
    // escalation never surfaces. The derivation only holds while the
    // Execution remains in a state the escalation could not move:
    // resume clears the hold and the recorded decision must not
    // resurface as a ghost Attention for the rest of its lifetime.
    // Every resume/requeue re-stamps `enqueued_seq`, so a decision made
    // before the current queueing belongs to an already-cleared hold —
    // only a decision recorded after it can describe the hold the
    // operator still owes. A decision whose detail is already the
    // recorded pause reason is carried by `paused_judgment` and is not
    // repeated.
    if matches!(
        execution.state,
        ExecutionState::Paused | ExecutionState::Stopping
    ) {
        for decision in tx.recovery_decisions(work_id)? {
            if decision.execution_id.as_ref() != Some(&execution.id)
                || decision.classification != "conflict_unresolvable"
                || decision.seq <= execution.enqueued_seq
                || execution.pause_reason.as_deref() == Some(decision.detail.as_str())
            {
                continue;
            }
            push(
                "conflict_unresolvable",
                decision.id.clone(),
                None,
                "decide the escalated conflict episode or dismiss it",
                vec![decision.detail.clone()],
                Vec::new(),
            );
        }
    }
    // A `requeue` recovery intent retired because the recorded head
    // moved past the pin it was minted against (#592): the intent
    // itself is tombstoned, so the decision ledger is the only record
    // that the automatic recovery was dropped — the Execution stays
    // paused on its original hold and nothing surfaces why the intent
    // is gone without this derivation. The same scoping
    // `conflict_unresolvable` uses applies: only decisions recorded
    // under the current queueing describe the hold the operator still
    // owes, and a resume re-stamps `enqueued_seq` to clear them.
    if matches!(
        execution.state,
        ExecutionState::Paused | ExecutionState::Stopping
    ) {
        for decision in tx.recovery_decisions(work_id)? {
            if decision.execution_id.as_ref() != Some(&execution.id)
                || decision.classification != "requeue_pin_moved"
                || decision.seq <= execution.enqueued_seq
            {
                continue;
            }
            push(
                "requeue_pin_moved",
                decision.id.clone(),
                None,
                "reconcile the moved recorded head, then resume or retire the Execution",
                vec![decision.detail.clone()],
                Vec::new(),
            );
        }
    }
    // A remote-executor fence (contract §14, #378) is a recorded
    // decision too — the possibly-live writer keeps the Execution in
    // `stopping`, `uncertain`, or `paused` while the fence class holds
    // the writer reservation. The named Attention carries the fence
    // class so the operator sees *which* failure family fenced it —
    // `remote_fence:<class>` is the issue's "named Attention" for
    // every reconciliation failure class. The fence detail doubles as
    // the recorded pause reason by construction, so — unlike
    // `conflict_unresolvable` — there is no `paused_judgment`
    // suppression: while `stopping`/`uncertain` nothing else names the
    // fence at all, and while `paused` the reservation a fence holds
    // is exactly what the operator is deciding.
    // The states a fence parks — plus any execution still carrying a
    // recorded desire the fence could not override: a held execution
    // never moves, but the fence decision on its ledger must surface or
    // the writer's reservation is invisible while the desire waits.
    if !execution.state.is_terminal()
        && (matches!(
            execution.state,
            ExecutionState::Paused | ExecutionState::Stopping | ExecutionState::Uncertain
        ) || execution.desired_action.is_some())
    {
        for decision in tx.recovery_decisions(work_id)? {
            if decision.execution_id.as_ref() != Some(&execution.id)
                || decision.classification != "remote_fence"
                || decision.seq <= execution.enqueued_seq
            {
                continue;
            }
            push(
                "remote_fence",
                decision.id.clone(),
                None,
                "decide the fenced remote writer: stop, rebind, or abandon it",
                vec![decision.detail.clone()],
                Vec::new(),
            );
        }
    }
    // A dropped review arm (review-arming.md D4) is recorded on the
    // bound Work's decision ledger as `review_arm_dropped:<reason>`:
    // the bound producer's liveness stayed unprovable past the revisit
    // bound, or its binding proof never landed. The drop itself is
    // permanent, so the item derives in every Execution state, but the
    // #806 lifecycle supersedes it when durable state proves the
    // re-arm decision is no longer owed — `work_terminal` for arm drops
    // recorded at or before a decided Work's terminal transition,
    // `arm_superseded` for a newer arm of the same change, or
    // `binding_resolved` for a landed binding of a
    // `binding_unresolvable` drop — or when the operator acknowledges
    // it. A fresh drop recorded after the terminal outcome is not
    // `work_terminal` and remains actionable.
    // The ledger is append-only and one settle/budget event can record
    // one decision per arm (#806): the actionable surface aggregates to
    // one item per (bound execution, drop reason), anchored on the
    // newest decision so a fresh drop re-arms the same item under a
    // new version id instead of multiplying it, and one
    // acknowledgement retires every record the group covers.
    let mut arm_drops: std::collections::BTreeMap<
        (Option<String>, String),
        Vec<crate::domain::RecoveryDecision>,
    > = std::collections::BTreeMap::new();
    for decision in tx.recovery_decisions(work_id)? {
        if let Some(reason) = decision.classification.strip_prefix("review_arm_dropped:") {
            arm_drops
                .entry((
                    decision.execution_id.as_ref().map(|e| e.0.clone()),
                    reason.to_string(),
                ))
                .or_default()
                .push(decision);
        }
    }
    let mut arm_drop_supersessions: std::collections::BTreeMap<String, AttentionSupersession> =
        std::collections::BTreeMap::new();
    let mut arm_drop_terminal_proofs: std::collections::BTreeMap<String, bool> =
        std::collections::BTreeMap::new();
    for ((execution_id, reason), decisions) in arm_drops {
        let supersession = bound_arm_drop_supersession(
            tx,
            work_id,
            execution_id.as_deref(),
            &reason,
            decisions.len(),
        )?;
        let work_terminal_proof = terminal_seq
            .is_some_and(|terminal_seq| decisions.iter().all(|d| d.seq <= terminal_seq));
        let newest = decisions
            .iter()
            .max_by_key(|d| d.seq)
            .expect("a group is never empty");
        let evidence = if decisions.len() == 1 {
            vec![newest.detail.clone()]
        } else {
            vec![
                format!(
                    "{} dropped review arm records under this cause",
                    decisions.len()
                ),
                newest.detail.clone(),
            ]
        };
        // Pre-aggregation anchors were `<decision.id>`: keep every
        // covered decision's old id as a legacy alias so an existing
        // `attention_acks` row still retires the group.
        let legacy_ack_ids = decisions
            .iter()
            .map(|decision| {
                format!(
                    "att:{}:review_arm_dropped:{}:{}",
                    work_id.0, decision.id, occurrence
                )
            })
            .collect();
        let attention_id = push(
            "review_arm_dropped",
            format!("{reason}:{}", newest.id),
            None,
            "investigate the dropped review arm; re-arm manually if review is still wanted",
            evidence,
            legacy_ack_ids,
        );
        if let Some(supersession) = supersession {
            arm_drop_supersessions.insert(attention_id.clone(), supersession);
        }
        arm_drop_terminal_proofs.insert(attention_id, work_terminal_proof);
    }
    // No-progress: durable usage says nothing material happened inside the
    // policy window. Attention only — never proof of termination. A
    // progress record that cannot be classified (no basis, or predating
    // first dispatch) surfaces as `progress_unknown` — never counted as
    // progress, never as death.
    if matches!(
        execution.state,
        ExecutionState::Ready | ExecutionState::Running | ExecutionState::Waiting
    ) && let (Some(work), Some(usage)) = (tx.work(work_id)?, tx.work_usage(work_id)?)
    {
        match crate::work::material_progress(tx, work_id)? {
            MaterialProgressSignal::Reading(progress) => {
                if now_unix_seconds - progress.last_progress_at
                    >= work.policy.no_progress_seconds as i64
                {
                    push(
                        "no_progress",
                        format!(
                            "{}+{}",
                            progress.last_progress_at, work.policy.no_progress_seconds
                        ),
                        Some(work.policy.no_progress_seconds),
                        "investigate progress; the Work has produced no material evidence",
                        outcome_evidence.clone(),
                        Vec::new(),
                    );
                }
            }
            MaterialProgressSignal::NotStarted => {}
            MaterialProgressSignal::Unknown => {
                push(
                    "progress_unknown",
                    format!("{}", usage.last_progress_unix_seconds.unwrap_or(0)),
                    None,
                    "inspect the progress evidence; it cannot be classified and proves neither progress nor termination",
                    outcome_evidence.clone(),
                    Vec::new(),
                );
            }
        }
    }
    let work_cancelled = tx
        .work(work_id)?
        .is_some_and(|work| work.terminal_intent.is_some());
    Ok(out
        .into_iter()
        // A durably cancelled Work derives no actionable operator
        // Attention off a legacy nonterminal Execution left under it
        // (paused judgment, conflict escalation, remote fence,
        // no-progress, ...); only the #910 fresh arm-drop obligation
        // keeps its own derivation. A terminal-analysis snapshot is
        // unaffected because it carries no nonterminal legacy row.
        .filter(|(view, _)| !work_cancelled || view.reason == "review_arm_dropped")
        .map(|(view, legacy_ack_ids)| {
            let bound_supersession = arm_drop_supersessions.remove(&view.attention_id);
            let work_terminal_proof = arm_drop_terminal_proofs
                .remove(&view.attention_id)
                .unwrap_or(false);
            DerivedAttention {
                view,
                legacy_ack_ids,
                bound_supersession,
                work_terminal_proof,
            }
        })
        .collect())
}

pub fn work_list(
    tx: &dyn ReadView,
    now_unix_seconds: i64,
) -> Result<QueryResult<WorkListView>, StoreError> {
    let mut items = Vec::new();
    for work in tx.works()? {
        let current = current_execution(tx, &work.id)?;
        let (phase, exec_id, outcome, attention_count) = match &current {
            Some(e) => {
                let invs = tx.invocations_for_execution(&e.id)?;
                let att = derive_attention(tx, &work.id, e, now_unix_seconds)?.len();
                (
                    phase_of(e, &invs),
                    Some(e.id.clone()),
                    e.outcome.clone(),
                    att,
                )
            }
            None => (WorkPhase::Unknown, None, None, 0),
        };
        items.push(WorkSummary {
            work_id: work.id.clone(),
            version: work.version,
            phase,
            current_execution_id: exec_id,
            attention_count,
            outcome,
            evidence: vec![],
        });
    }
    Ok(QueryResult::Found {
        value: WorkListView {
            items,
            next_cursor: None,
        },
        as_of: tx.last_seq()?,
        sources: vec![store_source()],
    })
}

/// Shape one durable request row for inspection. `liveness` is the
/// caller-classified state (`pending`/`launched`/`refused`); the
/// recorded binding supplies the executor identity and audit anchor.
/// Credential references are deliberately not carried — the endpoint
/// view is the public descriptor only.
fn request_view(
    request: &InvocationRequest,
    liveness: &str,
    invocation: Option<&Invocation>,
    refusal: Option<String>,
) -> RequestView {
    let (executor, endpoint, schema_version, digest) = match &request.placement {
        Some(binding) => (
            binding.executor.clone(),
            binding.endpoint.as_ref().map(|ep| RequestEndpointView {
                endpoint_id: ep.endpoint_id.clone(),
                kind: ep.kind.clone(),
                host: ep.host.clone(),
                port: ep.port,
                expected_identity_digest: ep.expected_identity_digest.clone(),
            }),
            Some(binding.schema_version),
            Some(binding.config_digest.clone()),
        ),
        None => ("local".into(), None, None, None),
    };
    RequestView {
        request_id: request.request_id.clone(),
        role: request.role.clone(),
        executor,
        endpoint,
        placement_schema_version: schema_version,
        placement_config_digest: digest,
        liveness: liveness.into(),
        refusal,
        invocation_id: invocation.map(|i| i.id.clone()),
        invocation_state: invocation.map(|i| i.state.clone()),
    }
}

pub fn work_detail(
    tx: &dyn ReadView,
    work_id: &WorkId,
    now_unix_seconds: i64,
) -> Result<QueryResult<WorkDetailView>, StoreError> {
    let Some(work) = tx.work(work_id)? else {
        return Ok(QueryResult::NotFound);
    };
    let pending = tx.pending_requests()?;
    let executions = tx
        .executions_for_work(work_id)?
        .into_iter()
        .map(|e| {
            let invs = tx.invocations_for_execution(&e.id).unwrap_or_default();
            let ids = invs.iter().map(|i| i.id.clone()).collect();
            // Every durable request row for the execution, classified
            // once: still-pending rows come from the pending set,
            // launched rows behind each Invocation, refused rows behind
            // the dispatch-refusal facts, and a consumed row with
            // neither is the gate-consumed case (`mark_consumed` without
            // a launch). Reading the request log once — never unioning
            // the three views — keeps one row from rendering twice for
            // one `request_id`, and the explicit consumed class keeps a
            // gate-consumed request visible.
            let pending_ids: std::collections::HashSet<&str> = pending
                .iter()
                .filter(|r| r.execution_id == e.id)
                .map(|r| r.request_id.as_str())
                .collect();
            let inv_by_request: std::collections::HashMap<&str, &Invocation> =
                invs.iter().map(|i| (i.request_id.as_str(), i)).collect();
            let mut refusals: std::collections::HashMap<String, String> =
                std::collections::HashMap::new();
            if let Ok(obs) = tx.observations_for_execution(&e.id) {
                for fact in obs.iter().filter_map(|o| match &o.fact {
                    ObservationFact::DispatchRefused {
                        request_id, code, ..
                    } => Some((request_id.clone(), code.clone())),
                    _ => None,
                }) {
                    refusals.insert(fact.0, fact.1);
                }
            }
            let mut requests: Vec<RequestView> = tx
                .requests_for_execution(&e.id)
                .unwrap_or_default()
                .iter()
                .map(|r| {
                    if let Some(inv) = inv_by_request.get(r.request_id.as_str()).copied() {
                        request_view(r, "launched", Some(inv), None)
                    } else if let Some(code) = refusals.get(r.request_id.as_str()) {
                        request_view(r, "refused", None, Some(code.clone()))
                    } else if pending_ids.contains(r.request_id.as_str()) {
                        request_view(r, "pending", None, None)
                    } else {
                        request_view(r, "consumed", None, None)
                    }
                })
                .collect();
            requests.sort_by(|a, b| a.request_id.cmp(&b.request_id));
            ExecutionView {
                ownership: if e.state == ExecutionState::Uncertain {
                    "uncertain".into()
                } else {
                    "confirmed".into()
                },
                execution_id: e.id,
                state: e.state,
                invocation_ids: ids,
                requests,
                outcome: e.outcome,
            }
        })
        .collect::<Vec<_>>();
    let current = current_execution(tx, work_id)?;
    let mut attention = Vec::new();
    if let Some(e) = &current {
        attention = derive_attention(tx, work_id, e, now_unix_seconds)?;
    }
    let outcome = current.as_ref().and_then(|e| e.outcome.clone());

    let observations = tx.observations_for_work(work_id)?;
    // The opened change request (verified receipts only — the same gate
    // `current_target` applies) and its latest observed head.
    let change: Option<ChangeRequestRef> =
        crate::work::applied_opened_change(tx, work_id)?.map(|(c, _)| c);
    let current_change = change.map(|c| {
        let head = observations
            .iter()
            .enumerate()
            .filter_map(|(index, obs)| match &obs.fact {
                ObservationFact::ChangeHead { change: hc, head } if hc == &c => {
                    Some((obs.observed_unix_seconds, index, head.clone()))
                }
                _ => None,
            })
            .max_by_key(|(t, i, _)| (*t, *i))
            .map(|(_, _, h)| h);
        (c, head)
    });
    // Findings on the latest sealed round for the CURRENT diff target.
    // Rounds sealed for superseded targets are recorded evidence but
    // never mask or substitute the current surface — and a round that
    // does not bind the current target cannot be judged anyway
    // (`current_round_for` rejects it).
    let target = crate::work::current_target(tx, work_id)?;
    let mut findings = Vec::new();
    let mut judged = Vec::new();
    let mut current_round_id = None;
    let mut review_convergence = None;
    let mut sources = vec![store_source()];
    let current_round = match &target {
        Some(t) => crate::work::latest_round_for_target(tx, work_id, t)?,
        None => None,
    };
    if let Some(round) = current_round {
        current_round_id = Some(round.id.clone());
        review_convergence = Some(crate::work::review_convergence(tx, &work, &round)?);
        for o in tx.occurrences(&round.id)? {
            findings.push(FindingView {
                occurrence_id: o.id,
                source_key: o.source_key,
                summary: o.summary,
            });
        }
        if let Some(j) = tx.judgment_for_round(&round.id)? {
            // #787: the append-only decision log names who recorded each
            // occurrence's effective decision — the machine actor for an
            // auto-disposition, the submitting operator otherwise. A
            // judgment predating the log attributes to its own actor.
            let recorded = tx.finding_decisions(&round.id)?;
            let mut decider: std::collections::BTreeMap<&str, &str> =
                std::collections::BTreeMap::new();
            for d in &recorded {
                decider.insert(d.occurrence_id.as_str(), d.actor_id.as_str());
            }
            for d in &j.decisions {
                let actor = decider
                    .get(d.occurrence_id.as_str())
                    .copied()
                    .unwrap_or(j.actor_id.as_str());
                judged.push(format!("{}:{:?}@{}", d.occurrence_id, d.choice, actor));
            }
        }
        sources.push(SourceStatus {
            source: format!("review:{}", round.source),
            availability: if round.completeness == "complete" {
                Availability::Known
            } else {
                Availability::Unavailable
            },
            observed_unix_seconds: None,
        });
    } else if current_change.is_some() {
        // A published change with no sealed round: the review evidence
        // has not been read — an empty finding list proves nothing.
        sources.push(SourceStatus {
            source: "review".into(),
            availability: Availability::Unavailable,
            observed_unix_seconds: None,
        });
    }

    let mut evidence: Vec<String> = Vec::new();
    for obs in &observations {
        match &obs.fact {
            ObservationFact::ProcessState { state, .. } => {
                evidence.push(format!("process:{state:?}"))
            }
            ObservationFact::Artifact {
                required_artifact,
                state,
                ..
            } => evidence.push(format!("artifact:{required_artifact}:{state:?}")),
            ObservationFact::HostActionResult {
                action_id, status, ..
            } => evidence.push(format!("host_action:{action_id}:{status:?}")),
            ObservationFact::Issue { issue, state, .. } => {
                evidence.push(format!("issue:{issue}:{state:?}"))
            }
            ObservationFact::InvocationLifecycle {
                evidence: lifecycle,
            } => evidence.push(format!(
                "invocation_lifecycle:{}:{:?}:{:?}",
                lifecycle.invocation_id, lifecycle.phase, lifecycle.last_progress.kind
            )),
            _ => {}
        }
    }

    let publications = tx
        .publications_for_work(&work.id)?
        .into_iter()
        .map(|p| PublicationView {
            publication_id: p.publication_id,
            change_request: p.change_request,
            head: p.head,
            verdict: p.verdict,
            findings_count: p.findings_count,
            run_id: p.run_id,
            state: p.state,
            attempts: p.attempts,
            last_failure: p.last_failure,
            action_id: p.action_id,
            marker: p.marker,
        })
        .collect();

    let signals = tx
        .signals_for_work(&work.id)?
        .into_iter()
        .map(|s| SignalView {
            signal_id: s.signal_id,
            change_request: s.change_request,
            head: s.head,
            artifact: s.artifact,
            run_id: s.run_id,
            state: s.state,
            attempts: s.attempts,
            last_failure: s.last_failure,
            action_id: s.action_id,
            marker: s.marker,
        })
        .collect();

    Ok(QueryResult::Found {
        value: WorkDetailView {
            work_id: work.id.clone(),
            version: work.version,
            current_execution_id: current.map(|e| e.id),
            executions,
            current_change,
            findings,
            current_round_id,
            review_convergence,
            judged,
            outcome,
            attention,
            evidence,
            publications,
            signals,
        },
        as_of: tx.last_seq()?,
        sources,
    })
}

pub fn attention(
    tx: &dyn ReadView,
    work_id: Option<&WorkId>,
    now_unix_seconds: i64,
) -> Result<QueryResult<Vec<AttentionView>>, StoreError> {
    match attention_bounded(
        tx,
        work_id,
        now_unix_seconds,
        usize::MAX,
        0,
        &mut || now_unix_seconds,
        None,
    )? {
        QueryResult::Found {
            value,
            as_of,
            sources,
        } => Ok(QueryResult::Found {
            value: value.views,
            as_of,
            sources,
        }),
        QueryResult::NotFound => Ok(QueryResult::NotFound),
        QueryResult::Forbidden => Ok(QueryResult::Forbidden),
        QueryResult::StoreUnavailable => Ok(QueryResult::StoreUnavailable),
    }
}

/// What one bounded Attention pass derived (#721): the Attention
/// versions plus the scan's coverage record — how many Works were
/// serviced this pass and which ones the per-pass bound left for
/// later passes.
#[derive(Debug, Clone)]
pub struct AttentionScan {
    pub views: Vec<AttentionView>,
    /// Derivable versions the current state supersedes (#806) and has
    /// not yet durably retired — the attention reconciler's work list.
    /// An already-acked version never appears here.
    pub superseded: Vec<SupersededAttention>,
    /// Works the rotation window serviced / Works in the store —
    /// equal unless the bound cut the window. Carried retirement
    /// rescans in the driver are outside the rotation window and not
    /// counted here.
    pub works_scanned: usize,
    pub works_total: usize,
    /// Works the per-pass bound or the caller's maintenance window
    /// left unvisited, in service order — the first entry is the Work
    /// the next window starts at, so a caller persisting a bounded
    /// prefix keeps the resume anchor.
    pub deferred: Vec<WorkId>,
    /// Where the next unscoped window starts — the caller owns
    /// committing it, so a scan whose reads fail never consumes a
    /// rotation window: the caller leaves its cursor where it was.
    pub next_cursor: usize,
    /// The caller's deadline cut the window short between works —
    /// distinct from a per-pass bound that filled the whole window.
    pub window_cut: bool,
}

/// The bounded Attention derivation the run loop's pass uses (#721):
/// an unscoped scan services at most `max_works` Works per pass,
/// rotating least-recently-serviced — `cursor` is the caller-carried
/// index into the `works()` ordering at which the next window starts,
/// so the same leading set cannot consume the bound on every pass and
/// every Work is reached within `ceil(total / max_works)` passes. The
/// rotation reads `works()`'s `created_seq` order as append-only — a
/// future Work-deletion path would shift indices under a held cursor.
/// The cursor is an input only: the position after this window comes
/// back as `AttentionScan::next_cursor`, which the caller commits
/// only once the scan's reads — and the transaction they run in —
/// have succeeded. A scoped scan — and a store that fits the bound —
/// is unaffected; the unbound dropped-arm scan is global bookkeeping
/// and still runs on every call.
pub fn attention_bounded(
    tx: &dyn ReadView,
    work_id: Option<&WorkId>,
    now_unix_seconds: i64,
    max_works: usize,
    cursor: usize,
    clock: &mut dyn FnMut() -> i64,
    deadline: Option<i64>,
) -> Result<QueryResult<AttentionScan>, StoreError> {
    let mut out = Vec::new();
    let works: Vec<WorkId> = match work_id {
        Some(w) => vec![w.clone()],
        None => tx.works()?.into_iter().map(|w| w.id).collect(),
    };
    let works_total = works.len();
    // The bounded window: a scoped scan services only the named Work;
    // an unscoped scan takes `max_works` starting at the rotation
    // cursor (`start` is the service-order position the window opens
    // at — 0 only when the scan is scoped or the ledger is empty).
    let (scanned, start) = if work_id.is_some() || works_total == 0 {
        (works.clone(), 0usize)
    } else {
        // The cursor is the resume anchor even when the whole set fits
        // the window: a mid-scan deadline cut commits `next_cursor`,
        // and the next pass must open at it rather than re-deriving
        // the leading Works while the deferred tail waits (#329
        // review). Taking `min(max_works, works_total)` makes the
        // fits case a full rotation in cursor order.
        let start = cursor % works_total;
        (
            works
                .iter()
                .cycle()
                .skip(start)
                .take(max_works.min(works_total))
                .cloned()
                .collect::<Vec<WorkId>>(),
            start,
        )
    };
    let mut window_cut = false;
    let mut derived = 0usize;
    let mut superseded = Vec::new();
    for w in &scanned {
        // The caller's window is re-read per item, like every other
        // pass item loop (#329): a scan that started inside budget
        // can still cross it mid-derivation, and the unvisited tail
        // defers to the next window — durable by cursor, never
        // dropped.
        if deadline.is_some_and(|d| clock() >= d) {
            window_cut = true;
            break;
        }
        if let Some(e) = current_execution(tx, w)? {
            let (open, retired) = partition_attention(tx, w, &e, now_unix_seconds)?;
            out.extend(open);
            superseded.extend(retired);
        }
        derived += 1;
    }
    let works_scanned = derived;
    let (deferred, next_cursor) = if work_id.is_some() {
        // A scoped scan is a diagnostic detour: the rotation cursor
        // tracks unscoped windows only, so it is left untouched.
        (Vec::new(), cursor)
    } else if works_total == 0 {
        (Vec::new(), 0)
    } else {
        // The remainder in service order — wrapping from the window
        // the next pass opens at — so the first entry is itself the
        // resume anchor a restarted run re-reads from the report.
        let next_cursor = (start + derived) % works_total;
        let deferred = works
            .iter()
            .cycle()
            .skip(next_cursor)
            .take(works_total - derived)
            .cloned()
            .collect();
        (deferred, next_cursor)
    };

    // D4's unbound half: a dropped review arm with no live bound Work
    // cannot ride a Work's recovery ledger — the global scan surfaces
    // the standing arm record directly. A bound drop is already
    // derived from that Work's `review_arm_dropped` recovery decision.
    if work_id.is_none() {
        for arm in unbound_dropped_arms(tx)? {
            // The ack scope for an unbound item is the arm itself:
            // `acknowledge` (without a Work) writes the same
            // `attention_acks` row under it, and the same
            // acknowledgement filter the per-work derivation applies
            // retires the item here.
            let view = unbound_arm_view(&arm);
            let attention_id = view.attention_id.clone();
            if tx
                .attention_acks(&WorkId(arm.arm_id.clone()))?
                .contains(&attention_id)
            {
                continue;
            }
            match unbound_arm_supersession(tx, &arm)? {
                Some(supersession) => superseded.push(SupersededAttention {
                    scope: WorkId(arm.arm_id.clone()),
                    attention_id,
                    superseded: supersession,
                    bound: false,
                }),
                None => out.push(view),
            }
        }
        // The dispatch stall signal (#329): consecutive full-skip
        // passes of the selection phase are a first-class stall, read
        // from the durable tick reports — an unbound item like the
        // dropped-arm one above, actionable and ackable under its own
        // scope. A lone deferral is informational only: the signal
        // opens at the starvation bound and closes the moment a
        // later unscoped report shows dispatch ran.
        if let Some(stall) = dispatch_stall(tx)?
            && !tx
                .attention_acks(&stall.scope)?
                .contains(&stall.attention_id)
        {
            out.push(dispatch_stall_view(&stall));
        }
    }
    Ok(QueryResult::Found {
        value: AttentionScan {
            views: out,
            superseded,
            works_scanned,
            works_total,
            deferred,
            next_cursor,
            window_cut,
        },
        as_of: tx.last_seq()?,
        sources: vec![store_source()],
    })
}

/// Every slot holder, held reservation (with external-claim expiry), and
/// deferred Execution with its diagnostic — the stall explanation surface.
/// Each hold is classified under the accounting rule (#324): `leaks`
/// reports held slots with no live holder, and a terminal-blocked hold
/// names the writer proof that would release it. `unbacked` reports the
/// mirror image — a holding-state Execution with no slot row.
pub fn capacity(tx: &dyn ReadView) -> Result<QueryResult<CapacityView>, StoreError> {
    let pending = tx.pending_requests()?;
    let mut holders = Vec::new();
    let mut leaks = Vec::new();
    let mut holder_ids = std::collections::HashSet::new();
    for (execution_id, since) in tx.slot_holders()? {
        holder_ids.insert(execution_id.clone());
        let execution = tx.execution(&execution_id)?;
        let hold = match &execution {
            None => SlotHold::Leak {
                detail: "the slot holder names no execution record".into(),
            },
            Some(e) => match &e.state {
                state if !state.holds_capacity() => SlotHold::Leak {
                    detail: format!(
                        "execution in {state:?} provably holds no slot — the \
                         row the transition into it should have freed is still held"
                    ),
                },
                ExecutionState::Stopping | ExecutionState::Uncertain => {
                    SlotHold::RetainedPendingProof {
                        missing_proof: "writer stop or fencing proof: a process-exit receipt, an \
                             invalidated fencing token, or verified absence of the \
                             recorded writer or effect owner"
                            .into(),
                    }
                }
                ExecutionState::Ready => {
                    if pending.iter().any(|r| r.execution_id == execution_id) {
                        SlotHold::Occupied
                    } else {
                        SlotHold::RetainedPendingProof {
                            missing_proof:
                                "the recorded request's start or never-started verdict — \
                                 the request was consumed and no live-writer proof \
                                 exists for it"
                                    .into(),
                        }
                    }
                }
                _ => SlotHold::Occupied,
            },
        };
        if matches!(hold, SlotHold::Leak { .. }) {
            leaks.push(execution_id.clone());
        }
        holders.push(SlotHolder {
            execution_id,
            state: execution
                .map(|e| e.state)
                .unwrap_or(ExecutionState::Uncertain),
            since,
            hold,
        });
    }
    let limit = tx.slot_limit()?;
    let reservations = tx.reservations()?;
    let deferred = tx.deferrals()?;
    let unbacked: Vec<ExecutionId> = tx
        .nonterminal_executions()?
        .into_iter()
        .filter(|e| e.state.holds_capacity() && !holder_ids.contains(&e.id))
        .map(|e| e.id)
        .collect();
    let as_of = tx.last_seq()?;
    let (verification_queue, verification_metrics) = verification_queue_view(tx, as_of)?;
    Ok(QueryResult::Found {
        value: CapacityView {
            used: holders.len(),
            limit,
            holders,
            reservations,
            deferred,
            leaks,
            unbacked,
            verification_queue,
            verification_metrics,
        },
        as_of,
        sources: vec![store_source()],
    })
}

/// Derive the live verification queue entries and durable aggregate
/// metrics from the recorded run rows (#891). Wait positions are the
/// FIFO order among same-endpoint prepared waiters; `wait_class`
/// distinguishes an ordinary single-slot wait from an orphaned wedge.
fn verification_queue_view(
    tx: &dyn ReadView,
    as_of: i64,
) -> Result<(Vec<VerificationQueueEntry>, VerificationMetrics), StoreError> {
    use crate::capacity::{
        remote_slot_busy, run_holds_execution_slot, run_max_concurrent_invocations,
        verification_run_metrics, verification_subject_orphan_reason,
    };
    type QueueKey = (i64, String);
    type EndpointWaiters = std::collections::BTreeMap<String, Vec<(String, QueueKey)>>;
    let live = tx.live_verification_runs()?;
    let mut orphan_reasons: std::collections::HashMap<String, Option<&'static str>> =
        std::collections::HashMap::new();
    for run in &live {
        orphan_reasons.insert(
            run.verification_id.clone(),
            verification_subject_orphan_reason(tx, &run.artifact_id)?,
        );
    }
    // FIFO queue positions among same-endpoint prepared first-start
    // waiters, ordered by the durable queue sequence.
    let waiters: Vec<(String, QueueKey)> = live
        .iter()
        .filter(|run| run.phase == "prepared")
        .filter(|run| !run_holds_execution_slot(run))
        .filter(|run| {
            orphan_reasons
                .get(&run.verification_id)
                .is_some_and(|reason| reason.is_none())
        })
        .map(|run| {
            let metrics = verification_run_metrics(run);
            (
                run.verification_id.clone(),
                (
                    metrics.queue_seq.unwrap_or(run.updated_seq),
                    run.verification_id.clone(),
                ),
            )
        })
        .collect();
    // Position is per endpoint: the slot is endpoint-scoped.
    let mut positions: std::collections::HashMap<String, u64> = std::collections::HashMap::new();
    let mut waiters_by_endpoint: EndpointWaiters = std::collections::BTreeMap::new();
    for (id, key) in waiters {
        let endpoint = live
            .iter()
            .find(|run| run.verification_id == id)
            .map(|run| run.endpoint_id.clone())
            .unwrap_or_default();
        waiters_by_endpoint
            .entry(endpoint)
            .or_default()
            .push((id, key));
    }
    for (_endpoint, mut list) in waiters_by_endpoint {
        list.sort_by(|a, b| a.1.cmp(&b.1));
        for (index, (id, _)) in list.into_iter().enumerate() {
            positions.insert(id, index as u64 + 1);
        }
    }
    let mut queue = Vec::new();
    for run in &live {
        let metrics = verification_run_metrics(run);
        let slot_holder = run_holds_execution_slot(run);
        // A live run without a driveable handoff/adopted subject (or
        // whose subject's invocation/Work is gone) can never be driven
        // — the endpoint slot it may hold is a wedge, not a wait.
        // Mirror the supervisor's driveability gates: the handoff
        // loop needs the handoff row plus invocation, execution, Work,
        // request and the request's bound spec; the adopted path needs
        // an adopted provenance row under an adopted/change-bound Work
        // with its approved spec and a matching artifact prefix.
        let orphan_reason = orphan_reasons.get(&run.verification_id).copied().flatten();
        let wait_class = if orphan_reason.is_some() {
            "wedge_orphaned_subject"
        } else if metrics.stop_fenced {
            "fenced_stop_unproven"
        } else if run.phase == "bound" {
            "staging"
        } else if run.phase == "prepared"
            && metrics.start_ops > 0
            && !metrics.start_admission_refused
        {
            if metrics.start_outcome_unproven {
                "recovering_unproven_start"
            } else {
                "recovering_start"
            }
        } else if run.phase == "prepared" && !slot_holder {
            // A prepared waiter behind any live endpoint holder —
            // either another slot-holding verification run or a
            // healthy Invocation binding whose start/observe record
            // still admits a writer — is an ordinary single-slot
            // wait. Use the same fail-closed admission probe the
            // drive runs so the reported wait class cannot disagree
            // with the slot it waits on (#891). A prepared run the
            // fail-closed predicate itself holds as possibly live
            // (corrupt/absent detail) is a slot holder, not a waiter.
            if remote_slot_busy(
                tx,
                &run.endpoint_id,
                &run.verification_id,
                run_max_concurrent_invocations(run),
            ) {
                "normal_slot_wait"
            } else {
                "queued"
            }
        } else if slot_holder {
            "in_service"
        } else if matches!(run.phase.as_str(), "collected" | "stopping") {
            "collecting"
        } else {
            "live"
        };
        let failure_reason = metrics
            .failure_reason
            .clone()
            .or_else(|| orphan_reason.map(str::to_string));
        queue.push(VerificationQueueEntry {
            verification_id: run.verification_id.clone(),
            artifact_id: run.artifact_id.clone(),
            endpoint_id: run.endpoint_id.clone(),
            phase: run.phase.clone(),
            slot_holder,
            queue_seq: metrics.queue_seq,
            queue_position: positions.get(&run.verification_id).copied(),
            queue_age_events: metrics.queue_seq.map(|seq| (as_of - seq).max(0)),
            queued_unix_seconds: metrics.queued_unix_seconds,
            ready_unix_seconds: metrics.ready_unix_seconds,
            slot_acquired_unix_seconds: metrics.slot_acquired_unix_seconds,
            slot_released_unix_seconds: metrics.slot_released_unix_seconds,
            queue_wait_unix_seconds: metrics.queue_wait_unix_seconds,
            service_unix_seconds: metrics.service_unix_seconds,
            wait_reason: metrics.wait_reason,
            failure_reason,
            start_ops: metrics.start_ops,
            start_outcome_unproven: metrics.start_outcome_unproven,
            wait_class: wait_class.into(),
        });
    }
    let mut metrics = VerificationMetrics::default();
    // Per-endpoint timestamp span: queue position and slot ownership are
    // endpoint-scoped, so the numerator and denominator of
    // slot_utilization must share that scope. A global min/max span lets
    // retained overlapping runs from two endpoints count two slots in
    // the numerator against one timeline in the denominator (#891).
    let mut windows: std::collections::BTreeMap<String, (Option<i64>, Option<i64>)> =
        std::collections::BTreeMap::new();
    for run in tx.verification_runs()? {
        metrics.total_runs += 1;
        match run.phase.as_str() {
            "acknowledged" => metrics.acknowledged_runs += 1,
            "refused" => metrics.refused_runs += 1,
            "lost" => metrics.lost_runs += 1,
            _ => metrics.live_runs += 1,
        }
        let m = verification_run_metrics(&run);
        // Each endpoint's observation window spans every recorded
        // queue/slot timestamp — including a resumed legacy run whose
        // queued timestamp is absent but whose acquired/released service
        // interval contributes to `service_seconds_total`. Using only
        // `queued_unix_seconds` for the start let the denominator omit
        // legacy service intervals that the numerator included (#891).
        let window = windows
            .entry(run.endpoint_id.clone())
            .or_insert((None, None));
        for timestamp in [
            m.queued_unix_seconds,
            m.ready_unix_seconds,
            m.slot_acquired_unix_seconds,
            m.slot_released_unix_seconds,
        ]
        .into_iter()
        .flatten()
        {
            window.0 = Some(window.0.map_or(timestamp, |s| s.min(timestamp)));
            window.1 = Some(window.1.map_or(timestamp, |e| e.max(timestamp)));
        }
        if let Some(w) = m.queue_wait_unix_seconds {
            metrics.queue_wait_runs += 1;
            metrics.queue_wait_seconds_total += w;
            metrics.queue_wait_seconds_max = metrics.queue_wait_seconds_max.max(w);
        }
        if let Some(s) = m.service_unix_seconds {
            metrics.service_runs += 1;
            metrics.service_seconds_total += s;
            metrics.service_seconds_max = metrics.service_seconds_max.max(s);
        }
        if let Some(reason) = m.failure_reason.or(m.wait_reason)
            && matches!(run.phase.as_str(), "refused" | "lost" | "prepared")
        {
            *metrics.failure_reasons.entry(reason).or_insert(0) += 1;
        }
    }
    for (start, end) in windows.values().copied() {
        if let (Some(start), Some(end)) = (start, end) {
            metrics.observation_window_seconds = metrics
                .observation_window_seconds
                .saturating_add(end.saturating_sub(start).max(0));
        }
    }
    if metrics.observation_window_seconds > 0 {
        metrics.slot_utilization =
            Some(metrics.service_seconds_total as f64 / metrics.observation_window_seconds as f64);
    }
    Ok((queue, metrics))
}

/// The selector protocol's exclusion bound: a request's scoped issue
/// set is at most this many issues (`docs/selector-protocol.md` bounds
/// table). The preflight reports an over-bound scope as an explicit
/// failure — never a truncated owner set that would let the adapter
/// re-select owned work.
pub const MAX_PREFLIGHT_SCOPE_ISSUES: usize = 4096;

/// Why an intake preflight was refused before the store was read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IntakePreflightError {
    /// The scoped set exceeds [`MAX_PREFLIGHT_SCOPE_ISSUES`].
    ScopeTooLarge {
        issues: usize,
        limit: usize,
    },
    Store(StoreError),
}

impl std::fmt::Display for IntakePreflightError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ScopeTooLarge { issues, limit } => write!(
                f,
                "intake preflight scope of {issues} issues exceeds the \
                 protocol bound of {limit}"
            ),
            Self::Store(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for IntakePreflightError {}

impl From<StoreError> for IntakePreflightError {
    fn from(e: StoreError) -> Self {
        Self::Store(e)
    }
}

/// The advisory preflight view for one bounded selector request
/// (#213): free pending positions under the active settings revision
/// plus the scoped source owners, all from one consistent snapshot.
/// Read-only — it reserves nothing, and a later authoritative submit is
/// still decided inside its own transaction, so capacity lost after
/// preflight yields the ordinary capacity rejection.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IntakePreflight {
    /// The active record's content revision; `None` when no settings
    /// record exists — the effective limit is then the documented
    /// default shared with the profile loader.
    pub settings_revision: Option<String>,
    /// The pending-queue limit new submits are decided against.
    pub pending_queue_limit: u32,
    /// Works whose active Execution is `queued` in this snapshot.
    pub pending_count: u64,
    /// `pending_queue_limit - pending_count`, floored at zero.
    pub free_positions: u64,
    /// Scoped issues already owned by live Work (`queued`, `running`,
    /// or `paused` active Execution), one row per `(issue, Work)`.
    /// Distinct from `free_positions`: source claims and queue
    /// positions are separate facts and never conflated.
    pub source_owners: Vec<IntakeSourceOwner>,
}

/// Read-only intake preflight (#213). Runs inside the caller's
/// transaction — `transact_deferred` for the advisory path — so every
/// field comes from one consistent snapshot. The scope is the
/// selector's exclusion candidate set: scoped issue identities the
/// adapter must not re-select. An over-bound scope fails explicitly;
/// the owner set is never silently truncated.
pub fn intake_preflight(
    tx: &dyn ReadView,
    scope: &[IssueRef],
) -> Result<IntakePreflight, IntakePreflightError> {
    if scope.len() > MAX_PREFLIGHT_SCOPE_ISSUES {
        return Err(IntakePreflightError::ScopeTooLarge {
            issues: scope.len(),
            limit: MAX_PREFLIGHT_SCOPE_ISSUES,
        });
    }
    let settings = tx.intake_settings()?;
    let pending_queue_limit = settings
        .as_ref()
        .map(|s| s.pending_queue_limit)
        .unwrap_or(DEFAULT_PENDING_QUEUE_LIMIT);
    let pending_count = tx.pending_queue_count()?;
    let source_owners = tx.intake_source_owners(scope)?;
    Ok(IntakePreflight {
        settings_revision: settings.map(|s| s.settings_revision),
        pending_queue_limit,
        pending_count,
        free_positions: u64::from(pending_queue_limit).saturating_sub(pending_count),
        source_owners,
    })
}

/// Per-status candidate counts for one run — every status is counted
/// separately so a partial batch can never read as wholly accepted.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntakeCandidateCounts {
    pub pending: usize,
    pub accepted: usize,
    pub replayed: usize,
    pub rejected: usize,
    pub capacity_deferred: usize,
    pub unknown: usize,
    pub interrupted: usize,
    pub total: usize,
}

/// One intake run as the run-list query reports it: identity and
/// provenance fields plus candidate outcome counts. Read-only — the
/// query changes no run state and holds no schedule.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IntakeRunView {
    pub run_id: String,
    pub trigger: IntakeTrigger,
    pub selector_id: String,
    pub selector_version: u32,
    pub policy_revision: u64,
    /// The intake-settings revision the run was admitted under;
    /// audit provenance only.
    pub settings_revision: Option<String>,
    pub state: IntakeRunState,
    /// Bounded diagnostic for `failed`/`interrupted`/`skipped`.
    pub detail_code: Option<String>,
    pub created_unix_seconds: i64,
    pub finished_unix_seconds: Option<i64>,
    pub recorded_seq: EventSequence,
    pub candidates: IntakeCandidateCounts,
}

/// The bounded run list plus the durable status facts a caller can
/// report without the adapter: the live run, the newest completed
/// run (last success), and the newest failed-or-interrupted run
/// (last failure). `next_due` and reload diagnostics are
/// scheduler-process state and are never fabricated here.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IntakeRunsView {
    /// Newest-first, at most `limit` entries.
    pub items: Vec<IntakeRunView>,
    /// Whether older runs exist beyond the returned bound.
    pub truncated: bool,
    /// The single `open`/`admitting` run, when one exists.
    pub active_run: Option<String>,
    /// Newest `completed` run — the last successful intake.
    pub last_completed_run: Option<String>,
    /// Newest `failed` or `interrupted` run — the last failed intake.
    pub last_failed_run: Option<String>,
}

/// One candidate row inside a run detail, in returned ordinal order:
/// proposal and replay identity, payload digest, recorded status and
/// bounded reason, and the decision links (`command_id`, `work_id`,
/// `committed_seq`) where the status carries them.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IntakeCandidateView {
    pub ordinal: u32,
    pub proposal_key: String,
    pub replay_key: String,
    /// Digest of the canonical candidate payload — the audit anchor
    /// that survives after the adapter is gone.
    pub payload_digest: String,
    pub status: IntakeCandidateStatus,
    pub status_reason: Option<String>,
    pub command_id: Option<CommandId>,
    pub work_id: Option<WorkId>,
    pub committed_seq: Option<EventSequence>,
}

/// One run plus its candidates — the `intake-detail` query result.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IntakeRunDetailView {
    pub run: IntakeRunView,
    /// Digest of the canonical request payload — audit anchor; the
    /// payload bytes themselves stay in the store.
    pub request_digest: String,
    /// The lease owner identity the run was created under.
    pub owner_pid: i32,
    pub candidates: Vec<IntakeCandidateView>,
}

/// Upper bound on one `intake-runs` page — the query contract's
/// output bound.
pub const MAX_INTAKE_RUNS_LIMIT: usize = 100;

fn intake_run_view(run: &crate::store::IntakeRun, counts: IntakeCandidateCounts) -> IntakeRunView {
    IntakeRunView {
        run_id: run.run_id.clone(),
        trigger: run.trigger,
        selector_id: run.selector_id.as_str().to_string(),
        selector_version: run.selector_version,
        policy_revision: run.policy_revision,
        settings_revision: run.settings_revision.clone(),
        state: run.state,
        detail_code: run.detail_code.clone(),
        created_unix_seconds: run.created_unix_seconds,
        finished_unix_seconds: run.finished_unix_seconds,
        recorded_seq: run.recorded_seq,
        candidates: counts,
    }
}

fn candidate_counts(
    statuses: impl Iterator<Item = IntakeCandidateStatus>,
) -> IntakeCandidateCounts {
    let mut counts = IntakeCandidateCounts::default();
    for status in statuses {
        counts.total += 1;
        match status {
            IntakeCandidateStatus::Pending => counts.pending += 1,
            IntakeCandidateStatus::Accepted => counts.accepted += 1,
            IntakeCandidateStatus::Replayed => counts.replayed += 1,
            IntakeCandidateStatus::Rejected => counts.rejected += 1,
            IntakeCandidateStatus::CapacityDeferred => counts.capacity_deferred += 1,
            IntakeCandidateStatus::Unknown => counts.unknown += 1,
            IntakeCandidateStatus::Interrupted => counts.interrupted += 1,
        }
    }
    counts
}

/// The bounded intake run list, newest-first. `limit` is clamped to
/// [`MAX_INTAKE_RUNS_LIMIT`]; the view reports whether older runs were
/// cut. Read-only: the query changes no run state and consults no
/// adapter.
pub fn intake_runs(
    tx: &dyn ReadView,
    limit: usize,
) -> Result<QueryResult<IntakeRunsView>, StoreError> {
    let limit = limit.min(MAX_INTAKE_RUNS_LIMIT);
    let runs = tx.intake_runs()?;
    let active = runs
        .iter()
        .find(|r| matches!(r.state, IntakeRunState::Open | IntakeRunState::Admitting))
        .map(|r| r.run_id.clone());
    let last_completed = runs
        .iter()
        .rev()
        .find(|r| r.state == IntakeRunState::Completed)
        .map(|r| r.run_id.clone());
    let last_failed = runs
        .iter()
        .rev()
        .find(|r| {
            matches!(
                r.state,
                IntakeRunState::Failed | IntakeRunState::Interrupted
            )
        })
        .map(|r| r.run_id.clone());
    let truncated = runs.len() > limit;
    let mut items = Vec::with_capacity(limit.min(runs.len()));
    for run in runs.iter().rev().take(limit) {
        let candidates = tx.intake_candidates(&run.run_id)?;
        let counts = candidate_counts(candidates.iter().map(|c| c.status));
        items.push(intake_run_view(run, counts));
    }
    Ok(QueryResult::Found {
        value: IntakeRunsView {
            items,
            truncated,
            active_run: active,
            last_completed_run: last_completed,
            last_failed_run: last_failed,
        },
        as_of: tx.last_seq()?,
        sources: vec![store_source()],
    })
}

/// One run plus its candidates in original ordinal order. `NotFound`
/// for an unknown run id — never an empty detail.
pub fn intake_run_detail(
    tx: &dyn ReadView,
    run_id: &str,
) -> Result<QueryResult<IntakeRunDetailView>, StoreError> {
    let Some(run) = tx.intake_run(run_id)? else {
        return Ok(QueryResult::NotFound);
    };
    let candidates = tx.intake_candidates(run_id)?;
    let counts = candidate_counts(candidates.iter().map(|c| c.status));
    let views = candidates
        .iter()
        .map(|c| IntakeCandidateView {
            ordinal: c.ordinal,
            proposal_key: c.proposal_key.clone(),
            replay_key: c.replay_key.clone(),
            payload_digest: c.payload_digest.clone(),
            status: c.status,
            status_reason: c.status_reason.clone(),
            command_id: c.command_id.clone(),
            work_id: c.work_id.clone(),
            committed_seq: c.committed_seq,
        })
        .collect();
    Ok(QueryResult::Found {
        value: IntakeRunDetailView {
            run: intake_run_view(&run, counts),
            request_digest: run.request_digest.clone(),
            owner_pid: run.owner_pid,
            candidates: views,
        },
        as_of: tx.last_seq()?,
        sources: vec![store_source()],
    })
}

/// Recover a lost response: look up the durable decision by command id or
/// by the caller's replay key (origin + actor + idempotency key).
pub fn command_result(
    tx: &dyn ReadView,
    lookup: &CommandResultLookup,
) -> Result<QueryResult<CommandDecision>, StoreError> {
    let found = match lookup {
        CommandResultLookup::Id { command_id } => tx.command_decision(command_id)?,
        CommandResultLookup::ReplayKey {
            origin,
            actor,
            idempotency_key,
        } => tx
            .stored_decision(origin, actor, idempotency_key)?
            .map(|(_, decision)| decision),
    };
    match found {
        Some(value) => Ok(QueryResult::Found {
            value,
            as_of: tx.last_seq()?,
            sources: vec![store_source()],
        }),
        None => Ok(QueryResult::NotFound),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CommandResultLookup {
    Id {
        command_id: CommandId,
    },
    ReplayKey {
        origin: Origin,
        actor: Actor,
        idempotency_key: String,
    },
}

/// Outstanding (unreconciled) outbox effects for a Work — `pending` and
/// `unknown` intents are effects the terminal states must account for.
pub fn outstanding_actions(tx: &dyn ReadView, work_id: &WorkId) -> Result<Vec<String>, StoreError> {
    Ok(tx
        .action_intents()?
        .into_iter()
        .filter(|i| {
            &i.work_id == work_id
                && matches!(
                    i.status,
                    HostActionStatus::Pending | HostActionStatus::Unknown { .. }
                )
        })
        .map(|i| i.action_id)
        .collect())
}

/// Outstanding effects that still justify deferring a terminal
/// outcome: `unknown` intents always — the write may already have
/// landed and only reconciliation settles it — and `pending` intents
/// only while the Work's latest Execution could still attempt them:
/// a live state (not terminal, `stopping`, or `uncertain`) that
/// still grants `host_write`. The write drain can never attempt a
/// pending intent under a denied grant or a non-live parent — the
/// admission gate refuses it there (`gate_intent_write`) — so
/// deferring on it stalls the terminal outcome forever with no
/// effect to wait for; the terminal commit retires the row instead
/// (lifecycle.md rule 6). Advisory review-lane side effects
/// (`is_advisory_review_effect`, #320/#928 — review-role comment and
/// thread bookkeeping, plus any `shadow-review-head`-marked upsert even
/// on the legacy publication-role fallback) never hold settlement in
/// either state; a failed or lost
/// advisory write stays visible on its receipt/obligation row without
/// deferring the terminal outcome.
pub fn settlement_blocking_actions(
    tx: &dyn ReadView,
    work_id: &WorkId,
) -> Result<Vec<String>, StoreError> {
    let attemptable = tx
        .executions_for_work(work_id)?
        .into_iter()
        .max_by_key(|execution| execution.ordinal)
        .is_some_and(|execution| execution.allowed_effects.host_write && execution.state.is_live());
    Ok(tx
        .action_intents()?
        .into_iter()
        .filter(|i| {
            &i.work_id == work_id
                && !crate::work::is_advisory_review_effect(i)
                && !matches!(
                    &i.action,
                    crate::store::HostAction::UpsertComment { marker, .. }
                        if marker == crate::shadow_review_head::SHADOW_REVIEW_HEAD_MARKER
                )
                && match i.status {
                    HostActionStatus::Pending => attemptable,
                    HostActionStatus::Unknown { .. } => true,
                    _ => false,
                }
        })
        .map(|i| i.action_id)
        .collect())
}

/// Whether recorded evidence covers a clean exit: every required artifact
/// of the Invocation was reported `Present` with a digest matching any
/// declared expectation.
pub fn artifacts_complete(
    tx: &dyn ReadView,
    execution_id: &ExecutionId,
    invocation: &Invocation,
) -> Result<bool, StoreError> {
    let obs = tx.observations_for_execution(execution_id)?;
    Ok(invocation.required_artifacts.iter().all(|req| {
        obs.iter().any(|o| {
            matches!(
                &o.fact,
                ObservationFact::Artifact {
                    invocation_id,
                    required_artifact,
                    state: ArtifactFact::Present { digest },
                } if invocation_id == &invocation.id
                    && required_artifact == &req.kind
                    && !digest.is_empty()
                    && req.expected_digest.as_ref().is_none_or(|e| e == digest)
            )
        })
    }))
}

/// Latest process fact recorded for an Invocation.
pub fn latest_process_fact(
    tx: &dyn ReadView,
    execution_id: &ExecutionId,
    invocation_id: &InvocationId,
) -> Result<Option<ProcessStateFact>, StoreError> {
    Ok(tx
        .observations_for_execution(execution_id)?
        .iter()
        .rev()
        .find_map(|o| match &o.fact {
            ObservationFact::ProcessState {
                invocation_id: iid,
                state,
                ..
            } if iid == invocation_id => Some(state.clone()),
            _ => None,
        }))
}

/// The recorded writer's liveness, per the supervision contract:
/// `running` (observed live), `stopped` (a supervisor-observed exit is
/// on record — the verified stop), `unknown` (the liveness read failed
/// or the record is inconsistent). An unknown writer never reads as
/// stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriterState {
    Running,
    Stopped,
    Unknown,
}

/// The supervision record Core derives for one Execution: the earliest
/// deadline supervision must act on, the write-resource reservations it
/// holds, the capacity slot it occupies, and the recorded writer's
/// liveness. Derived from saved facts only — nothing here inspects a
/// live process, and an unknown or inconsistent record never reports a
/// `stopped` writer.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SupervisionRecord {
    pub execution_id: ExecutionId,
    /// The earliest bound supervision must act on, as a wall-clock
    /// instant: the Execution's active-runtime deadline once dispatched
    /// (shifted by durably excluded pause spans, evaluated at `now`),
    /// and the Work-wide automatic-time deadline once the chain has a
    /// first dispatch (shifted by recorded human-decision waiting plus
    /// the Execution's still-open pause span, which the ceiling
    /// excludes). `None` while neither bound is anchored.
    pub deadline_unix_seconds: Option<i64>,
    /// Resource keys of the reservations this Execution holds.
    pub reservation_ids: Vec<String>,
    /// The claimed capacity slot's sequence while the Execution holds it.
    pub capacity_slot: Option<EventSequence>,
    /// The recorded writer's liveness; `None` while no writer exists.
    pub writer_state: Option<WriterState>,
}

/// The supervision record for one Execution, derived from saved facts.
/// `reservation_ids` and `capacity_slot` stay set for as long as the
/// record says they must: stop-path and uncertain Executions keep both
/// until verified stop and required-effect reconciliation release them.
pub fn supervision(
    tx: &dyn ReadView,
    execution_id: &ExecutionId,
    now_unix_seconds: i64,
) -> Result<Option<SupervisionRecord>, StoreError> {
    let Some(execution) = tx.execution(execution_id)? else {
        return Ok(None);
    };
    // `runtime_deadline_unix_seconds` already saturates its recorded
    // per-Execution u64 terms at the i64 instant domain; the Work-wide
    // ceiling below — `automatic_time_limit_seconds`, the bound
    // `extend-budget` widens (#709) — is clamped the same way: a bound
    // past i64::MAX reads as "far future", never a wrapped or panicking
    // deadline.
    // The open pause span charges the deadline only while the
    // Execution is paused: a `cancelled` row deliberately retains
    // `paused_since` for audit (#710) with the span already folded
    // into the wait ledger — reading it again would slide the
    // reported deadline forever as `now` advances. The truncation is
    // display-side only: `runtime_deadline_unix_seconds` itself keeps
    // the live-span semantics the sweep and request bodies rely on.
    let mut deadline = {
        let mut deadline_execution = execution.clone();
        if deadline_execution.state != ExecutionState::Paused {
            deadline_execution.paused_since_unix_seconds = None;
        }
        deadline_execution.runtime_deadline_unix_seconds(now_unix_seconds)
    };
    if let (Some(work), Some(usage)) = (
        tx.work(&execution.work_id)?,
        tx.work_usage(&execution.work_id)?,
    ) && let Some(first) = usage.first_dispatch_unix_seconds
    {
        // First dispatch + the limit + excluded human waiting = the
        // wall-clock instant the automatic-time ceiling fires. Only
        // waiting recorded inside the window counts — the same
        // exclusion `automatic_seconds_used` derives (#831): the total
        // minus the first-dispatch baseline, plus the still-open
        // execution-less wait span. A legacy row without a baseline
        // reads 0 and keeps the pre-#831 derivation.
        //
        // The exclusion charges the Execution's still-open pause span
        // exactly like the ceiling gates that can see one do —
        // `usage_charging_open_pause` is the derivation those gates
        // read before `automatic_seconds_used` — so paused time counts
        // as human-decision waiting and the reported deadline moves
        // with the pause, matching when the ceiling will actually fire.
        let usage = crate::work::usage_charging_open_pause(&usage, &execution, now_unix_seconds);
        let open_wait = usage
            .human_wait_open_since_unix_seconds
            .map_or(0, |since| (now_unix_seconds - since).max(0) as u64);
        let excluded = usage
            .human_wait_seconds_total
            .saturating_sub(usage.human_wait_seconds_at_first_dispatch.unwrap_or(0))
            .saturating_add(open_wait);
        let work_deadline = first
            .saturating_add(bounded_seconds(work.policy.automatic_time_limit_seconds))
            .saturating_add(bounded_seconds(excluded));
        deadline = Some(deadline.map_or(work_deadline, |d| d.min(work_deadline)));
    }
    let holder = ReservationHolder::Execution {
        execution_id: execution.id.clone(),
    };
    let mut reservation_ids: Vec<String> = tx
        .reservations()?
        .into_iter()
        .filter(|r| r.holder == holder)
        .map(|r| r.resource_key)
        .collect();
    reservation_ids.sort();
    let capacity_slot = tx
        .slot_holders()?
        .into_iter()
        .find(|(holder, _)| holder == &execution.id)
        .map(|(_, since)| since);
    Ok(Some(SupervisionRecord {
        execution_id: execution.id.clone(),
        deadline_unix_seconds: deadline,
        reservation_ids,
        capacity_slot,
        writer_state: writer_state_of(tx, &execution)?,
    }))
}

/// A recorded u64 seconds bound clamped into the i64 wall-clock domain
/// the deadline arithmetic works in.
fn bounded_seconds(seconds: u64) -> i64 {
    seconds.min(i64::MAX as u64) as i64
}

/// The writer liveness the record reports. An unresolved writer reads
/// `running` only on a live observation; a failed or missing read and an
/// inconsistent record (an exit recorded while the writer is unresolved,
/// or a resolution with no verified exit on record) read `unknown` —
/// never a stronger state. `Abandoned` is proven unable to write, hence
/// `stopped`.
fn writer_state_of(
    tx: &dyn ReadView,
    execution: &Execution,
) -> Result<Option<WriterState>, StoreError> {
    let invocations = tx.invocations_for_execution(&execution.id)?;
    if invocations.is_empty() {
        return Ok(None);
    }
    let mut saw_unknown = false;
    let mut saw_running = false;
    for invocation in &invocations {
        let latest = latest_process_fact(tx, &execution.id, &invocation.id)?;
        let state = match invocation.state {
            InvocationState::Done => match latest {
                Some(ProcessStateFact::Exited) => WriterState::Stopped,
                // Resolved without a verified exit on record.
                _ => WriterState::Unknown,
            },
            // Never launched or prevented before writing: proven unable
            // to write.
            InvocationState::Abandoned => WriterState::Stopped,
            // Prepared, Running, and Unknown are unresolved writers: only
            // a live observation reads running.
            _ => match latest {
                Some(ProcessStateFact::Running) => WriterState::Running,
                _ => WriterState::Unknown,
            },
        };
        match state {
            WriterState::Unknown => saw_unknown = true,
            WriterState::Running => saw_running = true,
            WriterState::Stopped => {}
        }
    }
    Ok(Some(if saw_unknown {
        WriterState::Unknown
    } else if saw_running {
        WriterState::Running
    } else {
        WriterState::Stopped
    }))
}

/// The recorded state of one typed host read subject: the complete read
/// carrying the greatest `subject_version`. A delayed delivery of an
/// older read, or a partial/unavailable one, is retained as history —
/// neither can move the recorded revision backward.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedRead {
    pub revision: ReadRevision,
    pub subject_version: u64,
    /// The actor the host reported for this read.
    pub actor: HostActorRef,
}

/// The current recorded read for `subject`, or `None` when no complete
/// read is on record. Ordering is by `subject_version` — the remote's
/// version of that subject at read time — with the first delivery at a
/// version holding the recorded revision when same-version reads
/// conflict.
pub fn current_read(
    tx: &dyn ReadView,
    subject: &ReadSubject,
) -> Result<Option<RecordedRead>, StoreError> {
    let mut current: Option<RecordedRead> = None;
    for o in tx.observations_of_kind("host_read")? {
        let ObservationFact::HostRead {
            subject: s,
            revision,
            subject_version,
            actor,
            completeness,
        } = &o.fact
        else {
            continue;
        };
        if s != subject || !completeness.is_complete() {
            continue;
        }
        let Some(revision) = revision else { continue };
        if current
            .as_ref()
            .is_none_or(|c| *subject_version > c.subject_version)
        {
            current = Some(RecordedRead {
                revision: revision.clone(),
                subject_version: *subject_version,
                actor: actor.clone(),
            });
        }
    }
    Ok(current)
}

/// Whether recorded evidence satisfies a decision bound to `required`:
/// only the subject's current complete read qualifies, and only when it
/// carries exactly that revision — a decision bound to revision r does
/// not fire while the recorded read is still at r−1, and a stale
/// delivery arriving afterward cannot revoke it.
pub fn read_satisfies(
    tx: &dyn ReadView,
    subject: &ReadSubject,
    required: &ReadRevision,
) -> Result<bool, StoreError> {
    Ok(current_read(tx, subject)?.is_some_and(|r| r.revision == *required))
}
