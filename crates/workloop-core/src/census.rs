//! Bounded read-only anomaly census: the structured "stuck lane"
//! inventory that replaces a manual Phase-1 sweep. One invocation reads
//! the durable v0.1 store records and reports every detector's findings
//! as capped, self-describing sections — suitable as input to lane
//! diagnosis, never as a mutation plan.
//!
//! Read-only by construction: the census runs inside a deferred
//! transaction, performs no writes, launches nothing, and refreshes no
//! external source. Two ownership classes are report-only by contract —
//! `uncertain` and `foreign` orphaned findings must never reach a
//! write-capable path; only `proven` findings are actionable, and even
//! they are evidence for an operator decision, not an order.
//!
//! Detector → record mapping (issue #150 spec clarifications):
//!
//! | detector | durable records |
//! |---|---|
//! | `judgment_waits` | `review_rounds` sealed without `round_judgments` coverage of `set_digest` whose occurrence set is non-empty or unreadable — a sealed empty set awaits no judgment and is excluded from the items, counted in section context as `excluded_empty_rounds`; `paused` Executions whose `paused_judgment` Attention has no `attention_acks` row for the current wait generation; undecodable store records |
//! | `judgment_waits · review_lane_wedge` | `waiting` Executions whose approved `specs` enable `code_review`, whose review lane is unsatisfied for the current diff target derived from `observations`, and which have no unresolved writer `invocations` and no live review arm (`review_arms` / `armed_review_outstanding`) — the #860 target-move wedge; corrupt spec/observation/arm/invocation reads are reported as unreadable records |
//! | `released_wait_blocked` | nonterminal `paused`/`waiting` Executions with a pause/waiting reason, Attention acknowledged for the current wait generation, and no accepted `resume`/`retry` Command committed inside it |
//! | `orphaned_findings` | `finding_occurrences` on uncovered rounds with no unresolved writer Invocation; ownership `proven`/`foreign`/`uncertain` |
//! | `parked_selector_starvation` | `deferrals` aged past the event-sequence threshold plus `capacity_slots`/`resource_reservations` context |
//! | `stale_spec_halts` | `not_applicable_v0.1` — no spec-halt record exists in v0.1; reported explicitly, never dropped |
//! | `source_gate_holds` | `works.source_gate` ∈ {changed, needs_check}; Executions `waiting` with `waiting_reason = human_judgment` |
//! | `outbox_holds` | `outbox_holds` rows: pending intents the last drain pass recorded a `skipped`/`credential_blocked`/`deferred` verdict for (#516) |
//! | `attention` | derivable Attention versions the current state supersedes with no `attention_acks` retirement row — the attention reconciler's outstanding set (#806); a persisting item names a reconciler that is not draining |
//!
//! Orphaned-finding ownership resolves the durable chain
//! occurrence → `review_rounds` → `works` → `works.binding`. `proven`
//! requires the bound repository host to be this installation's host
//! and at least one recorded Invocation; `foreign` is a binding whose
//! host differs from this installation's; `uncertain` covers an
//! unreadable source (`completeness` other than `complete`), a Work
//! with no recorded invocations, or missing binding evidence.
//! `round.source` is an unvalidated adapter string (a reviewer login),
//! not a binding crosswalk, so reviewer identity is not separately
//! decidable in v0.1 — a foreign-bound Work is the foreign signal.

use serde::Serialize;

use crate::command::FindingChoice;
use crate::domain::{
    EventSequence, Execution, ExecutionId, ExecutionState, FindingOccurrence, ReviewRound,
    RoundJudgment, WaitingReason, Work, WorkId,
};
use crate::identity::{
    ChangeRequestRef, CommitRevision, DiffTarget, HostInstanceId, RepositoryRef, SourceGate,
};
use crate::store::{CommandRecord, OutboxHoldKind, ReadView, StoreError};

/// Census bounds. Every detector is individually capped; `truncated`
/// on a section reports the cap honestly rather than silently
/// dropping the tail.
#[derive(Debug, Clone)]
pub struct CensusBounds {
    /// Maximum items reported per detector section.
    pub item_limit: usize,
    /// A deferral is `stale` once `last_seq - since_seq` exceeds this
    /// event-sequence distance — queue-order time, not wall clock.
    pub deferral_age_events: i64,
}

impl Default for CensusBounds {
    fn default() -> Self {
        Self {
            item_limit: 100,
            deferral_age_events: 256,
        }
    }
}

/// One detector's report: always present, explicitly bounded.
#[derive(Debug, Clone, Serialize)]
pub struct DetectorSection<T: Serialize> {
    /// `false` only where v0.1 has no record basis; the section is
    /// still emitted so nothing is silently dropped.
    pub applicable: bool,
    /// Why the detector is not applicable, or a section-level caveat.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Anomaly items, capped at `limit`.
    pub items: Vec<T>,
    /// Items found before the cap.
    pub total: usize,
    /// `items.len() < total`: the cap bit.
    pub truncated: bool,
    /// The per-detector item cap applied.
    pub limit: usize,
    /// Detector-specific context (capacity state, gate census, ...).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context: Option<serde_json::Value>,
}

fn section<T: Serialize>(
    applicable: bool,
    note: Option<String>,
    mut all: Vec<T>,
    limit: usize,
    context: Option<serde_json::Value>,
) -> DetectorSection<T> {
    let total = all.len();
    all.truncate(limit);
    DetectorSection {
        applicable,
        note,
        items: all,
        total,
        truncated: total > limit,
        limit,
        context,
    }
}

/// The full anomaly inventory. Every detector section is present on
/// every run; an empty `items` with `applicable: true` is a clean bill
/// for that detector, not missing coverage.
#[derive(Debug, Clone, Serialize)]
pub struct AnomalyCensus {
    /// The store sequence the census read — the snapshot `as_of`.
    pub as_of: EventSequence,
    /// Open judgment waits: uncovered sealed rounds carrying
    /// occurrences (or whose occurrence read failed), unacknowledged
    /// paused-judgment Attention, and unreadable records.
    pub judgment_waits: DetectorSection<JudgmentWaitItem>,
    /// Released waits whose parent Execution never saw its
    /// resume/retry.
    pub released_wait_blocked: DetectorSection<ReleasedWaitBlock>,
    /// Findings no judgment can ever reach, by ownership class.
    pub orphaned_findings: DetectorSection<OrphanedFinding>,
    /// Aged dispatch deferrals with the capacity context that explains
    /// them.
    pub parked_selector_starvation: DetectorSection<ParkedDeferral>,
    /// Stale spec-halts: `not_applicable_v0.1`, reported explicitly.
    pub stale_spec_halts: DetectorSection<serde_json::Value>,
    /// Source-gate holds and human-judgment waits (spec:ambiguous /
    /// needs-human sweeps).
    pub source_gate_holds: DetectorSection<SourceGateItem>,
    /// Pending outbox intents the last drain pass did not attempt,
    /// each with the recorded hold verdict (#516).
    pub outbox_holds: DetectorSection<HeldOutboxIntent>,
    /// Superseded Attention versions still awaiting the attention
    /// reconciler's durable retirement (#806) — the reconciler's
    /// outstanding set, covered by the run loop's bounded attention
    /// pass rather than an operator action.
    pub attention: DetectorSection<AttentionAnomaly>,
}

/// One `judgment_waits` finding.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum JudgmentWaitItem {
    /// A sealed review round no `round_judgments` row covers, whose
    /// occurrence set is non-empty or unreadable. A round whose
    /// sealed occurrence set is empty awaits no judgment — the
    /// runtime gates treat an empty set as satisfied — so it is
    /// excluded from the items and counted in `context` as
    /// `excluded_empty_rounds`.
    UnjudgedRound {
        work_id: WorkId,
        round_id: String,
        completeness: String,
        /// `None` when the occurrence read itself was unreadable.
        occurrence_count: Option<usize>,
        set_digest: String,
        generation: u64,
        seq: EventSequence,
        /// A newer round exists for the same (work, target): this round
        /// can no longer receive a judgment — permanently uncovered,
        /// not awaiting a decision.
        superseded: bool,
    },
    /// A `waiting` Execution whose enabled review lane is unsatisfied
    /// for the current diff target while no live review arm can mint a
    /// fresh round — the #860 target-move wedge. `sealed_round_id` names
    /// the latest complete same-head round, when one exists (for a
    /// target-branch-only move it binds an earlier target revision).
    ReviewLaneWedge {
        work_id: WorkId,
        execution_id: ExecutionId,
        head: CommitRevision,
        target_revision: Option<CommitRevision>,
        sealed_round_id: Option<String>,
    },
    /// A `paused` Execution whose `paused_judgment` Attention has no
    /// recorded acknowledgement — the wait is open and unseen.
    UnackedPausedJudgment {
        work_id: WorkId,
        execution_id: ExecutionId,
        pause_reason: Option<String>,
        paused_since_unix_seconds: Option<i64>,
    },
    /// A durable record the census could not decode; reported instead
    /// of guessing clean state. `record` names the table-level read
    /// (`executions`, `review_rounds`, `finding_occurrences`,
    /// `round_judgments`, `attention_acks`, `invocations`,
    /// `attention_derivation`).
    UnreadableRecord {
        work_id: Option<WorkId>,
        record: String,
        detail: String,
    },
    /// A commands row whose canonical payload could not be decoded.
    UnreadableCommand { command_id: String, detail: String },
}

/// A recorded Command reduced to release-path evidence.
#[derive(Debug, Clone, Serialize)]
pub struct CommandRef {
    pub command_id: String,
    pub kind: String,
    pub accepted: bool,
    pub seq: EventSequence,
}

/// One `released_wait_blocked` finding: the wait was acknowledged but
/// the parent Execution still sits in `paused`/`waiting`.
#[derive(Debug, Clone, Serialize)]
pub struct ReleasedWaitBlock {
    pub work_id: WorkId,
    pub execution_id: ExecutionId,
    pub state: ExecutionState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub waiting_reason: Option<WaitingReason>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pause_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paused_since_unix_seconds: Option<i64>,
    pub enqueued_seq: EventSequence,
    /// Wait-condition Attention ids recorded as acknowledged for this
    /// Execution (structural match — see [`wait_ack_matches`]).
    pub acked_attention_ids: Vec<String>,
    /// Release-path Commands seen for this Work/Execution — accepted
    /// and rejected alike — so the operator sees what was tried.
    pub release_commands: Vec<CommandRef>,
}

/// Who a stranded finding belongs to. `Uncertain` and `Foreign` are
/// report-only: no write-capable path may consume them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FindingOwnership {
    /// Bound to a Work owned by this installation with recorded
    /// invocations — the only actionable class.
    Proven,
    /// Bound to a different host binding (another installation's
    /// host identity).
    Foreign,
    /// Round/Work binding missing, the source unreadable, or no
    /// recorded invocations prove this installation ran the Work.
    Uncertain,
}

/// One `orphaned_findings` item.
#[derive(Debug, Clone, Serialize)]
pub struct OrphanedFinding {
    pub occurrence_id: String,
    pub round_id: String,
    pub work_id: WorkId,
    pub source_key: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub severity: Option<String>,
    pub ownership: FindingOwnership,
    /// Why the ownership class was assigned.
    pub ownership_reason: String,
    /// The round is superseded by a newer round for the same target.
    pub superseded: bool,
}

/// One `parked_selector_starvation` item: a deferral that has aged
/// past the event-sequence threshold.
#[derive(Debug, Clone, Serialize)]
pub struct ParkedDeferral {
    pub execution_id: ExecutionId,
    /// The deferred Execution's Work, when its row reads.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub work_id: Option<WorkId>,
    pub reason: String,
    pub diagnostic: String,
    pub since_seq: EventSequence,
    /// `last_seq - since_seq` at census time.
    pub age_events: i64,
    /// `age_events` exceeds the census threshold.
    pub stale: bool,
    /// The deferred Execution's current state, when its row reads —
    /// a deferral on a terminal or missing Execution is itself notable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_state: Option<ExecutionState>,
}

/// One `outbox_holds` item: a pending intent the last drain pass
/// recorded a hold verdict for. Unlike deferrals, every hold is
/// reported — the row itself is the anomaly record; `stale` marks
/// holds aged past the event-sequence threshold.
#[derive(Debug, Clone, Serialize)]
pub struct HeldOutboxIntent {
    pub action_id: String,
    pub work_id: WorkId,
    /// `skipped` / `credential_blocked` / `deferred`.
    pub kind: OutboxHoldKind,
    pub reason: String,
    /// The event position the hold was first recorded at.
    pub since_seq: EventSequence,
    /// The event position of the most recent pass that re-recorded
    /// this hold.
    pub last_seen_seq: EventSequence,
    /// `last_seq - since_seq` at census time.
    pub age_events: i64,
    /// `age_events` exceeds the census threshold.
    pub stale: bool,
}

/// One `attention` item (#806): a derivable Attention version the
/// current state supersedes that no `attention_acks` row has retired
/// yet. The item itself is the anomaly class — supersession proved
/// the decision is no longer owed, so a version that persists across
/// passes names a reconciler that is not draining.
#[derive(Debug, Clone, Serialize)]
pub struct AttentionAnomaly {
    /// The scope the retirement records under — the Work for bound
    /// items, the arm id for `att:arm:` items.
    pub scope: WorkId,
    pub attention_id: String,
    /// The proved supersession (`work_terminal` / `arm_superseded` /
    /// `binding_resolved` / `subject_terminal`).
    pub superseded: String,
    /// `true` for a Work-bound version, `false` for an `att:arm:` item.
    pub bound: bool,
}

/// One `source_gate_holds` item.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SourceGateItem {
    /// `works.source_gate` ∈ {changed, needs_check}: dispatch is held
    /// until the recorded prerequisite is satisfied.
    SourceGateHold {
        work_id: WorkId,
        source_gate: SourceGate,
        work_version: u64,
        repository: RepositoryRef,
        #[serde(skip_serializing_if = "Option::is_none")]
        execution_state: Option<ExecutionState>,
    },
    /// An Execution waiting on `human_judgment`.
    HumanJudgmentWait {
        work_id: WorkId,
        execution_id: ExecutionId,
        state: ExecutionState,
    },
}

/// The per-Work evidence one census pass collects. Every sub-read is
/// optional: `None` marks an unreadable record, which is reported in
/// `judgment_waits` rather than failing the whole scan.
struct WorkScan {
    work: Work,
    executions: Option<Vec<Execution>>,
    rounds: Option<Vec<RoundScan>>,
    acks: Option<Vec<String>>,
    /// Read lazily, and only for Works with an uncovered round
    /// carrying occurrences: whether any Invocation is an unresolved
    /// writer and whether any Invocation was ever recorded. `None`
    /// means not needed or unreadable.
    invocations: Option<InvocationScan>,
    /// Per-Execution invocation read cached for the #860 wedge check:
    /// `Some(true)` has an unresolved writer, `Some(false)` has none,
    /// and `None` is an unreadable read already reported in
    /// `unreadable`.
    execution_invocations: std::collections::HashMap<ExecutionId, Option<bool>>,
    /// The current diff target when the Work has a waiting Execution,
    /// its approved spec enables `code_review`, and its scanned rounds
    /// prove the review lane unsatisfied on that target — the #860
    /// wedge candidates.
    wedge_target: Option<DiffTarget>,
}

struct RoundScan {
    round: ReviewRound,
    occurrences: Option<Vec<FindingOccurrence>>,
    judgment: Option<RoundJudgment>,
    judgment_unreadable: bool,
}

struct InvocationScan {
    any_recorded: bool,
    any_unresolved: bool,
}

/// The generation suffix of an Attention id: `...:{exec}:{seq}:{count}`.
/// The anchor is free text and may contain `:`, so the suffix is parsed
/// from the right — evidence count, then `enqueued_seq`, then the
/// Execution id — which is unambiguous regardless of anchor content.
fn attention_generation(ack: &str) -> Option<(&str, &str)> {
    let mut parts = ack.rsplit(':');
    let _count = parts.next()?;
    let seq = parts.next()?;
    let exec = parts.next()?;
    Some((exec, seq))
}

/// Whether `ack` names `execution`'s CURRENT wait generation. A
/// resume/requeue bumps `enqueued_seq`, so an acknowledgement recorded
/// against an earlier pause of the same Execution cannot clear the
/// wait now open; the evidence-count segment is ignored so an ack
/// recorded before later observations still counts as the wait having
/// been seen.
fn ack_names_current_wait(ack: &str, execution: &Execution) -> bool {
    let Some((exec, seq)) = attention_generation(ack) else {
        return false;
    };
    exec == execution.id.0 && seq.parse::<EventSequence>().ok() == Some(execution.enqueued_seq)
}

/// Attention-id structural match: `att:{work}:{reason}:{anchor}:{exec}:{seq}:{count}`.
/// Prefix + reason + current-generation suffix; tolerant of anchor and
/// evidence-count drift within the generation.
fn ack_matches(ack: &str, work_id: &WorkId, reason: &str, execution: &Execution) -> bool {
    ack.starts_with(&format!("att:{}:{}:", work_id.0, reason))
        && ack_names_current_wait(ack, execution)
}

/// Whether `ack` acknowledges the Execution's own wait condition —
/// the only acknowledgements that mean "the wait was seen" for the
/// released-wait detector. Lifecycle acknowledgements such as the
/// attention reconciler's automatic `review_arm_dropped` retirement
/// name a different condition and never clear the wait.
fn wait_ack_matches(ack: &str, work_id: &WorkId, execution: &Execution) -> bool {
    let reasons: &[&str] = match execution.state {
        ExecutionState::Paused => &[
            "paused_judgment",
            "conflict_unresolvable",
            "requeue_pin_moved",
            "remote_fence",
        ],
        ExecutionState::Waiting => &["no_progress", "progress_unknown", "remote_fence"],
        _ => &[],
    };
    reasons
        .iter()
        .any(|reason| ack_matches(ack, work_id, reason, execution))
}

/// Judgment coverage: a `round_judgments` row exists for the round and
/// binds its exact `set_digest`. An unreadable judgment read cannot
/// prove coverage, so the round counts as uncovered — the unreadable
/// record is reported alongside.
fn round_covered(scan: &RoundScan) -> bool {
    !scan.judgment_unreadable
        && scan
            .judgment
            .as_ref()
            .is_some_and(|j| j.set_digest == scan.round.set_digest)
}

/// The review lane's completion rule over the census's already-scanned
/// rounds: the newest round for `target` must be complete with an empty
/// occurrence set, or carry a judgment whose every decision is
/// accept/dismiss. `None` means the target round's occurrence or
/// judgment read was unreadable — the initial scan already reported
/// that corrupt record, so the wedge check skips the Work instead of
/// re-reading the family.
fn review_lane_satisfied_scanned(rounds: &[RoundScan], target: &DiffTarget) -> Option<bool> {
    let Some(rs) = rounds.iter().rev().find(|rs| rs.round.target == *target) else {
        return Some(false);
    };
    if rs.round.completeness != "complete" {
        return Some(false);
    }
    let Some(occurrences) = &rs.occurrences else {
        return None;
    };
    if occurrences.is_empty() {
        return Some(true);
    }
    if rs.judgment_unreadable {
        return None;
    }
    Some(rs.judgment.as_ref().is_some_and(|judgment| {
        judgment
            .decisions
            .iter()
            .all(|d| matches!(d.choice, FindingChoice::Accept | FindingChoice::Dismiss))
    }))
}

/// The newest sealed round per (work, target): only it can still
/// receive a judgment (`current_round_for` reads the latest per
/// target). Older rounds for the same target are `superseded`.
fn superseded(rounds: &[RoundScan], round: &ReviewRound) -> bool {
    rounds
        .iter()
        .filter(|r| r.round.target == round.target)
        .map(|r| r.round.seq)
        .max()
        .is_some_and(|newest| newest > round.seq)
}

/// Classify one orphaned finding's ownership from the durable chain.
/// Order matters: a foreign host binding is definitive; an unreadable
/// source or missing invocation proof can only ever be `uncertain`.
fn classify_ownership(
    work: &Work,
    round: &ReviewRound,
    invocations: &InvocationScan,
    installation_host: &HostInstanceId,
) -> (FindingOwnership, String) {
    if work.binding.repository.host != *installation_host {
        return (
            FindingOwnership::Foreign,
            format!(
                "work {} is bound to host {}, not this installation ({})",
                work.id.0, work.binding.repository.host, installation_host
            ),
        );
    }
    if round.completeness != "complete" {
        return (
            FindingOwnership::Uncertain,
            format!(
                "round {} source is unreadable (completeness: {})",
                round.id, round.completeness
            ),
        );
    }
    if !invocations.any_recorded {
        return (
            FindingOwnership::Uncertain,
            format!(
                "work {} has no recorded invocations; ownership unproven",
                work.id.0
            ),
        );
    }
    (
        FindingOwnership::Proven,
        "bound to this installation's host with recorded invocations".into(),
    )
}

/// Whether any review arm for the Work or its bound change still holds
/// a live dispatch vehicle: an open ledger row, or an `armed` row whose
/// review is still outstanding. The `armed` question is delegated to
/// `armed_review_outstanding` — the same predicate coverage uses — so
/// the census never suppresses the #860 wedge on a looser notion of
/// liveness than coverage's (terminal/missing vehicle, orphaned
/// consumed request, or a resolved arm with no `next_role = Review`
/// continuation).
fn live_arm_present(
    tx: &dyn ReadView,
    work_id: &WorkId,
    change: &ChangeRequestRef,
) -> Result<bool, StoreError> {
    let mut arms = tx.arms_for_work(work_id)?;
    for arm in tx.arms_for_change(&change.repository, change.change_request.as_str())? {
        if !arms.iter().any(|a| a.arm_id == arm.arm_id) {
            arms.push(arm);
        }
    }
    for arm in &arms {
        if arm.state.is_open() {
            return Ok(true);
        }
        if arm.state != crate::arm::ArmState::Armed {
            continue;
        }
        let head = arm.resolved_head.as_ref().unwrap_or(&arm.event_head);
        if crate::arm::armed_review_outstanding(tx, arm, head)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Run the bounded read-only census inside the caller's transaction.
/// `installation_host` is this installation's host identity — the
/// ownership boundary for `proven`/`foreign` classification.
/// `now_unix_seconds` stamps the Attention derivation the `attention`
/// detector reads.
pub fn anomaly_census(
    tx: &dyn ReadView,
    bounds: &CensusBounds,
    installation_host: &HostInstanceId,
    now_unix_seconds: i64,
) -> Result<AnomalyCensus, StoreError> {
    let limit = bounds.item_limit;
    let as_of = tx.last_seq()?;
    let commands = tx.commands()?;

    // --- Per-Work scan -------------------------------------------------
    // One pass collects every record family the detectors need, so a
    // corrupt row is reported once and the rest of the census still
    // reads cleanly.
    let mut scans = Vec::new();
    let mut unreadable: Vec<JudgmentWaitItem> = Vec::new();
    for work in tx.works()? {
        let work_id = work.id.clone();
        let executions = match tx.executions_for_work(&work_id) {
            Ok(v) => Some(v),
            Err(e) => {
                unreadable.push(JudgmentWaitItem::UnreadableRecord {
                    work_id: Some(work_id.clone()),
                    record: "executions".into(),
                    detail: e.to_string(),
                });
                None
            }
        };
        let rounds = match tx.rounds_for_work(&work_id) {
            Ok(rounds) => Some(
                rounds
                    .into_iter()
                    .map(|round| {
                        let round_id = round.id.clone();
                        let occurrences = match tx.occurrences(&round_id) {
                            Ok(v) => Some(v),
                            Err(e) => {
                                unreadable.push(JudgmentWaitItem::UnreadableRecord {
                                    work_id: Some(work_id.clone()),
                                    record: "finding_occurrences".into(),
                                    detail: format!("round {round_id}: {e}"),
                                });
                                None
                            }
                        };
                        let (judgment, judgment_unreadable) = match tx.judgment_for_round(&round_id)
                        {
                            Ok(j) => (j, false),
                            Err(e) => {
                                unreadable.push(JudgmentWaitItem::UnreadableRecord {
                                    work_id: Some(work_id.clone()),
                                    record: "round_judgments".into(),
                                    detail: format!("round {round_id}: {e}"),
                                });
                                (None, true)
                            }
                        };
                        RoundScan {
                            round,
                            occurrences,
                            judgment,
                            judgment_unreadable,
                        }
                    })
                    .collect(),
            ),
            Err(e) => {
                unreadable.push(JudgmentWaitItem::UnreadableRecord {
                    work_id: Some(work_id.clone()),
                    record: "review_rounds".into(),
                    detail: e.to_string(),
                });
                None
            }
        };
        let acks = match tx.attention_acks(&work_id) {
            Ok(v) => Some(v),
            Err(e) => {
                unreadable.push(JudgmentWaitItem::UnreadableRecord {
                    work_id: Some(work_id.clone()),
                    record: "attention_acks".into(),
                    detail: e.to_string(),
                });
                None
            }
        };
        scans.push(WorkScan {
            work,
            executions,
            rounds,
            acks,
            invocations: None,
            execution_invocations: std::collections::HashMap::new(),
            wedge_target: None,
        });
    }

    // Commands whose payload could not be decoded are unreadable
    // records too — they can never prove a release happened.
    for c in &commands {
        if c.kind.is_none() {
            unreadable.push(JudgmentWaitItem::UnreadableCommand {
                command_id: c.command_id.0.clone(),
                detail: "canonical command payload undecodable".into(),
            });
        }
    }

    // --- #860 wedge target resolution ----------------------------------
    // Resolve per-Work whether a waiting Execution's enabled review lane
    // is unsatisfied on the current target, using the rounds,
    // occurrences, and judgments already scanned. A read failure is
    // collected into `unreadable` and disqualifies only that Work's
    // wedge check; no record family is re-read, so a corrupt row is
    // reported once.
    for scan in &mut scans {
        let Some(executions) = &scan.executions else {
            continue;
        };
        if !executions
            .iter()
            .any(|e| !e.state.is_terminal() && e.state == ExecutionState::Waiting)
        {
            continue;
        }
        let Some(rounds) = &scan.rounds else {
            continue; // rounds unreadable: already reported
        };
        let spec = match tx.spec(&scan.work.id, Some(scan.work.approved_spec)) {
            Ok(spec) => spec,
            Err(e) => {
                unreadable.push(JudgmentWaitItem::UnreadableRecord {
                    work_id: Some(scan.work.id.clone()),
                    record: "specs".into(),
                    detail: e.to_string(),
                });
                continue;
            }
        };
        if !spec.is_some_and(|spec| spec.payload.lanes.code_review) {
            continue;
        }
        let target = match crate::work::current_target(tx, &scan.work.id) {
            Ok(target) => target,
            Err(e) => {
                unreadable.push(JudgmentWaitItem::UnreadableRecord {
                    work_id: Some(scan.work.id.clone()),
                    record: "observations".into(),
                    detail: e.to_string(),
                });
                continue;
            }
        };
        let Some(target) = target else {
            continue;
        };
        match review_lane_satisfied_scanned(rounds, &target) {
            Some(true) => continue,
            // `None` means the target round's occurrence/judgment read
            // was unreadable; the initial scan already reported it.
            None => continue,
            Some(false) => {}
        }
        scan.wedge_target = Some(target);
    }

    // --- Invocation scans (cached per Execution) -----------------------
    // Invocation state is read once per Execution and cached: orphan
    // classification needs the Work-wide aggregate (all-or-nothing per
    // Work), while the #860 wedge check needs each waiting Execution's
    // unresolved-writer state. A corrupt read is reported once and marks
    // that Execution unreadable.
    for scan in &mut scans {
        let work_id = scan.work.id.clone();
        let orphan_needs = scan.rounds.as_ref().is_some_and(|rounds| {
            rounds.iter().any(|rs| {
                !round_covered(rs) && rs.occurrences.as_ref().is_some_and(|o| !o.is_empty())
            })
        });
        let wedge_needs = scan.wedge_target.is_some();
        if !orphan_needs && !wedge_needs {
            continue;
        }
        let execution_ids: Vec<ExecutionId> = match &scan.executions {
            Some(executions) if orphan_needs => executions.iter().map(|e| e.id.clone()).collect(),
            Some(executions) => executions
                .iter()
                .filter(|e| !e.state.is_terminal() && e.state == ExecutionState::Waiting)
                .map(|e| e.id.clone())
                .collect(),
            None => continue,
        };
        let mut any_recorded = false;
        let mut any_unresolved = false;
        let mut all_readable = true;
        for execution_id in execution_ids {
            match tx.invocations_for_execution(&execution_id) {
                Ok(invocations) => {
                    if !invocations.is_empty() {
                        any_recorded = true;
                    }
                    let unresolved = invocations.iter().any(|i| i.state.is_unresolved_writer());
                    if unresolved {
                        any_unresolved = true;
                    }
                    scan.execution_invocations
                        .insert(execution_id, Some(unresolved));
                }
                Err(err) => {
                    all_readable = false;
                    scan.execution_invocations
                        .insert(execution_id.clone(), None);
                    unreadable.push(JudgmentWaitItem::UnreadableRecord {
                        work_id: Some(work_id.clone()),
                        record: "invocations".into(),
                        detail: format!("execution {}: {err}", execution_id.0),
                    });
                }
            }
        }
        if orphan_needs && all_readable {
            scan.invocations = Some(InvocationScan {
                any_recorded,
                any_unresolved,
            });
        }
    }

    // --- Detector 1: judgment waits ------------------------------------
    // Unreadable records lead the section: "we could not read this" is
    // the strongest anomaly signal and must survive the item cap, so
    // detector items are accumulated separately and appended after
    // every unreadable record.
    let mut detector_items: Vec<JudgmentWaitItem> = Vec::new();
    // Sealed rounds excluded from the wait items because their
    // occurrence set read empty — counted, never silently dropped.
    let mut excluded_empty_rounds: usize = 0;
    for scan in &scans {
        let work_id = &scan.work.id;
        // Sealed rounds without complete judgment coverage. A round
        // whose occurrence set read empty can never receive a judgment
        // — the runtime gates agree: a Review observation pauses for
        // judgment only when occurrences exist, and the completion
        // lane treats an empty set as satisfied — so it is excluded
        // from the items and accounted in the section context. An
        // occurrence set that failed to read (`None`) cannot prove
        // emptiness and stays reported, whatever its coverage.
        if let Some(rounds) = &scan.rounds {
            for rs in rounds {
                if round_covered(rs) {
                    continue;
                }
                if rs.occurrences.as_ref().is_some_and(|o| o.is_empty()) {
                    excluded_empty_rounds += 1;
                    continue;
                }
                detector_items.push(JudgmentWaitItem::UnjudgedRound {
                    work_id: work_id.clone(),
                    round_id: rs.round.id.clone(),
                    completeness: rs.round.completeness.clone(),
                    occurrence_count: rs.occurrences.as_ref().map(|o| o.len()),
                    set_digest: rs.round.set_digest.clone(),
                    generation: rs.round.generation,
                    seq: rs.round.seq,
                    superseded: superseded(rounds, &rs.round),
                });
            }
        }
        // Paused Executions whose paused_judgment Attention is
        // unacknowledged. An unreadable acks read cannot prove the
        // wait was seen, so the work contributes no item — the
        // unreadable record is the report.
        if let (Some(executions), Some(acks)) = (&scan.executions, &scan.acks) {
            for e in executions
                .iter()
                .filter(|e| !e.state.is_terminal() && e.state == ExecutionState::Paused)
            {
                let acked = acks
                    .iter()
                    .any(|a| ack_matches(a, work_id, "paused_judgment", e));
                if !acked {
                    detector_items.push(JudgmentWaitItem::UnackedPausedJudgment {
                        work_id: work_id.clone(),
                        execution_id: e.id.clone(),
                        pause_reason: e.pause_reason.clone(),
                        paused_since_unix_seconds: e.paused_since_unix_seconds,
                    });
                }
            }
        }
        // #860: a waiting Execution whose enabled review lane is
        // unsatisfied on the current target and which has no live arm
        // to mint a fresh round is the target-move wedge. Spec, target,
        // and satisfaction were resolved from the scans above; the
        // invocation cache decides which candidate Executions remain.
        // Every read failure is reported as `UnreadableRecord` (leading
        // the section) and skips only the affected wedge check — a
        // corrupt row must never abort the whole census.
        if let (Some(target), Some(executions)) = (&scan.wedge_target, &scan.executions) {
            let eligible: Vec<&Execution> = executions
                .iter()
                .filter(|e| !e.state.is_terminal() && e.state == ExecutionState::Waiting)
                .filter(|e| e.waiting_reason != Some(WaitingReason::TargetObservation))
                .filter(|e| matches!(scan.execution_invocations.get(&e.id), Some(Some(false))))
                .collect();
            if !eligible.is_empty() {
                let live_arm = match live_arm_present(tx, &scan.work.id, &target.change) {
                    Ok(live) => live,
                    Err(e) => {
                        unreadable.push(JudgmentWaitItem::UnreadableRecord {
                            work_id: Some(work_id.clone()),
                            record: "review_arms".into(),
                            detail: e.to_string(),
                        });
                        continue;
                    }
                };
                if live_arm {
                    continue;
                }
                let sealed_round_id = scan.rounds.as_ref().and_then(|rounds| {
                    rounds
                        .iter()
                        .rev()
                        .find(|rs| {
                            rs.round.target.change == target.change
                                && rs.round.target.head == target.head
                                && rs.round.completeness == "complete"
                        })
                        .map(|rs| rs.round.id.clone())
                });
                for e in eligible {
                    detector_items.push(JudgmentWaitItem::ReviewLaneWedge {
                        work_id: work_id.clone(),
                        execution_id: e.id.clone(),
                        head: target.head.clone(),
                        target_revision: target.target_revision.clone(),
                        sealed_round_id: sealed_round_id.clone(),
                    });
                }
            }
        }
    }
    // --- Detector 8 scan: attention reconciler coverage (#806) ---------
    // The run loop's attention pass owns the durable retirement of
    // superseded Attention versions; the census lists its outstanding
    // set so a reconciler that falls behind is visible instead of the
    // debris looking like open operator work. The unbounded scan is
    // deliberate here — the census is the inventory, and the per-pass
    // bounds belong to the run loop's pass, not to the anomaly count.
    // The attention derivation reads recovery decisions and the arm
    // ledger as well as the per-Work families above, so a corrupt
    // record there surfaces only through this scan. An unreadable
    // store record must not fail the whole census: it is reported as
    // an unreadable record leading `judgment_waits`, and the detector
    // names the scan unavailable instead of presenting an applicable
    // empty section as a clean bill.
    let mut attention_note: Option<String> = None;
    let (attention_items, attention_context) = match crate::projection::attention_bounded(
        tx,
        None,
        now_unix_seconds,
        usize::MAX,
        0,
        &mut || now_unix_seconds,
        None,
    ) {
        Ok(crate::projection::QueryResult::Found { value, .. }) => {
            let open = value.views.len();
            let items: Vec<AttentionAnomaly> = value
                .superseded
                .iter()
                .map(|s| AttentionAnomaly {
                    scope: s.scope.clone(),
                    attention_id: s.attention_id.clone(),
                    superseded: s.superseded.as_str().into(),
                    bound: s.bound,
                })
                .collect();
            (
                items,
                serde_json::json!({
                    "open": open,
                    "superseded_unretired": value.superseded.len(),
                }),
            )
        }
        Ok(_) => {
            let detail = "attention scan did not resolve".to_string();
            attention_note = Some(format!("attention scan unavailable: {detail}"));
            unreadable.push(JudgmentWaitItem::UnreadableRecord {
                work_id: None,
                record: "attention_derivation".into(),
                detail,
            });
            (Vec::new(), serde_json::json!({ "scan": "unavailable" }))
        }
        Err(e) => {
            let detail = e.to_string();
            attention_note = Some(format!("attention scan unavailable: {detail}"));
            unreadable.push(JudgmentWaitItem::UnreadableRecord {
                work_id: None,
                record: "attention_derivation".into(),
                detail,
            });
            (Vec::new(), serde_json::json!({ "scan": "unavailable" }))
        }
    };

    let mut judgment_items = unreadable;
    judgment_items.append(&mut detector_items);
    let judgment_waits = section(
        true,
        None,
        judgment_items,
        limit,
        Some(serde_json::json!({
            "note": "unreadable records lead the section; detector items follow in store order",
            "excluded_empty_rounds": excluded_empty_rounds,
        })),
    );

    // --- Detector 2: released-wait parent blocked ----------------------
    let mut released_items = Vec::new();
    for scan in &scans {
        let work_id = &scan.work.id;
        let (Some(executions), Some(acks)) = (&scan.executions, &scan.acks) else {
            continue;
        };
        let work_commands: Vec<&CommandRecord> = commands
            .iter()
            .filter(|c| c.work_id.as_ref() == Some(work_id))
            .collect();
        for e in executions.iter().filter(|e| {
            !e.state.is_terminal()
                && matches!(e.state, ExecutionState::Paused | ExecutionState::Waiting)
                && match e.state {
                    ExecutionState::Paused => e.pause_reason.is_some(),
                    ExecutionState::Waiting => e.waiting_reason.is_some(),
                    _ => false,
                }
        }) {
            let acked: Vec<String> = acks
                .iter()
                .filter(|a| wait_ack_matches(a, work_id, e))
                .cloned()
                .collect();
            if acked.is_empty() {
                continue;
            }
            // A recorded release is an ACCEPTED resume/retry Command
            // targeting this Execution AND committed inside the current
            // wait generation: an accepted resume's `committed_at` is
            // the `enqueued_seq` it assigned, so only a release newer
            // than the current `enqueued_seq` can belong to this wait —
            // an older accepted resume released an earlier pause, not
            // this one. Rejected attempts stay visible in
            // `release_commands` but cannot prove the wait was
            // released — the parent is still blocked.
            let release_commands: Vec<CommandRef> = work_commands
                .iter()
                .filter(|c| {
                    c.execution_id.as_ref() == Some(&e.id)
                        || (c.execution_id.is_none()
                            && matches!(
                                c.kind.as_deref(),
                                Some("release_judgment" | "judge_findings")
                            ))
                })
                .map(|c| CommandRef {
                    command_id: c.command_id.0.clone(),
                    kind: c.kind.clone().unwrap_or_else(|| "unreadable".into()),
                    accepted: c.accepted,
                    seq: c.seq,
                })
                .collect();
            let released = work_commands.iter().any(|c| {
                c.execution_id.as_ref() == Some(&e.id)
                    && c.accepted
                    && matches!(c.kind.as_deref(), Some("resume" | "retry"))
                    && c.committed_at.is_some_and(|at| at > e.enqueued_seq)
            });
            if released {
                continue;
            }
            released_items.push(ReleasedWaitBlock {
                work_id: work_id.clone(),
                execution_id: e.id.clone(),
                state: e.state.clone(),
                waiting_reason: e.waiting_reason.clone(),
                pause_reason: e.pause_reason.clone(),
                paused_since_unix_seconds: e.paused_since_unix_seconds,
                enqueued_seq: e.enqueued_seq,
                acked_attention_ids: acked.into_iter().take(8).collect(),
                release_commands: release_commands.into_iter().rev().take(8).collect(),
            });
        }
    }
    let released_wait_blocked = section(true, None, released_items, limit, None);

    // --- Detector 3: orphaned findings ---------------------------------
    let mut orphan_items = Vec::new();
    for scan in &scans {
        let work_id = &scan.work.id;
        let (Some(rounds), Some(inv)) = (&scan.rounds, &scan.invocations) else {
            continue;
        };
        if inv.any_unresolved {
            continue; // a live writer may still disposition the findings
        }
        for rs in rounds {
            if round_covered(rs) {
                continue;
            }
            let Some(occurrences) = &rs.occurrences else {
                continue; // occurrence read unreadable; already reported
            };
            if occurrences.is_empty() {
                continue;
            }
            let (ownership, reason) =
                classify_ownership(&scan.work, &rs.round, inv, installation_host);
            let is_superseded = superseded(rounds, &rs.round);
            for occ in occurrences {
                orphan_items.push(OrphanedFinding {
                    occurrence_id: occ.id.clone(),
                    round_id: rs.round.id.clone(),
                    work_id: work_id.clone(),
                    source_key: occ.source_key.clone(),
                    severity: occ.severity.clone(),
                    ownership,
                    ownership_reason: reason.clone(),
                    superseded: is_superseded,
                });
            }
        }
    }
    let orphaned_findings = section(true, None, orphan_items, limit, None);

    // --- Detector 4: parked selector starvation ------------------------
    let deferrals = tx.deferrals()?;
    let slot_holders = tx.slot_holders()?;
    let slot_limit = tx.slot_limit()?;
    let reservations = tx.reservations()?;
    // execution_id → (work_id, state) for deferral context.
    let mut exec_index: std::collections::HashMap<&str, (&WorkId, &ExecutionState)> =
        std::collections::HashMap::new();
    for scan in &scans {
        if let Some(executions) = &scan.executions {
            for e in executions {
                exec_index.insert(e.id.0.as_str(), (&scan.work.id, &e.state));
            }
        }
    }
    let mut deferral_items: Vec<ParkedDeferral> = deferrals
        .iter()
        .map(|d| {
            let age = as_of - d.since_seq;
            let (work_id, state) = exec_index
                .get(d.execution_id.0.as_str())
                .map(|(w, s)| (Some((*w).clone()), Some((*s).clone())))
                .unwrap_or((None, None));
            ParkedDeferral {
                execution_id: d.execution_id.clone(),
                work_id,
                reason: d.reason.clone(),
                diagnostic: d.diagnostic.clone(),
                since_seq: d.since_seq,
                age_events: age,
                stale: age > bounds.deferral_age_events,
                execution_state: state,
            }
        })
        .filter(|d| d.stale)
        .collect();
    deferral_items.sort_by(|a, b| a.execution_id.0.cmp(&b.execution_id.0));
    let capacity_context = serde_json::json!({
        "slots_used": slot_holders.len(),
        "slot_limit": slot_limit,
        "free_slots": slot_limit.saturating_sub(slot_holders.len() as u32),
        "reservations_held": reservations.len(),
        "external_reservations": reservations
            .iter()
            .filter(|r| matches!(r.holder, crate::domain::ReservationHolder::External { .. }))
            .count(),
        "deferrals_total": deferrals.len(),
        "deferral_age_threshold_events": bounds.deferral_age_events,
    });
    let parked_selector_starvation =
        section(true, None, deferral_items, limit, Some(capacity_context));

    // --- Detector 5: stale spec-halts ----------------------------------
    // v0.1 has no spec-halt card concept; the detector is reported
    // explicitly as not applicable rather than silently dropped.
    let stale_spec_halts = section::<serde_json::Value>(
        false,
        Some(
            "not_applicable_v0.1: the v0.1 store has no spec-halt record; \
             stale spec halts cannot be enumerated from durable state"
                .into(),
        ),
        vec![],
        limit,
        Some(serde_json::json!({
            "status": "not_applicable_v0.1",
        })),
    );

    // --- Detector 6: source-gate holds / human-judgment waits ----------
    let mut gate_items = Vec::new();
    for scan in &scans {
        let work = &scan.work;
        let exec_state = scan.executions.as_ref().and_then(|ex| {
            ex.iter()
                .find(|e| !e.state.is_terminal())
                .map(|e| e.state.clone())
        });
        if matches!(
            work.source_gate,
            SourceGate::Changed | SourceGate::NeedsCheck
        ) {
            gate_items.push(SourceGateItem::SourceGateHold {
                work_id: work.id.clone(),
                source_gate: work.source_gate,
                work_version: work.version,
                repository: work.binding.repository.clone(),
                execution_state: exec_state.clone(),
            });
        }
        if let Some(executions) = &scan.executions {
            for e in executions.iter().filter(|e| {
                !e.state.is_terminal()
                    && e.state == ExecutionState::Waiting
                    && e.waiting_reason == Some(WaitingReason::HumanJudgment)
            }) {
                gate_items.push(SourceGateItem::HumanJudgmentWait {
                    work_id: work.id.clone(),
                    execution_id: e.id.clone(),
                    state: e.state.clone(),
                });
            }
        }
    }
    let source_gate_holds = section(true, None, gate_items, limit, None);

    // --- Detector 7: outbox holds ---------------------------------------
    // Every pending intent the last drain pass skipped, credential-
    // blocked, or deferred carries a durable hold row (#516). The
    // census reports all of them — the hold row is the anomaly — with
    // age in queue-order events so a continuously starving intent is
    // distinguishable from a freshly held one.
    let hold_rows = tx.outbox_holds()?;
    let hold_items: Vec<HeldOutboxIntent> = hold_rows
        .iter()
        .map(|h| {
            let age = as_of - h.since_seq;
            HeldOutboxIntent {
                action_id: h.action_id.clone(),
                work_id: h.work_id.clone(),
                kind: h.kind,
                reason: h.reason.clone(),
                since_seq: h.since_seq,
                last_seen_seq: h.last_seen_seq,
                age_events: age,
                stale: age > bounds.deferral_age_events,
            }
        })
        .collect();
    let hold_context = serde_json::json!({
        "holds_total": hold_rows.len(),
        "hold_age_threshold_events": bounds.deferral_age_events,
    });
    let outbox_holds = section(true, None, hold_items, limit, Some(hold_context));

    // --- Detector 8: attention reconciler coverage (#806) -------------
    // An unavailable scan is not a clean bill: `applicable: false`
    // with the unavailable note, matching the census contract's
    // explicit-not-applicable convention, while the read failure
    // itself leads `judgment_waits` as an unreadable record.
    let attention_applicable = attention_note.is_none();
    let attention = section(
        attention_applicable,
        attention_note,
        attention_items,
        limit,
        Some(attention_context),
    );

    Ok(AnomalyCensus {
        as_of,
        judgment_waits,
        released_wait_blocked,
        orphaned_findings,
        parked_selector_starvation,
        stale_spec_halts,
        source_gate_holds,
        outbox_holds,
        attention,
    })
}
