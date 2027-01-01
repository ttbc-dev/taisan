//! The `work` decision core: evaluates Commands against the store snapshot
//! and emits `Effect`s the store applies in the same transaction. The store
//! enforces structure; everything here is policy — transition legality,
//! versions, budgets, capability guards, and gates.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::command::{
    AdoptBinding, CommandBody, CommandDecision, CommandEffect, CommandId, CommandRequest,
    FindingChoice, MAX_ACKNOWLEDGE_REASON_BYTES, MAX_EXTEND_BUDGET_RATIONALE_BYTES,
    MAX_RESUME_NOTE_BYTES, RejectionCode, WorkVersion, canonical_payload, payload_digest,
};
use crate::domain::*;
use crate::executor::{MAX_VERIFY_ATTEMPTS, VerificationRunRecord};
use crate::failure_signature::{
    FailureObservation, FailureSignature, is_bound_verification_signature_key,
    record_failure_observation, resets_equivalent_failure,
};
use crate::identity::{
    ActorRole, ChangeRequestId, ChangeRequestRef, CommitRevision, DiffTarget, EvidenceRef,
    HostActorRef, HostBinding, HostCapability, HostInstanceId, IssueRef, RepositoryRef,
    RoleBinding, SourceGate, SourceSnapshot, StoreId, canonical_host_instance,
};
use crate::mergeability::{
    ConflictDisposition, ConflictEpisode, ConflictEscalation, ConflictFixRequest,
    MergeabilityState, bound_conflict_paths, bound_reason_text, conflict_payload, plan_conflict,
};
use crate::observation::{
    ArtifactFact, AssessmentItem, BranchState, CheckConclusion, Completeness, HostActionStatus,
    IssueState, NormalizedEffectFact, Observation, ObservationFact, Outcome, ProcessStateFact,
    RefRelation,
};
use crate::placement::PlacementTarget;
use crate::store::{
    Effect, HostAction, HostActionIntent, IntakeSettingsRecord, ReadView, RecoveryIntent,
    RecoveryIntentState, Store, StoreError, TxView,
};
use crate::worker_v2::{ReportClassification, TaskBody, WorkerRequestV2};

/// The resolved installation binding template: which host installation,
/// repository, adapter contract, and role actors every accepted Work
/// binds to. The Work's binding is a frozen copy recorded at acceptance;
/// later installation changes cannot retarget it.
#[derive(Debug, Clone)]
pub struct HostTemplate {
    pub adapter: crate::identity::AdapterId,
    pub repository: RepositoryRef,
    pub contract_version: u32,
    /// One binding per role; `publication` is required for any Work
    /// that may publish.
    pub actors: Vec<RoleBinding>,
}

/// The pending-queue admission bound used when the store holds no
/// active intake-settings record — the documented default from
/// `docs/installation-config.md`. The profile loader defaults to the
/// same value so a configured limit and an unconfigured store can
/// never disagree about the floor.
pub const DEFAULT_PENDING_QUEUE_LIMIT: u32 = 10;

/// Installation-level configuration supplied by the composition root.
#[derive(Debug, Clone)]
pub struct WorkloopConfig {
    pub host: HostTemplate,
    /// Capabilities the installation declares as supported and
    /// authorized. A Work whose required set is not covered is rejected
    /// at submit; runtime capability reports may further deny.
    pub declared_capabilities: BTreeSet<HostCapability>,
    /// Lane policy stamped into every spec snapshot.
    pub lanes: LanePolicy,
    /// Named host checks the completion gate requires on the current
    /// target; stamped into every spec snapshot.
    pub required_checks: Vec<String>,
    /// The approved invariant set stamped into every spec snapshot
    /// (#602) — the approval-bound set the gate resolves, `None` when
    /// the installation declares none. Requests mint the body from the
    /// stamp when it exists, so configuration drift after admission
    /// can never re-scope what a check judges.
    pub invariant_set: Option<SpecInvariantSet>,
    /// The additional approved invariant sets `adopt --invariant-set`
    /// may name for that Work only (#688): with `invariant_set` they
    /// form the approved registry the flag's id resolves against. An
    /// id absent from both refuses at admission — never a silent
    /// stamp.
    pub invariant_sets: Vec<SpecInvariantSet>,
    /// The bounded error the `worker_dispatch` invariant-set
    /// declarations produced at config resolution (#688): `Some`
    /// when a declared `invariant_set`/`invariant_sets` entry failed
    /// validation — a malformed declaration rides the config like
    /// `placement`'s `Result` so the stamping consumers (`submit`,
    /// `adopt`) refuse the configuration error rather than silently
    /// dropping a configured set or misreporting it as an unapproved
    /// id. `None` when the section is absent, declares no sets, or
    /// validates.
    pub invariant_set_error: Option<String>,
    pub allowed_effects: AllowedEffects,
    pub budget: ExecutionBudget,
    /// The Work-wide recovery policy stamped at acceptance.
    pub policy: WorkPolicy,
    /// The executor-placement resolution every admitted request binds
    /// at dispatch (#379): the validated policy, or the bounded error
    /// a malformed `placement` section produced. The outcome rides the
    /// config as a `Result` rather than failing `workloop_config`
    /// itself — a bad section gates only the dispatch paths that
    /// consume it, never submit, status, or any other store-backed
    /// command.
    pub placement: Result<crate::placement::PlacementPolicy, String>,
    /// Reviewer axis (D1): `devin` disables Shadow dispatch — arms
    /// record `skipped{reviewer_axis}` and never mint requests.
    pub reviewer: crate::stage::Reviewer,
    /// Bounded revisit for deferred arms (D4): after this interval a
    /// still-unresolvable/unknown deferral drops with Attention.
    pub review_arm_revisit_seconds: u64,
    /// Debounce quiet window (D6): an arm waits this long after the
    /// last head update before the gate evaluates it.
    pub review_arm_debounce_seconds: u64,
}

/// The capability set every publishable Work needs, plus `issue_read`
/// for source-bound Work.
fn required_capabilities(sources: &[SourceSnapshot]) -> BTreeSet<HostCapability> {
    let mut caps = BTreeSet::from([
        HostCapability::RepositoryRead,
        HostCapability::PushRef,
        HostCapability::ChangeRequestCreate,
        HostCapability::ChangeRequestRead,
        HostCapability::ChecksRead,
        HostCapability::ReviewFindingsRead,
    ]);
    if !sources.is_empty() {
        caps.insert(HostCapability::IssueRead);
    }
    caps
}

/// The capability a host action requires.
fn action_capability(action: &HostAction) -> HostCapability {
    match action {
        HostAction::PushRef { .. } => HostCapability::PushRef,
        HostAction::OpenChangeRequest { .. } => HostCapability::ChangeRequestCreate,
        HostAction::UpdateChangeRequest { .. } => HostCapability::ChangeRequestUpdate,
        HostAction::PostComment { .. } => HostCapability::CommentWrite,
        HostAction::UpsertComment { .. } => HostCapability::CommentWrite,
        HostAction::PublishReviewFeedback { .. } => HostCapability::ReviewFeedback,
        HostAction::ReplyToThread { .. } => HostCapability::ThreadReply,
        HostAction::ResolveThread { .. } => HostCapability::ThreadResolve,
        HostAction::OutdateReviewFinding { .. } => HostCapability::ThreadResolve,
        HostAction::MarkReady { .. } => HostCapability::MarkReady,
    }
}

/// Handle one Command: idempotency check → validation → decide → apply →
/// persist the decision. Runs in a single store transaction; a constraint
/// conflict triggers one re-read and re-decide before rejection.
pub fn handle_command(
    store: &impl Store,
    config: &WorkloopConfig,
    req: &CommandRequest,
    now_unix_seconds: i64,
) -> Result<CommandDecision, StoreError> {
    let digest = payload_digest(&req.origin, &req.actor, &req.idempotency_key, &req.body);
    let canonical = canonical_payload(&req.origin, &req.actor, &req.idempotency_key, &req.body);

    store.transact(|tx| {
        if let Some((stored_digest, decision)) =
            tx.stored_decision(&req.origin, &req.actor, &req.idempotency_key)?
        {
            if stored_digest == digest {
                return Ok(decision);
            }
            // The original decision keeps the bare key for replay; the
            // conflict is durable under a payload-derived key. An identical
            // conflict replayed returns the saved decision.
            let conflict_key = format!("{}#{digest}", req.idempotency_key);
            if let Some((_, saved)) = tx.stored_decision(&req.origin, &req.actor, &conflict_key)? {
                return Ok(saved);
            }
            let decision = rejected(
                tx,
                RejectionCode::IdempotencyConflict,
                req.body.work_id().cloned(),
                vec!["same idempotency key with a different payload".into()],
            )?;
            tx.save_decision(
                &req.origin,
                &req.actor,
                &conflict_key,
                &digest,
                &canonical,
                &decision,
            )?;
            return Ok(decision);
        }

        let decision = decide_attempts(tx, config, req, now_unix_seconds)?;

        // A refusal of a re-checkable condition — capacity, or the
        // `transient` flag marking an exclusion-marker rejection (#326)
        // — is not a decision about facts: persisting it under the
        // caller's idempotency key would replay the refusal forever —
        // for a selector candidate the key is the proposal's replay
        // key, and deferral requires the lookup to find nothing so a
        // later proposal is decided fresh against then-current state
        // (docs/intake-identity-storage.md). Every other outcome,
        // accepted or rejected, keeps its durable record.
        if !matches!(
            decision,
            CommandDecision::Rejected {
                reason: RejectionCode::CapacityExhausted,
                ..
            } | CommandDecision::Rejected {
                transient: true,
                ..
            }
        ) {
            tx.save_decision(
                &req.origin,
                &req.actor,
                &req.idempotency_key,
                &digest,
                &canonical,
                &decision,
            )?;
        }
        Ok(decision)
    })
}

/// Persist a new active intake-settings record under the revision
/// guard (#213). `expected_revision` is the revision the caller last
/// observed — `None` asserts the record is absent, `Some(rev)` asserts
/// it still carries `rev`. A stale expectation is a
/// `ConstraintConflict`, so a reload writer holding an older snapshot
/// can never overwrite a newer active limit. This is the only writer
/// of the record submit transactions read.
pub fn set_intake_settings(
    store: &impl Store,
    settings: IntakeSettingsRecord,
    expected_revision: Option<&str>,
) -> Result<(), StoreError> {
    store.transact(|tx| {
        tx.apply(&Effect::SetIntakeSettings {
            settings,
            expected_revision: expected_revision.map(str::to_string),
        })
    })
}

/// The TUI → `work` `preview` port: whether saved facts would admit the
/// Command right now. `unknown` means the facts cannot decide — distinct
/// from `blocked`, where they produce a definite rejection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PreviewAvailability {
    Available,
    Blocked,
    Unknown,
}

/// Advisory preflight result. `reasons` names the rejection codes a
/// `submit` of the same request would produce; the observed version/head
/// let the caller display what its expected values were compared
/// against. Carrying a preview grants no authority: it reserves neither
/// capacity nor execution ownership, and the Command handler rechecks
/// every precondition at acceptance time.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActionPreview {
    pub availability: PreviewAvailability,
    pub observed_work_version: Option<WorkVersion>,
    pub observed_head: Option<CommitRevision>,
    pub reasons: Vec<RejectionCode>,
    pub evidence: Vec<String>,
}

/// `work.preview(CommandRequest) → ActionPreview`. Runs the exact
/// decide+apply pass `handle_command` would — including effect
/// application inside the attempt savepoint, so store constraint
/// violations surface as the same rejection a submit would produce —
/// and reports the outcome without persisting it. The whole pass sits
/// inside an outer savepoint that is always rolled back, so no
/// decision, effect, ID, or sequence allocation survives. The
/// transaction begins deferred: the decision reads hold no writer
/// lock, so previewing does not busy-wait behind or block a writer —
/// only the simulated effect application upgrades, and a concurrent
/// writer surfaces `Err` rather than a frozen preview. An internal
/// store fault surfaces as `Err`, never as a rejection-looking preview.
pub fn preview(
    store: &impl Store,
    config: &WorkloopConfig,
    req: &CommandRequest,
    now_unix_seconds: i64,
) -> Result<ActionPreview, StoreError> {
    store.transact_deferred(|tx| {
        // A stored decision is what a submit under this key returns: the
        // same payload replays it, a changed payload conflicts.
        let digest = payload_digest(&req.origin, &req.actor, &req.idempotency_key, &req.body);
        if let Some((stored_digest, decision)) =
            tx.stored_decision(&req.origin, &req.actor, &req.idempotency_key)?
        {
            if stored_digest == digest {
                return preview_of_decision(tx, req, &decision);
            }
            let mut p = observed(tx, req)?;
            p.availability = PreviewAvailability::Blocked;
            p.reasons = vec![RejectionCode::IdempotencyConflict];
            p.evidence = vec!["same idempotency key with a different payload".into()];
            return Ok(p);
        }
        tx.begin_attempt()?;
        let outcome = decide_attempts(tx, config, req, now_unix_seconds);
        // Roll back every allocation and effect the pass performed; a
        // preview failure still rolls the transaction back via transact.
        tx.revert_attempt()?;
        let decision = outcome?;
        preview_of_decision(tx, req, &decision)
    })
}

/// The decide+apply attempt loop `handle_command` and `preview` share.
/// Re-decide passes let a constraint conflict resolve against fresh
/// state; each attempt runs in a savepoint so partial effects are
/// rolled back before the next read. Returns the decision the Command
/// would produce — the caller decides whether to persist it.
fn decide_attempts(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    req: &CommandRequest,
    now_unix_seconds: i64,
) -> Result<CommandDecision, StoreError> {
    let mut attempts = 0;
    loop {
        attempts += 1;
        tx.begin_attempt()?;
        match decide(tx, config, req, now_unix_seconds) {
            Ok((decision, effects)) => match apply_all(tx, &effects) {
                Ok(()) => {
                    // #334: an accepted halt/judgment resolution owes
                    // its head-bound comment in the same commit — a
                    // revert rolls the obligation back with the
                    // decision, so a retried attempt emits under its
                    // own command id.
                    if let Err(e) = emit_resolution_signal(tx, req, &decision, now_unix_seconds) {
                        tx.revert_attempt()?;
                        return Err(e);
                    }
                    tx.commit_attempt()?;
                    return Ok(decision);
                }
                Err(e) => {
                    tx.revert_attempt()?;
                    match conflict_rejection(tx, req, &e)? {
                        Some(rejection) => return Ok(rejection),
                        None if attempts < 3 => continue,
                        None => {
                            return Ok(rejected_now(
                                tx,
                                RejectionCode::Ineligible,
                                req.body.work_id().cloned(),
                                vec![e.to_string()],
                            ));
                        }
                    }
                }
            },
            Err(e) => {
                tx.revert_attempt()?;
                // A conflict raised inside decide (a decide_* helper
                // applying its own writes, e.g. adopt's binding
                // re-bind) converges the same way an apply-phase
                // conflict does — retry, then judge once.
                match conflict_rejection(tx, req, &e)? {
                    Some(rejection) => return Ok(rejection),
                    None if attempts < 3 => continue,
                    None => {
                        return Ok(rejected_now(
                            tx,
                            RejectionCode::Ineligible,
                            req.body.work_id().cloned(),
                            vec![e.to_string()],
                        ));
                    }
                }
            }
        }
    }
}

/// #334 (`docs/review-signals.md` §2): an accepted halt/judgment
/// resolution Command owes one head-bound resolution comment —
/// `decision:` and `evidence:` lines plus the usual head/run/work
/// identity — committed in the same transaction as the decision's own
/// effects, inside the attempt's savepoint so a conflicted re-attempt
/// emits under its own command id. Rejections and non-resolution
/// Commands commit nothing; a resolution whose Work cannot name a
/// change+head (no opened or bound change) records no obligation —
/// there is no change request to publish on.
fn emit_resolution_signal(
    tx: &mut dyn TxView,
    req: &CommandRequest,
    decision: &CommandDecision,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    let CommandDecision::Accepted { command_id, .. } = decision else {
        return Ok(());
    };
    // (kind, work_id, target, run_id, decision, evidence) — one tuple
    // per resolution kind; every other CommandBody mints nothing.
    let resolved = match &req.body {
        CommandBody::JudgeFindings {
            work_id,
            expected_head,
            decisions,
            ..
        } => judgment_resolution(
            tx,
            work_id,
            expected_head,
            "judge_findings",
            &format!("{} occurrence decisions", decisions.len()),
        )?,
        CommandBody::ReleaseJudgment {
            work_id,
            expected_head,
            ..
        } => judgment_resolution(
            tx,
            work_id,
            expected_head,
            "release_judgment",
            "gate released",
        )?,
        CommandBody::Resume {
            work_id,
            execution_id,
            ..
        } => target_resolution(tx, work_id, "resume", &execution_id.0)?,
        CommandBody::Retry {
            work_id,
            expected_execution_id,
            ..
        } => target_resolution(tx, work_id, "retry", &expected_execution_id.0)?,
        CommandBody::ExtendBudget {
            work_id,
            additional_seconds,
            ..
        } => target_resolution_evidence(
            tx,
            work_id,
            "extend_budget",
            &format!("+{additional_seconds} automatic seconds"),
            &format!("work {}", work_id.0),
        )?,
        CommandBody::ExtendFixBudget {
            work_id,
            additional_invocations,
            ..
        } => target_resolution_evidence(
            tx,
            work_id,
            "extend_fix_budget",
            &format!("+{additional_invocations} fix invocations"),
            &format!("work {}", work_id.0),
        )?,
        CommandBody::ExtendTransportBudget {
            work_id,
            additional_retries,
            ..
        } => target_resolution_evidence(
            tx,
            work_id,
            "extend_transport_budget",
            &format!("+{additional_retries} transport retries"),
            &format!("work {}", work_id.0),
        )?,
        CommandBody::Cancel {
            work_id,
            execution_id,
            ..
        } => {
            let evidence = match execution_id {
                Some(id) => format!("execution {}", id.0),
                None => format!("work {}", work_id.0),
            };
            target_resolution_evidence(tx, work_id, "cancel", "cancelled", &evidence)?
        }
        CommandBody::Acknowledge {
            work_id: Some(work_id),
            attention_id,
            ..
        } => target_resolution_evidence(
            tx,
            work_id,
            "acknowledge",
            "attention acknowledged",
            &format!("attention {attention_id}"),
        )?,
        // Work-scoped bulk acknowledgement resolves the same Work
        // surface as the single-item form and owes the same head-bound
        // resolution signal; the work-less scope has no Work to bind
        // an obligation to, matching the single-item path.
        CommandBody::AcknowledgeMany {
            work_id: Some(work_id),
            reason,
            ..
        } => target_resolution_evidence(
            tx,
            work_id,
            "acknowledge_many",
            "attention acknowledged",
            &match reason {
                Some(reason) => format!("attention class {reason} under work {}", work_id.0),
                None => format!("attention under work {}", work_id.0),
            },
        )?,
        _ => None,
    };
    let Some((kind, work_id, target, run_id, decision_text, evidence_text)) = resolved else {
        return Ok(());
    };
    let Some(work) = tx.work(&work_id)? else {
        return Ok(());
    };
    crate::signal::commit_signal(
        tx,
        &work,
        &target.change,
        &target.head,
        &format!("resolution:{kind}:{}", command_id.0),
        &run_id,
        Some(format!(
            "decision: {decision_text}\nevidence: {evidence_text}\ncommand: {}",
            command_id.0
        )),
        None,
        now_unix_seconds,
    )?;
    // #902: an accepted judge-findings decision changes the open-finding
    // set, so refresh the one shadow-status comment in the same
    // transaction (keyed by the command so a later re-decision also
    // refreshes instead of replaying the older stored body).
    if kind == "judge_findings" {
        crate::signal::commit_signal(
            tx,
            &work,
            &target.change,
            &target.head,
            &format!("status:judgment:{}", command_id.0),
            &run_id,
            None,
            None,
            now_unix_seconds,
        )?;
    }
    Ok(())
}

/// What a resolution emit resolves to: the artifact kind, the Work
/// the obligation lives under, the diff target the comment binds, the
/// run identity, and the decision/evidence lines the body renders.
type ResolutionEmit = (
    &'static str,
    WorkId,
    crate::identity::DiffTarget,
    String,
    String,
    String,
);

/// The judgment-resolutions' target and evidence: the sealed round
/// the command judged or released (post-apply, the command's judgment
/// is recorded on it), plus the round's own diff target — the head
/// the resolution is bound to is the judged head, not whatever the
/// current target moved to.
fn judgment_resolution(
    tx: &mut dyn TxView,
    work_id: &WorkId,
    expected_head: &crate::identity::CommitRevision,
    kind: &'static str,
    decision_text: &str,
) -> Result<Option<ResolutionEmit>, StoreError> {
    let Ok((round, _)) = current_round_for(tx, work_id, expected_head)? else {
        return Ok(None);
    };
    let evidence = match tx.judgment_for_round(&round.id)? {
        Some(judgment) => format!("round {} judgment {}", round.id, judgment.id),
        None => format!("round {}", round.id),
    };
    Ok(Some((
        kind,
        work_id.clone(),
        round.target,
        work_id.0.clone(),
        decision_text.to_string(),
        evidence,
    )))
}

/// The halt resolutions' target: the Work's current change+head —
/// the head the operator resolved against — with `execution` as both
/// the run identity and the evidence ref.
fn target_resolution(
    tx: &mut dyn TxView,
    work_id: &WorkId,
    kind: &'static str,
    execution_id: &str,
) -> Result<Option<ResolutionEmit>, StoreError> {
    target_resolution_evidence(
        tx,
        work_id,
        kind,
        kind,
        &format!("execution {execution_id}"),
    )
    .map(|resolved| resolved.map(|(k, w, t, _run, d, e)| (k, w, t, execution_id.to_string(), d, e)))
}

/// The shared halt-resolution shape: current target, caller-supplied
/// decision text and evidence ref, the Work id as run identity when
/// no execution names it.
fn target_resolution_evidence(
    tx: &mut dyn TxView,
    work_id: &WorkId,
    kind: &'static str,
    decision_text: &str,
    evidence: &str,
) -> Result<Option<ResolutionEmit>, StoreError> {
    let Some(target) = current_target(tx, work_id)? else {
        return Ok(None);
    };
    Ok(Some((
        kind,
        work_id.clone(),
        target,
        work_id.0.clone(),
        decision_text.to_string(),
        evidence.to_string(),
    )))
}

fn observed(tx: &dyn ReadView, req: &CommandRequest) -> Result<ActionPreview, StoreError> {
    let work_id = req.body.work_id();
    let observed_work_version = work_id
        .map(|w| tx.work(w))
        .transpose()?
        .flatten()
        .map(|w| w.version);
    let observed_head = work_id.map(|w| latest_head(tx, w)).transpose()?.flatten();
    Ok(ActionPreview {
        availability: PreviewAvailability::Unknown,
        observed_work_version,
        observed_head,
        reasons: vec![],
        evidence: vec![],
    })
}

fn preview_of_decision(
    tx: &dyn ReadView,
    req: &CommandRequest,
    decision: &CommandDecision,
) -> Result<ActionPreview, StoreError> {
    let mut p = observed(tx, req)?;
    match decision {
        CommandDecision::Accepted { .. } => p.availability = PreviewAvailability::Available,
        CommandDecision::Rejected {
            reason, evidence, ..
        } => {
            p.availability = match reason {
                // The facts are insufficient to decide — not a refusal
                // the operator could repair in the request.
                RejectionCode::SourceUnavailable | RejectionCode::OwnershipUncertain => {
                    PreviewAvailability::Unknown
                }
                _ => PreviewAvailability::Blocked,
            };
            p.reasons = vec![reason.clone()];
            p.evidence = evidence.clone();
        }
    }
    Ok(p)
}

fn apply_all(tx: &mut dyn TxView, effects: &[Effect]) -> Result<(), StoreError> {
    for e in effects {
        tx.apply(e)?;
    }
    Ok(())
}

/// Decide whether a store conflict is retryable (re-read and re-decide) or
/// a deterministic rejection.
fn conflict_rejection(
    tx: &mut dyn TxView,
    req: &CommandRequest,
    err: &StoreError,
) -> Result<Option<CommandDecision>, StoreError> {
    let code = match err {
        StoreError::VersionConflict { .. } => Some(RejectionCode::StaleWorkVersion),
        // A lost race on reservations, slots, or uniqueness: the world
        // changed under the read — re-decide once before judging.
        StoreError::ConstraintConflict { .. }
        | StoreError::StateConflict { .. }
        | StoreError::NoFreeSlot => None,
        // An internal or format fault is not a decision about the work.
        // Retrying it and then persisting an Ineligible rejection would
        // harden a transient failure into a durable, forever-replayed
        // answer under the caller's idempotency key; it must reach the
        // caller instead.
        StoreError::Internal { .. } | StoreError::UnsupportedFormat { .. } => {
            return Err(err.clone());
        }
    };
    match code {
        Some(c) => Ok(Some(rejected_now(
            tx,
            c,
            req.body.work_id().cloned(),
            vec![err.to_string()],
        ))),
        None => Ok(None),
    }
}

fn rejected(
    tx: &mut dyn TxView,
    code: RejectionCode,
    work_id: Option<WorkId>,
    evidence: Vec<String>,
) -> Result<CommandDecision, StoreError> {
    Ok(rejected_now(tx, code, work_id, evidence))
}

fn rejected_now(
    tx: &mut dyn TxView,
    code: RejectionCode,
    work_id: Option<WorkId>,
    evidence: Vec<String>,
) -> CommandDecision {
    let current = work_id.as_ref().and_then(|w| tx.work(w).ok().flatten());
    CommandDecision::Rejected {
        command_id: CommandId(
            tx.alloc_id("cmd")
                .unwrap_or_else(|_| "cmd-unknown".to_string()),
        ),
        reason: code,
        current_work_id: work_id,
        current_version: current.map(|w| w.version),
        evidence,
        committed_at: tx.last_seq().unwrap_or(0),
        transient: false,
    }
}

/// A refusal of a re-checkable marker state — like a capacity refusal,
/// not a decision about facts (#326). `handle_command` does not persist
/// it under the caller's idempotency key, so an identical resubmission
/// is decided fresh against then-current exclusion state rather than
/// replaying a refusal whose marker may since have been superseded.
fn rejected_transient(
    tx: &mut dyn TxView,
    code: RejectionCode,
    work_id: Option<WorkId>,
    evidence: Vec<String>,
) -> CommandDecision {
    let mut decision = rejected_now(tx, code, work_id, evidence);
    if let CommandDecision::Rejected { transient, .. } = &mut decision {
        *transient = true;
    }
    decision
}

/// Re-check a recorded issue claim's liveness before it excludes
/// anything (#326): the `issue_claims` row is the "one owner per
/// issue" marker, but the marker holds only while its owner has a
/// non-terminal Execution. A row that outlived its owner is residue
/// — released in-transaction rather than trusted — so a dead or
/// archived Work's leftover marker can never suppress admission.
/// Returns the still-holding claimant and its live Execution's state
/// for diagnostics.
fn live_issue_claim(
    tx: &mut dyn TxView,
    issue: &IssueRef,
) -> Result<Option<(WorkId, ExecutionState)>, StoreError> {
    let Some(owner) = tx.issue_claim(issue)? else {
        return Ok(None);
    };
    match tx.active_execution(&owner)? {
        Some(execution) => Ok(Some((owner, execution.state))),
        None => {
            tx.apply(&Effect::ReleaseIssueClaims { work_id: owner })?;
            Ok(None)
        }
    }
}

/// The approved-set gate shared by `submit` and `adopt` (#688): a
/// malformed `worker_dispatch` invariant-set declaration is a
/// configuration error, never "no sets" — admission refuses with the
/// bounded detail rather than silently stamping nothing or
/// misreporting it as an unapproved set id. `None` lets the command
/// reach its own checks.
fn invariant_set_config_gate(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
) -> Option<CommandDecision> {
    config.invariant_set_error.as_ref().map(|detail| {
        rejected_now(
            tx,
            RejectionCode::ConfigurationInvalid,
            None,
            vec![
                detail.clone(),
                "repair the installation record's worker_dispatch invariant-set \
                 declarations, then re-issue the command"
                    .into(),
            ],
        )
    })
}

/// The version precondition shared by every existing-Work Command.
fn check_work(
    tx: &dyn ReadView,
    work_id: &WorkId,
    expected_version: WorkVersion,
) -> Result<Result<Work, CommandDecision>, StoreError> {
    let Some(work) = tx.work(work_id)? else {
        return Ok(Err(CommandDecision::Rejected {
            command_id: CommandId("cmd-unknown".into()),
            reason: RejectionCode::InvalidRequest,
            current_work_id: Some(work_id.clone()),
            current_version: None,
            evidence: vec!["unknown work_id".into()],
            committed_at: tx.last_seq()?,
            transient: false,
        }));
    };
    if work.version != expected_version {
        return Ok(Err(CommandDecision::Rejected {
            command_id: CommandId("cmd-unknown".into()),
            reason: RejectionCode::StaleWorkVersion,
            current_work_id: Some(work_id.clone()),
            current_version: Some(work.version),
            evidence: vec![],
            committed_at: tx.last_seq()?,
            transient: false,
        }));
    }
    Ok(Ok(work))
}

/// The remote publish branch a Work pushes: the adopted binding's own
/// source branch, else `work/<install-id>/<work-id>` — the store's
/// durable installation identity (`store_id`, the same identity the
/// evidence layer binds as `installation_id` and request validation
/// binds as `request.store_id`) namespaces the ref so two
/// installations sharing one repository never mint the same branch
/// (#470). The same Work in the same store derives the same name on
/// every retry — the namespace is durable identity, not a fresh value.
pub fn publish_branch(work: &Work, install: &StoreId) -> String {
    work.change_binding
        .as_ref()
        .map(|b| b.source_branch.clone())
        .unwrap_or_else(|| format!("work/{}/{}", install.as_str(), work.id.0))
}

/// The ref the newest live `push_ref` intent targets. An in-flight
/// publish keeps its recorded ref across a namespace change — the
/// change request must name the ref actually pushed, and a republish
/// lands where the Work already publishes. Only `pending`/`unknown`/
/// `applied` intents are live: a `failed`, `unsupported`, or `retired`
/// push never landed and cannot pin the next mint — a dead
/// pre-namespace push on `work/<work-id>` must not re-issue the
/// colliding ref after the namespace change (#470).
fn recorded_push_branch<'a>(work_intents: &[&'a HostActionIntent]) -> Option<&'a str> {
    work_intents
        .iter()
        .rfind(|i| {
            matches!(i.action, HostAction::PushRef { .. })
                && matches!(
                    i.status,
                    HostActionStatus::Pending
                        | HostActionStatus::Applied
                        | HostActionStatus::Unknown { .. }
                )
        })
        .and_then(|i| match &i.action {
            HostAction::PushRef { branch, .. } => Some(branch.as_str()),
            _ => None,
        })
}

/// The publish ref an Execution of the Work already reserves when no
/// `push_ref` intent was ever recorded. A pre-namespace in-flight
/// Execution claims the legacy `work/<work-id>` ref before its first
/// publish is minted; the held reservation is the recorded claim, so
/// the mint keeps the ref the Execution actually covers — retargeting
/// would demand a reservation it does not hold at the workspace gate
/// and write a ref no reservation covers (#470). Any recorded
/// `push_ref` history — even dead — disqualifies the hold: a reserved
/// ref whose push already failed stays burned, and the mint moves on.
fn held_publish_branch(tx: &dyn ReadView, work: &Work) -> Result<Option<String>, StoreError> {
    let executions = tx.executions_for_work(&work.id)?;
    let mut held: Vec<String> = tx
        .reservations()?
        .iter()
        .filter(|r| {
            matches!(
                &r.holder,
                ReservationHolder::Execution { execution_id }
                    if executions.iter().any(|e| e.id == *execution_id)
            )
        })
        .filter_map(|r| match &r.resource {
            WriteResource::Branch { repository, branch }
                if repository == &work.binding.repository =>
            {
                Some(branch.clone())
            }
            _ => None,
        })
        .collect();
    // Deterministic under repeated derivation: several distinct held
    // branch claims cannot arise under the single-active-Execution
    // rule, and the smallest wins if they ever did.
    held.sort();
    held.dedup();
    Ok(held.into_iter().next())
}

/// Whether the republish mint may proceed over the minted ref's
/// reservation key.
enum PublishClaim {
    /// The minted ref's claim is held by this Execution — already, or
    /// by the retarget that just ran.
    Covered,
    /// A live reservation this Execution does not own claims the
    /// minted ref — the claim that blocks the mint.
    Conflict(ResourceReservation),
}

/// The live reservation a different holder owns on `minted`, if any —
/// read-only. The mint checks this before the capability gate so a
/// capability-refused mint still reports a live foreign conflict as
/// the queued deferral the dispatch recheck applies, while mutating
/// nothing (#470). A claim this Execution itself holds is already-held,
/// not a conflict; an expired claim forfeits exclusion under its own
/// holder — the same forfeiture the dispatch recheck applies.
fn minted_claim_conflict(
    tx: &dyn ReadView,
    work: &Work,
    execution_id: &ExecutionId,
    minted: &str,
    now_unix_seconds: i64,
) -> Result<Option<ResourceReservation>, StoreError> {
    let resource = WriteResource::Branch {
        repository: work.binding.repository.clone(),
        branch: minted.to_string(),
    };
    Ok(match tx.reservation(&resource.key())? {
        // A claim this Execution itself holds is already-held, not a
        // conflict — the same rule the dispatch recheck applies.
        Some(existing)
            if matches!(
                &existing.holder,
                ReservationHolder::Execution { execution_id: holder }
                    if holder == execution_id
            ) =>
        {
            None
        }
        Some(existing) if !is_expired(&existing, now_unix_seconds) => Some(existing),
        _ => None,
    })
}

/// Drop a stale `resource_conflict` deferral once the republish mint
/// finds no live foreign claim on its minted ref (#470 review). The
/// waiting-lane conflict path records the deferral as a diagnostic;
/// once the blocking claim releases or forfeits, that diagnostic must
/// not outlive the condition it explained. Other deferral reasons stay
/// untouched.
fn clear_resource_conflict_deferral(
    tx: &mut dyn TxView,
    execution: &Execution,
) -> Result<(), StoreError> {
    let stale = tx
        .deferrals()?
        .iter()
        .any(|d| d.execution_id == execution.id && d.reason == "resource_conflict");
    if stale {
        tx.apply(&Effect::ClearDeferral {
            execution_id: execution.id.clone(),
        })?;
    }
    Ok(())
}

/// Move the Work's held publish-lane claim to `minted` when the mint
/// has moved off it — all-or-nothing. A pre-namespace in-flight
/// Execution holds the legacy `work/<work-id>` reservation in the
/// durable store; once a dead `push_ref` disqualifies the hold and the
/// mint escapes to the namespaced ref, the claim must move in the same
/// transaction that records the republish intent — otherwise the
/// publish writes a ref no reservation covers and the burned ref stays
/// claimed (#470). Only Execution-held Branch rows on the bound
/// repository move — an external claim is its owner's record.
///
/// The move never drops a held claim it cannot replace: the
/// reservation always covers the ref actually written, so when a live
/// reservation this Execution does not own already claims the minted
/// key, nothing moves and the caller records no intent — the
/// foreign-held ref is excluded to every managed writer, not only the
/// claim's own holder. An expired claim forfeits exclusion under its
/// own holder — the same forfeiture the dispatch recheck applies.
fn retarget_publish_reservation(
    tx: &mut dyn TxView,
    work: &Work,
    execution: &Execution,
    minted: &str,
    now_unix_seconds: i64,
) -> Result<PublishClaim, StoreError> {
    let resource = WriteResource::Branch {
        repository: work.binding.repository.clone(),
        branch: minted.to_string(),
    };
    if let Some(existing) =
        minted_claim_conflict(tx, work, &execution.id, minted, now_unix_seconds)?
    {
        return Ok(PublishClaim::Conflict(existing));
    }
    match tx.reservation(&resource.key())? {
        // A claim this Execution itself holds is already-held — keep
        // the row.
        Some(existing)
            if matches!(
                &existing.holder,
                ReservationHolder::Execution { execution_id } if *execution_id == execution.id
            ) => {}
        // An expired claim forfeits; remove it under its own holder
        // before ours records.
        Some(expired) => {
            tx.apply(&Effect::DeleteReservations {
                resource_keys: vec![resource.key()],
                holder: expired.holder.clone(),
            })?;
            tx.apply(&Effect::InsertReservation {
                reservation: ResourceReservation {
                    resource_key: resource.key(),
                    resource: resource.clone(),
                    holder: ReservationHolder::Execution {
                        execution_id: execution.id.clone(),
                    },
                    expires_at_unix_seconds: None,
                },
            })?;
        }
        None => {
            tx.apply(&Effect::InsertReservation {
                reservation: ResourceReservation {
                    resource_key: resource.key(),
                    resource: resource.clone(),
                    holder: ReservationHolder::Execution {
                        execution_id: execution.id.clone(),
                    },
                    expires_at_unix_seconds: None,
                },
            })?;
        }
    }
    let executions = tx.executions_for_work(&work.id)?;
    let stale: Vec<ResourceReservation> = tx
        .reservations()?
        .into_iter()
        .filter(|r| {
            matches!(
                &r.holder,
                ReservationHolder::Execution { execution_id }
                    if executions.iter().any(|e| e.id == *execution_id)
            )
        })
        .filter(|r| match &r.resource {
            WriteResource::Branch { repository, branch }
                if repository == &work.binding.repository =>
            {
                branch != minted
            }
            _ => false,
        })
        .collect();
    for r in &stale {
        tx.apply(&Effect::DeleteReservations {
            resource_keys: vec![r.resource_key.clone()],
            holder: r.holder.clone(),
        })?;
    }
    Ok(PublishClaim::Covered)
}

/// Whether the launch gate's demand on `resource` is covered by the
/// legacy claim the Execution still holds — the #470 migration shape.
/// A pre-namespace in-flight Execution was admitted reserving
/// `work/<work-id>`; a dead `push_ref` on that ref burned it, and the
/// mint now derives the namespaced `work/<install-id>/<work-id>` ref.
/// The claim moves in the transaction that records the republish
/// intent ([`retarget_publish_reservation`]) — the ref actually
/// written is covered at write time — so a launch-time gate must
/// accept the still-held legacy claim as covering the namespaced
/// demand instead of demanding a key no seam before the publish
/// chain could ever reserve: a saved request's preparation runs
/// before any republish mint, and refusing there would strand the
/// upgraded in-flight Execution in an operator-repair pause (#470).
/// True only for the Work's own legacy ref, held unexpired by this
/// Execution on the bound repository, when the demanded branch is
/// exactly the namespaced derivation the mint moved to and no live
/// foreign reservation claims that demanded ref — a live foreign
/// claim is a conflict the shortcut must not paper over. Every other
/// shape fails closed as before.
pub fn legacy_hold_covers(
    tx: &dyn ReadView,
    work: &Work,
    execution_id: &ExecutionId,
    resource: &WriteResource,
    now_unix_seconds: i64,
) -> Result<bool, StoreError> {
    let WriteResource::Branch {
        repository,
        branch: demanded,
    } = resource
    else {
        return Ok(false);
    };
    if repository != &work.binding.repository || work.change_binding.is_some() {
        return Ok(false);
    }
    let legacy = format!("work/{}", work.id.0);
    if demanded == &legacy || demanded != &publish_branch(work, &tx.store_id()?) {
        return Ok(false);
    }
    let legacy_resource = WriteResource::Branch {
        repository: work.binding.repository.clone(),
        branch: legacy,
    };
    let legacy_held = match tx.reservation(&legacy_resource.key())? {
        Some(r) => {
            matches!(
                &r.holder,
                ReservationHolder::Execution { execution_id: holder } if holder == execution_id
            ) && !r
                .expires_at_unix_seconds
                .is_some_and(|e| e <= now_unix_seconds)
        }
        None => false,
    };
    if !legacy_held {
        return Ok(false);
    }
    // The migration shortcut covers the namespaced demand only while
    // no live foreign claim excludes that ref: a conflicting holder
    // refuses the launch as `ReservationConflict`, never launches
    // over a claim the republish mint would refuse (#470).
    Ok(minted_claim_conflict(tx, work, execution_id, demanded, now_unix_seconds)?.is_none())
}

/// The branch the next publish-chain intent targets: the adopted
/// binding's source branch, else the ref the newest live recorded
/// `push_ref` intent already targets, else — before any publish was
/// ever recorded — the ref a live Execution already reserves, else
/// the namespaced derivation of [`publish_branch`].
fn mint_publish_branch(
    tx: &dyn ReadView,
    work: &Work,
    work_intents: &[&HostActionIntent],
) -> Result<String, StoreError> {
    if work.change_binding.is_none() {
        if let Some(branch) = recorded_push_branch(work_intents) {
            return Ok(branch.to_string());
        }
        if !work_intents
            .iter()
            .any(|i| matches!(i.action, HostAction::PushRef { .. }))
            && let Some(branch) = held_publish_branch(tx, work)?
        {
            return Ok(branch);
        }
    }
    Ok(publish_branch(work, &tx.store_id()?))
}

/// The `{workspace, (repository, branch)}` pair a Work's Executions
/// reserve. The branch reservation binds the Work's recorded
/// repository — the binding, not a caller-supplied path — and names
/// the ref the publish chain would mint next, so the claim covers the
/// ref actually written: an adopted Work's reservation is the change's
/// own source branch (#382); every other Work reserves the newest
/// live recorded `push_ref` target when one exists — an in-flight
/// publish is never retargeted mid-flight and a failed or retired
/// push never pins — else, while no publish was ever recorded, the
/// ref a live Execution already reserves, else the namespaced
/// `work/<install-id>/<id>` derivation (#470).
pub fn work_resources(tx: &dyn ReadView, work: &Work) -> Result<Vec<WriteResource>, StoreError> {
    let intents = tx.action_intents()?;
    let work_intents: Vec<&HostActionIntent> =
        intents.iter().filter(|i| i.work_id == work.id).collect();
    Ok(vec![
        WriteResource::Workspace {
            workspace_id: format!("ws-{}", work.id.0),
        },
        WriteResource::Branch {
            repository: work.binding.repository.clone(),
            branch: mint_publish_branch(tx, work, &work_intents)?,
        },
    ])
}

/// The latest head observed for the Work's change request, ordered by
/// observed time with insertion order breaking ties — the same rule
/// every head comparison uses.
fn latest_head(tx: &dyn ReadView, work_id: &WorkId) -> Result<Option<CommitRevision>, StoreError> {
    Ok(current_target(tx, work_id)?.map(|t| t.head))
}

/// The newest acknowledged artifact handoff for the Work — the
/// produced artifact every follow-on role binds. `produced` and
/// `manifest_digest` must both be recorded: an acknowledged row
/// without them cannot name an exact artifact. The scan is Work-wide
/// — every Execution of the Work, not the caller's own — because the
/// pin a fresh dispatch binds comes from whichever Execution's record
/// produced it; a successor Execution continuing a preserved
/// workspace inherits its predecessor's pin. Dispatch (`request_v2`)
/// and the recovery requeue's staleness revalidation
/// ([`stale_requeue_pin`]) share this one selection so the two can
/// never disagree on what the bound pin is.
pub fn latest_acknowledged_handoff(
    tx: &dyn ReadView,
    work_id: &WorkId,
) -> Result<Option<ArtifactHandoff>, StoreError> {
    let mut best: Option<ArtifactHandoff> = None;
    for execution in tx.executions_for_work(work_id)? {
        for invocation in tx.invocations_for_execution(&execution.id)? {
            for required in &invocation.required_artifacts {
                let artifact_id = format!("{}/{}", invocation.id.0, required.kind);
                let Some(row) = tx.artifact_handoff(&artifact_id)? else {
                    continue;
                };
                if row.state != HandoffState::Acknowledged
                    || row.work_id != *work_id
                    || row.produced.is_none()
                    || row.manifest_digest.is_none()
                {
                    continue;
                }
                if best
                    .as_ref()
                    .is_none_or(|b| row.recorded_seq > b.recorded_seq)
                {
                    best = Some(row);
                }
            }
        }
    }
    Ok(best)
}

/// The change request and target branch a *verified* receipt opened
/// for this Work: only an effect inside a `HostActionResult` whose
/// `action_id` names a recorded intent reconciled to `applied` counts.
/// A failed, unknown, or unrecorded receipt is evidence of an attempt —
/// never of an opened change.
pub(crate) fn applied_opened_change(
    tx: &dyn ReadView,
    work_id: &WorkId,
) -> Result<Option<(crate::identity::ChangeRequestRef, String)>, StoreError> {
    let work = tx.work(work_id)?;
    let Some(work) = work else { return Ok(None) };
    // An adopted Work's binding is the coordinator-authorized open
    // record (#382): the change request exists externally, so no
    // open-receipt proof is owed — the immutable binding supersedes the
    // receipt scan.
    if let Some(binding) = &work.change_binding {
        return Ok(Some((
            binding.change.clone(),
            binding.target_branch.clone(),
        )));
    }
    let intents = tx.action_intents()?;
    // Only a receipt naming an applied `open_change_request` intent can
    // establish the diff target: a push or update receipt that happens to
    // carry a `ChangeOpened` fact is still evidence of ITS recorded
    // action, and the fact must match that intent's immutable payload.
    let applied_open: std::collections::HashMap<&str, &HostActionIntent> = intents
        .iter()
        .filter(|i| {
            i.work_id == *work_id
                && i.status == HostActionStatus::Applied
                && matches!(i.action, HostAction::OpenChangeRequest { .. })
        })
        .map(|i| (i.action_id.as_str(), i))
        .collect();
    let mut change: Option<(crate::identity::ChangeRequestRef, String)> = None;
    for o in tx.observations_for_work(work_id)? {
        if let ObservationFact::HostActionResult {
            action_id, effects, ..
        } = &o.fact
            && let Some(intent) = applied_open.get(action_id.as_str())
        {
            for e in effects {
                if let NormalizedEffectFact::ChangeOpened {
                    change: c,
                    target_branch,
                    ..
                } = e
                    && c.repository == work.binding.repository
                    && effect_matches(intent, std::slice::from_ref(e))
                {
                    change = Some((c.clone(), target_branch.clone()));
                }
            }
        }
    }
    Ok(change)
}

/// Whether the newest lifecycle evidence for one change request is a
/// host-reported close: a `ChangeClosed` recorded after the latest
/// live-head or merge evidence retires the applied open stage. A
/// reopened change reports a fresh `ChangeHead` and re-satisfies; a
/// merged change is the landed terminal — never a close to retire.
/// Ordered by `(observed_unix_seconds, index)` — the latest-wins rule
/// every recorded-fact gate uses.
fn change_currently_closed(
    tx: &dyn ReadView,
    work_id: &WorkId,
    change: &ChangeRequestRef,
) -> Result<bool, StoreError> {
    let mut live: Option<(i64, usize)> = None;
    let mut closed: Option<(i64, usize)> = None;
    for (index, o) in tx.observations_for_work(work_id)?.iter().enumerate() {
        match &o.fact {
            ObservationFact::ChangeHead { change: c, .. }
            | ObservationFact::ChangeMerged { change: c, .. }
                if c == change =>
            {
                live = Some((o.observed_unix_seconds, index));
            }
            ObservationFact::ChangeClosed { change: c } if c == change => {
                closed = Some((o.observed_unix_seconds, index));
            }
            _ => {}
        }
    }
    Ok(closed.is_some_and(|closed| live.is_none_or(|live| live < closed)))
}

/// Whether an applied `open_change_request` still names a live
/// change request: the applied receipt is durable history — never
/// falsified — but satisfaction re-derives from the newest lifecycle
/// evidence. A bound change the host closed without merge can never
/// carry the diff, so the stage re-mints a fresh open rather than
/// watching the dead request forever (#578). The publication gate and
/// the completion gate share this so they can never drift apart.
fn open_change_stage_live(tx: &dyn ReadView, work_id: &WorkId) -> Result<bool, StoreError> {
    let Some((change, _)) = applied_opened_change(tx, work_id)? else {
        return Ok(false);
    };
    Ok(!change_currently_closed(tx, work_id, &change)?)
}

/// Whether the producing Invocation's evidence settled terminally
/// empty: every durable produce record reached `Invalid` on the
/// `nothing_produced` verdict — the writer exited cleanly having
/// produced no revision. The remote form is the bound request's
/// collection row; the local form is one handoff row per required
/// artifact, all settled the same way. A row still in flight, a row
/// absent in the pending window, or a verdict on any other reason is
/// not this wedge.
fn settled_empty_produce(tx: &dyn ReadView, invocation: &Invocation) -> Result<bool, StoreError> {
    if let Some(collection) = tx.executor_collection(&invocation.request_id)? {
        return Ok(
            collection.state == crate::executor::ExecutorCollectionState::Invalid
                && collection.invalid_reason.as_deref() == Some("nothing_produced"),
        );
    }
    if invocation.required_artifacts.is_empty() {
        return Ok(false);
    }
    for required in &invocation.required_artifacts {
        let artifact_id = format!("{}/{}", invocation.id.0, required.kind);
        let settled_empty = tx.artifact_handoff(&artifact_id)?.is_some_and(|row| {
            row.state == HandoffState::Invalid
                && row.invalid_reason.as_deref() == Some("nothing_produced")
        });
        if !settled_empty {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Re-drive an Invocation that produced nothing: the Execution moves
/// back to `queued` under the same role and admission is the single
/// request-creation seam — the invocation and fix budgets, the
/// source, spec, and judgment gates all re-evaluate there and name
/// the terminal or attention outcome when an account is spent (#577).
fn requeue_empty_produce(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    execution: &Execution,
    role: &InvocationRole,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    if tx
        .work(&execution.work_id)?
        .is_some_and(|work| work.terminal_intent.is_some())
    {
        return Ok(());
    }
    if execution.state == ExecutionState::Waiting
        && execution.waiting_reason == Some(WaitingReason::TargetObservation)
    {
        supersede_target_observation_wait(
            tx,
            &execution.work_id,
            execution,
            "empty-produce requeue closed the target-observation wait",
        )?;
    }
    let seq = tx.alloc_seq()?;
    let mut next = execution.clone();
    next.state = ExecutionState::Queued;
    next.enqueued_seq = seq;
    next.waiting_reason = None;
    next.next_role = Some(role.clone());
    next.paused_waiting_reason = None;
    tx.apply(&Effect::UpdateExecution {
        execution: next,
        expected_state: execution.state.clone(),
    })?;
    admit_queued_role(tx, config, &execution.id, role.clone(), now_unix_seconds)?;
    Ok(())
}

/// The resolved change/target-branch source for a Work. `adopted` is
/// the adopted-binding-row presence (not merely provenance) — the same
/// predicate both the head/diff observations and the target-branch
/// timeline read below and the reassessment old-revision ranking share.
struct TargetBranchSource {
    change: ChangeRequestRef,
    target_branch: String,
    adopted: bool,
    binding_target_revision: Option<CommitRevision>,
}

/// Resolve the Work's change and target branch: the applied
/// `open_change_request` receipt first, then the durable adopted
/// binding row (`change_bindings`) for an adopted Work whose embedded
/// `change_binding` column is NULL (review-arming.md §4.1, D2).
/// `None` when neither exists.
fn resolve_target_branch_source(
    tx: &dyn ReadView,
    work: &Work,
) -> Result<Option<TargetBranchSource>, StoreError> {
    let adopted_binding = if work.provenance == WorkProvenance::Adopted {
        tx.change_binding_for_work(&work.id)?
    } else {
        None
    };
    if let Some((change, target_branch)) = applied_opened_change(tx, &work.id)? {
        return Ok(Some(TargetBranchSource {
            change,
            target_branch,
            adopted: adopted_binding.is_some(),
            binding_target_revision: adopted_binding.and_then(|binding| binding.target_revision),
        }));
    }
    Ok(adopted_binding.map(|binding| TargetBranchSource {
        change: ChangeRequestRef {
            repository: binding.repository,
            change_request: ChangeRequestId::trusted(binding.change_request),
            display_number: None,
        },
        target_branch: binding.target_branch.unwrap_or_default(),
        adopted: true,
        binding_target_revision: binding.target_revision,
    }))
}

/// The observations that order target-branch revision movement: an
/// adopted-bound Work reads the host-wide branch-state stream (its
/// change-scoped reads cannot be subject-scoped), a lane Work reads its
/// Work/Execution observations. `current_target` and the reassessment
/// old-revision ranking both consume this one selection rule.
fn target_timeline_observations(
    tx: &dyn ReadView,
    work: &Work,
    adopted: bool,
) -> Result<Vec<Observation>, StoreError> {
    if adopted {
        tx.observations_of_kind("branch_state")
    } else {
        tx.observations_for_work(&work.id)
    }
}

/// The Work's current diff target, derived from persisted evidence:
/// the change request its `open_change_request` receipt opened, the
/// latest observed head for it, and the latest target-branch revision.
/// `None` until the change request exists.
pub fn current_target(
    tx: &dyn ReadView,
    work_id: &WorkId,
) -> Result<Option<DiffTarget>, StoreError> {
    let work = tx.work(work_id)?;
    let Some(work) = work else { return Ok(None) };
    let Some(TargetBranchSource {
        change,
        target_branch,
        adopted,
        binding_target_revision,
    }) = resolve_target_branch_source(tx, &work)?
    else {
        return Ok(None);
    };
    // The adopted path cannot subject-scope its reads, so it scopes by
    // the bound change identity and the branch-state kind instead —
    // index-driven reads, not the full log (#733).
    let timeline_observations = target_timeline_observations(tx, &work, adopted)?;
    let change_observations;
    let observations: &[Observation] = if adopted {
        change_observations = tx.observations_for_change(&change)?;
        &change_observations
    } else {
        &timeline_observations
    };
    // The latest ChangeHead for that change, ordered by observed time
    // with insertion order breaking ties. For adopted Work — which
    // owns no lane observations — fall back to the newest armed arm's
    // recorded head for the bound change.
    let head = observations
        .iter()
        .enumerate()
        .filter_map(|(index, o)| {
            if let ObservationFact::ChangeHead { change: c, head: h } = &o.fact
                && c == &change
            {
                Some((o.observed_unix_seconds, index, h.clone()))
            } else {
                None
            }
        })
        .max_by_key(|(t, i, _)| (*t, *i))
        .map(|(_, _, h)| h);
    let head = match head {
        Some(h) => h,
        // The admission anchor counts as the head until the first
        // refresh records a `ChangeHead` for the adopted change (#382).
        None => match work.change_binding.as_ref().map(|b| b.head.clone()) {
            Some(h) => h,
            None => {
                let mut newest_seq: Option<EventSequence> = None;
                let mut newest_head: Option<CommitRevision> = None;
                for arm in tx.arms_for_change(&change.repository, change.change_request.as_str())? {
                    if arm.state == crate::arm::ArmState::Armed
                        && newest_seq.is_none_or(|s| arm.recorded_seq >= s)
                    {
                        newest_seq = Some(arm.recorded_seq);
                        newest_head = Some(
                            arm.resolved_head
                                .clone()
                                .unwrap_or_else(|| arm.event_head.clone()),
                        );
                    }
                }
                match newest_head {
                    Some(h) => h,
                    None => return Ok(None),
                }
            }
        },
    };
    // Latest target-branch revision, so a target-only move changes the
    // diff target without any head change. An adopted binding falls
    // back to the host-read revision recorded at bind time.
    let target_revision = timeline_observations
        .iter()
        .enumerate()
        .filter_map(|(index, o)| {
            if let ObservationFact::BranchState {
                repository,
                branch,
                state: BranchState::At { revision },
            } = &o.fact
                && repository == &work.binding.repository
                && branch == &target_branch
            {
                return Some((o.observed_unix_seconds, index, revision.clone()));
            }
            None
        })
        .max_by_key(|(t, i, _)| (*t, *i))
        .map(|(_, _, r)| r)
        .or(binding_target_revision);
    Ok(Some(DiffTarget {
        change,
        head,
        base: None,
        target_revision,
    }))
}

/// Classification of the durable decision that opens a bounded wait for
/// a target-branch revision observation.
const TARGET_OBSERVATION_WAIT: &str = "target_observation_wait";
const TARGET_OBSERVATION_RESOLVED: &str = "target_observation_resolved";
const TARGET_OBSERVATION_TIMEOUT: &str = "target_observation_timeout";
const TARGET_OBSERVATION_SUPERSEDED: &str = "target_observation_superseded";
const REVIEW_REASSESSMENT_REFUNDED: &str = "review_target_moved_reassessment_refunded";

/// What `settle_target_observation_wait` decided for one Execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TargetObservationWaitOutcome {
    /// The Execution is not waiting for a target-branch observation.
    NotApplicable,
    /// The wait is still open and within its deadline.
    Pending,
    /// The wait was resolved, escalated, or the admitting pass handled it.
    Handled,
}

/// The active target-observation wait deadline for an Execution, derived
/// from the newest target-observation decision row. `None` when the newest
/// row resolved, timed out, or never existed. A malformed deadline fails
/// closed to an already-expired instant so a corrupt row can never extend
/// the wait unboundedly.
fn active_target_observation_wait(
    tx: &dyn ReadView,
    work_id: &WorkId,
    execution_id: &ExecutionId,
) -> Result<Option<(i64, RecoveryDecision)>, StoreError> {
    let mut latest: Option<RecoveryDecision> = None;
    for decision in tx.recovery_decisions(work_id)? {
        if decision.execution_id.as_ref() == Some(execution_id)
            && matches!(
                decision.classification.as_str(),
                TARGET_OBSERVATION_WAIT
                    | TARGET_OBSERVATION_RESOLVED
                    | TARGET_OBSERVATION_TIMEOUT
                    | TARGET_OBSERVATION_SUPERSEDED
            )
        {
            latest = Some(decision);
        }
    }
    match latest {
        Some(decision) if decision.classification == TARGET_OBSERVATION_WAIT => {
            let deadline = decision
                .signature
                .as_deref()
                .and_then(|signature| serde_json::from_str::<serde_json::Value>(signature).ok())
                .and_then(|value| value.get("deadline_unix_seconds").and_then(|v| v.as_i64()))
                .unwrap_or(i64::MIN);
            Ok(Some((deadline, decision)))
        }
        _ => Ok(None),
    }
}

/// Record the bounded wait decision when none is active yet. Re-delivered
/// notices never extend an in-flight wait: the first recorded deadline
/// governs the episode until it resolves or times out.
fn ensure_target_observation_wait(
    tx: &mut dyn TxView,
    work: &Work,
    execution: &Execution,
    branch: &str,
    opened_by_request: Option<&str>,
    detail: &str,
    now_unix_seconds: i64,
) -> Result<i64, StoreError> {
    if let Some((deadline, _)) = active_target_observation_wait(tx, &work.id, &execution.id)? {
        return Ok(deadline);
    }
    let deadline = now_unix_seconds
        .saturating_add(bounded_seconds(work.policy.target_observation_wait_seconds));
    let usage = tx
        .work_usage(&work.id)?
        .unwrap_or_else(|| WorkUsage::new(&work.id));
    let seq = tx.alloc_seq()?;
    tx.apply(&Effect::InsertRecoveryDecision {
        decision: RecoveryDecision {
            id: new_id("rd"),
            work_id: work.id.clone(),
            execution_id: Some(execution.id.clone()),
            classification: TARGET_OBSERVATION_WAIT.into(),
            signature: Some(
                serde_json::json!({
                    "deadline_unix_seconds": deadline,
                    "branch": branch,
                    "role": "review",
                    "request_id": opened_by_request,
                })
                .to_string(),
            ),
            prerequisites: vec![],
            detail: detail.into(),
            usage_after: serde_json::to_value(&usage).unwrap_or_default(),
            seq,
        },
    })?;
    Ok(deadline)
}

/// Mark an active target-observation wait resolved once the Review was
/// admitted against the observed revision. Does nothing when no wait is
/// active so ordinary Review admissions record no extra decision.
fn record_target_observation_resolved(
    tx: &mut dyn TxView,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    detail: &str,
) -> Result<(), StoreError> {
    if active_target_observation_wait(tx, work_id, execution_id)?.is_none() {
        return Ok(());
    }
    let usage = tx
        .work_usage(work_id)?
        .unwrap_or_else(|| WorkUsage::new(work_id));
    let seq = tx.alloc_seq()?;
    tx.apply(&Effect::InsertRecoveryDecision {
        decision: RecoveryDecision {
            id: new_id("rd"),
            work_id: work_id.clone(),
            execution_id: Some(execution_id.clone()),
            classification: TARGET_OBSERVATION_RESOLVED.into(),
            signature: None,
            prerequisites: vec![],
            detail: detail.into(),
            usage_after: serde_json::to_value(&usage).unwrap_or_default(),
            seq,
        },
    })?;
    Ok(())
}

/// Close an active target-observation wait when another continuation
/// (conflict repair, release judgment) requeues the Execution away from
/// it, so a later wait episode cannot inherit the old deadline or opener
/// request binding.
fn supersede_target_observation_wait(
    tx: &mut dyn TxView,
    work_id: &WorkId,
    execution: &Execution,
    detail: &str,
) -> Result<(), StoreError> {
    if active_target_observation_wait(tx, work_id, &execution.id)?.is_none() {
        return Ok(());
    }
    let usage = tx
        .work_usage(work_id)?
        .unwrap_or_else(|| WorkUsage::new(work_id));
    let seq = tx.alloc_seq()?;
    tx.apply(&Effect::InsertRecoveryDecision {
        decision: RecoveryDecision {
            id: new_id("rd"),
            work_id: work_id.clone(),
            execution_id: Some(execution.id.clone()),
            classification: TARGET_OBSERVATION_SUPERSEDED.into(),
            signature: None,
            prerequisites: vec![],
            detail: detail.into(),
            usage_after: serde_json::to_value(&usage).unwrap_or_default(),
            seq,
        },
    })?;
    Ok(())
}

/// Bind the armed ReviewArm that recorded a durably built Review request
/// to the exact `(change, head)` wire target that request body carries.
/// An accepted head can move between arming and request consumption —
/// the review-arm successor path deliberately dispatches on the moved
/// target (#912) — so coverage classification and launch-signal
/// correlation must follow the wire target, never the stale arm head.
/// Only an arm that already records this request id is rebound: a
/// paused-dispatch arm (`armed_request_id: None`) keeps its documented
/// request-less continuation semantics, and older arms keep theirs.
pub fn bind_armed_review_request_target(
    tx: &mut dyn TxView,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    request_id: &str,
    wire_target: &crate::worker_v2::DiffTarget,
) -> Result<(), StoreError> {
    let Some(work) = tx.work(work_id)? else {
        return Ok(());
    };
    let target_change = ChangeRequestRef {
        repository: work.binding.repository.clone(),
        change_request: ChangeRequestId::new(wire_target.change.clone()).map_err(|detail| {
            StoreError::Internal {
                detail: format!("review wire target change: {detail}"),
            }
        })?,
        display_number: None,
    };
    let target_head =
        CommitRevision::new(work.binding.repository.clone(), wire_target.head.clone()).map_err(
            |detail| StoreError::Internal {
                detail: format!("review wire target head: {detail}"),
            },
        )?;
    let claimed = tx.arms_for_work(work_id)?.iter().any(|arm| {
        arm.state == crate::arm::ArmState::Armed
            && arm.change == target_change
            && arm.armed_execution_id.as_ref() == Some(execution_id)
            && arm.armed_request_id.as_deref() == Some(request_id)
    });
    if !claimed {
        return Ok(());
    }
    rebind_armed_review_request(
        tx,
        work_id,
        execution_id,
        request_id,
        request_id,
        &target_change,
        &target_head,
    )
}

/// Rebind armed review arms on the Execution to the freshly admitted
/// Review request, so coverage and launch-signal correlation follow the
/// live request instead of the refused request id that armed the arm
/// originally.
fn rebind_armed_review_request(
    tx: &mut dyn TxView,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    opened_by_request: &str,
    request_id: &str,
    target_change: &ChangeRequestRef,
    target_head: &CommitRevision,
) -> Result<(), StoreError> {
    let arms = tx.arms_for_work(work_id)?;
    let has_opener = arms.iter().any(|arm| {
        arm.state == crate::arm::ArmState::Armed
            && arm.change == *target_change
            && arm.armed_execution_id.as_ref() == Some(execution_id)
            && arm.armed_request_id.as_deref() == Some(opened_by_request)
    });
    for mut arm in arms {
        let owns_wait = arm.armed_request_id.as_deref() == Some(opened_by_request)
            || (!has_opener && arm.armed_request_id.is_none());
        if arm.state == crate::arm::ArmState::Armed
            && arm.change == *target_change
            && arm.armed_execution_id.as_ref() == Some(execution_id)
            && owns_wait
            && (arm.armed_request_id.as_deref() != Some(request_id)
                || arm.resolved_head.as_ref() != Some(target_head))
        {
            let expected_seq = arm.recorded_seq;
            arm.recorded_seq = tx.alloc_seq()?;
            arm.armed_request_id = Some(request_id.to_string());
            // The wait may have spanned a head move: the fresh Review
            // request binds the current target head, so the arm's
            // resolved head moves with it and the old head is no
            // longer covered by it.
            arm.resolved_head = Some(target_head.clone());
            tx.apply(&Effect::UpsertReviewArm { arm, expected_seq })?;
        }
    }
    Ok(())
}

/// Resolve or expire one waiting Review whose target-branch revision was
/// unobserved at dispatch. A fresh `BranchState::At` observation makes
/// `current_target` carry a revision and releases the Review through the
/// ordinary admission seam; until then the wait stays `waiting` with its
/// deadline, and expiry pauses for an operator decision.
fn settle_target_observation_wait(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    execution: &Execution,
    now_unix_seconds: i64,
) -> Result<TargetObservationWaitOutcome, StoreError> {
    if execution.state != ExecutionState::Waiting
        || execution.waiting_reason != Some(WaitingReason::TargetObservation)
    {
        return Ok(TargetObservationWaitOutcome::NotApplicable);
    }
    let Some(work) = tx.work(&execution.work_id)? else {
        return Ok(TargetObservationWaitOutcome::NotApplicable);
    };
    // A durably cancelled Work's legacy nonterminal Execution owes no
    // target-observation expiry: no timeout pause, terminal failure, or
    // revived operator Attention on a cancelled Work (#910).
    if work.terminal_intent.is_some() {
        return Ok(TargetObservationWaitOutcome::NotApplicable);
    }
    let branch = resolve_target_branch_source(tx, &work)?
        .map(|source| source.target_branch)
        .unwrap_or_default();
    let active = active_target_observation_wait(tx, &work.id, &execution.id)?;
    let wait_operator_authorized = match active.as_ref() {
        Some((_, decision)) => {
            target_observation_wait_operator_authorized(tx, &execution.id, decision)?
        }
        None => false,
    };
    if current_target(tx, &work.id)?.is_some_and(|target| target.target_revision.is_some())
        && active
            .as_ref()
            .is_none_or(|(deadline, _)| now_unix_seconds < *deadline)
    {
        admit_queued_role_with_review_credit(
            tx,
            config,
            &execution.id,
            InvocationRole::Review,
            false,
            wait_operator_authorized,
            now_unix_seconds,
        )?;
        let still_waiting = tx.execution(&execution.id)?.is_some_and(|execution| {
            execution.state == ExecutionState::Waiting
                && execution.waiting_reason == Some(WaitingReason::TargetObservation)
        });
        return Ok(if still_waiting {
            TargetObservationWaitOutcome::Pending
        } else {
            TargetObservationWaitOutcome::Handled
        });
    }
    let Some((deadline, _)) = active else {
        ensure_target_observation_wait(
            tx,
            &work,
            execution,
            &branch,
            None,
            &format!("review dispatch awaits the target-branch revision of {branch}"),
            now_unix_seconds,
        )?;
        return Ok(TargetObservationWaitOutcome::Pending);
    };
    if now_unix_seconds < deadline {
        return Ok(TargetObservationWaitOutcome::Pending);
    }
    // Terminal budget gates precede the operator handoff (the same
    // budget-gate-first ordering admission and the sweep apply): a
    // spent bound settles terminally instead of pausing an operator.
    // Apply the same effective-ledger relaxation as admission: a
    // credited target-move reassessment retains the stale round's
    // `review_rounds_used` charge, so the raw counter at the bound must
    // not terminally fail the expired wait. The wait's preserved
    // operator authorization carries the same credit.
    let review_credit = execution.review_rounds_used > 0
        && (wait_operator_authorized
            || review_target_move_reassessment_context(tx, &work, execution, false)?.is_some());
    let budget_limit = admission_budget_limit(execution, &InvocationRole::Review, review_credit);
    if let Some(limit) = budget_limit {
        if defer_terminal_while_outstanding(tx, &work.id, &execution.id, limit.terminal_code())? {
            return Ok(TargetObservationWaitOutcome::Pending);
        }
        fail_terminal(
            tx,
            execution,
            limit.terminal_code(),
            &limit.detail(),
            now_unix_seconds,
        )?;
        return Ok(TargetObservationWaitOutcome::Handled);
    }
    if execution.runtime_spent(now_unix_seconds) {
        let limit = BudgetLimit::Runtime;
        if defer_terminal_while_outstanding(tx, &work.id, &execution.id, limit.terminal_code())? {
            return Ok(TargetObservationWaitOutcome::Pending);
        }
        fail_terminal(
            tx,
            execution,
            limit.terminal_code(),
            &limit.detail(),
            now_unix_seconds,
        )?;
        return Ok(TargetObservationWaitOutcome::Handled);
    }
    {
        let usage = tx
            .work_usage(&work.id)?
            .unwrap_or_else(|| WorkUsage::new(&work.id));
        if automatic_seconds_used(&usage, now_unix_seconds)
            .is_some_and(|automatic| automatic > work.policy.automatic_time_limit_seconds)
        {
            if defer_terminal_while_outstanding(
                tx,
                &work.id,
                &execution.id,
                "automatic_time_exhausted",
            )? {
                return Ok(TargetObservationWaitOutcome::Pending);
            }
            fail_terminal(
                tx,
                execution,
                "automatic_time_exhausted",
                "Work-wide automatic time limit reached",
                now_unix_seconds,
            )?;
            return Ok(TargetObservationWaitOutcome::Handled);
        }
    }
    let detail = format!(
        "review dispatch waited for the target-branch revision of {branch} but no \
         timely branch_state observation arrived within {} seconds; the \
         target-observation deadline elapsed and an operator decision is required",
        work.policy.target_observation_wait_seconds
    );
    pause_for_repair_continuation(
        tx,
        execution,
        TARGET_OBSERVATION_TIMEOUT,
        &detail,
        vec![RepairPrerequisite::OperatorDecision],
        Some(RepairContinuation {
            role: Some(InvocationRole::Review),
            decision_signature: None,
            record_decision: true,
            preserve_waiting: false,
        }),
        now_unix_seconds,
    )?;
    tx.apply(&Effect::ClearDeferral {
        execution_id: execution.id.clone(),
    })?;
    if let Some(mut current) = tx.execution(&execution.id)? {
        if current.state == ExecutionState::Stopping
            && current.waiting_reason == Some(WaitingReason::TargetObservation)
        {
            current.waiting_reason = None;
            tx.apply(&Effect::UpdateExecution {
                execution: current.clone(),
                expected_state: ExecutionState::Stopping,
            })?;
        }
        if current.state == ExecutionState::Stopping
            && !tx
                .invocations_for_execution(&execution.id)?
                .iter()
                .any(|invocation| invocation.state.is_unresolved_writer())
        {
            settle_after_writer_gone(tx, config, &current, now_unix_seconds)?;
        }
    }
    Ok(TargetObservationWaitOutcome::Handled)
}

/// The latest sealed round binding this exact diff target, if any.
/// Rounds are immutable per-target evidence: an out-of-order review for
/// a superseded target is recorded, but it never masks the current
/// target's evidence surface.
pub fn latest_round_for_target(
    tx: &dyn ReadView,
    work_id: &WorkId,
    target: &DiffTarget,
) -> Result<Option<ReviewRound>, StoreError> {
    Ok(tx
        .rounds_for_work(work_id)?
        .into_iter()
        .rfind(|r| &r.target == target))
}

/// The cross-round convergence context the judgment surface carries
/// (#770): where `round` sits in the Work's review/fix loop — its
/// 1-based ordinal against the sealed-round count, per-round and
/// cumulative finding counts, which of its finding keys earlier sealed
/// rounds already carried, the review-round and fix accounts' usage
/// against their recorded bounds, and every head the rounds covered.
/// Derived read-only decision support: computing it mints no gate and
/// changes no disposition semantics.
pub fn review_convergence(
    tx: &dyn ReadView,
    work: &Work,
    round: &ReviewRound,
) -> Result<ReviewConvergence, StoreError> {
    let rounds = tx.rounds_for_work(&work.id)?;
    let mut findings_per_round = Vec::with_capacity(rounds.len());
    let mut cumulative_findings = 0u64;
    let mut prior_keys: BTreeSet<String> = BTreeSet::new();
    let mut heads_reviewed: Vec<CommitRevision> = Vec::new();
    let mut round_ordinal = 0u64;
    let mut new_finding_keys = Vec::new();
    let mut recurring_finding_keys = Vec::new();
    for (index, sealed) in rounds.iter().enumerate() {
        let occurrences = tx.occurrences(&sealed.id)?;
        findings_per_round.push(occurrences.len() as u64);
        cumulative_findings += occurrences.len() as u64;
        if !heads_reviewed.contains(&sealed.target.head) {
            heads_reviewed.push(sealed.target.head.clone());
        }
        if sealed.id == round.id {
            round_ordinal = index as u64 + 1;
            let keys: BTreeSet<String> = occurrences.iter().map(|o| o.source_key.clone()).collect();
            new_finding_keys = keys.difference(&prior_keys).cloned().collect();
            recurring_finding_keys = keys.intersection(&prior_keys).cloned().collect();
        }
        prior_keys.extend(occurrences.iter().map(|o| o.source_key.clone()));
    }
    // The Work's attention-carrying Execution owns the round budget —
    // the same row the pause gate and the projections read, including
    // the durable Work terminal-intent authority `current_execution`
    // applies (#910).
    let execution = crate::projection::current_execution(tx, &work.id)?;
    let (review_rounds_used, max_review_rounds) = match &execution {
        Some(e) => (Some(e.review_rounds_used), Some(e.budget.max_review_rounds)),
        None => (None, None),
    };
    let fix_invocations_used = tx
        .work_usage(&work.id)?
        .map(|u| u.fix_invocations_used)
        .unwrap_or(0);
    Ok(ReviewConvergence {
        round_ordinal,
        sealed_rounds: rounds.len() as u64,
        findings_per_round,
        cumulative_findings,
        new_finding_keys,
        recurring_finding_keys,
        review_rounds_used,
        max_review_rounds,
        fix_invocations_used,
        max_fix_invocations: work.policy.max_fix_invocations,
        heads_reviewed,
    })
}

/// The latest complete sealed round for the same change and head under a
/// different target revision — the target-branch-only move case (#860).
/// A target move invalidates the prior review by design; the stalled
/// round is still the same-head evidence whose undispositioned findings
/// must reach the disposition gate and whose clean reseal owes a fresh
/// review bound to the current target.
pub(crate) fn latest_complete_round_for_moved_target(
    tx: &dyn ReadView,
    work_id: &WorkId,
    target: &DiffTarget,
) -> Result<Option<ReviewRound>, StoreError> {
    Ok(tx.rounds_for_work(work_id)?.into_iter().rev().find(|r| {
        r.target.change == target.change
            && r.target.head == target.head
            && r.target != *target
            && r.completeness == "complete"
    }))
}

type Verdict = Result<(CommandDecision, Vec<Effect>), StoreError>;

fn decide(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    req: &CommandRequest,
    now_unix_seconds: i64,
) -> Verdict {
    match &req.body {
        CommandBody::Submit {
            intent,
            sources,
            constraints,
            verification_argv,
            verification_writable_paths,
        } => decide_submit(
            tx,
            config,
            req,
            intent,
            sources,
            constraints,
            verification_argv,
            verification_writable_paths,
        ),
        CommandBody::Adopt {
            intent,
            sources,
            constraints,
            verification_argv,
            verification_writable_paths,
            invariant_set,
            binding,
        } => decide_adopt(
            tx,
            config,
            req,
            intent,
            sources,
            constraints,
            verification_argv,
            verification_writable_paths,
            invariant_set.as_deref(),
            binding,
            now_unix_seconds,
        ),
        CommandBody::ClaimResources {
            resources,
            ttl_seconds,
        } => decide_claim(tx, req, resources, *ttl_seconds, now_unix_seconds),
        CommandBody::ReleaseResources { resources } => decide_release(tx, req, resources),
        CommandBody::Retry {
            work_id,
            expected_work_version,
            expected_execution_id,
        } => decide_retry(
            tx,
            config,
            work_id,
            *expected_work_version,
            expected_execution_id,
            now_unix_seconds,
        ),
        CommandBody::Resume {
            work_id,
            expected_work_version,
            execution_id,
            note,
            override_invariant,
            rationale,
        } => decide_resume(
            tx,
            req,
            work_id,
            *expected_work_version,
            execution_id,
            note.as_deref(),
            override_invariant.as_deref(),
            rationale.as_deref(),
            now_unix_seconds,
        ),
        CommandBody::ExtendBudget {
            work_id,
            expected_work_version,
            additional_seconds,
            rationale,
        } => decide_extend_budget(
            tx,
            req,
            work_id,
            *expected_work_version,
            *additional_seconds,
            rationale,
            now_unix_seconds,
        ),
        CommandBody::ExtendFixBudget {
            work_id,
            expected_work_version,
            additional_invocations,
            rationale,
        } => decide_extend_fix_budget(
            tx,
            req,
            work_id,
            *expected_work_version,
            *additional_invocations,
            rationale,
        ),
        CommandBody::ExtendTransportBudget {
            work_id,
            expected_work_version,
            additional_retries,
            rationale,
        } => decide_extend_transport_budget(
            tx,
            req,
            work_id,
            *expected_work_version,
            *additional_retries,
            rationale,
        ),
        CommandBody::Cancel {
            work_id,
            expected_work_version,
            execution_id,
        } => decide_cancel(
            tx,
            work_id,
            *expected_work_version,
            execution_id.as_ref(),
            now_unix_seconds,
        ),
        CommandBody::Acknowledge {
            work_id,
            expected_work_version,
            attention_id,
        } => decide_acknowledge(
            tx,
            req,
            work_id.as_ref(),
            *expected_work_version,
            attention_id,
            now_unix_seconds,
        ),
        CommandBody::AcknowledgeMany {
            work_id,
            expected_work_version,
            reason,
        } => decide_acknowledge_many(
            tx,
            req,
            work_id.as_ref(),
            *expected_work_version,
            reason.as_deref(),
            now_unix_seconds,
        ),
        CommandBody::JudgeFindings {
            work_id,
            expected_work_version,
            expected_head,
            decisions,
        } => decide_judge(
            tx,
            req,
            work_id,
            *expected_work_version,
            expected_head,
            decisions,
        ),
        CommandBody::ReleaseJudgment {
            work_id,
            expected_work_version,
            expected_head,
        } => decide_release_judgment(
            tx,
            work_id,
            *expected_work_version,
            expected_head,
            now_unix_seconds,
        ),
    }
}

#[allow(clippy::too_many_arguments)]
fn decide_submit(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    req: &CommandRequest,
    intent: &str,
    sources: &[SourceSnapshot],
    constraints: &[String],
    verification_argv: &[Vec<String>],
    verification_writable_paths: &[String],
) -> Verdict {
    if let Some(decision) = invariant_set_config_gate(tx, config) {
        return Ok((decision, vec![]));
    }
    // Host-instance identity is canonicalized once, at admission, before
    // any claim check or spec binding: the selector path derives source
    // repositories from profile endpoints (`https://api.github.com`)
    // while manual submission binds the installation's host instance
    // (`github.com`), and adapters may hand in either spelling. Without
    // a single canonical form here, one real Issue exists under two
    // identities and claims, dedupe, and the source gate diverge.
    // Claims and membership persisted before this canonicalization keep
    // their original spelling; the store's claim and owner reads apply
    // the same canonical form, so an upgraded store enforces the same
    // one-Issue-one-claim rule.
    let canonical_sources: Vec<SourceSnapshot> = sources
        .iter()
        .map(|s| {
            let mut s = s.clone();
            let canonical = canonical_host_instance(s.issue.repository.host.as_str());
            if !canonical.is_empty() {
                s.issue.repository.host = HostInstanceId::trusted(canonical);
            }
            s
        })
        .collect();
    let sources = &canonical_sources[..];
    // Capability guard: the binding's required set must be declared as
    // supported by this installation. An undeclared capability can never
    // silently authorize an effect later.
    let required = required_capabilities(sources);
    let missing: Vec<HostCapability> = required
        .iter()
        .filter(|c| !config.declared_capabilities.contains(*c))
        .copied()
        .collect();
    if !missing.is_empty() {
        return Ok((
            rejected(
                tx,
                RejectionCode::UnsupportedCapability,
                None,
                missing.iter().map(|c| c.name().to_string()).collect(),
            )?,
            vec![],
        ));
    }
    // A source issue already claimed by live Work is a conflict — the
    // overlap rule that keeps one owner per issue. The claim row is a
    // marker that is re-checked against the claimant's live state
    // (#326): a row whose owner holds no non-terminal Execution is
    // released, never trusted — a dead Work's leftover cannot refuse.
    // A live claim names every claimed member of the group and the
    // holder's current Execution state, so a parked holder is told
    // apart from live contention, and the refusal is a re-checkable
    // condition — never a replayable decision.
    let mut claimed: Vec<String> = Vec::new();
    let mut claimed_by: Option<WorkId> = None;
    for s in sources {
        if let Some((owner, state)) = live_issue_claim(tx, &s.issue)? {
            claimed_by.get_or_insert(owner.clone());
            claimed.push(format!(
                "issue {} already claimed by {} (execution {})",
                s.issue,
                owner.0,
                execution_state_name(&state)
            ));
        }
    }
    if !claimed.is_empty() {
        return Ok((
            rejected_transient(tx, RejectionCode::Ineligible, claimed_by, claimed),
            vec![],
        ));
    }
    // Source issue membership must be unique within the submission.
    let seen: BTreeSet<&IssueRef> = sources.iter().map(|s| &s.issue).collect();
    if seen.len() != sources.len() {
        return Ok((
            rejected(
                tx,
                RejectionCode::InvalidRequest,
                None,
                vec!["duplicate source issue".into()],
            )?,
            vec![],
        ));
    }

    // The installation-wide pending-queue limit is enforced here, inside
    // the same transaction that inserts the Work, its queued Execution,
    // and the issue claims — never as a pre-check two concurrent
    // submitters could both pass. Manual and selector submits share
    // this path; the effective limit is the active settings record's,
    // or the documented default when no record exists. A grouped
    // proposal is one submit and so consumes exactly one position.
    let pending_limit = tx
        .intake_settings()?
        .map(|s| s.pending_queue_limit)
        .unwrap_or(DEFAULT_PENDING_QUEUE_LIMIT);
    let pending = tx.pending_queue_count()?;
    if pending >= u64::from(pending_limit) {
        return Ok((
            rejected_transient(
                tx,
                RejectionCode::CapacityExhausted,
                None,
                vec![format!(
                    "pending queue limit {pending_limit} reached: \
                     {pending} queued Works hold every position"
                )],
            ),
            vec![],
        ));
    }

    let binding = HostBinding::new(
        config.host.adapter.clone(),
        config.host.repository.clone(),
        config.host.contract_version,
        required,
        config.host.actors.clone(),
    )
    .map_err(|e| StoreError::Internal { detail: e })?;

    admit_work(
        tx,
        config,
        req,
        intent,
        sources,
        constraints,
        verification_argv,
        verification_writable_paths,
        binding,
        None,
        None,
        config.invariant_set.clone(),
    )
}

/// Whether a live lane Work is durably attributed to `change` through
/// its recorded host-action intents/effects or `ChangeHead` observation
/// — the same attribution directions the read side uses for polling.
/// `adopt` consults this so a cancelled Work whose writer stop is still
/// in flight remains the change's live owner even before the arm gate
/// has written a `change_bindings` row (#910).
pub(crate) fn attributed_changes_for_work(
    tx: &dyn ReadView,
    work_id: &WorkId,
) -> Result<Vec<ChangeRequestRef>, StoreError> {
    let mut changes: Vec<ChangeRequestRef> = Vec::new();
    let mut note = |change: &ChangeRequestRef| {
        if !changes.iter().any(|c| c == change) {
            changes.push(change.clone());
        }
    };
    for intent in tx.action_intents()? {
        if intent.work_id != *work_id {
            continue;
        }
        match &intent.action {
            HostAction::UpdateChangeRequest { change, .. }
            | HostAction::PostComment { change, .. }
            | HostAction::UpsertComment { change, .. }
            | HostAction::PublishReviewFeedback { change, .. }
            | HostAction::ReplyToThread { change, .. }
            | HostAction::ResolveThread { change, .. }
            | HostAction::OutdateReviewFinding { change, .. }
            | HostAction::MarkReady { change, .. } => note(change),
            _ => {}
        }
        for effect in &intent.effects {
            match effect {
                NormalizedEffectFact::ChangeOpened { change, .. }
                | NormalizedEffectFact::MetadataUpdated { change, .. }
                | NormalizedEffectFact::CommentPosted { change, .. }
                | NormalizedEffectFact::ReviewPublished { change, .. }
                | NormalizedEffectFact::ReplyPosted { change, .. }
                | NormalizedEffectFact::ThreadResolved { change, .. }
                | NormalizedEffectFact::ReadyObserved { change, .. } => note(change),
                _ => {}
            }
        }
    }
    for observation in tx.observations_for_work(work_id)? {
        if let ObservationFact::ChangeHead { change, .. } = &observation.fact {
            note(change);
        }
    }
    Ok(changes)
}

fn work_attributed_to_change(
    tx: &dyn ReadView,
    work_id: &WorkId,
    change: &ChangeRequestRef,
) -> Result<bool, StoreError> {
    Ok(attributed_changes_for_work(tx, work_id)?
        .iter()
        .any(|c| c == change))
}

/// A branch name an `adopt` binding can carry: bounded, free of control
/// characters, and never a ref path the store would have to interpret
/// (`refs/…`, `@{…}`, `..`, or leading/trailing separators). Anything
/// else is `invalid_request` — non-exact refs are rejected at admission
/// and documented for manual intervention (#382).
fn valid_adopt_branch(branch: &str) -> bool {
    !branch.is_empty()
        && branch.len() <= 512
        && !branch
            .chars()
            .any(|c| c.is_control() || " ~^:?*[{".contains(c))
        && !branch.contains("..")
        && !branch.contains("@{")
        && !branch.starts_with(['-', '/', '.'])
        && !branch.ends_with(['/', '.'])
        && !branch.starts_with("refs/")
}

/// The binding pins exact commit objects: a symbolic name or a short
/// id is not an exact object and is refused at admission rather than
/// left for a later dispatch to reject (#382). `CommitRevision` itself
/// stays grammar-agnostic — non-git worlds legitimately carry other
/// object ids — so the 40-hex rule lives at this admission seam.
fn exact_commit_object(object: &str) -> bool {
    object.len() == 40
        && object
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// `adopt`: admit an already-open change request into bounded
/// review/fix convergence (#382). The command carries the same spec
/// fields `submit` carries plus the exact binding — change identity,
/// head/target branches, and the head/base pair the review/fix diff
/// compares against. Validation beyond `submit`'s is the whole point of
/// the command: a fork head, a non-exact ref, a second adoption of the
/// same change, or a recorded head observation that disagrees with the
/// bound head all reject here rather than producing a Work that can
/// never converge.
#[allow(clippy::too_many_arguments)]
fn decide_adopt(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    req: &CommandRequest,
    intent: &str,
    sources: &[SourceSnapshot],
    constraints: &[String],
    verification_argv: &[Vec<String>],
    verification_writable_paths: &[String],
    invariant_set: Option<&str>,
    adopt: &AdoptBinding,
    now_unix_seconds: i64,
) -> Verdict {
    let AdoptBinding {
        change,
        source_branch,
        target_branch,
        head,
        base,
    } = adopt;
    if let Some(decision) = invariant_set_config_gate(tx, config) {
        return Ok((decision, vec![]));
    }
    // The immutable spec is as mandatory as the binding: an adopted
    // Work reviews and fixes toward this goal, so admission without
    // one would converge against nothing.
    if intent.trim().is_empty() {
        return Ok((
            rejected(
                tx,
                RejectionCode::InvalidRequest,
                None,
                vec!["intent must not be empty".into()],
            )?,
            vec![],
        ));
    }
    // The binding is exact: change, head, and base must all live in the
    // bound repository. A head that resolves outside it is a fork PR —
    // unsupported shape, rejected at admission for manual intervention
    // rather than converged against objects this installation cannot
    // write.
    for (kind, repository) in [
        ("change", &change.repository),
        ("head", &head.repository),
        ("base", &base.repository),
    ] {
        if repository != &config.host.repository {
            return Ok((
                rejected(
                    tx,
                    RejectionCode::Ineligible,
                    None,
                    vec![format!(
                        "{kind} repository {repository} is not the bound repository {}",
                        config.host.repository
                    )],
                )?,
                vec![],
            ));
        }
    }
    if !valid_adopt_branch(source_branch) {
        return Ok((
            rejected(
                tx,
                RejectionCode::InvalidRequest,
                None,
                vec![format!(
                    "source_branch {source_branch:?} is not an exact branch name"
                )],
            )?,
            vec![],
        ));
    }
    if !valid_adopt_branch(target_branch) {
        return Ok((
            rejected(
                tx,
                RejectionCode::InvalidRequest,
                None,
                vec![format!(
                    "target_branch {target_branch:?} is not an exact branch name"
                )],
            )?,
            vec![],
        ));
    }
    if source_branch == target_branch {
        return Ok((
            rejected(
                tx,
                RejectionCode::InvalidRequest,
                None,
                vec!["source_branch and target_branch must differ".into()],
            )?,
            vec![],
        ));
    }
    // An adopted Work's assessed artifact is the adopted-head
    // provenance row — since #664 the supervisor's adopted-head
    // verification drive writes `verification_results` /
    // `verification_runs` for it under the row's own identity, so a
    // spec stamped with proof-bound items admits and verifies like a
    // lane work (#602 Stage B, D-2 lifted). A missing capability or
    // custody failure surfaces through the typed verification
    // dispositions, never a refused admission.
    // The head/base pair pins exact commit objects — the values the
    // review/fix diff compares against. A symbolic name or a short id
    // cannot name "the observed head" and would surface only later as
    // a stuck dispatch; it is an admission refusal instead.
    for (kind, revision) in [("head", head), ("base", base)] {
        if !exact_commit_object(&revision.object) {
            return Ok((
                rejected(
                    tx,
                    RejectionCode::InvalidRequest,
                    None,
                    vec![format!(
                        "{kind} {revision} is not an exact 40-hex commit object"
                    )],
                )?,
                vec![],
            ));
        }
    }
    // One owner per change: a live Work already bound to this change
    // request owns its convergence. `current_work_id` returns the
    // existing owner so the caller can inspect or release it. The
    // bound marker is re-checked against the holder's live state — a
    // live conflict is a re-checkable condition (#326), never a
    // replayable decision: once the bound Work settles the same
    // adoption re-decides fresh.
    // A cancelled Work with a still-nonterminal Execution (an in-flight
    // cancel stop or a legacy successor) is not proven stopped, so it stays
    // a live owner and refuses adoption until its writer settles (#910).
    let live: Vec<WorkId> = tx
        .nonterminal_executions()?
        .iter()
        .map(|e| e.work_id.clone())
        .collect();
    for other in &live {
        let embedded = tx.work(other)?.is_some_and(|work| {
            work.change_binding
                .as_ref()
                .is_some_and(|b| b.change == *change)
        });
        if embedded || work_attributed_to_change(tx, other, change)? {
            return Ok((
                rejected_transient(
                    tx,
                    RejectionCode::Ineligible,
                    Some(other.clone()),
                    vec![format!(
                        "change request {} already bound to {}",
                        change.change_request, other.0
                    )],
                ),
                vec![],
            ));
        }
    }
    // The durable `change_bindings` row carries the same one-owner
    // contract on the arm side (#599): it can name a lane or
    // review-arm Work the `change_binding` column never carries, so a
    // live bound Work refuses adoption the same way — the same
    // re-checkable condition, never a durable refusal. A row naming a
    // terminal Work does not refuse — the acceptance commit re-binds
    // the row to the admitted Work below.
    let bound_row = tx.change_binding(&change.repository, change.change_request.as_str())?;
    if let Some(existing) = &bound_row
        && live.contains(&existing.work_id)
    {
        return Ok((
            rejected_transient(
                tx,
                RejectionCode::Ineligible,
                Some(existing.work_id.clone()),
                vec![format!(
                    "change request {} already bound to {}",
                    change.change_request, existing.work_id.0
                )],
            ),
            vec![],
        ));
    }
    // Recorded observation may disagree with the bound head: a
    // `ChangeHead` fact already on file for this change names the head
    // the coordinator last saw. Admission binds the operator's exact
    // head only when no newer observation contradicts it — a moved
    // head is `stale_head`, not a silently adopted lie. Absence of any
    // observation is not disagreement: the first refresh records it.
    // The newest position is ordered by observed time with insertion
    // order breaking ties — the same ordering `current_target`
    // derives — so a delayed older observation cannot shadow the head
    // the coordinator actually last saw.
    let recorded_head = tx
        .observations_for_change(change)?
        .iter()
        .enumerate()
        .filter_map(|(index, obs)| {
            if let ObservationFact::ChangeHead {
                change: observed,
                head: observed_head,
            } = &obs.fact
                && observed == change
            {
                Some((obs.observed_unix_seconds, index, observed_head.clone()))
            } else {
                None
            }
        })
        .max_by_key(|(t, i, _)| (*t, *i))
        .map(|(_, _, h)| h);
    if let Some(recorded) = recorded_head
        && &recorded != head
    {
        return Ok((
            rejected(
                tx,
                RejectionCode::StaleHead,
                None,
                vec![format!(
                    "recorded head {recorded} disagrees with bound head {head}"
                )],
            )?,
            vec![],
        ));
    }

    // Sources carry the same canonicalization submit applies.
    let canonical_sources: Vec<SourceSnapshot> = sources
        .iter()
        .map(|s| {
            let mut s = s.clone();
            let canonical = canonical_host_instance(s.issue.repository.host.as_str());
            if !canonical.is_empty() {
                s.issue.repository.host = HostInstanceId::trusted(canonical);
            }
            s
        })
        .collect();
    let sources = &canonical_sources[..];
    // The adopted capability set is submit's minus `change_request`:
    // create — the Work never opens a request, it only pushes and
    // reads the one that exists. An undeclared capability can never
    // silently authorize an effect later.
    let mut required = required_capabilities(sources);
    required.remove(&HostCapability::ChangeRequestCreate);
    let missing: Vec<HostCapability> = required
        .iter()
        .filter(|c| !config.declared_capabilities.contains(*c))
        .copied()
        .collect();
    if !missing.is_empty() {
        return Ok((
            rejected(
                tx,
                RejectionCode::UnsupportedCapability,
                None,
                missing.iter().map(|c| c.name().to_string()).collect(),
            )?,
            vec![],
        ));
    }
    // Same claim liveness re-check submit applies (#326): a claim row
    // whose owner holds no non-terminal Execution is released, never
    // trusted; a live claim refuses the whole group with the holder's
    // current Execution state named per member.
    let mut claimed: Vec<String> = Vec::new();
    let mut claimed_by: Option<WorkId> = None;
    for s in sources {
        if let Some((owner, state)) = live_issue_claim(tx, &s.issue)? {
            claimed_by.get_or_insert(owner.clone());
            claimed.push(format!(
                "issue {} already claimed by {} (execution {})",
                s.issue,
                owner.0,
                execution_state_name(&state)
            ));
        }
    }
    if !claimed.is_empty() {
        return Ok((
            rejected_transient(tx, RejectionCode::Ineligible, claimed_by, claimed),
            vec![],
        ));
    }
    let seen: BTreeSet<&IssueRef> = sources.iter().map(|s| &s.issue).collect();
    if seen.len() != sources.len() {
        return Ok((
            rejected(
                tx,
                RejectionCode::InvalidRequest,
                None,
                vec!["duplicate source issue".into()],
            )?,
            vec![],
        ));
    }

    // The pending-queue limit is enforced inside the same transaction
    // that inserts the Work, exactly as `submit` enforces it.
    let pending_limit = tx
        .intake_settings()?
        .map(|s| s.pending_queue_limit)
        .unwrap_or(DEFAULT_PENDING_QUEUE_LIMIT);
    let pending = tx.pending_queue_count()?;
    if pending >= u64::from(pending_limit) {
        return Ok((
            rejected_transient(
                tx,
                RejectionCode::CapacityExhausted,
                None,
                vec![format!(
                    "pending queue limit {pending_limit} reached: \
                     {pending} queued Works hold every position"
                )],
            ),
            vec![],
        ));
    }

    let host_binding = HostBinding::new(
        config.host.adapter.clone(),
        config.host.repository.clone(),
        config.host.contract_version,
        required,
        config.host.actors.clone(),
    )
    .map_err(|e| StoreError::Internal { detail: e })?;

    let change_binding = ChangeBinding {
        change: change.clone(),
        source_branch: source_branch.to_string(),
        target_branch: target_branch.to_string(),
        head: head.clone(),
        base: base.clone(),
        adopted_by: req.actor.clone(),
        // `admit_work` rebinds this to the seq it allocates for the
        // Work row — the binding names the acceptance position.
        adopted_seq: EventSequence::default(),
    };

    // A named `--invariant-set` id (#688) resolves against the
    // approved registry — the installation default set plus every
    // declared `invariant_sets` entry — and stamps that set onto this
    // Work's spec in place of the default. The flag widens *which*
    // approved set an adoption carries; a proof-bound set selected
    // this way keeps its proof bindings verbatim (#664 made the
    // adopted head a verification subject, so a bound set is
    // provable either way). An id the registry does not carry is a
    // typed refusal at admission — the evidence names the refused id
    // and both recovery paths, never a silent fall-back.
    let spec_invariant_set = match invariant_set {
        None => config.invariant_set.clone(),
        Some(id) => {
            let registry = || {
                config
                    .invariant_set
                    .iter()
                    .chain(config.invariant_sets.iter())
            };
            match registry().find(|set| set.id == id) {
                Some(set) => Some(set.clone()),
                None => {
                    let approved: Vec<&str> = registry().map(|set| set.id.as_str()).collect();
                    let approved = if approved.is_empty() {
                        "none".to_string()
                    } else {
                        approved.join(", ")
                    };
                    return Ok((
                        rejected(
                            tx,
                            RejectionCode::UnsupportedCapability,
                            None,
                            vec![
                                format!(
                                    "invariant set {id:?} is not an approved set of this \
                                     installation (approved: {approved})"
                                ),
                                "adopt --invariant-set <id> names an approved invariant \
                                 set — re-issue with one of the listed ids"
                                    .into(),
                                "alternatively run adopt under an alternate --config whose \
                                 worker_dispatch.invariant_set carries the intended set"
                                    .into(),
                            ],
                        )?,
                        vec![],
                    ));
                }
            }
        }
    };

    // The adopted Work's first Invocation is Review — the change's
    // head already exists and only needs converging, never producing.
    let (decision, mut effects) = admit_work(
        tx,
        config,
        req,
        intent,
        sources,
        constraints,
        verification_argv,
        verification_writable_paths,
        host_binding,
        Some(Box::new(change_binding)),
        Some(InvocationRole::Review),
        spec_invariant_set,
    )?;
    // The `change_bindings` row names the change's live bound work
    // (#599): acceptance re-binds a row left naming a terminal Work to
    // the admitted Work, and writes the row outright when adoption
    // precedes any arm resolution, so `binding.work_id`-keyed arm
    // dispatch and sealed-coverage checks resolve against the live
    // work — never a dead producer. CAS on `recorded_seq` turns a row
    // concurrently advanced past what admission read into a typed
    // conflict; the adopted binding's target/base revisions ride the
    // row exactly as the arm-side adoption records them — `base` is
    // the operator-bound fork point and `target_revision` the
    // freshest arm-recorded host-read of the base branch (the D2
    // adoption records the triggering arm's; the re-bind records the
    // newest arm's for the change). The adoption write replaces the
    // revision columns outright — a value the adoption record does
    // not carry clears rather than inheriting the previous bound
    // Work's.
    if let CommandDecision::Accepted {
        work_id: Some(work_id),
        committed_at: seq,
        ..
    } = &decision
    {
        let target_revision = tx
            .arms_for_change(&change.repository, change.change_request.as_str())?
            .iter()
            .rev()
            .find_map(|arm| arm.target_revision.clone());
        // The binding write and the superseded Work's wait re-check
        // must observe the admitted Work's row, so they apply inside
        // the attempt rather than returning with the pending effects —
        // the row's `work_id` is a foreign key into the `works` row
        // the admission effects land.
        apply_all(tx, &effects)?;
        effects.clear();
        let superseded = bound_row.as_ref().map(|b| b.work_id.clone());
        tx.apply(&Effect::UpsertChangeBinding {
            binding: crate::arm::ChangeBinding {
                repository: change.repository.clone(),
                change_request: change.change_request.as_str().to_string(),
                work_id: work_id.clone(),
                target_branch: Some(target_branch.to_string()),
                base: Some(base.clone()),
                target_revision,
                provenance: crate::arm::BindingProvenance::CliAdopted,
                recorded_seq: *seq,
            },
            expected_seq: bound_row.as_ref().map(|b| b.recorded_seq).unwrap_or(0),
        })?;
        // The re-bound row no longer names the superseded Work, and
        // every embedded adoption record naming the change but a
        // different Work is stale linkage from this commit: with no
        // linkage left their execution-less waits are human-decision
        // waiting — re-check them now so the markers anchor here
        // instead of leaking automatic time until an unrelated
        // transition (#831).
        settle_stale_change_links(tx, change, work_id, superseded, now_unix_seconds)?;
    }
    Ok((decision, effects))
}

/// The shared admission tail for `submit` and `adopt`: the durable spec
/// snapshot, the Work row, the first queued Execution, issue claims,
/// and the accepted decision — everything after the per-command
/// admission validation. `first_role` arms `next_role`; `None` leaves
/// the default `Coding`. `spec_invariant_set` is the approval-bound
/// invariant set the spec stamps — the installation default for
/// `submit`, or the named set `adopt --invariant-set` resolved
/// against the approved registry (#688).
#[allow(clippy::too_many_arguments)]
fn admit_work(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    req: &CommandRequest,
    intent: &str,
    sources: &[SourceSnapshot],
    constraints: &[String],
    verification_argv: &[Vec<String>],
    verification_writable_paths: &[String],
    binding: HostBinding,
    change_binding: Option<Box<ChangeBinding>>,
    first_role: Option<InvocationRole>,
    spec_invariant_set: Option<SpecInvariantSet>,
) -> Verdict {
    // The #672 declaration stamps normalized grammar at admission: an
    // unusable writable-path declaration is `invalid_request` here,
    // never a spec that can only fail at verify time.
    let verification_writable_paths =
        match crate::domain::validate_verification_writable_paths(verification_writable_paths) {
            Ok(paths) if paths.is_empty() => None,
            Ok(paths) => Some(paths),
            Err(message) => {
                return Ok((
                    rejected(tx, RejectionCode::InvalidRequest, None, vec![message])?,
                    vec![],
                ));
            }
        };
    let seq = tx.alloc_seq()?;
    let mut change_binding = change_binding;
    if let Some(binding) = &mut change_binding {
        binding.adopted_seq = seq;
    }
    let spec_payload = SpecPayload {
        intent: intent.to_string(),
        sources: sources.to_vec(),
        constraints: constraints.to_vec(),
        verification_argv: verification_argv.to_vec(),
        verification_writable_paths,
        required_checks: config.required_checks.clone(),
        lanes: config.lanes.clone(),
        invariant_set: spec_invariant_set,
    };
    let payload_json = serde_json::to_value(&spec_payload).map_err(|e| StoreError::Internal {
        detail: format!("spec payload: {e}"),
    })?;
    let spec = SpecSnapshot {
        work_id: WorkId(String::new()),
        revision: 1,
        payload: spec_payload,
        digest: sha256_hex("spec-v1", &canonical_json(&payload_json)),
        approved_by: req.actor.clone(),
        recorded_seq: seq,
    };
    let work = Work {
        id: WorkId(tx.alloc_id("w")?),
        version: 1,
        binding,
        spec: 1,
        approved_spec: 1,
        source_gate: if sources.is_empty() {
            SourceGate::NotApplicable
        } else {
            SourceGate::NeedsCheck
        },
        policy: config.policy.clone(),
        provenance: WorkProvenance::Lane,
        created_seq: seq,
        change_binding,
        terminal_intent: None,
        terminal_intent_seq: None,
    };
    let mut spec = spec;
    spec.work_id = work.id.clone();
    let mut execution = new_execution(
        tx,
        config,
        &work,
        &spec.payload,
        0,
        seq,
        InvocationInput {
            input: serde_json::json!({
                "intent": spec.payload.intent,
                "constraints": spec.payload.constraints,
                "verification_argv": spec.payload.verification_argv,
            }),
            resume: false,
            next_execution_input: None,
            previous_execution_outcome: None,
        },
    )?;
    execution.next_role = first_role;
    let issue_refs = spec
        .payload
        .sources
        .iter()
        .map(|s| WorkIssueRef {
            work_id: work.id.clone(),
            issue: s.issue.clone(),
        })
        .collect();
    let claims: Vec<IssueRef> = spec
        .payload
        .sources
        .iter()
        .map(|s| s.issue.clone())
        .collect();
    let command_id = CommandId(tx.alloc_id("cmd")?);
    Ok((
        CommandDecision::Accepted {
            command_id,
            work_id: Some(work.id.clone()),
            work_version: Some(work.version),
            effect: CommandEffect::WorkCreated {
                execution_id: execution.id.clone(),
            },
            committed_at: seq,
        },
        vec![
            Effect::InsertWork {
                work: work.clone(),
                spec,
                issue_refs,
                claims,
                usage: WorkUsage::new(&work.id),
            },
            Effect::InsertExecution { execution },
        ],
    ))
}

pub(crate) fn new_execution(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    work: &Work,
    spec: &SpecPayload,
    ordinal: u32,
    seq: EventSequence,
    input: InvocationInput,
) -> Result<Execution, StoreError> {
    let _ = spec;
    Ok(Execution {
        id: ExecutionId(tx.alloc_id("e")?),
        work_id: work.id.clone(),
        ordinal,
        state: ExecutionState::Queued,
        waiting_reason: None,
        desired_action: None,
        stop_cause: None,
        terminal_code: None,
        pause_reason: None,
        repair_prerequisites: vec![],
        outcome: None,
        enqueued_seq: seq,
        allowed_effects: config.allowed_effects.clone(),
        input,
        budget: config.budget.clone(),
        invocations_used: 0,
        review_rounds_used: 0,
        started_seq: None,
        started_unix_seconds: None,
        recovery_attempts_used: 0,
        recovery_deadline_unix_seconds: None,
        uncertain_since_unix_seconds: None,
        paused_since_unix_seconds: None,
        paused_seconds_total: 0,
        next_role: None,
        resume_note: None,
        paused_waiting_reason: None,
    })
}

/// An external claim names only `(repository, branch)` pairs; the managed
/// workspace root is reserved for `execution`.
fn external_claimable(res: &WriteResource) -> bool {
    matches!(res, WriteResource::Branch { .. })
}

fn decide_claim(
    tx: &mut dyn TxView,
    req: &CommandRequest,
    resources: &[WriteResource],
    ttl_seconds: u64,
    now_unix_seconds: i64,
) -> Verdict {
    if resources.is_empty() || ttl_seconds == 0 || resources.iter().any(|r| !external_claimable(r))
    {
        return Ok((
            rejected_now(tx, RejectionCode::InvalidRequest, None, vec![]),
            vec![],
        ));
    }
    let holder = ReservationHolder::External {
        actor_id: req.actor.external_id.clone(),
    };
    let expires_at = now_unix_seconds + ttl_seconds as i64;
    let mut effects = Vec::new();
    for res in resources {
        let key = res.key();
        match tx.reservation(&key)? {
            Some(existing) if existing.holder == holder => {
                // Same-actor renewal extends the TTL.
                effects.push(Effect::RenewReservation {
                    resource_key: key,
                    holder: holder.clone(),
                    expires_at_unix_seconds: expires_at,
                });
            }
            Some(existing) if !is_expired(&existing, now_unix_seconds) => {
                return Ok((
                    rejected_now(
                        tx,
                        RejectionCode::ResourceConflict,
                        None,
                        vec![serde_json::to_string(&existing).unwrap_or_default()],
                    ),
                    vec![],
                ));
            }
            Some(expired) => {
                // The expired claim has forfeited exclusion; remove it under
                // its own holder before inserting ours.
                effects.push(Effect::DeleteReservations {
                    resource_keys: vec![key.clone()],
                    holder: expired.holder.clone(),
                });
                effects.push(Effect::InsertReservation {
                    reservation: ResourceReservation {
                        resource_key: key,
                        resource: res.clone(),
                        holder: holder.clone(),
                        expires_at_unix_seconds: Some(expires_at),
                    },
                });
            }
            None => {
                effects.push(Effect::InsertReservation {
                    reservation: ResourceReservation {
                        resource_key: key,
                        resource: res.clone(),
                        holder: holder.clone(),
                        expires_at_unix_seconds: Some(expires_at),
                    },
                });
            }
        }
    }
    let command_id = CommandId(tx.alloc_id("cmd")?);
    let seq = tx.alloc_seq()?;
    Ok((
        CommandDecision::Accepted {
            command_id,
            work_id: None,
            work_version: None,
            effect: CommandEffect::ResourcesClaimed {
                expires_at: Some(expires_at),
            },
            committed_at: seq,
        },
        effects,
    ))
}

fn is_expired(res: &ResourceReservation, now_unix_seconds: i64) -> bool {
    res.expires_at_unix_seconds
        .is_some_and(|e| e <= now_unix_seconds)
}

fn decide_release(
    tx: &mut dyn TxView,
    req: &CommandRequest,
    resources: &[WriteResource],
) -> Verdict {
    if resources.iter().any(|r| !external_claimable(r)) {
        return Ok((
            rejected_now(tx, RejectionCode::InvalidRequest, None, vec![]),
            vec![],
        ));
    }
    let holder = ReservationHolder::External {
        actor_id: req.actor.external_id.clone(),
    };
    for res in resources {
        if let Some(existing) = tx.reservation(&res.key())?
            && existing.holder != holder
        {
            return Ok((
                rejected_now(
                    tx,
                    RejectionCode::Unauthorized,
                    None,
                    vec![serde_json::to_string(&existing).unwrap_or_default()],
                ),
                vec![],
            ));
        }
    }
    let command_id = CommandId(tx.alloc_id("cmd")?);
    let seq = tx.alloc_seq()?;
    Ok((
        CommandDecision::Accepted {
            command_id,
            work_id: None,
            work_version: None,
            effect: CommandEffect::ResourcesReleased,
            committed_at: seq,
        },
        vec![Effect::DeleteReservations {
            resource_keys: resources.iter().map(WriteResource::key).collect(),
            holder,
        }],
    ))
}

fn decide_retry(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    work_id: &WorkId,
    expected_version: WorkVersion,
    expected_execution_id: &ExecutionId,
    now_unix_seconds: i64,
) -> Verdict {
    let work = match check_work(tx, work_id, expected_version)? {
        Ok(w) => w,
        Err(mut d) => {
            fix_command_id(tx, &mut d);
            return Ok((d, vec![]));
        }
    };
    if work.terminal_intent.is_some() {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::Ineligible,
                Some(work_id.clone()),
                vec![
                    "Work is cancelled; recover into a new Work (adopt for an existing change) instead"
                        .into(),
                ],
            ),
            vec![],
        ));
    }
    let executions = tx.executions_for_work(work_id)?;
    let Some(latest) = executions.last() else {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::Ineligible,
                Some(work_id.clone()),
                vec!["expected_execution_id is not the current Execution".into()],
            ),
            vec![],
        ));
    };
    // The retry source is normally the current Execution. When the
    // current Execution is a discharged review vehicle, the command
    // may instead name the producing attempt its discharge carried —
    // resolved through the arm ledger past any discharged vehicles a
    // later arm bound (a fresh arm binds the last Execution, which is
    // a vehicle when no producing attempt is active). Retrying the
    // producer mints a producing successor: a fresh head earns a fresh
    // arm. The vehicle itself stays terminal (#622), and while it is
    // live the producer is not reachable at all.
    let source = if &latest.id == expected_execution_id {
        latest
    } else if latest.terminal_code.as_deref() == Some("review_discharged") {
        let bound = crate::arm::bound_producer_id(tx, work_id, latest)?;
        match executions
            .iter()
            .find(|e| &e.id == expected_execution_id && bound.as_ref() == Some(&e.id))
        {
            Some(e) => e,
            None => {
                return Ok((
                    rejected_now(
                        tx,
                        RejectionCode::Ineligible,
                        Some(work_id.clone()),
                        vec!["expected_execution_id is not the current Execution".into()],
                    ),
                    vec![],
                ));
            }
        }
    } else {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::Ineligible,
                Some(work_id.clone()),
                vec!["expected_execution_id is not the current Execution".into()],
            ),
            vec![],
        ));
    };
    // A `review_discharged` settle is terminal for the arm's
    // obligation, not a retryable failure: the class only carries the
    // bound ship's outcome, and a successor minted here can only
    // re-dispatch, re-discharge on the still-sealed round, and feed the
    // next retry — the r7-D1 churn (#622). The arm's ledger row is
    // already `armed` (terminal, never re-evaluated) and the sealed
    // round still covers the head, so nothing owes another vehicle.
    // This admission precedes the confirmed-failed one so the refusal
    // names the discharge regardless of the settle class — a discharge
    // over a succeeded ship settles `Succeeded`/`review_discharged`
    // and is just as terminal for the obligation.
    if source.terminal_code.as_deref() == Some("review_discharged") {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::Ineligible,
                Some(work_id.clone()),
                vec!["a review_discharged Execution is terminal for the arm's obligation".into()],
            ),
            vec![],
        ));
    }
    if source.state != ExecutionState::Failed {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::Ineligible,
                Some(work_id.clone()),
                vec!["retry requires a confirmed failed Execution".into()],
            ),
            vec![],
        ));
    }
    // The Work-wide automatic-time ceiling gates retry at decision
    // time (#741): it is monotonic, so a successor minted past it can
    // only be terminated by the same bound at admission — a
    // dead-letter Execution burning an ordinal, a version bump, and
    // operator attention. The boundary is `>=`, deliberately stricter
    // than the dispatch seam's `>`: at `used == limit` zero automatic
    // seconds remain and the successor could never dispatch. The
    // source Execution is terminal, so no open pause needs charging
    // into human-decision waiting here; the execution-less wait the
    // settle opened is already part of the derived figure (#831). The
    // repair is a widened bound (extend-budget) or new Work; the
    // refusal names both.
    let usage = tx
        .work_usage(work_id)?
        .unwrap_or_else(|| WorkUsage::new(work_id));
    if let Some(automatic) = automatic_seconds_used(&usage, now_unix_seconds)
        && automatic >= work.policy.automatic_time_limit_seconds
    {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::Ineligible,
                Some(work_id.clone()),
                vec![format!(
                    "automatic-time ceiling consumed ({automatic} s used of {} s limit); \
                     extend the budget (extend-budget) or resubmit as new Work",
                    work.policy.automatic_time_limit_seconds
                )],
            ),
            vec![],
        ));
    }
    // The successor Execution re-acquires the Work's source claims;
    // they were released at terminal settlement. A newer Work owning
    // any of them blocks the retry. The claim row is re-checked
    // against its owner's live state (#326): a leftover claim of a
    // Work with no non-terminal Execution — including this Work's own
    // residue after the failed Execution's release — is released
    // in-transaction rather than trusted, and a live claim is a
    // re-checkable condition, not a replayable decision.
    let issue_refs = tx.issue_refs(work_id)?;
    for issue in &issue_refs {
        if let Some((owner, state)) = live_issue_claim(tx, issue)?
            && &owner != work_id
        {
            return Ok((
                rejected_transient(
                    tx,
                    RejectionCode::Ineligible,
                    Some(owner.clone()),
                    vec![format!(
                        "issue {} now owned by {} (execution {})",
                        issue,
                        owner.0,
                        execution_state_name(&state)
                    )],
                ),
                vec![],
            ));
        }
    }
    // Acceptance-time reservation pre-check; dispatch rechecks atomically.
    let resources = work_resources(&*tx, &work)?;
    for res in &resources {
        if let Some(existing) = tx.reservation(&res.key())?
            && !is_expired(&existing, now_unix_seconds)
        {
            return Ok((
                rejected_now(
                    tx,
                    RejectionCode::ResourceConflict,
                    Some(work_id.clone()),
                    vec![serde_json::to_string(&existing).unwrap_or_default()],
                ),
                vec![],
            ));
        }
    }
    let seq = tx.alloc_seq()?;
    let spec = tx
        .spec(work_id, Some(work.spec))?
        .ok_or_else(|| StoreError::Internal {
            detail: "work without spec".into(),
        })?;
    let execution = new_execution(
        tx,
        config,
        &work,
        &spec.payload,
        latest.ordinal + 1,
        seq,
        InvocationInput {
            input: source.input.input.clone(),
            resume: false,
            next_execution_input: source.input.next_execution_input.clone(),
            previous_execution_outcome: source.outcome.clone(),
        },
    )?;
    let mut next_work = work.clone();
    next_work.version += 1;
    let command_id = CommandId(tx.alloc_id("cmd")?);
    let execution_id = execution.id.clone();
    // A successor inherits nothing from the dead lineage: a `pending`
    // intent left over from the failed Execution is a dead letter —
    // tombstone it with this commit so the drain never fires it under
    // the new Execution's identity (#576).
    let mut effects = vec![
        Effect::UpdateWork {
            work: next_work.clone(),
            expected: work.version,
        },
        Effect::InsertExecution { execution },
        Effect::InsertIssueClaims {
            work_id: work_id.clone(),
            issues: issue_refs,
        },
    ];
    effects.extend(retire_pending_intent_effects(tx, work_id)?);
    // The minted successor closes the execution-less wait the settle
    // opened — the recorded span joins `human_wait_seconds_total` in
    // the same commit (#831).
    effects.extend(close_wait_effects(tx, work_id, None, now_unix_seconds)?);
    Ok((
        CommandDecision::Accepted {
            command_id,
            work_id: Some(work_id.clone()),
            work_version: Some(next_work.version),
            effect: CommandEffect::ExecutionCreated { execution_id },
            committed_at: seq,
        },
        effects,
    ))
}

/// Whether a paused Execution's typed repair prerequisites are
/// satisfied. An unsatisfiable prerequisite keeps the Work held.
fn prerequisites_satisfied(
    tx: &dyn ReadView,
    work: &Work,
    execution: &Execution,
    now_unix_seconds: i64,
) -> Result<Vec<String>, StoreError> {
    let mut unmet = Vec::new();
    for p in &execution.repair_prerequisites {
        match p {
            RepairPrerequisite::SpecReapproval => {
                // The prerequisite exists because the approved spec's
                // sources stopped matching the authoritative reads (or
                // the current spec is not the approved revision —
                // mirroring the `spec_unapproved` hold that records
                // this same prerequisite). Once the gate is
                // non-blocking on the approved revision again —
                // `Matches`, or `NotApplicable` for a source-less Work,
                // the same pair the admission rule treats as
                // non-blocking — the recorded reason no longer exists
                // and `resume` releases the pause exactly like a fresh
                // matching read releases `SourceRead` (#703).
                if work.spec != work.approved_spec
                    || !matches!(
                        work.source_gate,
                        SourceGate::Matches | SourceGate::NotApplicable
                    )
                {
                    unmet.push("spec reapproval required".into());
                }
            }
            RepairPrerequisite::SourceRead => {
                if work.source_gate != SourceGate::Matches {
                    unmet.push("source read still does not match the approved spec".into());
                }
            }
            RepairPrerequisite::Capability { capability } => {
                if !capability_held(tx, &work.binding.repository.host, capability)? {
                    unmet.push(format!(
                        "capability {} is not authorized",
                        capability.name()
                    ));
                }
            }
            RepairPrerequisite::Artifact { name } => {
                let present = tx
                    .observations_for_execution(&execution.id)?
                    .iter()
                    .any(|o| {
                        matches!(
                            &o.fact,
                            ObservationFact::Artifact {
                                required_artifact,
                                state: ArtifactFact::Present { .. },
                                ..
                            } if required_artifact == name
                        )
                    });
                if !present {
                    unmet.push(format!("artifact {name} not present"));
                }
            }
            RepairPrerequisite::EffectResolution { action_id } => {
                let outstanding = tx.action_intents()?.iter().any(|i| {
                    &i.action_id == action_id
                        && matches!(
                            i.status,
                            HostActionStatus::Pending | HostActionStatus::Unknown { .. }
                        )
                });
                if outstanding {
                    unmet.push(format!("effect {action_id} still unresolved"));
                }
            }
            // `resume` releases a recorded decision directly — the
            // operator's own call for an explicit hold, or an early
            // fire of an already-authorized automatic requeue (#713).
            RepairPrerequisite::OperatorDecision | RepairPrerequisite::AutomaticRequeue => {}
        }
    }
    let _ = now_unix_seconds;
    Ok(unmet)
}

#[allow(clippy::too_many_arguments)]
fn decide_resume(
    tx: &mut dyn TxView,
    req: &CommandRequest,
    work_id: &WorkId,
    expected_version: WorkVersion,
    execution_id: &ExecutionId,
    note: Option<&str>,
    override_invariant: Option<&str>,
    rationale: Option<&str>,
    now_unix_seconds: i64,
) -> Verdict {
    // The note bound is input shape, refused before any state check:
    // the evidence names a length and a content digest, never the
    // operator's text (#704).
    if let Some(note) = note
        && note.len() > MAX_RESUME_NOTE_BYTES
    {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work_id.clone()),
                vec![format!(
                    "resume note exceeds {MAX_RESUME_NOTE_BYTES} bytes: {} bytes, sha256:{}",
                    note.len(),
                    sha256_hex("resume-note-v1", note.as_bytes()),
                )],
            ),
            vec![],
        ));
    }
    // The override disposition's shape is input shape too (#772):
    // `--override-invariant` requires a `rationale`, a `rationale`
    // names nothing without it, and a `note` is meaningless on a
    // disposition that mints no continuation — each pairing refused
    // before any state check. The rationale bound and its refusal
    // evidence are the same class every audit decision applies.
    if let Some(rationale) = rationale
        && (rationale.trim().is_empty() || rationale.len() > MAX_EXTEND_BUDGET_RATIONALE_BYTES)
    {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work_id.clone()),
                vec![format!(
                    "override rationale empty or exceeds {MAX_EXTEND_BUDGET_RATIONALE_BYTES} \
                     bytes: {} bytes, sha256:{}",
                    rationale.len(),
                    sha256_hex("resume-override-rationale-v1", rationale.as_bytes()),
                )],
            ),
            vec![],
        ));
    }
    if let Some(id) = override_invariant
        && id.trim().is_empty()
    {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work_id.clone()),
                vec!["override invariant id is blank".into()],
            ),
            vec![],
        ));
    }
    if let Some(id) = override_invariant
        && id.len() > MAX_EXTEND_BUDGET_RATIONALE_BYTES
    {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work_id.clone()),
                vec![format!(
                    "override invariant id exceeds {MAX_EXTEND_BUDGET_RATIONALE_BYTES} \
                     bytes: {} bytes, sha256:{}",
                    id.len(),
                    sha256_hex("resume-override-invariant-v1", id.as_bytes()),
                )],
            ),
            vec![],
        ));
    }
    if override_invariant.is_some() && rationale.is_none() {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work_id.clone()),
                vec!["override requires a rationale".into()],
            ),
            vec![],
        ));
    }
    if override_invariant.is_none() && rationale.is_some() {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work_id.clone()),
                vec!["rationale given without an invariant to override".into()],
            ),
            vec![],
        ));
    }
    if note.is_some() && override_invariant.is_some() {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work_id.clone()),
                vec!["note rides a minted continuation; an override discharges the lane — pick one disposition".into()],
            ),
            vec![],
        ));
    }
    let work = match check_work(tx, work_id, expected_version)? {
        Ok(w) => w,
        Err(mut d) => {
            fix_command_id(tx, &mut d);
            return Ok((d, vec![]));
        }
    };
    if work.terminal_intent.is_some() {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::Ineligible,
                Some(work_id.clone()),
                vec![
                    "Work is cancelled; recover into a new Work (adopt for an existing change) instead"
                        .into(),
                ],
            ),
            vec![],
        ));
    }
    let Some(execution) = tx.active_execution(work_id)? else {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::Ineligible,
                Some(work_id.clone()),
                vec!["no active Execution to resume".into()],
            ),
            vec![],
        ));
    };
    if &execution.id != execution_id || execution.state != ExecutionState::Paused {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::Ineligible,
                Some(work_id.clone()),
                vec!["resume requires the named Execution to be paused".into()],
            ),
            vec![],
        ));
    }
    // Typed prerequisites: a repair pause releases only when the recorded
    // prerequisites are satisfied.
    let unmet = prerequisites_satisfied(tx, &work, &execution, now_unix_seconds)?;
    if !unmet.is_empty() {
        return Ok((
            rejected_now(tx, RejectionCode::Ineligible, Some(work_id.clone()), unmet),
            vec![],
        ));
    }
    // A spent budget is terminal, not requeueable: `queued` or `paused` with
    // the bound exhausted goes to `failed` with the limit recorded. The
    // shared predicate keeps this entry point on the same rule as
    // dispatch-time admission.
    //
    // Before that terminal settlement, an outstanding host write must
    // reconcile: intents are delivery-bound and the outbox drain would
    // still apply a pending write under a recorded failure. This is the
    // same rule admission and recovery-intent firing apply.
    if let Some(limit) = paused_exhausted_limit(&execution, now_unix_seconds)
        && defer_terminal_while_outstanding(tx, &work.id, &execution.id, limit.terminal_code())?
    {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::Ineligible,
                Some(work_id.clone()),
                vec![format!(
                    "terminal {} defers until outstanding host writes reconcile",
                    limit.terminal_code()
                )],
            ),
            vec![],
        ));
    }
    // A spent pause has no live lane for an override to discharge:
    // refusing is the honest answer — accepting would settle the row
    // terminally while silently dropping the recorded disposition and
    // its rationale. The terminal settlement itself belongs to
    // recovery-intent firing, which carries no operator answer.
    if let Some(limit) = paused_exhausted_limit(&execution, now_unix_seconds)
        && override_invariant.is_some()
    {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::Ineligible,
                Some(work_id.clone()),
                vec![format!(
                    "the pause's {} bound is already spent — the lane settles \
                     terminally and an override discharges nothing on it",
                    limit.terminal_code()
                )],
            ),
            vec![],
        ));
    }
    if let Some((effects, seq, next_version)) =
        paused_exhaustion_effects(tx, &work, &execution, note, now_unix_seconds)?
    {
        let command_id = CommandId(tx.alloc_id("cmd")?);
        return Ok((
            CommandDecision::Accepted {
                command_id,
                work_id: Some(work_id.clone()),
                work_version: Some(next_version),
                effect: CommandEffect::StateChanged,
                committed_at: seq,
            },
            effects,
        ));
    }
    // The third disposition (#772): `--override-invariant` discharges
    // a judged violation item durably instead of re-driving repair.
    if let Some(invariant_id) = override_invariant {
        return decide_resume_override(
            tx,
            req,
            &work,
            &execution,
            invariant_id,
            rationale.expect("pairing check guarantees rationale"),
            now_unix_seconds,
        );
    }
    // A pause recorded by a conflict escalation is a recorded repair
    // obligation, and resume is the formal re-evaluation of its
    // admission (#830). The blockers that pushed the episode to a
    // human — the Work-wide automatic-time and fix bounds, and a
    // foreign source claim — are re-checked while the decision is
    // still reversible: still blocked refuses the resume and leaves
    // the hold for the next intervention, cleared lets
    // `paused_requeue_effects` arm the bounded repair on the resumed
    // lane. Refusing here is the escalation's own trade: queueing a
    // blocked obligation would only reproduce the bare
    // `automatic_time_exhausted`/`fix_budget_exhausted` outcome the
    // escalation existed to avoid.
    if conflict_repair_obligation(tx, &execution)?.is_some() {
        let usage = tx
            .work_usage(work_id)?
            .unwrap_or_else(|| WorkUsage::new(work_id));
        // The pause this resume would close is not yet folded into
        // `human_wait_seconds_total`: charge the still-open span as
        // human-decision waiting — the same basis `decide_extend_budget`
        // sizes the extension against and `fire_requeue_intent` gates
        // on — or the held span itself re-blocks the repair the
        // operator's extension already cleared.
        let charged = usage_charging_open_pause(&usage, &execution, now_unix_seconds);
        let blocked = match conflict_repair_budget_blocked(&work, &charged, now_unix_seconds) {
            Some(blocker) => Some(blocker),
            None => conflict_repair_claim_blocked(tx, work_id)?,
        };
        if let Some(blocker) = blocked {
            // Every blocker is a re-checkable marker — an extension or
            // a claim release clears it — so the refusal is transient
            // (#326): persisting it under the caller's key would replay
            // the stale refusal after the marker clears instead of
            // re-evaluating the obligation.
            return Ok((
                rejected_transient(
                    tx,
                    RejectionCode::Ineligible,
                    Some(work_id.clone()),
                    vec![format!(
                        "the recorded conflict repair is still blocked: {blocker}"
                    )],
                ),
                vec![],
            ));
        }
    }
    let (effects, seq, next_version) =
        paused_requeue_effects(tx, &work, &execution, note, now_unix_seconds)?;
    let command_id = CommandId(tx.alloc_id("cmd")?);
    Ok((
        CommandDecision::Accepted {
            command_id,
            work_id: Some(work_id.clone()),
            work_version: Some(next_version),
            effect: CommandEffect::StateChanged,
            committed_at: seq,
        },
        effects,
    ))
}

/// The invariant ids an `invariant_override` decision discharged for
/// one produced revision (#772). The scope signature is parsed, never
/// trusted blindly: a malformed signature discharges nothing — and a
/// waiver binds the invariant-set generation it was granted under, so
/// a spec re-approval carrying a different set digest re-arms every
/// discharged item rather than letting a stale waiver silently
/// discharge a newly proof-bound or newly added member.
fn invariant_overrides_for(
    tx: &dyn ReadView,
    work: &Work,
    produced: &str,
) -> Result<BTreeSet<String>, StoreError> {
    let Some(set_digest) = tx
        .spec(&work.id, Some(work.approved_spec))?
        .and_then(|s| s.payload.invariant_set)
        .map(|set| set.digest)
    else {
        return Ok(BTreeSet::new());
    };
    let mut discharged = BTreeSet::new();
    for decision in tx.recovery_decisions(&work.id)? {
        if decision.classification != "invariant_override" {
            continue;
        }
        let Some(signature) = &decision.signature else {
            continue;
        };
        let Ok(scope) = serde_json::from_str::<serde_json::Value>(signature) else {
            continue;
        };
        if scope.get("set_digest").and_then(|d| d.as_str()) != Some(set_digest.as_str()) {
            continue;
        }
        if scope.get("produced").and_then(|p| p.as_str()) != Some(produced) {
            continue;
        }
        if let Some(id) = scope.get("invariant_id").and_then(|i| i.as_str()) {
            discharged.insert(id.to_string());
        }
    }
    Ok(discharged)
}

/// The enumerable violated ids the accepted report for one check
/// Invocation carries — the same fact read `check_report_classification`
/// makes, scoped to the violated claims (#772).
fn check_report_violated_ids(
    tx: &dyn ReadView,
    execution_id: &ExecutionId,
    check: &Invocation,
) -> Result<Vec<String>, StoreError> {
    for observation in tx.observations_for_execution(execution_id)? {
        if let ObservationFact::WorkerReport {
            invocation_id,
            violated_ids,
            ..
        } = &observation.fact
            && invocation_id == &check.id
        {
            return Ok(violated_ids.clone());
        }
    }
    Ok(vec![])
}

/// Re-adjudicate one check Invocation's retained report evidence
/// references against the current durable store state (#871). `None`
/// marks a legacy/synthetic report fact with no retained body and no
/// enumerated claim ids — the stored-classification path those facts
/// predate the evidence-reference contract with. Every real retained
/// report revalidates at decision time; an unavailable body or
/// unparseable report/member set is fail-closed `unverifiable`.
fn check_report_ref_adjudication(
    tx: &dyn ReadView,
    execution_id: &ExecutionId,
    check: &Invocation,
) -> Result<Option<crate::invariant_evidence::ReportRefAdjudication>, StoreError> {
    for observation in tx.observations_for_execution(execution_id)? {
        if let ObservationFact::WorkerReport {
            invocation_id,
            report,
            violated_ids,
            inconclusive_ids,
            ..
        } = &observation.fact
            && invocation_id == &check.id
        {
            return match report {
                Some(evidence) => crate::invariant_evidence::adjudicate_report_body(
                    tx,
                    &check.request_id,
                    evidence,
                )
                .map(Some),
                None if violated_ids.is_empty() && inconclusive_ids.is_empty() => Ok(None),
                None => Ok(Some(crate::invariant_evidence::ReportRefAdjudication {
                    unverifiable: true,
                    violated_ids: Vec::new(),
                    inconclusive_ids: Vec::new(),
                })),
            };
        }
    }
    Ok(None)
}

/// The `Inconclusive` item ids one check Invocation's judgment still
/// carries (#772): the accepted report's enumerable
/// `inconclusive_ids` — which also enumerates refs-empty `violates`
/// claims adjudicated unproven (#793) — plus the bound assessment's
/// `Inconclusive` verdict items. A mixed `Negative` + `Inconclusive`
/// judgment keeps the report's `negative` class, so a discharge that
/// empties the violated set must consult the items — never the
/// classification alone — before it releases the publish.
fn check_inconclusive_ids(
    tx: &dyn ReadView,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    check: &Invocation,
) -> Result<Vec<String>, StoreError> {
    let mut ids = BTreeSet::new();
    for observation in tx.observations_for_execution(execution_id)? {
        if let ObservationFact::WorkerReport {
            invocation_id,
            inconclusive_ids,
            ..
        } = &observation.fact
            && invocation_id == &check.id
        {
            ids.extend(inconclusive_ids.iter().cloned());
        }
    }
    for observation in tx.observations_for_work(work_id)? {
        if let ObservationFact::Assessment {
            invocation_id,
            items,
            ..
        } = &observation.fact
            && invocation_id.as_ref() == Some(&check.id)
        {
            ids.extend(
                items
                    .iter()
                    .filter(|i| i.verdict == crate::observation::AssessmentVerdict::Inconclusive)
                    .map(|i| i.id.clone()),
            );
        }
    }
    Ok(ids.into_iter().collect())
}

/// The lane's standing judged violations as the gates would re-derive
/// them on the next pass: produced revision → violated invariant ids
/// (#772). A negative report on a pending produced (pre-publish) and a
/// bound negative assessment on the accepted head each contribute —
/// whichever the next gate pass would pause on is the same evidence.
fn standing_violations(
    tx: &dyn ReadView,
    work: &Work,
    execution: &Execution,
) -> Result<BTreeMap<String, BTreeSet<String>>, StoreError> {
    let mut standing: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let invocations = tx.invocations_for_execution(&execution.id)?;
    let check = invocations
        .iter()
        .rev()
        .find(|i| i.role == InvocationRole::InvariantCheck)
        .cloned();
    // Only a live subject's negative report stands: a check whose
    // bound produced is stale or superseded is evidence the next gate
    // pass rechecks, never evidence the pause holds — discharging its
    // obsolete ids must not be the release price.
    let producing_pos = invocations.iter().rposition(|i| {
        matches!(i.role, InvocationRole::Coding | InvocationRole::Fix)
            && i.state == InvocationState::Done
    });
    if let Some(check) = &check
        && check.state == InvocationState::Done
        && tx.worker_request_body(&check.request_id)?.is_some()
        && matches!(
            check_report_classification(tx, &execution.id, check)?,
            Some(ReportClassification::Negative)
        )
        && let Some(produced) = check_bound_produced(tx, check)?
        && matches!(
            check_subject(
                tx,
                work,
                &execution.id,
                producing_pos.map(|p| &invocations[p]),
                check
            )?,
            CheckSubject::PendingProduced | CheckSubject::CurrentHead
        )
    {
        // Only a substantiated claim stands: a `violates` claim citing
        // no `refs` adjudicates inconclusive (#793) — it enumerates
        // under both id sets on the fact, so the standing set is the
        // claims minus the unproven side, never an overrideable or
        // fix-binding violation. Re-adjudicate the retained refs at
        // decision time (#871); an unverifiable report stands nothing.
        match check_report_ref_adjudication(tx, &execution.id, check)? {
            Some(adjudication) if adjudication.unverifiable => {}
            Some(adjudication) => {
                let inconclusive: BTreeSet<String> =
                    adjudication.inconclusive_ids.into_iter().collect();
                standing.entry(produced).or_default().extend(
                    adjudication
                        .violated_ids
                        .into_iter()
                        .filter(|id| !inconclusive.contains(id)),
                );
            }
            None => {
                let inconclusive: BTreeSet<String> =
                    check_inconclusive_ids(tx, &work.id, &execution.id, check)?
                        .into_iter()
                        .collect();
                standing.entry(produced).or_default().extend(
                    check_report_violated_ids(tx, &execution.id, check)?
                        .into_iter()
                        .filter(|id| !inconclusive.contains(id)),
                );
            }
        }
    }
    // Machine-derived negatives stand the same way the lane's next
    // settle pass would pause on them: the live mechanical resolution
    // — not only minted facts — contributes its `Negative` items, so a
    // discharge that ignores them would release the lane into an
    // immediate re-pause churn.
    if let Some(spec) = tx.spec(&work.id, Some(work.approved_spec))?
        && let Some(LaneArtifactReadiness::Ready(artifact)) = lane_assessed_artifact(tx, work)?
        && let Some(resolution) = mechanical_lane_resolution(tx, work, &spec)?
    {
        standing
            .entry(artifact.produced.clone())
            .or_default()
            .extend(
                resolution
                    .items
                    .iter()
                    .filter(|i| i.verdict == crate::observation::AssessmentVerdict::Negative)
                    .map(|i| i.id.clone()),
            );
    }
    if let Some(target) = current_target(tx, &work.id)? {
        // The accepted head's bound judgment is standing evidence only
        // while the head is still what the lane settles: a newer
        // pending produced supersedes it for publication — once the
        // pending scope's own violations are discharged the pending
        // gate releases the publish, so a superseded head item must
        // not stay in the discharge price the pause holds for (#772
        // review).
        let pending = lane_pending_produced(
            tx,
            work,
            &execution.id,
            producing_pos.map(|p| &invocations[p]),
        )?;
        let head_is_live = pending
            .as_deref()
            .is_none_or(|p| p == target.head.object.as_str());
        // The same binding rule the gate applies (:9674): only a
        // request-body-bearing check binds assessments — a v1 check
        // leaves the unbound facts the pause read.
        let bound_to = match &check {
            Some(c) if tx.worker_request_body(&c.request_id)?.is_some() => Some(c.id.clone()),
            _ => None,
        };
        // Only a check whose stored report classification is a valid
        // judgment class may invalidate the bound accepted-head
        // Assessment: an `invalid`/failed report body is never a
        // judgment even when its retained bytes parse (#871).
        let stored_judgment = match &check {
            Some(c) => matches!(
                check_report_classification(tx, &execution.id, c)?,
                Some(
                    ReportClassification::Success
                        | ReportClassification::Negative
                        | ReportClassification::Unproven
                )
            ),
            None => false,
        };
        let report_suppressed = if !stored_judgment {
            false
        } else if let Some(c) = &check {
            match check_report_ref_adjudication(tx, &execution.id, c)? {
                Some(adjudication) if adjudication.unverifiable => true,
                Some(adjudication) => {
                    let inconclusive: BTreeSet<&str> = adjudication
                        .inconclusive_ids
                        .iter()
                        .map(String::as_str)
                        .collect();
                    let unsubstantiated = adjudication
                        .violated_ids
                        .iter()
                        .any(|id| inconclusive.contains(id.as_str()));
                    unsubstantiated
                        && matches!(
                            check_subject(
                                tx,
                                work,
                                &execution.id,
                                producing_pos.map(|p| &invocations[p]),
                                c,
                            )?,
                            CheckSubject::CurrentHead
                        )
                }
                None => false,
            }
        } else {
            false
        };
        if head_is_live
            && !report_suppressed
            && let Some(ObservationFact::Assessment { items, .. }) = lane_assessment(
                &tx.observations_for_work(&work.id)?,
                &target,
                bound_to.as_ref(),
            )
        {
            standing
                .entry(target.head.object.clone())
                .or_default()
                .extend(
                    items
                        .iter()
                        .filter(|i| i.verdict == crate::observation::AssessmentVerdict::Negative)
                        .map(|i| i.id.clone()),
                );
        }
    }
    Ok(standing)
}

/// The lane's still-standing violated invariant ids paired with the
/// produced revision each was judged on (#772): the same evidence
/// `decide_resume_override` scopes discharges against — a negative
/// report on a pending produced plus a bound negative assessment on
/// the accepted head — minus the ids a recorded `invariant_override`
/// already discharged. The v2 Fix request builder binds the pairs as
/// `invariant`-kind failed evidence: a report-judged violation is
/// what a repair `resume` re-drives, and it records no mechanical
/// `VerificationResult` for the prepublication origin to read.
pub fn standing_violated_invariant_scopes(
    tx: &dyn ReadView,
    work: &Work,
    execution: &Execution,
) -> Result<Vec<(String, String)>, StoreError> {
    let mut pairs = Vec::new();
    for (produced, ids) in standing_violations(tx, work, execution)? {
        let discharged = invariant_overrides_for(tx, work, &produced)?;
        pairs.extend(
            ids.iter()
                .filter(|id| !discharged.contains(*id))
                .map(|id| (produced.clone(), id.clone())),
        );
    }
    Ok(pairs)
}

/// The durable artifact that produced `produced` on this lane — the
/// acknowledged handoff row naming it, or the adopted-head provenance
/// row for adopted Work (#382). `None` when no durable artifact owns
/// the revision: `invariant`-kind fix evidence stamps the artifact its
/// `produced` field actually came from, never the predecessor's id
/// laid over a different revision (#772 review).
pub fn lane_artifact_id_for_produced(
    tx: &dyn ReadView,
    work: &Work,
    produced: &str,
) -> Result<Option<String>, StoreError> {
    for execution in tx.executions_for_work(&work.id)?.iter().rev() {
        for writer in tx.invocations_for_execution(&execution.id)?.iter().rev() {
            if !matches!(writer.role, InvocationRole::Coding | InvocationRole::Fix) {
                continue;
            }
            for required in &writer.required_artifacts {
                let artifact_id = format!("{}/{}", writer.id.0, required.kind);
                if let Some(row) = tx.artifact_handoff(&artifact_id)?
                    && row.state == HandoffState::Acknowledged
                    && row.produced.as_deref() == Some(produced)
                {
                    return Ok(Some(artifact_id));
                }
            }
        }
    }
    let adopted_id = format!("{ADOPTED_ARTIFACT_PREFIX}{}/{}", work.id.0, produced);
    if tx.adopted_artifact(&adopted_id)?.is_some() {
        return Ok(Some(adopted_id));
    }
    Ok(None)
}

/// The operator-override disposition of `resume` (#772): discharges
/// one judged violation item — durable, attributed, scoped to the
/// produced revision the judgment bound. Only an `invariant_violation`
/// pause's semantic items qualify; `proof:`-bound items are
/// machine-verified safety invariants and refuse. When the override
/// leaves no undischarged item standing, the Execution returns to
/// `waiting|reconciliation` so the publish/completion gates re-evaluate
/// under the discharge; uncovered items keep it paused.
fn decide_resume_override(
    tx: &mut dyn TxView,
    req: &CommandRequest,
    work: &Work,
    execution: &Execution,
    invariant_id: &str,
    rationale: &str,
    now_unix_seconds: i64,
) -> Verdict {
    // The current pause must be the violation pause this override
    // answers: the pause decision is recoverable because the pause
    // recorded its detail verbatim on the Execution. Anything else —
    // a spec hold, budget pause, base-degradation pause — refuses.
    let pause_reason = execution.pause_reason.clone().unwrap_or_default();
    let pause_decision = if pause_reason.is_empty() {
        None
    } else {
        tx.recovery_decisions(&work.id)?
            .into_iter()
            .filter(|d| d.execution_id.as_ref() == Some(&execution.id) && d.detail == pause_reason)
            .max_by_key(|d| d.seq)
    };
    if !matches!(
        pause_decision.as_ref().map(|d| d.classification.as_str()),
        Some("invariant_violation")
    ) {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::Ineligible,
                Some(work.id.clone()),
                vec!["execution is not paused on an invariant violation".into()],
            ),
            vec![],
        ));
    }
    // Approved-set membership and bound-ness come from the stamped
    // spec: an unknown id can never have been judged, and a
    // `proof:`-bound item is machine-verified — no operator call can
    // discharge a bound safety invariant. A spec carrying no set at
    // all — the unstamped/legacy/s1 shape — owns no approved member
    // an override could name; discharging on its raw items would let
    // an operator call waive machine-measured evidence, so it refuses
    // fail-closed.
    let spec = tx.spec(&work.id, Some(work.approved_spec))?;
    let Some(set) = spec.as_ref().and_then(|s| s.payload.invariant_set.as_ref()) else {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work.id.clone()),
                vec![
                    "the approved spec carries no invariant set — there is no \
                     approved member an override can name"
                        .into(),
                ],
            ),
            vec![],
        ));
    };
    match set.items.iter().find(|i| i.id() == invariant_id) {
        Some(item) if item.proof().is_some() => {
            return Ok((
                rejected_now(
                    tx,
                    RejectionCode::InvalidRequest,
                    Some(work.id.clone()),
                    vec![format!(
                        "invariant {invariant_id} is proof-bound — mechanical \
                         verification results cannot be overridden"
                    )],
                ),
                vec![],
            ));
        }
        None => {
            return Ok((
                rejected_now(
                    tx,
                    RejectionCode::InvalidRequest,
                    Some(work.id.clone()),
                    // A non-member id is unvalidated operator input —
                    // durable refusal evidence never echoes it, the same
                    // treatment the oversized-id refusal applies (#772
                    // review).
                    vec![format!(
                        "override invariant id is not in the approved invariant \
                         set: {} bytes, sha256:{}",
                        invariant_id.len(),
                        sha256_hex("resume-override-invariant-v1", invariant_id.as_bytes()),
                    )],
                ),
                vec![],
            ));
        }
        _ => {}
    }
    // The violation must still stand: the same durable evidence the
    // lane gates read decides which item ids are overrideable.
    let standing = standing_violations(tx, work, execution)?;
    if standing.values().all(|ids| ids.is_empty()) {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::Ineligible,
                Some(work.id.clone()),
                vec!["no standing invariant violation — the judged evidence is absent or predates item-level records".into()],
            ),
            vec![],
        ));
    }
    // The CLI names no produced revision, so the override discharges
    // the id on every produced scope it currently stands on — waiving
    // only the newest would leave a scope the next override can never
    // reach (`already discharged` on the max it re-derives), wedging
    // the pause permanently.
    let scopes: Vec<String> = standing
        .iter()
        .filter(|(_p, ids)| ids.contains(invariant_id))
        .map(|(p, _)| p.clone())
        .collect();
    if scopes.is_empty() {
        let standing_ids: Vec<String> = standing
            .values()
            .flatten()
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work.id.clone()),
                vec![format!(
                    "invariant {invariant_id} is not among the standing violated items: {}",
                    standing_ids.join(", ")
                )],
            ),
            vec![],
        ));
    }
    let mut uncovered_scopes = Vec::new();
    for p in &scopes {
        if !invariant_overrides_for(tx, work, p)?.contains(invariant_id) {
            uncovered_scopes.push(p.clone());
        }
    }
    if uncovered_scopes.is_empty() {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work.id.clone()),
                vec![format!(
                    "invariant {invariant_id} on produced {} is already discharged by a recorded override",
                    scopes
                        .iter()
                        .map(|p| short_revision(p))
                        .collect::<Vec<_>>()
                        .join(", ")
                )],
            ),
            vec![],
        ));
    }
    // Any uncovered item still standing keeps the pause: the lane's
    // next gate pass would re-pause on it anyway, so staying paused is
    // the honest state rather than a churning release. The receipt
    // names each standing id once — an id violated on two produced
    // revisions is one uncovered item.
    let mut uncovered = Vec::new();
    for (p, ids) in &standing {
        let discharged = invariant_overrides_for(tx, work, p)?;
        uncovered.extend(
            ids.iter()
                .filter(|i| i.as_str() != invariant_id && !discharged.contains(*i))
                .cloned(),
        );
    }
    uncovered.sort();
    uncovered.dedup();
    let seq = tx.alloc_seq()?;
    let mut next_work = work.clone();
    next_work.version += 1;
    let next_version = next_work.version;
    let actor_kind = match req.actor.kind {
        ActorKind::Human => "human",
        ActorKind::Automation => "automation",
    };
    let usage = tx
        .work_usage(&work.id)?
        .unwrap_or_else(|| WorkUsage::new(&work.id));
    let mut effects = vec![Effect::UpdateWork {
        work: next_work,
        expected: work.version,
    }];
    for produced in &uncovered_scopes {
        let decision_seq = tx.alloc_seq()?;
        effects.push(Effect::InsertRecoveryDecision {
            decision: RecoveryDecision {
                id: new_id("rd"),
                work_id: work.id.clone(),
                execution_id: Some(execution.id.clone()),
                classification: "invariant_override".into(),
                signature: Some(
                    serde_json::json!({
                        "invariant_id": invariant_id,
                        "produced": produced,
                        // The waiver binds the invariant-set
                        // generation it was granted under: a spec
                        // re-approval carrying a different set digest
                        // re-arms the discharged item rather than
                        // inheriting the old waiver (#772 review).
                        "set_digest": set.digest,
                    })
                    .to_string(),
                ),
                prerequisites: vec![],
                detail: format!(
                    "invariant {invariant_id} on produced {} overridden \
                     by {actor_kind} {}: {rationale}",
                    short_revision(produced),
                    req.actor.external_id
                ),
                usage_after: serde_json::to_value(&usage).unwrap_or_default(),
                seq: decision_seq,
            },
        });
    }
    if uncovered.is_empty() {
        // Fully discharged: return the lane to `waiting|reconciliation`
        // so the publish/completion gates re-evaluate under the
        // discharge — the pause span still bills as human-decision
        // waiting exactly like the repair path.
        let mut next = execution.clone();
        next.state = ExecutionState::Waiting;
        next.waiting_reason = Some(WaitingReason::Reconciliation);
        next.desired_action = None;
        next.stop_cause = None;
        next.pause_reason = None;
        next.repair_prerequisites = vec![];
        next.close_pause_span(now_unix_seconds);
        effects.extend(close_wait_effects(
            tx,
            &work.id,
            execution.paused_since_unix_seconds,
            now_unix_seconds,
        )?);
        effects.push(Effect::UpdateExecution {
            execution: next,
            expected_state: ExecutionState::Paused,
        });
        effects.push(Effect::ClearDeferral {
            execution_id: execution.id.clone(),
        });
    }
    let command_id = CommandId(tx.alloc_id("cmd")?);
    Ok((
        CommandDecision::Accepted {
            command_id,
            work_id: Some(work.id.clone()),
            work_version: Some(next_version),
            effect: CommandEffect::InvariantOverridden {
                invariant_id: invariant_id.to_string(),
                uncovered_remaining: uncovered,
            },
            committed_at: seq,
        },
        effects,
    ))
}

/// The bound a `paused` Execution has exhausted, if any: the coding
/// budget, or the active-runtime deadline. Paused wall time is excluded
/// from the deadline, so it binds a `paused` Execution only when the
/// active clock had nothing left to grant when the pause opened —
/// `resume` and recovery-intent firing then settle on it instead of
/// requeueing (#710). The spent check reads `deadline <= now`, the same
/// boundary the request builder refuses: at exact equality the sliding
/// open span pins the deadline to `now` itself, so a strict `>` could
/// never fire and the row would cycle resume → admit → refuse → pause
/// forever.
fn paused_exhausted_limit(execution: &Execution, now_unix_seconds: i64) -> Option<BudgetLimit> {
    execution
        .budget_exhaustion(&InvocationRole::Coding)
        .or_else(|| {
            execution
                .runtime_spent(now_unix_seconds)
                .then_some(BudgetLimit::Runtime)
        })
}

/// Terminal settlement for a `paused` Execution whose coding budget is
/// spent or whose runtime deadline has passed. Shared by `resume` and recovery-intent firing so both apply
/// the identical rule: a spent budget is terminal, never requeueable.
/// Returns `(effects, committed_at, next_work_version)` when the bound
/// is exhausted, `None` otherwise.
fn paused_exhaustion_effects(
    tx: &mut dyn TxView,
    work: &Work,
    execution: &Execution,
    note: Option<&str>,
    now_unix_seconds: i64,
) -> Result<Option<(Vec<Effect>, EventSequence, u64)>, StoreError> {
    let Some(limit) = paused_exhausted_limit(execution, now_unix_seconds) else {
        return Ok(None);
    };
    paused_limit_effects(tx, work, execution, limit, note, now_unix_seconds).map(Some)
}

/// The terminal commit for a `paused` Execution that exhausted `limit`:
/// `failed` recording the limit, the pause closed, pending intents
/// retired, and the write-resource reservation released.
fn paused_limit_effects(
    tx: &mut dyn TxView,
    work: &Work,
    execution: &Execution,
    limit: BudgetLimit,
    note: Option<&str>,
    now_unix_seconds: i64,
) -> Result<(Vec<Effect>, EventSequence, u64), StoreError> {
    let seq = tx.alloc_seq()?;
    let mut next = execution.clone();
    next.state = ExecutionState::Failed;
    next.paused_waiting_reason = None;
    // The accepted resume's note stays recorded for audit even though
    // no mint will ever consume it (#704).
    next.resume_note = note.map(str::to_string);
    next.terminal_code = Some(limit.terminal_code().to_string());
    next.outcome = Some(Outcome {
        state: ExecutionState::Failed,
        code: Some(limit.terminal_code().to_string()),
        detail: Some(limit.detail()),
        evidence_refs: vec![],
        recorded_seq: seq,
    });
    // The pause is over: the terminal row records the complete span
    // rather than leaving an open `paused_since` on a dead Execution.
    next.close_pause_span(now_unix_seconds);
    // This settle also asks whether the Work's execution-less wait
    // opens — the span from the last nonterminal Execution's terminal
    // commit to the operator's next Command is human-decision waiting
    // (#831), charged the same way the closing pause span is.
    let mut effects = settle_wait_effects(
        tx,
        &work.id,
        Some(&execution.id),
        execution.paused_since_unix_seconds,
        now_unix_seconds,
    )?;
    let mut next_work = work.clone();
    next_work.version += 1;
    let next_version = next_work.version;
    effects.insert(
        0,
        Effect::UpdateWork {
            work: next_work,
            expected: work.version,
        },
    );
    effects.extend(retire_pending_intent_effects(tx, &work.id)?);
    effects.push(Effect::UpdateExecution {
        execution: next,
        expected_state: ExecutionState::Paused,
    });
    effects.push(Effect::ReleaseSlot {
        execution_id: execution.id.clone(),
    });
    effects.push(Effect::DeleteReservations {
        resource_keys: resources_keys_of(tx, execution)?,
        holder: ReservationHolder::Execution {
            execution_id: execution.id.clone(),
        },
    });
    effects.push(Effect::ReleaseIssueClaims {
        work_id: work.id.clone(),
    });
    effects.push(Effect::ClearDeferral {
        execution_id: execution.id.clone(),
    });
    Ok((effects, seq, next_version))
}

/// Whether the current diff target's latest sealed round carries a
/// judgment with a `fix` disposition — the recorded continuation a
/// requeue must honor ahead of any arm-recorded or default role. A
/// judgment bound to a superseded round never routes: its
/// authorization is spent.
fn judgment_demands_fix(tx: &dyn ReadView, work_id: &WorkId) -> Result<bool, StoreError> {
    let Some(target) = current_target(tx, work_id)? else {
        return Ok(false);
    };
    let Some(round) = latest_round_for_target(tx, work_id, &target)? else {
        return Ok(false);
    };
    Ok(tx
        .judgment_for_round(&round.id)?
        .is_some_and(|j| j.decisions.iter().any(|d| d.choice == FindingChoice::Fix)))
}

/// Materialize the exact-set judgment the recorded `finding_decisions`
/// already satisfy (#787). The log's per-occurrence coverage — every
/// occurrence of the CURRENT target's latest complete sealed round
/// decided, latest row winning — resolves to one immutable judgment
/// inside the transaction that consumes it: the pause's requeue, an
/// operator `resume`, or a `release_judgment`. It is never written at
/// pause time so the operator's override window stays open until the
/// lane commits; a moved target or a stale round never materializes a
/// judgment the operator no longer faces.
fn record_judgment_if_covered(
    tx: &mut dyn TxView,
    work_id: &WorkId,
) -> Result<Option<RoundJudgment>, StoreError> {
    let Some(target) = current_target(tx, work_id)? else {
        return Ok(None);
    };
    let Some(round) = latest_round_for_target(tx, work_id, &target)? else {
        return Ok(None);
    };
    if round.completeness != "complete" || tx.judgment_for_round(&round.id)?.is_some() {
        return Ok(None);
    }
    let occurrences = tx.occurrences(&round.id)?;
    if occurrences.is_empty() {
        return Ok(None);
    }
    let recorded = tx.finding_decisions(&round.id)?;
    // Latest row per occurrence wins — the append-only log's re-decision
    // rule the review model specifies.
    let mut resolved: BTreeMap<&str, &FindingDecisionRecord> = BTreeMap::new();
    for d in &recorded {
        resolved.insert(d.occurrence_id.as_str(), d);
    }
    if !occurrences
        .iter()
        .all(|o| resolved.contains_key(o.id.as_str()))
    {
        return Ok(None);
    }
    let seq = tx.alloc_seq()?;
    let judgment = RoundJudgment {
        id: tx.alloc_id("jdg")?,
        work_id: work_id.clone(),
        round_id: round.id.clone(),
        set_digest: round.set_digest.clone(),
        decisions: occurrences
            .iter()
            .map(|o| {
                let d = resolved[o.id.as_str()];
                crate::command::FindingDecision {
                    occurrence_id: o.id.clone(),
                    choice: d.choice.clone(),
                    rationale: d.rationale.clone(),
                }
            })
            .collect(),
        // Attribution: a set the lane recorded alone names the machine
        // actor; any operator row names the latest decider.
        actor_id: if recorded
            .iter()
            .all(|d| d.actor_id == AUTO_DISPOSITION_ACTOR)
        {
            AUTO_DISPOSITION_ACTOR.into()
        } else {
            recorded
                .last()
                .map(|d| d.actor_id.clone())
                .unwrap_or_default()
        },
        seq,
    };
    tx.apply(&Effect::InsertRoundJudgment {
        judgment: judgment.clone(),
    })?;
    Ok(Some(judgment))
}

/// Requeue a `paused` Execution back through the queue while retaining
/// its reservations and charging the pause as human-decision waiting.
/// Shared by `resume` and recovery-intent firing so an automatic requeue
/// can never apply weaker guards than the Command path. Returns
/// `(effects, enqueued_seq, next_work_version)`.
fn paused_requeue_effects(
    tx: &mut dyn TxView,
    work: &Work,
    execution: &Execution,
    note: Option<&str>,
    now_unix_seconds: i64,
) -> Result<(Vec<Effect>, EventSequence, u64), StoreError> {
    let seq = tx.alloc_seq()?;
    let mut next = execution.clone();
    next.state = ExecutionState::Queued;
    next.enqueued_seq = seq;
    next.pause_reason = None;
    next.repair_prerequisites = vec![];
    next.close_pause_span(now_unix_seconds);
    // The operator's instruction rides the Execution until the next
    // Coding/Fix request mint consumes it (#704). A resume without
    // `--note` writes `None` so no stale note can reach a later
    // request; the non-Command callers pass the recorded note back so
    // a pending one is never silently dropped.
    next.resume_note = note.map(str::to_string);
    let mut reacquired_claims: Vec<IssueRef> = Vec::new();
    // A pause recorded by a conflict escalation discharges through the
    // resumed lane itself: the recorded obligation rebuilds the bounded
    // request — the same payload `trigger_conflict_repair` writes on a
    // queued re-entry — so the mint binds the recorded pair without a
    // fresh observation or a moved revision (#830). The blockers
    // re-checked at the `decide_resume` gate; the armed payload also
    // witnesses the episode for `conflict_episode_already_recorded`,
    // so a steady conflicted pair still mints exactly one repair.
    if let Some(request) = conflict_repair_obligation(tx, execution)? {
        next.next_role = Some(request.role());
        next.input.input = request.payload;
        // The paused successor an escalation minted holds no source
        // claims — a paused row owns none by rule — so the resumed
        // lane re-acquires them here, the same take `retry` and the
        // conflict successor mint perform: without them the repair
        // would write while another Work owns the Issue. Rows the
        // Work still holds (an active Execution paused in place
        // keeps its claims) are skipped — claim inserts conflict on
        // re-insert; a row a different Work owns fails closed.
        for issue in tx.issue_refs(&work.id)? {
            match tx.issue_claim(&issue)? {
                Some(owner) if owner == work.id => {}
                _ => reacquired_claims.push(issue),
            }
        }
    }
    // #787: recorded finding decisions that cover the current round
    // resolve to their judgment here, inside the consuming transaction —
    // an auto-disposed pause materializes its exact set the moment its
    // requeue or resume commits it.
    record_judgment_if_covered(tx, &work.id)?;
    // A `fix` disposition on the current round's judgment wires the
    // bounded fix account — the same continuation `release_judgment`
    // records — so a bare `resume` cannot starve it back into an
    // arm-recorded or default role (#574).
    if judgment_demands_fix(tx, &work.id)? {
        next.next_role = Some(InvocationRole::Fix);
    }
    // Repair disposition (#772): a bare `resume` on an
    // `invariant_violation` pause re-drives the bounded fix lane — the
    // violation pause that recorded no continuation held for an
    // operator answer, and repair IS that answer. Bound-proof pauses
    // already recorded their own `Fix` continuation at pause time;
    // `base_degradation` keeps the default (the change is not the
    // defect). Adopted Work owns no producing writer to repair
    // through — its hold stays the operator's.
    if next.next_role.is_none()
        && work.provenance != WorkProvenance::Adopted
        && work.change_binding.is_none()
    {
        let pause_reason = execution.pause_reason.clone().unwrap_or_default();
        let violation_pause = !pause_reason.is_empty()
            && tx.recovery_decisions(&work.id)?.iter().any(|d| {
                d.execution_id.as_ref() == Some(&execution.id)
                    && d.classification == "invariant_violation"
                    && d.detail == pause_reason
            });
        if violation_pause {
            // Enumerable standing evidence routes the bounded fix
            // lane. A pause predating item-level records — or one
            // whose judged subjects all went stale — cannot honestly
            // bind a Fix (its mint would refuse `evidence_missing`
            // and the override path refuses an empty standing set,
            // wedging the lane): the honest continuation is the
            // lane's own recovery for missing evidence — re-mint the
            // check so a fresh report re-judges the live subject and
            // re-pauses with enumerable ids, or clears the hold.
            let enumerable = !standing_violated_invariant_scopes(tx, work, execution)?.is_empty();
            next.next_role = Some(if enumerable {
                InvocationRole::Fix
            } else {
                InvocationRole::InvariantCheck
            });
        }
    }
    // A concrete role continuation supersedes an interrupted Waiting
    // lane; only the unarmed source-gate continuation restores it
    // (#892). A default Coding mint never silently replaces a
    // preserved verification/publication obligation.
    if next.paused_waiting_reason == Some(WaitingReason::TargetObservation) {
        // The target-observation wait is the continuation: requeue
        // restores Waiting(TargetObservation) instead of minting the
        // Review recorded before the wait-preserving pause.
        next.next_role = None;
    } else if next.next_role.is_some() {
        next.paused_waiting_reason = None;
    }
    // An operator decision releasing a target-move Review continuation is
    // an explicit authorization: admission would otherwise apply the
    // per-change automatic reassessment bound to the queued continuation
    // and re-pause before admitting. Record a durable marker whose
    // `decision_seq` is allocated after the queueing's `enqueued_seq` so
    // only the operator's own release bypasses the automatic bound; an
    // AutomaticRequeue firing through this same function records no
    // marker and stays bounded.
    let operator_authorized_review = next.next_role == Some(InvocationRole::Review)
        && execution
            .repair_prerequisites
            .iter()
            .any(|p| matches!(p, RepairPrerequisite::OperatorDecision))
        && review_target_move_reassessment_context(tx, work, execution, false)?.is_some();
    let mut next_work = work.clone();
    next_work.version += 1;
    let next_version = next_work.version;
    let mut effects = close_wait_effects(
        tx,
        &work.id,
        execution.paused_since_unix_seconds,
        now_unix_seconds,
    )?;
    effects.push(Effect::UpdateWork {
        work: next_work,
        expected: work.version,
    });
    if !reacquired_claims.is_empty() {
        effects.push(Effect::InsertIssueClaims {
            work_id: work.id.clone(),
            issues: reacquired_claims,
        });
    }
    effects.push(Effect::UpdateExecution {
        execution: next,
        expected_state: ExecutionState::Paused,
    });
    effects.push(Effect::ClearDeferral {
        execution_id: execution.id.clone(),
    });
    if operator_authorized_review {
        let usage = tx
            .work_usage(&work.id)?
            .unwrap_or_else(|| WorkUsage::new(&work.id));
        let decision_seq = tx.alloc_seq()?;
        effects.push(Effect::InsertRecoveryDecision {
            decision: RecoveryDecision {
                id: new_id("rd"),
                work_id: work.id.clone(),
                execution_id: Some(execution.id.clone()),
                classification: "operator_review_reassessment_authorization".into(),
                signature: Some(serde_json::json!({"operator_authorized": true}).to_string()),
                prerequisites: vec![],
                detail: format!(
                    "operator decision released the target-move Review hold on {}; \
                     the queued Review continuation is authorized to replace the stale \
                     round's charge",
                    execution.id.0
                ),
                usage_after: serde_json::to_value(&usage).unwrap_or_default(),
                seq: decision_seq,
            },
        });
    }
    Ok((effects, seq, next_version))
}

/// Usage-accounting effects for a commit that closes human-decision
/// waiting without settling the Work: `paused_since` is the open pause
/// span of an Execution leaving `paused`, and the Work's open
/// execution-less wait marker — if somehow set — folds and clears. At
/// most one `UpdateWorkUsage`.
fn close_wait_effects(
    tx: &dyn ReadView,
    work_id: &WorkId,
    paused_since: Option<i64>,
    now_unix_seconds: i64,
) -> Result<Vec<Effect>, StoreError> {
    wait_ledger_effects(tx, work_id, paused_since, None, now_unix_seconds)
}

/// Usage-accounting effects for a commit that settles `settling`
/// terminal: every closing wait folds, and when the Work then holds no
/// other nonterminal Execution and no open arm that could still mint a
/// successor, the execution-less wait marker opens — from there the
/// Work advances only on a human Command or a fresh external event, so
/// the wait is human-decision waiting, not automatic usage (#831).
/// `settling` names the Execution going terminal in this commit; on
/// effect-building paths it still reads nonterminal, so the liveness
/// check excludes it. `None` re-checks the marker with nothing
/// settling — the seam the last open arm's death owes.
fn settle_wait_effects(
    tx: &dyn ReadView,
    work_id: &WorkId,
    settling: Option<&ExecutionId>,
    paused_since: Option<i64>,
    now_unix_seconds: i64,
) -> Result<Vec<Effect>, StoreError> {
    wait_ledger_effects(tx, work_id, paused_since, Some(settling), now_unix_seconds)
}

/// The wait-ledger writes for one commit, at most one
/// `UpdateWorkUsage`: the closing pause span folds into
/// `human_wait_seconds_total`, the open execution-less wait marker
/// folds and clears, and — when `settling` is given — the marker
/// re-opens if the Work now holds no nonterminal Execution and no open
/// arm could still mint one. `dead_wait` is `None` on mint and
/// pause-exit paths where the marker must not (re)open: a successor is
/// arriving or a live Execution holds its own accounting.
fn wait_ledger_effects(
    tx: &dyn ReadView,
    work_id: &WorkId,
    paused_since: Option<i64>,
    dead_wait: Option<Option<&ExecutionId>>,
    now_unix_seconds: i64,
) -> Result<Vec<Effect>, StoreError> {
    let mut usage = tx
        .work_usage(work_id)?
        .unwrap_or_else(|| WorkUsage::new(work_id));
    let mut touched = false;
    // The closing pause span — human-decision waiting recorded while
    // the Execution sat `paused` — joins the ledger (#710).
    if let Some(since) = paused_since {
        usage.human_wait_seconds_total = usage
            .human_wait_seconds_total
            .saturating_add((now_unix_seconds - since).max(0) as u64);
        touched = true;
    }
    // The open execution-less wait folds into the same total and
    // clears (#831): a successor is being minted, a pause exit
    // re-entered a live Execution, or the re-check ran under a Work
    // that already holds one.
    let previous_open = usage.human_wait_open_since_unix_seconds.take();
    if let Some(since) = previous_open {
        usage.human_wait_seconds_total = usage
            .human_wait_seconds_total
            .saturating_add((now_unix_seconds - since).max(0) as u64);
        touched = true;
    }
    if let Some(settling) = dead_wait
        && usage.human_wait_open_since_unix_seconds.is_none()
        && execution_less_wait_opens(tx, work_id, settling)?
    {
        // A re-check carrying an older caller timestamp must never
        // move an existing anchor backwards; keep the prior anchor.
        usage.human_wait_open_since_unix_seconds =
            Some(previous_open.map_or(now_unix_seconds, |since| since.max(now_unix_seconds)));
        touched = true;
    }
    if touched {
        return Ok(vec![Effect::UpdateWorkUsage { usage }]);
    }
    Ok(vec![])
}

/// Whether the Work's execution-less wait marker opens with this
/// commit: no nonterminal Execution remains besides `settling` (the
/// one going terminal now — still nonterminal in pre-commit reads), and
/// no open (`pending`/`deferred`) arm is bound or bindable to the Work.
/// An open arm's deferral is the machinery's wait, not the operator's;
/// a live or `paused` Execution keeps its own accounting honest. Every
/// `change_bindings` row for the Work is consulted — a Work linked to
/// several changes must not lose an older binding's open arm to the
/// newest row's shadow (#831). `pub` so the store's upgrade backfill
/// can anchor markers by the identical predicate instead of a SQL
/// mirror that drifts each time a staleness rule lands (#831).
pub fn execution_less_wait_opens(
    tx: &dyn ReadView,
    work_id: &WorkId,
    settling: Option<&ExecutionId>,
) -> Result<bool, StoreError> {
    if tx
        .executions_for_work(work_id)?
        .iter()
        .any(|e| !e.state.is_terminal() && Some(&e.id) != settling)
    {
        return Ok(false);
    }
    for arm in tx.arms_for_work(work_id)? {
        if !arm.state.is_open() {
            continue;
        }
        // A `bound_work_id` naming this Work is stale linkage when the
        // arm's change has re-bound to a different Work — the gate
        // re-resolves the column on the arm's next eval, but until
        // then the row still reads as bound here (#831).
        if tx
            .change_binding(&arm.change.repository, arm.change.change_request.as_str())?
            .is_some_and(|live| live.work_id != *work_id)
        {
            continue;
        }
        return Ok(false);
    }
    if let Some(work) = tx.work(work_id)?
        && let Some(binding) = &work.change_binding
    {
        // The embedded adoption record is stale when the change's live
        // binding row names a different Work — the arm continues that
        // Work, not this one.
        let live = tx.change_binding(
            &binding.change.repository,
            binding.change.change_request.as_str(),
        )?;
        if !live.is_some_and(|b| b.work_id != *work_id)
            && tx
                .open_arm(
                    &binding.change.repository,
                    binding.change.change_request.as_str(),
                )?
                .is_some()
        {
            return Ok(false);
        }
    }
    for binding in tx.change_bindings_for_work(work_id)? {
        // A row shadowed by the change's live binding (a superseding
        // write landed under a different repository spelling) is stale
        // history — it can no longer hold this Work's wait closed.
        if tx
            .change_binding(&binding.repository, &binding.change_request)?
            .is_some_and(|live| {
                live.recorded_seq != binding.recorded_seq || live.work_id != binding.work_id
            })
        {
            continue;
        }
        if tx
            .open_arm(&binding.repository, &binding.change_request)?
            .is_some()
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Works whose embedded `works.change_binding` adoption record still
/// names `change` — the host-insensitive store-side narrowing plus the
/// canonical change confirmation shared by `wait_linked_works`
/// (collects the non-stale set an arm transition settles) and
/// `settle_stale_change_links` (collects the complementary stale set a
/// binding write settles). Single-sourced so a future staleness or
/// narrowing rule cannot drift the two sets; the complement holds
/// because every caller settles right after its binding write —
/// `settle_stale_change_links` compares against the `live_work_id`
/// the write just stored, which is the row `wait_linked_works` reads
/// back as the live binding (#831).
pub(crate) fn adoption_record_works(
    tx: &dyn ReadView,
    change: &ChangeRequestRef,
) -> Result<Vec<WorkId>, StoreError> {
    Ok(tx
        .works_bound_to_change(&change.repository, change.change_request.as_str())?
        .into_iter()
        .filter(|w| {
            w.change_binding
                .as_ref()
                .is_some_and(|b| b.change == *change)
        })
        .map(|w| w.id)
        .collect())
}

/// A binding write that re-points the change's live row at
/// `live_work_id` stales every other linkage the change still carries:
/// the superseded row's `prior_work_id`, any Work whose embedded
/// `works.change_binding` adoption record still names the change, and
/// any open arm whose `bound_work_id` no longer matches the live row.
/// `wait_linked_works` excludes stale-linked Works from an arm
/// transition's settle set by the same currency rule, so every
/// binding-write seam re-checks their waits — a Work whose linkage a
/// write just made stale never keeps a closed marker (#831). A fresh
/// bind (`expected_seq: 0`, `prior_work_id: None`) normally cannot
/// stale an embedded record — the record is written with its row —
/// but a record surviving a store-format backfill could exist without
/// one, so the call is unconditional at every seam.
///
/// Sibling `change_bindings` rows — non-canonical spellings the
/// upsert's `delete_shadow_binding_rows` sweep deletes — are
/// deliberately not walked here: their Works are healed by three
/// other mechanisms. The v42 upgrade backfill re-anchors every
/// unsettled marker through the same predicate (a closed marker is a
/// NULL anchor and a backfill target), `wait_linked_works` never
/// collects shadow-linked Works (sibling rows surface in none of its
/// three directions), and INV-004's convergence keeps new pairs from
/// forming.
pub(crate) fn settle_stale_change_links(
    tx: &mut dyn TxView,
    change: &ChangeRequestRef,
    live_work_id: &WorkId,
    prior_work_id: Option<WorkId>,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    let mut stale: Vec<WorkId> = Vec::new();
    if let Some(id) = prior_work_id.filter(|id| id != live_work_id) {
        stale.push(id);
    }
    // The adoption-record direction shares `wait_linked_works`'s
    // narrowing via `adoption_record_works` — on this direction the
    // stale set here is the exact complement of the live set arm
    // transitions collect.
    for work_id in adoption_record_works(tx, change)? {
        if work_id != *live_work_id && !stale.contains(&work_id) {
            stale.push(work_id);
        }
    }
    // The arm-bound direction: an open arm's `bound_work_id` is the
    // gate's copy of the live row's work_id at bind time, and a rebind
    // stales it by the same currency rule `wait_linked_works` applies
    // (its first leg collects the bound Work only while the live row
    // still names it). A Work linked only through a stale bound arm —
    // linkage left by a store written before the settle coverage
    // existed — is rechecked here in the same commit (#831).
    for arm in tx.arms_for_change(&change.repository, change.change_request.as_str())? {
        if !arm.state.is_open() {
            continue;
        }
        if let Some(work_id) = arm.bound_work_id
            && work_id != *live_work_id
            && !stale.contains(&work_id)
        {
            stale.push(work_id);
        }
    }
    for work_id in stale {
        settle_wait(tx, &work_id, None, None, now_unix_seconds)?;
    }
    Ok(())
}

/// The `settle_wait_effects` writes applied in the same transaction —
/// the twin for seams that settle directly instead of building an
/// effect vec.
pub(crate) fn settle_wait(
    tx: &mut dyn TxView,
    work_id: &WorkId,
    settling: Option<&ExecutionId>,
    paused_since: Option<i64>,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    for effect in settle_wait_effects(tx, work_id, settling, paused_since, now_unix_seconds)? {
        tx.apply(&effect)?;
    }
    Ok(())
}

/// The `close_wait_effects` writes applied in the same transaction —
/// the twin for mint seams that fold the open execution-less wait a
/// fresh nonterminal Execution closes.
pub(crate) fn close_wait(
    tx: &mut dyn TxView,
    work_id: &WorkId,
    paused_since: Option<i64>,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    for effect in close_wait_effects(tx, work_id, paused_since, now_unix_seconds)? {
        tx.apply(&effect)?;
    }
    Ok(())
}

/// The retirements a terminal decision owes the Work's `pending` host
/// intents: an Execution that can no longer attempt a write owns no
/// live effect — leaving the intent `pending` lets a later outbox pass
/// fire a dead Execution's write under whatever identity it finds
/// (#576). `pending` is only ever the never-attempted state here —
/// the write drain marks `unknown{attempt_started}` durably before the
/// remote mutation runs ([`gate_intent_write`]), so a crash mid-attempt
/// cannot leave an already-written effect reachable by this sweep.
/// `unknown` intents are never retired: an effect that may have landed
/// at the host stays reconcilable (lifecycle.md rule 6).
fn retire_pending_intent_effects(
    tx: &dyn ReadView,
    work_id: &WorkId,
) -> Result<Vec<Effect>, StoreError> {
    Ok(tx
        .action_intents()?
        .into_iter()
        .filter(|i| i.work_id == *work_id && i.status == HostActionStatus::Pending)
        .map(|i| Effect::UpdateHostActionIntent {
            action_id: i.action_id,
            status: HostActionStatus::Retired {
                reason: "execution_terminal".into(),
            },
            authenticated_actor: None,
            effects: vec![],
        })
        .collect())
}

/// Tombstone the Work's `pending` host intents in this transaction —
/// the apply-side twin of [`retire_pending_intent_effects`].
fn retire_pending_intents(tx: &mut dyn TxView, work_id: &WorkId) -> Result<(), StoreError> {
    for effect in retire_pending_intent_effects(tx, work_id)? {
        tx.apply(&effect)?;
    }
    Ok(())
}

/// The verdict the write drain's admission gate hands back for one
/// intent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntentWriteGate {
    /// The intent's durable state admits a write attempt under a live
    /// owning Execution — proceed to the guarded write. With
    /// `mark_attempt_started` the status is now
    /// `unknown{attempt_started}`; otherwise it stays `pending` (or
    /// `unknown`, for a reconciled re-attempt).
    Proceed,
    /// No remote write may run: the intent is settled, tombstoned, or
    /// owned by a terminal or non-live (`stopping`/`uncertain`)
    /// Execution — the drain is done with it for this pass; a held row
    /// stays `pending` for a later one.
    Resolve,
}

/// Admission gate for a write drain's remote mutation, evaluated
/// inside a single transaction so the status re-check and the status
/// write are atomic — a receipt landing between the drain's snapshot
/// read and this gate is never clobbered by the tombstone or the
/// attempt mark (#576).
///
/// Two call points frame every guarded write:
///
/// - at attempt entry (`mark_attempt_started = false`): a `pending`
///   intent whose latest Execution is terminal is tombstoned `retired`
///   in place — the durable belt for rows stranded before the
///   decision-side retire existed;
/// - immediately before the remote mutation (`true`): the intent is
///   first recorded `unknown{attempt_started}` — the durable mark that
///   makes `pending` mean *never attempted*. A crash between mark and
///   mutation leaves a reconcilable `unknown`, never a `pending`
///   intent a terminal decision could retire while its write may have
///   landed (lifecycle.md rule 6).
///
/// `unknown` intents are never tombstoned here — an effect that may
/// have landed stays reconcilable; a non-live Execution merely refuses
/// the re-attempt.
///
/// A non-live latest Execution — `stopping` or `uncertain`, the
/// cancel-request→terminal-settle or repair-stop window — refuses the
/// attempt without tombstoning: the row holds `pending` for the
/// settle-side retire (#586) or a resumed parent (#453).
///
/// The gate resolves silently in three shapes: an intent row absent
/// from the store (drains only ever pass intents they just read from
/// `action_intents`), a `pending` or `unknown` row under a non-live
/// latest Execution (held, never fired), and any settled status
/// (`applied`/`failed`/`unsupported`/`retired`, or `unknown` under a
/// terminal Execution) — the row's owner already resolved it.
pub fn gate_intent_write(
    store: &impl Store,
    work_id: &WorkId,
    action_id: &str,
    mark_attempt_started: bool,
) -> Result<IntentWriteGate, StoreError> {
    store.transact(|tx| {
        let Some(intent) = tx
            .action_intents()?
            .into_iter()
            .find(|i| i.action_id == action_id && i.work_id == *work_id)
        else {
            return Ok(IntentWriteGate::Resolve);
        };
        let latest = tx
            .executions_for_work(work_id)?
            .into_iter()
            .max_by_key(|execution| execution.ordinal);
        let terminal = latest
            .as_ref()
            .is_some_and(|execution| execution.state.is_terminal());
        let live = latest
            .as_ref()
            .is_none_or(|execution| execution.state.is_live());
        match intent.status {
            HostActionStatus::Pending => {
                if terminal {
                    tx.apply(&Effect::UpdateHostActionIntent {
                        action_id: action_id.to_string(),
                        status: HostActionStatus::Retired {
                            reason: "execution_terminal".into(),
                        },
                        authenticated_actor: None,
                        effects: vec![],
                    })?;
                    Ok(IntentWriteGate::Resolve)
                } else if !live {
                    Ok(IntentWriteGate::Resolve)
                } else {
                    if mark_attempt_started {
                        tx.apply(&Effect::UpdateHostActionIntent {
                            action_id: action_id.to_string(),
                            status: HostActionStatus::Unknown {
                                reason: "attempt_started".into(),
                            },
                            authenticated_actor: None,
                            effects: vec![],
                        })?;
                    }
                    Ok(IntentWriteGate::Proceed)
                }
            }
            HostActionStatus::Unknown { .. } if live => Ok(IntentWriteGate::Proceed),
            _ => Ok(IntentWriteGate::Resolve),
        }
    })
}

fn decide_cancel(
    tx: &mut dyn TxView,
    work_id: &WorkId,
    expected_version: WorkVersion,
    execution_id: Option<&ExecutionId>,
    now_unix_seconds: i64,
) -> Verdict {
    let work = match check_work(tx, work_id, expected_version)? {
        Ok(w) => w,
        Err(mut d) => {
            fix_command_id(tx, &mut d);
            return Ok((d, vec![]));
        }
    };
    // A supplied target Execution must be the Work's current one — active
    // while a live Execution exists, or the last settled Execution when the
    // Work is terminal — before either branch below commits any effect (#910).
    if let Some(named) = execution_id {
        let current = crate::projection::current_execution(tx, work_id)?;
        if current.as_ref().map(|e| &e.id) != Some(named) {
            return Ok((
                rejected_now(
                    tx,
                    RejectionCode::Ineligible,
                    Some(work_id.clone()),
                    vec!["execution_id is not the active Execution".into()],
                ),
                vec![],
            ));
        }
    }
    let Some(execution) = tx.active_execution(work_id)? else {
        // A second cancel against a Work already carrying the durable
        // terminal intent is the documented accepted no-op with no new
        // version. A terminal Work that has not yet recorded cancellation
        // (for example `failed`/`succeeded` with a pending review arm, or
        // a legacy row) records the intent and closes its open arms now
        // (#910), so a later automatic arm evaluation cannot mint a
        // review successor for the cancelled Work.
        if work.terminal_intent.is_some() {
            let command_id = CommandId(tx.alloc_id("cmd")?);
            let seq = tx.alloc_seq()?;
            return Ok((
                CommandDecision::Accepted {
                    command_id,
                    work_id: Some(work_id.clone()),
                    work_version: Some(work.version),
                    effect: CommandEffect::StateChanged,
                    committed_at: seq,
                },
                vec![],
            ));
        }
        let seq = tx.alloc_seq()?;
        let command_id = CommandId(tx.alloc_id("cmd")?);
        let mut next_work = work.clone();
        next_work.version += 1;
        next_work.terminal_intent = Some(WorkTerminalIntent::Cancelled);
        next_work.terminal_intent_seq = Some(seq);
        let bump = Effect::UpdateWork {
            work: next_work.clone(),
            expected: work.version,
        };
        let release_claims = Effect::ReleaseIssueClaims {
            work_id: work_id.clone(),
        };
        crate::arm::close_arms_for_cancelled_work(tx, &work, now_unix_seconds)?;
        let retire = retire_pending_intent_effects(tx, work_id)?;
        let mut effects = vec![bump, release_claims];
        effects.extend(retire);
        effects.extend(settle_wait_effects(
            tx,
            work_id,
            None,
            None,
            now_unix_seconds,
        )?);
        return Ok((
            CommandDecision::Accepted {
                command_id,
                work_id: Some(work_id.clone()),
                work_version: Some(next_work.version),
                effect: CommandEffect::StateChanged,
                committed_at: seq,
            },
            effects,
        ));
    };
    // A stop already in flight under cancel/fail keeps its recorded
    // cause: the contract's idempotent no-op. A stop the sweep started
    // with `desired_action=fail` is not itself an operator cancellation,
    // so the operator's cancel records durable Work-level terminal intent
    // (and closes open arms) on the first cancel — even though the
    // Execution continues stopping to its recorded `failed` cause (#910).
    // A repeat cancel against an already intended Work stays a no-op with
    // no new version.
    if matches!(
        (&execution.state, &execution.desired_action),
        (
            ExecutionState::Stopping | ExecutionState::Uncertain,
            Some(DesiredAction::Cancel | DesiredAction::Fail)
        )
    ) {
        let command_id = CommandId(tx.alloc_id("cmd")?);
        let seq = tx.alloc_seq()?;
        // A recorded cancel whose stop preconditions are already proven
        // by durable rows settles here without waiting for another fact
        // (#566): the wedged lane frees its slot while the endpoint is
        // unreachable, and every unproven shape keeps the stopping path.
        if execution.desired_action == Some(DesiredAction::Cancel)
            && cancel_settle_ready(tx, &work, &execution)?
        {
            let mut next_work = work.clone();
            next_work.version += 1;
            if next_work.terminal_intent.is_none() {
                next_work.terminal_intent = Some(WorkTerminalIntent::Cancelled);
                next_work.terminal_intent_seq = Some(seq);
            }
            let bump = Effect::UpdateWork {
                work: next_work.clone(),
                expected: work.version,
            };
            let release_claims = Effect::ReleaseIssueClaims {
                work_id: work_id.clone(),
            };
            crate::arm::close_arms_for_cancelled_work(tx, &work, now_unix_seconds)?;
            let retire = retire_pending_intent_effects(tx, work_id)?;
            let effects = cancel_settle_effects(
                tx,
                bump,
                release_claims,
                retire,
                &execution,
                seq,
                "cancelled; writer stop already proven",
                now_unix_seconds,
            )?;
            return Ok((
                CommandDecision::Accepted {
                    command_id,
                    work_id: Some(work_id.clone()),
                    work_version: Some(next_work.version),
                    effect: CommandEffect::StateChanged,
                    committed_at: seq,
                },
                effects,
            ));
        }
        if work.terminal_intent.is_none() {
            let mut next_work = work.clone();
            next_work.version += 1;
            next_work.terminal_intent = Some(WorkTerminalIntent::Cancelled);
            next_work.terminal_intent_seq = Some(seq);
            let bump = Effect::UpdateWork {
                work: next_work.clone(),
                expected: work.version,
            };
            crate::arm::close_arms_for_cancelled_work(tx, &work, now_unix_seconds)?;
            let retire = retire_pending_intent_effects(tx, work_id)?;
            let mut effects = vec![bump];
            effects.extend(retire);
            return Ok((
                CommandDecision::Accepted {
                    command_id,
                    work_id: Some(work_id.clone()),
                    work_version: Some(next_work.version),
                    effect: CommandEffect::StateChanged,
                    committed_at: seq,
                },
                effects,
            ));
        }
        return Ok((
            CommandDecision::Accepted {
                command_id,
                work_id: Some(work_id.clone()),
                work_version: Some(work.version),
                effect: CommandEffect::StateChanged,
                committed_at: seq,
            },
            vec![],
        ));
    }
    let seq = tx.alloc_seq()?;
    let command_id = CommandId(tx.alloc_id("cmd")?);
    let mut next_work = work.clone();
    next_work.version += 1;
    // A legacy nonterminal Execution still sitting under an already
    // cancelled Work is stoppable, but its stop must not move the
    // original cancellation's `work_terminal` Attention boundary (#910).
    if next_work.terminal_intent.is_none() {
        next_work.terminal_intent = Some(WorkTerminalIntent::Cancelled);
        next_work.terminal_intent_seq = Some(seq);
    }
    let bump = Effect::UpdateWork {
        work: next_work.clone(),
        expected: work.version,
    };
    let release_claims = Effect::ReleaseIssueClaims {
        work_id: work_id.clone(),
    };
    // Operator cancellation closes every open arm bound to this Work in
    // the decision commit (#910): the arm ledger records
    // `skipped{work_cancelled}` and no reconciler pass may keep a
    // review obligation alive for the terminal Work. Applied directly
    // so the settle-wait effects below observe the arms already closed
    // (the attempt savepoint rolls them back with any apply failure).
    crate::arm::close_arms_for_cancelled_work(tx, &work, now_unix_seconds)?;
    // A cancel revokes the Work's unattempted writes with the decision:
    // the tombstone commits with the terminal transition (or the
    // stopping intent), so a `pending` intent can never outlive its
    // owning Execution and fire under a later drain (#576). `unknown`
    // intents are untouched — an effect that may have landed stays
    // reconcilable.
    let retire = retire_pending_intent_effects(tx, work_id)?;
    // A no-op arm reports the stored version — returning a version the
    // commit did not produce would strand the caller's next precondition.
    let accept = |effects: Vec<Effect>, next_version: u64| {
        (
            CommandDecision::Accepted {
                command_id: command_id.clone(),
                work_id: Some(work_id.clone()),
                work_version: Some(next_version),
                effect: CommandEffect::StateChanged,
                committed_at: seq,
            },
            effects,
        )
    };
    match execution.state {
        ExecutionState::Queued => {
            let mut next = execution.clone();
            next.state = ExecutionState::Cancelled;
            next.paused_waiting_reason = None;
            next.terminal_code = Some("cancelled".into());
            next.outcome = Some(Outcome {
                state: ExecutionState::Cancelled,
                code: Some("cancelled".into()),
                detail: Some("cancelled while queued".into()),
                evidence_refs: vec![],
                recorded_seq: seq,
            });
            // A resumed Execution is requeued while retaining its
            // reservations; cancelling it must release them here —
            // execution-held claims have no TTL to reclaim them later.
            let mut effects = vec![
                bump,
                release_claims,
                Effect::UpdateExecution {
                    execution: next,
                    expected_state: ExecutionState::Queued,
                },
                Effect::ReleaseSlot {
                    execution_id: execution.id.clone(),
                },
                Effect::ClearDeferral {
                    execution_id: execution.id.clone(),
                },
                Effect::DeleteReservations {
                    resource_keys: resources_keys_of(tx, &execution)?,
                    holder: ReservationHolder::Execution {
                        execution_id: execution.id.clone(),
                    },
                },
            ];
            effects.extend(retire);
            // The settle may leave the Work with nothing able to act —
            // the execution-less wait opens in the same commit (#831).
            effects.extend(settle_wait_effects(
                tx,
                work_id,
                Some(&execution.id),
                None,
                now_unix_seconds,
            )?);
            Ok(accept(effects, next_work.version))
        }
        ExecutionState::Paused => {
            // No writer can act: direct cancellation, reservation released.
            let mut next = execution.clone();
            next.state = ExecutionState::Cancelled;
            next.paused_waiting_reason = None;
            next.terminal_code = Some("cancelled".into());
            next.outcome = Some(Outcome {
                state: ExecutionState::Cancelled,
                code: Some("cancelled".into()),
                detail: Some("cancelled while paused".into()),
                evidence_refs: vec![],
                recorded_seq: seq,
            });
            // The release is defensive: `paused` holds no slot or deferral
            // under the lifecycle contract, but a `queued` Execution that
            // still carried a retained row could inherit it through
            // `Queued → Paused` (#593) — and a terminal Execution is never
            // a deferred one either.
            let mut effects = vec![
                bump,
                release_claims,
                Effect::UpdateExecution {
                    execution: next,
                    expected_state: ExecutionState::Paused,
                },
                Effect::ReleaseSlot {
                    execution_id: execution.id.clone(),
                },
                Effect::ClearDeferral {
                    execution_id: execution.id.clone(),
                },
                Effect::DeleteReservations {
                    resource_keys: resources_keys_of(tx, &execution)?,
                    holder: ReservationHolder::Execution {
                        execution_id: execution.id.clone(),
                    },
                },
            ];
            effects.extend(retire);
            // The open pause span folds here — the span was human-
            // decision waiting, and `cancelled` closes it — and the
            // execution-less wait opens if nothing else can act (#831).
            effects.extend(settle_wait_effects(
                tx,
                work_id,
                Some(&execution.id),
                execution.paused_since_unix_seconds,
                now_unix_seconds,
            )?);
            Ok(accept(effects, next_work.version))
        }
        ExecutionState::Waiting if execution.desired_action == Some(DesiredAction::Fail) => {
            // A failure already in flight keeps its cause: the
            // desired=fail record is never overwritten by a cancel.
            let mut effects = vec![bump];
            effects.extend(retire);
            Ok(accept(effects, next_work.version))
        }
        // `waiting` settles `cancelled` directly when no writer, launch, or
        // external effect can still act (lifecycle.md): the records a stop
        // proof would consult are already durable, so the settle needs no
        // endpoint — a wedged `waiting`/`reconciliation` lane frees its slot
        // even with the remote side unreachable (#566).
        ExecutionState::Waiting if cancel_settle_ready(tx, &work, &execution)? => {
            let effects = cancel_settle_effects(
                tx,
                bump,
                release_claims,
                retire,
                &execution,
                seq,
                "cancelled while waiting; writer and effects already settled",
                now_unix_seconds,
            )?;
            Ok(accept(effects, next_work.version))
        }
        ExecutionState::Ready | ExecutionState::Running | ExecutionState::Waiting => {
            let mut next = execution.clone();
            next.state = ExecutionState::Stopping;
            next.desired_action = Some(DesiredAction::Cancel);
            let mut effects = vec![
                bump,
                Effect::UpdateExecution {
                    execution: next,
                    expected_state: execution.state.clone(),
                },
            ];
            effects.extend(retire);
            Ok(accept(effects, next_work.version))
        }
        ExecutionState::Uncertain => {
            if cancel_settle_ready(tx, &work, &execution)? {
                // The fresh cancel is already satisfied by durable records;
                // settle without waiting for another fact (#566).
                let effects = cancel_settle_effects(
                    tx,
                    bump,
                    release_claims,
                    retire,
                    &execution,
                    seq,
                    "cancelled; writer and effects already settled",
                    now_unix_seconds,
                )?;
                Ok(accept(effects, next_work.version))
            } else if matches!(
                execution.desired_action,
                Some(DesiredAction::Cancel) | Some(DesiredAction::Fail)
            ) {
                // Desired fail/cancel already in progress and still
                // unproven: accepted no-op.
                Ok(accept(vec![], work.version))
            } else {
                let mut next = execution.clone();
                next.desired_action = Some(DesiredAction::Cancel);
                let mut effects = vec![
                    bump,
                    Effect::UpdateExecution {
                        execution: next,
                        expected_state: ExecutionState::Uncertain,
                    },
                ];
                effects.extend(retire);
                Ok(accept(effects, next_work.version))
            }
        }
        ExecutionState::Stopping => {
            if matches!(
                execution.desired_action,
                Some(DesiredAction::Cancel) | Some(DesiredAction::Fail)
            ) {
                // A cancel/fail stop already recorded keeps its cause:
                // the contract's idempotent no-op (lifecycle.md).
                Ok(accept(vec![], work.version))
            } else {
                // A repair-pause or continue stop in flight loses to
                // the operator's cancel — that desire only reaches
                // `paused`, and a `paused` Execution's `pending` writes
                // stay live for the next drain (post-restart included).
                // Recording `cancel` makes the writer-gone settle land
                // `cancelled`, and the unattempted writes tombstone
                // with the decision rather than the terminal record
                // (#576).
                let mut next = execution.clone();
                next.desired_action = Some(DesiredAction::Cancel);
                let mut effects = vec![
                    bump,
                    Effect::UpdateExecution {
                        execution: next,
                        expected_state: ExecutionState::Stopping,
                    },
                ];
                effects.extend(retire);
                Ok(accept(effects, next_work.version))
            }
        }
        ExecutionState::Succeeded | ExecutionState::Failed | ExecutionState::Cancelled => {
            Ok(accept(vec![], work.version))
        }
    }
}

/// Whether a cancel's settle preconditions are already durable: every
/// recorded Invocation is a resolved writer — none can still act — no
/// delivery-bound host effect is outstanding, no publication/signal
/// obligation blocks terminal settlement, and every owned child the
/// lane owes is accounted. All tests read committed rows only, so the
/// check needs no endpoint, transport, or process fact: that is what
/// lets it free a wedged lane while the remote side is unreachable
/// (#566).
fn cancel_settle_ready(
    tx: &mut dyn TxView,
    work: &Work,
    execution: &Execution,
) -> Result<bool, StoreError> {
    // A lane with no request and no Invocation row was never dispatched:
    // the writerless stop path (`settle_writerless_stop`) owns that
    // shape, so a bare cancel keeps its documented stopping transition
    // rather than settling an empty lane here.
    if tx.requests_for_execution(&execution.id)?.is_empty()
        && tx.invocations_for_execution(&execution.id)?.is_empty()
    {
        return Ok(false);
    }
    if !writers_proven_gone(tx, execution)? {
        return Ok(false);
    }
    if in_flight_dispatch(tx, execution)? {
        return Ok(false);
    }
    if !crate::projection::settlement_blocking_actions(tx, &execution.work_id)?.is_empty() {
        return Ok(false);
    }
    if !crate::publication::settle_blocking_publications(tx, work)?.is_empty()
        || !crate::signal::settle_blocking_signals(tx, work)?.is_empty()
    {
        return Ok(false);
    }
    settle_children_accounted(tx, execution)
}

/// Whether a recorded request can still land a live writer: it has no
/// Invocation yet but already carries remote dispatch state — a worker
/// request body, an executor binding, or an issued operation. The
/// remote consume commit (Invocation + consumed mark) lands only after
/// the `started` receipt, so this window is durable-visible and a
/// settle inside it would release the slot under a writer about to
/// exist (#566). Only unconsumed requests count: a consumed request is
/// terminally refused or gated — its recorded markers are history,
/// never a launch still owed.
fn in_flight_dispatch(tx: &mut dyn TxView, execution: &Execution) -> Result<bool, StoreError> {
    for request in tx.pending_requests()? {
        if request.execution_id != execution.id {
            continue;
        }
        if tx.worker_request_body(&request.request_id)?.is_some()
            || tx.executor_binding(&request.request_id)?.is_some()
            || !tx
                .executor_operations_for_request(&request.request_id)?
                .is_empty()
        {
            return Ok(true);
        }
    }
    // A consumed request whose remote `start` was already issued but
    // never committed its Invocation can still leave a live remote
    // writer: that marker is not history. Other consumed markers (a
    // refused dispatch binding) are history and never hold the slot.
    for request in tx.requests_for_execution(&execution.id)? {
        if tx.invocation_for_request(&request.request_id)?.is_some() {
            continue;
        }
        if tx
            .executor_operations_for_request(&request.request_id)?
            .iter()
            .any(|o| o.operation_kind == crate::executor::OperationKind::Start)
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether the durable record proves no writer can still act: every
/// recorded Invocation is resolved AND carries stop proof. A resolved
/// record is not stop proof on its own (the same rule `drive_stops`
/// applies): an unverified `Exited` report resolves the Invocation while
/// a local process may still run, so a local writer with recorded
/// identities needs the durable-intent → signal → inspect loop — not a
/// direct settle — before the release. A remote-bound writer's proof is
/// the bound terminal receipt its resolution already required, and a
/// local writer that never recorded an identity never ran.
fn writers_proven_gone(tx: &mut dyn TxView, execution: &Execution) -> Result<bool, StoreError> {
    for invocation in tx.invocations_for_execution(&execution.id)? {
        if invocation.state.is_unresolved_writer() {
            return Ok(false);
        }
        if tx.executor_binding(&invocation.request_id)?.is_none()
            && (invocation.process_identity.is_some() || !invocation.descendants.is_empty())
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Whether every child the Execution still owes a terminal commit is
/// accounted: a `Done` writer's declared artifacts each carry a durable
/// handoff row in a closed state — `invalid`, or `acknowledged` *with*
/// its declared verification evidence recorded. The `stopping` lane is
/// what keeps the Execution nonterminal so the handoff drive (export,
/// declared verification, claim check) can close the row — a `cancel`
/// that settled directly would orphan that owed work, which only runs
/// while the Execution stays nonterminal (#566). `acknowledged` alone
/// is not closed: the row commits in that state *before* the drive's
/// verification pass records anything (remote collection inserts it
/// there directly), so the owed checks are tested separately. Only
/// recorded rows count for a remote-bound writer — an uncollected
/// remote artifact mints none — while a missing local row is the
/// pending window between finish and the drive, never absence: a local
/// writer's owed rows exist whether the dispatch was v1 or v2, and
/// blocking only falls back to the `stopping` path the lane settles
/// through anyway, so it can never wedge what a live coordinator can
/// drive.
fn settle_children_accounted(
    tx: &mut dyn TxView,
    execution: &Execution,
) -> Result<bool, StoreError> {
    for invocation in tx.invocations_for_execution(&execution.id)? {
        if invocation.state != InvocationState::Done || invocation.required_artifacts.is_empty() {
            continue;
        }
        let body = tx.worker_request_body(&invocation.request_id)?;
        let remote = tx.executor_binding(&invocation.request_id)?.is_some();
        for required in &invocation.required_artifacts {
            let artifact_id = format!("{}/{}", invocation.id.0, required.kind);
            match tx.artifact_handoff(&artifact_id)? {
                Some(row) if row.state == HandoffState::Invalid => {}
                Some(row) if row.state == HandoffState::Acknowledged => {
                    if !verification_accounted(tx, execution, &invocation, body.as_ref(), &row)? {
                        return Ok(false);
                    }
                }
                Some(_) => return Ok(false),
                None if !remote => return Ok(false),
                None => {}
            }
        }
    }
    Ok(true)
}

/// Whether every declared verification command an `acknowledged`
/// handoff row owes already carries covering terminal evidence — the
/// same argv/produced match `run_verifications` applies before it
/// counts a requirement settled. A remote-pending marker and an
/// `Inconclusive` run are owed work, not evidence: both block, since a
/// live executor could still land the run the marker names and only a
/// nonterminal Execution seeds the drive that collects it.
fn verification_accounted(
    tx: &mut dyn TxView,
    execution: &Execution,
    invocation: &Invocation,
    body: Option<&crate::worker_v2::WorkerRequestBody>,
    row: &ArtifactHandoff,
) -> Result<bool, StoreError> {
    // The declared argv is the immutable v2 request body's when one is
    // recorded, else the bound spec revision's — the same pair the
    // handoff drive seeds from. A body that fails its integrity check
    // or does not parse is corrupt durable state, never an empty
    // declaration.
    let declared = match body {
        Some(body) => {
            if !body.verifies() {
                return Ok(false);
            }
            let Ok(request) = WorkerRequestV2::parse(&body.canonical_body) else {
                return Ok(false);
            };
            request.verification_argv().to_vec()
        }
        None => {
            let Some(request) = tx.request(&invocation.request_id)? else {
                return Ok(false);
            };
            let Some(spec) = tx.spec(&execution.work_id, Some(request.spec_revision))? else {
                return Ok(false);
            };
            spec.payload.verification_argv.clone()
        }
    };
    let results = tx.verification_results(&row.artifact_id)?;
    for (i, argv) in declared.iter().enumerate() {
        if argv.is_empty() {
            continue;
        }
        let requirement = format!("verification_argv[{i}]");
        let covered = results.iter().any(|r| {
            r.requirement == requirement
                && r.argv == *argv
                && Some(&r.produced) == row.produced.as_ref()
                && (r.result.is_terminal()
                    || crate::domain::is_conflict_bound_marker(&r.environment_digest))
        });
        if !covered {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The terminal `cancelled` commit for an Execution whose settle
/// preconditions are already durable — the same shape
/// `settle_after_writer_gone` emits on a fresh proof (cancelled outcome,
/// slot released, reservations and issue claims released), plus the
/// `fail_terminal` invariant that a terminal Execution is never a
/// deferred one (#566).
#[allow(clippy::too_many_arguments)]
fn cancel_settle_effects(
    tx: &mut dyn TxView,
    bump: Effect,
    release_claims: Effect,
    retire: Vec<Effect>,
    execution: &Execution,
    seq: i64,
    detail: &str,
    now_unix_seconds: i64,
) -> Result<Vec<Effect>, StoreError> {
    let mut next = execution.clone();
    next.state = ExecutionState::Cancelled;
    next.waiting_reason = None;
    next.paused_waiting_reason = None;
    next.terminal_code = Some("cancelled".into());
    next.desired_action = None;
    next.stop_cause = None;
    next.uncertain_since_unix_seconds = None;
    next.outcome = Some(Outcome {
        state: ExecutionState::Cancelled,
        code: Some("cancelled".into()),
        detail: Some(detail.into()),
        evidence_refs: vec![],
        recorded_seq: seq,
    });
    let mut effects = vec![
        bump,
        release_claims,
        Effect::UpdateExecution {
            execution: next,
            expected_state: execution.state.clone(),
        },
        Effect::ReleaseSlot {
            execution_id: execution.id.clone(),
        },
        Effect::ClearDeferral {
            execution_id: execution.id.clone(),
        },
        Effect::DeleteReservations {
            resource_keys: resources_keys_of(tx, execution)?,
            holder: ReservationHolder::Execution {
                execution_id: execution.id.clone(),
            },
        },
    ];
    effects.extend(retire);
    effects.extend(settle_wait_effects(
        tx,
        &execution.work_id,
        Some(&execution.id),
        execution.paused_since_unix_seconds,
        now_unix_seconds,
    )?);
    Ok(effects)
}

/// The artifact verdict the producing writer's durable record already
/// carries, for `settle_after_writer_gone`'s `continue` arm. The
/// finish reports artifact facts before the terminal process fact, so
/// a writer proven gone in this settle already carries its artifact
/// evidence. The producing-Invocation binding is the same
/// `assess_completion` applies: a fact under a superseded writer is
/// stale evidence that never owes this lane a settlement (#566).
enum SettleArtifactVerdict {
    /// A required slot can never hold the producing Invocation's bound
    /// evidence — the same structural refusal `assess_completion`
    /// settles as `artifact_unfulfillable`.
    Unfulfillable { reason: String },
    /// A required artifact's latest fact is `missing`/`corrupt` —
    /// recoverable within the bounded policy, not a reason to
    /// escalate the stopped lane to an operator decision.
    Recoverable,
}

fn settle_artifact_verdict(
    tx: &mut dyn TxView,
    execution: &Execution,
) -> Result<Option<SettleArtifactVerdict>, StoreError> {
    let invocations = tx.invocations_for_execution(&execution.id)?;
    let Some(producing) = invocations.iter().rposition(|i| {
        matches!(i.role, InvocationRole::Coding | InvocationRole::Fix)
            && i.state == InvocationState::Done
    }) else {
        return Ok(None);
    };
    let writer = &invocations[producing];
    if let Some(reason) = unfulfillable_artifact(tx, &execution.id, writer)? {
        return Ok(Some(SettleArtifactVerdict::Unfulfillable { reason }));
    }
    let observations = tx.observations_for_execution(&execution.id)?;
    Ok(writer
        .required_artifacts
        .iter()
        .any(|required| {
            matches!(
                latest_artifact_fact(&observations, writer, &required.kind),
                Some(
                    ArtifactFact::Missing
                        | ArtifactFact::Corrupt { .. }
                        | ArtifactFact::ManifestDebris { .. }
                )
            )
        })
        .then_some(SettleArtifactVerdict::Recoverable))
}

/// The recorded operator answer to an `automatic_time_exhausted` halt
/// (#709): extend the Work's recorded `automatic_time_limit_seconds` by an
/// explicitly authorized amount. Consumed `automatic_seconds_used` is
/// preserved — the decision writes the policy field and the recovery
/// ledger, never the usage counters (halt-recovery-policy.md §8 names
/// this "the existing explicitly-authorized Work-policy-change path"). A
/// Work need not be exhausted to extend; the ceiling comparison reads
/// the recorded policy, so the widened bound applies everywhere the next
/// gate evaluates. The widened bound must exceed the automatic seconds
/// consumed at decision time — derived the way the ceiling gates read
/// it, with an Execution's still-open pause charged as human-decision
/// waiting, never automatic usage: an extension that leaves the ceiling
/// at-or-below `automatic_seconds_used` cannot deliver the recorded
/// outcome — a `retry` that can dispatch — so it is refused
/// `invalid_request` with the consumed figure named in the evidence.
fn decide_extend_budget(
    tx: &mut dyn TxView,
    req: &CommandRequest,
    work_id: &WorkId,
    expected_version: WorkVersion,
    additional_seconds: u64,
    rationale: &str,
    now_unix_seconds: i64,
) -> Verdict {
    let work = match check_work(tx, work_id, expected_version)? {
        Ok(w) => w,
        Err(mut d) => {
            fix_command_id(tx, &mut d);
            return Ok((d, vec![]));
        }
    };
    if additional_seconds == 0 {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work_id.clone()),
                vec!["extend-budget requires a positive additional_seconds".into()],
            ),
            vec![],
        ));
    }
    let previous_limit = work.policy.automatic_time_limit_seconds;
    let Some(new_limit) = previous_limit.checked_add(additional_seconds) else {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work_id.clone()),
                vec!["extend-budget overflows automatic_time_limit_seconds".into()],
            ),
            vec![],
        ));
    };
    if rationale.trim().is_empty() {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work_id.clone()),
                vec!["extend-budget requires a rationale".into()],
            ),
            vec![],
        ));
    }
    // The rationale lands verbatim on the durable ledger — bound it
    // like the resume note: the refusal names a length and a content
    // digest, never the operator's text.
    if rationale.len() > MAX_EXTEND_BUDGET_RATIONALE_BYTES {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work_id.clone()),
                vec![format!(
                    "extend-budget rationale exceeds {MAX_EXTEND_BUDGET_RATIONALE_BYTES} \
                     bytes: {} bytes, sha256:{}",
                    rationale.len(),
                    sha256_hex("extend-budget-rationale-v1", rationale.as_bytes()),
                )],
            ),
            vec![],
        ));
    }
    // The usage snapshot rides the decision row for audit; nothing in it
    // is touched — consumed automatic time stays cumulative.
    let usage = tx
        .work_usage(work_id)?
        .unwrap_or_else(|| WorkUsage::new(work_id));
    // Sufficiency against the same derivation every ceiling gate reads:
    // a widened bound at-or-below the automatic seconds already consumed
    // leaves the next `retry` instantly re-failing the unchanged gate —
    // the documented outcome needs the new limit strictly above it. The
    // refusal names the consumed figure so the operator can size the
    // next delta. The consumed figure charges the Work's still-open
    // pause as human-decision waiting — what `close_wait_effects` will
    // persist when it closes — so a paused Work's extension is sized
    // against the figure the gates will actually read. `usage` itself
    // stays the recorded row for the ledger's `usage_after`.
    let consumed_usage = match tx.active_execution(work_id)? {
        Some(execution) => usage_charging_open_pause(&usage, &execution, now_unix_seconds),
        None => usage.clone(),
    };
    if let Some(used) = automatic_seconds_used(&consumed_usage, now_unix_seconds)
        && new_limit <= used
    {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work_id.clone()),
                vec![format!(
                    "extend-budget insufficient: automatic_seconds_used {used} \
                     already meets the widened limit {new_limit}"
                )],
            ),
            vec![],
        ));
    }
    let seq = tx.alloc_seq()?;
    let mut next_work = work.clone();
    next_work.policy.automatic_time_limit_seconds = new_limit;
    next_work.version += 1;
    let next_version = next_work.version;
    let actor_kind = match req.actor.kind {
        ActorKind::Human => "human",
        ActorKind::Automation => "automation",
    };
    let effects = vec![
        Effect::UpdateWork {
            work: next_work,
            expected: work.version,
        },
        Effect::InsertRecoveryDecision {
            decision: RecoveryDecision {
                id: new_id("rd"),
                work_id: work_id.clone(),
                execution_id: None,
                classification: "budget_extension".into(),
                signature: None,
                prerequisites: vec![],
                detail: format!(
                    "automatic_time_limit_seconds {previous_limit} -> {new_limit} \
                     by {actor_kind} {}: {rationale}",
                    req.actor.external_id
                ),
                usage_after: serde_json::to_value(&usage).unwrap_or_default(),
                seq,
            },
        },
    ];
    let command_id = CommandId(tx.alloc_id("cmd")?);
    Ok((
        CommandDecision::Accepted {
            command_id,
            work_id: Some(work_id.clone()),
            work_version: Some(next_version),
            effect: CommandEffect::AutomaticTimeLimitExtended {
                previous_seconds: previous_limit,
                new_seconds: new_limit,
            },
            committed_at: seq,
        },
        effects,
    ))
}

/// `extend-fix-budget` — the recorded operator answer to a
/// `fix_budget_exhausted` pause (#769), in the same authorized
/// policy-change class as `extend-budget` (#709): additive widening of
/// the Work's recorded `max_fix_invocations` under the Work-version
/// precondition, actor/old/new/rationale on the recovery ledger,
/// consumed `fix_invocations_used` untouched.
fn decide_extend_fix_budget(
    tx: &mut dyn TxView,
    req: &CommandRequest,
    work_id: &WorkId,
    expected_version: WorkVersion,
    additional_invocations: u32,
    rationale: &str,
) -> Verdict {
    let work = match check_work(tx, work_id, expected_version)? {
        Ok(w) => w,
        Err(mut d) => {
            fix_command_id(tx, &mut d);
            return Ok((d, vec![]));
        }
    };
    if additional_invocations == 0 {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work_id.clone()),
                vec!["extend-fix-budget requires a positive additional_invocations".into()],
            ),
            vec![],
        ));
    }
    let previous_limit = work.policy.max_fix_invocations;
    let Some(new_limit) = previous_limit.checked_add(additional_invocations) else {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work_id.clone()),
                vec!["extend-fix-budget overflows max_fix_invocations".into()],
            ),
            vec![],
        ));
    };
    if rationale.trim().is_empty() {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work_id.clone()),
                vec!["extend-fix-budget requires a rationale".into()],
            ),
            vec![],
        ));
    }
    // The rationale lands verbatim on the durable ledger — bound it
    // like the resume note: the refusal names a length and a content
    // digest, never the operator's text.
    if rationale.len() > MAX_EXTEND_BUDGET_RATIONALE_BYTES {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work_id.clone()),
                vec![format!(
                    "extend-fix-budget rationale exceeds {MAX_EXTEND_BUDGET_RATIONALE_BYTES} \
                     bytes: {} bytes, sha256:{}",
                    rationale.len(),
                    sha256_hex("extend-fix-budget-rationale-v1", rationale.as_bytes()),
                )],
            ),
            vec![],
        ));
    }
    // The usage snapshot rides the decision row for audit; nothing in
    // it is touched — consumed fix invocations stay cumulative.
    let usage = tx
        .work_usage(work_id)?
        .unwrap_or_else(|| WorkUsage::new(work_id));
    // Sufficiency against the same bound the dispatch gate reads: a
    // widened bound at-or-below the fix invocations already consumed
    // leaves the next `resume` instantly re-pausing the unchanged
    // gate — the documented outcome needs the new bound strictly
    // above it. The refusal names the consumed figure so the operator
    // can size the next delta.
    if new_limit <= usage.fix_invocations_used {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work_id.clone()),
                vec![format!(
                    "extend-fix-budget insufficient: fix_invocations_used {} \
                     already meets the widened limit {new_limit}",
                    usage.fix_invocations_used
                )],
            ),
            vec![],
        ));
    }
    let seq = tx.alloc_seq()?;
    let mut next_work = work.clone();
    next_work.policy.max_fix_invocations = new_limit;
    next_work.version += 1;
    let next_version = next_work.version;
    let actor_kind = match req.actor.kind {
        ActorKind::Human => "human",
        ActorKind::Automation => "automation",
    };
    let effects = vec![
        Effect::UpdateWork {
            work: next_work,
            expected: work.version,
        },
        Effect::InsertRecoveryDecision {
            decision: RecoveryDecision {
                id: new_id("rd"),
                work_id: work_id.clone(),
                execution_id: None,
                classification: "fix_budget_extension".into(),
                signature: None,
                prerequisites: vec![],
                detail: format!(
                    "max_fix_invocations {previous_limit} -> {new_limit} \
                     by {actor_kind} {}: {rationale}",
                    req.actor.external_id
                ),
                usage_after: serde_json::to_value(&usage).unwrap_or_default(),
                seq,
            },
        },
    ];
    let command_id = CommandId(tx.alloc_id("cmd")?);
    Ok((
        CommandDecision::Accepted {
            command_id,
            work_id: Some(work_id.clone()),
            work_version: Some(next_version),
            effect: CommandEffect::FixInvocationLimitExtended {
                previous_invocations: previous_limit,
                new_invocations: new_limit,
            },
            committed_at: seq,
        },
        effects,
    ))
}

/// `extend-transport-budget` — the recorded operator answer to a
/// `transport_exhausted` pause (#579/#911), in the same authorized
/// policy-change class as `extend-budget` (#709) and
/// `extend-fix-budget` (#769): additive widening of the Work's
/// recorded `transport_max_retries` under the Work-version
/// precondition, actor/old/new/rationale on the recovery ledger,
/// consumed `transport_retries_used` untouched.
///
/// The sufficiency check mirrors the publication gates, which refuse
/// only when `transport_retries_used > transport_max_retries`: a
/// widened bound equal to the consumed count already clears the gate,
/// so only `new_limit < transport_retries_used` is refused.
fn decide_extend_transport_budget(
    tx: &mut dyn TxView,
    req: &CommandRequest,
    work_id: &WorkId,
    expected_version: WorkVersion,
    additional_retries: u32,
    rationale: &str,
) -> Verdict {
    let work = match check_work(tx, work_id, expected_version)? {
        Ok(w) => w,
        Err(mut d) => {
            fix_command_id(tx, &mut d);
            return Ok((d, vec![]));
        }
    };
    if additional_retries == 0 {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work_id.clone()),
                vec!["extend-transport-budget requires a positive additional_retries".into()],
            ),
            vec![],
        ));
    }
    let previous_limit = work.policy.transport_max_retries;
    let Some(new_limit) = previous_limit.checked_add(additional_retries) else {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work_id.clone()),
                vec!["extend-transport-budget overflows transport_max_retries".into()],
            ),
            vec![],
        ));
    };
    if rationale.trim().is_empty() {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work_id.clone()),
                vec!["extend-transport-budget requires a rationale".into()],
            ),
            vec![],
        ));
    }
    if rationale.len() > MAX_EXTEND_BUDGET_RATIONALE_BYTES {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work_id.clone()),
                vec![format!(
                    "extend-transport-budget rationale exceeds {MAX_EXTEND_BUDGET_RATIONALE_BYTES} \
                     bytes: {} bytes, sha256:{}",
                    rationale.len(),
                    sha256_hex("extend-transport-budget-rationale-v1", rationale.as_bytes()),
                )],
            ),
            vec![],
        ));
    }
    // The usage snapshot rides the decision row for audit; nothing in
    // it is touched — consumed transport retries stay cumulative.
    let usage = tx
        .work_usage(work_id)?
        .unwrap_or_else(|| WorkUsage::new(work_id));
    // Sufficiency against the same bound the publish gates read: every
    // gate pauses only when `transport_retries_used >
    // transport_max_retries`, so a widened bound equal to the consumed
    // count already clears it (`max + 1` with one added retry). Only a
    // bound still below the consumed count cannot deliver the recorded
    // outcome. The refusal names the consumed figure so the operator
    // can size the next delta.
    if new_limit < usage.transport_retries_used {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work_id.clone()),
                vec![format!(
                    "extend-transport-budget insufficient: transport_retries_used {} \
                     exceeds the widened limit {new_limit}",
                    usage.transport_retries_used
                )],
            ),
            vec![],
        ));
    }
    let seq = tx.alloc_seq()?;
    let mut next_work = work.clone();
    next_work.policy.transport_max_retries = new_limit;
    next_work.version += 1;
    let next_version = next_work.version;
    let actor_kind = match req.actor.kind {
        ActorKind::Human => "human",
        ActorKind::Automation => "automation",
    };
    let effects = vec![
        Effect::UpdateWork {
            work: next_work,
            expected: work.version,
        },
        Effect::InsertRecoveryDecision {
            decision: RecoveryDecision {
                id: new_id("rd"),
                work_id: work_id.clone(),
                execution_id: None,
                classification: "transport_budget_extension".into(),
                signature: None,
                prerequisites: vec![],
                detail: format!(
                    "transport_max_retries {previous_limit} -> {new_limit} \
                     by {actor_kind} {}: {rationale}",
                    req.actor.external_id
                ),
                usage_after: serde_json::to_value(&usage).unwrap_or_default(),
                seq,
            },
        },
    ];
    let command_id = CommandId(tx.alloc_id("cmd")?);
    Ok((
        CommandDecision::Accepted {
            command_id,
            work_id: Some(work_id.clone()),
            work_version: Some(next_version),
            effect: CommandEffect::TransportRetryLimitExtended {
                previous_retries: previous_limit,
                new_retries: new_limit,
            },
            committed_at: seq,
        },
        effects,
    ))
}

fn resources_keys_of(tx: &dyn ReadView, execution: &Execution) -> Result<Vec<String>, StoreError> {
    Ok(tx
        .reservations()?
        .into_iter()
        .filter(|r| {
            r.holder
                == ReservationHolder::Execution {
                    execution_id: execution.id.clone(),
                }
        })
        .map(|r| r.resource_key)
        .collect())
}

fn decide_acknowledge(
    tx: &mut dyn TxView,
    req: &CommandRequest,
    work_id: Option<&WorkId>,
    expected_version: Option<WorkVersion>,
    attention_id: &str,
    now_unix_seconds: i64,
) -> Verdict {
    let (work_id, expected_version) = match (work_id, expected_version) {
        (Some(w), Some(v)) => (w.clone(), v),
        (None, None) => return decide_acknowledge_unbound(tx, req, attention_id),
        _ => {
            return Ok((
                rejected_now(
                    tx,
                    RejectionCode::InvalidRequest,
                    work_id.cloned(),
                    vec!["work_id and expected_work_version must be given together".into()],
                ),
                vec![],
            ));
        }
    };
    let work = match check_work(tx, &work_id, expected_version)? {
        Ok(w) => w,
        Err(mut d) => {
            fix_command_id(tx, &mut d);
            return Ok((d, vec![]));
        }
    };
    // Acknowledgement marks a displayed Attention version as seen
    // (docs/decisions.md); accepting an id the saved state does not
    // currently derive would persist a row that hides the condition once
    // it later surfaces with the same id.
    let derivable = crate::projection::derivable_attention_ids(tx, &work_id, now_unix_seconds)?;
    if !derivable.iter().any(|id| id == attention_id) {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::Ineligible,
                Some(work_id.clone()),
                vec![format!(
                    "attention_id {attention_id} does not name a currently derivable Attention version"
                )],
            ),
            vec![],
        ));
    }
    let seq = tx.alloc_seq()?;
    let command_id = CommandId(tx.alloc_id("cmd")?);
    Ok((
        CommandDecision::Accepted {
            command_id,
            work_id: Some(work_id.clone()),
            work_version: Some(work.version),
            effect: CommandEffect::StateChanged,
            committed_at: seq,
        },
        vec![Effect::InsertAttentionAck {
            work_id,
            attention_id: attention_id.to_string(),
            actor_id: req.actor.external_id.clone(),
        }],
    ))
}

/// Bulk acknowledgement by scope and class (#806): retires every
/// currently derivable, unacknowledged Attention matching `reason`
/// under the scope in one accepted command — open versions plus
/// superseded-but-unretired versions, which are candidates too — bounded
/// by `MAX_BULK_ATTENTION_ACKS`. The derivable-only rule is the
/// single-item acknowledge's, applied per written row; each retirement
/// is an ordinary `attention_acks` row, so a re-issue after the bound
/// drains the remainder. A `reason` class string longer than
/// `MAX_ACKNOWLEDGE_REASON_BYTES` refuses `invalid_request` naming only
/// its length — the operator text is never echoed into durable
/// evidence or a resolution-signal body.
fn decide_acknowledge_many(
    tx: &mut dyn TxView,
    req: &CommandRequest,
    work_id: Option<&WorkId>,
    expected_version: Option<WorkVersion>,
    reason: Option<&str>,
    now_unix_seconds: i64,
) -> Verdict {
    if let Some(reason) = reason
        && reason.len() > MAX_ACKNOWLEDGE_REASON_BYTES
    {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                work_id.cloned(),
                vec![format!(
                    "acknowledgement reason exceeds {MAX_ACKNOWLEDGE_REASON_BYTES} UTF-8 bytes (got {})",
                    reason.len()
                )],
            ),
            vec![],
        ));
    }
    let (work, work_id, candidates) = match (work_id, expected_version) {
        (Some(w), Some(v)) => {
            let work = match check_work(tx, w, v)? {
                Ok(work) => work,
                Err(mut d) => {
                    fix_command_id(tx, &mut d);
                    return Ok((d, vec![]));
                }
            };
            let acked = tx.attention_acks(w)?;
            let candidates =
                crate::projection::derivable_attention_entries(tx, w, now_unix_seconds)?
                    .into_iter()
                    .filter(|entry| {
                        reason.is_none_or(|r| entry.view.reason == r)
                            && !entry.is_acknowledged(&acked)
                    })
                    .map(|entry| (w.clone(), entry.view.attention_id))
                    .collect();
            (Some(work.version), Some(w.clone()), candidates)
        }
        (None, None) => {
            let mut candidates = Vec::new();
            for (scope, view) in crate::projection::derivable_unbound_attention_views(tx)? {
                if reason.is_none_or(|r| view.reason == r)
                    && !tx.attention_acks(&scope)?.contains(&view.attention_id)
                {
                    candidates.push((scope, view.attention_id));
                }
            }
            (None, None, candidates)
        }
        _ => {
            return Ok((
                rejected_now(
                    tx,
                    RejectionCode::InvalidRequest,
                    work_id.cloned(),
                    vec!["work_id and expected_work_version must be given together".into()],
                ),
                vec![],
            ));
        }
    };
    if candidates.is_empty() {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::Ineligible,
                work_id.clone(),
                vec![match reason {
                    Some(_) => {
                        "no open derivable Attention versions of the requested class under the scope"
                            .into()
                    }
                    None => "no open derivable Attention versions under the scope".into(),
                }],
            ),
            vec![],
        ));
    }
    let acknowledged = candidates
        .len()
        .min(crate::command::MAX_BULK_ATTENTION_ACKS) as u32;
    let remaining = candidates.len() as u32 - acknowledged;
    let seq = tx.alloc_seq()?;
    let command_id = CommandId(tx.alloc_id("cmd")?);
    let effects = candidates
        .into_iter()
        .take(acknowledged as usize)
        .map(|(scope, attention_id)| Effect::InsertAttentionAck {
            work_id: scope,
            attention_id,
            actor_id: req.actor.external_id.clone(),
        })
        .collect();
    Ok((
        CommandDecision::Accepted {
            command_id,
            work_id,
            work_version: work,
            effect: CommandEffect::BulkAttentionAcknowledged {
                acknowledged,
                remaining,
            },
            committed_at: seq,
        },
        effects,
    ))
}

/// The work-less half of `acknowledge`: an unbound Attention — the
/// `att:arm:` review-arm drop or the `dispatch_starved` stall — records
/// its ack against that item's own scope, the same row shape the Work
/// path writes.
fn decide_acknowledge_unbound(
    tx: &mut dyn TxView,
    req: &CommandRequest,
    attention_id: &str,
) -> Verdict {
    // The derivable-only rule is the Work path's: accepting an id the
    // global scan does not currently derive would persist a row that
    // hides the condition once it later surfaces with the same id.
    let derivable = crate::projection::derivable_unbound_attention_ids(tx)?;
    let Some((scope, _)) = derivable.iter().find(|(_, id)| id == attention_id) else {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::Ineligible,
                None,
                vec![format!(
                    "attention_id {attention_id} does not name a currently derivable Attention version"
                )],
            ),
            vec![],
        ));
    };
    let seq = tx.alloc_seq()?;
    let command_id = CommandId(tx.alloc_id("cmd")?);
    Ok((
        CommandDecision::Accepted {
            command_id,
            work_id: None,
            work_version: None,
            effect: CommandEffect::StateChanged,
            committed_at: seq,
        },
        vec![Effect::InsertAttentionAck {
            work_id: scope.clone(),
            attention_id: attention_id.to_string(),
            actor_id: req.actor.external_id.clone(),
        }],
    ))
}

/// The sealed round covering the caller's expected head, or a rejection.
/// A judgment binds the round's exact target — a head that moved, or a
/// target that moved under an identical head, is stale.
fn current_round_for(
    tx: &dyn ReadView,
    work_id: &WorkId,
    expected_head: &CommitRevision,
) -> Result<Result<(ReviewRound, Vec<FindingOccurrence>), CommandDecision>, StoreError> {
    let Some(target) = current_target(tx, work_id)? else {
        return Ok(Err(CommandDecision::Rejected {
            command_id: CommandId("cmd-unknown".into()),
            reason: RejectionCode::SourceUnavailable,
            current_work_id: Some(work_id.clone()),
            current_version: None,
            evidence: vec![format!("no observed change target for {}", work_id.0)],
            committed_at: tx.last_seq()?,
            transient: false,
        }));
    };
    if &target.head != expected_head {
        return Ok(Err(CommandDecision::Rejected {
            command_id: CommandId("cmd-unknown".into()),
            reason: RejectionCode::StaleHead,
            current_work_id: Some(work_id.clone()),
            current_version: None,
            evidence: vec![format!("current head {}", target.head)],
            committed_at: tx.last_seq()?,
            transient: false,
        }));
    }
    let rounds = tx.rounds_for_work(work_id)?;
    let Some(round) = rounds.iter().rfind(|r| r.target == target) else {
        let (reason, evidence) = if rounds.is_empty() {
            (
                RejectionCode::SourceUnavailable,
                vec!["no sealed review round".into()],
            )
        } else {
            (
                RejectionCode::StaleHead,
                vec![format!(
                    "sealed rounds cover no current target {}",
                    target.head
                )],
            )
        };
        return Ok(Err(CommandDecision::Rejected {
            command_id: CommandId("cmd-unknown".into()),
            reason,
            current_work_id: Some(work_id.clone()),
            current_version: None,
            evidence,
            committed_at: tx.last_seq()?,
            transient: false,
        }));
    };
    if !round.completeness.starts_with("complete") {
        return Ok(Err(CommandDecision::Rejected {
            command_id: CommandId("cmd-unknown".into()),
            reason: RejectionCode::Ineligible,
            current_work_id: Some(work_id.clone()),
            current_version: None,
            evidence: vec!["latest review round is incomplete".into()],
            committed_at: tx.last_seq()?,
            transient: false,
        }));
    }
    Ok(Ok((round.clone(), tx.occurrences(&round.id)?)))
}

fn decide_judge(
    tx: &mut dyn TxView,
    req: &CommandRequest,
    work_id: &WorkId,
    expected_version: WorkVersion,
    expected_head: &CommitRevision,
    decisions: &[crate::command::FindingDecision],
) -> Verdict {
    let work = match check_work(tx, work_id, expected_version)? {
        Ok(w) => w,
        Err(mut d) => {
            fix_command_id(tx, &mut d);
            return Ok((d, vec![]));
        }
    };
    let (round, occurrences) = match current_round_for(tx, work_id, expected_head)? {
        Ok(pair) => pair,
        Err(mut d) => {
            fix_command_id(tx, &mut d);
            if let CommandDecision::Rejected {
                current_version, ..
            } = &mut d
            {
                *current_version = Some(work.version);
            }
            return Ok((d, vec![]));
        }
    };
    // One immutable judgment per round (#787): a materialized judgment —
    // operator- or machine-resolved alike — closes the round. A later
    // submission is a typed refusal, never a UNIQUE-constraint error.
    if tx.judgment_for_round(&round.id)?.is_some() {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::Ineligible,
                Some(work_id.clone()),
                vec![format!("round {} already carries a judgment", round.id)],
            ),
            vec![],
        ));
    }
    // Exact-set coverage: the union of this submission and the round's
    // recorded `finding_decisions` must equal the sealed occurrence id
    // set — omissions and unknown occurrences cannot quietly pass
    // (#787: producer-decidable occurrences already carry a recorded
    // machine decision; the submission decides the rest and may
    // override a recorded row by naming its occurrence again).
    let recorded = tx.finding_decisions(&round.id)?;
    let occurrence_ids: BTreeSet<&str> = occurrences.iter().map(|o| o.id.as_str()).collect();
    let mut decided: BTreeSet<&str> = BTreeSet::new();
    for d in decisions {
        if !occurrence_ids.contains(d.occurrence_id.as_str()) {
            return Ok((
                rejected_now(
                    tx,
                    RejectionCode::InvalidRequest,
                    Some(work_id.clone()),
                    vec![format!("unknown occurrence {}", d.occurrence_id)],
                ),
                vec![],
            ));
        }
        if !decided.insert(d.occurrence_id.as_str()) {
            return Ok((
                rejected_now(
                    tx,
                    RejectionCode::InvalidRequest,
                    Some(work_id.clone()),
                    vec![format!("duplicate occurrence {}", d.occurrence_id)],
                ),
                vec![],
            ));
        }
        if matches!(d.choice, FindingChoice::Dismiss | FindingChoice::Accept)
            && d.rationale.as_deref().unwrap_or("").is_empty()
        {
            return Ok((
                rejected_now(
                    tx,
                    RejectionCode::InvalidRequest,
                    Some(work_id.clone()),
                    vec![format!(
                        "occurrence {} requires a rationale for {}",
                        d.occurrence_id, "dismiss/accept"
                    )],
                ),
                vec![],
            ));
        }
    }
    let recorded_ids: BTreeSet<&str> = recorded.iter().map(|d| d.occurrence_id.as_str()).collect();
    let missing: Vec<&str> = occurrence_ids
        .difference(&decided)
        .filter(|id| !recorded_ids.contains(*id))
        .copied()
        .collect();
    if !missing.is_empty() {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work_id.clone()),
                missing
                    .iter()
                    .map(|id| format!("undecided occurrence {id}"))
                    .collect(),
            ),
            vec![],
        ));
    }
    if occurrences.is_empty() && !decisions.is_empty() {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::InvalidRequest,
                Some(work_id.clone()),
                vec!["decisions for an empty round".into()],
            ),
            vec![],
        ));
    }
    // The accepted answer is self-describing (#770): the recorded
    // judgment carries the convergence context the operator judged
    // against — round ordinal vs the bound, per-round finding counts,
    // recurring keys, fix-account usage — so the judgment surface shows
    // where in the loop the decision landed.
    let convergence = review_convergence(tx, &work, &round)?;
    // The judgment resolves the full occurrence set: the submission
    // decides what it names (overriding a recorded row for the same
    // occurrence), the recorded log's latest row decides the rest.
    let mut resolved: BTreeMap<&str, crate::command::FindingDecision> = BTreeMap::new();
    for d in &recorded {
        resolved.insert(
            d.occurrence_id.as_str(),
            crate::command::FindingDecision {
                occurrence_id: d.occurrence_id.clone(),
                choice: d.choice.clone(),
                rationale: d.rationale.clone(),
            },
        );
    }
    for d in decisions {
        resolved.insert(d.occurrence_id.as_str(), d.clone());
    }
    let seq = tx.alloc_seq()?;
    let judgment = RoundJudgment {
        id: tx.alloc_id("jdg")?,
        work_id: work_id.clone(),
        round_id: round.id.clone(),
        set_digest: round.set_digest.clone(),
        decisions: occurrences
            .iter()
            .map(|o| resolved[o.id.as_str()].clone())
            .collect(),
        actor_id: req.actor.external_id.clone(),
        seq,
    };
    let mut next_work = work.clone();
    next_work.version += 1;
    let next_version = next_work.version;
    let command_id = CommandId(tx.alloc_id("cmd")?);
    let mut effects = vec![Effect::UpdateWork {
        work: next_work,
        expected: work.version,
    }];
    for d in decisions {
        let decision_seq = tx.alloc_seq()?;
        effects.push(Effect::InsertFindingDecision {
            decision: FindingDecisionRecord {
                id: tx.alloc_id("fd")?,
                round_id: round.id.clone(),
                occurrence_id: d.occurrence_id.clone(),
                choice: d.choice.clone(),
                actor_id: req.actor.external_id.clone(),
                rationale: d.rationale.clone(),
                seq: decision_seq,
            },
        });
    }
    effects.push(Effect::InsertRoundJudgment { judgment });
    Ok((
        CommandDecision::Accepted {
            command_id,
            work_id: Some(work_id.clone()),
            work_version: Some(next_version),
            effect: CommandEffect::JudgmentRecorded {
                round_id: round.id.clone(),
                convergence: Box::new(convergence),
            },
            committed_at: seq,
        },
        effects,
    ))
}

fn decide_release_judgment(
    tx: &mut dyn TxView,
    work_id: &WorkId,
    expected_version: WorkVersion,
    expected_head: &CommitRevision,
    now_unix_seconds: i64,
) -> Verdict {
    // Releases the human gate: valid on a `paused` or `waiting`
    // Execution, requeues it `queued`. A `waiting` release requires the
    // same writer-safety proof the pause settle does — every Invocation
    // resolved — so a still-live writer keeps the release ineligible
    // (#574).
    let work = match check_work(tx, work_id, expected_version)? {
        Ok(w) => w,
        Err(mut d) => {
            fix_command_id(tx, &mut d);
            return Ok((d, vec![]));
        }
    };
    if work.terminal_intent.is_some() {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::Ineligible,
                Some(work_id.clone()),
                vec![
                    "Work is cancelled; recover into a new Work (adopt for an existing change) instead"
                        .into(),
                ],
            ),
            vec![],
        ));
    }
    let Some(execution) = tx.active_execution(work_id)? else {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::Ineligible,
                Some(work_id.clone()),
                vec!["no active Execution".into()],
            ),
            vec![],
        ));
    };
    match execution.state {
        ExecutionState::Paused => {}
        ExecutionState::Waiting => {
            let unresolved = tx
                .invocations_for_execution(&execution.id)?
                .iter()
                .any(|i| i.state.is_unresolved_writer());
            if unresolved {
                return Ok((
                    rejected_now(
                        tx,
                        RejectionCode::Ineligible,
                        Some(work_id.clone()),
                        vec![
                            "release_judgment on a waiting Execution requires every writer resolved"
                                .into(),
                        ],
                    ),
                    vec![],
                ));
            }
        }
        _ => {
            return Ok((
                rejected_now(
                    tx,
                    RejectionCode::Ineligible,
                    Some(work_id.clone()),
                    vec!["release_judgment requires a paused or waiting Execution".into()],
                ),
                vec![],
            ));
        }
    }
    // The gate releases only against a recorded judgment on the sealed
    // round for the caller's expected head — and that head must still be
    // the current target, or the pause must not release against a head
    // the operator never saw.
    let (round, _) = match current_round_for(tx, work_id, expected_head)? {
        Ok(pair) => pair,
        Err(mut d) => {
            fix_command_id(tx, &mut d);
            if let CommandDecision::Rejected {
                current_version, ..
            } = &mut d
            {
                *current_version = Some(work.version);
            }
            return Ok((d, vec![]));
        }
    };
    // #787: recorded decisions covering the current round resolve to
    // their judgment in this release transaction — an auto-disposed
    // pause releases on the judgment its records already satisfy.
    record_judgment_if_covered(tx, work_id)?;
    let Some(judgment) = tx.judgment_for_round(&round.id)? else {
        return Ok((
            rejected_now(
                tx,
                RejectionCode::Ineligible,
                Some(work_id.clone()),
                vec!["no recorded judgment on the current round".into()],
            ),
            vec![],
        ));
    };
    supersede_target_observation_wait(
        tx,
        work_id,
        &execution,
        "release_judgment requeued the Execution",
    )?;
    let seq = tx.alloc_seq()?;
    let mut next = execution.clone();
    next.state = ExecutionState::Queued;
    next.enqueued_seq = seq;
    next.pause_reason = None;
    next.repair_prerequisites = vec![];
    next.close_pause_span(now_unix_seconds);
    next.waiting_reason = None;
    next.paused_waiting_reason = None;
    // `fix` dispositions route the next admission to the bounded fix
    // account; terminal dispositions leave the recorded or default
    // role. The judged continuation outranks even an arm-recorded
    // `Review`: dispatching the review first would seal a round this
    // judgment never bound, staling the release it just authorized
    // (#574).
    if judgment
        .decisions
        .iter()
        .any(|d| d.choice == FindingChoice::Fix)
    {
        next.next_role = Some(InvocationRole::Fix);
    }
    let mut next_work = work.clone();
    next_work.version += 1;
    let mut effects = close_wait_effects(
        tx,
        &work.id,
        execution.paused_since_unix_seconds,
        now_unix_seconds,
    )?;
    effects.push(Effect::UpdateWork {
        work: next_work.clone(),
        expected: work.version,
    });
    effects.push(Effect::UpdateExecution {
        execution: next,
        expected_state: execution.state.clone(),
    });
    // `waiting` holds a capacity slot the requeued Execution no longer
    // needs — admission re-claims one at dispatch.
    if execution.state == ExecutionState::Waiting {
        effects.push(Effect::ReleaseSlot {
            execution_id: execution.id.clone(),
        });
    }
    effects.push(Effect::ClearDeferral {
        execution_id: execution.id.clone(),
    });
    let command_id = CommandId(tx.alloc_id("cmd")?);
    Ok((
        CommandDecision::Accepted {
            command_id,
            work_id: Some(work_id.clone()),
            work_version: Some(next_work.version),
            effect: CommandEffect::StateChanged,
            committed_at: seq,
        },
        effects,
    ))
}

fn fix_command_id(tx: &mut dyn TxView, decision: &mut CommandDecision) {
    if let CommandDecision::Rejected { command_id, .. } = decision {
        *command_id = CommandId(
            tx.alloc_id("cmd")
                .unwrap_or_else(|_| "cmd-unknown".to_string()),
        );
    }
}

/// #784: the durable record of a mechanically resolved stale seal — the
/// recorded judgment's sealed target was superseded, and the current
/// target's complete sealed round carries no undispositioned
/// occurrences, so the writer admission proceeds on the lane's
/// authority with no operator command and no fabricated disposition.
/// One record per (execution, judgment, covering round): the detail
/// embeds those identities, so a repeated mint under the same staleness
/// re-resolves silently rather than appending audit noise.
fn record_stale_seal_resolution(
    tx: &mut dyn TxView,
    work: &Work,
    execution: &Execution,
    judgment: &RoundJudgment,
    round: &ReviewRound,
    target: &DiffTarget,
) -> Result<(), StoreError> {
    let detail = format!(
        "judgment {} bound to sealed round {} is superseded by the current diff target head {}; \
         sealed round {} covers it with no undispositioned finding occurrences — the stale seal \
         resolved automatically on the lane's authority",
        judgment.id, judgment.round_id, target.head.object, round.id
    );
    let recorded = tx.recovery_decisions(&work.id)?.iter().any(|d| {
        d.execution_id.as_ref() == Some(&execution.id)
            && d.classification == "stale_seal_auto_resolved"
            && d.detail == detail
    });
    if recorded {
        return Ok(());
    }
    let usage = tx
        .work_usage(&work.id)?
        .unwrap_or_else(|| WorkUsage::new(&work.id));
    let seq = tx.alloc_seq()?;
    tx.apply(&Effect::InsertRecoveryDecision {
        decision: RecoveryDecision {
            id: new_id("rd"),
            work_id: work.id.clone(),
            execution_id: Some(execution.id.clone()),
            classification: "stale_seal_auto_resolved".into(),
            signature: None,
            prerequisites: vec![],
            detail,
            usage_after: serde_json::to_value(&usage).unwrap_or_default(),
            seq,
        },
    })?;
    Ok(())
}

/// Restore the Waiting lane a source-gate repair paused (#892): the
/// paused Execution's pending verification/publication obligation is
/// still live, so requeue admission re-enters `waiting` under the
/// ordinary slot/gate checks instead of minting a default Coding
/// Invocation. This is `queued → waiting` rather than `queued → ready`:
/// no request is created, no Invocation is charged, and the Work-wide
/// dispatch/progress clocks are not re-anchored. Source, spec, budget,
/// resource and capacity gates all re-check inside the deciding
/// transaction; a still-blocked gate leaves the marker attached so a
/// later bounded reconciliation can release the hold.
fn restore_paused_waiting(
    tx: &mut dyn TxView,
    execution: &Execution,
    now_unix_seconds: i64,
) -> Result<Option<Execution>, StoreError> {
    let Some(waiting_reason) = execution.paused_waiting_reason.clone() else {
        return Ok(None);
    };
    let Some(work) = tx.work(&execution.work_id)? else {
        return Ok(None);
    };
    if tx.spec(&work.id, Some(work.approved_spec))?.is_none() {
        return Ok(None);
    }
    // Same spent-budget gates as a request-minting admission: an
    // Execution crossing a bound while requeued must settle terminal,
    // never re-enter `waiting` (or mint) past the limit. An outstanding
    // delivery-bound write reconciles first.
    if execution.runtime_spent(now_unix_seconds) {
        let limit = BudgetLimit::Runtime;
        if defer_terminal_while_outstanding(tx, &work.id, &execution.id, limit.terminal_code())? {
            return Ok(None);
        }
        fail_terminal(
            tx,
            execution,
            limit.terminal_code(),
            &limit.detail(),
            now_unix_seconds,
        )?;
        return Ok(None);
    }
    {
        let usage = tx
            .work_usage(&work.id)?
            .unwrap_or_else(|| WorkUsage::new(&work.id));
        if automatic_seconds_used(&usage, now_unix_seconds)
            .is_some_and(|automatic| automatic > work.policy.automatic_time_limit_seconds)
        {
            if defer_terminal_while_outstanding(
                tx,
                &work.id,
                &execution.id,
                "automatic_time_exhausted",
            )? {
                return Ok(None);
            }
            fail_terminal(
                tx,
                execution,
                "automatic_time_exhausted",
                "Work-wide automatic time limit reached",
                now_unix_seconds,
            )?;
            return Ok(None);
        }
    }
    match work.source_gate {
        SourceGate::NotApplicable | SourceGate::Matches => {}
        SourceGate::NeedsCheck => {
            tx.apply(&Effect::RecordDeferral {
                execution_id: execution.id.clone(),
                reason: "source_check".into(),
                diagnostic: "awaiting authoritative source read".into(),
            })?;
            return Ok(None);
        }
        SourceGate::Unavailable => {
            return pause_preserving_waiting(
                tx,
                execution,
                "source_unavailable",
                "source read unavailable; a fresh matching read is required",
                RepairPrerequisite::SourceRead,
                now_unix_seconds,
            );
        }
        SourceGate::Changed => {
            return pause_preserving_waiting(
                tx,
                execution,
                "source_changed",
                "source changed after spec approval; a new spec revision and reapproval are required",
                RepairPrerequisite::SpecReapproval,
                now_unix_seconds,
            );
        }
    }
    if work.spec != work.approved_spec {
        return pause_preserving_waiting(
            tx,
            execution,
            "spec_unapproved",
            "current spec is not the approved revision",
            RepairPrerequisite::SpecReapproval,
            now_unix_seconds,
        );
    }
    let resources = work_resources(&*tx, &work)?;
    for res in &resources {
        match tx.reservation(&res.key())? {
            Some(existing)
                if matches!(
                    &existing.holder,
                    ReservationHolder::Execution { execution_id: holder } if holder == &execution.id
                ) =>
            {
                if !is_expired(&existing, now_unix_seconds) {
                    continue;
                }
                tx.apply(&Effect::DeleteReservations {
                    resource_keys: vec![res.key()],
                    holder: existing.holder.clone(),
                })?;
            }
            Some(existing) => {
                if !is_expired(&existing, now_unix_seconds) {
                    tx.apply(&Effect::RecordDeferral {
                        execution_id: execution.id.clone(),
                        reason: "resource_conflict".into(),
                        diagnostic: serde_json::to_string(&existing).unwrap_or_default(),
                    })?;
                    return Ok(None);
                }
                tx.apply(&Effect::DeleteReservations {
                    resource_keys: vec![res.key()],
                    holder: existing.holder.clone(),
                })?;
            }
            None => {}
        }
        // A Waiting lane that entered without a reservation (the
        // review-suppression path, #773) or whose own row was lost
        // re-acquires the same write-resource declaration ordinary
        // admission writes; the resource gate never passes an unheld
        // workspace/branch (#892).
        tx.apply(&Effect::InsertReservation {
            reservation: ResourceReservation {
                resource_key: res.key(),
                resource: res.clone(),
                holder: ReservationHolder::Execution {
                    execution_id: execution.id.clone(),
                },
                expires_at_unix_seconds: None,
            },
        })?;
    }
    let holds_slot = tx
        .slot_holders()?
        .iter()
        .any(|(holder, _)| holder == &execution.id);
    if !holds_slot && tx.slot_holders()?.len() >= tx.slot_limit()? as usize {
        tx.apply(&Effect::RecordDeferral {
            execution_id: execution.id.clone(),
            reason: "capacity_exhausted".into(),
            diagnostic: "no free capacity slot".into(),
        })?;
        return Ok(None);
    }
    let mut next = execution.clone();
    next.state = ExecutionState::Waiting;
    next.waiting_reason = Some(waiting_reason);
    next.paused_waiting_reason = None;
    next.pause_reason = None;
    next.repair_prerequisites = vec![];
    next.paused_since_unix_seconds = None;
    next.next_role = None;
    next.desired_action = None;
    next.stop_cause = None;
    if !holds_slot {
        tx.apply(&Effect::ClaimSlot {
            execution_id: execution.id.clone(),
        })?;
    }
    tx.apply(&Effect::UpdateExecution {
        execution: next.clone(),
        expected_state: ExecutionState::Queued,
    })?;
    tx.apply(&Effect::ClearDeferral {
        execution_id: execution.id.clone(),
    })?;
    Ok(Some(next))
}

/// The dispatch-time admission: `queued → ready` in one transaction —
/// slot claim, writer-resource reservation, and the first durable request.
/// Returns the admitted Execution, or records a deferral and returns None.
pub fn admit_queued(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    execution_id: &ExecutionId,
    now_unix_seconds: i64,
) -> Result<Option<Execution>, StoreError> {
    let Some(execution) = tx.execution(execution_id)? else {
        return Ok(None);
    };
    let work = tx.work(&execution.work_id)?;
    if work.as_ref().is_some_and(|w| w.terminal_intent.is_some()) {
        return Ok(None);
    }
    if execution.state == ExecutionState::Queued
        && execution.next_role.is_none()
        && execution.paused_waiting_reason.is_some()
    {
        return restore_paused_waiting(tx, &execution, now_unix_seconds);
    }
    // Both review-only flavors count as adopted — the `adopt` binding
    // (`change_binding`) and the review-arm Work (`provenance == Adopted`,
    // whose `change_binding` column is NULL, arm.rs D2).
    let adopted = work
        .as_ref()
        .is_some_and(|w| w.change_binding.is_some() || w.provenance == WorkProvenance::Adopted);
    let role = match &execution.next_role {
        Some(role) => role.clone(),
        // An adopted Work's unarmed default is Review, never Coding:
        // the change's head is produced outside this Work and only
        // converges (#382). A Coding default on either flavor mints a
        // produce the lane never asked for. A lane `kind: review_arm`
        // successor is in the same class — by Execution, not by Work:
        // the head it reviews was produced by the bound ship, so a
        // Coding default mints a writer it can never own, and a
        // judgment release would slip past the all-accept/dismiss
        // suppression below through `produce_owed = !adopted` (#618).
        None => {
            if adopted || execution.is_review_arm_successor() {
                InvocationRole::Review
            } else {
                InvocationRole::Coding
            }
        }
    };
    // A resolved `Review` whose current diff target already carries a
    // sealed `complete` round is a re-review with nothing to learn:
    // the mint binds `current_target`, which is exactly what the round
    // covered (#773). Coverage is re-derived here — at the mint, not at
    // arm time — because the two recorded-role producers can outlive
    // the round they were armed against: an arm's `paused`-dispatch
    // `next_role = Review`, or a `review_arm` successor's unarmed
    // default, resolves only when a resume/requeue readmits, and a
    // sealed round may have landed in the gap (production w-145:
    // findings seal → resume → requeue re-reviewed the identical head,
    // burning `review_rounds_used` on the same findings). The
    // suppression parks the Execution on the settle lane rather than
    // minting: undispositioned findings re-enter the level-triggered
    // `pause_for_undispositioned_findings` human gate — the only legal
    // continuation while dispositions are owed — and a clean or judged
    // round converges through `release_judgment`/discharge. Explicit
    // mints (`admit_queued_role`: the arm's coverage-gated dispatch,
    // the transient retry, conflict and empty-produce re-drives) mint
    // under their own authority, and a moved diff target has no
    // matching round, so legitimate re-reviews are untouched.
    if execution.state == ExecutionState::Queued
        && role == InvocationRole::Review
        && let Some(target) = current_target(tx, &execution.work_id)?
        && latest_round_for_target(tx, &execution.work_id, &target)?
            .is_some_and(|round| round.completeness == "complete")
    {
        let mut next = execution.clone();
        next.state = ExecutionState::Waiting;
        next.waiting_reason = Some(WaitingReason::Reconciliation);
        next.next_role = None;
        tx.apply(&Effect::UpdateExecution {
            execution: next,
            expected_state: execution.state.clone(),
        })?;
        return Ok(None);
    }
    // The judged round still binds the current target, is complete,
    // and every decision in it resolved accept/dismiss: the judgment's
    // own continuation is completion over the reviewed head — the
    // settle lane — never a re-produce and never another covering pass.
    // r5-D1: an all-dismiss `release-judgment` left `next_role` unset,
    // defaulted the requeue to `Coding`, and delivered an unreviewed
    // head to the change; the same release on an adopted (review-only)
    // Work re-mints a Review — the default or the arm-recorded role —
    // that re-covers the judged head, re-pauses on a recurring finding
    // set, and burns the round account until the bound fails
    // (review.rs `repair_gate`: decided non-fix findings settle
    // WITHOUT a pass). `complete` is required because a partial judged
    // round still owes the lane a covering pass — suppressing that mint
    // would park the Execution in `waiting` with no way to complete.
    // The suppression binds THIS seam only — the requeue's resolved
    // role. Explicit mints (`admit_queued_role`) are deliberate
    // requests: the arming gate's re-cover — same-head finding growth
    // seals a new round (evidence-gates.md) — `requeue_empty_produce`'s
    // owed re-drive (#577), conflict-repair's Fix, and the pre-publish
    // check all mint under their own authority. A stale judgment
    // suppresses nothing (#573), and `fix`/`wait` decisions keep their
    // semantics: the demanded re-produce or held continuation still
    // resolves.
    if execution.state == ExecutionState::Queued
        && matches!(role, InvocationRole::Coding | InvocationRole::Review)
        && let Some(judgment) = tx.latest_judgment(&execution.work_id)?
        && let Some(target) = current_target(tx, &execution.work_id)?
        && latest_round_for_target(tx, &execution.work_id, &target)?
            .is_some_and(|round| round.id == judgment.round_id && round.completeness == "complete")
        && judgment
            .decisions
            .iter()
            .all(|d| matches!(d.choice, FindingChoice::Accept | FindingChoice::Dismiss))
    {
        let produce_owed = match role {
            // …unless the Execution owes a produced revision: the latest
            // Done writer's produce settled terminally empty — #577's
            // `requeue_empty_produce` drives exactly that re-queue, and
            // suppressing it would loop the lane `waiting` → `queued` →
            // `waiting` forever.
            InvocationRole::Coding => {
                let invocations = tx.invocations_for_execution(&execution.id)?;
                match invocations.iter().rposition(|i| {
                    matches!(i.role, InvocationRole::Coding | InvocationRole::Fix)
                        && i.state == InvocationState::Done
                }) {
                    Some(index) => settled_empty_produce(tx, &invocations[index])?,
                    // No Done writer on an adopted Work is NOT an owed
                    // produce: the judged head came from outside this
                    // lane (#311/#382). On a non-adopted Execution it
                    // still is — a retry/recovery successor's scan is
                    // empty because its writer has not run yet, and
                    // `assess_completion` requires a Done writer on the
                    // same Execution, so suppressing the mint would park
                    // it in the settle lane until the runtime bound.
                    None => !adopted,
                }
            }
            _ => false,
        };
        if !produce_owed {
            let mut next = execution.clone();
            next.state = ExecutionState::Waiting;
            next.waiting_reason = Some(WaitingReason::Reconciliation);
            next.next_role = None;
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: execution.state.clone(),
            })?;
            return Ok(None);
        }
    }
    admit_queued_role(tx, config, execution_id, role, now_unix_seconds)
}

/// Admission for one Invocation role: the single seam every request creation
/// passes, so the budget bounds are enforced no matter which caller emits
/// the request. A Review admission consumes both counters; a Fix one is
/// also charged to the Work-wide fix account. The head-bound judgment
/// gate is rechecked here too, so a judgment recorded for an older target
/// can never authorize a request after the target moves.
pub fn admit_queued_role(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    execution_id: &ExecutionId,
    role: InvocationRole,
    now_unix_seconds: i64,
) -> Result<Option<Execution>, StoreError> {
    admit_queued_role_with_review_credit(
        tx,
        config,
        execution_id,
        role,
        false,
        false,
        now_unix_seconds,
    )
}

/// Admission for a fresh Review that replaces a review result invalidated
/// by target movement (#893). The stale round's charge is refunded in the
/// same admission transaction, so target movement alone cannot exhaust
/// `max_review_rounds`; the attempt still counts against `max_invocations`
/// and the caller bounds the number of automatic reassessments per change.
pub(crate) fn admit_queued_reassessment(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    execution_id: &ExecutionId,
    role: InvocationRole,
    now_unix_seconds: i64,
) -> Result<Option<Execution>, StoreError> {
    admit_queued_role_with_review_credit(
        tx,
        config,
        execution_id,
        role,
        true,
        false,
        now_unix_seconds,
    )
}

/// The admission seam's effective budget gate: a credited target-move
/// reassessment replaced the stale round's charge instead of adding a
/// new one, so the `ReviewRounds` bound is evaluated against the ledger
/// net of that retained charge. Every other bound stays authoritative.
fn admission_budget_limit(
    execution: &Execution,
    role: &InvocationRole,
    review_credit: bool,
) -> Option<BudgetLimit> {
    match execution.budget_exhaustion(role) {
        Some(BudgetLimit::ReviewRounds)
            if review_credit
                && execution.review_rounds_used.saturating_sub(1)
                    < execution.budget.max_review_rounds =>
        {
            None
        }
        other => other,
    }
}

fn admit_queued_role_with_review_credit(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    execution_id: &ExecutionId,
    role: InvocationRole,
    review_credit_allowed: bool,
    wait_operator_authorized: bool,
    now_unix_seconds: i64,
) -> Result<Option<Execution>, StoreError> {
    let Some(execution) = tx.execution(execution_id)? else {
        return Ok(None);
    };
    // `queued` is the ordinary admission point. `waiting` admits the
    // pre-publication invariant check (the publish gate re-requests it)
    // and Review — the review-arming gate (review-arming.md D3) admits
    // a review round under the same Execution while the publish lane
    // keeps waiting for its own evidence. Every other role still
    // requires a Command-driven requeue first.
    if execution.state != ExecutionState::Queued
        && !(execution.state == ExecutionState::Waiting
            && matches!(
                role,
                InvocationRole::InvariantCheck | InvocationRole::Review
            ))
    {
        return Ok(None);
    }
    let work = tx
        .work(&execution.work_id)?
        .ok_or_else(|| StoreError::Internal {
            detail: format!("execution {} has no work", execution.id.0),
        })?;
    if work.terminal_intent.is_some() {
        return Ok(None);
    }

    // Targeted-move reassessment replaces a stale review round instead of
    // adding one: the effective ledger for the gate subtracts the refunded
    // round, while the stored counter stays unchanged after admission
    // (`review_credit`). A first review with no prior charge keeps its
    // normal increment. The same credit applies when a resumed or
    // requeued Review is admitting against an unowned moved target (the
    // operator-approved continuation after a reassessment-bound pause, or
    // a re-issued dispatch after a pre-spawn refusal): the shared context
    // is the exact obligation the assess-completion mint detects, so a
    // transient retry or a current-target Review still charges normally.
    let reassessment_context = if role == InvocationRole::Review {
        // An explicit resume/requeue that reaches this seam has already
        // passed any disposition gate; only the automatic assessment
        // mint requires undispositioned findings to stay clear. The current
        // change's automatic reassessment bound and decision record apply
        // to a fresh Execution (review_rounds_used == 0) too: stale rounds
        // live in the Work's rounds, and the prior automatic reassessment
        // count for that change lives in the Work's recovery_decisions.
        review_target_move_reassessment_context(tx, &work, &execution, false)?
    } else {
        None
    };
    // The marker authorizes only the queued admission it was recorded
    // for; an assess-completion mint on a waiting Execution is automatic
    // even if an earlier operator resume in this queueing is still later
    // than `enqueued_seq`. The exception is wait-resolution re-admission:
    // a target-observation wait opened by an operator-authorized refused
    // reassessment keeps that authorization across the wait, tied to the
    // wait decision's opener request rather than the queueing marker.
    let operator_authorized = role == InvocationRole::Review
        && ((execution.state == ExecutionState::Queued
            && review_target_move_operator_authorized(tx, &execution)?)
            || (execution.state == ExecutionState::Waiting
                && execution.waiting_reason == Some(WaitingReason::TargetObservation)
                && wait_operator_authorized));
    let review_credit = role == InvocationRole::Review
        && execution.review_rounds_used > 0
        && (review_credit_allowed || reassessment_context.is_some());
    // The authoritative budget_exhaustion gate stays the base; a
    // credited reassessment relaxes only the ReviewRounds bound when the
    // effective ledger (the stale round replaced) fits. Invocations,
    // runtime, and automatic-time gates all keep their ordinary handling.
    let budget_limit = admission_budget_limit(&execution, &role, review_credit);
    // Budget gate first, before any reservation, deferral, or slot effect:
    // a spent bound is terminal for this Execution and must not be preceded
    // by partial mutation. No counter increments and no request is emitted.
    if budget_limit.is_some()
        || !matches!(
            execution.state,
            ExecutionState::Queued
                | ExecutionState::Ready
                | ExecutionState::Running
                | ExecutionState::Waiting
        )
    {
        if let Some(limit) = budget_limit {
            // An outstanding host write must reconcile before the terminal
            // outcome is recorded (lifecycle.md): intents are
            // delivery-bound and the outbox drain would still apply a
            // pending write under a recorded failure.
            if defer_terminal_while_outstanding(tx, &work.id, &execution.id, limit.terminal_code())?
            {
                return Ok(None);
            }
            fail_terminal(
                tx,
                &execution,
                limit.terminal_code(),
                &limit.detail(),
                now_unix_seconds,
            )?;
            tx.apply(&Effect::ClearDeferral {
                execution_id: execution.id.clone(),
            })?;
        }
        return Ok(None);
    }

    // The active-time runtime deadline gates a queued or waiting
    // Execution here: one resumed inside its budget can cross the
    // deadline while `queued`, and a review-arming/reassessment mint can
    // be attempted from `waiting`; admission runs phases before the
    // sweep, which leaves those states to the timed bound. A first
    // dispatch has no anchor yet, so queue time before it stays free.
    // The spent boundary matches the request builder's refusal: at
    // `now == deadline` nothing remains to grant, so admitting would
    // only mint a request the builder must refuse (#710).
    if execution.runtime_spent(now_unix_seconds) {
        let limit = BudgetLimit::Runtime;
        if defer_terminal_while_outstanding(tx, &work.id, &execution.id, limit.terminal_code())? {
            return Ok(None);
        }
        fail_terminal(
            tx,
            &execution,
            limit.terminal_code(),
            &limit.detail(),
            now_unix_seconds,
        )?;
        tx.apply(&Effect::ClearDeferral {
            execution_id: execution.id.clone(),
        })?;
        return Ok(None);
    }

    // The Work-wide automatic-time deadline gates at this seam too: past
    // it, no new trial is dispatched. The timed sweep records the same
    // terminal decision, but admission runs phases before the sweep —
    // without the gate a pass would admit-and-launch inside one tick.
    // Queue time counts toward the deadline; human-decision waiting does
    // not (already charged into the usage row).
    {
        let usage = tx
            .work_usage(&work.id)?
            .unwrap_or_else(|| WorkUsage::new(&work.id));
        if automatic_seconds_used(&usage, now_unix_seconds)
            .is_some_and(|automatic| automatic > work.policy.automatic_time_limit_seconds)
        {
            if defer_terminal_while_outstanding(
                tx,
                &work.id,
                &execution.id,
                "automatic_time_exhausted",
            )? {
                return Ok(None);
            }
            fail_terminal(
                tx,
                &execution,
                "automatic_time_exhausted",
                "Work-wide automatic time limit reached",
                now_unix_seconds,
            )?;
            return Ok(None);
        }
    }

    // The per-change automatic reassessment bound governs only a
    // non-authorized target-move reassessment, and runs after the
    // terminal invocation/runtime/automatic-time gates above: an
    // already budget-exhausted Execution fails terminally instead of
    // being paused for an operator decision that cannot revive it. The
    // explicit assess_completion mint and the direct AutomaticRequeue
    // continuation share this one enforcement point; an operator
    // resume carries a queueing-scoped authorization marker that
    // reopens the credited continuation below.
    if let Some(context) = reassessment_context.as_ref()
        && !operator_authorized
        && review_target_move_reassessment_count(tx, &work.id, &context.target.change)?
            >= work.policy.max_review_arms_per_change
    {
        pause_review_target_move_reassessment_bound(
            tx,
            config,
            &execution,
            context,
            work.policy.max_review_arms_per_change,
            now_unix_seconds,
        )?;
        return Ok(None);
    }

    // Source gate: dispatch runs only on approved, matched sources. A
    // needed check is a deferral (the loop owes a source read); a changed
    // or unavailable source holds the Execution for repair.
    match work.source_gate {
        SourceGate::NotApplicable | SourceGate::Matches => {}
        SourceGate::NeedsCheck => {
            tx.apply(&Effect::RecordDeferral {
                execution_id: execution_id.clone(),
                reason: "source_check".into(),
                diagnostic: "awaiting authoritative source read".into(),
            })?;
            return Ok(None);
        }
        SourceGate::Unavailable => {
            return pause_preserving_waiting(
                tx,
                &execution,
                "source_unavailable",
                "source read unavailable; a fresh matching read is required",
                RepairPrerequisite::SourceRead,
                now_unix_seconds,
            );
        }
        SourceGate::Changed => {
            return pause_preserving_waiting(
                tx,
                &execution,
                "source_changed",
                "source changed after spec approval; a new spec revision and reapproval are required",
                RepairPrerequisite::SpecReapproval,
                now_unix_seconds,
            );
        }
    }
    if work.spec != work.approved_spec {
        return pause_preserving_waiting(
            tx,
            &execution,
            "spec_unapproved",
            "current spec is not the approved revision",
            RepairPrerequisite::SpecReapproval,
            now_unix_seconds,
        );
    }

    // The produced commit a follow-on request's diff-target check
    // binds must be the accepted head: when the newest acknowledged
    // handoff's produced commit never landed — the publish chain was
    // skipped or is still in flight — a review-origin Fix or a
    // lane/converge Review mint would refuse `request.head_stale`
    // and every `resume` would re-mint the identical refusal (#589).
    // Bind the produced commit to its publish intent — the same
    // republish mechanics the `waiting` chain drives — and hold the
    // mint on the recorded effect's resolution, or park on a named
    // attention identifying the unpublished head and the required
    // operator action.
    if let Some(produced_object) = unpublished_produced_head(tx, &work, &execution, &role)? {
        return unpublished_produced_hold(
            tx,
            config,
            &work,
            &execution,
            &produced_object,
            now_unix_seconds,
        );
    }

    // The judgment gate binds the exact sealed target: a judgment recorded
    // while this Execution waited must not authorize a writer after the
    // target moves. The gate fails closed whenever the latest sealed round
    // is not the judged round — a moved head, a moved target branch, or a
    // grown finding set all supersede the recorded judgment — or when the
    // judged round's target no longer matches the current diff target.
    // Only the writer roles consume that authorization: a Review or
    // InvariantCheck admission produces the evidence the next judgment
    // binds — gating it would deadlock the lane on the stale judgment it
    // exists to supersede (#573). The terminal-judgment suppression of a
    // requeue's resolved role lives in `admit_queued` — this seam's mints
    // are all explicit requests.
    //
    // A stale seal is an operator hold only while the current target still
    // owes a human disposition — a complete sealed round on it carrying
    // occurrences no judgment covers, the same hold
    // `pause_for_undispositioned_findings` records. Otherwise the hold is
    // mechanical (#784): the recorded judgment's sealed target is merely
    // superseded and no finding awaits a decision, so it resolves without
    // an operator command. While the current head is uncovered the pause
    // records `AutomaticRequeue` with a `Review` continuation — the
    // already-scheduled requeue intent fires on its own and the resolved
    // mint seals the round the next judgment binds. Once a complete round
    // covers the head the seal resolves on the spot: the writer mint
    // proceeds and `record_stale_seal_resolution` leaves the attributed
    // automatic event — head, covering round, lane authority — on the
    // durable ledger.
    if matches!(role, InvocationRole::Coding | InvocationRole::Fix)
        && let Some(judgment) = tx.latest_judgment(&work.id)?
        && let Some(target) = current_target(tx, &work.id)?
    {
        let covering = latest_round_for_target(tx, &work.id, &target)?;
        let current = covering
            .as_ref()
            .is_some_and(|round| round.id == judgment.round_id);
        if !current {
            let undispositioned = match &covering {
                Some(round) if round.completeness == "complete" => {
                    !tx.occurrences(&round.id)?.is_empty()
                        && tx.judgment_for_round(&round.id)?.is_none()
                }
                _ => false,
            };
            if undispositioned {
                return pause_for_repair(
                    tx,
                    &execution,
                    "target_moved_after_judgment",
                    "the sealed target the recorded judgment binds no longer matches the current diff target; a new judgment is required",
                    vec![RepairPrerequisite::OperatorDecision],
                    now_unix_seconds,
                );
            }
            if let Some(round) = &covering
                && round.completeness == "complete"
            {
                record_stale_seal_resolution(tx, &work, &execution, &judgment, round, &target)?;
            } else {
                return pause_for_repair_continuation(
                    tx,
                    &execution,
                    "target_moved_after_judgment",
                    &format!(
                        "the sealed target the recorded judgment binds no longer matches the \
                         current diff target and no unjudged finding occurrences stand on head \
                         {}; a fresh sealed round is owed — automatic requeue authorized on the \
                         lane's authority",
                        target.head.object
                    ),
                    vec![RepairPrerequisite::AutomaticRequeue],
                    Some(RepairContinuation {
                        role: Some(InvocationRole::Review),
                        decision_signature: None,
                        record_decision: true,
                        preserve_waiting: false,
                    }),
                    now_unix_seconds,
                );
            }
        }
    }

    // Work-wide fix bound: a fix dispatch beyond the recorded account is a
    // hold for human action, not another automatic attempt.
    if role == InvocationRole::Fix {
        let usage = tx
            .work_usage(&work.id)?
            .unwrap_or_else(|| WorkUsage::new(&work.id));
        if usage.fix_invocations_used >= work.policy.max_fix_invocations {
            return pause_for_repair(
                tx,
                &execution,
                "fix_budget_exhausted",
                "Work-wide fix invocation bound reached; human action required",
                vec![RepairPrerequisite::OperatorDecision],
                now_unix_seconds,
            );
        }
    }

    // The placement resolution fails closed at this dispatch boundary
    // (#379): a request can never bind under an unvalidated policy, so
    // the Execution holds for operator repair. The gate precedes every
    // reservation — a paused Execution carries no claims out of the
    // attempt.
    let placement = match &config.placement {
        Ok(policy) => policy,
        Err(detail) => {
            return pause_for_repair(
                tx,
                &execution,
                "placement_config_invalid",
                detail,
                vec![RepairPrerequisite::OperatorDecision],
                now_unix_seconds,
            );
        }
    };

    // A Review already waiting for the target-branch observation stays
    // waiting until the observation exists: other admission paths (an
    // arm re-dispatch, a reassessment mint, or an InvariantCheck mint)
    // must not mint a request that clears the wait or that the dispatch
    // builder would refuse `request.target_unobserved`. A requeued
    // preserved wait (`paused_waiting_reason == TargetObservation`) is
    // also restored through `admit_queued`, never minted directly out of
    // `queued`.
    let waiting_for_target = execution.state == ExecutionState::Waiting
        && execution.waiting_reason == Some(WaitingReason::TargetObservation);
    let preserved_target_wait = execution.state == ExecutionState::Queued
        && execution.paused_waiting_reason == Some(WaitingReason::TargetObservation);
    if waiting_for_target || preserved_target_wait {
        let target_unobserved =
            current_target(tx, &work.id)?.is_none_or(|target| target.target_revision.is_none());
        let deadline_elapsed = active_target_observation_wait(tx, &work.id, &execution.id)?
            .is_some_and(|(deadline, _)| now_unix_seconds >= deadline);
        if preserved_target_wait
            || role != InvocationRole::Review
            || target_unobserved
            || deadline_elapsed
        {
            let branch = resolve_target_branch_source(tx, &work)?
                .map(|source| source.target_branch)
                .unwrap_or_default();
            tx.apply(&Effect::RecordDeferral {
                execution_id: execution.id.clone(),
                reason: "target_observation".into(),
                diagnostic: if role == InvocationRole::Review && !preserved_target_wait {
                    format!(
                        "review dispatch awaits the target-branch observation for {branch}"
                    )
                } else {
                    format!(
                        "admission waits for the target-observation Review wait on {branch} to resolve"
                    )
                },
            })?;
            return Ok(None);
        }
    }

    // Atomic recheck: another writer may have claimed since acceptance. A
    // reservation this Execution itself holds (a paused/resumed Execution
    // retains its claims) is already-held, not a conflict.
    let resources = work_resources(&*tx, &work)?;
    for res in &resources {
        if let Some(existing) = tx.reservation(&res.key())? {
            if matches!(
                &existing.holder,
                ReservationHolder::Execution { execution_id: holder } if holder == execution_id
            ) {
                continue;
            }
            if !is_expired(&existing, now_unix_seconds) {
                tx.apply(&Effect::RecordDeferral {
                    execution_id: execution_id.clone(),
                    reason: "resource_conflict".into(),
                    diagnostic: serde_json::to_string(&existing).unwrap_or_default(),
                })?;
                return Ok(None);
            }
            // An expired claim forfeits; remove it under its own holder.
            tx.apply(&Effect::DeleteReservations {
                resource_keys: vec![res.key()],
                holder: existing.holder.clone(),
            })?;
        }
    }
    // A `waiting` Execution re-admitting under this seam (a Review or
    // InvariantCheck mint) already holds its slot; anything else is a
    // fresh admission and must find a free one.
    let holds_slot = tx
        .slot_holders()?
        .iter()
        .any(|(holder, _)| holder == execution_id);
    if !holds_slot && tx.slot_holders()?.len() >= tx.slot_limit()? as usize {
        tx.apply(&Effect::RecordDeferral {
            execution_id: execution_id.clone(),
            reason: "capacity_exhausted".into(),
            diagnostic: "no free capacity slot".into(),
        })?;
        return Ok(None);
    }

    // The bound endpoint's single execution slot is the one per-pool cap
    // (remote-executor.md §2.3) — probed here, inside the same
    // transaction that decides the global claim, so both caps read one
    // ledger snapshot (#324). A busy endpoint defers this Execution
    // while it is still `queued`: it claims no global slot, so a
    // saturated endpoint stalls only its own pool's work. The probe
    // excludes the request id this mint would write — the id is unique
    // per attempt, so nothing bound can ever name it, and a never-yet
    // minted request can never fence itself.
    let binding = placement.binding_for(&role);
    if let Some(endpoint) = &binding.endpoint
        && crate::capacity::remote_slot_busy(
            tx,
            &endpoint.endpoint_id,
            &format!("{}:inv:{}", execution.id.0, execution.invocations_used),
            endpoint.max_concurrent_invocations,
        )
    {
        tx.apply(&Effect::RecordDeferral {
            execution_id: execution_id.clone(),
            reason: "remote_slot_busy".into(),
            diagnostic: format!(
                "endpoint {} execution slots occupied by possibly-live writers",
                endpoint.endpoint_id
            ),
        })?;
        return Ok(None);
    }

    let seq = tx.alloc_seq()?;
    // A conflict-repair trigger already carries the canonical binding
    // object; promote it as the request payload so both revisions sit
    // at the request's top level rather than under the generic
    // InvocationInput wrapper.
    let conflict_payload = (role == InvocationRole::Fix)
        .then(|| execution.input.input.clone())
        .filter(|v| v.get("kind").and_then(|k| k.as_str()) == Some("conflict_repair"));
    let mut payload = conflict_payload
        .unwrap_or_else(|| serde_json::to_value(&execution.input).unwrap_or_default());
    if matches!(
        role,
        InvocationRole::InvariantCheck | InvocationRole::Review
    ) && let serde_json::Value::Object(map) = &mut payload
    {
        // Both read-only roles declare no workspace artifact, so their
        // durable record carries an explicitly empty required set
        // rather than the writer default. Their evidence is the
        // Invocation lifecycle plus receipts, never a produced diff.
        map.insert("required_artifacts".into(), serde_json::json!([]));
    }
    // The resume note is one-shot (#704): a writer mint moves it off
    // the Execution onto this request's durable row in the same commit
    // — crash-safe, and bound to exactly this `request_id`. A read-only
    // mint leaves it pending for the next writer request.
    let resume_note = if matches!(role, InvocationRole::Coding | InvocationRole::Fix) {
        execution.resume_note.clone()
    } else {
        None
    };
    // One durable request per recorded attempt; the attempt counter
    // makes re-admission ids unique.
    let request_id = format!("{}:inv:{}", execution.id.0, execution.invocations_used);
    let request = InvocationRequest {
        request_id: request_id.clone(),
        work_id: work.id.clone(),
        execution_id: execution.id.clone(),
        role: role.clone(),
        spec_revision: work.spec,
        payload,
        // Created unbound: the adapter binding is recorded later from a
        // live `describe` declaration — either by the Phase-2
        // dispatch-admission probe, which binds unbound pending
        // requests to the current worker in a transaction following
        // the admission scan, or by `execution` immediately before the
        // first launch. It is never inferred from configuration.
        adapter_binding: None,
        // Bound at admission (#379): the executor placement — executor
        // identity, resolved target, endpoint descriptor, and the
        // schema version/config digest the decision resolved under —
        // records with the request and is immutable. A configuration
        // reload binds only requests admitted after it.
        placement: Some(binding),
        resume_note,
    };
    let mut next = execution.clone();
    next.state = ExecutionState::Ready;
    next.waiting_reason = None;
    // The runtime budget anchors at first dispatch; a resumed Execution
    // keeps its original anchor and counters. Pause spans closed before
    // this anchor were queue-side waits the bound never measured —
    // keeping them in `paused_seconds_total` would grant the first
    // dispatch `runtime_limit` plus all pre-dispatch pause time, so the
    // exclusion ledger starts empty here (#710).
    if next.started_seq.is_none() {
        next.started_seq = Some(seq);
        next.started_unix_seconds = Some(now_unix_seconds);
        next.paused_seconds_total = 0;
    }
    next.invocations_used += 1;
    if role == InvocationRole::Review && !review_credit {
        next.review_rounds_used += 1;
    }
    next.next_role = None;
    next.paused_waiting_reason = None;
    if matches!(role, InvocationRole::Coding | InvocationRole::Fix) {
        next.resume_note = None;
    }
    // The claim lands before the state transition: `UpdateExecution`'s
    // bound claim would otherwise see no held row and take a second one
    // — the bound arm only fills a genuinely unheld holding-state
    // resident, so the explicit claim must already stand when it runs
    // (#324 review).
    if !holds_slot {
        tx.apply(&Effect::ClaimSlot {
            execution_id: execution_id.clone(),
        })?;
    }
    tx.apply(&Effect::UpdateExecution {
        execution: next.clone(),
        expected_state: execution.state.clone(),
    })?;
    // Work-wide accounting: first dispatch anchors automatic time; a fix
    // admission charges the fix account. Every admission also re-anchors
    // the no-progress clock — the freshly committed request is a new
    // attempt whose stall window starts at this mint, so recovery and
    // queue waits a survived Execution sat out are never measured as the
    // new invocation's missing progress (#748).
    let mut usage = tx
        .work_usage(&work.id)?
        .unwrap_or_else(|| WorkUsage::new(&work.id));
    if usage.first_dispatch_unix_seconds.is_none() {
        usage.first_dispatch_unix_seconds = Some(now_unix_seconds);
        // The automatic window starts at this dispatch — waiting
        // recorded before it (an execution-less wait folded on the
        // mint that led here, #831) must not be subtracted from it,
        // so the baseline is the recorded total plus any still-open
        // span.
        usage.human_wait_seconds_at_first_dispatch = Some(
            usage.human_wait_seconds_total.saturating_add(
                usage
                    .human_wait_open_since_unix_seconds
                    .map_or(0, |since| (now_unix_seconds - since).max(0) as u64),
            ),
        );
    }
    usage.last_dispatch_unix_seconds = Some(now_unix_seconds);
    if role == InvocationRole::Fix {
        usage.fix_invocations_used += 1;
    }
    tx.apply(&Effect::UpdateWorkUsage { usage })?;
    for res in resources {
        // Resources this Execution already holds stay held.
        if tx.reservation(&res.key())?.is_some() {
            continue;
        }
        tx.apply(&Effect::InsertReservation {
            reservation: ResourceReservation {
                resource_key: res.key(),
                resource: res,
                holder: ReservationHolder::Execution {
                    execution_id: execution_id.clone(),
                },
                expires_at_unix_seconds: None,
            },
        })?;
    }
    tx.apply(&Effect::InsertRequest { request })?;
    tx.apply(&Effect::ClearDeferral {
        execution_id: execution_id.clone(),
    })?;
    if role == InvocationRole::Review
        && execution.state == ExecutionState::Waiting
        && execution.waiting_reason == Some(WaitingReason::TargetObservation)
        && let Some(target) = current_target(tx, &work.id)?
        && target.target_revision.is_some()
    {
        let opened_by = active_target_observation_wait(tx, &work.id, &execution.id)?.and_then(
            |(_, decision)| {
                decision
                    .signature
                    .as_deref()
                    .and_then(|signature| serde_json::from_str::<serde_json::Value>(signature).ok())
                    .and_then(|value| {
                        value
                            .get("request_id")
                            .and_then(|v| v.as_str())
                            .map(str::to_string)
                    })
            },
        );
        if let Some(opened_by) = opened_by.as_deref() {
            rebind_armed_review_request(
                tx,
                &work.id,
                &execution.id,
                opened_by,
                &request_id,
                &target.change,
                &target.head,
            )?;
        }
        record_target_observation_resolved(
            tx,
            &work.id,
            &execution.id,
            &format!(
                "target-branch revision observed; waiting Review dispatch admitted {request_id}"
            ),
        )?;
    }
    if let Some(context) = reassessment_context.as_ref() {
        record_review_target_moved_reassessment(
            tx,
            &work,
            &next,
            &context.target,
            context.moved_round.as_ref(),
            context
                .stale_review
                .as_ref()
                .map(|(invocation, _)| invocation.id.0.as_str()),
            context.superseded_revision.as_deref(),
            &request_id,
            review_credit,
            operator_authorized,
        )?;
    }
    Ok(Some(next))
}

/// The produced commit the workspace pins that never reached the
/// accepted head — but only when the queued role's mint would refuse
/// `request.head_stale` on it (#589). `None` when no acknowledged
/// handoff names a produced commit, when no accepted target exists
/// yet, or when the accepted head already matches — and `None` for
/// every mint that binds no produced-head check: a conflict-repair
/// Fix compares its recorded pair to the produced commit, never to
/// the accepted head; a mechanical-evidence Fix and an InvariantCheck
/// carry no diff target; a review-arm-adopted Review binds the
/// adopted wire target, which skips the produced-head check by
/// construction (#311/D2); and a `kind: review_arm` successor carries
/// the arm's review obligation for the current observed target head,
/// never the Work-wide predecessor handoff's older produced commit
/// (#894).
fn unpublished_produced_head(
    tx: &dyn ReadView,
    work: &Work,
    execution: &Execution,
    role: &InvocationRole,
) -> Result<Option<String>, StoreError> {
    let Some(produced) = latest_acknowledged_handoff(tx, &work.id)?.and_then(|h| h.produced) else {
        return Ok(None);
    };
    let Some(target) = current_target(tx, &work.id)? else {
        return Ok(None);
    };
    if target.head.object == produced {
        return Ok(None);
    }
    // Old obligation versus new obligation: the newest acknowledged
    // handoff is the Work-wide produced commit (the terminal bound
    // ship's pin), while a review-arm successor is minted to review
    // the arm's resolved head. When an external push moves the target
    // past that produced commit, the handoff obligation is already
    // superseded; comparing the successor against it would park the
    // review on a head observation the old commit can never satisfy.
    // The successor's custody is the current observed target, so the
    // produced-head gate abstains for it (the ordinary lane/converge
    // Review mint above still binds the Work-wide produced head).
    let review_arm_successor = execution.is_review_arm_successor();
    match role {
        InvocationRole::Review
            if work.provenance != WorkProvenance::Adopted && !review_arm_successor =>
        {
            Ok(Some(produced))
        }
        InvocationRole::Fix => {
            if execution.input.input.get("kind").and_then(|k| k.as_str()) == Some("conflict_repair")
            {
                return Ok(None);
            }
            Ok(review_origin_live(tx, &work.id, &target)?.then_some(produced))
        }
        _ => Ok(None),
    }
}

/// Whether a Fix mint would bind the review origin: the current
/// target's latest sealed round carries a judgment over exactly its
/// sealed occurrence set with at least one `fix` disposition naming a
/// digest-carrying occurrence — the `judged_round`/`findings`
/// resolution the request builder applies. Only that origin calls
/// the produced-head check; a conflict repair or mechanical-evidence
/// fix mints without it.
fn review_origin_live(
    tx: &dyn ReadView,
    work_id: &WorkId,
    target: &DiffTarget,
) -> Result<bool, StoreError> {
    let Some(round) = latest_round_for_target(tx, work_id, target)? else {
        return Ok(false);
    };
    let Some(judgment) = tx.judgment_for_round(&round.id)? else {
        return Ok(false);
    };
    if judgment.set_digest != round.set_digest {
        return Ok(false);
    }
    let fix_decisions: Vec<&str> = judgment
        .decisions
        .iter()
        .filter(|d| d.choice == FindingChoice::Fix)
        .map(|d| d.occurrence_id.as_str())
        .collect();
    if fix_decisions.is_empty() {
        return Ok(false);
    }
    let occurrences = tx.occurrences(&round.id)?;
    Ok(fix_decisions.iter().any(|id| {
        occurrences
            .iter()
            .any(|o| o.id == *id && o.content_digest.is_some())
    }))
}

/// Hold the follow-on mint when the produced commit the workspace
/// pins never reached the accepted head. The publish intent is bound
/// here — the same republish mechanics `maybe_publish` drives for the
/// `waiting` lane — and the Execution parks `paused` on the recorded
/// effect's resolution, so a `resume` before it lands is refused by
/// the unmet prerequisite instead of re-minting the identical
/// `request.head_stale` refusal (#589). When no write path can carry
/// the publish — an adopted (review-only) Work that mints no
/// host-write intents, a terminally refused or unsupported push, or
/// a publish already applied whose head observation has not landed —
/// the park is an operator hold whose reason names the unpublished
/// head, its branch, and the required action.
fn unpublished_produced_hold(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    work: &Work,
    execution: &Execution,
    produced_object: &str,
    now_unix_seconds: i64,
) -> Result<Option<Execution>, StoreError> {
    let intents = tx.action_intents()?;
    let work_intents: Vec<&HostActionIntent> =
        intents.iter().filter(|i| i.work_id == work.id).collect();
    let branch = mint_publish_branch(&*tx, work, &work_intents)?;
    let produced =
        CommitRevision::new(work.binding.repository.clone(), produced_object.to_string())
            .map_err(|e| StoreError::Internal { detail: e })?;
    let park = |tx: &mut dyn TxView,
                detail: String,
                prerequisites: Vec<RepairPrerequisite>|
     -> Result<Option<Execution>, StoreError> {
        let paused = pause_for_repair(
            tx,
            execution,
            "unpublished_produced_head",
            &detail,
            prerequisites,
            now_unix_seconds,
        )?;
        // A `waiting` admission parks through `stopping` first; with
        // every writer resolved the recorded pause settles
        // immediately — the same writer-stop proof the other repair
        // pauses apply.
        if let Some(current) = tx.execution(&execution.id)?
            && current.state == ExecutionState::Stopping
            && !tx
                .invocations_for_execution(&execution.id)?
                .iter()
                .any(|i| i.state.is_unresolved_writer())
        {
            settle_after_writer_gone(tx, config, &current, now_unix_seconds)?;
        }
        Ok(paused)
    };
    // The newest push attempt for this produced commit decides the
    // hold: a live attempt is the publish in flight, an applied one
    // waits only on the head observation, a failed one re-issues
    // while the transport account holds — the same verdict handling
    // the `waiting` publish stage applies.
    if let Some(latest_push) = work_intents.iter().rfind(|i| {
        matches!(
            &i.action,
            HostAction::PushRef { produced: p, .. } if *p == produced
        )
    }) {
        match &latest_push.status {
            HostActionStatus::Pending | HostActionStatus::Unknown { .. } => {
                return park(
                    tx,
                    format!(
                        "produced commit {produced_object} never reached the accepted head; \
                         publish intent {} is outstanding — the lane holds on its resolution",
                        latest_push.action_id
                    ),
                    vec![RepairPrerequisite::EffectResolution {
                        action_id: latest_push.action_id.clone(),
                    }],
                );
            }
            HostActionStatus::Applied => {
                return park(
                    tx,
                    format!(
                        "produced commit {produced_object} was published to {branch} but the \
                         accepted head has not observed it; resume once the head observation \
                         names {produced_object}"
                    ),
                    vec![RepairPrerequisite::OperatorDecision],
                );
            }
            HostActionStatus::Failed { reason } => {
                if is_authorization_verdict(reason)
                    || (is_deterministic_refusal(reason) && !is_staleness_refusal(reason))
                {
                    // A terminal verdict — authorization, or any
                    // deterministic refusal an identical re-issue buys
                    // again — never re-mints: only an operator's own
                    // publish or a moved head observation advances the
                    // lane (#455). A stale-position verdict is not
                    // terminal here: it mints below, bound to the fresh
                    // position the refusal recorded.
                    return park(
                        tx,
                        format!(
                            "produced commit {produced_object} is unpublished: the republish \
                             push to {branch} was refused ({reason}); publish \
                             {produced_object} to {branch} manually, then resume once the \
                             head observation lands"
                        ),
                        vec![RepairPrerequisite::OperatorDecision],
                    );
                }
                // A persisted `retry` intent owns this failure's
                // re-issue while its backoff runs: minting here would
                // queue a second push behind the scheduled one — the
                // same refusal `maybe_publish` applies on the `waiting`
                // lane. A `waiting` Execution simply holds for the
                // scheduled firing; a `queued` admission can never
                // reach that `waiting`-only path, so once the backoff
                // elapses the hold consumes the intent and performs the
                // re-issue it gated — `consumed` recorded before the
                // action, the firing path's own ordering.
                let retry = tx
                    .recovery_intents()?
                    .into_iter()
                    .filter(|i| {
                        i.execution_id.as_ref() == Some(&execution.id)
                            && i.state == RecoveryIntentState::Pending
                            && i.kind == "retry"
                    })
                    .min_by_key(|i| i.due_at_unix_seconds);
                if let Some(retry) = retry {
                    if execution.state == ExecutionState::Waiting
                        || retry.due_at_unix_seconds > now_unix_seconds
                    {
                        tx.apply(&Effect::RecordDeferral {
                            execution_id: execution.id.clone(),
                            reason: "retry_backoff".into(),
                            diagnostic: format!(
                                "republish of {produced_object} defers to the persisted \
                                 retry intent {} until {}",
                                retry.intent_id, retry.due_at_unix_seconds
                            ),
                        })?;
                        return Ok(None);
                    }
                    consume_intent(tx, &retry.intent_id)?;
                }
                // A stale-position verdict skips the transport account
                // entirely — the refusal's receipt never charged it —
                // so the counter gates only verdicts whose receipts
                // could have charged it: a `stale_head` re-issues free
                // of an account earlier failures exhausted, bound to
                // the fresh position the refusal recorded — the same
                // free re-issue `maybe_publish` gives (#717 review).
                if !is_staleness_refusal(reason) {
                    // The receipt already charged this failure — the gate
                    // reads the durable counter exactly as it was left, on
                    // the same `>` threshold `maybe_publish` and the retry
                    // firing apply, so `== max` still permits the re-issue.
                    let usage = tx
                        .work_usage(&work.id)?
                        .unwrap_or_else(|| WorkUsage::new(&work.id));
                    if usage.transport_retries_used > work.policy.transport_max_retries {
                        return park(
                            tx,
                            format!(
                                "produced commit {produced_object} is unpublished: the republish \
                                 push to {branch} keeps failing ({reason}); publish \
                                 {produced_object} to {branch} manually, then resume once the \
                                 head observation lands"
                            ),
                            vec![RepairPrerequisite::OperatorDecision],
                        );
                    }
                }
            }
            HostActionStatus::Unsupported { reason } => {
                return park(
                    tx,
                    format!(
                        "produced commit {produced_object} is unpublished: push_ref is \
                         outside the host's capability map ({reason}); publish \
                         {produced_object} to {branch} manually, then resume once the \
                         head observation lands"
                    ),
                    vec![RepairPrerequisite::OperatorDecision],
                );
            }
            _ => {}
        }
    } else if work.provenance == WorkProvenance::Adopted {
        // A review-arm-adopted Work mints no host-write intents
        // (review-arming.md §9): the produced head can only reach the
        // accepted head out-of-band.
        return park(
            tx,
            format!(
                "produced commit {produced_object} is unpublished and an adopted \
                 (review-only) Work mints no host-write intents; publish \
                 {produced_object} to {branch} out-of-band, then resume once the head \
                 observation names it"
            ),
            vec![RepairPrerequisite::OperatorDecision],
        );
    }
    // Other unreconciled intents hold the stage the way `maybe_publish`
    // holds: park on the newest one's resolution rather than queuing a
    // second write behind it. The gate covers a failed `latest_push`
    // too — an older attempt still in flight or another kind of
    // outstanding effect blocks the re-issue just as it blocks the
    // `waiting` lane's outstanding check.
    if let Some(outstanding) = crate::projection::outstanding_actions(tx, &work.id)?
        .into_iter()
        .last()
    {
        return park(
            tx,
            format!(
                "produced commit {produced_object} never reached the accepted head; \
                 effect {outstanding} is outstanding — the lane holds on its \
                 resolution"
            ),
            vec![RepairPrerequisite::EffectResolution {
                action_id: outstanding,
            }],
        );
    }
    match mint_republish_push(
        tx,
        work,
        &work_intents,
        produced_object,
        execution,
        now_unix_seconds,
    )? {
        RepublishMint::Minted(action_id) => park(
            tx,
            format!(
                "produced commit {produced_object} never reached the accepted head; \
                 republish intent {action_id} recorded for {branch} — the lane resumes \
                 when the effect resolves"
            ),
            vec![RepairPrerequisite::EffectResolution { action_id }],
        ),
        RepublishMint::Unauthorized => park(
            tx,
            format!(
                "produced commit {produced_object} is unpublished and push_ref is not \
                 authorized; authorize the capability or publish {produced_object} to \
                 {branch} out-of-band, then resume once the head observation lands"
            ),
            vec![RepairPrerequisite::Capability {
                capability: HostCapability::PushRef,
            }],
        ),
        RepublishMint::ClaimConflict(existing) => {
            // The dispatch recheck's own hold: a foreign claim on the
            // minted ref leaves the Execution queued on a named
            // diagnostic rather than parking on the wrong prerequisite
            // or minting a push no reservation covers (#470).
            tx.apply(&Effect::RecordDeferral {
                execution_id: execution.id.clone(),
                reason: "resource_conflict".into(),
                diagnostic: serde_json::to_string(&existing).unwrap_or_default(),
            })?;
            Ok(None)
        }
    }
}

/// The persisted wait for a transport retry attempt (1-indexed): the
/// Work's configured schedule, the last entry repeating when attempts
/// exceed the list.
fn transport_backoff_seconds(policy: &WorkPolicy, attempt: u32) -> u64 {
    let schedule = &policy.transport_backoff_seconds;
    schedule
        .get(attempt.saturating_sub(1) as usize)
        .or_else(|| schedule.last())
        .copied()
        .unwrap_or(0)
}

/// Persist one `recovery_intents` row inside the deciding transaction —
/// written before any pass can act on it, so a crash between the
/// decision and the action can never lose or double-fire the schedule.
fn schedule_recovery_intent(
    tx: &mut dyn TxView,
    work: &Work,
    execution_id: Option<&ExecutionId>,
    kind: &str,
    due_at_unix_seconds: i64,
    evidence_basis: &str,
) -> Result<(), StoreError> {
    let scheduled_seq = tx.alloc_seq()?;
    let intent_id = tx.alloc_id("ri")?;
    tx.apply(&Effect::InsertRecoveryIntent {
        intent: RecoveryIntent {
            intent_id,
            work_id: work.id.clone(),
            execution_id: execution_id.cloned(),
            kind: kind.into(),
            due_at_unix_seconds,
            generation: work.version,
            evidence_basis: evidence_basis.into(),
            state: RecoveryIntentState::Pending,
            retirement_reason: None,
            retirement_generation: None,
            scheduled_seq,
        },
    })
}

/// Pause an Execution for a repairable hold, recording the typed
/// prerequisites and the immutable recovery decision.
///
/// Writer safety comes first (lifecycle.md): a `queued` Execution holds
/// no slot and no writer, so it pauses directly; an active Execution
/// enters `stopping` with a recorded `pause` desired action and settles
/// to `paused` only after writer-stop proof releases the slot. The pause
/// reason and prerequisites are persisted on the row now so the settle
/// lands on the recorded continuation.
///
/// Every repair pause also schedules its potential `requeue` in the
/// same deciding transaction — persisted before any recovery pass acts
/// on it. The firing guards decide whether it ever runs: an explicit
/// hold keeps it `pending`, unmet prerequisites hold it, terminal
/// evidence retires it.
fn pause_for_repair(
    tx: &mut dyn TxView,
    execution: &Execution,
    classification: &str,
    detail: &str,
    prerequisites: Vec<RepairPrerequisite>,
    now_unix_seconds: i64,
) -> Result<Option<Execution>, StoreError> {
    pause_for_repair_continuation(
        tx,
        execution,
        classification,
        detail,
        prerequisites,
        None,
        now_unix_seconds,
    )
}

/// Pause for a source-gate repair while preserving an interrupted
/// Waiting lane's verification/publication obligation (#892). Used by
/// both the observation-driven gate assessment and dispatch-time
/// admission so the same pause shape schedules the bounded requeue
/// with the Waiting continuation attached.
fn pause_preserving_waiting(
    tx: &mut dyn TxView,
    execution: &Execution,
    classification: &str,
    detail: &str,
    prerequisite: RepairPrerequisite,
    now_unix_seconds: i64,
) -> Result<Option<Execution>, StoreError> {
    pause_for_repair_continuation(
        tx,
        execution,
        classification,
        detail,
        vec![prerequisite],
        Some(RepairContinuation {
            role: None,
            decision_signature: None,
            record_decision: true,
            preserve_waiting: true,
        }),
        now_unix_seconds,
    )
}

/// The human-wait anchor for a pause transition: never move an
/// existing anchor backwards when a caller supplies an older time.
fn pause_anchor(previous: Option<i64>, now_unix_seconds: i64) -> Option<i64> {
    Some(previous.map_or(now_unix_seconds, |since| since.max(now_unix_seconds)))
}

/// The continuation a `pause_for_repair` authorizes beyond the hold
/// itself: `role` records the role the pause's authorized requeue
/// admits — the same `next_role` an arm or a judgment records on the
/// paused row — and `decision_signature` is the structured evidence
/// riding the recorded decision that a later re-evaluation binds (the
/// conflict escalation's obligation marker, #830). A plain hold
/// records neither.
struct RepairContinuation {
    role: Option<InvocationRole>,
    decision_signature: Option<String>,
    /// Whether this pause also appends its recovery decision row. A
    /// re-armed continuation for an evidence set whose decision is
    /// already durable suppresses only the duplicate ledger row — the
    /// pause transition and pending requeue still run, so a consumed
    /// requeue never strands a reopened Execution (#915 shadow review).
    record_decision: bool,
    /// A source-gate repair holds dispatch/publication dependent on the
    /// source; it must not discard an already-progressed Waiting lane's
    /// verification/publication obligation. The paused row carries the
    /// interrupted waiting reason and admission restores `waiting` on
    /// requeue instead of minting a default Coding Invocation (#892).
    preserve_waiting: bool,
}

/// `pause_for_repair` plus an optional continuation (see
/// `RepairContinuation`): the role the authorized requeue admits and
/// the signature a later re-evaluation binds.
fn pause_for_repair_continuation(
    tx: &mut dyn TxView,
    execution: &Execution,
    classification: &str,
    detail: &str,
    prerequisites: Vec<RepairPrerequisite>,
    continuation: Option<RepairContinuation>,
    now_unix_seconds: i64,
) -> Result<Option<Execution>, StoreError> {
    // A non-preserving pause abandons the active target-observation wait:
    // close its decision so a later wait episode starts with a fresh
    // deadline and opener request instead of inheriting the stale one.
    // The timeout path records its own closing decision below. An
    // `uncertain` Execution can still carry the wait it entered before
    // liveness became unverifiable, and a requeued preserved wait sits in
    // `queued`, so the same abandonment rule covers these states.
    let carries_target_wait = match execution.state {
        ExecutionState::Waiting => {
            execution.waiting_reason == Some(WaitingReason::TargetObservation)
        }
        ExecutionState::Uncertain => {
            execution.waiting_reason == Some(WaitingReason::TargetObservation)
                || execution.paused_waiting_reason == Some(WaitingReason::TargetObservation)
        }
        ExecutionState::Queued => {
            execution.paused_waiting_reason == Some(WaitingReason::TargetObservation)
        }
        _ => false,
    };
    let preserves_target_wait = continuation.as_ref().is_some_and(|c| c.preserve_waiting)
        && matches!(
            execution.state,
            ExecutionState::Waiting | ExecutionState::Uncertain | ExecutionState::Queued
        );
    let abandons_target_wait = carries_target_wait
        && !preserves_target_wait
        && classification != TARGET_OBSERVATION_TIMEOUT;
    if abandons_target_wait {
        supersede_target_observation_wait(
            tx,
            &execution.work_id,
            execution,
            "a non-preserving pause closed the target-observation wait",
        )?;
    }
    match execution.state {
        ExecutionState::Queued => {
            let mut next = execution.clone();
            if abandons_target_wait {
                next.waiting_reason = None;
                if next.paused_waiting_reason == Some(WaitingReason::TargetObservation) {
                    next.paused_waiting_reason = None;
                }
            }
            next.state = ExecutionState::Paused;
            next.pause_reason = Some(detail.to_string());
            next.repair_prerequisites = prerequisites.clone();
            next.paused_since_unix_seconds =
                pause_anchor(next.paused_since_unix_seconds, now_unix_seconds);
            if let Some(role) = continuation.as_ref().and_then(|c| c.role.as_ref()) {
                next.next_role = Some(role.clone());
            }
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: ExecutionState::Queued,
            })?;
            tx.apply(&Effect::ReleaseSlot {
                execution_id: execution.id.clone(),
            })?;
            tx.apply(&Effect::ClearDeferral {
                execution_id: execution.id.clone(),
            })?;
        }
        ExecutionState::Ready | ExecutionState::Running | ExecutionState::Waiting => {
            let mut next = execution.clone();
            if abandons_target_wait {
                next.waiting_reason = None;
                if next.paused_waiting_reason == Some(WaitingReason::TargetObservation) {
                    next.paused_waiting_reason = None;
                }
            }
            next.state = ExecutionState::Stopping;
            next.desired_action = Some(DesiredAction::Pause);
            next.pause_reason = Some(detail.to_string());
            next.repair_prerequisites = prerequisites.clone();
            if execution.state == ExecutionState::Waiting
                && continuation.as_ref().is_some_and(|c| c.preserve_waiting)
            {
                next.paused_waiting_reason = Some(
                    execution
                        .waiting_reason
                        .clone()
                        .unwrap_or(WaitingReason::Reconciliation),
                );
            }
            if let Some(role) = continuation.as_ref().and_then(|c| c.role.as_ref()) {
                next.next_role = Some(role.clone());
            }
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: execution.state.clone(),
            })?;
            // A pause supersedes an earlier wait explanation (e.g. a
            // waiting-lane resource conflict): leaving it on the row
            // would surface a stale deferral through the capacity Query
            // while the recorded pause reason owns the stall (#470
            // review).
            tx.apply(&Effect::ClearDeferral {
                execution_id: execution.id.clone(),
            })?;
        }
        ExecutionState::Uncertain => {
            let mut next = execution.clone();
            if abandons_target_wait {
                next.waiting_reason = None;
                if next.paused_waiting_reason == Some(WaitingReason::TargetObservation) {
                    next.paused_waiting_reason = None;
                }
            }
            next.desired_action = Some(DesiredAction::Pause);
            // The pause supersedes any fail intent the uncertainty
            // carried — its recorded cause goes with it.
            next.stop_cause = None;
            next.pause_reason = Some(detail.to_string());
            next.repair_prerequisites = prerequisites.clone();
            // An uncertain writer can still carry the Waiting lane
            // reason it held before liveness became unverifiable
            // (#892): a source-gate pause must preserve that lane just
            // as the direct Waiting pause does, so the later requeue
            // restores waiting instead of minting Coding.
            if continuation.as_ref().is_some_and(|c| c.preserve_waiting)
                && next.paused_waiting_reason.is_none()
                && let Some(reason) = execution.waiting_reason.clone()
            {
                next.paused_waiting_reason = Some(reason);
            }
            if let Some(role) = continuation.as_ref().and_then(|c| c.role.as_ref()) {
                next.next_role = Some(role.clone());
            }
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: ExecutionState::Uncertain,
            })?;
            tx.apply(&Effect::ClearDeferral {
                execution_id: execution.id.clone(),
            })?;
        }
        // Stopping with another recorded desire, paused, and terminal
        // states keep their recorded path.
        _ => return Ok(None),
    }
    let record_decision = continuation.as_ref().is_none_or(|c| c.record_decision);
    let decision_signature = continuation.and_then(|c| c.decision_signature);
    if record_decision {
        let usage = tx
            .work_usage(&execution.work_id)?
            .unwrap_or_else(|| WorkUsage::new(&execution.work_id));
        let seq = tx.alloc_seq()?;
        tx.apply(&Effect::InsertRecoveryDecision {
            decision: RecoveryDecision {
                id: new_id("rd"),
                work_id: execution.work_id.clone(),
                execution_id: Some(execution.id.clone()),
                classification: classification.into(),
                signature: decision_signature,
                prerequisites,
                detail: detail.into(),
                usage_after: serde_json::to_value(&usage).unwrap_or_default(),
                seq,
            },
        })?;
    }
    // The pause's potential recovery is scheduled in the same deciding
    // transaction — the requeue intent is persisted before any pass can
    // act on it. It is due immediately; the firing guards decide
    // whether it ever consumes — an explicit hold keeps it `pending`,
    // unmet prerequisites hold it, terminal evidence retires it.
    // Dedupe parity with the `retry` guard: one pending `requeue` per
    // Execution, so repeated pause/resume cycles can never accumulate
    // intents that starve the per-tick recovery budget.
    let requeue_pending = tx.recovery_intents()?.iter().any(|i| {
        i.execution_id.as_ref() == Some(&execution.id)
            && i.state == RecoveryIntentState::Pending
            && i.kind == "requeue"
    });
    if !requeue_pending {
        let work = tx
            .work(&execution.work_id)?
            .ok_or_else(|| StoreError::Internal {
                detail: "execution without work".into(),
            })?;
        schedule_recovery_intent(
            tx,
            &work,
            Some(&execution.id),
            "requeue",
            now_unix_seconds,
            classification,
        )?;
    }
    Ok(None)
}

/// The latest capability state a report recorded for (host, capability);
/// `None` means no report exists — the capability is unconfirmed.
pub(crate) fn capability_held(
    tx: &dyn ReadView,
    host: &crate::identity::HostInstanceId,
    capability: &HostCapability,
) -> Result<bool, StoreError> {
    Ok(match capability_state(tx, host, capability)? {
        Some(entry) => entry.usable(),
        None => false,
    })
}

fn capability_state(
    tx: &dyn ReadView,
    host: &crate::identity::HostInstanceId,
    capability: &HostCapability,
) -> Result<Option<crate::observation::CapabilityEntry>, StoreError> {
    // The newest report is the host's complete declaration: a
    // capability absent from it is revoked — falling back to an older
    // report's entry would keep a withdrawn grant usable.
    let observations = tx.observations_of_kind("capability_report")?;
    let mut latest_report: Option<(i64, usize, &Vec<crate::observation::CapabilityEntry>)> = None;
    for (index, o) in observations.iter().enumerate() {
        if let ObservationFact::CapabilityReport {
            host: report_host,
            capabilities,
        } = &o.fact
            // Reports persisted before unification may carry raw
            // endpoint spellings; the comparison is on canonical
            // host-instance identity, not transport spelling.
            && canonical_host_instance(report_host.as_str())
                == canonical_host_instance(host.as_str())
        {
            let key = (o.observed_unix_seconds, index);
            if latest_report.is_none_or(|old| key > (old.0, old.1)) {
                latest_report = Some((key.0, key.1, capabilities));
            }
        }
    }
    Ok(latest_report.and_then(|(_, _, capabilities)| {
        capabilities
            .iter()
            .find(|entry| &entry.capability == capability)
            .cloned()
    }))
}

/// What happened to an ingested Observation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IngestReceipt {
    Recorded,
    /// A source event delivered twice; the store's dedupe index caught it.
    Duplicate,
    Rejected(String),
}

/// Slice-0+ completion policy: a coding Invocation's required artifacts,
/// the required stage effects applied (ref published, change request
/// opened), and check + review + lane evidence covering the same current
/// target produce `succeeded`.
/// `now_unix_seconds` is the authoritative processing time for state
/// transitions and human-wait accounting; `obs.observed_unix_seconds`
/// ranks evidence and must not be substituted for it — a delayed event
/// processed now cannot backdate a wait or pause anchor.
pub fn handle_observation(
    store: &impl Store,
    config: &WorkloopConfig,
    obs: &Observation,
    now_unix_seconds: i64,
) -> Result<IngestReceipt, StoreError> {
    // Stage records are authored by Core inside its own transaction; the
    // ingest path — adapters, bridges, probes — carries no authority to
    // write pipeline history, so a delivered `StageEvidence` fact is
    // refused before it can enter the durable log.
    if matches!(obs.fact, ObservationFact::StageEvidence { .. }) {
        return Ok(IngestReceipt::Rejected(
            "stage evidence is Core-authored; ingest cannot write pipeline records".into(),
        ));
    }
    // Delivery identities are bounded opaque transport ids. Rejecting
    // invalid bytes at ingest keeps untrusted observations out of the
    // reserved internal namespaces and bounds the durable dedupe key.
    if let Some(delivery) = &obs.delivery
        && (crate::identity::check_opaque("delivery source", &delivery.source).is_err()
            || crate::identity::check_opaque("delivery event_id", &delivery.event_id).is_err())
    {
        return Ok(IngestReceipt::Rejected(
            "delivery identity is empty, oversized, or contains control characters".into(),
        ));
    }
    // The merge-check service record is a position, not history: each
    // service overwrites the pair's durable least-recently-serviced key
    // on the Work's usage row. Appending one observation per pair per
    // pass would grow the log without bound — and the per-pass rescans
    // with it — so the fact never enters the observation log at all.
    // The update deliberately bypasses the audited effect path too: a
    // position write per service must not mint an event_log row either.
    if let ObservationFact::MergeCheck { change, head } = &obs.fact {
        let Some(work_id) = &obs.subject_work_id else {
            return Ok(IngestReceipt::Rejected(
                "merge-check service record carries no work subject".into(),
            ));
        };
        return store.transact(|tx| {
            if let Some(mut usage) = tx.work_usage(work_id)? {
                usage.record_merge_check_service(
                    change,
                    head,
                    obs.observed_unix_seconds,
                    tx.next_counter("poll-service")?,
                );
                usage.clear_poll_enqueue(&PollTarget::MergeCheck(change.clone()));
                tx.write_merge_check_services(work_id, &usage.merge_check_services)?;
                tx.write_poll_enqueues(work_id, &usage.poll_enqueues)?;
            }
            Ok(IngestReceipt::Recorded)
        });
    }
    // The source-refresh service record is the same kind of position:
    // each consumed read slot overwrites the source's durable
    // least-recently-serviced key on the Work's usage row so the
    // pass's source queue rotates its deferred tail (#809). A deduped
    // or unavailable read appends no `Issue` fact, so this envelope
    // carries the service — appending it as an observation would grow
    // the log per source per pass, and writing it as an Effect would
    // mint an event_log row per source per pass.
    if let ObservationFact::SourceRefresh { issue } = &obs.fact {
        let Some(work_id) = &obs.subject_work_id else {
            return Ok(IngestReceipt::Rejected(
                "source-refresh service record carries no work subject".into(),
            ));
        };
        return store.transact(|tx| {
            if let Some(mut usage) = tx.work_usage(work_id)? {
                usage.record_source_refresh_service(
                    issue,
                    obs.observed_unix_seconds,
                    tx.next_counter("poll-service")?,
                );
                usage.clear_poll_enqueue(&PollTarget::Issue(issue.clone()));
                tx.write_source_refresh_services(work_id, &usage.source_refresh_services)?;
                tx.write_poll_enqueues(work_id, &usage.poll_enqueues)?;
            }
            Ok(IngestReceipt::Recorded)
        });
    }
    // The change-poll service record is the same kind of position: each
    // consumed poll slot overwrites the `(Work, change)` pair's durable
    // least-recently-serviced key on the Work's usage row so the fair
    // scheduler rotates the deferred tail instead of re-reading the
    // same leading pairs every pass (#852). The fact is a delivery
    // envelope only: ingest writes the cursor and never enters the
    // observation log or the event log.
    if let ObservationFact::ChangePoll { change } = &obs.fact {
        let Some(work_id) = &obs.subject_work_id else {
            return Ok(IngestReceipt::Rejected(
                "change-poll service record carries no work subject".into(),
            ));
        };
        return store.transact(|tx| {
            if let Some(mut usage) = tx.work_usage(work_id)? {
                usage.record_change_poll_service(
                    change,
                    obs.observed_unix_seconds,
                    tx.next_counter("poll-service")?,
                );
                usage.clear_poll_enqueue(&PollTarget::ChangePoll(change.clone()));
                tx.write_change_poll_services(work_id, &usage.change_poll_services)?;
                tx.write_poll_enqueues(work_id, &usage.poll_enqueues)?;
            }
            Ok(IngestReceipt::Recorded)
        });
    }
    // Host-reported free text is untrusted input: mergeability verdict
    // paths/reasons, completeness reasons, and host action result
    // reasons reach durable records and the worker prompt, so the fact
    // is normalized at the ingest boundary — covering every producer,
    // not only adapters that bound their own construction.
    let normalized;
    let obs = if matches!(
        obs.fact,
        ObservationFact::Mergeability { .. }
            | ObservationFact::Review { .. }
            | ObservationFact::HostRead { .. }
            | ObservationFact::HostActionResult { .. }
            | ObservationFact::InvocationLifecycle { .. }
    ) {
        let mut fact_obs = obs.clone();
        normalize_observation_fact(&mut fact_obs.fact);
        normalized = fact_obs;
        &normalized
    } else {
        obs
    };
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: obs.clone(),
            })?;
            assess(tx, config, obs, now_unix_seconds)?;
            // Event-driven release (review-arming.md §3): a
            // `change_binding` write or a producer settle inside this
            // same transaction may unblock deferred arms — re-evaluate
            // them now rather than waiting for the next service pass.
            crate::arm::reevaluate_open_arms(tx, config, now_unix_seconds)?;
            Ok(IngestReceipt::Recorded)
        })
        .or_else(|e| {
            if !is_dedupe_conflict(&e) {
                return Err(e);
            }
            // The delivery identity already has a recorded observation.
            // A byte-identical fact is a replay; a different fact under
            // the same identity is a producer conflict — like a changed
            // payload under one idempotency key, it is rejected, never
            // silently folded into the recorded row.
            let stored = match obs.delivery.as_ref() {
                Some(delivery) => store.transact(|tx| tx.observation_for_delivery(delivery))?,
                None => None,
            };
            let same_fact = stored.is_some_and(|existing| {
                canonical_json(&serde_json::to_value(&existing.fact).unwrap_or_default())
                    == canonical_json(&serde_json::to_value(&obs.fact).unwrap_or_default())
            });
            if same_fact {
                Ok(IngestReceipt::Duplicate)
            } else {
                Ok(IngestReceipt::Rejected(
                    "delivery identity reused with different content".into(),
                ))
            }
        })
}

/// Re-evaluate the persisted source gate against the recorded
/// observations without ingesting a new fact, for every work whose
/// fresh authoritative read deduped against the latest recorded
/// `Issue` fact this pass. The read itself still happened, so a gate
/// recorded under an older basis re-derives rather than holding a
/// stale classification until the remote happens to move (#703).
/// Under a fixed rule it is a no-op: the recompute lands on the same
/// gate the last ingest wrote. Batching keeps the dedupe hot path at
/// one write transaction per refresh pass, not one per source.
pub fn reassess_source_gates(
    store: &impl Store,
    work_ids: &BTreeSet<WorkId>,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    if work_ids.is_empty() {
        return Ok(());
    }
    store.transact(|tx| {
        for work_id in work_ids {
            assess_source_gate(tx, work_id, now_unix_seconds)?;
        }
        Ok(())
    })
}

/// Re-drive the `capability_held` publish evaluation without ingesting
/// a fact, for a capability pass whose merged report deduped against
/// the latest recorded report. The report's re-drive is the only
/// event that releases a Work parked at the capability gate, so
/// suppressing the observation must not suppress the sweep — a Work
/// whose merged report repeats the latest (its required set already
/// authorized by an earlier bounded report) would otherwise stay
/// parked behind an authorized ledger forever. `bound` is the subject
/// the suppressed observation would have carried: the scoped Work for
/// a `run --work` pass, `None` — the host-wide sweep — for an
/// unscoped one.
pub fn reassess_capability_waiters(
    store: &impl Store,
    config: &WorkloopConfig,
    host: &HostInstanceId,
    bound: Option<&WorkId>,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    store.transact(|tx| redrive_capability_waiters(tx, config, host, bound, now_unix_seconds))
}

/// Only the observations dedupe index classifies an insert as a replay;
/// every other uniqueness violation is a real invariant breach and must
/// propagate instead of being mistaken for a duplicate delivery. SQLite
/// reports the violated index by its column list for a column-keyed
/// unique index, and `delivery_event_id` appears in no other
/// constraint.
pub fn is_dedupe_conflict(e: &StoreError) -> bool {
    matches!(
        e,
        StoreError::ConstraintConflict { detail }
            if detail.contains("observations.delivery_event_id")
    )
}

/// A committed observation may move the Execution; every transition here is
/// evidence-driven — a worker claim is never an Outcome by itself.
fn assess(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    obs: &Observation,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    // Outbox reconciliation is delivery-bound, not execution-bound: the
    // intent's result must be recorded even when no active Execution can
    // be resolved, otherwise a pending intent blocks the outbox forever.
    let mut review_delivery_action = false;
    if let ObservationFact::HostActionResult {
        action_id,
        authenticated_actor,
        status,
        effects,
    } = &obs.fact
    {
        // Classify before `reconcile_intent` runs its ledger hooks: a
        // failed signal/publication vehicle clears its obligation's
        // `action_id` pointer, so the reverse link must be read from
        // the pre-receipt row. A duplicate/late Failed receipt for the
        // same vehicle must keep its classification after that pointer
        // is gone, so `PostComment` also checks the obligation decision
        // logs, which retain every minted vehicle id. Review-delivery
        // advisory effects ride their own accounting class and never
        // spend the publication-gating transport account (#911); the
        // required verdict-post and thread-delivery effects stay on
        // the publication account.
        let linked = tx.signal_for_action(action_id)?.is_some()
            || tx.publication_for_action(action_id)?.is_some();
        let intent = tx
            .action_intents()?
            .into_iter()
            .find(|i| i.action_id == *action_id);
        // Only comment/upsert obligations can be review-delivery
        // vehicles: a link lookup must never downgrade a required
        // verdict post or thread reply. Unknown intents default to the
        // publication account.
        let linked_comment_vehicle = linked
            && intent.as_ref().is_some_and(|i| {
                matches!(
                    i.action,
                    HostAction::PostComment { .. } | HostAction::UpsertComment { .. }
                )
            });
        let recorded_obligation_vehicle = match intent.as_ref() {
            Some(i) if matches!(i.action, HostAction::PostComment { .. }) => {
                review_delivery_vehicle_recorded(tx, action_id, &i.work_id)?
            }
            _ => false,
        };
        review_delivery_action = linked_comment_vehicle
            || recorded_obligation_vehicle
            || intent.as_ref().is_some_and(|i| {
                is_advisory_review_effect(i) || matches!(i.action, HostAction::UpsertComment { .. })
            });
        reconcile_intent(
            tx,
            action_id,
            authenticated_actor.clone(),
            status.clone(),
            effects.clone(),
            now_unix_seconds,
        )?;
    }
    // Source facts move the source gate regardless of execution state.
    if let ObservationFact::Issue { .. } = &obs.fact
        && let Some(work_id) = &obs.subject_work_id
    {
        assess_source_gate(tx, work_id, now_unix_seconds)?;
    }
    // A complete review seals an immutable round; the seal itself bumps
    // the Work's evidence generation when the occurrence set differs.
    if let ObservationFact::Review { .. } = &obs.fact
        && let Some(work_id) = &obs.subject_work_id
    {
        seal_round(tx, obs, work_id, now_unix_seconds)?;
    }
    // A capability report is host-scoped evidence with no work or
    // execution subject of its own, but it is the only event that can
    // turn a capability-blocked publish chain loose: re-drive every
    // Waiting execution on the reported host. `maybe_publish`
    // re-checks each precondition itself, so the sweep is safe on
    // every report — changed or not. A report carrying a work
    // subject — one a scoped `run --work` pass issued — bounds the
    // sweep to that Work, so the diagnostic pass records intents only
    // inside its scope.
    if let ObservationFact::CapabilityReport { host, .. } = &obs.fact {
        redrive_capability_waiters(
            tx,
            config,
            host,
            obs.subject_work_id.as_ref(),
            now_unix_seconds,
        )?;
    }
    // #902: a new-head observation refreshes the shadow-status comment
    // once status tracking exists for the change — making the modeled
    // new-head states observable (`Stale` for an unreviewed moved head,
    // `FixPending` when the prior verdict's findings are all closed).
    // Before any status artifact exists there is no comment to refresh.
    if let ObservationFact::ChangeHead { change, head } = &obs.fact {
        crate::signal::refresh_status_on_change_head(
            tx,
            change,
            head,
            obs.subject_work_id.as_ref(),
            now_unix_seconds,
        )?;
    }
    // Material progress stamps the no-progress clock with its durable
    // basis. Only a passing validation clears the equivalent-failure
    // streak: accepting a produced artifact is not evidence the failure
    // cleared, so the same failure keeps accumulating across fix
    // revisions (#914).
    if let Some(basis) = material_progress_basis(&obs.fact)
        && let Some(work_id) = &obs.subject_work_id
    {
        let mut usage = tx
            .work_usage(work_id)?
            .unwrap_or_else(|| WorkUsage::new(work_id));
        usage.last_progress_unix_seconds = Some(now_unix_seconds);
        usage.last_progress_basis = Some(basis);
        if resets_equivalent_failure(basis)
            && check_success_resets_equivalent_failure(tx, work_id, &usage, obs)?
        {
            usage.equivalent_failure_streak = 0;
            usage.equivalent_signature = None;
        }
        tx.apply(&Effect::UpdateWorkUsage { usage })?;
    }
    let execution = match (&obs.subject_execution_id, &obs.subject_work_id) {
        (Some(execution_id), _) => tx.execution(execution_id)?,
        (None, Some(work_id))
            if matches!(
                &obs.fact,
                ObservationFact::Check { .. }
                    | ObservationFact::Review { .. }
                    | ObservationFact::ChangeHead { .. }
                    | ObservationFact::ChangeClosed { .. }
                    | ObservationFact::BranchState { .. }
                    | ObservationFact::HostActionResult { .. }
                    | ObservationFact::Issue { .. }
                    | ObservationFact::Assessment { .. }
                    | ObservationFact::Mergeability { .. }
                    | ObservationFact::RemoteFence { .. }
            ) =>
        {
            crate::projection::current_execution(tx, work_id)?
        }
        (None, _) => None,
    };
    let Some(execution) = execution else {
        return Ok(());
    };
    let work_cancelled = tx
        .work(&execution.work_id)?
        .is_some_and(|work| work.terminal_intent.is_some());
    match &obs.fact {
        ObservationFact::ProcessState {
            invocation_id,
            process_identity,
            state,
            ..
        } => assess_process(
            tx,
            config,
            &execution,
            invocation_id,
            process_identity,
            state,
            now_unix_seconds,
        ),
        ObservationFact::LaunchRefused { invocation_id, .. } => {
            mark_invocation(tx, invocation_id, |_| InvocationState::Abandoned)?;
            // Definitely no process exists. lifecycle.md permits this
            // transition only from `ready`: a late refusal delivered after
            // cancel/stop (or a terminal settle) must not resurrect the
            // Execution to `paused`. The refusal still resolves the
            // Invocation itself — a spawn that never happened is not an
            // unresolved writer.
            if execution.state == ExecutionState::Ready && !work_cancelled {
                let mut next = execution.clone();
                // The refund binds to the attempt the current `ready`
                // admission minted — `<eid>:inv:<invocations_used - 1>`
                // since the counter never decrements. The supervisor
                // abandons the refused Invocation in its own transaction
                // before reporting, so the binding keys on the recorded
                // request id, not on the Invocation still being an
                // unresolved writer; a refusal re-delivered under a fresh
                // delivery id for an earlier attempt must not refund a
                // charged attempt a second time.
                let live_request = format!(
                    "{}:inv:{}",
                    execution.id.0,
                    execution.invocations_used.saturating_sub(1)
                );
                if let Some(inv) = tx
                    .invocations_for_execution(&execution.id)?
                    .into_iter()
                    .find(|inv| inv.id == *invocation_id && inv.request_id == live_request)
                {
                    // The mint charged the role and moved the one-shot
                    // note onto the request row in the same commit; the
                    // refused attempt hands both back (#704).
                    let consumed_note = tx
                        .request(&inv.request_id)?
                        .and_then(|request| request.resume_note);
                    refund_refused_attempt(
                        tx,
                        &mut next,
                        inv.role,
                        consumed_note,
                        &inv.request_id,
                    )?;
                }
                next.state = ExecutionState::Paused;
                next.pause_reason = Some("repair: launch refused before spawn".into());
                next.repair_prerequisites = vec![RepairPrerequisite::OperatorDecision];
                next.paused_since_unix_seconds =
                    pause_anchor(next.paused_since_unix_seconds, now_unix_seconds);
                tx.apply(&Effect::UpdateExecution {
                    execution: next,
                    expected_state: ExecutionState::Ready,
                })?;
                tx.apply(&Effect::ReleaseSlot {
                    execution_id: execution.id.clone(),
                })?;
            }
            Ok(())
        }
        ObservationFact::LaunchAbsenceUnprovable {
            invocation_id,
            reason,
        } => {
            // The bounded escalation for an unidentified launch: the
            // absence scans could not be completed a bounded number of
            // consecutive times. The Invocation stays an unresolved
            // writer — a live process may still exist, so no slot is
            // released — and is marked `unknown`: the distinct outcome
            // surfaces the unprovable absence to the operator while
            // the Execution is held for an operator decision. The
            // mark does not end the resolution — the poll loop keeps
            // scanning the `unknown` launch, so a later provable
            // answer (a re-bound writer or a completed clear) still
            // settles it under the recorded desired action; the
            // transient burst is never a permanent wedge. An intent
            // already recorded on the Execution (cancel/fail/pause)
            // is never overwritten, and a terminal Execution is never
            // resurrected — the state guard lives inside
            // `pause_for_repair`.
            mark_invocation(tx, invocation_id, |_| InvocationState::Unknown)?;
            if !work_cancelled
                && (execution.desired_action.is_none()
                    || execution.desired_action == Some(DesiredAction::Continue))
            {
                pause_for_repair(
                    tx,
                    &execution,
                    "absence_unprovable",
                    &format!("repair: launch absence unprovable: {reason}"),
                    vec![RepairPrerequisite::OperatorDecision],
                    now_unix_seconds,
                )?;
            }
            Ok(())
        }
        ObservationFact::RemoteFence {
            invocation_id,
            class,
            detail,
            ..
        } => {
            // A fenced remote writer is never released: the Invocation
            // stays an unresolved writer (a live remote process may
            // still exist) and is marked `unknown` — the outcome
            // survives the resolution loop, which keeps driving the
            // durable stop intent under any incarnation the contract
            // permits, so a later provable answer still settles the
            // writer under the recorded desired action. An Execution
            // already carrying a cancel/fail/pause desire keeps it —
            // `pause_for_repair` guards every state it cannot move —
            // and a terminal Execution is never resurrected. The
            // `remote_fence` classification on the decision ledger is
            // what the named Attention derives from while the fence
            // holds the Execution in `stopping`/`uncertain`/`paused`.
            if let Some(invocation_id) = invocation_id {
                mark_invocation(tx, invocation_id, |_| InvocationState::Unknown)?;
            }
            if work_cancelled {
                return Ok(());
            }
            let detail = format!("repair: remote fence {}: {detail}", class.as_str());
            let unheld = execution.desired_action.is_none()
                || execution.desired_action == Some(DesiredAction::Continue);
            let movable = matches!(
                execution.state,
                ExecutionState::Queued
                    | ExecutionState::Ready
                    | ExecutionState::Running
                    | ExecutionState::Waiting
                    | ExecutionState::Uncertain
            );
            if unheld && movable {
                pause_for_repair(
                    tx,
                    &execution,
                    "remote_fence",
                    &detail,
                    vec![RepairPrerequisite::OperatorDecision],
                    now_unix_seconds,
                )?;
            } else if !execution.state.is_terminal() {
                // An Execution already on its recorded stop/pause path —
                // or carrying a recorded desire — is never moved, but the
                // fence decision still lands on the ledger, or the named
                // Attention has nothing to derive from (the same rule
                // `escalate_conflict` applies to a human-held pause).
                let usage = tx
                    .work_usage(&execution.work_id)?
                    .unwrap_or_else(|| WorkUsage::new(&execution.work_id));
                let seq = tx.alloc_seq()?;
                tx.apply(&Effect::InsertRecoveryDecision {
                    decision: RecoveryDecision {
                        id: new_id("rd"),
                        work_id: execution.work_id.clone(),
                        execution_id: Some(execution.id.clone()),
                        classification: "remote_fence".into(),
                        signature: None,
                        prerequisites: vec![RepairPrerequisite::OperatorDecision],
                        detail,
                        usage_after: serde_json::to_value(&usage).unwrap_or_default(),
                        seq,
                    },
                })?;
            }
            Ok(())
        }
        ObservationFact::DispatchRefused {
            request_id,
            code,
            detail,
        } => {
            // No Invocation ever existed for the request: the refusal
            // is proven before spawn, so — like `LaunchRefused` — it
            // resolves the waiting Execution only from `ready` and
            // never resurrects a cancelled or settled one. The
            // durable refusal record keeps the typed code for audit;
            // the pause reason carries it verbatim for the operator.
            if execution.state == ExecutionState::Ready && !work_cancelled {
                let mut next = execution.clone();
                // The refund binds to the request the current `ready`
                // admission minted — `<eid>:inv:<invocations_used - 1>`
                // since the counter never decrements. A refusal
                // re-delivered under a fresh delivery id for an earlier
                // attempt's durable request row is stale history for
                // this live attempt: ignore it instead of refunding the
                // live attempt or pausing the Execution.
                let live_request = format!(
                    "{}:inv:{}",
                    execution.id.0,
                    execution.invocations_used.saturating_sub(1)
                );
                if *request_id != live_request {
                    return Ok(());
                }
                let live = tx
                    .request(request_id)?
                    .filter(|request| request.execution_id == execution.id);
                if let Some(request) = &live {
                    refund_refused_attempt(
                        tx,
                        &mut next,
                        request.role.clone(),
                        request.resume_note.clone(),
                        request_id,
                    )?;
                }
                // A Review whose target-branch revision is not yet
                // observed waits for the next source refresh to record
                // `branch_state` instead of parking the Work for an
                // operator decision. A genuine head move keeps the
                // `request.head_stale` refusal and operator pause below.
                if *code == "request.target_unobserved"
                    && let Some(request) = &live
                    && request.role == InvocationRole::Review
                    && let Some(work) = tx.work(&execution.work_id)?
                {
                    let branch = resolve_target_branch_source(tx, &work)?
                        .map(|source| source.target_branch)
                        .unwrap_or_default();
                    next.state = ExecutionState::Waiting;
                    next.waiting_reason = Some(WaitingReason::TargetObservation);
                    next.next_role = Some(InvocationRole::Review);
                    tx.apply(&Effect::UpdateExecution {
                        execution: next,
                        expected_state: ExecutionState::Ready,
                    })?;
                    tx.apply(&Effect::RecordDeferral {
                        execution_id: execution.id.clone(),
                        reason: "target_observation".into(),
                        diagnostic: format!(
                            "review dispatch awaits the target-branch observation for \
                             {branch}: {code}: {detail}"
                        ),
                    })?;
                    ensure_target_observation_wait(
                        tx,
                        &work,
                        &execution,
                        &branch,
                        Some(request_id.as_str()),
                        &format!(
                            "review dispatch refused {code}: {detail}; awaiting \
                             target-branch observation for {branch}"
                        ),
                        now_unix_seconds,
                    )?;
                    refund_target_move_reassessment_for_request(
                        tx,
                        &work.id,
                        &execution.id,
                        request_id,
                    )?;
                    return Ok(());
                }
                next.state = ExecutionState::Paused;
                next.pause_reason = Some(format!("repair: dispatch refused {code}: {detail}"));
                next.repair_prerequisites = vec![RepairPrerequisite::OperatorDecision];
                next.paused_since_unix_seconds =
                    pause_anchor(next.paused_since_unix_seconds, now_unix_seconds);
                tx.apply(&Effect::UpdateExecution {
                    execution: next,
                    expected_state: ExecutionState::Ready,
                })?;
                tx.apply(&Effect::ReleaseSlot {
                    execution_id: execution.id.clone(),
                })?;
                // The stall this refusal resolves may itself have been
                // explained by a `remote_slot_busy` deferral — the pause
                // reason is the capacity surface's answer now, so the
                // deferred explanation must not linger on a paused
                // execution.
                tx.apply(&Effect::ClearDeferral {
                    execution_id: execution.id.clone(),
                })?;
            }
            Ok(())
        }
        ObservationFact::Artifact { state, .. } => {
            assess_artifact(tx, config, &execution, state, now_unix_seconds)
        }
        ObservationFact::HostActionResult {
            status, action_id, ..
        } => {
            // The #320 review-effect split: verdict posting is a
            // required effect whose failures park under review-scoped
            // names, while thread resolve / status comments are
            // advisory — a failed side effect records a warning on
            // the decision ledger, never a pause or a transport
            // charge. The downgrade is scoped to review-lane intents:
            // the same action kinds under the publication role are
            // required writes and keep mandatory-receipt semantics.
            let intent = tx
                .action_intents()?
                .into_iter()
                .find(|i| i.action_id == *action_id);
            // `is_advisory_review_effect` is marker-aware: a
            // `shadow-review-head` upsert stays advisory even on the
            // legacy Publication-role fallback (#928), so a failed head
            // signal warns here instead of pausing the lane.
            let advisory = intent.as_ref().is_some_and(is_advisory_review_effect);
            let verdict_post = intent
                .as_ref()
                .is_some_and(|i| is_verdict_post_effect(&i.action));
            // The intent status was already updated above; only the
            // execution-facing transitions remain.
            if !work_cancelled
                && status == &HostActionStatus::Applied
                && execution.state == ExecutionState::Waiting
                && execution.waiting_reason != Some(WaitingReason::TargetObservation)
            {
                let mut next = execution.clone();
                next.waiting_reason = Some(WaitingReason::Ci);
                tx.apply(&Effect::UpdateExecution {
                    execution: next,
                    expected_state: execution.state.clone(),
                })?;
            }
            if let HostActionStatus::Failed { reason } = status
                && !work_cancelled
            {
                if advisory {
                    record_advisory_effect_warning(
                        tx,
                        &execution,
                        action_id,
                        format!("advisory review side effect failed ({reason})"),
                    )?;
                } else if is_authorization_verdict(reason) {
                    if execution.state == ExecutionState::Waiting {
                        // An authorization/eligibility verdict is terminal
                        // for the intent: retrying cannot change the
                        // outcome, so it never consumes the transport
                        // account or re-issues. The verdict itself pauses
                        // for an operator decision instead of degrading to
                        // a generic transport exhaustion.
                        pause_for_repair(
                            tx,
                            &execution,
                            if verdict_post {
                                "review_permission_denied"
                            } else {
                                "effect_authorization_denied"
                            },
                            "the stage effect was denied or the actor was ineligible; \
                             human action required",
                            vec![RepairPrerequisite::OperatorDecision],
                            now_unix_seconds,
                        )?;
                    }
                } else if is_deterministic_refusal(reason) {
                    // A deterministic non-transport refusal is terminal
                    // under its own class: it never consumes the
                    // transport account and owns no backoff — a retry
                    // intent can only buy the same verdict (#455). A
                    // stale-position verdict on a `push_ref` is curable
                    // and needs no pause: the adapter records the
                    // remote's fresh position before this receipt, and
                    // the publish pass below re-issues bound to it —
                    // no other action has a fresh-position re-issue
                    // path, so its staleness verdict is permanent like
                    // any other deterministic refusal: an identical
                    // re-issue buys the same verdict, and the lane
                    // pauses for an operator decision the way an
                    // authorization verdict does.
                    let curable_rebind = is_staleness_refusal(reason)
                        && tx.action_intents()?.iter().any(|i| {
                            i.action_id == *action_id
                                && matches!(i.action, HostAction::PushRef { .. })
                        });
                    if !curable_rebind && execution.state == ExecutionState::Waiting {
                        pause_for_repair(
                            tx,
                            &execution,
                            if verdict_post {
                                "review_refused"
                            } else {
                                "effect_refused"
                            },
                            "the stage effect was refused; an identical re-issue \
                             buys the same verdict — human action required",
                            vec![RepairPrerequisite::OperatorDecision],
                            now_unix_seconds,
                        )?;
                    }
                } else if review_delivery_action {
                    // A review-delivery / review-status host effect
                    // failed without a definite refusal: charge the
                    // separate advisory account, keep the receipt and
                    // a durable warning visible, and never consume the
                    // publication-gating transport bound or pause the
                    // lane on transport exhaustion. The obligation's
                    // own ledger (`max_review_publication_attempts`)
                    // bounds re-issue (#911).
                    record_advisory_transport_failure(
                        tx,
                        &execution,
                        action_id,
                        format!("review-delivery host effect failed ({reason})"),
                        "review_delivery_warning",
                    )?;
                } else {
                    // A definite no-effect failure is charged once —
                    // here, at its receipt — no matter which state the
                    // owning Execution is in: a write resolved while the
                    // Execution is parked or requeued consumed the same
                    // transport attempt, and the republish hold reads
                    // the durable counter exactly as receipts left it.
                    let work =
                        tx.work(&execution.work_id)?
                            .ok_or_else(|| StoreError::Internal {
                                detail: "execution without work".into(),
                            })?;
                    let mut usage = tx
                        .work_usage(&execution.work_id)?
                        .unwrap_or_else(|| WorkUsage::new(&execution.work_id));
                    usage.transport_retries_used += 1;
                    let attempt = usage.transport_retries_used;
                    let over = attempt > work.policy.transport_max_retries;
                    tx.apply(&Effect::UpdateWorkUsage { usage })?;
                    if execution.state == ExecutionState::Waiting {
                        if over {
                            pause_for_repair(
                                tx,
                                &execution,
                                "transport_exhausted",
                                "transport retry bound reached; human action required",
                                vec![RepairPrerequisite::OperatorDecision],
                                now_unix_seconds,
                            )?;
                        } else {
                            // Persisted backoff: the retry intent is
                            // written in this deciding transaction,
                            // before any re-issue acts on it —
                            // `maybe_publish` defers to the scheduled
                            // wait instead of re-issuing immediately.
                            // The observed failure classifies to its
                            // `recovery.*` budget key, which the intent
                            // records as its evidence basis.
                            if let Some(class) = classify_failure(&obs.fact) {
                                schedule_recovery_intent(
                                    tx,
                                    &work,
                                    Some(&execution.id),
                                    "retry",
                                    now_unix_seconds
                                        + transport_backoff_seconds(&work.policy, attempt) as i64,
                                    class.budget_key(),
                                )?;
                            }
                        }
                    }
                }
            }
            if !work_cancelled && matches!(status, HostActionStatus::Unsupported { .. }) {
                if advisory {
                    record_advisory_effect_warning(
                        tx,
                        &execution,
                        action_id,
                        "advisory review side effect is outside the host's capability map"
                            .to_string(),
                    )?;
                } else if execution.state == ExecutionState::Waiting {
                    // The operation is outside the host's capability map:
                    // terminal and explicit, never a transport failure and
                    // never retried. Pause for an operator decision instead
                    // of wedging on an effect that can never land or
                    // re-issuing the intent without bound.
                    pause_for_repair(
                        tx,
                        &execution,
                        if verdict_post {
                            "review_permission_denied"
                        } else {
                            "unsupported_effect"
                        },
                        "the stage effect is outside the host's capability map; \
                         human action required",
                        vec![RepairPrerequisite::OperatorDecision],
                        now_unix_seconds,
                    )?;
                }
            }
            // A terminal settle that deferred on this outstanding effect
            // may complete now — but only when every writer is already
            // resolved, so the stop proof is on record (the same rule
            // drive_stops applies before reporting the exit).
            let stop_pending = matches!(execution.state, ExecutionState::Stopping)
                || (execution.state == ExecutionState::Uncertain
                    && matches!(
                        execution.desired_action,
                        Some(DesiredAction::Cancel)
                            | Some(DesiredAction::Fail)
                            | Some(DesiredAction::Pause)
                            | Some(DesiredAction::Continue)
                    ));
            if stop_pending {
                let proved = if execution.state == ExecutionState::Uncertain
                    && execution.desired_action == Some(DesiredAction::Continue)
                {
                    // The Continue settle is new here: require the same
                    // durable writer stop proof the cancel path applies
                    // (`writers_proven_gone`), never resolve a local
                    // writer with recorded identities on `Done` alone
                    // (#566).
                    writers_proven_gone(tx, &execution)?
                } else {
                    !tx.invocations_for_execution(&execution.id)?
                        .iter()
                        .any(|i| i.state.is_unresolved_writer())
                };
                if proved {
                    settle_after_writer_gone(tx, config, &execution, now_unix_seconds)?;
                }
            }
            // A reconciled receipt is the only event that can advance the
            // publish chain or free a bounded retry: `push_ref` applied
            // unlocks `open_change_request`, and a failed receipt with
            // transport retries left needs a re-issued intent. Re-read the
            // Execution so a pause/settle recorded above is honored;
            // `maybe_publish` re-checks every precondition itself.
            if let Some(current) = tx.execution(&execution.id)?
                && current.state == ExecutionState::Waiting
            {
                maybe_publish(tx, config, &current, now_unix_seconds)?;
            }
            Ok(())
        }
        ObservationFact::Review { .. } => {
            // The findings pause is level-triggered: `assess_completion`
            // below pauses a `waiting` Execution whose sealed
            // current-target round still lacks a recorded judgment —
            // whether the review landed while `waiting` or while a
            // writer still ran (#574).
            Ok(())
        }
        // Only a new failed-check observation is a new failed
        // validation; a passing check (for example a sibling required
        // check finishing) must not re-record the still-failing set and
        // increment the equivalent-failure streak.
        ObservationFact::Check { conclusion, .. } => {
            if matches!(
                conclusion,
                CheckConclusion::Failure | CheckConclusion::Success
            ) {
                assess_check_failure(tx, &execution, obs, now_unix_seconds)?;
            }
            if conclusion == &CheckConclusion::Failure {
                persist_bound_deferral_on_check_failure(tx, obs, &execution, now_unix_seconds)?;
            }
            Ok(())
        }
        ObservationFact::Mergeability { .. } => {
            assess_mergeability(tx, config, &execution, obs, now_unix_seconds)
        }
        // The bound change closed without merge on the host: the
        // applied open stage is retired, so the publish pass re-derives
        // satisfaction from live evidence and re-mints the open (#578).
        ObservationFact::ChangeClosed { .. } if execution.state == ExecutionState::Waiting => {
            maybe_publish(tx, config, &execution, now_unix_seconds)
        }
        // The handoff acknowledgement these facts ride on is the
        // moment the produced commit became durable: publication may
        // now name it, so a waiting Execution re-evaluates its stage
        // intents.
        ObservationFact::ClaimedHeadCheck { .. } | ObservationFact::HandoffAcknowledged { .. }
            if execution.state == ExecutionState::Waiting =>
        {
            maybe_publish(tx, config, &execution, now_unix_seconds)
        }
        // The check's accepted report — and the binder's deferred
        // `Assessment` it produces — is the lane's deciding evidence
        // (#653): a waiting Execution re-evaluates the publish/
        // recheck gate on each accepted fact, never parks on
        // `Done`+exit0. Only lane-owned facts drive it: a writer's or
        // review's report keeps its own discharge path (`assess_completion`
        // below), so a mint can never outrun findings that seal one
        // pass later.
        ObservationFact::WorkerReport { invocation_id, .. }
        | ObservationFact::WorkerReportConflict { invocation_id, .. }
            if execution.state == ExecutionState::Waiting
                && tx
                    .invocations_for_execution(&execution.id)?
                    .iter()
                    .any(|i| {
                        &i.id == invocation_id && i.role == InvocationRole::InvariantCheck
                    }) =>
        {
            maybe_publish(tx, config, &execution, now_unix_seconds)
        }
        ObservationFact::Assessment { .. } if execution.state == ExecutionState::Waiting => {
            maybe_publish(tx, config, &execution, now_unix_seconds)
        }
        _ => Ok(()),
    }?;
    let Some(current) = tx.execution(&execution.id)? else {
        return Ok(());
    };
    let check_failure_ingest = matches!(
        &obs.fact,
        ObservationFact::Check {
            conclusion: CheckConclusion::Failure,
            ..
        }
    );
    assess_completion(tx, config, &current, now_unix_seconds, check_failure_ingest)
}

/// Decide one mergeability observation: a required-window conflict mints
/// exactly one bounded Fix request bound to `(head, base)`, while a
/// conflict that cannot be bound (or whose Work cannot accept a repair)
/// escalates to a paused human decision carrying the conflicting paths.
fn assess_mergeability(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    execution: &Execution,
    obs: &Observation,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    let ObservationFact::Mergeability {
        target,
        state,
        conflicting_paths,
        reason,
    } = &obs.fact
    else {
        return Ok(());
    };
    let disposition = plan_conflict(Some(target), *state, conflicting_paths, reason.as_deref());
    let repair = match disposition {
        ConflictDisposition::NotConflicting => return Ok(()),
        ConflictDisposition::Repair(request) => request,
        ConflictDisposition::Escalate(escalation) => {
            if conflict_episode_already_recorded(tx, &execution.work_id, None, target)? {
                return Ok(());
            }
            return escalate_conflict(tx, config, &execution.work_id, escalation, now_unix_seconds);
        }
    };
    if conflict_episode_already_recorded(tx, &execution.work_id, Some(&repair), target)? {
        return Ok(());
    }
    trigger_conflict_repair(tx, config, &execution.work_id, repair, now_unix_seconds)
}

/// Whether this exact conflict episode already produced a trigger. The
/// observation that is being assessed is already in the transaction, so
/// the first occurrence sees one matching fact and a repeat scan sees
/// two. The successor's input payload carries the episode id as a second,
/// scan-independent marker.
fn conflict_episode_already_recorded(
    tx: &mut dyn TxView,
    work_id: &WorkId,
    request: Option<&ConflictFixRequest>,
    target: &DiffTarget,
) -> Result<bool, StoreError> {
    let current_episode = ConflictEpisode::from_target(target).ok();
    let episode_id = request
        .map(ConflictFixRequest::episode_id)
        .or_else(|| current_episode.as_ref().map(ConflictEpisode::episode_id));
    let target_key = mergeability_target_key(target);
    let mut matching = 0usize;
    for observation in tx.observations_for_work(work_id)? {
        if let ObservationFact::Mergeability {
            target: observed,
            state,
            ..
        } = &observation.fact
            && *state == MergeabilityState::Conflicting
        {
            let candidate = ConflictEpisode::from_target(observed).ok();
            let same = match (&candidate, &current_episode) {
                (Some(a), Some(b)) => a == b,
                // An unbindable target has no episode id; its exact
                // `(change, head, optional base)` is still a stable
                // identity for suppressing repeated escalations.
                (None, None) => mergeability_target_key(observed) == target_key,
                (Some(a), None) => episode_id.as_ref().is_some_and(|id| a.episode_id() == *id),
                (None, Some(_)) => false,
            };
            if same {
                matching += 1;
            }
        }
    }
    if matching > 1 {
        return Ok(true);
    }
    let Some(episode_id) = episode_id else {
        return Ok(false);
    };
    Ok(tx.executions_for_work(work_id)?.iter().any(|execution| {
        execution
            .input
            .input
            .get("episode_id")
            .and_then(|v| v.as_str())
            == Some(episode_id.as_str())
            && execution.input.input.get("kind").and_then(|v| v.as_str()) == Some("conflict_repair")
    }))
}

fn mergeability_target_key(target: &DiffTarget) -> Vec<u8> {
    canonical_json(&serde_json::json!({
        "change": {
            "repository": target.change.repository,
            "change_request": target.change.change_request,
        },
        "head": target.head,
        "base": target.base,
        "target_revision": target.target_revision,
    }))
}

/// The conflict repair obligation this Execution's pause still holds
/// open: `Some` when the escalation that recorded the hold left a
/// bindable episode in its decision `signature` and that recorded
/// detail is still the Execution's pause reason — the same hold-reason
/// discrimination the `invariant_violation` requeue derivation applies.
/// A pause taken over by a later hold (`detail != pause_reason`) leaves
/// the ledger record behind for the hold that owns the reason, and an
/// escalation recorded against a different Execution stays its own.
/// The rebuilt request carries the exact recorded pair: re-evaluation
/// through `resume` needs no fresh observation and no moved revision
/// (#830).
fn conflict_repair_obligation(
    tx: &dyn ReadView,
    execution: &Execution,
) -> Result<Option<ConflictFixRequest>, StoreError> {
    let Some(reason) = execution.pause_reason.as_deref() else {
        return Ok(None);
    };
    Ok(tx
        .recovery_decisions(&execution.work_id)?
        .iter()
        .filter(|decision| {
            decision.execution_id.as_ref() == Some(&execution.id)
                && decision.classification == "conflict_unresolvable"
                && decision.detail == reason
        })
        .filter_map(|decision| {
            decision
                .signature
                .as_deref()
                .and_then(ConflictEscalation::obligation_request)
        })
        .next_back())
}

/// The Work-wide bounds a conflict repair admission must clear — the
/// mint-time gate in `trigger_conflict_repair` and the resume-time
/// re-evaluation of a recorded obligation (#830) share this predicate
/// so the blocker that escalated the episode is the same one `resume`
/// re-checks. `usage` is the caller's charging basis — a still-open
/// pause is folded in by `usage_charging_open_pause` so held time is
/// never billed as automatic. Returns the blocker description, `None`
/// when both hold.
fn conflict_repair_budget_blocked(
    work: &Work,
    usage: &WorkUsage,
    now_unix_seconds: i64,
) -> Option<String> {
    if automatic_seconds_used(usage, now_unix_seconds)
        .is_some_and(|automatic| automatic > work.policy.automatic_time_limit_seconds)
    {
        return Some("Work-wide automatic time limit reached".into());
    }
    if usage.fix_invocations_used >= work.policy.max_fix_invocations {
        return Some("Work-wide fix invocation bound reached".into());
    }
    None
}

/// A foreign live claim on any of the Work's source Issues blocks
/// conflict repair admission — same shared predicate as
/// `conflict_repair_budget_blocked`, returning the blocker
/// description. A residue claim owned by a dead Execution is released
/// in-transaction by `live_issue_claim` rather than blocking — the
/// first live claim returns early, so residue behind it is only swept
/// on the next evaluation.
fn conflict_repair_claim_blocked(
    tx: &mut dyn TxView,
    work_id: &WorkId,
) -> Result<Option<String>, StoreError> {
    for issue in &tx.issue_refs(work_id)? {
        if let Some((owner, _)) = live_issue_claim(tx, issue)?
            && &owner != work_id
        {
            return Ok(Some(format!("source {issue} is now owned by {}", owner.0)));
        }
    }
    Ok(None)
}

/// Produce the bounded Fix-class request for a conflict. A terminal Work
/// gets a successor Execution dedicated to the repair; a queued Work can
/// re-enter under the Fix role. A Work with a writer already in flight is
/// never disturbed — its conflict escalates instead.
fn trigger_conflict_repair(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    work_id: &WorkId,
    request: ConflictFixRequest,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    let Some(work) = tx.work(work_id)? else {
        return escalate_conflict(
            tx,
            config,
            work_id,
            ConflictEscalation {
                episode: Some(request.episode.clone()),
                reason: "conflict belongs to an unknown Work".into(),
                paths: request.paths.clone(),
            },
            now_unix_seconds,
        );
    };
    // A durable operator cancellation suppresses every automatic
    // conflict-repair path: no Fix successor and no reopened pause.
    if work.terminal_intent.is_some() {
        return Ok(());
    }
    // A conflict repair is a new automatic attempt charged against the
    // Work-wide automatic-time budget. When that budget is already
    // spent, admission would terminally fail the Execution with
    // `automatic_time_exhausted` instead of dispatching the Fix. The
    // Work-wide Fix bound gates at this seam for the same reason:
    // admission would hold the Execution with a bare
    // `fix_budget_exhausted` that drops the conflict reason and paths,
    // and the recorded episode never re-triggers. Escalate with the
    // exact conflict paths so a human decides. The predicate is shared
    // with the `resume` re-evaluation of the recorded obligation
    // (#830) so the blocker named here is the same one resume checks.
    let usage = tx
        .work_usage(work_id)?
        .unwrap_or_else(|| WorkUsage::new(work_id));
    // The Work's still-open pause — when the active Execution holds
    // one — is human-decision waiting, never automatic usage: evaluate
    // the bounds on the basis `close_pause_effects` will persist, like
    // `decide_extend_budget`'s consumed figure and the resume gate.
    let charged = match tx.active_execution(work_id)? {
        Some(active) => usage_charging_open_pause(&usage, &active, now_unix_seconds),
        None => usage,
    };
    if let Some(blocker) = conflict_repair_budget_blocked(&work, &charged, now_unix_seconds) {
        return escalate_conflict(
            tx,
            config,
            work_id,
            ConflictEscalation {
                episode: Some(request.episode.clone()),
                reason: format!("{blocker}; conflict repair requires an operator decision"),
                paths: request.paths.clone(),
            },
            now_unix_seconds,
        );
    }
    if let Some(active) = tx.active_execution(work_id)? {
        return match active.state {
            ExecutionState::Queued | ExecutionState::Waiting => {
                supersede_target_observation_wait(
                    tx,
                    work_id,
                    &active,
                    "conflict repair queued a Fix continuation",
                )?;
                let payload = conflict_payload(&request.episode, &request.paths);
                let seq = tx.alloc_seq()?;
                let mut next = active.clone();
                next.state = ExecutionState::Queued;
                next.enqueued_seq = seq;
                next.waiting_reason = None;
                next.paused_waiting_reason = None;
                next.next_role = Some(InvocationRole::Fix);
                next.input.input = payload;
                tx.apply(&Effect::UpdateExecution {
                    execution: next,
                    expected_state: active.state.clone(),
                })?;
                // `queued` holds no capacity reservation: a `waiting`
                // Execution's retained slot must be released here —
                // admission re-claims one below, and a row carried into
                // `queued` (and onward into `paused`) would wedge capacity
                // for every other Work (#593).
                tx.apply(&Effect::ReleaseSlot {
                    execution_id: active.id.clone(),
                })?;
                // Admission is the single request-creation seam; it also
                // enforces the Work-wide Fix budget before any emission.
                admit_queued_role(
                    tx,
                    config,
                    &active.id,
                    InvocationRole::Fix,
                    now_unix_seconds,
                )?;
                Ok(())
            }
            // A writer already in flight (ready/running) or a human-held
            // pause is never overwritten by an automatic repair. Hold for
            // human action with the exact pair and paths instead.
            _ => escalate_conflict(
                tx,
                config,
                work_id,
                ConflictEscalation {
                    episode: Some(request.episode.clone()),
                    reason: format!(
                        "conflict repair requires a queued or terminal Work; active Execution is {}",
                        execution_state_name(&active.state)
                    ),
                    paths: request.paths.clone(),
                },
                now_unix_seconds,
            ),
        };
    }
    let executions = tx.executions_for_work(work_id)?;
    let Some(last) = executions.last() else {
        return escalate_conflict(
            tx,
            config,
            work_id,
            ConflictEscalation {
                episode: Some(request.episode.clone()),
                reason: "conflict repair has no Execution lineage to extend".into(),
                paths: request.paths.clone(),
            },
            now_unix_seconds,
        );
    };
    if last.state != ExecutionState::Succeeded {
        return escalate_conflict(
            tx,
            config,
            work_id,
            ConflictEscalation {
                episode: Some(request.episode.clone()),
                reason: format!(
                    "conflict repair requires a completed Work; latest Execution is {}",
                    execution_state_name(&last.state)
                ),
                paths: request.paths.clone(),
            },
            now_unix_seconds,
        );
    }
    let issue_refs = tx.issue_refs(work_id)?;
    if let Some(blocker) = conflict_repair_claim_blocked(tx, work_id)? {
        return escalate_conflict(
            tx,
            config,
            work_id,
            ConflictEscalation {
                episode: Some(request.episode.clone()),
                reason: blocker,
                paths: request.paths.clone(),
            },
            now_unix_seconds,
        );
    }
    let spec = tx
        .spec(work_id, Some(work.spec))?
        .ok_or_else(|| StoreError::Internal {
            detail: "conflict repair Work has no spec".into(),
        })?;
    let seq = tx.alloc_seq()?;
    let mut input = last.input.clone();
    input.input = conflict_payload(&request.episode, &request.paths);
    input.resume = false;
    input.next_execution_input = last.input.next_execution_input.clone();
    input.previous_execution_outcome = last.outcome.clone();
    let mut successor = new_execution(
        tx,
        config,
        &work,
        &spec.payload,
        last.ordinal + 1,
        seq,
        input,
    )?;
    successor.next_role = Some(InvocationRole::Fix);
    // A successor inherits nothing from the dead lineage: a `pending`
    // intent that outlived its owning Execution is tombstoned with this
    // commit, never fired under the new Execution's identity (#576).
    retire_pending_intents(tx, work_id)?;
    tx.apply(&Effect::InsertExecution {
        execution: successor.clone(),
    })?;
    // The minted successor closes the execution-less wait — the span
    // since the last Execution settled joins `human_wait_seconds_total`
    // (#831).
    close_wait(tx, work_id, None, now_unix_seconds)?;
    if !issue_refs.is_empty() {
        tx.apply(&Effect::InsertIssueClaims {
            work_id: work_id.clone(),
            issues: issue_refs,
        })?;
    }
    admit_queued_role(
        tx,
        config,
        &successor.id,
        InvocationRole::Fix,
        now_unix_seconds,
    )?;
    Ok(())
}

/// Hold an unbindable/unrepairable conflict for a human with the paths
/// the host reported. A Work with an active Execution pauses that
/// Execution; a completed Work gets a paused successor so the Attention
/// projection names the conflict instead of hiding it.
fn escalate_conflict(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    work_id: &WorkId,
    escalation: ConflictEscalation,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    let reason = conflict_reason(&escalation.reason, &escalation.paths);
    // The episode rides the recorded decision's `signature`: the hold
    // is "repair admission blocked", not "obligation dropped", and the
    // signature is what a resume re-evaluates once the blocker clears —
    // eligibility needs no fresh observation or moved revision (#830).
    let signature = escalation.obligation_signature();
    let Some(work) = tx.work(work_id)? else {
        return Ok(());
    };
    // A cancelled Work owes no automatic conflict escalation or paused
    // successor; the operator terminal intent is already decided.
    if work.terminal_intent.is_some() {
        return Ok(());
    }
    if let Some(active) = tx.active_execution(work_id)? {
        // A human-held pause is never overwritten by an automatic
        // repair — but the escalation must still be recorded, or the
        // new conflict episode drops silently: an identical
        // re-observation dedupes at ingest, so nothing would ever mint
        // the hold the contract requires. The decision ledger carries
        // the same reason and paths the moved-state pause would write.
        // Its `signature` still binds the episode for audit — but the
        // hold belongs to the earlier pause reason
        // (`detail != pause_reason`), so `conflict_repair_obligation`
        // never arms a resume for it: the obligation stays inert until
        // a pause owns the conflict reason (#830).
        if matches!(
            active.state,
            ExecutionState::Paused | ExecutionState::Stopping
        ) {
            let usage = tx
                .work_usage(work_id)?
                .unwrap_or_else(|| WorkUsage::new(work_id));
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertRecoveryDecision {
                decision: RecoveryDecision {
                    id: new_id("rd"),
                    work_id: work_id.clone(),
                    execution_id: Some(active.id.clone()),
                    classification: "conflict_unresolvable".into(),
                    signature,
                    prerequisites: vec![RepairPrerequisite::OperatorDecision],
                    detail: reason,
                    usage_after: serde_json::to_value(&usage).unwrap_or_default(),
                    seq,
                },
            })?;
            return Ok(());
        }
        pause_for_repair_continuation(
            tx,
            &active,
            "conflict_unresolvable",
            &reason,
            vec![RepairPrerequisite::OperatorDecision],
            signature.map(|decision_signature| RepairContinuation {
                role: None,
                decision_signature: Some(decision_signature),
                record_decision: true,
                preserve_waiting: false,
            }),
            now_unix_seconds,
        )?;
        return Ok(());
    }
    let executions = tx.executions_for_work(work_id)?;
    let Some(last) = executions.last() else {
        return Ok(());
    };
    let spec = tx
        .spec(work_id, Some(work.spec))?
        .ok_or_else(|| StoreError::Internal {
            detail: "conflict escalation Work has no spec".into(),
        })?;
    let seq = tx.alloc_seq()?;
    let mut input = last.input.clone();
    input.previous_execution_outcome = last.outcome.clone();
    let mut paused = new_execution(
        tx,
        config,
        &work,
        &spec.payload,
        last.ordinal + 1,
        seq,
        input,
    )?;
    paused.state = ExecutionState::Paused;
    paused.pause_reason = Some(reason.clone());
    paused.repair_prerequisites = vec![RepairPrerequisite::OperatorDecision];
    paused.paused_since_unix_seconds =
        pause_anchor(paused.paused_since_unix_seconds, now_unix_seconds);
    // A successor inherits nothing from the dead lineage: a `pending`
    // intent that outlived its owning Execution is tombstoned with this
    // commit, never fired under the new Execution's identity (#576).
    retire_pending_intents(tx, work_id)?;
    let paused_id = paused.id.clone();
    tx.apply(&Effect::InsertExecution { execution: paused })?;
    // The paused successor still closes the execution-less wait — its
    // own `paused_since` takes over as the open human-decision span
    // (#831).
    close_wait(tx, work_id, None, now_unix_seconds)?;
    // The blocked obligation lands on the decision ledger like every
    // other escalation path — its `signature` is what `resume`
    // re-evaluates — while `detail == pause_reason` keeps the row off
    // Attention (the paused successor already surfaces `paused_judgment`).
    if signature.is_some() {
        let usage = tx
            .work_usage(work_id)?
            .unwrap_or_else(|| WorkUsage::new(work_id));
        let seq = tx.alloc_seq()?;
        tx.apply(&Effect::InsertRecoveryDecision {
            decision: RecoveryDecision {
                id: new_id("rd"),
                work_id: work_id.clone(),
                execution_id: Some(paused_id),
                classification: "conflict_unresolvable".into(),
                signature,
                prerequisites: vec![RepairPrerequisite::OperatorDecision],
                detail: reason,
                usage_after: serde_json::to_value(&usage).unwrap_or_default(),
                seq,
            },
        })?;
    }
    // A paused successor holds no issue claims — only an active
    // Execution does. Re-acquiring them here would both contradict
    // that rule and collide with a newer Work already owning a
    // source (the very case this escalation records), rolling back
    // the observation instead of recording the hold.
    Ok(())
}

/// Bound a fact's host-controlled free text at the ingest boundary:
/// the stored row, the repair request payload, and the worker prompt
/// all read only the bounded form. A completeness reason is the same
/// class of text — the transport detail an `unavailable` read carries
/// is host-supplied up to the capture bound, never trusted verbatim.
fn normalize_observation_fact(fact: &mut ObservationFact) {
    match fact {
        ObservationFact::Mergeability {
            conflicting_paths,
            reason,
            ..
        } => {
            *conflicting_paths = bound_conflict_paths(conflicting_paths);
            if let Some(reason) = reason {
                *reason = bound_reason_text(reason);
            }
        }
        ObservationFact::Review { completeness, .. }
        | ObservationFact::HostRead { completeness, .. } => {
            if let Completeness::Partial { reason } | Completeness::Unavailable { reason } =
                completeness
            {
                *reason = bound_reason_text(reason);
            }
        }
        ObservationFact::HostActionResult {
            status:
                HostActionStatus::Failed { reason }
                | HostActionStatus::Unsupported { reason }
                | HostActionStatus::Unknown { reason }
                | HostActionStatus::Retired { reason },
            ..
        } => {
            *reason = bound_reason_text(reason);
        }
        ObservationFact::InvocationLifecycle { evidence } => {
            evidence.enforce_bounds();
        }
        _ => {}
    }
}

/// A bounded human-facing diagnostic: the reason plus the reported
/// conflicting paths, capped so an attacker-controlled path list cannot
/// grow the pause record without bound.
fn conflict_reason(reason: &str, paths: &[String]) -> String {
    const MAX_PATHS: usize = 20;
    const MAX_CHARS: usize = 1024;
    let rendered = paths.iter().take(MAX_PATHS).cloned().collect::<Vec<_>>();
    let mut out = if rendered.is_empty() {
        reason.to_string()
    } else {
        format!("{reason}; conflicting paths: {}", rendered.join(", "))
    };
    if paths.len() > MAX_PATHS {
        out.push_str(&format!(" (+{} more)", paths.len() - MAX_PATHS));
    }
    if out.chars().count() > MAX_CHARS {
        out = out.chars().take(MAX_CHARS).collect();
    }
    out
}

fn execution_state_name(state: &ExecutionState) -> &'static str {
    match state {
        ExecutionState::Queued => "queued",
        ExecutionState::Ready => "ready",
        ExecutionState::Running => "running",
        ExecutionState::Waiting => "waiting",
        ExecutionState::Stopping => "stopping",
        ExecutionState::Paused => "paused",
        ExecutionState::Uncertain => "uncertain",
        ExecutionState::Succeeded => "succeeded",
        ExecutionState::Failed => "failed",
        ExecutionState::Cancelled => "cancelled",
    }
}

/// Record the reconciled intent status. `applied` requires a normalized
/// effect fact matching the intent's immutable payload; an unsupported
/// `applied` claim is recorded as `unknown` — invalid evidence can never
/// mark an intent applied.
fn reconcile_intent(
    tx: &mut dyn TxView,
    action_id: &str,
    authenticated_actor: Option<HostActorRef>,
    status: HostActionStatus,
    effects: Vec<NormalizedEffectFact>,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    let Some(intent) = tx
        .action_intents()?
        .into_iter()
        .find(|i| i.action_id == action_id)
    else {
        return Ok(());
    };
    // Terminal reconciliation sticks: a late receipt cannot resurrect a
    // failed, unsupported, or retired intent or downgrade an applied
    // one — with one drift exception. An `applied` intent whose remote
    // fact later diverges is re-armable: an `unknown` receipt re-opens
    // reconciliation, but only when authenticated by the intent's bound
    // actor *and* the receipt's effects carry the drift fact itself. A
    // stale or out-of-order transport-`unknown` without drift evidence
    // is not a re-arm — it would demote a settled intent behind a
    // receipt that proves nothing about the remote. An unauthenticated
    // or unbound receipt is invalid evidence and can never re-open a
    // reconciled intent. `unknown` stays reconcilable — a later
    // receipt for the same action_id is what resolves it.
    if intent.status == HostActionStatus::Applied {
        let drift_rearm = matches!(status, HostActionStatus::Unknown { .. })
            && authenticated_actor.as_ref() == Some(&intent.actor)
            && is_drift_evidence(&intent, &effects);
        if !drift_rearm {
            return Ok(());
        }
        return tx.apply(&Effect::UpdateHostActionIntent {
            action_id: action_id.to_string(),
            status,
            authenticated_actor,
            effects,
        });
    }
    if matches!(
        intent.status,
        HostActionStatus::Failed { .. }
            | HostActionStatus::Unsupported { .. }
            | HostActionStatus::Retired { .. }
    ) {
        // A receipt cannot resurrect a terminal intent — but the
        // publication ledger still needs an authenticated `applied`
        // fact it carries (#312): the artifact that posted before its
        // vehicle retired resolves its obligation `delivered` while
        // the intent record itself stays untouched.
        if status == HostActionStatus::Applied
            && authenticated_actor.as_ref() == Some(&intent.actor)
            && effect_matches(&intent, &effects)
        {
            crate::publication::note_publication_receipt(
                tx,
                action_id,
                &HostActionStatus::Applied,
            )?;
            crate::signal::note_signal_receipt(tx, action_id, &HostActionStatus::Applied)?;
        }
        return Ok(());
    }
    // A receipt authenticated as a different actor than the binding
    // authorized is invalid evidence — whatever status it claims, it
    // settles nothing. The intent stays outstanding as
    // `unknown{actor_mismatch}`, never `applied` and never `failed`.
    // The #321 review lane names the same violation
    // `reviewer_actor_mismatch`: review effects publish only under the
    // dedicated reviewer identity the binding records.
    if authenticated_actor
        .as_ref()
        .is_some_and(|a| a != &intent.actor)
    {
        return tx.apply(&Effect::UpdateHostActionIntent {
            action_id: action_id.to_string(),
            status: HostActionStatus::Unknown {
                reason: reviewer_actor_mismatch_reason(&intent).into(),
            },
            authenticated_actor,
            effects,
        });
    }
    let recorded = match status {
        HostActionStatus::Applied if effect_matches(&intent, &effects) => HostActionStatus::Applied,
        HostActionStatus::Applied => HostActionStatus::Unknown {
            reason: "applied claim carried no matching effect fact".into(),
        },
        // `retired` is a lifecycle tombstone only the supervisor
        // records — a receipt claiming it proves nothing about the
        // remote and settles no verdict.
        HostActionStatus::Retired { .. } => HostActionStatus::Unknown {
            reason: "retired is a lifecycle record, not a host verdict".into(),
        },
        other => other,
    };
    let applied = recorded == HostActionStatus::Applied;
    tx.apply(&Effect::UpdateHostActionIntent {
        action_id: action_id.to_string(),
        status: recorded.clone(),
        authenticated_actor,
        effects: effects.clone(),
    })?;
    // The publication ledger's receipt hook (#312): a settled vehicle
    // marks its obligation `delivered`, or records the failure and
    // frees the row for the service pass's re-issue. The signal
    // ledger's hook (#334) advances by the same receipt.
    crate::publication::note_publication_receipt(tx, action_id, &recorded)?;
    crate::signal::note_signal_receipt(tx, action_id, &recorded)?;
    // The open receipt committing is the moment the lane's durable
    // change binding exists (review-arming.md §4 `change_binding`):
    // deferred arms gated on binding proof re-resolve on this write.
    if applied && matches!(intent.action, HostAction::OpenChangeRequest { .. }) {
        let work_cancelled = tx
            .work(&intent.work_id)?
            .is_some_and(|work| work.terminal_intent.is_some());
        let mut wrote_binding = false;
        for e in &effects {
            if let NormalizedEffectFact::ChangeOpened {
                change,
                target_branch,
                ..
            } = e
                && effect_matches(&intent, std::slice::from_ref(e))
            {
                let existing =
                    tx.change_binding(&change.repository, change.change_request.as_str())?;
                // A cancelled Work's late receipt cannot steal the
                // change binding back from another Work that adoption
                // recovery already re-bound it to (#910).
                if work_cancelled
                    && existing
                        .as_ref()
                        .is_some_and(|b| b.work_id != intent.work_id)
                {
                    continue;
                }
                let superseded = existing.as_ref().map(|b| b.work_id.clone());
                let expected = existing.as_ref().map(|b| b.recorded_seq).unwrap_or(0);
                let seq = tx.alloc_seq()?;
                tx.apply(&Effect::UpsertChangeBinding {
                    binding: crate::arm::ChangeBinding {
                        repository: change.repository.clone(),
                        change_request: change.change_request.as_str().to_string(),
                        work_id: intent.work_id.clone(),
                        target_branch: Some(target_branch.clone()),
                        base: None,
                        target_revision: None,
                        provenance: crate::arm::BindingProvenance::Lane,
                        recorded_seq: seq,
                    },
                    expected_seq: expected,
                })?;
                // The re-bound row no longer names the superseded
                // Work, and every embedded adoption record naming the
                // change but a different Work is stale linkage from
                // this commit: re-check their execution-less waits now
                // so the markers anchor at this receipt rather than
                // leaking automatic time until an unrelated transition
                // (#831).
                settle_stale_change_links(
                    tx,
                    change,
                    &intent.work_id,
                    superseded,
                    now_unix_seconds,
                )?;
                wrote_binding = true;
            }
        }
        if wrote_binding {
            // The fresh binding can link an already-open review arm to
            // the Work: re-evaluate the execution-less wait so a marker
            // opened at terminal settle closes (and folds) now that the
            // arm is a durable machinery continuation (#831).
            settle_wait(tx, &intent.work_id, None, None, now_unix_seconds)?;
        }
    }
    Ok(())
}

/// Whether the receipt evidences real drift for this intent — a
/// remote ref observation proving the pushed revision is no longer
/// contained. Only a `push_ref` intent has a drift fact; for every
/// other action an `unknown` receipt against an `applied` intent is a
/// stale or out-of-order transport record, never re-arm evidence.
fn is_drift_evidence(intent: &HostActionIntent, effects: &[NormalizedEffectFact]) -> bool {
    let HostAction::PushRef {
        branch, produced, ..
    } = &intent.action
    else {
        return false;
    };
    effects.iter().any(|e| {
        matches!(
            e,
            NormalizedEffectFact::RefPublished {
                repository,
                branch: ref_branch,
                produced: ref_produced,
                relation: RefRelation::Diverged,
                ..
            } if repository == &intent.repository
                && ref_branch == branch
                && ref_produced == produced
        )
    })
}

/// Whether the receipt's normalized facts contain one matching the
/// intent's immutable payload.
fn effect_matches(intent: &HostActionIntent, effects: &[NormalizedEffectFact]) -> bool {
    effects.iter().any(|e| match (&intent.action, e) {
        (
            HostAction::PushRef {
                branch, produced, ..
            },
            NormalizedEffectFact::RefPublished {
                repository,
                branch: ref_branch,
                produced: ref_produced,
                observed,
                relation,
            },
        ) => {
            repository == &intent.repository
                && ref_branch == branch
                && ref_produced == produced
                && observed.repository == produced.repository
                && matches!(relation, RefRelation::Equal | RefRelation::Ancestor)
        }
        (
            HostAction::OpenChangeRequest {
                source_branch,
                target_branch,
                ..
            },
            NormalizedEffectFact::ChangeOpened {
                change,
                source_branch: opened_source,
                target_branch: opened_target,
                ..
            },
        ) => {
            change.repository == intent.repository
                && opened_source == source_branch
                && opened_target == target_branch
        }
        (
            HostAction::UpdateChangeRequest {
                change,
                expected_head,
                ..
            },
            NormalizedEffectFact::MetadataUpdated {
                change: updated,
                head,
                ..
            },
        ) => updated == change && head == expected_head,
        (
            HostAction::PostComment {
                change,
                expected_head,
                marker,
                body,
            }
            | HostAction::UpsertComment {
                change,
                expected_head,
                marker,
                body,
            },
            NormalizedEffectFact::CommentPosted {
                change: commented,
                marker: comment_marker,
                body_digest,
                target,
                ..
            },
        ) => {
            // A marker match alone must not adopt a foreign comment:
            // the observed body must digest to the intent's own body.
            commented == change
                && comment_marker == marker
                && *body_digest
                    == sha256_hex(
                        "comment-v1",
                        &canonical_json(&serde_json::json!({ "body": body })),
                    )
                && target.as_ref().is_none_or(|t| &t.head == expected_head)
        }
        (
            HostAction::PublishReviewFeedback {
                change,
                head,
                body,
                inline_comments,
            },
            NormalizedEffectFact::ReviewPublished {
                change: reviewed,
                head: reviewed_head,
                body_digest,
                comments_digest,
                comments_degraded,
                ..
            },
        ) => {
            // The recorded body is the review's identity and the
            // inline comments digest binds the attached comments (#904):
            // a receipt carrying the right change/head but a different
            // stored body or attached inline payload never matches. A
            // degraded body-only receipt binds the deterministic
            // folded body and no inline comments.
            let normal_body_digest = sha256_hex(
                "review-v1",
                &canonical_json(&serde_json::json!({ "body": body })),
            );
            let degraded_body = crate::publication::degraded_review_body(body, inline_comments);
            let degraded_body_digest = sha256_hex(
                "review-v1",
                &canonical_json(&serde_json::json!({ "body": degraded_body })),
            );
            let expected_comments_digest =
                crate::publication::review_comments_digest(inline_comments);
            let empty_comments_digest = crate::publication::review_comments_digest(&[]);
            let receipt_matches = if *comments_degraded {
                !inline_comments.is_empty()
                    && *body_digest == degraded_body_digest
                    && comments_digest
                        .as_deref()
                        .is_none_or(|digest| digest == empty_comments_digest)
            } else {
                *body_digest == normal_body_digest
                    && match comments_digest {
                        Some(digest) if inline_comments.is_empty() => {
                            *digest == empty_comments_digest
                        }
                        Some(digest) => *digest == expected_comments_digest,
                        None => inline_comments.is_empty(),
                    }
            };
            reviewed == change && reviewed_head == head && receipt_matches
        }
        (
            HostAction::ReplyToThread {
                change,
                thread_id,
                marker,
                ..
            },
            NormalizedEffectFact::ReplyPosted {
                change: replied,
                thread_id: replied_thread,
                marker: reply_marker,
                ..
            },
        ) => replied == change && replied_thread == thread_id && reply_marker == marker,
        (
            HostAction::OutdateReviewFinding {
                change,
                reply_marker,
                resolved_body,
                unresolved_body,
                ..
            },
            NormalizedEffectFact::ReplyPosted {
                change: replied,
                marker,
                body_digest,
                ..
            },
        ) => {
            let resolved_digest = sha256_hex(
                "reply-v1",
                &canonical_json(&serde_json::json!({ "body": resolved_body })),
            );
            let unresolved_digest = sha256_hex(
                "reply-v1",
                &canonical_json(&serde_json::json!({ "body": unresolved_body })),
            );
            replied == change
                && marker == reply_marker
                && (*body_digest == resolved_digest || *body_digest == unresolved_digest)
        }
        (
            HostAction::OutdateReviewFinding { change, head, .. },
            NormalizedEffectFact::ThreadResolved {
                change: resolved,
                target,
                observed,
                relation,
                ..
            },
        ) => {
            resolved == change
                && &target.head == head
                && observed.repository == head.repository
                && matches!(relation, RefRelation::Equal | RefRelation::Ancestor)
        }
        (
            HostAction::ResolveThread {
                change,
                thread_id,
                head,
            },
            NormalizedEffectFact::ThreadResolved {
                change: resolved,
                thread_id: resolved_thread,
                target,
                observed,
                relation,
            },
        ) => {
            resolved == change
                && resolved_thread == thread_id
                && &target.head == head
                && observed.repository == head.repository
                && matches!(relation, RefRelation::Equal | RefRelation::Ancestor)
        }
        (
            HostAction::MarkReady {
                change,
                expected_head,
            },
            NormalizedEffectFact::ReadyObserved {
                change: readied,
                head,
                observed,
                relation,
            },
        ) => {
            readied == change
                && head == expected_head
                && observed.repository == expected_head.repository
                && matches!(relation, RefRelation::Equal | RefRelation::Ancestor)
        }
        _ => false,
    })
}

/// Whether a failed host-action receipt reports an authorization or
/// eligibility verdict — `denied` when the actor lacks the grant,
/// `ineligible` when the actor's class cannot perform the operation.
/// These are terminal for the intent and never transport failures:
/// a retry cannot change the verdict, so it must not consume the
/// transport retry account or re-issue the intent.
fn is_authorization_verdict(reason: &str) -> bool {
    reason == "denied" || reason == "ineligible"
}

/// The unknown-reason an actor-mismatched receipt records (#321):
/// review-lane intents (the dedicated `review`/`discussion` identity
/// bindings) publish only under that actor, so a foreign-identity
/// receipt names `reviewer_actor_mismatch`; every other lane keeps
/// the generic `actor_mismatch` class. Callers that recognize an
/// already-recorded mismatch must compare against this — a bare
/// `actor_mismatch` literal misses every review-lane intent.
pub fn reviewer_actor_mismatch_reason(intent: &HostActionIntent) -> &'static str {
    if matches!(intent.role, ActorRole::Review | ActorRole::Discussion) {
        "reviewer_actor_mismatch"
    } else {
        "actor_mismatch"
    }
}

/// Whether `action_id` is recorded as a review-delivery obligation
/// vehicle in the durable signal/publication decision logs. The
/// obligation rows clear `action_id` on a failed receipt to free the
/// row for re-issue, but their append-only decision logs retain the
/// `vehicle_minted`/`reissued` reason, so a duplicate or late Failed
/// receipt for the same vehicle keeps its advisory accounting class
/// (#911).
fn review_delivery_vehicle_recorded(
    tx: &dyn ReadView,
    action_id: &str,
    work_id: &WorkId,
) -> Result<bool, StoreError> {
    for signal in tx.signals_for_work(work_id)? {
        if tx
            .signal_decisions(&signal.signal_id)?
            .iter()
            .any(|d| d.reason.as_deref() == Some(action_id))
        {
            return Ok(true);
        }
    }
    for publication in tx.publications_for_work(work_id)? {
        if tx
            .publication_decisions(&publication.publication_id)?
            .iter()
            .any(|d| d.reason.as_deref() == Some(action_id))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether the intent's effect is an advisory review side-effect —
/// the thread bookkeeping and status comments the #320 contract
/// degrades to a warning rather than a lane block: a failed resolve
/// or comment cannot change the recorded verdict, so it never pauses
/// the lane and never holds settlement. The downgrade binds the
/// review lanes (`review`/`discussion` role bindings), plus any
/// `shadow-review-head`-marked upsert even on the legacy publication
/// role fallback (#928). The same action kinds recorded under the
/// publication role without that marker are required writes —
/// `comment_create` covers ordinary comments the accepted profile
/// requires — and keep the authorization pause and refusal pause of
/// every other required effect. Verdict posting
/// (`publish_review_feedback`) and the delivery effects keep the
/// required mandatory-receipt semantics.
///
/// Transport accounting is classified separately at receipt time
/// (`review_delivery_action` in `assess`): obligation-linked
/// `PostComment`/`UpsertComment` review-delivery vehicles (durably
/// identified through the signal/publication decision logs, so
/// duplicate/late receipts stay classified after the obligation
/// clears its live `action_id`), advisory review-lane effects, and any
/// `UpsertComment` charge the advisory account; required verdict
/// posting (`publish_review_feedback`), thread delivery
/// (`thread_reply`), and ordinary publication-role writes with no
/// review-delivery obligation keep the publication-gating
/// `transport_retries_used` account (#911).
pub(crate) fn is_advisory_review_effect(intent: &HostActionIntent) -> bool {
    // The hermes shadow-review-head upsert is an advisory signal comment
    // even when a legacy binding mints it under the Publication role.
    let shadow_review_head = matches!(
        &intent.action,
        HostAction::UpsertComment { marker, .. }
            if marker == crate::shadow_review_head::SHADOW_REVIEW_HEAD_MARKER
    );
    shadow_review_head
        || (matches!(intent.role, ActorRole::Review | ActorRole::Discussion)
            && matches!(
                intent.action,
                HostAction::PostComment { .. }
                    | HostAction::UpsertComment { .. }
                    | HostAction::ResolveThread { .. }
                    | HostAction::OutdateReviewFinding { .. }
            ))
}

/// Whether the intent is the review lane's verdict posting — the
/// required side of the #320 split whose failures park with
/// review-scoped verdicts rather than the generic stage-effect names.
fn is_verdict_post_effect(action: &HostAction) -> bool {
    matches!(action, HostAction::PublishReviewFeedback { .. })
}

/// A durable warning for a failed advisory review side effect (#320):
/// the decision ledger records the failure class without pausing the
/// lane; the failure is charged to the separate advisory transport
/// account, never the publication-gating one (#911).
fn record_advisory_effect_warning(
    tx: &mut dyn TxView,
    execution: &Execution,
    action_id: &str,
    detail: String,
) -> Result<(), StoreError> {
    record_advisory_transport_failure(
        tx,
        execution,
        action_id,
        detail,
        "review_side_effect_warning",
    )
}

/// Record a definite no-effect failure of an advisory or review-
/// delivery host effect on its own cumulative account and durable
/// ledger class (#911). The publication-gating `transport_retries_used`
/// account is never touched here: a verified produced commit stays
/// publishable when review-status delivery fails. The receipt stays
/// `failed` in `host_action_intents` and the obligation ledger keeps
/// its own failure/re-issue bound, so nothing is silently zeroed.
fn record_advisory_transport_failure(
    tx: &mut dyn TxView,
    execution: &Execution,
    action_id: &str,
    detail: String,
    classification: &str,
) -> Result<(), StoreError> {
    let mut usage = tx
        .work_usage(&execution.work_id)?
        .unwrap_or_else(|| WorkUsage::new(&execution.work_id));
    usage.advisory_transport_retries_used += 1;
    let usage_snapshot = serde_json::to_value(&usage).unwrap_or_default();
    tx.apply(&Effect::UpdateWorkUsage { usage })?;
    let seq = tx.alloc_seq()?;
    tx.apply(&Effect::InsertRecoveryDecision {
        decision: RecoveryDecision {
            id: new_id("rd"),
            work_id: execution.work_id.clone(),
            execution_id: Some(execution.id.clone()),
            classification: classification.into(),
            signature: Some(action_id.to_string()),
            prerequisites: vec![],
            detail,
            usage_after: usage_snapshot,
            seq,
        },
    })?;
    Ok(())
}

/// Whether a failed host-action receipt reports a stale-position
/// verdict — the lease's own refusal: `stale_head` when the guarded
/// ref's observed position differs from the recorded one. Terminal
/// for the intent but never a transport failure: the adapter records
/// the remote's fresh position before the receipt, so a re-issue
/// bound to observed truth never buys the same refusal — and never
/// consumes the transport account. A remote `git push` update
/// rejection is *not* staleness: under `--force-with-lease` the lease
/// check precedes the update, so a `fetch first` / `non-fast-forward`
/// verdict already ran with the guard satisfied — an identical
/// re-issue buys the identical verdict, which is the deterministic
/// `git push:` refusal class below.
fn is_staleness_refusal(reason: &str) -> bool {
    reason == "stale_head"
}

/// Whether a failed host-action receipt reports a deterministic
/// non-transport refusal — a definite no-effect verdict an identical
/// re-issue can never change: remote rejections (`git push:` —
/// including the `fetch first` / `non-fast-forward` write-policy
/// verdicts a server can only emit after the lease held), transport
/// configuration (`git transport …`), definite host API verdicts
/// (`gh api …` — a transient status such as a throttle or request
/// timeout is reported `unknown`, never a refusal), input-validation
/// refusals (`invalid …`, `repository id …`, `issue id …`,
/// `change request …`), guarded-write verdicts (`expected head
/// moved`), and stale-position verdicts.
/// These record under their own class and are terminal for the intent
/// — never charged to `transport_retries_used` and never given a
/// backoff: a retry intent can only buy the same refusal (#455).
fn is_deterministic_refusal(reason: &str) -> bool {
    is_staleness_refusal(reason)
        || reason == "expected head moved"
        || reason.starts_with("git push:")
        || reason.starts_with("git transport")
        || reason.starts_with("gh api ")
        || reason.starts_with("invalid ")
        || reason.starts_with("repository id ")
        || reason.starts_with("issue id ")
        || reason.starts_with("change request ")
}

/// Whether `check_id` belongs to the required-checks failing set that
/// produced `key`. Exact membership is reconstructed from recorded
/// observations per head (which also resolves legacy `checks:a+b` keys
/// and bounded overflow markers); the bounded key parser is the fallback
/// when no recorded failing set matches.
#[allow(clippy::too_many_arguments, clippy::type_complexity)]
fn required_check_in_stored_signature(
    key: &str,
    check_id: &str,
    required_checks: &[String],
    observations: &[Observation],
    current: usize,
    change: &ChangeRequestRef,
    current_head: &CommitRevision,
) -> bool {
    let mut timeline: Vec<(i64, usize, &Observation)> = observations[..current]
        .iter()
        .enumerate()
        .filter(|(_, o)| {
            matches!(
                &o.fact,
                ObservationFact::Check { change: c, .. }
                    | ObservationFact::ChangeHead { change: c, .. }
                    if c == change
            )
        })
        .map(|(index, o)| (o.observed_unix_seconds, index, o))
        .collect();
    timeline.sort_by_key(|(time, index, _)| (*time, *index));
    let mut active_head: Option<&CommitRevision> = None;
    let mut head_maps: Vec<(
        &CommitRevision,
        BTreeMap<&str, (i64, usize, CheckConclusion)>,
    )> = vec![(current_head, BTreeMap::new())];
    for (_, index, o) in timeline {
        match &o.fact {
            ObservationFact::ChangeHead { change: c, head } if c == change => {
                active_head = Some(head);
            }
            ObservationFact::Check {
                change: c,
                head,
                check_id: id,
                conclusion,
                ..
            } if c == change
                && (active_head.is_none() || active_head == Some(head))
                && matches!(
                    conclusion,
                    CheckConclusion::Failure | CheckConclusion::Success
                ) =>
            {
                let map = if let Some((_, map)) = head_maps.iter_mut().find(|(h, _)| *h == head) {
                    map
                } else {
                    head_maps.push((head, BTreeMap::new()));
                    &mut head_maps.last_mut().expect("just pushed").1
                };
                let replace = map
                    .get(id.as_str())
                    .is_none_or(|(t, i, _)| (*t, *i) < (o.observed_unix_seconds, index));
                if replace {
                    map.insert(
                        id.as_str(),
                        (o.observed_unix_seconds, index, conclusion.clone()),
                    );
                }
            }
            _ => {}
        }
    }
    for (_, latest) in head_maps {
        let mut failing: Vec<String> = required_checks
            .iter()
            .filter(|id| {
                latest
                    .get(id.as_str())
                    .is_some_and(|(_, _, c)| c == &CheckConclusion::Failure)
            })
            .cloned()
            .collect();
        if failing.is_empty() {
            continue;
        }
        failing.sort_unstable();
        failing.dedup();
        let signature = FailureSignature::required_checks(failing.clone())
            .expect("a non-empty failing set is a valid signature");
        let legacy_key = (failing.len() <= crate::verification_output::MAX_FAILURE_IDENTITIES)
            .then(|| {
                let mut bounded: Vec<String> = failing
                    .iter()
                    .map(|id| crate::verification_output::bound_normalized_identity(id))
                    .collect();
                bounded.sort_unstable();
                bounded.dedup();
                format!("checks:{}:failure", bounded.join("+"))
            });
        if signature.canonical_key() == key || legacy_key.as_deref() == Some(key) {
            return failing.iter().any(|id| id == check_id);
        }
    }
    crate::failure_signature::required_checks_signature_contains(key, check_id)
}

/// Whether a passing check observation may clear the shared
/// equivalent-failure streak: it must be a required check on the
/// current target head, its latest prior observation for that check on
/// that head must be `Failure` (a check actually turning passing), and
/// the stored signature must not belong to the bound-verification path
/// (a required-check success never clears a bound-verification streak).
fn check_success_resets_equivalent_failure(
    tx: &dyn ReadView,
    work_id: &WorkId,
    usage: &WorkUsage,
    obs: &Observation,
) -> Result<bool, StoreError> {
    let ObservationFact::Check {
        change,
        head,
        check_id,
        producer,
        conclusion: CheckConclusion::Success,
    } = &obs.fact
    else {
        return Ok(false);
    };
    if usage
        .equivalent_signature
        .as_deref()
        .is_some_and(is_bound_verification_signature_key)
    {
        return Ok(false);
    }
    let Some(work) = tx.work(work_id)? else {
        return Ok(false);
    };
    let Some(target) = current_target(tx, work_id)? else {
        return Ok(false);
    };
    if change != &target.change || head != &target.head {
        return Ok(false);
    }
    let Some(spec) = tx.spec(work_id, Some(work.approved_spec))? else {
        return Ok(false);
    };
    if !spec.payload.required_checks.iter().any(|id| id == check_id) {
        return Ok(false);
    }
    let Some(signature_key) = usage.equivalent_signature.as_deref() else {
        return Ok(false);
    };
    let observations = tx.observations_for_work(work_id)?;
    let Some(current) = observations.iter().rposition(|o| {
        matches!(
            &o.fact,
            ObservationFact::Check {
                change: c,
                head: h,
                check_id: id,
                producer: p,
                conclusion,
            } if c == change
                && h == head
                && id == check_id
                && p == producer
                && conclusion == &CheckConclusion::Success
        ) && o.subject_work_id == obs.subject_work_id
            && o.subject_execution_id == obs.subject_execution_id
            && o.observed_unix_seconds == obs.observed_unix_seconds
    }) else {
        return Ok(false);
    };
    let current_key = (obs.observed_unix_seconds, current);
    let mut prior_decisive: Option<(i64, usize, &CheckConclusion)> = None;
    for (index, o) in observations[..current].iter().enumerate() {
        if let ObservationFact::Check {
            change: c,
            head: h,
            check_id: id,
            conclusion,
            ..
        } = &o.fact
            && c == change
            && id == check_id
        {
            let key = (o.observed_unix_seconds, index);
            if h == head && key > current_key {
                // A newer observation for this check on the current head
                // already exists; a delayed older Success cannot clear it.
                return Ok(false);
            }
            let decisive_on_this_head = h == head
                && matches!(
                    conclusion,
                    CheckConclusion::Failure | CheckConclusion::Success
                );
            // Stale Success observations from superseded heads are
            // ignored; earlier-head Failure still proves the check was
            // failing before it turned passing on the current head.
            let earlier_head_failure = h != head && conclusion == &CheckConclusion::Failure;
            if (decisive_on_this_head || earlier_head_failure)
                && prior_decisive.is_none_or(|(t, i, _)| (t, i) < key)
            {
                prior_decisive = Some((key.0, key.1, conclusion));
            }
        }
    }
    // Only a decisive prior Failure counts; a Pending re-run between the
    // failure and this success does not erase that the check was failing,
    // and a failure on an earlier target head still turned passing here.
    if !prior_decisive.is_some_and(|(_, _, conclusion)| conclusion == &CheckConclusion::Failure) {
        return Ok(false);
    }
    Ok(required_check_in_stored_signature(
        signature_key,
        check_id,
        &spec.payload.required_checks,
        &observations,
        current,
        change,
        head,
    ))
}

/// The durable basis an observed fact commits as material progress —
/// the recovery-policy progress definition: an accepted artifact, a
/// required check now passing, or an unknown effect resolved. Log
/// volume and new commits alone never count.
pub fn material_progress_basis(fact: &ObservationFact) -> Option<MaterialProgressBasis> {
    match fact {
        ObservationFact::Artifact {
            state: ArtifactFact::Present { .. },
            ..
        } => Some(MaterialProgressBasis::AcceptedArtifact),
        ObservationFact::Check {
            conclusion: CheckConclusion::Success,
            ..
        } => Some(MaterialProgressBasis::CheckNowPassing),
        ObservationFact::HostActionResult {
            status: HostActionStatus::Applied,
            ..
        } => Some(MaterialProgressBasis::UnknownEffectResolved),
        _ => None,
    }
}

/// The Work's material-progress clock, derived from the durable usage
/// row. `last_progress_at` is the committed timestamp of the last
/// material-progress record, or the latest dispatch when no newer
/// progress exists — a Work with neither anchors at first dispatch. A
/// stored signal that cannot be read — a timestamp without its
/// recorded basis, or one preceding first dispatch — is `Unknown`:
/// surfaced, never treated as progress or as death.
///
/// The dispatch anchor is what keeps a recovered Work alive (#748): a
/// pause, recovery requeue, or operator resume re-dispatches through
/// the same admission seam, and the freshly minted invocation measures
/// its own `no_progress_seconds` window from that commit — the waits
/// the chain survived are never billed as the new writer's stall.
pub fn material_progress(
    tx: &dyn ReadView,
    work_id: &WorkId,
) -> Result<MaterialProgressSignal, StoreError> {
    let Some(usage) = tx.work_usage(work_id)? else {
        return Ok(MaterialProgressSignal::NotStarted);
    };
    let first = usage.first_dispatch_unix_seconds;
    let dispatched = [usage.last_dispatch_unix_seconds, first]
        .into_iter()
        .flatten()
        .max();
    match usage.last_progress_unix_seconds {
        None => match dispatched {
            Some(at) => Ok(MaterialProgressSignal::Reading(MaterialProgress {
                work_id: work_id.clone(),
                last_progress_at: at,
                basis: None,
            })),
            None => Ok(MaterialProgressSignal::NotStarted),
        },
        Some(at) if usage.last_progress_basis.is_some() && first.is_none_or(|f| at >= f) => {
            let anchor = dispatched.map_or(at, |d| d.max(at));
            Ok(MaterialProgressSignal::Reading(MaterialProgress {
                work_id: work_id.clone(),
                last_progress_at: anchor,
                basis: (anchor == at)
                    .then_some(usage.last_progress_basis)
                    .flatten(),
            }))
        }
        Some(_) => Ok(MaterialProgressSignal::Unknown),
    }
}

/// The observed failure's class — which `recovery.*` budget key the
/// Work's policy charges. `None` for facts that are not failures and
/// for terminal verdicts a retry cannot change.
pub fn classify_failure(fact: &ObservationFact) -> Option<FailureClass> {
    match fact {
        ObservationFact::HostActionResult { status, .. } => match status {
            HostActionStatus::Failed { reason }
                if !is_authorization_verdict(reason) && !is_deterministic_refusal(reason) =>
            {
                Some(FailureClass::Transport)
            }
            HostActionStatus::Unknown { .. } => Some(FailureClass::UnknownEffect),
            _ => None,
        },
        ObservationFact::Check {
            conclusion: CheckConclusion::Failure,
            ..
        } => Some(FailureClass::Repair),
        _ => None,
    }
}

/// Recompute the source gate from the latest authoritative reads.
/// `complete` coverage requires every spec source to carry a matching
/// fresh read; a mismatch holds as `changed` (new spec + reapproval),
/// an unavailable read holds as `unavailable`.
///
/// "Matching" is defined over the spec-relevant content — the canonical
/// `content_digest` and the lifecycle `state`. `source_revision` is the
/// host's read token (GitHub's `updated_at`, e.g.): it moves on every
/// kind of remote activity — labels, comments, cross-references — so a
/// token move with identical content is recorded evidence of activity,
/// never spec invalidation (#703).
fn assess_source_gate(
    tx: &mut dyn TxView,
    work_id: &WorkId,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    let Some(work) = tx.work(work_id)? else {
        return Ok(());
    };
    if matches!(work.source_gate, SourceGate::NotApplicable) {
        return Ok(());
    }
    // A durably cancelled Work owes no automatic source-gate rewrite or
    // repair pause: an observation arriving on a legacy nonterminal
    // Execution must not revive operator Attention (#910).
    if work.terminal_intent.is_some() {
        return Ok(());
    }
    let spec = tx
        .spec(work_id, Some(work.approved_spec))?
        .ok_or_else(|| StoreError::Internal {
            detail: "work without approved spec".into(),
        })?;
    let observations = tx.observations_for_work(work_id)?;
    let mut latest: BTreeMap<&IssueRef, (i64, usize, &Observation)> = BTreeMap::new();
    for (index, o) in observations.iter().enumerate() {
        if let ObservationFact::Issue { issue, .. } = &o.fact {
            let replace = latest
                .get(issue)
                .is_none_or(|(t, i, _)| (*t, *i) < (o.observed_unix_seconds, index));
            if replace {
                latest.insert(issue, (o.observed_unix_seconds, index, o));
            }
        }
    }
    let mut gate = SourceGate::Matches;
    for source in &spec.payload.sources {
        match latest.get(&source.issue) {
            None => {
                gate = gate.min_gate(SourceGate::NeedsCheck);
            }
            Some((_, _, o)) => match &o.fact {
                ObservationFact::Issue {
                    content_digest,
                    state,
                    ..
                } => {
                    if state == &IssueState::Unavailable {
                        gate = gate.min_gate(SourceGate::Unavailable);
                    } else if state == &IssueState::Closed
                        || content_digest != &source.content_digest
                    {
                        gate = gate.min_gate(SourceGate::Changed);
                    }
                }
                _ => unreachable!(),
            },
        }
    }
    if gate != work.source_gate {
        let mut next_work = work.clone();
        next_work.source_gate = gate;
        next_work.version += 1;
        tx.apply(&Effect::UpdateWork {
            work: next_work,
            expected: work.version,
        })?;
        // A changed/unavailable source also pauses a queued or running
        // Execution for repair; `Matches` unblocks through the normal
        // dispatch scan.
        if matches!(gate, SourceGate::Changed | SourceGate::Unavailable)
            && let Some(execution) = tx.active_execution(work_id)?
            && matches!(
                execution.state,
                ExecutionState::Queued
                    | ExecutionState::Ready
                    | ExecutionState::Running
                    | ExecutionState::Waiting
                    | ExecutionState::Uncertain
            )
        {
            let (classification, detail, prereq) = match gate {
                SourceGate::Changed => (
                    "source_changed",
                    "source changed after spec approval; a new spec revision and reapproval are required",
                    RepairPrerequisite::SpecReapproval,
                ),
                _ => (
                    "source_unavailable",
                    "source read unavailable; a fresh matching read is required",
                    RepairPrerequisite::SourceRead,
                ),
            };
            pause_preserving_waiting(
                tx,
                &execution,
                classification,
                detail,
                prereq,
                now_unix_seconds,
            )?;
        }
    }
    Ok(())
}

/// Seal an immutable review round for a complete review fact. An
/// identical set on the same target is idempotent; a changed set — the
/// same-head finding growth case — installs a new round and bumps the
/// Work's evidence generation.
fn seal_round(
    tx: &mut dyn TxView,
    obs: &Observation,
    work_id: &WorkId,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    let ObservationFact::Review {
        target,
        source,
        source_revision,
        completeness,
        occurrences,
    } = &obs.fact
    else {
        return Ok(());
    };
    // The review lane binds the configured reviewer identity: when the
    // Work's host binding names a review actor, only a review reported
    // under that actor seals a round. A review from any other source —
    // the generic automation identity included — stays recorded as an
    // observation but is never authoritative review evidence, so it can
    // satisfy no lane and trigger no findings pause.
    if let Some(work) = tx.work(work_id)?
        && let Some(bound) = work.binding.actor_for(ActorRole::Review)
        && source.as_str() != bound.actor.as_str()
        // The adapter-generated empty-review-stream fact is the
        // complete-empty round for the head it examined (no submitted
        // review): it seals even with a bound reviewer identity, while
        // any foreign non-empty review source still never seals.
        && !(source.as_str() == "github.reviews" && occurrences.is_empty())
    {
        return Ok(());
    }
    if !completeness.is_complete() {
        // An incomplete review is recorded as evidence but never seals a
        // round; it can satisfy nothing.
        return Ok(());
    }
    let mut set_material: Vec<(String, String)> = occurrences
        .iter()
        .map(|o| {
            (
                o.source_key.clone(),
                o.content_digest.clone().unwrap_or_default(),
            )
        })
        .collect();
    set_material.sort();
    set_material.dedup();
    let set_digest = sha256_hex(
        "round-v1",
        canonical_json(&serde_json::json!({
            "target": target,
            "occurrences": set_material,
        }))
        .as_slice(),
    );
    let publication_verdict = if occurrences.is_empty() {
        crate::publication::PublicationVerdict::Pass
    } else {
        crate::publication::PublicationVerdict::Findings
    };
    let finding_count = occurrences.len() as u32;
    if let Some(latest) = latest_round_for_target(tx, work_id, target)?
        && latest.set_digest == set_digest
        && latest.completeness == "complete"
    {
        // Idempotent redelivery of the identical set for this target; an
        // unrelated newer round must not force a duplicate seal. A
        // same-head re-review that returned the identical set still
        // re-settles an in-progress shadow-status comment.
        if let Some(work) = tx.work(work_id)? {
            crate::publication::resettle_status_if_in_progress(
                tx,
                &work,
                target,
                publication_verdict,
                finding_count,
                now_unix_seconds,
            )?;
        }
        return Ok(());
    }
    let seq = tx.alloc_seq()?;
    let generation = tx
        .latest_round(work_id)?
        .map(|r| r.generation + 1)
        .unwrap_or(0);
    let round = ReviewRound {
        id: new_id("round"),
        work_id: work_id.clone(),
        target: target.clone(),
        source: source.clone(),
        source_revision: source_revision.clone(),
        completeness: match completeness {
            Completeness::Complete => "complete".to_string(),
            Completeness::Partial { reason } => format!("partial:{reason}"),
            Completeness::Unavailable { reason } => format!("unavailable:{reason}"),
        },
        set_digest,
        generation,
        seq,
    };
    let occurrences: Vec<FindingOccurrence> = occurrences
        .iter()
        .enumerate()
        .map(|(i, o)| FindingOccurrence {
            id: format!("occ-{}-{i:06}", round.id),
            round_id: round.id.clone(),
            source_key: o.source_key.clone(),
            content_digest: o.content_digest.clone(),
            severity: o.severity.clone(),
            position: o.position.clone(),
            thread_id: o.thread_id.clone(),
            summary: o.summary.clone(),
            disposition: o.disposition,
        })
        .collect();
    // The sealed round's verdict commits its publication obligation in
    // the same transaction (#312, docs/review-publication.md): `pass`
    // on an empty set, `findings` otherwise — an artifact the run can
    // never complete without at least recording, and whose delivery
    // retries survive this Execution.
    let round_id = round.id.clone();
    // Insert the round first, preserving the pre-#845 effect/sequence
    // order (round + occurrences allocate before the publication
    // obligation). The clone keeps the occurrence list available for
    // the artifact's bounded findings block.
    tx.apply(&Effect::InsertReviewRound {
        round,
        occurrences: occurrences.clone(),
    })?;
    if let Some(work) = tx.work(work_id)? {
        crate::publication::commit_publication(
            tx,
            &work,
            target,
            publication_verdict,
            finding_count,
            &occurrences,
            obs.subject_execution_id
                .as_ref()
                .map(|id| id.0.clone())
                .unwrap_or_default()
                .as_str(),
            Some(&round_id),
            None,
            now_unix_seconds,
        )?;
    }
    // Evidence for the CURRENT diff target changed: bump the Work
    // version so every precondition on the old evidence surface is
    // stale. A round sealed for a superseded or not-yet-current target
    // is recorded evidence, not a current-state change — it invalidates
    // nothing.
    if current_target(tx, work_id)?.as_ref() == Some(target)
        && let Some(work) = tx.work(work_id)?
    {
        let mut next_work = work.clone();
        next_work.version += 1;
        tx.apply(&Effect::UpdateWork {
            work: next_work,
            expected: work.version,
        })?;
    }
    Ok(())
}

/// Count distinct subsets of `candidates` whose `+`-joined spelling equals
/// `joined` (capped at 2). Used to refuse migrating an ambiguous legacy
/// required-checks key when multiple failing sets could serialize to it.
fn legacy_key_partition_count(candidates: &[String], joined: &str) -> usize {
    fn count(
        candidates: &[String],
        joined: &str,
        index: usize,
        pos: usize,
        memo: &mut std::collections::HashMap<(usize, usize), usize>,
    ) -> usize {
        if let Some(cached) = memo.get(&(index, pos)) {
            return *cached;
        }
        let total = if index == candidates.len() {
            usize::from(pos == joined.len())
        } else {
            let mut total = count(candidates, joined, index + 1, pos, memo);
            let id = &candidates[index];
            if joined[pos..].starts_with(id) {
                let next = pos + id.len();
                if next == joined.len() {
                    total = total.saturating_add(count(candidates, joined, index + 1, next, memo));
                } else if joined[next..].starts_with('+') {
                    total =
                        total.saturating_add(count(candidates, joined, index + 1, next + 1, memo));
                }
            }
            total.min(2)
        };
        memo.insert((index, pos), total);
        total
    }
    count(
        candidates,
        joined,
        0,
        0,
        &mut std::collections::HashMap::new(),
    )
}

const EQUIVALENT_FAILURE_COUNTED_MARKER: &str = "[equivalent-failure-observation-counted-v1]";
const EQUIVALENT_FAILURE_DEFERRED_MARKER: &str = "[equivalent-failure-observation-deferred-v1]";
const EQUIVALENT_FAILURE_UNKNOWN_MARKER: &str = "[equivalent-failure-observation-unknown-v1]";
const EQUIVALENT_FAILURE_UNKNOWN_DEFERRED_MARKER: &str =
    "[equivalent-failure-observation-unknown-deferred-v1]";

/// Persist a deferred invariant-violation decision when a current-head
/// required-check failure arrives while known repairable bound-verification
/// negative evidence already exists, even if the Execution is not in a state
/// that runs completion.
fn persist_bound_deferral_on_check_failure(
    tx: &mut dyn TxView,
    obs: &Observation,
    execution: &Execution,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    let ObservationFact::Check {
        change,
        head,
        check_id,
        conclusion: CheckConclusion::Failure,
        ..
    } = &obs.fact
    else {
        return Ok(());
    };
    let Some(work) = tx.work(&execution.work_id)? else {
        return Ok(());
    };
    let Some(target) = current_target(tx, &work.id)? else {
        return Ok(());
    };
    if change != &target.change || head != &target.head {
        return Ok(());
    }
    let Some(spec) = tx.spec(&work.id, Some(work.approved_spec))? else {
        return Ok(());
    };
    if !spec.payload.lanes.invariant_check
        || !spec
            .payload
            .required_checks
            .iter()
            .any(|required| required == check_id)
    {
        return Ok(());
    }
    let Some(usage) = tx.work_usage(&work.id)? else {
        return Ok(());
    };
    let standing_required = usage.equivalent_signature.as_deref().is_some_and(|key| {
        !is_bound_verification_signature_key(key)
            && (key.starts_with("checks:") || key.starts_with("checks-json:"))
    });
    if !standing_required {
        return Ok(());
    }
    let Some(resolution) = mechanical_lane_resolution(tx, &work, &spec)? else {
        return Ok(());
    };
    if !resolution.any_negative {
        return Ok(());
    }
    let Some(LaneArtifactReadiness::Ready(artifact)) = lane_assessed_artifact(tx, &work)? else {
        return Ok(());
    };
    if artifact.artifact_id.starts_with(ADOPTED_ARTIFACT_PREFIX) {
        return Ok(());
    }
    let mut negative_items: Vec<&str> = resolution
        .items
        .iter()
        .filter(|item| item.verdict == crate::observation::AssessmentVerdict::Negative)
        .map(|item| item.id.as_str())
        .collect();
    negative_items.sort_unstable();
    let negative_result_ids: BTreeSet<&str> = resolution
        .items
        .iter()
        .filter(|item| item.verdict == crate::observation::AssessmentVerdict::Negative)
        .flat_map(|item| {
            item.refs
                .iter()
                .filter_map(|r| r.id.strip_prefix("verification:"))
        })
        .collect();
    let results = tx.verification_results(&artifact.artifact_id)?;
    let identity_unknown =
        bound_verification_failure_signature(&negative_items, &negative_result_ids, &results)
            .is_none();
    if !identity_unknown {
        let failing: BTreeSet<String> = results
            .iter()
            .filter(|r| {
                negative_result_ids.contains(r.id.as_str())
                    && r.result == VerificationOutcome::Fail
                    && !is_bound_marker(&r.environment_digest)
            })
            .map(|r| r.requirement.clone())
            .collect();
        let failing: Vec<String> = failing.into_iter().collect();
        let command_set_digest =
            crate::executor::verify_command_set_digest(&spec.payload.verification_argv)
                .unwrap_or_default();
        let split = if artifact.remote_verify {
            None
        } else {
            let environment_keys: std::collections::HashMap<String, String> = tx
                .artifact_verify_envs(&artifact.artifact_id)?
                .into_iter()
                .map(|p| (p.requirement, p.environment_key))
                .collect();
            baseline_failure_split(
                tx,
                &work.binding.repository.to_string(),
                &artifact.base,
                &command_set_digest,
                &environment_keys,
                &failing,
            )?
        };
        if matches!(
            split,
            Some(split)
                if !split.pre_existing.is_empty()
                    && split.introduced.is_empty()
                    && split.unclassified.is_empty()
        ) {
            return Ok(());
        }
    }
    let mut verification_results: Vec<&str> = negative_result_ids.iter().copied().collect();
    verification_results.sort_unstable();
    let evidence_signature = serde_json::json!({
        "kind": "mechanical-invariant-violation",
        "artifact": artifact.artifact_id.as_str(),
        "verification_results": verification_results,
        "negative_items": negative_items,
    })
    .to_string();
    let decisions = tx.recovery_decisions(&work.id)?;
    if decisions.iter().any(|decision| {
        decision.signature.as_deref() == Some(evidence_signature.as_str())
            && matches!(
                decision.classification.as_str(),
                "invariant_violation" | "equivalent_failure"
            )
    }) {
        return Ok(());
    }
    let marker = if identity_unknown {
        EQUIVALENT_FAILURE_UNKNOWN_DEFERRED_MARKER
    } else {
        EQUIVALENT_FAILURE_DEFERRED_MARKER
    };
    let prerequisites = if identity_unknown {
        vec![RepairPrerequisite::OperatorDecision]
    } else {
        vec![RepairPrerequisite::AutomaticRequeue]
    };
    let seq = tx.alloc_seq()?;
    tx.apply(&Effect::InsertRecoveryDecision {
        decision: RecoveryDecision {
            id: new_id("rd"),
            work_id: work.id.clone(),
            execution_id: Some(execution.id.clone()),
            classification: "invariant_violation".into(),
            signature: Some(evidence_signature),
            prerequisites,
            detail: format!(
                "invariant item's bound verification recorded a failure — deferred pending newer required-check failure {marker}"
            ),
            usage_after: serde_json::to_value(&usage).unwrap_or_default(),
            seq,
        },
    })?;
    let _ = now_unix_seconds;
    Ok(())
}

/// A failed check on the current head counts toward the equivalent-
/// failure bound; reaching it pauses for human action.
fn assess_check_failure(
    tx: &mut dyn TxView,
    execution: &Execution,
    obs: &Observation,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    let ObservationFact::Check {
        change,
        head,
        check_id,
        producer,
        conclusion,
    } = &obs.fact
    else {
        return Ok(());
    };
    if !matches!(
        conclusion,
        CheckConclusion::Failure | CheckConclusion::Success
    ) {
        return Ok(());
    }
    let work = tx
        .work(&execution.work_id)?
        .ok_or_else(|| StoreError::Internal {
            detail: "execution without work".into(),
        })?;
    // A durably cancelled Work owes no automatic equivalent-failure
    // pause: an observation arriving while the cancel stop is in flight
    // must not override it or bump the failure streak.
    if work.terminal_intent.is_some() {
        return Ok(());
    }
    let Some(target) = current_target(tx, &work.id)? else {
        return Ok(());
    };
    if change != &target.change || head != &target.head {
        return Ok(());
    }
    let spec = tx.spec(&work.id, Some(work.approved_spec))?;
    let Some(spec) = spec else { return Ok(()) };
    if !spec.payload.required_checks.iter().any(|id| id == check_id) {
        return Ok(());
    }
    let observations = tx.observations_for_work(&work.id)?;
    let conclusion_obs = conclusion;
    let Some(current) = observations.iter().rposition(|o| {
        matches!(
            &o.fact,
            ObservationFact::Check {
                change: c,
                head: h,
                check_id: id,
                producer: p,
                conclusion,
            } if c == change
                && h == head
                && id == check_id
                && p == producer
                && conclusion == conclusion_obs
        ) && o.subject_work_id == obs.subject_work_id
            && o.subject_execution_id == obs.subject_execution_id
            && o.observed_unix_seconds == obs.observed_unix_seconds
    }) else {
        return Ok(());
    };
    let current_key = (obs.observed_unix_seconds, current);
    let mut prior_latest: Option<(i64, usize, &CheckConclusion, &HostActorRef)> = None;
    let mut prior_decisive_on_head = false;
    for (index, o) in observations[..current].iter().enumerate() {
        if let ObservationFact::Check {
            change: c,
            head: h,
            check_id: id,
            producer: p,
            conclusion,
            ..
        } = &o.fact
            && c == change
            && h == head
            && id == check_id
        {
            let key = (o.observed_unix_seconds, index);
            if key > current_key {
                return Ok(());
            }
            if matches!(
                conclusion,
                CheckConclusion::Failure | CheckConclusion::Success
            ) {
                prior_decisive_on_head = true;
            }
            if prior_latest.is_none_or(|(t, i, _, _)| (t, i) < key) {
                prior_latest = Some((key.0, key.1, conclusion, p));
            }
        }
    }
    let earlier_required_failure_on_head = observations[..current].iter().any(|o| {
        matches!(
            &o.fact,
            ObservationFact::Check {
                change: c,
                head: h,
                check_id: id,
                conclusion: CheckConclusion::Failure,
                ..
            } if c == &target.change
                && h == &target.head
                && spec.payload.required_checks.iter().any(|required| required == id)
        )
    });
    // The latest decisive conclusion per named check on the current
    // head, plus whether each check has reported at all (Pending
    // included) so a long-running sibling does not suppress a known
    // failing check indefinitely.
    let mut latest: BTreeMap<&str, (i64, usize, CheckConclusion)> = BTreeMap::new();
    let mut observed_checks: BTreeSet<&str> = BTreeSet::new();
    for (index, o) in observations.iter().enumerate() {
        if let ObservationFact::Check {
            change,
            head,
            check_id,
            conclusion,
            ..
        } = &o.fact
            && change == &target.change
            && head == &target.head
        {
            observed_checks.insert(check_id.as_str());
            if !matches!(
                conclusion,
                CheckConclusion::Failure | CheckConclusion::Success
            ) {
                continue;
            }
            let replace = latest
                .get(check_id.as_str())
                .is_none_or(|(t, i, _)| (*t, *i) < (o.observed_unix_seconds, index));
            if replace {
                latest.insert(
                    check_id.as_str(),
                    (o.observed_unix_seconds, index, conclusion.clone()),
                );
            }
        }
    }
    // Wait for a missing required check only when it has prior history
    // and has not reported on this head yet: a previously failing
    // sibling may still fail/pass on the new head, and a partial set
    // must not be equated with the previous full set. A check that has
    // never reported at all cannot block known failure accounting
    // indefinitely, and a Pending report counts as reported (not
    // failing) so a long-running sibling does not suppress a known
    // failing check.
    let missing_has_history = spec
        .payload
        .required_checks
        .iter()
        .filter(|required| !observed_checks.contains(required.as_str()))
        .any(|required| {
            observations.iter().any(|o| {
                matches!(
                    &o.fact,
                    ObservationFact::Check {
                        change: c,
                        check_id,
                        ..
                    } if c == &target.change && check_id == required
                )
            })
        });
    if missing_has_history {
        return Ok(());
    }
    let mut failing: Vec<String> = spec
        .payload
        .required_checks
        .iter()
        .filter(|required| {
            latest
                .get(required.as_str())
                .is_some_and(|(_, _, conclusion)| conclusion == &CheckConclusion::Failure)
        })
        .cloned()
        .collect();
    failing.sort_unstable();
    failing.dedup();
    if failing.is_empty() {
        return Ok(());
    }
    if conclusion_obs == &CheckConclusion::Success && prior_decisive_on_head {
        return Ok(());
    }
    let mut usage = tx
        .work_usage(&work.id)?
        .unwrap_or_else(|| WorkUsage::new(&work.id));
    let signature = FailureSignature::required_checks(failing.iter().cloned())
        .expect("a non-empty failing set is a valid signature");
    let signature_key = signature.canonical_key();
    // Pre-upgrade durable rows used `checks:<ids>:failure` for multi-check
    // sets and single ids containing '+'. Migrate it to the new canonical
    // key when it unambiguously names this same failing set.
    let legacy_key =
        (failing.len() <= crate::verification_output::MAX_FAILURE_IDENTITIES).then(|| {
            let mut bounded: Vec<String> = failing
                .iter()
                .map(|id| crate::verification_output::bound_normalized_identity(id))
                .collect();
            bounded.sort_unstable();
            bounded.dedup();
            format!("checks:{}:failure", bounded.join("+"))
        });
    let legacy_ambiguous = legacy_key.as_deref().is_some_and(|legacy| {
        let joined = legacy
            .strip_prefix("checks:")
            .and_then(|rest| rest.strip_suffix(":failure"))
            .unwrap_or("");
        let mut candidates: Vec<String> = spec
            .payload
            .required_checks
            .iter()
            .map(|id| crate::verification_output::bound_normalized_identity(id))
            .collect();
        candidates.sort_unstable();
        candidates.dedup();
        legacy_key_partition_count(&candidates, joined) > 1
    });
    let mut migrated_legacy_key = false;
    if usage.equivalent_signature.as_deref() != Some(signature_key.as_str())
        && !legacy_ambiguous
        && legacy_key.as_deref().is_some()
        && usage.equivalent_signature.as_deref() == legacy_key.as_deref()
    {
        usage.equivalent_signature = Some(signature_key.clone());
        migrated_legacy_key = true;
    }
    // Only a duplicate re-read of the same unchanged still-failing check
    // from the same producer is not a new failed validation. The first
    // failing check report on a new head counts, later reports of the
    // same unchanged set on that head are duplicates; a distinct
    // producer or a changed failing set still counts.
    let webhook_event = obs
        .delivery
        .as_ref()
        .is_some_and(|delivery| delivery.source == "github.webhook");
    let duplicate_reread = conclusion_obs == &CheckConclusion::Failure
        && !webhook_event
        && usage.equivalent_signature.as_deref() == Some(signature_key.as_str())
        && earlier_required_failure_on_head
        && prior_latest.is_some_and(|(_, _, conclusion, prior_producer)| {
            conclusion == &CheckConclusion::Failure && prior_producer == producer
        });
    if duplicate_reread {
        if migrated_legacy_key {
            tx.apply(&Effect::UpdateWorkUsage { usage })?;
        }
        return Ok(());
    }
    let over = record_failure_observation(
        &mut usage,
        FailureObservation::Known(signature),
        work.policy.equivalent_failure_limit,
    );
    tx.apply(&Effect::UpdateWorkUsage { usage })?;
    if over {
        let detail = format!(
            "equivalent failures for {} reached the policy limit",
            failing.join(", ")
        );
        pause_for_repair(
            tx,
            execution,
            "equivalent_failure",
            &detail,
            vec![RepairPrerequisite::OperatorDecision],
            now_unix_seconds,
        )?;
    }
    Ok(())
}

fn mark_invocation(
    tx: &mut dyn TxView,
    invocation_id: &InvocationId,
    state: impl Fn(&Invocation) -> InvocationState,
) -> Result<(), StoreError> {
    for exec in tx.nonterminal_executions()? {
        for inv in tx.invocations_for_execution(&exec.id)? {
            if inv.id == *invocation_id && inv.state.is_unresolved_writer() {
                let next_state = state(&inv);
                if inv.state != next_state {
                    let mut next = inv.clone();
                    next.state = next_state;
                    tx.apply(&Effect::UpdateInvocation {
                        invocation: next,
                        expected_state: inv.state.clone(),
                    })?;
                }
                return Ok(());
            }
        }
    }
    Ok(())
}

/// Roll back the accounting a refused pre-spawn attempt consumed at
/// admission. Admission cleared `next_role` into the minted request and
/// charged the role-scoped ledgers — the Work-wide fix account and the
/// Execution review-round ledger — so a launch proven never to have
/// spawned hands both back: `next_role` re-arms so a `resume` re-issues
/// the recorded role instead of degrading to `Coding`, and the bounded
/// ledgers refund so the re-issued dispatch is charged exactly once.
/// The writer mint also moved the one-shot `resume_note` onto the
/// request row and cleared the Execution in the same commit (#704):
/// `consumed_note` restores it, since an instruction that never reached
/// a worker stays pending — only a fresh note-less `resume` may clear
/// it. A refused read-only mint consumed nothing (`resume_note` is
/// `None` on its row), so the restore is a no-op there.
/// `invocations_used` deliberately stays charged: every request-creation
/// attempt counts against `max_invocations`, and the counter mints
/// request ids that must never repeat. A workspace-preparation refusal
/// is a pre-spawn `LaunchRefused` like any other: the role-scoped
/// accounts below refund exactly once, but `invocations_used` stays
/// charged so the resumed attempt mints a fresh request id (#867).
fn refund_refused_attempt(
    tx: &mut dyn TxView,
    next: &mut Execution,
    role: InvocationRole,
    consumed_note: Option<String>,
    request_id: &str,
) -> Result<(), StoreError> {
    next.next_role = Some(role.clone());
    if let Some(note) = consumed_note {
        next.resume_note = Some(note);
    }
    match role {
        InvocationRole::Fix => {
            let mut usage = tx
                .work_usage(&next.work_id)?
                .unwrap_or_else(|| WorkUsage::new(&next.work_id));
            usage.fix_invocations_used = usage.fix_invocations_used.saturating_sub(1);
            tx.apply(&Effect::UpdateWorkUsage { usage })?;
        }
        InvocationRole::Review => {
            // A credited target-move reassessment charged no additional
            // round (the stale round's charge stayed in the ledger), so
            // refunding it here would erase a charge that attempt never
            // made. The recorded reassessment decision carries the minted
            // request id and whether credit was applied; only an
            // uncredited Review attempt refunds.
            let credited = tx
                .recovery_decisions(&next.work_id)?
                .iter()
                .any(|decision| {
                    decision.execution_id.as_ref() == Some(&next.id)
                        && decision.classification == "review_target_moved_reassessment"
                        && decision
                            .signature
                            .as_deref()
                            .and_then(|signature| {
                                serde_json::from_str::<serde_json::Value>(signature).ok()
                            })
                            .is_some_and(|value| {
                                value.get("request_id").and_then(|id| id.as_str())
                                    == Some(request_id)
                                    && value.get("review_credit").and_then(|c| c.as_bool())
                                        == Some(true)
                            })
                });
            if !credited {
                next.review_rounds_used = next.review_rounds_used.saturating_sub(1);
            }
        }
        InvocationRole::Coding | InvocationRole::InvariantCheck => {}
    }
    Ok(())
}

fn assess_process(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    execution: &Execution,
    invocation_id: &InvocationId,
    reported_identity: &str,
    state: &ProcessStateFact,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    let work_cancelled = tx
        .work(&execution.work_id)?
        .is_some_and(|work| work.terminal_intent.is_some());
    match state {
        ProcessStateFact::Running if work_cancelled => Ok(()),
        ProcessStateFact::Running => match execution.state {
            ExecutionState::Ready => {
                let mut next = execution.clone();
                next.state = ExecutionState::Running;
                tx.apply(&Effect::UpdateExecution {
                    execution: next.clone(),
                    expected_state: execution.state.clone(),
                })?;
                // #334: the review Invocation's launch is a head-bound
                // signal — the obligation commits in the same
                // transaction as the transition. A re-reported
                // `Running` (uncertain recovery) finds the row
                // already committed and mints nothing.
                emit_launch_signal(tx, &next, invocation_id, now_unix_seconds)
            }
            // A writer re-confirmed alive resolves `uncertain(continue)`.
            ExecutionState::Uncertain
                if execution.desired_action == Some(DesiredAction::Continue) =>
            {
                let mut next = execution.clone();
                next.state = ExecutionState::Running;
                next.desired_action = None;
                next.stop_cause = None;
                next.uncertain_since_unix_seconds = None;
                tx.apply(&Effect::UpdateExecution {
                    execution: next.clone(),
                    expected_state: execution.state.clone(),
                })?;
                emit_launch_signal(tx, &next, invocation_id, now_unix_seconds)
            }
            _ => Ok(()),
        },
        ProcessStateFact::Exited => {
            // A proven exit resolves the writer. An Invocation that
            // never recorded a process identity — the launch outcome
            // was lost before the identity commit — is `abandoned`
            // (proven unable to write), not `done`: nothing ran to
            // finish. The fact must also carry no identity of its own:
            // an exit reported against a named process is evidence a
            // writer existed.
            mark_invocation(tx, invocation_id, |inv| {
                if inv.process_identity.is_none() && reported_identity.is_empty() {
                    InvocationState::Abandoned
                } else {
                    InvocationState::Done
                }
            })?;
            match execution.state {
                // A proven exit for a still-`ready` Execution is the
                // lost-Running-report case: the writer ran and is gone,
                // so it follows the same reconciliation path instead of
                // holding the slot until a sweep fails the completed work.
                ExecutionState::Ready | ExecutionState::Running if work_cancelled => Ok(()),
                ExecutionState::Ready | ExecutionState::Running => {
                    let mut next = execution.clone();
                    next.state = ExecutionState::Waiting;
                    next.waiting_reason = Some(WaitingReason::Reconciliation);
                    tx.apply(&Effect::UpdateExecution {
                        execution: next.clone(),
                        expected_state: execution.state.clone(),
                    })?;
                    maybe_publish(tx, config, &next, now_unix_seconds)
                }
                ExecutionState::Waiting => maybe_publish(tx, config, execution, now_unix_seconds),
                ExecutionState::Stopping | ExecutionState::Uncertain => {
                    settle_after_writer_gone(tx, config, execution, now_unix_seconds)
                }
                _ => Ok(()),
            }
        }
        ProcessStateFact::Unknown => match execution.state {
            ExecutionState::Ready | ExecutionState::Running | ExecutionState::Waiting
                if work_cancelled =>
            {
                Ok(())
            }
            ExecutionState::Ready | ExecutionState::Running | ExecutionState::Waiting => {
                let mut next = execution.clone();
                next.state = ExecutionState::Uncertain;
                next.desired_action = Some(DesiredAction::Continue);
                next.uncertain_since_unix_seconds = Some(now_unix_seconds);
                tx.apply(&Effect::UpdateExecution {
                    execution: next,
                    expected_state: execution.state.clone(),
                })
            }
            // An unverifiable writer during a stop: the requested outcome
            // cannot be proven, so the Execution is uncertain — keeping
            // the recorded desired action — until attention resolves it.
            ExecutionState::Stopping => {
                let mut next = execution.clone();
                next.state = ExecutionState::Uncertain;
                if next.uncertain_since_unix_seconds.is_none() {
                    next.uncertain_since_unix_seconds = Some(now_unix_seconds);
                }
                tx.apply(&Effect::UpdateExecution {
                    execution: next,
                    expected_state: execution.state.clone(),
                })
            }
            _ => Ok(()),
        },
    }
}

/// #334 (`docs/review-signals.md` §2): a `Running` report on the
/// review-role Invocation commits the `running` + `status:running`
/// obligations bound to the arm's resolved head — the same
/// transaction as the vehicle's `ready`→`running` transition. A
/// non-review Invocation, or one no armed arm names, mints nothing.
fn emit_launch_signal(
    tx: &mut dyn TxView,
    execution: &Execution,
    invocation_id: &InvocationId,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    let Some(invocation) = tx
        .invocations_for_execution(&execution.id)?
        .into_iter()
        .find(|i| i.id == *invocation_id)
    else {
        return Ok(());
    };
    if invocation.role != InvocationRole::Review {
        return Ok(());
    }
    // The arm that bound this review names the change and the resolved
    // head the signal publishes — the request id is the run identity
    // all three lifecycle signals carry. A paused dispatch records
    // `Eval::Armed` with `request_id: None` and the resume's
    // `next_role = Review` continuation mints the Invocation without
    // rewriting the arm — correlate that arm by its bound Execution,
    // but only while it is still armed: a deferred/dropped arm keeps
    // `armed_execution_id` set and must not adopt a later mint.
    let Some(arm) = tx.arms_for_work(&execution.work_id)?.into_iter().find(|a| {
        a.armed_request_id.as_deref() == Some(invocation.request_id.as_str())
            || (a.state == crate::arm::ArmState::Armed
                && a.armed_request_id.is_none()
                && a.armed_execution_id.as_ref() == Some(&execution.id))
    }) else {
        return Ok(());
    };
    let (Some(head), Some(work)) = (arm.resolved_head, tx.work(&execution.work_id)?) else {
        return Ok(());
    };
    crate::signal::commit_lifecycle(
        tx,
        &work,
        &arm.change,
        &head,
        crate::signal::SignalState::Running,
        &invocation.request_id,
        None,
        Some(execution),
        now_unix_seconds,
        Some(invocation.request_id.as_str()),
    )
}

/// The writer is gone: resolve `stopping`/`uncertain` to the recorded
/// desired action — terminal states release slot and reservation, a
/// recoverable pause releases only the slot.
fn settle_after_writer_gone(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    execution: &Execution,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    let desired = execution
        .desired_action
        .clone()
        .unwrap_or(DesiredAction::Fail);
    // Terminal settlement waits for outstanding outbox effects to
    // reconcile (lifecycle.md): a pending or unknown host write must
    // not be drained after a recorded cancellation/failure. A pending
    // intent counts only while the Work's latest Execution could still
    // attempt it — under a denied `host_write` grant or a non-live
    // (`stopping`/`uncertain`) parent it can never deliver an effect,
    // so deferring on it stalls the outcome forever. The
    // `host_action_result` observation re-drives this settle once the
    // intent is resolved.
    let obligations_blocking = match tx.work(&execution.work_id)? {
        Some(work) => {
            !crate::publication::settle_blocking_publications(tx, &work)?.is_empty()
                || !crate::signal::settle_blocking_signals(tx, &work)?.is_empty()
        }
        None => false,
    };
    if matches!(desired, DesiredAction::Cancel | DesiredAction::Fail)
        && (!crate::projection::settlement_blocking_actions(tx, &execution.work_id)?.is_empty()
            || obligations_blocking)
    {
        return Ok(());
    }
    let mut next = execution.clone();
    let seq = tx.alloc_seq()?;
    let cancel_settled = matches!(desired, DesiredAction::Cancel);
    let release_reservations = match desired {
        DesiredAction::Cancel => {
            next.state = ExecutionState::Cancelled;
            next.terminal_code = Some("cancelled".into());
            next.outcome = Some(Outcome {
                state: ExecutionState::Cancelled,
                code: Some("cancelled".into()),
                detail: Some("writer stop proven".into()),
                evidence_refs: vec![],
                recorded_seq: seq,
            });
            true
        }
        DesiredAction::Fail => {
            next.state = ExecutionState::Failed;
            // The cause recorded with the stop intent is the terminal
            // code; the writer-stop proof the detail names stays the
            // mechanism, not the reason (#816). An intent recorded
            // without a cause — a row predating the field, or a settle
            // of a `stopping` record that never named one — keeps
            // `stopped` rather than inventing a provenance.
            let code = next.stop_cause.clone().unwrap_or_else(|| "stopped".into());
            next.terminal_code = Some(code.clone());
            next.outcome = Some(Outcome {
                state: ExecutionState::Failed,
                code: Some(code),
                detail: Some("writer stop proven; recorded failure".into()),
                evidence_refs: vec![],
                recorded_seq: seq,
            });
            true
        }
        DesiredAction::Continue => {
            // The finish reports artifact facts before the terminal
            // process fact, so a writer proven gone in this settle
            // already carries its artifact verdicts — recorded while
            // the lane was `uncertain`, where `assess_artifact` cannot
            // transition on them. `continue` resolves to what the
            // durable record owes: a structurally refused slot settles
            // `failed` exactly like the waiting-completion path, and
            // `missing`/`corrupt` evidence owes bounded artifact
            // recovery — the same landing `assess_artifact` commits
            // when the fact arrives outside the uncertainty — never
            // the `recoverable_stop` pause. Only a lane whose record
            // names nothing mechanical keeps the operator pause.
            match settle_artifact_verdict(tx, execution)? {
                Some(SettleArtifactVerdict::Unfulfillable { reason }) => {
                    // The producing writer's accepted terminal report is
                    // the request-level outcome and outranks the secondary
                    // artifact collision, exactly like `assess_completion`:
                    // a v2 report still pending is waited for (never
                    // wedged, the deferred-report sweep records it), and a
                    // recorded failure/unavailable settles under its own
                    // class instead of masking it with
                    // `artifact_unfulfillable` (#826).
                    let writer = tx
                        .invocations_for_execution(&execution.id)?
                        .into_iter()
                        .rev()
                        .find(|i| {
                            matches!(i.role, InvocationRole::Coding | InvocationRole::Fix)
                                && i.state == InvocationState::Done
                        });
                    if let Some(writer) = writer {
                        match terminal_report_outcome(tx, &execution.id, &writer)? {
                            Some(TerminalReport::Failure { code, detail }) => {
                                if defer_terminal_while_outstanding(
                                    tx,
                                    &execution.work_id,
                                    &execution.id,
                                    code,
                                )? {
                                    return Ok(());
                                }
                                return fail_terminal(
                                    tx,
                                    execution,
                                    code,
                                    &detail,
                                    now_unix_seconds,
                                );
                            }
                            Some(TerminalReport::RepairPause {
                                classification,
                                detail,
                            }) => {
                                pause_for_repair(
                                    tx,
                                    execution,
                                    classification,
                                    &detail,
                                    vec![RepairPrerequisite::OperatorDecision],
                                    now_unix_seconds,
                                )?;
                                return Ok(());
                            }
                            None => {}
                        }
                        if producer_report_pending(tx, &execution.id, &writer)? {
                            return Ok(());
                        }
                    }
                    if defer_terminal_while_outstanding(
                        tx,
                        &execution.work_id,
                        &execution.id,
                        "artifact_unfulfillable",
                    )? {
                        return Ok(());
                    }
                    return fail_terminal(
                        tx,
                        execution,
                        "artifact_unfulfillable",
                        &reason,
                        now_unix_seconds,
                    );
                }
                Some(SettleArtifactVerdict::Recoverable) => {
                    // `waiting` keeps the slot and the reservation, so
                    // this settle returns before either release below.
                    let mut next = execution.clone();
                    next.state = ExecutionState::Waiting;
                    next.waiting_reason = Some(WaitingReason::ArtifactRecovery);
                    if next.recovery_deadline_unix_seconds.is_none() {
                        next.recovery_deadline_unix_seconds = Some(
                            now_unix_seconds + execution.budget.artifact_recovery_seconds as i64,
                        );
                    }
                    next.desired_action = None;
                    next.stop_cause = None;
                    next.uncertain_since_unix_seconds = None;
                    return tx.apply(&Effect::UpdateExecution {
                        execution: next,
                        expected_state: execution.state.clone(),
                    });
                }
                None => {}
            }
            next.state = ExecutionState::Paused;
            next.pause_reason = Some("recoverable_stop".into());
            next.repair_prerequisites = vec![RepairPrerequisite::OperatorDecision];
            next.paused_since_unix_seconds =
                pause_anchor(next.paused_since_unix_seconds, now_unix_seconds);
            false
        }
        DesiredAction::Pause => {
            // A repair pause recorded its reason and prerequisites when
            // the Execution entered `stopping`; settle to `paused` now
            // that writer safety is proven.
            next.state = ExecutionState::Paused;
            if next.pause_reason.is_none() {
                next.pause_reason = Some("recoverable_stop".into());
            }
            if next.repair_prerequisites.is_empty() {
                next.repair_prerequisites = vec![RepairPrerequisite::OperatorDecision];
            }
            next.paused_since_unix_seconds =
                pause_anchor(next.paused_since_unix_seconds, now_unix_seconds);
            false
        }
    };
    next.desired_action = None;
    next.stop_cause = None;
    next.uncertain_since_unix_seconds = None;
    if release_reservations {
        next.paused_waiting_reason = None;
        // A terminal commit retires the Work's unattempted intents in
        // the same transaction — a dead Execution owns no live write
        // (#576). The deferral above already kept `unknown` intents
        // reconcilable; a `pending` row here is either unattemptable
        // (denied grant) or a stranded durable row, and either way it
        // must not fire under a later Execution's identity.
        retire_pending_intents(tx, &execution.work_id)?;
    }
    tx.apply(&Effect::UpdateExecution {
        execution: next,
        expected_state: execution.state.clone(),
    })?;
    // A settled `paused` or terminal Execution owns no waiting-lane
    // deferral: a stale resource-conflict explanation must not outlive
    // the stop that superseded it (#470 review).
    tx.apply(&Effect::ClearDeferral {
        execution_id: execution.id.clone(),
    })?;
    if cancel_settled && let Some(mut work) = tx.work(&execution.work_id)? {
        if work.terminal_intent.is_none() {
            let expected = work.version;
            work.terminal_intent = Some(WorkTerminalIntent::Cancelled);
            work.terminal_intent_seq = Some(seq);
            work.version += 1;
            tx.apply(&Effect::UpdateWork {
                work: work.clone(),
                expected,
            })?;
        }
        crate::arm::close_arms_for_cancelled_work(tx, &work, now_unix_seconds)?;
    }
    tx.apply(&Effect::ReleaseSlot {
        execution_id: execution.id.clone(),
    })?;
    if release_reservations {
        // A terminal Execution is never a deferred one: any stale stall
        // explanation recorded against it would otherwise keep
        // surfacing on the `capacity` Query after settlement.
        tx.apply(&Effect::ClearDeferral {
            execution_id: execution.id.clone(),
        })?;
        tx.apply(&Effect::DeleteReservations {
            resource_keys: resources_keys_of(tx, execution)?,
            holder: ReservationHolder::Execution {
                execution_id: execution.id.clone(),
            },
        })?;
        tx.apply(&Effect::ReleaseIssueClaims {
            work_id: execution.work_id.clone(),
        })?;
        // A terminal settle here may leave the Work with nothing able
        // to act — the execution-less wait opens (#831).
        settle_wait(
            tx,
            &execution.work_id,
            Some(&execution.id),
            execution.paused_since_unix_seconds,
            now_unix_seconds,
        )?;
    }
    let _ = config;
    Ok(())
}

/// Level-triggered settle for a `stopping` Execution whose stop proof is
/// the empty writer set (#864): no request row and no Invocation row was
/// ever recorded, so there is no writer to signal or inspect. Both the
/// supervisor stop drive and the sweep reach this path; the guards are
/// re-read inside the transaction, and `settle_after_writer_gone` still
/// owns the desired-action outcome and the outbox/signal deferral.
///
/// Returns `true` when the Execution carried the writerless stopping
/// shape and the settle was attempted (it may still be deferred).
pub fn settle_writerless_stop(
    store: &impl Store,
    config: &WorkloopConfig,
    execution_id: &ExecutionId,
    now_unix_seconds: i64,
) -> Result<bool, StoreError> {
    store.transact(|tx| {
        let Some(execution) = tx.execution(execution_id)? else {
            return Ok(false);
        };
        settle_writerless_stop_in_tx(tx, config, &execution, now_unix_seconds)
    })
}

/// The in-transaction half of `settle_writerless_stop`: the state check
/// and both empty-row guards read the same snapshot as the settle, so a
/// request or Invocation committed concurrently can never be settled
/// over by a stale read.
fn settle_writerless_stop_in_tx(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    execution: &Execution,
    now_unix_seconds: i64,
) -> Result<bool, StoreError> {
    if execution.state != ExecutionState::Stopping {
        return Ok(false);
    }
    if !tx.invocations_for_execution(&execution.id)?.is_empty()
        || !tx.requests_for_execution(&execution.id)?.is_empty()
    {
        return Ok(false);
    }
    settle_after_writer_gone(tx, config, execution, now_unix_seconds)?;
    Ok(true)
}

fn assess_artifact(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    execution: &Execution,
    state: &ArtifactFact,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    if tx
        .work(&execution.work_id)?
        .is_some_and(|work| work.terminal_intent.is_some())
    {
        return Ok(());
    }
    match state {
        // Required evidence missing after a confirmed exit → bounded
        // recovery. The deadline is durable from the first transition in.
        // `ManifestDebris` shares the recoverable verdict (#826): a
        // tracked manifest bound to another producer is supersede-able
        // shim debris, so recovery may still promote the bound copy.
        ArtifactFact::Missing
        | ArtifactFact::Corrupt { .. }
        | ArtifactFact::ManifestDebris { .. }
            if execution.state == ExecutionState::Waiting
                || execution.state == ExecutionState::Running =>
        {
            // A settle already deferred on the outbox is decided,
            // not recovering: re-parking it on `artifact_recovery`
            // would hand the sweep's exhaustion bound a settle that
            // must wait on the deferred terminal outcome to drain
            // (#826).
            if tx
                .deferrals()?
                .iter()
                .any(|d| d.execution_id == execution.id && d.reason == "outbox_reconciliation")
            {
                return Ok(());
            }
            let mut next = execution.clone();
            next.state = ExecutionState::Waiting;
            if execution.waiting_reason != Some(WaitingReason::TargetObservation) {
                next.waiting_reason = Some(WaitingReason::ArtifactRecovery);
                if next.recovery_deadline_unix_seconds.is_none() {
                    next.recovery_deadline_unix_seconds =
                        Some(now_unix_seconds + execution.budget.artifact_recovery_seconds as i64);
                }
            }
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: execution.state.clone(),
            })
        }
        // A structurally impossible artifact never improves on retry:
        // a tracked workspace-root `artifact.json` holding non-manifest
        // bytes is repository content the worker shim never rewrites,
        // so it can never become this Invocation's bound manifest. The
        // finish path reports artifact facts before the terminal
        // process fact, so the failure is settled by `assess_completion`
        // once the writer is proven done — never by charging the
        // bounded recovery budget for the collision.
        ArtifactFact::Unfulfillable { .. } => Ok(()),
        ArtifactFact::Present { .. }
            if execution.state == ExecutionState::Waiting
                || execution.state == ExecutionState::Running =>
        {
            maybe_publish(tx, config, execution, now_unix_seconds)
        }
        _ => Ok(()),
    }
}

/// Re-drive `maybe_publish` for every Waiting execution whose Work
/// binds the reported host. A capability report carries no work or
/// execution subject of its own, so without this sweep a publish chain
/// blocked on `capability_held` would wait for an unrelated observation
/// to re-fire — the level-triggered gap that left authorized work
/// parked at `waiting` with zero intents. `bound` — the subject Work a
/// scoped `run --work` report was issued under — narrows the sweep to
/// that Work, so the scoped pass never records intents for
/// out-of-scope Works.
fn redrive_capability_waiters(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    host: &HostInstanceId,
    bound: Option<&WorkId>,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    for work in tx.works()? {
        if bound.is_some_and(|w| work.id != *w)
            || canonical_host_instance(work.binding.repository.host.as_str())
                != canonical_host_instance(host.as_str())
        {
            continue;
        }
        let Some(execution) = crate::projection::current_execution(tx, &work.id)? else {
            continue;
        };
        if execution.state == ExecutionState::Waiting {
            maybe_publish(tx, config, &execution, now_unix_seconds)?;
        }
    }
    Ok(())
}

/// Per-produced-revision bound on invariant-check re-mints: the check
/// minted after a producing Invocation may be re-minted at most this
/// many times. Every re-mint rides the same `waiting → ready` request
/// path and is also charged to the Invocation budget, but the lane
/// bound stops a wedge — evidence that stays unsatisfied or never
/// evaluates complete after the freshest pass — long before the
/// whole-Execution budget runs out. Exhaustion pauses the lane for an
/// operator decision rather than minting checks forever (#515).
const INVARIANT_RECHECK_LIMIT: usize = 2;

/// The accepted `WorkerReport` classification the lane's latest check
/// Invocation carries — execution-scoped, first-write-wins, exactly
/// like the producing writer's `terminal_report_outcome` read. `None`
/// while the collection still owes its fact: the supervisor's
/// deferred-report sweep bounds that window and eventually records
/// `absent`, so a missing fact is a wait, never a wedge (#653).
fn check_report_classification(
    tx: &dyn ReadView,
    execution_id: &ExecutionId,
    check: &Invocation,
) -> Result<Option<ReportClassification>, StoreError> {
    for observation in tx.observations_for_execution(execution_id)? {
        if let ObservationFact::WorkerReport {
            invocation_id,
            classification,
            ..
        } = &observation.fact
            && invocation_id == &check.id
        {
            return Ok(Some(classification.clone()));
        }
    }
    Ok(None)
}

/// Whether the producing writer is a v2 dispatch whose collected
/// `WorkerReport` fact has not yet landed — the only window in which
/// secondary artifact evidence must not settle the request, because
/// only the report proves whether the run refused the request or
/// never reached custody finalize (#826 class A). A v2 dispatch
/// always owes the fact — a stranded collection is retried by the
/// deferred-report sweep and eventually records `absent` — so a
/// pending report is a wait, never a wedge. A legacy v1 dispatch owes
/// no report and answers `false` immediately.
fn producer_report_pending(
    tx: &dyn ReadView,
    execution_id: &ExecutionId,
    writer: &Invocation,
) -> Result<bool, StoreError> {
    Ok(tx.worker_request_body(&writer.request_id)?.is_some()
        && check_report_classification(tx, execution_id, writer)?.is_none())
}

/// The subject the check's bound request judged, classified against
/// the lane's live revisions: `CurrentHead` — the checked artifact is
/// the current accepted target head and nothing newer supersedes it
/// (the deferred bind can land); `PendingProduced` — the pending
/// produced revision not yet accepted (pre-publication);
/// `SupersededHead` — the checked artifact is still the accepted head
/// but a newer pending produced revision has already superseded it,
/// so the check's evidence can never authorize publishing the
/// unjudged pending (#660); `Stale` — a revision the lane no longer
/// judges. An unparseable bound body can never prove its subject:
/// `Stale`, and the bounded recheck owns the wedge.
enum CheckSubject {
    CurrentHead,
    PendingProduced,
    SupersededHead,
    Stale,
}

/// The produced revision a check Invocation's durable request body
/// bound at dispatch. `None` when the body never recorded (a v1
/// dispatch or an undispatched request) or cannot parse — the subject
/// is then unverifiable, never assumed.
fn check_bound_produced(
    tx: &dyn ReadView,
    check: &Invocation,
) -> Result<Option<String>, StoreError> {
    let Some(body) = tx.worker_request_body(&check.request_id)? else {
        return Ok(None);
    };
    Ok(match WorkerRequestV2::parse(&body.canonical_body) {
        Ok(wire) => match wire.task {
            TaskBody::InvariantCheck { artifact, .. } => Some(artifact.produced),
            _ => None,
        },
        Err(_) => None,
    })
}

/// The produced revision the lane is currently settling — the pending
/// produced revision the publish would land (`None` when no producing
/// writer or adopted head names one).
fn lane_pending_produced(
    tx: &dyn ReadView,
    work: &Work,
    execution_id: &ExecutionId,
    producing: Option<&Invocation>,
) -> Result<Option<String>, StoreError> {
    match producing {
        Some(writer) => produced_revision(tx, writer, &artifact_digests(tx, execution_id, writer)?),
        // An adopted Work's pending produced revision is the bound
        // head the `adopt` recorded (#382).
        None => Ok(work.change_binding.as_ref().map(|b| b.head.object.clone())),
    }
}

/// Whether the current Execution's producing writer is still the
/// Work-wide newest producing writer whose artifact owns the publish
/// subject. A newer produced revision recorded in another Execution
/// supersedes an older Execution's pending subject; Work-wide results
/// (mechanical proof, `PendingProduced` report classes) must not
/// authorize the older Execution to publish its stale revision (#915
/// shadow review).
fn publish_subject_is_newest_producer(
    tx: &dyn ReadView,
    work: &Work,
    producing: Option<&Invocation>,
) -> Result<bool, StoreError> {
    let (_, newest) = newest_producing_artifact_with_writer(tx, &work.id)?;
    Ok(newest.as_ref() == producing.map(|writer| &writer.id))
}

fn check_subject(
    tx: &dyn ReadView,
    work: &Work,
    execution_id: &ExecutionId,
    producing: Option<&Invocation>,
    check: &Invocation,
) -> Result<CheckSubject, StoreError> {
    let Some(produced) = check_bound_produced(tx, check)? else {
        return Ok(CheckSubject::Stale);
    };
    let head = current_target(tx, &work.id)?.map(|t| t.head.object);
    let pending = lane_pending_produced(tx, work, execution_id, producing)?;
    // The pending produced revision is the live pre-publication
    // subject only while it is not already the accepted head.
    if pending.as_deref() == Some(produced.as_str()) && head.as_deref() != Some(produced.as_str()) {
        return Ok(CheckSubject::PendingProduced);
    }
    if head.as_deref() == Some(produced.as_str()) {
        // A newer pending produced revision supersedes the judged
        // head: the publish would land a revision this check never
        // judged — its evidence is superseded-for-publication.
        if pending.is_some() && pending.as_deref() != head.as_deref() {
            return Ok(CheckSubject::SupersededHead);
        }
        return Ok(CheckSubject::CurrentHead);
    }
    Ok(CheckSubject::Stale)
}

/// The lane's bounded re-drive: mint a fresh check through the same
/// `waiting → ready` admission the missing-check path uses, or — the
/// per-produced-revision bound spent — pause for an operator decision
/// under `classification`/`detail` (#515's exhaustion rule, shared by
/// every report class that resolves non-positively, #653).
///
/// The bound is per judged subject (#660): only trailing checks whose
/// dispatch bound the produced revision the lane is still settling
/// count — rechecks a superseded pending spent stay with it, and a
/// fresh subject earns its own full bound. A check whose bound
/// subject is unverifiable — a v1 dispatch or an unparseable body —
/// counts toward the current subject conservatively.
#[allow(clippy::too_many_arguments)]
fn recheck_invariant_lane(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    work: &Work,
    execution: &Execution,
    producing: Option<&Invocation>,
    trailing: &[Invocation],
    classification: &str,
    detail: &str,
    now_unix_seconds: i64,
) -> Result<bool, StoreError> {
    let subject = lane_pending_produced(tx, work, &execution.id, producing)?;
    let mut subject_checks = 0usize;
    for check in trailing
        .iter()
        .filter(|i| i.role == InvocationRole::InvariantCheck)
    {
        let bound = check_bound_produced(tx, check)?;
        match (&subject, &bound) {
            (Some(s), Some(b)) => subject_checks += usize::from(b == s),
            // The subject is unverifiable — count every attempt
            // conservatively rather than extending the bound.
            (None, _) | (_, None) => subject_checks += 1,
        }
    }
    let rechecks_used = subject_checks.saturating_sub(1);
    if rechecks_used >= INVARIANT_RECHECK_LIMIT {
        pause_for_repair(
            tx,
            execution,
            classification,
            &format!("{detail} after {rechecks_used} rechecks"),
            vec![RepairPrerequisite::OperatorDecision],
            now_unix_seconds,
        )?;
        // Every writer is already resolved (the gate at the top of
        // maybe_publish), so the recorded pause settles immediately —
        // the same writer-stop proof the receipt path applies before
        // it leaves `stopping`.
        if let Some(current) = tx.execution(&execution.id)?
            && current.state == ExecutionState::Stopping
        {
            settle_after_writer_gone(tx, config, &current, now_unix_seconds)?;
        }
        return Ok(false);
    }
    admit_queued_role(
        tx,
        config,
        &execution.id,
        InvocationRole::InvariantCheck,
        now_unix_seconds,
    )?;
    Ok(false)
}

/// The `unavailable` report class's own bounded re-drive (#456): an
/// honest transient-failure report is never `checked` — the
/// `waiting → ready` re-request mints through the same admission —
/// but every `unavailable` check result consumes one unit of the
/// Work-wide `recovery.unavailable_retries` account, counted over the
/// durable `WorkerReport{Unavailable}` facts recorded for the Work's
/// InvariantCheck Invocations across its whole Execution chain — a
/// restart or a successor Execution can never reset it. Exhaustion
/// pauses for an operator decision naming `invariant_check_unavailable`
/// — the same attention the shared bound records — never an indefinite
/// `waiting` park.
fn recheck_unavailable_lane(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    work: &Work,
    execution: &Execution,
    now_unix_seconds: i64,
) -> Result<bool, StoreError> {
    let used = unavailable_check_results(tx, &work.id)?;
    if used > work.policy.unavailable_retries {
        pause_for_repair(
            tx,
            execution,
            "invariant_check_unavailable",
            &format!(
                "invariant check report unavailable after {used} unavailable results; \
                 bound recovery.unavailable_retries reached"
            ),
            vec![RepairPrerequisite::OperatorDecision],
            now_unix_seconds,
        )?;
        // Every writer is already resolved (the gate at the top of
        // maybe_publish), so the recorded pause settles immediately —
        // the same writer-stop proof the shared bound applies.
        if let Some(current) = tx.execution(&execution.id)?
            && current.state == ExecutionState::Stopping
        {
            settle_after_writer_gone(tx, config, &current, now_unix_seconds)?;
        }
        return Ok(false);
    }
    admit_queued_role(
        tx,
        config,
        &execution.id,
        InvocationRole::InvariantCheck,
        now_unix_seconds,
    )?;
    Ok(false)
}

/// The durable, Work-wide count of `unavailable`-classified
/// invariant-check results — the accepted `WorkerReport` facts for the
/// Work's InvariantCheck Invocations across every Execution (#456).
/// First-write-wins: the accepted fact decides the Invocation's class;
/// a later differing emit records a `WorkerReportConflict`, never a
/// second consumption.
fn unavailable_check_results(tx: &dyn TxView, work_id: &WorkId) -> Result<u32, StoreError> {
    let mut used = 0u32;
    for execution in tx.executions_for_work(work_id)? {
        let observations = tx.observations_for_execution(&execution.id)?;
        let mut reported = std::collections::HashMap::new();
        for observation in &observations {
            if let ObservationFact::WorkerReport {
                invocation_id,
                classification,
                ..
            } = &observation.fact
            {
                reported
                    .entry(invocation_id)
                    .or_insert(matches!(classification, ReportClassification::Unavailable));
            }
        }
        for invocation in tx.invocations_for_execution(&execution.id)? {
            if invocation.role == InvocationRole::InvariantCheck
                && reported.get(&invocation.id).copied().unwrap_or(false)
            {
                used += 1;
            }
        }
    }
    Ok(used)
}

/// The newest `Assessment` fact on `target` the lane may count for its
/// latest check: under a v2 dispatch only the fact bound to that
/// check's own Invocation decides — the binder stamps `invocation_id`
/// (#653), so a stale or externally emitted fact can never satisfy a
/// gate the current check did not earn. Under a v1 dispatch — no
/// report surface — the newest fact on the target keeps its legacy
/// unbound authority. `bound_to` is `Some(check.id)` exactly when the
/// latest check carries a durable v2 request body.
fn lane_assessment_observation<'o>(
    observations: &'o [Observation],
    target: &DiffTarget,
    bound_to: Option<&InvocationId>,
) -> Option<&'o Observation> {
    observations.iter().rev().find(|o| {
        matches!(
            &o.fact,
            ObservationFact::Assessment {
                target: t,
                invocation_id,
                ..
            } if t == target && bound_to.is_none_or(|id| invocation_id.as_ref() == Some(id))
        )
    })
}

fn lane_assessment<'o>(
    observations: &'o [Observation],
    target: &DiffTarget,
    bound_to: Option<&InvocationId>,
) -> Option<&'o ObservationFact> {
    lane_assessment_observation(observations, target, bound_to).map(|o| &o.fact)
}

/// One declared invariant item's machine verdict (#602): resolved by
/// durable `VerificationResult` rows on the assessed artifact, never
/// by a model claim or a worker self-report.
enum MechanicalVerdict {
    /// Every named requirement's newest bound row is `Pass`; the
    /// proving evidence records.
    Positive(Vec<EvidenceRef>),
    /// A named requirement's newest bound row is `Fail` — conclusive
    /// negative machine evidence; the refs name the failing rows.
    Negative(Vec<EvidenceRef>),
    /// The item carries no binding (the model path owes its verdict),
    /// or its binding is unsatisfied (pending, inconclusive,
    /// bound-marker, absent, or produced-moved evidence — it waits on
    /// machine evidence alone).
    Unresolved,
}

/// The newest recorded result for one requirement on one produced
/// commit — the store keeps one row per `(artifact_id, requirement)`
/// and a retry upserts over the previous record, so `recorded_seq`
/// ordering is the whole supersession rule: a bound-marker
/// `Inconclusive` always yields to the real row that lands after it,
/// and the producers never write past a terminal `Pass`/`Fail` for
/// the same argv and produced commit. `argv` is a binding dimension
/// (#602): a row recorded under a different argv — a spec revision
/// that changed the slot's command — is foreign evidence, ignored.
fn newest_result_for<'r>(
    results: &'r [crate::domain::VerificationResult],
    requirement: &str,
    argv: &[String],
    produced: &str,
) -> Option<&'r crate::domain::VerificationResult> {
    results
        .iter()
        .filter(|r| r.requirement == requirement && r.argv == argv && r.produced == produced)
        .max_by_key(|r| r.recorded_seq)
}

/// A base revision as the pause reason shows it — the conventional
/// short prefix.
fn short_revision(revision: &str) -> String {
    revision.chars().take(12).collect()
}

/// How a work's conclusive verification failures split against the
/// recorded base-revision baseline (#693) — the pause-reason
/// vocabulary the issue names: `introduced_by_change` vs
/// `pre_existing` on the unmodified base.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BaselineFailureSplit {
    /// Failing requirements the base never exhibited — attributable
    /// to the produced change: the requirement's own environment
    /// carries a `Recorded` baseline and the base passed the slot.
    pub introduced: Vec<String>,
    /// Failing requirements the unmodified base already exhibited —
    /// recorded in the baseline's `known_base_failures`.
    pub pre_existing: Vec<String>,
    /// Failing requirements no baseline could attribute — the
    /// requirement's environment carried no row, or its row was
    /// `Degraded`. They are never lumped into `introduced`: an
    /// unmeasured base says nothing about what the change did.
    pub unclassified: Vec<String>,
    /// Degradation details of every `Degraded` row a requirement
    /// consulted — the pause reason surfaces them rather than
    /// silently dropping the measurement gap.
    pub degraded: Option<String>,
}

/// Split a work's failing requirements against the recorded
/// base-revision baseline (#693). `failing` names requirement slots
/// (`verification_argv[i]`) whose newest bound row is `Fail`;
/// `environment_keys` maps each requirement to the environment its
/// newest result ran under — the pin is per slot because a partial
/// re-drive can leave an artifact's results split across
/// environments. Each requirement is classified against the baseline
/// row recorded under *its own* key, so a baseline measured under a
/// drifted or foreign environment can never stand in. The join is
/// environment equality, not mint order: a retroactively minted row
/// under the same key describes the same environment on the same
/// immutable base and classifies exactly as a row minted before the
/// artifact's results would have. Returns `None` — everything stays
/// `introduced_by_change`, the status-quo behavior — when the
/// artifact has no base to key on or no requirement resolves a
/// baseline row under its environment. A `degraded` baseline
/// attributes nothing to the base but reports its detail; distinct
/// details across consulted rows join with `; `.
pub fn baseline_failure_split(
    tx: &dyn ReadView,
    repository: &str,
    base: &str,
    command_set_digest: &str,
    environment_keys: &std::collections::HashMap<String, String>,
    failing: &[String],
) -> Result<Option<BaselineFailureSplit>, StoreError> {
    if base.is_empty() || command_set_digest.is_empty() {
        return Ok(None);
    }
    let baselines: Vec<crate::domain::VerificationBaseline> = tx
        .verification_baselines(repository, base)?
        .into_iter()
        .filter(|b| b.command_set_digest == command_set_digest)
        .collect();
    let mut introduced = Vec::new();
    let mut pre_existing = Vec::new();
    let mut unclassified = Vec::new();
    let mut degraded = BTreeSet::new();
    let mut consulted = false;
    for requirement in failing {
        let baseline = environment_keys
            .get(requirement)
            .filter(|key| !key.is_empty())
            .and_then(|key| {
                baselines
                    .iter()
                    .filter(|b| &b.environment_key == key)
                    .max_by_key(|b| b.recorded_seq)
            });
        match baseline {
            None => unclassified.push(requirement.clone()),
            Some(b) if b.state == crate::domain::VerificationBaselineState::Degraded => {
                consulted = true;
                unclassified.push(requirement.clone());
                if let Some(detail) = &b.detail {
                    degraded.insert(detail.clone());
                }
            }
            Some(b) => {
                consulted = true;
                if b.known_base_failures.iter().any(|r| r == requirement) {
                    pre_existing.push(requirement.clone());
                } else {
                    introduced.push(requirement.clone());
                }
            }
        }
    }
    if !consulted {
        return Ok(None);
    }
    let degraded =
        (!degraded.is_empty()).then(|| degraded.into_iter().collect::<Vec<_>>().join("; "));
    Ok(Some(BaselineFailureSplit {
        introduced,
        pre_existing,
        unclassified,
        degraded,
    }))
}

/// What one guarded `InsertVerificationResult` write settled to
/// (#602 Stage B, D-5).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VerificationRecordOutcome {
    /// The row was inserted.
    Recorded,
    /// The slot already held fully-identical content — a re-delivery
    /// changed nothing.
    Idempotent,
    /// A recorded terminal `Pass`/`Fail` for the same argv and
    /// produced commit stands over the incoming evidence — the
    /// terminal row was preserved and nothing was written.
    Preserved,
    /// The incoming terminal contradicts the recorded terminal under
    /// the same binding — the slot is superseded by a conflict-marker
    /// `Inconclusive` naming both verdicts (#602 Stage C, M11): the
    /// contradiction is durable, never silently reconciled, and the
    /// contested slot is never usable as positive evidence.
    Contested,
}

/// The single `InsertVerificationResult` write path (#602 Stage B,
/// D-5): terminal finality is enforced *inside* the same transaction
/// that writes, so the guarantee no longer rests on producer
/// discipline alone. The rules, all scoped to the upsert slot
/// `(artifact_id, requirement)` and the binding `(argv, produced)`:
///
/// - fully-identical content → `Idempotent` (no write);
/// - recorded terminal + same binding + incoming non-terminal →
///   `Preserved` (the terminal row wins);
/// - recorded terminal + same binding + incoming terminal with the
///   same verdict → `Idempotent` (first terminal's provenance stands);
/// - recorded terminal + same binding + incoming terminal with a
///   *different* verdict → `Contested` (#602 Stage C, M11): the slot
///   is superseded by an `Inconclusive` row under the conflict bound
///   marker naming both verdicts — two terminal claims about one run
///   can never silently reconcile, and neither may stand as positive
///   evidence while the contradiction is unresolved;
/// - recorded conflict-marker row + incoming under the same binding →
///   `Preserved` — the contest is sticky: no evidence under the
///   contested binding resolves it; only a different argv or produced
///   commit (a new binding) writes again;
/// - recorded terminal + incoming under a *different* argv or
///   produced commit → the slot's evidence legitimately supersedes
///   (a spec revision re-bound the slot), the write proceeds;
/// - recorded non-terminal → the write proceeds (a bound marker or
///   inconclusive row yields to whatever lands next).
///
/// Legitimate verification for a new artifact/head/requirement is
/// unconstrained — those are different slots. Returns the row that
/// stands in the slot afterwards (the inserted row, or the recorded
/// row the write preserved/deduplicated against).
///
/// Terminal means a verdict (`Pass`/`Fail`) — the only outcomes that
/// assert something about the artifact (#854: the typed exit classes
/// `Insufficient`/`InfrastructureError` are non-verdicts, so they are
/// non-terminal here; after the operator repairs the verifier's
/// input or infrastructure, the re-run's verdict legitimately
/// supersedes the typed row under the same binding).
pub fn record_verification_result(
    store: &impl Store,
    result: crate::domain::VerificationResult,
) -> Result<(VerificationRecordOutcome, crate::domain::VerificationResult), StoreError> {
    record_verification_result_with_stale_check(store, result, |_, _| Ok(false))
}

/// The same guarded write path with an atomic stale-binding supersede
/// gate (#891): `stale_binding` is evaluated inside the write
/// transaction against the *current* recorded row and view, so a
/// concurrent terminal verdict or sticky conflict-marker row can never
/// be overwritten by fresh evidence under a stale snapshot. When the
/// gate reports true and the incoming evidence is either non-terminal
/// or the same terminal verdict as the current row, the fresh row
/// supersedes; a contradicting terminal still contests, a contested
/// slot stays sticky, and a valid same-binding terminal preserves
/// finality through the ordinary rules.
pub fn record_verification_result_superseding_stale(
    store: &impl Store,
    result: crate::domain::VerificationResult,
    stale_binding: impl Fn(
        &dyn ReadView,
        &crate::domain::VerificationResult,
    ) -> Result<bool, StoreError>,
) -> Result<(VerificationRecordOutcome, crate::domain::VerificationResult), StoreError> {
    record_verification_result_with_stale_check(store, result, stale_binding)
}

fn record_verification_result_with_stale_check(
    store: &impl Store,
    mut result: crate::domain::VerificationResult,
    stale_binding: impl Fn(
        &dyn ReadView,
        &crate::domain::VerificationResult,
    ) -> Result<bool, StoreError>,
) -> Result<(VerificationRecordOutcome, crate::domain::VerificationResult), StoreError> {
    store.transact(|tx| {
        let recorded = tx
            .verification_results(&result.artifact_id)?
            .into_iter()
            .find(|r| r.requirement == result.requirement);
        if let Some(recorded) = recorded {
            let identical = recorded.argv == result.argv
                && recorded.produced == result.produced
                && recorded.environment_digest == result.environment_digest
                && recorded.result == result.result
                && recorded.output == result.output;
            if identical {
                return Ok((VerificationRecordOutcome::Idempotent, recorded));
            }
            let same_binding = recorded.argv == result.argv && recorded.produced == result.produced;
            // A contested slot is sticky (#602 Stage C, M11): under the
            // same binding nothing un-contests it — not a replay of the
            // recorded verdict, not a third run's fresh claim. A new
            // binding (different argv or produced commit) writes fresh.
            if crate::domain::is_conflict_bound_marker(&recorded.environment_digest) && same_binding
            {
                return Ok((VerificationRecordOutcome::Preserved, recorded));
            }
            // A bound-marker row is never terminal verdict evidence:
            // the marker records that no environment resolved — the
            // machinery never ran — so whatever outcome field it
            // carries cannot hold the slot against a later genuine
            // verdict under the same binding (#602 Stage D final, L1;
            // the remote `unavailable` path's `Inconclusive` marker
            // rows already read non-terminal here).
            let recorded_terminal = recorded.result.is_terminal()
                && !crate::domain::is_bound_marker(&recorded.environment_digest);
            if recorded_terminal && same_binding {
                let incoming_terminal = result.result.is_terminal();
                if stale_binding(&*tx, &recorded)?
                    && (!incoming_terminal || result.result == recorded.result)
                {
                    // Fresh evidence under the current sealed binding
                    // supersedes a stale terminal row whose old
                    // declaration/proof no longer matches the request.
                    result.recorded_seq = tx.alloc_seq()?;
                    result.id = tx.alloc_id("verify")?;
                    tx.apply(&Effect::InsertVerificationResult {
                        result: result.clone(),
                    })?;
                    return Ok((VerificationRecordOutcome::Recorded, result));
                }
                match result.result {
                    // A non-verdict delivery never dislodges a recorded
                    // verdict: `Inconclusive` and the typed exit-contract
                    // non-verdicts assert nothing about the artifact, so
                    // the standing `Pass`/`Fail` is preserved.
                    VerificationOutcome::Inconclusive
                    | VerificationOutcome::Insufficient
                    | VerificationOutcome::InfrastructureError => {
                        return Ok((VerificationRecordOutcome::Preserved, recorded));
                    }
                    outcome if outcome == recorded.result => {
                        return Ok((VerificationRecordOutcome::Idempotent, recorded));
                    }
                    _ => {
                        // Contradicting terminal under the same binding:
                        // the slot resolves to contested — an
                        // `Inconclusive` conflict-marker row naming both
                        // verdicts supersedes, so neither terminal can
                        // stand as positive evidence.
                        let contested = crate::domain::VerificationResult {
                            environment_digest: crate::domain::conflict_bound_marker(),
                            result: VerificationOutcome::Inconclusive,
                            output: format!(
                                "terminal verdict conflict under one binding: \
                                 recorded {:?} (row {}), incoming {:?} — \
                                 contested evidence is never proof",
                                recorded.result, recorded.id, result.result
                            ),
                            ..result
                        };
                        let mut contested = contested;
                        contested.recorded_seq = tx.alloc_seq()?;
                        contested.id = tx.alloc_id("verify")?;
                        tx.apply(&Effect::InsertVerificationResult {
                            result: contested.clone(),
                        })?;
                        return Ok((VerificationRecordOutcome::Contested, contested));
                    }
                }
            }
        }
        result.recorded_seq = tx.alloc_seq()?;
        result.id = tx.alloc_id("verify")?;
        tx.apply(&Effect::InsertVerificationResult {
            result: result.clone(),
        })?;
        Ok((VerificationRecordOutcome::Recorded, result))
    })
}

/// Resolve one item against its named requirements (#602): conjunctive
/// coverage — `Fail` on any named requirement is conclusive negative
/// evidence; every named requirement `Pass` is positive; anything else
/// leaves the item unresolved. A requirement names a
/// `verification_argv[N]` slot of the stamped spec: rows recorded under
/// a different argv never bind, and a requirement that resolves to no
/// declared slot can never satisfy proof. The `refs` order follows the
/// declared requirement order, pass or fail — an `EvidenceRef` carries
/// the result row's id and a digest over its recorded content so the
/// verdict names exactly what it was derived from.
fn mechanical_item_verdict(
    item: &InvariantItem,
    spec_argv: &[Vec<String>],
    produced: &str,
    results: &[crate::domain::VerificationResult],
) -> MechanicalVerdict {
    let Some(proof) = item.proof() else {
        return MechanicalVerdict::Unresolved;
    };
    let mut positive = Vec::with_capacity(proof.mechanical.len());
    let mut failing = Vec::new();
    for requirement in &proof.mechanical {
        let argv = crate::domain::verification_requirement_index(requirement)
            .and_then(|index| spec_argv.get(index));
        let evidence_ref = |r: &crate::domain::VerificationResult| EvidenceRef {
            id: format!("verification:{}", r.id),
            digest: sha256_hex(
                "verification-result-v1",
                &canonical_json(&serde_json::to_value(r).unwrap_or_default()),
            ),
        };
        match argv.and_then(|argv| newest_result_for(results, requirement, argv, produced)) {
            // A `Pass` recorded under a bound-marker `environment_digest`
            // proves nothing: the marker records that no environment was
            // resolved, so the row is corrupt evidence — never authority
            // (#602 Stage B, D-7).
            Some(r)
                if r.result == VerificationOutcome::Pass
                    && !is_bound_marker(&r.environment_digest) =>
            {
                positive.push(evidence_ref(r))
            }
            // The marker guard mirrors the `Pass` arm: a bound-marker
            // `environment_digest` records that no environment was
            // resolved — the machinery never ran the command, so a
            // `Fail` under it is corrupt evidence, never conclusive
            // negative (#602 Stage D final, L1).
            Some(r)
                if r.result == VerificationOutcome::Fail
                    && !is_bound_marker(&r.environment_digest) =>
            {
                failing.push(evidence_ref(r))
            }
            _ => {}
        }
    }
    if !failing.is_empty() {
        return MechanicalVerdict::Negative(failing);
    }
    if !proof.mechanical.is_empty() && positive.len() == proof.mechanical.len() {
        return MechanicalVerdict::Positive(positive);
    }
    MechanicalVerdict::Unresolved
}

/// The artifact the invariant lane's subjects bind plus the
/// verification context the lifecycle classifier reads (#602 Stage B):
/// whether verification was remote-pinned on the subject row. `base`
/// is the subject's recorded fork point — the base revision a
/// verification baseline (#693) classifies failures against.
struct LaneArtifact {
    artifact_id: String,
    produced: String,
    base: String,
    remote_verify: bool,
}

/// What the newest producing writer's artifact evidence says (Stage
/// C, M01): publication, settlement, and completion share this one
/// basis — an older acknowledged handoff can never stand in while the
/// newest writer's produced revision is still in flight.
enum ProducingArtifactState {
    /// The writer's produced revision is durably acknowledged — this
    /// exact artifact is the basis.
    Durable(Box<ArtifactHandoff>),
    /// Produce evidence exists but the produced revision is not yet
    /// durable — a handoff row in flight, or artifact facts recorded
    /// without any acknowledged row.
    Pending,
    /// The writer recorded no produce evidence — an empty or
    /// unfulfillable produce, owned by the requeue/refusal paths.
    Absent,
}

/// One producing writer's artifact evidence: every declared artifact's
/// handoff `Acknowledged` with an exact produced revision is durable;
/// any row in flight, or produce facts without a row at all, is
/// pending.
fn producing_artifact_state(
    tx: &dyn ReadView,
    execution_id: &ExecutionId,
    writer: &Invocation,
) -> Result<ProducingArtifactState, StoreError> {
    let mut durable: Option<ArtifactHandoff> = None;
    let mut in_flight = false;
    for required in &writer.required_artifacts {
        let artifact_id = format!("{}/{}", writer.id.0, required.kind);
        match tx.artifact_handoff(&artifact_id)? {
            Some(row)
                if row.state == HandoffState::Acknowledged
                    && row.produced.is_some()
                    && row.manifest_digest.is_some() =>
            {
                if durable
                    .as_ref()
                    .is_none_or(|d| row.recorded_seq > d.recorded_seq)
                {
                    durable = Some(row);
                }
            }
            Some(_) => in_flight = true,
            None => {}
        }
    }
    if in_flight {
        return Ok(ProducingArtifactState::Pending);
    }
    if let Some(row) = durable {
        return Ok(ProducingArtifactState::Durable(Box::new(row)));
    }
    if !artifact_digests(tx, execution_id, writer)?.is_empty() {
        // A v1 file-only dispatch never minted a `worker_request_body`
        // and never stages an `artifact_handoffs` row — its produce
        // facts can never ripen into the lane's durable basis, so it
        // reads as no lane subject, the same as an empty produce. The
        // legacy contract's own completion path (the semantic
        // checker) keeps it (#602 Stage D, R1).
        if tx.worker_request_body(&writer.request_id)?.is_none() {
            return Ok(ProducingArtifactState::Absent);
        }
        return Ok(ProducingArtifactState::Pending);
    }
    Ok(ProducingArtifactState::Absent)
}

/// The newest producing writer's artifact basis, Work-wide (Stage C,
/// M01): writers scan newest → oldest and the first with any produce
/// evidence owns the basis — a `Done` writer that recorded nothing
/// retracts nothing.
fn newest_producing_artifact(
    tx: &dyn ReadView,
    work_id: &WorkId,
) -> Result<ProducingArtifactState, StoreError> {
    Ok(newest_producing_artifact_with_writer(tx, work_id)?.0)
}

/// The newest producing writer's artifact state plus that writer's
/// Invocation id — the identity direction evidence needs to compare
/// the produced artifact against the accepted head claim.
fn newest_producing_artifact_with_writer(
    tx: &dyn ReadView,
    work_id: &WorkId,
) -> Result<(ProducingArtifactState, Option<InvocationId>), StoreError> {
    for execution in tx.executions_for_work(work_id)?.iter().rev() {
        for writer in tx.invocations_for_execution(&execution.id)?.iter().rev() {
            if !matches!(writer.role, InvocationRole::Coding | InvocationRole::Fix)
                || writer.state != InvocationState::Done
            {
                continue;
            }
            match producing_artifact_state(tx, &execution.id, writer)? {
                ProducingArtifactState::Absent => continue,
                state => return Ok((state, Some(writer.id.clone()))),
            }
        }
    }
    Ok((ProducingArtifactState::Absent, None))
}

/// What the lane can assess (Stage C, M01): `PendingNewest` while the
/// newest producing writer's produced revision is still in flight —
/// no lane verdict, no publishability judgment, no completion may
/// settle on an older artifact.
enum LaneArtifactReadiness {
    Ready(LaneArtifact),
    PendingNewest,
}

/// The artifact the invariant lane's subjects bind: the newest
/// producing writer's durable artifact (produce/fix — its `produced`
/// is the pending or current head), or the adopted-head provenance row
/// for an adopted Work with no producing writer yet (#382). `None`
/// while nothing is assessable; `PendingNewest` while a newer produced
/// revision is not yet durable (Stage C, M01).
fn lane_assessed_artifact(
    tx: &dyn ReadView,
    work: &Work,
) -> Result<Option<LaneArtifactReadiness>, StoreError> {
    match newest_producing_artifact(tx, &work.id)? {
        ProducingArtifactState::Durable(handoff) => {
            let remote_verify = handoff
                .verification_placement
                .is_some_and(|p| p.target == PlacementTarget::Remote);
            return Ok(Some(LaneArtifactReadiness::Ready(LaneArtifact {
                artifact_id: handoff.artifact_id.clone(),
                produced: handoff.produced.clone().expect("durable has produced"),
                base: handoff.base,
                remote_verify,
            })));
        }
        ProducingArtifactState::Pending => {
            return Ok(Some(LaneArtifactReadiness::PendingNewest));
        }
        ProducingArtifactState::Absent => {}
    }
    // "Adopted" for lane purposes is the codebase's own union test
    // (§8398): the `adopt` command arms `change_binding` but leaves
    // `provenance == Lane`; only the arm-side adopt path marks the
    // provenance row. Either shape owns an adopted-head artifact.
    if (work.provenance == WorkProvenance::Adopted || work.change_binding.is_some())
        && let Some(target) = current_target(tx, &work.id)?
    {
        let artifact_id = format!(
            "{ADOPTED_ARTIFACT_PREFIX}{}/{}",
            work.id.0, target.head.object
        );
        // The durable provenance row — minted by the dispatch path or
        // the adopted-verification sweep — carries the base and the
        // placement pin the lifecycle classifier reads (#664). A row
        // not yet minted reads as local/unpinned: the sweep owes the
        // artifact both, so the classification is honest pending.
        let row = tx.adopted_artifact(&artifact_id)?;
        let base = row
            .as_ref()
            .map(|r| r.base.clone())
            .or_else(|| work.change_binding.as_ref().map(|b| b.base.object.clone()))
            .unwrap_or_default();
        let remote_verify = row
            .as_ref()
            .and_then(|r| r.verification_placement.as_ref())
            .is_some_and(|p| p.target == PlacementTarget::Remote);
        return Ok(Some(LaneArtifactReadiness::Ready(LaneArtifact {
            artifact_id,
            produced: target.head.object,
            base,
            remote_verify,
        })));
    }
    Ok(None)
}

/// Whether `produced` was ever a revision this Work's own producing
/// writers handed off or adopted. Direction normally comes from the
/// observation order between the accepted head claim and the newest
/// produced writer's evidence; this ownership predicate is the
/// fallback for a target with no comparable ordering evidence.
fn work_owned_produced_revision(
    tx: &dyn ReadView,
    work: &Work,
    produced: &str,
) -> Result<bool, StoreError> {
    if work
        .change_binding
        .as_ref()
        .is_some_and(|binding| binding.head.object == produced)
    {
        return Ok(true);
    }
    // An `adopted_artifact` row alone is not work-ownership proof: the
    // adopted verification sweep mints rows for the current accepted head
    // regardless of who pushed it, so counting that row would classify an
    // external head move as Work-owned and drop its live assessment.
    for execution in tx.executions_for_work(&work.id)? {
        for invocation in tx.invocations_for_execution(&execution.id)? {
            if !matches!(
                invocation.role,
                InvocationRole::Coding | InvocationRole::Fix
            ) {
                continue;
            }
            for required in &invocation.required_artifacts {
                let artifact_id = format!("{}/{}", invocation.id.0, required.kind);
                if let Some(row) = tx.artifact_handoff(&artifact_id)?
                    && row.work_id == work.id
                    && row.state == HandoffState::Acknowledged
                    && row.produced.as_deref() == Some(produced)
                {
                    return Ok(true);
                }
            }
        }
    }
    Ok(false)
}

/// The position where `target.head` became the accepted head in the
/// Work's ordered observation stream — the last `ChangeHead`
/// transition into that head using the same
/// `(observed_unix_seconds, index)` ordering `current_target` applies.
/// A repeated observation of the same head is not a new transition:
/// anchoring at the transition keeps a later re-observation of an
/// older external head from overtaking a newer produced revision.
fn target_head_observation_position(
    observations: &[Observation],
    target: &DiffTarget,
) -> Option<(i64, usize)> {
    let mut heads: Vec<(i64, usize, &crate::identity::CommitRevision)> = observations
        .iter()
        .enumerate()
        .filter_map(|(index, o)| match &o.fact {
            ObservationFact::ChangeHead { change, head } if change == &target.change => {
                Some((o.observed_unix_seconds, index, head))
            }
            _ => None,
        })
        .collect();
    heads.sort_by_key(|(t, i, _)| (*t, *i));
    let mut anchor = None;
    let mut previous: Option<&crate::identity::CommitRevision> = None;
    for (observed_unix, index, head) in heads {
        if previous != Some(head) && head == &target.head {
            anchor = Some((observed_unix, index));
        }
        previous = Some(head);
    }
    anchor
}

/// Pure direction decision over already-extracted positions: ordered
/// evidence (same stream) wins; otherwise a distinct global head
/// timestamp can decide; `None` leaves the ownership fallback to the
/// caller.
fn classify_produced_direction(
    head_position: Option<(i64, usize)>,
    produced_position: Option<(i64, usize)>,
    global_head_unix: Option<i64>,
) -> Option<bool> {
    if let (Some(head), Some(produced)) = (head_position, produced_position) {
        return Some(produced > head);
    }
    match (global_head_unix, produced_position) {
        (Some(head_unix), Some((produced_unix, _))) if produced_unix != head_unix => {
            Some(produced_unix > head_unix)
        }
        _ => None,
    }
}

/// The earliest `Artifact` fact position for `invocation` in the
/// Work's ordered observation stream — the point the revision's
/// production was first observed. Later artifacts of a multi-artifact
/// writer, re-observations, and ProcessState exits never move this
/// anchor: they can land after a later external head push even though
/// the produced revision (the thing direction compares) predates it.
fn invocation_evidence_position(
    observations: &[Observation],
    invocation: &InvocationId,
) -> Option<(i64, usize)> {
    observations
        .iter()
        .enumerate()
        .filter_map(|(index, o)| match &o.fact {
            ObservationFact::Artifact { invocation_id, .. } if invocation_id == invocation => {
                Some((o.observed_unix_seconds, index))
            }
            _ => None,
        })
        .min_by_key(|(t, i)| (*t, *i))
}

/// Whether the newest produced artifact (`writer`) actually supersedes
/// the accepted target head: its own produce evidence was recorded
/// after the `ChangeHead` observation that established that head. The
/// comparison uses the Work's observation stream ordering (timestamp
/// then insertion order, the same rule `current_target` applies), with
/// a cross-stream timestamp fallback for a head claim outside that
/// stream and an ownership fallback only when no ordering evidence
/// exists. This keeps a later produced revision superseding an
/// externally pushed head, while an external push that lands after the
/// produced revision leaves the current head's assessment live.
fn produced_artifact_supersedes_target(
    tx: &dyn ReadView,
    work: &Work,
    target: &DiffTarget,
    writer: &InvocationId,
) -> Result<bool, StoreError> {
    let observations = tx.observations_for_work(&work.id)?;
    let head_position = target_head_observation_position(&observations, target);
    let produced_position = invocation_evidence_position(&observations, writer);
    let ordered = classify_produced_direction(head_position, produced_position, None);
    if let Some(direction) = ordered {
        return Ok(direction);
    }
    // Adopted/global head claims may sit outside the Work's subject-
    // scoped stream: compare the claimed head time with the writer's
    // own evidence time when both are recorded and distinct.
    let change_observations = tx.observations_for_change(&target.change)?;
    let global_head =
        target_head_observation_position(&change_observations, target).map(|(t, _)| t);
    let evidence = classify_produced_direction(head_position, produced_position, global_head);
    resolve_produced_direction(evidence, || {
        work_owned_produced_revision(tx, work, &target.head.object)
    })
}

/// Apply the ownership fallback only when ordering/timestamp evidence
/// left the direction unresolved.
fn resolve_produced_direction(
    evidence: Option<bool>,
    ownership_fallback: impl FnOnce() -> Result<bool, StoreError>,
) -> Result<bool, StoreError> {
    match evidence {
        Some(direction) => Ok(direction),
        None => ownership_fallback(),
    }
}

/// The accepted target assessment reads settle on: the current diff
/// target only while the newest produced artifact is that revision (or
/// a legacy fixture whose artifact token is not a v2 produced commit).
/// A newer produced revision supersedes the target's assessment — an
/// old negative or incomplete verdict bound to the displaced head must
/// never pause or terminal the lane while the newer revision's evidence
/// is still being judged (#915). The direction matters: a produced
/// revision recorded after an externally pushed head supersedes that
/// head, while an external push recorded after the newest produced
/// revision leaves the current head's assessment live (#915 shadow
/// review).
fn lane_assessment_target(
    tx: &dyn ReadView,
    work: &Work,
) -> Result<Option<DiffTarget>, StoreError> {
    let Some(target) = current_target(tx, &work.id)? else {
        return Ok(None);
    };
    match lane_assessed_artifact(tx, work)? {
        None => Ok(Some(target)),
        // `lane_assessed_artifact` reports `PendingNewest` only for v2
        // production whose handoff/body is in flight — a legacy
        // file-only producer reads `Absent` — so no request-body check
        // is owed here. Direction compares the pending writer's own
        // evidence against the accepted head claim.
        Some(LaneArtifactReadiness::PendingNewest) => {
            let supersedes = match newest_producing_artifact_with_writer(tx, &work.id)?.1 {
                Some(writer) => produced_artifact_supersedes_target(tx, work, &target, &writer)?,
                None => work_owned_produced_revision(tx, work, &target.head.object)?,
            };
            if supersedes {
                Ok(None)
            } else {
                Ok(Some(target))
            }
        }
        Some(LaneArtifactReadiness::Ready(artifact)) => {
            if artifact.produced == target.head.object {
                return Ok(Some(target));
            }
            // Legacy v1/fixture rows carry a payload/digest token as their
            // produced revision while the accepted head is a separate
            // observed token; only a durable v2 produced handoff proves
            // which revision is newer.
            let supersedes = match tx.artifact_handoff(&artifact.artifact_id)? {
                Some(row) if tx.worker_request_body(&row.request_id)?.is_some() => {
                    produced_artifact_supersedes_target(tx, work, &target, &row.invocation_id)?
                }
                _ => false,
            };
            if supersedes {
                Ok(None)
            } else {
                Ok(Some(target))
            }
        }
    }
}

/// The verification-lifecycle class one unresolved bound requirement
/// sits in (#602 Stage B, D-1 — `mechanical-proof-decision.md` §3a).
/// Read from the durable run records, the pinned placement, and the
/// recorded rows — never from marker existence alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RequirementLifecycle {
    /// Evidence can still arrive: a live run, a retry owed under the
    /// attempt bound, or the local drive's next pass.
    Pending,
    /// The means ran to exhaustion without proof — honestly
    /// unproven, the `invariant_unproven` terminal class.
    Unproven,
    /// Environment or custody repair is owed before verification can
    /// run — the `invariant_verification_unavailable` repair class.
    Unavailable,
    /// The verifier reported its own input/target was insufficient
    /// (typed exit contract exit 2) — a repair-owed class distinct
    /// from a violation and from unproven exhaustion.
    Insufficient,
    /// The verifier reported its verification infrastructure failed
    /// (typed exit contract exit 3) — repair-owed, never a violation.
    InfrastructureError,
    /// Two terminal verdicts under one binding contradict — the
    /// `invariant_verification_conflict` repair class (#602 Stage C,
    /// M11): contested evidence is never proof in either direction.
    Contested,
    /// No supported verification path exists for the requirement —
    /// the `invariant_verification_unsupported` repair class.
    Unsupported,
}

/// The nonpositive aggregation precedence (#602 Stage D, R2):
/// repair-owed classes outrank the honest-exhaustion terminal, and
/// among repairs a contradiction outranks a mere environment fault —
/// the operator must resolve the evidence's meaning before its
/// plumbing. `Pending` is not a nonpositive class; it outranks every
/// settlement while concrete progress is still possible.
fn repair_rank(class: RequirementLifecycle) -> u8 {
    match class {
        RequirementLifecycle::Contested => 0,
        RequirementLifecycle::Unavailable => 1,
        RequirementLifecycle::InfrastructureError => 2,
        RequirementLifecycle::Insufficient => 3,
        RequirementLifecycle::Unsupported => 4,
        RequirementLifecycle::Unproven => 5,
        RequirementLifecycle::Pending => 6,
    }
}

/// Classify one unresolved named requirement against the verification
/// lifecycle. Remote-pinned artifacts are classified by their run
/// records plus the newest deferred-marker row (live → pending; a
/// `bound-marker-v1:deferred:<class>` row names its class —
/// `session_unavailable`/`slot_busy` (transient backpressure) stay
/// pending while pin/drive/artifact classes are repair-owed
/// `unavailable`; a refusal recorded before the remote run ever
/// started is transient coordinator-side slowness — freed, never an
/// attempt (#726); exhausted attempts resolve
/// through the recorded row, identical to the local read). Rows: deadline marker →
/// unproven; refused-enforcement digest → unavailable; conflict
/// marker → contested; any other bound marker → unavailable; a
/// concluded inconclusive under a resolved environment → unproven;
/// nothing recorded → the drive's next pass → pending (locally), or
/// unavailable (remote-exhausted: evidence owed never landed).
fn mechanical_requirement_lifecycle(
    requirement: &str,
    argv: &[String],
    artifact: &LaneArtifact,
    runs: &[VerificationRunRecord],
    results: &[crate::domain::VerificationResult],
) -> RequirementLifecycle {
    if artifact.remote_verify {
        // A contested slot is settled evidence before any run-phase
        // question — no resend under the same binding can un-contest
        // it, so neither a live run nor an owed retry holds it
        // pending (#602 Stage D, A2).
        if let Some(r) = newest_result_for(results, requirement, argv, &artifact.produced)
            && crate::domain::is_conflict_bound_marker(&r.environment_digest)
        {
            return RequirementLifecycle::Contested;
        }
        // A recorded typed exit-contract non-verdict under this
        // binding is repair-owed now — never pending until attempt
        // exhaustion (#854). The row itself is not final: the drives
        // re-run the slot, so once the operator repairs, a fresh
        // verdict under the same binding supersedes it (a recorded
        // verdict still stands over an incoming non-verdict).
        if let Some(r) = newest_result_for(results, requirement, argv, &artifact.produced)
            && r.result.is_typed_non_verdict()
            && !is_bound_marker(&r.environment_digest)
        {
            return requirement_row_lifecycle(r, argv, artifact);
        }
        let mut attempts: Vec<&VerificationRunRecord> = runs.iter().collect();
        attempts.sort_by_key(|r| r.updated_seq);
        if attempts.last().is_some_and(|r| !r.is_terminal()) {
            return RequirementLifecycle::Pending;
        }
        // Attempt accounting counts only runs the remote may have
        // executed: a refusal recorded before the remote run ever
        // started is transient coordinator-side slowness — retry-
        // eligible, never exhausting the bound (#726).
        let spent = attempts
            .iter()
            .filter(|r| !r.refused_before_remote_start())
            .count();
        let exhausted = spent >= MAX_VERIFY_ATTEMPTS
            || attempts
                .last()
                .is_some_and(|r| r.phase == "refused" && r.deterministic_refusal());
        if !exhausted {
            // A terminal run with attempts remaining — the drive owes
            // a bounded retry. The newest deferred-marker row refines
            // why the retry cannot currently run: a session fault is
            // transient and stays pending; a pin, drive, or artifact
            // problem is repair-owed unavailable (#602 Stage C, M05).
            if let Some(r) = newest_result_for(results, requirement, argv, &artifact.produced)
                && let Some(class) = crate::domain::deferred_marker_class(&r.environment_digest)
            {
                return match class {
                    // Transient backpressure classes stay pending:
                    // the drive owes a concrete retry, not a repair.
                    "session_unavailable" | "slot_busy" => RequirementLifecycle::Pending,
                    _ => RequirementLifecycle::Unavailable,
                };
            }
            return RequirementLifecycle::Pending;
        }
        // Attempts exhausted: the recorded row decides — a refusal or
        // deferral marker means the machinery never ran the command
        // (repair owed), the conflict marker contests the binding,
        // and a resolved-environment inconclusive is honest unproven.
        // No row at all: an `acknowledged` last attempt means the
        // machinery ran the command to collection and produced no
        // verdict — honest unproven; a `refused`/`lost` last attempt
        // left the evidence owed — repair-owed unavailable.
        return match newest_result_for(results, requirement, argv, &artifact.produced) {
            None if attempts.last().is_some_and(|r| r.phase == "acknowledged") => {
                RequirementLifecycle::Unproven
            }
            None => RequirementLifecycle::Unavailable,
            Some(r) => requirement_row_lifecycle(r, argv, artifact),
        };
    }
    match newest_result_for(results, requirement, argv, &artifact.produced) {
        Some(r) => requirement_row_lifecycle(r, argv, artifact),
        // Nothing recorded — the drive runs each pass.
        None => RequirementLifecycle::Pending,
    }
}

/// The lifecycle one recorded row reads as (#602 Stage C): conflict
/// marker → contested; refused-enforcement → unavailable; deadline →
/// unproven; any other bound marker → unavailable; a resolved-
/// environment row → unproven.
fn requirement_row_lifecycle(
    r: &crate::domain::VerificationResult,
    argv: &[String],
    artifact: &LaneArtifact,
) -> RequirementLifecycle {
    if crate::domain::is_conflict_bound_marker(&r.environment_digest) {
        return RequirementLifecycle::Contested;
    }
    if r.environment_digest == deadline_bound_marker() {
        return RequirementLifecycle::Unproven;
    }
    if r.environment_digest
        == refused_verification_env_digest(
            argv,
            &artifact.produced,
            &artifact_ref(&artifact.artifact_id),
        )
    {
        return RequirementLifecycle::Unavailable;
    }
    if is_bound_marker(&r.environment_digest) {
        // A non-deadline marker row (placement deferral, operational
        // failure) — no environment ever resolved: repair owed.
        return RequirementLifecycle::Unavailable;
    }
    // Typed exit-contract non-verdicts (#854): the command ran under
    // a resolved environment and explicitly reported its own input or
    // infrastructure failure — repair owed, distinct from a violation
    // and from the honest unproven of an exhausted conclusive run.
    match r.result {
        VerificationOutcome::Insufficient => return RequirementLifecycle::Insufficient,
        VerificationOutcome::InfrastructureError => {
            return RequirementLifecycle::InfrastructureError;
        }
        _ => {}
    }
    // A concluded row under a resolved environment: the command ran
    // and could not prove — honest unproven.
    RequirementLifecycle::Unproven
}

/// Machine evidence owed beyond the invariant set's `proof:` items
/// (#738): a remote-placed artifact's `verification_argv` rows are
/// machine-owned whether or not a bound item names them — the checker
/// binds them as staged `verification_evidence`, so a live or
/// retryable run can still land the verdict an unproven read depends
/// on. The caller applies the signal to the `invariant_unproven`
/// terminals only — a mint or a recheck is owed regardless. The
/// classification is the same D-1 lifecycle bound items use: a
/// nonterminal run or a terminal run with attempts owed stays
/// pending; deterministic refusals, repair-owed deferral classes, and
/// exhausted attempts do not hold. A remote-pinned slot with no run
/// or marker row at all is also Pending — the `!exhausted` arm reads
/// it as the sweep owing the first engagement (a drive pass lands a
/// run or a typed deferral, `drive_unwired` included, within the
/// pass); holding the terminal there is what keeps it from racing
/// ahead of that first pass. Locally placed artifacts record no
/// run rows — their drive's own pass owns the evidence.
fn verification_evidence_pending(tx: &dyn ReadView, work: &Work) -> Result<bool, StoreError> {
    let Some(LaneArtifactReadiness::Ready(artifact)) = lane_assessed_artifact(tx, work)? else {
        return Ok(false);
    };
    if !artifact.remote_verify {
        return Ok(false);
    }
    let Some(spec) = tx.spec(&work.id, Some(work.approved_spec))? else {
        return Ok(false);
    };
    let results = tx.verification_results(&artifact.artifact_id)?;
    let runs = tx.verification_runs_for_artifact(&artifact.artifact_id)?;
    for (index, argv) in spec.payload.verification_argv.iter().enumerate() {
        if argv.is_empty() {
            continue;
        }
        let requirement = format!("verification_argv[{index}]");
        // A verdict under a resolved environment — or a contested
        // slot — is evidence the run owes nothing further (#602
        // Stage C, M11). A typed non-verdict row is repair-owed (its
        // lifecycle class is not `Pending`), so it holds no unproven
        // terminal either. A bound-marker row carries no proof
        // authority even when its outcome field reads a verdict
        // (D-7): it falls through to the lifecycle, which reads the
        // live run behind it.
        if newest_result_for(&results, &requirement, argv, &artifact.produced).is_some_and(|r| {
            crate::domain::is_conflict_bound_marker(&r.environment_digest)
                || ((r.result.is_terminal() || r.result.is_typed_non_verdict())
                    && !is_bound_marker(&r.environment_digest))
        }) {
            continue;
        }
        if mechanical_requirement_lifecycle(&requirement, argv, &artifact, &runs, &results)
            == RequirementLifecycle::Pending
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The lane's mechanical resolution over the approval-bound set
/// (#602): the stamped `SpecInvariantSet` — never live configuration —
/// evaluated against the durable verification rows on the assessed
/// artifact. `None` when the lane is off, the spec predates stamping,
/// or nothing assessable exists yet.
struct MechanicalResolution {
    /// Every item the machine resolved, in declared order — positive
    /// items carry their proving refs, negative items the failing
    /// records.
    items: Vec<AssessmentItem>,
    /// Every declared item resolved `Positive` — only possible when
    /// the whole set is proof-bound and proven.
    all_positive: bool,
    /// Some declared item resolved `Negative` — conclusive machine
    /// evidence that settles the lane without a model pass.
    any_negative: bool,
    /// Some unresolved bound item's evidence can still arrive — the
    /// lane holds (no check mints) until the lifecycle decides.
    any_pending: bool,
    /// The first unresolved bound item whose requirements can no
    /// longer deliver proof, with its lifecycle class — the named
    /// nonpositive disposition the settle records.
    blocked: Option<(RequirementLifecycle, String)>,
    /// The stamped set digest the minted fact binds.
    set_digest: String,
}

fn mechanical_lane_resolution(
    tx: &dyn ReadView,
    work: &Work,
    spec: &SpecSnapshot,
) -> Result<Option<MechanicalResolution>, StoreError> {
    if !spec.payload.lanes.invariant_check {
        return Ok(None);
    }
    let Some(set) = &spec.payload.invariant_set else {
        return Ok(None);
    };
    let artifact = match lane_assessed_artifact(tx, work)? {
        Some(LaneArtifactReadiness::Ready(artifact)) => artifact,
        // The newest produced revision is still in flight: its bound
        // evidence cannot exist yet, so every item is pending by
        // construction — the same hold pending evidence produces
        // (Stage C, M01).
        Some(LaneArtifactReadiness::PendingNewest) => {
            return Ok(Some(MechanicalResolution {
                items: Vec::new(),
                all_positive: false,
                any_negative: false,
                any_pending: true,
                blocked: None,
                set_digest: set.digest.clone(),
            }));
        }
        None => return Ok(None),
    };
    let results = tx.verification_results(&artifact.artifact_id)?;
    let runs = tx.verification_runs_for_artifact(&artifact.artifact_id)?;
    let mut items = Vec::new();
    let mut positives = 0usize;
    let mut any_negative = false;
    let mut any_pending = false;
    let mut blocked: Option<(RequirementLifecycle, String)> = None;
    for item in &set.items {
        let (verdict, refs) = match mechanical_item_verdict(
            item,
            &spec.payload.verification_argv,
            &artifact.produced,
            &results,
        ) {
            MechanicalVerdict::Positive(refs) => {
                positives += 1;
                (crate::observation::AssessmentVerdict::Positive, refs)
            }
            MechanicalVerdict::Negative(refs) => {
                any_negative = true;
                (crate::observation::AssessmentVerdict::Negative, refs)
            }
            MechanicalVerdict::Unresolved => {
                let Some(proof) = item.proof() else {
                    continue;
                };
                // Classify the item's unresolved requirements: pending
                // anywhere holds the item; otherwise the item's
                // nonpositive class is its *highest-precedence*
                // unresolved class, never the first declared — repair-
                // owed classes (contested, unavailable, unsupported)
                // outrank the honest-exhaustion `unproven` terminal so
                // a repairable requirement is never hidden behind a
                // sibling that merely ran out (#602 Stage D, R2). A
                // proven requirement never enters the lifecycle — a
                // sibling's Pass can neither overwrite nor be
                // overwritten by the unresolved requirement's
                // disposition (#602 Stage C, M04).
                let mut pending = false;
                let mut class: Option<RequirementLifecycle> = None;
                for requirement in &proof.mechanical {
                    // Adopted-head subjects classify through the same
                    // table (#664): the sweep records runs and results
                    // under the adopted artifact id, so Pending,
                    // Unavailable, and the terminal dispositions all
                    // read exactly as they do for a handed-off row.
                    let state = match crate::domain::verification_requirement_index(requirement)
                        .and_then(|i| spec.payload.verification_argv.get(i))
                    {
                        Some(argv) if !argv.is_empty() => {
                            if newest_result_for(&results, requirement, argv, &artifact.produced)
                                .is_some_and(|r| {
                                    r.result == VerificationOutcome::Pass
                                        && !is_bound_marker(&r.environment_digest)
                                })
                            {
                                continue;
                            }
                            mechanical_requirement_lifecycle(
                                requirement,
                                argv,
                                &artifact,
                                &runs,
                                &results,
                            )
                        }
                        _ => RequirementLifecycle::Unsupported,
                    };
                    if state == RequirementLifecycle::Pending {
                        pending = true;
                    } else if class.is_none_or(|c| repair_rank(state) < repair_rank(c)) {
                        class = Some(state);
                    }
                }
                if pending {
                    any_pending = true;
                } else {
                    let candidate = (
                        class.unwrap_or(RequirementLifecycle::Unsupported),
                        item.id().to_string(),
                    );
                    if blocked
                        .as_ref()
                        .is_none_or(|(c, _)| repair_rank(candidate.0) < repair_rank(*c))
                    {
                        blocked = Some(candidate);
                    }
                }
                continue;
            }
        };
        items.push(AssessmentItem {
            id: item.id().to_string(),
            verdict,
            refs,
        });
    }
    Ok(Some(MechanicalResolution {
        all_positive: !set.items.is_empty() && positives == set.items.len(),
        any_negative,
        any_pending,
        blocked,
        items,
        set_digest: set.digest.clone(),
    }))
}

/// Record the Core-minted `Assessment` a conclusive mechanical
/// resolution earns (#602): the same fact shape the deferred binder
/// produces, but `invocation_id: None` — the authority is the durable
/// verification rows the refs name, not any Invocation's report. The
/// fact binds the accepted target the produced commit became — a
/// pending produced revision never gets a pre-bound fact, the same
/// rule the report binder applies (`target.head == artifact.produced`
/// or nothing binds). Minting is content-deduplicated: a replayed or
/// re-driven pass that derives the identical fact records nothing.
fn mint_mechanical_assessment(
    tx: &mut dyn TxView,
    work: &Work,
    execution: &Execution,
    resolution: &MechanicalResolution,
    artifact_produced: &str,
    now_unix_seconds: i64,
) -> Result<bool, StoreError> {
    let Some(target) = current_target(tx, &work.id)? else {
        return Ok(false);
    };
    if target.head.object != artifact_produced {
        return Ok(false);
    }
    let complete = resolution.all_positive;
    let fact = ObservationFact::Assessment {
        target: target.clone(),
        set_digest: resolution.set_digest.clone(),
        complete,
        items: resolution.items.clone(),
        invocation_id: None,
    };
    let exists = tx.observations_for_work(&work.id)?.iter().any(|o| {
        matches!(
            &o.fact,
            ObservationFact::Assessment {
                target: t,
                set_digest,
                complete: c,
                items: recorded,
                invocation_id: None,
            } if t == &target
                && set_digest == &resolution.set_digest
                && c == &complete
                && recorded == &resolution.items
        )
    });
    if exists {
        return Ok(false);
    }
    let event_id = sha256_hex(
        "mechanical-assessment-v1",
        format!(
            "{}/{}",
            work.id.0,
            serde_json::to_string(&fact).unwrap_or_default()
        )
        .as_bytes(),
    );
    tx.apply(&Effect::InsertObservation {
        observation: Observation {
            delivery: Some(crate::observation::DeliveryId {
                scope: crate::observation::DeliveryScope::Local,
                source: "core".into(),
                event_id: format!("mech-assessment:{event_id}"),
            }),
            subject_work_id: Some(work.id.clone()),
            subject_execution_id: Some(execution.id.clone()),
            fact,
            observed_unix_seconds: now_unix_seconds,
        },
    })?;
    Ok(true)
}

/// The invariant lane's mechanical settlement outcome (#602 Stage B):
/// how the machine-owned portion of the stamped set resolved this pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MechanicalSettle {
    /// Every declared item resolved `Positive` — the minted Assessment
    /// satisfies the lane with no checker at all.
    Proven,
    /// A bound item resolved `Negative` — the `invariant_violation`
    /// repair pause was recorded.
    Violated,
    /// Bound evidence can still arrive — verification is scheduled,
    /// running, or retryable under its bounds. The lane must mint no
    /// `invariant_check` while this holds: machine-owned unresolved is
    /// never a reason for LLM re-evaluation (D-1).
    Hold,
    /// Bound items can no longer deliver proof — the named nonpositive
    /// disposition (`invariant_unproven` terminal or a repair pause)
    /// was recorded.
    Nonpositive,
    /// Lane off, no stamped set, nothing assessable, or unresolved
    /// bound items leave semantic work the checker owes — the whole
    /// checker path stays in force.
    Checker,
}

/// Build the normalized equivalent-failure signature for one
/// bound-verification negative resolution (#914). The requirement
/// identity is the sorted negative invariant item ids; the failure
/// identity set is the sorted union of normalized identities extracted
/// from every failing VerificationResult row, each prefixed by its
/// requirement slot so distinct slots never collide. Any failing row
/// whose output yields no stable identity makes the whole observation
/// identity-unknown (`None`), never a partial equivalence claim.
fn bound_verification_failure_signature(
    negative_items: &[&str],
    negative_result_ids: &BTreeSet<&str>,
    results: &[VerificationResult],
) -> Option<FailureSignature> {
    let mut failing: Vec<&VerificationResult> = results
        .iter()
        .filter(|r| {
            negative_result_ids.contains(r.id.as_str())
                && r.result == VerificationOutcome::Fail
                && !is_bound_marker(&r.environment_digest)
        })
        .collect();
    if failing.is_empty() {
        return None;
    }
    failing.sort_by(|a, b| {
        a.requirement
            .cmp(&b.requirement)
            .then_with(|| a.id.cmp(&b.id))
    });
    let mut identities = Vec::new();
    for result in failing {
        let extracted = crate::verification_output::normalized_failure_identities(&result.output)?;
        for identity in extracted {
            identities.push(format!("{}|{}", result.requirement, identity));
        }
    }
    FailureSignature::bound_verification(
        negative_items.iter().map(|id| (*id).to_string()),
        identities,
    )
}

/// The invariant lane's mechanical settlement (#602): when every
/// declared item resolves `Positive` on the assessed artifact the lane
/// is satisfied without an `invariant_check` Invocation — the durable
/// record is the minted `Assessment` plus the bound verification rows,
/// never a fabricated checker pass. A resolved `Negative` settles the
/// same `invariant_violation` repair pause a negative report would.
/// Unresolved bound items are lifecycle-classified: pending evidence
/// holds the lane's mints; a definitively unavailable, unsupported, or
/// exhausted path settles a named nonpositive disposition — never an
/// empty check and never a semantic fallback (Stage B, D-1/D-2).
/// `Checker` leaves the whole checker path in force.
fn mechanical_lane_settle(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    work: &Work,
    execution: &Execution,
    now_unix_seconds: i64,
    check_failure_ingest: bool,
) -> Result<MechanicalSettle, StoreError> {
    let spec = tx
        .spec(&work.id, Some(work.approved_spec))?
        .ok_or_else(|| StoreError::Internal {
            detail: "work without approved spec".into(),
        })?;
    let Some(resolution) = mechanical_lane_resolution(tx, work, &spec)? else {
        return Ok(MechanicalSettle::Checker);
    };
    let artifact = match lane_assessed_artifact(tx, work)? {
        Some(LaneArtifactReadiness::Ready(artifact)) => artifact,
        // PendingNewest already surfaced as `any_pending` in the
        // resolution; anything still pending here holds identically.
        Some(LaneArtifactReadiness::PendingNewest) => return Ok(MechanicalSettle::Hold),
        None => return Ok(MechanicalSettle::Checker),
    };
    if resolution.all_positive {
        let _ = mint_mechanical_assessment(
            tx,
            work,
            execution,
            &resolution,
            &artifact.produced,
            now_unix_seconds,
        )?;
        // A passing bound validation only clears a still-standing
        // bound-verification failure streak — never a required-check
        // failure streak (a lazily minted all-positive assessment can
        // be older than a check failure observed after the pass result).
        let mut usage = tx
            .work_usage(&work.id)?
            .unwrap_or_else(|| WorkUsage::new(&work.id));
        let resets_streak = usage.equivalent_failure_streak != 0
            && usage
                .equivalent_signature
                .as_deref()
                .is_some_and(is_bound_verification_signature_key);
        if resets_streak {
            usage.equivalent_failure_streak = 0;
            usage.equivalent_signature = None;
            tx.apply(&Effect::UpdateWorkUsage { usage })?;
        }
        return Ok(MechanicalSettle::Proven);
    }
    if resolution.any_negative {
        // Capture whether the latest observation is the triggering
        // required-check failure BEFORE minting the negative Assessment
        // observation, which would otherwise replace it as the last row.
        let latest_observation_is_required_check_failure = match current_target(tx, &work.id) {
            Ok(Some(target)) => tx
                .observations_for_work(&work.id)
                .map(|observations| {
                    observations.last().is_some_and(|o| {
                        matches!(
                            &o.fact,
                            ObservationFact::Check {
                                change,
                                head,
                                check_id,
                                conclusion: CheckConclusion::Failure,
                                ..
                            } if change == &target.change
                                && head == &target.head
                                && spec
                                    .payload
                                    .required_checks
                                    .iter()
                                    .any(|required| required == check_id)
                        )
                    })
                })
                .unwrap_or(false),
            _ => false,
        };
        let _ = mint_mechanical_assessment(
            tx,
            work,
            execution,
            &resolution,
            &artifact.produced,
            now_unix_seconds,
        )?;
        // #693: split the conclusive failures against the recorded
        // base-revision baseline — a failure the unmodified base
        // already exhibited is `pre_existing`, not introduced by the
        // produced change. When every failure is pre-existing the
        // pause names `invariant_base_degradation`; a partial split
        // keeps `invariant_violation` and names both sets. No
        // baseline row (or an adopted artifact with no base) leaves
        // the status-quo class and wording. The split's failure set
        // is exactly the item-bound evidence `any_negative` derived
        // from — a declared slot no Negative item owns never enters
        // it, so an unbound failing command can neither flip an
        // all-pre-existing verdict nor name a failure nobody bound.
        let results = tx.verification_results(&artifact.artifact_id)?;
        let negative_result_ids: BTreeSet<&str> = resolution
            .items
            .iter()
            .filter(|item| item.verdict == crate::observation::AssessmentVerdict::Negative)
            .flat_map(|item| {
                item.refs
                    .iter()
                    .filter_map(|r| r.id.strip_prefix("verification:"))
            })
            .collect();
        let failing: BTreeSet<String> = results
            .iter()
            .filter(|r| negative_result_ids.contains(r.id.as_str()))
            .map(|r| r.requirement.clone())
            .collect();
        let failing: Vec<String> = failing.into_iter().collect();
        let command_set_digest =
            crate::executor::verify_command_set_digest(&spec.payload.verification_argv)
                .unwrap_or_default();
        // Each failing requirement classifies against the baseline
        // recorded under *its own* pinned environment — the pins are
        // per slot because a partial re-drive can split an artifact's
        // results across environments, and a baseline measured under
        // a drifted or foreign environment never stands in.
        // Remote-placed artifacts verified under a remote boundary a
        // local baseline cannot describe; they keep the status-quo
        // read.
        let split = if artifact.remote_verify {
            None
        } else {
            let environment_keys: std::collections::HashMap<String, String> = tx
                .artifact_verify_envs(&artifact.artifact_id)?
                .into_iter()
                .map(|p| (p.requirement, p.environment_key))
                .collect();
            baseline_failure_split(
                tx,
                &work.binding.repository.to_string(),
                &artifact.base,
                &command_set_digest,
                &environment_keys,
                &failing,
            )?
        };
        let (classification, detail) = match split {
            Some(split)
                if !split.pre_existing.is_empty()
                    && split.introduced.is_empty()
                    && split.unclassified.is_empty() =>
            {
                (
                    "invariant_base_degradation",
                    format!(
                        "invariant item's bound verification recorded failures \
                         the unmodified base {} already exhibits — every \
                         failure is pre-existing, none introduced by the \
                         produced change: {}",
                        short_revision(&artifact.base),
                        split.pre_existing.join(", ")
                    ),
                )
            }
            Some(split) => {
                // Name each bucket honestly — an unmeasured or
                // degraded baseline leaves a requirement
                // unclassified, never "introduced".
                let mut sets = Vec::new();
                if !split.introduced.is_empty() {
                    sets.push(format!(
                        "introduced by change: {}",
                        split.introduced.join(", ")
                    ));
                }
                if !split.pre_existing.is_empty() {
                    sets.push(format!(
                        "pre-existing on base {}: {}",
                        short_revision(&artifact.base),
                        split.pre_existing.join(", ")
                    ));
                }
                if !split.unclassified.is_empty() {
                    sets.push(format!(
                        "unclassified — no baseline under the requirement's \
                         environment: {}",
                        split.unclassified.join(", ")
                    ));
                }
                if let Some(degraded) = &split.degraded {
                    sets.push(format!("baseline degraded: {degraded}"));
                }
                (
                    "invariant_violation",
                    format!(
                        "invariant item's bound verification recorded a failure — {}",
                        sets.join("; ")
                    ),
                )
            }
            _ => (
                "invariant_violation",
                "invariant item's bound verification recorded a failure".to_string(),
            ),
        };
        // #713: a bound verification failure on an artifact this
        // Execution produced is repairable by the next coding round —
        // the pause authorizes its own continuation instead of holding
        // for an operator Command. The already-scheduled `requeue`
        // intent fires on the next recovery pass and admits a `fix`
        // invocation — its origin is `review` when the current target's
        // latest sealed round carries a judgment with Fix dispositions,
        // else `prepublication` carrying the stored verify output
        // verbatim. The failure counts toward the same equivalent-
        // failure streak and `recovery.equivalent_failure_limit` as
        // required checks (#914): at the limit the pause becomes
        // `equivalent_failure` on the operator hold and no further Fix
        // requeue is admitted; below it the Work-wide
        // `recovery.max_fix_invocations` bound re-pauses on
        // `operator_decision` when the account is spent. Every other
        // class keeps the operator hold: an all-pre-existing failure
        // (`invariant_base_degradation` — the change is not the
        // defect), and an adopted-head artifact — the head is
        // externally produced and this Execution owns no producing
        // writer, so there is nothing a re-queued round could repair.
        if classification == "invariant_violation"
            && !artifact.artifact_id.starts_with(ADOPTED_ARTIFACT_PREFIX)
        {
            let evidence = negative_result_ids
                .iter()
                .copied()
                .collect::<Vec<_>>()
                .join(", ");
            // A conflict-repair Execution reaches this pause with the
            // episode's `conflict_repair` payload still recorded on
            // `input.input` — `trigger_conflict_repair` wrote it and no
            // later transition rewrites the field. The armed Fix
            // admission promotes that field verbatim
            // (`admit_queued_role`), so `conflict_origin` would bind
            // the pre-repair pair the produced commit already moved
            // past: the mint refuses `head_stale`, the refusal re-arms
            // `Fix`, and every resume re-issues the identical refusal.
            // The authorized continuation repairs the verification
            // failure, not the conflict — restore the spec-shaped
            // input the payload displaced so the mint binds the failed
            // evidence instead. The cleared row also stops witnessing
            // the episode for `conflict_episode_already_recorded`: a
            // re-delivered identical episode re-triggers
            // `trigger_conflict_repair` with a fresh pair rather than
            // deduping on this Execution — the episode was already
            // repaired, so re-repairing a still-conflicted pair is the
            // correct response to a fresh report.
            let mut execution = execution.clone();
            if execution.input.input.get("kind").and_then(|k| k.as_str()) == Some("conflict_repair")
            {
                execution.input.input = serde_json::json!({
                    "intent": spec.payload.intent,
                    "constraints": spec.payload.constraints,
                    "verification_argv": spec.payload.verification_argv,
                });
            }
            let mut negative_items: Vec<&str> = resolution
                .items
                .iter()
                .filter(|item| item.verdict == crate::observation::AssessmentVerdict::Negative)
                .map(|item| item.id.as_str())
                .collect();
            negative_items.sort_unstable();
            let mut verification_results: Vec<&str> = negative_result_ids.iter().copied().collect();
            verification_results.sort_unstable();
            let evidence_signature = serde_json::json!({
                "kind": "mechanical-invariant-violation",
                "artifact": artifact.artifact_id.as_str(),
                "verification_results": verification_results,
                "negative_items": negative_items,
            })
            .to_string();
            let failure_signature = bound_verification_failure_signature(
                &negative_items,
                &negative_result_ids,
                &results,
            );
            let identity_unknown = failure_signature.is_none();
            let failure_key = failure_signature
                .as_ref()
                .map(FailureSignature::canonical_key);
            let mut usage = tx
                .work_usage(&work.id)?
                .unwrap_or_else(|| WorkUsage::new(&work.id));
            let decisions = tx.recovery_decisions(&work.id)?;
            let already_equivalent = decisions.iter().any(|decision| {
                decision.classification == "equivalent_failure"
                    && decision.signature.as_deref() == Some(evidence_signature.as_str())
            });
            // The existing evidence signature also dedupes the streak
            // observation: one evidence set is counted once across
            // repeated passes, restarts, and replay (#914). The failure
            // signature itself stays separate from the recovery
            // decision signature.
            const COUNTED_MARKER: &str = EQUIVALENT_FAILURE_COUNTED_MARKER;
            const DEFERRED_MARKER: &str = EQUIVALENT_FAILURE_DEFERRED_MARKER;
            const UNKNOWN_MARKER: &str = EQUIVALENT_FAILURE_UNKNOWN_MARKER;
            let has_counted_decision = decisions.iter().any(|decision| {
                decision.signature.as_deref() == Some(evidence_signature.as_str())
                    && (decision.classification == "equivalent_failure"
                        || (decision.classification == "invariant_violation"
                            && decision.detail.contains(COUNTED_MARKER)))
            });
            let has_unknown_decision = decisions.iter().any(|decision| {
                decision.signature.as_deref() == Some(evidence_signature.as_str())
                    && decision.classification == "invariant_violation"
                    && decision.detail.contains(UNKNOWN_MARKER)
            });
            let has_unknown_deferred_decision = decisions.iter().any(|decision| {
                decision.signature.as_deref() == Some(evidence_signature.as_str())
                    && decision.classification == "invariant_violation"
                    && decision
                        .detail
                        .contains(EQUIVALENT_FAILURE_UNKNOWN_DEFERRED_MARKER)
            });
            let deferred_detail = decisions
                .iter()
                .find(|decision| {
                    decision.signature.as_deref() == Some(evidence_signature.as_str())
                        && decision.classification == "invariant_violation"
                        && decision.detail.contains(DEFERRED_MARKER)
                })
                .map(|decision| decision.detail.clone());
            let has_deferred_decision = deferred_detail.is_some();
            let deferred_was_counted = has_deferred_decision
                && failure_key.as_deref().is_some()
                && usage.equivalent_signature.as_deref() == failure_key.as_deref();
            let already_counted =
                has_counted_decision || deferred_was_counted || has_unknown_decision;
            let standing_required_streak =
                usage.equivalent_signature.as_deref().is_some_and(|key| {
                    !is_bound_verification_signature_key(key)
                        && (key.starts_with("checks:") || key.starts_with("checks-json:"))
                });
            // A bound result evaluated lazily in the same transaction as a
            // newer required-check failure (the latest observation is that
            // failure on the current head) must not overwrite the newer
            // required-check streak.
            let driven_by_newer_check_failure = standing_required_streak
                && check_failure_ingest
                && latest_observation_is_required_check_failure;
            if identity_unknown && (has_unknown_deferred_decision || driven_by_newer_check_failure)
            {
                // Older unknown-identity bound evidence must not overwrite a
                // newer required-check streak or replace its repair
                // continuation with an unknown-identity operator hold. The
                // durable unknown-deferred decision keeps this true across
                // later sweeps and restarts.
                return Ok(MechanicalSettle::Hold);
            }
            let deferred_now = !identity_unknown
                && standing_required_streak
                && (has_deferred_decision || driven_by_newer_check_failure);
            if !already_counted && !deferred_now {
                record_failure_observation(
                    &mut usage,
                    FailureObservation::from_optional(failure_signature),
                    work.policy.equivalent_failure_limit,
                );
                tx.apply(&Effect::UpdateWorkUsage {
                    usage: usage.clone(),
                })?;
            }
            let counted_now = already_counted || !deferred_now;
            let detail_marker = if has_deferred_decision || !counted_now {
                DEFERRED_MARKER
            } else {
                COUNTED_MARKER
            };
            // The limit decision belongs to this observation's failure
            // signature, never to another validation path that may have
            // since moved the shared usage row while this evidence was
            // already counted.
            let over = failure_key.as_deref().is_some_and(|key| {
                usage.equivalent_signature.as_deref() == Some(key)
                    && usage.equivalent_failure_streak >= work.policy.equivalent_failure_limit
            });
            if over {
                // The same bound-verification failure recurred to the
                // existing policy limit: stop the automatic repair loop
                // on the operator hold. The invariant verdict remains
                // negative and the gate stays closed; already-executed
                // fix budget accounting is untouched.
                pause_for_repair_continuation(
                    tx,
                    &execution,
                    "equivalent_failure",
                    &format!(
                        "{detail} — equivalent bound-verification failures reached \
                         the policy limit; automatic fix requeue suppressed"
                    ),
                    vec![RepairPrerequisite::OperatorDecision],
                    Some(RepairContinuation {
                        role: None,
                        decision_signature: Some(evidence_signature),
                        record_decision: !already_equivalent,
                        preserve_waiting: false,
                    }),
                    now_unix_seconds,
                )?;
            } else if identity_unknown {
                // Unclassifiable diagnostics never increment the streak
                // and never justify another automatic correction
                // (`docs/evidence-gates.md`): hold for classification or
                // human action instead of arming the next Fix. The
                // recovery decision signature is still deduped on replay.
                let record_decision =
                    !has_unknown_decision && !has_deferred_decision && !has_counted_decision;
                let pause_detail = deferred_detail.clone().unwrap_or_else(|| {
                    format!(
                        "{detail} — failure identity is unknown (unclassifiable \
                         verification diagnostics); automatic fix requeue withheld \
                         pending classification or operator action {UNKNOWN_MARKER}"
                    )
                });
                pause_for_repair_continuation(
                    tx,
                    &execution,
                    classification,
                    &pause_detail,
                    vec![RepairPrerequisite::OperatorDecision],
                    Some(RepairContinuation {
                        role: None,
                        decision_signature: Some(evidence_signature),
                        record_decision,
                        preserve_waiting: false,
                    }),
                    now_unix_seconds,
                )?;
            } else {
                // One durable decision per identical evidence set: a repeat
                // pass never appends a duplicate `invariant_violation`
                // ledger row. The operational continuation is still
                // re-armed when the Execution is not already paused under
                // it (a consumed requeue that reopened the lane, or a
                // preempted requeue): the pause helper is a no-op on an
                // already-paused row and de-dupes pending requeues, while
                // suppressing the decision row only. Re-arming admits the
                // next bounded Fix or reaches the `fix_budget_exhausted`
                // operator escalation described by the failure path,
                // instead of stranding a waiting lane with no recovery
                // intent and no operator hold. Returning `Violated` keeps
                // both publish and completion gates closed on this
                // evidence, and a newer produced artifact drives the next
                // evidence state.
                let record_decision = !has_deferred_decision && !has_counted_decision;
                let pause_detail = deferred_detail.clone().unwrap_or_else(|| {
                    format!(
                        "{detail} — automatic fix requeue authorized: artifact \
                         {}, failed verification results [{evidence}]; bound \
                         recovery.max_fix_invocations {detail_marker}",
                        artifact.artifact_id,
                    )
                });
                pause_for_repair_continuation(
                    tx,
                    &execution,
                    classification,
                    &pause_detail,
                    vec![RepairPrerequisite::AutomaticRequeue],
                    Some(RepairContinuation {
                        role: Some(InvocationRole::Fix),
                        decision_signature: Some(evidence_signature),
                        record_decision,
                        preserve_waiting: false,
                    }),
                    now_unix_seconds,
                )?;
            }
        } else {
            pause_for_repair(
                tx,
                execution,
                classification,
                &detail,
                vec![RepairPrerequisite::OperatorDecision],
                now_unix_seconds,
            )?;
        }
        if let Some(current) = tx.execution(&execution.id)?
            && current.state == ExecutionState::Stopping
        {
            settle_after_writer_gone(tx, config, &current, now_unix_seconds)?;
        }
        return Ok(MechanicalSettle::Violated);
    }
    // Conclusive negative outranks pending evidence; a pending item
    // outranks a sibling's nonpositive class — the pending requirement
    // may still resolve negative and reclaim precedence.
    if resolution.any_pending {
        return Ok(MechanicalSettle::Hold);
    }
    if let Some((class, item_id)) = &resolution.blocked {
        match class {
            // The means ran to exhaustion without proof — the honest
            // unproven terminal, same class #575 names for semantic
            // items a completed assessment cannot prove.
            RequirementLifecycle::Unproven => {
                fail_terminal(
                    tx,
                    execution,
                    "invariant_unproven",
                    &format!(
                        "mechanical proof exhausted; bound item {item_id} \
                         could not be proven within its verification bounds"
                    ),
                    now_unix_seconds,
                )?;
            }
            // The verification path exists but the environment or
            // custody it needs is broken — an operator repair class.
            RequirementLifecycle::Unavailable => {
                pause_for_repair(
                    tx,
                    execution,
                    "invariant_verification_unavailable",
                    &format!(
                        "bound item {item_id}'s verification is unavailable: \
                         environment or custody repair required"
                    ),
                    vec![RepairPrerequisite::OperatorDecision],
                    now_unix_seconds,
                )?;
            }
            // The verifier reported insufficient verification input or
            // target (typed exit contract exit 2) — repair-owed, never
            // an invariant violation or an unproven exhaustion.
            RequirementLifecycle::Insufficient => {
                pause_for_repair(
                    tx,
                    execution,
                    "invariant_verification_insufficient",
                    &format!(
                        "bound item {item_id}'s verifier reported insufficient \
                         verification input or target"
                    ),
                    vec![RepairPrerequisite::OperatorDecision],
                    now_unix_seconds,
                )?;
            }
            // The verifier reported its own infrastructure failure
            // (typed exit contract exit 3) — repair-owed, never a
            // certified negative for a check that could not judge.
            RequirementLifecycle::InfrastructureError => {
                pause_for_repair(
                    tx,
                    execution,
                    "invariant_verification_infrastructure_error",
                    &format!(
                        "bound item {item_id}'s verification infrastructure \
                         reported a failure (no invariant verdict)"
                    ),
                    vec![RepairPrerequisite::OperatorDecision],
                    now_unix_seconds,
                )?;
            }
            // Two terminal verdicts under one binding contradict —
            // neither may stand as positive evidence; an operator
            // resolves the contradiction (#602 Stage C, M11).
            RequirementLifecycle::Contested => {
                pause_for_repair(
                    tx,
                    execution,
                    "invariant_verification_conflict",
                    &format!(
                        "bound item {item_id}'s verification recorded \
                         conflicting terminal verdicts under one binding"
                    ),
                    vec![RepairPrerequisite::OperatorDecision],
                    now_unix_seconds,
                )?;
            }
            // No supported verification path exists (unrecorded
            // requirement index, empty argv slot) — explicit
            // unsupported, never a semantic fallback.
            RequirementLifecycle::Unsupported => {
                pause_for_repair(
                    tx,
                    execution,
                    "invariant_verification_unsupported",
                    &format!(
                        "bound item {item_id} has no supported verification \
                         path on the assessed artifact"
                    ),
                    vec![RepairPrerequisite::OperatorDecision],
                    now_unix_seconds,
                )?;
            }
            RequirementLifecycle::Pending => {
                return Ok(MechanicalSettle::Hold);
            }
        }
        if let Some(current) = tx.execution(&execution.id)?
            && current.state == ExecutionState::Stopping
        {
            settle_after_writer_gone(tx, config, &current, now_unix_seconds)?;
        }
        return Ok(MechanicalSettle::Nonpositive);
    }
    Ok(MechanicalSettle::Checker)
}

/// The invariant lane's advance-or-hold decision over `trailing`, the
/// invocations recorded after the producing one — or, for an adopted
/// Work with no producing writer yet, every recorded invocation, so the
/// adopted head itself is the check's subject (#382). `producing` is
/// the latest resolved producing Invocation when one exists — the
/// report's bound subject is classified against its produced revision.
/// Returns `true` when the lane's evidence is satisfied and the caller
/// may proceed to stage effects; `false` after the gate itself advanced
/// the Execution — minted a check request (`waiting → ready`) or paused
/// for an operator decision — and the caller must stop for this pass.
///
/// The report-class contract (#653): a `Done`+exit0 check is never
/// usable evidence on its own. Under a v2 dispatch its accepted
/// `WorkerReport` routes the disposition — `failure` is §6.1's
/// no-automatic-retry class and pauses the lane naming the closed
/// code; `invalid`/`absent`/`unavailable` are settled non-positive
/// evidence earning a bounded recheck — `invalid`/`absent` the same
/// per-subject bound a missing check gets, `unavailable` its own
/// Work-wide `recovery.unavailable_retries` account and its own
/// exhaustion cause (#456) — except the
/// `invalid` row sealed solely for `limit_exceeded` (#650's
/// undeliverable-collection wedge): the check's report exists but
/// could not be delivered under the bound, and a recheck re-runs the
/// same pass only to re-seal the same refusal, so the lane settles
/// `failed` naming the bound — the producing writer's identical row
/// resolves the same way (#670).
/// `success`/`negative` wait for the deferred bind unless the bound
/// subject is stale or pre-publication. A check with no report yet
/// waits on the collection. A v1 dispatch has no report surface and
/// keeps the legacy unbound-Assessment semantics.
fn invariant_lane_gate(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    work: &Work,
    execution: &Execution,
    producing: Option<&Invocation>,
    trailing: &[Invocation],
    now_unix_seconds: i64,
) -> Result<bool, StoreError> {
    // Mechanical settlement outranks every report class (#602): a
    // fully-proven set needs no checker at all, a bound `Fail` settles
    // the violation pause without waiting on an in-flight check, and
    // pending machine evidence holds every check mint — machine-owned
    // unresolved is never a reason for LLM re-evaluation (Stage B, D-1).
    let subject_is_newest = publish_subject_is_newest_producer(tx, work, producing)?;
    let hold = match mechanical_lane_settle(tx, config, work, execution, now_unix_seconds, false)? {
        MechanicalSettle::Proven => return Ok(subject_is_newest),
        MechanicalSettle::Violated | MechanicalSettle::Nonpositive => return Ok(false),
        MechanicalSettle::Hold => true,
        MechanicalSettle::Checker => false,
    };
    // A retryable or live verification run on the assessed artifact is
    // pending machine evidence even when no `proof:` item binds it —
    // the checker binds the artifact's `verification_argv` rows as
    // staged `verification_evidence`, so a terminal that pretends the
    // evidence is final loses real work to consumed transport time
    // (#738). Unlike `hold` it suppresses no mint — the check itself
    // is owed regardless — it outranks only the `invariant_unproven`
    // terminals, the same D-1 precedence pending bound evidence
    // carries.
    let evidence_pending = !hold && verification_evidence_pending(tx, work)?;
    let check = trailing
        .iter()
        .rev()
        .find(|i| i.role == InvocationRole::InvariantCheck);
    let checked = match check {
        Some(c) => c.state == InvocationState::Done && check_exited_zero(tx, &execution.id, c)?,
        None => false,
    };
    let v2 = match check {
        Some(c) => tx.worker_request_body(&c.request_id)?.is_some(),
        None => false,
    };
    // The accepted report routes the v2 lane's disposition before any
    // assessment is read: `Done`+exit0 alone never counts as `checked`.
    if checked && v2 {
        let check = check.expect("checked implies a recorded check");
        match check_report_classification(tx, &execution.id, check)? {
            None => return Ok(false),
            Some(ReportClassification::Failure { code }) => {
                pause_for_repair(
                    tx,
                    execution,
                    "invariant_check_failed",
                    &format!("invariant check report classified failure ({code})"),
                    vec![RepairPrerequisite::OperatorDecision],
                    now_unix_seconds,
                )?;
                if let Some(current) = tx.execution(&execution.id)?
                    && current.state == ExecutionState::Stopping
                {
                    settle_after_writer_gone(tx, config, &current, now_unix_seconds)?;
                }
                return Ok(false);
            }
            Some(ReportClassification::Invalid { reasons })
                if !reasons.is_empty() && reasons.iter().all(|r| r == "limit_exceeded") =>
            {
                // The refusal sealed under the check's immutable
                // binding is permanent — a recheck re-runs the same
                // pass only to re-seal the same refusal — so the lane
                // settles `failed` naming the bound rather than
                // pausing on evidence that can never arrive (#670).
                // The producing writer's identical row resolves the
                // same way through `terminal_report_outcome`.
                if defer_terminal_while_outstanding(
                    tx,
                    &work.id,
                    &execution.id,
                    "collection_limit_exceeded",
                )? {
                    return Ok(false);
                }
                fail_terminal(
                    tx,
                    execution,
                    "collection_limit_exceeded",
                    "invariant check report exceeded the deliverable bound; \
                     a bound change plus retry mints new limits",
                    now_unix_seconds,
                )?;
                return Ok(false);
            }
            Some(ReportClassification::Invalid { .. } | ReportClassification::Absent) => {
                if hold {
                    return Ok(false);
                }
                return recheck_invariant_lane(
                    tx,
                    config,
                    work,
                    execution,
                    producing,
                    trailing,
                    "invariant_check_unsatisfied",
                    "invariant check report rejected or absent",
                    now_unix_seconds,
                );
            }
            Some(ReportClassification::Unavailable) => {
                if hold {
                    return Ok(false);
                }
                return recheck_unavailable_lane(tx, config, work, execution, now_unix_seconds);
            }
            Some(classification) => {
                // `success`/`negative`/`unproven`: the bound subject
                // decides whether the deferred bind can land at all.
                let unjudged = unjudged_conclusive_evidence(tx, &work.id, check, v2)?;
                match check_subject(tx, work, &execution.id, producing, check)? {
                    CheckSubject::Stale => {
                        if hold {
                            return Ok(false);
                        }
                        return recheck_invariant_lane(
                            tx,
                            config,
                            work,
                            execution,
                            producing,
                            trailing,
                            "invariant_check_unsatisfied",
                            "invariant check judged a superseded revision",
                            now_unix_seconds,
                        );
                    }
                    CheckSubject::SupersededHead => {
                        if hold {
                            return Ok(false);
                        }
                        // The check judged the accepted head, but the
                        // publish would land a newer pending revision
                        // it never judged — the lane owes the pending
                        // subject its own bounded check (#660).
                        return recheck_invariant_lane(
                            tx,
                            config,
                            work,
                            execution,
                            producing,
                            trailing,
                            "invariant_check_unsatisfied",
                            "invariant check judged the head a pending revision superseded",
                            now_unix_seconds,
                        );
                    }
                    CheckSubject::PendingProduced => {
                        if hold {
                            return Ok(false);
                        }
                        let adjudication = check_report_ref_adjudication(tx, &execution.id, check)?;
                        if adjudication.as_ref().is_some_and(|a| a.unverifiable) {
                            return recheck_invariant_lane(
                                tx,
                                config,
                                work,
                                execution,
                                producing,
                                trailing,
                                "invariant_check_unsatisfied",
                                "invariant check report unverifiable: invariant item evidence refs do not resolve",
                                now_unix_seconds,
                            );
                        }
                        if unjudged {
                            return recheck_invariant_lane(
                                tx,
                                config,
                                work,
                                execution,
                                producing,
                                trailing,
                                "invariant_check_unsatisfied",
                                "invariant check did not settle",
                                now_unix_seconds,
                            );
                        }
                        if classification == ReportClassification::Success {
                            // Publication lands the checked revision as
                            // the head; the post-publish bound
                            // assessment decides completion. A newer
                            // Work-wide produced revision owns the
                            // publish subject instead.
                            return Ok(subject_is_newest);
                        }
                        if classification == ReportClassification::Unproven {
                            // Machine evidence the judgment lacked can
                            // still land — a terminal on "could not
                            // prove" waits for it (#738).
                            if evidence_pending {
                                return Ok(false);
                            }
                            // A completed-but-unproven verdict on the
                            // pending revision is settled evidence
                            // (#575): the publish it judged can never
                            // land, and a recheck re-judges the same
                            // bound revision — the same named terminal
                            // the post-publish path settles under.
                            fail_terminal(
                                tx,
                                execution,
                                "invariant_unproven",
                                "invariant check completed but unproven on the pending revision",
                                now_unix_seconds,
                            )?;
                            return Ok(false);
                        }
                        // A settled negative claim on the pending
                        // revision never authorizes the publish it
                        // already judged — unless every violated item
                        // the report enumerates was discharged by a
                        // recorded operator override scoped to this
                        // produced revision (#772). An unenumerable
                        // violation (a report predating item-level
                        // records) is fail-closed: it stays a pause.
                        // A `violates` claim citing no `refs` is
                        // adjudicated inconclusive at collection
                        // (#793): `inconclusive_ids` carries it, so the
                        // substantiated set is what the claims minus
                        // the unproven side leaves.
                        {
                            let produced = check_bound_produced(tx, check)?;
                            let (violated, inconclusive) = match &adjudication {
                                Some(adjudication) => (
                                    adjudication.violated_ids.clone(),
                                    adjudication.inconclusive_ids.clone(),
                                ),
                                None => (
                                    check_report_violated_ids(tx, &execution.id, check)?,
                                    check_inconclusive_ids(tx, &work.id, &execution.id, check)?,
                                ),
                            };
                            let inconclusive_set: BTreeSet<&str> =
                                inconclusive.iter().map(String::as_str).collect();
                            let violated_set: BTreeSet<&str> =
                                violated.iter().map(String::as_str).collect();
                            let substantiated: Vec<String> = violated
                                .iter()
                                .filter(|id| !inconclusive_set.contains(id.as_str()))
                                .cloned()
                                .collect();
                            let discharged = match &produced {
                                Some(p) => invariant_overrides_for(tx, work, p)?,
                                None => BTreeSet::new(),
                            };
                            let uncovered: Vec<String> = substantiated
                                .iter()
                                .filter(|id| !discharged.contains(*id))
                                .cloned()
                                .collect();
                            if !violated.is_empty() && uncovered.is_empty() {
                                // Every substantiated violated item is
                                // discharged — or there is none. What
                                // remains inconclusive splits two ways
                                // (#772 vs #793): a `violates` claim
                                // whose cited evidence refs did not
                                // resolve (#871) — or cites none
                                // (#793) — is unfalsifiable and always
                                // re-drives the bounded recheck, even
                                // when an honest `inconclusive` sibling
                                // also remains; bound exhaustion names
                                // the assessment disposition, never
                                // `invariant_violation` or
                                // `invariant_unproven`. Only when no
                                // unsubstantiated violation remains
                                // does an honest `inconclusive` member
                                // settle "could not prove" evidence on
                                // the pending revision.
                                let unsubstantiated_claims: Vec<String> = violated
                                    .iter()
                                    .filter(|id| inconclusive_set.contains(id.as_str()))
                                    .cloned()
                                    .collect();
                                if !unsubstantiated_claims.is_empty() {
                                    if evidence_pending {
                                        return Ok(false);
                                    }
                                    return recheck_invariant_lane(
                                        tx,
                                        config,
                                        work,
                                        execution,
                                        producing,
                                        trailing,
                                        "invariant_assessment_incomplete",
                                        &format!(
                                            "invariant check report classified negative with unsubstantiated claims; unsubstantiated items: {}",
                                            unsubstantiated_claims.join(", ")
                                        ),
                                        now_unix_seconds,
                                    );
                                }
                                let unproven_members: Vec<String> = inconclusive
                                    .iter()
                                    .filter(|id| !violated_set.contains(id.as_str()))
                                    .cloned()
                                    .collect();
                                if !unproven_members.is_empty() {
                                    if evidence_pending {
                                        return Ok(false);
                                    }
                                    fail_terminal(
                                        tx,
                                        execution,
                                        "invariant_unproven",
                                        &format!(
                                            "invariant check completed but unproven on the pending revision; inconclusive items: {}",
                                            unproven_members.join(", ")
                                        ),
                                        now_unix_seconds,
                                    )?;
                                    return Ok(false);
                                }
                                return Ok(subject_is_newest);
                            }
                            let detail = if uncovered.len() < substantiated.len() {
                                format!(
                                    "invariant check report classified negative — \
                                     still violated: {}",
                                    uncovered.join(", ")
                                )
                            } else {
                                "invariant check report classified negative".to_string()
                            };
                            pause_for_repair(
                                tx,
                                execution,
                                "invariant_violation",
                                &detail,
                                vec![RepairPrerequisite::OperatorDecision],
                                now_unix_seconds,
                            )?;
                        }
                        if let Some(current) = tx.execution(&execution.id)?
                            && current.state == ExecutionState::Stopping
                        {
                            settle_after_writer_gone(tx, config, &current, now_unix_seconds)?;
                        }
                        return Ok(false);
                    }
                    CheckSubject::CurrentHead => {
                        let adjudication = check_report_ref_adjudication(tx, &execution.id, check)?;
                        let unverifiable = adjudication.as_ref().is_some_and(|a| a.unverifiable);
                        let unsubstantiated = match &adjudication {
                            Some(a) if !a.unverifiable => {
                                let inconclusive: BTreeSet<&str> =
                                    a.inconclusive_ids.iter().map(String::as_str).collect();
                                let substantiated: Vec<&String> = a
                                    .violated_ids
                                    .iter()
                                    .filter(|id| !inconclusive.contains(id.as_str()))
                                    .collect();
                                let produced = check_bound_produced(tx, check)?;
                                let discharged = match &produced {
                                    Some(p) => invariant_overrides_for(tx, work, p)?,
                                    None => BTreeSet::new(),
                                };
                                let uncovered_any = substantiated
                                    .iter()
                                    .any(|id| !discharged.contains((*id).as_str()));
                                let unsubstantiated_claims = a
                                    .violated_ids
                                    .iter()
                                    .any(|id| inconclusive.contains(id.as_str()));
                                !uncovered_any && unsubstantiated_claims
                            }
                            _ => false,
                        };
                        if unverifiable || unsubstantiated {
                            if hold {
                                return Ok(false);
                            }
                            let (classification, detail) = if unverifiable {
                                (
                                    "invariant_check_unsatisfied",
                                    "invariant check report unverifiable: invariant item evidence refs do not resolve",
                                )
                            } else {
                                (
                                    "invariant_assessment_incomplete",
                                    "invariant check report classified negative with unsubstantiated claims",
                                )
                            };
                            return recheck_invariant_lane(
                                tx,
                                config,
                                work,
                                execution,
                                producing,
                                trailing,
                                classification,
                                detail,
                                now_unix_seconds,
                            );
                        }
                    }
                }
            }
        }
    }
    // A satisfied-but-inconclusive check is not terminal evidence
    // either: when a conclusive verification result exists that
    // the newest check's request never bound, the lane owes that
    // evidence a re-judged assessment — re-mint the check rather
    // than park the lane on the stale verdict (#469). An
    // assessment that declares itself incomplete is the same
    // shape (#515): the check honestly ran and answered "could
    // not evaluate", which the completion gate can never accept
    // — re-mint so a fresh pass can judge the evidence. The mint
    // is the same `waiting → ready` re-request `!checked` already
    // uses, budget-bounded through `accepts_invocation` like every
    // other Invocation.
    let bound_to = check.filter(|_| v2).map(|c| &c.id);
    let unjudged = match check {
        Some(c) => unjudged_conclusive_evidence(tx, &work.id, c, v2)?,
        None => false,
    };
    // A recorded violation is conclusive evidence, never the
    // `incomplete` shape: the binder records a `Negative` report
    // as `complete:false` too, so the verdict item — not the flag
    // — is what separates a settled violation from "could not
    // evaluate". The lane hands the settled negative to an
    // operator decision — the same hold an exhausted bound takes
    // — instead of spending the recheck bound re-judging a
    // verdict no recheck on the same revision can overturn.
    // Fresher unbound conclusive evidence still outranks it: the
    // lane owes that evidence a re-judged assessment first.
    // Routing the violation into a bounded Fix is a separate
    // follow-up.
    if !unjudged && assessment_records_violation(tx, work, bound_to)? {
        pause_for_repair(
            tx,
            execution,
            "invariant_violation",
            "invariant assessment recorded a violation",
            vec![RepairPrerequisite::OperatorDecision],
            now_unix_seconds,
        )?;
        // Every writer is already resolved (the gate at the top
        // of maybe_publish), so the recorded pause settles
        // immediately — the same writer-stop proof the
        // bound-exhaustion pause applies.
        if let Some(current) = tx.execution(&execution.id)?
            && current.state == ExecutionState::Stopping
        {
            settle_after_writer_gone(tx, config, &current, now_unix_seconds)?;
        }
        return Ok(false);
    }
    // A complete assessment that still carries `inconclusive` items
    // is settled evidence, not a hold (#575): the check finished its
    // full pass and honestly reported the items it cannot prove — the
    // completion gate can never accept them, and a recheck on the
    // same produced revision judges the same bound evidence. The lane
    // settles `failed` under a dedicated terminal code naming exactly
    // the unproven items, rather than passing the gate to publish and
    // then parking at `waiting` forever. Fresher unbound conclusive
    // evidence still outranks it: `unjudged` owes that evidence a
    // re-judged assessment first. And pending machine evidence
    // outranks the unproven read the same way it outranks every other
    // nonconclusive class (D-1): a `bound`/`prepared` run that spent
    // its staging window is retryable, so a settle it could still
    // contradict never terminals the Execution on consumed transport
    // time alone (#738).
    if !unjudged
        && !hold
        && let Some(unproven) = assessment_unproven_items(tx, work, bound_to)?
    {
        // Machine evidence the judgment lacked can still land — the
        // terminal waits for it, and so does the v1 publish the
        // suppressed terminal would otherwise fall through to (#738
        // review): the gate must not convert a held "could not prove"
        // into an authorized publish while the run is still owed.
        if evidence_pending {
            return Ok(false);
        }
        fail_terminal(
            tx,
            execution,
            "invariant_unproven",
            &format!(
                "invariant assessment complete but unproven; inconclusive items: {}",
                unproven.join(", ")
            ),
            now_unix_seconds,
        )?;
        return Ok(false);
    }
    // A discharged assessment still owing judgment is the same
    // incomplete shape (#793): the refs-empty claim an `Inconclusive`
    // item binds back to a `violates` claim is unsettled evidence —
    // the recheck owns it, never the satisfied gate's `waiting` park.
    let incomplete = assessment_incomplete(tx, work, bound_to)?
        || assessment_unsubstantiated_claims(tx, work, bound_to)?;
    if checked && !unjudged && !incomplete && !hold {
        if !v2 {
            // A v1 dispatch keeps its legacy semantics: `Done`+exit0
            // alone is `checked`, and publication/completion read the
            // unbound lane assessment separately.
            return Ok(true);
        }
        // A v2 check the gate passed reached here on `success` bound
        // to the current head: the pass is the bound positive
        // Assessment — `None` means the deferred bind still owes the
        // verdict, and the lane waits on the collection rather than
        // minting a recheck the bind may stale. A target the newest
        // produced revision superseded owes that revision its own
        // assessment; its displaced positive fact never opens the
        // publish gate (#915 shadow review).
        let Some(target) = lane_assessment_target(tx, work)? else {
            return Ok(false);
        };
        // Item-level satisfaction under operator override (#772): a
        // `Negative` verdict the operator discharged for this produced
        // revision counts satisfied — the same rule the completion
        // gate applies — so the released lane passes instead of
        // parking `waiting` forever.
        let discharged = invariant_overrides_for(tx, work, &target.head.object)?;
        let positive = lane_assessment(&tx.observations_for_work(&work.id)?, &target, bound_to)
            .is_some_and(|fact| match fact {
                ObservationFact::Assessment {
                    complete, items, ..
                } => assessment_items_satisfied(*complete, items, &discharged).is_some(),
                _ => false,
            });
        if positive {
            return Ok(true);
        }
        return Ok(false);
    }
    // The lane-bound stops an open-ended wedge: trailing
    // checks beyond the first are rechecks, and past the
    // limit the evidence path pauses for an operator decision
    // — the same hold an unsupported intent takes — instead
    // of minting checks forever.
    let (classification, detail) = if incomplete {
        (
            "invariant_assessment_incomplete",
            "invariant assessment still incomplete",
        )
    } else {
        (
            "invariant_check_unsatisfied",
            "invariant check did not settle",
        )
    };
    if hold {
        return Ok(false);
    }
    recheck_invariant_lane(
        tx,
        config,
        work,
        execution,
        producing,
        trailing,
        classification,
        detail,
        now_unix_seconds,
    )
}

/// Byte cap for the stage-2 `open_change_request` body (#702).
const MAX_CHANGE_REQUEST_BODY_BYTES: usize = 4000;
/// Per-section budgets keep the rendered body deterministic and bounded
/// below `MAX_CHANGE_REQUEST_BODY_BYTES` even before the fixed headings
/// and trailing work-id line.
const MAX_BODY_INTENT_BYTES: usize = 1200;
const MAX_BODY_SOURCES_BYTES: usize = 1000;
const MAX_BODY_VERIFICATION_BYTES: usize = 1000;
const MAX_BODY_CHECKS_BYTES: usize = 500;
/// Per-item byte cap for list entries (before section assembly).
const MAX_BODY_ITEM_BYTES: usize = 300;
/// Per-field character cap for source refs (repository, issue id,
/// revision, digest) and the work-id line.
const MAX_SOURCE_FIELD_CHARS: usize = 128;
/// Character cap for the derived change-request title (#702).
const MAX_CHANGE_REQUEST_TITLE_CHARS: usize = 70;

/// Truncate `s` to at most `max_bytes` UTF-8 bytes on a character
/// boundary, appending one `…` when anything was dropped. Returns
/// `(bounded, truncated)`.
fn truncate_body_bytes(s: &str, max_bytes: usize) -> (String, bool) {
    if s.len() <= max_bytes {
        return (s.to_string(), false);
    }
    let ellipsis = '…';
    let ellipsis_len = ellipsis.len_utf8();
    if max_bytes < ellipsis_len {
        return (String::new(), true);
    }
    let mut end = max_bytes - ellipsis_len;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    let mut out = s[..end].trim_end().to_string();
    out.push(ellipsis);
    (out, true)
}

/// Bound a single-line field to `max_chars` characters, ending with
/// `…` when truncated.
fn truncate_field_chars(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_string();
    }
    let mut out: String = s.chars().take(max_chars.saturating_sub(1)).collect();
    out.push('…');
    out
}

/// Flatten control characters so a field renders on one template line.
fn flatten_line_breaks(s: &str) -> String {
    s.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}

/// Render `text` as a CommonMark code span, choosing a backtick fence
/// longer than any backtick run in the text and padding when the text
/// starts or ends with a backtick.
fn markdown_code_span(text: &str) -> String {
    let mut longest_run = 0usize;
    let mut run = 0usize;
    for ch in text.chars() {
        if ch == '`' {
            run += 1;
            longest_run = longest_run.max(run);
        } else {
            run = 0;
        }
    }
    let fence = "`".repeat(longest_run + 1);
    let pad = if text.starts_with('`') || text.ends_with('`') {
        " "
    } else {
        ""
    };
    format!("{fence}{pad}{text}{pad}{fence}")
}

/// Strip trailing sentence punctuation and whitespace from a derived
/// title (#702: no trailing punctuation). A punctuation-only input
/// strips to empty rather than retaining the trailing punctuation.
fn trim_title_punctuation(s: &str) -> &str {
    s.trim_end_matches(|c: char| c.is_whitespace() || is_title_punctuation(c))
}

/// Bound an overlong title to `MAX_CHANGE_REQUEST_TITLE_CHARS`
/// characters: cut at the last whitespace within the first 70 chars
/// whose prefix survives punctuation trimming, else hard-cut at 70,
/// and append `…`. Returns empty when the first 70 chars are only
/// punctuation/whitespace.
fn bound_overlong_title(s: &str) -> String {
    let prefix: String = s.chars().take(MAX_CHANGE_REQUEST_TITLE_CHARS).collect();
    if let Some(index) = prefix.rfind(char::is_whitespace) {
        let word_cut = trim_title_punctuation(&prefix[..index]);
        if !word_cut.is_empty() {
            return format!("{word_cut}…");
        }
    }
    let hard_cut = trim_title_punctuation(&prefix);
    if !hard_cut.is_empty() {
        return format!("{hard_cut}…");
    }
    String::new()
}

/// Derive the stage-2 change-request title from the work intent's
/// first non-empty line (#702): collapse whitespace, trim trailing
/// punctuation, and when longer than 70 chars cut at the last
/// whitespace within the first 70 chars (hard cut at 70 when none
/// exists) and append `…`.
fn change_request_title(intent: &str) -> String {
    // Control characters that are not whitespace (ESC, NUL, BEL, …) would
    // survive `split_whitespace`; flatten and punctuation-trim each line
    // before deciding whether it is non-empty, so a line that collapses to
    // empty (control-only or punctuation-only) is skipped rather than
    // selected and then blanked (#702 review FIND-001, shadow review).
    let trimmed = intent
        .lines()
        .map(|line| {
            let collapsed = flatten_line_breaks(line.trim())
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ");
            trim_title_punctuation(&collapsed).to_string()
        })
        .find(|line| !line.is_empty())
        .unwrap_or_default();
    if trimmed.is_empty() {
        return String::new();
    }
    if trimmed.chars().count() <= MAX_CHANGE_REQUEST_TITLE_CHARS {
        return trimmed;
    }
    let bounded = bound_overlong_title(&trimmed);
    if !bounded.is_empty() {
        return bounded;
    }
    // Pathological: the first 70 chars are only punctuation/whitespace.
    // Skip that run and apply the same length bound to the remaining
    // text, including the ellipsis when the remainder still exceeds 70.
    let Some((start, _)) = trimmed
        .char_indices()
        .find(|(_, c)| !c.is_whitespace() && !is_title_punctuation(*c))
    else {
        return String::new();
    };
    let remainder = &trimmed[start..];
    if remainder.chars().count() <= MAX_CHANGE_REQUEST_TITLE_CHARS {
        return trim_title_punctuation(remainder).to_string();
    }
    bound_overlong_title(remainder)
}

/// Characters stripped from a derived title's end (#702: no trailing
/// punctuation).
fn is_title_punctuation(c: char) -> bool {
    matches!(
        c,
        '.' | ',' | ';' | ':' | '!' | '?' | '。' | '、' | '！' | '？' | '；' | '：'
    )
}

/// Render one source snapshot line: repository, display number/issue
/// id, recorded revision and content digest, each field bounded.
fn render_source_line(source: &SourceSnapshot) -> String {
    let repository = truncate_field_chars(
        flatten_line_breaks(&source.issue.repository.to_string()).trim(),
        MAX_SOURCE_FIELD_CHARS,
    );
    let issue_id = truncate_field_chars(
        flatten_line_breaks(source.issue.issue.as_str()).trim(),
        MAX_SOURCE_FIELD_CHARS,
    );
    let issue = match source.issue.display_number {
        Some(number) => format!("#{number} ({issue_id})"),
        None => issue_id,
    };
    let revision = truncate_field_chars(
        flatten_line_breaks(&source.source_revision).trim(),
        MAX_SOURCE_FIELD_CHARS,
    );
    let digest = truncate_field_chars(
        flatten_line_breaks(&source.content_digest).trim(),
        MAX_SOURCE_FIELD_CHARS,
    );
    let line = format!("- {repository} issue {issue} @ {revision} (digest {digest})");
    truncate_body_bytes(&line, MAX_BODY_ITEM_BYTES).0
}

/// Render one verification command argv as a single Markdown code
/// span line, bounded to `MAX_BODY_ITEM_BYTES` without ever cutting the
/// closing backtick fence.
fn render_verification_line(argv: &[String]) -> String {
    let command = argv
        .iter()
        .map(|arg| flatten_line_breaks(arg))
        .collect::<Vec<_>>()
        .join(" ");
    if command.trim().is_empty() {
        return "- (empty command)".to_string();
    }
    // Try the largest raw-command budget that renders a closed code
    // span within the per-item cap. Shrinking the content shrinks the
    // fence length too, so even a pathological backtick run converges to
    // a valid span instead of dropping the command or its closing fence.
    let ellipsis_bytes = '…'.len_utf8();
    for budget in (ellipsis_bytes..=MAX_BODY_ITEM_BYTES).rev() {
        let (bounded, _) = truncate_body_bytes(&command, budget);
        let line = format!("- {}", markdown_code_span(&bounded));
        if line.len() <= MAX_BODY_ITEM_BYTES {
            return line;
        }
    }
    // Budget `ellipsis_bytes` yields `…`, whose span always fits, so
    // this is unreachable; keep a valid non-empty span defensively.
    let first: String = command.chars().next().map(String::from).unwrap_or_default();
    format!("- {}", markdown_code_span(&first))
}

/// Render a list section within `max_bytes`, deterministically omitting
/// trailing items with an explicit truncation note. Items are expected
/// to be bounded to `MAX_BODY_ITEM_BYTES` already. A list whose items
/// all fit is rendered whole with no omission note.
fn render_bounded_list(items: &[String], max_bytes: usize, noun: &str) -> String {
    let note_for = |omitted: usize| format!("- … ({omitted} more {noun} omitted; list truncated)");
    let joined_len = |count: usize| -> usize {
        items[..count].iter().map(String::len).sum::<usize>() + count.saturating_sub(1)
    };
    if joined_len(items.len()) <= max_bytes {
        return items.join("\n");
    }
    // Largest prefix that fits together with the omission note for the
    // remaining items. Because the note shrinks as fewer items remain
    // omitted, the prefix length is found by shrinking from the full
    // list; this never reports an omission when every item would fit.
    let mut included = items.len();
    while included > 0 {
        let omitted = items.len() - included;
        let note = note_for(omitted);
        let prefix = joined_len(included);
        let needed = prefix + usize::from(included > 0) + note.len();
        if needed <= max_bytes {
            break;
        }
        included -= 1;
    }
    let omitted = items.len() - included;
    let mut out = items[..included].join("\n");
    let note = note_for(omitted);
    if !out.is_empty() {
        out.push('\n');
    }
    if out.len() + note.len() <= max_bytes {
        out.push_str(&note);
    } else {
        let room = max_bytes.saturating_sub(out.len());
        out.push_str(&truncate_body_bytes(&note, room).0);
    }
    out
}

/// Build the deterministic stage-2 change-request body from the
/// approved spec payload (#702): intent, source refs, verification
/// commands, required checks when non-empty, and a trailing work id
/// line. Only these public spec fields are rendered; the whole body is
/// bounded to `MAX_CHANGE_REQUEST_BODY_BYTES` with explicit truncation
/// notes.
fn change_request_body(work_id: &str, payload: &SpecPayload) -> String {
    let mut sections: Vec<String> = Vec::new();
    let (intent, intent_truncated) =
        truncate_body_bytes(payload.intent.trim(), MAX_BODY_INTENT_BYTES);
    let mut intent_section = format!("## Intent\n\n{intent}");
    if intent_truncated {
        intent_section.push_str("\n\n_(intent truncated)_");
    }
    sections.push(intent_section);
    if !payload.sources.is_empty() {
        let items: Vec<String> = payload.sources.iter().map(render_source_line).collect();
        sections.push(format!(
            "## Sources\n\n{}",
            render_bounded_list(&items, MAX_BODY_SOURCES_BYTES, "source reference(s)")
        ));
    }
    if !payload.verification_argv.is_empty() {
        let items: Vec<String> = payload
            .verification_argv
            .iter()
            .map(|argv| render_verification_line(argv))
            .collect();
        sections.push(format!(
            "## Verification\n\n{}",
            render_bounded_list(
                &items,
                MAX_BODY_VERIFICATION_BYTES,
                "verification command(s)"
            )
        ));
    }
    if !payload.required_checks.is_empty() {
        let items: Vec<String> = payload
            .required_checks
            .iter()
            .map(|check| {
                let line = format!("- {}", flatten_line_breaks(check).trim());
                truncate_body_bytes(&line, MAX_BODY_ITEM_BYTES).0
            })
            .collect();
        sections.push(format!(
            "## Required checks\n\n{}",
            render_bounded_list(&items, MAX_BODY_CHECKS_BYTES, "required check(s)")
        ));
    }
    let work_id = truncate_field_chars(flatten_line_breaks(work_id).trim(), MAX_SOURCE_FIELD_CHARS);
    let trailing = format!("\n\nwork: {work_id}");
    let mut body = sections.join("\n\n");
    if body.len() + trailing.len() > MAX_CHANGE_REQUEST_BODY_BYTES {
        let content_budget = MAX_CHANGE_REQUEST_BODY_BYTES.saturating_sub(trailing.len());
        body = truncate_body_bytes(&body, content_budget).0;
    }
    body.push_str(&trailing);
    debug_assert!(
        body.len() <= MAX_CHANGE_REQUEST_BODY_BYTES,
        "change request body exceeds bound: {} bytes",
        body.len()
    );
    body
}

/// Construct the stage-2 `open_change_request` action from the work id,
/// branch pair, and approved spec payload. Deterministic for an
/// identical spec so the action payload participates in `payload_digest`
/// without changing dedup/reconciliation semantics.
fn open_change_request_action(
    work_id: &str,
    source_branch: String,
    target_branch: String,
    payload: &SpecPayload,
) -> HostAction {
    HostAction::OpenChangeRequest {
        source_branch,
        target_branch,
        title: change_request_title(&payload.intent),
        body: change_request_body(work_id, payload),
    }
}

/// Once the producing Invocation's evidence is complete — and, when
/// the invariant lane is enabled, a completed invariant-check
/// Invocation recorded after it — record the next stage effect intent:
/// the outbox row exists before any host write is attempted. Stage
/// effects chain on each other's receipts: `push_ref` first, then
/// `open_change_request` once the ref is published.
fn maybe_publish(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    execution: &Execution,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    if execution.state != ExecutionState::Waiting {
        return Ok(());
    }
    let work = tx
        .work(&execution.work_id)?
        .ok_or_else(|| StoreError::Internal {
            detail: "execution without work".into(),
        })?;
    // Durable operator cancellation suppresses every automatic publish
    // path, including a legacy nonterminal Execution a v45 upgrade
    // left sitting under the cancelled Work (#910).
    if work.terminal_intent.is_some() {
        return Ok(());
    }
    // Adopted (review-only) Work never mints host-write intents:
    // provenance binds at creation and can't be promoted
    // (review-arming.md §9 — write-capable stage effects refuse under
    // adopted provenance).
    if work.provenance == WorkProvenance::Adopted {
        return Ok(());
    }
    let invocations = tx.invocations_for_execution(&execution.id)?;
    if invocations.iter().any(|i| i.state.is_unresolved_writer()) {
        return Ok(());
    }
    let spec = tx
        .spec(&work.id, Some(work.approved_spec))?
        .ok_or_else(|| StoreError::Internal {
            detail: "work without spec".into(),
        })?;
    let outstanding = crate::projection::outstanding_actions(tx, &execution.work_id)?;
    if !outstanding.is_empty() {
        return Ok(());
    }
    // A pending transport-retry intent owns the next failed-effect
    // re-issue: an unrelated drive of this chain can never outrun the
    // persisted backoff. The scheduled intent exists only while some
    // stage's latest effect is a definite failure, so the chain is
    // already blocked at that stage.
    let retry_pending = tx.recovery_intents()?.iter().any(|i| {
        i.execution_id.as_ref() == Some(&execution.id)
            && i.state == RecoveryIntentState::Pending
            && i.kind == "retry"
    });
    if retry_pending {
        return Ok(());
    }
    // The published artifact belongs to the latest producing
    // Invocation (coding/fix). A check or review Invocation never
    // re-publishes its own output as the produced revision.
    let Some(producing) = invocations
        .iter()
        .rposition(|i| matches!(i.role, InvocationRole::Coding | InvocationRole::Fix))
    else {
        // An adopted Work converges on the externally produced head:
        // with no producing Invocation yet there is nothing to
        // publish, but the invariant lane still owes its check —
        // minted against the adopted artifact through the same
        // `waiting → ready` request path (#382). The gate's verdict is
        // irrelevant here — there is no publication chain to fall
        // through to.
        if work.change_binding.is_some() {
            // Undispositioned findings reach the human gate ahead of
            // the check mint: the recorded judgment decides whether
            // the lane owes any further evidence at all, and a mint
            // that outran it would spend a bounded Invocation on a
            // target the judgment may stale (#574).
            if pause_for_undispositioned_findings(tx, config, execution, now_unix_seconds)? {
                return Ok(());
            }
            if spec.payload.lanes.invariant_check {
                invariant_lane_gate(
                    tx,
                    config,
                    &work,
                    execution,
                    None,
                    &invocations,
                    now_unix_seconds,
                )?;
            }
        }
        return Ok(());
    };
    let latest = &invocations[producing];
    if latest.state != InvocationState::Done {
        return Ok(());
    }
    // A produce whose evidence settled terminally empty can never name
    // a revision: every durable produce record ended `invalid` on the
    // `nothing_produced` verdict, so no later pass yields `Present`
    // publication evidence and the lane would hold on `waiting`
    // forever. Re-queue the same producing role through the ordinary
    // admission seam — the invocation and fix budgets bound the
    // re-drive and name the terminal or attention outcome when the
    // account is spent (#577). A wait the bounded-recovery policy
    // already owns is left to it: the durable artifact store may still
    // hold the bound copy, and exhaustion names
    // `artifact_recovery_exhausted` on its own bound (#577 names the
    // `waiting|reconciliation` wedge, not the recovery lane). The
    // target-observation wait is likewise its own bounded lane and must
    // not be displaced by an old empty-produce re-drive.
    if !matches!(
        execution.waiting_reason,
        Some(WaitingReason::ArtifactRecovery | WaitingReason::TargetObservation)
    ) && settled_empty_produce(tx, latest)?
    {
        // A terminal report keeps its own disposition — `failure`
        // settles `failed`, `unavailable` pauses for environment
        // repair — whatever the empty-produce verdict: this pass
        // runs ahead of `assess_completion` in the sweep, so the
        // requeue must consult the same gate or the outcome would
        // depend on which level-triggered pass observed the wedge
        // first (#641).
        if settle_terminal_report(tx, config, execution, latest, now_unix_seconds)? {
            return Ok(());
        }
        return requeue_empty_produce(tx, config, execution, &latest.role, now_unix_seconds);
    }
    let artifact_digests = artifact_digests(tx, &execution.id, latest)?;
    if artifact_digests.is_empty() {
        return Ok(());
    }
    // `push_ref` publishes the produced *commit*, so the revision must
    // be the one the durable handoff names — an artifact fact's
    // payload digest identifies bytes, never a git object, and a
    // remote ref can never target it. Only an invocation with no
    // handoff rows at all publishes the recorded digest token.
    let Some(produced_object) = produced_revision(tx, latest, &artifact_digests)? else {
        return Ok(());
    };
    // Undispositioned findings reach the human gate ahead of the
    // check mint on the producing lane too: a report or artifact fact
    // re-drives this pass, and a mint that outran the recorded
    // judgment would spend a bounded Invocation on a target the
    // judgment may stale (the adopted arm's #574 rule, same owner).
    if pause_for_undispositioned_findings(tx, config, execution, now_unix_seconds)? {
        return Ok(());
    }
    // Invariant lane: publication waits for the check's own durable
    // Invocation evidence — a `Done` invariant-check recorded after
    // the producing Invocation — never for an assessment fact alone.
    // `Done` alone only records that the process resolved: the check
    // must also carry a proven exit status of 0, so a failed or
    // unverifiable check exit is resolved-but-not-conforming evidence
    // and never opens the gate. A missing or superseded check
    // re-requests under the same Execution reservation
    // (`waiting → ready`); the attempt is budget-bounded like every
    // other Invocation.
    if spec.payload.lanes.invariant_check {
        let trailing = &invocations[producing + 1..];
        if !invariant_lane_gate(
            tx,
            config,
            &work,
            execution,
            Some(latest),
            trailing,
            now_unix_seconds,
        )? {
            return Ok(());
        }
    }
    let intents = tx.action_intents()?;
    let work_intents: Vec<&HostActionIntent> =
        intents.iter().filter(|i| i.work_id == work.id).collect();
    // Stage 1: push_ref. Produced revision = the produced commit the
    // acknowledged handoff names (or, with no handoff rows, the
    // recorded artifact token non-git worlds publish). An adopted
    // Work republishes on the change's own source branch — never the
    // namespaced `work/<install-id>/<id>` ref (#382, #470).
    let branch = mint_publish_branch(&*tx, &work, &work_intents)?;
    // The stage is satisfied only by an applied push that published the
    // *current* produced revision — a fix Invocation's new produced
    // commit re-arms the stage so the branch republishes.
    let push_applied = work_intents.iter().any(|i| {
        matches!(
            &i.action,
            HostAction::PushRef { produced, .. }
                if produced.object == produced_object
        ) && i.status == HostActionStatus::Applied
    });
    if !push_applied {
        // A definitely-failed latest attempt re-issues while the
        // transport account has retries left (the receipt handler pauses
        // when spent). Pending/unknown pushes are already caught by the
        // outstanding check above; an applied push for a stale produced
        // revision is exactly the republish case — fall through and
        // record a fresh intent. An unsupported push is terminal: its
        // receipt pauses the execution for an operator decision, and the
        // intent is never re-issued.
        if let Some(latest_push) = work_intents
            .iter()
            .rfind(|i| matches!(i.action, HostAction::PushRef { .. }))
        {
            match &latest_push.status {
                HostActionStatus::Failed { reason } => {
                    // An authorization/eligibility verdict is terminal:
                    // a re-issued push would be refused the same way —
                    // as is any other deterministic non-transport
                    // refusal, whose receipt records under its own
                    // class instead of the transport account (#455).
                    // The park is level-triggered here, not only at the
                    // receipt: the outbox drains pending intents in any
                    // Execution state, so the receipt can land while the
                    // Execution is parked or requeued — without this
                    // backstop the lane would sit `waiting` on a
                    // terminal verdict with no operator signal (#717
                    // review).
                    if is_authorization_verdict(reason) {
                        return pause_for_repair(
                            tx,
                            execution,
                            "effect_authorization_denied",
                            "the stage effect was denied or the actor was ineligible; \
                             human action required",
                            vec![RepairPrerequisite::OperatorDecision],
                            now_unix_seconds,
                        )
                        .map(|_| ());
                    }
                    if is_deterministic_refusal(reason) && !is_staleness_refusal(reason) {
                        return pause_for_repair(
                            tx,
                            execution,
                            "effect_refused",
                            "the stage effect was refused; an identical re-issue \
                             buys the same verdict — human action required",
                            vec![RepairPrerequisite::OperatorDecision],
                            now_unix_seconds,
                        )
                        .map(|_| ());
                    }
                    // A stale-position verdict skips the transport
                    // account entirely — the refusal's receipt never
                    // charged it — and re-issues immediately: the
                    // adapter recorded the remote's fresh position
                    // before the receipt, so the mint below binds
                    // observed truth (a deleted head resolves to
                    // `Absent`), never the stale `At` the refused
                    // intent carried.
                    if !is_staleness_refusal(reason) {
                        let usage = tx
                            .work_usage(&work.id)?
                            .unwrap_or_else(|| WorkUsage::new(&work.id));
                        if usage.transport_retries_used > work.policy.transport_max_retries {
                            return Ok(());
                        }
                    }
                }
                HostActionStatus::Unsupported { .. } => {
                    // Terminal like a deterministic refusal — level-
                    // triggered for the same off-`waiting` receipt case.
                    return pause_for_repair(
                        tx,
                        execution,
                        "unsupported_effect",
                        "the stage effect is outside the host's capability map; \
                         human action required",
                        vec![RepairPrerequisite::OperatorDecision],
                        now_unix_seconds,
                    )
                    .map(|_| ());
                }
                _ => {}
            }
        }
        return match mint_republish_push(
            tx,
            &work,
            &work_intents,
            &produced_object,
            execution,
            now_unix_seconds,
        )? {
            RepublishMint::Minted(_) | RepublishMint::Unauthorized => Ok(()),
            RepublishMint::ClaimConflict(existing) => {
                // The dispatch recheck's convention on the waiting
                // lane: the publish holds on the claim that blocks it,
                // diagnosable, instead of writing a ref no reservation
                // covers (#470).
                tx.apply(&Effect::RecordDeferral {
                    execution_id: execution.id.clone(),
                    reason: "resource_conflict".into(),
                    diagnostic: serde_json::to_string(&existing).unwrap_or_default(),
                })?;
                Ok(())
            }
        };
    }
    // An adopted Work's change request already exists — publication is
    // the pushed head on the source branch; no open stage is owed (#382).
    if work.change_binding.is_some() {
        return Ok(());
    }
    // Stage 2: open_change_request once the ref is published. The
    // applied receipt is durable history — never falsified — but
    // satisfaction re-derives from the bound change's live lifecycle
    // evidence: a `ChangeClosed` newer than the last live-head read
    // retires the stage so publication re-mints the open instead of
    // watching a dead change request forever (#578).
    if open_change_stage_live(tx, &work.id)? {
        return Ok(());
    }
    if work_intents.iter().any(|i| {
        matches!(i.action, HostAction::OpenChangeRequest { .. })
            && matches!(
                i.status,
                HostActionStatus::Pending | HostActionStatus::Unknown { .. }
            )
    }) {
        // A pending/unknown open intent is outstanding; wait for its
        // receipt. `retired` is a lifecycle tombstone, never an
        // outstanding attempt (#576) — and an applied open whose bound
        // change closed is retired history the check above already
        // ruled out, so neither blocks the re-mint (#578).
        return Ok(());
    }
    if work_intents.iter().any(|i| {
        matches!(i.action, HostAction::OpenChangeRequest { .. })
            && matches!(i.status, HostActionStatus::Unsupported { .. })
    }) {
        // An unsupported open is terminal — level-triggered like the
        // push arm above, since the unsupported receipt can also land
        // while the Execution is parked or requeued.
        return pause_for_repair(
            tx,
            execution,
            "unsupported_effect",
            "the stage effect is outside the host's capability map; \
             human action required",
            vec![RepairPrerequisite::OperatorDecision],
            now_unix_seconds,
        )
        .map(|_| ());
    }
    if let Some(latest_open) = work_intents
        .iter()
        .rfind(|i| matches!(i.action, HostAction::OpenChangeRequest { .. }))
        && let HostActionStatus::Failed { reason } = &latest_open.status
    {
        // Authorization and deterministic refusals are terminal for the
        // open too: the receipt records under its own class and an
        // identical re-mint buys the same refusal. Transport failures
        // own a persisted backoff — the pending-intent gate above
        // already defers to it — and re-issue here once it fires. The
        // terminal park is level-triggered for the same off-`waiting`
        // receipt case as the push arm.
        if is_authorization_verdict(reason) {
            return pause_for_repair(
                tx,
                execution,
                "effect_authorization_denied",
                "the stage effect was denied or the actor was ineligible; \
                 human action required",
                vec![RepairPrerequisite::OperatorDecision],
                now_unix_seconds,
            )
            .map(|_| ());
        }
        if is_deterministic_refusal(reason) {
            return pause_for_repair(
                tx,
                execution,
                "effect_refused",
                "the stage effect was refused; an identical re-issue \
                 buys the same verdict — human action required",
                vec![RepairPrerequisite::OperatorDecision],
                now_unix_seconds,
            )
            .map(|_| ());
        }
    }
    record_intent(
        tx,
        &work,
        ActorRole::Publication,
        open_change_request_action(&work.id.0, branch, "main".into(), &spec.payload),
        execution,
    )
    .map(|_| ())
}

/// Record one stage effect intent. The capability guard runs here — an
/// effect is only authorized when the latest capability report holds
/// the required capability; missing, denied, or unknown reports record
/// nothing and the Execution keeps waiting. Returns the recorded
/// intent's action id, or `None` when the capability gate refused.
pub(crate) fn record_intent(
    tx: &mut dyn TxView,
    work: &Work,
    role: ActorRole,
    action: HostAction,
    execution: &Execution,
) -> Result<Option<String>, StoreError> {
    if work.terminal_intent.is_some() {
        return Ok(None);
    }
    let capability = action_capability(&action);
    if !capability_held(tx, &work.binding.repository.host, &capability)? {
        // The capability is unconfirmed or denied: the effect is not
        // authorized. Keep waiting for a report (or a repair decision);
        // never record an unauthorized intent.
        return Ok(None);
    }
    let clears_deferral = matches!(
        &action,
        HostAction::PushRef { .. } | HostAction::OpenChangeRequest { .. }
    );
    let actor = work
        .binding
        .actor_for(role)
        .ok_or_else(|| StoreError::Internal {
            detail: format!("binding has no actor for role {}", role.name()),
        })?
        .clone();
    let payload = serde_json::to_value(&action).unwrap_or_default();
    let seq = tx.alloc_seq()?;
    let action_id = new_id("act");
    tx.apply(&Effect::InsertHostActionIntent {
        intent: HostActionIntent {
            action_id: action_id.clone(),
            work_id: work.id.clone(),
            host: work.binding.repository.host.clone(),
            repository: work.binding.repository.clone(),
            role,
            actor,
            action,
            payload_digest: sha256_hex("intent-v1", &canonical_json(&payload)),
            status: HostActionStatus::Pending,
            authenticated_actor: None,
            effects: vec![],
            created_seq: seq,
        },
    })?;
    if execution.waiting_reason != Some(WaitingReason::TargetObservation)
        && execution.paused_waiting_reason != Some(WaitingReason::TargetObservation)
    {
        let mut next = execution.clone();
        next.waiting_reason = Some(WaitingReason::HostWrite);
        tx.apply(&Effect::UpdateExecution {
            execution: next,
            expected_state: execution.state.clone(),
        })?;
    }
    // Recording a publish-stage intent supersedes only the resolved
    // waiting-lane `resource_conflict` diagnostic an earlier
    // conflict/backoff pass left on the Execution (#470 review).
    // Signal/comment/publication intents and unrelated queue or
    // target-observation diagnostics are never erased while their
    // condition is unresolved.
    if clears_deferral {
        clear_resource_conflict_deferral(tx, execution)?;
    }
    Ok(Some(action_id))
}

/// The republish mint's outcome: the recorded intent's action id, or
/// why no intent recorded.
enum RepublishMint {
    /// `push_ref` was authorized — the intent is recorded.
    Minted(String),
    /// The capability report does not authorize `push_ref`.
    Unauthorized,
    /// A live reservation this Execution does not own claims the
    /// minted ref — no intent recorded and no held claim moved, so the
    /// reservation still covers the ref actually written (#470).
    ClaimConflict(ResourceReservation),
}

/// Mint the republish `push_ref` intent for `produced_object` — the
/// stage-1 mechanics the publish chain drives: the branch is the
/// adopted binding's source branch or `work/<install-id>/<id>` (#470),
/// and the guard's expected prior is the freshest remote position
/// observed for it. The capability gate runs before any reservation
/// mutation, so a refused mint records nothing and leaves every claim
/// untouched (no insert, retarget, or delete); a live reservation the
/// Execution does not own on the minted ref also holds the mint — no
/// intent records and no held claim moves (#470).
fn mint_republish_push(
    tx: &mut dyn TxView,
    work: &Work,
    work_intents: &[&HostActionIntent],
    produced_object: &str,
    execution: &Execution,
    now_unix_seconds: i64,
) -> Result<RepublishMint, StoreError> {
    let branch = mint_publish_branch(&*tx, work, work_intents)?;
    // A live foreign claim holds the mint as the queued deferral the
    // dispatch recheck applies — checked read-only before the
    // capability gate so the conflict priority is unchanged and no
    // reservation moves on either refused path (#470).
    if let Some(existing) =
        minted_claim_conflict(tx, work, &execution.id, &branch, now_unix_seconds)?
    {
        return Ok(RepublishMint::ClaimConflict(existing));
    }
    // The retarget accompanies the recorded republish intent, never a
    // capability-refused or terminal-Work mint: a queued Execution
    // parking on the Capability prerequisite — or a Work whose terminal
    // intent refuses the intent — must not acquire (or move/delete) a
    // reservation without an admitted intent (#470). The resolved
    // `resource_conflict` deferral clears only once `record_intent`
    // commits the intent below.
    if work.terminal_intent.is_some() {
        return Ok(RepublishMint::Unauthorized);
    }
    if !capability_held(tx, &work.binding.repository.host, &HostCapability::PushRef)? {
        return Ok(RepublishMint::Unauthorized);
    }
    if let PublishClaim::Conflict(existing) =
        retarget_publish_reservation(tx, work, execution, &branch, now_unix_seconds)?
    {
        return Ok(RepublishMint::ClaimConflict(existing));
    }
    let produced =
        CommitRevision::new(work.binding.repository.clone(), produced_object.to_string())
            .map_err(|e| StoreError::Internal { detail: e })?;
    // The guard's expected prior is the freshest remote position
    // this installation observed for the branch, ordered by
    // (observed_unix_seconds, index) — the same ordering
    // `current_target` applies to the same facts. A delayed older
    // `BranchState` delivered after a newer applied read-back never
    // moves the position backward; an explicit absent re-arms
    // create, and a first publish expects an absent ref.
    enum BranchPosition {
        Unknown,
        Absent,
        At(CommitRevision),
    }
    let applied_pushes: std::collections::BTreeSet<&str> = work_intents
        .iter()
        .filter(|i| i.status == HostActionStatus::Applied)
        .map(|i| i.action_id.as_str())
        .collect();
    let mut latest: Option<(i64, usize, BranchPosition)> = None;
    for (index, o) in tx.observations_for_work(&work.id)?.iter().enumerate() {
        let candidate = match &o.fact {
            ObservationFact::BranchState {
                repository,
                branch: state_branch,
                state,
            } if state_branch == &branch && repository == &work.binding.repository => {
                Some(match state {
                    BranchState::At { revision } => BranchPosition::At(revision.clone()),
                    BranchState::Absent => BranchPosition::Absent,
                })
            }
            ObservationFact::HostActionResult {
                action_id,
                status: HostActionStatus::Applied,
                effects,
                ..
            } if applied_pushes.contains(action_id.as_str()) => effects.iter().find_map(|e| {
                if let NormalizedEffectFact::RefPublished {
                    repository,
                    branch: ref_branch,
                    observed,
                    ..
                } = e
                    && ref_branch == &branch
                    && repository == &work.binding.repository
                {
                    Some(BranchPosition::At(observed.clone()))
                } else {
                    None
                }
            }),
            _ => None,
        };
        if let Some(candidate) = candidate
            && latest
                .as_ref()
                .is_none_or(|(t, i, _)| (*t, *i) < (o.observed_unix_seconds, index))
        {
            latest = Some((o.observed_unix_seconds, index, candidate));
        }
    }
    let position = latest.map(|(_, _, p)| p).unwrap_or(BranchPosition::Unknown);
    let expected_prior = match position {
        BranchPosition::At(revision) => Some(revision),
        BranchPosition::Absent | BranchPosition::Unknown => None,
    };
    Ok(
        match record_intent(
            tx,
            work,
            ActorRole::Publication,
            HostAction::PushRef {
                branch,
                produced,
                expected_prior,
            },
            execution,
        )? {
            Some(action_id) => RepublishMint::Minted(action_id),
            None => RepublishMint::Unauthorized,
        },
    )
}

/// The revision `push_ref` must publish for `invocation`: the produced
/// commit the newest acknowledged handoff names, or — for a v1
/// invocation that can never grow a handoff row — the first recorded
/// artifact digest (the only produced identity non-git artifact
/// worlds carry). `None` when handoff rows exist but none is
/// acknowledged yet, and `None` while a v2 invocation has no rows at
/// all: the row is written by the handoff drive after the exit fact
/// lands, so an empty row set at that moment means pending, never
/// absent — falling back would publish the payload digest (a byte
/// hash, not a git object) as the produced commit. The
/// acknowledgement's claim check re-drives this stage once the row
/// is durable.
fn produced_revision(
    tx: &dyn ReadView,
    invocation: &Invocation,
    artifact_digests: &[String],
) -> Result<Option<String>, StoreError> {
    let mut rows = false;
    let mut newest: Option<ArtifactHandoff> = None;
    for required in &invocation.required_artifacts {
        let artifact_id = format!("{}/{}", invocation.id.0, required.kind);
        let Some(row) = tx.artifact_handoff(&artifact_id)? else {
            continue;
        };
        rows = true;
        if row.state == HandoffState::Acknowledged
            && row.produced.is_some()
            && newest
                .as_ref()
                .is_none_or(|b: &ArtifactHandoff| row.recorded_seq > b.recorded_seq)
        {
            newest = Some(row);
        }
    }
    Ok(match (rows, newest) {
        (true, Some(row)) => row.produced,
        // Handoff rows exist but none is acknowledged: wait for the
        // sweep's claim check to re-drive publication.
        (true, None) => None,
        // A v2 invocation always grows a handoff row after the exit
        // fact — no rows yet is the pending window between finish and
        // the handoff drive, not a non-git world. Only a legacy v1
        // dispatch (no request body row) publishes the recorded
        // digest token.
        (false, _) if tx.worker_request_body(&invocation.request_id)?.is_some() => None,
        (false, _) => artifact_digests.first().cloned(),
    })
}

/// The latest `Artifact` fact `invocation` recorded for `kind`, if
/// any — the single latest-fact-per-kind selection every artifact
/// gate shares, ordered by `(observed_unix_seconds, index)` so the
/// required-set check and the collision check can never drift apart
/// on what the Invocation's current evidence is.
fn latest_artifact_fact<'o>(
    observations: &'o [Observation],
    invocation: &Invocation,
    kind: &str,
) -> Option<&'o ArtifactFact> {
    let mut latest: Option<(i64, usize, &'o ArtifactFact)> = None;
    for (index, o) in observations.iter().enumerate() {
        if let ObservationFact::Artifact {
            invocation_id,
            required_artifact,
            state,
        } = &o.fact
            && invocation_id == &invocation.id
            && required_artifact == kind
        {
            let replace = latest.is_none_or(|(t, i, _)| (t, i) < (o.observed_unix_seconds, index));
            if replace {
                latest = Some((o.observed_unix_seconds, index, state));
            }
        }
    }
    latest.map(|(_, _, fact)| fact)
}

/// The digests of `Present` artifacts covering every required artifact
/// of the invocation; empty when the set is not yet complete and valid.
/// A `Present` fact with a missing or mismatched digest is invalid and
/// never completes the set.
fn artifact_digests(
    tx: &dyn ReadView,
    execution_id: &ExecutionId,
    invocation: &Invocation,
) -> Result<Vec<String>, StoreError> {
    let observations = tx.observations_for_execution(execution_id)?;
    let mut digests = Vec::new();
    for required in &invocation.required_artifacts {
        match latest_artifact_fact(&observations, invocation, &required.kind) {
            Some(ArtifactFact::Present { digest })
                if !digest.is_empty()
                    && required
                        .expected_digest
                        .as_ref()
                        .is_none_or(|expected| expected == digest) =>
            {
                digests.push(digest.clone())
            }
            _ => return Ok(vec![]),
        }
    }
    Ok(digests)
}

/// The check's positive process evidence: its Invocation resolved
/// `Done` on a proven exit status of 0. `Done` alone records only
/// that the process stopped — a failed, signaled, or status-unproven
/// check exit is resolved-but-not-conforming and never counts.
fn check_exited_zero(
    tx: &dyn ReadView,
    execution_id: &ExecutionId,
    invocation: &Invocation,
) -> Result<bool, StoreError> {
    Ok(tx
        .observations_for_execution(execution_id)?
        .iter()
        .any(|o| match &o.fact {
            ObservationFact::ProcessState {
                invocation_id,
                state: ProcessStateFact::Exited,
                exit_code,
                ..
            } => invocation_id == &invocation.id && exit_code == &Some(0),
            _ => false,
        }))
}

/// The producing Invocation's artifact collision, if any: a required
/// artifact kind whose latest recorded fact under that Invocation is
/// `Unfulfillable`. The refusal binds to the Invocation that recorded
/// it — a collision under a superseded Invocation is stale evidence,
/// and within the producing Invocation a later `Present`/`Missing`
/// fact for the same kind supersedes an earlier refusal. A kind whose
/// current evidence is `Unfulfillable` can never become `Present`
/// under this Invocation, so it must fail the request instead of
/// entering bounded artifact recovery.
fn unfulfillable_artifact(
    tx: &dyn ReadView,
    execution_id: &ExecutionId,
    invocation: &Invocation,
) -> Result<Option<String>, StoreError> {
    let observations = tx.observations_for_execution(execution_id)?;
    for required in &invocation.required_artifacts {
        if let Some(ArtifactFact::Unfulfillable { reason }) =
            latest_artifact_fact(&observations, invocation, &required.kind)
        {
            return Ok(Some(reason.clone()));
        }
    }
    Ok(None)
}

/// The Execution disposition one terminal report classification maps
/// to under the protocol's failure mapping
/// (`docs/worker-protocol.md` §failure mapping).
enum TerminalReport {
    /// `failure`: permanent for this task — the Execution settles
    /// `failed` under this terminal code and detail.
    Failure { code: &'static str, detail: String },
    /// `unavailable`: environment repair — the Execution pauses with
    /// an operator prerequisite under this recovery classification
    /// and detail.
    RepairPause {
        classification: &'static str,
        detail: String,
    },
}

/// The producing Invocation's terminal report outcome, if the accepted
/// `WorkerReport` fact under its identity classified `failure` or
/// `unavailable` — the report contract's two classes that authorize no
/// automatic outer retry (v0.3 §6.1). A `failure` settles the
/// Execution `failed` with the closed report code retained for
/// diagnosis; `unavailable` covers only environment-repair conditions
/// (`auth_unavailable`, `provider_unavailable`,
/// `missing_required_input` — the closed §6.2 set), so it pauses with
/// a repair prerequisite after the writer's stop proof, never a dead
/// Execution. The detail names only the closed classification code,
/// never worker-writable prose. The first recorded fact for the
/// Invocation is the accepted evidence (a later differing emit is a
/// `WorkerReportConflict`, never an overwrite), and every other
/// classification (`success`/`negative`/`invalid`/`absent`) is the
/// lane's own evidence question, so it returns `None` — except the
/// permanent collection refusal (#670): a durable `invalid` row
/// sealed solely for `limit_exceeded` means the produced collection
/// exists but can never be delivered under the request's sealed
/// binding. Every seal path tombstones durable state the operator
/// cannot repair in place — the only recovery is a bound change plus
/// a formal retry that mints a new request — so the Execution
/// settles `failed(collection_limit_exceeded)` rather than parking
/// `waiting|reconciliation` on a capacity slot it can never fill. A
/// mixed-reason `invalid` is not this class: a second refusal reason
/// is its own evidence question and keeps the no-disposition wait.
fn terminal_report_outcome(
    tx: &dyn ReadView,
    execution_id: &ExecutionId,
    invocation: &Invocation,
) -> Result<Option<TerminalReport>, StoreError> {
    for observation in tx.observations_for_execution(execution_id)? {
        if let ObservationFact::WorkerReport {
            invocation_id,
            classification,
            ..
        } = &observation.fact
            && invocation_id == &invocation.id
        {
            return Ok(match classification {
                // `commit_screen_refused` is orchestrator-retryable by
                // contract (#780 / coding-worker #560): the custody
                // screen refused the staged diff, so the produce is
                // terminally empty and #577's bounded requeue — never
                // this settle — owns the retry under the invocation and
                // fix budgets. Returning `None` keeps the report the
                // lane's own evidence question; a refused report over a
                // produce that somehow landed artifacts keeps its
                // ordinary reading either way.
                ReportClassification::Failure { code } if code == "commit_screen_refused" => None,
                ReportClassification::Failure { code } => Some(TerminalReport::Failure {
                    code: "worker_report_failure",
                    detail: format!("worker report classified failure ({code})"),
                }),
                ReportClassification::Unavailable => Some(TerminalReport::RepairPause {
                    classification: "worker_report_unavailable",
                    detail: "worker report classified unavailable; environment repair required"
                        .to_string(),
                }),
                // A collection refusal sealed solely for
                // `limit_exceeded` is permanent under the request's
                // sealed binding: every seal path tombstones durable
                // state the operator cannot repair in place — the only
                // recovery is a bound change plus a formal retry that
                // mints a new request. It settles `failed` naming the
                // bound rather than parking on the runtime bound
                // (#670). A mixed-reason Invalid is not this class: a
                // second refusal reason is its own evidence question
                // and keeps the existing no-disposition wait.
                ReportClassification::Invalid { reasons }
                    if !reasons.is_empty() && reasons.iter().all(|r| r == "limit_exceeded") =>
                {
                    Some(TerminalReport::Failure {
                        code: "collection_limit_exceeded",
                        detail: "produced collection exceeded the deliverable \
                                 bound; a bound change plus retry mints new limits"
                            .to_string(),
                    })
                }
                _ => None,
            });
        }
    }
    Ok(None)
}

/// Apply the producing writer's accepted terminal report disposition
/// over the produce-pending parks — `waiting|reconciliation` and the
/// bounded artifact-recovery wait a `missing`/debris verdict enters:
/// `failure` settles `failed` (any delivery-bound intent drains
/// first, never landing under an already-recorded failure), and
/// `unavailable` pauses for environment repair with an operator
/// prerequisite over the already resolved writer's stop proof.
/// `assess_completion` and `maybe_publish` both consult this helper
/// so the same world state earns the same disposition whichever
/// level-triggered pass observes the wedge first (#641) — the sweep
/// runs `maybe_publish` ahead of `assess_completion`, so the
/// empty-produce requeue must never outrun the report's own verdict.
/// Returns `true` when the Execution's outcome was decided — a
/// deferral included, since the outstanding intent still owns the
/// wait.
/// A `Done` review Invocation whose accepted `WorkerReport`
/// classified `Invalid` solely for `limit_exceeded` — the durable
/// permanent collection refusal every lane settles `failed` under
/// (#670). The newest review Invocation bound to the target the lane
/// currently owes decides: a refusal recorded under a superseded
/// attempt — or under a superseded head — is stale fact for the
/// current obligation, never the current lane's verdict. A
/// mixed-reason `Invalid` is not this class — a second refusal
/// reason is its own evidence question.
fn review_limit_exceeded(
    tx: &dyn ReadView,
    execution_id: &ExecutionId,
    invocations: &[Invocation],
    target: &DiffTarget,
) -> Result<bool, StoreError> {
    let Some(review) = newest_bound_review(tx, invocations, target)? else {
        return Ok(false);
    };
    Ok(matches!(
        check_report_classification(tx, execution_id, review)?,
        Some(ReportClassification::Invalid { ref reasons })
            if !reasons.is_empty() && reasons.iter().all(|r| r == "limit_exceeded")
    ))
}

/// The review lane's completion rule for one target: the current
/// sealed complete round has zero occurrences, or every occurrence
/// is dispositioned accept/dismiss in a judgment on that round.
fn review_lane_satisfied(
    tx: &dyn ReadView,
    work_id: &WorkId,
    target: &DiffTarget,
) -> Result<bool, StoreError> {
    let Some(round) = latest_round_for_target(tx, work_id, target)? else {
        return Ok(false);
    };
    if round.completeness != "complete" {
        return Ok(false);
    }
    let occurrences = tx.occurrences(&round.id)?;
    Ok(occurrences.is_empty()
        || tx.judgment_for_round(&round.id)?.is_some_and(|judgment| {
            judgment
                .decisions
                .iter()
                .all(|d| matches!(d.choice, FindingChoice::Accept | FindingChoice::Dismiss))
        }))
}

/// The #320 reviewer/judge failure taxonomy (`docs/halt-recovery-policy.md`
/// §6): the recovery action a failed Review Invocation earns, derived
/// from its durable `WorkerReport` classification plus the envelope's
/// own `reason_code` — the fact keeps the code exactly so
/// `auth_unavailable` and `provider_unavailable` no longer collapse
/// into one flattened `Unavailable`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReviewFailureClass {
    /// Crash or provider outage — a bounded retry under the Work-wide
    /// `recovery.unavailable_retries` account buys a fresh attempt;
    /// exhaustion parks for an operator decision.
    Transient,
    /// Authentication/credential failure — a bounded retry buys the
    /// same verdict until the credential is renewed (#319), so the
    /// Execution parks scoped to the review.
    Credential,
    /// Deterministic provider/worker verdict — an identical re-issue
    /// buys the same refusal, so the Execution parks rather than
    /// spending retry budget or settling a generic failure.
    NonRetryableProvider,
    // The taxonomy's fourth class — a permission/capability denial —
    // has no `WorkerReport` encoding: the §6.2 reason set is closed
    // and the worker cannot express it. Permission denials surface on
    // the host-effect path instead, where the verdict-posting receipt
    // parks under the same `review_permission_denied` name.
}

/// Classify one review Invocation's durable report verdict.
/// `None` is not a failure disposition — judgment classes
/// (`success`/`negative`/`unproven`) and the `limit_exceeded`-only
/// `invalid` that `collection_limit_exceeded` owns.
fn classify_review_failure(
    classification: &ReportClassification,
    reason_code: Option<&str>,
) -> Option<ReviewFailureClass> {
    match classification {
        ReportClassification::Success
        | ReportClassification::Negative
        | ReportClassification::Unproven => None,
        // No report after a confirmed exit — the crash class.
        ReportClassification::Absent => Some(ReviewFailureClass::Transient),
        ReportClassification::Unavailable => Some(match reason_code {
            Some("auth_unavailable") => ReviewFailureClass::Credential,
            // The request could never be fulfilled — an identical
            // re-issue buys the same verdict.
            Some("missing_required_input") => ReviewFailureClass::NonRetryableProvider,
            // `provider_unavailable` — and pre-#320 facts that carry
            // no code keep today's retry-eligible reading.
            _ => ReviewFailureClass::Transient,
        }),
        ReportClassification::Failure { code } => Some(match code.as_str() {
            // Fresh bounds come with each retry, and a worker's own
            // internal fault may not recur — both stay retry-eligible;
            // the account still bounds the loop.
            "deadline_reached"
            | "max_turns_reached"
            | "output_limit_reached"
            | "internal_error" => ReviewFailureClass::Transient,
            // The managed-commit custody refusal is orchestrator-
            // retryable by contract (#780): the worker never retries
            // in-run, but a subsequent Invocation carrying the refusal
            // evidence can fix forward — so it spends the same bounded
            // account, never a deterministic park.
            "commit_screen_refused" => ReviewFailureClass::Transient,
            // `provider_refused`, `invalid_request`, `unsupported_role`
            // — and any future code: a deterministic verdict parks
            // rather than retrying blind.
            _ => ReviewFailureClass::NonRetryableProvider,
        }),
        ReportClassification::Invalid { reasons } => {
            // The collection-bound refusal keeps its own terminal
            // disposition (#670); any other `invalid` is a report the
            // worker wrote badly — possibly a torn write — so it
            // stays retry-eligible under the same account.
            if !reasons.is_empty() && reasons.iter().all(|r| r == "limit_exceeded") {
                None
            } else {
                Some(ReviewFailureClass::Transient)
            }
        }
    }
}

/// The `(classification, reason_code, detail)` triple a
/// `WorkerReport` fact recorded.
type ReportVerdict = (ReportClassification, Option<String>, Option<String>);

/// The newest `Done` Review Invocation bound to the lane's current
/// target — its durable report verdict, the `(classification,
/// reason_code, detail)` its first-accepted `WorkerReport` fact
/// recorded. `None` when no bound review resolved or its report slot
/// is still unresolved: a failure recorded for a head the lane no
/// longer owes is stale fact, never the current head's verdict —
/// the same superseded-target discipline `bind_review` applies to
/// gate evidence.
fn newest_review_report(
    tx: &dyn ReadView,
    execution_id: &ExecutionId,
    invocations: &[Invocation],
    target: &DiffTarget,
) -> Result<Option<ReportVerdict>, StoreError> {
    let Some(review) = newest_bound_review(tx, invocations, target)? else {
        return Ok(None);
    };
    for observation in tx.observations_for_execution(execution_id)? {
        if let ObservationFact::WorkerReport {
            invocation_id,
            classification,
            reason_code,
            detail,
            ..
        } = &observation.fact
            && invocation_id == &review.id
        {
            return Ok(Some((
                classification.clone(),
                reason_code.clone(),
                detail.clone(),
            )));
        }
    }
    Ok(None)
}

/// The newest `Done` Review Invocation whose durable request bound
/// the target the lane currently owes — the freshest verdict *for
/// this target*. Reviews still in flight supply no verdict and
/// `Done` reviews bound to a superseded target are stale fact for
/// the current obligation — both are skipped, so an older review
/// bound to *this* target still decides even when a newer attempt
/// is already in flight: the classes the settle parks are exactly
/// the ones an identical re-issue reproduces.
fn newest_bound_review<'i>(
    tx: &dyn ReadView,
    invocations: &'i [Invocation],
    target: &DiffTarget,
) -> Result<Option<&'i Invocation>, StoreError> {
    for review in invocations
        .iter()
        .rev()
        .filter(|i| i.role == InvocationRole::Review && i.state == InvocationState::Done)
    {
        if review_binds_target(tx, review, target)? {
            return Ok(Some(review));
        }
    }
    Ok(None)
}

/// The review Invocation's durable wire target, extracted from the
/// retained v2 `CodeReview` request body. `None` when no v2 body is
/// retained (a legacy v1 dispatch); a body that fails verification,
/// fails to parse, or carries a non-review task is corrupt durable
/// state — an `Internal` error, never silently unbound.
fn review_wire_target(
    tx: &dyn ReadView,
    review: &Invocation,
) -> Result<Option<crate::worker_v2::DiffTarget>, StoreError> {
    let Some(body) = tx.worker_request_body(&review.request_id)? else {
        return Ok(None);
    };
    if !body.verifies() {
        return Err(StoreError::Internal {
            detail: format!(
                "worker request body for {} is corrupt or non-v2",
                review.request_id
            ),
        });
    }
    let request =
        WorkerRequestV2::parse(&body.canonical_body).map_err(|e| StoreError::Internal {
            detail: format!(
                "worker request body for {} does not parse: {e}",
                review.request_id
            ),
        })?;
    let TaskBody::CodeReview {
        target: wire_target,
        ..
    } = request.task
    else {
        return Err(StoreError::Internal {
            detail: format!(
                "review request {} carries a non-review task",
                review.request_id
            ),
        });
    };
    Ok(Some(wire_target))
}

/// Whether the review Invocation's durable request bound the target
/// the lane currently owes. The retained `worker_request_body` wire
/// record is the only durable proof of which `(change, head, target
/// revision)` the dispatch examined — the same authority `bind_review`
/// and the launch record use — and the comparison follows its
/// identical-target rule: movement in any field invalidates the
/// binding, and a wire body minted before the revision binding
/// existed (absent `target_revision`) proves no match. A request
/// with no retained v2 body — a legacy v1 dispatch — cannot prove
/// which target it examined, so its verdict keeps the retry-eligible
/// reading the closed arm ledger still bounds. A recorded body that
/// fails verification or carries a non-review task is corrupt
/// durable state — an `Internal` error, never silently unbound.
fn review_binds_target(
    tx: &dyn ReadView,
    review: &Invocation,
    target: &DiffTarget,
) -> Result<bool, StoreError> {
    let Some(wire_target) = review_wire_target(tx, review)? else {
        return Ok(false);
    };
    Ok(target.change.change_request.as_str() == wire_target.change
        && target.head.object == wire_target.head
        && wire_target.target_revision.is_some()
        && target.target_revision.as_ref().map(|r| r.object.as_str())
            == wire_target.target_revision.as_deref())
}

/// The completed Review invocation's wire target is the same change and
/// the same head under a different target-branch revision — the
/// target-branch-only move case (#893). Returns the superseded dispatch
/// revision when it applies.
fn review_superseded_same_head_target(
    tx: &dyn ReadView,
    review: &Invocation,
    target: &DiffTarget,
) -> Result<Option<String>, StoreError> {
    let Some(wire_target) = review_wire_target(tx, review)? else {
        return Ok(None);
    };
    if target.change.change_request.as_str() != wire_target.change
        || target.head.object != wire_target.head
    {
        return Ok(None);
    }
    let Some(old_revision) = wire_target.target_revision else {
        return Ok(None);
    };
    if target.target_revision.as_ref().map(|r| r.object.as_str()) == Some(old_revision.as_str()) {
        return Ok(None);
    }
    Ok(Some(old_revision))
}

/// The target-move reassessment opportunity this Execution currently
/// owns: the enabled review lane has no current-target round, no pending
/// or in-flight Review owns the obligation, and a stale same-head round
/// or completed stale same-head Review exists with no undispositioned
/// findings blocking the gate. Shared by the assess-completion mint and
/// the admission seam so a resumed/requeued Review for a moved target
/// gets the same replacement-credit treatment as an automatic one.
struct ReviewTargetMoveReassessment {
    target: DiffTarget,
    moved_round: Option<ReviewRound>,
    stale_review: Option<(Invocation, String)>,
    /// The newest superseded target revision among the stale evidence,
    /// ranked by the observed target-branch timeline so both the
    /// admitted decision and the bound-spent pause name the same move.
    superseded_revision: Option<String>,
}

fn review_request_refused(
    invocations: &[Invocation],
    observations: &[Observation],
    request_id: &str,
) -> bool {
    // Request ids are one attempt each (`<execution>:inv:<invocations_used>`),
    // and the invocation-attempt counter never reuses an id. A non-Abandoned
    // invocation for the same request therefore proves a live/completed
    // attempt that a stale refusal observation cannot override.
    if invocations
        .iter()
        .any(|inv| inv.request_id == request_id && inv.state != InvocationState::Abandoned)
    {
        return false;
    }
    let observed_refusal = observations.iter().any(|o| {
        matches!(
            &o.fact,
            ObservationFact::DispatchRefused { request_id: refused, .. } if refused == request_id
        )
    });
    if observed_refusal {
        return true;
    }
    invocations
        .iter()
        .any(|inv| inv.request_id == request_id && inv.state == InvocationState::Abandoned)
}

/// Whether the Execution has a pending Review request that still owns the
/// review obligation. An unconsumed request already proven refused
/// (`DispatchRefused` or an abandoned invocation) is recorded history, not
/// an attached attempt, at every ownership check: the #893 reassessment
/// context, the moved-target disposition gate, and the #860 waiting
/// fallback share this predicate so a refused row can never skip one gate
/// while another ignores it. Invocations and observations are read once per
/// call rather than once per pending request.
fn live_pending_review_request(
    tx: &dyn ReadView,
    execution_id: &ExecutionId,
    invocations: &[Invocation],
) -> Result<bool, StoreError> {
    let mut review_requests = tx
        .pending_requests()?
        .into_iter()
        .filter(|r| r.execution_id == *execution_id && r.role == InvocationRole::Review);
    let Some(first) = review_requests.next() else {
        return Ok(false);
    };
    let observations = tx.observations_for_execution(execution_id)?;
    if !review_request_refused(invocations, &observations, &first.request_id) {
        return Ok(true);
    }
    for request in review_requests {
        if !review_request_refused(invocations, &observations, &request.request_id) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn review_target_move_reassessment_context(
    tx: &dyn ReadView,
    work: &Work,
    execution: &Execution,
    require_disposition_clear: bool,
) -> Result<Option<ReviewTargetMoveReassessment>, StoreError> {
    let Some(target) = current_target(tx, &work.id)? else {
        return Ok(None);
    };
    let Some(spec) = tx.spec(&work.id, Some(work.approved_spec))? else {
        return Ok(None);
    };
    if !spec.payload.lanes.code_review {
        return Ok(None);
    }
    if latest_round_for_target(tx, &work.id, &target)?.is_some() {
        return Ok(None);
    }
    let invocations = tx.invocations_for_execution(&execution.id)?;
    if live_pending_review_request(tx, &execution.id, &invocations)? {
        return Ok(None);
    }
    let mut review_in_flight = false;
    let mut bound_current = false;
    for invocation in &invocations {
        if invocation.role != InvocationRole::Review {
            continue;
        }
        if invocation.state.is_unresolved_writer() {
            review_in_flight = true;
        } else if invocation.state == InvocationState::Done
            && review_binds_target(tx, invocation, &target)?
        {
            bound_current = true;
        }
    }
    if review_in_flight || bound_current {
        return Ok(None);
    }
    let moved_round = latest_complete_round_for_moved_target(tx, &work.id, &target)?;
    let mut stale_review: Option<(Invocation, String)> = None;
    for review in invocations.iter().rev() {
        if review.role != InvocationRole::Review || review.state != InvocationState::Done {
            continue;
        }
        if let Some(old_revision) = review_superseded_same_head_target(tx, review, &target)? {
            stale_review = Some((review.clone(), old_revision));
            break;
        }
    }
    let disposition_owed = match &moved_round {
        Some(round) => {
            let occurrences = tx.occurrences(&round.id)?;
            !occurrences.is_empty() && tx.judgment_for_round(&round.id)?.is_none()
        }
        None => false,
    };
    if (require_disposition_clear && disposition_owed)
        || (moved_round.is_none() && stale_review.is_none())
    {
        return Ok(None);
    }
    Ok(Some(ReviewTargetMoveReassessment {
        superseded_revision: newest_superseded_target_revision(
            tx,
            work,
            stale_review.as_ref().map(|(_, old)| old.as_str()),
            moved_round.as_ref(),
        )?,
        target,
        moved_round,
        stale_review,
    }))
}

/// Rank a target-branch revision in the Work's observed target timeline
/// by `(observed_unix_seconds, index)` — the same latest-wins ordering
/// `current_target` applies. `None` when no branch-state fact recorded
/// that revision (for example a revision that only the adopted binding
/// or the evidence records).
fn observed_target_revision_rank(
    work: &Work,
    target_branch: &str,
    observations: &[Observation],
    revision: &str,
) -> Option<(i64, usize)> {
    let mut latest: Option<(i64, usize)> = None;
    for (index, observation) in observations.iter().enumerate() {
        if let ObservationFact::BranchState {
            repository,
            branch,
            state: BranchState::At { revision: observed },
        } = &observation.fact
            && repository == &work.binding.repository
            && branch == target_branch
            && observed.object == revision
        {
            let rank = (observation.observed_unix_seconds, index);
            if latest.is_none_or(|current| current < rank) {
                latest = Some(rank);
            }
        }
    }
    latest
}

/// The target branch and its timeline observations for reassessment old-
/// revision ranking, resolved through the same source as `current_target`.
fn reassessment_target_timeline(
    tx: &dyn ReadView,
    work: &Work,
) -> Result<Option<(String, Vec<Observation>)>, StoreError> {
    let Some(source) = resolve_target_branch_source(tx, work)? else {
        return Ok(None);
    };
    let observations = target_timeline_observations(tx, work, source.adopted)?;
    Ok(Some((source.target_branch, observations)))
}

/// The newest superseded target revision among the reassessment's stale
/// evidence. Candidate revisions (completed stale Review result, then
/// latest complete moved-target round) are ranked by the Work's
/// observed target-branch timeline, so whichever target revision moved
/// most recently labels both the admitted reassessment decision and
/// the bound-spent pause — not an older stale result of the other
/// kind. A ranked candidate outranks an unranked one; when no candidate
/// has a recorded branch-state observation, the newest-evidence
/// fallback order (stale Review, then stale round) applies.
fn newest_superseded_target_revision(
    tx: &dyn ReadView,
    work: &Work,
    stale_review: Option<&str>,
    moved_round: Option<&ReviewRound>,
) -> Result<Option<String>, StoreError> {
    let moved_round_revision = moved_round
        .and_then(|round| round.target.target_revision.as_ref())
        .map(|revision| revision.object.as_str());
    let mut candidates: Vec<&str> = Vec::new();
    for revision in [stale_review, moved_round_revision].into_iter().flatten() {
        if !candidates.contains(&revision) {
            candidates.push(revision);
        }
    }
    if candidates.is_empty() {
        return Ok(None);
    }
    let Some((target_branch, observations)) = reassessment_target_timeline(tx, work)? else {
        return Ok(candidates.into_iter().next().map(str::to_string));
    };
    let mut newest_ranked: Option<(String, (i64, usize))> = None;
    let mut first_unranked: Option<String> = None;
    for candidate in candidates {
        match observed_target_revision_rank(work, &target_branch, &observations, candidate) {
            Some(rank) => {
                if newest_ranked
                    .as_ref()
                    .is_none_or(|(_, current)| *current < rank)
                {
                    newest_ranked = Some((candidate.to_string(), rank));
                }
            }
            None => {
                if first_unranked.is_none() {
                    first_unranked = Some(candidate.to_string());
                }
            }
        }
    }
    Ok(newest_ranked
        .map(|(revision, _)| revision)
        .or(first_unranked))
}

/// The target-independent identity of a sealed round's finding set —
/// semantic convergence evidence recorded separately from the
/// target-bound round digest. Occurrence identity is the durable
/// source key plus content digest; equal prose is never identity.
fn review_finding_identity_digest(
    tx: &dyn ReadView,
    round: &ReviewRound,
) -> Result<(String, usize), StoreError> {
    let occurrences = tx.occurrences(&round.id)?;
    let mut material: Vec<(String, String)> = occurrences
        .iter()
        .map(|o| {
            (
                o.source_key.clone(),
                o.content_digest.clone().unwrap_or_default(),
            )
        })
        .collect();
    material.sort();
    material.dedup();
    let digest = crate::domain::sha256_hex(
        "finding-identity-v1",
        &crate::domain::canonical_json(&serde_json::json!({
            "occurrences": material,
        })),
    );
    Ok((digest, occurrences.len()))
}

#[derive(Deserialize)]
struct ReviewReassessmentChange {
    repository: RepositoryRef,
    change_request: ChangeRequestId,
}

/// The target change recorded on an automatic reassessment decision.
/// Missing or malformed identity matches no change: a Work shared across
/// multiple changes must not charge one change's budget to another.
fn review_target_move_reassessment_change(decision: &RecoveryDecision) -> Option<ChangeRequestRef> {
    let value: serde_json::Value = serde_json::from_str(decision.signature.as_deref()?).ok()?;
    let change: ReviewReassessmentChange =
        serde_json::from_value(value.get("change")?.clone()).ok()?;
    Some(ChangeRequestRef {
        repository: change.repository,
        change_request: change.change_request,
        display_number: None,
    })
}

fn recovery_decision_request_id(decision: &RecoveryDecision) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(decision.signature.as_deref()?).ok()?;
    value
        .get("request_id")
        .and_then(|id| id.as_str())
        .map(str::to_string)
}

/// A target-move reassessment admission that is refused before spawn
/// (`request.target_unobserved`) never ran; refund its automatic
/// reassessment slot so the wait-resolution re-admission does not trip
/// the per-change bound or consume a second slot. An operator-authorized
/// refusal also restores that authorization for the wait-resolution
/// re-admission, recorded against the refused request so it cannot leak
/// to a later wait episode.
fn refund_target_move_reassessment_for_request(
    tx: &mut dyn TxView,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    request_id: &str,
) -> Result<(), StoreError> {
    let decisions = tx.recovery_decisions(work_id)?;
    let Some(reassessment) = decisions.iter().find(|d| {
        d.execution_id.as_ref() == Some(execution_id)
            && d.classification == "review_target_moved_reassessment"
            && recovery_decision_request_id(d).as_deref() == Some(request_id)
    }) else {
        return Ok(());
    };
    let operator_authorized = reassessment
        .prerequisites
        .iter()
        .any(|p| matches!(p, RepairPrerequisite::OperatorDecision));
    if decisions.iter().any(|d| {
        d.execution_id.as_ref() == Some(execution_id)
            && d.classification == REVIEW_REASSESSMENT_REFUNDED
            && recovery_decision_request_id(d).as_deref() == Some(request_id)
    }) {
        return Ok(());
    }
    let usage = tx
        .work_usage(work_id)?
        .unwrap_or_else(|| WorkUsage::new(work_id));
    let seq = tx.alloc_seq()?;
    let detail = if operator_authorized {
        format!(
            "operator-authorized target-move reassessment for refused request \
             {request_id} refunded: the authorization and the Review wait for \
             the target-branch observation"
        )
    } else {
        format!(
            "target-move reassessment for refused request {request_id} refunded: \
             the Review waits for the target-branch observation"
        )
    };
    tx.apply(&Effect::InsertRecoveryDecision {
        decision: RecoveryDecision {
            id: new_id("rd"),
            work_id: work_id.clone(),
            execution_id: Some(execution_id.clone()),
            classification: REVIEW_REASSESSMENT_REFUNDED.into(),
            signature: Some(
                serde_json::json!({
                    "request_id": request_id,
                    "operator_authorized": operator_authorized,
                })
                .to_string(),
            ),
            prerequisites: vec![],
            detail,
            usage_after: serde_json::to_value(&usage).unwrap_or_default(),
            seq,
        },
    })?;
    Ok(())
}

/// Whether the active target-observation wait was opened by an
/// operator-authorized reassessment whose refused attempt refunded that
/// authorization. Keyed to the wait decision's opener request id so a
/// later automatic wait episode cannot inherit it.
fn target_observation_wait_operator_authorized(
    tx: &dyn ReadView,
    execution_id: &ExecutionId,
    wait_decision: &RecoveryDecision,
) -> Result<bool, StoreError> {
    let Some(request_id) = recovery_decision_request_id(wait_decision) else {
        return Ok(false);
    };
    Ok(tx
        .recovery_decisions(&wait_decision.work_id)?
        .iter()
        .any(|d| {
            d.execution_id.as_ref() == Some(execution_id)
                && d.classification == REVIEW_REASSESSMENT_REFUNDED
                && recovery_decision_request_id(d).as_deref() == Some(request_id.as_str())
                && d.signature
                    .as_deref()
                    .and_then(|signature| serde_json::from_str::<serde_json::Value>(signature).ok())
                    .and_then(|value| value.get("operator_authorized").and_then(|v| v.as_bool()))
                    == Some(true)
        }))
}

/// The automatic target-move reassessments recorded for one exact
/// `(repository, change_request)` change on this Work. The bound is per
/// change request, matching the review-arm bound `max_review_arms_per_change`
/// already applies; operator-authorized decisions consume no automatic
/// slot, and decisions recorded for another change a Work was bound to
/// over its life do not consume this change's slot.
fn review_target_move_reassessment_count(
    tx: &dyn ReadView,
    work_id: &WorkId,
    change: &ChangeRequestRef,
) -> Result<u32, StoreError> {
    let decisions = tx.recovery_decisions(work_id)?;
    let refunded: std::collections::BTreeSet<String> = decisions
        .iter()
        .filter(|d| d.classification == REVIEW_REASSESSMENT_REFUNDED)
        .filter_map(recovery_decision_request_id)
        .collect();
    Ok(decisions
        .iter()
        .filter(|d| {
            d.classification == "review_target_moved_reassessment"
                && !d
                    .prerequisites
                    .iter()
                    .any(|p| matches!(p, RepairPrerequisite::OperatorDecision))
                && recovery_decision_request_id(d)
                    .is_none_or(|request_id| !refunded.contains(&request_id))
                && review_target_move_reassessment_change(d)
                    .is_some_and(|recorded| recorded == *change)
        })
        .count() as u32)
}

fn review_target_move_operator_authorized(
    tx: &dyn ReadView,
    execution: &Execution,
) -> Result<bool, StoreError> {
    Ok(tx.recovery_decisions(&execution.work_id)?.iter().any(|d| {
        d.execution_id.as_ref() == Some(&execution.id)
            && d.classification == "operator_review_reassessment_authorization"
            && d.seq > execution.enqueued_seq
            && d.signature
                .as_deref()
                .and_then(|signature| serde_json::from_str::<serde_json::Value>(signature).ok())
                .is_some_and(|value| {
                    value.get("operator_authorized").and_then(|v| v.as_bool()) == Some(true)
                })
    }))
}

fn pause_review_target_move_reassessment_bound(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    execution: &Execution,
    context: &ReviewTargetMoveReassessment,
    reassessment_bound: u32,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    // The newest superseded target revision is chosen by the observed
    // target-branch timeline in the shared context; both this pause and
    // the admitted reassessment decision consume the same field so an
    // older stale Review result can never mislabel a newer moved round.
    let old_revision = context
        .superseded_revision
        .as_deref()
        .unwrap_or("unrecorded");
    let new_revision = context
        .target
        .target_revision
        .as_ref()
        .map(|r| r.object.as_str())
        .unwrap_or("unrecorded");
    let detail = format!(
        "review target revision {old_revision} moved to {new_revision} on head {}, \
         and the per-change automatic reassessment bound ({reassessment_bound}) \
         is spent; an operator decision is required before another fresh review \
         round",
        context.target.head.object
    );
    pause_for_repair_continuation(
        tx,
        execution,
        "review_target_moved_reassessment",
        &detail,
        vec![RepairPrerequisite::OperatorDecision],
        Some(RepairContinuation {
            role: Some(InvocationRole::Review),
            decision_signature: None,
            record_decision: true,
            preserve_waiting: false,
        }),
        now_unix_seconds,
    )?;
    if let Some(current) = tx.execution(&execution.id)?
        && current.state == ExecutionState::Stopping
    {
        settle_after_writer_gone(tx, config, &current, now_unix_seconds)?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn record_review_target_moved_reassessment(
    tx: &mut dyn TxView,
    work: &Work,
    execution: &Execution,
    target: &DiffTarget,
    stale_round: Option<&ReviewRound>,
    stale_review_id: Option<&str>,
    superseded_revision: Option<&str>,
    request_id: &str,
    review_credit: bool,
    operator_authorized: bool,
) -> Result<(), StoreError> {
    let new_revision = target
        .target_revision
        .as_ref()
        .map(|r| r.object.as_str())
        .unwrap_or("unrecorded");
    let old_revision = superseded_revision.unwrap_or("unrecorded");
    let (stale_round_id, protocol_digest, finding_identity, finding_count) = match stale_round {
        Some(round) => {
            let (identity, count) = review_finding_identity_digest(tx, round)?;
            (
                Some(round.id.clone()),
                Some(round.set_digest.clone()),
                Some(identity),
                count,
            )
        }
        None => (None, None, None, 0usize),
    };
    let source = match (stale_round_id.as_deref(), stale_review_id) {
        (Some(round), Some(invocation)) => {
            format!(" (stale round {round}, stale review {invocation})")
        }
        (Some(round), None) => format!(" (stale round {round})"),
        (None, Some(invocation)) => format!(" (unsealed stale review {invocation})"),
        (None, None) => String::new(),
    };
    let protocol = protocol_digest
        .map(|digest| format!("; protocol_set_digest={digest}"))
        .unwrap_or_default();
    let semantic = finding_identity
        .map(|digest| format!("; finding_identity_digest={digest}"))
        .unwrap_or_default();
    let detail = format!(
        "review target revision {old_revision} moved to {new_revision} on head {}{source}: \
         the superseded review result remains history and is rejected as stale; a fresh sealed \
         round is owed for the current target{protocol}{semantic}; semantic convergence tracks \
         finding identity separately from the target-bound protocol round with {finding_count} \
         occurrence(s)",
        target.head.object
    );
    let usage = tx
        .work_usage(&work.id)?
        .unwrap_or_else(|| WorkUsage::new(&work.id));
    let seq = tx.alloc_seq()?;
    tx.apply(&Effect::InsertRecoveryDecision {
        decision: RecoveryDecision {
            id: new_id("rd"),
            work_id: work.id.clone(),
            execution_id: Some(execution.id.clone()),
            classification: "review_target_moved_reassessment".into(),
            signature: Some(
                serde_json::json!({
                    "request_id": request_id,
                    "review_credit": review_credit,
                    "change": {
                        "repository": &target.change.repository,
                        "change_request": &target.change.change_request,
                    },
                })
                .to_string(),
            ),
            prerequisites: if operator_authorized {
                vec![RepairPrerequisite::OperatorDecision]
            } else {
                vec![]
            },
            detail,
            usage_after: serde_json::to_value(&usage).unwrap_or_default(),
            seq,
        },
    })?;
    Ok(())
}

/// The Work-wide transient-review account (#320), counted like
/// `unavailable_check_results`: every Review Invocation's
/// first-accepted `WorkerReport` fact classing `Transient` is one
/// unit, across all executions and heads — `recovery.unavailable_retries`
/// tolerates that many failures before the park.
fn review_transient_results(tx: &dyn TxView, work_id: &WorkId) -> Result<u32, StoreError> {
    let mut used = 0u32;
    for execution in tx.executions_for_work(work_id)? {
        let observations = tx.observations_for_execution(&execution.id)?;
        let mut reported = std::collections::HashMap::new();
        for observation in &observations {
            if let ObservationFact::WorkerReport {
                invocation_id,
                classification,
                reason_code,
                ..
            } = &observation.fact
            {
                reported.entry(invocation_id).or_insert(matches!(
                    classify_review_failure(classification, reason_code.as_deref()),
                    Some(ReviewFailureClass::Transient)
                ));
            }
        }
        for invocation in tx.invocations_for_execution(&execution.id)? {
            if invocation.role == InvocationRole::Review
                && reported.get(&invocation.id).copied().unwrap_or(false)
            {
                used += 1;
            }
        }
    }
    Ok(used)
}

/// Park the Execution on a classified review failure: the named pause
/// reason records the verdict class durably (plus its `RecoveryDecision`
/// row), `OperatorDecision` gates the resume, and `next_role = Review`
/// sends the resumed queue slot straight back into the review rather
/// than re-producing — the same continuation the arm dispatch's
/// `Paused` branch records.
#[allow(clippy::too_many_arguments)]
fn park_review_failure(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    work: &Work,
    execution: &Execution,
    target: &DiffTarget,
    class: ReviewFailureClass,
    detail: &str,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    // #312: a review that can never produce a verdict is still a
    // terminal review verdict — the `inconclusive` artifact's
    // obligation commits in the same transaction as the park.
    crate::publication::commit_publication(
        tx,
        work,
        target,
        crate::publication::PublicationVerdict::Inconclusive,
        0,
        &[],
        &execution.id.0,
        None,
        Some(execution),
        now_unix_seconds,
    )?;
    let classification = match class {
        ReviewFailureClass::Transient => "review_transient_exhausted",
        ReviewFailureClass::Credential => "review_credential_denied",
        ReviewFailureClass::NonRetryableProvider => "review_refused",
    };
    pause_for_repair(
        tx,
        execution,
        classification,
        detail,
        vec![RepairPrerequisite::OperatorDecision],
        now_unix_seconds,
    )?;
    let Some(mut current) = tx.execution(&execution.id)? else {
        return Ok(());
    };
    if current.next_role != Some(InvocationRole::Review)
        && matches!(
            current.state,
            ExecutionState::Stopping | ExecutionState::Paused
        )
    {
        let mut next = current.clone();
        next.next_role = Some(InvocationRole::Review);
        tx.apply(&Effect::UpdateExecution {
            execution: next.clone(),
            expected_state: current.state.clone(),
        })?;
        current = next;
    }
    // Every writer is already resolved (both callers prove it before
    // reaching here), so the recorded pause settles immediately — the
    // same writer-stop proof `pause_for_undispositioned_findings` and
    // `settle_terminal_report` apply.
    if current.state == ExecutionState::Stopping {
        settle_after_writer_gone(tx, config, &current, now_unix_seconds)?;
    }
    Ok(())
}

/// The #320 review-failure disposition for the newest `Done` review
/// Invocation — the settle seam both `assess_completion` (producing
/// and adopted works) and `assess_review_arm_discharge` (review-arm
/// vehicles) share so identical world state earns an identical park.
/// Returns `true` when this pass recorded a park. A `Transient`
/// failure inside the retry account returns `false`: the coverage
/// scan's arm re-drive owns the bounded retry — the account, not the
/// settle, decides when retries stop.
fn settle_review_failure(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    work: &Work,
    execution: &Execution,
    invocations: &[Invocation],
    target: &DiffTarget,
    now_unix_seconds: i64,
) -> Result<bool, StoreError> {
    let Some((classification, reason_code, detail)) =
        newest_review_report(tx, &execution.id, invocations, target)?
    else {
        return Ok(false);
    };
    let Some(class) = classify_review_failure(&classification, reason_code.as_deref()) else {
        return Ok(false);
    };
    let detail = detail.unwrap_or_default();
    let detail = if detail.is_empty() {
        match class {
            ReviewFailureClass::Transient => {
                "transient review failure under bounded retry".to_string()
            }
            ReviewFailureClass::Credential => {
                "review authentication failed; credential renewal required".to_string()
            }
            ReviewFailureClass::NonRetryableProvider => {
                "review refused deterministically; an identical re-issue buys the same verdict"
                    .to_string()
            }
        }
    } else {
        detail
    };
    if class == ReviewFailureClass::Transient {
        let used = review_transient_results(tx, &work.id)?;
        if used <= work.policy.unavailable_retries {
            // An arming recorded without a minted request — the
            // `paused` dispatch's `next_role = Review` continuation —
            // keeps its head covered while this Execution lives: the
            // coverage scan can never observe the discharged review
            // as uncovered, so the bounded retry it owes mints here.
            // Every other dispatch's consumed request already reads
            // uncovered once its Invocation resolves, and the scan's
            // re-arm owns the retry for it.
            let continuation_armed = tx.arms_for_work(&work.id)?.iter().any(|arm| {
                arm.state == crate::arm::ArmState::Armed
                    && arm.armed_execution_id.as_ref() == Some(&execution.id)
                    && arm.armed_request_id.is_none()
            });
            if continuation_armed {
                admit_queued_role(
                    tx,
                    config,
                    &execution.id,
                    InvocationRole::Review,
                    now_unix_seconds,
                )?;
                return Ok(true);
            }
            // Retry budget remains — the coverage scan's re-arm
            // machinery re-drives the review; no settle record.
            return Ok(false);
        }
        park_review_failure(
            tx,
            config,
            work,
            execution,
            target,
            class,
            &format!(
                "transient review failures exhausted recovery.unavailable_retries \
                 ({used} recorded): {detail}"
            ),
            now_unix_seconds,
        )?;
    } else {
        park_review_failure(
            tx,
            config,
            work,
            execution,
            target,
            class,
            &detail,
            now_unix_seconds,
        )?;
    }
    Ok(true)
}

fn settle_terminal_report(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    execution: &Execution,
    writer: &Invocation,
    now_unix_seconds: i64,
) -> Result<bool, StoreError> {
    // Both produce-pending parks are the same unproduced world: the
    // `waiting|reconciliation` wedge #641 names and the bounded
    // artifact-recovery park a `missing`/debris verdict enters. The
    // report's own disposition is the request-level outcome (#826) —
    // a secondary artifact verdict never masks it whichever wait the
    // evidence left the Execution on.
    if !matches!(
        execution.waiting_reason,
        Some(WaitingReason::Reconciliation | WaitingReason::ArtifactRecovery)
    ) {
        return Ok(false);
    }
    match terminal_report_outcome(tx, &execution.id, writer)? {
        Some(TerminalReport::Failure { code, detail }) => {
            // The same defer rule the unfulfillable refusal applies:
            // a pending or unknown delivery-bound intent drains
            // first, never lands under an already-recorded failure.
            if defer_terminal_while_outstanding(tx, &execution.work_id, &execution.id, code)? {
                return Ok(true);
            }
            fail_terminal(tx, execution, code, &detail, now_unix_seconds)?;
            Ok(true)
        }
        Some(TerminalReport::RepairPause {
            classification,
            detail,
        }) => {
            pause_for_repair(
                tx,
                execution,
                classification,
                &detail,
                vec![RepairPrerequisite::OperatorDecision],
                now_unix_seconds,
            )?;
            // Every writer is already resolved (both callers prove it
            // before reaching here), so the recorded pause settles
            // immediately — the same writer-stop proof
            // `pause_for_undispositioned_findings` applies.
            if let Some(current) = tx.execution(&execution.id)?
                && current.state == ExecutionState::Stopping
            {
                settle_after_writer_gone(tx, config, &current, now_unix_seconds)?;
            }
            Ok(true)
        }
        None => Ok(false),
    }
}

/// New conclusive evidence the lane's satisfied check never judged
/// (#469): the lane's latest `Assessment` on the current target is not
/// all-positive AND a conclusive `VerificationResult` (`Pass`|`Fail`)
/// exists on the assessed artifact that the newest check's bound
/// request did not carry — recorded after every result that request
/// did bind, so it is genuinely newer evidence and never an older run
/// the request's evidence bound skipped.
///
/// The ordering anchor is `recorded_seq` on the verification-results
/// table itself — the same domain on both sides — because observation
/// rows carry no recorded sequence to compare against: the check's
/// bound evidence set is the authoritative account of what it judged.
/// A satisfied check with no bound body row (a legacy v1 dispatch) or
/// an unparseable one cannot prove evidence is unjudged and never
/// re-mints here. `v2` marks the latest check's wire surface: under a
/// v2 dispatch the lane's deciding assessment is the one bound to the
/// check's own Invocation (#653); under v1 the newest fact on the
/// target keeps its unbound authority.
fn unjudged_conclusive_evidence(
    tx: &dyn ReadView,
    work_id: &WorkId,
    check: &Invocation,
    v2: bool,
) -> Result<bool, StoreError> {
    let Some(target) = current_target(tx, work_id)? else {
        return Ok(false);
    };
    let lane_all_positive = lane_assessment(
        &tx.observations_for_work(work_id)?,
        &target,
        if v2 { Some(&check.id) } else { None },
    )
    .is_some_and(|fact| match fact {
        ObservationFact::Assessment {
            complete, items, ..
        } => {
            *complete
                && !items.is_empty()
                && items
                    .iter()
                    .all(|i| i.verdict == crate::observation::AssessmentVerdict::Positive)
        }
        _ => false,
    });
    if lane_all_positive {
        return Ok(false);
    }
    let Some(body) = tx.worker_request_body(&check.request_id)? else {
        return Ok(false);
    };
    if !body.verifies() {
        return Ok(false);
    }
    let Ok(request) = WorkerRequestV2::parse(&body.canonical_body) else {
        return Ok(false);
    };
    let TaskBody::InvariantCheck {
        artifact,
        verification_evidence,
        ..
    } = &request.task
    else {
        return Ok(false);
    };
    let bound: BTreeSet<&str> = verification_evidence
        .iter()
        .map(|e| e.evidence_id.as_str())
        .collect();
    let results = tx.verification_results(&artifact.artifact_id)?;
    let bound_newest = results
        .iter()
        .filter(|r| bound.contains(r.id.as_str()) && !is_bound_marker(&r.environment_digest))
        .map(|r| r.recorded_seq)
        .max()
        .unwrap_or(0);
    Ok(results.iter().any(|r| {
        r.result.is_terminal()
            && !is_bound_marker(&r.environment_digest)
            && !bound.contains(r.id.as_str())
            && r.recorded_seq > bound_newest
    }))
}

/// Evidence the check honestly could not evaluate (#515): the newest
/// `Assessment` fact on the current target declares `complete:false`
/// or carries no items — the check ran and answered "could not
/// evaluate", which the completion gate can never accept and no
/// re-collected pass would supersede without a fresh check minted.
/// No assessment at all is *not* incomplete evidence: the `!checked`
/// and `unjudged_conclusive_evidence` triggers own that case. A
/// `Negative` item verdict is conclusive — a recorded violation, not
/// "could not evaluate" — and deliberately out of scope here:
/// `assessment_records_violation` owns it, and routing violations
/// into the fix lane is a separate follow-up.
fn assessment_incomplete(
    tx: &dyn ReadView,
    work: &Work,
    bound_to: Option<&InvocationId>,
) -> Result<bool, StoreError> {
    let Some(target) = lane_assessment_target(tx, work)? else {
        return Ok(false);
    };
    Ok(
        lane_assessment(&tx.observations_for_work(&work.id)?, &target, bound_to).is_some_and(
            |fact| match fact {
                ObservationFact::Assessment {
                    complete, items, ..
                } => {
                    (!*complete || items.is_empty())
                        && !items
                            .iter()
                            .any(|i| i.verdict == crate::observation::AssessmentVerdict::Negative)
                }
                _ => false,
            },
        ),
    )
}

/// One assessment's item-level satisfaction under operator override
/// (#772): `Positive` items satisfy outright; a `Negative` item counts
/// satisfied only when a recorded `invariant_override` discharged it
/// for the produced revision — in which case the `complete` flag is
/// satisfied too, since a Negative-judged assessment seals
/// `complete:false` even though coverage verified exact at classify
/// time. Returns the overridden item ids when satisfied.
fn assessment_items_satisfied(
    complete: bool,
    items: &[crate::observation::AssessmentItem],
    discharged: &BTreeSet<String>,
) -> Option<Vec<String>> {
    let overridden: Vec<String> = items
        .iter()
        .filter(|i| {
            i.verdict == crate::observation::AssessmentVerdict::Negative
                && discharged.contains(&i.id)
        })
        .map(|i| i.id.clone())
        .collect();
    ((complete || !overridden.is_empty())
        && !items.is_empty()
        && items.iter().all(|i| {
            i.verdict == crate::observation::AssessmentVerdict::Positive
                || overridden.contains(&i.id)
        }))
    .then_some(overridden)
}

/// Whether an `Assessment` observation is Core-minted mechanical
/// evidence: minted by `mint_mechanical_assessment` with the store's
/// Local `core` delivery identity `mech-assessment:...` and no check
/// Invocation. Those verdicts are owned by `mechanical_lane_settle` and
/// the #713 automatic-repair continuation, never by the semantic
/// checker's operator hold (#915). External or legacy facts — even
/// with `verification:*` refs — carry no such provenance and keep the
/// operator gate.
fn mechanical_assessment(observation: &Observation) -> bool {
    let core_minted = matches!(
        &observation.delivery,
        Some(crate::observation::DeliveryId {
            scope: crate::observation::DeliveryScope::Local,
            source,
            event_id,
        }) if source == "core" && event_id.starts_with("mech-assessment:")
    );
    core_minted
        && matches!(
            &observation.fact,
            ObservationFact::Assessment {
                invocation_id: None,
                items,
                ..
            } if !items.is_empty()
                && items.iter().all(|item| {
                    !item.refs.is_empty()
                        && item.refs.iter().all(|r| r.id.starts_with("verification:"))
                })
        )
}

/// Evidence the lane's newest assessment records a conclusive
/// violation: the newest `Assessment` fact on the current target
/// carries a `Negative` item — the check affirmatively judged an
/// invariant violated, the `Negative` report the binder sealed as
/// `complete:false` (`complete = covered && !Negative`). A recheck on
/// the same produced revision cannot overturn the settled verdict —
/// conclusive evidence settles the lane rather than spending the
/// recheck bound under the `incomplete` shape.
fn assessment_records_violation(
    tx: &dyn ReadView,
    work: &Work,
    bound_to: Option<&InvocationId>,
) -> Result<bool, StoreError> {
    let Some(target) = lane_assessment_target(tx, work)? else {
        return Ok(false);
    };
    // A `Negative` item discharged by a recorded operator override —
    // scoped to this produced revision — no longer pauses the lane
    // (#772). The judgment itself stays durable evidence forever.
    let discharged = invariant_overrides_for(tx, work, &target.head.object)?;
    let observations = tx.observations_for_work(&work.id)?;
    Ok(
        lane_assessment_observation(&observations, &target, bound_to).is_some_and(|observation| {
            match &observation.fact {
                ObservationFact::Assessment { items, .. } => {
                    !mechanical_assessment(observation)
                        && items.iter().any(|i| {
                            i.verdict == crate::observation::AssessmentVerdict::Negative
                                && !discharged.contains(&i.id)
                        })
                }
                _ => false,
            }
        }),
    )
}

/// Evidence the lane's newest assessment finished its pass but could
/// not prove every invariant (#575): the newest `Assessment` fact on
/// the current target is `complete` — the check judged the full set —
/// yet still carries `Inconclusive` items. A `Negative` item seals
/// `complete:false` even on exact coverage, so under a recorded
/// operator override the discharge — not the raw flag — decides
/// whether the check finished judging: an assessment whose violations
/// are all discharged reads as a completed pass, and any
/// `Inconclusive` item it still carries is the same settled unproven
/// evidence (#772). Returns the inconclusive ids, in the
/// assessment's own order. `None` when the newest assessment is
/// all-positive, incomplete (`complete:false`/no items — the #515
/// recheck path owns that shape and is never conflated with it), or a
/// recorded violation (`assessment_records_violation` owns it). Only
/// the newest assessment on the current target decides: a superseded
/// inconclusive verdict on an older target is history, never this
/// lane's outcome.
fn assessment_unproven_items(
    tx: &dyn ReadView,
    work: &Work,
    bound_to: Option<&InvocationId>,
) -> Result<Option<Vec<String>>, StoreError> {
    let Some(target) = lane_assessment_target(tx, work)? else {
        return Ok(None);
    };
    let discharged = invariant_overrides_for(tx, work, &target.head.object)?;
    let observations = tx.observations_for_work(&work.id)?;
    // A `violates` claim citing no `refs` binds `Inconclusive` at
    // collection (#793) — unfalsifiable, never settled "could not
    // prove" evidence: the bound report's `violated_ids` marks those
    // claims, and only an `Inconclusive` item no `violates` claim
    // carries is the sibling unproven verdict (#772). What they leave
    // standing re-drives the lane under
    // `assessment_unsubstantiated_claims`.
    let claims: BTreeSet<&str> = observations
        .iter()
        .filter_map(|o| match &o.fact {
            ObservationFact::WorkerReport {
                invocation_id,
                violated_ids,
                ..
            } if bound_to == Some(invocation_id) => Some(violated_ids.iter().map(String::as_str)),
            _ => None,
        })
        .flatten()
        .collect();
    Ok(
        lane_assessment(&observations, &target, bound_to).and_then(|fact| match fact {
            ObservationFact::Assessment {
                complete, items, ..
            } => {
                let judged = *complete
                    || (items
                        .iter()
                        .any(|i| i.verdict == crate::observation::AssessmentVerdict::Negative)
                        && items
                            .iter()
                            .filter(|i| {
                                i.verdict == crate::observation::AssessmentVerdict::Negative
                            })
                            .all(|i| discharged.contains(&i.id)));
                if !judged {
                    return None;
                }
                let unproven: Vec<String> = items
                    .iter()
                    .filter(|i| {
                        i.verdict == crate::observation::AssessmentVerdict::Inconclusive
                            && !claims.contains(i.id.as_str())
                    })
                    .map(|i| i.id.clone())
                    .collect();
                if unproven.is_empty() {
                    None
                } else {
                    Some(unproven)
                }
            }
            _ => None,
        }),
    )
}

/// Evidence the lane's newest bound assessment still owes a judgment
/// (#793): every `Negative` item it carries is discharged under a
/// recorded override for the produced revision, yet an `Inconclusive`
/// item remains that the bound report claimed `violates` — a
/// refs-empty claim bound inconclusive at collection. That claim is
/// unfalsifiable: it can never count satisfied under a discharge, and
/// it can never settle as "could not prove" — the lane owes the bound
/// revision a recheck under the `invariant_assessment_incomplete`
/// shape, the same disposition an all-unsubstantiated report takes.
fn assessment_unsubstantiated_claims(
    tx: &dyn ReadView,
    work: &Work,
    bound_to: Option<&InvocationId>,
) -> Result<bool, StoreError> {
    let Some(target) = lane_assessment_target(tx, work)? else {
        return Ok(false);
    };
    let discharged = invariant_overrides_for(tx, work, &target.head.object)?;
    let observations = tx.observations_for_work(&work.id)?;
    let claims: BTreeSet<&str> = observations
        .iter()
        .filter_map(|o| match &o.fact {
            ObservationFact::WorkerReport {
                invocation_id,
                violated_ids,
                ..
            } if bound_to == Some(invocation_id) => Some(violated_ids.iter().map(String::as_str)),
            _ => None,
        })
        .flatten()
        .collect();
    Ok(
        lane_assessment(&observations, &target, bound_to).is_some_and(|fact| match fact {
            ObservationFact::Assessment { items, .. } => {
                !items.iter().any(|i| {
                    i.verdict == crate::observation::AssessmentVerdict::Negative
                        && !discharged.contains(&i.id)
                }) && items.iter().any(|i| {
                    i.verdict == crate::observation::AssessmentVerdict::Inconclusive
                        && claims.contains(i.id.as_str())
                })
            }
            _ => false,
        }),
    )
}

/// The durable actor id stamped on every machine-recorded finding
/// decision and on a judgment the lane materializes from machine
/// records alone (#787) — distinct from any operator's external id.
const AUTO_DISPOSITION_ACTOR: &str = "auto-disposition";

/// The human-judgment gate is level-triggered: a sealed complete
/// round on the current target whose occurrences carry no recorded
/// judgment pauses the Execution for human disposition. Findings
/// that landed while a writer still ran reach the gate here — this
/// pass runs on every observation tail and every timed sweep, so
/// the trigger is the durable record, never the review event (#574).
/// A round carrying any recorded judgment is dispositioned: its
/// continuation belongs to `release_judgment`, not to a second
/// pause. Returns `true` when the gate paused the Execution.
fn pause_for_undispositioned_findings(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    execution: &Execution,
    now_unix_seconds: i64,
) -> Result<bool, StoreError> {
    let Some(target) = current_target(tx, &execution.work_id)? else {
        return Ok(false);
    };
    let (round, moved_target) = match latest_round_for_target(tx, &execution.work_id, &target)? {
        Some(round) => (round, false),
        None => match latest_complete_round_for_moved_target(tx, &execution.work_id, &target)? {
            Some(round) => (round, true),
            None => return Ok(false),
        },
    };
    // A fresh review attempt bound to the current target owns the lane
    // from the first pause onward: the stale round's findings can never
    // receive a current-target judgment, so re-asserting the old-target
    // gate on every waiting pass would preempt the fresh review's own
    // failure/limit settlement and auto-requeue loops (#860 review).
    if moved_target {
        let invocations = tx.invocations_for_execution(&execution.id)?;
        let attached = live_pending_review_request(tx, &execution.id, &invocations)?;
        let mut bound = false;
        if !attached {
            for invocation in &invocations {
                if invocation.role == InvocationRole::Review
                    && invocation.state != InvocationState::Abandoned
                    && review_binds_target(tx, invocation, &target)?
                {
                    bound = true;
                    break;
                }
            }
        }
        if attached || bound {
            return Ok(false);
        }
    }
    if round.completeness == "complete"
        && !tx.occurrences(&round.id)?.is_empty()
        && tx.judgment_for_round(&round.id)?.is_none()
    {
        // #787: a producer-decidable occurrence — the report member's
        // `disposition: "finding"` claim — is dispositioned on the
        // lane's authority: one append-only `finding_decisions` row
        // per still-undecided marked occurrence, recorded inside this
        // transaction and never re-appended on gate re-entry. An
        // unmarked or `inconclusive` occurrence records nothing and
        // keeps the operator gate below.
        let occurrences = tx.occurrences(&round.id)?;
        let mut decided: BTreeSet<String> = tx
            .finding_decisions(&round.id)?
            .iter()
            .map(|d| d.occurrence_id.clone())
            .collect();
        for o in &occurrences {
            if o.disposition == Some(FindingDecidability::Finding) && decided.insert(o.id.clone()) {
                let seq = tx.alloc_seq()?;
                let id = tx.alloc_id("fd")?;
                tx.apply(&Effect::InsertFindingDecision {
                    decision: FindingDecisionRecord {
                        id,
                        round_id: round.id.clone(),
                        occurrence_id: o.id.clone(),
                        choice: FindingChoice::Fix,
                        actor_id: AUTO_DISPOSITION_ACTOR.into(),
                        rationale: Some(
                            "producer marked the finding decidable; the lane recorded the fix \
                             disposition on its authority"
                                .into(),
                        ),
                        seq,
                    },
                })?;
            }
        }
        // Full recorded coverage resolves mechanically: the pause
        // carries `AutomaticRequeue` and its due intent fires with no
        // operator command, materializing the exact-set judgment in
        // the consuming transaction — the window where a `judge`
        // submission can still merge or override the recorded rows.
        // Any occurrence left undecided keeps the human gate.
        let all_decided = occurrences.iter().all(|o| decided.contains(&o.id));
        if moved_target {
            // #860: the old round is stale for the current target, so
            // its finding decisions cannot materialize a judgment the
            // moved target consumes. The pause still records the
            // dispositions (or surfaces the undecided set) and sends
            // the continuation into a fresh Review for the current
            // target, never into a Fix over stale review evidence.
            let old_revision = round
                .target
                .target_revision
                .as_ref()
                .map(|r| r.object.as_str())
                .unwrap_or("unrecorded");
            let current_revision = target
                .target_revision
                .as_ref()
                .map(|r| r.object.as_str())
                .unwrap_or("unrecorded");
            let (detail, prerequisite) = if all_decided {
                (
                    format!(
                        "review_target_moved: sealed round {} on target revision {} was stale \
                         after the target moved to {}; every occurrence carries the producer's \
                         decidability mark and was auto-dispositioned — a fresh review for the \
                         current target follows",
                        round.id, old_revision, current_revision
                    ),
                    RepairPrerequisite::AutomaticRequeue,
                )
            } else {
                (
                    format!(
                        "review_target_moved: sealed round {} on target revision {} is stale \
                         after the target moved to {} and still carries undispositioned findings; \
                         findings require human disposition before a fresh review",
                        round.id, old_revision, current_revision
                    ),
                    RepairPrerequisite::OperatorDecision,
                )
            };
            pause_for_repair_continuation(
                tx,
                execution,
                "review_target_moved",
                &detail,
                vec![prerequisite],
                Some(RepairContinuation {
                    role: Some(InvocationRole::Review),
                    decision_signature: None,
                    record_decision: true,
                    preserve_waiting: false,
                }),
                now_unix_seconds,
            )?;
        } else if all_decided {
            pause_for_repair(
                tx,
                execution,
                "review_findings",
                "review findings auto-dispositioned: every occurrence carries the producer's \
                 decidability mark; the fix continuation proceeds on the lane's authority",
                vec![RepairPrerequisite::AutomaticRequeue],
                now_unix_seconds,
            )?;
        } else {
            pause_for_repair(
                tx,
                execution,
                "review_findings",
                "review findings require human disposition",
                vec![RepairPrerequisite::OperatorDecision],
                now_unix_seconds,
            )?;
        }
        // Every writer is already resolved (the check at the top of
        // this pass), so the recorded pause settles immediately — the
        // same writer-stop proof the invariant lane gates apply.
        if let Some(current) = tx.execution(&execution.id)?
            && current.state == ExecutionState::Stopping
        {
            settle_after_writer_gone(tx, config, &current, now_unix_seconds)?;
        }
        return Ok(true);
    }
    Ok(false)
}

/// `succeeded` requires the required stage effects applied, the declared
/// checks passing on the current target, the enabled lanes satisfied by
/// their exact evidence, and no unresolved writer, gate, or outgoing
/// action. Evidence references are typed and nonempty.
fn assess_completion(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    execution: &Execution,
    now_unix_seconds: i64,
    check_failure_ingest: bool,
) -> Result<(), StoreError> {
    if execution.state != ExecutionState::Waiting {
        return Ok(());
    }
    // A durably cancelled Work never settles `succeeded` (or pauses for
    // a fresh completion decision) off a legacy nonterminal Execution
    // left under it after an upgrade (#910).
    if tx
        .work(&execution.work_id)?
        .is_some_and(|w| w.terminal_intent.is_some())
    {
        return Ok(());
    }
    // An unresolved writer may still act — its later evidence, not this
    // stale pass, owns the completion decision.
    let invocations = tx.invocations_for_execution(&execution.id)?;
    if invocations.iter().any(|i| i.state.is_unresolved_writer()) {
        return Ok(());
    }
    if !matches!(
        settle_target_observation_wait(tx, config, execution, now_unix_seconds)?,
        TargetObservationWaitOutcome::NotApplicable
    ) {
        return Ok(());
    }
    // The producing writer for both the refusal and the declared-set
    // gate below: the latest Coding/Fix Invocation that resolved
    // `Done`. A successor that never reached `Done` produced nothing,
    // so it supersedes nothing — the last Done writer's evidence and
    // obligations remain current.
    let producing_done = invocations.iter().rposition(|i| {
        matches!(i.role, InvocationRole::Coding | InvocationRole::Fix)
            && i.state == InvocationState::Done
    });
    if let Some(writer) = producing_done.map(|i| &invocations[i]) {
        // The producing writer's accepted terminal report is the
        // request-level outcome — primary over secondary artifact
        // state (#826): an Invocation refused at request parse
        // (`invalid_request`) or stopped before custody finalize
        // settles its own report classification, never
        // `artifact_unfulfillable` or `artifact_recovery_exhausted`.
        // The consult applies while the produce evidence has not
        // landed — the `waiting|reconciliation` wedge and the bounded
        // recovery park are the same pending-produce world; a
        // complete `Present` set keeps the publish lane's own reading.
        if artifact_digests(tx, &execution.id, writer)?.is_empty()
            && settle_terminal_report(tx, config, execution, writer, now_unix_seconds)?
        {
            return Ok(());
        }
        // A recorded artifact collision is structural for the
        // Invocation that produced it: the declared artifact can
        // never become `Present` under that Invocation, so bounded
        // recovery would only burn its budget. The refusal reads the
        // latest producing writer's own current evidence — a
        // collision recorded under a superseded Invocation is stale
        // fact, never this writer's outcome. The writer is resolved
        // above, so settle the request now with the collision spelled
        // out instead of retrying it.
        if let Some(reason) = unfulfillable_artifact(tx, &execution.id, writer)? {
            // Artifact facts record before the report collection in
            // the same finish pass, so the collision can be current
            // while the writer's report fact is still owed. Settling
            // here would let the secondary collision mask the
            // request-level outcome the report records one commit
            // later (#826) — the settle waits on the fact a v2
            // dispatch always produces; a legacy v1 dispatch owes no
            // report and settles the collision directly.
            if producer_report_pending(tx, &execution.id, writer)? {
                return Ok(());
            }
            // The terminal-settle rule every other failure path applies:
            // a pending or unknown delivery-bound intent may still be
            // drained, and it must not land under an already-recorded
            // failure. The reconciling `host_action_result` — or the
            // sweep's level-triggered re-assessment — re-runs this check
            // once the outbox settles.
            if defer_terminal_while_outstanding(
                tx,
                &execution.work_id,
                &execution.id,
                "artifact_unfulfillable",
            )? {
                return Ok(());
            }
            return fail_terminal(
                tx,
                execution,
                "artifact_unfulfillable",
                &reason,
                now_unix_seconds,
            );
        }
    }
    if pause_for_undispositioned_findings(tx, config, execution, now_unix_seconds)? {
        return Ok(());
    }
    let work = tx
        .work(&execution.work_id)?
        .ok_or_else(|| StoreError::Internal {
            detail: "execution without work".into(),
        })?;
    // #893: target movement during a running review discards the result
    // (bind_review rejects the superseded target and seals nothing) and
    // would otherwise leave the Execution in waiting|reconciliation with
    // no automatic reassessment until a budget expires. The same seam
    // covers a sealed same-head round superseded by a target-branch-only
    // move (#860): when the enabled review lane has no current-target
    // round, no pending or in-flight Review owns the obligation, and
    // either a sealed complete moved-target round or a completed stale
    // same-head Review result exists, request a fresh Review for the
    // current target. The stale regression evidence stays history; a
    // stale seal is never accepted. The reassessment replaces the stale
    // round's charge instead of consuming an additional review round,
    // and its automatic count is bounded per change, so external target
    // movement alone cannot exhaust `max_review_rounds` or wedge the
    // lane.
    if review_target_move_reassessment_context(tx, &work, execution, true)?.is_some() {
        // The admission seam enforces the terminal budget gates before
        // the per-change automatic reassessment bound and records the
        // reassessment decision, so the assess-completion mint and the
        // direct queued continuations share one ordering and one record.
        admit_queued_reassessment(
            tx,
            config,
            &execution.id,
            InvocationRole::Review,
            now_unix_seconds,
        )?;
        return Ok(());
    }
    // #860: a target-branch-only move leaves the same head covered only
    // by a sealed round bound to the old target revision. When the
    // enabled review lane has no current-target round and no
    // undispositioned findings held the gate above, re-enter the review
    // lane for the current target through the ordinary admission seam
    // instead of holding the waiting Execution forever. A Review already
    // bound to the current target (or a live, non-refused pending Review
    // request) owns the obligation — never mint a duplicate. The #893 block above owns the
    // unowned target-move reassessment; this branch keeps the transient
    // current-target retry path.
    if let Some(target) = current_target(tx, &work.id)?
        && tx
            .spec(&work.id, Some(work.approved_spec))?
            .is_some_and(|spec| spec.payload.lanes.code_review)
        && latest_round_for_target(tx, &work.id, &target)?.is_none()
        && let Some(moved_round) = latest_complete_round_for_moved_target(tx, &work.id, &target)?
    {
        let pending_review = live_pending_review_request(tx, &execution.id, &invocations)?;
        let mut bound_current = false;
        if !pending_review {
            for i in &invocations {
                if i.role == InvocationRole::Review
                    && i.state != InvocationState::Abandoned
                    && review_binds_target(tx, i, &target)?
                {
                    bound_current = true;
                    break;
                }
            }
        }
        // A resolved transient failure bound to the current target is
        // retry-eligible under the Work-wide retry account — the normal
        // path relies on coverage re-arming, which a stale same-head
        // complete round would misclassify as covered (#860 review).
        // Mint the retry here; exhaustion falls through to the failure
        // taxonomy's named park.
        let transient_retry_owed = bound_current
            && matches!(
                newest_review_report(tx, &execution.id, &invocations, &target)?,
                Some((ref classification, ref reason_code, _))
                    if classify_review_failure(classification, reason_code.as_deref())
                        == Some(ReviewFailureClass::Transient)
            )
            && review_transient_results(tx, &work.id)? <= work.policy.unavailable_retries;
        let already_bound = pending_review || bound_current;
        // The caller above already ran the moved-target disposition gate;
        // if any undispositioned occurrence is still owed (for example a
        // future reordering of this pass), never mint past it — the
        // disposition gate (or census) owns the state instead. Once a
        // fresh review attempt exists, the stale round's occurrences no
        // longer hold the current-target obligation.
        let disposition_owed = !already_bound
            && !tx.occurrences(&moved_round.id)?.is_empty()
            && tx.judgment_for_round(&moved_round.id)?.is_none();
        if !disposition_owed && (!already_bound || transient_retry_owed) {
            admit_queued_role(
                tx,
                config,
                &execution.id,
                InvocationRole::Review,
                now_unix_seconds,
            )?;
            return Ok(());
        }
    }
    // An adopted Work has no producing writer of its own: one the
    // `adopt` Command admitted converges externally produced heads —
    // the convergence evidence below, not a producing Invocation,
    // decides completion (#382) — and a review-arm-adopted
    // (provenance-Adopted) Work never mints write-scoped stage intents:
    // its completion is the review lane's discharge alone (#311).
    let adopted = work.change_binding.is_some() || work.provenance == WorkProvenance::Adopted;
    if !adopted && producing_done.is_none() {
        // A `kind: review_arm` successor never owns a producing
        // writer either: it was minted on a terminal bound Execution
        // to collect the arm's review evidence, and that evidence —
        // a sealed complete round on the current target — is its
        // completion (#618). Holding it to a `Coding|Fix` `Done` it
        // can never record parks it `waiting` forever.
        if execution.is_review_arm_successor() {
            return assess_review_arm_discharge(tx, config, &work, execution, now_unix_seconds);
        }
        return Ok(());
    }
    // The producing writer's collected terminal report is the produce
    // lane's own verdict that this Invocation's declared set can never
    // be satisfied: `failure`/`unavailable` are the report contract's
    // no-retry classes (v0.3 §6.1), so parked on a produce-pending
    // wait the Execution would hold until the runtime bound with no
    // lane in flight (#641). The protocol's failure mapping splits
    // the two: `failure` is permanent — settle `failed` so the
    // confirmed-failure attention carries the retry/repair decision —
    // while `unavailable` is environment repair, so the Execution
    // pauses with an operator prerequisite over the writer's
    // already-recorded stop proof. The consult above already applied
    // that disposition ahead of the artifact gates — it is the
    // request-level outcome, never masked by secondary artifact state
    // (#826), and `maybe_publish` consults the same helper so the
    // outcome is identical whichever level-triggered pass observes
    // the wedge first. A writer whose produce evidence already landed
    // is left to the publish lane; `success`/`negative`/`invalid`/
    // `absent` reports stay the lane's own evidence question — an
    // absent report's deliberate park included — except that a
    // terminally-empty produce is the #577 requeue wedge whatever a
    // non-terminal report carries.
    if execution.waiting_reason == Some(WaitingReason::Reconciliation)
        && let Some(writer) = producing_done.map(|i| &invocations[i])
        && artifact_digests(tx, &execution.id, writer)?.is_empty()
    {
        // No terminal disposition in the accepted report: a clean
        // empty produce — every durable produce record settled
        // `nothing_produced` — is the bounded-requeue wedge #577
        // owns, decided here so the report class can never change the
        // clean-exit outcome the requeue is premised on.
        if settled_empty_produce(tx, writer)? {
            // The same drain rule the terminal arm applies: a pending
            // or unknown delivery-bound intent reconciles first — the
            // requeue mints no fresh producing request ahead of the
            // write the lane still owes. `maybe_publish` holds this
            // ordering too: its empty-produce branch sits behind the
            // outstanding-actions gate at the top of the pass.
            if defer_while_outstanding(
                tx,
                &execution.work_id,
                &execution.id,
                "empty-produce requeue",
            )? {
                return Ok(());
            }
            return requeue_empty_produce(tx, config, execution, &writer.role, now_unix_seconds);
        }
    }
    // A `Done` review Invocation whose accepted report classified
    // `Invalid` solely for `limit_exceeded` can never land its declared
    // set or its round — the refusal is permanent under the request's
    // sealed binding, so the declared-set gate below would park the
    // Execution `waiting` until the runtime bound for evidence that
    // cannot arrive (#670). The producing and invariant-check lanes'
    // identical rows settle the same way, under the same defer rule
    // every terminal settle applies. A lane already satisfied by a
    // sealed complete round is never displaced by a later refusal.
    if let Some(target) = current_target(tx, &work.id)?
        && review_limit_exceeded(tx, &execution.id, &invocations, &target)?
        && !review_lane_satisfied(tx, &work.id, &target)?
    {
        // #312: the terminal collection refusal is an `inconclusive`
        // verdict — its obligation commits before the defer check so
        // the fresh vehicle itself holds the terminal settle until
        // delivery resolves.
        crate::publication::commit_publication(
            tx,
            &work,
            &target,
            crate::publication::PublicationVerdict::Inconclusive,
            0,
            &[],
            &execution.id.0,
            None,
            Some(execution),
            now_unix_seconds,
        )?;
        if defer_terminal_while_outstanding(
            tx,
            &work.id,
            &execution.id,
            "collection_limit_exceeded",
        )? {
            return Ok(());
        }
        return fail_terminal(
            tx,
            execution,
            "collection_limit_exceeded",
            "review collection exceeded the deliverable bound; \
             a bound change plus retry mints new limits",
            now_unix_seconds,
        );
    }
    // The #320 reviewer/judge failure taxonomy: the newest `Done`
    // review's durable class decides — a `Transient` failure inside
    // the Work-wide `recovery.unavailable_retries` account is left
    // to the coverage scan's re-arm with no settle record, while
    // exhaustion and every deterministic class parks the Execution
    // with a named verdict instead of wedging `waiting` until the
    // runtime bound or degrading to a generic failure. A lane
    // already satisfied by a sealed complete round is never
    // displaced by a later refusal.
    let review_lane_declared = tx
        .spec(&work.id, Some(work.approved_spec))?
        .is_some_and(|spec| spec.payload.lanes.code_review);
    if review_lane_declared
        && let Some(target) = current_target(tx, &work.id)?
        && !review_lane_satisfied(tx, &work.id, &target)?
        && settle_review_failure(
            tx,
            config,
            &work,
            execution,
            &invocations,
            &target,
            now_unix_seconds,
        )?
    {
        return Ok(());
    }
    // Only the latest resolved writer's declared set gates: a
    // superseded writer's declared set is stale exactly like its facts
    // (WC-REV-01) — the obligation moved to the successor that
    // replaced it, and a collision or absence bound to its own
    // identity can never be re-reported, so gating on it would park
    // the Execution in `waiting` until the runtime bound.
    for (index, invocation) in invocations.iter().enumerate() {
        // Only declared artifacts gate completion: a read-only role
        // (the invariant check) records an explicitly empty required
        // set — its lifecycle and receipts are the evidence.
        let superseded_writer = matches!(
            invocation.role,
            InvocationRole::Coding | InvocationRole::Fix
        ) && Some(index) != producing_done;
        if invocation.state == InvocationState::Done
            && !superseded_writer
            && !invocation.required_artifacts.is_empty()
            && artifact_digests(tx, &execution.id, invocation)?.is_empty()
        {
            return Ok(());
        }
    }
    // The newest producing writer's produced revision must be durable
    // before anything settles (Stage C, M01): a newer `Done` writer
    // whose handoff is still in flight means an uncommitted revision
    // exists — an older acknowledged artifact can never carry
    // `succeeded` over it, whatever the lane configuration says.
    if matches!(
        newest_producing_artifact(tx, &work.id)?,
        ProducingArtifactState::Pending
    ) {
        return Ok(());
    }
    let spec = tx
        .spec(&work.id, Some(work.approved_spec))?
        .ok_or_else(|| StoreError::Internal {
            detail: "work without spec".into(),
        })?;
    // Required stage effects: a `push_ref` whose receipt proves the
    // produced revision landed, and an `open_change_request` whose
    // receipt opened the change. Both must be `applied` with matching
    // normalized facts — recorded at receipt time. An adopted Work
    // mints neither — provenance binds at creation and can never be
    // promoted — so the stage-effect gate does not apply to it.
    let intents = tx.action_intents()?;
    let push_applied = intents.iter().any(|i| {
        i.work_id == work.id
            && matches!(i.action, HostAction::PushRef { .. })
            && i.status == HostActionStatus::Applied
    });
    let open_applied = adopted || open_change_stage_live(tx, &work.id)?;
    // An adopted Work never owes the open stage — the change request
    // exists externally — and owes the push stage only once a producing
    // Invocation has something to republish (#382). A review-arm-adopted
    // Work has no producing writer at all, so the gate never applies
    // (#311).
    let stages_satisfied = if adopted {
        producing_done.is_none() || push_applied
    } else {
        push_applied && open_applied
    };
    if !stages_satisfied {
        return Ok(());
    }
    if intents.iter().any(|i| {
        i.work_id == work.id
            && matches!(
                i.status,
                HostActionStatus::Pending | HostActionStatus::Unknown { .. }
            )
    }) {
        return Ok(());
    }
    let Some(target) = current_target(tx, &work.id)? else {
        return Ok(());
    };
    // `succeeded` binds only the head the newest applied `push_ref`
    // actually delivered: the receipt's `RefPublished` read-back is the
    // durable published-head record. A recorded position naming a
    // different revision proves the change's head moved past the
    // verified and reviewed target — the r5-D1 ordering hole, where a
    // post-judgment produce re-run's push applied while the `ChangeHead`
    // observation still lagged a source read, and `succeeded` recorded
    // "verified target b6e645c" beside a PR head that was already
    // `2a82301`. Hold success here: the move arrives as `ChangeHead`,
    // re-binds `current_target`, and every lane gate below re-evaluates
    // on the new head before it can confirm.
    if intents
        .iter()
        .filter(|i| {
            i.work_id == work.id
                && i.status == HostActionStatus::Applied
                && matches!(i.action, HostAction::PushRef { .. })
        })
        .max_by_key(|i| i.created_seq)
        .is_some_and(|push| {
            push.effects.iter().any(|effect| {
                matches!(
                    effect,
                    NormalizedEffectFact::RefPublished { observed, .. }
                        if observed != &target.head
                )
            })
        })
    {
        return Ok(());
    }
    let observations = tx.observations_for_work(&work.id)?;
    // Declared checks: latest conclusion per named check on the current
    // head must be `success`.
    let mut checks: BTreeMap<&str, (i64, usize, CheckConclusion)> = BTreeMap::new();
    for (index, o) in observations.iter().enumerate() {
        if let ObservationFact::Check {
            change,
            head,
            check_id,
            conclusion,
            ..
        } = &o.fact
            && change == &target.change
            && head == &target.head
        {
            let replace = checks
                .get(check_id.as_str())
                .is_none_or(|(t, i, _)| (*t, *i) < (o.observed_unix_seconds, index));
            if replace {
                checks.insert(
                    check_id.as_str(),
                    (o.observed_unix_seconds, index, conclusion.clone()),
                );
            }
        }
    }
    for check_id in &spec.payload.required_checks {
        if !checks
            .get(check_id.as_str())
            .is_some_and(|(_, _, c)| c == &CheckConclusion::Success)
        {
            return Ok(());
        }
    }
    // Review lane: the current sealed complete round for this target has
    // zero occurrences, or every occurrence is dispositioned
    // accept/dismiss in a judgment on that round.
    if spec.payload.lanes.code_review && !review_lane_satisfied(tx, &work.id, &target)? {
        return Ok(());
    }
    // Invariant lane: the *latest* assessment on the current target is
    // complete with every item positive AND the newest invariant-check
    // Invocation recorded after the latest producing Invocation exited
    // 0. A superseded positive assessment never counts — a newer check
    // reporting a violation, an incomplete run, or nothing at all
    // displaces it as the lane's deciding evidence. The assessment
    // fact alone never substitutes for the check's own durable record.
    // Disabled lanes count nothing either way.
    //
    // Under a v2 dispatch the deciding evidence tightens (#653): the
    // check must carry an accepted `success`/`negative` report — a
    // report still owed, or one the repair/recheck pass owns
    // (`failure`/`invalid`/`absent`/`unavailable`), holds the gate
    // closed — bound to the current head (a check on the pending
    // produced revision waits for publication to land it; a stale
    // subject waits for the recheck), and the counted assessment is
    // the one bound to the check's own Invocation. A v1 dispatch has
    // no report surface and keeps the legacy unbound read.
    //
    // Mechanical settlement is evaluated ahead of the checker gate
    // (#602): a fully proof-bound set whose stamped items all resolve
    // `Positive` on durable verification rows is satisfied with no
    // `invariant_check` Invocation owed — the minted `Assessment` is
    // the durable record — and a conclusive bound `Fail` records the
    // same repair pause a negative report earns. Anything unresolved
    // leaves the whole checker gate in force.
    let mechanical = mechanical_lane_settle(
        tx,
        config,
        &work,
        execution,
        now_unix_seconds,
        check_failure_ingest,
    )?;
    match mechanical {
        // A recorded nonpositive disposition or a pending-evidence hold
        // ends the completion read for this pass — and pending machine
        // evidence is never a reason to consult the checker path
        // (Stage B, D-1).
        MechanicalSettle::Violated | MechanicalSettle::Nonpositive | MechanicalSettle::Hold => {
            return Ok(());
        }
        MechanicalSettle::Proven | MechanicalSettle::Checker => {}
    }
    // A `Proven` resolution answers for the newest producing
    // Invocation's produced revision — it satisfies this gate only
    // once that revision is the accepted target head. A produced
    // commit whose republish is still outstanding (a failed push
    // under persisted retry backoff, or a stage mint not yet driven)
    // holds completion the same deferred way a pending-produced
    // check does — never a `succeeded` recorded at the previous head
    // while the newest artifact never shipped (#602).
    let mechanical_satisfied = mechanical == MechanicalSettle::Proven
        && matches!(
            lane_assessed_artifact(tx, &work)?,
            Some(LaneArtifactReadiness::Ready(artifact))
                if artifact.produced == target.head.object
        );
    let mut overridden_items: Vec<String> = Vec::new();
    if spec.payload.lanes.invariant_check && !mechanical_satisfied {
        // A target the newest produced revision superseded cannot settle
        // completion on its displaced positive assessment (#915 shadow
        // review); the superseding revision owns the lane evidence.
        if lane_assessment_target(tx, &work)? != Some(target.clone()) {
            return Ok(());
        }
        let producing_pos = invocations.iter().rposition(|i| {
            matches!(i.role, InvocationRole::Coding | InvocationRole::Fix)
                && i.state == InvocationState::Done
        });
        let (producing, trailing): (Option<&Invocation>, &[Invocation]) = match producing_pos {
            Some(p) => (Some(&invocations[p]), &invocations[p + 1..]),
            // An adopted Work with no producing writer verifies the
            // adopted artifact itself: every recorded check is
            // post-admission evidence (#382).
            None if adopted => (None, &invocations),
            None => (None, &[]),
        };
        let check = trailing
            .iter()
            .rev()
            .find(|i| i.role == InvocationRole::InvariantCheck);
        let checked = match check {
            Some(c) => c.state == InvocationState::Done && check_exited_zero(tx, &execution.id, c)?,
            None => false,
        };
        if !checked {
            return Ok(());
        }
        let check = check.expect("checked implies a recorded check");
        // Item-level satisfaction under operator override (#772): a
        // `Negative` verdict counts satisfied when a recorded
        // `invariant_override` discharged it for this produced
        // revision. A Negative-judged assessment sealed `complete:false`
        // — coverage was verified exact at classify time — so the
        // discharged shape evaluates `complete` as satisfied too.
        let discharged = invariant_overrides_for(tx, &work, &target.head.object)?;
        let items_satisfied = |complete: &bool,
                               items: &Vec<crate::observation::AssessmentItem>|
         -> Option<Vec<String>> {
            assessment_items_satisfied(*complete, items, &discharged)
        };
        overridden_items = if tx.worker_request_body(&check.request_id)?.is_some() {
            let report_ready = match check_report_classification(tx, &execution.id, check)? {
                Some(ReportClassification::Success | ReportClassification::Negative) => {
                    matches!(
                        check_subject(tx, &work, &execution.id, producing, check)?,
                        CheckSubject::CurrentHead
                    )
                }
                _ => false,
            };
            if !report_ready {
                return Ok(());
            }
            if let Some(adjudication) = check_report_ref_adjudication(tx, &execution.id, check)? {
                let inconclusive: BTreeSet<&str> = adjudication
                    .inconclusive_ids
                    .iter()
                    .map(String::as_str)
                    .collect();
                let unsubstantiated = adjudication
                    .violated_ids
                    .iter()
                    .any(|id| inconclusive.contains(id.as_str()));
                if adjudication.unverifiable || unsubstantiated {
                    return Ok(());
                }
            }
            match lane_assessment(&observations, &target, Some(&check.id)) {
                Some(ObservationFact::Assessment {
                    complete, items, ..
                }) => match items_satisfied(complete, items) {
                    Some(o) => o,
                    None => return Ok(()),
                },
                _ => return Ok(()),
            }
        } else {
            match lane_assessment(&observations, &target, None) {
                Some(ObservationFact::Assessment {
                    complete, items, ..
                }) => match items_satisfied(complete, items) {
                    Some(o) => o,
                    None => return Ok(()),
                },
                _ => return Ok(()),
            }
        };
    }
    let seq = tx.alloc_seq()?;
    let mut next = execution.clone();
    next.state = ExecutionState::Succeeded;
    next.paused_waiting_reason = None;
    next.terminal_code = Some("succeeded".into());
    next.outcome = Some(Outcome {
        state: ExecutionState::Succeeded,
        code: Some("succeeded".into()),
        detail: Some(if overridden_items.is_empty() {
            format!("verified target {}", target.head)
        } else {
            // The override is honest in the success record itself: the
            // lane passed under a recorded operator discharge, never
            // because the invariant was satisfied (#772).
            format!(
                "verified target {} — under operator override: {}",
                target.head,
                overridden_items.join(", ")
            )
        }),
        evidence_refs: completion_evidence(tx, &work, &spec, execution, &target)?,
        recorded_seq: seq,
    });
    tx.apply(&Effect::UpdateExecution {
        execution: next,
        expected_state: execution.state.clone(),
    })?;
    tx.apply(&Effect::ReleaseSlot {
        execution_id: execution.id.clone(),
    })?;
    tx.apply(&Effect::DeleteReservations {
        resource_keys: resources_keys_of(tx, execution)?,
        holder: ReservationHolder::Execution {
            execution_id: execution.id.clone(),
        },
    })?;
    tx.apply(&Effect::ReleaseIssueClaims {
        work_id: work.id.clone(),
    })?;
    // A terminal Execution is never a deferred one: any stale stall
    // explanation recorded against it would otherwise keep surfacing
    // on the `capacity` Query after settlement — the same rule
    // `fail_terminal` applies.
    tx.apply(&Effect::ClearDeferral {
        execution_id: execution.id.clone(),
    })?;
    // A succeeded last Execution may leave the Work with nothing able
    // to act — the execution-less wait opens (#831).
    settle_wait(
        tx,
        &work.id,
        Some(&execution.id),
        execution.paused_since_unix_seconds,
        now_unix_seconds,
    )?;
    Ok(())
}

/// The `kind: review_arm` successor's completion rule (#618): minted
/// to collect review evidence for the arm's claimed head, it owns no
/// producing writer, so the lane gates `assess_completion` applies —
/// producing `Done`, stage effects, declared checks, invariants — can
/// never fire in its own scope. Its discharge is the review lane's
/// evidence alone: a sealed complete round on the Work's *current*
/// target, judgment-waited the same way the lane requires — a round
/// with undispositioned occurrences already paused the Execution in
/// `pause_for_undispositioned_findings`; a recorded judgment must be
/// entirely accept/dismiss, the lane's own continuation rule. Exact
/// head-matching does the stale-head work for free: `current_target`
/// re-binds to the moved head, so a round sealed on a superseded head
/// satisfies nothing and the successor waits for the new head's own
/// review — which a fresh arm admits under the same waiting vehicle.
///
/// The settle carries the bound ship's own terminal class under the
/// shared `review_discharged` code: the arm's obligation is
/// discharged, but the Work's own ship outcome stays with the
/// producing Execution — recording `succeeded` over a failed ship
/// would mark the lane's failed ship `Completed`, while recording
/// `failed` over a succeeded or cancelled ship would flip the Work's
/// phase and mint a `confirmed_failure` Attention nobody owes. The
/// class comes from the arm ledger's durable binding — a retried
/// review vehicle's input names its failed attempt, not the bound
/// ship — and an absent prior outcome stays conservative: `failed`.
/// The release tail mirrors `fail_terminal` — retires unattempted
/// intents, frees slot, reservations, and issue claims — but records
/// no `budget` RecoveryDecision: nothing here spent a bound.
fn assess_review_arm_discharge(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    work: &Work,
    execution: &Execution,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    let Some(target) = current_target(tx, &work.id)? else {
        return Ok(());
    };
    // A sealed complete round is the discharge's evidence — it is
    // not owed by a refused collection: a review whose own
    // collection sealed `Invalid` solely for `limit_exceeded` can
    // never land that round (the refusal is permanent under the
    // sealed binding), so the arm settles `failed` naming the bound
    // instead of parking on the runtime bound (#670). The bound ship
    // is already terminal and unaffected; this is the arm vehicle's
    // own outcome, under the same defer rule every terminal settle
    // applies.
    let round = latest_round_for_target(tx, &work.id, &target)?;
    if !round.as_ref().is_some_and(|r| r.completeness == "complete")
        && review_limit_exceeded(
            tx,
            &execution.id,
            &tx.invocations_for_execution(&execution.id)?,
            &target,
        )?
    {
        // #312: the arm vehicle's terminal collection refusal is an
        // `inconclusive` verdict — its obligation commits before the
        // defer check so the fresh vehicle itself holds the terminal
        // settle until delivery resolves.
        crate::publication::commit_publication(
            tx,
            work,
            &target,
            crate::publication::PublicationVerdict::Inconclusive,
            0,
            &[],
            &execution.id.0,
            None,
            Some(execution),
            now_unix_seconds,
        )?;
        if defer_terminal_while_outstanding(
            tx,
            &work.id,
            &execution.id,
            "collection_limit_exceeded",
        )? {
            return Ok(());
        }
        return fail_terminal(
            tx,
            execution,
            "collection_limit_exceeded",
            "review arm collection exceeded the deliverable bound; \
             a bound change plus retry mints new limits",
            now_unix_seconds,
        );
    }
    // The #320 taxonomy the producing lane's settle applies, under
    // the same still-owed gate: a `Transient` failure inside the
    // Work-wide account leaves the vehicle `waiting` for the
    // coverage re-arm minted under it; exhaustion and every
    // deterministic class parks the vehicle scoped to the review —
    // the bound ship's own outcome is untouched either way.
    let invocations = tx.invocations_for_execution(&execution.id)?;
    if !round.as_ref().is_some_and(|r| r.completeness == "complete")
        && settle_review_failure(
            tx,
            config,
            work,
            execution,
            &invocations,
            &target,
            now_unix_seconds,
        )?
    {
        return Ok(());
    }
    let Some(round) = round else {
        return Ok(());
    };
    if round.completeness != "complete" {
        return Ok(());
    }
    if !tx.occurrences(&round.id)?.is_empty() {
        let Some(judgment) = tx.judgment_for_round(&round.id)? else {
            return Ok(());
        };
        let all_resolved = judgment
            .decisions
            .iter()
            .all(|d| matches!(d.choice, FindingChoice::Accept | FindingChoice::Dismiss));
        if !all_resolved {
            return Ok(());
        }
    }
    // The terminal-settle rule every other failure path applies: a
    // pending or unknown delivery-bound intent may still be drained,
    // and it must not land under an already-recorded discharge. The
    // reconciling `host_action_result` — or the sweep's
    // level-triggered re-assessment — re-runs this check once the
    // outbox settles.
    if defer_terminal_while_outstanding(tx, &work.id, &execution.id, "review_discharged")? {
        return Ok(());
    }
    let spec = tx
        .spec(&work.id, Some(work.approved_spec))?
        .ok_or_else(|| StoreError::Internal {
            detail: "work without spec".into(),
        })?;
    let seq = tx.alloc_seq()?;
    let arm_id = execution
        .input
        .input
        .get("arm_id")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown");
    // The discharge closes the arm's evidence obligation only — it
    // never manufactures a new lane verdict, so it settles in the
    // bound ship's own terminal class. The class resolves from the
    // arm ledger, not the execution's input: the arm record's
    // `bound_execution_id` names the producing ship and is frozen at
    // dispatch (an armed arm never re-evaluates), while a retried
    // review vehicle's `previous_execution_outcome` names its own
    // failed attempt — `decide_retry` copies `current.outcome` — so
    // the input snapshot is only a fallback when the arm ledger names
    // no terminal class. A prior that yields no terminal class from
    // either source settles `failed`: a surfaced Attention beats a
    // hidden one.
    let bound_ship_outcome = match tx
        .arms_for_work(&work.id)?
        .into_iter()
        .find(|a| a.arm_id == arm_id)
        .and_then(|a| a.bound_execution_id)
    {
        // The sealed outcome is the primary source; a terminal row
        // with no outcome still names its class from `state`.
        Some(id) => tx.execution(&id)?.and_then(|e| {
            e.outcome
                .map(|o| o.state)
                .or_else(|| e.state.is_terminal().then(|| e.state.clone()))
        }),
        None => None,
    };
    let discharged = bound_ship_outcome
        .filter(|s| s.is_terminal())
        .or_else(|| {
            execution
                .input
                .previous_execution_outcome
                .as_ref()
                .map(|o| o.state.clone())
                .filter(|s| s.is_terminal())
        })
        .unwrap_or(ExecutionState::Failed);
    let mut next = execution.clone();
    next.state = discharged.clone();
    next.waiting_reason = None;
    next.paused_waiting_reason = None;
    next.terminal_code = Some("review_discharged".into());
    next.outcome = Some(Outcome {
        state: discharged,
        code: Some("review_discharged".into()),
        detail: Some(format!(
            "review arm {arm_id} discharged on sealed round {} for {}",
            round.id, target.head
        )),
        evidence_refs: completion_evidence(tx, work, &spec, execution, &target)?,
        recorded_seq: seq,
    });
    // A terminal commit retires the Work's unattempted intents in the
    // same transaction: a dead Execution owns no live write — the
    // `fail_terminal` rule.
    retire_pending_intents(tx, &work.id)?;
    tx.apply(&Effect::UpdateExecution {
        execution: next,
        expected_state: execution.state.clone(),
    })?;
    tx.apply(&Effect::ReleaseSlot {
        execution_id: execution.id.clone(),
    })?;
    tx.apply(&Effect::DeleteReservations {
        resource_keys: resources_keys_of(tx, execution)?,
        holder: ReservationHolder::Execution {
            execution_id: execution.id.clone(),
        },
    })?;
    tx.apply(&Effect::ReleaseIssueClaims {
        work_id: work.id.clone(),
    })?;
    tx.apply(&Effect::ClearDeferral {
        execution_id: execution.id.clone(),
    })?;
    // The discharged review vehicle may be the Work's last nonterminal
    // Execution — the execution-less wait opens (#831).
    settle_wait(
        tx,
        &work.id,
        Some(&execution.id),
        execution.paused_since_unix_seconds,
        now_unix_seconds,
    )?;
    Ok(())
}

/// The typed evidence references a success Outcome must carry: the
/// approved spec, each valid artifact, each applied stage effect, the
/// current-target check and round/assessment records.
fn completion_evidence(
    tx: &dyn ReadView,
    work: &Work,
    spec: &SpecSnapshot,
    execution: &Execution,
    target: &DiffTarget,
) -> Result<Vec<EvidenceRef>, StoreError> {
    let mut refs = vec![
        EvidenceRef {
            id: format!("spec:{}:{}", work.id.0, spec.revision),
            digest: spec.digest.clone(),
        },
        EvidenceRef {
            id: format!("target:{}", work.id.0),
            digest: sha256_hex(
                "target-v1",
                &canonical_json(&serde_json::to_value(target).unwrap_or_default()),
            ),
        },
    ];
    for invocation in tx.invocations_for_execution(&execution.id)? {
        if invocation.state != InvocationState::Done {
            continue;
        }
        for (required, digest) in invocation
            .required_artifacts
            .iter()
            .zip(artifact_digests(tx, &execution.id, &invocation)?.iter())
        {
            refs.push(EvidenceRef {
                id: format!("artifact:{}:{}", invocation.id.0, required.kind),
                digest: digest.clone(),
            });
        }
    }
    for intent in tx.action_intents()? {
        if intent.work_id == work.id && intent.status == HostActionStatus::Applied {
            refs.push(EvidenceRef {
                id: format!("action:{}", intent.action_id),
                digest: intent.payload_digest.clone(),
            });
        }
    }
    if let Some(round) = latest_round_for_target(tx, &work.id, target)? {
        refs.push(EvidenceRef {
            id: format!("round:{}", round.id),
            digest: round.set_digest.clone(),
        });
    }
    // Stage C, M14: the verdict's lane evidence is traceable — the
    // `Assessment` fact the lane's judgment bound and the bound
    // `VerificationResult` rows the machine proof read are named in
    // the Outcome's evidence set.
    if spec.payload.lanes.invariant_check
        && let Some(set) = &spec.payload.invariant_set
    {
        let observations = tx.observations_for_work(&work.id)?;
        if let Some(fact) = lane_assessment(&observations, target, None) {
            refs.push(EvidenceRef {
                id: format!("assessment:{}:{}", work.id.0, target.head.object),
                digest: sha256_hex(
                    "assessment-v1",
                    &canonical_json(&serde_json::to_value(fact).unwrap_or_default()),
                ),
            });
        }
        if let Some(LaneArtifactReadiness::Ready(artifact)) = lane_assessed_artifact(tx, work)? {
            let results = tx.verification_results(&artifact.artifact_id)?;
            let mut used: BTreeMap<&str, &crate::domain::VerificationResult> = BTreeMap::new();
            for item in &set.items {
                let Some(proof) = item.proof() else {
                    continue;
                };
                for requirement in &proof.mechanical {
                    let Some(argv) = crate::domain::verification_requirement_index(requirement)
                        .and_then(|index| spec.payload.verification_argv.get(index))
                    else {
                        continue;
                    };
                    if let Some(row) =
                        newest_result_for(&results, requirement, argv, &target.head.object)
                        && row.result == VerificationOutcome::Pass
                        && !is_bound_marker(&row.environment_digest)
                    {
                        used.insert(row.id.as_str(), row);
                    }
                }
            }
            for row in used.values() {
                refs.push(EvidenceRef {
                    id: format!("verification_result:{}", row.id),
                    digest: sha256_hex(
                        "verification-result-v1",
                        &canonical_json(&serde_json::to_value(row).unwrap_or_default()),
                    ),
                });
            }
        }
    }
    Ok(refs)
}

/// The internal dispatch scan: queued Executions in committed enqueue
/// order. A deferred head never blocks later items; each deferral is
/// recorded for the `capacity` Query. Each admission runs in its own
/// savepoint, so a dispatch-time constraint, state, or capacity conflict
/// (a request-ID/slot/reservation race with another process) rolls back
/// only that item, records a retryable diagnostic, and the scan moves on
/// — the conflict rule in lifecycle.md: the loop rereads and decides
/// again instead of aborting the whole tick.
pub fn dispatch_once(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    now_unix_seconds: i64,
) -> Result<Vec<ExecutionId>, StoreError> {
    let mut clock = || now_unix_seconds;
    Ok(dispatch_scan(tx, config, &mut clock, None, None)?.admitted)
}

/// One bounded dispatch pass. The loop supplies the clock and the tick
/// deadline as facts; admission legality stays in `admit_queued`. Items
/// the deadline stops before admission stay queued — reported, never
/// silently dropped, never re-ordered. `scope` restricts the scan to one
/// Work for a diagnostic pass.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct DispatchScan {
    pub admitted: Vec<ExecutionId>,
    /// Queued items left for the next pass because the tick deadline
    /// (or a scoped pass excluding them) stopped the scan first.
    pub deferred_deadline: Vec<ExecutionId>,
}

pub fn dispatch_scan(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    clock: &mut dyn FnMut() -> i64,
    deadline: Option<i64>,
    scope: Option<&WorkId>,
) -> Result<DispatchScan, StoreError> {
    let mut scan = DispatchScan::default();
    for execution in tx.queued_executions()? {
        if let Some(work_id) = scope
            && execution.work_id != *work_id
        {
            continue;
        }
        let now_unix_seconds = clock();
        if deadline.is_some_and(|d| now_unix_seconds >= d) {
            scan.deferred_deadline.push(execution.id.clone());
            continue;
        }
        tx.begin_attempt()?;
        match admit_queued(tx, config, &execution.id, now_unix_seconds) {
            Ok(admitted_execution) => {
                tx.commit_attempt()?;
                if admitted_execution.is_some() {
                    scan.admitted.push(execution.id.clone());
                }
            }
            Err(
                e @ (StoreError::ConstraintConflict { .. }
                | StoreError::StateConflict { .. }
                | StoreError::NoFreeSlot),
            ) => {
                // The world changed under the read; partial effects from
                // this admission are rolled back and the item stays
                // queued with a diagnostic the next pass re-decides.
                tx.revert_attempt()?;
                tx.apply(&Effect::RecordDeferral {
                    execution_id: execution.id.clone(),
                    reason: "dispatch_conflict".into(),
                    diagnostic: e.to_string(),
                })?;
            }
            Err(e) => {
                tx.revert_attempt()?;
                return Err(e);
            }
        }
    }
    Ok(scan)
}

/// What one timed sweep examined and decided. Clock-derived Core
/// decisions only — the loop supplies the clock, never the transition.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct SweepReport {
    pub examined: usize,
    /// Executions moved to `stopping` by a runtime or time bound.
    pub stops_recorded: usize,
    /// Executions settled terminal: by an exhausted bound, or by a
    /// structural refusal (e.g. `artifact_unfulfillable`) the
    /// level-triggered re-assessment settled on this pass.
    pub terminal_failures: usize,
    /// Waiting Executions whose recorded evidence already satisfied
    /// every completion gate and were settled `succeeded` by the
    /// level-triggered re-assessment — no new observation required.
    pub completed: usize,
    /// Executions whose own transaction hit a store conflict; recorded
    /// against them as a `sweep_conflict` deferral and left for the
    /// next pass — one Work's conflict never aborts the phase.
    pub conflicts: Vec<ExecutionId>,
}

/// A per-item store conflict: the world changed under this item's read
/// (constraint, state, version, or capacity), so its attempt is rolled
/// back and re-decided next pass. Everything else — a store that
/// cannot be read or written at all — is a phase-level infrastructure
/// failure and still aborts the pass.
fn is_item_conflict(e: &StoreError) -> bool {
    matches!(
        e,
        StoreError::ConstraintConflict { .. }
            | StoreError::StateConflict { .. }
            | StoreError::VersionConflict { .. }
            | StoreError::NoFreeSlot
    )
}

/// Cumulative automatic seconds charged against the Work-wide ceiling:
/// elapsed since first dispatch minus human-decision waiting — the
/// recorded total plus the still-open execution-less wait
/// (`human_wait_open_since_unix_seconds`, #831): a Work whose last
/// Execution settled with nothing left to act waits on a human
/// Command, and that wait is not automatic usage either. `None` when
/// the Work never dispatched.
pub(crate) fn automatic_seconds_used(usage: &WorkUsage, now_unix_seconds: i64) -> Option<u64> {
    let first = usage.first_dispatch_unix_seconds?;
    let elapsed = (now_unix_seconds - first).max(0) as u64;
    let open_wait = usage
        .human_wait_open_since_unix_seconds
        .map_or(0, |since| (now_unix_seconds - since).max(0) as u64);
    // Only waiting recorded inside the window counts: the baseline is
    // the total at first dispatch, so pre-dispatch waiting (a queued
    // Work's execution-less wait folded on the mint) never charges
    // against it (#831). A legacy row without a baseline reads 0 and
    // keeps the pre-#831 derivation (no retroactive correction).
    let waits = usage
        .human_wait_seconds_total
        .saturating_sub(usage.human_wait_seconds_at_first_dispatch.unwrap_or(0))
        .saturating_add(open_wait);
    Some(elapsed - waits.min(elapsed))
}

/// `usage` as every ceiling gate reads it once `execution`'s still-open
/// pause closes: the unclosed span is human-decision waiting — exactly
/// what `close_wait_effects` will persist on the transition — never
/// automatic usage. Saturating like the persisted fold; a `paused_since`
/// ahead of the clock contributes nothing. Read-side only: the recorded
/// row stays untouched. The charge applies only while the Execution is
/// `paused` — a `cancelled` row deliberately retains `paused_since` for
/// audit (#710) with the span already folded into the recorded total,
/// so reading it again would double-charge the same waiting.
/// `projection::supervision`'s runtime-leg truncation follows the same
/// rule — keep the two in step if this ever changes.
pub(crate) fn usage_charging_open_pause(
    usage: &WorkUsage,
    execution: &Execution,
    now_unix_seconds: i64,
) -> WorkUsage {
    let mut usage = usage.clone();
    if execution.state == ExecutionState::Paused
        && let Some(paused_since) = execution.paused_since_unix_seconds
    {
        usage.human_wait_seconds_total = usage
            .human_wait_seconds_total
            .saturating_add((now_unix_seconds - paused_since).max(0) as u64);
    }
    usage
}

/// Timed decisions the loop owes the store: runtime limits, recovery
/// bounds, the Work-wide automatic-time ceiling, and budget exhaustion.
/// Each is a committed decision checked against the stored limit and
/// the observed clock — never silent.
pub fn sweep(
    store: &impl Store,
    config: &WorkloopConfig,
    now_unix_seconds: i64,
) -> Result<SweepReport, StoreError> {
    sweep_scoped(store, config, now_unix_seconds, None)
}

/// The sweep restricted to one Work for a diagnostic `--work` pass.
///
/// Each execution is processed under its OWN store transaction (the
/// per-Work isolation the loop design requires): a conflict on one
/// Work's attempt is rolled back, recorded against that Work as a
/// `sweep_conflict` deferral, and the pass continues with the others.
/// Only an infrastructure failure — the store itself unreadable —
/// returns `Err` and aborts the phase.
///
/// The sweep is the loop's protective enforcement — it records
/// runtime/budget stops — so it always covers every nonterminal
/// execution each pass: deferring an execution would let it run past
/// the bound the pass was meant to enforce, and the stable listing
/// order has no rotation to guarantee a deferred tail is ever
/// reached (#733 review).
pub fn sweep_scoped(
    store: &impl Store,
    config: &WorkloopConfig,
    now_unix_seconds: i64,
    scope: Option<&WorkId>,
) -> Result<SweepReport, StoreError> {
    let executions = store.transact(|tx| tx.nonterminal_executions())?;
    let mut report = SweepReport::default();
    for listed in executions {
        if let Some(work_id) = scope
            && listed.work_id != *work_id
        {
            continue;
        }
        report.examined += 1;
        let execution_id = listed.id.clone();
        match store.transact(|tx| sweep_one(tx, config, &execution_id, now_unix_seconds)) {
            Ok(SweepOutcome::Absent | SweepOutcome::Unchanged) => {}
            Ok(SweepOutcome::StopRecorded) => report.stops_recorded += 1,
            Ok(SweepOutcome::TerminalFailure) => report.terminal_failures += 1,
            Ok(SweepOutcome::Completed) => report.completed += 1,
            Err(e) if is_item_conflict(&e) => {
                store.transact(|tx| {
                    tx.apply(&Effect::RecordDeferral {
                        execution_id: execution_id.clone(),
                        reason: "sweep_conflict".into(),
                        diagnostic: e.to_string(),
                    })
                })?;
                report.conflicts.push(execution_id);
            }
            Err(e) => return Err(e),
        }
    }
    Ok(report)
}

/// What one execution's sweep attempt decided, or that it vanished
/// between the list and its own transaction.
#[derive(Debug, PartialEq, Eq)]
enum SweepOutcome {
    Absent,
    Unchanged,
    StopRecorded,
    TerminalFailure,
    Completed,
}

/// Drop any stall explanation recorded against an Execution that the
/// sweep has now resolved (a successful read, a stop, or settlement).
fn clear_deferral(tx: &mut dyn TxView, execution_id: &ExecutionId) -> Result<(), StoreError> {
    tx.apply(&Effect::ClearDeferral {
        execution_id: execution_id.clone(),
    })
}

/// Clear only a previous `sweep_conflict`: a clean sweep read resolves
/// that transient conflict, while a `dispatch_conflict` on a still-queued
/// Execution is dispatch's explanation to keep until admission re-decides.
fn clear_sweep_conflict(tx: &mut dyn TxView, execution_id: &ExecutionId) -> Result<(), StoreError> {
    let stale = tx
        .deferrals()?
        .iter()
        .any(|d| d.execution_id == *execution_id && d.reason == "sweep_conflict");
    if stale {
        clear_deferral(tx, execution_id)?;
    }
    Ok(())
}

/// A terminal decision (spent budget, a passed deadline, or a
/// structural refusal) must wait for outstanding host writes to
/// reconcile (lifecycle.md): intents are delivery-bound and would still
/// apply under a recorded failure, so the stall is recorded as
/// `outbox_reconciliation` instead of the terminal outcome. An intent that can never be attempted — `pending` under a
/// denied `host_write` grant — does not defer: there is no in-flight
/// effect to wait for. Returns true while the deferral stands.
fn defer_terminal_while_outstanding(
    tx: &mut dyn TxView,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    terminal_code: &str,
) -> Result<bool, StoreError> {
    defer_while_outstanding(
        tx,
        work_id,
        execution_id,
        &format!("terminal {terminal_code}"),
    )
}

/// Record an `outbox_reconciliation` deferral while the Work still
/// carries settlement-blocking outbox intents, naming what defers —
/// a terminal settle or an Execution-level decision like the
/// empty-produce requeue, which must wait on the outstanding intent
/// the same way a terminal outcome does: minting the re-drive ahead
/// of an unreconciled delivery-bound write would run the new
/// Invocation against a stage the lane has not finished.
fn defer_while_outstanding(
    tx: &mut dyn TxView,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    deferring: &str,
) -> Result<bool, StoreError> {
    let obligations_blocking = match tx.work(work_id)? {
        Some(work) => {
            !crate::publication::settle_blocking_publications(tx, &work)?.is_empty()
                || !crate::signal::settle_blocking_signals(tx, &work)?.is_empty()
        }
        None => false,
    };
    if crate::projection::settlement_blocking_actions(tx, work_id)?.is_empty()
        && !obligations_blocking
    {
        return Ok(false);
    }
    tx.apply(&Effect::RecordDeferral {
        execution_id: execution_id.clone(),
        reason: "outbox_reconciliation".into(),
        diagnostic: format!("{deferring} defers until outstanding host writes reconcile"),
    })?;
    // A deferred settle is decided, not recovering: left parked on
    // `artifact_recovery` the Execution would keep being selected by
    // the recovery pass — charging attempts — and could be settled by
    // the sweep as `artifact_recovery_exhausted` ahead of the outbox
    // (#826). The wait re-reasons to the outbox like every other
    // deferred terminal outcome.
    if let Some(execution) = tx.execution(execution_id)?
        && execution.waiting_reason == Some(WaitingReason::ArtifactRecovery)
    {
        let mut next = execution.clone();
        next.waiting_reason = Some(WaitingReason::Reconciliation);
        tx.apply(&Effect::UpdateExecution {
            execution: next,
            expected_state: execution.state.clone(),
        })?;
    }
    Ok(true)
}

/// One execution's sweep decision inside its own transaction. The
/// execution is re-read here so a change committed after the list was
/// taken is observed fresh, never acted on from a stale snapshot.
fn sweep_one(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    execution_id: &ExecutionId,
    now_unix_seconds: i64,
) -> Result<SweepOutcome, StoreError> {
    let Some(execution) = tx.execution(execution_id)? else {
        clear_deferral(tx, execution_id)?;
        return Ok(SweepOutcome::Absent);
    };
    if matches!(
        settle_target_observation_wait(tx, config, &execution, now_unix_seconds)?,
        TargetObservationWaitOutcome::Handled
    ) {
        let settled = tx.execution(execution_id)?.map(|e| e.state);
        clear_sweep_conflict(tx, execution_id)?;
        return Ok(match settled {
            Some(ExecutionState::Failed) => SweepOutcome::TerminalFailure,
            Some(ExecutionState::Succeeded) => SweepOutcome::Completed,
            _ => SweepOutcome::Unchanged,
        });
    }
    let work_cancelled = tx
        .work(&execution.work_id)?
        .is_some_and(|work| work.terminal_intent.is_some());
    match execution.state {
        ExecutionState::Ready | ExecutionState::Running | ExecutionState::Waiting
            if !work_cancelled =>
        {
            // Recovery bound is separate from the runtime budget.
            if matches!(
                execution.waiting_reason,
                Some(WaitingReason::ArtifactRecovery)
            ) {
                let exhausted = execution.recovery_attempts_used
                    >= execution.budget.artifact_recovery_attempts
                    || execution
                        .recovery_deadline_unix_seconds
                        .is_some_and(|d| now_unix_seconds > d);
                // An outbox-deferred settle is decided, not
                // recovering — even if some later fact re-parked the
                // wait on this lane, the deferred terminal outcome
                // still owns the settle and the recovery bound must
                // never outrun the outbox (#826).
                if exhausted
                    && tx.deferrals()?.iter().any(|d| {
                        d.execution_id == execution.id && d.reason == "outbox_reconciliation"
                    })
                {
                    return Ok(SweepOutcome::Unchanged);
                }
                if exhausted {
                    // The same report-pending rule the collision
                    // settle applies (#826): while a v2 producing
                    // writer's report fact is still owed, exhaustion
                    // would mask the request-level outcome the report
                    // carries — a stranded collection is retried by
                    // the deferred-report sweep, so the wait outlives
                    // the deadline rather than settling a masked
                    // failure. A legacy v1 writer owes no report and
                    // exhausts directly. Unlike `assess_completion`'s
                    // consult this hold does not gate on empty
                    // produce digests: it can only defer
                    // `artifact_recovery_exhausted`, never settle
                    // anything else, so a landed `Present` set loses
                    // nothing by one extra assessment tick.
                    let invocations = tx.invocations_for_execution(&execution.id)?;
                    let producing_done = invocations.iter().rev().find(|i| {
                        matches!(i.role, InvocationRole::Coding | InvocationRole::Fix)
                            && i.state == InvocationState::Done
                    });
                    if let Some(writer) = producing_done
                        && producer_report_pending(tx, &execution.id, writer)?
                    {
                        return Ok(SweepOutcome::Unchanged);
                    }
                    fail_terminal(
                        tx,
                        &execution,
                        "artifact_recovery_exhausted",
                        "bounded artifact recovery exhausted; WIP preserved",
                        now_unix_seconds,
                    )?;
                    return Ok(SweepOutcome::TerminalFailure);
                }
            }
            if execution.over_runtime(now_unix_seconds) {
                let mut next = execution.clone();
                next.state = ExecutionState::Stopping;
                next.desired_action = Some(DesiredAction::Fail);
                next.stop_cause = Some(BudgetLimit::Runtime.terminal_code().to_string());
                tx.apply(&Effect::UpdateExecution {
                    execution: next,
                    expected_state: execution.state.clone(),
                })?;
                clear_deferral(tx, execution_id)?;
                return Ok(SweepOutcome::StopRecorded);
            }
        }
        ExecutionState::Stopping => {
            // #864: a stopping Execution with no request and no
            // Invocation never had a writer — the empty writer set is
            // the stop proof. The supervisor drives the same settle,
            // but this level-triggered arm keeps a missed observation
            // (or a tick that stopped at the deadline) from stranding
            // the state and its capacity slot forever.
            if settle_writerless_stop_in_tx(tx, config, &execution, now_unix_seconds)? {
                let settled = tx.execution(&execution.id)?.map(|e| e.state);
                clear_sweep_conflict(tx, execution_id)?;
                return Ok(match settled {
                    Some(ExecutionState::Failed) => SweepOutcome::TerminalFailure,
                    _ => SweepOutcome::Unchanged,
                });
            }
        }
        ExecutionState::Queued => {
            // An absolute deadline would be checked here; v0.1 has
            // none configured. Queue time never consumes runtime.
        }
        ExecutionState::Paused if !work_cancelled => {
            // The runtime deadline is an active-time bound: paused wall
            // time never consumes it (#710), so it binds a `paused`
            // Execution only when the active clock was already spent
            // before the pause — `resume`, recovery-intent firing and
            // admission all refuse to continue, so the Execution
            // settles instead of parking. The pause already
            // proves no writer can act; only an outstanding host write
            // defers the terminal commit.
            if execution.over_runtime(now_unix_seconds)
                && let Some(work) = tx.work(&execution.work_id)?
            {
                let limit = BudgetLimit::Runtime;
                if defer_terminal_while_outstanding(
                    tx,
                    &work.id,
                    &execution.id,
                    limit.terminal_code(),
                )? {
                    return Ok(SweepOutcome::Unchanged);
                }
                // No Command carried a note; a pending one survives
                // recorded on the terminal row for audit (#704).
                let (effects, _seq, _version) = paused_limit_effects(
                    tx,
                    &work,
                    &execution,
                    limit,
                    execution.resume_note.as_deref(),
                    now_unix_seconds,
                )?;
                for effect in &effects {
                    tx.apply(effect)?;
                }
                return Ok(SweepOutcome::TerminalFailure);
            }
        }
        _ => {}
    }
    // The Work-wide automatic-time ceiling: cumulative automatic
    // seconds across the whole Execution chain. It supplements
    // the per-Execution runtime bound and prohibits new attempts;
    // it does not itself establish termination.
    if !work_cancelled
        && matches!(
            execution.state,
            ExecutionState::Queued
                | ExecutionState::Ready
                | ExecutionState::Running
                | ExecutionState::Waiting
        )
    {
        let work = tx.work(&execution.work_id)?;
        let usage = tx.work_usage(&execution.work_id)?;
        if let (Some(work), Some(usage)) = (work, usage)
            && let Some(automatic) = automatic_seconds_used(&usage, now_unix_seconds)
            && automatic > work.policy.automatic_time_limit_seconds
        {
            match execution.state {
                ExecutionState::Queued => {
                    // The same rule admission applies at the
                    // request-creation seam: the terminal outcome waits
                    // for outstanding host writes to reconcile.
                    if defer_terminal_while_outstanding(
                        tx,
                        &work.id,
                        &execution.id,
                        "automatic_time_exhausted",
                    )? {
                        return Ok(SweepOutcome::Unchanged);
                    }
                    fail_terminal(
                        tx,
                        &execution,
                        "automatic_time_exhausted",
                        "Work-wide automatic time limit reached",
                        now_unix_seconds,
                    )?;
                    return Ok(SweepOutcome::TerminalFailure);
                }
                _ => {
                    let mut next = execution.clone();
                    next.state = ExecutionState::Stopping;
                    next.desired_action = Some(DesiredAction::Fail);
                    next.stop_cause = Some("automatic_time_exhausted".into());
                    tx.apply(&Effect::UpdateExecution {
                        execution: next,
                        expected_state: execution.state.clone(),
                    })?;
                    clear_deferral(tx, execution_id)?;
                    return Ok(SweepOutcome::StopRecorded);
                }
            }
        }
    }
    // Level-triggered completion re-assessment: a Waiting Execution
    // whose evidence set became complete through a path that produced
    // no new observation — a deduplicated or lost delivery, a
    // command-side decision like `judge-findings`, or any producer
    // gap — would otherwise park forever, because `assess_completion`
    // runs only inside observation ingest. Re-running it here
    // re-derives every gate from the durable record under the same
    // transaction; it can never succeed on stale, partial, or
    // superseded-target evidence. A re-assessment that instead
    // settles the Execution terminal — the artifact-collision
    // refusal, for one — is a terminal outcome the report counts,
    // never an unchanged pass. Protective bounds above keep
    // precedence: an Execution this sweep stops or fails never
    // reaches re-assessment in the same pass.
    if execution.state == ExecutionState::Waiting {
        // The publish seam is level-triggered for the same reason:
        // handoff verification records its result rows directly, so a
        // conclusive rerun lands with no observation and nothing
        // re-drives the invariant lane — the re-mint for evidence the
        // satisfied check never judged (#469) — unless the sweep runs
        // the same `maybe_publish` pass the observation paths do.
        maybe_publish(tx, config, &execution, now_unix_seconds)?;
        let Some(execution) = tx.execution(&execution.id)? else {
            return Ok(SweepOutcome::Absent);
        };
        if execution.state == ExecutionState::Failed {
            return Ok(SweepOutcome::TerminalFailure);
        }
        // A re-minted check moved the Execution back to `ready` — its
        // lane now belongs to the new check's evidence, not to this
        // pass's re-assessment.
        if execution.state == ExecutionState::Waiting {
            assess_completion(tx, config, &execution, now_unix_seconds, false)?;
            match tx.execution(&execution.id)?.map(|e| e.state) {
                Some(ExecutionState::Succeeded) => return Ok(SweepOutcome::Completed),
                Some(ExecutionState::Failed) => return Ok(SweepOutcome::TerminalFailure),
                _ => {}
            }
        }
    }
    clear_sweep_conflict(tx, execution_id)?;
    Ok(SweepOutcome::Unchanged)
}

fn fail_terminal(
    tx: &mut dyn TxView,
    execution: &Execution,
    code: &str,
    detail: &str,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    let seq = tx.alloc_seq()?;
    let mut next = execution.clone();
    next.state = ExecutionState::Failed;
    next.paused_waiting_reason = None;
    next.terminal_code = Some(code.to_string());
    next.outcome = Some(Outcome {
        state: ExecutionState::Failed,
        code: Some(code.to_string()),
        detail: Some(detail.to_string()),
        evidence_refs: vec![],
        recorded_seq: seq,
    });
    // A terminal commit retires the Work's unattempted intents in the
    // same transaction: a dead Execution owns no live write, and a
    // `pending` row left behind would fire under whatever Execution
    // identity a later drain finds (#576).
    retire_pending_intents(tx, &execution.work_id)?;
    tx.apply(&Effect::UpdateExecution {
        execution: next,
        expected_state: execution.state.clone(),
    })?;
    tx.apply(&Effect::ReleaseSlot {
        execution_id: execution.id.clone(),
    })?;
    tx.apply(&Effect::DeleteReservations {
        resource_keys: resources_keys_of(tx, execution)?,
        holder: ReservationHolder::Execution {
            execution_id: execution.id.clone(),
        },
    })?;
    tx.apply(&Effect::ReleaseIssueClaims {
        work_id: execution.work_id.clone(),
    })?;
    // A terminal Execution is never a deferred one: any stale stall
    // explanation recorded against it would otherwise keep surfacing on
    // the `capacity` Query after settlement.
    tx.apply(&Effect::ClearDeferral {
        execution_id: execution.id.clone(),
    })?;
    // The Work's last nonterminal Execution going terminal opens the
    // execution-less wait (#831): from here a human Command — not the
    // machinery — owes the next move, so the span is human-decision
    // waiting recorded on the usage row.
    settle_wait(
        tx,
        &execution.work_id,
        Some(&execution.id),
        execution.paused_since_unix_seconds,
        now_unix_seconds,
    )?;
    let usage = tx
        .work_usage(&execution.work_id)?
        .unwrap_or_else(|| WorkUsage::new(&execution.work_id));
    tx.apply(&Effect::InsertRecoveryDecision {
        decision: RecoveryDecision {
            id: new_id("rd"),
            work_id: execution.work_id.clone(),
            execution_id: Some(execution.id.clone()),
            classification: "budget".into(),
            signature: None,
            prerequisites: vec![],
            detail: format!("{code}: {detail}"),
            usage_after: serde_json::to_value(&usage).unwrap_or_default(),
            seq,
        },
    })?;
    Ok(())
}

/// Outcome of one bounded recovery-scheduling pass. Nothing here is
/// inferred: every transition is decided from recorded state under the
/// same guards the Command path applies.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct RecoveryScan {
    /// Intents fired (`consumed` recorded before any re-entry).
    pub consumed: usize,
    /// Of those, Executions requeued through the queue.
    pub requeued: usize,
    /// Of those, Executions settled terminal instead (spent budget or
    /// Work-wide automatic-time ceiling).
    pub failed_terminal: usize,
    /// Intents retired because recorded evidence shows they can never
    /// fire — terminal evidence, a progressing Execution, or a missing
    /// target.
    pub retired: usize,
    /// Intents left `pending`, with the recorded reason.
    pub held: Vec<(String, String)>,
    /// Due intents the tick deadline stopped before evaluation; they
    /// fire on a later pass, never silently dropped.
    pub deferred: Vec<String>,
    /// The deadline itself stopped at least one intent — the phase
    /// report names its window's cut from this flag (#329).
    pub deadline_cut: bool,
}

/// One bounded recovery-scheduling pass (loop phase 6): consume due
/// `recovery_intents` with revalidation before any firing, ≤ `limit`
/// items per tick. A due `requeue` intent re-enters the same paused
/// Execution only when every recorded hold still allows it; evidence
/// that the intent can never fire — terminal evidence, or an
/// Execution already progressing under another path — retires it
/// instead. Intents whose hold cannot be discharged (operator
/// decision, unmet repair prerequisite, a pause still settling) stay
/// `pending` with a reason — an automatic pass never overrules an
/// explicit hold, never guesses an unknown `kind`, and never fires an
/// intent twice.
///
/// Every intent fires under its OWN store transaction (the per-Work
/// isolation the loop design requires): a conflict on one intent's
/// attempt is rolled back, recorded against that Work's Execution as a
/// `recovery_conflict` deferral, and the intent stays `pending` for
/// the next pass while the remaining intents still fire. Only an
/// infrastructure failure — the store itself unreadable — returns
/// `Err` and aborts the phase.
pub fn consume_due_recovery_intents(
    store: &impl Store,
    config: &WorkloopConfig,
    clock: &mut dyn FnMut() -> i64,
    deadline: Option<i64>,
    scope: Option<&WorkId>,
    limit: usize,
) -> Result<RecoveryScan, StoreError> {
    let mut scan = RecoveryScan::default();
    let now = clock();
    let intents = store.transact(|tx| tx.recovery_intents())?;
    // Every due intent evaluated this pass consumes the per-tick budget,
    // including the ones held by a guard (`operator_hold`, unmet
    // prerequisites, an active Execution, an unsupported kind). Only the
    // deadline-deferred intents are exempt: they were never evaluated.
    let mut evaluated: usize = 0;
    for listed in intents {
        if listed.state != crate::store::RecoveryIntentState::Pending {
            continue;
        }
        if let Some(work_id) = scope
            && listed.work_id != *work_id
        {
            continue;
        }
        if listed.due_at_unix_seconds > now {
            continue;
        }
        if evaluated >= limit {
            scan.held
                .push((listed.intent_id.clone(), "recovery_limit".into()));
            continue;
        }
        // The item bound takes attribution precedence: once it has
        // bound the pass, a later clock crossing names the remainder
        // `recovery_limit`, never a window cut (#329 review).
        if let Some(d) = deadline {
            let tick_now = clock();
            if tick_now >= d {
                scan.deadline_cut = true;
                scan.deferred.push(listed.intent_id.clone());
                continue;
            }
        }
        evaluated += 1;
        if !matches!(listed.kind.as_str(), "requeue" | "retry") {
            // Only the documented kinds fire automatically; anything
            // else waits for its owning slice rather than being guessed.
            scan.held
                .push((listed.intent_id.clone(), "unsupported_kind".into()));
            continue;
        }
        let intent_id = listed.intent_id.clone();
        match store.transact(|tx| fire_due_intent(tx, config, &intent_id, now)) {
            Ok(FireOutcome::Ignored) => {}
            Ok(FireOutcome::Retired) => scan.retired += 1,
            Ok(FireOutcome::Suppressed(reason)) | Ok(FireOutcome::Held(reason)) => {
                scan.held.push((intent_id, reason))
            }
            Ok(FireOutcome::Consumed {
                requeued,
                failed_terminal,
            }) => {
                scan.consumed += 1;
                scan.requeued += usize::from(requeued);
                scan.failed_terminal += usize::from(failed_terminal);
            }
            Err(e) if is_item_conflict(&e) => {
                // The world changed under this intent's read: the
                // conflict is recorded against the Work's Execution
                // when it has one, and the intent stays pending for
                // the next pass — never silently dropped, never
                // allowed to abort the other items.
                if let Some(execution_id) = &listed.execution_id {
                    store.transact(|tx| {
                        tx.apply(&Effect::RecordDeferral {
                            execution_id: execution_id.clone(),
                            reason: "recovery_conflict".into(),
                            diagnostic: e.to_string(),
                        })
                    })?;
                }
                scan.held.push((intent_id, "recovery_conflict".into()));
            }
            Err(e) => return Err(e),
        }
    }
    Ok(scan)
}

/// What firing one intent inside its own transaction decided.
#[derive(Debug, PartialEq, Eq)]
enum FireOutcome {
    /// The intent vanished or left `pending` between the list and this
    /// transaction — another path already owned it.
    Ignored,
    Retired,
    Held(String),
    /// The Work's equivalent-failure budget is spent: the automatic
    /// requeue is refused and recorded as suppressed. The intent stays
    /// `pending`; it is never silently consumed.
    Suppressed(String),
    Consumed {
        requeued: bool,
        failed_terminal: bool,
    },
}

/// Fire one intent, keeping the recorded suppression state honest:
/// any outcome other than `Suppressed` (and other than `Ignored`,
/// which means nothing was learned) drops a stale
/// `equivalent_failure_suppressed` deferral for this intent's
/// Execution, so the capacity Query never shows a stall explanation
/// for a condition that no longer holds. The re-read and revalidation
/// happens in `fire_due_intent_inner`.
fn fire_due_intent(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    intent_id: &str,
    now: i64,
) -> Result<FireOutcome, StoreError> {
    let outcome = fire_due_intent_inner(tx, config, intent_id, now)?;
    if !matches!(outcome, FireOutcome::Suppressed(_) | FireOutcome::Ignored)
        && let Some(execution_id) = tx
            .recovery_intents()?
            .into_iter()
            .find(|i| i.intent_id == intent_id)
            .and_then(|i| i.execution_id)
        && tx
            .deferrals()?
            .iter()
            .any(|d| d.execution_id == execution_id && d.reason == "equivalent_failure_suppressed")
    {
        tx.apply(&Effect::ClearDeferral { execution_id })?;
    }
    Ok(outcome)
}

/// Re-read one intent inside the firing transaction and apply the
/// documented revalidation guards before any transition, so a stale
/// list snapshot can never fire an intent twice or against a state
/// that changed since the list was taken. `consumed` is recorded
/// before the action the intent gates — within the same transaction —
/// so a crash can never fire an intent twice.
fn fire_due_intent_inner(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    intent_id: &str,
    now: i64,
) -> Result<FireOutcome, StoreError> {
    let Some(intent) = tx
        .recovery_intents()?
        .into_iter()
        .find(|i| i.intent_id == intent_id)
    else {
        return Ok(FireOutcome::Ignored);
    };
    if intent.state != crate::store::RecoveryIntentState::Pending
        || intent.due_at_unix_seconds > now
    {
        return Ok(FireOutcome::Ignored);
    }
    let Some(execution_id) = intent.execution_id.clone() else {
        retire_intent(tx, &intent, "no_execution")?;
        return Ok(FireOutcome::Retired);
    };
    let Some(execution) = tx.execution(&execution_id)? else {
        retire_intent(tx, &intent, "execution_missing")?;
        return Ok(FireOutcome::Retired);
    };
    if matches!(
        execution.state,
        ExecutionState::Succeeded | ExecutionState::Failed | ExecutionState::Cancelled
    ) {
        // Terminal evidence invalidates the intent and any stall
        // explanation a prior conflict recorded against the Execution.
        clear_deferral(tx, &execution_id)?;
        retire_intent(tx, &intent, "execution_terminal")?;
        return Ok(FireOutcome::Retired);
    }
    match intent.kind.as_str() {
        "requeue" => fire_requeue_intent(tx, &intent, &execution, now),
        "retry" => fire_retry_intent(tx, config, &intent, &execution, now),
        // The outer filter already excluded undocumented kinds; a
        // kind that arrives here anyway is held, never guessed.
        _ => Ok(FireOutcome::Held("unsupported_kind".into())),
    }
}

/// Whether a `requeue` intent's bound pin still holds: the workspace
/// checkout the Execution was paused on is preserved at the newest
/// acknowledged handoff's `produced` commit — the same pin
/// `verify_existing` compares `HEAD` to — while `current_target`
/// records the change's head. The pin comes from
/// [`latest_acknowledged_handoff`], the same Work-wide selection a
/// fresh dispatch binds: a handoff a predecessor Execution produced
/// still names the pin a successor Execution's preserved workspace
/// sits at. `Some((pinned, recorded))` when they disagree: the
/// observed head moved past the recorded pin, so the request a fire
/// would mint binds a head the workspace was never at (#592). `None`
/// while the durable record cannot name either side — no acknowledged
/// produced handoff yet, or no opened change — where nothing durably
/// proves the pin stale.
fn stale_requeue_pin(
    tx: &mut dyn TxView,
    work: &Work,
) -> Result<Option<(String, String)>, StoreError> {
    let Some(target) = current_target(tx, &work.id)? else {
        return Ok(None);
    };
    // The head is stale only when it leaves the Work's own produced
    // lineage — a move the preserved workspace can never reach. A head
    // the lineage still names — an earlier acknowledged produced, the
    // recorded base, or the head the change opened at — sits *behind*
    // the pin awaiting publish: the normal `unpublished_produced_head`
    // state, where the intent's job is re-driving the lane into the
    // hold, not dying (#589). `pinned` is the newest acknowledged
    // handoff's `produced` — [`latest_acknowledged_handoff`]'s
    // Work-wide selection, the same pin the minted request binds.
    let mut lineage: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    let mut pinned: Option<String> = None;
    let mut pinned_seq = 0;
    for execution in tx.executions_for_work(&work.id)? {
        for invocation in tx.invocations_for_execution(&execution.id)? {
            for required in &invocation.required_artifacts {
                let artifact_id = format!("{}/{}", invocation.id.0, required.kind);
                let Some(row) = tx.artifact_handoff(&artifact_id)? else {
                    continue;
                };
                if row.state != HandoffState::Acknowledged
                    || row.work_id != work.id
                    || row.produced.is_none()
                    || row.manifest_digest.is_none()
                {
                    continue;
                }
                lineage.insert(row.base.clone());
                if let Some(produced) = &row.produced {
                    lineage.insert(produced.clone());
                }
                if row.recorded_seq > pinned_seq {
                    pinned_seq = row.recorded_seq;
                    pinned = row.produced.clone();
                }
            }
        }
    }
    if let Some((_, opened_head)) = applied_opened_change(tx, &work.id)? {
        lineage.insert(opened_head);
    }
    let Some(pinned) = pinned else {
        return Ok(None);
    };
    if pinned == target.head.object || lineage.contains(&target.head.object) {
        return Ok(None);
    }
    Ok(Some((pinned, target.head.object)))
}

/// Retire one pending requeue intent whose bound pin left the Work's
/// produced lineage — the old obligation is unreachable and must not
/// stay pending under an explicit human hold (#592, #894). Returns
/// whether the intent was retired; the `requeue_pin_moved` decision
/// it records is the Attention the operator reads while the pause's
/// own holds stay on the Execution row.
fn retire_stale_requeue_pin(
    tx: &mut dyn TxView,
    intent: &RecoveryIntent,
    execution: &Execution,
    work: &Work,
) -> Result<bool, StoreError> {
    let Some((pinned, recorded)) = stale_requeue_pin(tx, work)? else {
        return Ok(false);
    };
    retire_intent(tx, intent, "bound_pin_moved")?;
    let usage = tx
        .work_usage(&work.id)?
        .unwrap_or_else(|| WorkUsage::new(&work.id));
    let seq = tx.alloc_seq()?;
    tx.apply(&Effect::InsertRecoveryDecision {
        decision: RecoveryDecision {
            id: new_id("rd"),
            work_id: work.id.clone(),
            execution_id: Some(execution.id.clone()),
            classification: "requeue_pin_moved".into(),
            signature: None,
            prerequisites: vec![RepairPrerequisite::OperatorDecision],
            detail: format!(
                "the workspace's recorded pin {pinned} is no longer the \
                 change's recorded head {recorded}; the pending requeue \
                 intent {} was dropped instead of minting a doomed \
                 invocation",
                intent.intent_id
            ),
            usage_after: serde_json::to_value(&usage).unwrap_or_default(),
            seq,
        },
    })?;
    Ok(true)
}

/// Fire a due `requeue` intent: re-enter the same `paused` Execution
/// through the queue when every recorded hold still allows it.
fn fire_requeue_intent(
    tx: &mut dyn TxView,
    intent: &RecoveryIntent,
    execution: &Execution,
    now: i64,
) -> Result<FireOutcome, StoreError> {
    // Durable Work cancellation supersedes the automatic requeue before
    // any Execution-state hold: a legacy paused/stopping/uncertain
    // Execution under a cancelled Work must retire the intent now, not
    // keep it pending and consume the per-tick recovery budget forever.
    if tx
        .work(&intent.work_id)?
        .is_some_and(|work| work.terminal_intent.is_some())
    {
        clear_deferral(tx, &execution.id)?;
        retire_intent(tx, intent, "work_cancelled")?;
        return Ok(FireOutcome::Retired);
    }
    if execution.state != ExecutionState::Paused {
        // A pause still resolving — `stopping`/`uncertain` heading for
        // `paused` — keeps its intent: it is the schedule for the pause
        // being settled, not a stale row. An Execution already
        // progressing again (queued/ready/running/waiting) was resumed
        // by another path; this intent can never fire and is retired
        // rather than left pending to consume the per-tick recovery
        // budget on every pass.
        return match execution.state {
            ExecutionState::Stopping | ExecutionState::Uncertain => {
                Ok(FireOutcome::Held("execution_active".into()))
            }
            _ => {
                retire_intent(tx, intent, "execution_progressing")?;
                Ok(FireOutcome::Retired)
            }
        };
    }
    // Equivalent-failure suppression: the Work's failure budget is
    // spent, so the automatic requeue is refused and recorded as
    // suppressed — never consumed, never silently held. A suppressed
    // `automatic_requeue` pause keeps its operator-facing surfacing
    // (`paused_judgment` Attention, `human_wait` billing): an
    // exhausted automatic account IS a human-decision hold — the
    // pause's authorization cannot spend a budget that is gone, and
    // only an operator `resume` releases it.
    if let Some(usage) = tx.work_usage(&intent.work_id)?
        && let Some(work) = tx.work(&intent.work_id)?
        && usage.equivalent_failure_streak >= work.policy.equivalent_failure_limit
    {
        // Durably record the suppression — the intent stays Pending and
        // the deferral on the Execution carries the recorded reason
        // (visible through the capacity Query), the same mechanism the
        // dispatch recovery_conflict path uses.
        tx.apply(&Effect::RecordDeferral {
            execution_id: execution.id.clone(),
            reason: "equivalent_failure_suppressed".into(),
            diagnostic: format!(
                "automatic requeue refused: equivalent-failure streak {} reached the policy limit {}",
                usage.equivalent_failure_streak, work.policy.equivalent_failure_limit
            ),
        })?;
        return Ok(FireOutcome::Suppressed(
            "equivalent_failure_suppressed".into(),
        ));
    }
    let Some(work) = tx.work(&intent.work_id)? else {
        retire_intent(tx, intent, "work_missing")?;
        return Ok(FireOutcome::Retired);
    };
    // Old obligation retirement precedes every Execution-continuation
    // hold: when the recorded pin left the Work's produced lineage the
    // pending requeue can never mint a valid invocation, so an explicit
    // `OperatorDecision` or conflict hold must not keep the dead intent
    // pending forever (#592, #894). The Execution's own holds stay on
    // its paused row; only the unreachable intent is retired with the
    // named `requeue_pin_moved` decision.
    if retire_stale_requeue_pin(tx, intent, execution, &work)? {
        return Ok(FireOutcome::Retired);
    }
    if execution
        .repair_prerequisites
        .iter()
        .any(|p| matches!(p, RepairPrerequisite::OperatorDecision))
    {
        // An explicit human hold: automatic recovery must not
        // release it, only an operator Command may.
        return Ok(FireOutcome::Held("operator_hold".into()));
    }
    // A conflict escalation recorded on the decision ledger while this
    // Execution was already held is the same human-decision class —
    // `escalate_conflict` never overwrites a held pause, so the hold
    // lives on the ledger rather than in `repair_prerequisites`. The
    // scoping mirrors the Attention derivation: only a decision
    // recorded after the current queueing (`enqueued_seq`) describes
    // the hold the operator still owes. Firing past it would mint a
    // fix carrying no conflict context and re-stamp `enqueued_seq`,
    // masking the escalation for the rest of its lifetime — an
    // identical conflict episode dedupes at ingest, so it could never
    // re-arm (#713).
    if tx.recovery_decisions(&intent.work_id)?.iter().any(|d| {
        d.execution_id.as_ref() == Some(&execution.id)
            && d.classification == "conflict_unresolvable"
            && d.seq > execution.enqueued_seq
    }) {
        return Ok(FireOutcome::Held("conflict_escalated".into()));
    }
    let unmet = prerequisites_satisfied(tx, &work, execution, now)?;
    if !unmet.is_empty() {
        return Ok(FireOutcome::Held("prerequisites_unmet".into()));
    }
    // Work-wide automatic-time ceiling: an exhausted budget can only
    // hand off, never requeue (same rule as sweep and resume). The
    // current pause has not been closed yet, so charge it as
    // human-decision waiting here — exactly what `close_wait_effects`
    // will persist on the transition. Otherwise a long human/repair
    // pause would count as automatic time and terminally fail the
    // Execution the design says must be excluded.
    let usage = tx.work_usage(&work.id)?;
    let automatic_exhausted = usage.is_some_and(|usage| {
        automatic_seconds_used(&usage_charging_open_pause(&usage, execution, now), now)
            .is_some_and(|a| a > work.policy.automatic_time_limit_seconds)
    });
    if automatic_exhausted {
        if defer_terminal_while_outstanding(
            tx,
            &work.id,
            &execution.id,
            "automatic_time_exhausted",
        )? {
            return Ok(FireOutcome::Held("outbox_reconciliation".into()));
        }
        consume_intent(tx, &intent.intent_id)?;
        fail_terminal(
            tx,
            execution,
            "automatic_time_exhausted",
            "Work-wide automatic time limit reached",
            now,
        )?;
        return Ok(FireOutcome::Consumed {
            requeued: false,
            failed_terminal: true,
        });
    }
    if let Some(limit) = paused_exhausted_limit(execution, now)
        && defer_terminal_while_outstanding(tx, &work.id, &execution.id, limit.terminal_code())?
    {
        return Ok(FireOutcome::Held("outbox_reconciliation".into()));
    }
    // An automatic firing carries no new note but must not drop a
    // pending one — it rides the Execution until a writer mint (#704).
    if let Some((effects, _seq, _version)) =
        paused_exhaustion_effects(tx, &work, execution, execution.resume_note.as_deref(), now)?
    {
        consume_intent(tx, &intent.intent_id)?;
        for effect in &effects {
            tx.apply(effect)?;
        }
        return Ok(FireOutcome::Consumed {
            requeued: false,
            failed_terminal: true,
        });
    }
    // Every hold has passed: the fire is committed.
    // #787: a `review_findings` pause armed `AutomaticRequeue` on the
    // premise that recorded decisions cover the sealed round — the
    // level-triggered premise is re-evaluated at fire time because
    // same-head growth can seal a new round while the intent waits.
    // Newly marked occurrences still earn machine decisions here; an
    // occurrence left undecided reverts the hold to the operator gate
    // instead of requeueing a default-role writer past it, and a moved
    // or still-partial covering owes a `Review` mint, never a writer.
    let pause_reason = execution.pause_reason.clone().unwrap_or_default();
    let auto_review_hold = !pause_reason.is_empty()
        && execution
            .repair_prerequisites
            .iter()
            .any(|p| matches!(p, RepairPrerequisite::AutomaticRequeue))
        && tx.recovery_decisions(&intent.work_id)?.iter().any(|d| {
            d.execution_id.as_ref() == Some(&execution.id)
                && d.classification == "review_findings"
                && d.detail == pause_reason
        });
    if auto_review_hold {
        let covering = match current_target(tx, &intent.work_id)? {
            Some(t) => latest_round_for_target(tx, &intent.work_id, &t)?,
            None => None,
        };
        // The re-check resolves to one of three continuations: the
        // recorded set still covers the round (or a judgment already
        // binds it) — fire; occurrences remain undecided — the human
        // gate re-owns the hold; nothing decisionable stands — no
        // complete round, or a clean empty one — the lane owes a
        // covering/settle pass (`Review`), never a writer mint.
        enum FirePremise {
            Resolved,
            Undecided,
            Uncovered,
        }
        let premise = match &covering {
            Some(round) if round.completeness == "complete" => {
                if tx.judgment_for_round(&round.id)?.is_some() {
                    FirePremise::Resolved
                } else {
                    let occurrences = tx.occurrences(&round.id)?;
                    if occurrences.is_empty() {
                        // A clean pass carries no decision material —
                        // vacuous coverage is not a covered fix set.
                        FirePremise::Uncovered
                    } else {
                        let mut decided: BTreeSet<String> = tx
                            .finding_decisions(&round.id)?
                            .iter()
                            .map(|d| d.occurrence_id.clone())
                            .collect();
                        for o in &occurrences {
                            if o.disposition == Some(FindingDecidability::Finding)
                                && decided.insert(o.id.clone())
                            {
                                let seq = tx.alloc_seq()?;
                                let id = tx.alloc_id("fd")?;
                                tx.apply(&Effect::InsertFindingDecision {
                                    decision: FindingDecisionRecord {
                                        id,
                                        round_id: round.id.clone(),
                                        occurrence_id: o.id.clone(),
                                        choice: FindingChoice::Fix,
                                        actor_id: AUTO_DISPOSITION_ACTOR.into(),
                                        rationale: Some(
                                            "producer marked the finding decidable; the lane \
                                             recorded the fix disposition on its authority"
                                                .into(),
                                        ),
                                        seq,
                                    },
                                })?;
                            }
                        }
                        if occurrences.iter().all(|o| decided.contains(&o.id)) {
                            FirePremise::Resolved
                        } else {
                            FirePremise::Undecided
                        }
                    }
                }
            }
            _ => FirePremise::Uncovered,
        };
        match premise {
            FirePremise::Resolved => {
                // Fall through — `paused_requeue_effects` materializes
                // the covering judgment and wires the Fix role, or the
                // recorded judgment already carries it.
            }
            FirePremise::Undecided => {
                let mut next = execution.clone();
                next.repair_prerequisites = vec![RepairPrerequisite::OperatorDecision];
                next.pause_reason = Some("review findings require human disposition".into());
                tx.apply(&Effect::UpdateExecution {
                    execution: next,
                    expected_state: ExecutionState::Paused,
                })?;
                let usage = tx
                    .work_usage(&intent.work_id)?
                    .unwrap_or_else(|| WorkUsage::new(&intent.work_id));
                let seq = tx.alloc_seq()?;
                tx.apply(&Effect::InsertRecoveryDecision {
                    decision: RecoveryDecision {
                        id: new_id("rd"),
                        work_id: intent.work_id.clone(),
                        execution_id: Some(execution.id.clone()),
                        classification: "review_findings".into(),
                        signature: None,
                        prerequisites: vec![RepairPrerequisite::OperatorDecision],
                        detail: "a newer sealed round's occurrences outlived the \
                                 recorded coverage; the hold reverts to the \
                                 operator gate"
                            .into(),
                        usage_after: serde_json::to_value(&usage).unwrap_or_default(),
                        seq,
                    },
                })?;
                consume_intent(tx, &intent.intent_id)?;
                return Ok(FireOutcome::Consumed {
                    requeued: false,
                    failed_terminal: false,
                });
            }
            FirePremise::Uncovered => {
                // A moved head, a still-partial cover, or a clean empty
                // round owes a covering/settle pass — the requeue
                // admits `Review`, never a writer.
                let mut requeue_execution = execution.clone();
                requeue_execution.next_role = Some(InvocationRole::Review);
                let (effects, _seq, _version) = paused_requeue_effects(
                    tx,
                    &work,
                    &requeue_execution,
                    execution.resume_note.as_deref(),
                    now,
                )?;
                consume_intent(tx, &intent.intent_id)?;
                for effect in &effects {
                    tx.apply(effect)?;
                }
                return Ok(FireOutcome::Consumed {
                    requeued: true,
                    failed_terminal: false,
                });
            }
        }
    }
    let (effects, _seq, _version) =
        paused_requeue_effects(tx, &work, execution, execution.resume_note.as_deref(), now)?;
    consume_intent(tx, &intent.intent_id)?;
    for effect in &effects {
        tx.apply(effect)?;
    }
    Ok(FireOutcome::Consumed {
        requeued: true,
        failed_terminal: false,
    })
}

/// Fire a due `retry` intent: re-drive the publication chain for a
/// still-`waiting` Execution so the failed stage effect re-issues on
/// the persisted backoff. Every guard a `requeue` applies that can
/// block an automatic action applies here too — an explicit hold and
/// an active Execution hold the intent, terminal evidence retires it,
/// and the transport budget is re-checked against the durable counter.
fn fire_retry_intent(
    tx: &mut dyn TxView,
    config: &WorkloopConfig,
    intent: &RecoveryIntent,
    execution: &Execution,
    now: i64,
) -> Result<FireOutcome, StoreError> {
    // Durable Work cancellation supersedes the automatic retry before
    // any Execution-state hold: a legacy paused/stopping/uncertain
    // Execution under a cancelled Work retires the intent now instead
    // of holding it pending forever.
    if tx
        .work(&intent.work_id)?
        .is_some_and(|work| work.terminal_intent.is_some())
    {
        clear_deferral(tx, &execution.id)?;
        retire_intent(tx, intent, "work_cancelled")?;
        return Ok(FireOutcome::Retired);
    }
    if execution.state == ExecutionState::Paused {
        if execution
            .repair_prerequisites
            .iter()
            .any(|p| matches!(p, RepairPrerequisite::OperatorDecision))
        {
            // An explicit human hold: automatic recovery must not
            // release it, only an operator Command may.
            return Ok(FireOutcome::Held("operator_hold".into()));
        }
        // A repair pause owns the next move; the effect cannot be
        // re-issued while the Execution is held.
        return Ok(FireOutcome::Held("execution_paused".into()));
    }
    if execution.state != ExecutionState::Waiting {
        // Progressing or settling elsewhere; the intent stays visible
        // and pending, never forced.
        return Ok(FireOutcome::Held("execution_active".into()));
    }
    let Some(work) = tx.work(&intent.work_id)? else {
        retire_intent(tx, intent, "work_missing")?;
        return Ok(FireOutcome::Retired);
    };
    // The transport account is re-checked against the durable counter:
    // a budget spent after scheduling means the receipt path already
    // paused for a human — the intent is refused, never consumed.
    if let Some(usage) = tx.work_usage(&intent.work_id)?
        && usage.transport_retries_used > work.policy.transport_max_retries
    {
        tx.apply(&Effect::RecordDeferral {
            execution_id: execution.id.clone(),
            reason: "transport_budget_exhausted".into(),
            diagnostic: format!(
                "automatic retry refused: transport retries {} exceed the policy limit {}",
                usage.transport_retries_used, work.policy.transport_max_retries
            ),
        })?;
        return Ok(FireOutcome::Suppressed("transport_budget_exhausted".into()));
    }
    // `consumed` is recorded before the re-issue acts: a crash between
    // firing and the next receipt can never fire the intent twice.
    consume_intent(tx, &intent.intent_id)?;
    maybe_publish(tx, config, execution, now)?;
    Ok(FireOutcome::Consumed {
        requeued: false,
        failed_terminal: false,
    })
}

/// Record the intent consumed before the action it gates — the mark
/// precedes the action inside the same transaction.
fn consume_intent(tx: &mut dyn TxView, intent_id: &str) -> Result<(), StoreError> {
    tx.apply(&Effect::UpdateRecoveryIntent {
        intent_id: intent_id.to_string(),
        state: crate::store::RecoveryIntentState::Consumed,
        retirement_reason: None,
        evidence_generation: None,
    })
}

/// The evidence generation a retirement is decided from: the Work's
/// current version when it is readable, otherwise the intent's own
/// scheduling generation (the only evidence left when its Work is
/// gone). Never older than the intent's generation in normal operation,
/// so the store's stale-generation guard only refuses decisions built
/// from an older snapshot.
fn intent_retirement_generation(
    tx: &mut dyn TxView,
    intent: &RecoveryIntent,
) -> Result<u64, StoreError> {
    Ok(tx
        .work(&intent.work_id)?
        .map(|work| work.version)
        .unwrap_or(intent.generation))
}

fn retire_intent(
    tx: &mut dyn TxView,
    intent: &RecoveryIntent,
    reason: &str,
) -> Result<(), StoreError> {
    let evidence_generation = intent_retirement_generation(tx, intent)?;
    tx.apply(&Effect::UpdateRecoveryIntent {
        intent_id: intent.intent_id.clone(),
        state: crate::store::RecoveryIntentState::Retired,
        retirement_reason: Some(reason.to_string()),
        evidence_generation: Some(evidence_generation),
    })
}

#[cfg(test)]
mod lifecycle_tests {
    use super::*;

    fn remote_run(phase: &str, seq: i64) -> crate::executor::VerificationRunRecord {
        crate::executor::VerificationRunRecord {
            verification_id: "verify/a.json".into(),
            artifact_id: "a.json".into(),
            endpoint_id: "edge-1".into(),
            bound_incarnation_id: "inc-1".into(),
            endpoint_identity_digest: "e".repeat(64),
            protocol_version: "taisan.executor/1".into(),
            capabilities_digest: "0".repeat(64),
            launch_config_digest: "0".repeat(64),
            request_digest: "0".repeat(64),
            deadline_unix_seconds: 1_800_000_000,
            phase: phase.into(),
            stop_intent: false,
            collection_body: None,
            collection_digest: None,
            detail: None,
            updated_seq: seq,
        }
    }

    fn deferred_row(
        class: &str,
        argv: &[String],
        produced: &str,
    ) -> crate::domain::VerificationResult {
        crate::domain::VerificationResult {
            id: String::new(),
            artifact_id: "a.json".into(),
            requirement: "verification_argv[0]".into(),
            argv: argv.to_vec(),
            produced: produced.into(),
            environment_digest: crate::domain::deferred_bound_marker(class, "edge-1"),
            result: crate::domain::VerificationOutcome::Inconclusive,
            output: format!("deferred ({class})"),
            recorded_seq: 1,
        }
    }

    /// #915 shadow review round 4 FIND-005: when the accepted head
    /// claim is outside the Work stream, a distinct global head
    /// timestamp decides direction; a same-second tie leaves the
    /// ownership fallback unresolved.
    #[test]
    fn direction_falls_back_to_change_head_timestamp_for_global_head_claim() {
        assert_eq!(
            classify_produced_direction(None, Some((200, 3)), Some(100)),
            Some(true),
            "produced evidence later than the global head claim supersedes it"
        );
        assert_eq!(
            classify_produced_direction(None, Some((100, 3)), Some(200)),
            Some(false),
            "global head claim later than produced evidence keeps the head live"
        );
        assert_eq!(
            classify_produced_direction(None, Some((100, 3)), Some(100)),
            None,
            "same-second timestamps defer to the ownership fallback"
        );
    }

    /// #915 shadow review round 5 FIND-001: the global/change-scoped
    /// head fallback anchors at the last transition into target.head
    /// too, so re-observing the same external head after a newer
    /// produced revision keeps the supersession direction.
    #[test]
    fn global_head_reobservation_after_produced_revision_still_supersedes() {
        let host = HostInstanceId::trusted("h");
        let repository =
            RepositoryRef::new(host.clone(), crate::identity::RepositoryId::trusted("r"));
        let change = ChangeRequestRef {
            repository: repository.clone(),
            change_request: ChangeRequestId::trusted("cr-1"),
            display_number: Some(1),
        };
        let head = |s: &str| CommitRevision::new(repository.clone(), s).unwrap();
        let observations = vec![
            Observation {
                delivery: None,
                subject_work_id: None,
                subject_execution_id: None,
                fact: ObservationFact::ChangeHead {
                    change: change.clone(),
                    head: head("h0"),
                },
                observed_unix_seconds: 10,
            },
            Observation {
                delivery: None,
                subject_work_id: None,
                subject_execution_id: None,
                fact: ObservationFact::ChangeHead {
                    change: change.clone(),
                    head: head("hext"),
                },
                observed_unix_seconds: 20,
            },
            Observation {
                delivery: None,
                subject_work_id: None,
                subject_execution_id: None,
                fact: ObservationFact::ChangeHead {
                    change: change.clone(),
                    head: head("hext"),
                },
                observed_unix_seconds: 40,
            },
        ];
        let target = DiffTarget {
            change,
            head: head("hext"),
            base: None,
            target_revision: None,
        };
        let global_head = target_head_observation_position(&observations, &target).map(|(t, _)| t);
        assert_eq!(
            global_head,
            Some(20),
            "re-observation keeps the transition anchor"
        );
        assert_eq!(
            classify_produced_direction(None, Some((30, 5)), global_head),
            Some(true),
            "produced after the anchored external head transition still supersedes"
        );
    }

    /// #915 shadow review round 4 FIND-005: with no Artifact fact for
    /// the producing writer the direction evidence stays unresolved
    /// and the ownership predicate decides.
    #[test]
    fn direction_falls_back_to_ownership_when_writer_has_no_artifact_fact() {
        let unresolved = classify_produced_direction(Some((100, 1)), None, Some(100));
        assert_eq!(unresolved, None);
        assert!(
            resolve_produced_direction(unresolved, || Ok(true)).unwrap(),
            "an owned target head supersedes when ordering evidence is unavailable"
        );
        assert!(
            !resolve_produced_direction(unresolved, || Ok(false)).unwrap(),
            "an external target head keeps its assessment when ordering evidence is unavailable"
        );
        assert!(
            resolve_produced_direction(Some(true), || Ok(false)).unwrap(),
            "resolved ordering evidence never consults the ownership fallback"
        );
    }

    /// #915 shadow review round 4 FIND-001: a repeated ChangeHead of
    /// the same head is not a new transition — the anchor stays at the
    /// first observation of the transition into that head.
    #[test]
    fn repeated_same_head_observation_keeps_transition_anchor() {
        let host = HostInstanceId::trusted("h");
        let repository =
            RepositoryRef::new(host.clone(), crate::identity::RepositoryId::trusted("r"));
        let change = ChangeRequestRef {
            repository,
            change_request: ChangeRequestId::trusted("cr-1"),
            display_number: Some(1),
        };
        let repository = change.repository.clone();
        let head = |s: &str| CommitRevision::new(repository.clone(), s).unwrap();
        let observations = vec![
            Observation {
                delivery: None,
                subject_work_id: None,
                subject_execution_id: None,
                fact: ObservationFact::ChangeHead {
                    change: change.clone(),
                    head: head("h0"),
                },
                observed_unix_seconds: 10,
            },
            Observation {
                delivery: None,
                subject_work_id: None,
                subject_execution_id: None,
                fact: ObservationFact::ChangeHead {
                    change: change.clone(),
                    head: head("hext"),
                },
                observed_unix_seconds: 20,
            },
            Observation {
                delivery: None,
                subject_work_id: None,
                subject_execution_id: None,
                fact: ObservationFact::ChangeHead {
                    change: change.clone(),
                    head: head("hext"),
                },
                observed_unix_seconds: 40,
            },
        ];
        let target = DiffTarget {
            change,
            head: head("hext"),
            base: None,
            target_revision: None,
        };
        assert_eq!(
            target_head_observation_position(&observations, &target),
            Some((20, 1)),
            "the repeated same-head observation at index 2 does not move the anchor"
        );
    }

    /// #831: the pause anchor helper keeps an existing anchor when a
    /// caller supplies an older timestamp and anchors at now otherwise.
    #[test]
    fn pause_anchor_keeps_existing_anchor_when_now_is_older() {
        assert_eq!(pause_anchor(None, 100), Some(100));
        assert_eq!(pause_anchor(Some(200), 100), Some(200));
        assert_eq!(pause_anchor(Some(100), 200), Some(200));
    }

    /// A terminal-but-retryable run refines its owed retry through the
    /// newest deferred marker: transient backpressure classes
    /// (`session_unavailable`, `slot_busy`) stay pending — the drive
    /// owes a concrete retry — while repair classes are unavailable.
    #[test]
    fn deferred_marker_classes_split_transient_from_repair_owed() {
        let argv = vec!["true".to_string()];
        let artifact = LaneArtifact {
            artifact_id: "a.json".into(),
            produced: "p".repeat(40),
            base: String::new(),
            remote_verify: true,
        };
        // One terminal attempt (not a deterministic refusal), attempts
        // remaining — the classifier reads the deferred marker.
        let runs = vec![remote_run("lost", 1)];
        for (class, want) in [
            ("session_unavailable", RequirementLifecycle::Pending),
            ("slot_busy", RequirementLifecycle::Pending),
            ("pin_mismatch", RequirementLifecycle::Unavailable),
            ("artifact_unavailable", RequirementLifecycle::Unavailable),
            ("drive_unwired", RequirementLifecycle::Unavailable),
        ] {
            let results = vec![deferred_row(class, &argv, &artifact.produced)];
            assert_eq!(
                mechanical_requirement_lifecycle(
                    "verification_argv[0]",
                    &argv,
                    &artifact,
                    &runs,
                    &results,
                ),
                want,
                "class {class}"
            );
        }
    }

    /// The #320 review/judge failure taxonomy's full decision table:
    /// the durable classification plus the envelope's own
    /// `reason_code` decide bounded retry vs scoped park, with
    /// judgment classes and the `limit_exceeded`-only refusal owning
    /// no disposition here.
    #[test]
    fn review_failure_taxonomy_decision_table() {
        use ReportClassification as RC;
        use ReviewFailureClass as FC;
        let cases: &[(&RC, Option<&str>, Option<FC>)] = &[
            // Judgment classes are outcomes, never failures.
            (&RC::Success, None, None),
            (&RC::Negative, None, None),
            (&RC::Unproven, None, None),
            // No report after a confirmed exit — the crash class.
            (&RC::Absent, None, Some(FC::Transient)),
            // The envelope code splits the flattened `unavailable`.
            (
                &RC::Unavailable,
                Some("auth_unavailable"),
                Some(FC::Credential),
            ),
            (
                &RC::Unavailable,
                Some("missing_required_input"),
                Some(FC::NonRetryableProvider),
            ),
            (
                &RC::Unavailable,
                Some("provider_unavailable"),
                Some(FC::Transient),
            ),
            // Pre-#320 facts carry no code — retry-eligible reading.
            (&RC::Unavailable, None, Some(FC::Transient)),
            // Bounds and worker-internal faults stay retry-eligible;
            // every other failure code is a deterministic verdict.
            (
                &RC::Failure {
                    code: "deadline_reached".into(),
                },
                Some("deadline_reached"),
                Some(FC::Transient),
            ),
            (
                &RC::Failure {
                    code: "max_turns_reached".into(),
                },
                Some("max_turns_reached"),
                Some(FC::Transient),
            ),
            (
                &RC::Failure {
                    code: "output_limit_reached".into(),
                },
                Some("output_limit_reached"),
                Some(FC::Transient),
            ),
            (
                &RC::Failure {
                    code: "internal_error".into(),
                },
                Some("internal_error"),
                Some(FC::Transient),
            ),
            // The custody-screen refusal is orchestrator-retryable by
            // contract (#780): a subsequent Invocation carrying the
            // refusal evidence fixes forward, so it spends the bounded
            // account like every other transient.
            (
                &RC::Failure {
                    code: "commit_screen_refused".into(),
                },
                Some("commit_screen_refused"),
                Some(FC::Transient),
            ),
            (
                &RC::Failure {
                    code: "provider_refused".into(),
                },
                Some("provider_refused"),
                Some(FC::NonRetryableProvider),
            ),
            (
                &RC::Failure {
                    code: "invalid_request".into(),
                },
                Some("invalid_request"),
                Some(FC::NonRetryableProvider),
            ),
            // `limit_exceeded`-only is #670's own terminal class; any
            // other `invalid` is a possibly-torn write — retryable.
            (
                &RC::Invalid {
                    reasons: vec!["limit_exceeded".into()],
                },
                None,
                None,
            ),
            (
                &RC::Invalid {
                    reasons: vec!["limit_exceeded".into(), "report.unreadable".into()],
                },
                None,
                Some(FC::Transient),
            ),
            (
                &RC::Invalid {
                    reasons: vec!["report.unsafe_path".into()],
                },
                None,
                Some(FC::Transient),
            ),
        ];
        for (classification, reason_code, want) in cases {
            assert_eq!(
                classify_review_failure(classification, *reason_code),
                *want,
                "{classification:?} / {reason_code:?}"
            );
        }
    }

    /// The #320 advisory downgrade is scoped to review-lane intents:
    /// the same PostComment/ResolveThread action recorded under the
    /// publication role is a required write — `comment_create` covers
    /// ordinary comments the accepted profile requires — and keeps
    /// mandatory-receipt semantics (pause + transport accounting).
    #[test]
    fn advisory_review_effect_requires_a_review_lane_role() {
        let host = HostInstanceId::trusted("h");
        let repository =
            RepositoryRef::new(host.clone(), crate::identity::RepositoryId::trusted("r"));
        let change = ChangeRequestRef {
            repository: repository.clone(),
            change_request: ChangeRequestId::trusted("cr-1"),
            display_number: Some(1),
        };
        let head = CommitRevision::new(repository.clone(), "h-1").unwrap();
        let intent = |role: ActorRole, action: HostAction| HostActionIntent {
            action_id: "act".into(),
            work_id: WorkId("w".into()),
            host: host.clone(),
            repository: repository.clone(),
            role,
            actor: HostActorRef {
                host: host.clone(),
                actor: crate::identity::HostActorId::trusted("a"),
            },
            action,
            payload_digest: "d".into(),
            status: HostActionStatus::Pending,
            authenticated_actor: None,
            effects: vec![],
            created_seq: 0,
        };
        let comment = || HostAction::PostComment {
            change: change.clone(),
            expected_head: head.clone(),
            marker: "m".into(),
            body: "b".into(),
        };
        let resolve = || HostAction::ResolveThread {
            change: change.clone(),
            thread_id: "t".into(),
            head: head.clone(),
        };
        let head_signal = || HostAction::UpsertComment {
            change: change.clone(),
            expected_head: head.clone(),
            marker: crate::shadow_review_head::SHADOW_REVIEW_HEAD_MARKER.into(),
            body: "head".into(),
        };
        for (role, action, want) in [
            (ActorRole::Review, comment(), true),
            (ActorRole::Review, resolve(), true),
            (ActorRole::Discussion, comment(), true),
            (ActorRole::Discussion, resolve(), true),
            (ActorRole::Publication, comment(), false),
            (ActorRole::Publication, resolve(), false),
            (ActorRole::Review, head_signal(), true),
            (ActorRole::Publication, head_signal(), true),
            (
                ActorRole::Review,
                HostAction::PublishReviewFeedback {
                    change: change.clone(),
                    head: head.clone(),
                    body: "v".into(),
                    inline_comments: Vec::new(),
                },
                false,
            ),
        ] {
            let i = intent(role, action);
            assert_eq!(
                is_advisory_review_effect(&i),
                want,
                "{role:?} {}",
                i.action.name()
            );
        }
    }

    fn sample_payload(intent: &str) -> SpecPayload {
        SpecPayload {
            intent: intent.into(),
            sources: vec![],
            constraints: vec![],
            verification_argv: vec![],
            verification_writable_paths: None,
            required_checks: vec![],
            lanes: LanePolicy::default(),
            invariant_set: None,
        }
    }

    fn sample_source(number: u64, revision: &str, digest: &str) -> SourceSnapshot {
        let repository = RepositoryRef::new(
            HostInstanceId::trusted("github.com"),
            crate::identity::RepositoryId::trusted("R_kgDO123"),
        );
        SourceSnapshot {
            issue: IssueRef {
                repository,
                issue: crate::identity::IssueId::trusted(format!("I_kwDO{number}")),
                display_number: Some(number),
            },
            source_revision: revision.into(),
            content_digest: digest.into(),
        }
    }

    #[test]
    fn change_request_title_flattens_control_characters() {
        let title = change_request_title("Fix \u{1b}[31m bug\u{7}\nsecond line");
        assert!(!title.chars().any(char::is_control), "title: {title:?}");
        assert_eq!(title, "Fix [31m bug");
        // A first line of only control characters is skipped rather than
        // selected and blanked.
        assert_eq!(
            change_request_title("\u{1b}\u{7}\nActual title"),
            "Actual title"
        );
        assert_eq!(change_request_title("\u{1b}\u{7}"), "");
        // No trailing punctuation survives even when the line is all
        // punctuation, and a long punctuation-only prefix never collapses
        // to a bare ellipsis.
        assert_eq!(change_request_title("!!!"), "");
        assert_eq!(change_request_title(&"!".repeat(90)), "");
        // A punctuation-only line is skipped in favor of a later title.
        assert_eq!(change_request_title("...\nReal title"), "Real title");
        assert_eq!(change_request_title("!!!\nReal title"), "Real title");
        // A >70-char line whose only early whitespace follows a
        // punctuation-only token still yields a non-empty title.
        assert_eq!(
            change_request_title(&format!("!!! {}", "w".repeat(80))),
            format!("!!! {}…", "w".repeat(66))
        );
        assert_eq!(
            change_request_title(&format!("{}word", "!".repeat(70))),
            "word"
        );
        // After skipping a pathological punctuation-only 70-char prefix,
        // a remainder that still exceeds 70 chars uses the same
        // word-boundary/hard-cut rule and appends `…`.
        assert_eq!(
            change_request_title(&format!("{}{}", "!".repeat(70), "a".repeat(80))),
            format!("{}…", "a".repeat(70))
        );
        assert_eq!(
            change_request_title(&format!(
                "{}{} {}",
                "!".repeat(70),
                "a".repeat(50),
                "b".repeat(40)
            )),
            format!("{}…", "a".repeat(50))
        );
    }

    #[test]
    fn change_request_body_bounds_items_without_breaking_code_spans() {
        let long_command = "x".repeat(1000);
        let line = render_verification_line(std::slice::from_ref(&long_command));
        assert!(
            line.len() <= MAX_BODY_ITEM_BYTES,
            "line: {} bytes",
            line.len()
        );
        assert!(line.starts_with("- `"), "line: {line}");
        assert!(line.ends_with('`'), "closing fence intact: {line}");
        assert_eq!(
            render_verification_line(&["a".into(), "b".into()]),
            "- `a b`"
        );
        assert_eq!(render_verification_line(&[]), "- (empty command)");
        let mid_command = "m".repeat(200);
        let mid = render_verification_line(std::slice::from_ref(&mid_command));
        assert!(
            mid.contains(&mid_command) && !mid.contains('…'),
            "a fitting command is never truncated: {mid}"
        );
        assert!(mid.len() <= MAX_BODY_ITEM_BYTES);
        let backticks = "`".repeat(400);
        let fenced = render_verification_line(&[backticks]);
        assert!(fenced.len() <= MAX_BODY_ITEM_BYTES);
        assert_ne!(fenced, "- ``", "empty command must not yield a broken span");
        let fence = fenced.trim_start_matches("- ");
        let opening: String = fence.chars().take_while(|c| *c == '`').collect();
        assert!(opening.len() >= 2, "fence opens: {fenced}");
        assert!(
            fence[opening.len()..].ends_with(&opening),
            "fence closes: {fenced}"
        );
        let interior = &fence[opening.len()..fence.len() - opening.len()];
        assert!(
            !interior.trim().is_empty(),
            "span keeps command content: {fenced}"
        );
        assert!(
            interior.contains('…'),
            "long command truncated explicitly: {fenced}"
        );
        // A list that fits exactly renders whole with no omission note.
        let items: Vec<String> = (0..10)
            .map(|i| format!("- {i}-{}", "y".repeat(45)))
            .collect();
        let rendered = render_bounded_list(&items, 500, "check(s)");
        assert_eq!(rendered, items.join("\n"));
        assert!(!rendered.contains("omitted"));
        assert!(rendered.len() <= 500);
    }

    #[test]
    fn change_request_body_renders_full_template() {
        let mut payload = sample_payload("Implement #702 body template\nwith a second line");
        payload.sources = vec![sample_source(702, "rev-abc123", "digest-def456")];
        payload.verification_argv = vec![
            vec!["cargo".into(), "test".into(), "--workspace".into()],
            vec!["cargo".into(), "clippy".into(), "--all-targets".into()],
        ];
        payload.required_checks = vec!["ci".into(), "security".into()];
        let body = change_request_body("w-126", &payload);
        let expected = "## Intent\n\nImplement #702 body template\nwith a second line\n\n## Sources\n\n- github.com/R_kgDO123 issue #702 (I_kwDO702) @ rev-abc123 (digest digest-def456)\n\n## Verification\n\n- `cargo test --workspace`\n- `cargo clippy --all-targets`\n\n## Required checks\n\n- ci\n- security\n\nwork: w-126";
        assert_eq!(body, expected);
        assert_eq!(
            change_request_title(&payload.intent),
            "Implement #702 body template"
        );
    }

    #[test]
    fn change_request_body_bounds_long_intent_and_lists() {
        let mut payload = sample_payload(&"long intent words ".repeat(400));
        payload.sources = (0..40)
            .map(|i| sample_source(i, &"r".repeat(300), &"d".repeat(300)))
            .collect();
        // A source line whose fields exceed the per-field cap is bounded
        // to the per-item byte cap with an explicit `…`.
        let long_source = render_source_line(&sample_source(1, &"r".repeat(200), &"d".repeat(200)));
        assert!(long_source.contains('…'));
        let bounded_source = render_bounded_list(
            &[long_source],
            MAX_BODY_SOURCES_BYTES,
            "source reference(s)",
        );
        assert!(bounded_source.len() <= MAX_BODY_ITEM_BYTES);
        assert!(bounded_source.ends_with('…'));
        payload.verification_argv = (0..40)
            .map(|i| vec!["echo".into(), format!("command-{i}-{}", "x".repeat(300))])
            .collect();
        payload.required_checks = (0..40)
            .map(|i| format!("check-{i}-{}", "c".repeat(200)))
            .collect();
        let body = change_request_body("w-9", &payload);
        assert!(
            body.len() <= MAX_CHANGE_REQUEST_BODY_BYTES,
            "body is {} bytes",
            body.len()
        );
        assert!(body.contains("_(intent truncated)_"));
        assert!(body.contains("list truncated"));
        assert!(body.contains("more source reference(s) omitted; list truncated"));
        assert!(body.ends_with("\n\nwork: w-9"));
        assert_eq!(body, change_request_body("w-9", &payload), "deterministic");
    }

    #[test]
    fn change_request_body_omits_empty_optional_lists() {
        let payload = sample_payload("Do the thing");
        let body = change_request_body("w-1", &payload);
        assert_eq!(body, "## Intent\n\nDo the thing\n\nwork: w-1");
        assert!(!body.contains("## Sources"));
        assert!(!body.contains("## Verification"));
        assert!(!body.contains("## Required checks"));
    }

    #[test]
    fn change_request_title_boundary_cases() {
        assert_eq!(change_request_title("Fix the bug"), "Fix the bug");
        assert_eq!(change_request_title("  Fix   the\nsecond line"), "Fix the");
        assert_eq!(change_request_title("Fix the bug."), "Fix the bug");
        assert_eq!(change_request_title("Fix the bug, "), "Fix the bug");
        assert_eq!(
            change_request_title("\n\nActual title\nmore"),
            "Actual title"
        );
        let exactly = "a".repeat(70);
        assert_eq!(change_request_title(&exactly), exactly);
        let hard = "z".repeat(80);
        assert_eq!(change_request_title(&hard), format!("{}…", "z".repeat(70)));
        let long_words = vec!["word"; 20].join(" ");
        assert_eq!(
            change_request_title(&long_words),
            format!("{}…", vec!["word"; 14].join(" "))
        );
        let mid_word = format!("{} {}", "x".repeat(50), "y".repeat(40));
        assert_eq!(
            change_request_title(&mid_word),
            format!("{}…", "x".repeat(50))
        );
    }

    #[test]
    fn change_request_payload_is_deterministic_for_identical_spec() {
        let mut payload = sample_payload("Deterministic title\nbody line");
        payload.sources = vec![sample_source(7, "rev", "digest")];
        payload.verification_argv = vec![vec!["cargo".into(), "test".into()]];
        payload.required_checks = vec!["ci".into()];
        let action = |p: &SpecPayload| {
            open_change_request_action("w-7", "work/w-7".into(), "main".into(), p)
        };
        let first = serde_json::to_value(action(&payload)).unwrap();
        let second = serde_json::to_value(action(&payload.clone())).unwrap();
        assert_eq!(first, second);
        let digest = |value: &serde_json::Value| sha256_hex("intent-v1", &canonical_json(value));
        assert_eq!(digest(&first), digest(&second));
    }

    #[test]
    fn change_request_body_sanitizes_lines_and_code_spans() {
        let mut payload = sample_payload("Title\nwith newline");
        let mut source = sample_source(3, "rev\nline", "digest\tvalue");
        source.issue.display_number = None;
        payload.sources = vec![source];
        payload.verification_argv =
            vec![vec!["sh".into(), "-c".into(), "echo `x`\necho `y`".into()]];
        payload.required_checks = vec!["check\ninjected".into()];
        let body = change_request_body("w-3", &payload);
        assert!(
            body.contains("- github.com/R_kgDO123 issue I_kwDO3 @ rev line (digest digest value)")
        );
        assert!(body.contains("- `` sh -c echo `x` echo `y` ``"));
        assert!(body.contains("- check injected"));
        assert!(!body.lines().any(|line| line == "injected"));
        payload.constraints = vec!["SECRET-DO-NOT-ECHO".into()];
        let body2 = change_request_body("w-3", &payload);
        assert!(!body2.contains("SECRET-DO-NOT-ECHO"));
    }
}
