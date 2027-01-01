use serde::{Deserialize, Serialize};

use crate::domain::{
    Actor, EventSequence, ExecutionId, Origin, WorkId, WriteResource, canonical_json, sha256_hex,
};
use crate::identity::{ChangeRequestRef, CommitRevision, SourceSnapshot};

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CommandId(pub String);

pub type WorkVersion = u64;

/// The byte bound a `resume --note` text is measured against on its
/// UTF-8 encoding (#704). A note is already valid UTF-8 by type; it is
/// stored and digest-bound verbatim — no normalization.
pub const MAX_RESUME_NOTE_BYTES: usize = 2048;

/// The byte bound an `extend-budget`/`extend-fix-budget` `--rationale`
/// text is measured against on its UTF-8 encoding (#709/#769) — the
/// same bound class as the resume note: operator text that lands
/// verbatim on the durable recovery ledger is never stored unbounded.
/// The text is stored and digest-bound verbatim — no normalization.
pub const MAX_EXTEND_BUDGET_RATIONALE_BYTES: usize = 2048;

/// The per-command bound on bulk acknowledgement (#806): one accepted
/// `acknowledge` class/scope command writes at most this many
/// `attention_acks` rows, so a remediation sweep's ledger growth is
/// one record per bound, never one per retired item. Re-issuing the
/// command drains a remainder — each accepted command only names
/// currently derivable, unacknowledged versions (open plus
/// superseded-but-unretired), and a replay returns the recorded
/// decision.
pub const MAX_BULK_ATTENTION_ACKS: usize = 256;

/// The UTF-8 byte bound on a bulk acknowledgement's `reason` class
/// (#806) — the same bound class as `resume --note` and the budget
/// extension rationale, so an operator-supplied class string echoed
/// into rejection evidence or the resolution-signal body is never
/// unbounded.
pub const MAX_ACKNOWLEDGE_REASON_BYTES: usize = 2048;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommandRequest {
    pub actor: Actor,
    pub origin: Origin,
    pub idempotency_key: String,
    pub body: CommandBody,
}

/// Commands on existing Work carry the version the caller saw.
///
/// `Submit` receives an already-resolved submission: source issues carry
/// the authoritative `source_revision`/`content_digest` the boundary
/// resolver observed. Core never resolves display references itself.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CommandBody {
    Submit {
        intent: String,
        sources: Vec<SourceSnapshot>,
        constraints: Vec<String>,
        verification_argv: Vec<Vec<String>>,
        /// Declared writable output areas for verification (#672) —
        /// lands on the approved spec. Omitted by bodies recorded
        /// before the member existed; default keeps their replay bytes
        /// identical.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        verification_writable_paths: Vec<String>,
    },
    /// Admit an already-open change request into bounded review/fix
    /// convergence (#382). The boundary resolver supplies the same spec
    /// fields `Submit` carries plus the exact binding the admission
    /// freezes — change identity, head/source branches, and the exact
    /// head/base pair the review/fix diff compares against. Core never
    /// resolves these references itself; a recorded head observation
    /// that disagrees with the bound head rejects `stale_head`.
    Adopt {
        intent: String,
        sources: Vec<SourceSnapshot>,
        constraints: Vec<String>,
        verification_argv: Vec<Vec<String>>,
        /// Same #672 declaration `submit` carries.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        verification_writable_paths: Vec<String>,
        /// The approved-registry set id `adopt --invariant-set` names
        /// (#688): admission stamps that set onto this Work's spec in
        /// place of the installation default, and an id the registry
        /// does not carry refuses. Omitted by bodies recorded before
        /// the member existed; default keeps their replay bytes
        /// identical.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        invariant_set: Option<String>,
        /// The exact binding the admission freezes; boxed to keep the
        /// enum compact.
        binding: Box<AdoptBinding>,
    },
    ClaimResources {
        resources: Vec<WriteResource>,
        ttl_seconds: u64,
    },
    ReleaseResources {
        resources: Vec<WriteResource>,
    },
    Retry {
        work_id: WorkId,
        expected_work_version: WorkVersion,
        expected_execution_id: ExecutionId,
    },
    Resume {
        work_id: WorkId,
        expected_work_version: WorkVersion,
        execution_id: ExecutionId,
        /// Operator instruction for the resumed round (#704): bounded
        /// UTF-8 text recorded on the Execution and consumed one-shot by
        /// the next Coding/Fix request mint. Bodies recorded before the
        /// member existed parse with `None`, and an absent note
        /// reserializes to the same canonical bytes — the stored
        /// payload digest still verifies on replay.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        note: Option<String>,
        /// The operator-override disposition (#772): names one
        /// approved-set invariant id whose recorded violation on the
        /// paused Execution the operator discharges. Only valid with
        /// `rationale`; durable-bodies recorded before the member
        /// existed parse `None` and reserialize identically.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        override_invariant: Option<String>,
        /// The human justification an override lands verbatim on the
        /// durable ledger — non-blank and at most
        /// `MAX_EXTEND_BUDGET_RATIONALE_BYTES` UTF-8 bytes, the same
        /// bound every audit-class decision carries (#709/#769).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rationale: Option<String>,
    },
    /// Extend the Work's recorded `automatic_time_limit_seconds` — the
    /// recorded operator answer to an `automatic_time_exhausted` halt
    /// (#709; recovery-policy.md "Configuration changes for accepted
    /// Work"; halt-recovery-policy.md §8). `additional_seconds` adds to
    /// the recorded limit so the decision never needs to restate a
    /// counter the operator cannot read off the ledger; it must be
    /// positive and the sum must fit `u64`. The widened limit must
    /// exceed `automatic_seconds_used` at decision time — an extension
    /// that cannot lift the ceiling is `invalid_request`, naming the
    /// consumed figure in the refusal evidence. `rationale` is the
    /// human justification recorded with the decision — non-blank and
    /// at most `MAX_EXTEND_BUDGET_RATIONALE_BYTES` UTF-8 bytes since it
    /// lands verbatim on the durable ledger. Consumed
    /// `automatic_seconds_used` is preserved untouched.
    ExtendBudget {
        work_id: WorkId,
        expected_work_version: WorkVersion,
        additional_seconds: u64,
        rationale: String,
    },
    /// Extend the Work's recorded `max_fix_invocations` — the recorded
    /// operator answer to a `fix_budget_exhausted` pause (#769; the
    /// same authorized policy-change class as `extend-budget`,
    /// halt-recovery-policy.md §8). `additional_invocations` adds to
    /// the recorded bound so the decision never needs to restate a
    /// counter the operator cannot read off the ledger; it must be
    /// positive and the sum must fit `u32`. The widened bound must
    /// exceed `fix_invocations_used` at decision time — an extension
    /// that cannot lift the bound the dispatch gate re-reads is
    /// `invalid_request`, naming the consumed figure in the refusal
    /// evidence. `rationale` is the human justification recorded with
    /// the decision — non-blank and at most
    /// `MAX_EXTEND_BUDGET_RATIONALE_BYTES` UTF-8 bytes since it lands
    /// verbatim on the durable ledger. Consumed `fix_invocations_used`
    /// is preserved untouched.
    ExtendFixBudget {
        work_id: WorkId,
        expected_work_version: WorkVersion,
        additional_invocations: u32,
        rationale: String,
    },
    /// Extend the Work's recorded `transport_max_retries` — the
    /// recorded operator answer to a `transport_exhausted` pause
    /// (#579; the same authorized policy-change class as
    /// `extend-budget`/`extend-fix-budget`).
    /// `additional_retries` adds to the recorded bound so the
    /// decision never needs to restate a counter the operator cannot
    /// read off the ledger; it must be positive and the sum must fit
    /// `u32`. The widened bound must be at least
    /// `transport_retries_used` at decision time — the publish gates
    /// pause only when used > max, so an equal bound clears them and a
    /// bound still below the consumed figure is `invalid_request`,
    /// naming the consumed figure in the refusal evidence. `rationale` is the
    /// human justification recorded with the decision — non-blank and
    /// at most `MAX_EXTEND_BUDGET_RATIONALE_BYTES` UTF-8 bytes.
    /// Consumed `transport_retries_used` is preserved untouched.
    ExtendTransportBudget {
        work_id: WorkId,
        expected_work_version: WorkVersion,
        additional_retries: u32,
        rationale: String,
    },
    Cancel {
        work_id: WorkId,
        expected_work_version: WorkVersion,
        execution_id: Option<ExecutionId>,
    },
    Acknowledge {
        /// The Work the Attention anchors to. `None` acknowledges an
        /// unbound Attention version (an `att:arm:` review-arm drop):
        /// such items carry no Work, so the ack records against the
        /// arm's own scope instead.
        work_id: Option<WorkId>,
        expected_work_version: Option<WorkVersion>,
        attention_id: String,
    },
    /// Bulk acknowledgement by scope and class (#806): one command
    /// retires every currently derivable, unacknowledged Attention
    /// matching `reason` under the scope — open versions plus
    /// superseded-but-unretired versions the reconciler has not yet
    /// retired — bounded by [`MAX_BULK_ATTENTION_ACKS`]. Each
    /// retirement is an ordinary `attention_acks` row and the recorded
    /// decision names how many it wrote and how many remain, so
    /// re-issuing the same body drains a remainder without one command
    /// record per item. `work_id: None` sweeps every unbound Attention
    /// item — the `att:arm:` dropped-arm records and the
    /// `dispatch_starved` stall alarm.
    AcknowledgeMany {
        work_id: Option<WorkId>,
        expected_work_version: Option<WorkVersion>,
        /// The Attention reason class to retire (at most
        /// [`MAX_ACKNOWLEDGE_REASON_BYTES`] UTF-8 bytes); `None`
        /// retires every currently derivable, unacknowledged item under
        /// the scope (open and superseded-but-unretired versions alike).
        reason: Option<String>,
    },
    JudgeFindings {
        work_id: WorkId,
        expected_work_version: WorkVersion,
        expected_head: CommitRevision,
        decisions: Vec<FindingDecision>,
    },
    ReleaseJudgment {
        work_id: WorkId,
        expected_work_version: WorkVersion,
        expected_head: CommitRevision,
    },
}

impl CommandBody {
    /// The Work a Command targets, if it names one.
    pub fn work_id(&self) -> Option<&WorkId> {
        match self {
            Self::Submit { .. }
            | Self::Adopt { .. }
            | Self::ClaimResources { .. }
            | Self::ReleaseResources { .. } => None,
            Self::Retry { work_id, .. }
            | Self::Resume { work_id, .. }
            | Self::ExtendBudget { work_id, .. }
            | Self::ExtendFixBudget { work_id, .. }
            | Self::ExtendTransportBudget { work_id, .. }
            | Self::Cancel { work_id, .. }
            | Self::JudgeFindings { work_id, .. }
            | Self::ReleaseJudgment { work_id, .. } => Some(work_id),
            Self::Acknowledge { work_id, .. } | Self::AcknowledgeMany { work_id, .. } => {
                work_id.as_ref()
            }
        }
    }

    /// The caller's observed Work version, required for existing-Work Commands.
    pub fn expected_work_version(&self) -> Option<WorkVersion> {
        match self {
            Self::Submit { .. }
            | Self::Adopt { .. }
            | Self::ClaimResources { .. }
            | Self::ReleaseResources { .. } => None,
            Self::Retry {
                expected_work_version,
                ..
            }
            | Self::Resume {
                expected_work_version,
                ..
            }
            | Self::ExtendBudget {
                expected_work_version,
                ..
            }
            | Self::ExtendFixBudget {
                expected_work_version,
                ..
            }
            | Self::ExtendTransportBudget {
                expected_work_version,
                ..
            }
            | Self::Cancel {
                expected_work_version,
                ..
            }
            | Self::JudgeFindings {
                expected_work_version,
                ..
            }
            | Self::ReleaseJudgment {
                expected_work_version,
                ..
            } => Some(*expected_work_version),
            Self::Acknowledge {
                expected_work_version,
                ..
            }
            | Self::AcknowledgeMany {
                expected_work_version,
                ..
            } => *expected_work_version,
        }
    }
}

/// The exact external-change binding an `adopt` command records (#382):
/// the change request identity, the branch pair, and the observed
/// head/base revisions — every field in the bound repository. Admission
/// freezes this onto the Work as its `ChangeBinding`, with the admitting
/// actor added there.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdoptBinding {
    /// The durable identity of the change request this Work takes
    /// over — never the display number.
    pub change: ChangeRequestRef,
    /// The branch the change request draws its head from; the
    /// writer reservation and republish target.
    pub source_branch: String,
    /// The branch the change request targets.
    pub target_branch: String,
    /// The exact head the admission binds.
    pub head: CommitRevision,
    /// The recorded fork point the review/fix diff compares against.
    pub base: CommitRevision,
}

/// A per-occurrence disposition over one sealed review round. `decisions`
/// submitted to `JudgeFindings` must cover the round's occurrence set
/// exactly — omissions and unknown occurrences are `invalid_request`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FindingDecision {
    /// The install-scoped occurrence id from the sealed round.
    pub occurrence_id: String,
    pub choice: FindingChoice,
    /// Required for `dismiss`/`accept`; recorded verbatim.
    #[serde(default)]
    pub rationale: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FindingChoice {
    Fix,
    Dismiss,
    Accept,
    Wait,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RejectionCode {
    InvalidRequest,
    Unauthorized,
    StaleWorkVersion,
    /// The caller's expected head is not the current sealed target head.
    StaleHead,
    Ineligible,
    OwnershipUncertain,
    CapacityExhausted,
    SourceUnavailable,
    IdempotencyConflict,
    ResourceConflict,
    /// The Work's required capabilities are not declared as supported by
    /// the installation, or a capability report denies them.
    UnsupportedCapability,
    /// The installation's configuration failed validation — the
    /// command cannot be decided against a broken approval bound
    /// until the record is repaired.
    ConfigurationInvalid,
}

/// What an accepted Command changed; recorded with the decision.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CommandEffect {
    WorkCreated {
        execution_id: ExecutionId,
    },
    ExecutionCreated {
        execution_id: ExecutionId,
    },
    ResourcesClaimed {
        expires_at: Option<i64>,
    },
    ResourcesReleased,
    StateChanged,
    /// The Work's recorded `automatic_time_limit_seconds` was extended by
    /// an operator decision — names the previous and new values so the
    /// answer is self-describing (halt-recovery-policy.md §8: a policy
    /// change names old and new values).
    AutomaticTimeLimitExtended {
        previous_seconds: u64,
        new_seconds: u64,
    },
    /// The Work's recorded `max_fix_invocations` was extended by an
    /// operator decision — names the previous and new values so the
    /// answer is self-describing (#769; halt-recovery-policy.md §8: a
    /// policy change names old and new values).
    FixInvocationLimitExtended {
        previous_invocations: u32,
        new_invocations: u32,
    },
    /// The Work's recorded `transport_max_retries` was extended by an
    /// operator decision — names the previous and new values so the
    /// answer is self-describing (#579/#911; halt-recovery-policy.md
    /// §8: a policy change names old and new values).
    TransportRetryLimitExtended {
        previous_retries: u32,
        new_retries: u32,
    },
    /// A judged invariant violation was discharged by a recorded
    /// operator override (#772): names the discharged item and any
    /// standing violated items still uncovered — an empty remainder
    /// means the lane was released back to publish evaluation.
    InvariantOverridden {
        invariant_id: String,
        uncovered_remaining: Vec<String>,
    },
    /// A recorded round judgment is self-describing (#770): the answer
    /// carries the convergence context it was recorded against — the
    /// judged round and where it sits in the Work's review/fix loop —
    /// the same self-describing class the budget-extension effects
    /// follow. Read-only context; no disposition semantics change.
    JudgmentRecorded {
        /// The sealed round the judgment dispositions.
        round_id: String,
        /// The loop context the judgment was recorded against.
        convergence: Box<crate::domain::ReviewConvergence>,
    },
    /// A bulk acknowledge retired a bounded set of Attention versions
    /// in one command record (#806): `acknowledged` names how many
    /// `attention_acks` rows it wrote (including any
    /// superseded-but-unretired versions) and `remaining` how many
    /// currently derivable, unacknowledged versions under the same
    /// scope and class the per-command bound left for a re-issue.
    BulkAttentionAcknowledged {
        acknowledged: u32,
        remaining: u32,
    },
}

/// The durable, auditable result of a Command — replayed for a duplicate key.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum CommandDecision {
    Accepted {
        command_id: CommandId,
        work_id: Option<WorkId>,
        work_version: Option<WorkVersion>,
        effect: CommandEffect,
        committed_at: EventSequence,
    },
    Rejected {
        command_id: CommandId,
        reason: RejectionCode,
        current_work_id: Option<WorkId>,
        current_version: Option<WorkVersion>,
        evidence: Vec<String>,
        committed_at: EventSequence,
        /// A refusal of a re-checkable condition, not a decision about
        /// facts (#326): the recorded marker it was based on may be
        /// superseded later, so the rejection is never persisted for
        /// replay — an identical resubmission re-decides against
        /// then-current state. Defaults `false` for decisions stored
        /// before the field existed.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        transient: bool,
    },
}

impl CommandDecision {
    pub fn command_id(&self) -> &CommandId {
        match self {
            Self::Accepted { command_id, .. } | Self::Rejected { command_id, .. } => command_id,
        }
    }

    /// The sequence the decision's effects were anchored at. For an
    /// accepted resume/release this is the `enqueued_seq` the command
    /// assigned to the requeued Execution — the boundary between wait
    /// generations.
    pub fn committed_at(&self) -> EventSequence {
        match self {
            Self::Accepted { committed_at, .. } | Self::Rejected { committed_at, .. } => {
                *committed_at
            }
        }
    }
}

/// The canonical payload bytes stored with the decision so replay
/// compares bytes, not a lossy form.
pub fn canonical_payload(origin: &Origin, actor: &Actor, key: &str, body: &CommandBody) -> Vec<u8> {
    let value = serde_json::json!({
        "origin": origin,
        "actor": actor,
        "idempotency_key": key,
        "body": body,
    });
    canonical_json(&value)
}

/// Digest of the canonical command payload — SHA-256 over tagged canonical
/// bytes. A key replay with a changed body is `idempotency_conflict`.
pub fn payload_digest(origin: &Origin, actor: &Actor, key: &str, body: &CommandBody) -> String {
    sha256_hex("command-v1", &canonical_payload(origin, actor, key, body))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #672: a Submit body recorded before `verification_writable_paths`
    /// existed parses and re-serializes to identical canonical bytes —
    /// its stored digest must still verify on replay instead of
    /// conflicting over a materialized `[]` member.
    #[test]
    fn a_pre_writable_paths_submit_body_reserializes_identically() {
        let legacy = serde_json::json!({
            "kind": "submit",
            "intent": "ship it",
            "sources": [],
            "constraints": [],
            "verification_argv": [["npm", "test"]],
        });
        let body: CommandBody = serde_json::from_value(legacy.clone()).expect("legacy body parses");
        assert!(matches!(
            &body,
            CommandBody::Submit { verification_writable_paths, .. } if verification_writable_paths.is_empty()
        ));
        assert_eq!(
            serde_json::to_value(&body).unwrap(),
            legacy,
            "absent writable-paths member must not materialize on re-serialization"
        );
    }

    /// #704: a Resume body recorded before `note` existed parses and
    /// re-serializes to identical canonical bytes — its stored digest
    /// must still verify on replay instead of conflicting over a
    /// materialized `null` member.
    #[test]
    fn a_pre_note_resume_body_reserializes_identically() {
        let legacy = serde_json::json!({
            "kind": "resume",
            "work_id": "w-1",
            "expected_work_version": 3,
            "execution_id": "e-1",
        });
        let body: CommandBody = serde_json::from_value(legacy.clone()).expect("legacy body parses");
        assert!(matches!(&body, CommandBody::Resume { note: None, .. }));
        assert_eq!(
            serde_json::to_value(&body).unwrap(),
            legacy,
            "absent note member must not materialize on re-serialization"
        );
    }

    /// A declared note round-trips verbatim.
    #[test]
    fn a_resume_body_with_note_round_trips() {
        let declared = serde_json::json!({
            "kind": "resume",
            "work_id": "w-1",
            "expected_work_version": 3,
            "execution_id": "e-1",
            "note": "fix only the TS2554 errors",
        });
        let body: CommandBody =
            serde_json::from_value(declared.clone()).expect("declared body parses");
        assert_eq!(serde_json::to_value(&body).unwrap(), declared);
    }

    /// A declared writable set round-trips verbatim.
    #[test]
    fn a_submit_body_with_writable_paths_round_trips() {
        let declared = serde_json::json!({
            "kind": "submit",
            "intent": "ship it",
            "sources": [],
            "constraints": [],
            "verification_argv": [["npm", "test"]],
            "verification_writable_paths": ["dist"],
        });
        let body: CommandBody =
            serde_json::from_value(declared.clone()).expect("declared body parses");
        assert_eq!(serde_json::to_value(&body).unwrap(), declared);
    }

    /// #688: an Adopt body recorded before `invariant_set` existed
    /// parses and re-serializes to identical canonical bytes — its
    /// stored digest must still verify on replay instead of
    /// conflicting over a materialized `null` member.
    #[test]
    fn a_pre_invariant_set_adopt_body_reserializes_identically() {
        let legacy = serde_json::json!({
            "kind": "adopt",
            "intent": "converge the existing change",
            "sources": [],
            "constraints": [],
            "verification_argv": [],
            "binding": {
                "change": {
                    "repository": {
                        "host": "example-host",
                        "repository": "repo"
                    },
                    "change_request": "cr-1",
                    "display_number": null
                },
                "source_branch": "feat",
                "target_branch": "main",
                "head": {
                    "repository": {
                        "host": "example-host",
                        "repository": "repo"
                    },
                    "object": "a".repeat(40)
                },
                "base": {
                    "repository": {
                        "host": "example-host",
                        "repository": "repo"
                    },
                    "object": "b".repeat(40)
                }
            }
        });
        let body: CommandBody = serde_json::from_value(legacy.clone()).expect("legacy body parses");
        assert!(matches!(
            &body,
            CommandBody::Adopt { invariant_set, .. } if invariant_set.is_none()
        ));
        assert_eq!(
            serde_json::to_value(&body).unwrap(),
            legacy,
            "absent invariant_set member must not materialize on re-serialization"
        );
    }
}
