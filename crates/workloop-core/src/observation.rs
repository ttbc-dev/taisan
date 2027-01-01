use serde::{Deserialize, Serialize};

use crate::domain::{EventSequence, ExecutionId, InvocationId, WorkId};
use crate::identity::{
    ChangeRequestRef, CommitRevision, DiffSnapshot, DiffTarget, EvidenceRef, HostActorRef,
    HostCapability, HostInstanceId, IssueRef, RepositoryRef,
};
use crate::mergeability::MergeabilityState;
use crate::worker_v2::ReportClassification;

/// Delivery identity for transports that assign one (webhooks, worker
/// reports). The scope disambiguates which authority issued the id, so a
/// host event id never deduplicates a local one and vice versa. An
/// observation without delivery identity never deduplicates. The store
/// dedupes per `(scope, source, event_id)` only — the subject is not
/// part of the key — so `event_id` must be unique per distinct subject
/// observation: two subjects reporting the same host state (for example
/// Works polling a shared target branch) need different ids, or the
/// second delivery is dropped as a duplicate and that subject never
/// records the fact.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeliveryId {
    pub scope: DeliveryScope,
    /// The adapter source namespace (e.g. "github.webhook",
    /// "fixture.sync").
    pub source: String,
    pub event_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DeliveryScope {
    /// A host-side event id, scoped to the host instance.
    Host { host: HostInstanceId },
    /// A local id from this store's adapters (worker reports, probes).
    Local,
}

/// A fact reported by a worker, a process probe, a host adapter, or an
/// external system. Facts are inputs to `work`'s judgment, never state
/// themselves.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Observation {
    /// Deduplication identity; uniqueness is enforced by the store per
    /// `(scope, source, event_id)`. `None` never deduplicates.
    #[serde(default)]
    pub delivery: Option<DeliveryId>,
    /// The Work or Execution this fact is about; None keeps it a system fact.
    pub subject_work_id: Option<WorkId>,
    pub subject_execution_id: Option<ExecutionId>,
    pub fact: ObservationFact,
    pub observed_unix_seconds: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ObservationFact {
    /// Durable incremental Invocation lifecycle evidence (#888): the
    /// bounded record the local supervisor and remote executor write at
    /// meaningful transitions. Diagnostic evidence only — it never
    /// satisfies a gate or replaces writer-stop proof.
    InvocationLifecycle {
        evidence: Box<crate::lifecycle_evidence::InvocationLifecycle>,
    },
    ProcessState {
        invocation_id: InvocationId,
        process_identity: String,
        state: ProcessStateFact,
        /// The proven exit status the supervisor collected when it
        /// reaped the writer's own exit — `Some(0)` is the only
        /// positive completion evidence a gate may count. `None`
        /// means the process resolved without a proven status
        /// (reparented, ended by a signal, or reported by a path that
        /// never held the child); it is never a pass.
        #[serde(default)]
        exit_code: Option<i32>,
    },
    Artifact {
        invocation_id: InvocationId,
        required_artifact: String,
        state: ArtifactFact,
    },
    /// The worker runtime definitely refused the launch before any
    /// process existed — distinct from `ProcessState::Unknown`.
    LaunchRefused {
        invocation_id: InvocationId,
        reason: String,
    },
    /// The launch's leader was spawned into this process group. The
    /// supervisor commits it the moment the spawn call returns —
    /// before the running commit — so an unidentified launch keeps a
    /// durable handle on its group even when the leader's identity
    /// commit never landed. The unidentified-launch absence proof
    /// reads it back and enumerates the group for descendants that
    /// escaped the signature and directory scans without calling
    /// `setsid`.
    LaunchGroup {
        invocation_id: InvocationId,
        pgid: i32,
        /// The leader's start as captured at report time: `pgid` is
        /// the leader's pid, so the group member at that slot is the
        /// owner identity the absence proof verifies the group
        /// against — a live process there with a different start means
        /// the number was recycled after the leader died and the whole
        /// group is a foreign family. `None` when the spawn could not
        /// capture it; the owner slot is then unverifiable and the
        /// member check stays conservative.
        #[serde(default)]
        leader_started_at: Option<String>,
    },
    /// The bounded escalation for an unidentified launch whose
    /// absence scans could not be completed a bounded number of
    /// consecutive times. The launch stays an unresolved writer — a
    /// live process may still exist, so the slot is never released —
    /// but the unprovable absence is surfaced to the operator as a
    /// distinct outcome instead of an indefinite `uncertain` hold.
    /// The escalation surfaces the outcome; it does not conclude it:
    /// the absence scans keep running underneath, so a later provable
    /// answer still resolves the writer.
    LaunchAbsenceUnprovable {
        invocation_id: InvocationId,
        reason: String,
    },
    /// The supervisor refused dispatch before any Invocation existed:
    /// a required input body was missing, stale, corrupt, oversized,
    /// or otherwise undeliverable. `code` is a `request.*`
    /// dispatch-refusal code for request-integrity refusals, or the
    /// named lane class for identity/permission refusals — e.g.
    /// `reviewer_permission_unavailable` (#321); no process ever ran
    /// for the request.
    DispatchRefused {
        request_id: String,
        code: String,
        detail: String,
    },
    /// The remote-executor reconciler fenced a bound request (contract
    /// §14, #378): a possibly-live remote writer can no longer be
    /// proven under its recorded binding — the endpoint restarted
    /// under a new incarnation, the durable operation ledger was
    /// contradicted, the bounded transport/answer budget ran out, or
    /// the coordinator's own records failed verification. The writer
    /// reservation is held: a fence is fail-closed evidence, never
    /// proof the remote process stopped. `invocation_id` is `None`
    /// when the binding's request could not be mapped to a local
    /// Invocation — the fence still names the bound request so the
    /// record is never dropped.
    RemoteFence {
        request_id: String,
        invocation_id: Option<InvocationId>,
        class: RemoteFenceClass,
        detail: String,
    },
    /// The supervisor-collected `taisan.worker.report/2` evidence for
    /// one v2 Invocation (`docs/v0.3.md` §6): the classification the
    /// envelope earned against the exact durable request binding,
    /// plus references to the retained report/log bodies. Claims
    /// inside the report — `claimed_head`, `claimed_checks`,
    /// `findings`, `invariant_items` — stay claims: they are
    /// evidence for later gates, never authority over artifacts or
    /// completion. The accepted `classification` is the one verdict
    /// the report contract grants the lane: `failure` is §6.1's
    /// no-automatic-retry class and settles the producing writer's
    /// parked Execution `failed`; `unavailable` maps through the
    /// worker-protocol failure table to environment repair, pausing
    /// the Execution with an operator prerequisite — both dispositions
    /// applying over the `waiting|reconciliation` park (#641). Every
    /// other classification stays evidence only.
    WorkerReport {
        invocation_id: InvocationId,
        request_id: String,
        classification: ReportClassification,
        /// The report envelope's own reason code — the typed verdict
        /// the classification flattens away (`auth_unavailable` vs
        /// `provider_unavailable` both read `Unavailable` here, and
        /// the #320 reviewer/judge taxonomy decides credential park
        /// vs bounded retry on exactly that code). `None` for
        /// `absent`/`invalid` classes, for collections that sealed
        /// before a report body could be parsed, and for facts
        /// recorded before this field existed.
        #[serde(default)]
        reason_code: Option<String>,
        /// Bounded diagnostic the collecting adapter or endpoint
        /// attached to this classification — a collection's
        /// `invalid_reason`, a fence detail, or a bounded tail of the
        /// retained `runtime.log` for non-clean classes — so the
        /// provider's own error prose reaches the durable record
        /// instead of surviving only inside CAS evidence (#320).
        /// Diagnostic only: never parsed for decisions, bounded
        /// before persistence.
        #[serde(default)]
        detail: Option<String>,
        /// The retained report evidence: CAS body id of the exact
        /// bytes the supervisor read, the retained byte count, and
        /// whether the on-disk file exceeded the read bound (an
        /// oversize report keeps a bounded truncated prefix, never
        /// the tail it did not read). `None` whenever no bytes were
        /// retained — the `absent` class, and `invalid`
        /// classifications whose path was unsafe or unreadable.
        report: Option<WorkerReportEvidence>,
        /// The measured `runtime.log` retention under the same
        /// bounded-read rule; `None` when no regular log file existed
        /// or the path was unsafe or unreadable — the worker's own
        /// `log` descriptor stays a claim inside the report body.
        log: Option<WorkerReportEvidence>,
        /// The approved-set invariant ids this report's
        /// `invariant_items` claimed `violates` (#772): the durable,
        /// enumerable identity of the claim — the scope an
        /// `invariant_override` decision discharges, item by item.
        /// Claims only, parsed under the closed member grammar; a
        /// violation substantiates only when its cited evidence refs
        /// resolve (#871), so an unresolved claim also enumerates
        /// under `inconclusive_ids` and invalid `conforms` refs
        /// invalidate the report with both sets empty. Facts recorded
        /// before the member existed carry `[]` — an unenumerable
        /// violation is fail-closed: it can never be discharged.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        violated_ids: Vec<String>,
        /// The approved-set invariant ids this report settles as
        /// unproven evidence (#772, #793): every `inconclusive` claim,
        /// plus every `violates` claim citing no `refs` or whose
        /// cited evidence refs do not resolve (#871) — an
        /// unsubstantiated violation is adjudicated inconclusive, so
        /// it enumerates under both sets and the substantiated
        /// violation set is `violated_ids − inconclusive_ids`. An
        /// invalid `conforms` reference invalidates the whole report
        /// instead. A discharged violation must consult them before
        /// releasing the pending publish — an inconclusive item is
        /// settled unproven evidence, never a pass.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        inconclusive_ids: Vec<String>,
    },
    /// A different report-byte identity observed for an Invocation
    /// that already carries accepted `WorkerReport` evidence. The
    /// conflict is retained alongside — the accepted bytes are never
    /// overwritten and the new bytes are never silently adopted.
    WorkerReportConflict {
        invocation_id: InvocationId,
        request_id: String,
        /// The accepted report evidence identity (`None` = the
        /// accepted fact retained no report bytes — an `absent`
        /// report, or an invalid one whose path was unsafe or
        /// unreadable).
        accepted_report: Option<WorkerReportEvidence>,
        /// The conflicting identity now observed (`None` = no bytes
        /// were retained this collection — the report file is gone,
        /// or its path is unsafe or unreadable).
        observed_report: Option<WorkerReportEvidence>,
    },
    /// The supervisor's verdict on one retained Worker `claimed_head`
    /// checked against an acknowledged handoff's `produced` commit
    /// (`docs/v0.3.md` §6.3). The claim stays evidence: `agrees`
    /// records whether the claim named the commit the handoff
    /// actually promoted, and a `false` verdict never moves,
    /// replaces, or blocks the artifact — the acknowledged ref plus
    /// supervisor-run verification on that exact commit remain the
    /// only authority.
    ClaimedHeadCheck {
        invocation_id: InvocationId,
        /// The artifact whose `produced` commit was compared — one
        /// Invocation may hand off several required artifacts, each
        /// with its own promoted commit.
        artifact_id: String,
        /// The commit the Worker claimed (always present — a report
        /// carrying no `claimed_head` records no verdict at all).
        claimed: String,
        /// The commit the acknowledged handoff promoted.
        produced: String,
        /// `claimed == produced`.
        agrees: bool,
    },
    /// The artifact handoff became durable: `produced` is the commit
    /// the acknowledged handoff promoted. Recorded when the supervisor
    /// cannot also form a `ClaimedHeadCheck` verdict — no retained
    /// Worker report, an `absent`/`invalid` classification,
    /// unavailable report bytes, or a report without `claimed_head` —
    /// so the acknowledgement still re-drives publication for a
    /// waiting Execution.
    HandoffAcknowledged {
        artifact_id: String,
        produced: String,
    },
    /// An authoritative read of a source issue. Drives the source gate:
    /// compared against the approved spec snapshot, never trusted by
    /// position or timestamp alone.
    Issue {
        issue: IssueRef,
        /// The host's version token for this read.
        source_revision: String,
        content_digest: String,
        state: IssueState,
    },
    /// A host-reported capability report. `authorization` combines
    /// adapter support with credential rights; `denied` or `unknown`
    /// never authorizes an effect.
    CapabilityReport {
        host: HostInstanceId,
        capabilities: Vec<CapabilityEntry>,
    },
    /// The current head of a change request.
    ChangeHead {
        change: ChangeRequestRef,
        head: CommitRevision,
    },
    /// A branch's current revision — tracks target-branch movement so a
    /// diff target moves when only the target branch does.
    BranchState {
        repository: RepositoryRef,
        branch: String,
        state: BranchState,
    },
    /// A managed change was recorded merged. `head` is the source head
    /// the merge landed and `base` is the target revision observed
    /// immediately after the merge — the new base sibling changes are
    /// re-checked against. `target_branch` names the branch the bounded
    /// sibling scan is scoped to.
    ChangeMerged {
        change: ChangeRequestRef,
        head: CommitRevision,
        base: CommitRevision,
        target_branch: String,
    },
    /// A host read reported the change request closed without merge.
    /// The applied `open_change_request` receipt stays durable history
    /// — never falsified — but stage satisfaction re-derives from the
    /// newest lifecycle evidence, so a close newer than the last
    /// live-head read retires the stage (#578). A reopened change
    /// reports a fresh `ChangeHead` and the stage re-satisfies; a
    /// merged change is the landed terminal `ChangeMerged` owns and
    /// never records this fact.
    ChangeClosed { change: ChangeRequestRef },
    /// A merge-detection read or a merge-scan slot ran for the change —
    /// the "last serviced" signal the bounded merge-detection and
    /// merge-scan sets share, so a deferred pair is reached on a later
    /// pass. `head` is the revision the pull reported at read time, the
    /// recorded merge head for a consumed scan, or the last recorded
    /// head when the read failed or reported an unusable revision — a
    /// serviced pair must always advance the ordering key. The fact is
    /// a delivery envelope for the service record, not history: ingest
    /// overwrites the pair's durable cursor on the Work's usage row and
    /// never appends an observation row, so the service can run every
    /// pass without growing the log. It is evidence of the service
    /// itself, never of a merge, a mergeability verdict, or new Work
    /// evidence: it does not mint a new attention occurrence.
    MergeCheck {
        change: ChangeRequestRef,
        head: CommitRevision,
    },
    /// A source-refresh read slot ran for the declared source — the
    /// "last serviced" signal the pass's source queue orders by, so a
    /// source deferred by the pass deadline is reached on a later
    /// pass instead of the same leading set re-reading every pass
    /// (#809). A consumed slot stamps the record even when the read
    /// lands unchanged or unavailable — cases that append no `Issue`
    /// fact — so a stable source cannot pin the queue's head. The
    /// fact is a delivery envelope for the service record, not
    /// history: ingest overwrites the source's durable cursor on the
    /// Work's usage row and never appends an observation row. It is
    /// evidence of the service itself, never of source content: it
    /// does not drive the source gate.
    SourceRefresh { issue: IssueRef },
    /// A change-pair poll slot ran for the `(Work, change)` pair — the
    /// "last serviced" signal the source-refresh pass orders its
    /// change-pair queue by, so a pair deferred by the pass deadline
    /// is reached on a later pass instead of the same leading set
    /// re-reading every pass (#852). A consumed slot stamps the record
    /// even when the poll lands unchanged, closed or unavailable —
    /// cases that append no `ChangeHead` fact — so a stable or failing
    /// pair cannot pin the queue's head. The fact is a delivery
    /// envelope for the service record, not history: ingest overwrites
    /// the pair's durable cursor on the Work's usage row and never
    /// appends an observation row.
    ChangePoll { change: ChangeRequestRef },
    /// The host's mergeability verdict for one exact `(head, base)`
    /// pair. A `Conflicting` verdict carries the paths the host could
    /// report; a verdict the host could not establish is `Unknown` with
    /// a reason, never an invented conflict.
    Mergeability {
        target: DiffTarget,
        state: MergeabilityState,
        #[serde(default)]
        conflicting_paths: Vec<String>,
        #[serde(default)]
        reason: Option<String>,
    },
    /// One named check conclusion on an exact head.
    Check {
        change: ChangeRequestRef,
        head: CommitRevision,
        check_id: String,
        producer: HostActorRef,
        conclusion: CheckConclusion,
    },
    /// The bounded head-to-head diff files the adapter observed
    /// between a prior reviewed head and the current head (#936): the
    /// positive-evidence input for cross-round verified-fixed matching.
    /// Missing or unmapped evidence never closes a finding — omission
    /// alone stays kept-open.
    ReviewDiff {
        change: ChangeRequestRef,
        from_head: CommitRevision,
        to_head: CommitRevision,
        files: Vec<crate::publication::ReviewDiffFile>,
    },
    /// One review collection. On ingest, a `complete` review seals an
    /// immutable round for its exact diff target; an identical set on a
    /// re-delivery is idempotent, a different set installs a new round.
    Review {
        target: DiffTarget,
        /// The reviewing source identity (collector or reviewer id).
        source: String,
        source_revision: Option<String>,
        completeness: Completeness,
        occurrences: Vec<OccurrenceInput>,
    },
    /// One invariant-lane assessment for an exact diff target. A lane
    /// passes only on `complete` assessments whose every required item
    /// is `positive`; omissions and `inconclusive` items cannot pass.
    Assessment {
        target: DiffTarget,
        /// Digest over the assessed invariant id set.
        set_digest: String,
        complete: bool,
        items: Vec<AssessmentItem>,
        /// The `InvariantCheck` Invocation this assessment binds (#653):
        /// the v2 binder stamps the Invocation whose report it judged,
        /// so the lane can count only the verdict the *latest* check
        /// earned — a stale or externally emitted fact can never
        /// satisfy the gate for a check that did not produce it.
        /// `None` on every fact that did not come through the v2
        /// binder (s1 emissions, external ingest, v1 lanes); under a
        /// v2 check an unbound fact never counts.
        #[serde(default)]
        invocation_id: Option<InvocationId>,
    },
    /// One durable stage-pipeline record. The loop writes an entry record
    /// when it enters a stage and terminal records as evidence arrives;
    /// the fact itself never authorizes a transition. Core persists these
    /// records through its own transaction — `handle_observation` refuses
    /// a delivered record, since ingest carries no authority to write
    /// pipeline history.
    StageEvidence {
        evidence: crate::stage::StageEvidence,
    },
    /// The normalized result for a recorded `HostActionIntent`. An
    /// `applied` result must carry at least one normalized effect fact
    /// matching the intent's immutable payload — an unsupported claim
    /// never marks the intent applied.
    HostActionResult {
        action_id: String,
        /// The actor the host authenticated, when reported; recorded so
        /// a receipt that ran as the wrong actor can be flagged.
        #[serde(default)]
        authenticated_actor: Option<HostActorRef>,
        status: HostActionStatus,
        effects: Vec<NormalizedEffectFact>,
    },
    /// One typed host read — the `observe` half of the host port. Binds
    /// the subject, the exact revision it read, the actor the host
    /// reports, and the read's completeness. `subject_version` is the
    /// remote's version of that subject at read time: ordering is by
    /// recorded revision, never delivery order, so a delayed older read
    /// is retained as history and can never move the recorded revision
    /// backward.
    HostRead {
        subject: ReadSubject,
        /// `None` when the read could not produce its required revision
        /// form — paired with `Partial`/`Unavailable` completeness and
        /// never treated as current.
        revision: Option<ReadRevision>,
        subject_version: u64,
        actor: HostActorRef,
        completeness: Completeness,
    },
}

impl ObservationFact {
    /// The serialized `$.kind` tag — the string the store's kind index
    /// keys on. `serde(tag = "kind", rename_all = "snake_case")`
    /// derives it from the variant name; this is the same value without
    /// re-serializing the fact.
    pub fn kind_tag(&self) -> &'static str {
        match self {
            Self::InvocationLifecycle { .. } => "invocation_lifecycle",
            Self::ProcessState { .. } => "process_state",
            Self::Artifact { .. } => "artifact",
            Self::LaunchRefused { .. } => "launch_refused",
            Self::LaunchGroup { .. } => "launch_group",
            Self::LaunchAbsenceUnprovable { .. } => "launch_absence_unprovable",
            Self::DispatchRefused { .. } => "dispatch_refused",
            Self::RemoteFence { .. } => "remote_fence",
            Self::WorkerReport { .. } => "worker_report",
            Self::WorkerReportConflict { .. } => "worker_report_conflict",
            Self::ClaimedHeadCheck { .. } => "claimed_head_check",
            Self::HandoffAcknowledged { .. } => "handoff_acknowledged",
            Self::Issue { .. } => "issue",
            Self::CapabilityReport { .. } => "capability_report",
            Self::ChangeHead { .. } => "change_head",
            Self::BranchState { .. } => "branch_state",
            Self::ChangeMerged { .. } => "change_merged",
            Self::ChangeClosed { .. } => "change_closed",
            Self::MergeCheck { .. } => "merge_check",
            Self::SourceRefresh { .. } => "source_refresh",
            Self::ChangePoll { .. } => "change_poll",
            Self::Mergeability { .. } => "mergeability",
            Self::Check { .. } => "check",
            Self::ReviewDiff { .. } => "review_diff",
            Self::Review { .. } => "review",
            Self::Assessment { .. } => "assessment",
            Self::StageEvidence { .. } => "stage_evidence",
            Self::HostActionResult { .. } => "host_action_result",
            Self::HostRead { .. } => "host_read",
        }
    }

    /// The change-request identity the fact carries at whichever
    /// recorded slot the serialized form exposes: `$.change`
    /// (`change_head`, `check`, `merge_check`, `change_poll`,
    /// `change_merged`, `change_closed`), `$.target.change` (`mergeability`, `review`,
    /// `assessment`), or `$.subject.change` (a `host_read` of a
    /// change-scoped subject). Facts with no change slot return `None`.
    /// The store's change-scoped read keys on this identity's
    /// `(repository, change_request)`; the host half is not part of
    /// the key — rows written before host-instance unification carry
    /// raw endpoint spellings only the canonicalized comparison can
    /// match.
    pub fn change(&self) -> Option<&ChangeRequestRef> {
        match self {
            Self::ChangeHead { change, .. }
            | Self::Check { change, .. }
            | Self::MergeCheck { change, .. }
            | Self::ChangePoll { change }
            | Self::ChangeMerged { change, .. }
            | Self::ChangeClosed { change }
            | Self::ReviewDiff { change, .. } => Some(change),
            Self::Mergeability { target, .. }
            | Self::Review { target, .. }
            | Self::Assessment { target, .. } => Some(&target.change),
            Self::HostRead { subject, .. } => subject.change(),
            _ => None,
        }
    }

    /// Every change-request identity the fact durably carries: the
    /// direct change slot (see [`Self::change`]) plus each normalized
    /// effect's change on an applied `HostActionResult` receipt (an
    /// opened-change receipt names the PR inside `ChangeOpened`, not a
    /// top-level slot). A failed, unsupported, unknown, or retired
    /// receipt is evidence of an attempt, never a recorded change
    /// identity. `display_number` is presentation metadata and takes
    /// no part in equality.
    pub fn changes(&self) -> Vec<&ChangeRequestRef> {
        let mut changes = Vec::new();
        if let Some(change) = self.change() {
            changes.push(change);
        }
        if let Self::HostActionResult {
            status: HostActionStatus::Applied,
            effects,
            ..
        } = self
        {
            changes.extend(effects.iter().filter_map(NormalizedEffectFact::change));
        }
        changes
    }

    /// Whether the fact carries `change` in any change slot or applied
    /// host-action effect.
    pub fn carries_change(&self, change: &ChangeRequestRef) -> bool {
        self.changes().contains(&change)
    }
}

impl NormalizedEffectFact {
    /// The change-request identity the normalized effect names, when
    /// it carries one (`RefPublished` names a branch, not a change).
    pub fn change(&self) -> Option<&ChangeRequestRef> {
        match self {
            Self::ChangeOpened { change, .. }
            | Self::MetadataUpdated { change, .. }
            | Self::CommentPosted { change, .. }
            | Self::ReviewPublished { change, .. }
            | Self::ReplyPosted { change, .. }
            | Self::ThreadResolved { change, .. }
            | Self::ReadyObserved { change, .. } => Some(change),
            Self::RefPublished { .. } => None,
        }
    }
}

/// A typed host read subject: the variant names the subject kind, the
/// fields carry the scoped subject identity. Ordering and equality are
/// over the full identity — the same display number or branch name on
/// another repository is a different subject.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ReadSubject {
    /// The repository itself: its recorded default-branch head.
    Repository { repository: RepositoryRef },
    /// One allowlisted issue's authoritative content read.
    Issue { issue: IssueRef },
    /// A change request's head-bound read.
    Pr { change: ChangeRequestRef },
    /// A branch/ref head inside one repository.
    Head {
        repository: RepositoryRef,
        branch: String,
    },
    /// An immutable diff snapshot for one `(base, head)` pair — each
    /// distinct pair is a distinct subject, so a snapshot is never
    /// revised in place.
    Diff { snapshot: DiffSnapshot },
    /// One named check on one change request.
    Check {
        change: ChangeRequestRef,
        check: String,
    },
    /// A change request's review stream.
    Review { change: ChangeRequestRef },
}

impl ReadSubject {
    /// The change identity the subject carries at `$.change` in the
    /// serialized form, when it is a change-scoped subject.
    pub fn change(&self) -> Option<&ChangeRequestRef> {
        match self {
            Self::Pr { change } | Self::Check { change, .. } | Self::Review { change } => {
                Some(change)
            }
            Self::Repository { .. }
            | Self::Issue { .. }
            | Self::Head { .. }
            | Self::Diff { .. } => None,
        }
    }

    /// A deterministic scoped key for adapter-side bookkeeping (remote
    /// version maps, delivery identities). Repository-scoped identities
    /// stay scoped — display metadata takes no part in it.
    pub fn key(&self) -> String {
        match self {
            Self::Repository { repository } => format!("repo:{repository}"),
            Self::Issue { issue } => format!("issue:{issue}"),
            Self::Pr { change } => format!("pr:{change}"),
            Self::Head { repository, branch } => format!("head:{repository}:{branch}"),
            Self::Diff { snapshot } => format!("diff:{}", snapshot.snapshot_id()),
            Self::Check { change, check } => format!("check:{change}:{check}"),
            Self::Review { change } => format!("review:{change}"),
        }
    }
}

/// The per-kind revision a host read observed. The form is fixed by the
/// subject kind; a read that cannot produce its required form records a
/// partial completeness instead.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ReadRevision {
    /// `repository` (default-branch head), `head` (branch head) and
    /// `pr` (change head): the exact commit revision observed.
    Sha { revision: CommitRevision },
    /// `issue`: the host's content revision token plus content digest.
    Issue {
        source_revision: String,
        content_digest: String,
    },
    /// `check`: the check-run identity plus the exact head it examined.
    Check {
        check_run_id: String,
        head: CommitRevision,
    },
    /// `review`: the newest review identity the stream reports.
    Review { review_id: String },
    /// `diff`: the immutable snapshot identity of the `(base, head)`
    /// pair read.
    DiffSnapshot { snapshot_id: String },
}

/// One reported capability: support is adapter capability,
/// authorization is credential rights for the bound actor. Both must be
/// `supported`/`authorized` for Core to treat the capability as held.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapabilityEntry {
    pub capability: HostCapability,
    pub support: CapabilityState,
    pub authorization: CapabilityState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CapabilityState {
    Supported,
    Authorized,
    Denied,
    Unknown,
}

impl CapabilityEntry {
    /// Held only when the adapter reports support and the credential is
    /// authorized; `unknown` or `denied` in either field is not held.
    pub fn usable(&self) -> bool {
        matches!(self.support, CapabilityState::Supported)
            && matches!(self.authorization, CapabilityState::Authorized)
    }

    pub fn denied(&self) -> bool {
        matches!(self.support, CapabilityState::Denied)
            || matches!(self.authorization, CapabilityState::Denied)
    }
}

/// How complete a review delivery is. A `partial`/`unavailable` review
/// is recorded but can never satisfy a requirement.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Completeness {
    Complete,
    Partial { reason: String },
    Unavailable { reason: String },
}

impl Completeness {
    pub fn is_complete(&self) -> bool {
        matches!(self, Self::Complete)
    }
}

/// One finding as delivered by the source. `source_key` is the
/// source-supplied stable key; Core assigns the install-scoped
/// occurrence id at seal time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OccurrenceInput {
    pub source_key: String,
    #[serde(default)]
    pub content_digest: Option<String>,
    #[serde(default)]
    pub severity: Option<String>,
    #[serde(default)]
    pub position: Option<String>,
    #[serde(default)]
    pub thread_id: Option<String>,
    /// The human-readable finding text the claim carried — what the
    /// reviewer found, so operators and Fix workers read the sealed
    /// evidence rather than only its key. Absent on facts recorded
    /// before the field existed and on adapter-minted occurrences
    /// that carry no prose.
    #[serde(default)]
    pub summary: Option<String>,
    /// The producer's own decidability claim (#787). Absent on facts
    /// recorded before the field existed and on sources that never
    /// mark it — an unmarked finding always keeps the human gate.
    #[serde(default)]
    pub disposition: Option<crate::domain::FindingDecidability>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AssessmentItem {
    /// The required invariant id.
    pub id: String,
    pub verdict: AssessmentVerdict,
    #[serde(default)]
    pub refs: Vec<EvidenceRef>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AssessmentVerdict {
    Positive,
    Negative,
    Inconclusive,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProcessStateFact {
    Running,
    Exited,
    Unknown,
}

/// The closed remote-fence taxonomy (contract §14, #378): every
/// reconciliation failure class names one of these so the Attention a
/// fenced writer produces is named by its class.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RemoteFenceClass {
    /// The session/hello responder incarnation differs from the
    /// recorded `bound_incarnation_id` while a writer may still live —
    /// the endpoint restart left the binding's liveness unverifiable.
    IncarnationChanged,
    /// Connect/IO faults exceeded `transport_max_retries` — the
    /// endpoint could not be reached inside the bounded budget.
    TransportExhausted,
    /// The endpoint's replay fence refused a recorded command as
    /// `conflicting_replay` — the two ledgers disagree about an
    /// operation identity; nothing may proceed under disagreement.
    ConflictingReplay,
    /// Receipts answered `unknown`/`unavailable` past the bounded
    /// budget — liveness stayed unverifiable long enough to fence.
    Unanswerable,
    /// A durable binding or operation row failed read-side
    /// verification — reconciliation never acts on corrupt evidence.
    RecordCorrupt,
    /// The local store refused a reconcile write (a CAS loss or a
    /// locally conflicting replay) — an orchestration disagreement
    /// the pass cannot resolve alone.
    LedgerConflict,
}

impl RemoteFenceClass {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::IncarnationChanged => "incarnation_changed",
            Self::TransportExhausted => "transport_exhausted",
            Self::ConflictingReplay => "conflicting_replay",
            Self::Unanswerable => "unanswerable",
            Self::RecordCorrupt => "record_corrupt",
            Self::LedgerConflict => "ledger_conflict",
        }
    }

    /// The closed decode counterpart: a stored value outside the
    /// vocabulary is `None`, never a guessed class.
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "incarnation_changed" => Some(Self::IncarnationChanged),
            "transport_exhausted" => Some(Self::TransportExhausted),
            "conflicting_replay" => Some(Self::ConflictingReplay),
            "unanswerable" => Some(Self::Unanswerable),
            "record_corrupt" => Some(Self::RecordCorrupt),
            "ledger_conflict" => Some(Self::LedgerConflict),
            _ => None,
        }
    }
}

/// Whether the required process observations for bounded Worker-report
/// collection are recorded yet.
///
/// Collection begins only after (a) a launch acceptance binding a live
/// process to the Invocation — either a recorded `Running` observation
/// or the process identity durably recorded on the Invocation row — is
/// followed by (b) a terminal `Exited` observation for that same
/// process. A report read before both exist is deferred, never
/// recorded: a live writer could still change the very bytes a
/// premature read would retain, and a terminal fact without the
/// matching launch acceptance does not prove which process ended.
///
/// `Unknown` is deliberately not terminal here: it records an
/// unverifiable liveness state, not the proven stop a collection
/// depends on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReportCollectionGate {
    /// Both required observations are recorded in order.
    Ready,
    /// Neither a launch-acceptance `Running` fact nor a durable
    /// process identity binds a live process to the Invocation yet.
    AwaitingLaunchAcceptance,
    /// The launch is recorded, but no terminal `Exited` fact for that
    /// same process follows it yet.
    AwaitingTerminalObservation,
}

/// Evaluate the report-collection gate over one Execution's recorded
/// observations in their durable order. A terminal fact can satisfy
/// the gate only when it names the process the launch acceptance
/// bound: either a preceding `Running` observation for the same
/// identity, or the Invocation's durably recorded process identity.
/// The latter covers a crash between persisting the identity and
/// recording `Running` — the durable identity already proves which
/// process was launched, so its terminal fact is not lost evidence.
/// A terminal fact naming a different process identity never satisfies
/// the gate.
pub fn report_collection_gate(
    observations: &[Observation],
    invocation_id: &InvocationId,
    recorded_identity: Option<&str>,
) -> ReportCollectionGate {
    let durable_identity = recorded_identity.filter(|identity| !identity.is_empty());
    let mut launch_identity: Option<&str> = None;
    for observation in observations {
        let ObservationFact::ProcessState {
            invocation_id: recorded,
            process_identity,
            state,
            ..
        } = &observation.fact
        else {
            continue;
        };
        if recorded != invocation_id {
            continue;
        }
        match state {
            ProcessStateFact::Running if !process_identity.is_empty() => {
                launch_identity = Some(process_identity.as_str());
            }
            ProcessStateFact::Exited => {
                let observed = process_identity.as_str();
                let matches_launch = launch_identity.is_some_and(|launch| launch == observed);
                let matches_durable = durable_identity.is_some_and(|durable| durable == observed);
                if matches_launch || matches_durable {
                    return ReportCollectionGate::Ready;
                }
            }
            _ => {}
        }
    }
    if launch_identity.is_some() || durable_identity.is_some() {
        ReportCollectionGate::AwaitingTerminalObservation
    } else {
        ReportCollectionGate::AwaitingLaunchAcceptance
    }
}

/// `Present` must carry a digest: the artifact's exact payload identity.
/// A `Corrupt` artifact is never `missing` — it is retained with its
/// reason and invalid. `Unfulfillable` is a structural refusal: the
/// declared artifact can never become present in this workspace, so
/// retrying would only burn the recovery budget. `ManifestDebris` is
/// distinct from both: tracked `artifact.json` bytes that parse as
/// `taisan.worker.artifact/1` bound to another producer are superseded
/// shim evidence, never repository content — the run's own manifest
/// may still supersede them, so the slot stays on the bounded
/// recovery path exactly like `missing` while the fact keeps the
/// debris class and its binding for diagnosis (#826).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactFact {
    Present { digest: String },
    Missing,
    Corrupt { reason: Option<String> },
    Unfulfillable { reason: String },
    ManifestDebris { reason: String },
}

/// One retained worker-output body referenced by a `WorkerReport`
/// fact: the CAS content id of the exact bytes the supervisor read,
/// how many bytes were retained, and whether the on-disk file
/// exceeded the read bound — a truncated retention is honest about
/// the tail it never read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerReportEvidence {
    /// The CAS `content_id` (`retained-body-cas-v1` digest) of the
    /// retained bytes — resolves through the body catalogue.
    pub body_id: String,
    /// Retained byte count (may be below the file's true size when
    /// `truncated`).
    pub bytes: u64,
    /// The file exceeded the invocation's budget bound; only the
    /// bounded prefix was retained.
    pub truncated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IssueState {
    Open,
    Closed,
    /// The read could not be completed; distinct from a missing issue.
    Unavailable,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BranchState {
    At { revision: CommitRevision },
    Absent,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckConclusion {
    Success,
    Failure,
    Pending,
}

/// The claimed result of a host action. `Applied` is only honored when
/// the accompanying normalized effect facts match the recorded intent.
/// `Pending` is the recorded-not-yet-attempted state of an outbox intent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum HostActionStatus {
    Pending,
    Applied,
    /// A definite no-effect failure: safe to retry, counts transport.
    Failed {
        reason: String,
    },
    /// The host's capability map does not contain the operation:
    /// terminal and explicit, never a permission verdict, and never
    /// retried as a transport failure.
    Unsupported {
        reason: String,
    },
    /// The action's effect cannot be determined; never treated as
    /// success and never silently re-attempted. Reason
    /// `attempt_started` is the write drain's own mark — committed
    /// immediately before the remote mutation so a crash leaves a
    /// reconcilable `unknown`, never a retirable `pending` (#576).
    Unknown {
        reason: String,
    },
    /// A lifecycle tombstone, never a host verdict: the intent's owning
    /// Execution ended (or was superseded) before the intent was
    /// attempted, so the write can never legitimately land — a dead
    /// Execution owns no live effect. Retiring a `pending` intent is
    /// the durable answer to the outbox reviving it under a later
    /// Execution's identity; an `unknown` intent is never retired —
    /// its possibly-landed effect stays reconcilable. `retired` is
    /// terminal for stage gates too: only `pending`/`unknown` count as
    /// outstanding.
    Retired {
        reason: String,
    },
}

/// How the observed ref relates to the produced revision.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RefRelation {
    Equal,
    /// The observed ref descends from the produced revision — the push
    /// succeeded and someone (possibly us) added commits on top.
    Ancestor,
    /// The observed ref does not contain the produced revision — the
    /// recorded produced revision was not landed.
    Diverged,
}

/// A normalized effect fact inside a host-action receipt. Each variant
/// names the exact subject so a receipt can be matched against the
/// recorded intent's immutable payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum NormalizedEffectFact {
    RefPublished {
        repository: RepositoryRef,
        branch: String,
        produced: CommitRevision,
        observed: CommitRevision,
        relation: RefRelation,
    },
    ChangeOpened {
        change: ChangeRequestRef,
        head: CommitRevision,
        source_branch: String,
        target_branch: String,
    },
    MetadataUpdated {
        change: ChangeRequestRef,
        head: CommitRevision,
        fields_digest: String,
    },
    CommentPosted {
        change: ChangeRequestRef,
        comment_id: String,
        actor: HostActorRef,
        marker: String,
        body_digest: String,
        target: Option<DiffTarget>,
    },
    ReviewPublished {
        change: ChangeRequestRef,
        review_id: String,
        head: CommitRevision,
        body_digest: String,
        /// Digest of the inline comments attached to the review (#904).
        /// Absent on receipts recorded before inline comments existed.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        comments_digest: Option<String>,
        /// True when the host refused the inline anchors and the review
        /// was posted once body-only with the inline findings folded
        /// into `degraded_review_body` (#904).
        #[serde(default, skip_serializing_if = "is_false")]
        comments_degraded: bool,
    },
    ReplyPosted {
        change: ChangeRequestRef,
        thread_id: String,
        reply_id: String,
        marker: String,
        body_digest: String,
    },
    /// `target` echoes the diff target the write was bound to;
    /// `observed` is the head a fresh read reports after the write, and
    /// `relation` records how it relates to `target.head` — a racing
    /// actor may move the change across the write/read gap.
    ThreadResolved {
        change: ChangeRequestRef,
        thread_id: String,
        target: DiffTarget,
        observed: CommitRevision,
        relation: RefRelation,
    },
    /// `head` echoes the head the write was bound to; `observed` is the
    /// head a fresh read reports after the write, and `relation`
    /// records how it relates to `head`.
    ReadyObserved {
        change: ChangeRequestRef,
        head: CommitRevision,
        observed: CommitRevision,
        relation: RefRelation,
    },
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// An evidence-backed assessment. `succeeded` requires verified
/// current-target evidence and no unresolved writer, gate, or outgoing
/// host action. When the declared requirement set is nonempty,
/// `evidence_refs` must be nonempty typed references — never an empty
/// untyped list.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Outcome {
    pub state: crate::domain::ExecutionState,
    pub code: Option<String>,
    pub detail: Option<String>,
    pub evidence_refs: Vec<EvidenceRef>,
    pub recorded_seq: EventSequence,
}

/// Derived human-decision surface. A version identifies the actionable
/// condition; acknowledgement is scoped to that version.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Attention {
    pub work_id: WorkId,
    /// Bumps when the actionable condition changes — new evidence, an
    /// escalation, or a different required decision. Never timer-driven.
    pub version: AttentionVersion,
    pub reason: AttentionReason,
    /// The threshold that produced this Attention (e.g. uncertain duration).
    pub threshold: Option<String>,
    pub next_actor: String,
    pub next_action: String,
    pub since_seq: EventSequence,
}

pub type AttentionVersion = u64;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttentionReason {
    PausedJudgment,
    ConfirmedFailure,
    UncertainBeyondThreshold,
    /// No material progress beyond the policy window. A signal for
    /// human attention, never proof of termination.
    NoProgress,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn observation(fact: ObservationFact) -> Observation {
        Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(ExecutionId("e-1".into())),
            fact,
            observed_unix_seconds: 0,
        }
    }

    fn process(
        invocation_id: &InvocationId,
        identity: &str,
        state: ProcessStateFact,
    ) -> Observation {
        observation(ObservationFact::ProcessState {
            invocation_id: invocation_id.clone(),
            process_identity: identity.into(),
            state,
            exit_code: None,
        })
    }

    #[test]
    fn report_collection_is_awaiting_launch_acceptance_without_running() {
        let invocation = InvocationId("inv-1".into());
        let gate = report_collection_gate(&[], &invocation, None);
        assert_eq!(gate, ReportCollectionGate::AwaitingLaunchAcceptance);

        // A terminal fact alone does not prove launch acceptance —
        // neither an observed `Running` nor a durable identity names
        // the process, so the order is required, not just presence.
        let terminal = process(&invocation, "4242@10", ProcessStateFact::Exited);
        assert_eq!(
            report_collection_gate(&[terminal], &invocation, None),
            ReportCollectionGate::AwaitingLaunchAcceptance
        );
    }

    #[test]
    fn report_collection_accepts_terminal_for_a_durably_recorded_identity() {
        let invocation = InvocationId("inv-1".into());
        // The launch identity was committed to the Invocation row but
        // its `Running` observation was lost to a crash. The terminal
        // fact naming that same durable identity is still proof.
        let terminal = process(&invocation, "4242@10", ProcessStateFact::Exited);
        assert_eq!(
            report_collection_gate(&[terminal], &invocation, Some("4242@10")),
            ReportCollectionGate::Ready
        );
        // A terminal fact naming some other process is not this
        // launch's terminal observation.
        assert_eq!(
            report_collection_gate(
                &[process(&invocation, "9999@20", ProcessStateFact::Exited)],
                &invocation,
                Some("4242@10")
            ),
            ReportCollectionGate::AwaitingTerminalObservation
        );
    }

    #[test]
    fn report_collection_is_awaiting_terminal_after_launch_only() {
        let invocation = InvocationId("inv-1".into());
        let launch = process(&invocation, "4242@10", ProcessStateFact::Running);
        assert_eq!(
            report_collection_gate(&[launch], &invocation, None),
            ReportCollectionGate::AwaitingTerminalObservation
        );

        // An unverifiable liveness fact is not a proven terminal stop.
        let unknown = process(&invocation, "4242@10", ProcessStateFact::Unknown);
        assert_eq!(
            report_collection_gate(
                &[
                    process(&invocation, "4242@10", ProcessStateFact::Running),
                    unknown,
                ],
                &invocation,
                None
            ),
            ReportCollectionGate::AwaitingTerminalObservation
        );

        // A terminal fact naming a different process is not this
        // launch's terminal observation.
        assert_eq!(
            report_collection_gate(
                &[
                    process(&invocation, "4242@10", ProcessStateFact::Running),
                    process(&invocation, "9999@20", ProcessStateFact::Exited),
                ],
                &invocation,
                None
            ),
            ReportCollectionGate::AwaitingTerminalObservation
        );
    }

    #[test]
    fn report_collection_is_ready_after_matching_launch_and_terminal() {
        let invocation = InvocationId("inv-1".into());
        assert_eq!(
            report_collection_gate(
                &[
                    process(&invocation, "4242@10", ProcessStateFact::Running),
                    process(&invocation, "4242@10", ProcessStateFact::Exited),
                ],
                &invocation,
                None
            ),
            ReportCollectionGate::Ready
        );
    }

    #[test]
    fn report_collection_ignores_other_invocations_observations() {
        let invocation = InvocationId("inv-1".into());
        let other = InvocationId("inv-2".into());
        assert_eq!(
            report_collection_gate(
                &[
                    process(&other, "1111@1", ProcessStateFact::Running),
                    process(&other, "1111@1", ProcessStateFact::Exited),
                ],
                &invocation,
                None
            ),
            ReportCollectionGate::AwaitingLaunchAcceptance
        );
    }

    #[test]
    fn a_pre_reason_code_worker_report_fact_decodes_with_none_fields() {
        // #320: facts recorded before `reason_code`/`detail` existed
        // must still deserialize — the fields are serde-defaulted, and
        // a pre-change `unavailable` row reads exactly like a new row
        // that carried no code.
        let prior = serde_json::json!({
            "kind": "worker_report",
            "invocation_id": "inv-1",
            "request_id": "req-1",
            "classification": "unavailable",
            "report": null,
            "log": null,
        });
        let fact: ObservationFact = serde_json::from_value(prior).expect("prior row decodes");
        let ObservationFact::WorkerReport {
            classification,
            reason_code,
            detail,
            ..
        } = fact
        else {
            panic!("expected a worker_report fact");
        };
        assert_eq!(classification, ReportClassification::Unavailable);
        assert_eq!(reason_code, None);
        assert_eq!(detail, None);
    }

    #[test]
    fn a_pre_violated_ids_worker_report_fact_replays_identically() {
        // #772: facts recorded before `violated_ids` existed must
        // still decode — the member is serde-defaulted — and an empty
        // list must never write the member back: it adds nothing to a
        // replayed row and an unenumerable violation is fail-closed,
        // never dischargeable.
        let prior = serde_json::json!({
            "kind": "worker_report",
            "invocation_id": "inv-1",
            "request_id": "req-1",
            "classification": "unavailable",
            "report": null,
            "log": null,
        });
        let fact: ObservationFact = serde_json::from_value(prior).expect("prior row decodes");
        let ObservationFact::WorkerReport { violated_ids, .. } = &fact else {
            panic!("expected a worker_report fact");
        };
        assert!(violated_ids.is_empty());
        let encoded = serde_json::to_value(&fact).expect("reserializes");
        assert!(
            !encoded
                .as_object()
                .expect("a fact is an object")
                .contains_key("violated_ids"),
            "an empty violated_ids must not enter the durable shape: {encoded}"
        );
    }
}
