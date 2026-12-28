//! Durable invocation lifecycle evidence (`#888`).
//!
//! Abnormal termination used to leave only the final Worker report and
//! artifact. When both are absent, the stored records could not tell a
//! worker crash from an executor restart, a lost report write, or a
//! missing artifact. This module defines one bounded, credential-free
//! record that both the local supervisor and a remote executor endpoint
//! write incrementally at meaningful lifecycle transitions and carry on
//! operation receipts / observations.
//!
//! The record is diagnostic evidence only: it never satisfies a gate,
//! never replaces the writer-stop proof, and never binds an artifact.
//! Missing evidence therefore stays missing, and the existing recovery
//! bounds are unchanged.

use serde::{Deserialize, Serialize};

use crate::domain::{InvocationRole, canonical_json, sha256_hex};

/// The only lifecycle evidence format this build reads or writes.
pub const INVOCATION_LIFECYCLE_FORMAT: &str = "taisan.invocation.lifecycle/1";
/// At most this many milestones are retained in one bounded snapshot.
pub const MAX_LIFECYCLE_MILESTONES: usize = 32;
/// Bounded diagnostic detail carried by a milestone or failure reason.
pub const MAX_LIFECYCLE_DETAIL_BYTES: usize = 256;
/// Digest domain tag for a lifecycle evidence snapshot.
const LIFECYCLE_DIGEST_TAG: &str = "taisan.invocation.lifecycle.v1";

/// A bounded, incremental Invocation lifecycle record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InvocationLifecycle {
    pub format_version: String,
    pub request_id: String,
    pub invocation_id: String,
    #[serde(default)]
    pub execution_id: Option<String>,
    #[serde(default)]
    pub work_id: Option<String>,
    #[serde(default)]
    pub role: Option<InvocationRole>,
    /// `worker` or `verify`.
    pub task_kind: String,
    pub observer: LifecycleObserver,
    #[serde(default)]
    pub bound_incarnation_id: Option<String>,
    pub phase: LifecyclePhase,
    #[serde(default)]
    pub process: Option<LifecycleProcess>,
    /// Invocation/process start time when observed, never invented.
    #[serde(default)]
    pub started_at_unix_seconds: Option<i64>,
    pub updated_at_unix_seconds: i64,
    /// Monotonic revision of this record; the persistence layer advances
    /// it once per changed persisted write.
    pub revision: u64,
    /// The latest meaningful progress milestone.
    pub last_progress: LifecycleMilestone,
    /// Bounded history of settled lifecycle milestones.
    pub milestones: Vec<LifecycleMilestone>,
    pub termination: TerminationEvidence,
    pub interruption: InterruptionEvidence,
    pub report: OutputEvidence,
    pub log: OutputEvidence,
    pub artifact: ArtifactCustodyEvidence,
    pub collection: CollectionEvidence,
}

impl InvocationLifecycle {
    /// Construct a fresh Prepared snapshot. Identities and details are
    /// bounded by callers; `validate` refuses an over-bound record.
    #[allow(clippy::too_many_arguments)]
    pub fn prepared(
        observer: LifecycleObserver,
        request_id: impl Into<String>,
        invocation_id: impl Into<String>,
        execution_id: Option<String>,
        work_id: Option<String>,
        role: Option<InvocationRole>,
        task_kind: impl Into<String>,
        bound_incarnation_id: Option<String>,
        producing: bool,
        now_unix_seconds: i64,
    ) -> Self {
        let mut record = Self {
            format_version: INVOCATION_LIFECYCLE_FORMAT.into(),
            request_id: request_id.into(),
            invocation_id: invocation_id.into(),
            execution_id: execution_id.map(|s| bounded_token(&s)),
            work_id: work_id.map(|s| bounded_token(&s)),
            role,
            task_kind: task_kind.into(),
            observer,
            bound_incarnation_id: bound_incarnation_id.map(|s| bounded_token(&s)),
            phase: LifecyclePhase::Prepared,
            process: None,
            started_at_unix_seconds: None,
            updated_at_unix_seconds: now_unix_seconds,
            revision: 1,
            last_progress: LifecycleMilestone {
                at_unix_seconds: now_unix_seconds,
                kind: LifecycleMilestoneKind::Prepared,
                detail: None,
            },
            milestones: vec![LifecycleMilestone {
                at_unix_seconds: now_unix_seconds,
                kind: LifecycleMilestoneKind::Prepared,
                detail: None,
            }],
            termination: TerminationEvidence::pending(),
            interruption: InterruptionEvidence::None,
            report: OutputEvidence::NotObserved,
            log: OutputEvidence::NotObserved,
            artifact: ArtifactCustodyEvidence {
                state: if producing {
                    ArtifactCustodyState::AwaitingWorker
                } else {
                    ArtifactCustodyState::NotRequired
                },
                handoff: OutputEvidence::NotObserved,
                artifact_member: OutputEvidence::NotObserved,
                objects_bundle: OutputEvidence::NotObserved,
                detail: None,
            },
            collection: CollectionEvidence::NotAttempted,
        };
        record.enforce_bounds();
        record
    }

    /// Record one meaningful progress milestone and update `last_progress`,
    /// the bounded milestone history, and `updated_at`. The persistence layer
    /// advances `revision` when the changed snapshot is written.
    pub fn record_milestone(
        &mut self,
        kind: LifecycleMilestoneKind,
        at_unix_seconds: i64,
        detail: Option<String>,
    ) {
        let milestone = LifecycleMilestone {
            at_unix_seconds,
            kind,
            detail: detail.map(|d| bounded_detail(&d)),
        };
        self.last_progress = milestone.clone();
        self.milestones.push(milestone);
        self.enforce_bounds();
        self.updated_at_unix_seconds = self.updated_at_unix_seconds.max(at_unix_seconds);
    }

    /// Set the lifecycle phase without inventing a milestone.
    pub fn set_phase(&mut self, phase: LifecyclePhase) {
        self.phase = phase;
    }

    /// Whether this record is at a settled terminal phase.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self.phase,
            LifecyclePhase::Refused
                | LifecyclePhase::Stopped
                | LifecyclePhase::Collected
                | LifecyclePhase::Acknowledged
        )
    }

    /// Validate the closed schema and byte bounds. A malformed or
    /// over-bound record is refused, never silently truncated into a
    /// different claim.
    pub fn validate(&self) -> Result<(), String> {
        if self.format_version != INVOCATION_LIFECYCLE_FORMAT {
            return Err("unknown lifecycle evidence format".into());
        }
        if self.request_id.is_empty()
            || self.invocation_id.is_empty()
            || self.request_id.len() > 512
            || self.invocation_id.len() > 512
        {
            return Err("lifecycle identity is empty or over-bound".into());
        }
        if !matches!(self.task_kind.as_str(), "worker" | "verify") {
            return Err("unknown lifecycle task_kind".into());
        }
        if self.milestones.len() > MAX_LIFECYCLE_MILESTONES {
            return Err("lifecycle milestones exceed the bound".into());
        }
        if detail_over_bound(&self.last_progress.detail)
            || self.milestones.iter().any(|m| detail_over_bound(&m.detail))
            || detail_over_bound(&self.artifact.detail)
            || detail_str_over_bound(self.termination.detail())
            || detail_str_over_bound(self.interruption.detail())
            || detail_str_over_bound(self.collection.detail())
        {
            return Err("lifecycle detail exceeds the bound".into());
        }
        if !observer_valid(&self.observer) {
            return Err("lifecycle observer is over-bound or empty".into());
        }
        // Every bounded member — not only the subset checked above —
        // must already be inside its contract bound. Normalizing a clone
        // and comparing canonical bytes catches any over-bound optional
        // identity, process, output, artifact, collection, termination,
        // or interruption field that a peer supplied.
        let before = canonical_json(&serde_json::to_value(self).unwrap_or(serde_json::Value::Null));
        let mut bounded = self.clone();
        bounded.enforce_bounds();
        let after =
            canonical_json(&serde_json::to_value(&bounded).unwrap_or(serde_json::Value::Null));
        if before != after {
            return Err("lifecycle record contains an over-bound or unnormalizable field".into());
        }
        Ok(())
    }

    /// Bounded canonical digest: the dedupe identity the coordinator
    /// uses to make repeated identical receipts idempotent.
    pub fn digest(&self) -> String {
        let value = serde_json::to_value(self).unwrap_or(serde_json::Value::Null);
        sha256_hex(LIFECYCLE_DIGEST_TAG, &canonical_json(&value))
    }

    /// Trim every bounded member so a record written by a peer or
    /// caller can never grow beyond the contract bound.
    pub fn enforce_bounds(&mut self) {
        self.request_id = bounded_token(&self.request_id);
        self.invocation_id = bounded_token(&self.invocation_id);
        self.execution_id = self.execution_id.as_deref().map(bounded_token);
        self.work_id = self.work_id.as_deref().map(bounded_token);
        self.task_kind = if self.task_kind == "verify" {
            "verify".into()
        } else {
            "worker".into()
        };
        match &mut self.observer {
            LifecycleObserver::Supervisor => {}
            LifecycleObserver::Executor {
                endpoint_id,
                incarnation_id,
            } => {
                *endpoint_id = bounded_token(endpoint_id);
                *incarnation_id = bounded_token(incarnation_id);
            }
        }
        self.bound_incarnation_id = self.bound_incarnation_id.as_deref().map(bounded_token);
        if let Some(process) = &mut self.process {
            if let Some(evidence_ref) = &mut process.evidence_ref {
                *evidence_ref = bounded_token(evidence_ref);
            }
            if let Some(started_at) = &mut process.leader_started_at {
                *started_at = bounded_token(started_at);
            }
            if let Some(digest) = &mut process.identity_digest {
                *digest = bounded_token(digest);
            }
        }
        self.last_progress.detail = self.last_progress.detail.as_deref().map(bounded_detail);
        for milestone in &mut self.milestones {
            milestone.detail = milestone.detail.as_deref().map(bounded_detail);
        }
        if self.milestones.len() > MAX_LIFECYCLE_MILESTONES {
            let drop = self.milestones.len() - MAX_LIFECYCLE_MILESTONES;
            self.milestones.drain(0..drop);
        }
        self.termination.bound();
        self.interruption.bound();
        self.artifact.bound();
        self.collection.bound();
        self.report.bound();
        self.log.bound();
    }
}

fn observer_valid(observer: &LifecycleObserver) -> bool {
    match observer {
        LifecycleObserver::Supervisor => true,
        LifecycleObserver::Executor {
            endpoint_id,
            incarnation_id,
        } => {
            !endpoint_id.is_empty()
                && endpoint_id.len() <= 512
                && !incarnation_id.is_empty()
                && incarnation_id.len() <= 512
        }
    }
}

fn detail_over_bound(detail: &Option<String>) -> bool {
    detail
        .as_ref()
        .is_some_and(|d| d.len() > MAX_LIFECYCLE_DETAIL_BYTES)
}

fn detail_str_over_bound(detail: Option<&str>) -> bool {
    detail.is_some_and(|d| d.len() > MAX_LIFECYCLE_DETAIL_BYTES)
}

/// Bound a diagnostic string to the byte limit without splitting UTF-8.
pub fn bounded_detail(text: &str) -> String {
    let mut out = String::new();
    for ch in text.chars() {
        if ch.is_control() {
            if out.len() >= MAX_LIFECYCLE_DETAIL_BYTES {
                break;
            }
            out.push(' ');
            continue;
        }
        if out.len() + ch.len_utf8() > MAX_LIFECYCLE_DETAIL_BYTES {
            break;
        }
        out.push(ch);
    }
    out.trim().to_string()
}

/// Bound an opaque identity token; IDs are not secrets, but a peer must
/// not grow the durable record without limit.
pub fn bounded_token(text: &str) -> String {
    let mut out = String::new();
    for ch in text.chars() {
        if out.len() + ch.len_utf8() > 512 {
            break;
        }
        if ch.is_control() {
            continue;
        }
        out.push(ch);
    }
    out
}

/// Who observed this lifecycle record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum LifecycleObserver {
    Supervisor,
    Executor {
        endpoint_id: String,
        incarnation_id: String,
    },
}

/// The invocation's observed lifecycle phase.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LifecyclePhase {
    Prepared,
    Starting,
    Running,
    Stopping,
    Exited,
    Stopped,
    Collected,
    Acknowledged,
    Refused,
    Interrupted,
    Unknown,
}

/// One meaningful progress milestone in the bounded history.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LifecycleMilestone {
    pub at_unix_seconds: i64,
    pub kind: LifecycleMilestoneKind,
    #[serde(default)]
    pub detail: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleMilestoneKind {
    Prepared,
    StartIntentRecorded,
    ProcessSpawned,
    RunningObserved,
    ReportObserved,
    LogObserved,
    HandoffObserved,
    ArtifactMemberObserved,
    StopRequested,
    DeadlineEnforced,
    ProcessExited,
    StopProofCommitted,
    ReportAbsentAtExit,
    HandoffAbsentAtExit,
    CollectionAttempted,
    CollectionCollected,
    CollectionIncomplete,
    CollectionInvalid,
    CollectionAcknowledged,
    ExecutorRestartObserved,
    SupervisorRestartObserved,
    LaunchRefused,
    StartOutcomeUnknown,
    InspectionInconclusive,
}

/// The host-observable process identity, without argv, environment, or
/// filesystem paths.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LifecycleProcess {
    #[serde(default)]
    pub evidence_ref: Option<String>,
    #[serde(default)]
    pub leader_pid: Option<i32>,
    #[serde(default)]
    pub leader_started_at: Option<String>,
    #[serde(default)]
    pub leader_pgid: Option<i32>,
    #[serde(default)]
    pub identity_digest: Option<String>,
    #[serde(default)]
    pub descendant_count: usize,
}

/// Termination evidence: exit status, signal, and timeout are explicit
/// states — `unknown` is never rendered as a proven code.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TerminationEvidence {
    pub exit_status: ExitStatusEvidence,
    pub timeout: TimeoutStatusEvidence,
    #[serde(default)]
    pub observed_at_unix_seconds: Option<i64>,
    #[serde(default)]
    pub detail: Option<String>,
}

impl TerminationEvidence {
    pub fn pending() -> Self {
        Self {
            exit_status: ExitStatusEvidence::NotObserved,
            timeout: TimeoutStatusEvidence::NotObserved,
            observed_at_unix_seconds: None,
            detail: None,
        }
    }

    fn detail(&self) -> Option<&str> {
        self.detail.as_deref()
    }

    fn bound(&mut self) {
        self.detail = self.detail.as_deref().map(bounded_detail);
        if let ExitStatusEvidence::Signaled { signal } = &mut self.exit_status {
            signal.bound();
        }
        if let ExitStatusEvidence::Unknown { reason }
        | ExitStatusEvidence::NotApplicable { reason } = &mut self.exit_status
        {
            *reason = bounded_detail(reason);
        }
        if let TimeoutStatusEvidence::Unknown { reason } = &mut self.timeout {
            *reason = bounded_detail(reason);
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExitStatusEvidence {
    NotObserved,
    /// No process ever started (e.g. a proven `never_started` close).
    NotApplicable {
        reason: String,
    },
    Exited {
        code: i32,
    },
    Signaled {
        signal: SignalEvidence,
    },
    Unknown {
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum SignalEvidence {
    Known { signal: i32 },
    Unknown { reason: String },
}

impl SignalEvidence {
    fn bound(&mut self) {
        if let Self::Unknown { reason } = self {
            *reason = bounded_detail(reason);
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum TimeoutStatusEvidence {
    NotObserved,
    NotTimedOut,
    TimedOut {
        at_unix_seconds: i64,
        #[serde(default)]
        local_deadline_unix_ms: Option<i64>,
    },
    Unknown {
        reason: String,
    },
}

/// Interruption evidence, kept distinct from worker termination and
/// from report/artifact/collection outcomes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum InterruptionEvidence {
    None,
    StopRequested {
        at_unix_seconds: i64,
        #[serde(default)]
        operation_id: Option<String>,
    },
    StopProven {
        at_unix_seconds: i64,
        manner: String,
    },
    DeadlineEnforced {
        at_unix_seconds: i64,
        #[serde(default)]
        local_deadline_unix_ms: Option<i64>,
    },
    ExecutorRestart {
        previous_incarnation_id: String,
        observer_incarnation_id: String,
        at_unix_seconds: i64,
    },
    SupervisorRestart {
        at_unix_seconds: i64,
        #[serde(default)]
        detail: Option<String>,
    },
    Unknown {
        at_unix_seconds: i64,
        reason: String,
    },
}

impl InterruptionEvidence {
    fn detail(&self) -> Option<&str> {
        match self {
            Self::SupervisorRestart { detail, .. } => detail.as_deref(),
            _ => None,
        }
    }

    fn bound(&mut self) {
        match self {
            Self::StopRequested { operation_id, .. } => {
                *operation_id = operation_id.as_deref().map(bounded_token);
            }
            Self::StopProven { manner, .. } => *manner = bounded_token(manner),
            Self::ExecutorRestart {
                previous_incarnation_id,
                observer_incarnation_id,
                ..
            } => {
                *previous_incarnation_id = bounded_token(previous_incarnation_id);
                *observer_incarnation_id = bounded_token(observer_incarnation_id);
            }
            Self::SupervisorRestart { detail, .. } => {
                *detail = detail.as_deref().map(bounded_detail);
            }
            Self::Unknown { reason, .. } => *reason = bounded_detail(reason),
            Self::None | Self::DeadlineEnforced { .. } => {}
        }
    }
}

/// Observed state of one output member (`report.json`, `runtime.log`,
/// `handoff.json`, `artifact.json`). Only presence/size is recorded;
/// worker content is never copied into lifecycle evidence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum OutputEvidence {
    NotObserved,
    Absent,
    Present { bytes: u64 },
    Unsafe { reason: String },
    Unreadable { reason: String },
}

impl OutputEvidence {
    fn bound(&mut self) {
        match self {
            Self::Unsafe { reason } | Self::Unreadable { reason } => {
                *reason = bounded_detail(reason);
            }
            _ => {}
        }
    }
}

/// Artifact custody evidence: what the endpoint/local supervisor could
/// observe about handoff manifest, artifact member, object bundle, and
/// the custody stage. It never replaces coordinator artifact binding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactCustodyEvidence {
    pub state: ArtifactCustodyState,
    pub handoff: OutputEvidence,
    pub artifact_member: OutputEvidence,
    pub objects_bundle: OutputEvidence,
    #[serde(default)]
    pub detail: Option<String>,
}

impl ArtifactCustodyEvidence {
    fn bound(&mut self) {
        self.state.bound();
        self.handoff.bound();
        self.artifact_member.bound();
        self.objects_bundle.bound();
        self.detail = self.detail.as_deref().map(bounded_detail);
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum ArtifactCustodyState {
    NotRequired,
    AwaitingWorker,
    HandoffObserved,
    Produced,
    Missing { reason: String },
    Collected,
    Invalid { reason: String },
    Unknown { reason: String },
}

impl ArtifactCustodyState {
    fn bound(&mut self) {
        match self {
            Self::Missing { reason } | Self::Invalid { reason } | Self::Unknown { reason } => {
                *reason = bounded_detail(reason)
            }
            _ => {}
        }
    }
}

/// Collection / recovery evidence observed at the endpoint (or
/// `NotApplicable` where no remote collection exists).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum CollectionEvidence {
    NotApplicable,
    NotAttempted,
    Collected {
        collection_id: String,
        collection_digest: String,
        item_count: u64,
    },
    Incomplete {
        reason: String,
    },
    Invalid {
        reason: String,
    },
    Unknown {
        reason: String,
    },
    Acknowledged {
        collection_id: String,
        collection_digest: String,
    },
    Reclaimed {
        collection_id: Option<String>,
        reason: String,
    },
}

impl CollectionEvidence {
    fn detail(&self) -> Option<&str> {
        match self {
            Self::Incomplete { reason } | Self::Invalid { reason } | Self::Unknown { reason } => {
                Some(reason.as_str())
            }
            Self::Reclaimed { reason, .. } => Some(reason.as_str()),
            _ => None,
        }
    }

    fn bound(&mut self) {
        match self {
            Self::Collected {
                collection_id,
                collection_digest,
                ..
            }
            | Self::Acknowledged {
                collection_id,
                collection_digest,
            } => {
                *collection_id = bounded_token(collection_id);
                *collection_digest = bounded_token(collection_digest);
            }
            Self::Incomplete { reason } | Self::Invalid { reason } | Self::Unknown { reason } => {
                *reason = bounded_detail(reason)
            }
            Self::Reclaimed {
                collection_id,
                reason,
            } => {
                *collection_id = collection_id.as_deref().map(bounded_token);
                *reason = bounded_detail(reason);
            }
            Self::NotApplicable | Self::NotAttempted => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> InvocationLifecycle {
        InvocationLifecycle::prepared(
            LifecycleObserver::Executor {
                endpoint_id: "ep-1".into(),
                incarnation_id: "inc-1".into(),
            },
            "e-1:inv:0",
            "inv-1",
            Some("e-1".into()),
            Some("w-1".into()),
            Some(InvocationRole::Coding),
            "worker",
            Some("inc-1".into()),
            true,
            100,
        )
    }

    #[test]
    fn lifecycle_record_round_trips_and_is_bounded() {
        let mut record = sample();
        record.record_milestone(
            LifecycleMilestoneKind::ProcessSpawned,
            101,
            Some("x".repeat(MAX_LIFECYCLE_DETAIL_BYTES + 100)),
        );
        record.enforce_bounds();
        assert_eq!(record.validate(), Ok(()));
        assert!(record.milestones.iter().all(|m| {
            m.detail
                .as_ref()
                .is_none_or(|d| d.len() <= MAX_LIFECYCLE_DETAIL_BYTES)
        }));
        let bytes = serde_json::to_vec(&record).unwrap();
        let parsed: InvocationLifecycle = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(parsed, record);
        for _ in 0..(MAX_LIFECYCLE_MILESTONES + 10) {
            record.record_milestone(LifecycleMilestoneKind::RunningObserved, 102, None);
        }
        assert_eq!(record.milestones.len(), MAX_LIFECYCLE_MILESTONES);
        assert_eq!(record.validate(), Ok(()));
    }

    #[test]
    fn lifecycle_exit_status_is_explicitly_unknown_when_unproven() {
        let record = sample();
        assert!(matches!(
            record.termination.exit_status,
            ExitStatusEvidence::NotObserved
        ));
        let mut unknown = record.clone();
        unknown.termination.exit_status = ExitStatusEvidence::Unknown {
            reason: "signal or unproven status".into(),
        };
        unknown.termination.timeout = TimeoutStatusEvidence::Unknown {
            reason: "stop cause unrecorded".into(),
        };
        assert_eq!(unknown.validate(), Ok(()));
        let value = serde_json::to_value(&unknown).unwrap();
        assert_eq!(value["termination"]["exit_status"]["state"], "unknown");
        assert_eq!(value["termination"]["timeout"]["state"], "unknown");
    }

    #[test]
    fn record_milestone_updates_progress_without_claiming_persisted_revision() {
        let mut record = sample();
        let revision = record.revision;
        let before = record.last_progress.clone();
        record.record_milestone(LifecycleMilestoneKind::RunningObserved, 150, None);
        assert_eq!(
            record.revision, revision,
            "record_milestone mutates the snapshot in memory; the persistence layer owns revision advancement"
        );
        assert_ne!(record.last_progress, before);
        assert_eq!(
            record.last_progress.kind,
            LifecycleMilestoneKind::RunningObserved
        );
        assert_eq!(record.validate(), Ok(()));
    }

    #[test]
    fn lifecycle_milestones_keep_the_newest_bounded_window() {
        let mut record = sample();
        for i in 0..(MAX_LIFECYCLE_MILESTONES + 8) {
            record.record_milestone(
                LifecycleMilestoneKind::RunningObserved,
                200 + i as i64,
                None,
            );
        }
        record.record_milestone(LifecycleMilestoneKind::StopProofCommitted, 300, None);
        record.record_milestone(LifecycleMilestoneKind::CollectionCollected, 301, None);
        assert_eq!(record.milestones.len(), MAX_LIFECYCLE_MILESTONES);
        assert_eq!(
            record.milestones.last().map(|m| m.kind),
            Some(LifecycleMilestoneKind::CollectionCollected),
            "newest terminal milestone survives the bounded window"
        );
        assert_eq!(
            record.last_progress.kind,
            LifecycleMilestoneKind::CollectionCollected
        );
        assert!(
            record
                .milestones
                .iter()
                .any(|m| m.kind == LifecycleMilestoneKind::StopProofCommitted),
            "terminal stop-proof milestone is retained with the newest window"
        );
        assert_eq!(record.validate(), Ok(()));
    }

    #[test]
    fn lifecycle_validation_rejects_every_over_bound_field() {
        let over = "x".repeat(MAX_LIFECYCLE_DETAIL_BYTES + 1);
        let long_token = "t".repeat(513);
        let check = |mut record: InvocationLifecycle, label: &str| {
            assert!(record.validate().is_err(), "{label} must be rejected");
            record.enforce_bounds();
            assert_eq!(record.validate(), Ok(()), "{label} must normalize closed");
        };
        let mut r = sample();
        r.execution_id = Some(long_token.clone());
        check(r, "execution_id");
        let mut r = sample();
        r.work_id = Some(long_token.clone());
        check(r, "work_id");
        let mut r = sample();
        r.observer = LifecycleObserver::Executor {
            endpoint_id: long_token.clone(),
            incarnation_id: "inc-1".into(),
        };
        check(r, "observer endpoint");
        let mut r = sample();
        r.observer = LifecycleObserver::Executor {
            endpoint_id: "ep-1".into(),
            incarnation_id: long_token.clone(),
        };
        check(r, "observer incarnation");
        let mut r = sample();
        r.bound_incarnation_id = Some(long_token.clone());
        check(r, "bound incarnation");
        let mut r = sample();
        r.process = Some(LifecycleProcess {
            evidence_ref: Some(long_token.clone()),
            leader_pid: Some(1),
            leader_started_at: Some(long_token.clone()),
            leader_pgid: Some(1),
            identity_digest: Some(long_token.clone()),
            descendant_count: 0,
        });
        check(r, "process fields");
        let mut r = sample();
        r.termination.exit_status = ExitStatusEvidence::Unknown {
            reason: over.clone(),
        };
        check(r, "exit status reason");
        let mut r = sample();
        r.termination.exit_status = ExitStatusEvidence::Signaled {
            signal: SignalEvidence::Unknown {
                reason: over.clone(),
            },
        };
        check(r, "signal reason");
        let mut r = sample();
        r.termination.timeout = TimeoutStatusEvidence::Unknown {
            reason: over.clone(),
        };
        check(r, "timeout reason");
        let mut r = sample();
        r.termination.detail = Some(over.clone());
        check(r, "termination detail");
        let mut r = sample();
        r.interruption = InterruptionEvidence::Unknown {
            at_unix_seconds: 1,
            reason: over.clone(),
        };
        check(r, "interruption reason");
        let mut r = sample();
        r.interruption = InterruptionEvidence::SupervisorRestart {
            at_unix_seconds: 1,
            detail: Some(over.clone()),
        };
        check(r, "supervisor restart detail");
        let mut r = sample();
        r.report = OutputEvidence::Unsafe {
            reason: over.clone(),
        };
        check(r, "report reason");
        let mut r = sample();
        r.log = OutputEvidence::Unreadable {
            reason: over.clone(),
        };
        check(r, "log reason");
        let mut r = sample();
        r.artifact.detail = Some(over.clone());
        check(r, "artifact detail");
        let mut r = sample();
        r.artifact.state = ArtifactCustodyState::Invalid {
            reason: over.clone(),
        };
        check(r, "artifact state reason");
        let mut r = sample();
        r.artifact.handoff = OutputEvidence::Unsafe {
            reason: over.clone(),
        };
        check(r, "artifact handoff reason");
        let mut r = sample();
        r.artifact.artifact_member = OutputEvidence::Unreadable {
            reason: over.clone(),
        };
        check(r, "artifact member reason");
        let mut r = sample();
        r.artifact.objects_bundle = OutputEvidence::Unsafe {
            reason: over.clone(),
        };
        check(r, "artifact objects bundle reason");
        let mut r = sample();
        r.artifact.state = ArtifactCustodyState::Missing {
            reason: over.clone(),
        };
        check(r, "artifact missing reason");
        let mut r = sample();
        r.collection = CollectionEvidence::Collected {
            collection_id: long_token.clone(),
            collection_digest: long_token.clone(),
            item_count: 1,
        };
        check(r, "collection ids");
        let mut r = sample();
        r.collection = CollectionEvidence::Invalid {
            reason: over.clone(),
        };
        check(r, "collection invalid reason");
        let mut r = sample();
        r.collection = CollectionEvidence::Reclaimed {
            collection_id: Some(long_token.clone()),
            reason: over.clone(),
        };
        assert!(r.validate().is_err());
        r.enforce_bounds();
        match &r.collection {
            CollectionEvidence::Reclaimed {
                collection_id: Some(id),
                reason,
            } => {
                assert!(id.len() <= 512, "reclaimed collection_id must be bounded");
                assert!(reason.len() <= MAX_LIFECYCLE_DETAIL_BYTES);
            }
            other => panic!("expected reclaimed collection, got {other:?}"),
        }
        assert_eq!(r.validate(), Ok(()));
        let mut r = sample();
        r.collection = CollectionEvidence::Reclaimed {
            collection_id: Some(long_token.clone()),
            reason: "ok".into(),
        };
        assert!(
            r.validate().is_err(),
            "over-bound reclaimed collection_id must be rejected even with an in-bound reason"
        );
        let mut r = sample();
        r.milestones[0].detail = Some(over.clone());
        check(r, "milestone detail");
    }

    #[test]
    fn bounded_detail_caps_control_character_expansion_and_validates() {
        let hostile = "a\u{1}".repeat(MAX_LIFECYCLE_DETAIL_BYTES);
        let bounded = bounded_detail(&hostile);
        assert!(
            bounded.len() <= MAX_LIFECYCLE_DETAIL_BYTES,
            "control-character expansion must stay inside the byte cap: {}",
            bounded.len()
        );
        let mut record = sample();
        record.record_milestone(LifecycleMilestoneKind::ProcessSpawned, 101, Some(hostile));
        assert_eq!(
            record.validate(),
            Ok(()),
            "a record built through record_milestone must normalize and validate"
        );
        assert!(
            record
                .last_progress
                .detail
                .as_ref()
                .is_some_and(|detail| detail.len() <= MAX_LIFECYCLE_DETAIL_BYTES)
        );
    }

    #[test]
    fn lifecycle_refuses_unknown_format_and_oversize_detail() {
        let mut record = sample();
        record.format_version = "taisan.invocation.lifecycle/9".into();
        assert!(record.validate().is_err());
        let mut record = sample();
        record.last_progress.detail = Some("x".repeat(MAX_LIFECYCLE_DETAIL_BYTES + 1));
        assert!(record.validate().is_err());
    }
}
