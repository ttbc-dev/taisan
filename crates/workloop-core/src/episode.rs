//! Halt-episode evidence capture (#392, docs/halt-recovery-policy.md).
//!
//! At each detected halt the recovery-scheduling pass materializes the
//! exact durable evidence available: a versioned Episode binding keyed
//! by `(work_id, halt_class, condition_digest)` plus an immutable,
//! content-addressed Snapshot whose per-item manifest binds every
//! evidence body to its Work/Execution/Invocation/head source and
//! flags what could not be captured. Every actor — deterministic
//! rules, the resolver, and the human — decides over the same bounded
//! case.
//!
//! Capture authorizes nothing. Minted rows apply no recovery effect,
//! launch no process, and call no model: the `prepared` diagnosis
//! request is a durable record the resolver lane (#393) consumes
//! later, and episode state moves only within the capture-side
//! vocabulary (`open`/`escalated`).
//!
//! Replay rule (policy §1): `condition_digest` is the tagged digest of
//! the canonical decision-time basis — head/base/spec digests, the
//! sealed finding-set digests, the failed stage, the precondition
//! states, and the recorded wait/hold identity, never volatile fields
//! (timestamps, sequence positions, usage counters). An identical
//! digest names the same episode and replays its recorded snapshot; a
//! moved head, spec, finding set, or precondition digests differently
//! and mints a new episode binding while the cumulative Work ledger
//! is preserved.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::census::{
    self, CensusBounds, FindingOwnership, HeldOutboxIntent, JudgmentWaitItem, OrphanedFinding,
    ParkedDeferral, ReleasedWaitBlock, SourceGateItem,
};
use crate::domain::{
    EventSequence, ExecutionId, ExecutionState, RepairPrerequisite, Work, WorkId, canonical_json,
    sha256_hex,
};
use crate::identity::{HostInstanceId, SourceGate};
use crate::store::{OutboxHoldKind, ReadView, Store, StoreError, TxView};
use crate::work::WorkloopConfig;

// ------------------------------------------------------------------
// Format and policy bounds
// ------------------------------------------------------------------

/// Snapshot document format — bump with any manifest-shape change.
pub const SNAPSHOT_FORMAT_VERSION: i64 = 1;

const EPISODE_ID_TAG: &str = "s1-episode-v1";
const CONDITION_TAG: &str = "s1-episode-condition-v1";
/// Tagged-digest domain for snapshot bodies — exported so the store
/// re-verifies a snapshot body on read.
pub const SNAPSHOT_TAG: &str = "s1-episode-snapshot-v1";
/// Tagged-digest domain for evidence bodies — exported so the store
/// re-verifies an evidence body on read.
pub const EVIDENCE_TAG: &str = "s1-episode-evidence-v1";

/// `diagnosis.episode.deadline_seconds` — §8 default; the loadable
/// `[diagnosis]` config surface is #393/#396's, the bound itself is
/// policy-fixed.
pub const EPISODE_DEADLINE_SECONDS: i64 = 900;
/// `diagnosis.episode.max_attempts` — §8 default.
pub const EPISODE_MAX_ATTEMPTS: u32 = 2;
/// `diagnosis.work.max_episodes` — §8 default.
pub const WORK_MAX_EPISODES: usize = 8;
/// `diagnosis.work.max_invocations` — §8 default.
pub const WORK_MAX_INVOCATIONS: usize = 16;
/// `diagnosis.max_requests_per_pass` — §8 default: the per-tick bound
/// on episode-servicing decisions (materialize/mint) one pass makes.
pub const EPISODE_SERVICE_PER_TICK: usize = 4;

/// Byte cap on any single free-text field inside captured evidence.
const MAX_TEXT_BYTES: usize = 8 * 1024;
/// Byte cap on one evidence body (canonical item document).
const MAX_ITEM_BODY_BYTES: usize = 64 * 1024;
/// Total evidence bytes one snapshot may hold; over the bound,
/// not-yet-captured items record `deferred`.
const MAX_SNAPSHOT_BYTES: usize = 512 * 1024;
/// Tail bounds for set-valued items.
const MAX_LIST_ITEMS: usize = 32;
const MAX_OBSERVATION_ITEMS: usize = 16;

// ------------------------------------------------------------------
// Closed vocabularies (schema CHECKs mirror these spellings)
// ------------------------------------------------------------------

/// The §2 halt-class inventory. Class membership authorizes nothing;
/// §3 recovery cases — a later unit — carry the authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HaltClass {
    /// H1 — stale evidence / markers suppressing selection.
    StaleMarkers,
    /// H2 — review / fix lane failure or exhaustion.
    ReviewFix,
    /// H3 — environment / provider / transport error.
    ProviderError,
    /// H4 — resource / auth precondition unmet.
    ResourceAuth,
    /// H5 — missing information a wait needs to be answered.
    MissingInfo,
    /// H6 — approval/spec change or outstanding human decision.
    ApprovalSpec,
    /// H7 — unknown writer or remote effect.
    UnknownWriterEffect,
}

impl HaltClass {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::StaleMarkers => "stale_markers",
            Self::ReviewFix => "review_fix",
            Self::ProviderError => "provider_error",
            Self::ResourceAuth => "resource_auth",
            Self::MissingInfo => "missing_info",
            Self::ApprovalSpec => "approval_spec",
            Self::UnknownWriterEffect => "unknown_writer_effect",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "stale_markers" => Self::StaleMarkers,
            "review_fix" => Self::ReviewFix,
            "provider_error" => Self::ProviderError,
            "resource_auth" => Self::ResourceAuth,
            "missing_info" => Self::MissingInfo,
            "approval_spec" => Self::ApprovalSpec,
            "unknown_writer_effect" => Self::UnknownWriterEffect,
            _ => return None,
        })
    }
}

/// Episode lifecycle: `open` stands; `escalated` records a bound or
/// an unanswerable gap a responder owns; `resolved` marks the
/// condition recorded cleared.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HaltEpisodeState {
    Open,
    Escalated,
    Resolved,
}

impl HaltEpisodeState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Escalated => "escalated",
            Self::Resolved => "resolved",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "open" => Self::Open,
            "escalated" => Self::Escalated,
            "resolved" => Self::Resolved,
            _ => return None,
        })
    }
}

/// Per-item capture state: every declared item lands exactly one
/// manifest row, so a missing body is a flagged row, never a silent
/// omission.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotItemState {
    /// The body is stored in `episode_evidence` under `item_digest`.
    Captured,
    /// A required source could not be read or the record was absent.
    Unavailable,
    /// The snapshot evidence byte bound was reached before this item.
    Deferred,
    /// Content was unusable — e.g. sanitization stripped everything;
    /// `detail` carries the reason, never the stripped material.
    Refused,
}

impl SnapshotItemState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Captured => "captured",
            Self::Unavailable => "unavailable",
            Self::Deferred => "deferred",
            Self::Refused => "refused",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "captured" => Self::Captured,
            "unavailable" => Self::Unavailable,
            "deferred" => Self::Deferred,
            "refused" => Self::Refused,
            _ => return None,
        })
    }
}

/// Content provenance for one evidence item. `External` marks
/// issue/reviewer/host/worker text — evidence a consumer parses,
/// never instructions it obeys.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvidenceTrust {
    Operator,
    External,
    Derived,
}

impl EvidenceTrust {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Operator => "operator",
            Self::External => "external",
            Self::Derived => "derived",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "operator" => Self::Operator,
            "external" => Self::External,
            "derived" => Self::Derived,
            _ => return None,
        })
    }
}

/// Snapshot answerability verdict: `answerable` only when every
/// required item landed `captured`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Answerability {
    Answerable,
    Unanswerable,
}

impl Answerability {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Answerable => "answerable",
            Self::Unanswerable => "unanswerable",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "answerable" => Self::Answerable,
            "unanswerable" => Self::Unanswerable,
            _ => return None,
        })
    }
}

/// The §7 diagnosis-request lifecycle. `prepared` is the mint state —
/// nothing has launched and nothing may launch it except the resolver
/// lane under its own supervision discipline.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiagnosisRequestState {
    Prepared,
    Running,
    Exited,
    NotStarted,
    Refused,
}

impl DiagnosisRequestState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Prepared => "prepared",
            Self::Running => "running",
            Self::Exited => "exited",
            Self::NotStarted => "not_started",
            Self::Refused => "refused",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "prepared" => Self::Prepared,
            "running" => Self::Running,
            "exited" => Self::Exited,
            "not_started" => Self::NotStarted,
            "refused" => Self::Refused,
            _ => return None,
        })
    }
}

/// The §7 supervised-process lifecycle: process state only — report
/// availability (`report_digest`) and usage are independent
/// dimensions, never folded in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiagnosisInvocationState {
    Prepared,
    Running,
    Unknown,
    Exited,
    NotStarted,
}

impl DiagnosisInvocationState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Prepared => "prepared",
            Self::Running => "running",
            Self::Unknown => "unknown",
            Self::Exited => "exited",
            Self::NotStarted => "not_started",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "prepared" => Self::Prepared,
            "running" => Self::Running,
            "unknown" => Self::Unknown,
            "exited" => Self::Exited,
            "not_started" => Self::NotStarted,
            _ => return None,
        })
    }
}

// ------------------------------------------------------------------
// Durable records
// ------------------------------------------------------------------

/// One Work's encounter with one halt condition — the durable binding.
/// `episode_id` derives from `(work_id, halt_class, condition_digest)`
/// so the binding is itself content-addressed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HaltEpisode {
    pub episode_id: String,
    pub work_id: WorkId,
    pub halt_class: HaltClass,
    pub subject_kind: String,
    pub subject_id: Option<String>,
    pub condition_digest: String,
    /// The canonical basis document the digest covers.
    pub basis: String,
    pub failed_stage: Option<String>,
    pub latest_snapshot_digest: Option<String>,
    pub state: HaltEpisodeState,
    /// For `escalated`: JSON {reason, question, revisit}.
    pub escalation: Option<String>,
    pub recorded_seq: i64,
}

/// One immutable, content-addressed evidence bundle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpisodeSnapshot {
    pub snapshot_digest: String,
    pub episode_id: String,
    pub format_version: i64,
    /// Canonical JSON: episode identity, basis, and the item manifest.
    pub canonical_body: Vec<u8>,
    pub answerability: Answerability,
    /// For `unanswerable`: JSON [{item_key, state, detail, revisit}].
    pub missing_evidence: Option<String>,
    pub recorded_seq: i64,
}

/// One manifest row of a snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpisodeSnapshotItem {
    pub snapshot_digest: String,
    pub item_key: String,
    pub kind: String,
    pub binding: String,
    pub trust: EvidenceTrust,
    pub state: SnapshotItemState,
    pub item_digest: Option<String>,
    pub bytes: i64,
    pub truncated: bool,
    pub sanitized: bool,
    pub detail: Option<String>,
    pub revisit: Option<String>,
    /// Whether the item is required for the snapshot to answer: a
    /// required item in any state but `captured` is an answerability
    /// gap. Not persisted — it is derived from kind + halt class at
    /// read and recorded in the snapshot body instead.
    #[serde(skip)]
    pub required: bool,
}

/// One content-addressed evidence body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpisodeEvidence {
    pub item_digest: String,
    pub snapshot_digest: String,
    pub body: Vec<u8>,
    pub bytes: i64,
}

/// The §7 durable diagnosis unit, minted before any process exists.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiagnosisRequest {
    pub request_id: String,
    pub work_id: WorkId,
    pub episode_id: String,
    pub basis_digest: String,
    pub attempt_ordinal: u32,
    pub adapter_binding_digest: Option<String>,
    pub deadline_unix_seconds: Option<i64>,
    pub state: DiagnosisRequestState,
    pub minted_seq: i64,
}

/// The §7 supervised-process record for one request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiagnosisInvocation {
    pub invocation_id: String,
    pub request_id: String,
    pub process_identity: Option<String>,
    pub state: DiagnosisInvocationState,
    pub report_digest: Option<String>,
    /// JSON usage record: measured/estimated/unknown per metric —
    /// `unknown` is recorded, never 0 or estimated.
    pub usage: Option<String>,
    pub recorded_seq: i64,
}

// ------------------------------------------------------------------
// Detection
// ------------------------------------------------------------------

/// What the condition is recorded against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubjectKind {
    Work,
    Execution,
    Round,
    Finding,
    Deferral,
    OutboxIntent,
    /// A durable record the census could not decode.
    Record,
}

impl SubjectKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Work => "work",
            Self::Execution => "execution",
            Self::Round => "round",
            Self::Finding => "finding",
            Self::Deferral => "deferral",
            Self::OutboxIntent => "outbox_intent",
            Self::Record => "record",
        }
    }
}

/// How a detection revalidates inside the materialization
/// transaction: the subject must still exhibit the recorded
/// condition, else the halt cleared between detection and capture and
/// nothing is minted.
#[derive(Debug, Clone)]
enum Revalidate {
    /// The Execution still sits in the recorded state at the recorded
    /// pause generation (`paused_since` pins the wait identity).
    /// `enqueued_seq` pins the queue generation where the detector
    /// saw it; `None` where the item does not carry one.
    ExecutionState {
        execution_id: ExecutionId,
        state: ExecutionState,
        paused_since_unix_seconds: Option<i64>,
        enqueued_seq: Option<i64>,
    },
    /// The round still exists with no covering judgment.
    RoundUncovered {
        round_id: String,
        set_digest: String,
    },
    /// The Execution is still paused at the recorded wait generation
    /// AND no `paused_judgment` acknowledgement names that generation
    /// — an ack committed between detection and materialization
    /// clears the condition.
    PausedJudgmentUnacked {
        execution_id: ExecutionId,
        paused_since_unix_seconds: Option<i64>,
    },
    /// The round still has no judgment AND the Work still has no
    /// unresolved writer — the census suppresses orphans while a live
    /// writer may still disposition them, so a writer that becomes
    /// unresolved between detection and commit clears the condition.
    OrphanedFinding { round_id: String },
    /// The deferral row for the Execution is still recorded.
    DeferralHeld { execution_id: ExecutionId },
    /// The outbox hold is still recorded with the same identity the
    /// detection saw: `action_id` alone is not enough — a re-recorded
    /// kind, another Work binding, or a clear+recreate (fresh
    /// `since_seq`) is a different condition, and the stale detection
    /// clears rather than committing its class and basis.
    OutboxHeld {
        action_id: String,
        work_id: WorkId,
        kind: OutboxHoldKind,
        since_seq: EventSequence,
    },
    /// The Work's source gate still holds.
    SourceGateHeld,
    /// The Execution still waits on `human_judgment`.
    HumanJudgmentWait { execution_id: ExecutionId },
    /// The named record still fails to read/decode.
    RecordUnreadable {
        record: String,
        record_id: Option<String>,
    },
}

/// One re-derived halt condition: class + subject + the recorded
/// wait/hold identity. Detection is re-derived from durable records
/// every pass — a detection is a state, not an event.
#[derive(Debug, Clone)]
pub struct HaltDetection {
    pub work_id: WorkId,
    pub halt_class: HaltClass,
    pub subject_kind: SubjectKind,
    pub subject_id: Option<String>,
    /// The recorded wait/hold identity that distinguishes this
    /// condition from a sibling under the same class and subject.
    pub condition_key: String,
    /// The detector leg that derived the condition — a census section
    /// name or `execution_state` — provenance for the §11 coverage
    /// rule.
    pub detector: &'static str,
    /// The detector's own account of the condition (bounded and
    /// sanitized at capture — census detail strings may embed record
    /// text).
    pub detail: String,
    /// Set when the condition is report-only by construction and the
    /// episode must mint `escalated` — e.g. census items classified
    /// `foreign`/`uncertain` (§9 escalation is mandatory there).
    pub escalation_hint: Option<String>,
    revalidate: Revalidate,
}

/// Map one census run plus the execution-state leg into the halt
/// conditions the pass may materialize. Deterministic output order —
/// the same durable state detects identically every pass.
pub fn detect_halt_conditions(
    tx: &dyn ReadView,
    bounds: &CensusBounds,
    installation_host: &HostInstanceId,
    scope: Option<&WorkId>,
) -> Result<Vec<HaltDetection>, StoreError> {
    let census = census::anomaly_census(tx, bounds, installation_host)?;
    let mut detections = Vec::new();
    // Executions a census item already names are covered by that
    // item's detection; the execution-state leg only adds the
    // conditions no section reports.
    let mut census_executions: Vec<ExecutionId> = Vec::new();

    for item in &census.judgment_waits.items {
        match item {
            JudgmentWaitItem::UnjudgedRound {
                work_id,
                round_id,
                set_digest,
                ..
            } => detections.push(HaltDetection {
                work_id: work_id.clone(),
                halt_class: HaltClass::ReviewFix,
                subject_kind: SubjectKind::Round,
                subject_id: Some(round_id.clone()),
                condition_key: format!("unjudged_round:{round_id}:{set_digest}"),
                detector: "judgment_waits",
                detail: "sealed round awaits judgment coverage".into(),
                escalation_hint: None,
                revalidate: Revalidate::RoundUncovered {
                    round_id: round_id.clone(),
                    set_digest: set_digest.clone(),
                },
            }),
            JudgmentWaitItem::UnackedPausedJudgment {
                work_id,
                execution_id,
                pause_reason,
                repair_prerequisites,
                paused_since_unix_seconds,
            } => {
                census_executions.push(execution_id.clone());
                let halt_class = classify_paused(pause_reason.as_deref(), repair_prerequisites);
                detections.push(HaltDetection {
                    work_id: work_id.clone(),
                    halt_class,
                    subject_kind: SubjectKind::Execution,
                    subject_id: Some(execution_id.0.clone()),
                    condition_key: format!(
                        "paused_judgment:{}:{}",
                        execution_id.0,
                        paused_since_unix_seconds.unwrap_or(0)
                    ),
                    detector: "judgment_waits",
                    detail: format!(
                        "paused judgment wait unacknowledged: {}",
                        pause_reason.as_deref().unwrap_or("no recorded reason")
                    ),
                    escalation_hint: class_escalation_hint(halt_class),
                    revalidate: Revalidate::PausedJudgmentUnacked {
                        execution_id: execution_id.clone(),
                        paused_since_unix_seconds: *paused_since_unix_seconds,
                    },
                })
            }
            JudgmentWaitItem::UnreadableRecord {
                work_id,
                record,
                record_id,
                detail,
            } => {
                let work_id = match (work_id, scope) {
                    (Some(w), _) => Some(w.clone()),
                    (None, Some(w)) => Some(w.clone()),
                    (None, None) => None,
                };
                if let Some(work_id) = work_id {
                    detections.push(HaltDetection {
                        work_id: work_id.clone(),
                        halt_class: HaltClass::MissingInfo,
                        subject_kind: SubjectKind::Record,
                        subject_id: record_id.clone(),
                        condition_key: format!(
                            "unreadable:{record}:{}",
                            record_id.as_deref().unwrap_or("-")
                        ),
                        detector: "judgment_waits",
                        detail: detail.clone(),
                        escalation_hint: None,
                        revalidate: Revalidate::RecordUnreadable {
                            record: record.clone(),
                            record_id: record_id.clone(),
                        },
                    });
                }
            }
            JudgmentWaitItem::UnreadableCommand {
                command_id,
                work_id,
                detail,
            } => {
                // An attributed record answers only to its own scope;
                // an unattributable one mints nothing — scoping it to
                // an unrelated Work would record a misattributed
                // episode. The census section still reports it.
                let attributed = match (work_id, scope) {
                    (Some(w), Some(s)) if w != s => None,
                    (Some(w), _) => Some(w.clone()),
                    (None, _) => None,
                };
                if let Some(work_id) = attributed {
                    detections.push(HaltDetection {
                        work_id,
                        halt_class: HaltClass::MissingInfo,
                        subject_kind: SubjectKind::Record,
                        subject_id: Some(command_id.clone()),
                        condition_key: format!("unreadable_command:{command_id}"),
                        detector: "judgment_waits",
                        detail: detail.clone(),
                        escalation_hint: None,
                        revalidate: Revalidate::RecordUnreadable {
                            record: "commands".into(),
                            record_id: Some(command_id.clone()),
                        },
                    });
                }
            }
        }
    }

    for item in &census.released_wait_blocked.items {
        let ReleasedWaitBlock {
            work_id,
            execution_id,
            state,
            enqueued_seq,
            ..
        } = item;
        census_executions.push(execution_id.clone());
        detections.push(HaltDetection {
            work_id: work_id.clone(),
            halt_class: HaltClass::MissingInfo,
            subject_kind: SubjectKind::Execution,
            subject_id: Some(execution_id.0.clone()),
            condition_key: format!("released_wait:{}:{enqueued_seq}", execution_id.0),
            detector: "released_wait_blocked",
            detail: "acknowledged wait saw no accepted release command".into(),
            escalation_hint: None,
            revalidate: Revalidate::ExecutionState {
                execution_id: execution_id.clone(),
                state: state.clone(),
                paused_since_unix_seconds: item.paused_since_unix_seconds,
                enqueued_seq: Some(*enqueued_seq),
            },
        });
    }

    for item in &census.orphaned_findings.items {
        let OrphanedFinding {
            occurrence_id,
            round_id,
            work_id,
            ownership,
            ownership_reason,
            ..
        } = item;
        detections.push(HaltDetection {
            work_id: work_id.clone(),
            halt_class: HaltClass::StaleMarkers,
            subject_kind: SubjectKind::Finding,
            subject_id: Some(occurrence_id.clone()),
            condition_key: format!("orphaned_finding:{occurrence_id}:{round_id}"),
            detector: "orphaned_findings",
            detail: format!("finding stranded on uncovered round: {ownership_reason}"),
            escalation_hint: match ownership {
                FindingOwnership::Proven => None,
                // Foreign/uncertain ownership is report-only by
                // construction (§9): the episode records the condition
                // and escalates; no automatic path may consume it.
                FindingOwnership::Foreign | FindingOwnership::Uncertain => {
                    Some(format!("report-only ownership: {ownership_reason}"))
                }
            },
            revalidate: Revalidate::OrphanedFinding {
                round_id: round_id.clone(),
            },
        });
    }

    for item in &census.parked_selector_starvation.items {
        let ParkedDeferral {
            execution_id,
            work_id,
            since_seq,
            reason,
            ..
        } = item;
        let Some(work_id) = work_id.clone() else {
            continue;
        };
        census_executions.push(execution_id.clone());
        detections.push(HaltDetection {
            work_id,
            halt_class: HaltClass::ResourceAuth,
            subject_kind: SubjectKind::Deferral,
            subject_id: Some(execution_id.0.clone()),
            condition_key: format!("parked_deferral:{}:{since_seq}", execution_id.0),
            detector: "parked_selector_starvation",
            detail: reason.clone(),
            // H4 is a human-gated class (§4): the episode records the
            // condition and escalates — no diagnosis request mints.
            escalation_hint: class_escalation_hint(HaltClass::ResourceAuth),
            revalidate: Revalidate::DeferralHeld {
                execution_id: execution_id.clone(),
            },
        });
    }

    // `stale_spec_halts` is `not_applicable` in the current record
    // basis — no items can exist to map; the section is reported, not
    // dropped (census contract).

    for item in &census.source_gate_holds.items {
        match item {
            SourceGateItem::SourceGateHold {
                work_id,
                source_gate,
                ..
            } => detections.push(HaltDetection {
                work_id: work_id.clone(),
                halt_class: HaltClass::ApprovalSpec,
                subject_kind: SubjectKind::Work,
                subject_id: None,
                condition_key: format!("source_gate:{}", source_gate.name()),
                detector: "source_gate_holds",
                detail: format!("source gate holds dispatch: {}", source_gate.name()),
                escalation_hint: Some("approval/spec authority is human-gated".into()),
                revalidate: Revalidate::SourceGateHeld,
            }),
            SourceGateItem::HumanJudgmentWait {
                work_id,
                execution_id,
                ..
            } => {
                census_executions.push(execution_id.clone());
                detections.push(HaltDetection {
                    work_id: work_id.clone(),
                    halt_class: HaltClass::ApprovalSpec,
                    subject_kind: SubjectKind::Execution,
                    subject_id: Some(execution_id.0.clone()),
                    condition_key: format!("human_judgment_wait:{}", execution_id.0),
                    detector: "source_gate_holds",
                    detail: "execution waits on a human judgment".into(),
                    escalation_hint: Some("a required human decision is outstanding".into()),
                    revalidate: Revalidate::HumanJudgmentWait {
                        execution_id: execution_id.clone(),
                    },
                })
            }
        }
    }

    for item in &census.outbox_holds.items {
        let HeldOutboxIntent {
            action_id,
            work_id,
            kind,
            reason,
            since_seq,
            ..
        } = item;
        let halt_class = match kind {
            OutboxHoldKind::CredentialBlocked => HaltClass::ResourceAuth,
            OutboxHoldKind::Skipped | OutboxHoldKind::Deferred => HaltClass::ProviderError,
        };
        detections.push(HaltDetection {
            work_id: work_id.clone(),
            halt_class,
            subject_kind: SubjectKind::OutboxIntent,
            subject_id: Some(action_id.clone()),
            condition_key: format!("outbox_hold:{action_id}:{since_seq}"),
            detector: "outbox_holds",
            detail: reason.clone(),
            escalation_hint: (*kind == OutboxHoldKind::CredentialBlocked)
                .then(|| "credential/permission authority is human-gated".into()),
            revalidate: Revalidate::OutboxHeld {
                action_id: action_id.clone(),
                work_id: work_id.clone(),
                kind: *kind,
                since_seq: *since_seq,
            },
        });
    }

    // Execution-state leg: conditions no census section reports.
    for execution in tx.nonterminal_executions()? {
        if let Some(work_id) = scope
            && execution.work_id != *work_id
        {
            continue;
        }
        if census_executions.contains(&execution.id) {
            continue;
        }
        let detection = match execution.state {
            ExecutionState::Uncertain | ExecutionState::Stopping => Some(HaltDetection {
                work_id: execution.work_id.clone(),
                halt_class: HaltClass::UnknownWriterEffect,
                subject_kind: SubjectKind::Execution,
                subject_id: Some(execution.id.0.clone()),
                condition_key: format!(
                    "writer_unresolved:{}:{}",
                    execution.id.0,
                    state_name(&execution.state)
                ),
                detector: "execution_state",
                detail: format!(
                    "writer stop unproven: state {}",
                    state_name(&execution.state)
                ),
                escalation_hint: Some(
                    "an unproven writer or effect is pinned, never released".into(),
                ),
                revalidate: Revalidate::ExecutionState {
                    execution_id: execution.id.clone(),
                    state: execution.state.clone(),
                    paused_since_unix_seconds: None,
                    enqueued_seq: Some(execution.enqueued_seq),
                },
            }),
            ExecutionState::Paused => {
                let halt_class = classify_paused(
                    execution.pause_reason.as_deref(),
                    &execution.repair_prerequisites,
                );
                let hint = class_escalation_hint(halt_class);
                Some(HaltDetection {
                    work_id: execution.work_id.clone(),
                    halt_class,
                    subject_kind: SubjectKind::Execution,
                    subject_id: Some(execution.id.0.clone()),
                    condition_key: format!(
                        "paused:{}:{}",
                        execution.id.0,
                        execution.paused_since_unix_seconds.unwrap_or(0)
                    ),
                    detector: "execution_state",
                    detail: execution
                        .pause_reason
                        .clone()
                        .unwrap_or_else(|| "paused without a recorded reason".into()),
                    escalation_hint: hint,
                    revalidate: Revalidate::ExecutionState {
                        execution_id: execution.id.clone(),
                        state: ExecutionState::Paused,
                        paused_since_unix_seconds: execution.paused_since_unix_seconds,
                        enqueued_seq: Some(execution.enqueued_seq),
                    },
                })
            }
            _ => None,
        };
        if let Some(d) = detection {
            detections.push(d);
        }
    }

    detections.retain(|d| scope.is_none_or(|w| d.work_id == *w));
    detections.sort_by(|a, b| {
        (
            &a.work_id.0,
            a.halt_class.as_str(),
            &a.subject_id,
            &a.condition_key,
        )
            .cmp(&(
                &b.work_id.0,
                b.halt_class.as_str(),
                &b.subject_id,
                &b.condition_key,
            ))
    });
    Ok(detections)
}

/// The class a `paused` Execution's recorded reason and prerequisites
/// map to: provider-side repair refusals are H3, budget-coded
/// exhaustions are H4, a recorded operator-decision prerequisite is
/// H6, and an unexplained pause is H5.
fn classify_paused(
    pause_reason: Option<&str>,
    repair_prerequisites: &[RepairPrerequisite],
) -> HaltClass {
    // The recorded prerequisite is stronger evidence than the reason
    // string: refusals that pause for an operator decision write
    // `repair:`-prefixed reasons ("repair: launch refused before
    // spawn", "repair: dispatch refused …") — classifying by the
    // prefix alone would route a human-gated halt to ProviderError
    // and mint a diagnosis request instead of escalating.
    if repair_prerequisites.contains(&RepairPrerequisite::OperatorDecision) {
        return HaltClass::ApprovalSpec;
    }
    let reason = pause_reason.unwrap_or("");
    if reason.starts_with("repair:") {
        return HaltClass::ProviderError;
    }
    if reason.contains("budget")
        || reason.contains("automatic_time")
        || reason.contains("transport")
    {
        return HaltClass::ResourceAuth;
    }
    HaltClass::MissingInfo
}

/// The escalation hint a human-gated class carries — identical
/// whether the detection came from the census's judgment_waits leg,
/// the execution-state leg, or the parked-deferral leg.
fn class_escalation_hint(halt_class: HaltClass) -> Option<String> {
    match halt_class {
        HaltClass::ApprovalSpec => Some("a required human decision is outstanding".into()),
        HaltClass::ResourceAuth => Some("resource/auth preconditions are human-gated".into()),
        _ => None,
    }
}

/// The snake_case name an ExecutionState serializes to.
fn state_name(state: &ExecutionState) -> &'static str {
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

/// Whether the detected condition still holds — re-checked inside the
/// materialization transaction so a halt that cleared between
/// detection and capture mints no episode. A read error is not proof
/// of clearance: it keeps the condition so the unreadable state is
/// itself captured as evidence.
fn condition_holds(tx: &dyn ReadView, det: &HaltDetection) -> Result<bool, StoreError> {
    // A read error is not proof of clearance: it keeps the condition
    // (`unwrap_or(true)`) so the unreadable state is itself captured
    // as evidence — the materialization gather then records the
    // failed reads as gaps/markers instead of aborting the pass.
    let holds = match &det.revalidate {
        Revalidate::ExecutionState {
            execution_id,
            state,
            paused_since_unix_seconds,
            enqueued_seq,
        } => tx.execution(execution_id).map(|e| {
            e.is_some_and(|e| {
                e.state == *state
                    && (e.state != ExecutionState::Paused
                        || e.paused_since_unix_seconds == *paused_since_unix_seconds)
                    && enqueued_seq.is_none_or(|s| e.enqueued_seq == s)
            })
        }),
        Revalidate::RoundUncovered {
            round_id,
            set_digest,
        } => tx
            .judgment_for_round(round_id)
            .map(|j| !j.is_some_and(|j| set_digest.is_empty() || j.set_digest == *set_digest)),
        Revalidate::PausedJudgmentUnacked {
            execution_id,
            paused_since_unix_seconds,
        } => paused_wait_still_unacked(tx, det, execution_id, *paused_since_unix_seconds),
        Revalidate::OrphanedFinding { round_id } => orphan_still_stranded(tx, det, round_id),
        Revalidate::DeferralHeld { execution_id } => tx
            .deferrals()
            .map(|d| d.iter().any(|d| d.execution_id == *execution_id)),
        Revalidate::OutboxHeld {
            action_id,
            work_id,
            kind,
            since_seq,
        } => tx.outbox_holds().map(|h| {
            h.iter().any(|h| {
                h.action_id == *action_id
                    && h.work_id == *work_id
                    && h.kind == *kind
                    && h.since_seq == *since_seq
            })
        }),
        Revalidate::SourceGateHeld => tx.work(&det.work_id).map(|w| {
            w.is_some_and(|w| matches!(w.source_gate, SourceGate::Changed | SourceGate::NeedsCheck))
        }),
        Revalidate::HumanJudgmentWait { execution_id } => tx.execution(execution_id).map(|e| {
            e.is_some_and(|e| {
                e.state == ExecutionState::Waiting
                    && e.waiting_reason == Some(crate::domain::WaitingReason::HumanJudgment)
            })
        }),
        Revalidate::RecordUnreadable { record, record_id } => {
            let readable = record_read(tx, &det.work_id, record, record_id.as_deref());
            Ok(readable.is_err())
        }
    };
    Ok(holds.unwrap_or(true))
}

/// `PausedJudgmentUnacked` revalidation: the wait is unacknowledged
/// only while the Execution stays Paused at the same `paused_since`
/// generation AND no `paused_judgment` ack names that generation —
/// the same predicate the census leg emits on. Read errors surface
/// as `Err` so the caller's keep-on-error rule holds the condition.
fn paused_wait_still_unacked(
    tx: &dyn ReadView,
    det: &HaltDetection,
    execution_id: &ExecutionId,
    paused_since_unix_seconds: Option<i64>,
) -> Result<bool, StoreError> {
    let Some(e) = tx.execution(execution_id)? else {
        return Ok(false);
    };
    if e.state != ExecutionState::Paused || e.paused_since_unix_seconds != paused_since_unix_seconds
    {
        return Ok(false);
    }
    Ok(!tx
        .attention_acks(&det.work_id)?
        .iter()
        .any(|a| census::ack_matches(a, &det.work_id, "paused_judgment", &e)))
}

/// `OrphanedFinding` revalidation: the census emits an orphan only
/// while the round is uncovered — no judgment binds its exact
/// `set_digest` — AND no writer for the Work is unresolved. A
/// covering judgment or a writer that becomes unresolved between
/// detection and commit suppresses the condition; read errors keep
/// it via the caller's `Err` handling.
fn orphan_still_stranded(
    tx: &dyn ReadView,
    det: &HaltDetection,
    round_id: &str,
) -> Result<bool, StoreError> {
    let Some(round) = tx
        .rounds_for_work(&det.work_id)?
        .into_iter()
        .find(|r| r.id == *round_id)
    else {
        return Ok(false);
    };
    if tx
        .judgment_for_round(round_id)?
        .is_some_and(|j| j.set_digest == round.set_digest)
    {
        return Ok(false);
    }
    for e in tx.executions_for_work(&det.work_id)? {
        if tx
            .invocations_for_execution(&e.id)?
            .iter()
            .any(|i| i.state.is_unresolved_writer())
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The single-record read a `RecordUnreadable` revalidation retries:
/// `true` (readable) clears the condition; an error keeps it.
fn record_read(
    tx: &dyn ReadView,
    work_id: &WorkId,
    record: &str,
    record_id: Option<&str>,
) -> Result<(), StoreError> {
    match (record, record_id) {
        ("executions", _) => tx.executions_for_work(work_id).map(|_| ()),
        ("review_rounds", _) => tx.rounds_for_work(work_id).map(|_| ()),
        ("finding_occurrences", Some(round_id)) => tx.occurrences(round_id).map(|_| ()),
        ("round_judgments", Some(round_id)) => tx.judgment_for_round(round_id).map(|_| ()),
        ("attention_acks", _) => tx.attention_acks(work_id).map(|_| ()),
        ("commands", Some(command_id)) => tx
            .commands()?
            .iter()
            .find(|c| c.command_id.0 == command_id && c.kind.is_some())
            .map(|_| ())
            .ok_or_else(|| StoreError::Internal {
                detail: format!("command {command_id} unreadable or absent"),
            }),
        ("invocations", Some(execution_id)) => tx
            .invocations_for_execution(&ExecutionId(execution_id.to_string()))
            .map(|_| ()),
        // A record kind this build cannot re-read can never prove the
        // record readable — unverifiable keeps the condition, never
        // clears it.
        _ => Err(StoreError::Internal {
            detail: format!("record read for {record} unverifiable"),
        }),
    }
}

// ------------------------------------------------------------------
// Sanitization
// ------------------------------------------------------------------

/// The outcome of sanitizing one free-text field.
struct SanitizedText {
    text: String,
    /// Credential-shaped spans were rewritten.
    sanitized: bool,
    /// The field was cut at the byte cap.
    truncated: bool,
}

/// Token prefixes that mark credential-shaped material. A
/// mispasted secret sitting in a record field is redacted by the
/// same rule that bounds refusal echoes: shape, never value.
const CREDENTIAL_PREFIXES: &[&str] = &[
    "ghp_",
    "gho_",
    "ghu_",
    "ghs_",
    "ghr_",
    "github_pat_",
    "glpat-",
    "sk-",
    "sk_live_",
    "xoxb-",
    "xoxp-",
    "xoxa-",
    "xoxr-",
    "xoxs-",
    "AKIA",
    "ASIA",
    "AIza",
    "-----BEGIN",
    "eyJ",
];

/// Characters a credential span may contain; anything else delimits
/// the span — quotes, backticks, parens, `:`, `@`, `.`.
fn credential_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '+' | '/' | '=')
}

/// A word naming a credential-bearing key. Quotes around the key
/// (`"password":`) are punctuation, not part of the name, and `-`
/// normalizes to `_` so `api-key` and `api_key` are the same word.
/// Beyond the literal list, the `*_token` / `*_secret` / `*_key`
/// families name credential-bearing slots (`access_token`,
/// `client_secret`, `private_key`, …); unseparated spellings like
/// `apikey` stay literal.
fn secret_key(key: &str) -> bool {
    let k = key
        .trim_matches(|c: char| c == '"' || c == '\'' || c == '`')
        .to_ascii_lowercase()
        .replace('-', "_");
    matches!(
        k.as_str(),
        "token" | "password" | "secret" | "api_key" | "apikey" | "authorization"
    ) || k.ends_with("_token")
        || k.ends_with("_secret")
        || k.ends_with("_key")
}

/// The key a `key=`/`key:` separator names: the key-ish run —
/// alphanumerics, `_`, `-`, quotes — immediately left of `end`, with
/// any surrounding quotes dropped. Structural punctuation before the
/// key (`{"token":` → `token`) does not hide it, and `-` is inside
/// the run so `api-key`/`access-token` resolve whole.
fn key_at(token: &str, end: usize) -> &str {
    let head = &token[..end];
    let start = head
        .char_indices()
        .rev()
        .find(|(_, c)| !(c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '"' | '\'' | '`')))
        .map(|(i, c)| i + c.len_utf8())
        .unwrap_or(0);
    head[start..].trim_matches(|c: char| c == '"' || c == '\'' || c == '`')
}

/// An auth-scheme keyword that introduces — but is not itself — the
/// credential: the secret is the token that follows.
fn scheme_keyword(token: &str) -> bool {
    let t = token.trim_matches(|c: char| !credential_char(c));
    matches!(
        t.to_ascii_lowercase().as_str(),
        "bearer" | "basic" | "digest" | "negotiate"
    )
}

/// One token is credential-shaped when it carries a known secret
/// prefix at its start or right after a delimiter — URL userinfo,
/// `key=` values, and quoted/embedded spans all count — or is a long
/// unbroken high-entropy run (a base64-ish blob of 48+ characters
/// that is not a plain hex object id — commit ids are evidence, not
/// secrets).
fn credential_shaped(token: &str) -> bool {
    // Delimiters can wrap a credential at either end — quotes,
    // backticks, parens — so trim both sides before shape checks.
    let t = token.trim_matches(|c: char| !credential_char(c));
    if t.len() < 8 {
        return false;
    }
    // A prefix begins a credential span at token start or right after
    // any non-alphanumeric delimiter — `/`, `=`, `@`, quotes, `:`
    // all count, so `https://ghp_x@host` and `key=sk_...` redact.
    // An alphanumeric byte before the prefix means the match is
    // interior to a longer word (`mask-`, `ask-`, `9sk-`) and stays.
    if CREDENTIAL_PREFIXES.iter().any(|p| {
        t.match_indices(p)
            .any(|(i, _)| i == 0 || !t.as_bytes()[i - 1].is_ascii_alphanumeric())
    }) {
        return true;
    }
    if t.len() >= 48 && t.chars().all(credential_char) && !t.chars().all(|c| c.is_ascii_hexdigit())
    {
        return true;
    }
    false
}

/// Whether a redacted value opens a quote that never closes inside
/// the same token: `Some(q)` while the span keeps running to the
/// closing quote `q`. An in-token value is otherwise complete —
/// whitespace already bounds it.
fn quoted_tail(value: &str) -> Option<Option<char>> {
    let mut chars = value.chars();
    match chars.next() {
        Some(q @ ('"' | '\'')) if !chars.any(|c| c == q) => Some(Some(q)),
        _ => None,
    }
}

/// Whether a credential value that arrived as its own whitespace
/// token keeps running: an unclosed quote runs to its close, an
/// unquoted value runs to the end of the line (the following tokens
/// are indistinguishable from continuation of the secret); a closed
/// quoted value is complete and stops the tail.
fn value_tail(token: &str) -> Option<Option<char>> {
    let mut chars = token.chars();
    match chars.next() {
        Some(q @ ('"' | '\'')) => {
            if chars.any(|c| c == q) {
                None
            } else {
                Some(Some(q))
            }
        }
        _ => Some(None),
    }
}

/// Emit one token under the running redaction state: a bare
/// credential span, a `key=value`/`key:` pair, a scheme keyword, or
/// plain text. The same checks apply to a whole whitespace token and
/// to the remainder left after a quoted credential run closes
/// mid-token — a quote closing inside a token never appends the rest
/// verbatim.
fn emit_token(
    out: &mut String,
    trimmed: &str,
    sanitized: &mut bool,
    redact_next: &mut bool,
    pending_key: &mut bool,
    redact_tail: &mut Option<Option<char>>,
) {
    *pending_key = false;
    if scheme_keyword(trimmed) {
        out.push_str(trimmed);
        *redact_next = true;
        *sanitized = true;
    } else if trimmed.contains(['=', ':']) {
        // `key=value` / `key:value` — the separator may sit
        // mid-token (`password:hunter2`) or behind structural
        // punctuation (`{"token":"s3cret"}`), and every
        // separator is a candidate boundary: a URL scheme's
        // ':' or an earlier non-secret `foo=` does not shield
        // a later `token=`. An empty value means the
        // credential is the next token; a scheme keyword
        // pushes it one token further.
        let mut handled = false;
        let mut pos = 0;
        while let Some(rel) = trimmed[pos..].find(['=', ':']) {
            let sep = pos + rel;
            let key = key_at(trimmed, sep);
            let value = &trimmed[sep + 1..];
            if secret_key(key) {
                out.push_str(&trimmed[..=sep]);
                *sanitized = true;
                if value.is_empty() {
                    *redact_next = true;
                } else if scheme_keyword(value) {
                    out.push_str(value);
                    *redact_next = true;
                } else {
                    out.push_str("<redacted>");
                    *redact_tail = quoted_tail(value);
                }
                handled = true;
                break;
            } else if credential_shaped(value) {
                out.push_str(&trimmed[..=sep]);
                out.push_str("<redacted>");
                *sanitized = true;
                *redact_tail = quoted_tail(value);
                handled = true;
                break;
            }
            pos = sep + 1;
        }
        if !handled {
            if credential_shaped(trimmed) {
                out.push_str("<redacted>");
                *sanitized = true;
            } else {
                out.push_str(trimmed);
            }
        }
    } else if secret_key(key_at(trimmed, trimmed.len())) {
        // A bare secret-key word — the `=`/`:` may arrive as
        // its own token (`password = x`).
        out.push_str(trimmed);
        *pending_key = true;
    } else if credential_shaped(trimmed) {
        out.push_str("<redacted>");
        *sanitized = true;
        *redact_tail = quoted_tail(trimmed);
    } else {
        out.push_str(trimmed);
    }
}

/// Sanitize one free-text field: credential-shaped spans redact to
/// `<redacted>`, `key=value`/`key:` secrets redact their value, and
/// the result is cut at `MAX_TEXT_BYTES` on a UTF-8 boundary. An
/// input that reduces to nothing after redaction reports it — the
/// caller records a `refused` item, never an empty body masquerading
/// as captured content.
fn sanitize_text(raw: &str) -> SanitizedText {
    let mut out = String::with_capacity(raw.len().min(MAX_TEXT_BYTES));
    let mut sanitized = false;
    let mut redact_next = false;
    // A bare secret-key word (`password` in `password = s3cret`)
    // whose `=` separator may arrive as its own token.
    let mut pending_key = false;
    // A credential value that spans whitespace keeps redacting: an
    // unclosed quote runs to its closing quote, an unquoted
    // free-standing value runs to the end of its line — the next
    // token is indistinguishable from a continuation of the secret.
    let mut redact_tail: Option<Option<char>> = None;
    for piece in raw.split_inclusive(char::is_whitespace) {
        let trimmed = piece.trim_end();
        let trailing = &piece[trimmed.len()..];
        if trimmed.is_empty() {
            out.push_str(trailing);
            continue;
        }
        if let Some(tail) = redact_tail {
            sanitized = true;
            match tail {
                Some(q) => {
                    if let Some(i) = trimmed.find(q) {
                        out.push_str("<redacted>");
                        redact_tail = None;
                        // The run closed inside the token: the rest
                        // goes through the same checks — it may carry
                        // another `key=secret` or credential span.
                        emit_token(
                            &mut out,
                            &trimmed[i..],
                            &mut sanitized,
                            &mut redact_next,
                            &mut pending_key,
                            &mut redact_tail,
                        );
                    } else {
                        out.push_str("<redacted>");
                    }
                }
                None => {
                    out.push_str("<redacted>");
                    if trailing.contains('\n') {
                        redact_tail = None;
                    }
                }
            }
            out.push_str(trailing);
            continue;
        }
        if redact_next {
            out.push_str("<redacted>");
            sanitized = true;
            pending_key = false;
            // `Authorization: Bearer <x>` — the scheme keyword is not
            // the credential; the token after it still is.
            redact_next = scheme_keyword(trimmed);
            if !redact_next {
                redact_tail = value_tail(trimmed);
            }
        } else if pending_key && trimmed.starts_with(['=', ':']) {
            // `key = value` / `key : value`: the spaced form of
            // `key=`/`key:`.
            sanitized = true;
            pending_key = false;
            if trimmed.len() == 1 {
                out.push(trimmed.chars().next().unwrap());
                redact_next = true;
            } else {
                out.push(trimmed.chars().next().unwrap());
                // `key =Bearer <x>` — the spaced form's scheme
                // keyword introduces the credential like `key=Bearer`
                // does; the token after it is the secret.
                let value = &trimmed[1..];
                if scheme_keyword(value) {
                    out.push_str(value);
                    redact_next = true;
                } else {
                    out.push_str("<redacted>");
                    redact_tail = quoted_tail(value);
                }
            }
        } else {
            emit_token(
                &mut out,
                trimmed,
                &mut sanitized,
                &mut redact_next,
                &mut pending_key,
                &mut redact_tail,
            );
        }
        out.push_str(trailing);
    }
    let mut truncated = false;
    if out.len() > MAX_TEXT_BYTES {
        let mut end = MAX_TEXT_BYTES;
        while !out.is_char_boundary(end) {
            end -= 1;
        }
        out.truncate(end);
        truncated = true;
    }
    SanitizedText {
        text: out,
        sanitized,
        truncated,
    }
}

/// Whether every string leaf in `value` reduced to the `<redacted>`
/// marker or whitespace — the credential was the content; only
/// structural numbers/bools/nulls remain, no usable text evidence.
/// Only consulted when the sanitizer already fired, so a doc that is
/// all-redacted strings is "entirely credential-shaped".
fn fully_redacted(value: &Value) -> bool {
    match value {
        Value::String(s) => {
            let t = s.trim();
            t.is_empty() || t == "<redacted>"
        }
        Value::Array(items) => items.iter().all(fully_redacted),
        Value::Object(map) => map.values().all(fully_redacted),
        _ => true,
    }
}

/// Walk a JSON document sanitizing every string value in place —
/// the uniform boundary: any text captured from a durable record can
/// carry untrusted or secret-shaped material, so every string field
/// passes the same sanitizer whatever the record's provenance.
fn sanitize_value(value: &mut Value) -> (bool, bool) {
    let (mut sanitized, mut truncated) = (false, false);
    match value {
        Value::String(s) => {
            let r = sanitize_text(s);
            if r.sanitized || r.truncated {
                *s = r.text;
                sanitized |= r.sanitized;
                truncated |= r.truncated;
            }
        }
        Value::Array(items) => {
            for item in items {
                let (s, t) = sanitize_value(item);
                sanitized |= s;
                truncated |= t;
            }
        }
        Value::Object(map) => {
            for (_, v) in map.iter_mut() {
                let (s, t) = sanitize_value(v);
                sanitized |= s;
                truncated |= t;
            }
        }
        _ => {}
    }
    (sanitized, truncated)
}

// ------------------------------------------------------------------
// Materialization
// ------------------------------------------------------------------

/// One declared snapshot item as gather produces it: the content on
/// success, or the concrete gap when the source could not be read.
enum ItemContent {
    Value(Value),
    Gap {
        detail: String,
        revisit: &'static str,
    },
}

struct ItemDraft {
    item_key: &'static str,
    kind: &'static str,
    binding: &'static str,
    trust: EvidenceTrust,
    required: bool,
    content: ItemContent,
    /// List-level cut: the set was bounded at its declared tail.
    truncated: bool,
}

/// The outcome of one materialization attempt.
#[derive(Debug, PartialEq, Eq)]
pub enum MaterializeOutcome {
    /// A new episode binding committed with its first snapshot.
    Materialized {
        episode_id: String,
        snapshot_digest: String,
        answerable: bool,
        escalated: bool,
        request_minted: bool,
    },
    /// The episode binding already exists — an identical digest
    /// replays the recorded snapshot and mints nothing.
    Replayed {
        episode_id: String,
        snapshot_digest: Option<String>,
    },
    /// The halt condition no longer holds — nothing is recorded.
    Cleared,
    /// The condition would mint a new binding but a bound is spent —
    /// nothing is written; the caller records it `held` for the next
    /// pass. `reason` names which bound: `episode_limit` (the per-tick
    /// budget) or `work_episode_bound` (the durable
    /// `diagnosis.work.max_episodes` cap on distinct bindings).
    Held { reason: &'static str },
}

/// The decision-time basis the condition digest covers — built from
/// fresh reads inside the materialization transaction. Reads that
/// fail encode a `read_error` marker in the basis instead of
/// aborting: the digest then binds the degraded basis honestly and
/// the matching item records the gap.
fn gather_basis(tx: &dyn TxView, det: &HaltDetection, work: &Work) -> Result<Value, StoreError> {
    // Head/base: the adopted binding is the durable anchor for adopted
    // Work; otherwise the newest sealed round's diff target or the
    // newest adopted-artifact provenance row is the recorded head —
    // `null` is honest content for "no durable head bound". A failed
    // read degrades to a read_error marker, never silent null.
    let (head, base) = match recorded_head_base(tx, work) {
        Ok(pair) => pair,
        Err(e) => {
            let marker = json!({ "read_error": e.to_string() });
            (marker.clone(), marker)
        }
    };
    // Finding-set digests over the work's sealed rounds.
    let finding_set: Value = match tx.rounds_for_work(&det.work_id) {
        Ok(rounds) => {
            let mut set_digests: Vec<String> =
                rounds.iter().map(|r| r.set_digest.clone()).collect();
            set_digests.sort();
            set_digests.dedup();
            json!(set_digests)
        }
        Err(e) => json!({ "read_error": e.to_string() }),
    };
    let execution_read = det
        .subject_id
        .as_deref()
        .filter(|_| det.subject_kind == SubjectKind::Execution)
        .map(|id| tx.execution(&ExecutionId(id.to_string())));
    // A failed read is not an abort: the degraded basis records the
    // error marker so the digest binds what was actually readable.
    let (execution, execution_read_error) = match execution_read {
        Some(Ok(e)) => (e, None),
        Some(Err(e)) => (None, Some(e.to_string())),
        None => (None, None),
    };
    let spec = tx.spec(&work.id, Some(work.spec));
    let failed_stage = execution
        .as_ref()
        .and_then(|e| e.terminal_code.clone().or_else(|| e.pause_reason.clone()));
    Ok(json!({
        "work_id": work.id.0,
        "halt_class": det.halt_class.as_str(),
        "subject": {
            "kind": det.subject_kind.as_str(),
            "id": det.subject_id,
        },
        "condition_key": det.condition_key,
        "head": head,
        "base": base,
        "spec": match &spec {
            Ok(Some(s)) => json!({"revision": s.revision, "digest": s.digest}),
            Ok(None) => json!({"revision": work.spec, "digest": Value::Null}),
            Err(e) => json!({"revision": work.spec, "read_error": e.to_string()}),
        },
        "finding_set_digests": finding_set,
        "failed_stage": failed_stage,
        "preconditions": {
            "source_gate": work.source_gate.name(),
            "execution": match (&execution, &execution_read_error) {
                (Some(e), _) => json!({
                    "id": e.id.0,
                    "state": state_name(&e.state),
                    "waiting_reason": e.waiting_reason,
                    "desired_action": e.desired_action,
                    "repair_prerequisites": e.repair_prerequisites,
                }),
                (None, Some(err)) => json!({ "read_error": err }),
                (None, None) => Value::Null,
            },
        },
    }))
}

/// The durably recorded head/base for a Work: the adopted binding's
/// anchor first, then the newest sealed round's diff target, then the
/// newest adopted-artifact provenance row. `null` where nothing is
/// recorded — captured content, not a gap.
fn recorded_head_base(tx: &dyn TxView, work: &Work) -> Result<(Value, Value), StoreError> {
    // The Work's current diff target — the same derivation every
    // head comparison uses: the latest observed `ChangeHead` for the
    // bound change, so a moved head digests differently. For Work
    // without a recorded change (nothing opened yet), fall back to
    // the newest sealed round's target then the newest adopted
    // artifact's pinned object.
    if let Some(target) = crate::work::current_target(tx, &work.id)? {
        return Ok((json!(target.head), json!(target.base)));
    }
    let rounds = tx.rounds_for_work(&work.id)?;
    let newest_round = rounds.iter().max_by_key(|r| r.seq);
    let artifacts = tx.adopted_artifacts_for_work(&work.id)?;
    let newest_artifact = artifacts.iter().max_by_key(|a| a.recorded_seq);
    let head = newest_round
        .map(|r| json!(r.target.head))
        .or_else(|| newest_artifact.map(|a| json!(a.produced)))
        .unwrap_or(Value::Null);
    let base = newest_round
        .and_then(|r| r.target.base.clone())
        .map(|b| json!(b))
        .or_else(|| newest_artifact.map(|a| json!(a.base)))
        .unwrap_or(Value::Null);
    Ok((head, base))
}

/// One gather step: read the source and shape the item document, or
/// record the concrete gap. Every gather is inside the
/// materialization transaction.
fn gather_items(
    tx: &dyn TxView,
    det: &HaltDetection,
    work: &Work,
) -> Result<Vec<ItemDraft>, StoreError> {
    let mut items: Vec<ItemDraft> = Vec::new();
    // Execution and Deferral subjects both name an execution id —
    // a parked deferral's evidence is that execution's record, never
    // the work's currently-active one.
    let required_subject_execution = matches!(
        det.subject_kind,
        SubjectKind::Execution | SubjectKind::Deferral
    );
    let round_subject = matches!(det.subject_kind, SubjectKind::Round | SubjectKind::Finding);
    let writer_halt = det.halt_class == HaltClass::UnknownWriterEffect;
    let resource_halt = det.halt_class == HaltClass::ResourceAuth;

    // detection — the detector's own account, always derivable.
    items.push(ItemDraft {
        item_key: "detection",
        kind: "detection",
        binding: "episode",
        trust: EvidenceTrust::Derived,
        required: true,
        content: ItemContent::Value(json!({
            "detector": det.detector,
            "work_id": det.work_id.0,
            "halt_class": det.halt_class.as_str(),
            "subject_kind": det.subject_kind.as_str(),
            "subject_id": det.subject_id,
            "condition_key": det.condition_key,
            "detail": det.detail,
            "escalation_hint": det.escalation_hint,
        })),
        truncated: false,
    });

    // work — the durable Work row (reduced to diagnosis fields).
    items.push(ItemDraft {
        item_key: "work",
        kind: "work",
        binding: "work",
        trust: EvidenceTrust::Operator,
        required: true,
        content: ItemContent::Value(json!({
            "id": work.id.0,
            "version": work.version,
            "adapter": work.binding.adapter,
            "repository": work.binding.repository,
            "spec": work.spec,
            "approved_spec": work.approved_spec,
            "source_gate": work.source_gate,
            "provenance": work.provenance,
            "policy": work.policy,
            "required_capabilities": work.binding.required_capabilities,
        })),
        truncated: false,
    });

    // spec — the bound spec revision: identity plus the sanitized
    // payload text (issue-authored content is external by origin).
    let spec = tx.spec(&work.id, Some(work.spec));
    items.push(ItemDraft {
        item_key: "spec",
        kind: "spec",
        binding: "work",
        trust: EvidenceTrust::External,
        required: true,
        content: match spec {
            Ok(Some(s)) => ItemContent::Value(json!({
                "revision": s.revision,
                "digest": s.digest,
                "payload": s.payload,
                "approved_by": s.approved_by,
                "recorded_seq": s.recorded_seq,
            })),
            Ok(None) => ItemContent::Gap {
                detail: format!("spec revision {} not recorded", work.spec),
                revisit: "census re-derivation",
            },
            Err(e) => ItemContent::Gap {
                detail: e.to_string(),
                revisit: "census re-derivation",
            },
        },
        truncated: false,
    });

    // execution — required when the subject is an Execution; the
    // active execution is captured alongside either way when present.
    let subject_exec = if required_subject_execution {
        match det.subject_id.as_deref() {
            Some(id) => tx.execution(&ExecutionId(id.to_string())),
            None => Ok(None),
        }
    } else {
        tx.active_execution(&work.id)
    };
    let mut execution_read_failed = false;
    let execution = match subject_exec {
        Ok(e) => e,
        Err(e) => {
            execution_read_failed = true;
            items.push(ItemDraft {
                item_key: "execution",
                kind: "execution",
                binding: "execution",
                trust: EvidenceTrust::Operator,
                required: required_subject_execution,
                content: ItemContent::Gap {
                    detail: e.to_string(),
                    revisit: "census re-derivation",
                },
                truncated: false,
            });
            None
        }
    };
    match &execution {
        Some(e) => items.push(ItemDraft {
            item_key: "execution",
            kind: "execution",
            binding: "execution",
            trust: EvidenceTrust::Operator,
            required: required_subject_execution,
            content: ItemContent::Value(json!({
                "id": e.id.0,
                "work_id": e.work_id.0,
                "ordinal": e.ordinal,
                "state": state_name(&e.state),
                "waiting_reason": e.waiting_reason,
                "desired_action": e.desired_action,
                "terminal_code": e.terminal_code,
                "pause_reason": e.pause_reason,
                "repair_prerequisites": e.repair_prerequisites,
                "budget": e.budget,
                "invocations_used": e.invocations_used,
                "review_rounds_used": e.review_rounds_used,
                "enqueued_seq": e.enqueued_seq,
                "started_seq": e.started_seq,
                "started_unix_seconds": e.started_unix_seconds,
                "paused_since_unix_seconds": e.paused_since_unix_seconds,
                "uncertain_since_unix_seconds": e.uncertain_since_unix_seconds,
                "outcome": e.outcome,
                "next_role": e.next_role,
            })),
            truncated: false,
        }),
        // The read-error branch above already pushed the gap item.
        None if required_subject_execution && !execution_read_failed => items.push(ItemDraft {
            item_key: "execution",
            kind: "execution",
            binding: "execution",
            trust: EvidenceTrust::Operator,
            required: true,
            content: ItemContent::Gap {
                detail: format!(
                    "subject execution {} not recorded",
                    det.subject_id.as_deref().unwrap_or("?")
                ),
                revisit: "census re-derivation",
            },
            truncated: false,
        }),
        None => {}
    }

    // head — the durably bound head/base pair (possibly null). A
    // failed head/base read gaps the item; a failed binding read
    // records a marker field and flags the capture incomplete —
    // neither degrades to silent null.
    let mut head_read_failed = false;
    let head_content = match recorded_head_base(tx, work) {
        Ok((head, base)) => {
            let admission_anchor = work.change_binding.as_ref().map(|b| {
                json!({
                    "change": b.change,
                    "source_branch": b.source_branch,
                    "target_branch": b.target_branch,
                    "head": b.head,
                    "base": b.base,
                })
            });
            let arm_binding = match tx.change_binding_for_work(&work.id) {
                Ok(b) => b
                    .map(|b| {
                        json!({
                            "change_request": b.change_request,
                            "target_branch": b.target_branch,
                            "base": b.base,
                            "target_revision": b.target_revision,
                            "provenance": b.provenance,
                        })
                    })
                    .unwrap_or(Value::Null),
                Err(e) => {
                    head_read_failed = true;
                    json!({ "read_error": e.to_string() })
                }
            };
            ItemContent::Value(json!({
                "head": head,
                "base": base,
                "admission_anchor": admission_anchor,
                "arm_binding": arm_binding,
            }))
        }
        Err(e) => ItemContent::Gap {
            detail: e.to_string(),
            revisit: "census re-derivation",
        },
    };
    items.push(ItemDraft {
        item_key: "head",
        kind: "head",
        binding: "head",
        trust: EvidenceTrust::Derived,
        required: false,
        content: head_content,
        truncated: head_read_failed,
    });

    // invocations — the writer set for the subject/active execution.
    let invocations_content = match &execution {
        Some(e) => match tx.invocations_for_execution(&e.id) {
            Ok(invocations) => {
                let total = invocations.len();
                let mut truncated = total > MAX_LIST_ITEMS;
                let mut doc = Vec::new();
                // The bounded tail is the NEWEST rows — the current
                // subject's invocation is the evidence that matters.
                for inv in invocations
                    .iter()
                    .skip(total.saturating_sub(MAX_LIST_ITEMS))
                {
                    let request = match tx.request(&inv.request_id) {
                        Ok(r) => r.map(|r| {
                            json!({
                                "role": r.role,
                                "spec_revision": r.spec_revision,
                                "resume_note": r.resume_note,
                            })
                        }),
                        Err(e) => {
                            truncated = true;
                            Some(json!({ "read_error": e.to_string() }))
                        }
                    };
                    doc.push(json!({
                        "invocation_id": inv.id.0,
                        "request_id": inv.request_id,
                        "role": inv.role,
                        "state": inv.state,
                        "process_identity_recorded": inv.process_identity.is_some(),
                        "descendants": inv.descendants.len(),
                        "request": request,
                    }));
                }
                (
                    ItemContent::Value(json!({
                        "execution_id": e.id.0,
                        "invocations": doc,
                    })),
                    truncated,
                )
            }
            Err(e) => (
                ItemContent::Gap {
                    detail: e.to_string(),
                    revisit: "census re-derivation",
                },
                false,
            ),
        },
        None => (
            ItemContent::Value(json!({
                "execution_id": Value::Null,
                "invocations": Vec::<Value>::new(),
            })),
            false,
        ),
    };
    items.push(ItemDraft {
        item_key: "invocations",
        kind: "invocations",
        binding: "execution",
        trust: EvidenceTrust::Operator,
        required: writer_halt,
        content: invocations_content.0,
        truncated: invocations_content.1,
    });

    // rounds — sealed rounds, judgments, and their occurrence sets.
    let rounds_content = match tx.rounds_for_work(&work.id) {
        Ok(rounds) => {
            let total = rounds.len();
            let mut truncated = total > MAX_LIST_ITEMS;
            let mut doc = Vec::new();
            // The bounded tail is the NEWEST rounds — the subject
            // round is almost always the most recent.
            for round in rounds.iter().skip(total.saturating_sub(MAX_LIST_ITEMS)) {
                let judgment = match tx.judgment_for_round(&round.id) {
                    Ok(j) => j.map(|j| {
                        json!({
                            "id": j.id,
                            "set_digest": j.set_digest,
                            "actor_id": j.actor_id,
                            "decision_count": j.decisions.len(),
                        })
                    }),
                    Err(e) => {
                        truncated = true;
                        Some(json!({ "read_error": e.to_string() }))
                    }
                };
                let occurrences = tx.occurrences(&round.id);
                match occurrences {
                    Ok(occurrences) => {
                        if occurrences.len() > MAX_LIST_ITEMS {
                            truncated = true;
                        }
                        doc.push(json!({
                            "round_id": round.id,
                            "target": round.target,
                            "set_digest": round.set_digest,
                            "completeness": round.completeness,
                            "generation": round.generation,
                            "judgment": judgment,
                            "occurrences_total": occurrences.len(),
                            "occurrences": occurrences
                                .iter()
                                .skip(occurrences.len().saturating_sub(MAX_LIST_ITEMS))
                                .map(|o| json!({
                                    "id": o.id,
                                    "source_key": o.source_key,
                                    "severity": o.severity,
                                    "summary": o.summary,
                                    "position": o.position,
                                }))
                                .collect::<Vec<_>>(),
                        }));
                    }
                    Err(e) => {
                        truncated = true;
                        doc.push(json!({
                            "round_id": round.id,
                            "target": round.target,
                            "set_digest": round.set_digest,
                            "completeness": round.completeness,
                            "generation": round.generation,
                            "judgment": judgment,
                            "occurrences_read_error": e.to_string(),
                        }));
                    }
                }
            }
            (ItemContent::Value(json!({ "rounds": doc })), truncated)
        }
        Err(e) => (
            ItemContent::Gap {
                detail: e.to_string(),
                revisit: "census re-derivation",
            },
            false,
        ),
    };
    items.push(ItemDraft {
        item_key: "rounds",
        kind: "rounds",
        binding: "round",
        trust: EvidenceTrust::External,
        required: round_subject,
        content: rounds_content.0,
        truncated: rounds_content.1,
    });

    // decisions — prior recovery actions on the Work.
    let decisions_content = match tx.recovery_decisions(&work.id) {
        Ok(decisions) => {
            let total = decisions.len();
            (
                ItemContent::Value(json!({
                    "decisions": decisions
                        .iter()
                        .rev()
                        .take(MAX_LIST_ITEMS)
                        .map(|d| json!({
                            "id": d.id,
                            "execution_id": d.execution_id,
                            "classification": d.classification,
                            "signature": d.signature,
                            "prerequisites": d.prerequisites,
                            "detail": d.detail,
                            "seq": d.seq,
                        }))
                        .collect::<Vec<_>>(),
                    "total": total,
                })),
                total > MAX_LIST_ITEMS,
            )
        }
        Err(e) => (
            ItemContent::Gap {
                detail: e.to_string(),
                revisit: "recovery_intents kind=revisit",
            },
            false,
        ),
    };
    items.push(ItemDraft {
        item_key: "decisions",
        kind: "decisions",
        binding: "work",
        trust: EvidenceTrust::Operator,
        required: false,
        content: decisions_content.0,
        truncated: decisions_content.1,
    });

    // intents — durable recovery intents recorded for the Work.
    let intents_content = match tx.recovery_intents() {
        Ok(all) => {
            let intents: Vec<_> = all.into_iter().filter(|i| i.work_id == work.id).collect();
            let total = intents.len();
            (
                ItemContent::Value(json!({
                    "intents": intents
                        .iter()
                        .skip(total.saturating_sub(MAX_LIST_ITEMS))
                        .map(|i| json!({
                            "intent_id": i.intent_id,
                            "kind": i.kind,
                            "state": i.state,
                            "execution_id": i.execution_id,
                            "due_at_unix_seconds": i.due_at_unix_seconds,
                            "evidence_basis": i.evidence_basis,
                            "retirement_reason": i.retirement_reason,
                        }))
                        .collect::<Vec<_>>(),
                    "total": total,
                })),
                total > MAX_LIST_ITEMS,
            )
        }
        Err(e) => (
            ItemContent::Gap {
                detail: e.to_string(),
                revisit: "recovery_intents kind=revisit",
            },
            false,
        ),
    };
    items.push(ItemDraft {
        item_key: "intents",
        kind: "intents",
        binding: "work",
        trust: EvidenceTrust::Operator,
        required: false,
        content: intents_content.0,
        truncated: intents_content.1,
    });

    // usage — remaining bounds: policy limits minus consumed usage.
    items.push(ItemDraft {
        item_key: "usage",
        kind: "usage",
        binding: "work",
        trust: EvidenceTrust::Derived,
        required: true,
        content: match tx.work_usage(&work.id) {
            Ok(Some(u)) => ItemContent::Value(json!({
                "policy": work.policy,
                "usage": {
                    "fix_invocations_used": u.fix_invocations_used,
                    "transport_retries_used": u.transport_retries_used,
                    "equivalent_failure_streak": u.equivalent_failure_streak,
                    "automatic_seconds_used": u.automatic_seconds_used,
                    "human_wait_seconds_total": u.human_wait_seconds_total,
                },
                "remaining": {
                    "fix_invocations": work
                        .policy
                        .max_fix_invocations
                        .saturating_sub(u.fix_invocations_used),
                    "equivalent_failure_streak_headroom": work
                        .policy
                        .equivalent_failure_limit
                        .saturating_sub(u.equivalent_failure_streak),
                    "automatic_seconds": work
                        .policy
                        .automatic_time_limit_seconds
                        .saturating_sub(u.automatic_seconds_used),
                },
            })),
            Ok(None) => ItemContent::Gap {
                detail: "no work_usage row recorded".into(),
                revisit: "census re-derivation",
            },
            Err(e) => ItemContent::Gap {
                detail: e.to_string(),
                revisit: "census re-derivation",
            },
        },
        truncated: false,
    });

    // process_status — verified writer state: unresolved invocations,
    // recorded identities, outstanding stop intents.
    let mut process_read_failed = false;
    let process_content = match &execution {
        Some(e) => match tx.invocations_for_execution(&e.id) {
            Ok(invocations) => {
                let mut unresolved = Vec::new();
                for inv in &invocations {
                    if inv.state.is_unresolved_writer() {
                        let stop = match tx.stop_intent(&inv.id) {
                            Ok(s) => json!(s.is_some()),
                            // An unreadable stop-intent record is
                            // marked, never reported as "no stop".
                            Err(e) => {
                                process_read_failed = true;
                                json!({ "read_error": e.to_string() })
                            }
                        };
                        unresolved.push(json!({
                            "invocation_id": inv.id.0,
                            "state": inv.state,
                            "process_identity": inv.process_identity,
                            "descendants": inv.descendants,
                            "stop_intent": stop,
                        }));
                    }
                }
                ItemContent::Value(json!({
                    "execution_state": state_name(&e.state),
                    "unresolved_writers": unresolved,
                }))
            }
            Err(e) => ItemContent::Gap {
                detail: e.to_string(),
                revisit: "census re-derivation",
            },
        },
        None => ItemContent::Value(json!({
            "execution_state": Value::Null,
            "unresolved_writers": Vec::<Value>::new(),
        })),
    };
    items.push(ItemDraft {
        item_key: "process_status",
        kind: "process_status",
        binding: "execution",
        trust: EvidenceTrust::Operator,
        required: writer_halt,
        content: process_content,
        truncated: process_read_failed,
    });

    // effect_status — host effects: pending intents, recorded holds,
    // unresolved handoffs. A failed source read marks its section;
    // when the item is required the failure gaps the item so the
    // snapshot records missing evidence.
    let outbox_read = tx.action_intents();
    let holds_read = tx.outbox_holds();
    let effect_content = match (&outbox_read, &holds_read) {
        _ if writer_halt && (outbox_read.is_err() || holds_read.is_err()) => ItemContent::Gap {
            detail: outbox_read
                .as_ref()
                .err()
                .map(|e| e.to_string())
                .or_else(|| holds_read.as_ref().err().map(|e| e.to_string()))
                .unwrap_or_default(),
            revisit: "census re-derivation",
        },
        _ => {
            let outbox: Vec<_> = outbox_read
                .as_ref()
                .map(|v| v.as_slice())
                .unwrap_or_default()
                .iter()
                .filter(|a| a.work_id == work.id)
                .collect();
            let holds: Vec<_> = holds_read
                .as_ref()
                .map(|v| v.as_slice())
                .unwrap_or_default()
                .iter()
                .filter(|h| h.work_id == work.id)
                .collect();
            let mut doc = json!({
                "outbox_intents": outbox
                    .iter()
                    .skip(outbox.len().saturating_sub(MAX_LIST_ITEMS))
                    .map(|a| json!({
                        "action_id": a.action_id,
                        "status": a.status,
                        "action": a.action,
                        "payload_digest": a.payload_digest,
                    }))
                    .collect::<Vec<_>>(),
                "outbox_holds": holds
                    .iter()
                    .map(|h| json!({
                        "action_id": h.action_id,
                        "kind": h.kind,
                        "reason": h.reason,
                        "since_seq": h.since_seq,
                    }))
                    .collect::<Vec<_>>(),
            });
            if let Err(e) = &outbox_read {
                doc["outbox_intents_read_error"] = json!(e.to_string());
            }
            if let Err(e) = &holds_read {
                doc["outbox_holds_read_error"] = json!(e.to_string());
            }
            ItemContent::Value(doc)
        }
    };
    // A failed read embeds a marker only on the non-required path —
    // a required failure gaps the item above. The marker means the
    // captured document is incomplete, so the item flags truncated.
    let effect_read_marked = !writer_halt && (outbox_read.is_err() || holds_read.is_err());
    let effect_truncated = effect_read_marked
        || outbox_read
            .as_ref()
            .map(|v| v.iter().filter(|a| a.work_id == work.id).count() > MAX_LIST_ITEMS)
            .unwrap_or(false);
    items.push(ItemDraft {
        item_key: "effect_status",
        kind: "effect_status",
        binding: "work",
        trust: EvidenceTrust::Operator,
        required: writer_halt,
        content: effect_content,
        truncated: effect_truncated,
    });

    // resource — capacity/auth observations: slot occupancy, the
    // subject's deferrals and holds, reservation count. Each failed
    // source read marks its section; when the item is required any
    // source failure gaps the item so the snapshot records missing
    // evidence instead of answering on partial reads.
    let slot_holders_read = tx.slot_holders();
    let slot_limit_read = tx.slot_limit();
    let deferrals_read = tx.deferrals();
    let reservations_read = tx.reservations();
    let resource_read_failed = slot_holders_read.is_err()
        || slot_limit_read.is_err()
        || deferrals_read.is_err()
        || reservations_read.is_err()
        || holds_read.is_err();
    let resource_content = if resource_halt && resource_read_failed {
        let detail = slot_holders_read
            .as_ref()
            .err()
            .or_else(|| slot_limit_read.as_ref().err())
            .or_else(|| deferrals_read.as_ref().err())
            .or_else(|| reservations_read.as_ref().err())
            .or_else(|| holds_read.as_ref().err())
            .map(|e| e.to_string())
            .unwrap_or_default();
        ItemContent::Gap {
            detail,
            revisit: "census re-derivation",
        }
    } else {
        let slot_holders = slot_holders_read.as_deref().unwrap_or_default();
        let deferrals: Vec<_> = deferrals_read
            .as_deref()
            .unwrap_or_default()
            .iter()
            .filter(|d| execution.as_ref().is_some_and(|e| d.execution_id == e.id))
            .collect();
        let holds: Vec<_> = holds_read
            .as_deref()
            .unwrap_or_default()
            .iter()
            .filter(|h| h.work_id == work.id)
            .collect();
        let mut doc = json!({
            "capacity": {
                "slot_limit": slot_limit_read.as_ref().copied().unwrap_or(0),
                "slots_held": slot_holders.len(),
                "subject_holds_slot": execution.as_ref().is_some_and(|e| {
                    slot_holders.iter().any(|(id, _)| *id == e.id)
                }),
            },
            "deferrals": deferrals
                .iter()
                .map(|d| json!({
                    "execution_id": d.execution_id.0,
                    "reason": d.reason,
                    "diagnostic": d.diagnostic,
                    "since_seq": d.since_seq,
                }))
                .collect::<Vec<_>>(),
            "reservations_held": reservations_read.as_ref().map(|r| r.len()).unwrap_or(0),
            "outbox_holds": holds
                .iter()
                .map(|h| json!({
                    "action_id": h.action_id,
                    "kind": h.kind,
                    "reason": h.reason,
                }))
                .collect::<Vec<_>>(),
        });
        if let Err(e) = &slot_holders_read {
            doc["slot_holders_read_error"] = json!(e.to_string());
        }
        if let Err(e) = &slot_limit_read {
            doc["slot_limit_read_error"] = json!(e.to_string());
        }
        if let Err(e) = &deferrals_read {
            doc["deferrals_read_error"] = json!(e.to_string());
        }
        if let Err(e) = &reservations_read {
            doc["reservations_read_error"] = json!(e.to_string());
        }
        if let Err(e) = &holds_read {
            doc["outbox_holds_read_error"] = json!(e.to_string());
        }
        ItemContent::Value(doc)
    };
    // Marker-embedding happens only on the non-required path; an
    // embedded read_error marker means an incomplete capture, so the
    // item flags truncated the same way a bounded tail does.
    let resource_read_marked = !resource_halt && resource_read_failed;
    items.push(ItemDraft {
        item_key: "resource",
        kind: "resource",
        binding: "work",
        trust: EvidenceTrust::Derived,
        required: resource_halt,
        content: resource_content,
        truncated: resource_read_marked,
    });

    // observations — the bounded durable log tail for the Work.
    let observations_content = match tx.observations_for_work(&work.id) {
        Ok(observations) => {
            let total = observations.len();
            (
                ItemContent::Value(json!({
                    "tail": observations
                        .iter()
                        .rev()
                        .take(MAX_OBSERVATION_ITEMS)
                        .rev()
                        .map(|o| json!({
                            "subject_execution_id": o.subject_execution_id,
                            "fact": o.fact,
                            "observed_unix_seconds": o.observed_unix_seconds,
                        }))
                        .collect::<Vec<_>>(),
                    "total": total,
                })),
                total > MAX_OBSERVATION_ITEMS,
            )
        }
        Err(e) => (
            ItemContent::Gap {
                detail: e.to_string(),
                revisit: "recovery_intents kind=revisit",
            },
            false,
        ),
    };
    items.push(ItemDraft {
        item_key: "observations",
        kind: "observations",
        binding: "work",
        trust: EvidenceTrust::External,
        required: false,
        content: observations_content.0,
        truncated: observations_content.1,
    });

    Ok(items)
}

/// The owning revisit path for a gap of this kind — the bounded
/// re-derivation or scheduling surface that can fill it.
fn revisit_for(kind: &str) -> &'static str {
    match kind {
        "spec" | "execution" | "work" | "rounds" => "census re-derivation",
        _ => "recovery_intents kind=revisit",
    }
}

/// Materialize one detected halt inside the caller's transaction:
/// revalidate the condition, bind the basis, gather and sanitize the
/// evidence, then commit the episode + snapshot + manifest + bodies
/// atomically. `may_materialize` is the pass's new-binding budget —
/// it gates only the point where a new binding would commit, after
/// replay and clearance have already been decided. Minted diagnosis
/// requests stay `prepared` — capture authorizes no launch.
pub fn materialize_episode(
    tx: &mut dyn TxView,
    det: &HaltDetection,
    now_unix_seconds: i64,
    may_materialize: bool,
) -> Result<MaterializeOutcome, StoreError> {
    if !condition_holds(tx, det)? {
        return Ok(MaterializeOutcome::Cleared);
    }
    let Some(work) = tx.work(&det.work_id)? else {
        return Ok(MaterializeOutcome::Cleared);
    };

    // The basis document is sanitized before it is digested: what the
    // digest covers is exactly what is stored.
    let mut basis = gather_basis(tx, det, &work)?;
    let (basis_sanitized, basis_truncated) = sanitize_value(&mut basis);
    let failed_stage = basis
        .get("failed_stage")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let basis_canonical = canonical_json(&basis);
    let condition_digest = sha256_hex(CONDITION_TAG, &basis_canonical);
    let episode_id = {
        let digest = sha256_hex(
            EPISODE_ID_TAG,
            &canonical_json(&json!({
                "work_id": det.work_id.0,
                "halt_class": det.halt_class.as_str(),
                "condition_digest": condition_digest,
            })),
        );
        format!("ep-{}", &digest[..32])
    };

    if let Some(existing) =
        tx.halt_episode(&det.work_id, det.halt_class.as_str(), &condition_digest)?
    {
        return Ok(MaterializeOutcome::Replayed {
            episode_id: existing.episode_id,
            snapshot_digest: existing.latest_snapshot_digest,
        });
    }

    // The durable Work bound (§8 `diagnosis.work.max_episodes`) is a
    // hard cap on distinct bindings: a new condition past the cap is
    // held, never written — an over-cap episode row would exist only
    // to say the bound was spent, which the bound forbids.
    if tx.halt_episodes_for_work(&det.work_id)?.len() >= WORK_MAX_EPISODES {
        return Ok(MaterializeOutcome::Held {
            reason: "work_episode_bound",
        });
    }
    // Only now is the outcome known to be a new binding — the bound
    // gates exactly this point, never a replay or a clearance.
    if !may_materialize {
        return Ok(MaterializeOutcome::Held {
            reason: "episode_limit",
        });
    }

    let drafts = gather_items(tx, det, &work)?;

    // Assemble the manifest + evidence bodies under the snapshot byte
    // bound; the basis document itself rides as the first item.
    let mut items: Vec<EpisodeSnapshotItem> = Vec::new();
    let mut bodies: Vec<EpisodeEvidence> = Vec::new();
    let mut total_bytes: usize = 0;
    let mut missing: Vec<Value> = Vec::new();

    // The basis item is always derivable — digest, never a gap — but
    // it is held to the same item-body byte cap as every other body:
    // an over-cap basis is refused and recorded missing (the snapshot
    // goes unanswerable and escalates), never stored oversized and
    // never cut down — the digest list binds the replay identity.
    let basis_body = canonical_json(&basis);
    let basis_over_cap = basis_body.len() > MAX_ITEM_BODY_BYTES;
    // A refused basis is not re-embedded anywhere else: the
    // snapshot document and the episode's basis column carry this
    // bounded refusal marker instead of the over-cap document —
    // the condition digest still binds what the detector saw.
    let basis_refusal = json!({
        "refused": "basis body exceeds byte cap",
        "bytes": basis_body.len(),
    });
    if basis_over_cap {
        items.push(EpisodeSnapshotItem {
            snapshot_digest: String::new(),
            item_key: "basis".into(),
            kind: "basis".into(),
            binding: "episode".into(),
            trust: EvidenceTrust::Derived,
            state: SnapshotItemState::Refused,
            item_digest: None,
            bytes: 0,
            truncated: basis_truncated,
            sanitized: basis_sanitized,
            detail: Some(format!(
                "basis body exceeds {}-byte cap ({} bytes)",
                MAX_ITEM_BODY_BYTES,
                basis_body.len()
            )),
            revisit: Some("operator decision".into()),
            required: true,
        });
        missing.push(json!({
            "item_key": "basis",
            "state": "refused",
            "detail": "basis body exceeds byte cap",
            "revisit": "operator decision",
        }));
    } else {
        let basis_digest = sha256_hex(EVIDENCE_TAG, &basis_body);
        total_bytes += basis_body.len();
        items.push(EpisodeSnapshotItem {
            snapshot_digest: String::new(),
            item_key: "basis".into(),
            kind: "basis".into(),
            binding: "episode".into(),
            trust: EvidenceTrust::Derived,
            state: SnapshotItemState::Captured,
            item_digest: Some(basis_digest.clone()),
            bytes: basis_body.len() as i64,
            truncated: basis_truncated,
            sanitized: basis_sanitized,
            detail: None,
            revisit: None,
            required: true,
        });
        bodies.push(EpisodeEvidence {
            item_digest: basis_digest,
            snapshot_digest: String::new(),
            bytes: basis_body.len() as i64,
            body: basis_body,
        });
    }

    for draft in drafts {
        let mut item = EpisodeSnapshotItem {
            snapshot_digest: String::new(),
            item_key: draft.item_key.to_string(),
            kind: draft.kind.to_string(),
            binding: draft.binding.to_string(),
            trust: draft.trust,
            state: SnapshotItemState::Captured,
            item_digest: None,
            bytes: 0,
            truncated: draft.truncated,
            sanitized: false,
            detail: None,
            revisit: None,
            required: draft.required,
        };
        match draft.content {
            ItemContent::Gap { detail, revisit } => {
                item.state = SnapshotItemState::Unavailable;
                item.detail = Some(detail.clone());
                item.revisit = Some(revisit.into());
                if draft.required {
                    missing.push(json!({
                        "item_key": item.item_key,
                        "state": item.state.as_str(),
                        "detail": detail,
                        "revisit": revisit,
                    }));
                }
            }
            ItemContent::Value(mut value) => {
                if total_bytes + MAX_ITEM_BODY_BYTES > MAX_SNAPSHOT_BYTES {
                    item.state = SnapshotItemState::Deferred;
                    item.detail = Some("snapshot evidence byte bound reached".into());
                    item.revisit = Some(revisit_for(draft.kind).into());
                    if draft.required {
                        missing.push(json!({
                            "item_key": item.item_key,
                            "state": item.state.as_str(),
                            "detail": "snapshot evidence byte bound reached",
                            "revisit": revisit_for(draft.kind),
                        }));
                    }
                } else {
                    let (sanitized, truncated) = sanitize_value(&mut value);
                    // An item whose content the sanitizer emptied
                    // entirely — every string leaf reduced to the
                    // `<redacted>` marker — is `refused`, never an
                    // all-marker body masquerading as captured
                    // evidence.
                    let emptied = sanitized && fully_redacted(&value);
                    let body = canonical_json(&value);
                    if emptied {
                        item.state = SnapshotItemState::Refused;
                        item.detail = Some(
                            "sanitization emptied the item — content was \
                             entirely credential-shaped"
                                .into(),
                        );
                        item.revisit = Some(revisit_for(draft.kind).into());
                        if draft.required {
                            missing.push(json!({
                                "item_key": item.item_key,
                                "state": item.state.as_str(),
                                "detail": "sanitization emptied the item",
                                "revisit": revisit_for(draft.kind),
                            }));
                        }
                    } else if body.len() > MAX_ITEM_BODY_BYTES {
                        item.state = SnapshotItemState::Refused;
                        item.detail = Some(format!(
                            "item body exceeds {}-byte cap ({} bytes)",
                            MAX_ITEM_BODY_BYTES,
                            body.len()
                        ));
                        item.revisit = Some(revisit_for(draft.kind).into());
                        if draft.required {
                            missing.push(json!({
                                "item_key": item.item_key,
                                "state": item.state.as_str(),
                                "detail": "item body exceeds byte cap",
                                "revisit": revisit_for(draft.kind),
                            }));
                        }
                    } else {
                        item.sanitized = sanitized;
                        item.truncated = item.truncated || truncated;
                        let digest = sha256_hex(EVIDENCE_TAG, &body);
                        item.item_digest = Some(digest.clone());
                        item.bytes = body.len() as i64;
                        total_bytes += body.len();
                        bodies.push(EpisodeEvidence {
                            item_digest: digest,
                            snapshot_digest: String::new(),
                            body,
                            bytes: item.bytes,
                        });
                    }
                }
            }
        }
        // A required item that landed `captured` only under forced
        // truncation or with an unreadable-record marker is still an
        // answerability gap — the manifest says what was cut, and the
        // snapshot cannot claim it holds the complete evidence.
        if draft.required && item.state == SnapshotItemState::Captured && item.truncated {
            missing.push(json!({
                "item_key": item.item_key,
                "state": "truncated",
                "detail": "required evidence captured incomplete — bounded tail or unreadable record",
                "revisit": revisit_for(draft.kind),
            }));
        }
        items.push(item);
    }

    let answerable = missing.is_empty();
    let missing_doc = if answerable {
        Value::Null
    } else {
        json!(missing)
    };
    let missing_evidence = if answerable {
        None
    } else {
        Some(String::from_utf8_lossy(&canonical_json(&missing_doc)).into_owned())
    };

    // Snapshot document: identity + basis + the manifest rows.
    let manifest: Vec<Value> = items
        .iter()
        .map(|i| {
            json!({
                "item_key": i.item_key,
                "kind": i.kind,
                "binding": i.binding,
                "trust": i.trust.as_str(),
                "state": i.state.as_str(),
                "item_digest": i.item_digest,
                "bytes": i.bytes,
                "truncated": i.truncated,
                "sanitized": i.sanitized,
                "detail": i.detail,
                "revisit": i.revisit,
                "required": i.required,
            })
        })
        .collect();
    let seq = tx.alloc_seq()?;
    let snapshot_doc = json!({
        "format_version": SNAPSHOT_FORMAT_VERSION,
        "episode_id": episode_id,
        "work_id": det.work_id.0,
        "halt_class": det.halt_class.as_str(),
        "condition_digest": condition_digest,
        "basis": if basis_over_cap {
            basis_refusal.clone()
        } else {
            basis
        },
        "answerability": if answerable { "answerable" } else { "unanswerable" },
        "missing_evidence": missing_doc,
        "items": manifest,
    });
    let snapshot_digest = sha256_hex(SNAPSHOT_TAG, &canonical_json(&snapshot_doc));
    for item in &mut items {
        item.snapshot_digest = snapshot_digest.clone();
    }
    for body in &mut bodies {
        body.snapshot_digest = snapshot_digest.clone();
    }
    let snapshot = EpisodeSnapshot {
        snapshot_digest: snapshot_digest.clone(),
        episode_id: episode_id.clone(),
        format_version: SNAPSHOT_FORMAT_VERSION,
        canonical_body: canonical_json(&snapshot_doc),
        answerability: if answerable {
            Answerability::Answerable
        } else {
            Answerability::Unanswerable
        },
        missing_evidence,
        recorded_seq: seq,
    };

    // Episode state at mint: an unanswerable snapshot cannot found a
    // diagnosis or an unanswerable wait — it escalates naming the
    // missing evidence; a report-only condition escalates on its hint;
    // the cumulative Work bounds gate the diagnosis mint.
    let mut escalation: Option<Value> = det.escalation_hint.as_ref().map(|hint| {
        json!({
            "reason": "report_only",
            "question": hint,
            "revisit": "operator decision",
        })
    });
    if !answerable {
        escalation = Some(json!({
            "reason": "unanswerable",
            "question": "required evidence missing — see snapshot missing_evidence",
            "revisit": "per-item revisit paths in the snapshot manifest",
        }));
    }

    let mut request: Option<DiagnosisRequest> = None;
    let mut request_minted = false;
    if answerable && escalation.is_none() {
        // Cumulative Work bounds (§8): the diagnosis ledger is never
        // replenished — spend is counted before the mint. The
        // episode-binding bound already gated above; only the
        // invocation bound can still spend here.
        let request_count = tx.diagnosis_requests_for_work(&det.work_id)?.len();
        if request_count >= WORK_MAX_INVOCATIONS {
            escalation = Some(json!({
                "reason": "bound_spent",
                "question": "diagnosis.work.max_invocations reached — operator decision required",
                "revisit": "operator decision",
            }));
        } else {
            let prior = tx.diagnosis_requests_for_episode(&episode_id)?;
            let attempt_ordinal = prior.len() as u32 + 1;
            if attempt_ordinal <= EPISODE_MAX_ATTEMPTS {
                request = Some(DiagnosisRequest {
                    request_id: format!("{episode_id}:diag:{attempt_ordinal}"),
                    work_id: det.work_id.clone(),
                    episode_id: episode_id.clone(),
                    basis_digest: condition_digest.clone(),
                    attempt_ordinal,
                    adapter_binding_digest: None,
                    deadline_unix_seconds: Some(now_unix_seconds + EPISODE_DEADLINE_SECONDS),
                    state: DiagnosisRequestState::Prepared,
                    minted_seq: seq,
                });
                request_minted = true;
            } else {
                escalation = Some(json!({
                    "reason": "bound_spent",
                    "question": "diagnosis.episode.max_attempts reached — operator decision required",
                    "revisit": "operator decision",
                }));
            }
        }
    }

    let episode = HaltEpisode {
        episode_id: episode_id.clone(),
        work_id: det.work_id.clone(),
        halt_class: det.halt_class,
        subject_kind: det.subject_kind.as_str().to_string(),
        subject_id: det.subject_id.clone(),
        condition_digest,
        basis: if basis_over_cap {
            String::from_utf8_lossy(&canonical_json(&basis_refusal)).into_owned()
        } else {
            String::from_utf8_lossy(&basis_canonical).into_owned()
        },
        failed_stage,
        latest_snapshot_digest: Some(snapshot_digest.clone()),
        state: if escalation.is_some() {
            HaltEpisodeState::Escalated
        } else {
            HaltEpisodeState::Open
        },
        escalation: escalation
            .as_ref()
            .map(|e| String::from_utf8_lossy(&canonical_json(e)).into_owned()),
        recorded_seq: seq,
    };

    tx.apply(&crate::store::Effect::MaterializeHaltEpisode {
        episode: episode.clone(),
        snapshot,
        items,
        bodies,
    })?;
    if let Some(request) = request {
        tx.apply(&crate::store::Effect::InsertDiagnosisRequest { request })?;
    }
    Ok(MaterializeOutcome::Materialized {
        episode_id,
        snapshot_digest,
        answerable,
        escalated: escalation.is_some(),
        request_minted,
    })
}

// ------------------------------------------------------------------
// Pass service
// ------------------------------------------------------------------

/// What one bounded episode-servicing step did.
#[derive(Debug, Default)]
pub struct EpisodeServiceReport {
    /// Halt conditions re-derived this pass.
    pub detections: usize,
    /// New episode bindings committed.
    pub materialized: usize,
    /// Episodes minted `escalated` at capture.
    pub escalated: usize,
    /// Identical conditions replayed (no new rows).
    pub replayed: usize,
    /// Conditions that cleared before materialization.
    pub cleared: usize,
    /// `prepared` diagnosis requests minted.
    pub requests_minted: usize,
    /// Detections deferred by the tick deadline.
    pub deferred: usize,
    /// Detections held: per-tick budget or a per-item conflict —
    /// recorded, never silently dropped.
    pub held: Vec<(String, String)>,
}

/// The bounded pass step of policy §6: re-derive the halt conditions
/// and materialize at most `limit` new episode bindings, each inside
/// its own transaction with the condition revalidated before commit.
/// Replay and clearance mint nothing and never consume the bound —
/// persistent conditions must not starve later detections. Capture
/// is the only write this step performs.
pub fn service_halt_episodes(
    store: &impl Store,
    config: &WorkloopConfig,
    clock: &mut dyn FnMut() -> i64,
    deadline: Option<i64>,
    scope: Option<&WorkId>,
    limit: usize,
) -> Result<EpisodeServiceReport, StoreError> {
    let mut report = EpisodeServiceReport::default();
    let installation_host = config.host.repository.host.clone();
    let detections = store.transact(|tx| {
        detect_halt_conditions(tx, &CensusBounds::default(), &installation_host, scope)
    })?;
    report.detections = detections.len();
    for det in detections {
        if let Some(d) = deadline
            && clock() >= d
        {
            report.deferred += 1;
            continue;
        }
        // The bound counts new bindings only: a replayed or cleared
        // condition mints nothing, so counting it would let already-
        // materialized conditions starve every later detection. The
        // gate therefore sits where the outcome is known — inside
        // materialize_episode — not before the transaction runs.
        let key = det.condition_key.clone();
        let may_materialize = report.materialized < limit;
        match store.transact(|tx| materialize_episode(tx, &det, clock(), may_materialize)) {
            Ok(MaterializeOutcome::Materialized {
                escalated,
                request_minted,
                ..
            }) => {
                report.materialized += 1;
                report.escalated += usize::from(escalated);
                report.requests_minted += usize::from(request_minted);
            }
            Ok(MaterializeOutcome::Replayed { .. }) => report.replayed += 1,
            Ok(MaterializeOutcome::Cleared) => report.cleared += 1,
            Ok(MaterializeOutcome::Held { reason }) => report.held.push((key, reason.into())),
            Err(
                StoreError::ConstraintConflict { .. }
                | StoreError::StateConflict { .. }
                | StoreError::VersionConflict { .. }
                | StoreError::NoFreeSlot,
            ) => {
                // The world moved under the detection read: held for
                // the next pass, never pass-fatal — same discipline as
                // consume_due_recovery_intents.
                report.held.push((key, "episode_conflict".into()));
            }
            Err(e) => return Err(e),
        }
    }
    Ok(report)
}
