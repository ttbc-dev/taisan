use serde::{Deserialize, Serialize};

use crate::identity::{
    ChangeRequestRef, CommitRevision, HostBinding, IssueRef, RepositoryRef, SourceGate,
};
use crate::observation::Outcome;

/// Monotonic position in the installation's event log. Orders the queue,
/// marks snapshot `as_of`, and anchors resume positions.
pub type EventSequence = i64;

/// A spec revision: the immutable snapshot sequence within one Work.
/// `spec = 1` is recorded at acceptance; every approved change appends a
/// new revision. Existing spec rows are never mutated.
pub type SpecRevision = u64;

/// A durable human intent; survives retries.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct WorkId(pub String);

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ExecutionId(pub String);

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct InvocationId(pub String);

/// Which interface a request came through.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Origin(pub String);

/// The acting identity, stable across adapter restarts (installation config).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Actor {
    pub kind: ActorKind,
    pub external_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActorKind {
    Human,
    Automation,
}

/// What a worker is allowed to change. Host mutation is never granted
/// here — it goes through a recorded `HostActionIntent`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AllowedEffects {
    pub workspace_write: bool,
    pub host_write: bool,
    pub network: bool,
}

/// Fresh UUID-based record identity. Prefixes are debug-readable hints
/// only; no executable meaning may be parsed from them.
pub fn new_id(prefix: &str) -> String {
    format!("{prefix}-{}", uuid::Uuid::new_v4())
}

/// A SHA-256 digest over tagged canonical bytes, hex-encoded.
pub fn sha256_hex(tag: &str, bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(tag.as_bytes());
    h.update(b":");
    h.update(bytes);
    use std::fmt::Write;
    h.finalize()
        .iter()
        .fold(String::with_capacity(64), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
}

/// The canonical issue-content digest every source identity shares —
/// spec `SourceSnapshot.content_digest`, selector proposal bindings,
/// and retained issue-snapshot bodies all compare over this one rule:
/// SHA-256 over the `s1-issue-v1` tag, one colon, and `title\nbody`.
/// The host's own `source_revision` and lifecycle `state` travel
/// separately and never enter the digest, so two adapters computing it
/// can never disagree about what "the same issue content" means.
pub fn issue_content_digest(title: &str, body: &str) -> String {
    sha256_hex("s1-issue-v1", format!("{title}\n{body}").as_bytes())
}

/// Canonical JSON encoding: object keys sorted recursively, UTF-8, no
/// insignificant whitespace. Every externally supplied payload is hashed
/// and compared over this encoding.
pub fn canonical_json(value: &serde_json::Value) -> Vec<u8> {
    fn write(v: &serde_json::Value, out: &mut Vec<u8>) {
        match v {
            serde_json::Value::Null => out.extend_from_slice(b"null"),
            serde_json::Value::Bool(b) => {
                out.extend_from_slice(if *b { b"true" } else { b"false" })
            }
            serde_json::Value::Number(_) | serde_json::Value::String(_) => {
                out.extend_from_slice(serde_json::to_string(v).expect("primitive json").as_bytes());
            }
            serde_json::Value::Array(items) => {
                out.push(b'[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(b',');
                    }
                    write(item, out);
                }
                out.push(b']');
            }
            serde_json::Value::Object(map) => {
                out.push(b'{');
                // Sort keys explicitly — serde_json's Map only orders
                // when `preserve_order` is off, and a transitive feature
                // flip must never change the canonical bytes.
                let mut keys: Vec<&String> = map.keys().collect();
                keys.sort();
                for (i, k) in keys.iter().enumerate() {
                    if i > 0 {
                        out.push(b',');
                    }
                    out.extend_from_slice(serde_json::to_string(k).expect("key json").as_bytes());
                    out.push(b':');
                    write(map.get(*k).expect("key from map.keys()"), out);
                }
                out.push(b'}');
            }
        }
    }
    let mut out = Vec::new();
    write(value, &mut out);
    out
}

/// Parse a JSON document into a `serde_json::Value`, refusing
/// duplicate object member names at every depth. A lenient last-wins
/// parse would let a consumer validate only the final value while the
/// document still carries the ambiguity — and a strict reader may
/// reject the whole document where a lenient one accepted it, so two
/// parsers of the same bytes can silently disagree. Every contract
/// surface that refuses repeated member names shares this parse; the
/// error names the rule, never the duplicated key.
pub fn parse_unique_members(bytes: &[u8]) -> Result<serde_json::Value, serde_json::Error> {
    serde_json::from_slice::<UniqueMembers>(bytes).map(|document| document.0)
}

/// A `serde_json::Value` whose object member names are unique at
/// every depth — see [`parse_unique_members`].
struct UniqueMembers(serde_json::Value);

impl<'de> serde::Deserialize<'de> for UniqueMembers {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(UniqueVisitor)
    }
}

struct UniqueVisitor;

impl<'de> serde::de::Visitor<'de> for UniqueVisitor {
    type Value = UniqueMembers;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a JSON value")
    }

    fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E> {
        Ok(UniqueMembers(serde_json::Value::Bool(value)))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
        Ok(UniqueMembers(value.into()))
    }

    fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
        Ok(UniqueMembers(value.into()))
    }

    fn visit_f64<E: serde::de::Error>(self, value: f64) -> Result<Self::Value, E> {
        serde_json::Number::from_f64(value)
            .map(|n| UniqueMembers(serde_json::Value::Number(n)))
            .ok_or_else(|| E::custom("non-finite number"))
    }

    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E> {
        Ok(UniqueMembers(value.into()))
    }

    fn visit_none<E>(self) -> Result<Self::Value, E> {
        Ok(UniqueMembers(serde_json::Value::Null))
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(UniqueMembers(serde_json::Value::Null))
    }

    fn visit_some<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        <UniqueMembers as serde::Deserialize>::deserialize(deserializer)
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut items = Vec::with_capacity(seq.size_hint().unwrap_or(0));
        while let Some(UniqueMembers(item)) = seq.next_element::<UniqueMembers>()? {
            items.push(item);
        }
        Ok(UniqueMembers(serde_json::Value::Array(items)))
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut object = serde_json::Map::new();
        while let Some((key, UniqueMembers(value))) = map.next_entry::<String, UniqueMembers>()? {
            if object.contains_key(&key) {
                // A member name is document content — it may carry a
                // secret — so the diagnostic names the rule and never
                // echoes it.
                return Err(serde::de::Error::custom("duplicate member name"));
            }
            object.insert(key, value);
        }
        Ok(UniqueMembers(serde_json::Value::Object(object)))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionState {
    Queued,
    Ready,
    Running,
    Waiting,
    Stopping,
    Paused,
    Uncertain,
    Succeeded,
    Failed,
    Cancelled,
}

impl ExecutionState {
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Cancelled)
    }

    /// Write-admission liveness: the Execution may still stand behind a
    /// `pending` host write. `stopping`/`uncertain` (stop in flight)
    /// and terminal states are non-live — the drain's admission gate
    /// refuses under them, so a `pending` intent there can never be
    /// attempted (`gate_intent_write`, `settlement_blocking_actions`).
    /// `paused` is live: a resumed parent still fires its writes.
    pub fn is_live(&self) -> bool {
        !self.is_terminal() && !matches!(self, Self::Stopping | Self::Uncertain)
    }

    /// The capacity-accounting rule (docs/lifecycle.md §queue-admission,
    /// docs/capacity-model-decision.md, #324): the single predicate naming
    /// which states hold a global capacity slot — exactly the
    /// writer-serving states. `queued` (provisioned but never admitted),
    /// `paused` (quarantined for repair), and the terminal states
    /// provably hold none; `stopping`/`uncertain` hold until a
    /// writer-stop or fencing proof settles them — a status label alone
    /// never releases.
    pub fn holds_capacity(&self) -> bool {
        matches!(
            self,
            Self::Ready | Self::Running | Self::Waiting | Self::Uncertain | Self::Stopping
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitingReason {
    ArtifactRecovery,
    Ci,
    HumanJudgment,
    HostWrite,
    Reconciliation,
    /// A Review dispatch awaits the next target-branch revision
    /// observation; bounded by `target_observation_wait_seconds`.
    TargetObservation,
}

/// The action an `uncertain`/`stopping` Execution wants once the writer is
/// proven stopped or prevented.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DesiredAction {
    Continue,
    /// Stop the writer, then park the Execution `paused` for repair —
    /// the recorded `repair_prerequisites` on the Execution carry the
    /// continuation.
    Pause,
    Cancel,
    Fail,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InvocationState {
    Prepared,
    Running,
    Done,
    Abandoned,
    Unknown,
}

impl InvocationState {
    /// A writer whose liveness/effects are not proven finished.
    pub fn is_unresolved_writer(&self) -> bool {
        matches!(self, Self::Prepared | Self::Running | Self::Unknown)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InvocationRole {
    Coding,
    /// A bounded correction pass; counts against the Work-wide fix
    /// account, not just the Execution budget.
    Fix,
    /// The pre-publication invariant-conformance check. Read-only: it
    /// verifies the produced artifact against the approved invariant
    /// set and never publishes — its own durable Invocation record,
    /// lifecycle, and receipts are the gate evidence, distinct from
    /// any assessment fact computed on the diff.
    InvariantCheck,
    Review,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InvocationInput {
    pub input: serde_json::Value,
    pub resume: bool,
    pub next_execution_input: Option<serde_json::Value>,
    pub previous_execution_outcome: Option<Outcome>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecutionBudget {
    /// All Invocation creation attempts count, including `not_started`.
    pub max_invocations: u32,
    /// Every ordinary review Invocation consumes one round, including head-driven
    /// re-reviews. A target-branch-only move's credited reassessment (automatic
    /// reassessment or operator-authorized credited admission) replaces the
    /// superseded round's charge instead of adding a round, while the first
    /// review on a zero-round Execution still charges normally (#893).
    pub max_review_rounds: u32,
    /// From first dispatch (ready), not acceptance.
    pub runtime_limit_seconds: u64,
    /// Bounded artifact recovery: attempts and seconds, separate from the
    /// invocation/runtime budgets.
    pub artifact_recovery_attempts: u32,
    pub artifact_recovery_seconds: u64,
    /// Continuously unresolved `uncertain` beyond this surfaces Attention.
    pub uncertain_threshold_seconds: u64,
}

impl Default for ExecutionBudget {
    fn default() -> Self {
        Self {
            max_invocations: 10,
            max_review_rounds: 5,
            runtime_limit_seconds: 6 * 3600,
            artifact_recovery_attempts: 3,
            artifact_recovery_seconds: 30 * 60,
            uncertain_threshold_seconds: 15 * 60,
        }
    }
}

/// The Work-wide recovery policy recorded at acceptance. Successor
/// Executions and configuration changes cannot reset these bounds;
/// limits compose — reaching any applicable limit prohibits another
/// automatic attempt. The only mutation paths are the explicitly
/// authorized operator commands `extend-budget`, `extend-fix-budget`,
/// and `extend-transport-budget`, which widen
/// `automatic_time_limit_seconds`, `max_fix_invocations`, and
/// `transport_max_retries` under recorded `budget_extension` /
/// `fix_budget_extension` / `transport_budget_extension` decisions
/// (#709/#769/#579/#911; halt-recovery-policy.md §8).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkPolicy {
    /// Bounded host-corrective dispatch: fix Invocations across the
    /// Work's whole Execution chain.
    pub max_fix_invocations: u32,
    /// Consecutive equivalent failed validations before human action is
    /// required.
    pub equivalent_failure_limit: u32,
    /// Transport retries for a failed (no-effect) host action.
    pub transport_max_retries: u32,
    /// The persisted transport retry wait schedule in seconds, indexed
    /// by retry attempt; the last entry repeats when attempts exceed
    /// the list. `recovery.transport.backoff_seconds` in the recovery
    /// policy; rows written before the schedule was tracked decode to
    /// the documented default.
    #[serde(default = "default_transport_backoff_seconds")]
    pub transport_backoff_seconds: Vec<u64>,
    /// Unknown effect outcomes are reconciled for at most this long
    /// before the stage cannot proceed.
    pub effect_reconcile_seconds: u64,
    /// No material progress for this long raises Attention — a signal,
    /// never proof of termination.
    pub no_progress_seconds: u64,
    /// Work-wide automatic-execution ceiling from first dispatch,
    /// excluding recorded human-decision waiting.
    pub automatic_time_limit_seconds: u64,
    /// Bounded review spend per change request: the maximum number of
    /// armed review passes the deferred-arm gate may record for one
    /// `(repository, change_request)` pair, and the maximum number of
    /// automatic target-move reassessments (#893) the review lane may
    /// record for that same change. `recovery.max_review_arms_per_change`
    /// in the recovery policy; rows written before the bound existed
    /// decode to the documented default.
    #[serde(default = "default_max_review_arms_per_change")]
    pub max_review_arms_per_change: u32,
    /// Bounded `unavailable`-class re-issues of the invariant check:
    /// every `unavailable` check report consumes one durable, Work-wide
    /// retry under `recovery.unavailable_retries` in the recovery
    /// policy, and exhaustion pauses the lane for an operator decision
    /// rather than parking `waiting` forever. Rows written before the
    /// bound existed decode to the documented default.
    #[serde(default = "default_unavailable_retries")]
    pub unavailable_retries: u32,
    /// Bounded re-issue budget for one review-verdict publication
    /// obligation (#312, `docs/review-publication.md`): each failed or
    /// dead delivery vehicle the service pass replaces debits this
    /// count, and exhaustion leaves the row `pending` — queryable —
    /// with an `exhausted` decision recorded. Rows written before the
    /// bound existed decode to the documented default.
    #[serde(default = "default_max_review_publication_attempts")]
    pub max_review_publication_attempts: u32,
    /// Bounded wait for a target-branch revision observation after a
    /// Review dispatch refused `request.target_unobserved`. A fresh
    /// `branch_state` observation proceeds immediately; expiry pauses
    /// the Execution for an operator decision (`target_observation_timeout`).
    /// Rows written before the bound existed decode to the default.
    #[serde(default = "default_target_observation_wait_seconds")]
    pub target_observation_wait_seconds: u64,
}

fn default_transport_backoff_seconds() -> Vec<u64> {
    vec![10, 30, 90]
}

fn default_max_review_arms_per_change() -> u32 {
    8
}

fn default_unavailable_retries() -> u32 {
    3
}

fn default_max_review_publication_attempts() -> u32 {
    8
}

fn default_target_observation_wait_seconds() -> u64 {
    600
}

impl Default for WorkPolicy {
    fn default() -> Self {
        Self {
            max_fix_invocations: 3,
            equivalent_failure_limit: 2,
            transport_max_retries: 3,
            transport_backoff_seconds: default_transport_backoff_seconds(),
            effect_reconcile_seconds: 600,
            no_progress_seconds: 1800,
            automatic_time_limit_seconds: 4 * 3600,
            max_review_arms_per_change: default_max_review_arms_per_change(),
            unavailable_retries: default_unavailable_retries(),
            max_review_publication_attempts: default_max_review_publication_attempts(),
            target_observation_wait_seconds: default_target_observation_wait_seconds(),
        }
    }
}

/// The failure classes the recovery policy budgets. Each maps an
/// observed failure to the documented `recovery.*` budget key on the
/// Work's `WorkPolicy` recorded at acceptance; the class is fixed,
/// the configured limits are per-Work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureClass {
    /// A definite no-effect host transport failure — bounded retry
    /// with persisted backoff under `recovery.transport.*`.
    Transport,
    /// A lost response or unverified host effect — reconciled under
    /// `recovery.effect_reconcile_seconds`, never a retry.
    UnknownEffect,
    /// A failed required check or actionable review finding — bounded
    /// fix Invocations under `recovery.max_fix_invocations`.
    Repair,
    /// The same normalized failure signature recurring — bounded under
    /// `recovery.equivalent_failure_limit` (requirement identity +
    /// stable failure kind + sorted deduplicated normalized failure
    /// identity set, shared across required checks and bound
    /// verification; #914).
    EquivalentFailure,
    /// No material progress inside the window — `Attention` only under
    /// `recovery.no_progress_seconds`, never a stop or a retry.
    NoProgress,
    /// Cumulative automatic seconds reached the Work-wide ceiling —
    /// `recovery.automatic_time_limit_seconds`.
    AutomaticTime,
}

impl FailureClass {
    /// The `recovery.*` configuration key whose WorkPolicy budget this
    /// class consumes.
    pub fn budget_key(&self) -> &'static str {
        match self {
            Self::Transport => "recovery.transport.max_retries",
            Self::UnknownEffect => "recovery.effect_reconcile_seconds",
            Self::Repair => "recovery.max_fix_invocations",
            Self::EquivalentFailure => "recovery.equivalent_failure_limit",
            Self::NoProgress => "recovery.no_progress_seconds",
            Self::AutomaticTime => "recovery.automatic_time_limit_seconds",
        }
    }
}

/// The durable basis a material-progress commit was recorded under —
/// the recovery-policy progress definition. Closed vocabulary: a
/// stored value outside it is a corrupt signal, never progress.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MaterialProgressBasis {
    /// An accepted required artifact landed.
    AcceptedArtifact,
    /// A previously failing required check is valid and passing.
    CheckNowPassing,
    /// An unknown host effect reconciled to a verified result.
    UnknownEffectResolved,
}

impl MaterialProgressBasis {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::AcceptedArtifact => "accepted_artifact",
            Self::CheckNowPassing => "check_now_passing",
            Self::UnknownEffectResolved => "unknown_effect_resolved",
        }
    }

    /// Decode a stored basis value; anything outside the closed
    /// vocabulary is `None` — a corrupt signal, never progress.
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "accepted_artifact" => Some(Self::AcceptedArtifact),
            "check_now_passing" => Some(Self::CheckNowPassing),
            "unknown_effect_resolved" => Some(Self::UnknownEffectResolved),
            _ => None,
        }
    }
}

/// The Work's material-progress clock, derived from durable records:
/// `last_progress_at` is the committed timestamp of the last
/// material-progress record, or the latest dispatch when the Work has
/// no newer progress — a freshly admitted invocation measures its own
/// `no_progress_seconds` window from its admission, never from a
/// commit a survived recovery left behind (#748).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaterialProgress {
    pub work_id: WorkId,
    pub last_progress_at: i64,
    /// The recorded progress basis; `None` when `last_progress_at`
    /// anchors at a dispatch — the anchor is an admission commit, not
    /// a progress commit.
    pub basis: Option<MaterialProgressBasis>,
}

/// The derived progress signal: a readable clock, an absent clock, or
/// a corrupt record. `Unknown` is surfaced and never treated as
/// progress or as death.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MaterialProgressSignal {
    /// The durable records produce a readable clock.
    Reading(MaterialProgress),
    /// The Work never dispatched — no progress clock exists.
    NotStarted,
    /// The stored progress record is unreadable — a timestamp without
    /// its basis, or one preceding first dispatch.
    Unknown,
}

/// Durable Work-wide usage accounting. Survives restarts and successor
/// Executions; never decremented by progress.
///
/// Consumed automatic seconds are never materialized on this record:
/// the figure every ceiling gate reads is derived at read time from
/// `first_dispatch_unix_seconds` and `human_wait_seconds_total`
/// (`automatic_seconds_used` in `work`). The on-disk
/// `work_usage.automatic_seconds_used` column is a retired slot kept
/// for store-format compatibility; nothing reads or writes it (#817).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkUsage {
    pub work_id: WorkId,
    pub fix_invocations_used: u32,
    pub transport_retries_used: u32,
    /// Definite no-effect failures of advisory/review-delivery host
    /// effects (review-signal comments, status upserts, review-lane
    /// bookkeeping). Cumulative like the publication account, but it
    /// never gates `push_ref` publication: review-delivery delivery is
    /// bounded by the review obligation's own attempt ledger
    /// (`max_review_publication_attempts`). Absent on rows written
    /// before the field existed — those decode to 0.
    #[serde(default)]
    pub advisory_transport_retries_used: u32,
    /// Consecutive equivalent failed validations across validation
    /// paths (required checks and bound verification). A passing
    /// validation resets only the streak recorded by the same path: a
    /// required check turning passing clears a required-checks streak
    /// whose failing set names that check, and a bound verification
    /// resolving all-positive clears a bound-verification streak.
    /// Accepting a new produced artifact does not reset either (#914),
    /// so the same failure keeps accumulating across fix revisions. It
    /// never returns spent attempts.
    pub equivalent_failure_streak: u32,
    /// The normalized signature of the last counted failure.
    pub equivalent_signature: Option<String>,
    /// The first dispatch across the whole Execution chain; anchors the
    /// automatic-time accounting.
    pub first_dispatch_unix_seconds: Option<i64>,
    /// The latest invocation-request admission across the whole
    /// Execution chain; a dispatch commits a fresh attempt, so the
    /// no-progress clock re-anchors here — recovery and queue waits a
    /// survived Execution sat out are never measured as the new
    /// invocation's stall (#748). `None` on rows written before the
    /// record existed — the derivation then anchors exactly as it did
    /// before the field existed.
    #[serde(default)]
    pub last_dispatch_unix_seconds: Option<i64>,
    /// Wall clock of the last material-progress event.
    pub last_progress_unix_seconds: Option<i64>,
    /// The basis recorded with the last material-progress commit.
    /// `None` on rows written before basis tracking or carrying an
    /// undecodable value — the derivation surfaces either as a corrupt
    /// signal, never as progress.
    #[serde(default)]
    pub last_progress_basis: Option<MaterialProgressBasis>,
    /// Total recorded human-decision waiting, subtracted from elapsed
    /// wall time when computing automatic usage.
    pub human_wait_seconds_total: u64,
    /// The still-open human-decision wait's anchor — `Some(t)` while
    /// the Work holds no nonterminal Execution and no open arm could
    /// still mint one (#831). From `t` the Work can advance only on a
    /// human Command or a fresh external event, so the span is
    /// human-decision waiting: the derivation
    /// (`automatic_seconds_used`) charges it meanwhile, and it folds
    /// into `human_wait_seconds_total` when the next Execution is
    /// minted. `None` on rows written before the field existed — they
    /// read exactly as before.
    #[serde(default)]
    pub human_wait_open_since_unix_seconds: Option<i64>,
    /// `human_wait_seconds_total` (plus any still-open wait's span) at
    /// the instant `first_dispatch_unix_seconds` anchored (#831): the
    /// automatic window starts at first dispatch, so waiting recorded
    /// before it — a queued Work's execution-less wait folded on the
    /// next mint — is not subtracted from it. `None` on rows written
    /// before the field existed: pre-dispatch pause spans (#710) may
    /// already sit in `human_wait_seconds_total`, but the pre-dispatch
    /// share cannot be reconstructed for an already-dispatched row, so
    /// the baseline reads `0` and the pre-#831 derivation is preserved
    /// — no retroactive usage correction for existing Works.
    #[serde(default)]
    pub human_wait_seconds_at_first_dispatch: Option<u64>,
    /// The "last serviced" record for each recorded change on the Work
    /// — one entry per pair, updated in place on every service. The
    /// merge-detection and merge-scan passes order by it; keeping it
    /// here instead of the append-only observation log is what lets a
    /// pass run every poll tick without unbounded growth. `None`-empty
    /// on rows written before the record existed — a pair with no
    /// entry simply sorts least-recently-serviced.
    #[serde(default)]
    pub merge_check_services: Vec<MergeCheckService>,
    /// The "last serviced" record for each declared issue source on
    /// the Work — one entry per source, updated in place on every
    /// consumed read slot including a deduped or unavailable read. The
    /// source-refresh pass orders its queue by it; the bounded-cursor
    /// rationale is the same as `merge_check_services` (#809). Empty
    /// on rows written before the record existed — a source with no
    /// entry simply sorts least-recently-serviced.
    #[serde(default)]
    pub source_refresh_services: Vec<SourceRefreshService>,
    /// The "last serviced" record for each change a Work has ever
    /// polled — one entry per `(Work, change)`, updated in place on
    /// every consumed change-poll slot including a deduped, closed or
    /// unavailable read. The source-refresh pass orders its
    /// change-pair queue by it; the bounded-cursor rationale is the
    /// same as `merge_check_services` (#852). Empty on rows written
    /// before the record existed — a pair with no entry simply sorts
    /// least-recently-serviced.
    #[serde(default)]
    pub change_poll_services: Vec<ChangePollService>,
    /// The durable arrival position for poll targets the source-refresh
    /// scheduler has sighted — one entry per target awaiting its first
    /// service, removed when the service cursor is stamped. A newly
    /// added target joins the queue at its arrival position instead of
    /// jumping ahead of every serviced target every pass, so continuous
    /// target additions cannot permanently block existing targets
    /// (#852). Service cursors remain the authoritative position once a
    /// target is serviced; this record only supplies the never-serviced
    /// tie that would otherwise all be `i64::MIN`.
    #[serde(default)]
    pub poll_enqueues: Vec<PollEnqueue>,
}

/// The durable "last serviced" record for one change on a Work: when
/// the merge-detection or merge-scan pass last serviced the pair and
/// the sequence position it consumed. A consumed detection read and a
/// consumed merge scan record the same position, so one shared
/// least-recently-serviced ordering rotates the deferred tail.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MergeCheckService {
    /// The change the service covered.
    pub change: ChangeRequestRef,
    /// The revision the service bound — the pull-reported head, the
    /// recorded merge head, or the last recorded head when the read
    /// failed or reported an unusable revision. A serviced pair always
    /// binds a truthful head.
    pub head: CommitRevision,
    /// Wall clock of the servicing pass — the coarse half of the
    /// least-recently-serviced key.
    pub observed_unix_seconds: i64,
    /// The sequence position the service consumed — the fine half of
    /// the key, so services inside one second still order instead of
    /// freezing on a constant leading set.
    pub serviced_seq: EventSequence,
}

/// The durable "last serviced" record for one declared issue source on
/// a Work: when the source-refresh pass last consumed a read slot for
/// it and the sequence position the service consumed. Unlike the
/// `Issue` observation — which a deduped read never appends — the
/// service stamps on every consumed slot, so a stable source cannot
/// hold the head of the queue and starve the deferred tail (#809).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceRefreshService {
    /// The declared source the service covered.
    pub issue: IssueRef,
    /// Wall clock of the servicing pass — the coarse half of the
    /// least-recently-serviced key.
    pub observed_unix_seconds: i64,
    /// The sequence position the service consumed — the fine half of
    /// the key, so services inside one second still order instead of
    /// freezing on a constant leading set.
    pub serviced_seq: EventSequence,
}

/// The durable "last serviced" record for one `(Work, change)` pair on
/// a Work: when the source-refresh pass last consumed a change-poll
/// slot for it and the sequence position the service consumed. A
/// deduped, closed or unavailable poll appends no observation, so the
/// service stamps on every consumed slot and the change-pair queue
/// rotates instead of pinning the same leading set (#852).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangePollService {
    /// The change the poll covered.
    pub change: ChangeRequestRef,
    /// Wall clock of the polling pass — the coarse half of the
    /// least-recently-serviced key.
    pub observed_unix_seconds: i64,
    /// The sequence position the poll consumed — the fine half of the
    /// key, so polls inside one second still order instead of
    /// freezing on a constant leading set.
    pub serviced_seq: EventSequence,
}

/// One poll target a Work participates in: a declared issue source,
/// a `(Work, change)` head poll, or the change's merge-check service.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PollTarget {
    Issue(IssueRef),
    ChangePoll(ChangeRequestRef),
    MergeCheck(ChangeRequestRef),
}

/// The durable arrival position of a never-serviced poll target:
/// first sighting pass wall clock and the shared poll-service sequence
/// that orders arrivals inside one second.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PollEnqueue {
    pub target: PollTarget,
    pub observed_unix_seconds: i64,
    pub enqueued_seq: EventSequence,
}

impl WorkUsage {
    /// The pair's least-recently-serviced key
    /// `(observed, serviced_seq)`, or `None` when the pair has never
    /// been serviced. `None` sorts before every recorded service.
    pub fn merge_check_position(&self, change: &ChangeRequestRef) -> Option<(i64, EventSequence)> {
        self.merge_check_services
            .iter()
            .find(|s| s.change == *change)
            .map(|s| (s.observed_unix_seconds, s.serviced_seq))
    }

    /// Record one merge-check service for the pair, replacing any
    /// earlier record — the record is a position, not history.
    pub fn record_merge_check_service(
        &mut self,
        change: &ChangeRequestRef,
        head: &CommitRevision,
        observed_unix_seconds: i64,
        serviced_seq: EventSequence,
    ) {
        match self
            .merge_check_services
            .iter_mut()
            .find(|s| s.change == *change)
        {
            Some(service) => {
                service.head = head.clone();
                service.observed_unix_seconds = observed_unix_seconds;
                service.serviced_seq = serviced_seq;
            }
            None => self.merge_check_services.push(MergeCheckService {
                change: change.clone(),
                head: head.clone(),
                observed_unix_seconds,
                serviced_seq,
            }),
        }
    }

    /// The source's least-recently-serviced key
    /// `(observed, serviced_seq)`, or `None` when the source has never
    /// been serviced. `None` sorts before every recorded service.
    pub fn source_refresh_position(&self, issue: &IssueRef) -> Option<(i64, EventSequence)> {
        self.source_refresh_services
            .iter()
            .find(|s| s.issue == *issue)
            .map(|s| (s.observed_unix_seconds, s.serviced_seq))
    }

    /// Record one source-refresh service for the source, replacing any
    /// earlier record — the record is a position, not history.
    pub fn record_source_refresh_service(
        &mut self,
        issue: &IssueRef,
        observed_unix_seconds: i64,
        serviced_seq: EventSequence,
    ) {
        match self
            .source_refresh_services
            .iter_mut()
            .find(|s| s.issue == *issue)
        {
            Some(service) => {
                service.observed_unix_seconds = observed_unix_seconds;
                service.serviced_seq = serviced_seq;
            }
            None => self.source_refresh_services.push(SourceRefreshService {
                issue: issue.clone(),
                observed_unix_seconds,
                serviced_seq,
            }),
        }
    }

    /// The target's effective least-recently-serviced position: its
    /// service cursor when serviced, else its durable arrival position
    /// when first sighted, else `None` (sorts first).
    pub fn poll_position(&self, target: &PollTarget) -> Option<(i64, EventSequence)> {
        let serviced = match target {
            PollTarget::Issue(issue) => self.source_refresh_position(issue),
            PollTarget::ChangePoll(change) => self.change_poll_position(change),
            PollTarget::MergeCheck(change) => self.merge_check_position(change),
        };
        serviced.or_else(|| self.poll_enqueue_position(target))
    }

    /// The target's arrival position, or `None` when it has not been
    /// sighted yet.
    pub fn poll_enqueue_position(&self, target: &PollTarget) -> Option<(i64, EventSequence)> {
        self.poll_enqueues
            .iter()
            .find(|e| e.target == *target)
            .map(|e| (e.observed_unix_seconds, e.enqueued_seq))
    }

    /// Record one target's arrival position, preserving an existing
    /// record — arrival is immutable.
    pub fn record_poll_enqueue(
        &mut self,
        target: PollTarget,
        observed_unix_seconds: i64,
        enqueued_seq: EventSequence,
    ) {
        if self.poll_enqueues.iter().any(|e| e.target == target) {
            return;
        }
        self.poll_enqueues.push(PollEnqueue {
            target,
            observed_unix_seconds,
            enqueued_seq,
        });
    }

    /// Drop a target's arrival position once its service cursor lands —
    /// the service cursor is then the authoritative ordering key.
    pub fn clear_poll_enqueue(&mut self, target: &PollTarget) {
        self.poll_enqueues.retain(|e| e.target != *target);
    }

    /// The change pair's least-recently-serviced key
    /// `(observed, serviced_seq)`, or `None` when the pair has never
    /// been polled. `None` sorts before every recorded service.
    pub fn change_poll_position(&self, change: &ChangeRequestRef) -> Option<(i64, EventSequence)> {
        self.change_poll_services
            .iter()
            .find(|s| s.change == *change)
            .map(|s| (s.observed_unix_seconds, s.serviced_seq))
    }

    /// Record one change-poll service for the pair, replacing any
    /// earlier record — the record is a position, not history.
    pub fn record_change_poll_service(
        &mut self,
        change: &ChangeRequestRef,
        observed_unix_seconds: i64,
        serviced_seq: EventSequence,
    ) {
        match self
            .change_poll_services
            .iter_mut()
            .find(|s| s.change == *change)
        {
            Some(service) => {
                service.observed_unix_seconds = observed_unix_seconds;
                service.serviced_seq = serviced_seq;
            }
            None => self.change_poll_services.push(ChangePollService {
                change: change.clone(),
                observed_unix_seconds,
                serviced_seq,
            }),
        }
    }

    pub fn new(work_id: &WorkId) -> Self {
        Self {
            work_id: work_id.clone(),
            fix_invocations_used: 0,
            transport_retries_used: 0,
            advisory_transport_retries_used: 0,
            equivalent_failure_streak: 0,
            equivalent_signature: None,
            first_dispatch_unix_seconds: None,
            last_dispatch_unix_seconds: None,
            last_progress_unix_seconds: None,
            last_progress_basis: None,
            human_wait_seconds_total: 0,
            human_wait_open_since_unix_seconds: None,
            human_wait_seconds_at_first_dispatch: None,
            merge_check_services: Vec::new(),
            source_refresh_services: Vec::new(),
            change_poll_services: Vec::new(),
            poll_enqueues: Vec::new(),
        }
    }
}

/// A typed repair prerequisite recorded when an Execution holds for a
/// repairable condition. `resume` rechecks checkable prerequisites
/// against store state newer than the pause; a prerequisite that is not
/// satisfied keeps the Execution held.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RepairPrerequisite {
    /// A fresh authoritative source read matching the approved spec
    /// must exist after the pause.
    SourceRead,
    /// A capability report authorizing this capability must exist.
    Capability {
        capability: crate::identity::HostCapability,
    },
    /// A valid artifact fact for this name must exist.
    Artifact { name: String },
    /// The host must report an effect resolution for this intent.
    EffectResolution { action_id: String },
    /// The pause itself is the human decision; any resume Command
    /// satisfies it.
    OperatorDecision,
    /// The pause already authorized its own continuation — the
    /// scheduled `requeue` intent fires without an operator Command;
    /// a `resume` Command fires it early (#713).
    AutomaticRequeue,
    /// A new approved spec revision is required; `resume` alone can
    /// never satisfy it.
    SpecReapproval,
}

/// Evidence lanes declared by the spec snapshot. A disabled lane is an
/// explicit policy fact and never counts as positive evidence; an
/// enabled lane needs its exact evidence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LanePolicy {
    pub invariant_check: bool,
    pub code_review: bool,
}

impl Default for LanePolicy {
    fn default() -> Self {
        Self {
            invariant_check: true,
            code_review: true,
        }
    }
}

/// One approved invariant — a bare id, or an id carrying a declared
/// proof binding (`docs/evidence-gates.md`, #602). The untagged member
/// keeps a bare id serializing to the same string a pre-proof set
/// recorded, so a set without bindings keeps its wire digest. This is a
/// durable domain type (`SpecInvariantSet` carries it) that the
/// `worker_v2` wire module re-exports — never the reverse.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum InvariantItem {
    /// A free-text invariant: only a checker verdict can prove it.
    Id(String),
    /// An invariant id plus its declared proof binding.
    Bound(InvariantItemBody),
}

/// An invariant id carrying the proof it declared.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InvariantItemBody {
    pub id: String,
    pub proof: InvariantProof,
}

/// The proof an invariant item declares. `mechanical` names the
/// verification requirements (`verification_argv[N]`) whose bound
/// `pass` records on the assessed artifact prove the item directly —
/// every named requirement must carry one, and an empty list proves
/// nothing. A declared-but-unsatisfied binding leaves the item
/// machine-owned: a member claim for it is rejected coverage, and
/// the unresolved requirement is lifecycle-classified instead of
/// driving the checker — live evidence holds the lane's mints,
/// exhausted or missing verification paths settle a named
/// nonpositive disposition, never a model fallback (#602 Stage B).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InvariantProof {
    pub mechanical: Vec<String>,
}

impl InvariantItem {
    /// The invariant id either member form carries.
    pub fn id(&self) -> &str {
        match self {
            Self::Id(id) => id,
            Self::Bound(body) => &body.id,
        }
    }

    /// The declared proof binding, when the item carries one.
    pub fn proof(&self) -> Option<&InvariantProof> {
        match self {
            Self::Id(_) => None,
            Self::Bound(body) => Some(&body.proof),
        }
    }
}

/// The effective items an unapproved invariant set declares: every
/// `proof:`-bound item degrades to the plain semantic id it names. An
/// unstamped spec predates machine-verdict authority, so request mint,
/// collection classification, and report binding all judge this one
/// contract — a live-config retrofit can never mint a machine verdict
/// for a spec that never approved one (#602, M03/D14).
pub fn semantic_only_items(items: &[InvariantItem]) -> Vec<InvariantItem> {
    items
        .iter()
        .map(|item| match item {
            InvariantItem::Bound(body) => InvariantItem::Id(body.id.clone()),
            item => item.clone(),
        })
        .collect()
}

impl From<String> for InvariantItem {
    fn from(id: String) -> Self {
        Self::Id(id)
    }
}

impl From<&str> for InvariantItem {
    fn from(id: &str) -> Self {
        Self::Id(id.into())
    }
}

/// The approved invariant set a spec snapshot stamps (#602): the
/// `(id, revision)` pair plus the canonical-body digest every request
/// and assessment binds, and the declared items the gate resolves.
/// Stamped once at admission — a changed set is a new spec revision,
/// never an edit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpecInvariantSet {
    pub id: String,
    pub revision: u64,
    /// `InvariantSetBody::wire_digest()` of the stamped items — the
    /// same digest a request's `invariant_set` ref carries.
    pub digest: String,
    pub items: Vec<InvariantItem>,
}

/// The immutable spec snapshot payload. Source snapshots carry the
/// authoritative `source_revision`/`content_digest` read the boundary
/// resolver performed before submission; they are compared against
/// fresh host observations, never assumed current.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpecPayload {
    pub intent: String,
    pub sources: Vec<crate::identity::SourceSnapshot>,
    pub constraints: Vec<String>,
    /// Human-configured verification commands for the work's change.
    pub verification_argv: Vec<Vec<String>>,
    /// The approved spec's declared writable output areas for
    /// verification (#672): normalized relative in-tree paths each
    /// command's sandbox binds a fresh supervisor-created directory
    /// over, so a build/test argv can write `dist`-style outputs while
    /// tracked inputs stay read-only. `None` for every spec recorded
    /// before the declaration existed — the recorded read-only
    /// behavior applies and the payload re-serializes to the bytes its
    /// digest was taken over.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification_writable_paths: Option<Vec<String>>,
    /// Named host checks that must conclude `success` on the current
    /// target before completion.
    pub required_checks: Vec<String>,
    pub lanes: LanePolicy,
    /// The approval-bound invariant set (#602) — `None` for every spec
    /// recorded before proof bindings existed and whenever the
    /// installation declares no set; the lane falls back to the legacy
    /// checker path either way.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invariant_set: Option<SpecInvariantSet>,
}

/// The `verification_argv[N]` slot index a mechanical-proof
/// requirement names — the same canonical string the
/// handoff/remote-verify paths mint per declared argv slot
/// (`format!("verification_argv[{i}]")` over a `usize`). Fail-closed:
/// a requirement that cannot equal a minted string — leading zeros, a
/// sign, padding, or one that overflows `usize` — can never satisfy an
/// item's proof, so it parses to `None`.
pub fn verification_requirement_index(value: &str) -> Option<usize> {
    let digits = value
        .strip_prefix("verification_argv[")?
        .strip_suffix(']')?;
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    // `usize`'s `Display` never renders leading zeros, so
    // `verification_argv[00]` can never match the minted
    // `verification_argv[0]` the requirement compares verbatim.
    if digits.len() > 1 && digits.starts_with('0') {
        return None;
    }
    digits.parse().ok()
}

/// The declared `verification_writable_paths` bound (#672): a finite
/// declaration — eight output areas per spec and 512 bytes per path
/// keep the sealed task inside the command envelope bound.
pub const MAX_VERIFICATION_WRITABLE_PATHS: usize = 8;
/// Per-path byte bound for a `verification_writable_paths` element.
pub const MAX_VERIFICATION_WRITABLE_PATH_BYTES: usize = 512;

/// Validate one `verification_writable_paths` element and return its
/// normalized form (#672): a relative in-tree path with no `.`/`..`
/// components, no duplicate or leading/trailing separators, no NUL,
/// and no `.git` component — Git metadata is never a writable output
/// area. Validation is grammar-only; collision against the produced
/// commit's tracked tree runs at verify-plan time where the tree is
/// the authority. Fail-closed: anything outside the normalized shape
/// is a refusal, never a rewrite.
pub fn validate_verification_writable_path(value: &str) -> Result<String, String> {
    if value.is_empty() {
        return Err("verification writable path is empty".into());
    }
    if value.len() > MAX_VERIFICATION_WRITABLE_PATH_BYTES {
        return Err(format!(
            "verification writable path exceeds {MAX_VERIFICATION_WRITABLE_PATH_BYTES} bytes"
        ));
    }
    if value.contains('\0') {
        return Err("verification writable path contains NUL".into());
    }
    if value.starts_with('/') {
        return Err(format!(
            "verification writable path {value:?} is absolute — only relative in-tree paths are allowed"
        ));
    }
    if value.ends_with('/') {
        return Err(format!(
            "verification writable path {value:?} is not normalized (trailing separator)"
        ));
    }
    let mut components = Vec::new();
    for component in value.split('/') {
        match component {
            "" => {
                return Err(format!(
                    "verification writable path {value:?} is not normalized (empty component)"
                ));
            }
            "." | ".." => {
                return Err(format!(
                    "verification writable path {value:?} is not normalized ({component:?} component)"
                ));
            }
            ".git" => {
                return Err(format!(
                    "verification writable path {value:?} names Git metadata"
                ));
            }
            c => components.push(c),
        }
    }
    Ok(components.join("/"))
}

/// Validate a whole declared `verification_writable_paths` set
/// (#672): the count bound plus per-element grammar, duplicates, and
/// ancestor/descendant nesting — two output areas where one contains
/// the other would let a command's writes reach another mount's
/// backing directory shape.
pub fn validate_verification_writable_paths(declared: &[String]) -> Result<Vec<String>, String> {
    if declared.len() > MAX_VERIFICATION_WRITABLE_PATHS {
        return Err(format!(
            "verification writable paths exceed the {MAX_VERIFICATION_WRITABLE_PATHS}-entry bound"
        ));
    }
    let mut normalized: Vec<String> = Vec::with_capacity(declared.len());
    for value in declared {
        let path = validate_verification_writable_path(value)?;
        for existing in &normalized {
            if *existing == path {
                return Err(format!(
                    "verification writable path {value:?} duplicates a declared entry"
                ));
            }
            if path.starts_with(&format!("{existing}/"))
                || existing.starts_with(&format!("{path}/"))
            {
                return Err(format!(
                    "verification writable path {value:?} nests with declared entry {existing:?}"
                ));
            }
        }
        normalized.push(path);
    }
    Ok(normalized)
}

/// One installation-owned dependency mount declaration (#672): the
/// provisioned subtree under `source_root` keyed by the workspace's
/// `key_file` content digest binds read-only at `tree_path` inside
/// the workspace — `node_modules` as a read-only dependency input,
/// never a writable output. The grammar is toolchain-agnostic;
/// nothing here knows a package manager. Both configuration faces —
/// the coordinator's installation record and a remote endpoint's
/// `verification.dependency_mounts` — resolve to this one type so a
/// declaration can never mean different permissions by placement.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DependencyMountDecl {
    /// Normalized relative in-tree destination.
    pub tree_path: String,
    /// Normalized relative in-tree file whose sha256 selects the
    /// provisioned subtree.
    pub key_file: String,
    /// Installation-owned provisioning root: the resolved source is
    /// `<source_root>/<sha256(key bytes)>/<tree_path>`.
    pub source_root: std::path::PathBuf,
}

/// A stored spec snapshot.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpecSnapshot {
    pub work_id: WorkId,
    pub revision: SpecRevision,
    pub payload: SpecPayload,
    /// SHA-256 over the canonical payload bytes.
    pub digest: String,
    pub approved_by: Actor,
    pub recorded_seq: EventSequence,
}

/// Where a Work's change came from. `Lane` Work was submitted through
/// `submit`/`decide_submit` and produces host writes through recorded
/// intents. `Adopted` Work was created by the review-arm gate for a
/// change the lane did not open; it exists to carry review-round
/// evidence and write-capable stage effects refuse under it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkProvenance {
    Lane,
    Adopted,
}

/// A durable operator terminal intent for the Work itself. Recorded on
/// the Work row so a later-created Execution can never infer the Work
/// back to a live state; `cancel` writes `cancelled`, and no automatic
/// reconciler path may reopen the Work without an explicit operator
/// recovery command.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkTerminalIntent {
    Cancelled,
}

impl WorkTerminalIntent {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Cancelled => "cancelled",
        }
    }
}

/// The immutable adoption record for a Work that converges an
/// already-open change request (#382): recorded at acceptance from the
/// `adopt` Command, never derived from remote evidence — the binding is
/// the coordinator-authorized provenance the open-request intent is
/// for an ordinary Work. `head`/`base` freeze the admission anchor; the
/// live head is always the latest `ChangeHead` observation on `change`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangeBinding {
    /// The durable identity of the adopted change request.
    pub change: crate::identity::ChangeRequestRef,
    /// The branch the change request draws its head from; the writer
    /// reservation and republish target (`work/<id>` is never used).
    pub source_branch: String,
    /// The branch the change request targets.
    pub target_branch: String,
    /// The exact head bound at admission — provenance: externally
    /// produced, operator-bound. The current head lives in `ChangeHead`
    /// observations; this field is only the immutable admission anchor.
    pub head: CommitRevision,
    /// The recorded fork point the review/fix diff compares against.
    pub base: CommitRevision,
    /// Who authorized the adoption.
    pub adopted_by: Actor,
    /// The acceptance sequence the binding was recorded at.
    pub adopted_seq: EventSequence,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Work {
    pub id: WorkId,
    /// Optimistic-concurrency version; precondition for Commands.
    pub version: u64,
    /// The immutable host binding recorded at acceptance.
    pub binding: HostBinding,
    /// The current spec revision. Work only runs on `spec ==
    /// approved_spec`.
    pub spec: SpecRevision,
    /// The last explicitly approved spec revision.
    pub approved_spec: SpecRevision,
    pub source_gate: SourceGate,
    /// The recovery policy recorded at acceptance; fixed against
    /// successors and config drift except the recorded `extend-budget`
    /// widening of `automatic_time_limit_seconds` (#709), the
    /// `extend-fix-budget` widening of `max_fix_invocations` (#769),
    /// and the `extend-transport-budget` widening of
    /// `transport_max_retries` (#579/#911).
    pub policy: WorkPolicy,
    /// Whether this Work produces lane changes or carries an adopted
    /// (unowned) change for review evidence. Rows written before
    /// provenance was tracked decode to `lane`.
    #[serde(default = "default_provenance")]
    pub provenance: WorkProvenance,
    pub created_seq: EventSequence,
    /// Set when the Work was admitted by `adopt` rather than `submit`:
    /// the immutable binding to the already-open change request this
    /// Work converges. `None` for every submitted Work — the field is
    /// absent from pre-v23 rows and decodes as `None`.
    #[serde(default)]
    pub change_binding: Option<Box<ChangeBinding>>,
    /// Durable operator terminal intent (`cancel` writes `cancelled`).
    /// Absent from pre-v46 rows and decodes as `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_intent: Option<WorkTerminalIntent>,
    /// The committed sequence of the Command that recorded
    /// `terminal_intent` — the Work's `work_terminal` Attention boundary.
    /// Absent from pre-v46 rows and decodes as `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_intent_seq: Option<EventSequence>,
}

/// The `artifact_id` prefix every adopted-head provenance row carries
/// (`adopted/<work_id>/<produced>`). The namespace can never collide
/// with a real handoff id — `<invocation_id>/<kind>` names a recorded
/// Invocation — so callers branch on the prefix to pick the
/// provenance table and the fetch source.
pub const ADOPTED_ARTIFACT_PREFIX: &str = "adopted/";

/// The work id an `adopted/<work_id>/<produced>` artifact identity
/// names. Fail-closed: the prefix must be exact and the id must carry
/// exactly two more `/`-separated segments — a bare `adopted/` prefix
/// or a differently shaped id parses to `None` (#664).
pub fn adopted_artifact_work_id(artifact_id: &str) -> Option<&str> {
    let rest = artifact_id.strip_prefix(ADOPTED_ARTIFACT_PREFIX)?;
    let (work_id, produced) = rest.split_once('/')?;
    if work_id.is_empty() || produced.is_empty() || produced.contains('/') {
        return None;
    }
    Some(work_id)
}

/// The coordinator-recorded provenance row for one adopted head (#382).
/// An adopted change's head is produced outside the store's handoff
/// pipeline, so review/fix dispatch binds this record instead of an
/// `ArtifactHandoff`: same shape (base/produced/manifest digest), minted
/// once per observed head inside the dispatch transaction, and carrying
/// the coordinator-derived manifest digest of `base..produced`.
/// `artifact_id` is `adopted/<work_id>/<produced>` — it can never
/// collide with a real handoff id. Since #664 the row is also the
/// durable verification subject: `verification_results` and
/// `verification_runs` may name it, and `verification_placement` is the
/// same immutable pin the handoff row carries — bound once by the
/// first verification pass, never repointed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdoptedArtifact {
    pub artifact_id: String,
    pub work_id: WorkId,
    /// The commit object the review/fix pin binds — the observed change
    /// head. Bare object id like `ArtifactHandoff::produced`, not a
    /// repository-qualified revision: every adopted row lives in the
    /// Work's bound repository.
    pub produced: String,
    /// The recorded fork point object the diff compares against.
    pub base: String,
    /// The verification placement pinned on the first verification
    /// pass (#664) — the durable record every later drive answers to.
    /// `None` on rows minted before the pin existed.
    #[serde(default)]
    pub verification_placement: Option<VerificationPlacement>,
    /// Coordinator-derived manifest digest over `base..produced` in the
    /// bound repository — the wire's binding to the reviewed artifact.
    pub manifest_digest: String,
    /// The durable sequence the row was recorded at.
    pub recorded_seq: EventSequence,
}

fn default_provenance() -> WorkProvenance {
    WorkProvenance::Lane
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Execution {
    pub id: ExecutionId,
    pub work_id: WorkId,
    /// Position within the Work's execution chain (E1 = 0).
    pub ordinal: u32,
    pub state: ExecutionState,
    pub waiting_reason: Option<WaitingReason>,
    /// For `stopping`/`uncertain`: what to do once the writer is proven
    /// stopped or prevented.
    pub desired_action: Option<DesiredAction>,
    /// The typed cause recorded with a `fail` stop intent (#816): the
    /// reason the stop was requested — `automatic_time_exhausted`,
    /// `runtime_budget_exhausted` — carried through settlement so the
    /// terminal code names the cause separately from the writer-stop
    /// mechanism that proved it safe. Consumed when the intent settles.
    /// `None` on rows written before the field existed and on intents
    /// recorded without a named cause: their settle keeps the `stopped`
    /// code rather than inventing a provenance.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_cause: Option<String>,
    /// Failure/cancellation detail recorded at the terminal transition.
    pub terminal_code: Option<String>,
    /// Why a `paused` Execution stopped, and how it may continue.
    pub pause_reason: Option<String>,
    /// Typed repair prerequisites a `paused`-for-repair Execution must
    /// satisfy before readmission.
    pub repair_prerequisites: Vec<RepairPrerequisite>,
    /// The evidence-backed assessment recorded at a terminal transition.
    pub outcome: Option<crate::observation::Outcome>,
    /// Queue order is the committed sequence, not wall-clock time.
    pub enqueued_seq: EventSequence,
    pub allowed_effects: AllowedEffects,
    pub input: InvocationInput,
    pub budget: ExecutionBudget,
    pub invocations_used: u32,
    pub review_rounds_used: u32,
    /// Set at first dispatch; the runtime limit anchors here.
    pub started_seq: Option<EventSequence>,
    pub started_unix_seconds: Option<i64>,
    /// Bounded artifact recovery bookkeeping while waiting(artifact_recovery).
    pub recovery_attempts_used: u32,
    pub recovery_deadline_unix_seconds: Option<i64>,
    /// Set when entering `uncertain`; Attention uses continuous duration.
    pub uncertain_since_unix_seconds: Option<i64>,
    /// Set when entering `paused`; elapsed time here counts as
    /// human-decision waiting, not automatic usage.
    pub paused_since_unix_seconds: Option<i64>,
    /// Completed pause spans folded in as each `paused` exit clears
    /// `paused_since_unix_seconds`. Durable so the runtime bound's
    /// pause exclusion survives restarts; rows and records written
    /// before the field existed decode to zero (#710). Only spans
    /// closed after `started` anchors belong to the exclusion — spans
    /// folded before first dispatch are queue-side waits, and the
    /// first-dispatch anchor resets this ledger to zero.
    #[serde(default)]
    pub paused_seconds_total: u64,
    /// The role the next admitted Invocation runs as. `None` means
    /// `Coding`; a judgment containing `fix` dispositions sets `Fix` so
    /// the bounded fix account is charged on the next dispatch.
    pub next_role: Option<InvocationRole>,
    /// The operator instruction a `resume --note` recorded (#704):
    /// one-shot — the next Coding/Fix request mint moves it onto the
    /// durable request row and clears it here in the same commit; a
    /// resume without `--note` writes `None`, never a stale note.
    /// `None` reserializes without the member so rows written before
    /// the field existed stay byte-identical.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_note: Option<String>,
    /// The Waiting lane reason a source-gate repair pause interrupted
    /// (#892): the pause holds dispatch/publication dependent on the
    /// source but must preserve the produced lane's pending
    /// verification/publication obligation. On requeue, admission
    /// restores `waiting` with this reason instead of minting a default
    /// Coding successor; a concrete role continuation supersedes and
    /// clears it. `None` for every other pause/queued transition so
    /// rows written before the field existed stay byte-identical.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paused_waiting_reason: Option<WaitingReason>,
}

/// Which budget bound a next Invocation would exceed. Exhaustion is a
/// terminal decision for the current Execution, recorded as its
/// `terminal_code`, never a caller-visible rejection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BudgetLimit {
    Invocations,
    ReviewRounds,
    /// The active-runtime deadline, `started + runtime_limit_seconds`
    /// plus durably excluded pause time.
    Runtime,
}

impl BudgetLimit {
    pub fn terminal_code(&self) -> &'static str {
        match self {
            Self::Invocations => "invocation_budget_exhausted",
            Self::ReviewRounds => "review_budget_exhausted",
            Self::Runtime => "runtime_budget_exhausted",
        }
    }

    pub fn detail(&self) -> String {
        match self {
            Self::Invocations => "invocation budget exhausted".into(),
            Self::ReviewRounds => "review round budget exhausted".into(),
            Self::Runtime => "runtime budget exhausted".into(),
        }
    }
}

/// A recorded u64 seconds bound clamped into the i64 wall-clock domain
/// the deadline arithmetic works in (#709).
pub(crate) fn bounded_seconds(seconds: u64) -> i64 {
    seconds.min(i64::MAX as u64) as i64
}

impl Execution {
    /// The wall-clock instant the active-runtime bound fires under the
    /// pause accounting currently recorded: `started + runtime_limit`
    /// shifted by `paused_seconds_total` plus the span still open at
    /// `paused_since_unix_seconds`. While a pause stays open the instant
    /// slides forward with `now`. The durable request body, the executor
    /// binding deadline, and the supervision record all derive from this
    /// same active-time bound `over_runtime` enforces — a pause that
    /// spanned the old wall instant must not strand a resumed Execution
    /// at dispatch (#710). `None` while first dispatch has not anchored
    /// `started`. The terms summed here — the recorded per-Execution
    /// `runtime_limit_seconds` and `paused_seconds_total` — are u64 and
    /// can exceed the i64 instant domain, so each is clamped before the
    /// saturating sum: a bound past i64::MAX reads as "far future",
    /// never a wrapped or panicking deadline. The Work-wide ceiling
    /// `extend-budget` widens (#709) is a different field —
    /// `Work.policy.automatic_time_limit_seconds` — clamped where the
    /// supervision projection derives it.
    pub fn runtime_deadline_unix_seconds(&self, now_unix_seconds: i64) -> Option<i64> {
        self.started_unix_seconds.map(|s| {
            s.saturating_add(bounded_seconds(self.budget.runtime_limit_seconds))
                .saturating_add(bounded_seconds(self.paused_seconds_total))
                .saturating_add(
                    self.paused_since_unix_seconds
                        .map_or(0, |p| (now_unix_seconds - p).max(0)),
                )
        })
    }

    /// The budget bound the next Invocation for `role` would exceed, if any.
    /// Checked before any counter increment or request emission, so
    /// `invocations_used`/`review_rounds_used` can never grow past their
    /// documented bounds.
    pub fn budget_exhaustion(&self, role: &InvocationRole) -> Option<BudgetLimit> {
        if self.invocations_used >= self.budget.max_invocations {
            return Some(BudgetLimit::Invocations);
        }
        if matches!(role, InvocationRole::Review)
            && self.review_rounds_used >= self.budget.max_review_rounds
        {
            return Some(BudgetLimit::ReviewRounds);
        }
        None
    }

    /// Whether the active-runtime deadline has passed. The budget
    /// anchors at first dispatch; wall time spent `paused` — every
    /// completed span in `paused_seconds_total` plus the span still
    /// open at `paused_since_unix_seconds` — is human-decision waiting
    /// and never consumes the bound (#710). A `paused` row carrying no
    /// `paused_since` subtracts nothing.
    pub fn over_runtime(&self, now_unix_seconds: i64) -> bool {
        self.runtime_deadline_unix_seconds(now_unix_seconds)
            .is_some_and(|deadline| now_unix_seconds > deadline)
    }

    /// Whether the bound can still grant a dispatch: the derived
    /// deadline is at or behind `now` — the same instant
    /// `build_request_body` refuses (`deadline <= now`, zero
    /// `max_runtime_seconds`). This is a different question than
    /// `over_runtime`: a live worker owns the bound through the
    /// deadline instant, so the sweep keeps the strict `>`; but a
    /// `queued`/`paused` row that has *reached* the bound can never
    /// launch again, and requeueing one wedges it — admit mints a
    /// request the builder refuses, the refusal re-parks the row, and
    /// the next resume repeats (#710). The requeue and admission
    /// seams read this spent predicate so a bound with nothing left
    /// to grant settles `runtime_budget_exhausted` instead.
    pub fn runtime_spent(&self, now_unix_seconds: i64) -> bool {
        self.runtime_deadline_unix_seconds(now_unix_seconds)
            .is_some_and(|deadline| deadline <= now_unix_seconds)
    }

    /// Close the open pause span: fold `now - paused_since` into the
    /// durable `paused_seconds_total` and clear `paused_since`. Called
    /// by every `paused` → `queued` exit so the exclusion survives
    /// restarts and repeat pause/resume cycles accumulate.
    pub fn close_pause_span(&mut self, now_unix_seconds: i64) {
        if let Some(paused_since) = self.paused_since_unix_seconds.take() {
            self.paused_seconds_total = self
                .paused_seconds_total
                .saturating_add((now_unix_seconds - paused_since).max(0) as u64);
        }
    }

    /// Whether this Execution may receive a new Invocation request for
    /// `role`. `queued` is deliberate: admission is the `queued → ready`
    /// request-creation point this predicate gates. `paused`/`stopping`
    /// require a Command to requeue first, and `uncertain` is excluded: a
    /// new writer is never granted while the previous one is unproven.
    pub fn accepts_invocation(&self, role: &InvocationRole) -> bool {
        matches!(
            self.state,
            ExecutionState::Queued
                | ExecutionState::Ready
                | ExecutionState::Running
                | ExecutionState::Waiting
        ) && self.budget_exhaustion(role).is_none()
    }

    /// Whether this Execution is the `kind: review_arm` successor vehicle
    /// minted for an armed review obligation (#894, #912). Such a successor
    /// owes review of the arm's current observed target head, never the
    /// Work-wide predecessor handoff's older produced commit.
    pub fn is_review_arm_successor(&self) -> bool {
        self.input.input.get("kind").and_then(|k| k.as_str()) == Some("review_arm")
    }
}

/// A single worker-process start within an Execution.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Invocation {
    pub id: InvocationId,
    pub request_id: String,
    pub execution_id: ExecutionId,
    pub role: InvocationRole,
    pub state: InvocationState,
    /// Host-observable identity — pid plus a start-time verifier so a reused
    /// pid is never mistaken for this writer.
    pub process_identity: Option<ProcessIdentity>,
    /// The write-capable descendant snapshot captured while the leader was
    /// alive and refreshed on liveness observations. A `setsid` escapee or
    /// orphan that later reparents out of the tree — and possibly out of
    /// the leader's group — stays a recorded identity that must verify
    /// stopped before the exit fact may be reported.
    #[serde(default)]
    pub descendants: Vec<ProcessIdentity>,
    pub required_artifacts: Vec<RequiredArtifact>,
    pub evidence_refs: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessIdentity {
    pub pid: i32,
    /// Opaque verifier — e.g. the `ps lstart` string — stored verbatim and
    /// re-verified before any signal, never parsed.
    pub started_at: String,
    /// The process group this identity belongs to. `None` for descendants
    /// that escaped the group (e.g. `setsid`), which is exactly why the
    /// snapshot covers them individually.
    #[serde(default)]
    pub pgid: Option<i32>,
}

/// The exact Worker adapter selected for one durable request: the
/// adapter identity, its version, the capability digest it declared, and
/// the argv it was selected by. Recorded once before launch so a later
/// `worker_argv` swap can never migrate this request to another adapter.
/// The argv is retained because a request that was bound but not yet
/// spawned must still launch through its recorded selection after a
/// restart.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerAdapterBinding {
    pub adapter: crate::identity::AdapterId,
    pub adapter_version: String,
    pub runtime_version: String,
    pub capability_digest: String,
    pub argv: Vec<String>,
}

/// The durable request `execution` consumes; survives a crash between the
/// `ready` commit and the spawn. The bound spec revision makes the
/// request replayable against immutable spec history.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InvocationRequest {
    /// Derived: `<execution_id>:inv:<sequence>` — the at-most-once key.
    pub request_id: String,
    pub work_id: WorkId,
    pub execution_id: ExecutionId,
    pub role: InvocationRole,
    /// The spec revision this request was recorded against.
    pub spec_revision: SpecRevision,
    pub payload: serde_json::Value,
    /// The adapter selection bound before the first launch. `None` until
    /// the supervisor captures the selection; once set it is immutable
    /// and is the only selection that may spawn this request.
    #[serde(default)]
    pub adapter_binding: Option<WorkerAdapterBinding>,
    /// The executor-placement decision bound at admission (#379):
    /// executor identity, resolved target, and the schema
    /// version/config digest the decision was made under. `None` is a
    /// request recorded before placement existed — its executor is the
    /// coordinator host's local one. Once set it is immutable and is
    /// never retargeted, including while the request stays pending.
    #[serde(default)]
    pub placement: Option<crate::placement::PlacementBinding>,
    /// The operator resume note this mint consumed from the Execution
    /// record (#704). Bound to this `request_id` for its whole life —
    /// the wire body builder appends it to `task.constraints` as the
    /// trailing marked entry. `None` reserializes without the member so
    /// rows written before the field existed stay byte-identical.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_note: Option<String>,
}

/// A resource a writer may change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WriteResource {
    Workspace {
        workspace_id: String,
    },
    Branch {
        repository: RepositoryRef,
        branch: String,
    },
}

impl WriteResource {
    /// Normalized reservation key in one shared key space: a versioned
    /// array encoding so values containing separators can never
    /// collide. Never parse this string for executable meaning.
    pub fn key(&self) -> String {
        match self {
            Self::Workspace { workspace_id } => {
                serde_json::json!(["v1", "workspace", workspace_id]).to_string()
            }
            Self::Branch { repository, branch } => serde_json::json!([
                "v1",
                "branch",
                repository.host.as_str(),
                repository.repository.as_str(),
                branch
            ])
            .to_string(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ReservationHolder {
    Execution { execution_id: ExecutionId },
    External { actor_id: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourceReservation {
    pub resource_key: String,
    pub resource: WriteResource,
    pub holder: ReservationHolder,
    /// External claims carry a TTL; execution reservations have none.
    pub expires_at_unix_seconds: Option<i64>,
}

/// A durable stop intent. The descendant snapshot is recorded at intent time
/// — after the leader exits, orphans reparent and leave the process tree.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StopIntent {
    pub invocation_id: InvocationId,
    pub identities: Vec<ProcessIdentity>,
    pub recorded_seq: EventSequence,
}

/// What a worker must export; recovered by `execution` from the workspace,
/// checkpoints, and the worker-runtime artifact store. `expected_digest`
/// pins the artifact to an exact payload when the producer declared one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequiredArtifact {
    pub kind: String,
    pub path: String,
    #[serde(default)]
    pub expected_digest: Option<String>,
}

/// Durable state of one artifact handoff
/// (`export_started → bundle → quarantine import → ref → acknowledged`).
/// An absent artifact has no row; an in-flight, invalid, or acknowledged
/// artifact is distinguished by `state` (+ `invalid_reason`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HandoffState {
    /// `export_started` recorded; the bundle may or may not exist.
    ExportStarted,
    /// Bundle written and verified; import not yet committed.
    BundleWritten,
    /// `artifact_handoffs` row committed with the quarantine import and
    /// manifest digest; the durable ref is not yet established.
    Imported,
    /// Store row committed *and* the handoff ref resolves to `produced`
    /// — the only state that releases the workspace/bundle for
    /// retention-policy reclamation.
    Acknowledged,
    /// Handoff cannot produce a valid artifact (corrupt bundle, stale
    /// base, digest mismatch, exhausted recovery); `invalid_reason`
    /// carries the closed reason.
    Invalid,
}

/// The separate verification placement pinned on the durable handoff
/// record when the handoff is created (#379, #506). A configuration
/// reload after the row exists binds only handoffs created after it:
/// the pinned target and executor decide every later verification run,
/// so a pending remote-placed requirement can never flip to a local
/// run (or another executor) between handoff and verification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerificationPlacement {
    pub target: crate::placement::PlacementTarget,
    /// The bound executor identity: `local` for a local target, the
    /// endpoint's identity for a remote target. Recorded even for local
    /// so the durable decision names the executor it was made under.
    pub executor: String,
}

/// One durable artifact-handoff record. `attempt` counts export/import
/// recovery attempts against the artifact-recovery bound — separate
/// from `max_invocations`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArtifactHandoff {
    pub artifact_id: String,
    pub invocation_id: InvocationId,
    pub request_id: String,
    pub work_id: WorkId,
    pub execution_id: ExecutionId,
    /// The request-recorded base revision `produced` must descend from.
    pub base: String,
    /// The produced commit; `None` until a verified export names it.
    pub produced: Option<String>,
    /// SHA-256 of the canonical manifest, set at `imported`.
    pub manifest_digest: Option<String>,
    pub state: HandoffState,
    /// Closed reason when `state == Invalid` (`corrupt_bundle`,
    /// `stale_base`, `digest_mismatch`, `recovery_exhausted`, ...).
    pub invalid_reason: Option<String>,
    pub attempt: u32,
    /// The verification placement bound when this handoff was created.
    /// `None` only on a row written before the pin existed; the first
    /// verification pass backfills it and refuses to reinterpret an
    /// existing remote-pending marker under a changed placement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification_placement: Option<VerificationPlacement>,
    pub recorded_seq: EventSequence,
}

/// What one declared verification argv did on the handed-off commit.
/// `Inconclusive` is a runner/environment failure — distinct from a
/// check that ran and failed. `Insufficient` and `InfrastructureError`
/// are the typed exit-contract classes (#854): a verifier whose own
/// input/target was insufficient (exit 2) or whose verification
/// infrastructure failed (exit 3) is neither an invariant violation
/// (`Fail`) nor a retried `Inconclusive`, never satisfies proof, and
/// holds no finality over its binding — the slot stays re-runnable
/// so a post-repair re-verification can land a verdict.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationOutcome {
    Pass,
    Fail,
    Inconclusive,
    Insufficient,
    InfrastructureError,
}

impl VerificationOutcome {
    /// A settled **verdict** row: `Pass`/`Fail` are final under their
    /// binding (a contradicting verdict contests the slot) and never
    /// retried. Only `Pass` is proof and `Fail` a violation, so a
    /// verdict asserts something about the artifact and no later
    /// delivery may silently rewrite it (#602 Stage B, D-5). The
    /// typed exit classes are *not* verdicts — see
    /// [`Self::is_typed_non_verdict`].
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Pass | Self::Fail)
    }

    /// The typed exit-contract non-verdict classes (#854): the
    /// verifier reported its own input/target insufficiency (exit 2)
    /// or its infrastructure failure (exit 3). They assert nothing
    /// about the artifact — never proof, never a violation — so they
    /// hold no terminal finality over their binding: the drives
    /// re-run the slot and a later verdict under the same binding
    /// legitimately supersedes them (the operator repairs, the
    /// re-verification lands). A *recorded* verdict still stands over
    /// an incoming non-verdict.
    pub fn is_typed_non_verdict(&self) -> bool {
        matches!(self, Self::Insufficient | Self::InfrastructureError)
    }

    /// The only outcome that satisfies `proof.mechanical`.
    pub fn satisfies_proof(&self) -> bool {
        matches!(self, Self::Pass)
    }
}

/// The exact reserved leading argv element that opts a declared
/// verification command into the typed exit-code contract v1 (#854).
/// The element is stripped before execution on both the local and the
/// remote runner while the declared argv (marker included) stays
/// verbatim in the command-set digest, proof binding, and evidence.
/// Every argv without this exact first element keeps the legacy
/// semantics: exit 0 = `Pass`, any nonzero = `Fail`.
pub const VERIFICATION_TYPED_EXIT_CONTRACT_TOKEN: &str = "taisan-verify-exit-contract=v1";

/// Which exit-code contract a declared verification argv opted into.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VerificationExitContract {
    /// Exit 0 = `Pass`, any other exit code = `Fail`.
    Legacy,
    /// Exit 0 = `Pass`, 1 = `Fail`, 2 = `Insufficient`,
    /// 3 = `InfrastructureError`, any other nonzero exit = `Inconclusive`.
    TypedV1,
}

/// Split a declared argv into its exit-code contract and the argv the
/// runner executes. Only the exact reserved element at index 0 opts
/// in; it is never passed to the executable.
pub fn verification_outcome_contract(argv: &[String]) -> (VerificationExitContract, &[String]) {
    if argv.first().map(String::as_str) == Some(VERIFICATION_TYPED_EXIT_CONTRACT_TOKEN) {
        (VerificationExitContract::TypedV1, &argv[1..])
    } else {
        (VerificationExitContract::Legacy, argv)
    }
}

/// What a base-revision verification baseline row records
/// (docs/v0.3.md §14.5): `Recorded` carries the declared-argv failure
/// set observed on the unmodified base tree; `Degraded` means the
/// baseline could not run (declaration refused, base commit
/// unresolvable, every command inconclusive) and `detail` carries the
/// reason — a degraded baseline still pauses the work on failure but
/// attributes nothing to the base.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationBaselineState {
    Recorded,
    Degraded,
}

/// One base-revision verification baseline (#693): each declared
/// `verification_argv` run once on the unmodified base commit, keyed
/// by the repository, the base revision, the environment key, and
/// the declared command-set digest. `known_base_failures` names the
/// requirement slots (`verification_argv[i]`) whose command exited
/// nonzero on base — the check names the issue calls the baseline
/// failure set. A later work whose verification fails on a base that
/// already has a baseline splits its failing slots into
/// `pre_existing` (in `known_base_failures`) vs `introduced_by_change`.
///
/// `environment_key` isolates baselines run under different
/// enforcement/toolchain/digest contexts: a drift in any of them
/// re-keys the row instead of silently reusing an incompatible
/// baseline. `command_set_digest` is `verify_command_set_digest` over
/// the spec's argv set — a spec revision that changes a declared
/// command re-keys rather than reusing a baseline measured under the
/// old commands.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerificationBaseline {
    pub id: String,
    /// `HostInstanceId/RepositoryId` — the repository the base commit
    /// belongs to, matching `Work.binding.repository`'s display form.
    pub repository: String,
    /// The resolved base revision (git commit) the argv set ran on.
    pub base: String,
    /// Digest of the environment the baseline ran under —
    /// `verification-baseline-env-v1` over enforcement identity,
    /// declared writable paths, and each resolved dependency mount's
    /// key material plus measured subtree digest (no produced
    /// artifact or ref exists on base). Retained so an environment
    /// drift mints a new baseline row rather than reusing one
    /// measured under a different toolchain or mount set.
    pub environment_key: String,
    /// `verify_command_set_digest` over the declared argv set.
    pub command_set_digest: String,
    /// Requirement slots (`verification_argv[i]`) whose command ran
    /// to a conclusive nonzero-exit `Fail` on the base tree.
    /// Inconclusive slots are absent: machinery failure (spawn,
    /// worktree, timeout) on base is not a known failure the work
    /// can inherit.
    pub known_base_failures: Vec<String>,
    pub state: VerificationBaselineState,
    /// The refusal/degradation reason when `state` is `Degraded`;
    /// `None` on a `Recorded` row.
    #[serde(default)]
    pub detail: Option<String>,
    pub recorded_seq: EventSequence,
}

/// Which environment one requirement slot's newest local verify
/// result ran under (#693): the pin the settle-side split joins on —
/// only a baseline recorded under the *same* `environment_key` may
/// classify that requirement's failure, so a baseline measured under
/// a drifted or foreign environment can never stand in. The pin is
/// per requirement because a partial re-drive can leave an artifact's
/// results split across environments: a slot that re-ran under a
/// drifted environment re-pins, while a settled sibling keeps the
/// key its own result ran under. Remote-placed artifacts never
/// carry rows — the local baseline vocabulary cannot describe a
/// remote boundary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactVerifyEnv {
    pub artifact_id: String,
    /// Identity of the declared requirement (e.g.
    /// `verification_argv[i]`) the pin covers.
    pub requirement: String,
    /// `baseline_environment_key` digest computed at the verify
    /// drive — the same recipe the baseline rows key on.
    pub environment_key: String,
    pub recorded_seq: EventSequence,
}

/// The artifact ref spelling every custody and verification digest
/// binds: `refs/taisan/artifacts/<artifact_id>`. Durable evidence
/// (the §14.5 environment digests) commits to this exact spelling, so
/// the recipe lives here next to the record that consumes it.
pub fn artifact_ref(artifact_id: &str) -> String {
    format!("refs/taisan/artifacts/{artifact_id}")
}

/// The prefix every bound marker carries. A real `environment_digest`
/// is exactly 64 lowercase hex characters (`docs/v0.3.md` §3.1); the
/// prefix makes a marker structurally distinguishable, so recorded
/// evidence can never present it as a digest of an environment that
/// never ran.
pub const BOUND_MARKER_PREFIX: &str = "bound-marker-v1:";

/// The marker digest recorded when the Execution deadline is already
/// spent. No enforcement hashing or worktree maintenance ran, so the
/// evidence identifies the checked bound instead: SHA-256 over the
/// canonical `{"kind":"deadline"}` structure under the
/// `verification-bound-marker-v1` tag. The shape is
/// `bound-marker-v1:deadline:<64 lowercase hex>` — never an
/// `environment_digest` and never a refused/contained identity.
pub fn deadline_bound_marker() -> String {
    format!(
        "{BOUND_MARKER_PREFIX}deadline:{}",
        sha256_hex(
            "verification-bound-marker-v1",
            &canonical_json(&serde_json::json!({"kind": "deadline"})),
        )
    )
}

/// Whether a recorded digest is a bound marker rather than a real
/// `environment_digest`. Evidence presentation must use this to avoid
/// mislabelling a marker as an environment identity — and proof
/// authority must never attach to one (#602): a marker records that no
/// environment was resolved, so a `Pass` under it is corrupt evidence.
pub fn is_bound_marker(digest: &str) -> bool {
    digest.starts_with(BOUND_MARKER_PREFIX)
}

/// Whether a recorded digest is a remote-placement deferral marker
/// rather than an environment identity or another bound marker.
pub fn is_placement_bound_marker(digest: &str) -> bool {
    digest.starts_with(&format!("{BOUND_MARKER_PREFIX}placement:"))
}

/// The marker recorded when verification is remote-placed but the
/// remote verification machinery (#383) has not run it. No command
/// ran, so the evidence identifies the deferred executor instead of a
/// fabricated environment: SHA-256 over the canonical
/// `{"kind":"placement","executor":…}` structure under the
/// `verification-bound-marker-v1` tag. The executor identity binds the
/// deferral to *which* endpoint was owed the run.
pub fn placement_bound_marker(executor: &str) -> String {
    format!(
        "{BOUND_MARKER_PREFIX}placement:{}",
        sha256_hex(
            "verification-bound-marker-v1",
            &canonical_json(&serde_json::json!({
                "kind": "placement",
                "executor": executor,
            })),
        )
    )
}

/// The marker digest recorded when the run machinery — not the
/// command — failed after enforcement resolved (#602 Stage C, M06):
/// spawn failure, worktree/repository failure, containment refusal,
/// or egress-relay infrastructure failure. `output` carries the
/// reason; the digest identifies the checked class so proof
/// classification reads repair-owed, never a concluded run.
pub fn operational_bound_marker() -> String {
    format!(
        "{BOUND_MARKER_PREFIX}operational:{}",
        sha256_hex(
            "verification-bound-marker-v1",
            &canonical_json(&serde_json::json!({"kind": "operational"})),
        )
    )
}

/// The marker digest a contested slot records (#602 Stage C, M11):
/// two terminal verdicts under one binding can never reconcile
/// silently, so the slot's row is superseded by this marker naming
/// both verdicts — never usable as positive evidence while the
/// contradiction stands.
pub fn conflict_bound_marker() -> String {
    format!(
        "{BOUND_MARKER_PREFIX}conflict:{}",
        sha256_hex(
            "verification-bound-marker-v1",
            &canonical_json(&serde_json::json!({"kind": "conflict"})),
        )
    )
}

/// Whether a recorded digest is the terminal-conflict marker — a
/// contested slot whose evidence can never satisfy proof under this
/// binding.
pub fn is_conflict_bound_marker(digest: &str) -> bool {
    digest.starts_with(&format!("{BOUND_MARKER_PREFIX}conflict:"))
}

/// The marker digest a remote-verification deferral records (#602
/// Stage C, M05): the remote drive could not progress and the row
/// names the typed reason — `pin_mismatch`, `drive_unwired`,
/// `artifact_unavailable`, or `session_unavailable` — bound to the
/// pinned executor the evidence is owed to. The marker is
/// per-requirement, dedups through the guarded write, and yields to
/// real evidence the pass the drive recovers.
pub fn deferred_bound_marker(class: &str, executor: &str) -> String {
    format!(
        "{BOUND_MARKER_PREFIX}deferred:{class}:{}",
        sha256_hex(
            "verification-bound-marker-v1",
            &canonical_json(&serde_json::json!({
                "kind": "deferred",
                "class": class,
                "executor": executor,
            })),
        )
    )
}

/// The deferral class a `bound-marker-v1:deferred:<class>:` digest
/// carries, if any.
pub fn deferred_marker_class(digest: &str) -> Option<&str> {
    digest
        .strip_prefix(&format!("{BOUND_MARKER_PREFIX}deferred:"))
        .and_then(|rest| rest.rsplit(':').nth(1))
        .filter(|class| !class.is_empty())
}

/// The environment digest a §14.5 enforcement refusal records — the
/// canonical `{"kind":"refused"}` structure over the same
/// `argv`/`produced`/`ref` binding the resolved-enforcement digests
/// use. Proof classification reads it to tell "the environment could
/// not be established" (repair owed) apart from "the command ran and
/// concluded inconclusively" (honest unproven) (#602 Stage B).
pub fn refused_verification_env_digest(argv: &[String], produced: &str, reference: &str) -> String {
    sha256_hex(
        "verification-env-v1",
        &canonical_json(&serde_json::json!({
            "argv": argv,
            "produced": produced,
            "ref": reference,
            "enforcement": {"kind": "refused"},
        })),
    )
}

/// The environment digest a hygiene-runner §14.5 verify run binds —
/// the recipe the recorded `environment_digest` carries when no
/// containment applies.
pub fn hygiene_verification_env_digest(argv: &[String], produced: &str, reference: &str) -> String {
    sha256_hex(
        "verification-env-v1",
        &canonical_json(&serde_json::json!({
            "argv": argv,
            "produced": produced,
            "ref": reference,
            "enforcement": {"kind": "hygiene-only"},
        })),
    )
}

/// The environment digest a contained §14.5 verify run binds: the
/// `argv`/`produced`/`ref` binding plus the applied environment —
/// enforcement identity, resolved writable areas, and each resolved
/// dependency mount's identity and measured subtree (#672).
pub fn contained_verification_env_digest(
    argv: &[String],
    produced: &str,
    reference: &str,
    enforcement_identity: &serde_json::Value,
    writable_rels: &[std::path::PathBuf],
    dependency_mounts: &[serde_json::Value],
) -> String {
    sha256_hex(
        "verification-env-v1",
        &canonical_json(&serde_json::json!({
            "argv": argv,
            "produced": produced,
            "ref": reference,
            "enforcement": enforcement_identity,
            "writable_paths": writable_rels,
            "dependency_mounts": dependency_mounts,
        })),
    )
}

/// One bounded verification run: a declared argv executed on an
/// independent clean worktree of the exact produced commit. Unique per
/// `(artifact_id, requirement)` — a rerun replaces nothing; the record
/// is written once the outcome is known.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerificationResult {
    pub id: String,
    pub artifact_id: String,
    /// Identity of the declared requirement (e.g. `verification_argv[0]`).
    pub requirement: String,
    pub argv: Vec<String>,
    /// The exact commit the run materialized — never a branch name.
    pub produced: String,
    /// Digest over the run environment descriptor (argv + produced).
    /// A spent-bound short-circuit that never ran enforcement carries
    /// the prefixed bound marker (`handoff::deadline_bound_marker`)
    /// instead — never a fabricated 64-hex environment digest.
    pub environment_digest: String,
    pub result: VerificationOutcome,
    pub output: String,
    pub recorded_seq: EventSequence,
}

/// A host-side source issue this Work is bound to: immutable membership
/// recorded at acceptance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkIssueRef {
    pub work_id: WorkId,
    pub issue: IssueRef,
}

/// The revision recorded on a durable request or receipt so it can be
/// replayed against immutable spec history.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BoundRevision {
    pub spec: SpecRevision,
    pub digest: String,
}

/// A durable, immutable record of a classified failure or recovery
/// decision. Append-only; carries the usage snapshot after the decision
/// so Work-wide accounting is auditable.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecoveryDecision {
    pub id: String,
    pub work_id: WorkId,
    pub execution_id: Option<ExecutionId>,
    /// e.g. `correction_required`, `transport`, `equivalent_failure`,
    /// `capability_repair`, `source_hold`, `budget`, `human_hold`,
    /// `automatic_time_limit`, `budget_extension`,
    /// `fix_budget_extension`, `transport_budget_extension`,
    /// `review_delivery_warning`.
    pub classification: String,
    pub signature: Option<String>,
    pub prerequisites: Vec<RepairPrerequisite>,
    pub detail: String,
    /// JSON snapshot of `WorkUsage` after the decision.
    pub usage_after: serde_json::Value,
    pub seq: EventSequence,
}

/// One immutable review round for an exact diff target. Rounds are
/// never mutated; a changed occurrence set installs a new round and
/// bumps the evidence generation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReviewRound {
    pub id: String,
    pub work_id: WorkId,
    pub target: crate::identity::DiffTarget,
    /// The review source identity (e.g. reviewer or collector).
    pub source: String,
    pub source_revision: Option<String>,
    /// `complete`, `partial:<reason>`, or `unavailable:<reason>`.
    pub completeness: String,
    /// Digest over the sorted occurrence identity set.
    pub set_digest: String,
    pub generation: u64,
    pub seq: EventSequence,
}

/// The review producer's own decidability claim on one finding (#787):
/// `finding` asserts the producer confirmed it actionable — the lane may
/// disposition it mechanically; `inconclusive` reserves it for human
/// judgment. An absent claim is neither: an unmarked occurrence always
/// keeps the human gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FindingDecidability {
    Finding,
    Inconclusive,
}

/// One finding inside a sealed round. `id` is the install-scoped stable
/// occurrence id; `source_key` is the source-supplied key. Identity is
/// never text similarity.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FindingOccurrence {
    pub id: String,
    pub round_id: String,
    pub source_key: String,
    pub content_digest: Option<String>,
    pub severity: Option<String>,
    pub position: Option<String>,
    pub thread_id: Option<String>,
    /// The human-readable finding text from the sealed claim.
    #[serde(default)]
    pub summary: Option<String>,
    /// The producer's recorded decidability claim (#787). Absent on
    /// occurrences sealed before the claim existed and on sources that
    /// never carry it — both reserve the occurrence for the human gate.
    #[serde(default)]
    pub disposition: Option<FindingDecidability>,
}

/// An immutable, exact-set judgment over one sealed round.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoundJudgment {
    pub id: String,
    pub work_id: WorkId,
    pub round_id: String,
    pub set_digest: String,
    /// The resolved decision set — the union of every recorded decision
    /// at judgment time, machine- and human-recorded alike.
    pub decisions: Vec<crate::command::FindingDecision>,
    /// Who recorded the judgment: an operator id for a `judge-findings`
    /// submission, or the machine actor for a judgment the lane recorded
    /// itself when producer-decidable occurrences covered the set.
    pub actor_id: String,
    pub seq: EventSequence,
}

/// The cross-round convergence context the judgment surface carries
/// (#770): where a sealed round sits in the Work's review/fix loop —
/// its ordinal against the round bound, per-round and cumulative
/// finding counts, which of its finding keys earlier sealed rounds
/// already carried, the fix account's usage, and every head the rounds
/// covered. Read-only decision support: it changes no gate, pause, or
/// disposition semantics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewConvergence {
    /// This round's 1-based ordinal among the Work's sealed rounds.
    pub round_ordinal: u64,
    /// Sealed rounds recorded for the Work.
    pub sealed_rounds: u64,
    /// Occurrence count per sealed round, oldest first.
    pub findings_per_round: Vec<u64>,
    /// Every occurrence the Work's sealed rounds carry.
    pub cumulative_findings: u64,
    /// This round's finding keys no earlier sealed round carried.
    pub new_finding_keys: Vec<String>,
    /// This round's finding keys an earlier sealed round already carried.
    pub recurring_finding_keys: Vec<String>,
    /// Review rounds the Work's current Execution has consumed, and its
    /// recorded bound. `None` when the Work has no Execution to read
    /// the counters from.
    pub review_rounds_used: Option<u32>,
    pub max_review_rounds: Option<u32>,
    /// Fix invocations charged to the Work account, and its recorded
    /// bound (`recovery.max_fix_invocations`).
    pub fix_invocations_used: u32,
    pub max_fix_invocations: u32,
    /// Distinct heads the Work's sealed rounds covered, in first-seal
    /// order.
    pub heads_reviewed: Vec<crate::identity::CommitRevision>,
}

/// One appended disposition record for one occurrence of one sealed
/// round (#787). Append-only: a re-decision adds a newer row and never
/// rewrites the old one — the per-occurrence decision log
/// `docs/evidence/u5.5-review-rounds-and-repair-decisions.md`'s
/// `FindingDecision` specifies. `actor_id`
/// attributes the decision: the machine actor for a producer-decidable
/// auto-disposition, the submitting operator for a `judge-findings`
/// record.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FindingDecisionRecord {
    pub id: String,
    pub round_id: String,
    pub occurrence_id: String,
    pub choice: crate::command::FindingChoice,
    pub actor_id: String,
    pub rationale: Option<String>,
    pub seq: EventSequence,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Canonicalization must not depend on serde_json's map ordering:
    /// two maps built in different insertion orders canonicalize
    /// identically even if a transitive `preserve_order` feature flip
    /// changes iteration order.
    #[test]
    fn canonical_json_is_order_independent() {
        let forward = serde_json::json!({"a": 1, "b": {"x": 2, "y": 3}, "c": [4, 5]});
        let backward = serde_json::json!({"c": [4, 5], "b": {"y": 3, "x": 2}, "a": 1});
        assert_eq!(canonical_json(&forward), canonical_json(&backward));
    }

    /// #672 grammar: ordinary in-tree output directories pass and
    /// every escape-shaped spelling refuses — absolute, empty, dot,
    /// dot-dot, non-normalized, NUL, and `.git` components.
    #[test]
    fn verification_writable_path_grammar() {
        for good in ["dist", "target", "build/out", ".next", "a/b/c-d_e"] {
            assert_eq!(
                validate_verification_writable_path(good).as_deref(),
                Ok(good),
                "{good}"
            );
        }
        for bad in [
            "",
            "/etc",
            "/",
            ".",
            "..",
            "a/../b",
            "a//b",
            "./a",
            "a/./b",
            "a/",
            "dist\0x",
            ".git",
            ".git/objects",
            "x/.git",
            "x/.git/y",
        ] {
            assert!(
                validate_verification_writable_path(bad).is_err(),
                "{bad:?} must refuse"
            );
        }
        let oversized = "a".repeat(MAX_VERIFICATION_WRITABLE_PATH_BYTES + 1);
        assert!(validate_verification_writable_path(&oversized).is_err());
        let at_bound = "a".repeat(MAX_VERIFICATION_WRITABLE_PATH_BYTES);
        assert!(validate_verification_writable_path(&at_bound).is_ok());
    }

    /// #672 set grammar: the count bound, duplicates, and
    /// ancestor/descendant nesting refuse — one output area inside
    /// another would let a command's writes reach a sibling mount's
    /// backing shape.
    #[test]
    fn verification_writable_paths_set_grammar() {
        let ok: Vec<String> = ["dist", "target", "coverage"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        assert_eq!(
            validate_verification_writable_paths(&ok).unwrap(),
            vec!["dist", "target", "coverage"]
        );
        assert!(
            validate_verification_writable_paths(&[])
                .unwrap()
                .is_empty()
        );
        for set in [
            vec!["dist", "dist"],
            vec!["dist", "dist/sub"],
            vec!["dist/sub", "dist"],
            vec!["a/b", "a/b/c"],
        ] {
            let owned: Vec<String> = set.iter().map(|s| s.to_string()).collect();
            assert!(
                validate_verification_writable_paths(&owned).is_err(),
                "{set:?} must refuse"
            );
        }
        let over: Vec<String> = (0..=MAX_VERIFICATION_WRITABLE_PATHS)
            .map(|i| format!("out-{i}"))
            .collect();
        assert!(validate_verification_writable_paths(&over).is_err());
    }
}
