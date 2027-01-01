//! The installation config file every adapter shares: actor identity,
//! repository, capacity, worker argv, workspace root, allowed effects,
//! and budget. One schema and one loader live here so the CLI and the
//! TUI can never drift on the file they must agree on — whichever
//! adapter creates it, the other adopts it.

pub mod preflight;
pub mod profile;
pub mod scope;

pub use scope::{
    PathDecision, PathScope, allowed_forbidden_overlap, canonicalize_path, display_path,
    evaluate_path, normalize_path, path_allowed, path_allowed_rule, path_forbidden,
    path_forbidden_rule, path_permitted, scope_entries_overlap,
};

use std::collections::BTreeSet;
use std::io::Write;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use workloop_core::credential::CredentialProvider;
use workloop_core::domain::{
    Actor, ActorKind, AllowedEffects, ExecutionBudget, LanePolicy, WorkPolicy,
};
use workloop_core::identity::{
    ActorRole, AdapterId, CredentialRef, HostActorId, HostActorRef, HostCapability, HostInstanceId,
    IssueId, IssueRef, RepositoryId, RepositoryRef, RoleBinding, canonical_host_instance,
};
use workloop_core::placement::{
    BoundEndpoint, PLACEMENT_SCHEMA_VERSION, PlacementPolicy, PlacementTarget, TRANSPORT_KINDS,
};
use workloop_core::work::{HostTemplate, WorkloopConfig};
use workloop_selector::SelectionPolicy;

/// Loop-driver settings (owner-approved defaults from the execution
/// loop design). `None` in the file means "use these defaults".
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoopConfig {
    #[serde(default = "default_loop_interval")]
    pub interval_seconds: u64,
    #[serde(default = "default_tick_deadline")]
    pub tick_deadline_seconds: u64,
    #[serde(default = "default_source_refresh_timeout")]
    pub source_refresh_timeout_seconds: u64,
}

fn default_loop_interval() -> u64 {
    30
}
fn default_tick_deadline() -> u64 {
    120
}
fn default_source_refresh_timeout() -> u64 {
    30
}

impl Default for LoopConfig {
    fn default() -> Self {
        Self {
            interval_seconds: default_loop_interval(),
            tick_deadline_seconds: default_tick_deadline(),
            source_refresh_timeout_seconds: default_source_refresh_timeout(),
        }
    }
}

/// Retention sweep settings (owner-approved defaults from the retention
/// policy). `None` in the file means "use these defaults".
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetentionConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_retention_interval")]
    pub interval_seconds: i64,
    #[serde(default = "default_max_bodies")]
    pub max_bodies: usize,
    #[serde(default = "default_max_bytes")]
    pub max_bytes: u64,
    #[serde(default = "default_delete_error_limit")]
    pub delete_error_limit: usize,
}

fn default_true() -> bool {
    true
}
fn default_retention_interval() -> i64 {
    3600
}
fn default_max_bodies() -> usize {
    256
}
fn default_max_bytes() -> u64 {
    1 << 30
}
fn default_delete_error_limit() -> usize {
    3
}

impl Default for RetentionConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            interval_seconds: default_retention_interval(),
            max_bodies: default_max_bodies(),
            max_bytes: default_max_bytes(),
            delete_error_limit: default_delete_error_limit(),
        }
    }
}

/// Per-tick maintenance sub-budgets (#329): the seconds of wall clock
/// one maintenance class inside a pass may consume before it
/// checkpoints and continues on the next pass. A class whose window
/// exhausts stops between items — the durable remainder resumes under
/// the next pass's fresh window — so maintenance can never starve the
/// ready-dispatch phases, which are never sub-budgeted. `None` in the
/// file means the approved defaults. Unknown keys are refused: a
/// misspelled budget must surface as a load error, never silently
/// revert to a default; `0` is refused at settings resolution — a
/// zero window is not "unlimited".
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaintenanceConfig {
    /// Source refresh (pass phase `source_refresh`).
    #[serde(default = "default_maintenance_source_refresh")]
    pub source_refresh_seconds: u64,
    /// Review coverage reconciler (`review_coverage`).
    #[serde(default = "default_maintenance_review_coverage")]
    pub review_coverage_seconds: u64,
    /// Host outbox reconcile+apply (`host_outbox`).
    #[serde(default = "default_maintenance_host_outbox")]
    pub host_outbox_seconds: u64,
    /// Deferred-arm revisit inside the timed sweep (`arm_revisit`).
    #[serde(default = "default_maintenance_arm_revisit")]
    pub arm_revisit_seconds: u64,
    /// Recovery-intent consumption (`recovery_scheduling`).
    #[serde(default = "default_maintenance_recovery_scheduling")]
    pub recovery_scheduling_seconds: u64,
    /// Retention body reclaim (`retention_sweep`).
    #[serde(default = "default_maintenance_retention_sweep")]
    pub retention_sweep_seconds: u64,
    /// Attention derivation (`attention_derivation`).
    #[serde(default = "default_maintenance_attention_derivation")]
    pub attention_derivation_seconds: u64,
}

fn default_maintenance_source_refresh() -> u64 {
    30
}
fn default_maintenance_review_coverage() -> u64 {
    15
}
fn default_maintenance_host_outbox() -> u64 {
    15
}
fn default_maintenance_arm_revisit() -> u64 {
    10
}
fn default_maintenance_recovery_scheduling() -> u64 {
    10
}
fn default_maintenance_retention_sweep() -> u64 {
    15
}
fn default_maintenance_attention_derivation() -> u64 {
    10
}

impl Default for MaintenanceConfig {
    fn default() -> Self {
        Self {
            source_refresh_seconds: default_maintenance_source_refresh(),
            review_coverage_seconds: default_maintenance_review_coverage(),
            host_outbox_seconds: default_maintenance_host_outbox(),
            arm_revisit_seconds: default_maintenance_arm_revisit(),
            recovery_scheduling_seconds: default_maintenance_recovery_scheduling(),
            retention_sweep_seconds: default_maintenance_retention_sweep(),
            attention_derivation_seconds: default_maintenance_attention_derivation(),
        }
    }
}

/// Review coverage reconciler bounds (`docs/review-arming.md` §6).
/// `None` in the file means the approved defaults over the managed
/// repository set. Unknown keys are refused: a misspelled bound must
/// surface as a load error, never silently revert to a default.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReconcileConfig {
    /// Repository ids the reconciler scans for open change requests.
    /// Absent defaults to the installation's managed set — its bound
    /// repository plus the selector allowlist (D5). An explicit empty
    /// list scans nothing.
    #[serde(default)]
    pub repositories: Option<Vec<String>>,
    /// Bound on repositories serviced per pass; the unvisited tail
    /// waits for a later pass.
    #[serde(default = "default_reconcile_max_repositories")]
    pub max_repositories_per_tick: usize,
    /// Bound on pull requests serviced per repository per pass —
    /// the least-recently-serviced cursor rotates which PRs are read
    /// when the bound binds.
    #[serde(default = "default_reconcile_max_pulls")]
    pub max_pulls_per_repository: usize,
}

fn default_reconcile_max_repositories() -> usize {
    4
}
fn default_reconcile_max_pulls() -> usize {
    16
}

impl Default for ReconcileConfig {
    fn default() -> Self {
        Self {
            repositories: None,
            max_repositories_per_tick: default_reconcile_max_repositories(),
            max_pulls_per_repository: default_reconcile_max_pulls(),
        }
    }
}

/// The validated reconciler surface: concrete repository scope plus
/// the §6 bounds the `review_coverage` phase enforces. The D7 arm
/// bound is not reconciler configuration — it is the single
/// `policy.max_review_arms_per_change` the Work-wide ledger enforces
/// for every producer.
#[derive(Debug, Clone)]
pub struct ReconcileSettings {
    pub repositories: Vec<RepositoryRef>,
    pub max_repositories_per_tick: usize,
    pub max_pulls_per_repository: usize,
}

/// The on-disk installation record. Fields an adapter does not use
/// pass through untouched, so a file either adapter wrote stays valid
/// for both.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Installation {
    pub actor_id: String,
    pub actor_kind: String,
    /// The bound host instance id (opaque; never a display alias).
    #[serde(default = "default_host_instance")]
    pub host_instance: String,
    /// The bound repository's stable opaque id.
    #[serde(default = "default_repository")]
    pub repository: String,
    /// The host adapter identity (e.g. `github`).
    #[serde(default = "default_adapter")]
    pub adapter: String,
    /// The adapter contract version this installation speaks.
    #[serde(default)]
    pub contract_version: u32,
    /// Capabilities this installation declares as supported and
    /// authorized for its bound actors.
    #[serde(default)]
    pub capabilities: Vec<String>,
    /// The per-role capability floor — the runtime counterpart of the
    /// profile's `[capabilities.required]` table (#321): launch-side
    /// gates compose each role's list with the lane's structural
    /// minimum, so a deployment can extend what a bound identity must
    /// prove and never weaken what the lane's effects mechanically
    /// need. Absent entries mean no configured floor.
    #[serde(default)]
    pub capabilities_required: std::collections::BTreeMap<String, Vec<String>>,
    /// Host actors bound per role; `publication` is required for any
    /// publishable Work.
    #[serde(default)]
    pub host_actors: std::collections::BTreeMap<String, String>,
    /// Per-role credential slots (`env:`/`file:`/`command:` provider
    /// references — never secret values). A role absent here resolves
    /// through the shared `default` slot, preserving pre-existing
    /// installations; a bound role may name its own slot so the
    /// reviewer App authenticates under its own credential rather
    /// than the publisher's.
    #[serde(default)]
    pub host_credentials: std::collections::BTreeMap<String, String>,
    /// Named host checks the completion gate requires.
    #[serde(default)]
    pub required_checks: Vec<String>,
    #[serde(default = "default_capacity")]
    pub capacity: u32,
    #[serde(default)]
    pub worker_argv: Vec<String>,
    /// Name of the approved isolation profile the WorkerRequest export
    /// records and the launch binds (U2.3). Absent names the approved
    /// reference profile. `worker_isolation_profile()` resolves it
    /// fail-closed against the approved registry; the profile's
    /// egress/namespace machinery is the U2.4/U4 slice — absent means
    /// no override, not no profile.
    #[serde(default)]
    pub worker_isolation_profile: Option<String>,
    /// The single runtime credential the contained Worker may receive,
    /// as an `env:`/`file:`/`command:` provider reference — never a
    /// secret value (`docs/v0.3.md` §14.3). Resolved and staged fresh
    /// at the supervisor boundary on every contained launch and
    /// `describe` probe — the next Invocation observes the latest
    /// provider value — and delivered only through the approved
    /// `/taisan/runtime-auth` path; absent means the Worker gets no
    /// runtime credential.
    #[serde(default)]
    pub worker_credential_ref: Option<String>,
    /// Absolute path to a non-secret provider configuration file —
    /// exactly one regular file satisfying the
    /// `taisan.worker.bindings/1` contract — bound read-only at
    /// `/taisan/provider-config`. It must not contain the resolved
    /// credential value; the supervisor validates before every
    /// dispatch.
    #[serde(default)]
    pub worker_provider_config: Option<String>,
    /// Bare host names the Worker CONNECT proxy may reach on port 443
    /// (`docs/v0.3.md` §14.4). Empty denies all Worker egress — the
    /// strictest profile, never a wildcard grant. Entries must be bare
    /// host names disjoint from the repository host and the
    /// verification allowlist.
    #[serde(default)]
    pub worker_model_api_hosts: Vec<String>,
    /// The v2 Worker dispatch profile (`docs/v0.3.md` §4, §14.8):
    /// present means requests not yet consumed launch through the
    /// complete bound-request transport; absent keeps the recorded
    /// v1 argv-only launch. Validated by [`Self::worker_dispatch`].
    #[serde(default)]
    pub worker_dispatch: Option<WorkerDispatchSection>,
    /// Absolute path to the pinned verification toolchain, bound
    /// read-only into the verification sandbox (`docs/v0.3.md` §14.5).
    #[serde(default)]
    pub verification_toolchain: Option<String>,
    /// Absolute read-only dependency caches for the verification
    /// sandbox.
    #[serde(default)]
    pub verification_cache_paths: Vec<String>,
    /// Installation default verification egress hosts; the effective
    /// per-command set adds the request's declared
    /// `verification_egress_hosts` and never contains a model-API host.
    #[serde(default)]
    pub verification_egress_allowlist: Vec<String>,
    /// Installation-owned dependency mounts (#672): each entry binds
    /// the provisioned subtree `<source_root>/<sha256(key bytes)>/
    /// <tree_path>` read-only at `tree_path` inside the verify
    /// workspace — a lockfile-keyed `node_modules` as a read-only
    /// dependency input, never a writable output and never a path the
    /// task or spec chooses.
    #[serde(default)]
    pub verification_dependency_mounts: Vec<workloop_core::domain::DependencyMountDecl>,
    #[serde(default = "default_workspace_root")]
    pub workspace_root: String,
    #[serde(default)]
    pub allowed_effects: Option<AllowedEffects>,
    #[serde(default)]
    pub budget: Option<ExecutionBudget>,
    #[serde(default)]
    pub lanes: Option<LanePolicy>,
    #[serde(default)]
    pub policy: Option<WorkPolicy>,
    /// Loop-driver bounds; absent means the approved defaults.
    #[serde(default, rename = "loop")]
    pub loop_config: Option<LoopConfig>,
    /// Retention sweep policy; absent means the approved defaults.
    #[serde(default)]
    pub retention: Option<RetentionConfig>,
    /// Review coverage reconciler policy (`docs/review-arming.md` §6);
    /// absent means the approved defaults over the managed repository
    /// set (bound repository + selector allowlist).
    #[serde(default)]
    pub reconcile: Option<ReconcileConfig>,
    /// Per-class maintenance sub-budgets inside a pass (#329); absent
    /// means the approved defaults.
    #[serde(default)]
    pub maintenance: Option<MaintenanceConfig>,
    /// Alternate admission: the selector policy the `propose` path is
    /// bound to, held as the raw JSON it was written as. The shape is
    /// parsed at the selector boundary (`selection_policy`), never
    /// during load: a structurally malformed section must fail that
    /// path with a bounded config error, not fail every command —
    /// including manual `submit` — at deserialization. Absent means
    /// manual submission only — the selector holds no default
    /// authority and its absence blocks nothing.
    #[serde(default)]
    pub selector: Option<serde_json::Value>,
    /// Executor placement (`docs/remote-executor.md` §2.2, #379):
    /// per-role `local`/`remote` targets, the separate verification
    /// placement, and the one static endpoint descriptor. Held as raw
    /// JSON like `selector`: `executor_placement` parses and validates
    /// the shape and the outcome rides `WorkloopConfig` as a `Result`,
    /// so a structurally malformed block is a bounded config error at
    /// the dispatch boundary — never a load or `workloop_config`
    /// failure that blocks every other command. Absent means the
    /// v0.3 all-local placement — no new mandatory configuration.
    #[serde(default)]
    pub placement: Option<serde_json::Value>,
    /// The reviewer axis of the executor × reviewer matrix
    /// (`devin`/`shadow`/`both`; `docs/review-arming.md` D1). Absent
    /// names `both` — the pre-arming behavior where every review
    /// vehicle may dispatch. An unknown value is refused at
    /// `workloop_config` resolution through `validate_review_matrix`,
    /// never silently degraded.
    #[serde(default = "default_reviewer")]
    pub reviewer: String,
    /// Bounded revisit interval for deferred review arms (D4): a
    /// deferral still unresolved past this interval drops with
    /// Attention. Absent names the one-hour bound.
    #[serde(default = "default_review_arm_revisit_seconds")]
    pub review_arm_revisit_seconds: u64,
    /// Dispatch-side quiet window for review arms (D6): an arm waits
    /// this long after its last head update before the gate evaluates
    /// it. Absent names the five-minute window.
    #[serde(default = "default_review_arm_debounce_seconds")]
    pub review_arm_debounce_seconds: u64,
}

/// The validated Worker credential/egress surface returned by
/// [`Installation::worker_egress`]. Paths are absolute; host names are
/// lowercased bare host names.
#[derive(Debug, Clone)]
pub struct WorkerEgress {
    /// `env:`/`file:`/`command:` provider reference — shape-validated,
    /// never a resolved value.
    pub credential_ref: Option<String>,
    /// Absolute path to the non-secret provider configuration.
    pub provider_config: Option<PathBuf>,
    /// Bare host names the Worker CONNECT proxy may reach on 443.
    pub model_api_hosts: Vec<String>,
}

/// The validated verification sandbox surface returned by
/// [`Installation::verification_boundary`].
#[derive(Debug, Clone)]
pub struct VerificationBoundary {
    /// Absolute path to the pinned toolchain, when configured.
    pub toolchain: Option<PathBuf>,
    /// Absolute read-only dependency cache paths.
    pub cache_paths: Vec<PathBuf>,
    /// Installation-default verification egress hosts.
    pub egress_allowlist: Vec<String>,
    /// Installation-owned dependency mount declarations (#672).
    pub dependency_mounts: Vec<workloop_core::domain::DependencyMountDecl>,
}

/// The v2 Worker dispatch profile section of the installation record
/// (`docs/v0.3.md` §4, §14.8). Presence selects the complete
/// bound-request transport for requests not yet consumed; absence
/// keeps the recorded v1 argv-only launch. Unknown keys are refused:
/// a misspelled budget or capability key must surface as a load
/// error, never silently degrade the profile.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerDispatchSection {
    /// Absolute path to the supervisor-side local checkout of the
    /// bound repository — the read path base resolution and managed
    /// workspace preparation fetch from. The Worker never sees it.
    pub source_path: String,
    /// Per-request wire budget bounds; every field is a positive
    /// integer — `0` is never "unlimited".
    pub budget: WorkerDispatchBudgetSection,
    /// The approved invariant set InvariantCheck requests bind.
    /// Absent refuses every InvariantCheck dispatch as
    /// `request.invariant_set_missing`.
    #[serde(default)]
    pub invariant_set: Option<WorkerInvariantSetSection>,
    /// Additional approved invariant sets `adopt --invariant-set`
    /// may name for a per-Work stamp (#688). Together with
    /// `invariant_set` these form the approved registry the flag
    /// resolves against; set ids must be unique across the registry.
    #[serde(default)]
    pub invariant_sets: Vec<WorkerInvariantSetSection>,
    /// Capability floor every v2 declaration must cover; writer
    /// roles additionally require `workspace_write`.
    #[serde(default)]
    pub capabilities: Vec<String>,
}

/// The wire budget bounds inside [`WorkerDispatchSection`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerDispatchBudgetSection {
    pub max_turns: u64,
    pub max_report_bytes: u64,
    pub max_log_bytes: u64,
    pub max_verification_commands: u64,
    pub max_continuation_refs: u64,
}

/// The approved invariant set inside [`WorkerDispatchSection`]. A
/// changed set is a new `(id, revision)` pair — the retained request
/// body is immutable once written. An item may declare a mechanical
/// proof (`docs/evidence-gates.md`, #602).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerInvariantSetSection {
    pub id: String,
    pub revision: u64,
    pub items: Vec<workloop_core::worker_v2::InvariantItem>,
}

/// The validated v2 dispatch surface returned by
/// [`Installation::worker_dispatch`].
#[derive(Debug, Clone)]
pub struct WorkerDispatchProfile {
    /// Absolute path to the bound repository's local checkout.
    pub source_path: PathBuf,
    pub budget: WorkerDispatchBudgetSection,
    pub invariant_set: Option<WorkerInvariantSetSection>,
    /// The additional approved sets forming, with `invariant_set`,
    /// the registry `adopt --invariant-set` resolves against (#688).
    pub invariant_sets: Vec<WorkerInvariantSetSection>,
    /// Deduplicated capability floor, order preserved.
    pub capabilities: Vec<String>,
}

/// The selector binding for alternate admission. Presence selects the
/// alternate path. The section is deserialized from the installation
/// file's raw JSON inside `selection_policy` — a structurally malformed
/// block (missing or mistyped field, unknown key, non-array list,
/// out-of-range number) is a bounded config error for a selector run
/// only, never a load failure that could block manual submission.
/// Identity values are validated at the same boundary. Unknown keys are
/// refused rather than defaulted: a misspelled key must surface as the
/// bounded error, never silently degrade the policy (an ignored
/// `allowlist` typo would otherwise yield an accepted zero-proposal
/// run).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SelectorSection {
    /// Selector adapter identity stamped on every proposal.
    pub adapter: String,
    /// Revision of the policy document — part of proposal identity.
    #[serde(default)]
    pub policy_revision: u64,
    /// Repository ids (on this installation's host) the selector may
    /// propose from.
    #[serde(default)]
    pub allowlist: Vec<String>,
    /// Issues excluded from selection regardless of eligibility, in
    /// `repo:number` form like `submit --issue`. The number matches a
    /// fact's opaque IssueId or its repository-scoped display number,
    /// so an exclusion holds even when the adapter's IssueId is not
    /// the decimal number.
    #[serde(default)]
    pub excluded: Vec<String>,
    /// Bound on emitted proposals per selector run.
    #[serde(default = "default_max_proposals")]
    pub max_proposals: usize,
    /// Constraints every proposal's task input carries.
    #[serde(default)]
    pub task_constraints: Vec<String>,
    /// The verification argv every proposal's task input carries.
    #[serde(default)]
    pub verification_argv: Vec<String>,
    /// #855 additional verification commands after the primary
    /// `verification_argv` command in every admitted spec.
    #[serde(default)]
    pub additional_verification_argv: Vec<Vec<String>>,
    /// The writable output areas every proposal's spec declares
    /// (#672) — relative in-tree paths under the verified tree's
    /// grammar. Absent keeps the recorded read-only behavior.
    #[serde(default)]
    pub verification_writable_paths: Vec<String>,
    /// Permissions proposed Work will need — declared on the proposal
    /// (identity/policy provenance), never expanded, and not enforced
    /// or recorded by admission; capability coverage is Core's check.
    #[serde(default)]
    pub required_permissions: Vec<String>,
}

fn default_max_proposals() -> usize {
    10
}

/// The executor placement section of the installation record
/// (`docs/remote-executor.md` §2.2, #379). The version is explicit and
/// required — an absent or unknown `schema_version` is a hard
/// configuration error, never a silent default. Unknown keys are
/// refused: a misspelled role or endpoint field must surface as the
/// bounded error, never silently degrade the policy. The block is
/// parsed from the record's raw JSON inside `executor_placement`, so a
/// structurally malformed section fails the run path only.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementSection {
    /// The placement schema version this section was written under.
    /// Required: serde refuses the whole section when it is absent.
    pub schema_version: u32,
    /// The one static remote endpoint descriptor. Absent means the
    /// installation is local-only; a `remote` target without the
    /// descriptor is a configuration error.
    #[serde(default)]
    pub endpoint: Option<PlacementEndpointSection>,
    /// Per-role targets; an absent role names `local`.
    #[serde(default)]
    pub roles: PlacementRolesSection,
    /// The separate verification placement; absent names `local`.
    /// `remote` never runs the local verification runner — remote
    /// verification machinery is #383's.
    #[serde(default)]
    pub verification: Option<PlacementTarget>,
}

/// The per-role placement map inside [`PlacementSection`]. The role
/// set is closed — an unlisted key is refused as an unknown field, so
/// a misspelled role can never silently bind nothing.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementRolesSection {
    #[serde(default)]
    pub coding: Option<PlacementTarget>,
    #[serde(default)]
    pub fix: Option<PlacementTarget>,
    #[serde(default)]
    pub invariant_check: Option<PlacementTarget>,
    #[serde(default)]
    pub review: Option<PlacementTarget>,
}

/// The one static remote endpoint descriptor inside
/// [`PlacementSection`]: the versioned static address plus the
/// authentication binding (`docs/executor-transport-contract.md` §2).
/// Credential values never appear — only the opaque provider
/// references resolved at session use.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementEndpointSection {
    /// The installation identity the session challenge presents —
    /// the same value the endpoint's own configuration pins.
    pub installation_id: String,
    /// The configured endpoint identity the session binds.
    pub endpoint_id: String,
    /// Transport kind (`ssh`).
    pub kind: String,
    /// Bare host name the transport dials — a DNS name or an IPv4
    /// literal; an IPv6 literal is refused because its colons are not
    /// a host-name label.
    pub host: String,
    pub port: u16,
    /// The pinned `endpoint_identity_digest` — the authenticated
    /// principal the installation expects (64 lowercase hex; a digest,
    /// never a secret).
    pub expected_identity_digest: String,
    /// `env:`/`file:`/`command:` provider reference the endpoint
    /// credential resolves through at session use — never a value.
    pub endpoint_credential_ref: String,
    /// `env:`/`file:`/`command:` provider reference the coordinator
    /// credential resolves through at session use — never a value.
    pub coordinator_credential_ref: String,
    /// Executor protocol versions the installation accepts; absent
    /// defaults to the reference `taisan.executor/1` — the same
    /// default the endpoint configuration applies.
    #[serde(default = "default_allowed_protocols")]
    pub allowed_protocols: Vec<String>,
    /// Per-request transfer limits this endpoint admits (contract §8,
    /// #670): absent or partially-specified fields keep the documented
    /// defaults — an existing configuration's bound never changes
    /// implicitly. Validation happens in `placement_endpoint`: zero
    /// values refuse the section.
    #[serde(default)]
    pub limits: PlacementEndpointLimitsSection,
    /// The execution-slot bound this endpoint admits at once (#696,
    /// contract §4): how many Invocations — Worker and `verify-task/1`
    /// share the one pool — may run concurrently. Absent means 1, the
    /// historical single-slot semantics; a present 0 refuses the
    /// section in `placement_endpoint` — a bound that admits no
    /// Invocation can never be honored.
    #[serde(default)]
    pub max_concurrent_invocations: Option<u32>,
}

/// The `limits` sub-table inside [`PlacementEndpointSection`]: every
/// field is optional and falls back to [`ExecutorLimits::default`]
/// — the constants requests bound before this section existed already
/// run under. Unknown keys refuse the section rather than binding a
/// misspelled limit as silently-absent.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementEndpointLimitsSection {
    #[serde(default)]
    pub max_input_bytes: Option<u64>,
    #[serde(default)]
    pub max_output_bytes: Option<u64>,
    #[serde(default)]
    pub max_item_count: Option<u64>,
    #[serde(default)]
    pub operation_timeout_ms: Option<u64>,
}

fn default_allowed_protocols() -> Vec<String> {
    vec![workloop_core::executor::EXECUTOR_PROTOCOL_V1.to_string()]
}

fn default_host_instance() -> String {
    "host-local".into()
}
fn default_repository() -> String {
    "local-repo".into()
}
fn default_adapter() -> String {
    "fixture".into()
}
fn default_capacity() -> u32 {
    1
}
fn default_workspace_root() -> String {
    "workspaces".into()
}
fn default_reviewer() -> String {
    "both".into()
}
fn default_review_arm_revisit_seconds() -> u64 {
    3600
}
fn default_review_arm_debounce_seconds() -> u64 {
    300
}

fn uuidish() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("{nanos:x}-{}", std::process::id())
}

/// The `verification_argv[N]` grammar a mechanical-proof requirement
/// must satisfy at the configuration boundary — a requirement that
/// cannot equal a minted string would silently never satisfy the
/// item's proof, so a non-canonical index refuses the same as a
/// mistyped one. The single grammar definition lives in
/// `workloop_core::domain::verification_requirement_index`.
fn verification_requirement_index(value: &str) -> Option<usize> {
    workloop_core::domain::verification_requirement_index(value)
}

/// A `worker_dispatch` identifier (invariant id/item, capability
/// name): non-empty, bounded, and free of control characters — the
/// value is matched verbatim against a worker declaration or bound
/// into a request, so a malformed entry is a configuration error at
/// this boundary rather than a dispatch-time mystery.
fn check_dispatch_token<'a>(
    kind: &str,
    value: &'a str,
    max_bytes: usize,
) -> Result<&'a str, String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(format!("installation {kind}: must not be empty"));
    }
    if trimmed.len() > max_bytes {
        return Err(format!("installation {kind}: exceeds {max_bytes} bytes"));
    }
    if trimmed.chars().any(|c| c.is_control()) {
        return Err(format!(
            "installation {kind}: control characters are refused"
        ));
    }
    Ok(trimmed)
}

/// Validate and normalize one approved invariant set — the
/// `worker_dispatch.invariant_set` default and every
/// `worker_dispatch.invariant_sets` registry entry (#688) pass the
/// same boundary: bounded id, at least one item, unique item ids, and
/// canonical `verification_argv[N]` mechanical requirements. `path`
/// is the dotted config path diagnostics name.
fn validate_invariant_set_section(
    set: &mut WorkerInvariantSetSection,
    path: &str,
) -> Result<(), String> {
    set.id = check_dispatch_token(&format!("{path}.id"), &set.id, 256)?.to_string();
    if set.items.is_empty() {
        return Err(format!(
            "installation {path}.items: must name at least one invariant"
        ));
    }
    let mut seen_items = std::collections::HashSet::new();
    for item in &mut set.items {
        let (id, proof) = match item {
            workloop_core::worker_v2::InvariantItem::Id(id) => (id, None),
            workloop_core::worker_v2::InvariantItem::Bound(body) => {
                (&mut body.id, Some(&mut body.proof))
            }
        };
        *id = check_dispatch_token(&format!("{path}.items"), id, 256)?.to_string();
        // Both member forms share one id namespace:
        // assessment keys the proven map and the coverage
        // check by item id, so a repeated id — a bare
        // `Id("x")` shadowing a `Bound{id:"x"}` — would let
        // one proof or one claim silently certify two
        // declared slots. Refuse on the normalized id; a
        // newly minted set is written verbatim from this
        // profile, so this boundary is the only place that
        // can reject it.
        if !seen_items.insert(id.clone()) {
            return Err(format!(
                "installation {path}.items: \
                 invariant `{id}` is declared twice — each approved \
                 invariant id names one item"
            ));
        }
        if let Some(proof) = proof {
            if proof.mechanical.is_empty() {
                return Err(format!(
                    "installation {path}.items: \
                     mechanical proof must name at least one requirement"
                ));
            }
            let mut seen = std::collections::HashSet::new();
            for requirement in &mut proof.mechanical {
                *requirement =
                    check_dispatch_token(&format!("{path}.items"), requirement, 256)?.to_string();
                if !seen.insert(requirement.clone()) {
                    return Err(format!(
                        "installation {path}.items: \
                         mechanical proof requirement `{requirement}` is declared \
                         twice — each named requirement is bound once"
                    ));
                }
                // Canonical form is the only check this
                // boundary can make: the index counts a
                // *producing* spec's argv under whatever
                // bound was in force when the run recorded,
                // and retained results keep their minted
                // requirement string verbatim across bound
                // changes — a `verification_argv[5]` a
                // v1-produced artifact still carries is a
                // satisfiable binding, not a load error.
                // An index that names no recorded result
                // degrades to the checker path, which the
                // proof contract already defines.
                if verification_requirement_index(requirement).is_none() {
                    return Err(format!(
                        "installation {path}.items: \
                         mechanical proof requirement `{requirement}` is not a \
                         `verification_argv[N]` requirement"
                    ));
                }
            }
        }
    }
    Ok(())
}

/// The approved-set scope `worker_dispatch` declares (#688): the
/// default `invariant_set` plus every `invariant_sets` registry
/// entry — each entry validates under the same boundary as the
/// default, and set ids are unique across the registry (a named
/// resolution that could mean two sets is a configuration error,
/// never an ambiguous pick). `worker_dispatch()` and
/// `workloop_config()` resolve through this one boundary so the
/// stamped sets and the request-minting sets can never diverge.
fn validate_invariant_registry(
    section: &WorkerDispatchSection,
) -> Result<
    (
        Option<WorkerInvariantSetSection>,
        Vec<WorkerInvariantSetSection>,
    ),
    String,
> {
    let invariant_set = match &section.invariant_set {
        None => None,
        Some(set) => {
            let mut set = set.clone();
            validate_invariant_set_section(&mut set, "worker_dispatch.invariant_set")?;
            Some(set)
        }
    };
    let mut invariant_sets = Vec::with_capacity(section.invariant_sets.len());
    let mut seen_set_ids: std::collections::HashSet<String> =
        invariant_set.iter().map(|set| set.id.clone()).collect();
    for set in &section.invariant_sets {
        let mut set = set.clone();
        validate_invariant_set_section(&mut set, "worker_dispatch.invariant_sets")?;
        if !seen_set_ids.insert(set.id.clone()) {
            return Err(format!(
                "installation worker_dispatch.invariant_sets: \
                 invariant set id `{}` is declared twice — each approved \
                 set id names one set",
                set.id
            ));
        }
        invariant_sets.push(set);
    }
    Ok((invariant_set, invariant_sets))
}

/// The unique scratch name the complete content is staged under before
/// it is published. Uniqueness matters: a crashed writer's leftover
/// scratch must never block a later first write. The pid distinguishes
/// concurrent processes, the counter distinguishes threads sharing one
/// pid (equal nanos collide), and nanos distinguishes a crashed
/// writer's leftover from a later attempt.
fn scratch_path(path: &Path) -> PathBuf {
    static SCRATCH_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = SCRATCH_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    path.with_file_name(format!(
        ".{name}.{}.{seq}.{nanos:x}.tmp",
        std::process::id()
    ))
}

/// Read the config at `path`. `Ok(None)` means the name is absent.
/// Any present file this loader did not produce is reported, never
/// deleted: an empty or malformed file can only be foreign (a first
/// write publishes only complete content), and reclaiming it by
/// unlinking could race a concurrent publisher and remove a live
/// config. The operator removes such a file to reinitialize.
fn read(path: &Path) -> Result<Option<Installation>, String> {
    match std::fs::read_to_string(path) {
        Ok(text) if text.trim().is_empty() => Err(format!(
            "config: {} exists but is empty — remove it to reinitialize",
            path.display()
        )),
        Ok(text) => serde_json::from_str(&text)
            .map(Some)
            .map_err(|e| format!("config: {e}")),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("config read: {e}")),
    }
}

/// Directory fsync is not portable: not every platform or filesystem
/// implements it (macOS returns `EINVAL` for `fsync(2)` on a directory).
/// The file itself is already published, so only the crash durability
/// of the directory entry is lost, never the config.
fn dir_sync_unsupported(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::InvalidInput | std::io::ErrorKind::Unsupported
    )
}

/// Make a freshly published directory entry durable. Renaming or
/// linking a file only updates the directory; without syncing it, a
/// power loss can leave the old directory contents even though the
/// file's own data survived. A platform that cannot sync directories
/// is not a publish failure (see `dir_sync_unsupported`).
fn sync_parent(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        match std::fs::File::open(parent).and_then(|dir| dir.sync_all()) {
            Err(e) if dir_sync_unsupported(&e) => Ok(()),
            outcome => outcome,
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(())
    }
}

/// The advisory lock every publisher of `path` takes. Creation is
/// harmless-if-present: the file is a rendezvous point, not state, so a
/// leftover from a crashed writer never blocks a later first write.
fn lock_path(path: &Path) -> PathBuf {
    let name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    path.with_file_name(format!(".{name}.lock"))
}

/// Serialize publishers across threads and processes. `flock`-style
/// locks are released by the OS when the holder exits, so a crash cannot
/// leave the lock held; the lock file itself is deliberately kept
/// because unlinking it while another writer waits would let a third
/// writer create a different inode and bypass the lock.
fn lock_publish(path: &Path) -> Result<std::fs::File, String> {
    let lock_path = lock_path(path);
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&lock_path)
        .map_err(|e| format!("config lock: {e}"))?;
    file.lock().map_err(|e| format!("config lock: {e}"))?;
    Ok(file)
}

/// Publish the complete scratch file at `path`. Publishers serialize on
/// a sibling lock file, so only one can attempt the publish at a time
/// and the no-hard-link fallback can safely check for a winner before
/// renaming without a concurrent publisher landing in between. A hard
/// link is the preferred atomic publish: `AlreadyExists` means a
/// concurrent first writer won, so this writer adopts that complete
/// file. Filesystems without hard links (some FAT/exFAT, SMB/CIFS, or
/// FUSE mounts) fall back to a same-directory rename, which is still
/// atomic and still publishes only complete content; a winner that
/// appeared before the rename is adopted rather than overwritten.
/// Either way the parent directory is synced so the new name survives a
/// crash.
fn publish_with(
    path: &Path,
    scratch: &Path,
    link: impl Fn(&Path, &Path) -> std::io::Result<()>,
) -> Result<(), String> {
    let _publish_lock = lock_publish(path)?;
    match link(scratch, path) {
        Ok(()) => {
            let _ = std::fs::remove_file(scratch);
            sync_parent(path).map_err(|e| format!("config dir sync: {e}"))
        }
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            // Lost the create race: the winner's file is complete by the
            // same publish rule, so adopt it.
            let _ = std::fs::remove_file(scratch);
            Ok(())
        }
        Err(link_err) => match read(path) {
            Ok(Some(_)) => {
                let _ = std::fs::remove_file(scratch);
                Ok(())
            }
            Ok(None) => {
                std::fs::rename(scratch, path).map_err(|e| {
                    let _ = std::fs::remove_file(scratch);
                    format!("config publish: hard link failed ({link_err}); rename failed: {e}")
                })?;
                sync_parent(path).map_err(|e| format!("config dir sync: {e}"))
            }
            Err(e) => {
                let _ = std::fs::remove_file(scratch);
                Err(e)
            }
        },
    }
}

/// Read the installation config at `path` without creating it:
/// `Ok(None)` when the name is absent, `Err` when a present file is
/// foreign (empty or malformed — the same refusal `read` documents).
/// Read-only consumers that must never auto-create the record — like
/// `check`'s verification boundary-path inspection (#469) — use this
/// rather than [`load_or_create`].
pub fn load_existing(path: &Path) -> Result<Option<Installation>, String> {
    read(path)
}

/// Read the installation config, creating it with a fresh stable actor
/// id on first use. Creation is publish-by-link: the complete content
/// is written to a scratch file and then atomically hard-linked into
/// place. `hard_link` fails `AlreadyExists` when a concurrent first
/// writer won, so exactly one complete file lands and every loser
/// adopts it — CLI and TUI converge on one actor identity. A reader
/// only ever observes the absent name or a complete file: a partial or
/// empty view of a live write is impossible, so no reader may unlink a
/// live writer's file, and a crashed writer leaves only a scratch file
/// (plus the inert publish lock), never a broken config. On filesystems
/// without hard links the same atomic publish falls back to a rename
/// (see `publish_with`), still serialized by the publish lock.
pub fn load_or_create(path: &Path) -> Result<Installation, String> {
    load_or_create_with(path, |from, to| std::fs::hard_link(from, to))
}

fn load_or_create_with(
    path: &Path,
    link: impl Fn(&Path, &Path) -> std::io::Result<()>,
) -> Result<Installation, String> {
    if let Some(installation) = read(path)? {
        return Ok(installation);
    }
    let installation = Installation {
        actor_id: format!("actor-{}", uuidish()),
        actor_kind: "human".into(),
        host_instance: default_host_instance(),
        repository: default_repository(),
        adapter: default_adapter(),
        // The adapter contract version this installation negotiates;
        // version 0 is never a valid binding (docs/installation-config).
        contract_version: 1,
        // The default fixture adapter supports reads plus the publication
        // writes a recorded intent may need; operators narrow this list to
        // least privilege for a real installation.
        capabilities: vec![
            "repository_read".into(),
            "push_ref".into(),
            "change_request_create".into(),
            "change_request_read".into(),
            "change_request_update".into(),
            "comment_write".into(),
            "checks_read".into(),
            "review_findings_read".into(),
            "issue_read".into(),
        ],
        // A binding requires at least one role: the default installation
        // publishes through a single fixture actor.
        host_actors: [("publication".into(), "fixture-agent".into())]
            .into_iter()
            .collect(),
        host_credentials: std::collections::BTreeMap::new(),
        capabilities_required: std::collections::BTreeMap::new(),
        required_checks: vec![],
        capacity: default_capacity(),
        worker_argv: vec![],
        worker_isolation_profile: None,
        worker_credential_ref: None,
        worker_provider_config: None,
        worker_model_api_hosts: vec![],
        worker_dispatch: None,
        verification_toolchain: None,
        verification_cache_paths: vec![],
        verification_egress_allowlist: vec![],
        verification_dependency_mounts: vec![],
        workspace_root: default_workspace_root(),
        allowed_effects: None,
        budget: None,
        lanes: None,
        policy: None,
        loop_config: None,
        retention: None,
        reconcile: None,
        maintenance: None,
        selector: None,
        placement: None,
        reviewer: default_reviewer(),
        review_arm_revisit_seconds: default_review_arm_revisit_seconds(),
        review_arm_debounce_seconds: default_review_arm_debounce_seconds(),
    };
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("config dir: {e}"))?;
    }
    let text = serde_json::to_string_pretty(&installation).map_err(|e| format!("config: {e}"))?;
    let scratch = scratch_path(path);
    {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&scratch)
            .map_err(|e| format!("config scratch: {e}"))?;
        file.write_all(text.as_bytes())
            .and_then(|()| file.sync_all())
            .map_err(|e| format!("config scratch write: {e}"))?;
    }
    publish_with(path, &scratch, link)?;
    // Return the file that actually won the publish, not necessarily the
    // record this process staged: concurrent first writers must all
    // report the one identity the installation now holds.
    read(path)?.ok_or_else(|| "config: first writer's file vanished".into())
}

impl Installation {
    /// The loop-driver settings, falling back to the approved defaults
    /// when the file carries no `loop` section.
    pub fn loop_settings(&self) -> LoopConfig {
        self.loop_config.clone().unwrap_or_default()
    }

    /// The retention sweep settings, falling back to the approved
    /// defaults when the file carries no `retention` section.
    pub fn retention_settings(&self) -> RetentionConfig {
        self.retention.clone().unwrap_or_default()
    }

    /// The per-class maintenance sub-budgets (#329), falling back to
    /// the approved defaults when the file carries no `maintenance`
    /// section. Every value is seconds of wall clock inside one pass;
    /// `0` is refused — a zero window is not "unlimited" — and a value
    /// past `i64::MAX` is refused, since the pass adds the budget to a
    /// signed clock read.
    pub fn maintenance_settings(&self) -> Result<MaintenanceConfig, String> {
        let m = self.maintenance.clone().unwrap_or_default();
        let budgets = [
            m.source_refresh_seconds,
            m.review_coverage_seconds,
            m.host_outbox_seconds,
            m.arm_revisit_seconds,
            m.recovery_scheduling_seconds,
            m.retention_sweep_seconds,
            m.attention_derivation_seconds,
        ];
        if budgets.contains(&0) {
            return Err("maintenance sub-budgets (source_refresh_seconds, \
                 review_coverage_seconds, host_outbox_seconds, \
                 arm_revisit_seconds, recovery_scheduling_seconds, \
                 retention_sweep_seconds, attention_derivation_seconds) \
                 must all be > 0"
                .into());
        }
        // The pass adds a budget to a signed clock read — a value past
        // `i64::MAX` would wrap the class deadline into the past and
        // cut its phase on every item, so it is refused like `0`.
        if budgets.iter().any(|b| *b > i64::MAX as u64) {
            return Err("maintenance sub-budgets must each fit a signed \
                 wall-clock addition"
                .into());
        }
        Ok(m)
    }

    /// The validated coverage-reconciler settings
    /// (`docs/review-arming.md` §6). Absent `reconcile.repositories`
    /// resolves to the installation's managed set — the bound
    /// repository plus every selector-allowlist repository (D5); an
    /// explicit list is parsed at this boundary so a malformed
    /// repository id surfaces as the `Err` the caller holds — the
    /// coverage phase's bounded `config_error` — never a config-load
    /// failure.
    pub fn reconcile_settings(&self) -> Result<ReconcileSettings, String> {
        let section = self.reconcile.clone().unwrap_or_default();
        if section.max_repositories_per_tick == 0 || section.max_pulls_per_repository == 0 {
            return Err("reconcile bounds (max_repositories_per_tick, \
                 max_pulls_per_repository) must all be > 0"
                .into());
        }
        let repositories = match &section.repositories {
            Some(ids) => {
                let host = self.host_instance_id()?;
                let mut set = BTreeSet::new();
                for id in ids {
                    set.insert(RepositoryRef::new(
                        host.clone(),
                        RepositoryId::new(id.clone()).map_err(|e| {
                            format!("installation reconcile.repositories[{id}]: {e}")
                        })?,
                    ));
                }
                set.into_iter().collect()
            }
            None => self.managed_repositories()?,
        };
        Ok(ReconcileSettings {
            repositories,
            max_repositories_per_tick: section.max_repositories_per_tick,
            max_pulls_per_repository: section.max_pulls_per_repository,
        })
    }

    /// The repositories this installation manages (D5): its bound
    /// repository plus the selector allowlist — the set the reconciler
    /// scans when `reconcile.repositories` is not configured.
    fn managed_repositories(&self) -> Result<Vec<RepositoryRef>, String> {
        let host = self.host_instance_id()?;
        let mut set = BTreeSet::new();
        set.insert(RepositoryRef::new(
            host,
            RepositoryId::new(self.repository.clone())
                .map_err(|e| format!("installation repository: {e}"))?,
        ));
        if let Some((_, policy)) = self.selection_policy()? {
            set.extend(policy.allowlist);
        }
        Ok(set.into_iter().collect())
    }

    /// The stable actor identity every adapter's requests carry.
    pub fn actor(&self) -> Actor {
        Actor {
            kind: match self.actor_kind.as_str() {
                "automation" => ActorKind::Automation,
                _ => ActorKind::Human,
            },
            external_id: self.actor_id.clone(),
        }
    }

    /// The configured capability floor for `role` — every name
    /// validated against the closed host vocabulary at read, like
    /// `capabilities`: a misspelled requirement fails closed here,
    /// never silently drops out of the launch gate's question set.
    /// A capability whose contract operation has no `HostAction`
    /// variant fails the same way (#837): the requirement is
    /// unsatisfiable on every transport, so it is a configuration
    /// error at this boundary, not a per-launch refusal.
    pub fn capability_floor(
        &self,
        role: ActorRole,
    ) -> Result<std::collections::BTreeSet<HostCapability>, String> {
        let mut floor = std::collections::BTreeSet::new();
        for name in self
            .capabilities_required
            .get(role.name())
            .into_iter()
            .flatten()
        {
            let capability = HostCapability::from_name(name).ok_or_else(|| {
                format!(
                    "installation capabilities_required.{}: unknown '{name}'",
                    role.name()
                )
            })?;
            if let Some(operation) = capability.unimplemented_operation() {
                return Err(format!(
                    "installation capabilities_required.{}: '{name}' names contract operation \
                     '{operation}', which has no HostAction variant — no transport can satisfy \
                     the requirement",
                    role.name()
                ));
            }
            floor.insert(capability);
        }
        Ok(floor)
    }

    /// The approved isolation profile the installation names, or the
    /// reference profile when the key is absent. The registry is
    /// closed — a name outside it is a misconfiguration that fails
    /// closed here, never a silent downgrade to unprofiled launches.
    pub fn worker_isolation_profile(
        &self,
    ) -> Result<workloop_core::worker::IsolationProfile, String> {
        match &self.worker_isolation_profile {
            None => Ok(workloop_core::worker::default_isolation_profile()),
            // The contract-harness profile declares no sandbox
            // primitive: an installation naming it would run every
            // launch uncontained — test evidence only, never a
            // production boundary (`docs/v0.3.md` §14).
            Some(id) if id == workloop_core::worker::FIXTURE_ISOLATION_PROFILE_ID => Err(format!(
                "installation worker_isolation_profile '{id}' names the contract-harness \
                     profile, whose launches never prove namespace enforcement — production \
                     installs must name a profile with a sandbox primitive"
            )),
            Some(id) => workloop_core::worker::isolation_profile(id).ok_or_else(|| {
                let approved: Vec<&str> =
                    workloop_core::worker::approved_isolation_profile_ids().collect();
                format!(
                    "installation worker_isolation_profile '{id}' is not an approved profile \
                     (approved: {})",
                    approved.join(", ")
                )
            }),
        }
    }

    /// The validated Worker credential/egress surface
    /// (`docs/v0.3.md` §14.3–§14.4). Every entry is shape-checked at
    /// this boundary: the credential reference must parse as a known
    /// provider (its value is never resolved or echoed here), the
    /// provider config must be an absolute path, and every egress entry
    /// must be a bare host name disjoint from the verification
    /// allowlist and the bound repository host — overlap is a
    /// configuration error, never a widened grant. Absent credential
    /// and empty hosts are valid: they mean no runtime credential and
    /// deny-all Worker egress, the strictest profile.
    pub fn worker_egress(&self) -> Result<WorkerEgress, String> {
        if let Some(reference) = &self.worker_credential_ref {
            workloop_core::credential::CredentialProvider::parse_str(reference)
                .map_err(|rule| format!("installation worker_credential_ref: {rule}"))?;
        }
        let provider_config = match &self.worker_provider_config {
            None => None,
            Some(path) => {
                let path = std::path::PathBuf::from(path);
                if !path.is_absolute() {
                    return Err(
                        "installation worker_provider_config: must be an absolute path".into(),
                    );
                }
                Some(path)
            }
        };
        let mut model_api_hosts = Vec::new();
        for entry in &self.worker_model_api_hosts {
            let host = entry.trim().to_lowercase();
            if !workloop_core::executor::is_bare_host_name(&host) {
                return Err(format!(
                    "installation worker_model_api_hosts: '{entry}' is not a bare host name"
                ));
            }
            if !model_api_hosts.contains(&host) {
                model_api_hosts.push(host);
            }
        }
        let repository_host = canonical_host_instance(&self.host_instance).to_lowercase();
        if model_api_hosts.contains(&repository_host) {
            return Err(
                "installation worker_model_api_hosts: a model-API host may not name the \
                 bound repository host"
                    .into(),
            );
        }
        for entry in &self.verification_egress_allowlist {
            let host = entry.trim().to_lowercase();
            if model_api_hosts.contains(&host) {
                return Err(format!(
                    "installation worker_model_api_hosts: '{host}' is also a verification \
                     egress host — the two policies must be disjoint"
                ));
            }
        }
        Ok(WorkerEgress {
            credential_ref: self.worker_credential_ref.clone(),
            provider_config,
            model_api_hosts,
        })
    }

    /// The validated verification sandbox surface
    /// (`docs/v0.3.md` §14.5): absolute toolchain/cache paths and the
    /// installation-default egress allowlist of bare host names. The
    /// effective per-command set adds the request's declared
    /// `verification_egress_hosts` at dispatch; it never contains a
    /// model-API host (checked by [`Self::worker_egress`]).
    pub fn verification_boundary(&self) -> Result<VerificationBoundary, String> {
        let toolchain = match &self.verification_toolchain {
            None => None,
            Some(path) => {
                let path = std::path::PathBuf::from(path);
                if !path.is_absolute() {
                    return Err(
                        "installation verification_toolchain: must be an absolute path".into(),
                    );
                }
                Some(path)
            }
        };
        let mut cache_paths = Vec::new();
        for entry in &self.verification_cache_paths {
            let path = std::path::PathBuf::from(entry);
            if !path.is_absolute() {
                return Err(format!(
                    "installation verification_cache_paths: '{entry}' must be an absolute path"
                ));
            }
            cache_paths.push(path);
        }
        let mut allowlist = Vec::new();
        for entry in &self.verification_egress_allowlist {
            let host = entry.trim().to_lowercase();
            if !workloop_core::executor::is_bare_host_name(&host) {
                return Err(format!(
                    "installation verification_egress_allowlist: '{entry}' is not a bare host name"
                ));
            }
            if !allowlist.contains(&host) {
                allowlist.push(host);
            }
        }
        // #672: dependency-mount declarations take the writable-path
        // grammar for both in-tree members — plus an absolute,
        // non-symlinked provisioning root — and two declarations may
        // never nest.
        let mut dependency_mounts = Vec::new();
        if self.verification_dependency_mounts.len()
            > workloop_core::domain::MAX_VERIFICATION_WRITABLE_PATHS
        {
            return Err(format!(
                "installation verification_dependency_mounts: exceeds the {}-entry bound",
                workloop_core::domain::MAX_VERIFICATION_WRITABLE_PATHS
            ));
        }
        for (i, mount) in self.verification_dependency_mounts.iter().enumerate() {
            workloop_core::domain::validate_verification_writable_path(&mount.tree_path).map_err(
                |e| format!("installation verification_dependency_mounts[{i}].tree_path: {e}"),
            )?;
            workloop_core::domain::validate_verification_writable_path(&mount.key_file).map_err(
                |e| format!("installation verification_dependency_mounts[{i}].key_file: {e}"),
            )?;
            if !mount.source_root.is_absolute() {
                return Err(format!(
                    "installation verification_dependency_mounts[{i}].source_root: \
                     must be an absolute path"
                ));
            }
            if mount.source_root.is_symlink() {
                return Err(format!(
                    "installation verification_dependency_mounts[{i}].source_root: \
                     must not be a symlink"
                ));
            }
            for other in self.verification_dependency_mounts.iter().skip(i + 1) {
                if other.tree_path == mount.tree_path
                    || other
                        .tree_path
                        .starts_with(&format!("{}/", mount.tree_path))
                    || mount
                        .tree_path
                        .starts_with(&format!("{}/", other.tree_path))
                {
                    return Err(format!(
                        "installation verification_dependency_mounts[{i}]: nests with another entry"
                    ));
                }
            }
            dependency_mounts.push(mount.clone());
        }
        Ok(VerificationBoundary {
            toolchain,
            cache_paths,
            egress_allowlist: allowlist,
            dependency_mounts,
        })
    }

    /// The validated v2 Worker dispatch profile
    /// (`docs/v0.3.md` §4, §14.8). `None` means the installation keeps
    /// the recorded v1 argv-only launch. A present section is
    /// validated at this boundary: the source path must be absolute,
    /// every budget bound a positive integer, the invariant set
    /// complete, and capability names sane — a malformed section is a
    /// configuration error, never a partially enforced profile. The
    /// section also requires `worker_argv`: a dispatch profile with
    /// no worker to dispatch to is incomplete configuration.
    pub fn worker_dispatch(&self) -> Result<Option<WorkerDispatchProfile>, String> {
        let Some(section) = &self.worker_dispatch else {
            return Ok(None);
        };
        if self.worker_argv.is_empty() {
            return Err(
                "installation worker_dispatch requires worker_argv — a dispatch \
                 profile with no worker to launch is incomplete"
                    .into(),
            );
        }
        let source_path = PathBuf::from(&section.source_path);
        if !source_path.is_absolute() {
            return Err(
                "installation worker_dispatch.source_path: must be an absolute path".into(),
            );
        }
        let budget = &section.budget;
        for (name, value) in [
            ("max_turns", budget.max_turns),
            ("max_report_bytes", budget.max_report_bytes),
            ("max_log_bytes", budget.max_log_bytes),
            (
                "max_verification_commands",
                budget.max_verification_commands,
            ),
            ("max_continuation_refs", budget.max_continuation_refs),
        ] {
            if value == 0 {
                return Err(format!(
                    "installation worker_dispatch.budget.{name}: must be a positive integer"
                ));
            }
        }
        let (invariant_set, invariant_sets) = validate_invariant_registry(section)?;
        let mut capabilities: Vec<String> = Vec::new();
        for entry in &section.capabilities {
            let entry = check_dispatch_token("worker_dispatch.capabilities", entry, 128)?;
            if !capabilities.iter().any(|c| c.as_str() == entry) {
                capabilities.push(entry.to_string());
            }
        }
        Ok(Some(WorkerDispatchProfile {
            source_path,
            budget: budget.clone(),
            invariant_set,
            invariant_sets,
            capabilities,
        }))
    }

    /// The validated executor-placement policy (`docs/remote-executor.md`
    /// §2.2, #379) every admitted request binds at dispatch. An absent
    /// section resolves to the implicit all-local policy — the v0.3
    /// behavior with no new mandatory configuration. A present section
    /// is fail-closed: the raw JSON must parse under
    /// `deny_unknown_fields`, `schema_version` must name the version
    /// this build reads, every credential reference must resolve
    /// through a known provider shape, and a `remote` target requires
    /// both the endpoint descriptor and `worker_dispatch` — the
    /// complete bound-request transport is the only remote dispatch
    /// path. Validation happens here, never at file load or
    /// `workloop_config` resolution: a malformed section's bounded
    /// error rides the config to the dispatch boundary — admission
    /// refuses to bind under it — instead of failing every command.
    pub fn executor_placement(&self) -> Result<PlacementPolicy, String> {
        let Some(raw) = &self.placement else {
            return Ok(PlacementPolicy::default());
        };
        let section: PlacementSection = serde_json::from_value(raw.clone())
            .map_err(|e| format!("installation placement: {e}"))?;
        if section.schema_version != PLACEMENT_SCHEMA_VERSION {
            return Err(format!(
                "installation placement.schema_version: unsupported {} — \
                 this build reads {PLACEMENT_SCHEMA_VERSION}",
                section.schema_version
            ));
        }
        let roles = section.roles;
        let targets = [
            ("coding", roles.coding.unwrap_or(PlacementTarget::Local)),
            ("fix", roles.fix.unwrap_or(PlacementTarget::Local)),
            (
                "invariant_check",
                roles.invariant_check.unwrap_or(PlacementTarget::Local),
            ),
            ("review", roles.review.unwrap_or(PlacementTarget::Local)),
            (
                "verification",
                section.verification.unwrap_or(PlacementTarget::Local),
            ),
        ];
        let endpoint = match &section.endpoint {
            None => None,
            Some(e) => Some(self.placement_endpoint(e)?),
        };
        if targets.iter().any(|(_, t)| *t == PlacementTarget::Remote) {
            if endpoint.is_none() {
                return Err("installation placement: a remote target requires the \
                     endpoint descriptor"
                    .into());
            }
            if self.worker_dispatch.is_none() {
                return Err("installation placement: a remote target requires \
                     worker_dispatch — the complete bound-request transport \
                     is the only remote dispatch path"
                    .into());
            }
        }
        let mut policy = PlacementPolicy {
            schema_version: section.schema_version,
            config_digest: String::new(),
            endpoint,
            coding: targets[0].1,
            fix: targets[1].1,
            invariant_check: targets[2].1,
            review: targets[3].1,
            verification: targets[4].1,
        };
        policy.config_digest = policy.digest();
        Ok(policy)
    }

    /// Validate one configured endpoint descriptor into the
    /// self-contained [`BoundEndpoint`] the policy — and every remote
    /// binding — carries. Every field is checked at this boundary: a
    /// malformed value is a hard configuration error, never a
    /// partially bound endpoint that fails later in the dispatch seam.
    /// Credential references are shape-checked as provider references
    /// only — never resolved, never echoed on a refusal.
    fn placement_endpoint(
        &self,
        section: &PlacementEndpointSection,
    ) -> Result<BoundEndpoint, String> {
        if !TRANSPORT_KINDS.contains(&section.kind.as_str()) {
            return Err(format!(
                "installation placement.endpoint.kind: unknown transport \
                 '{}' — expected one of {}",
                section.kind,
                TRANSPORT_KINDS.join(", ")
            ));
        }
        let installation_id = check_dispatch_token(
            "placement.endpoint.installation_id",
            &section.installation_id,
            256,
        )?
        .to_string();
        let endpoint_id =
            check_dispatch_token("placement.endpoint.endpoint_id", &section.endpoint_id, 256)?
                .to_string();
        let host = section.host.trim().to_lowercase();
        if !workloop_core::executor::is_bare_host_name(&host) {
            return Err("installation placement.endpoint.host: is not a bare host name".into());
        }
        if section.port == 0 {
            return Err("installation placement.endpoint.port: 0 is not a port".into());
        }
        let digest = &section.expected_identity_digest;
        if digest.len() != 64
            || !digest
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            return Err("installation placement.endpoint.expected_identity_digest: \
                 is not 64 lowercase hex"
                .into());
        }
        CredentialProvider::parse_str(&section.endpoint_credential_ref).map_err(|rule| {
            format!("installation placement.endpoint.endpoint_credential_ref: {rule}")
        })?;
        CredentialProvider::parse_str(&section.coordinator_credential_ref).map_err(|rule| {
            format!("installation placement.endpoint.coordinator_credential_ref: {rule}")
        })?;
        let mut allowed_protocols = Vec::with_capacity(section.allowed_protocols.len());
        for entry in &section.allowed_protocols {
            let entry = check_dispatch_token("placement.endpoint.allowed_protocols", entry, 128)?;
            if !allowed_protocols.iter().any(|p: &String| p == entry) {
                allowed_protocols.push(entry.to_string());
            }
        }
        if allowed_protocols.is_empty() {
            return Err("installation placement.endpoint.allowed_protocols: must \
                 accept at least one executor protocol version"
                .into());
        }
        // The per-request limits this endpoint admits (contract §8,
        // #670): every supplied field must be nonzero — a zero bound
        // could never be honored and refusing it here beats sealing an
        // impossible launch configuration into a durable binding.
        // Absent fields resolve to the documented defaults, and an
        // absurdly large value is admitted deliberately: the endpoint's
        // own storage bound still refuses impossible capacity at
        // prepare, and an inflated bound is an operator's explicit
        // choice, never an implicit one.
        let limits = {
            let defaults = workloop_core::executor::ExecutorLimits::default();
            let field = |name: &str, value: Option<u64>, default: u64| -> Result<u64, String> {
                match value {
                    Some(0) => Err(format!(
                        "installation placement.endpoint.limits.{name}: 0 is not a usable bound"
                    )),
                    Some(v) => Ok(v),
                    None => Ok(default),
                }
            };
            workloop_core::executor::ExecutorLimits {
                max_input_bytes: field(
                    "max_input_bytes",
                    section.limits.max_input_bytes,
                    defaults.max_input_bytes,
                )?,
                max_output_bytes: field(
                    "max_output_bytes",
                    section.limits.max_output_bytes,
                    defaults.max_output_bytes,
                )?,
                max_item_count: field(
                    "max_item_count",
                    section.limits.max_item_count,
                    defaults.max_item_count,
                )?,
                operation_timeout_ms: field(
                    "operation_timeout_ms",
                    section.limits.operation_timeout_ms,
                    defaults.operation_timeout_ms,
                )?,
            }
        };
        // The execution-slot bound this endpoint admits (#696): the
        // same present-but-zero refusal the `limits` fields follow —
        // a bound that admits no Invocation can never be honored, and
        // an absent member binds the documented single-slot default.
        let max_concurrent_invocations = match section.max_concurrent_invocations {
            Some(0) => {
                return Err(
                    "installation placement.endpoint.max_concurrent_invocations: \
                     0 is not a usable bound"
                        .into(),
                );
            }
            Some(v) => v,
            None => 1,
        };
        Ok(BoundEndpoint {
            installation_id,
            endpoint_id,
            kind: section.kind.clone(),
            host,
            port: section.port,
            expected_identity_digest: digest.clone(),
            endpoint_credential_ref: section.endpoint_credential_ref.clone(),
            coordinator_credential_ref: section.coordinator_credential_ref.clone(),
            allowed_protocols,
            limits,
            max_concurrent_invocations,
        })
    }

    /// The bound host instance identity: the configured `host_instance`
    /// reduced to its canonical host-instance form, so an endpoint
    /// spelling and the bare host name one identity — the same
    /// canonicalization admission applies to source issues
    /// (docs/identity-storage.md).
    fn host_instance_id(&self) -> Result<HostInstanceId, String> {
        HostInstanceId::new(canonical_host_instance(&self.host_instance))
            .map_err(|e| format!("installation host_instance: {e}"))
    }

    /// The `work`-level config derived from the installation record.
    /// The installation file is external input: every identity string,
    /// role name, and capability name is validated at this boundary —
    /// an unparseable value is a hard error, never a silently degraded
    /// or mis-bound configuration. The `placement` section is the one
    /// deliberate exception: its validation *outcome* rides
    /// `WorkloopConfig.placement` as a `Result`, so a malformed block
    /// gates the dispatch paths that consume it instead of failing
    /// config resolution for every command.
    pub fn workloop_config(&self) -> Result<WorkloopConfig, String> {
        let host = self.host_instance_id()?;
        let repository_id = RepositoryId::new(self.repository.clone())
            .map_err(|e| format!("installation repository: {e}"))?;
        let repository = RepositoryRef::new(host.clone(), repository_id);
        let adapter = AdapterId::new(self.adapter.clone())
            .map_err(|e| format!("installation adapter: {e}"))?;
        // Per-role credential slots name bound roles only: an orphan
        // entry could never resolve and a misspelled role must fail at
        // load, not surface later as an unexplained credential error.
        // Each value is shape-checked as a provider reference — the
        // refusal names the rule, never the reference itself.
        for (role_name, reference) in &self.host_credentials {
            if !self.host_actors.contains_key(role_name) {
                return Err(format!(
                    "installation host_credentials: role '{role_name}' has no bound host actor"
                ));
            }
            CredentialProvider::parse_str(reference)
                .map_err(|rule| format!("installation host_credentials[{role_name}]: {rule}"))?;
        }
        let mut actors = Vec::with_capacity(self.host_actors.len());
        for (role, actor) in &self.host_actors {
            let role_name = role.clone();
            let role = ActorRole::from_name(&role_name)
                .ok_or_else(|| format!("installation host_actors: unknown role '{role_name}'"))?;
            // The credential source is installation configuration;
            // the record's value names it, never a secret value. A
            // role without an explicit slot keeps the shared default.
            let credential_ref = self
                .host_credentials
                .get(&role_name)
                .cloned()
                .unwrap_or_else(|| "default".into());
            actors.push(RoleBinding {
                role,
                actor: HostActorRef {
                    host: host.clone(),
                    actor: HostActorId::new(actor.clone())
                        .map_err(|e| format!("installation host_actors[{role_name}]: {e}"))?,
                },
                credential_ref: CredentialRef::new(credential_ref)
                    .map_err(|e| format!("installation credential_ref: {e}"))?,
            });
        }
        let mut declared_capabilities = BTreeSet::new();
        for c in &self.capabilities {
            declared_capabilities.insert(
                HostCapability::from_name(c)
                    .ok_or_else(|| format!("installation capabilities: unknown '{c}'"))?,
            );
        }
        // The per-role capability floor validates the whole map at
        // this boundary — the launch gate composes a bound role's
        // list with the lane's structural minimum, so a key outside
        // the closed role vocabulary or a capability name it does not
        // know fails the record's read under ANY role, bound or not.
        // A misspelled floor is a configuration error here, never a
        // silently dropped requirement a later launch would have
        // needed.
        for (role_name, names) in &self.capabilities_required {
            ActorRole::from_name(role_name).ok_or_else(|| {
                format!("installation capabilities_required: unknown role '{role_name}'")
            })?;
            for name in names {
                let capability = HostCapability::from_name(name).ok_or_else(|| {
                    format!("installation capabilities_required.{role_name}: unknown '{name}'")
                })?;
                if let Some(operation) = capability.unimplemented_operation() {
                    return Err(format!(
                        "installation capabilities_required.{role_name}: '{name}' names contract \
                         operation '{operation}', which has no HostAction variant — no transport \
                         can satisfy the requirement"
                    ));
                }
            }
        }
        // An installation file that pre-dates capability/actor
        // declarations deserializes to empty sets via serde defaults;
        // refusing at this boundary beats every Submit failing with an
        // unexplained capability rejection later.
        if declared_capabilities.is_empty() {
            return Err(
                "installation declares no capabilities — regenerate the config \
                 or declare the supported capability set"
                    .into(),
            );
        }
        if actors.is_empty() {
            return Err("installation binds no host actors — regenerate the config \
                 or bind a host actor to each required role"
                .into());
        }
        // A versionless binding can never be recorded: the installation
        // must declare which adapter contract it negotiated.
        if self.contract_version == 0 {
            return Err(
                "installation contract_version is 0 — regenerate the config or \
                 declare the negotiated contract version"
                    .into(),
            );
        }
        let placement = self.executor_placement();
        // The reviewer axis validates against the executor axis the
        // placement resolves to (`docs/review-arming.md` D1): an
        // unsupported or unknown cell is a configuration error, never
        // a silent reviewer downgrade (#21).
        let executor_axis = match &placement {
            Ok(p) if p.uses_remote() => "remote",
            _ => "local",
        };
        let (_, reviewer) =
            workloop_core::stage::validate_review_matrix(executor_axis, &self.reviewer)
                .map_err(|e| format!("installation reviewer: {e:?}"))?;
        // The approval-bound invariant set a spec snapshot stamps at
        // admission (#602): the same validated declarations the
        // exec-side dispatch mints request bodies from, digested
        // through the same canonical body so the stamped digest and
        // the request's `invariant_set` ref are identical.
        let spec_invariant_set = |set: WorkerInvariantSetSection| {
            let body = workloop_core::worker_v2::InvariantSetBody::new(
                set.id.clone(),
                set.revision,
                set.items.clone(),
            );
            workloop_core::domain::SpecInvariantSet {
                id: set.id,
                revision: set.revision,
                digest: body.wire_digest(),
                items: set.items,
            }
        };
        // The set declarations resolve under their own boundary —
        // the same registry validation `worker_dispatch()` applies —
        // never under the whole dispatch profile: a dispatch-side
        // malformation (`source_path`, `budget`, `capabilities`, or a
        // missing `worker_argv`) gates only `run`'s supervisor
        // composition, while a malformed set declaration must reach
        // its consumers. The error rides the config like `placement`'s
        // `Result` (#379): `submit`/`adopt` refuse it rather than
        // silently stamping nothing or misreporting it as an
        // unapproved set id, and an absent section keeps pre-proof
        // Works and unconfigured installations on the legacy checker
        // path.
        let (invariant_set, invariant_sets, invariant_set_error) = match &self.worker_dispatch {
            None => (None, Vec::new(), None),
            Some(section) => match validate_invariant_registry(section) {
                Ok((default, registry)) => (
                    default.map(spec_invariant_set),
                    registry.into_iter().map(spec_invariant_set).collect(),
                    None,
                ),
                Err(error) => (None, Vec::new(), Some(error)),
            },
        };
        Ok(WorkloopConfig {
            host: HostTemplate {
                adapter,
                repository,
                contract_version: self.contract_version,
                actors,
            },
            declared_capabilities,
            lanes: self.lanes.clone().unwrap_or_default(),
            required_checks: self.required_checks.clone(),
            invariant_set,
            invariant_sets,
            invariant_set_error,
            allowed_effects: self.allowed_effects.clone().unwrap_or(AllowedEffects {
                workspace_write: true,
                host_write: false,
                network: false,
            }),
            budget: self.budget.clone().unwrap_or_default(),
            policy: self.policy.clone().unwrap_or_default(),
            placement,
            reviewer,
            review_arm_revisit_seconds: self.review_arm_revisit_seconds,
            review_arm_debounce_seconds: self.review_arm_debounce_seconds,
        })
    }

    /// The selector adapter identity and policy for the alternate
    /// admission path, or `None` when the installation runs manual
    /// submission only. The selector section is external input: its
    /// structure and every identity string are validated here — a
    /// structurally malformed block, an unparseable adapter,
    /// repository, or issue reference is an error rather than a
    /// silently mis-bound policy. Validation deliberately happens at
    /// this boundary (a selector run), not at config load: a malformed
    /// section must never take manual submission down with it.
    pub fn selection_policy(&self) -> Result<Option<(AdapterId, SelectionPolicy)>, String> {
        let Some(raw) = &self.selector else {
            return Ok(None);
        };
        let section: SelectorSection = serde_json::from_value(raw.clone())
            .map_err(|e| format!("installation selector: {e}"))?;
        let host = self.host_instance_id()?;
        let adapter = AdapterId::new(section.adapter.clone())
            .map_err(|e| format!("installation selector.adapter: {e}"))?;
        let mut allowlist = BTreeSet::new();
        for repo_id in &section.allowlist {
            allowlist.insert(RepositoryRef::new(
                host.clone(),
                RepositoryId::new(repo_id.clone())
                    .map_err(|e| format!("installation selector.allowlist[{repo_id}]: {e}"))?,
            ));
        }
        let additional_verification_argv = profile::check_additional_verification_argv(
            "installation selector.additional_verification_argv",
            &section.verification_argv,
            &section.additional_verification_argv,
        )?;
        // #855: the record's own dispatch budget is the final authority
        // on how many verification commands a spec may carry; a
        // declaration it can never fit would admit Work that fails
        // every dispatch with `request.invalid`, so the selector-run
        // boundary refuses it up front. An absent `worker_dispatch`
        // has no v2 budget to fit.
        if let Some(dispatch) = &self.worker_dispatch {
            profile::check_verification_command_budget(
                "installation selector",
                &section.verification_argv,
                &additional_verification_argv,
                dispatch.budget.max_verification_commands,
            )?;
        }
        let mut excluded = BTreeSet::new();
        for entry in &section.excluded {
            let (repo, number) = entry.rsplit_once(':').ok_or_else(|| {
                format!("installation selector.excluded[{entry}]: expected repo:number")
            })?;
            let display_number: u64 = number
                .parse()
                .map_err(|_| format!("installation selector.excluded[{entry}]: bad number"))?;
            // The entry carries the configured number as both the
            // opaque id and the display number: the selector matches
            // either, so an exclusion holds for adapters whose
            // IssueId is not the decimal number.
            excluded.insert(IssueRef {
                repository: RepositoryRef::new(
                    host.clone(),
                    RepositoryId::new(repo)
                        .map_err(|e| format!("installation selector.excluded[{entry}]: {e}"))?,
                ),
                issue: IssueId::trusted(number),
                display_number: Some(display_number),
            });
        }
        Ok(Some((
            adapter,
            SelectionPolicy {
                revision: section.policy_revision,
                allowlist,
                excluded,
                max_proposals: section.max_proposals,
                task_constraints: section.task_constraints.iter().cloned().collect(),
                verification_argv: section.verification_argv.clone(),
                additional_verification_argv,
                verification_writable_paths:
                    workloop_core::domain::validate_verification_writable_paths(
                        &section.verification_writable_paths,
                    )
                    .map_err(|e| {
                        format!("installation selector.verification_writable_paths: {e}")
                    })?,
                required_permissions: section.required_permissions.iter().cloned().collect(),
            },
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;

    fn temp_root(tag: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("workloop-config-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// A filesystem without hard links still publishes the complete
    /// staged config atomically by renaming it into place.
    #[test]
    fn publish_falls_back_to_rename_without_hard_links() {
        let dir = temp_root("publish-fallback");
        let path = dir.join("config.json");
        let scratch = dir.join("scratch.tmp");
        std::fs::write(
            &scratch,
            "{\"actor_id\":\"actor-fallback\",\"actor_kind\":\"human\"}",
        )
        .unwrap();

        publish_with(&path, &scratch, |_, _| {
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "hard links unsupported",
            ))
        })
        .unwrap();

        assert_eq!(
            read(&path).unwrap().unwrap().actor_id,
            "actor-fallback",
            "the staged config was not published"
        );
        assert!(!scratch.exists(), "the scratch file was left behind");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// If a concurrent writer publishes before the fallback rename, the
    /// loser adopts that complete file instead of overwriting it.
    #[test]
    fn publish_fallback_adopts_a_concurrent_winner() {
        let dir = temp_root("publish-winner");
        let path = dir.join("config.json");
        let scratch = dir.join("scratch.tmp");
        std::fs::write(
            &scratch,
            "{\"actor_id\":\"actor-loser\",\"actor_kind\":\"human\"}",
        )
        .unwrap();
        let winner = "{\"actor_id\":\"actor-winner\",\"actor_kind\":\"human\"}";

        publish_with(&path, &scratch, move |_, target| {
            std::fs::write(target, winner).unwrap();
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "hard links unsupported",
            ))
        })
        .unwrap();

        assert_eq!(
            read(&path).unwrap().unwrap().actor_id,
            "actor-winner",
            "the loser overwrote the concurrent winner"
        );
        assert!(!scratch.exists(), "the scratch file was left behind");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Platforms that reject directory fsync (macOS returns `EINVAL`)
    /// must not fail the publish after the file has landed.
    #[test]
    fn directory_fsync_rejection_is_not_a_publish_failure() {
        let invalid = io::Error::from(io::ErrorKind::InvalidInput);
        let unsupported = io::Error::from(io::ErrorKind::Unsupported);
        let real_fault = io::Error::from(io::ErrorKind::PermissionDenied);

        assert!(dir_sync_unsupported(&invalid));
        assert!(dir_sync_unsupported(&unsupported));
        assert!(!dir_sync_unsupported(&real_fault));
    }

    /// Concurrent first writers on a filesystem without hard links
    /// serialize on the publish lock: exactly one rename lands and every
    /// loser adopts that complete file rather than clobbering it.
    #[test]
    fn concurrent_fallback_writers_share_one_actor() {
        let dir = temp_root("publish-fallback-race");
        let path = std::sync::Arc::new(dir.join("config.json"));
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(8));
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let p = path.clone();
                let b = barrier.clone();
                std::thread::spawn(move || {
                    b.wait();
                    load_or_create_with(&p, |_, _| {
                        Err(io::Error::new(
                            io::ErrorKind::Unsupported,
                            "hard links unsupported",
                        ))
                    })
                    .map(|installation| installation.actor_id)
                })
            })
            .collect();
        let ids: std::collections::HashSet<String> = handles
            .into_iter()
            .map(|h| h.join().unwrap().unwrap())
            .collect();

        assert_eq!(
            ids.len(),
            1,
            "concurrent fallback writers diverged: {ids:?}"
        );
        assert_eq!(
            read(&path).unwrap().unwrap().actor_id,
            *ids.iter().next().unwrap(),
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A default installation record plus its temp root for the
    /// boundary-accessor tests.
    fn installation(tag: &str) -> (PathBuf, Installation) {
        let dir = temp_root(tag);
        let path = dir.join("config.json");
        let installation = load_or_create(&path).unwrap();
        (dir, installation)
    }

    /// Absent credential/egress keys are the strictest profile: no
    /// runtime credential, no provider config, deny-all model egress —
    /// and they validate cleanly so an unconfigured installation can
    /// still launch contained Workers.
    #[test]
    fn worker_egress_defaults_to_deny_all() {
        let (dir, installation) = installation("egress-default");
        let egress = installation.worker_egress().unwrap();
        assert!(egress.credential_ref.is_none());
        assert!(egress.provider_config.is_none());
        assert!(egress.model_api_hosts.is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A credential reference is shape-checked at this boundary: an
    /// unknown provider spelling refuses, a known one passes without
    /// its value ever being resolved or echoed.
    #[test]
    fn worker_egress_validates_the_credential_reference_shape() {
        let (dir, mut installation) = installation("egress-cred");
        installation.worker_credential_ref = Some("not-a-provider".into());
        let err = installation.worker_egress().unwrap_err();
        assert!(err.contains("worker_credential_ref"), "{err}");

        installation.worker_credential_ref = Some("env:TAISAN_MODEL_TOKEN".into());
        assert!(installation.worker_egress().is_ok());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Provider config must be absolute; model-API hosts must be bare
    /// host names — a scheme, port, or path is a load error, and
    /// entries normalize to lowercase.
    #[test]
    fn worker_egress_validates_provider_config_and_host_shape() {
        let (dir, mut installation) = installation("egress-shape");
        installation.worker_provider_config = Some("relative/provider.toml".into());
        let err = installation.worker_egress().unwrap_err();
        assert!(err.contains("worker_provider_config"), "{err}");

        installation.worker_provider_config = None;
        installation.worker_model_api_hosts = vec!["https://api.example.com".into()];
        let err = installation.worker_egress().unwrap_err();
        assert!(err.contains("bare host name"), "{err}");

        installation.worker_model_api_hosts =
            vec!["API.Example.COM ".into(), "api.example.com".into()];
        let egress = installation.worker_egress().unwrap();
        assert_eq!(egress.model_api_hosts, vec!["api.example.com".to_string()]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The model-API set is disjoint from both the bound repository
    /// host and the verification allowlist — overlap is a
    /// configuration error, never a widened grant.
    #[test]
    fn worker_egress_refuses_host_overlap() {
        let (dir, mut installation) = installation("egress-overlap");
        // The default host_instance is "host-local".
        installation.worker_model_api_hosts = vec!["host-local".into()];
        let err = installation.worker_egress().unwrap_err();
        assert!(err.contains("repository host"), "{err}");

        installation.worker_model_api_hosts = vec!["shared.example".into()];
        installation.verification_egress_allowlist = vec!["shared.example".into()];
        let err = installation.worker_egress().unwrap_err();
        assert!(err.contains("disjoint"), "{err}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Verification boundary paths must be absolute and allowlist
    /// entries bare host names; valid input normalizes and dedups.
    #[test]
    fn verification_boundary_validates_paths_and_hosts() {
        let (dir, mut installation) = installation("verify-boundary");
        installation.verification_toolchain = Some("relative/toolchain".into());
        let err = installation.verification_boundary().unwrap_err();
        assert!(err.contains("verification_toolchain"), "{err}");

        installation.verification_toolchain = Some("/opt/taisan/toolchain".into());
        installation.verification_cache_paths = vec!["deps".into()];
        let err = installation.verification_boundary().unwrap_err();
        assert!(err.contains("verification_cache_paths"), "{err}");

        installation.verification_cache_paths = vec!["/var/cache/taisan/deps".into()];
        installation.verification_egress_allowlist = vec!["crates.io:443".into()];
        let err = installation.verification_boundary().unwrap_err();
        assert!(err.contains("bare host name"), "{err}");

        installation.verification_egress_allowlist = vec![
            "Crates.IO ".into(),
            "crates.io".into(),
            "static.crates.io".into(),
        ];
        let boundary = installation.verification_boundary().unwrap();
        assert_eq!(
            boundary.egress_allowlist,
            vec!["crates.io".to_string(), "static.crates.io".to_string()]
        );
        assert_eq!(
            boundary.toolchain.as_deref(),
            Some(std::path::Path::new("/opt/taisan/toolchain"))
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A valid dispatch section on an installation with no
    /// `worker_argv` is incomplete configuration — the profile selects
    /// a transport but names no worker to dispatch to.
    #[test]
    fn worker_dispatch_requires_worker_argv() {
        let (dir, mut installation) = installation("dispatch-argv");
        installation.worker_argv = vec![];
        installation.worker_dispatch = Some(WorkerDispatchSection {
            source_path: "/srv/repo".into(),
            budget: WorkerDispatchBudgetSection {
                max_turns: 8,
                max_report_bytes: 1 << 20,
                max_log_bytes: 1 << 25,
                max_verification_commands: 4,
                max_continuation_refs: 4,
            },
            invariant_set: None,
            invariant_sets: vec![],
            capabilities: vec![],
        });
        let err = installation.worker_dispatch().unwrap_err();
        assert!(err.contains("worker_argv"), "{err}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The source path must be absolute — a relative checkout would
    /// resolve against whatever cwd the supervisor happened to start
    /// in, never a stable read path.
    #[test]
    fn worker_dispatch_requires_an_absolute_source_path() {
        let (dir, mut installation) = installation("dispatch-source");
        installation.worker_argv = vec!["worker".into()];
        installation.worker_dispatch = Some(WorkerDispatchSection {
            source_path: "relative/repo".into(),
            budget: WorkerDispatchBudgetSection {
                max_turns: 8,
                max_report_bytes: 1 << 20,
                max_log_bytes: 1 << 25,
                max_verification_commands: 4,
                max_continuation_refs: 4,
            },
            invariant_set: None,
            invariant_sets: vec![],
            capabilities: vec![],
        });
        let err = installation.worker_dispatch().unwrap_err();
        assert!(err.contains("source_path"), "{err}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Every budget bound must be a positive integer — `0` is a
    /// configuration error, never "unlimited".
    #[test]
    fn worker_dispatch_rejects_zero_budget_bounds() {
        let (dir, mut installation) = installation("dispatch-budget");
        installation.worker_argv = vec!["worker".into()];
        for field in [
            "max_turns",
            "max_report_bytes",
            "max_log_bytes",
            "max_verification_commands",
            "max_continuation_refs",
        ] {
            let mut budget = WorkerDispatchBudgetSection {
                max_turns: 8,
                max_report_bytes: 1 << 20,
                max_log_bytes: 1 << 25,
                max_verification_commands: 4,
                max_continuation_refs: 4,
            };
            match field {
                "max_turns" => budget.max_turns = 0,
                "max_report_bytes" => budget.max_report_bytes = 0,
                "max_log_bytes" => budget.max_log_bytes = 0,
                "max_verification_commands" => budget.max_verification_commands = 0,
                _ => budget.max_continuation_refs = 0,
            }
            installation.worker_dispatch = Some(WorkerDispatchSection {
                source_path: "/srv/repo".into(),
                budget,
                invariant_set: None,
                invariant_sets: vec![],
                capabilities: vec![],
            });
            let err = installation.worker_dispatch().unwrap_err();
            assert!(err.contains(field), "{field}: {err}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Invariant-set and capability identifiers are matched verbatim
    /// against declarations and bound into requests — empty,
    /// oversized, or control-character entries are configuration
    /// errors at this boundary.
    #[test]
    fn worker_dispatch_validates_identifier_tokens() {
        let (dir, mut installation) = installation("dispatch-tokens");
        installation.worker_argv = vec!["worker".into()];
        let section = |invariant_set, capabilities| WorkerDispatchSection {
            source_path: "/srv/repo".into(),
            budget: WorkerDispatchBudgetSection {
                max_turns: 8,
                max_report_bytes: 1 << 20,
                max_log_bytes: 1 << 25,
                max_verification_commands: 4,
                max_continuation_refs: 4,
            },
            invariant_set,
            invariant_sets: vec![],
            capabilities,
        };
        installation.worker_dispatch = Some(section(
            Some(WorkerInvariantSetSection {
                id: "set-1".into(),
                revision: 1,
                items: vec![],
            }),
            vec![],
        ));
        let err = installation.worker_dispatch().unwrap_err();
        assert!(err.contains("items"), "{err}");

        installation.worker_dispatch = Some(section(
            Some(WorkerInvariantSetSection {
                id: "set\u{7}.1".into(),
                revision: 1,
                items: vec!["no-todo".into()],
            }),
            vec![],
        ));
        let err = installation.worker_dispatch().unwrap_err();
        assert!(err.contains("invariant_set.id"), "{err}");

        installation.worker_dispatch = Some(section(
            None,
            vec!["artifact_json".into(), "bad\ncap".into()],
        ));
        let err = installation.worker_dispatch().unwrap_err();
        assert!(err.contains("capabilities"), "{err}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A valid section normalizes identifiers (trim, dedup) and
    /// returns the validated profile; absent stays `None` — the v1
    /// argv-only launch is the default, never an implicit upgrade.
    #[test]
    fn worker_dispatch_validates_and_normalizes() {
        let (dir, mut installation) = installation("dispatch-ok");
        assert!(installation.worker_dispatch().unwrap().is_none());

        installation.worker_argv = vec!["worker".into()];
        installation.worker_dispatch = Some(WorkerDispatchSection {
            source_path: "/srv/repo".into(),
            budget: WorkerDispatchBudgetSection {
                max_turns: 8,
                max_report_bytes: 1 << 20,
                max_log_bytes: 1 << 25,
                max_verification_commands: 4,
                max_continuation_refs: 4,
            },
            invariant_set: Some(WorkerInvariantSetSection {
                id: " set-1 ".into(),
                revision: 2,
                items: vec![" no-todo ".into(), "tests-pass".into()],
            }),
            invariant_sets: vec![],
            capabilities: vec![
                " artifact_json ".into(),
                "artifact_json".into(),
                "process_control".into(),
            ],
        });
        let profile = installation.worker_dispatch().unwrap().unwrap();
        assert_eq!(profile.source_path, PathBuf::from("/srv/repo"));
        let set = profile.invariant_set.unwrap();
        assert_eq!(set.id, "set-1");
        assert_eq!(set.revision, 2);
        assert_eq!(
            set.items,
            vec![
                workloop_core::worker_v2::InvariantItem::Id("no-todo".into()),
                workloop_core::worker_v2::InvariantItem::Id("tests-pass".into())
            ]
        );
        assert_eq!(
            profile.capabilities,
            vec!["artifact_json".to_string(), "process_control".to_string()]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `workloop_config` carries the validated set as the
    /// approval-bound stamp admission records (#602): the same items
    /// the dispatch profile mints, plus the canonical-body digest a
    /// request's `invariant_set` ref recomputes to.
    #[test]
    fn workloop_config_stamps_the_dispatch_invariant_set() {
        let (dir, mut installation) = installation("dispatch-stamp");
        installation.worker_argv = vec!["worker".into()];
        installation.worker_dispatch = Some(WorkerDispatchSection {
            source_path: "/srv/repo".into(),
            budget: WorkerDispatchBudgetSection {
                max_turns: 8,
                max_report_bytes: 1 << 20,
                max_log_bytes: 1 << 25,
                max_verification_commands: 4,
                max_continuation_refs: 4,
            },
            invariant_set: Some(WorkerInvariantSetSection {
                id: "set-1".into(),
                revision: 2,
                items: vec![
                    workloop_core::worker_v2::InvariantItem::Id("no-todo".into()),
                    workloop_core::worker_v2::InvariantItem::Bound(
                        workloop_core::worker_v2::InvariantItemBody {
                            id: "tests-pass".into(),
                            proof: workloop_core::worker_v2::InvariantProof {
                                mechanical: vec!["verification_argv[0]".into()],
                            },
                        },
                    ),
                ],
            }),
            invariant_sets: vec![],
            capabilities: vec![],
        });
        let stamped = installation
            .workloop_config()
            .unwrap()
            .invariant_set
            .expect("the configured set stamps the config");
        assert_eq!(stamped.id, "set-1");
        assert_eq!(stamped.revision, 2);
        assert_eq!(stamped.items.len(), 2);
        let body = workloop_core::worker_v2::InvariantSetBody::new(
            stamped.id.clone(),
            stamped.revision,
            stamped.items.clone(),
        );
        assert_eq!(stamped.digest, body.wire_digest());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An item's `proof: mechanical(…)` must name
    /// `verification_argv[N]` requirements — a mistyped requirement
    /// would satisfy no result forever, so the misshapen binding fails
    /// at this boundary rather than silently dead-locking the item
    /// (#602).
    #[test]
    fn worker_dispatch_validates_mechanical_proof_items() {
        use workloop_core::worker_v2::{InvariantItem, InvariantItemBody, InvariantProof};
        let (dir, mut installation) = installation("dispatch-proof");
        installation.worker_argv = vec!["worker".into()];
        let bound = |mechanical: Vec<String>| WorkerDispatchSection {
            source_path: "/srv/repo".into(),
            budget: WorkerDispatchBudgetSection {
                max_turns: 8,
                max_report_bytes: 1 << 20,
                max_log_bytes: 1 << 25,
                max_verification_commands: 4,
                max_continuation_refs: 4,
            },
            invariant_set: Some(WorkerInvariantSetSection {
                id: "set-1".into(),
                revision: 1,
                items: vec![
                    InvariantItem::Id("no-todo".into()),
                    InvariantItem::Bound(InvariantItemBody {
                        id: "tests-pass".into(),
                        proof: InvariantProof { mechanical },
                    }),
                ],
            }),
            invariant_sets: vec![],
            capabilities: vec![],
        };
        // A well-formed binding validates and stays visible on the
        // normalized profile.
        installation.worker_dispatch = Some(bound(vec!["verification_argv[0]".into()]));
        let set = installation
            .worker_dispatch()
            .unwrap()
            .unwrap()
            .invariant_set
            .unwrap();
        assert_eq!(set.items[1].id(), "tests-pass");
        // An empty requirement list proves nothing — refuse it.
        installation.worker_dispatch = Some(bound(vec![]));
        assert!(
            installation
                .worker_dispatch()
                .unwrap_err()
                .contains("mechanical")
        );
        // A requirement outside the `verification_argv[N]` grammar
        // fails closed.
        installation.worker_dispatch = Some(bound(vec!["build".into()]));
        let err = installation.worker_dispatch().unwrap_err();
        assert!(err.contains("verification_argv[N]"), "{err}");
        // Only the canonical minted form counts — `usize`'s `Display`
        // never renders leading zeros, so `verification_argv[00]`
        // could never equal the minted `verification_argv[0]`; the
        // same holds for a digit string beyond `usize`. Each refuses
        // at this boundary rather than silently staying unprovable.
        for requirement in [
            "verification_argv[00]",
            "verification_argv[01]",
            "verification_argv[+1]",
            "verification_argv[-1]",
            "verification_argv[ 1]",
            "verification_argv[18446744073709551616]",
        ] {
            installation.worker_dispatch = Some(bound(vec![requirement.into()]));
            let err = installation.worker_dispatch().unwrap_err();
            assert!(err.contains("verification_argv[N]"), "{requirement}: {err}");
        }
        // Each named requirement is bound once — a duplicate would
        // record the same evidence ref twice on a proven item.
        installation.worker_dispatch = Some(bound(vec![
            "verification_argv[0]".into(),
            "verification_argv[0]".into(),
        ]));
        let err = installation.worker_dispatch().unwrap_err();
        assert!(err.contains("twice"), "{err}");
        // Canonical indices validate trimmed or untrimmed — including
        // one at or beyond this profile's command budget: the index
        // counts a producing spec's argv under whatever bound applied
        // when the run recorded, so a durable `verification_argv[9]`
        // an earlier admission minted stays a satisfiable binding.
        installation.worker_dispatch = Some(bound(vec!["verification_argv[3]".into()]));
        assert!(installation.worker_dispatch().is_ok());
        installation.worker_dispatch = Some(bound(vec![" verification_argv[1] ".into()]));
        assert!(installation.worker_dispatch().is_ok());
        installation.worker_dispatch = Some(bound(vec!["verification_argv[9]".into()]));
        assert!(installation.worker_dispatch().is_ok());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An invariant id names one approved item: `Id("x")` and
    /// `Bound{id:"x"}` share a single id namespace, and assessment
    /// keys the proven map by item id — a repeat would let one proof
    /// or one claim silently certify two declared slots, so the set
    /// refuses here rather than minting that body (#602).
    #[test]
    fn worker_dispatch_rejects_duplicate_invariant_items() {
        use workloop_core::worker_v2::{InvariantItem, InvariantItemBody, InvariantProof};
        let (dir, mut installation) = installation("dispatch-dup-items");
        installation.worker_argv = vec!["worker".into()];
        let section = |items: Vec<InvariantItem>| WorkerDispatchSection {
            source_path: "/srv/repo".into(),
            budget: WorkerDispatchBudgetSection {
                max_turns: 8,
                max_report_bytes: 1 << 20,
                max_log_bytes: 1 << 25,
                max_verification_commands: 4,
                max_continuation_refs: 4,
            },
            invariant_set: Some(WorkerInvariantSetSection {
                id: "set-1".into(),
                revision: 1,
                items,
            }),
            invariant_sets: vec![],
            capabilities: vec![],
        };
        let bound = |id: &str| {
            InvariantItem::Bound(InvariantItemBody {
                id: id.into(),
                proof: InvariantProof {
                    mechanical: vec!["verification_argv[0]".into()],
                },
            })
        };
        // Every repeat of an id refuses — mixed member forms in either
        // order, and both same-form repeats; the comparison runs on
        // the normalized id, so a padded duplicate refuses too.
        for items in [
            vec![bound("x"), InvariantItem::Id("x".into())],
            vec![InvariantItem::Id("x".into()), bound("x")],
            vec![bound("x"), bound("x")],
            vec![InvariantItem::Id("x".into()), InvariantItem::Id("x".into())],
            vec![
                InvariantItem::Id(" x ".into()),
                InvariantItem::Id("x".into()),
            ],
        ] {
            installation.worker_dispatch = Some(section(items));
            let err = installation.worker_dispatch().unwrap_err();
            assert!(err.contains("twice"), "{err}");
        }
        // Distinct ids across member forms validate.
        installation.worker_dispatch = Some(section(vec![
            InvariantItem::Id("no-todo".into()),
            bound("tests-pass"),
        ]));
        assert!(installation.worker_dispatch().is_ok());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The `invariant_sets` registry (#688): every declared entry
    /// validates under the same boundary as the default set, set ids
    /// are unique across the registry — the default's id included —
    /// and `workloop_config` carries the registry so
    /// `adopt --invariant-set` resolves against it.
    #[test]
    fn worker_dispatch_validates_the_invariant_set_registry() {
        use workloop_core::worker_v2::InvariantItem;
        let (dir, mut installation) = installation("dispatch-sets");
        installation.worker_argv = vec!["worker".into()];
        let section = |invariant_sets: Vec<WorkerInvariantSetSection>| WorkerDispatchSection {
            source_path: "/srv/repo".into(),
            budget: WorkerDispatchBudgetSection {
                max_turns: 8,
                max_report_bytes: 1 << 20,
                max_log_bytes: 1 << 25,
                max_verification_commands: 4,
                max_continuation_refs: 4,
            },
            invariant_set: Some(WorkerInvariantSetSection {
                id: "set-1".into(),
                revision: 1,
                items: vec![InvariantItem::Id("no-todo".into())],
            }),
            invariant_sets,
            capabilities: vec![],
        };
        let entry = |id: &str, items: Vec<InvariantItem>| WorkerInvariantSetSection {
            id: id.into(),
            revision: 1,
            items,
        };
        // A registry entry repeating the default's id or a sibling
        // entry's id refuses — a named resolution could mean two
        // sets, so the ambiguity fails here rather than at admission.
        for invariant_sets in [
            vec![entry("set-1", vec![InvariantItem::Id("a".into())])],
            vec![
                entry("set-2", vec![InvariantItem::Id("a".into())]),
                entry("set-2", vec![InvariantItem::Id("b".into())]),
            ],
        ] {
            installation.worker_dispatch = Some(section(invariant_sets));
            let err = installation.worker_dispatch().unwrap_err();
            assert!(err.contains("twice"), "{err}");
        }
        // A malformed entry fails the same boundary the default set
        // passes — empty items here name `worker_dispatch.invariant_sets`.
        installation.worker_dispatch = Some(section(vec![entry("set-2", vec![])]));
        let err = installation.worker_dispatch().unwrap_err();
        assert!(err.contains("invariant_sets"), "{err}");
        // A valid registry reaches `workloop_config` digested like
        // the default stamp (#602's canonical-body digest).
        installation.worker_dispatch = Some(section(vec![
            entry("set-2", vec![InvariantItem::Id("a".into())]),
            entry(
                "set-3",
                vec![InvariantItem::Bound(
                    workloop_core::worker_v2::InvariantItemBody {
                        id: "tests-pass".into(),
                        proof: workloop_core::worker_v2::InvariantProof {
                            mechanical: vec!["verification_argv[0]".into()],
                        },
                    },
                )],
            ),
        ]));
        let cfg = installation.workloop_config().unwrap();
        assert_eq!(cfg.invariant_set.as_ref().unwrap().id, "set-1");
        assert_eq!(cfg.invariant_sets.len(), 2);
        let named = &cfg.invariant_sets[1];
        assert_eq!(named.id, "set-3");
        let body = workloop_core::worker_v2::InvariantSetBody::new(
            named.id.clone(),
            named.revision,
            named.items.clone(),
        );
        assert_eq!(named.digest, body.wire_digest());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A malformed set declaration rides `workloop_config` as
    /// `invariant_set_error` (#688): the stamping consumers refuse it
    /// rather than silently dropping a configured set — and the error
    /// is distinguishable from an absent section, never flattened
    /// into "no sets".
    #[test]
    fn workloop_config_carries_the_invariant_set_error() {
        use workloop_core::worker_v2::InvariantItem;
        let (dir, mut installation) = installation("dispatch-set-error");
        installation.worker_argv = vec!["worker".into()];
        let section = |invariant_set: Option<WorkerInvariantSetSection>,
                       invariant_sets: Vec<WorkerInvariantSetSection>| {
            WorkerDispatchSection {
                source_path: "/srv/repo".into(),
                budget: WorkerDispatchBudgetSection {
                    max_turns: 8,
                    max_report_bytes: 1 << 20,
                    max_log_bytes: 1 << 25,
                    max_verification_commands: 4,
                    max_continuation_refs: 4,
                },
                invariant_set,
                invariant_sets,
                capabilities: vec![],
            }
        };
        let entry = |id: &str| WorkerInvariantSetSection {
            id: id.into(),
            revision: 1,
            items: vec![InvariantItem::Id("no-todo".into())],
        };
        // A registry entry repeating the default's id: the registry
        // error is carried, and neither the registry nor the default
        // resolves to a stampable set.
        installation.worker_dispatch = Some(section(Some(entry("set-1")), vec![entry("set-1")]));
        let cfg = installation.workloop_config().unwrap();
        let err = cfg
            .invariant_set_error
            .as_deref()
            .expect("a malformed registry carries the configuration error");
        assert!(err.contains("invariant_sets"), "{err}");
        assert!(err.contains("twice"), "{err}");
        assert!(cfg.invariant_set.is_none());
        assert!(cfg.invariant_sets.is_empty());
        // A malformed default names its own section.
        installation.worker_dispatch = Some(section(
            Some(WorkerInvariantSetSection {
                id: "set-1".into(),
                revision: 1,
                items: vec![],
            }),
            vec![entry("set-2")],
        ));
        let err = installation
            .workloop_config()
            .unwrap()
            .invariant_set_error
            .expect("a malformed default carries the configuration error");
        assert!(err.contains("worker_dispatch.invariant_set"), "{err}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The stamp's blast radius is the set declarations alone (#688):
    /// a dispatch-side malformation (`source_path`, `budget`,
    /// `capabilities`, `worker_argv`) gates only `run`'s supervisor
    /// composition, never the approved sets `workloop_config` stamps.
    #[test]
    fn workloop_config_stamps_sets_despite_dispatch_side_malformation() {
        use workloop_core::worker_v2::InvariantItem;
        let (dir, mut installation) = installation("dispatch-side-error");
        installation.worker_argv = vec!["worker".into()];
        installation.worker_dispatch = Some(WorkerDispatchSection {
            // A relative source_path — `worker_dispatch()` refuses
            // this profile while the set declarations stay valid.
            source_path: "srv/repo".into(),
            budget: WorkerDispatchBudgetSection {
                max_turns: 8,
                max_report_bytes: 1 << 20,
                max_log_bytes: 1 << 25,
                max_verification_commands: 4,
                max_continuation_refs: 4,
            },
            invariant_set: Some(WorkerInvariantSetSection {
                id: "set-1".into(),
                revision: 1,
                items: vec![InvariantItem::Id("no-todo".into())],
            }),
            invariant_sets: vec![WorkerInvariantSetSection {
                id: "set-2".into(),
                revision: 1,
                items: vec![InvariantItem::Id("tests-pass".into())],
            }],
            capabilities: vec![],
        });
        assert!(installation.worker_dispatch().is_err());
        let cfg = installation.workloop_config().unwrap();
        assert_eq!(cfg.invariant_set.as_ref().unwrap().id, "set-1");
        assert_eq!(cfg.invariant_sets.len(), 1);
        assert_eq!(cfg.invariant_sets[0].id, "set-2");
        assert!(cfg.invariant_set_error.is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An absent `maintenance` section resolves to the approved
    /// defaults (#329); every declared bound must be positive — `0`
    /// is a configuration error, never "unlimited".
    #[test]
    fn maintenance_settings_defaults_and_rejects_zero() {
        let (dir, mut installation) = installation("maintenance-defaults");
        let defaults = installation.maintenance_settings().unwrap();
        assert_eq!(defaults, MaintenanceConfig::default());
        assert!(defaults.source_refresh_seconds > 0);

        for field in [
            "source_refresh_seconds",
            "review_coverage_seconds",
            "host_outbox_seconds",
            "arm_revisit_seconds",
            "recovery_scheduling_seconds",
            "retention_sweep_seconds",
            "attention_derivation_seconds",
        ] {
            let mut m = MaintenanceConfig::default();
            match field {
                "source_refresh_seconds" => m.source_refresh_seconds = 0,
                "review_coverage_seconds" => m.review_coverage_seconds = 0,
                "host_outbox_seconds" => m.host_outbox_seconds = 0,
                "arm_revisit_seconds" => m.arm_revisit_seconds = 0,
                "recovery_scheduling_seconds" => m.recovery_scheduling_seconds = 0,
                "retention_sweep_seconds" => m.retention_sweep_seconds = 0,
                _ => m.attention_derivation_seconds = 0,
            }
            installation.maintenance = Some(m);
            assert!(
                installation.maintenance_settings().is_err(),
                "{field} = 0 must be a configuration error"
            );
        }

        // A budget that cannot be added to a signed clock read would
        // wrap the class deadline into the past and cut its phase on
        // every item — refused like `0`, never silently bounded.
        installation.maintenance = Some(MaintenanceConfig {
            retention_sweep_seconds: u64::MAX,
            ..MaintenanceConfig::default()
        });
        assert!(
            installation.maintenance_settings().is_err(),
            "a sub-budget past i64::MAX must be a configuration error"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A partial section defaults the entries it does not declare
    /// (#329); an unknown key refuses the whole load — a misspelled
    /// budget can never silently revert to a default.
    #[test]
    fn maintenance_section_defaults_partial_and_refuses_unknown_keys() {
        let dir = temp_root("maintenance-partial");
        let path = dir.join("config.json");
        std::fs::write(
            &path,
            "{\"actor_id\":\"a\",\"actor_kind\":\"human\",\"maintenance\":{\"source_refresh_seconds\":5}}",
        )
        .unwrap();
        let installation = read(&path).unwrap().unwrap();
        let m = installation.maintenance_settings().unwrap();
        assert_eq!(m.source_refresh_seconds, 5);
        assert_eq!(
            m.host_outbox_seconds,
            MaintenanceConfig::default().host_outbox_seconds
        );

        std::fs::write(
            &path,
            "{\"actor_id\":\"a\",\"actor_kind\":\"human\",\"maintenance\":{\"bogus_seconds\":1}}",
        )
        .unwrap();
        let err = read(&path).unwrap_err();
        assert!(err.contains("bogus_seconds"), "{err}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The JSON record is the launch gate's floor carrier under the
    /// two-file split (#321): `run` never loads the TOML profile, so
    /// `capabilities_required` on the record is the runtime
    /// counterpart of the profile's `[capabilities.required]` and
    /// keeping them consistent is operator duty
    /// (`docs/installation-config.md`, `docs/security/reviews/
    /// issue-321-reviewer-identity-preflight-2026-12-16.md`). Pin the
    /// composition the gate reads: a `capabilities_required.review`
    /// list written in the file deserializes into the
    /// `capability_floor(Review)` set `run` wires into the
    /// supervisor — the floor engages when the record carries it,
    /// and a floorless record composes nothing.
    #[test]
    fn a_record_carried_review_floor_reaches_capability_floor() {
        let dir = temp_root("cap-floor");
        let path = dir.join("config.json");
        std::fs::write(
            &path,
            r#"{
                "actor_id": "actor-floor",
                "actor_kind": "automation",
                "capabilities_required": {"review": ["mark_ready", "push_ref"]}
            }"#,
        )
        .unwrap();
        let installation = load_or_create(&path).unwrap();
        let floor = installation.capability_floor(ActorRole::Review).unwrap();
        assert_eq!(
            floor,
            [HostCapability::MarkReady, HostCapability::PushRef]
                .into_iter()
                .collect::<BTreeSet<_>>(),
            "the record's review floor composes at the gate's read"
        );
        // A role the record does not name has no configured floor —
        // absent means nothing extra is demanded, never a leaked
        // cross-role requirement.
        assert!(
            installation
                .capability_floor(ActorRole::Publication)
                .unwrap()
                .is_empty()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A floor name outside the closed host-capability vocabulary is
    /// refused at the record's read — a misspelled requirement fails
    /// closed here rather than silently dropping out of the launch
    /// gate's question set.
    #[test]
    fn a_record_floor_with_an_unknown_capability_refuses_at_read() {
        let (dir, mut installation) = installation("cap-floor-unknown");
        installation.capabilities_required = [("review".into(), vec!["reddy".into()])]
            .into_iter()
            .collect();
        let err = installation
            .capability_floor(ActorRole::Review)
            .unwrap_err();
        assert!(err.contains("capabilities_required.review"), "{err}");
        assert!(err.contains("reddy"), "{err}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The whole `capabilities_required` map validates at the
    /// record's read (#321): a key outside the closed role vocabulary
    /// refuses `workloop_config()` — a misspelled role could never
    /// compose at the launch gate, so it fails the load rather than
    /// sitting silently in the record.
    #[test]
    fn a_record_floor_keyed_by_an_unknown_role_refuses_config_resolution() {
        let (dir, mut installation) = installation("cap-floor-role");
        installation.capabilities_required = [("reveiw".into(), vec!["push_ref".into()])]
            .into_iter()
            .collect();
        let err = installation.workloop_config().unwrap_err();
        assert!(err.contains("capabilities_required"), "{err}");
        assert!(err.contains("reveiw"), "{err}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The whole-map validation covers roles the installation never
    /// binds (#321): an unknown capability name under an unused role
    /// is the same load failure — a floor that would never reach a
    /// launch gate's question set still fails closed at the boundary.
    #[test]
    fn a_record_floor_under_an_unbound_role_still_validates() {
        let (dir, mut installation) = installation("cap-floor-unused");
        installation.capabilities_required = [("discussion".into(), vec!["reddy".into()])]
            .into_iter()
            .collect();
        let err = installation.workloop_config().unwrap_err();
        assert!(err.contains("capabilities_required.discussion"), "{err}");
        assert!(err.contains("reddy"), "{err}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A floor naming a contract operation with no `HostAction`
    /// variant is unsatisfiable on every transport (#837): the record's
    /// read refuses it by the operation name — a `run` startup
    /// failure, not a per-launch refusal forever.
    #[test]
    fn a_record_floor_naming_an_unimplementable_operation_refuses_at_read() {
        for (capability, operation) in [
            ("inline_comment", "post_inline_comment"),
            ("approve", "approve_change"),
            ("request_changes", "request_changes"),
        ] {
            let (dir, mut installation) = installation("cap-floor-unsatisfiable");
            installation.capabilities_required = [("review".into(), vec![capability.into()])]
                .into_iter()
                .collect();
            let err = installation
                .capability_floor(ActorRole::Review)
                .unwrap_err();
            assert!(err.contains("capabilities_required.review"), "{err}");
            assert!(err.contains(capability), "{err}");
            assert!(err.contains(operation), "{err}");
            // The whole-map read refuses the same defect.
            let err = installation.workloop_config().unwrap_err();
            assert!(err.contains(operation), "{err}");
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}
