//! Materialize immutable per-Invocation `taisan.worker.request/2`
//! bodies from durable state (`docs/v0.3.md` §4) and lay out the
//! per-Invocation input/output tree the launch runs against.
//!
//! The builder is the only place a v2 request body comes from: it
//! reads the durable `InvocationRequest` row, its Work/Execution/spec
//! revision, the acknowledged artifact handoffs, sealed review
//! rounds/judgments, and verification results — never live
//! configuration or remote state — resolves every required retained
//! body through the fail-closed catalogue, retains the derived bodies
//! (goal, invariant set, review source, failed evidence) in the CAS
//! store, and produces the canonical bytes the consume commit stores
//! verbatim. A restart replays the stored row; the builder never runs
//! twice for one `request_id`.
//!
//! Every failure is typed: a [`DispatchRefusal`] becomes the durable
//! `dispatch_refused` fact before any process exists; an infrastructure
//! fault ([`BuildError::Fault`]) fails the pass so the request stays
//! pending for the next one.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use workloop_core::command::FindingChoice;
use workloop_core::domain::{
    ADOPTED_ARTIFACT_PREFIX, AdoptedArtifact, ArtifactHandoff, Execution, FindingOccurrence,
    InvocationRequest, InvocationRole, ReviewRound, RoundJudgment, SpecSnapshot,
    VerificationOutcome, VerificationResult, Work, WorkId, WorkProvenance, is_bound_marker,
    issue_content_digest,
};
use workloop_core::identity::{
    CommitRevision, DiffSnapshot, DiffTarget as CoreDiffTarget, IssueRef, RepositoryRef,
};
use workloop_core::observation::{IssueState, ObservationFact};
use workloop_core::store::{BodyCatalog, Effect, ReadView, Store, StoreError};
use workloop_core::verification_output::{
    failure_identities, retained_excerpt, split_synthetic_diagnostic,
};
use workloop_core::worker_v2::{
    ArtifactRef, DispatchRefusal, FAILED_EVIDENCE_FORMAT, FailedEvidence, FailedEvidenceBody,
    FixOrigin, GoalRef, GroupedIssue, InvariantItem, InvariantSetBody, InvariantSetRef,
    IssueBodyRef, IssueSnapshotBody, REFUSAL_CONSTRAINT_PREFIX, ReportClassification, RequestBase,
    RequestBudget, RequiredCapabilities, ReviewSourceBody, ReviewSourceJudgment,
    ReviewSourceOccurrence, ReviewSourceRef, ReviewSourceRound, SpecRef, TaskBody,
    VERIFICATION_EVIDENCE_FORMAT, VerificationEvidence, VerificationEvidenceBody,
    WORKER_REQUEST_V2_FORMAT, WireIssue, WireRepository, WorkerReportV2, WorkerRequestBody,
    WorkerRequestV2, goal_body_bytes, goal_body_digest,
};
use workloop_store::retention::CategoryLimits;

use crate::bodies::{BodyError, BodyStore, CAS_CATEGORY, ResolvedBody, content_id};
use crate::isolation;
use crate::workspace::{self, PreparationError, RepositorySource};

/// Per-body input bound: a retained body larger than this is
/// `request.body_oversize` — refused before the bytes are ever paid
/// for twice (catalogue read plus materialized copy).
const MAX_INPUT_BODY_BYTES: u64 = 8 * 1024 * 1024;
/// Total retained-input bound across one request: the sum of every
/// resolved body the Invocation will read.
const MAX_INPUT_TOTAL_BYTES: u64 = 32 * 1024 * 1024;
/// The bounded excerpt of a recorded verification `output` one
/// evidence body carries (FailedEvidenceBody and
/// VerificationEvidenceBody alike). A recorded output can be up to
/// 8 MiB each, so a handful of noisy runs would push the request
/// inputs past `MAX_INPUT_TOTAL_BYTES` — or a single canonical body
/// past `MAX_INPUT_BODY_BYTES` — and refuse the dispatch forever. The
/// excerpt keeps both the failure identity lines and the trailing
/// verdict summary within this budget.
const VERIFICATION_EVIDENCE_OUTPUT_TAIL_BYTES: usize = 64 * 1024;

/// The wire/evidence token a durable verification outcome renders as
/// (`pass` / `fail` / `inconclusive` / `insufficient` /
/// `infrastructure_error`).
fn verification_outcome_token(outcome: &VerificationOutcome) -> String {
    match outcome {
        VerificationOutcome::Pass => "pass".into(),
        VerificationOutcome::Fail => "fail".into(),
        VerificationOutcome::Inconclusive => "inconclusive".into(),
        VerificationOutcome::Insufficient => "insufficient".into(),
        VerificationOutcome::InfrastructureError => "infrastructure_error".into(),
    }
}

/// The bounded excerpt an evidence body carries of a recorded
/// `output`: failure identities plus the trailing window, cut on char
/// boundaries inside the raw byte budget.
fn evidence_output_tail(output: &str) -> String {
    // A local inconclusive run carries a synthetic diagnostic line
    // (timeout, out-of-contract exit) ahead of the captured output.
    // That line is evidence metadata — keep it ahead of the excerpt
    // within the same budget rather than trimming it off the head.
    let (prefix, body) = split_synthetic_diagnostic(output);
    let identities = failure_identities(body);
    let remaining = VERIFICATION_EVIDENCE_OUTPUT_TAIL_BYTES.saturating_sub(prefix.len());
    let excerpt = retained_excerpt(body, &identities, remaining as u64, remaining, |s| {
        s.len() as u64
    });
    format!("{prefix}{excerpt}")
}

/// The static budget bounds every v2 request carries; the deadline
/// and remaining-runtime members are derived per request from the
/// Execution's recorded budget, never from this table.
#[derive(Debug, Clone)]
pub struct V2BudgetBounds {
    pub max_turns: u64,
    pub max_report_bytes: u64,
    pub max_log_bytes: u64,
    pub max_verification_commands: u64,
    pub max_continuation_refs: u64,
}

/// The installation-approved invariant set an InvariantCheck request
/// binds. A changed set is a new `(id, revision)` pair — the retained
/// body is immutable once written. An item may declare a mechanical
/// proof (`docs/evidence-gates.md`, #602).
#[derive(Debug, Clone)]
pub struct InvariantSetConfig {
    pub id: String,
    pub revision: u64,
    pub items: Vec<InvariantItem>,
}

/// The v2 dispatch profile the composition root supplies: where the
/// CAS root lives, which local repository sources base objects and
/// workspaces resolve against, the approved invariant set, the static
/// budget bounds, and the capability/egress surface every request
/// requires.
#[derive(Debug, Clone)]
pub struct V2Dispatch {
    /// The content-addressed retained-body store rooted at the
    /// installation state root — managed bodies record `bodies/…`
    /// catalogue paths.
    pub bodies: BodyStore,
    /// Local repository sources matched by the Work's recorded
    /// repository binding — the supervisor-side read path for base
    /// resolution and workspace preparation. The Worker never sees
    /// these paths.
    pub sources: Vec<RepositorySource>,
    /// The managed workspace root holding per-Work `ws-<work>` trees
    /// and their `.prepare` receipts. The supervisor fills this from
    /// its own `workspace_root` when installing the dispatch profile;
    /// `None` (direct unit/integration dispatch) skips receipt-backed
    /// legacy-base recovery.
    pub workspace_root: Option<PathBuf>,
    /// The approved invariant set; `None` refuses every
    /// InvariantCheck dispatch as `request.invariant_set_missing`.
    pub invariant_set: Option<InvariantSetConfig>,
    pub budget: V2BudgetBounds,
    /// Capabilities every v2 request requires the declaration to
    /// cover; writer roles additionally require `workspace_write`.
    pub capabilities: Vec<String>,
    /// Hostnames the request permits verification egress to. Empty
    /// denies all verification egress — the CONNECT proxy profile
    /// that gives these names meaning lands with the credential slice.
    pub verification_egress_hosts: Vec<String>,
}

impl V2Dispatch {
    /// The configured local source bound to this repository, if any —
    /// the supervisor-side read path base resolution and workspace
    /// preparation both resolve through.
    pub fn source_for(&self, repository: &RepositoryRef) -> Option<&RepositorySource> {
        self.sources.iter().find(|s| s.repository == *repository)
    }
}

/// Why a durable request could not be materialized into a v2 body.
#[derive(Debug)]
pub enum BuildError {
    /// A typed dispatch refusal — recorded as `dispatch_refused`.
    Refusal(DispatchRefusal),
    /// An infrastructure fault (store, filesystem, git): the pass
    /// fails and the request stays pending for the next pass.
    Fault(String),
}

impl std::fmt::Display for BuildError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refusal(r) => write!(f, "{r}"),
            Self::Fault(detail) => write!(f, "request materialization fault: {detail}"),
        }
    }
}

impl std::error::Error for BuildError {}

impl From<DispatchRefusal> for BuildError {
    fn from(r: DispatchRefusal) -> Self {
        Self::Refusal(r)
    }
}

impl From<StoreError> for BuildError {
    fn from(e: StoreError) -> Self {
        Self::Fault(e.to_string())
    }
}

fn refusal(r: DispatchRefusal) -> BuildError {
    BuildError::Refusal(r)
}

fn invalid(detail: impl Into<String>) -> DispatchRefusal {
    DispatchRefusal::RequestInvalid {
        detail: detail.into(),
    }
}

fn is_hex_sha1(s: &str) -> bool {
    s.len() == 40
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn wire_repository(repository: &RepositoryRef) -> WireRepository {
    WireRepository {
        host: repository.host.as_str().to_string(),
        repository: repository.repository.as_str().to_string(),
    }
}

fn wire_issue(issue: &IssueRef) -> WireIssue {
    WireIssue {
        host: issue.repository.host.as_str().to_string(),
        repository: issue.repository.repository.as_str().to_string(),
        issue: issue.issue.as_str().to_string(),
    }
}

/// Map a catalogue/filesystem failure to a dispatch refusal: absent or
/// reclaimed bodies take the caller's `missing` code, bytes that fail
/// verification are `body_corrupt`, and infrastructure faults stay
/// faults so the pass retries rather than refusing the request.
fn body_error_to_refusal(
    error: BodyError,
    missing: impl FnOnce(String) -> DispatchRefusal,
) -> BuildError {
    match error {
        BodyError::Missing { detail } => refusal(missing(detail)),
        BodyError::Unavailable { body_id, state } => {
            refusal(missing(format!("body {body_id} is {state}")))
        }
        BodyError::Corrupt { detail, .. } | BodyError::UnsafePath { detail } => {
            refusal(DispatchRefusal::BodyCorrupt { detail })
        }
        BodyError::Fault(detail) => BuildError::Fault(detail),
    }
}

/// The produced artifact a follow-on role binds: an acknowledged
/// handoff row, or — while an adopted Work has no handoff yet — the
/// coordinator-recorded adopted-head row (#382). Both carry the
/// fields the wire's `ArtifactRef` needs; the adopted row's produced
/// commit lives in the Work's bound repository mirror, never in the
/// handoff bare.
enum Predecessor {
    Handoff(ArtifactHandoff),
    Adopted(AdoptedArtifact),
}

impl Predecessor {
    fn artifact_id(&self) -> &str {
        match self {
            Self::Handoff(h) => &h.artifact_id,
            Self::Adopted(a) => &a.artifact_id,
        }
    }

    fn base(&self) -> &str {
        match self {
            Self::Handoff(h) => &h.base,
            Self::Adopted(a) => &a.base,
        }
    }

    fn produced(&self) -> Option<&str> {
        match self {
            Self::Handoff(h) => h.produced.as_deref(),
            Self::Adopted(a) => Some(&a.produced),
        }
    }

    fn manifest_digest(&self) -> Option<&str> {
        match self {
            Self::Handoff(h) => h.manifest_digest.as_deref(),
            Self::Adopted(a) => Some(&a.manifest_digest),
        }
    }
}

fn artifact_ref(predecessor: &Predecessor) -> Result<ArtifactRef, DispatchRefusal> {
    Ok(ArtifactRef {
        artifact_id: predecessor.artifact_id().to_string(),
        manifest_digest: predecessor
            .manifest_digest()
            .filter(|d| !d.is_empty())
            .map(str::to_string)
            .ok_or_else(|| DispatchRefusal::ArtifactUnavailable {
                detail: format!(
                    "predecessor {} has no manifest digest",
                    predecessor.artifact_id()
                ),
            })?,
        produced: predecessor.produced().map(str::to_string).ok_or_else(|| {
            DispatchRefusal::ArtifactUnavailable {
                detail: format!(
                    "predecessor {} has no produced commit",
                    predecessor.artifact_id()
                ),
            }
        })?,
    })
}

/// The adopted-head provenance a follow-on role binds when the Work
/// was admitted by `adopt` and no acknowledged handoff exists yet
/// (#382): `produced` is the Work's current accepted head — the
/// binding anchor until a `ChangeHead` observation lands — and `base`
/// the recorded fork point. A row absent from the store is returned
/// with an empty `manifest_digest` placeholder: the digest is derived
/// from repository objects, which a store transaction never reads —
/// the builder derives it and records the row after the gather
/// commits, before the body the pin goes into is minted.
fn adopted_predecessor(
    tx: &dyn ReadView,
    work: &Work,
) -> Result<Option<AdoptedArtifact>, StoreError> {
    let Some(binding) = &work.change_binding else {
        return Ok(None);
    };
    let Some(target) = workloop_core::work::current_target(tx, &work.id)? else {
        return Ok(None);
    };
    let artifact_id = format!(
        "{ADOPTED_ARTIFACT_PREFIX}{}/{}",
        work.id.0.as_str(),
        target.head.object
    );
    if let Some(row) = tx.adopted_artifact(&artifact_id)? {
        return Ok(Some(row));
    }
    Ok(Some(AdoptedArtifact {
        artifact_id,
        work_id: work.id.clone(),
        produced: target.head.object.clone(),
        base: binding.base.object.clone(),
        verification_placement: None,
        manifest_digest: String::new(),
        recorded_seq: 0,
    }))
}

/// Derive and record the adopted-artifact row the gather could not
/// mint — the manifest digest is a repository read a store transaction
/// never performs. Objects absent from the configured mirror are a
/// fault, not a refusal: the request stays pending until a mirror
/// sync (or `adopt`'s own fetch) lands them. Replays compare content
/// and are identical-content idempotent, so a crashed mint commits
/// harmlessly on the next pass.
fn mint_adopted_artifact(
    store: &impl Store,
    dispatch: &V2Dispatch,
    mut durable: Durable,
) -> Result<Durable, BuildError> {
    let Some(Predecessor::Adopted(pending)) = &durable.predecessor else {
        return Ok(durable);
    };
    if !pending.manifest_digest.is_empty() {
        return Ok(durable);
    }
    let source = dispatch
        .source_for(&durable.work.binding.repository)
        .filter(|s| s.path.is_dir())
        .ok_or_else(|| {
            refusal(DispatchRefusal::BaseUnavailable {
                detail: "no repository source is configured for this work".into(),
            })
        })?;
    let digest = crate::handoff::canonical_manifest_digest(
        &source.path,
        durable.work.binding.repository.repository.as_str(),
        &pending.base,
        &pending.produced,
    )
    .map_err(|e| BuildError::Fault(format!("adopted head manifest: {e}")))?;
    let mut artifact = pending.clone();
    artifact.manifest_digest = digest;
    store.transact(|tx| {
        // The adopted row's sequence lives in the same durable event
        // sequence domain as handoff `recorded_seq`: the verification
        // FIFO queue keys waiters across both subject kinds by it (#891).
        artifact.recorded_seq = tx.alloc_seq()?;
        tx.apply(&Effect::InsertAdoptedArtifact {
            artifact: artifact.clone(),
        })
    })?;
    durable.predecessor = Some(Predecessor::Adopted(artifact));
    Ok(durable)
}

/// The merge-conflict origin a conflict-repair request carries: the
/// exact `(source head, target revision)` pair observed by the host.
/// The pair is the repair basis — a missing revision or one naming a
/// foreign repository refuses dispatch rather than repairing a guessed
/// pair. A non-conflict request returns `None` and follows the review /
/// failed-evidence path.
fn conflict_origin(
    request: &InvocationRequest,
    work: &Work,
    predecessor: &Predecessor,
) -> Result<Option<FixOrigin>, BuildError> {
    if request.payload.get("kind").and_then(|k| k.as_str()) != Some("conflict_repair") {
        return Ok(None);
    }
    let revision = |field: &str| -> Result<CommitRevision, BuildError> {
        let value = request.payload.get(field).cloned().ok_or_else(|| {
            refusal(DispatchRefusal::EvidenceMissing {
                detail: format!("conflict repair payload has no {field} revision"),
            })
        })?;
        serde_json::from_value(value).map_err(|_| {
            refusal(DispatchRefusal::EvidenceMissing {
                detail: format!("conflict repair payload {field} is not an exact revision"),
            })
        })
    };
    let change = request
        .payload
        .get("change_request")
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            refusal(DispatchRefusal::EvidenceMissing {
                detail: "conflict repair payload names no change".into(),
            })
        })?;
    let head = revision("head")?;
    let base = revision("base")?;
    if head.repository != work.binding.repository || base.repository != work.binding.repository {
        return Err(refusal(DispatchRefusal::EvidenceMissing {
            detail: "conflict repair pair names a foreign repository".into(),
        }));
    }
    // The same exact-revision protections the review path applies: a
    // repaired pair must name two exact commits, and the source head
    // must be the produced commit the mounted workspace is pinned at.
    // A non-commit string or a source head the workspace does not
    // contain can never be repaired against.
    if !is_hex_sha1(&head.object) || !is_hex_sha1(&base.object) {
        return Err(refusal(DispatchRefusal::HeadStale {
            detail: "conflict repair pair does not carry exact commit ids".into(),
        }));
    }
    let produced = predecessor.produced().ok_or_else(|| {
        refusal(DispatchRefusal::ArtifactUnavailable {
            detail: format!(
                "predecessor {} has no produced commit",
                predecessor.artifact_id()
            ),
        })
    })?;
    if head.object != produced {
        return Err(refusal(DispatchRefusal::HeadStale {
            detail: format!(
                "the conflict source revision {} does not match the produced commit {produced} the workspace pins",
                head.object
            ),
        }));
    }
    let paths = request
        .payload
        .get("conflicting_paths")
        .and_then(|v| v.as_array())
        .map(|items| {
            items
                .iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    Ok(Some(FixOrigin::Conflict {
        change: change.to_string(),
        source_revision: head.object,
        target_revision: base.object,
        paths,
    }))
}

/// The wire review target for an adopted (review-only) Work —
/// `change`/`base`/`head`/`diff_digest` exact like `wire_target`, but
/// the base is the adopted binding's host-read fork point in place of
/// the acknowledged handoff's (review-arming.md D2) and the workspace
/// pins at the change head itself, so the produced-commit check does
/// not apply.
fn wire_target_adopted(
    work: &Work,
    target: &CoreDiffTarget,
    binding: &workloop_core::arm::ChangeBinding,
) -> Result<workloop_core::worker_v2::DiffTarget, DispatchRefusal> {
    let base = binding
        .base
        .as_ref()
        .ok_or_else(|| DispatchRefusal::ReviewSourceUnavailable {
            detail: "the adopted binding records no base revision".into(),
        })?;
    if target.change.repository != work.binding.repository
        || binding.repository != work.binding.repository
        || base.repository != work.binding.repository
    {
        return Err(DispatchRefusal::HeadStale {
            detail: "the current target names a foreign repository".into(),
        });
    }
    if !is_hex_sha1(&base.object) || !is_hex_sha1(&target.head.object) {
        return Err(DispatchRefusal::HeadStale {
            detail: "the current target does not carry exact commit ids".into(),
        });
    }
    let Some(target_revision) = &target.target_revision else {
        return Err(DispatchRefusal::TargetUnobserved {
            detail: "the target-branch revision is not yet observed".into(),
        });
    };
    let repository = work.binding.repository.clone();
    let snapshot = DiffSnapshot::new(
        target.change.clone(),
        CommitRevision::new(repository.clone(), base.object.clone())
            .map_err(|e| DispatchRefusal::HeadStale { detail: e })?,
        CommitRevision::new(repository, target.head.object.clone())
            .map_err(|e| DispatchRefusal::HeadStale { detail: e })?,
    );
    Ok(workloop_core::worker_v2::DiffTarget {
        change: target.change.change_request.as_str().to_string(),
        base: base.object.clone(),
        head: target.head.object.clone(),
        diff_digest: snapshot.snapshot_id(),
        target_revision: Some(target_revision.object.clone()),
    })
}

/// The wire review target for the Work's current accepted head —
/// `change`/`base`/`head` exact, `diff_digest` derived from the same
/// `(change, base, head)` triple `DiffSnapshot` digests everywhere
/// else. `base` is the recorded workspace fork point (the
/// acknowledged handoff's base), never a live re-read.
///
/// An ordinary producing Review/Fix mint binds the accepted head to the
/// acknowledged handoff's produced commit: a current target whose head
/// moved past it names code the mounted workspace does not contain, so
/// dispatch refuses `request.head_stale` (#589). A `kind: review_arm`
/// successor instead owes the arm's current observed target head, which
/// an external push may have advanced past the Work-wide predecessor
/// handoff (#894); it binds that target head against the same recorded
/// fork point and skips only the produced-commit equality check (#912).
fn wire_target(
    work: &Work,
    target: &CoreDiffTarget,
    predecessor: &Predecessor,
    review_arm_successor: bool,
) -> Result<workloop_core::worker_v2::DiffTarget, DispatchRefusal> {
    let base = predecessor.base();
    if !review_arm_successor {
        let produced =
            predecessor
                .produced()
                .ok_or_else(|| DispatchRefusal::ArtifactUnavailable {
                    detail: format!(
                        "predecessor {} has no produced commit",
                        predecessor.artifact_id()
                    ),
                })?;
        // The workspace this request launches into is pinned at the
        // acknowledged handoff's produced commit; a current target whose
        // head has moved past it names code the mounted workspace does
        // not contain — refuse HeadStale so a later pass binds the new
        // head from a fresh handoff instead.
        if target.head.object != produced {
            return Err(DispatchRefusal::HeadStale {
                detail: format!(
                    "the current target head {} moved past the produced commit {produced} the workspace pins",
                    target.head.object
                ),
            });
        }
    }
    if target.change.repository != work.binding.repository {
        return Err(DispatchRefusal::HeadStale {
            detail: "the current target names a foreign repository".into(),
        });
    }
    if !is_hex_sha1(base) || !is_hex_sha1(&target.head.object) {
        return Err(DispatchRefusal::HeadStale {
            detail: "the current target does not carry exact commit ids".into(),
        });
    }
    // A dispatch before the target-branch revision is observed pins
    // nothing the report could later prove — the review waits for the
    // observation rather than minting a body that can never bind
    // (wire docs: an absent revision proves no match).
    let Some(target_revision) = &target.target_revision else {
        return Err(DispatchRefusal::TargetUnobserved {
            detail: "the target-branch revision is not yet observed".into(),
        });
    };
    let repository = work.binding.repository.clone();
    let snapshot = DiffSnapshot::new(
        target.change.clone(),
        CommitRevision::new(repository.clone(), base)
            .map_err(|e| DispatchRefusal::HeadStale { detail: e })?,
        CommitRevision::new(repository, target.head.object.clone())
            .map_err(|e| DispatchRefusal::HeadStale { detail: e })?,
    );
    Ok(workloop_core::worker_v2::DiffTarget {
        change: target.change.change_request.as_str().to_string(),
        base: base.to_string(),
        head: target.head.object.clone(),
        diff_digest: snapshot.snapshot_id(),
        target_revision: Some(target_revision.object.clone()),
    })
}

/// Resolve one ordered spec source snapshot to its retained body and
/// verify it against the approved spec identity — the §4.3 Coding/Fix
/// freshness check. Order is the spec's declared order; it is never
/// sorted or deduplicated here (duplicate identities are refused by
/// `WorkerRequestV2::validate`).
fn resolve_grouped_issue(
    bodies: &BodyStore,
    catalog: &dyn BodyCatalog,
    source: &workloop_core::identity::SourceSnapshot,
    effective: &(String, String),
    order: u64,
    total: &mut u64,
) -> Result<GroupedIssue, BuildError> {
    let expected = wire_issue(&source.issue);
    let path = IssueSnapshotBody::lookup_path(&expected, &effective.0, &effective.1);
    let resolved = bodies
        .resolve_at(catalog, CAS_CATEGORY, &path)
        .map_err(|e| {
            body_error_to_refusal(e, |detail| DispatchRefusal::SnapshotMissing { detail })
        })?
        .ok_or_else(|| {
            refusal(DispatchRefusal::SnapshotMissing {
                detail: format!(
                    "no retained snapshot for issue {} at {}",
                    source.issue.issue, effective.0
                ),
            })
        })?;
    if resolved.bytes.len() as u64 > MAX_INPUT_BODY_BYTES {
        return Err(refusal(DispatchRefusal::BodyOversize {
            detail: format!(
                "issue {} snapshot body is {} bytes",
                source.issue.issue,
                resolved.bytes.len()
            ),
        }));
    }
    *total = total.saturating_add(resolved.bytes.len() as u64);
    if *total > MAX_INPUT_TOTAL_BYTES {
        return Err(refusal(DispatchRefusal::BodyOversize {
            detail: format!("issue snapshot inputs exceed {MAX_INPUT_TOTAL_BYTES} bytes total"),
        }));
    }
    let snapshot = IssueSnapshotBody::parse(&resolved.bytes).map_err(|e| {
        refusal(DispatchRefusal::BodyCorrupt {
            detail: format!("issue {} snapshot: {e}", source.issue.issue),
        })
    })?;
    // The retained body must be exactly the effective read: identity,
    // the effective revision, and the spec's content digest all agree,
    // and the body's own title/body recompute to the recorded content
    // digest. `effective` is the freshest same-digest authoritative
    // read (or the spec pair itself), so a refresh keeps this snapshot
    // retained while a spec-bound revision token would go stale under
    // benign `source_revision` drift (#703).
    if snapshot.issue != expected
        || snapshot.source_revision != effective.0
        || snapshot.content_digest != source.content_digest
        || issue_content_digest(&snapshot.title, &snapshot.body) != snapshot.content_digest
    {
        return Err(refusal(DispatchRefusal::SnapshotStale {
            detail: format!(
                "issue {} retained snapshot disagrees with the approved spec snapshot",
                source.issue.issue
            ),
        }));
    }
    Ok(GroupedIssue {
        order,
        issue: expected,
        source_revision: effective.0.clone(),
        snapshot_digest: resolved.body_id.clone(),
        body: IssueBodyRef {
            body_ref: path,
            bytes: resolved.bytes.len() as u64,
            digest: snapshot.wire_digest(),
        },
    })
}

/// Retain one derived body at its deterministic `<type>/<digest>`
/// lookup path and return the resolved row the wire refs bind.
fn retain_derived(
    bodies: &BodyStore,
    catalog: &dyn BodyCatalog,
    prefix: &str,
    digest: &str,
    bytes: &[u8],
    now_unix_seconds: i64,
    horizon: Option<i64>,
) -> Result<ResolvedBody, BuildError> {
    if bytes.len() as u64 > MAX_INPUT_BODY_BYTES {
        return Err(refusal(DispatchRefusal::BodyOversize {
            detail: format!("retained {prefix} body is {} bytes", bytes.len()),
        }));
    }
    let path = format!("bodies/{prefix}/{digest}");
    bodies
        .retain_at(
            catalog,
            CAS_CATEGORY,
            &path,
            bytes,
            now_unix_seconds,
            horizon,
        )
        .map_err(|e| match e {
            BodyError::Fault(detail) => BuildError::Fault(detail),
            other => BuildError::Fault(other.to_string()),
        })?;
    bodies
        .resolve_at(catalog, CAS_CATEGORY, &path)
        .map_err(|e| BuildError::Fault(e.to_string()))?
        .ok_or_else(|| BuildError::Fault(format!("retained {prefix} body did not resolve")))
}

/// Everything the durable reads produced for one request — collected
/// inside one transaction so the body is built against a single
/// consistent view.
struct Durable {
    store_id: String,
    work: Work,
    execution: Execution,
    spec: SpecSnapshot,
    predecessor: Option<Predecessor>,
    target: Option<CoreDiffTarget>,
    /// The work's latest sealed round across all targets — prior-review
    /// context for a CodeReview source.
    latest_round: Option<ReviewRound>,
    /// `(round, judgment, occurrences)` when the current target's
    /// latest sealed round carries an exact-set judgment — the
    /// review-origin fix evidence.
    judged_round: Option<(ReviewRound, RoundJudgment, Vec<FindingOccurrence>)>,
    /// Failed mechanical verification results on the predecessor
    /// artifact — the pre-publication fix evidence.
    failed_verification: Vec<VerificationResult>,
    /// The still-standing violated invariant ids as
    /// `(artifact_id, produced, invariant_id)` triples (#772): a
    /// report-judged violation records no `VerificationResult`, so the
    /// repair Fix binds these as `invariant`-kind failed evidence
    /// instead of refusing `evidence_missing`. The artifact is the
    /// durable row that produced the judged revision — a scope no
    /// artifact owns cannot honestly bind and is left out.
    violated_invariants: Vec<(String, String, String)>,
    /// Every recorded verification result on the assessed artifact —
    /// pass, fail, and inconclusive alike — the machine evidence an
    /// InvariantCheck judges from.
    verification: Vec<VerificationResult>,
    /// The adopted Work's change binding (D2): the bound-change record
    /// a review-only Work reads its base and target-branch revisions
    /// from in place of a producing handoff.
    adopted_binding: Option<workloop_core::arm::ChangeBinding>,
    /// Per spec source, in declared order: the freshest authoritative
    /// `(source_revision, content_digest)` read whose digest equals the
    /// spec's — the read the retained snapshot resolves to — falling
    /// back to the spec-bound pair when no matching read is recorded.
    /// `source_revision` drift without a digest move re-baselines the
    /// freshness check instead of letting the spec-recorded token go
    /// stale under a `Matches` gate (#703).
    effective_sources: Vec<(String, String)>,
    /// The newest report-bearing producing Invocation's accepted report
    /// when it carried `commit_screen_refused` (#780, #879): `Some`
    /// marks the retry context owes the bounded refusal evidence — the
    /// retained report's CAS id, or `None` when the fact kept no bytes
    /// (the marker still forwards, its coordinates absent).
    refusal_evidence: Option<Option<String>>,
    /// The base commit frozen by the Work's newest prior Coding request
    /// body, if any. Later Coding requests of an existing Work (retry,
    /// resume, empty-produce re-drive) reuse it so the live `ws-<work>`
    /// receipt pin is never contradicted by a target ref that moved
    /// after the Work's first Coding dispatch.
    prior_coding_base: Option<String>,
}

/// Find the base commit frozen by the Work's newest prior Coding
/// request body. Only the first Coding request of a Work resolves the
/// target ref fresh; every later one reuses this recorded base.
///
/// Order is explicit, never storage-iteration dependent: Executions are
/// ranked by their durable `ordinal`, and each Execution's requests are
/// read in committed order (`requests_for_execution`) from newest to
/// oldest. When a Work's only prior Coding invocations are bodyless
/// legacy v1 rows, the live `ws-<work>` prepare receipt's base is reused
/// when `workspace_root` is available and the receipt exists (regardless
/// of whether the tree is absent or empty), else the newest acknowledged
/// handoff base when 40-hex (even when `workspace_root` is unavailable).
/// If neither records a base and a non-empty `ws-<work>` exists, the
/// Coding request fails closed as `request.base_unavailable` instead of
/// resolving a possibly moved target fresh; with no recorded base and no
/// non-empty workspace content (including an unavailable workspace root)
/// there is no workspace pin to contradict and the first v2 base resolves
/// fresh. A v2 body older than a newer bodyless Coding invocation is
/// ambiguous and faults instead of silently reusing the stale pin or
/// re-resolving the target.
fn prior_coding_base(
    tx: &dyn workloop_core::store::TxView,
    work_id: &WorkId,
    workspace_root: Option<&Path>,
) -> Result<Option<String>, BuildError> {
    let mut executions = tx.executions_for_work(work_id)?;
    executions.sort_by_key(|execution| execution.ordinal);
    let mut bodyless_coding: Option<String> = None;
    for execution in executions.iter().rev() {
        let requests = tx.requests_for_execution(&execution.id)?;
        for request in requests.iter().rev() {
            if request.role != InvocationRole::Coding {
                continue;
            }
            let invoked = tx.invocation_for_request(&request.request_id)?.is_some();
            match tx.worker_request_body(&request.request_id)? {
                Some(body) => {
                    if let Some(bodyless) = &bodyless_coding {
                        return Err(BuildError::Fault(format!(
                            "recorded Coding invocation {bodyless} has no durable request body \
                             while an older Coding body {} exists",
                            request.request_id
                        )));
                    }
                    let wire = WorkerRequestV2::parse(&body.canonical_body).map_err(|e| {
                        BuildError::Fault(format!(
                            "recorded Coding request body for {} does not parse: {e}",
                            request.request_id
                        ))
                    })?;
                    if wire.work_id != work_id.0 || !is_hex_sha1(&wire.base.object) {
                        return Err(BuildError::Fault(format!(
                            "recorded Coding request body for {} does not bind this work's base",
                            request.request_id
                        )));
                    }
                    return Ok(Some(wire.base.object));
                }
                None if invoked => {
                    bodyless_coding.get_or_insert_with(|| request.request_id.clone());
                }
                // A pending/unconsumed request (including this one) or a
                // dispatch refused before a body was recorded carries no
                // pinned base yet.
                None => {}
            }
        }
    }
    if bodyless_coding.is_some() {
        // A legacy v1 Coding invocation has no v2 request body; its
        // workspace pin can still live in the live `ws-<work>` prepare
        // receipt (or the newest acknowledged handoff's base). Reuse
        // that recorded base instead of resolving a moved target fresh
        // and contradicting the existing workspace pin.
        if let Some(workspace_root) = workspace_root {
            let receipt_base =
                workspace::live_receipt_base(workspace_root, &work_id.0).map_err(|_| {
                    refusal(DispatchRefusal::BaseUnavailable {
                        detail: "legacy coding history workspace state is unreadable".into(),
                    })
                })?;
            if let Some(base) = receipt_base {
                return Ok(Some(base));
            }
        }
        if let Some(base) = workloop_core::work::latest_acknowledged_handoff(tx, work_id)?
            .map(|handoff| handoff.base)
            .filter(|base| is_hex_sha1(base))
        {
            return Ok(Some(base));
        }
        if let Some(root) = workspace_root {
            let has_content = match workspace::live_workspace_has_content(root, &work_id.0) {
                Ok(has_content) => has_content,
                Err(_) => {
                    return Err(refusal(DispatchRefusal::BaseUnavailable {
                        detail: "legacy coding history workspace state is unreadable".into(),
                    }));
                }
            };
            if has_content {
                return Err(refusal(DispatchRefusal::BaseUnavailable {
                    detail: "legacy coding history has no recorded workspace base".into(),
                }));
            }
        }
    }
    Ok(None)
}

fn gather(
    tx: &mut dyn workloop_core::store::TxView,
    request: &InvocationRequest,
) -> Result<Durable, BuildError> {
    let store_id = tx.store_id()?;
    let work = tx
        .work(&request.work_id)?
        .ok_or_else(|| refusal(invalid("request names no work")))?;
    let execution = tx
        .execution(&request.execution_id)?
        .ok_or_else(|| refusal(invalid("request names no execution")))?;
    if execution.work_id != work.id {
        return Err(refusal(invalid("execution belongs to another work")));
    }
    // The request must bind the spec revision the Work currently runs
    // on and the operator last approved — anything else is a spec the
    // approval gate no longer stands behind.
    if request.spec_revision != work.spec || request.spec_revision != work.approved_spec {
        return Err(refusal(DispatchRefusal::SpecMismatch {
            detail: format!(
                "request spec revision {} is not the work's approved {}",
                request.spec_revision, work.approved_spec
            ),
        }));
    }
    let spec = tx
        .spec(&work.id, Some(request.spec_revision))?
        .ok_or_else(|| refusal(invalid("request spec revision is not recorded")))?;
    // The effective read a source resolves against is the freshest
    // authoritative Issue observation whose content digest equals the
    // spec's — the same latest-wins (observed time, then record order)
    // rule the source gate evaluates, restricted to Open reads. The
    // filter cannot diverge from the gate's pick: gather runs only
    // under a `Matches` gate, and under `Matches` the gate's own latest
    // observation per source is already an Open read with the spec's
    // digest — a newer Closed/Unavailable/digest-moved read would have
    // held the gate upstream in the same ingest that wrote it. The
    // spec is immutable, so the freshness baseline tracks the latest
    // same-digest read rather than holding the token recorded at
    // approval (#703).
    let mut latest_reads: BTreeMap<&IssueRef, (i64, usize, (String, String))> = BTreeMap::new();
    let observations = tx.observations_for_work(&work.id)?;
    for (index, observation) in observations.iter().enumerate() {
        if let ObservationFact::Issue {
            issue,
            source_revision,
            content_digest,
            state,
        } = &observation.fact
            && state == &IssueState::Open
        {
            let replace = latest_reads
                .get(issue)
                .is_none_or(|(t, i, _)| (*t, *i) < (observation.observed_unix_seconds, index));
            if replace {
                latest_reads.insert(
                    issue,
                    (
                        observation.observed_unix_seconds,
                        index,
                        (source_revision.clone(), content_digest.clone()),
                    ),
                );
            }
        }
    }
    let effective_sources = spec
        .payload
        .sources
        .iter()
        .map(|source| {
            latest_reads
                .get(&source.issue)
                .filter(|(_, _, (_, digest))| digest == &source.content_digest)
                .map(|(_, _, read)| read.clone())
                .unwrap_or_else(|| {
                    (
                        source.source_revision.clone(),
                        source.content_digest.clone(),
                    )
                })
        })
        .collect();
    let adopted_binding = if work.provenance == WorkProvenance::Adopted {
        tx.change_binding_for_work(&work.id)?
    } else {
        None
    };

    // The custody-refusal evidence (#780, #879) is producing-lane
    // context only: Coding and Fix requests scan the bounded lookback
    // of producing attempts; read-only roles never mint one.
    let refusal_evidence = if matches!(request.role, InvocationRole::Coding | InvocationRole::Fix) {
        refused_commit_evidence(tx, &work.id)?
    } else {
        None
    };

    let needs_predecessor = matches!(
        request.role,
        InvocationRole::Fix | InvocationRole::InvariantCheck | InvocationRole::Review
    );
    let predecessor = if needs_predecessor {
        match workloop_core::work::latest_acknowledged_handoff(tx, &work.id)? {
            Some(handoff) => Some(Predecessor::Handoff(handoff)),
            // An adopted Work with no producing Invocation yet binds
            // the coordinator-recorded adopted head instead (#382).
            None => adopted_predecessor(tx, &work)?.map(Predecessor::Adopted),
        }
    } else {
        None
    };

    let (
        target,
        latest_round,
        judged_round,
        failed_verification,
        violated_invariants,
        verification,
    ) = match request.role {
        InvocationRole::Coding => (None, None, None, vec![], vec![], vec![]),
        InvocationRole::Fix => {
            let Some(predecessor) = &predecessor else {
                return Err(refusal(DispatchRefusal::ArtifactUnavailable {
                    detail: "no acknowledged handoff or adopted head binds this work".into(),
                }));
            };
            let failed = tx
                .verification_results(predecessor.artifact_id())?
                .into_iter()
                .filter(|r| {
                    r.result == VerificationOutcome::Fail && !is_bound_marker(&r.environment_digest)
                })
                .collect();
            // A report-judged invariant violation is repair evidence
            // too (#772): it records no `VerificationResult`, so the
            // still-standing negative items — the same scopes the
            // override disposition discharges — bind as
            // `invariant`-kind failed evidence below. Each scope names
            // the artifact that produced its judged revision: an
            // accepted head and a pending produced are different
            // artifacts, and the evidence body's `produced` must agree
            // with the artifact it stamps.
            let mut violated = Vec::new();
            for (produced, id) in
                workloop_core::work::standing_violated_invariant_scopes(tx, &work, &execution)?
            {
                if let Some(artifact_id) =
                    workloop_core::work::lane_artifact_id_for_produced(tx, &work, &produced)?
                {
                    violated.push((artifact_id, produced, id));
                }
            }
            let target = workloop_core::work::current_target(tx, &work.id)?;
            let latest_round = tx.latest_round(&work.id)?;
            // The review origin exists only when the current target's
            // latest sealed round carries an exact-set judgment —
            // anything else (no target, no round, no judgment, a
            // judgment over a different occurrence set) is not
            // review-driven evidence and the fix falls back to
            // mechanical failure evidence.
            let judged_round = match &target {
                Some(t) => match workloop_core::work::latest_round_for_target(tx, &work.id, t)? {
                    Some(round) => match tx.judgment_for_round(&round.id)? {
                        Some(judgment) if judgment.set_digest == round.set_digest => {
                            let occurrences = tx.occurrences(&round.id)?;
                            Some((round, judgment, occurrences))
                        }
                        Some(_) => {
                            return Err(refusal(DispatchRefusal::JudgmentStale {
                                detail: format!(
                                    "judgment for round {} does not bind its sealed occurrence set",
                                    round.id
                                ),
                            }));
                        }
                        None => None,
                    },
                    None => None,
                },
                None => None,
            };
            (target, latest_round, judged_round, failed, violated, vec![])
        }
        InvocationRole::InvariantCheck => {
            let Some(predecessor) = &predecessor else {
                return Err(refusal(DispatchRefusal::ArtifactUnavailable {
                    detail: "no acknowledged handoff or adopted head binds this work".into(),
                }));
            };
            // The check judges from machine evidence: every recorded
            // verification run on the assessed artifact — pass, fail,
            // and inconclusive — never just the failures.
            let verification = tx.verification_results(predecessor.artifact_id())?;
            (None, None, None, vec![], vec![], verification)
        }
        InvocationRole::Review => {
            let target = workloop_core::work::current_target(tx, &work.id)?;
            let latest_round = tx.latest_round(&work.id)?;
            (target, latest_round, None, vec![], vec![], vec![])
        }
    };

    Ok(Durable {
        store_id: store_id.0,
        work,
        execution,
        spec,
        predecessor,
        target,
        latest_round,
        judged_round,
        failed_verification,
        violated_invariants,
        verification,
        adopted_binding,
        effective_sources,
        refusal_evidence,
        // Resolved after deadline and envelope prevalidation, before any
        // source fetch or adopted-artifact mint can run.
        prior_coding_base: None,
    })
}

/// How many producing Invocations the refusal lookback examines,
/// newest included, before an old refusal stops resurfacing (#879).
const REFUSAL_LOOKBACK_INVOCATIONS: usize = 8;

/// The verdict one producing Invocation left on the refusal context.
#[derive(Clone)]
enum RefusalVerdict {
    /// No accepted `WorkerReport` fact, or its classification is
    /// `absent`: the attempt produced no verdict and does not consume a
    /// standing refusal (#879).
    NoVerdict,
    /// The first accepted report classified `commit_screen_refused`
    /// (#780), carrying the retained report's CAS id when the fact kept
    /// bytes.
    Refused(Option<String>),
    /// Any other accepted report consumes the refusal and clears it.
    Consumed,
}

/// The newest report-bearing producing Invocation's first-accepted
/// WorkerReport fact when it carried `commit_screen_refused` (#780) —
/// the outer `Some` marks the refusal, the inner carries the CAS id
/// (`None` when the fact kept no bytes). A newer report that is
/// anything other than `absent` clears the forwarding: the retry binds
/// the freshest producing outcome, never an older refusal a successor
/// already consumed. An `absent` successor left no report and consumed
/// no verdict, so the lookback falls through to the newest report-bearing
/// producing Invocation, bounded to [`REFUSAL_LOOKBACK_INVOCATIONS`]
/// producing Invocations so an old refusal cannot resurface after a
/// long gap (#879). "Newest" is the last Coding/Fix Invocation across
/// the Work's executions in record order; first-accepted wins inside
/// one Invocation, the same rule `terminal_report_outcome` reads.
fn refused_commit_evidence(
    tx: &dyn ReadView,
    work_id: &workloop_core::domain::WorkId,
) -> Result<Option<Option<String>>, StoreError> {
    let mut producing = Vec::new();
    for execution in tx.executions_for_work(work_id)? {
        let mut accepted: BTreeMap<String, RefusalVerdict> = BTreeMap::new();
        for observation in tx.observations_for_execution(&execution.id)? {
            if let ObservationFact::WorkerReport {
                invocation_id,
                classification,
                reason_code,
                report,
                ..
            } = &observation.fact
            {
                accepted.entry(invocation_id.0.clone()).or_insert_with(|| {
                    if matches!(classification, ReportClassification::Absent) {
                        RefusalVerdict::NoVerdict
                    } else if reason_code.as_deref() == Some("commit_screen_refused") {
                        RefusalVerdict::Refused(report.as_ref().map(|e| e.body_id.clone()))
                    } else {
                        RefusalVerdict::Consumed
                    }
                });
            }
        }
        for invocation in tx.invocations_for_execution(&execution.id)? {
            if matches!(
                invocation.role,
                InvocationRole::Coding | InvocationRole::Fix
            ) {
                producing.push(
                    accepted
                        .get(&invocation.id.0)
                        .cloned()
                        .unwrap_or(RefusalVerdict::NoVerdict),
                );
            }
        }
    }
    for verdict in producing.iter().rev().take(REFUSAL_LOOKBACK_INVOCATIONS) {
        match verdict {
            RefusalVerdict::NoVerdict => continue,
            RefusalVerdict::Refused(body_id) => return Ok(Some(body_id.clone())),
            RefusalVerdict::Consumed => return Ok(None),
        }
    }
    Ok(None)
}

/// Render the `commit_screen_refused` retry context (#780): resolve
/// the retained report body, parse `reason.refusal`, and bound it to
/// the marked `constraints` entry the worker contract names — or the
/// bare marker when the fact kept no bytes or the bytes no longer
/// resolve or parse. The marker still forwards either way: the durable
/// fact, not the body, is the evidence a refusal happened, and
/// forwarding context is never a dispatch refusal.
fn refusal_constraint(
    bodies: &BodyStore,
    catalog: &dyn BodyCatalog,
    body_id: Option<&str>,
) -> String {
    let refusal = body_id
        .and_then(|id| bodies.resolve(catalog, id).ok().flatten())
        .and_then(|resolved| serde_json::from_slice::<WorkerReportV2>(&resolved.bytes).ok())
        .and_then(|report| report.reason.refusal);
    match refusal {
        Some(refusal) => refusal.constraint_entry(),
        None => format!(
            "{REFUSAL_CONSTRAINT_PREFIX} the previous attempt's managed commit was refused — \
             the staged diff carried credential-shaped literals. The report carried no refusal \
             evidence; re-check the staged diff for credential-shaped literals before \
             re-committing."
        ),
    }
}

/// Build the durable v2 request body for one pending `InvocationRequest`.
/// `invocation_id` is allocated by the caller so the consume commit can
/// record the Invocation and the body atomically.
/// Preflight the closed-envelope `request.invalid` conditions that are
/// derivable from the gathered spec before any external git probe,
/// filesystem workspace probe, or `AdoptedArtifact` mint/insert runs.
/// Mirrors the reachable `WorkerRequestV2::validate` checks for the wire
/// built below: `work_id` identifier grammar, `verification_argv`
/// command bound, and duplicate issue identities (the InvariantCheck
/// evidence list is already staged down to the command bound before the
/// final validation, and the remaining role/capability/base invariants
/// are construction constants).
fn prevalidate_request_envelope(
    request: &InvocationRequest,
    durable: &Durable,
    dispatch: &V2Dispatch,
) -> Result<(), BuildError> {
    let invalid = |detail: String| {
        refusal(DispatchRefusal::RequestInvalid {
            detail: format!("built request failed validation: request.invalid: {detail}"),
        })
    };
    if !workloop_core::executor::transfer_id_is_valid(&durable.work.id.0) {
        return Err(invalid(format!(
            "work_id {:?} is not a safe identifier",
            durable.work.id.0
        )));
    }
    if matches!(request.role, InvocationRole::Coding | InvocationRole::Fix) {
        let max = dispatch.budget.max_verification_commands;
        let count = durable.spec.payload.verification_argv.len() as u64;
        if count > max {
            return Err(invalid(format!(
                "verification_argv has {count} commands, budget allows {max}"
            )));
        }
        for (index, source) in durable.spec.payload.sources.iter().enumerate() {
            if durable.spec.payload.sources[..index]
                .iter()
                .any(|prior| prior.issue == source.issue)
            {
                return Err(invalid(format!(
                    "duplicate issue identity {} in group order",
                    source.issue.issue
                )));
            }
        }
    }
    Ok(())
}

fn validate_built_request(wire: &WorkerRequestV2) -> Result<(), BuildError> {
    WorkerRequestV2::parse(&wire.to_canonical_bytes())
        .map(|_| ())
        .map_err(|e| match e {
            workloop_core::worker_v2::RequestInvalid::Invalid { .. } => {
                refusal(DispatchRefusal::RequestInvalid {
                    detail: format!("built request failed validation: {e}"),
                })
            }
            other => BuildError::Fault(format!("built request failed validation: {other}")),
        })
}

pub fn build_request_body(
    store: &impl Store,
    dispatch: &V2Dispatch,
    request: &InvocationRequest,
    invocation_id: &str,
    now_unix_seconds: i64,
) -> Result<WorkerRequestBody, BuildError> {
    // --- budget ---------------------------------------------------------
    // Check the deadline before the gather or any adopted-artifact mint:
    // an expired request performs no filesystem/worktree probe, source
    // read, or store write and always receives the deterministic deadline
    // refusal. The deadline anchors at first dispatch: the Execution's
    // recorded runtime limit shifted by the durably excluded pause spans —
    // the same active-time bound `over_runtime` enforces (#710), so a
    // pause that spanned the old wall instant does not strand a resumed
    // Execution at dispatch. `max_runtime_seconds` is what remains.
    let mut execution_slot: Option<Result<Execution, BuildError>> = None;
    store.transact(|tx| {
        execution_slot = Some(match tx.execution(&request.execution_id)? {
            Some(execution) => Ok(execution),
            None => Err(refusal(invalid("request names no execution"))),
        });
        Ok(())
    })?;
    let execution = execution_slot.expect("transact ran the execution precheck")?;
    let runtime_limit = i64::try_from(execution.budget.runtime_limit_seconds).unwrap_or(i64::MAX);
    let deadline = execution
        .runtime_deadline_unix_seconds(now_unix_seconds)
        .unwrap_or_else(|| now_unix_seconds.saturating_add(runtime_limit));
    if deadline <= now_unix_seconds {
        return Err(refusal(invalid("request deadline has already elapsed")));
    }
    let budget = RequestBudget {
        deadline_unix_seconds: deadline,
        max_runtime_seconds: (deadline - now_unix_seconds) as u64,
        max_turns: dispatch.budget.max_turns,
        max_report_bytes: dispatch.budget.max_report_bytes,
        max_log_bytes: dispatch.budget.max_log_bytes,
        max_verification_commands: dispatch.budget.max_verification_commands,
        max_continuation_refs: dispatch.budget.max_continuation_refs,
    };

    // The gather runs inside one read transaction; a typed refusal is
    // carried out through the captured slot because `transact`'s
    // closure may only fail with `StoreError`. The transaction is
    // read-only, so committing after a refusal writes nothing. Envelope
    // prevalidation then runs before the workspace receipt probe, source
    // manifest read, or `AdoptedArtifact` insert below, so an invalid
    // request refuses as `request.invalid` without side effects.
    let mut gathered: Option<Result<Durable, BuildError>> = None;
    store.transact(|tx| {
        gathered = Some(gather(tx, request));
        Ok(())
    })?;
    let gathered = gathered.expect("transact ran the gather closure")?;
    prevalidate_request_envelope(request, &gathered, dispatch)?;
    let mut durable = gathered;
    let workspace_root = dispatch.workspace_root.as_deref();
    if matches!(request.role, InvocationRole::Coding) {
        let work_id = durable.work.id.clone();
        let mut prior: Option<Result<Option<String>, BuildError>> = None;
        store.transact(|tx| {
            prior = Some(prior_coding_base(tx, &work_id, workspace_root));
            Ok(())
        })?;
        durable.prior_coding_base = prior.expect("transact ran the prior-base query")?;
    }
    let durable = mint_adopted_artifact(store, dispatch, durable)?;

    let catalog = store.body_catalog();
    let horizon = CategoryLimits::documented_default(CAS_CATEGORY)
        .and_then(|limits| limits.max_age)
        .map(|max_age| now_unix_seconds.saturating_add(max_age));

    // --- shared inputs -------------------------------------------------
    // Grouped issue snapshots are Coding/Fix inputs only: the read-only
    // roles bind artifacts and sets, never issue bodies, so a reclaimed
    // snapshot must not refuse a request that would never read it.
    let mut input_total: u64 = 0;
    let mut issues = Vec::new();
    if matches!(request.role, InvocationRole::Coding | InvocationRole::Fix) {
        for (order, (source, effective)) in durable
            .spec
            .payload
            .sources
            .iter()
            .zip(&durable.effective_sources)
            .enumerate()
        {
            issues.push(resolve_grouped_issue(
                &dispatch.bodies,
                catalog,
                source,
                effective,
                order as u64,
                &mut input_total,
            )?);
        }
    }

    // The operator resume note (#704) rides this request as a trailing,
    // visibly marked constraints entry — the same list the goal body
    // renders, so the note reaches the worker identically in both
    // places and the retained goal digest binds it too. Absent a note
    // the list is the spec's constraints verbatim.
    let mut constraints = durable.spec.payload.constraints.clone();
    // The custody-refusal evidence (#780) rides the same marked
    // constraints member the resume note uses — the task's closed
    // member set admits nothing else, and the entry renders into the
    // retained goal body, so the retry receives it identically in
    // both places.
    if let Some(body_id) = &durable.refusal_evidence {
        constraints.push(refusal_constraint(
            &dispatch.bodies,
            catalog,
            body_id.as_deref(),
        ));
    }
    if let Some(note) = &request.resume_note {
        constraints.push(format!("operator-resume-note: {note}"));
    }

    // The goal body: the approved intent and constraints rendered as
    // Markdown, retained at its type-tagged digest path. The role is
    // part of the render so a Coding and a Fix goal over one spec are
    // distinct immutable bodies.
    let goal_bytes = goal_body_bytes(
        request.role.clone(),
        &durable.spec.payload.intent,
        &constraints,
    );
    let goal_digest = goal_body_digest(&goal_bytes);
    let goal = if matches!(request.role, InvocationRole::Coding | InvocationRole::Fix) {
        let resolved = retain_derived(
            &dispatch.bodies,
            catalog,
            "goal",
            &goal_digest,
            &goal_bytes,
            now_unix_seconds,
            horizon,
        )?;
        input_total = input_total.saturating_add(resolved.bytes.len() as u64);
        if input_total > MAX_INPUT_TOTAL_BYTES {
            return Err(refusal(DispatchRefusal::BodyOversize {
                detail: format!("request inputs exceed {MAX_INPUT_TOTAL_BYTES} bytes total"),
            }));
        }
        Some(GoalRef {
            body_ref: format!("bodies/goal/{goal_digest}"),
            media_type: "text/markdown".into(),
            bytes: resolved.bytes.len() as u64,
            digest: goal_digest,
        })
    } else {
        None
    };

    // --- base object ----------------------------------------------------
    // A Work's first Coding request resolves the immutable target commit
    // from the configured source mirror's target ref after a bounded
    // refresh (#869) — never the mirror's mutable HEAD — and freezes it
    // into this request body. Later Coding requests of the same Work
    // (retry, resume, empty-produce re-drive) reuse the recorded base so
    // a moved target ref cannot rewrite an existing Work or collide
    // with its live `ws-<work>` receipt. Follow-on roles pin the
    // acknowledged handoff's recorded base, which is the workspace's
    // durable start and what `workspace::prepare` re-validates.
    //
    // External base resolution (the target-ref fetch and mirror `HEAD`
    // alignment) runs only after the request deadline check above and
    // the closed-envelope validation below, so an expired or invalid
    // request never triggers external git work or a mirror mutation and
    // always returns its deterministic deadline/validation refusal. The
    // placeholder for a fresh Coding base is a structurally valid
    // 40-hex object that the preflight validation sees before any
    // source probe; the resolved commit replaces it and the digest is
    // recomputed before the final validation.
    let mut fresh_coding_base = false;
    let base_object = match request.role {
        InvocationRole::Coding => match durable.prior_coding_base {
            Some(base) => base,
            None => {
                fresh_coding_base = true;
                "0".repeat(40)
            }
        },
        _ => {
            if durable.work.provenance == WorkProvenance::Adopted {
                // D2: the adopted (review-only) workspace pins at the
                // change head itself — the current accepted target's
                // head — in place of a handoff base the Work never
                // produced (`wire_target_adopted` reads the diff base
                // from the adopted binding instead).
                durable
                    .target
                    .as_ref()
                    .map(|t| t.head.object.clone())
                    .ok_or_else(|| {
                        refusal(DispatchRefusal::BaseUnavailable {
                            detail: "no current accepted diff target for this work".into(),
                        })
                    })?
            } else {
                durable
                    .predecessor
                    .as_ref()
                    .map(|p| p.base().to_string())
                    .filter(|b| !b.is_empty())
                    .ok_or_else(|| {
                        refusal(DispatchRefusal::BaseUnavailable {
                            detail: "no acknowledged handoff or adopted head records the \
                                     workspace base"
                                .into(),
                        })
                    })?
            }
        }
    };

    // --- task body ------------------------------------------------------
    // Set inside the `InvariantCheck` arm when the approved set the
    // request ships carries `proof`-bound items — the dispatch then
    // requires `invariant_set_proof_items` at capability negotiation
    // (#602 Stage B, D-3).
    let mut invariant_set_has_proof_items = false;
    let task = match request.role {
        InvocationRole::Coding => TaskBody::Coding {
            goal: goal.expect("coding always builds a goal"),
            issues,
            constraints,
            verification_argv: durable.spec.payload.verification_argv.clone(),
        },
        InvocationRole::Fix => {
            let predecessor = durable
                .predecessor
                .as_ref()
                .expect("fix requires a predecessor — gathered above");
            let predecessor_ref = artifact_ref(predecessor)?;
            // A conflict origin binds the exact re-checked pair and
            // needs neither a review judgment nor failed evidence. Any
            // other fix takes the review origin when the current
            // target's latest sealed round carries a judgment selecting
            // Fix dispositions; otherwise it binds failed mechanical
            // evidence. A fix with none is refused — it has no durable
            // basis to repair against.
            let origin = match conflict_origin(request, &durable.work, predecessor)? {
                Some(conflict) => conflict,
                None => {
                    let origin = match &durable.judged_round {
                        Some((round, judgment, occurrences)) => {
                            let mut findings = Vec::new();
                            for (order, decision) in judgment
                                .decisions
                                .iter()
                                .filter(|d| d.choice == FindingChoice::Fix)
                                .enumerate()
                            {
                                let Some(occurrence) =
                                    occurrences.iter().find(|o| o.id == decision.occurrence_id)
                                else {
                                    return Err(refusal(DispatchRefusal::FindingMissing {
                                        detail: format!(
                                            "judgment {} selects occurrence {} which is not in round {}",
                                            judgment.id, decision.occurrence_id, round.id
                                        ),
                                    }));
                                };
                                // The wire `digest` binds the finding's content
                                // identity; an occurrence the review source
                                // recorded without one has nothing immutable to
                                // bind — refuse rather than substitute the
                                // source key into a digest field.
                                let Some(content_digest) = occurrence.content_digest.clone() else {
                                    return Err(refusal(DispatchRefusal::FindingMissing {
                                        detail: format!(
                                            "judgment {} selects occurrence {} which carries no content digest",
                                            judgment.id, decision.occurrence_id
                                        ),
                                    }));
                                };
                                findings.push(workloop_core::worker_v2::FindingOccurrenceRef {
                                    occurrence: occurrence.id.clone(),
                                    source: occurrence.source_key.clone(),
                                    digest: content_digest,
                                    order: order as u64,
                                    summary: occurrence.summary.clone(),
                                });
                            }
                            if findings.is_empty() {
                                None
                            } else {
                                let target = durable.target.as_ref().ok_or_else(|| {
                                    refusal(DispatchRefusal::HeadStale {
                                        detail: "the judged target is no longer current".into(),
                                    })
                                })?;
                                Some(FixOrigin::Review {
                                    target: wire_target(&durable.work, target, predecessor, false)?,
                                    round: round.id.clone(),
                                    judgment: judgment.id.clone(),
                                    findings,
                                })
                            }
                        }
                        None => None,
                    };
                    match origin {
                        Some(o) => o,
                        None => {
                            // A report-judged invariant violation is
                            // repair evidence too (#772): the settled
                            // `Negative` items on the produced revision
                            // bind as `invariant`-kind failed evidence,
                            // so the resume-routed repair Fix mints
                            // instead of refusing `evidence_missing`.
                            let violated = &durable.violated_invariants;
                            if durable.failed_verification.is_empty() && violated.is_empty() {
                                return Err(refusal(DispatchRefusal::EvidenceMissing {
                                    detail:
                                        "no failed verification evidence, recorded invariant violation, or current review judgment binds this fix"
                                            .into(),
                                }));
                            }
                            let mut failed_evidence = Vec::new();
                            for result in &durable.failed_verification {
                                let body = FailedEvidenceBody {
                                    format: FAILED_EVIDENCE_FORMAT.into(),
                                    work_id: durable.work.id.0.clone(),
                                    artifact_id: result.artifact_id.clone(),
                                    evidence_id: result.id.clone(),
                                    kind: "verification".into(),
                                    requirement: result.requirement.clone(),
                                    argv: result.argv.clone(),
                                    produced: result.produced.clone(),
                                    result: verification_outcome_token(&result.result),
                                    output: evidence_output_tail(&result.output),
                                };
                                let bytes = body.canonical_bytes();
                                let digest = body.wire_digest();
                                let resolved = retain_derived(
                                    &dispatch.bodies,
                                    catalog,
                                    "failed-evidence",
                                    &digest,
                                    &bytes,
                                    now_unix_seconds,
                                    horizon,
                                )?;
                                input_total =
                                    input_total.saturating_add(resolved.bytes.len() as u64);
                                if input_total > MAX_INPUT_TOTAL_BYTES {
                                    return Err(refusal(DispatchRefusal::BodyOversize {
                                        detail: format!(
                                            "request inputs exceed {MAX_INPUT_TOTAL_BYTES} bytes total"
                                        ),
                                    }));
                                }
                                failed_evidence.push(FailedEvidence {
                                    evidence_id: result.id.clone(),
                                    kind: "verification".into(),
                                    digest,
                                });
                            }
                            for (artifact_id, produced, invariant_id) in violated {
                                let body = FailedEvidenceBody {
                                    format: FAILED_EVIDENCE_FORMAT.into(),
                                    work_id: durable.work.id.0.clone(),
                                    artifact_id: artifact_id.clone(),
                                    evidence_id: format!("invariant:{produced}:{invariant_id}"),
                                    kind: "invariant".into(),
                                    requirement: invariant_id.clone(),
                                    argv: vec![],
                                    produced: produced.clone(),
                                    result: "fail".into(),
                                    output: format!(
                                        "the invariant check judged {invariant_id} violated on this artifact"
                                    ),
                                };
                                let bytes = body.canonical_bytes();
                                let digest = body.wire_digest();
                                let resolved = retain_derived(
                                    &dispatch.bodies,
                                    catalog,
                                    "failed-evidence",
                                    &digest,
                                    &bytes,
                                    now_unix_seconds,
                                    horizon,
                                )?;
                                input_total =
                                    input_total.saturating_add(resolved.bytes.len() as u64);
                                if input_total > MAX_INPUT_TOTAL_BYTES {
                                    return Err(refusal(DispatchRefusal::BodyOversize {
                                        detail: format!(
                                            "request inputs exceed {MAX_INPUT_TOTAL_BYTES} bytes total"
                                        ),
                                    }));
                                }
                                failed_evidence.push(FailedEvidence {
                                    evidence_id: body.evidence_id.clone(),
                                    kind: "invariant".into(),
                                    digest,
                                });
                            }
                            FixOrigin::Prepublication { failed_evidence }
                        }
                    }
                }
            };
            TaskBody::Fix {
                goal: goal.expect("fix always builds a goal"),
                issues,
                predecessor: predecessor_ref,
                origin: Box::new(origin),
                constraints,
                verification_argv: durable.spec.payload.verification_argv.clone(),
            }
        }
        InvocationRole::InvariantCheck => {
            let predecessor = durable
                .predecessor
                .as_ref()
                .expect("invariant check requires a predecessor — gathered above");
            // The set the check judges is the one the Work's approved
            // spec stamped at admission (#602): configuration read at
            // dispatch time may have drifted since approval, and the
            // approved set — never live configuration — is the binding.
            // A spec recorded before stamping (or under an installation
            // with no set declared) still falls back to the configured
            // set for the request's declared coverage — but an
            // unstamped spec predates machine-proof authority, so the
            // effective set fixed at mint is the semantic-only set:
            // `proof:` items degrade to the ids they name, the worker
            // claims every item, and the binder's `authorized_set`
            // judges the same contract downstream — a live-config
            // retrofit can never mint a machine verdict for it (#602
            // Stage C, M03/D14).
            let stamped = durable.spec.payload.invariant_set.as_ref();
            let configured = dispatch.invariant_set.as_ref();
            let (set_id, set_revision, set_items) = match stamped {
                Some(stamped) => (stamped.id.clone(), stamped.revision, stamped.items.clone()),
                None => {
                    let set = configured.ok_or_else(|| {
                        refusal(DispatchRefusal::InvariantSetMissing {
                            detail: "no approved invariant set is configured".into(),
                        })
                    })?;
                    (
                        set.id.clone(),
                        set.revision,
                        workloop_core::domain::semantic_only_items(&set.items),
                    )
                }
            };
            invariant_set_has_proof_items = set_items.iter().any(|i| i.proof().is_some());
            // Bound-requirement identities ship evidence first under
            // the wire bound (D-8) — collected before `set_items` is
            // consumed by the body build.
            let bound_requirements: std::collections::BTreeSet<String> = set_items
                .iter()
                .filter_map(|i| i.proof())
                .flat_map(|p| p.mechanical.iter().cloned())
                .collect();
            let body = InvariantSetBody::new(set_id.clone(), set_revision, set_items);
            let bytes = body.canonical_bytes();
            let digest = body.wire_digest();
            // The stamp's recorded digest is the body recomputation:
            // a disagreement means the durable snapshot is corrupt —
            // the set resolved does not match the set approved.
            if stamped.is_some_and(|s| s.digest != digest) {
                return Err(refusal(DispatchRefusal::InvariantSetStale {
                    detail: "stamped invariant set digest does not recompute".into(),
                }));
            }
            let resolved = retain_derived(
                &dispatch.bodies,
                catalog,
                "invariant-set",
                &digest,
                &bytes,
                now_unix_seconds,
                horizon,
            )?;
            input_total = input_total.saturating_add(resolved.bytes.len() as u64);
            if input_total > MAX_INPUT_TOTAL_BYTES {
                return Err(refusal(DispatchRefusal::BodyOversize {
                    detail: format!("request inputs exceed {MAX_INPUT_TOTAL_BYTES} bytes total"),
                }));
            }
            // The machine evidence the read-only check judges from:
            // every recorded verification run on the assessed
            // artifact, retained immutably and bound by digest — the
            // workspace snapshot alone could never replay a test run.
            // The wire bound is the same `max_verification_commands`
            // the producing request's argv was checked against.
            // Bound-requirement rows ship first (#602 Stage B, D-8):
            // the rows that can carry mechanical-proof authority
            // binder-side are the ones bound to this produced commit
            // and the spec's argv slot — a bound row under any other
            // binding is evidence context, never proof. When even
            // those authoritative rows cannot fit the wire bound, the
            // check can never prove and the dispatch refuses with a
            // typed deficit rather than minting a check that re-mints
            // with the same missing evidence forever (Stage C, M07).
            let keep = dispatch.budget.max_verification_commands as usize;
            let artifact = artifact_ref(predecessor)?;
            let spec_argv = &durable.spec.payload.verification_argv;
            // A bound-marker row (deadline/deferred/conflict/operational)
            // is no run verdict and never a citable evidence body (#871).
            let judgeable: Vec<&workloop_core::domain::VerificationResult> = durable
                .verification
                .iter()
                .filter(|r| !is_bound_marker(&r.environment_digest))
                .collect();
            let authoritative = |r: &workloop_core::domain::VerificationResult| {
                bound_requirements.contains(r.requirement.as_str())
                    && r.produced == artifact.produced
                    && workloop_core::domain::verification_requirement_index(&r.requirement)
                        .and_then(|index| spec_argv.get(index))
                        .is_some_and(|argv| *argv == r.argv)
            };
            let bound_rows: Vec<&workloop_core::domain::VerificationResult> = judgeable
                .iter()
                .copied()
                .filter(|r| authoritative(r))
                .collect();
            if bound_rows.len() > keep {
                return Err(refusal(DispatchRefusal::BodyOversize {
                    detail: format!(
                        "{} bound verification rows exceed the wire bound {keep} — \
                         the check can never carry its required proof",
                        bound_rows.len()
                    ),
                }));
            }
            let other_rows: Vec<&workloop_core::domain::VerificationResult> = judgeable
                .iter()
                .copied()
                .filter(|r| !authoritative(r))
                .collect();
            let slack = keep - bound_rows.len();
            let staged: Vec<&workloop_core::domain::VerificationResult> = bound_rows
                .into_iter()
                .chain(other_rows.iter().rev().take(slack).rev().copied())
                .collect();
            let mut verification_evidence = Vec::new();
            for result in staged {
                let body = VerificationEvidenceBody {
                    format: VERIFICATION_EVIDENCE_FORMAT.into(),
                    work_id: durable.work.id.0.clone(),
                    artifact_id: result.artifact_id.clone(),
                    evidence_id: result.id.clone(),
                    kind: "verification".into(),
                    requirement: result.requirement.clone(),
                    argv: result.argv.clone(),
                    produced: result.produced.clone(),
                    result: verification_outcome_token(&result.result),
                    output: evidence_output_tail(&result.output),
                };
                let bytes = body.canonical_bytes();
                let digest = body.wire_digest();
                let resolved = retain_derived(
                    &dispatch.bodies,
                    catalog,
                    "verification-evidence",
                    &digest,
                    &bytes,
                    now_unix_seconds,
                    horizon,
                )?;
                input_total = input_total.saturating_add(resolved.bytes.len() as u64);
                if input_total > MAX_INPUT_TOTAL_BYTES {
                    return Err(refusal(DispatchRefusal::BodyOversize {
                        detail: format!(
                            "request inputs exceed {MAX_INPUT_TOTAL_BYTES} bytes total"
                        ),
                    }));
                }
                verification_evidence.push(VerificationEvidence {
                    evidence_id: result.id.clone(),
                    kind: "verification".into(),
                    digest,
                });
            }
            TaskBody::InvariantCheck {
                artifact,
                invariant_set: InvariantSetRef {
                    id: set_id,
                    revision: set_revision,
                    digest,
                },
                verification_evidence,
            }
        }
        InvocationRole::Review => {
            let target = durable.target.as_ref().ok_or_else(|| {
                refusal(DispatchRefusal::HeadStale {
                    detail: "no current accepted diff target for this work".into(),
                })
            })?;
            // The review base is the recorded fork point: the
            // acknowledged handoff's (or adopted head's) base for lane
            // Work — the same durable start the producing workspace
            // pinned — or the adopted binding's host-read base for a
            // review-only Work that never had a producing handoff (D2).
            let wire = if durable.work.provenance == WorkProvenance::Adopted {
                let binding = durable.adopted_binding.as_ref().ok_or_else(|| {
                    refusal(DispatchRefusal::ReviewSourceUnavailable {
                        detail: "no change binding records the adopted review base".into(),
                    })
                })?;
                wire_target_adopted(&durable.work, target, binding)?
            } else {
                let predecessor = durable.predecessor.as_ref().ok_or_else(|| {
                    refusal(DispatchRefusal::ReviewSourceUnavailable {
                        detail: "no acknowledged handoff or adopted head records the review base"
                            .into(),
                    })
                })?;
                wire_target(
                    &durable.work,
                    target,
                    predecessor,
                    durable.execution.is_review_arm_successor(),
                )?
            };
            // Prior-review context: the newest sealed round across all
            // targets, with its occurrence set and exact-set judgment —
            // read back fresh because the gather collected identities
            // only. Rounds are immutable, so "now" equals "then".
            let prior_round = match &durable.latest_round {
                Some(round) => Some(round_source_round(store, round)?),
                None => None,
            };
            let source_body = ReviewSourceBody::new(
                durable.work.id.0.clone(),
                serde_json::to_value(&wire).unwrap_or(serde_json::Value::Null),
                prior_round,
            );
            let bytes = source_body.canonical_bytes();
            let digest = source_body.wire_digest();
            let resolved = retain_derived(
                &dispatch.bodies,
                catalog,
                "review-source",
                &digest,
                &bytes,
                now_unix_seconds,
                horizon,
            )?;
            input_total = input_total.saturating_add(resolved.bytes.len() as u64);
            if input_total > MAX_INPUT_TOTAL_BYTES {
                return Err(refusal(DispatchRefusal::BodyOversize {
                    detail: format!("request inputs exceed {MAX_INPUT_TOTAL_BYTES} bytes total"),
                }));
            }
            TaskBody::CodeReview {
                target: wire,
                review_source: ReviewSourceRef {
                    source: "supervisor".into(),
                    bytes: resolved.bytes.len() as u64,
                    digest,
                    source_revision: content_id(&bytes),
                },
            }
        }
    };

    // --- capabilities ----------------------------------------------------
    let mut capabilities = dispatch.capabilities.clone();
    if matches!(request.role, InvocationRole::Coding | InvocationRole::Fix)
        && !capabilities.iter().any(|c| c == "workspace_write")
    {
        capabilities.push("workspace_write".into());
    }
    if matches!(
        request.role,
        InvocationRole::InvariantCheck | InvocationRole::Review
    ) && !capabilities.iter().any(|c| c == "workspace_read_only")
    {
        // A read-only assessment requires the adapter to declare the
        // read-only workspace capability (docs/v0.3.md §5/§7.5): an
        // adapter that lacks it must fail negotiation, not launch a
        // check or review it never agreed to contain.
        capabilities.push("workspace_read_only".into());
    }
    if invariant_set_has_proof_items
        && !capabilities
            .iter()
            .any(|c| c == workloop_core::worker_v2::INVARIANT_SET_PROOF_ITEMS_CAPABILITY)
    {
        // The shipped set body carries `proof`-bound item objects —
        // only a worker that declared the full item grammar may
        // receive it (D-3): negotiation refuses an unamended worker
        // before dispatch, never after a parse failure mid-run.
        capabilities.push(workloop_core::worker_v2::INVARIANT_SET_PROOF_ITEMS_CAPABILITY.into());
    }
    let required_capabilities = RequiredCapabilities {
        role: request.role.clone(),
        protocol_versions: vec![WORKER_REQUEST_V2_FORMAT.to_string()],
        capabilities,
        resume: "unsupported".into(),
        verification_egress_hosts: dispatch.verification_egress_hosts.clone(),
        // The spec's #672 declaration rides the durable request so a
        // live-config change can never re-grant a retained request's
        // verify environment.
        verification_writable_paths: durable
            .spec
            .payload
            .verification_writable_paths
            .clone()
            .unwrap_or_default(),
    };

    let read_only = matches!(
        request.role,
        InvocationRole::InvariantCheck | InvocationRole::Review
    );
    let repository = wire_repository(&durable.work.binding.repository);
    let mut wire = WorkerRequestV2 {
        format_version: WORKER_REQUEST_V2_FORMAT.into(),
        request_id: request.request_id.clone(),
        invocation_id: invocation_id.to_string(),
        request_digest: String::new(),
        store_id: durable.store_id.clone(),
        work_id: durable.work.id.0.clone(),
        execution_id: durable.execution.id.0.clone(),
        role: request.role.clone(),
        repository: repository.clone(),
        base: RequestBase {
            repository,
            object: base_object,
        },
        spec: SpecRef {
            revision: request.spec_revision,
            digest: durable.spec.digest.clone(),
        },
        workspace: workloop_core::worker_v2::WorkspaceGrant {
            workspace_id: format!("ws-{}", durable.work.id.0),
            mount: "/workspace".into(),
            read_only,
        },
        budget,
        required_capabilities,
        continuation: vec![],
        task,
    };
    wire.request_digest = wire.digest();
    // The builder's own output must pass the same closed-envelope
    // validation the worker and `workspace::prepare` apply. This
    // preflight runs before the external base resolution below so an
    // invalid request refuses as `request.invalid` without fetching or
    // mutating the mirror; a bound the request's own spec input can
    // exceed — too many verification commands, an oversized argv, a
    // capability shape — fails the body as `Invalid`: that is a typed
    // dispatch refusal recorded against this request, never a fault
    // that wedges the consume loop on every pass. Only a body the
    // builder itself could never produce — malformed JSON, an unknown
    // version, a digest mismatch — stays an infrastructure fault.
    validate_built_request(&wire)?;

    // Every workspace-writing role resolves its objects through a
    // configured local source: without one the request could never be
    // prepared, so the refusal lands here — before the consume commit —
    // rather than as a launch failure after an Invocation exists.
    if matches!(request.role, InvocationRole::Coding | InvocationRole::Fix) {
        let source = dispatch
            .source_for(&durable.work.binding.repository)
            .ok_or_else(|| {
                refusal(DispatchRefusal::BaseUnavailable {
                    detail: "no repository source is configured for this work".into(),
                })
            })?;
        if !source.path.is_dir() {
            return Err(refusal(DispatchRefusal::BaseUnavailable {
                detail: format!("repository source {} is unavailable", source.path.display()),
            }));
        }
        if fresh_coding_base {
            let target_branch = durable
                .work
                .change_binding
                .as_ref()
                .map(|binding| binding.target_branch.as_str());
            let base = workspace::resolve_coding_base(&source.path, target_branch).map_err(
                |e| match e {
                    PreparationError::MissingBase { detail } | PreparationError::Git { detail } => {
                        refusal(DispatchRefusal::BaseUnavailable { detail })
                    }
                    other => BuildError::Fault(other.to_string()),
                },
            )?;
            wire.base.object = base;
            wire.request_digest = wire.digest();
            validate_built_request(&wire)?;
        }
    }
    wire.request_digest = wire.digest();
    Ok(WorkerRequestBody {
        request_id: request.request_id.clone(),
        format_version: WORKER_REQUEST_V2_FORMAT.into(),
        canonical_body: wire.to_canonical_bytes(),
        body_digest: wire.digest(),
    })
}

/// Map one durable `ReviewRound` to its retained review-source
/// context: the sealed occurrence set plus the exact-set judgment,
/// read back fresh so the materialized source binds what is recorded
/// now — rounds are immutable, so "now" equals "then".
fn round_source_round(
    store: &impl Store,
    round: &ReviewRound,
) -> Result<ReviewSourceRound, StoreError> {
    store.transact(|tx| {
        let occurrences = tx
            .occurrences(&round.id)?
            .into_iter()
            .map(|o| ReviewSourceOccurrence {
                id: o.id,
                source_key: o.source_key,
                content_digest: o.content_digest,
                severity: o.severity,
                position: o.position,
                thread_id: o.thread_id,
                summary: o.summary,
            })
            .collect();
        let judgment = tx
            .judgment_for_round(&round.id)?
            .map(|j| ReviewSourceJudgment {
                id: j.id,
                set_digest: j.set_digest,
                decisions: j.decisions,
            });
        Ok(ReviewSourceRound {
            id: round.id.clone(),
            source: round.source.clone(),
            source_revision: round.source_revision.clone(),
            completeness: round.completeness.clone(),
            set_digest: round.set_digest.clone(),
            target: serde_json::to_value(&round.target).unwrap_or(serde_json::Value::Null),
            occurrences,
            judgment,
        })
    })
}

/// The per-Invocation input/output layout: `request.json` plus the
/// resolved input bodies under `input/`, all read-only, and the
/// Invocation-owned `out/` the Worker writes its report and artifacts
/// into. Nothing here is shared between Invocations.
#[derive(Debug, Clone)]
pub struct InvocationIo {
    /// `<root>/<invocation_id>/` — the whole per-Invocation tree.
    pub dir: PathBuf,
    /// The canonical request file the `--request` argv names.
    pub request_path: PathBuf,
    /// The read-only materialized input directory.
    pub input_dir: PathBuf,
    /// The writable output directory the `--out` argv names.
    pub out_dir: PathBuf,
}

/// Why per-Invocation materialization refused: typed dispatch reasons
/// where a body fails verification, plain faults for filesystem errors.
#[derive(Debug)]
pub enum MaterializeError {
    Refusal(DispatchRefusal),
    Fault(String),
}

impl std::fmt::Display for MaterializeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refusal(r) => write!(f, "{r}"),
            Self::Fault(detail) => write!(f, "invocation io fault: {detail}"),
        }
    }
}

impl std::error::Error for MaterializeError {}

impl From<DispatchRefusal> for MaterializeError {
    fn from(r: DispatchRefusal) -> Self {
        Self::Refusal(r)
    }
}

fn mat_fault(detail: impl Into<String>) -> MaterializeError {
    MaterializeError::Fault(detail.into())
}

/// The caller's missing-body refusal, with catalogue detail folded in
/// when the code is the generic `snapshot_missing`; kind-specific
/// codes (`artifact_unavailable`, `evidence_missing`, ...) keep their
/// own detail because the path already names the body.
fn mat_missing(missing: &DispatchRefusal, detail: String) -> MaterializeError {
    match missing {
        DispatchRefusal::SnapshotMissing { .. } => {
            MaterializeError::Refusal(DispatchRefusal::SnapshotMissing { detail })
        }
        other => MaterializeError::Refusal(other.clone()),
    }
}

/// Resolve one catalogue path to verified bytes and check the wire
/// fields the ref binds: byte count (when the ref carries one) and
/// the type-tagged digest the `verify` closure recomputes. A body
/// that resolves but disagrees is `body_corrupt`; an absent one is the
/// caller's `missing` refusal.
fn resolve_ref(
    bodies: &BodyStore,
    catalog: &dyn BodyCatalog,
    path: &str,
    expected_bytes: Option<u64>,
    verify: impl FnOnce(&[u8]) -> Result<(), String>,
    missing: DispatchRefusal,
) -> Result<ResolvedBody, MaterializeError> {
    let resolved = match bodies.resolve_at(catalog, CAS_CATEGORY, path) {
        Ok(Some(resolved)) => resolved,
        Ok(None) => return Err(MaterializeError::Refusal(missing)),
        Err(e) => {
            return Err(match e {
                BodyError::Missing { detail } => mat_missing(&missing, detail),
                BodyError::Unavailable { body_id, state } => {
                    mat_missing(&missing, format!("body {body_id} is {state}"))
                }
                BodyError::Corrupt { detail, .. } | BodyError::UnsafePath { detail } => {
                    MaterializeError::Refusal(DispatchRefusal::BodyCorrupt { detail })
                }
                BodyError::Fault(detail) => mat_fault(detail),
            });
        }
    };
    if let Some(expected) = expected_bytes
        && resolved.bytes.len() as u64 != expected
    {
        return Err(MaterializeError::Refusal(DispatchRefusal::BodyCorrupt {
            detail: format!(
                "body {path} holds {} bytes, ref records {expected}",
                resolved.bytes.len()
            ),
        }));
    }
    verify(&resolved.bytes)
        .map_err(|detail| MaterializeError::Refusal(DispatchRefusal::BodyCorrupt { detail }))?;
    Ok(resolved)
}

/// Materialize the per-Invocation input/output tree for a recorded
/// request body. Every required body reference is re-resolved through
/// the catalogue and re-verified against its wire digest before
/// anything is written — a body reclaimed or corrupted between the
/// consume commit and the launch refuses here, before any process
/// exists. Optional (`required: false`) continuation bodies that are
/// absent are simply not materialized; required ones refuse.
pub fn materialize_invocation_io(
    store: &impl Store,
    dispatch: &V2Dispatch,
    root: &Path,
    invocation_id: &str,
    body: &WorkerRequestBody,
) -> Result<InvocationIo, MaterializeError> {
    if !body.verifies() {
        return Err(MaterializeError::Refusal(DispatchRefusal::BodyCorrupt {
            detail: "durable request body fails verification".into(),
        }));
    }
    let request = WorkerRequestV2::parse(&body.canonical_body).map_err(|e| {
        MaterializeError::Refusal(DispatchRefusal::BodyCorrupt {
            detail: format!("durable request body does not parse: {e}"),
        })
    })?;

    let catalog = store.body_catalog();
    let dir = root.join(isolation::sanitize_key(invocation_id));
    // A leftover tree from an interrupted earlier attempt is rebuilt
    // from scratch — the layout is deterministic per Invocation.
    if dir.exists() {
        std::fs::remove_dir_all(&dir)
            .map_err(|e| mat_fault(format!("clear {}: {e}", dir.display())))?;
    }
    let input_dir = dir.join("input");
    let out_dir = dir.join("out");
    std::fs::create_dir_all(&input_dir)
        .map_err(|e| mat_fault(format!("create {}: {e}", input_dir.display())))?;
    std::fs::create_dir_all(&out_dir)
        .map_err(|e| mat_fault(format!("create {}: {e}", out_dir.display())))?;

    // The request file itself: the exact durable bytes, read-only.
    let request_path = dir.join("request.json");
    {
        use std::os::unix::fs::PermissionsExt;
        let tmp = dir.join("request.json.tmp");
        std::fs::write(&tmp, &body.canonical_body)
            .map_err(|e| mat_fault(format!("write {}: {e}", tmp.display())))?;
        let written =
            std::fs::read(&tmp).map_err(|e| mat_fault(format!("read {}: {e}", tmp.display())))?;
        if written != body.canonical_body {
            let _ = std::fs::remove_file(&tmp);
            return Err(mat_fault("request file write verification failed"));
        }
        // fsync before the rename and the directory after it: the
        // durable body row is the source of truth, but a crash that
        // loses the materialized file must never leave a partial or
        // missing request.json the next pass would trust.
        std::fs::File::open(&tmp)
            .and_then(|f| f.sync_all())
            .map_err(|e| mat_fault(format!("sync {}: {e}", tmp.display())))?;
        std::fs::rename(&tmp, &request_path)
            .map_err(|e| mat_fault(format!("rename {}: {e}", request_path.display())))?;
        let mut perms = std::fs::metadata(&request_path)
            .map_err(|e| mat_fault(e.to_string()))?
            .permissions();
        perms.set_mode(0o444);
        std::fs::set_permissions(&request_path, perms)
            .map_err(|e| mat_fault(format!("chmod {}: {e}", request_path.display())))?;
        crate::bodies::fsync_dir(&dir).map_err(|e| mat_fault(e.to_string()))?;
    }

    // Continuation refs: a required body that does not resolve is a
    // dispatch refusal; an optional one is recorded-unavailable
    // context and simply has no file. No producer emits continuation
    // refs yet, but the gate is enforced so a future producer cannot
    // smuggle an unverifiable required body past launch.
    for entry in &request.continuation {
        let required = match entry {
            workloop_core::worker_v2::ContinuationRef::WorkspaceCommit { required, .. }
            | workloop_core::worker_v2::ContinuationRef::Artifact { required, .. }
            | workloop_core::worker_v2::ContinuationRef::Report { required, .. } => *required,
        };
        if required {
            return Err(MaterializeError::Refusal(
                DispatchRefusal::ContinuationMissing {
                    detail: "a required continuation body cannot be resolved".into(),
                },
            ));
        }
    }

    // Task inputs, in wire order. Each resolves through its own
    // deterministic catalogue path and re-verifies the type-tagged
    // digest the ref carries.
    match &request.task {
        TaskBody::Coding { goal, issues, .. } | TaskBody::Fix { goal, issues, .. } => {
            let resolved = resolve_ref(
                &dispatch.bodies,
                catalog,
                &goal.body_ref,
                Some(goal.bytes),
                |bytes| {
                    if goal_body_digest(bytes) != goal.digest {
                        return Err(format!("goal body digest mismatch at {}", goal.body_ref));
                    }
                    Ok(())
                },
                DispatchRefusal::SnapshotMissing {
                    detail: format!("goal body {}", goal.body_ref),
                },
            )?;
            dispatch
                .bodies
                .materialize_input(&input_dir, "goal.md", &resolved)
                .map_err(|e| mat_fault(e.to_string()))?;
            for (index, entry) in issues.iter().enumerate() {
                let resolved = resolve_ref(
                    &dispatch.bodies,
                    catalog,
                    &entry.body.body_ref,
                    Some(entry.body.bytes),
                    |bytes| {
                        let snapshot = IssueSnapshotBody::parse(bytes)
                            .map_err(|e| format!("issue snapshot malformed: {e}"))?;
                        if snapshot.wire_digest() != entry.body.digest {
                            return Err(format!(
                                "issue {} snapshot digest mismatch",
                                entry.issue.issue
                            ));
                        }
                        Ok(())
                    },
                    DispatchRefusal::SnapshotMissing {
                        detail: format!("issue {} snapshot", entry.issue.issue),
                    },
                )?;
                dispatch
                    .bodies
                    .materialize_input(&input_dir, &format!("issue-{index}.json"), &resolved)
                    .map_err(|e| mat_fault(e.to_string()))?;
            }
            // The predecessor artifact and review-origin findings are
            // durable store rows, not retained bodies — their freshness
            // was proven at build time and the durable request body
            // freezes the identities. Nothing to materialize.
        }
        TaskBody::InvariantCheck {
            invariant_set,
            verification_evidence,
            ..
        } => {
            let path = format!("bodies/invariant-set/{}", invariant_set.digest);
            let resolved = resolve_ref(
                &dispatch.bodies,
                catalog,
                &path,
                None,
                |bytes| {
                    let set = InvariantSetBody::parse(bytes)
                        .map_err(|e| format!("invariant set malformed: {e}"))?;
                    if set.wire_digest() != invariant_set.digest
                        || set.id != invariant_set.id
                        || set.revision != invariant_set.revision
                    {
                        return Err(format!(
                            "invariant set {}@{} disagrees with the request ref",
                            invariant_set.id, invariant_set.revision
                        ));
                    }
                    Ok(())
                },
                DispatchRefusal::InvariantSetMissing {
                    detail: format!(
                        "invariant set {}@{}",
                        invariant_set.id, invariant_set.revision
                    ),
                },
            )?;
            dispatch
                .bodies
                .materialize_input(&input_dir, "invariant-set.json", &resolved)
                .map_err(|e| mat_fault(e.to_string()))?;
            // Verification-evidence bodies: each resolves at its own
            // digest path and re-verifies identity and kind before it
            // is written.
            for (index, evidence) in verification_evidence.iter().enumerate() {
                let path = format!("bodies/verification-evidence/{}", evidence.digest);
                let resolved = resolve_ref(
                    &dispatch.bodies,
                    catalog,
                    &path,
                    None,
                    |bytes| {
                        let body = VerificationEvidenceBody::parse(bytes)
                            .map_err(|e| format!("verification evidence malformed: {e}"))?;
                        if body.wire_digest() != evidence.digest
                            || body.evidence_id != evidence.evidence_id
                            || body.kind != evidence.kind
                        {
                            return Err(format!(
                                "verification evidence {} disagrees with the request ref",
                                evidence.evidence_id
                            ));
                        }
                        Ok(())
                    },
                    DispatchRefusal::EvidenceMissing {
                        detail: format!("verification evidence {}", evidence.evidence_id),
                    },
                )?;
                dispatch
                    .bodies
                    .materialize_input(&input_dir, &format!("verification-{index}.json"), &resolved)
                    .map_err(|e| mat_fault(e.to_string()))?;
            }
        }
        TaskBody::CodeReview { review_source, .. } => {
            let path = format!("bodies/review-source/{}", review_source.digest);
            let resolved = resolve_ref(
                &dispatch.bodies,
                catalog,
                &path,
                Some(review_source.bytes),
                |bytes| {
                    let source = ReviewSourceBody::parse(bytes)
                        .map_err(|e| format!("review source malformed: {e}"))?;
                    if source.wire_digest() != review_source.digest {
                        return Err("review source digest mismatch".into());
                    }
                    if content_id(bytes) != review_source.source_revision {
                        return Err("review source revision mismatch".into());
                    }
                    Ok(())
                },
                DispatchRefusal::ReviewSourceUnavailable {
                    detail: format!("review source {}", review_source.digest),
                },
            )?;
            dispatch
                .bodies
                .materialize_input(&input_dir, "review-source.json", &resolved)
                .map_err(|e| mat_fault(e.to_string()))?;
        }
    }

    // Failed-evidence bodies for a pre-publication fix: each resolves
    // at its own digest path and re-verifies identity and kind.
    if let TaskBody::Fix { origin, .. } = &request.task
        && let FixOrigin::Prepublication { failed_evidence } = origin.as_ref()
    {
        for (index, evidence) in failed_evidence.iter().enumerate() {
            let path = format!("bodies/failed-evidence/{}", evidence.digest);
            let resolved = resolve_ref(
                &dispatch.bodies,
                catalog,
                &path,
                None,
                |bytes| {
                    let body = FailedEvidenceBody::parse(bytes)
                        .map_err(|e| format!("failed evidence malformed: {e}"))?;
                    if body.wire_digest() != evidence.digest
                        || body.evidence_id != evidence.evidence_id
                        || body.kind != evidence.kind
                    {
                        return Err(format!(
                            "failed evidence {} disagrees with the request ref",
                            evidence.evidence_id
                        ));
                    }
                    Ok(())
                },
                DispatchRefusal::EvidenceMissing {
                    detail: format!("failed evidence {}", evidence.evidence_id),
                },
            )?;
            dispatch
                .bodies
                .materialize_input(&input_dir, &format!("evidence-{index}.json"), &resolved)
                .map_err(|e| mat_fault(e.to_string()))?;
        }
    }

    Ok(InvocationIo {
        dir,
        request_path,
        input_dir,
        out_dir,
    })
}

/// The root every per-Invocation input/output tree lives under —
/// `<workspace_root>/.invocations`, a sibling of the managed
/// workspaces, the `.prepare` control area, and the `.isolation`
/// scratch root.
pub fn invocation_io_root(workspace_root: &Path) -> PathBuf {
    workspace_root.join(".invocations")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invocation_io_root_sits_beside_managed_state() {
        assert_eq!(
            invocation_io_root(Path::new("/state/ws")),
            PathBuf::from("/state/ws/.invocations")
        );
    }

    #[test]
    fn evidence_output_tail_keeps_failure_identity_within_its_bound() {
        let output = format!(
            "not ok 2208 - the readiness deadline starts after the version probe, not at function entry (issue #249 review)\n{}\n# tests 3523\n# pass 3521\n# fail 2\n",
            "noise line\n".repeat(20_000)
        );
        let kept = evidence_output_tail(&output);
        assert!(
            kept.len() <= VERIFICATION_EVIDENCE_OUTPUT_TAIL_BYTES,
            "{} bytes",
            kept.len()
        );
        assert!(
            kept.contains("not ok 2208 - the readiness deadline"),
            "identity survives the evidence-body trim"
        );
        assert!(kept.contains("# fail 2"), "summary survives: {kept:?}");
    }

    #[test]
    fn evidence_output_tail_keeps_a_local_synthetic_diagnostic_ahead_of_the_trim() {
        let output = format!(
            "runner exceeded 5s\nnot ok 1 - noisy local failure\n{}\n# fail 1\n",
            "noise line\n".repeat(20_000)
        );
        let kept = evidence_output_tail(&output);
        assert!(
            kept.len() <= VERIFICATION_EVIDENCE_OUTPUT_TAIL_BYTES,
            "{} bytes",
            kept.len()
        );
        assert!(
            kept.starts_with("runner exceeded 5s\n"),
            "the synthetic diagnostic stays ahead of the excerpt: {:?}",
            &kept[..kept.len().min(120)]
        );
        assert!(
            kept.contains("not ok 1 - noisy local failure"),
            "identity survives: {kept:?}"
        );
        assert!(kept.contains("# fail 1"), "summary survives: {kept:?}");
    }

    #[test]
    fn evidence_output_tail_keeps_a_remote_timeout_diagnostic_ahead_of_the_trim() {
        let output = format!(
            "runner exceeded 30000ms\nnot ok 1 - noisy remote timeout\n{}\n# fail 1\n",
            "noise line\n".repeat(20_000)
        );
        let kept = evidence_output_tail(&output);
        assert!(
            kept.len() <= VERIFICATION_EVIDENCE_OUTPUT_TAIL_BYTES,
            "{} bytes",
            kept.len()
        );
        assert!(
            kept.starts_with("runner exceeded 30000ms\n"),
            "the endpoint timeout diagnostic stays ahead of the excerpt: {:?}",
            &kept[..kept.len().min(120)]
        );
        assert!(
            kept.contains("not ok 1 - noisy remote timeout"),
            "identity survives: {kept:?}"
        );
        assert!(kept.contains("# fail 1"), "summary survives: {kept:?}");
    }

    #[test]
    fn evidence_output_tail_bounds_a_long_artifact_synthetic_lookalike_first_line() {
        for first in [
            format!("runner exceeded {}s", "9".repeat(70_000)),
            format!(
                "exit code {} is outside the typed verification exit contract",
                "9".repeat(70_000)
            ),
        ] {
            let output = format!(
                "{first}\nnot ok 1 - after lookalike\n{}\n# fail 1\n",
                "noise line\n".repeat(20_000)
            );
            let kept = evidence_output_tail(&output);
            assert!(
                kept.len() <= VERIFICATION_EVIDENCE_OUTPUT_TAIL_BYTES,
                "{} bytes",
                kept.len()
            );
            assert!(
                kept.contains("not ok 1 - after lookalike"),
                "the failure identity still survives"
            );
        }
    }

    #[test]
    fn evidence_output_tail_preserves_a_long_diagnostic_identity() {
        let long_path = format!("src/{}/{}", "deep/".repeat(60), "worker.ts");
        let output = format!(
            "{long_path}(42,7): error TS6133: 'outDir' is declared but its value is never read.\n{}\n# fail 1\n",
            "noise line\n".repeat(20_000)
        );
        let kept = evidence_output_tail(&output);
        assert!(
            kept.len() <= VERIFICATION_EVIDENCE_OUTPUT_TAIL_BYTES,
            "{} bytes",
            kept.len()
        );
        assert!(
            kept.contains("error TS6133"),
            "the long diagnostic marker survives the excerpt: {:?}",
            &kept[..kept.len().min(300)]
        );
    }
}
