//! The review head-signal ledger (#334, `docs/review-signals.md`):
//! every head-bound review lifecycle transition — arm, launch, settle
//! — commits a durable signal obligation in the same transaction as
//! the transition, so a running or armed review is visible on the PR
//! itself. One upserted status comment per change request, rendered in
//! the hermes shadow-status format (#902), tracks the current-head
//! state; a paired upserted head comment carries the hermes
//! shadow-review-head signal (#928) for review automation; accepted
//! halt/judgment resolution Commands
//! publish a comment carrying the decision and its evidence ref.
//! The ledger row outlives the outbox intent that is its current
//! delivery vehicle, the same contract `review_publications` (#312)
//! carries: `pending` until a matching applied receipt lands,
//! `delivered` on that receipt, `superseded` when a newer head's
//! artifact — or, for status rows, a newer `(head, state)` — retires
//! it.

use serde::{Deserialize, Serialize};

use crate::command::FindingChoice;
use crate::domain::{EventSequence, Execution, Work, WorkId, canonical_json, sha256_hex};
use crate::identity::{ActorRole, ChangeRequestRef, CommitRevision, HostCapability, RepositoryRef};
use crate::observation::HostActionStatus;
use crate::publication::{PublicationState, PublicationVerdict, ReviewPublication};
use crate::shadow_review_head::{
    HeadSignalState, HeadSignalView, SHADOW_REVIEW_HEAD_MARKER, render_head_signal,
};
use crate::shadow_status::{
    SHADOW_STATUS_MARKER, ShadowStatusRow, ShadowStatusView, derive_state, render_status,
};
use crate::store::{Effect, HostAction, ReadView, Store, StoreError, TxView};
use crate::work::WorkloopConfig;

/// The head-bound lifecycle transition a signal publishes. The stored
/// `artifact` tag for a plain signal is exactly `as_str`; the status
/// artifact for the same transition prefixes it `status:`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SignalState {
    Armed,
    Running,
    Settled,
}

impl SignalState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Armed => "armed",
            Self::Running => "running",
            Self::Settled => "settled",
        }
    }
}

/// Delivery state of one obligation — the same lifecycle
/// `review_publications` carries: `pending` is the only open state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SignalStatus {
    Pending,
    Delivered,
    Superseded,
}

impl SignalStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Delivered => "delivered",
            Self::Superseded => "superseded",
        }
    }
}

/// One durable signal obligation — one row per
/// `(repository, change_request, head, artifact)`, enforced by the
/// `one_signal_per_artifact` unique index. `recorded_seq` doubles as
/// the row's optimistic version, the same contract `review_publications`
/// and `review_arms` follow.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReviewSignal {
    pub signal_id: String,
    pub work_id: WorkId,
    pub repository: RepositoryRef,
    pub change_request: String,
    /// The full change ref the artifact targets.
    pub change: ChangeRequestRef,
    /// The head the transition bound — the artifact's `expected_head`
    /// guard and its stated subject.
    pub head: CommitRevision,
    /// The `(head, state)` idempotency tag: `armed` | `running` |
    /// `settled` for lifecycle signals, `status:armed:<arm_id>` |
    /// `status:running:<request_id>` | `status:settled:<publication_id>[:<n>]` |
    /// `status:judgment:<command_id>` | `status:head[:<n>]` for the
    /// upserted status artifact, `head:armed:<arm_id>` |
    /// `head:running:<request_id>` | `head:settled:<publication_id>[:<n>]`
    /// for the upserted hermes shadow-review-head artifact (#928), and
    /// `resolution:<kind>:<command_id>` for a halt/judgment resolution
    /// comment. The settled key carries the verdict publication id so
    /// same-head verdict publication changes refresh the comment; the
    /// judgment/head keys refresh open rows or new-head state.
    pub artifact: String,
    /// Run identity: the Invocation request id (`<execution>:inv:<n>`)
    /// for lifecycle artifacts, the resolved Execution id for
    /// resolutions.
    pub run_id: String,
    /// Secondary evidence the body renders — the sealed round id for
    /// `settled`, the `decision:`/`evidence:` summary for
    /// resolutions.
    pub detail: Option<String>,
    /// The idempotency marker the artifact carries. Signal and
    /// resolution artifacts name a per-obligation marker; status
    /// artifacts carry the hermes `shadow-status` marker (#902) and
    /// head artifacts the hermes `shadow-review-head` marker (#928)
    /// that locates the one upserted comment per change request.
    pub marker: String,
    /// The exact artifact body the vehicle writes.
    pub body: String,
    /// The current delivery vehicle's action id; `None` between
    /// vehicles.
    pub action_id: Option<String>,
    pub state: SignalStatus,
    /// Delivery vehicles minted for this obligation, counting the
    /// commit-time mint — the bounded re-issue budget debits here.
    pub attempts: u32,
    /// The most recent vehicle's recorded failure, for the queryable
    /// pending row.
    pub last_failure: Option<String>,
    pub recorded_seq: EventSequence,
    pub delivered_seq: Option<EventSequence>,
}

/// One append-only signal-ledger decision row — the same shape
/// `review_publication_decisions` carries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignalDecision {
    pub signal_id: String,
    pub seq: EventSequence,
    /// `committed` | `vehicle_minted` | `vehicle_unavailable` |
    /// `delivered` | `delivery_failed` | `superseded` | `reissued` |
    /// `exhausted`
    pub decision: String,
    pub reason: Option<String>,
}

/// What one bounded signal-service pass decided.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct SignalServiceReport {
    pub scanned: usize,
    pub reissued: usize,
    pub superseded: usize,
    pub exhausted: usize,
    pub delivered: usize,
    pub failed_ids: Vec<String>,
    /// The deadline cut the scan short — the unvisited tail waits for
    /// the next pass.
    pub deferred_scan: bool,
}

/// The artifact's dedup marker. Signal and resolution artifacts get a
/// unique marker per obligation — the reconcile scan can only ever
/// adopt this row's own comment.
fn marker_for(signal_id: &str, artifact: &str) -> String {
    if artifact.starts_with("resolution:") {
        format!("wl-review-resolution-{signal_id}")
    } else {
        format!("wl-review-signal-{signal_id}")
    }
}

/// Whether the artifact tag names the upserted status comment — the
/// kind whose vehicle is `UpsertComment` and whose pending rows
/// supersede on a newer `(head, state)` commit.
fn is_status_artifact(artifact: &str) -> bool {
    artifact.starts_with("status:")
}

/// Whether the artifact tag names the upserted per-head hermes
/// `shadow-review-head` signal comment (#928).
fn is_head_artifact(artifact: &str) -> bool {
    artifact.starts_with("head:")
}

/// Whether the artifact is delivered as an upserted comment (one
/// comment per marker/actor) rather than an append-only `PostComment`.
fn is_upsert_artifact(artifact: &str) -> bool {
    is_status_artifact(artifact) || is_head_artifact(artifact)
}

/// Deterministic obligation identity over the unique key: the same
/// `(change, head, artifact)` recommitted addresses the same row —
/// the per-(head, state) idempotency the acceptance criteria require.
fn signal_id(
    repository: &RepositoryRef,
    change_request: &str,
    head: &CommitRevision,
    artifact: &str,
) -> String {
    format!(
        "sig-{}",
        &sha256_hex(
            "sig-v1",
            &canonical_json(&serde_json::json!({
                "repository": repository,
                "change_request": change_request,
                "head": head,
                "artifact": artifact,
            })),
        )[..16]
    )
}

/// The artifact body the vehicle writes. Every artifact carries the
/// head SHA, the run identity, and the Work id — the field presence
/// the acceptance criteria require; resolutions add the decision and
/// evidence lines inside `detail`.
fn artifact_body(signal: &ReviewSignal) -> String {
    let title = if let Some(resolution) = signal.artifact.strip_prefix("resolution:") {
        let kind = resolution.split(':').next().unwrap_or(resolution);
        format!("resolution: {kind}")
    } else {
        format!("review {}", signal.artifact)
    };
    let mut body = format!(
        "{title} on head {}\nhead: {}\nrun: {}\nwork: {}",
        signal.head, signal.head, signal.run_id, signal.work_id.0,
    );
    if let Some(detail) = &signal.detail {
        body.push_str(&format!("\n{detail}"));
    }
    body
}

/// The latest committed verdict publication relevant to a status
/// render. Candidates are non-superseded publications in the store's
/// insertion order (`publications_for_change` returns oldest-first by
/// commit, independent of `recorded_seq` updates). A publication whose
/// head is the status head wins when one exists (a reverted head shows
/// its own valid earlier verdict, not a newer head's verdict); otherwise
/// the newest non-superseded publication across the change wins (so a
/// newer round-less `inconclusive` publication or a publication on a
/// head not yet observed in `ChangeHead` evidence still beats an older
/// round-backed/observed publication).
fn newest_verdict_publication<'a>(
    publications: &'a [ReviewPublication],
    current_head: &CommitRevision,
) -> Option<&'a ReviewPublication> {
    let live: Vec<&ReviewPublication> = publications
        .iter()
        .filter(|publication| publication.state != PublicationState::Superseded)
        .collect();
    live.iter()
        .rev()
        .find(|publication| publication.head == *current_head)
        .copied()
        .or_else(|| live.last().copied())
}

fn latest_verdict_publication(
    tx: &dyn ReadView,
    change: &ChangeRequestRef,
    current_head: &CommitRevision,
) -> Result<Option<ReviewPublication>, StoreError> {
    let publications =
        tx.publications_for_change(&change.repository, change.change_request.as_str())?;
    Ok(newest_verdict_publication(&publications, current_head).cloned())
}

/// The open findings of the latest verdict's sealed round: an
/// occurrence whose newest recorded decision is `accept` or `dismiss`
/// is closed; `fix`, `wait`, and undispositioned occurrences stay open.
fn open_status_rows(
    tx: &dyn ReadView,
    publication: Option<&ReviewPublication>,
) -> Result<Vec<ShadowStatusRow>, StoreError> {
    let Some(round_id) = publication.and_then(|p| p.round_id.as_deref()) else {
        return Ok(vec![]);
    };
    // `finding_decisions` is append-only; pick the newest seq per
    // occurrence explicitly so open/closed never depends on iteration
    // order (re-decisions append a newer row superseding the older).
    let mut latest_choice: std::collections::HashMap<String, (EventSequence, FindingChoice)> =
        std::collections::HashMap::new();
    for decision in tx.finding_decisions(round_id)? {
        let newer = latest_choice
            .get(&decision.occurrence_id)
            .is_none_or(|(seq, _)| decision.seq >= *seq);
        if newer {
            latest_choice.insert(decision.occurrence_id, (decision.seq, decision.choice));
        }
    }
    let mut rows = vec![];
    for occurrence in tx.occurrences(round_id)? {
        if matches!(
            latest_choice.get(&occurrence.id).map(|(_, choice)| choice),
            Some(FindingChoice::Accept | FindingChoice::Dismiss)
        ) {
            continue;
        }
        rows.push(ShadowStatusRow {
            severity: occurrence.severity,
            position: occurrence.position,
            summary: occurrence.summary,
            thread_id: occurrence.thread_id,
        });
    }
    Ok(rows)
}

/// Whether a status artifact tag represents an in-flight review
/// attempt (`status:armed[:...]` / `status:running[:...]`).
pub(crate) fn is_in_progress_status_artifact(artifact: &str) -> bool {
    artifact == "status:armed"
        || artifact.starts_with("status:armed:")
        || artifact == "status:running"
        || artifact.starts_with("status:running:")
}

/// Whether a stored status signal currently renders the InProgress
/// headline — either by its per-attempt armed/running artifact tag or
/// by a judgment refresh whose body preserved InProgress while the
/// review was still outstanding.
pub(crate) fn status_signal_shows_in_progress(signal: &ReviewSignal) -> bool {
    is_in_progress_status_artifact(&signal.artifact)
        || signal
            .body
            .lines()
            .any(|line| line == format!("**{}**", crate::shadow_status::IN_PROGRESS_HEADLINE))
}

/// Whether a head artifact tag represents an in-flight review attempt
/// (`head:armed[:...]` / `head:running[:...]`).
fn is_in_progress_head_artifact(artifact: &str) -> bool {
    artifact == "head:armed"
        || artifact.starts_with("head:armed:")
        || artifact == "head:running"
        || artifact.starts_with("head:running:")
}

/// Whether a stored head signal currently renders `in_progress` —
/// either by its per-attempt armed/running artifact tag or by a body
/// that carries the visible in-progress line.
pub(crate) fn head_signal_shows_in_progress(signal: &ReviewSignal) -> bool {
    is_in_progress_head_artifact(&signal.artifact)
        || signal
            .body
            .contains("**in progress**: a shadow review is running on this head.")
}

/// Render the one upserted status artifact body in the hermes
/// shadow-status format (#902). The body is derived from the recorded
/// transition and latest verdict publication in this same transaction
/// and stored on the signal row, so retries reuse identical bytes.
fn shadow_status_body(
    tx: &dyn ReadView,
    change: &ChangeRequestRef,
    head: &CommitRevision,
    artifact: &str,
    now_unix_seconds: i64,
) -> Result<String, StoreError> {
    let publication = latest_verdict_publication(tx, change, head)?;
    let open = open_status_rows(tx, publication.as_ref())?;
    let result = publication.as_ref().map(|p| p.verdict);
    let head_moved = publication.as_ref().is_some_and(|p| p.head != *head);
    // A judgment refresh does not change the current review lifecycle:
    // if the latest live status on this same head is an in-flight review
    // attempt, preserve InProgress rather than letting the judgment's
    // Clean/Open body supersede the running status.
    let mut judgment_while_running = false;
    if artifact.starts_with("status:judgment:") {
        for arm in tx.arms_for_change(&change.repository, change.change_request.as_str())? {
            if crate::arm::armed_arm_covers_head(tx, &arm, head)? {
                judgment_while_running = true;
                break;
            }
        }
        if !judgment_while_running {
            judgment_while_running = tx
                .signals_for_change(&change.repository, change.change_request.as_str())?
                .iter()
                .rev()
                .find(|signal| {
                    signal.artifact.starts_with("status:")
                        && signal.state != SignalStatus::Superseded
                        && signal.head == *head
                })
                .is_some_and(|signal| is_in_progress_status_artifact(&signal.artifact));
        }
    }
    let in_flight = is_in_progress_status_artifact(artifact) || judgment_while_running;
    let reported = publication.as_ref().map(|p| p.findings_count).unwrap_or(0);
    let state = derive_state(result, head_moved, in_flight, open.len(), reported);
    let verdict_digest = publication.as_ref().map(|p| {
        if p.verdict_sha256.is_empty() {
            sha256_hex("wl-shadow-verdict-v1", p.body.as_bytes())
        } else {
            p.verdict_sha256.clone()
        }
    });
    // The status footer shows the hermes `snapshot\`<sha12>\`` token:
    // the verdict publication's snapshot digest. Legacy rows without
    // the digest fall back to the recorded snapshot identity (stripping
    // the `review-snapshot-` display prefix when present), then the
    // sealed round id.
    let snapshot_id = publication.as_ref().map(|p| {
        if !p.snapshot_sha256.is_empty() {
            p.snapshot_sha256.clone()
        } else if let Some(digest) = p.snapshot_id.strip_prefix("review-snapshot-") {
            digest.to_string()
        } else if !p.snapshot_id.is_empty() {
            p.snapshot_id.clone()
        } else {
            p.round_id.clone().unwrap_or_default()
        }
    });
    let reconciled = publication.as_ref().map(|p| p.reconciled_counts);
    let posted_findings = publication.as_ref().map(|p| p.findings_count).unwrap_or(0);
    let verdict_head = publication.as_ref().map(|p| p.head.object.clone());
    Ok(render_status(&ShadowStatusView {
        state,
        current_head: head.object.clone(),
        verdict_head,
        verdict_digest,
        snapshot_id,
        reconciled,
        posted_findings,
        open,
        note: None,
        updated_unix_seconds: now_unix_seconds,
    }))
}

const INCONCLUSIVE_HEAD_REASON: &str =
    "inconclusive verdict — no completed review verdict covers this head";

/// Which transition/verdict source a `head:*` artifact tag names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HeadSignalSource {
    InProgress,
    /// A `head:settled` or `head:settled:<publication_id>[:<n>]` tag;
    /// the body always displays the newest same-head verdict.
    Settled,
    Unknown,
}

fn head_signal_source(artifact: &str) -> HeadSignalSource {
    if artifact == "head:settled" || artifact.starts_with("head:settled:") {
        HeadSignalSource::Settled
    } else if artifact == "head:armed"
        || artifact.starts_with("head:armed:")
        || artifact == "head:running"
        || artifact.starts_with("head:running:")
    {
        HeadSignalSource::InProgress
    } else {
        HeadSignalSource::Unknown
    }
}

/// The newest non-superseded verdict publication for this exact head.
/// The head signal never borrows another head's verdict: a head with no
/// live verdict publication of its own renders `error`, and a duplicate
/// older same-head verdict resettle keeps displaying the newest
/// same-head verdict (matching the shadow-status readout) instead of
/// regressing to an older keyed publication.
fn latest_head_publication<'a>(
    publications: &'a [ReviewPublication],
    head: &CommitRevision,
) -> Option<&'a ReviewPublication> {
    publications.iter().rev().find(|publication| {
        publication.state != PublicationState::Superseded && publication.head == *head
    })
}

/// Map a durable verdict publication to the hermes head-signal state:
/// `reviewed` carries the recorded finding count, `inconclusive` maps
/// to `error` (taisan persists no skip reason, so `skipped` is never
/// fabricated), and a missing verdict is an explicit error.
fn head_outcome_from_publication(
    publication: Option<&ReviewPublication>,
) -> (HeadSignalState, Option<u32>, Option<String>) {
    match publication {
        Some(publication) if publication.verdict == PublicationVerdict::Inconclusive => (
            HeadSignalState::Error,
            None,
            Some(INCONCLUSIVE_HEAD_REASON.to_string()),
        ),
        Some(publication) => (
            HeadSignalState::Reviewed,
            Some(publication.findings_count),
            None,
        ),
        None => (
            HeadSignalState::Error,
            None,
            Some("review verdict unavailable".to_string()),
        ),
    }
}

/// Render the one upserted hermes `shadow-review-head` artifact body
/// (#928). Armed/running transitions render `in_progress`; a settled
/// transition looks up its durable verdict publication and renders
/// `reviewed` with the recorded finding count, or `error` for an
/// inconclusive verdict. The body is stored on the signal row at commit
/// time so retries reuse identical bytes.
fn shadow_review_head_body(
    tx: &dyn ReadView,
    change: &ChangeRequestRef,
    head: &CommitRevision,
    artifact: &str,
    now_unix_seconds: i64,
) -> Result<String, StoreError> {
    let (state, findings, reason) = match head_signal_source(artifact) {
        HeadSignalSource::InProgress => (HeadSignalState::InProgress, None, None),
        HeadSignalSource::Settled => {
            let publications =
                tx.publications_for_change(&change.repository, change.change_request.as_str())?;
            head_outcome_from_publication(latest_head_publication(&publications, head))
        }
        HeadSignalSource::Unknown => head_outcome_from_publication(None),
    };
    Ok(render_head_signal(&HeadSignalView {
        sha: head.object.clone(),
        state,
        findings,
        reason,
        at_unix_seconds: now_unix_seconds,
    }))
}

fn record_decision(
    tx: &mut dyn TxView,
    signal_id: &str,
    decision: &str,
    reason: Option<String>,
) -> Result<(), StoreError> {
    let seq = tx.alloc_seq()?;
    tx.apply(&Effect::InsertSignalDecision {
        decision: SignalDecision {
            signal_id: signal_id.to_string(),
            seq,
            decision: decision.to_string(),
            reason,
        },
    })
}

/// Write the signal row; `recorded_seq` doubles as the row's
/// optimistic version — every write bumps it and the update commits
/// only against the version the caller read (0 for a row believed
/// absent).
fn upsert_signal(
    tx: &mut dyn TxView,
    signal: &mut ReviewSignal,
    expected_seq: EventSequence,
) -> Result<(), StoreError> {
    signal.recorded_seq = tx.alloc_seq()?;
    tx.apply(&Effect::UpsertReviewSignal {
        signal: signal.clone(),
        expected_seq,
    })
}

/// Whether a status signal obligation predates the #926 review-actor
/// migration and so may keep its original publication-role upsert
/// channel when its frozen binding has no review actor. The legacy
/// evidence is the same shape #903 used for verdict publications: a
/// recorded publication-role `UpsertComment` intent for this
/// obligation (still linked by `action_id` or by a minted/reissued
/// decision reason), or a pre-#926 `vehicle_unavailable` decision
/// naming the publication actor / `comment_create`. New obligations
/// minted under #926 never carry either signal and never fall back.
fn legacy_status_obligation(tx: &dyn ReadView, signal: &ReviewSignal) -> Result<bool, StoreError> {
    if !is_status_artifact(&signal.artifact) {
        return Ok(false);
    }
    let decisions = tx.signal_decisions(&signal.signal_id)?;
    if decisions.iter().any(|decision| {
        decision.reason.as_deref().is_some_and(|reason| {
            reason.contains("publication actor") || reason.contains("comment_create")
        })
    }) {
        return Ok(true);
    }
    let linked_reasons: std::collections::BTreeSet<&str> = decisions
        .iter()
        .filter_map(|decision| decision.reason.as_deref())
        .collect();
    Ok(tx.action_intents()?.iter().any(|intent| {
        intent.work_id == signal.work_id
            && intent.role == ActorRole::Publication
            && matches!(
                &intent.action,
                HostAction::UpsertComment { change, marker, .. }
                    if marker == &signal.marker && change == &signal.change
            )
            && (signal.action_id.as_deref() == Some(intent.action_id.as_str())
                || linked_reasons.contains(intent.action_id.as_str()))
    }))
}

/// The role whose bound actor and credential deliver one signal
/// artifact. The upserted shadow-status comment posts under the review
/// role's bound actor (#926 — the review App identity), never the
/// publication actor; the shadow-review-head comment likewise mints
/// under the bound Review actor when one exists (#928), falling back to
/// the publication actor only for legacy bindings with no Review actor;
/// append-only lifecycle and resolution comments keep the publication
/// role. A pre-#926 status obligation whose frozen binding has no review
/// actor keeps its original publication-role upsert channel so the
/// upgrade does not strand it; a new status obligation with no review
/// actor mints no vehicle and never falls back.
fn signal_vehicle_role(
    tx: &dyn ReadView,
    work: &Work,
    signal: &ReviewSignal,
) -> Result<Option<ActorRole>, StoreError> {
    if is_head_artifact(&signal.artifact) {
        if work.binding.actor_for(ActorRole::Review).is_some() {
            return Ok(Some(ActorRole::Review));
        }
        return Ok(work
            .binding
            .actor_for(ActorRole::Publication)
            .map(|_| ActorRole::Publication));
    }
    if is_status_artifact(&signal.artifact) {
        if work.binding.actor_for(ActorRole::Review).is_some() {
            return Ok(Some(ActorRole::Review));
        }
        if legacy_status_obligation(tx, signal)?
            && work.binding.actor_for(ActorRole::Publication).is_some()
        {
            return Ok(Some(ActorRole::Publication));
        }
        return Ok(None);
    }
    Ok(work
        .binding
        .actor_for(ActorRole::Publication)
        .map(|_| ActorRole::Publication))
}

fn vehicle_unavailable_reason(signal: &ReviewSignal) -> &'static str {
    if is_status_artifact(&signal.artifact) {
        "no live execution, review actor, or comment_write grant"
    } else {
        "no live execution, publication actor, or comment_write grant"
    }
}

/// Mint the delivery vehicle — `PostComment` for append-only
/// lifecycle/resolution artifacts under the publication role,
/// `UpsertComment` for the status and head artifacts — under the
/// artifact's resolved actor role ([`signal_vehicle_role`]), head-guarded
/// and carrying the obligation's marker. Returns the action id, or `None`
/// when the capability report does not authorize `comment_write` or
/// the binding names no actor for the artifact's role — the row stays
/// `pending` vehicle-less and the service pass re-offers it every pass.
fn mint_vehicle(
    tx: &mut dyn TxView,
    work: &Work,
    signal: &ReviewSignal,
    execution: &Execution,
) -> Result<Option<String>, StoreError> {
    let Some(role) = signal_vehicle_role(tx, work, signal)? else {
        return Ok(None);
    };
    let action = if is_upsert_artifact(&signal.artifact) {
        HostAction::UpsertComment {
            change: signal.change.clone(),
            expected_head: signal.head.clone(),
            marker: signal.marker.clone(),
            body: signal.body.clone(),
        }
    } else {
        HostAction::PostComment {
            change: signal.change.clone(),
            expected_head: signal.head.clone(),
            marker: signal.marker.clone(),
            body: signal.body.clone(),
        }
    };
    crate::work::record_intent(tx, work, role, action, execution)
}

/// The newest Execution this Work carries when it can still own a
/// write — live and granted `host_write`, the vehicle a minted intent
/// drains under. A read-only Work (the review-arm-adopted kind)
/// offers no vehicle: its obligation stays `pending`, queryable.
fn latest_live_execution(tx: &dyn ReadView, work: &Work) -> Result<Option<Execution>, StoreError> {
    Ok(tx
        .executions_for_work(&work.id)?
        .into_iter()
        .filter(|e| e.state.is_live() && e.allowed_effects.host_write)
        .max_by_key(|e| e.ordinal))
}

/// Commit the durable signal obligation for one `(change, head,
/// artifact)` transition, in the same transaction that recorded the
/// transition. This is the seam every emit point shares so identical
/// states earn identical obligations:
///
/// - idempotent per `(change, head, artifact)` — a recommitted state
///   addresses the existing row and mints nothing;
/// - a pending sibling under a different head is `head_moved`-
///   superseded — its head-guarded vehicle could never land;
/// - a pending `status:` sibling on the same head (older state or
///   older verdict publication) is `state_moved`-superseded — the
///   upserted comment reflects only the newest state. Lifecycle and
///   resolution rows are historical:
///   a newer state never retires them;
/// - an artifact committed for a head the recorded `ChangeHead`
///   evidence already moved past commits `superseded` itself — no
///   doomed vehicle is minted;
/// - the artifact's vehicle mints under the given (or the Work's
///   newest live `host_write`) Execution when one exists; without one
///   the row stays `pending` for the service pass.
#[allow(clippy::too_many_arguments)]
pub(crate) fn commit_signal(
    tx: &mut dyn TxView,
    work: &Work,
    change: &ChangeRequestRef,
    head: &CommitRevision,
    artifact: &str,
    run_id: &str,
    detail: Option<String>,
    execution: Option<&Execution>,
    now_unix_seconds: i64,
) -> Result<ReviewSignal, StoreError> {
    let change_request = change.change_request.as_str().to_string();
    let signal_id = signal_id(&change.repository, &change_request, head, artifact);
    let siblings = tx.signals_for_change(&change.repository, &change_request)?;
    if let Some(existing) = siblings.iter().find(|s| s.signal_id == signal_id) {
        // The identical artifact is already committed — the
        // obligation's own idempotency: whatever its delivery state,
        // this commit mints nothing and supersedes nothing.
        return Ok(existing.clone());
    }
    let execution = match execution {
        Some(execution) => Some(execution.clone()),
        None => latest_live_execution(tx, work)?,
    };
    let run_id = if run_id.is_empty() {
        execution
            .as_ref()
            .map(|e| e.id.0.clone())
            .unwrap_or_else(|| work.id.0.clone())
    } else {
        run_id.to_string()
    };
    // Recorded head evidence proving this artifact's head moved past —
    // observed current, then observed moved — makes it un-postable and
    // marks this commit stale: an artifact for a head newer than
    // anything yet recorded is the freshest claim, not a stale one. A
    // stale commit may retire siblings stale under the same rule but
    // never the observed head's own obligation — the latest
    // `ChangeHead` is never moved-past.
    let stale_head = crate::publication::head_moved_past(tx, change, head)?;
    for stale in &siblings {
        if stale.state != SignalStatus::Pending || stale.signal_id == signal_id {
            continue;
        }
        let same_upsert_class = (is_status_artifact(artifact)
            && is_status_artifact(&stale.artifact))
            || (is_head_artifact(artifact) && is_head_artifact(&stale.artifact));
        let reason = if stale.head == *head {
            if same_upsert_class {
                // Same-head status rows (or head rows) supersede on a
                // newer state — the one upserted comment per class may
                // only ever show the latest.
                "state_moved"
            } else {
                // Lifecycle, resolution, and other-class upsert
                // artifacts are historical: a newer same-head state of
                // another class never retires them.
                continue;
            }
        } else if crate::publication::head_moved_past(tx, &stale.change, &stale.head)? {
            "head_moved"
        } else {
            // Head direction unproven by recorded evidence — leave the
            // pending artifact to its `expected_head` guard.
            continue;
        };
        supersede(tx, stale, reason)?;
    }
    let mut signal = ReviewSignal {
        signal_id: signal_id.clone(),
        work_id: work.id.clone(),
        repository: change.repository.clone(),
        change_request,
        change: change.clone(),
        head: head.clone(),
        artifact: artifact.to_string(),
        run_id,
        detail,
        marker: if is_status_artifact(artifact) {
            SHADOW_STATUS_MARKER.to_string()
        } else if is_head_artifact(artifact) {
            SHADOW_REVIEW_HEAD_MARKER.to_string()
        } else {
            marker_for(&signal_id, artifact)
        },
        body: String::new(),
        action_id: None,
        state: SignalStatus::Pending,
        attempts: 0,
        last_failure: None,
        recorded_seq: 0,
        delivered_seq: None,
    };
    signal.body = if is_status_artifact(artifact) {
        shadow_status_body(tx, change, head, artifact, now_unix_seconds)?
    } else if is_head_artifact(artifact) {
        shadow_review_head_body(tx, change, head, artifact, now_unix_seconds)?
    } else {
        artifact_body(&signal)
    };
    upsert_signal(tx, &mut signal, 0)?;
    record_decision(tx, &signal_id, "committed", None)?;
    if stale_head {
        // The recorded head already moved past this artifact — the
        // obligation is on the ledger but its artifact can never
        // land; close it `superseded` rather than mint a doomed
        // vehicle, and return the row as written.
        return supersede(tx, &signal, "head_moved");
    }
    let minted = match execution {
        Some(execution) if execution.state.is_live() && execution.allowed_effects.host_write => {
            mint_vehicle(tx, work, &signal, &execution)?
        }
        _ => None,
    };
    match minted {
        Some(action_id) => {
            let expected_seq = signal.recorded_seq;
            signal.action_id = Some(action_id.clone());
            signal.attempts = 1;
            upsert_signal(tx, &mut signal, expected_seq)?;
            record_decision(tx, &signal_id, "vehicle_minted", Some(action_id))?;
        }
        None => {
            record_decision(
                tx,
                &signal_id,
                "vehicle_unavailable",
                Some(vehicle_unavailable_reason(&signal).into()),
            )?;
        }
    }
    Ok(signal)
}

/// The settled episode artifact key for one upserted comment class:
/// the first settlement of a verdict publication uses `<prefix>:<id>`,
/// later episodes (a duplicate verdict re-settled after a same-head
/// review attempt moved the comment to in-progress) get `:<n>` so the
/// `(change, head, artifact)` dedup never replays an earlier row.
fn settled_episode_artifact(
    tx: &dyn ReadView,
    change: &ChangeRequestRef,
    prefix: &str,
    publication_id: &str,
) -> Result<String, StoreError> {
    let base = format!("{prefix}:{publication_id}");
    let episode_prefix = format!("{base}:");
    let episodes = tx
        .signals_for_change(&change.repository, change.change_request.as_str())?
        .iter()
        .filter(|signal| signal.artifact == base || signal.artifact.starts_with(&episode_prefix))
        .count();
    Ok(if episodes == 0 {
        base
    } else {
        format!("{base}:{}", episodes + 1)
    })
}

/// Commit the paired lifecycle artifacts one transition owes — the
/// append-only `armed`/`running`/`settled` signal comment plus the two
/// upserted comments for the same `(change, head)`: the hermes
/// `status:<state>` shadow-status readout (#902) and the hermes
/// `head:<state>` shadow-review-head signal (#928). A settled status or
/// head is keyed by its verdict publication
/// (`status:settled:<publication_id>` / `head:settled:<publication_id>`)
/// so a same-head verdict publication change commits fresh obligations
/// that patch the comments in place (same-count re-seals keep the
/// existing publication). The three are one logical emission: a caller
/// never commits one without the others.
#[allow(clippy::too_many_arguments)]
pub(crate) fn commit_lifecycle(
    tx: &mut dyn TxView,
    work: &Work,
    change: &ChangeRequestRef,
    head: &CommitRevision,
    state: SignalState,
    run_id: &str,
    detail: Option<String>,
    execution: Option<&Execution>,
    now_unix_seconds: i64,
    status_discriminant: Option<&str>,
) -> Result<(), StoreError> {
    commit_signal(
        tx,
        work,
        change,
        head,
        state.as_str(),
        run_id,
        detail.clone(),
        execution,
        now_unix_seconds,
    )?;
    let status_artifact = match (state, status_discriminant) {
        (SignalState::Settled, Some(publication_id)) => {
            settled_episode_artifact(tx, change, "status:settled", publication_id)?
        }
        (SignalState::Armed, Some(arm_id)) => format!("status:armed:{arm_id}"),
        (SignalState::Running, Some(request_id)) => format!("status:running:{request_id}"),
        _ => format!("status:{}", state.as_str()),
    };
    let head_artifact = match (state, status_discriminant) {
        (SignalState::Settled, Some(publication_id)) => {
            settled_episode_artifact(tx, change, "head:settled", publication_id)?
        }
        (SignalState::Armed, Some(arm_id)) => format!("head:armed:{arm_id}"),
        (SignalState::Running, Some(request_id)) => format!("head:running:{request_id}"),
        _ => format!("head:{}", state.as_str()),
    };
    commit_signal(
        tx,
        work,
        change,
        head,
        &status_artifact,
        run_id,
        detail.clone(),
        execution,
        now_unix_seconds,
    )?;
    commit_signal(
        tx,
        work,
        change,
        head,
        &head_artifact,
        run_id,
        detail,
        execution,
        now_unix_seconds,
    )?;
    Ok(())
}

/// Commit one settled episode for an already-recorded verdict without
/// re-emitting the paired lifecycle/other-class rows. Used when one
/// upserted comment class was left in-progress and must be restored
/// independently (a duplicate same-head verdict re-seal).
#[allow(clippy::too_many_arguments)]
fn commit_settled_episode(
    tx: &mut dyn TxView,
    work: &Work,
    change: &ChangeRequestRef,
    head: &CommitRevision,
    class_prefix: &str,
    publication_id: &str,
    run_id: &str,
    detail: Option<String>,
    execution: Option<&Execution>,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    let artifact = settled_episode_artifact(tx, change, class_prefix, publication_id)?;
    commit_signal(
        tx,
        work,
        change,
        head,
        &artifact,
        run_id,
        detail,
        execution,
        now_unix_seconds,
    )?;
    Ok(())
}

/// Re-settle only the shadow-status comment for an already-recorded
/// verdict whose status was left in-progress.
#[allow(clippy::too_many_arguments)]
pub(crate) fn commit_settled_status_episode(
    tx: &mut dyn TxView,
    work: &Work,
    change: &ChangeRequestRef,
    head: &CommitRevision,
    publication_id: &str,
    run_id: &str,
    detail: Option<String>,
    execution: Option<&Execution>,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    commit_settled_episode(
        tx,
        work,
        change,
        head,
        "status:settled",
        publication_id,
        run_id,
        detail,
        execution,
        now_unix_seconds,
    )
}

/// Re-settle only the shadow-review-head comment for an already-recorded
/// verdict whose head signal was left in-progress.
#[allow(clippy::too_many_arguments)]
pub(crate) fn commit_settled_head_episode(
    tx: &mut dyn TxView,
    work: &Work,
    change: &ChangeRequestRef,
    head: &CommitRevision,
    publication_id: &str,
    run_id: &str,
    detail: Option<String>,
    execution: Option<&Execution>,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    commit_settled_episode(
        tx,
        work,
        change,
        head,
        "head:settled",
        publication_id,
        run_id,
        detail,
        execution,
        now_unix_seconds,
    )
}

/// Refresh the upserted shadow-status comment for an observed head
/// move. Shared by the observation ingest path (`work::assess`) and
/// the arm path, which writes a head-claim `ChangeHead` observation
/// directly without running `assess`.
pub(crate) fn refresh_status_on_change_head(
    tx: &mut dyn TxView,
    change: &ChangeRequestRef,
    head: &CommitRevision,
    subject_work_id: Option<&WorkId>,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    let work = match subject_work_id {
        Some(work_id) => tx.work(work_id)?,
        None => match tx.change_binding(&change.repository, change.change_request.as_str())? {
            Some(binding) => tx.work(&binding.work_id)?,
            None => None,
        },
    };
    let Some(work) = work else {
        return Ok(());
    };
    let status_signals =
        tx.signals_for_change(&change.repository, change.change_request.as_str())?;
    let tracked = status_signals
        .iter()
        .any(|signal| signal.artifact.starts_with("status:"));
    // Only the latest committed *non-superseded* status artifact counts
    // as tracking a head: historical Delivered rows left behind after
    // the single comment moved on do not block a revert, and a late
    // stale-head status row that was itself inserted Superseded must
    // not hide the live status row.
    let head_tracked = status_signals
        .iter()
        .rev()
        .find(|signal| {
            signal.artifact.starts_with("status:") && signal.state != SignalStatus::Superseded
        })
        .is_some_and(|signal| signal.head == *head);
    let work_live = tx
        .executions_for_work(&work.id)?
        .iter()
        .any(|execution| !execution.state.is_terminal());
    if !tracked || head_tracked || !work_live {
        return Ok(());
    }
    // Each revisit episode gets a distinct artifact key: the signal
    // ledger dedups on `(change, head, artifact)`, so a plain
    // `status:head` would replay the row from an earlier visit to this
    // head and never refresh the comment on A->B->A reverts.
    let head_visits = status_signals
        .iter()
        .filter(|signal| {
            signal.head == *head
                && (signal.artifact == "status:head" || signal.artifact.starts_with("status:head:"))
        })
        .count();
    let artifact = if head_visits == 0 {
        "status:head".to_string()
    } else {
        format!("status:head:{}", head_visits + 1)
    };
    let run_id = tx
        .executions_for_work(&work.id)?
        .into_iter()
        .max_by_key(|execution| execution.ordinal)
        .map(|execution| execution.id.0)
        .unwrap_or_else(|| work.id.0.clone());
    commit_signal(
        tx,
        &work,
        change,
        head,
        &artifact,
        &run_id,
        None,
        None,
        now_unix_seconds,
    )?;
    Ok(())
}

/// The run identity a settle artifact names for `(work, head)`: the
/// review request id the arm recorded for this head when one exists —
/// the same `<execution>:inv:<n>` the arm/launch signals carry — else
/// the caller's fallback (the verdict's Execution id). A paused
/// dispatch's arm records `armed_request_id: None` and the resume's
/// `next_role = Review` continuation mints the Invocation without
/// rewriting the arm: the run identity then resolves through the
/// bound Execution's `Review`-role Invocation.
pub(crate) fn signal_run_id(
    tx: &dyn ReadView,
    work: &Work,
    change: &ChangeRequestRef,
    head: &CommitRevision,
    fallback: &str,
) -> Result<String, StoreError> {
    for arm in tx.arms_for_work(&work.id)? {
        // The arm must bind the same change — a coincidentally shared
        // head SHA on a different change request must not inherit its
        // run identity.
        if arm.change != *change || arm.resolved_head.as_ref() != Some(head) {
            continue;
        }
        match &arm.armed_request_id {
            Some(request_id) => return Ok(request_id.clone()),
            None => {
                if let Some(execution_id) = &arm.armed_execution_id
                    && let Some(invocation) = tx
                        .invocations_for_execution(execution_id)?
                        .into_iter()
                        .rfind(|i| i.role == crate::domain::InvocationRole::Review)
                {
                    return Ok(invocation.request_id);
                }
            }
        }
    }
    if fallback.is_empty() {
        Ok(work.id.0.clone())
    } else {
        Ok(fallback.to_string())
    }
}

/// Mark one obligation `superseded` and retire its `pending` vehicle
/// in the same transaction. Returns the row as written so the caller
/// holds the current `recorded_seq`.
fn supersede(
    tx: &mut dyn TxView,
    signal: &ReviewSignal,
    reason: &str,
) -> Result<ReviewSignal, StoreError> {
    if let Some(action_id) = &signal.action_id {
        let status = tx
            .action_intents()?
            .into_iter()
            .find(|i| &i.action_id == action_id)
            .map(|i| i.status);
        // Only a `pending` vehicle retires — `unknown` is a write that
        // may already have landed at the host and stays reconcilable
        // (lifecycle.md rule 6, same as `retire_pending_intent_effects`);
        // its eventual receipt still resolves this row through the kept
        // `action_id`. An already-terminal vehicle needs no tombstone.
        if status == Some(HostActionStatus::Pending) {
            tx.apply(&Effect::UpdateHostActionIntent {
                action_id: action_id.clone(),
                status: HostActionStatus::Retired {
                    reason: "superseded".into(),
                },
                authenticated_actor: None,
                effects: vec![],
            })?;
        }
    }
    let mut next = signal.clone();
    next.state = SignalStatus::Superseded;
    // `action_id` stays: it names the retired vehicle as the row's
    // publication record, and a late `applied` receipt still resolves
    // this row to `delivered` through it.
    upsert_signal(tx, &mut next, signal.recorded_seq)?;
    record_decision(
        tx,
        &signal.signal_id,
        "superseded",
        Some(reason.to_string()),
    )?;
    Ok(next)
}

/// The receipt side of the ledger: called from `reconcile_intent`
/// after an intent settles, it advances the obligation that named the
/// intent as its vehicle — the same contract
/// `note_publication_receipt` (#312) carries: `applied` marks the row
/// delivered; a terminal non-applied status records the failure and
/// frees the row for the service pass's re-issue; a late `applied`
/// on an already-superseded row still resolves `delivered` — the
/// posted comment is the ledger's truth.
pub(crate) fn note_signal_receipt(
    tx: &mut dyn TxView,
    action_id: &str,
    status: &HostActionStatus,
) -> Result<(), StoreError> {
    let Some(signal) = tx.signal_for_action(action_id)? else {
        return Ok(());
    };
    let failure = match status {
        HostActionStatus::Applied => None,
        HostActionStatus::Failed { reason }
        | HostActionStatus::Unsupported { reason }
        | HostActionStatus::Retired { reason } => Some(reason.clone()),
        _ => return Ok(()),
    };
    let mut next = signal.clone();
    match (signal.state, &failure) {
        (SignalStatus::Pending, None) => {
            next.state = SignalStatus::Delivered;
            next.delivered_seq = Some(tx.alloc_seq()?);
            upsert_signal(tx, &mut next, signal.recorded_seq)?;
            record_decision(tx, &signal.signal_id, "delivered", None)
        }
        (SignalStatus::Pending, Some(reason)) => {
            next.last_failure = Some(reason.clone());
            next.action_id = None;
            upsert_signal(tx, &mut next, signal.recorded_seq)?;
            record_decision(
                tx,
                &signal.signal_id,
                "delivery_failed",
                Some(reason.clone()),
            )
        }
        (SignalStatus::Superseded, None) => {
            // The artifact landed before its obligation superseded — a
            // late receipt on the retired vehicle. The row's truth is
            // the posted comment: `delivered` records what actually
            // happened and `superseded` stays in the decision log as
            // why the obligation had already closed.
            next.state = SignalStatus::Delivered;
            next.delivered_seq = Some(tx.alloc_seq()?);
            upsert_signal(tx, &mut next, signal.recorded_seq)?;
            record_decision(tx, &signal.signal_id, "delivered", None)
        }
        // A receipt against a row already terminal under the same
        // outcome is idempotent — a duplicate `applied` re-enters here
        // because the terminal-intent branch in `reconcile_intent`
        // does not advance the intent status; rewriting `delivered_seq`
        // would lie, and a failure receipt against a closed row carries
        // no transition to record.
        _ => Ok(()),
    }
}

/// Pending signal obligations that still hold a terminal settle — the
/// ledger-side half of `settlement_blocking_actions`, the same rule
/// `settle_blocking_publications` (#312) carries: a vehicle that
/// settled non-applied frees its row for re-issue, but the freed row
/// leaves no intent for the intent-side predicate to count, and
/// without this one the terminal settle retires the last Execution
/// that could carry the re-issue and the obligation strands `pending`
/// forever. An obligation defers exactly while a vehicle could still
/// deliver — attempts unspent, the Work's latest Execution live and
/// write-granted, `comment_write` reported usable, and an actor bound
/// for the signal artifact's role (review for the shadow-status and
/// shadow-review-head comments, publication for lifecycle/resolution
/// comments). Head-signal artifacts (`head:*`) are advisory review-lane
/// effects and never hold terminal settlement; they retry only while a
/// live Execution can carry them.
pub(crate) fn settle_blocking_signals(
    tx: &dyn ReadView,
    work: &Work,
) -> Result<Vec<String>, StoreError> {
    let mintable = tx
        .executions_for_work(&work.id)?
        .into_iter()
        .max_by_key(|e| e.ordinal)
        .is_some_and(|e| e.state.is_live() && e.allowed_effects.host_write)
        && crate::work::capability_held(
            tx,
            &work.binding.repository.host,
            &HostCapability::CommentWrite,
        )?;
    if !mintable {
        return Ok(vec![]);
    }
    let mut blocking = Vec::new();
    for signal in tx.pending_signals()? {
        if signal.work_id != work.id
            || signal.attempts >= work.policy.max_review_publication_attempts
            || is_head_artifact(&signal.artifact)
        {
            continue;
        }
        if signal_vehicle_role(tx, work, &signal)?.is_some() {
            blocking.push(signal.signal_id);
        }
    }
    Ok(blocking)
}

/// One bounded pass over the pending-signal ledger — the
/// retry-on-lane-event path the acceptance criteria require. Called
/// from the run loop's timed sweep after
/// `service_review_publications`; a scoped pass services only rows
/// bound to the scoped Work. For each `pending` row whose vehicle is
/// dead — settled non-applied, or never minted — the pass, in order:
///
/// 1. marks the row `superseded` when the change's recorded head has
///    moved past the artifact's head (the head-guarded vehicle can
///    never land);
/// 2. re-mints a vehicle under the Work's live Execution, bounded by
///    `work.policy.max_review_publication_attempts`;
/// 3. records `exhausted` once the bound is spent — the row stays
///    `pending`, queryable, and the decision log carries the bound
///    hit instead of a silent drop.
pub fn service_review_signals(
    store: &impl Store,
    _config: &WorkloopConfig,
    _now_unix_seconds: i64,
    clock: &mut dyn FnMut() -> i64,
    deadline_unix_seconds: Option<i64>,
    scope: Option<&WorkId>,
) -> Result<SignalServiceReport, StoreError> {
    store.transact(|tx| {
        let mut report = SignalServiceReport::default();
        for signal in tx.pending_signals()? {
            if !scope.is_none_or(|w| &signal.work_id == w) {
                continue;
            }
            // Same per-item deadline discipline the publication pass
            // applies: a pass that started inside budget can still
            // cross it mid-scan, and the unvisited tail waits for the
            // next pass.
            if deadline_unix_seconds.is_some_and(|d| clock() >= d) {
                report.deferred_scan = true;
                break;
            }
            report.scanned += 1;
            tx.begin_attempt()?;
            match service_one(tx, &signal) {
                Ok(outcome) => {
                    tx.commit_attempt()?;
                    match outcome {
                        ServiceOutcome::Delivered => report.delivered += 1,
                        ServiceOutcome::Superseded => report.superseded += 1,
                        ServiceOutcome::Reissued => report.reissued += 1,
                        ServiceOutcome::Exhausted => report.exhausted += 1,
                        ServiceOutcome::Unchanged => {}
                    }
                }
                Err(_) => {
                    // One corrupt row cannot disable the pass: its
                    // attempt rolls back alone and the row stays
                    // pending for the next sweep.
                    tx.revert_attempt()?;
                    report.failed_ids.push(signal.signal_id.clone());
                }
            }
        }
        Ok(report)
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServiceOutcome {
    Unchanged,
    Delivered,
    Superseded,
    Reissued,
    Exhausted,
}

/// The per-row service decision, run inside the row's savepoint — the
/// same shape `service_review_publications`' row pass applies.
fn service_one(tx: &mut dyn TxView, signal: &ReviewSignal) -> Result<ServiceOutcome, StoreError> {
    // An outstanding vehicle is still in flight — the receipt, not
    // this pass, resolves it. A settled one the receipt hook never
    // reached is folded in here: the failure is recorded once and the
    // row freed for re-issue.
    if let Some(action_id) = &signal.action_id {
        let intent_status = tx
            .action_intents()?
            .into_iter()
            .find(|i| &i.action_id == action_id)
            .map(|i| i.status);
        match intent_status {
            Some(HostActionStatus::Pending | HostActionStatus::Unknown { .. }) => {
                return Ok(ServiceOutcome::Unchanged);
            }
            Some(HostActionStatus::Applied) => {
                // The receipt's ledger hook is the primary mark; an
                // applied vehicle observed here repairs a pending row
                // the hook never reached.
                let mut next = signal.clone();
                next.state = SignalStatus::Delivered;
                next.delivered_seq = Some(tx.alloc_seq()?);
                upsert_signal(tx, &mut next, signal.recorded_seq)?;
                record_decision(tx, &signal.signal_id, "delivered", None)?;
                return Ok(ServiceOutcome::Delivered);
            }
            Some(
                HostActionStatus::Failed { ref reason }
                | HostActionStatus::Unsupported { ref reason }
                | HostActionStatus::Retired { ref reason },
            ) => {
                let mut next = signal.clone();
                next.last_failure = Some(reason.clone());
                next.action_id = None;
                upsert_signal(tx, &mut next, signal.recorded_seq)?;
                record_decision(
                    tx,
                    &signal.signal_id,
                    "delivery_failed",
                    Some(reason.clone()),
                )?;
                return service_one(tx, &next);
            }
            None => {
                // The vehicle row is gone entirely — the intent left
                // no receipt this pass can name. Clear the pointer so
                // the re-issue below mints fresh.
                let mut next = signal.clone();
                next.action_id = None;
                upsert_signal(tx, &mut next, signal.recorded_seq)?;
                return service_one(tx, &next);
            }
        }
    }
    let Some(work) = tx.work(&signal.work_id)? else {
        // The owning Work is gone — nothing can carry the vehicle;
        // the row stays pending as the queryable record.
        return Ok(ServiceOutcome::Unchanged);
    };
    // A head the evidence proves moved-past can never take the
    // artifact — the intent's `expected_head` guard refuses it. A head
    // newer than anything yet recorded is unproven, not stale, and
    // keeps retrying until evidence or the guard resolves it.
    if crate::publication::head_moved_past(tx, &signal.change, &signal.head)? {
        supersede(tx, signal, "head_moved")?;
        return Ok(ServiceOutcome::Superseded);
    }
    if signal.attempts >= work.policy.max_review_publication_attempts {
        let already = tx
            .signal_decisions(&signal.signal_id)?
            .iter()
            .any(|d| d.decision == "exhausted");
        if !already {
            record_decision(
                tx,
                &signal.signal_id,
                "exhausted",
                Some(format!(
                    "max_review_publication_attempts ({}) spent",
                    work.policy.max_review_publication_attempts
                )),
            )?;
        }
        return Ok(ServiceOutcome::Exhausted);
    }
    let Some(execution) = latest_live_execution(tx, &work)? else {
        // No live Execution can own a write — the row stays pending
        // for the next lane event to pick up.
        return Ok(ServiceOutcome::Unchanged);
    };
    let mut next = signal.clone();
    match mint_vehicle(tx, &work, &next, &execution)? {
        Some(action_id) => {
            next.action_id = Some(action_id);
            next.attempts += 1;
            upsert_signal(tx, &mut next, signal.recorded_seq)?;
            record_decision(tx, &signal.signal_id, "reissued", next.action_id.clone())?;
            Ok(ServiceOutcome::Reissued)
        }
        None => {
            // The pass re-offers a vehicle-less row every tick — a
            // still-unavailable mint appends the decision only once
            // per unbroken run of them, so the append-only ledger does
            // not grow with the tick rate.
            let already = tx
                .signal_decisions(&signal.signal_id)?
                .last()
                .is_some_and(|d| d.decision == "vehicle_unavailable");
            if !already {
                record_decision(
                    tx,
                    &signal.signal_id,
                    "vehicle_unavailable",
                    Some(vehicle_unavailable_reason(signal).into()),
                )?;
            }
            Ok(ServiceOutcome::Unchanged)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::{ChangeRequestId, HostInstanceId, RepositoryId};
    use crate::publication::PublicationVerdict;

    fn publication(
        id: &str,
        head: &str,
        state: PublicationState,
        verdict: PublicationVerdict,
        round_id: Option<&str>,
        recorded_seq: i64,
    ) -> ReviewPublication {
        let repository = RepositoryRef::new(
            HostInstanceId::trusted("test-host"),
            RepositoryId::trusted("test-repo"),
        );
        let change = ChangeRequestRef {
            repository: repository.clone(),
            change_request: ChangeRequestId::trusted("cr-1"),
            display_number: Some(1),
        };
        ReviewPublication {
            publication_id: id.into(),
            work_id: WorkId("work-1".into()),
            repository,
            change_request: "cr-1".into(),
            change,
            head: CommitRevision::new(
                RepositoryRef::new(
                    HostInstanceId::trusted("test-host"),
                    RepositoryId::trusted("test-repo"),
                ),
                head,
            )
            .unwrap(),
            verdict,
            findings_count: 0,
            verdict_sha256: format!("{id}-verdict"),
            snapshot_id: "review-snapshot-test".into(),
            snapshot_sha256: "snapshot-sha".into(),
            category_counts: Vec::new(),
            reconciled_counts: crate::publication::ReconciledCounts::default(),
            run_id: "run-1".into(),
            round_id: round_id.map(str::to_string),
            marker: format!("wl-review-verdict-{id}"),
            body: format!("body-{id}"),
            inline_comments: Vec::new(),
            lifecycle: crate::publication::FindingLifecycle::default(),
            action_id: None,
            state,
            attempts: 1,
            last_failure: None,
            recorded_seq,
            delivered_seq: None,
        }
    }

    fn head(name: &str) -> CommitRevision {
        CommitRevision::new(
            RepositoryRef::new(
                HostInstanceId::trusted("test-host"),
                RepositoryId::trusted("test-repo"),
            ),
            name,
        )
        .unwrap()
    }

    #[test]
    fn shadow_review_head_inconclusive_verdict_renders_error() {
        let head_a = head("head-a");
        let inconclusive = publication(
            "pub-inconclusive",
            "head-a",
            PublicationState::Pending,
            PublicationVerdict::Inconclusive,
            None,
            1,
        );
        let (state, findings, reason) = head_outcome_from_publication(Some(&inconclusive));
        assert_eq!(state, HeadSignalState::Error);
        assert_eq!(findings, None);
        assert!(
            reason
                .as_deref()
                .is_some_and(|r| r.contains("inconclusive verdict")),
            "{reason:?}"
        );
        let body = render_head_signal(&HeadSignalView {
            sha: head_a.object.clone(),
            state,
            findings,
            reason,
            at_unix_seconds: 1_700_000_000,
        });
        assert!(body.contains("**error**: inconclusive verdict"), "{body}");
        assert!(body.contains("\"state\":\"error\""), "{body}");

        // Pass/findings keep the recorded count; a missing publication is
        // an explicit error rather than a false in_progress/reviewed.
        let mut findings_pub = publication(
            "pub-findings",
            "head-a",
            PublicationState::Pending,
            PublicationVerdict::Findings,
            Some("round-1"),
            2,
        );
        findings_pub.findings_count = 2;
        let (state, findings, reason) = head_outcome_from_publication(Some(&findings_pub));
        assert_eq!(state, HeadSignalState::Reviewed);
        assert_eq!(findings, Some(2));
        assert_eq!(reason, None);
        let (state, findings, reason) = head_outcome_from_publication(None);
        assert_eq!(state, HeadSignalState::Error);
        assert_eq!(findings, None);
        assert_eq!(reason.as_deref(), Some("review verdict unavailable"));

        // Artifact tag classification: settled tags never fall through to
        // in_progress; a bare head:settled still resolves from the latest
        // verdict for the head.
        assert_eq!(
            head_signal_source("head:settled:pub-1:2"),
            HeadSignalSource::Settled
        );
        assert_eq!(
            head_signal_source("head:settled"),
            HeadSignalSource::Settled
        );
        assert!(matches!(
            head_signal_source("head:armed:arm-1"),
            HeadSignalSource::InProgress
        ));
        assert!(matches!(
            head_signal_source("head:running:req-1"),
            HeadSignalSource::InProgress
        ));
        assert!(matches!(
            head_signal_source("head:other"),
            HeadSignalSource::Unknown
        ));
    }

    #[test]
    fn settled_head_without_publication_discriminant_is_not_in_progress() {
        let head_a = head("head-a");
        let pass = publication(
            "pub-pass",
            "head-a",
            PublicationState::Pending,
            PublicationVerdict::Pass,
            Some("round-1"),
            1,
        );
        let mut findings = publication(
            "pub-findings",
            "head-a",
            PublicationState::Pending,
            PublicationVerdict::Findings,
            Some("round-2"),
            2,
        );
        findings.findings_count = 1;
        let publications = vec![pass, findings];
        assert_eq!(
            head_signal_source("head:settled"),
            HeadSignalSource::Settled
        );
        let selected = latest_head_publication(&publications, &head_a)
            .expect("bare head:settled resolves the latest same-head verdict publication");
        assert_eq!(selected.publication_id, "pub-findings");
        let (state, count, reason) = head_outcome_from_publication(Some(selected));
        assert_eq!(state, HeadSignalState::Reviewed);
        assert_eq!(count, Some(1));
        assert_eq!(reason, None);
        // A different head's verdict is never borrowed for this head.
        let other_head = head("head-b");
        assert!(
            latest_head_publication(&publications, &other_head).is_none(),
            "head-b has no verdict publication of its own"
        );
        let (state, _, reason) =
            head_outcome_from_publication(latest_head_publication(&publications, &other_head));
        assert_eq!(state, HeadSignalState::Error);
        assert_eq!(reason.as_deref(), Some("review verdict unavailable"));
        // An unknown head tag never resolves to an in_progress readout.
        assert!(matches!(
            head_signal_source("head:other"),
            HeadSignalSource::Unknown
        ));
        let (state, _, _) = head_outcome_from_publication(None);
        assert_eq!(state, HeadSignalState::Error);
    }

    #[test]
    fn resettled_head_signal_uses_newest_same_head_verdict() {
        let head_a = head("head-a");
        let mut older = publication(
            "pub-older",
            "head-a",
            PublicationState::Delivered,
            PublicationVerdict::Findings,
            Some("round-1"),
            1,
        );
        older.findings_count = 2;
        let mut newer = publication(
            "pub-newer",
            "head-a",
            PublicationState::Pending,
            PublicationVerdict::Findings,
            Some("round-2"),
            2,
        );
        newer.findings_count = 1;
        // A later head's verdict must not displace the newest same-head
        // verdict for this head.
        let later_head = publication(
            "pub-later-head",
            "head-b",
            PublicationState::Pending,
            PublicationVerdict::Pass,
            Some("round-3"),
            3,
        );
        let publications = vec![older, newer, later_head];
        // A duplicate older same-head verdict episode resolves the newest
        // same-head verdict (1 finding), not the older keyed publication (2).
        let selected =
            latest_head_publication(&publications, &head_a).expect("same-head publication exists");
        assert_eq!(selected.publication_id, "pub-newer");
        let (state, count, reason) = head_outcome_from_publication(Some(selected));
        assert_eq!(state, HeadSignalState::Reviewed);
        assert_eq!(count, Some(1));
        assert_eq!(reason, None);
    }

    #[test]
    fn newest_publication_uses_commit_insertion_order_not_recorded_seq_or_round() {
        let head_a = head("head-a");
        // Same current head: the newer round-less inconclusive pub wins
        // by insertion/commit order despite an older round-backed
        // publication's delivered recorded_seq bump.
        let old = publication(
            "old-round",
            "head-a",
            PublicationState::Delivered,
            PublicationVerdict::Pass,
            Some("round-1"),
            999,
        );
        let new = publication(
            "new-inconclusive",
            "head-a",
            PublicationState::Pending,
            PublicationVerdict::Inconclusive,
            None,
            5,
        );
        assert_eq!(
            newest_verdict_publication(&[old.clone(), new.clone()], &head_a)
                .map(|p| p.publication_id.as_str()),
            Some("new-inconclusive")
        );

        // Reverted current head prefers that head's own valid earlier
        // verdict over a newer-head publication.
        let newer_head = publication(
            "newer-head",
            "head-b",
            PublicationState::Delivered,
            PublicationVerdict::Pass,
            None,
            2,
        );
        let superseded = publication(
            "superseded",
            "head-a",
            PublicationState::Superseded,
            PublicationVerdict::Pass,
            Some("round-2"),
            1000,
        );
        assert_eq!(
            newest_verdict_publication(
                &[old.clone(), new, newer_head.clone(), superseded],
                &head_a
            )
            .map(|p| p.publication_id.as_str()),
            Some("new-inconclusive")
        );

        // Current head with no publication of its own falls back to the
        // newest non-superseded publication across the change.
        let head_c = head("head-c");
        assert_eq!(
            newest_verdict_publication(&[old, newer_head], &head_c)
                .map(|p| p.publication_id.as_str()),
            Some("newer-head")
        );
    }
}
