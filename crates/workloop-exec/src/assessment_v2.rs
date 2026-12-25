//! Bind finished v2 InvariantCheck/CodeReview reports to the gate
//! evidence facts they claim — `Assessment` and `Review` observations
//! (`docs/v0.3.md` §6). The report envelope was already validated and
//! retained by `report_v2::collect`; this module re-binds the retained
//! member claims to *current* durable state and emits a gate fact only
//! when every binding holds:
//!
//! - the verified `taisan.worker.request/2` body names the role and
//!   carries the exact task identity (approved invariant set, wire
//!   diff target, review source) the dispatch froze;
//! - the report classification is a validated envelope class —
//!   `invalid`, `absent`, and `failure` claims emit nothing;
//! - for InvariantCheck, the request's artifact ref names an
//!   Acknowledged handoff row (exact `produced` + `manifest_digest`)
//!   whose produced commit is the Work's *current* accepted target
//!   head — the check ran before publication, so its evidence binds
//!   only once the artifact is the accepted head;
//! - for CodeReview, the Work's current accepted target still
//!   corresponds to the wire target (same change, same head, and a
//!   recomputed diff digest over the recorded handoff base), so a
//!   stale head can never inherit a prior review's success.
//!
//! Member claims are evidence, never authority: `findings[]` and
//! `invariant_items[]` parse under the closed grammars in
//! `worker_v2`, malformed coverage degrades to `partial` /
//! `complete: false`, and nothing the Worker writes can mark its own
//! assessment complete or seal its own round.

use std::collections::BTreeMap;

use workloop_core::domain::{
    ADOPTED_ARTIFACT_PREFIX, ArtifactHandoff, HandoffState, Invocation, InvocationRequest,
    InvocationRole, VerificationOutcome, Work, WorkId, is_bound_marker, semantic_only_items,
};
use workloop_core::identity::{ActorRole, CommitRevision, DiffSnapshot, EvidenceRef};
use workloop_core::observation::{
    AssessmentItem, AssessmentVerdict, Completeness, ObservationFact, OccurrenceInput,
};
use workloop_core::store::{ReadView, Store, StoreError};
use workloop_core::work::current_target;
use workloop_core::worker_v2::{
    ArtifactRef, ClassifiedReport, InvariantSetBody, InvariantSetRef, MAX_REPORT_MEMBERS,
    REPORT_UNVERIFIABLE_SET_UNRESOLVED, ReportBinding, ReportClassification, ReportFinding,
    ReportInvariantItem, ReportItemVerdict, TaskBody, VerificationEvidence,
    WORKER_REQUEST_V2_FORMAT, WorkerReportV2, WorkerRequestV2, classify_report,
    invariant_coverage_exact, member_claim_digest,
};

use crate::bodies::{BodyError, BodyStore, CAS_CATEGORY};
use crate::invariant_evidence::{InvariantEvidenceResolver, RefsStanding, adjudicated_verdict};
use crate::supervisor::ExecError;

/// Everything the binding decision reads, gathered once per
/// Invocation: the durable request, its verified v2 body, the retained
/// report envelope, and the Work/Execution context the target checks
/// run against.
struct Gathered {
    request: InvocationRequest,
    wire: WorkerRequestV2,
    report: WorkerReportV2,
    classification: ReportClassification,
    work: Work,
    /// The review-lane source identity the emitted fact carries: the
    /// Work's bound review actor when one is configured (the managed
    /// Worker is the transport for that reviewer identity), else the
    /// bound adapter's id for provenance.
    review_source: String,
}

/// Attempt to derive the gate fact for one finished assessment-role
/// Invocation. `Ok(Some((request, fact)))` is the observation the
/// caller reports; `Ok(None)` means nothing binds this pass — wrong
/// role, report not yet collected, a non-evidence classification, or
/// a durable binding that does not currently hold (the sweep retries
/// on later passes, so a pre-publication check binds once its
/// artifact becomes the accepted head).
pub fn bind(
    store: &impl Store,
    bodies: Option<&BodyStore>,
    invocation: &Invocation,
) -> Result<Option<(InvocationRequest, ObservationFact)>, ExecError> {
    let Some(gathered) = gather(store, bodies, invocation)? else {
        return Ok(None);
    };
    // `gather` only returns a report-backed binding when the CAS root
    // is configured, so reaching a role dispatch implies `Some`.
    let Some(bodies) = bodies else {
        return Ok(None);
    };
    let fact = match gathered.wire.role {
        InvocationRole::InvariantCheck => {
            bind_invariant_check(store, bodies, invocation, &gathered)?
        }
        InvocationRole::Review => bind_review(store, &gathered)?,
        _ => return Ok(None),
    };
    Ok(fact.map(|fact| (gathered.request, fact)))
}

/// Read the durable chain the binding stands on: request → verified
/// v2 body → accepted `WorkerReport` fact → CAS-retained report
/// envelope → Work/Execution context. Every early-out is `None`
/// (nothing to bind); corrupt durable state is a fault, matching
/// `report_v2::collect` and `record_claim_check`.
fn gather(
    store: &impl Store,
    bodies: Option<&BodyStore>,
    invocation: &Invocation,
) -> Result<Option<Gathered>, ExecError> {
    let Some(request) = store.transact(|tx| tx.request(&invocation.request_id))? else {
        return Ok(None);
    };
    let Some(body) = store.transact(|tx| tx.worker_request_body(&request.request_id))? else {
        // A v1 dispatch has no v2 report surface — nothing to bind.
        return Ok(None);
    };
    if !body.verifies() || body.format_version != WORKER_REQUEST_V2_FORMAT {
        return Err(ExecError::Store(StoreError::Internal {
            detail: format!(
                "worker request body for {} is corrupt or non-v2",
                request.request_id
            ),
        }));
    }
    let wire = WorkerRequestV2::parse(&body.canonical_body).map_err(|e| {
        ExecError::Store(StoreError::Internal {
            detail: format!("worker request body does not parse: {e}"),
        })
    })?;
    // The wire role and the recorded request role are written from the
    // same dispatch decision; a divergence is corrupt durable state.
    if wire.role != request.role || wire.role != invocation.role {
        return Err(ExecError::Store(StoreError::Internal {
            detail: format!(
                "worker request {} role {:?} disagrees with request {:?} / invocation {:?}",
                request.request_id, wire.role, request.role, invocation.role
            ),
        }));
    }
    if !matches!(
        wire.role,
        InvocationRole::InvariantCheck | InvocationRole::Review
    ) {
        return Ok(None);
    }
    let report_fact = store.transact(|tx| {
        Ok::<_, StoreError>(
            tx.observations_for_execution(&request.execution_id)?
                .into_iter()
                .find(|o| {
                    matches!(
                        &o.fact,
                        ObservationFact::WorkerReport { invocation_id, .. }
                            if invocation_id == &invocation.id
                    )
                })
                .map(|o| o.fact),
        )
    })?;
    let Some(ObservationFact::WorkerReport {
        classification,
        report: Some(report_evidence),
        ..
    }) = report_fact
    else {
        // No accepted report evidence yet (or `absent`): nothing binds.
        return Ok(None);
    };
    // Only validated envelope classes carry claims worth binding —
    // `invalid` retains raw bytes but never a trusted claim, `absent`
    // has none, and a typed failure authorizes no gate evidence.
    if matches!(
        classification,
        ReportClassification::Absent
            | ReportClassification::Failure { .. }
            | ReportClassification::Invalid { .. }
    ) {
        return Ok(None);
    }
    let Some(bodies) = bodies else {
        return Err(ExecError::Fault(
            "worker assessment binding requires the CAS body store".into(),
        ));
    };
    let resolved = match bodies.resolve(store.body_catalog(), &report_evidence.body_id) {
        // Retention may have reclaimed the body since the report was
        // recorded — unavailable evidence binds nothing, never a fault
        // that wedges every pass.
        Ok(None) | Err(BodyError::Unavailable { .. }) => return Ok(None),
        Err(e) => {
            return Err(ExecError::Fault(format!("resolve worker report body: {e}")));
        }
        Ok(Some(resolved)) => resolved,
    };
    let report: WorkerReportV2 = serde_json::from_slice(&resolved.bytes)
        .map_err(|e| ExecError::Fault(format!("retained worker report does not parse: {e}")))?;
    let work = store.transact(|tx| {
        let execution =
            tx.execution(&request.execution_id)?
                .ok_or_else(|| StoreError::Internal {
                    detail: "invocation without execution".into(),
                })?;
        tx.work(&execution.work_id)?
            .ok_or_else(|| StoreError::Internal {
                detail: "execution without work".into(),
            })
    })?;
    let review_source = work
        .binding
        .actor_for(ActorRole::Review)
        .map(|bound| bound.actor.as_str().to_string())
        .unwrap_or_else(|| {
            request
                .adapter_binding
                .as_ref()
                .map(|b| format!("worker/{}", b.adapter.as_str()))
                .unwrap_or_else(|| "worker/unknown".into())
        });
    Ok(Some(Gathered {
        request,
        wire,
        report,
        classification,
        work,
        review_source,
    }))
}

/// The Work's current accepted diff target, or `None` when no change
/// request/head pair is accepted yet.
fn target_of(
    store: &impl Store,
    work_id: &WorkId,
) -> Result<Option<workloop_core::identity::DiffTarget>, ExecError> {
    store
        .transact(|tx| current_target(tx, work_id))
        .map_err(ExecError::Store)
}

/// Whether an Acknowledged handoff row for the Work records exactly
/// this `produced`/`base` pair — the recorded fork point a review
/// diff was computed from.
fn acknowledged_base(
    store: &impl Store,
    work_id: &WorkId,
    produced: &str,
    base: &str,
) -> Result<bool, ExecError> {
    store
        .transact(|tx| acknowledged_base_tx(tx, work_id, produced, base))
        .map_err(ExecError::Store)
}

fn acknowledged_base_tx(
    tx: &dyn ReadView,
    work_id: &WorkId,
    produced: &str,
    base: &str,
) -> Result<bool, StoreError> {
    // An adopted (review-only) Work has no producing handoff: the
    // recorded fork point is the adopted binding's host-read base
    // (review-arming.md D2). The wire head was already bound to the
    // current target by the caller, so the binding's base equality is
    // the complete proof — never a worker-invented comparison point.
    if tx
        .work(work_id)?
        .is_some_and(|w| w.provenance == workloop_core::domain::WorkProvenance::Adopted)
    {
        return Ok(tx
            .change_binding_for_work(work_id)?
            .and_then(|binding| binding.base)
            .is_some_and(|b| b.object == base));
    }
    for execution in tx.executions_for_work(work_id)? {
        for invocation in tx.invocations_for_execution(&execution.id)? {
            for required in &invocation.required_artifacts {
                let artifact_id = format!("{}/{}", invocation.id.0, required.kind);
                let Some(row) = tx.artifact_handoff(&artifact_id)? else {
                    continue;
                };
                if row.state == HandoffState::Acknowledged
                    && row.work_id == *work_id
                    && row.produced.as_deref() == Some(produced)
                    && row.base == base
                {
                    return Ok(true);
                }
            }
        }
    }
    // An adopted Work's recorded head provenance carries the same
    // produced/base evidence (#382) — minted by dispatch, coordinator-
    // derived, never worker-authored.
    for row in tx.adopted_artifacts_for_work(work_id)? {
        if row.produced == produced && row.base == base {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Bind an InvariantCheck report to an `Assessment` fact. The gates,
/// in order: the request's artifact ref names the Acknowledged
/// handoff's exact produced commit and manifest; that commit is the
/// current accepted target head; the approved invariant set body still
/// resolves and verifies. Coverage is then exact-or-incomplete —
/// `complete: false` is recorded evidence, never a pass.
fn bind_invariant_check(
    store: &impl Store,
    bodies: &BodyStore,
    invocation: &Invocation,
    gathered: &Gathered,
) -> Result<Option<ObservationFact>, ExecError> {
    let TaskBody::InvariantCheck {
        artifact,
        invariant_set,
        verification_evidence,
    } = &gathered.wire.task
    else {
        return Err(ExecError::Store(StoreError::Internal {
            detail: "invariant_check request carries a different task".into(),
        }));
    };
    // The assessed artifact must be the exact produced commit the
    // request bound at dispatch — the acknowledged handoff row, or
    // the coordinator-recorded adopted-head row (#382) an adopted
    // Work's checks bind before any producing Invocation exists.
    let acknowledged = store.transact(|tx| {
        if artifact.artifact_id.starts_with(ADOPTED_ARTIFACT_PREFIX) {
            return Ok::<_, StoreError>(tx.adopted_artifact(&artifact.artifact_id)?.is_some_and(
                |row| {
                    row.work_id == gathered.work.id
                        && row.produced == artifact.produced
                        && row.manifest_digest == artifact.manifest_digest
                },
            ));
        }
        Ok(tx
            .artifact_handoff(&artifact.artifact_id)?
            .is_some_and(|row: ArtifactHandoff| {
                row.state == HandoffState::Acknowledged
                    && row.work_id == gathered.work.id
                    && row.produced.as_deref() == Some(artifact.produced.as_str())
                    && row.manifest_digest.as_deref() == Some(artifact.manifest_digest.as_str())
            }))
    })?;
    if !acknowledged {
        return Ok(None);
    }
    // The check ran before publication; its evidence binds only once
    // the produced commit is the accepted head. A moved head simply
    // never binds — no copied prior-head success.
    let accepted_target = target_of(store, &gathered.work.id)?
        .filter(|target| target.head.object == artifact.produced);
    if matches!(gathered.classification, ReportClassification::Unavailable) {
        let Some(target) = accepted_target else {
            return Ok(None);
        };
        // The check could not run — explicit incomplete evidence, never
        // a pass and never silence.
        return Ok(Some(ObservationFact::Assessment {
            target,
            set_digest: invariant_set.digest.clone(),
            complete: false,
            items: vec![],
            // The verdict binds to the Invocation whose report it
            // judged: the lane counts only what its latest check
            // earned (#653).
            invocation_id: Some(invocation.id.clone()),
        }));
    }
    let Some(target) = accepted_target else {
        // Pre-publication: the deferred Assessment cannot bind its
        // target yet, but the lane gate still needs the report's
        // evidence references re-adjudicated against current durable
        // evidence before it trusts any stored claim set (#871).
        let mut resolver = InvariantEvidenceResolver::new(store, bodies, &gathered.wire)
            .ok_or_else(|| {
                ExecError::Store(StoreError::Internal {
                    detail: "invariant_check context carries a different task".into(),
                })
            })?;
        let claims = match workloop_core::worker_v2::parse_invariant_members(
            &gathered.report.invariant_items,
        ) {
            Some(items) => adjudicate_members(&items, &mut resolver),
            None => AdjudicatedClaims::unverifiable(),
        };
        return Ok(Some(ObservationFact::InvariantReportAdjudication {
            invocation_id: invocation.id.clone(),
            request_id: gathered.request.request_id.clone(),
            unverifiable: claims.unverifiable,
            violated_ids: claims.violated_ids,
            inconclusive_ids: claims.inconclusive_ids,
        }));
    };
    // The approved spec is the authority a bound set must cite (#602
    // Stage C, M03): a stamped spec admits only its stamp, and an
    // unstamped spec carries the legacy semantic contract — machine
    // verdicts never mint under it.
    let spec =
        store.transact(|tx| tx.spec(&gathered.work.id, Some(gathered.work.approved_spec)))?;
    // Resolve the approved set the request bound: the retained body
    // must still verify against the wire ref, or coverage is
    // unverifiable. A hard per-body fault — corrupt bytes, an unsafe
    // catalogue path, a body read fault — binds like the soft-absent
    // case (`complete: false`), never a fault that wedges every
    // assessment pass behind one invocation's CAS state (#660 M06).
    // The spec's stamp then decides whether `proof:` items carry
    // machine authority or degrade to semantic ids (#602 Stage C, M03).
    let set = authorized_set(
        spec.as_ref().and_then(|s| s.payload.invariant_set.as_ref()),
        invariant_set,
        match resolve_invariant_set_typed(store, bodies, invariant_set)? {
            SetResolution::Resolved(set) => Some(set),
            SetResolution::Unresolved | SetResolution::Fault(_) => None,
        },
    );
    // A bound requirement's `verification_argv[N]` resolves against the
    // approved spec's argv — evidence recorded under a different argv
    // is foreign and never proves (#602). A spec that cannot be read
    // binds nothing.
    let spec_argv = spec
        .map(|s| s.payload.verification_argv)
        .unwrap_or_default();
    let proven = store.transact(|tx| {
        mechanically_proven(
            tx,
            set.as_ref(),
            &spec_argv,
            artifact,
            verification_evidence,
        )
    })?;
    let mut resolver =
        InvariantEvidenceResolver::new(store, bodies, &gathered.wire).ok_or_else(|| {
            ExecError::Store(StoreError::Internal {
                detail: "invariant_check context carries a different task".into(),
            })
        })?;
    let (covered, items) = assess_items(
        &gathered.report.invariant_items,
        set.as_ref(),
        &proven,
        &mut |refs| resolver.standing(refs),
    );
    // A Negative report is the check's own failure claim — never a
    // completed assessment, whatever its member coverage says. An
    // Unproven report whose members contradict the status — a
    // `violates` member, or no `inconclusive` member at all — is a
    // contradictory claim (`inconclusive` means the pass completed
    // with at least one honestly unproven item and no violation):
    // `classify_report` already reclassifies that shape `negative` /
    // `invalid` at ingestion; this guard is the binding-depth check
    // that a contradictory claim can never seal either — recorded
    // incomplete evidence (#660).
    let unproven_contradiction = matches!(gathered.classification, ReportClassification::Unproven)
        && (items
            .iter()
            .any(|i| i.verdict == AssessmentVerdict::Negative)
            || !items
                .iter()
                .any(|i| i.verdict == AssessmentVerdict::Inconclusive));
    let complete = covered
        && !matches!(gathered.classification, ReportClassification::Negative)
        && !unproven_contradiction;
    Ok(Some(ObservationFact::Assessment {
        target,
        set_digest: invariant_set.digest.clone(),
        complete,
        items,
        invocation_id: Some(invocation.id.clone()),
    }))
}

/// The distinguished outcome of resolving the approved
/// `InvariantSetBody` a request's `invariant_set` ref names (#660
/// M06). The catalogue lookup is store integrity — its failure
/// propagates as `ExecError::Store`; the per-body faults the store
/// can localise to one catalogue entry never propagate.
pub(crate) enum SetResolution {
    /// The body resolved and verifies against the wire ref —
    /// id, revision, and content digest all match.
    Resolved(InvariantSetBody),
    /// Soft absence: no catalogue row, retention-unavailable, an
    /// unreadable-as-set body, or a ref that no longer verifies —
    /// unverifiable coverage, never assumed.
    Unresolved,
    /// A hard per-body fault with its kind named for the recorded
    /// diagnosis: corrupt bytes, an unsafe catalogue path, or a body
    /// read fault. The collector records `report.unverifiable`
    /// carrying this detail; the binder treats it like `Unresolved`.
    Fault(String),
}

/// Resolve the set for a report's classification or binding,
/// distinguishing the fault kinds the recorded evidence must name.
/// A catalogue fault is store integrity and propagates; absent,
/// corrupt, unsafe-path, and unreadable bodies are reported per kind.
pub(crate) fn resolve_invariant_set_typed(
    store: &impl Store,
    bodies: &BodyStore,
    invariant_set: &InvariantSetRef,
) -> Result<SetResolution, ExecError> {
    let path = format!("bodies/invariant-set/{}", invariant_set.digest);
    // The catalogue lookup is store-wide integrity: a catalogue fault
    // propagates as `ExecError::Store`, never a per-invocation
    // unverifiable diagnosis.
    let catalog = store.body_catalog();
    let Some(entry) = catalog.body_entry_at(CAS_CATEGORY, &path)? else {
        return Ok(SetResolution::Unresolved);
    };
    let resolved = match bodies.resolve_entry(entry) {
        Ok(Some(resolved)) => resolved,
        Ok(None) | Err(BodyError::Missing { .. } | BodyError::Unavailable { .. }) => {
            // Retention may have reclaimed the body — unverifiable
            // coverage is incomplete evidence, never a pass fault.
            return Ok(SetResolution::Unresolved);
        }
        Err(BodyError::Corrupt { .. }) => {
            return Ok(SetResolution::Fault(
                "the approved invariant set body is corrupt".into(),
            ));
        }
        Err(BodyError::UnsafePath { .. }) => {
            return Ok(SetResolution::Fault(
                "the approved invariant set catalogue path is unsafe".into(),
            ));
        }
        Err(BodyError::Fault(detail)) => {
            return Ok(SetResolution::Fault(format!(
                "the approved invariant set body could not be read: {detail}"
            )));
        }
    };
    let set = match InvariantSetBody::parse(&resolved.bytes) {
        Ok(set) => set,
        Err(_) => return Ok(SetResolution::Unresolved),
    };
    if set.wire_digest() != invariant_set.digest
        || set.id != invariant_set.id
        || set.revision != invariant_set.revision
    {
        return Ok(SetResolution::Unresolved);
    }
    Ok(SetResolution::Resolved(set))
}

/// Classify one collected report body against the recorded request
/// binding — the shared classify step every collection surface
/// applies identically (the local out-dir read, the remote inline
/// receipt, the chunked pull, the terminal-collection repair, and
/// the replay re-derivation).
///
/// Order, per the #660 M06 contract:
///
/// 1. envelope validation — `invalid`, `failure`, `unavailable`, and
///    every non-judgment class is decided without the approved set,
///    so a legitimate `failed`/`unavailable` report records whatever
///    the set's state;
/// 2. only an `invariant_check` judgment status resolves the set —
///    a set that cannot resolve classifies `report.unverifiable`
///    with the fault kind named, recorded evidence rather than a
///    pass-aborting error that wedges one invocation's collection
///    behind a CAS fault and retries it every sweep.
pub(crate) fn classify_collected_report(
    store: &impl Store,
    bodies: &BodyStore,
    wire: &WorkerRequestV2,
    invocation_id: &str,
    bytes: &[u8],
) -> Result<ClassifiedReport, ExecError> {
    let bound = wire.budget.max_report_bytes;
    let classified = classify_report(
        bytes,
        &ReportBinding {
            request_id: &wire.request_id,
            invocation_id,
            request_digest: &wire.request_digest,
            role: wire.role.clone(),
            invariant_set: None,
        },
        bound,
    );
    let TaskBody::InvariantCheck { invariant_set, .. } = &wire.task else {
        return Ok(classified);
    };
    // The sole signal the status claimed a judgment on the check
    // role: the unresolved-set invalid the classifier emits for
    // judgment statuses alone.
    let needs_set = matches!(
        &classified.classification,
        ReportClassification::Invalid { reasons }
            if reasons.iter().any(|r| r == REPORT_UNVERIFIABLE_SET_UNRESOLVED)
    );
    if !needs_set {
        return Ok(classified);
    }
    match resolve_invariant_set_typed(store, bodies, invariant_set)? {
        // The claims a judgment status must verify are the set's
        // semantic ids: `proof:` items are machine-owned — the worker
        // claims nothing on them, and a claim for one is rejected
        // coverage the pure predicate refuses by construction
        // (#602/#661 unified contract).
        SetResolution::Resolved(set) => {
            let semantic_ids: Vec<String> = set
                .items
                .iter()
                .filter(|item| item.proof().is_none())
                .map(|item| item.id().to_string())
                .collect();
            Ok(classify_report(
                bytes,
                &ReportBinding {
                    request_id: &wire.request_id,
                    invocation_id,
                    request_digest: &wire.request_digest,
                    role: wire.role.clone(),
                    invariant_set: Some(semantic_ids.as_slice()),
                },
                bound,
            ))
        }
        // Soft absence — the classifier's own "did not resolve"
        // verdict stands as the recorded class.
        SetResolution::Unresolved => Ok(classified),
        // A hard per-body fault is the same unverifiable coverage
        // with the fault kind named — recorded evidence, never a
        // pass-aborting error.
        SetResolution::Fault(detail) => Ok(ClassifiedReport {
            classification: ReportClassification::Invalid {
                reasons: vec![format!("report.unverifiable: {detail}")],
            },
            report: None,
        }),
    }
}

/// Validate the retained `invariant_items[].refs` of one classified
/// InvariantCheck report and derive the durable violated/inconclusive
/// id sets (#871). Every reference must resolve to its typed evidence
/// record, recompute the declared digest, and bind to the exact
/// reviewed revision; any invalid/missing/stale reference makes the
/// member inconclusive/unsubstantiated. A `conforms` member whose
/// refs do not resolve can never certify success nor count as honest
/// unproven evidence: on every judgment class (including `Negative`)
/// the report is downgraded to `report.unverifiable` so the lane
/// takes the bounded recheck instead of publishing, pausing
/// `invariant_violation`, or settling `invariant_unproven`.
pub(crate) fn adjudicate_collected_report(
    store: &impl Store,
    bodies: &BodyStore,
    wire: &WorkerRequestV2,
    classified: &mut ClassifiedReport,
) -> Result<(Vec<String>, Vec<String>), ExecError> {
    if wire.role != InvocationRole::InvariantCheck {
        return Ok((vec![], vec![]));
    }
    if !matches!(
        classified.classification,
        ReportClassification::Negative
            | ReportClassification::Unproven
            | ReportClassification::Success
    ) {
        return Ok((vec![], vec![]));
    }
    let Some(report) = classified.report.clone() else {
        return Ok((vec![], vec![]));
    };
    let Some(mut resolver) = InvariantEvidenceResolver::new(store, bodies, wire) else {
        return Ok((vec![], vec![]));
    };
    let Some(items) = workloop_core::worker_v2::parse_invariant_members(&report.invariant_items)
    else {
        return Ok((vec![], vec![]));
    };
    let claims = adjudicate_members(&items, &mut resolver);
    if claims.unverifiable {
        classified.classification = ReportClassification::Invalid {
            reasons: vec![
                "report.unverifiable: invariant item evidence refs do not resolve".into(),
            ],
        };
        classified.report = None;
        return Ok((vec![], vec![]));
    }
    Ok((claims.violated_ids, claims.inconclusive_ids))
}

/// The re-adjudicated claim sets one parsed invariant-member list yields
/// against durable evidence — the single rule both collection-time
/// report classification and the pre-publication gate share (#871).
struct AdjudicatedClaims {
    unverifiable: bool,
    violated_ids: Vec<String>,
    inconclusive_ids: Vec<String>,
}

impl AdjudicatedClaims {
    fn unverifiable() -> Self {
        Self {
            unverifiable: true,
            violated_ids: vec![],
            inconclusive_ids: vec![],
        }
    }
}

fn adjudicate_members<S: Store + ?Sized>(
    items: &[ReportInvariantItem],
    resolver: &mut InvariantEvidenceResolver<'_, S>,
) -> AdjudicatedClaims {
    let mut violated_ids = Vec::new();
    let mut inconclusive_ids = Vec::new();
    let mut invalid_conforms = false;
    for item in items {
        let standing = resolver.standing(&item.refs);
        let verdict = adjudicated_verdict(item.verdict, standing);
        if item.verdict == ReportItemVerdict::Violates {
            violated_ids.push(item.id.clone());
        }
        if verdict == AssessmentVerdict::Inconclusive {
            inconclusive_ids.push(item.id.clone());
        }
        if item.verdict == ReportItemVerdict::Conforms && standing == RefsStanding::Invalid {
            invalid_conforms = true;
        }
    }
    if invalid_conforms {
        return AdjudicatedClaims::unverifiable();
    }
    AdjudicatedClaims {
        unverifiable: false,
        violated_ids,
        inconclusive_ids,
    }
}

/// The invariant set the approved spec authorizes a bound check to
/// judge (#602 Stage C, M03): a stamped spec admits only its stamp —
/// a request ref naming any other set resolves nothing. An unstamped
/// spec predates machine-proof authority: its set still judges, but
/// every `proof:` declaration degrades to a plain semantic item — the
/// legacy contract the approval actually granted, so a live-config
/// retrofit can never mint a machine verdict for it.
fn authorized_set(
    stamped: Option<&workloop_core::domain::SpecInvariantSet>,
    invariant_set: &workloop_core::worker_v2::InvariantSetRef,
    resolved: Option<InvariantSetBody>,
) -> Option<InvariantSetBody> {
    match stamped {
        Some(stamped)
            if stamped.id == invariant_set.id
                && stamped.revision == invariant_set.revision
                && stamped.digest == invariant_set.digest =>
        {
            resolved
        }
        Some(_) => None,
        None => resolved.map(|set| {
            InvariantSetBody::new(
                set.id.clone(),
                set.revision,
                semantic_only_items(&set.items),
            )
        }),
    }
}

/// The items whose declared `proof: mechanical(…)` this request's own
/// bound evidence satisfies (#602): every named requirement must
/// resolve to a bound `VerificationResult` with outcome `Pass` on the
/// exact produced commit — an unbound or non-passing record leaves
/// the item unresolved and machine-owned, and an empty requirement
/// list proves nothing. Evaluating proof over the request's bound evidence keeps
/// the assessment consistent with the task list the worker read; a
/// fresher `Pass` re-mints the check through
/// `unjudged_conclusive_evidence` (#469) rather than rewriting this
/// assessment's evidence. `spec_argv` is the approved spec's
/// `verification_argv` — the slot a `verification_argv[N]` requirement
/// binds; a row recorded under any other argv is foreign evidence.
fn mechanically_proven(
    tx: &dyn ReadView,
    set: Option<&InvariantSetBody>,
    spec_argv: &[Vec<String>],
    artifact: &ArtifactRef,
    evidence: &[VerificationEvidence],
) -> Result<BTreeMap<String, Vec<EvidenceRef>>, StoreError> {
    let mut proven = BTreeMap::new();
    let Some(set) = set else {
        return Ok(proven);
    };
    let bound: BTreeMap<&str, &VerificationEvidence> = evidence
        .iter()
        .map(|e| (e.evidence_id.as_str(), e))
        .collect();
    let results = tx.verification_results(&artifact.artifact_id)?;
    for item in &set.items {
        let Some(proof) = item.proof() else {
            continue;
        };
        if proof.mechanical.is_empty() {
            continue;
        }
        let mut refs = Vec::with_capacity(proof.mechanical.len());
        for requirement in &proof.mechanical {
            let Some(argv) = workloop_core::domain::verification_requirement_index(requirement)
                .and_then(|index| spec_argv.get(index))
            else {
                break;
            };
            // A `Pass` recorded under a bound-marker `environment_digest`
            // proves nothing — the marker records that no environment was
            // resolved, so the row is corrupt evidence, never authority.
            // The same exclusion `mechanical_item_verdict` applies at the
            // gate (#602 Stage B, D-7; bind-side parity r4834732847).
            let Some(result) = results.iter().find(|r| {
                r.requirement == *requirement
                    && r.argv == *argv
                    && r.result == VerificationOutcome::Pass
                    && !is_bound_marker(&r.environment_digest)
                    && r.produced == artifact.produced
                    && bound.contains_key(r.id.as_str())
            }) else {
                break;
            };
            let evidence = bound[result.id.as_str()];
            refs.push(EvidenceRef {
                id: evidence.evidence_id.clone(),
                digest: evidence.digest.clone(),
            });
        }
        if refs.len() == proof.mechanical.len() {
            proven.insert(item.id().to_string(), refs);
        }
    }
    Ok(proven)
}

/// The single coverage contract the collection-time classifier and
/// this deferred bind share (#660/#661 unified): the shared
/// `invariant_coverage_exact` predicate over the set's semantic ids —
/// every unbound approved id claimed exactly once, no unknown or
/// duplicate ids, no claim on a machine-owned item — plus the bound
/// machine-evidence clause: every `proof:`-bound id satisfied by a
/// proven row on the assessed artifact (#602).
fn coverage_exact(
    parsed: &[ReportInvariantItem],
    set: &InvariantSetBody,
    proven: &BTreeMap<String, Vec<EvidenceRef>>,
) -> bool {
    let semantic_ids: Vec<String> = set
        .items
        .iter()
        .filter(|item| item.proof().is_none())
        .map(|item| item.id().to_string())
        .collect();
    invariant_coverage_exact(parsed, &semantic_ids)
        && set
            .items
            .iter()
            .all(|item| item.proof().is_none() || proven.contains_key(item.id()))
}

/// Map the report's `invariant_items` claims to assessment items.
/// `complete` requires the approved set to resolve AND every member to
/// parse AND coverage to be exact — each unbound approved id claimed
/// exactly once, each `proof:`-bound id satisfied by bound machine
/// evidence (#602), no unknown ids, no duplicates, and no member claim
/// for a bound item: a model verdict on a proof-declared item has no
/// authority whether or not the machine evidence landed — the claim
/// is rejected coverage, never a second verdict on it. Anything less
/// records `complete: false` with whatever valid claims parsed, except
/// an invalid `conforms` reference which makes the whole report
/// unverifiable and records `complete: false` with no items at all;
/// the gate can never read it as a pass.
fn assess_items(
    members: &[serde_json::Value],
    set: Option<&InvariantSetBody>,
    proven: &BTreeMap<String, Vec<EvidenceRef>>,
    standing: &mut dyn FnMut(&[EvidenceRef]) -> RefsStanding,
) -> (bool, Vec<AssessmentItem>) {
    let mut malformed = members.len() > MAX_REPORT_MEMBERS;
    let mut parsed: Vec<ReportInvariantItem> = Vec::new();
    if !malformed {
        for value in members {
            match ReportInvariantItem::parse_member(value) {
                Ok(item) => parsed.push(item),
                Err(_) => malformed = true,
            }
        }
    }
    // The classifier's exact-coverage predicate over the set's
    // semantic ids plus the bound-evidence clause on `proof:` items —
    // a report can never be `success` at ingestion and incomplete at
    // bind (#660/#602 unified contract).
    let coverage_exact = !malformed && set.is_some_and(|set| coverage_exact(&parsed, set, proven));
    let complete = !malformed && coverage_exact;
    let mut invalid_conforms = false;
    let mut assessment_item = |item: &ReportInvariantItem| {
        let refs_standing = standing(&item.refs);
        if item.verdict == ReportItemVerdict::Conforms && refs_standing == RefsStanding::Invalid {
            invalid_conforms = true;
        }
        AssessmentItem {
            id: item.id.clone(),
            // Missing, fabricated, or wrong-revision evidence never
            // conforms and never substantiates a violation (#871); it
            // adjudicates inconclusive like a refs-empty claim (#793).
            verdict: adjudicated_verdict(item.verdict, refs_standing),
            refs: item.refs.clone(),
        }
    };
    // Emitted items follow the approved set's declared order: a
    // proven item records the machine verdict and the bound evidence
    // that proves it; an unbound item records its claim. Claims that
    // take no canonical slot — duplicates, unknown ids — trail in
    // report order; a claim for a bound item is dropped outright:
    // rejected coverage stays visible in the retained report but
    // never lands as a verdict item.
    let mut items = Vec::new();
    let mut used = vec![false; parsed.len()];
    if let Some(set) = set {
        for item in &set.items {
            if let Some(refs) = proven.get(item.id()) {
                items.push(AssessmentItem {
                    id: item.id().to_string(),
                    verdict: AssessmentVerdict::Positive,
                    refs: refs.clone(),
                });
            } else if item.proof().is_none()
                && let Some(index) = parsed.iter().position(|i| i.id == item.id())
            {
                used[index] = true;
                items.push(assessment_item(&parsed[index]));
            }
        }
    }
    for (index, claim) in parsed.iter().enumerate() {
        let bound = set.is_some_and(|s| {
            s.items
                .iter()
                .any(|i| i.id() == claim.id && i.proof().is_some())
        });
        if used[index] || bound {
            continue;
        }
        items.push(assessment_item(claim));
    }
    if invalid_conforms {
        // An invalid `conforms` claim makes the judgment report
        // unverifiable as a whole, mirroring collection-time
        // `adjudicate_collected_report` (#871): bind the incomplete
        // empty shape so no id leaks as honest unproven evidence and
        // no verdict from the unverifiable report can pause a
        // violation.
        return (false, Vec::new());
    }
    (complete, items)
}

/// Bind a CodeReview report to a `Review` fact. The gates: the current
/// accepted target still corresponds to the wire target (same change,
/// same head, recomputed diff digest), and the wire base is a recorded
/// fork point for that produced head. Member findings then seal —
/// complete only under exact valid coverage.
fn bind_review(
    store: &impl Store,
    gathered: &Gathered,
) -> Result<Option<ObservationFact>, ExecError> {
    let TaskBody::CodeReview {
        target: wire_target,
        review_source,
    } = &gathered.wire.task
    else {
        return Err(ExecError::Store(StoreError::Internal {
            detail: "code_review request carries a different task".into(),
        }));
    };
    let Some(target) = target_of(store, &gathered.work.id)? else {
        return Ok(None);
    };
    if target.change.change_request.as_str() != wire_target.change
        || target.head.object != wire_target.head
        // An absent wire revision proves no match (the wire docs say
        // bodies minted before the binding existed can never prove
        // one) — `None == None` is equality of ignorance, never a
        // bound target.
        || wire_target.target_revision.is_none()
        || target.target_revision.as_ref().map(|r| r.object.as_str())
            != wire_target.target_revision.as_deref()
    {
        // The accepted target moved since dispatch — head, change, or
        // a target-branch-only revision move — the review covers a
        // superseded target and binds nothing.
        return Ok(None);
    }
    // The wire triple must be self-consistent: the recorded
    // `diff_digest` is recomputed over `(change, base, head)` exactly
    // as the request builder derived it.
    let (Ok(base), Ok(head)) = (
        CommitRevision::new(target.change.repository.clone(), wire_target.base.clone()),
        CommitRevision::new(target.change.repository.clone(), wire_target.head.clone()),
    ) else {
        return Ok(None);
    };
    if DiffSnapshot::new(target.change.clone(), base, head).snapshot_id() != wire_target.diff_digest
    {
        return Ok(None);
    }
    // The wire base is the workspace fork point recorded at dispatch;
    // it must still be the acknowledged handoff's base for this
    // produced head — never a worker-invented comparison point.
    if !acknowledged_base(
        store,
        &gathered.work.id,
        &wire_target.head,
        &wire_target.base,
    )? {
        return Ok(None);
    }
    let completeness = if matches!(gathered.classification, ReportClassification::Unavailable) {
        Completeness::Unavailable {
            reason: gathered.report.reason.code.clone(),
        }
    } else if matches!(gathered.classification, ReportClassification::Negative)
        && gathered.report.reason.code != "findings_reported"
        && gathered.report.findings.is_empty()
    {
        // A negative claim that reports no findings seals a clean
        // round with nothing to disposition — the report's own
        // failure claim is never a completed review; its reason is
        // the recorded evidence. A negative report that *does* carry
        // findings — whatever its reason code — falls through to the
        // member check so the members still seal as occurrences for
        // judgment: the lane then stands on the judgment path, never
        // the report's claim. `findings_reported` is the review's
        // normal negative shape; a malformed member set still
        // degrades to partial.
        Completeness::Partial {
            reason: gathered.report.reason.code.clone(),
        }
    } else {
        review_completeness(&gathered.report)
    };
    let occurrences = review_occurrences(&gathered.report.findings);
    Ok(Some(ObservationFact::Review {
        target,
        source: gathered.review_source.clone(),
        source_revision: Some(review_source.source_revision.clone()),
        completeness,
        occurrences,
    }))
}

/// Decide the review's completeness from its member claims. Valid
/// unique members under the closed grammar are `Complete`; a
/// `findings_reported` reason carrying zero findings is a contradictory
/// claim, and any malformed/duplicate member is `Partial` — recorded
/// evidence that can never seal a round.
fn review_completeness(report: &WorkerReportV2) -> Completeness {
    if report.findings.len() > MAX_REPORT_MEMBERS {
        return Completeness::Partial {
            reason: "too_many_findings".into(),
        };
    }
    let mut keys = std::collections::BTreeSet::new();
    for value in &report.findings {
        let Ok(member) = ReportFinding::parse_member(value) else {
            return Completeness::Partial {
                reason: "malformed_findings".into(),
            };
        };
        if !keys.insert(member.key.clone()) {
            return Completeness::Partial {
                reason: "duplicate_finding_keys".into(),
            };
        }
    }
    if report.findings.is_empty() && report.reason.code == "findings_reported" {
        return Completeness::Partial {
            reason: "findings_reported_without_findings".into(),
        };
    }
    Completeness::Complete
}

/// Build the occurrence inputs for a review fact. Under `Complete`
/// every member already parsed — a parse failure here is impossible
/// and drops the member defensively; under `Partial`/`Unavailable`
/// the valid subset is retained as claim evidence. An over-cap member
/// set is malformed evidence as a whole — nothing inside it parses
/// into the fact, matching `assess_items`.
fn review_occurrences(members: &[serde_json::Value]) -> Vec<OccurrenceInput> {
    let mut occurrences = Vec::new();
    if members.len() > MAX_REPORT_MEMBERS {
        return occurrences;
    }
    for value in members {
        let Ok(member) = ReportFinding::parse_member(value) else {
            continue;
        };
        let content_digest = member_claim_digest(&member);
        occurrences.push(OccurrenceInput {
            source_key: member.key,
            content_digest: Some(content_digest),
            severity: member.severity,
            position: member.position,
            thread_id: member.thread_id,
            summary: Some(member.summary),
            disposition: member.disposition,
        });
    }
    occurrences
}
