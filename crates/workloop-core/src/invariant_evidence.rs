//! Decision-time re-adjudication of an InvariantCheck report's evidence
//! references (#871).
//!
//! The collection pass validates refs once, but a durable report fact can
//! outlive the evidence it cited: bodies can be reclaimed or corrupted and
//! verification rows can be replaced or become bound-marker placeholders.
//! The pre-publication lane gate therefore re-runs the same closed
//! reference validation against the current durable state before it trusts
//! any claim id set, reading retained bodies through [`ReadView`].

use std::collections::BTreeMap;

use crate::domain::{
    ADOPTED_ARTIFACT_PREFIX, ArtifactHandoff, HandoffState, VerificationResult, WorkId,
    canonical_json, is_bound_marker, sha256_hex,
};
use crate::identity::EvidenceRef;
use crate::observation::WorkerReportEvidence;
use crate::store::{ReadView, StoreError};
use crate::worker_v2::{
    ArtifactRef, InvariantSetBody, InvariantSetRef, TaskBody, VerificationEvidence,
    VerificationEvidenceBody, WorkerReportV2, WorkerRequestV2, parse_invariant_members,
};

const ARTIFACT_EVIDENCE_TYPE: &str = "artifact";
const VERIFICATION_RESULT_EVIDENCE_TYPE: &str = "verification_result";
const VERIFICATION_EVIDENCE_TYPE: &str = "verification_evidence";
const INVARIANT_SET_EVIDENCE_TYPE: &str = "invariant_set";
const CAS_CATEGORY: &str = "cas";

/// The current durable adjudication of one report's claimed id sets.
pub(crate) struct ReportRefAdjudication {
    pub unverifiable: bool,
    pub violated_ids: Vec<String>,
    pub inconclusive_ids: Vec<String>,
}

impl ReportRefAdjudication {
    fn unverifiable() -> Self {
        Self {
            unverifiable: true,
            violated_ids: Vec::new(),
            inconclusive_ids: Vec::new(),
        }
    }
}

/// Re-adjudicate one retained InvariantCheck report body against the
/// current durable evidence. Any unavailable report/request/evidence
/// or approved invariant-set body, malformed report member set, or
/// invalid `conforms` reference yields the fail-closed `unverifiable`
/// verdict.
pub(crate) fn adjudicate_report_body(
    tx: &dyn ReadView,
    request_id: &str,
    evidence: &WorkerReportEvidence,
) -> Result<ReportRefAdjudication, StoreError> {
    let Some(bytes) = tx.read_retained_body_by_id(&evidence.body_id)? else {
        return Ok(ReportRefAdjudication::unverifiable());
    };
    let Ok(report) = serde_json::from_slice::<WorkerReportV2>(&bytes) else {
        return Ok(ReportRefAdjudication::unverifiable());
    };
    let Some(body) = tx.worker_request_body(request_id)? else {
        return Ok(ReportRefAdjudication::unverifiable());
    };
    if !body.verifies() {
        return Ok(ReportRefAdjudication::unverifiable());
    }
    let Ok(wire) = WorkerRequestV2::parse(&body.canonical_body) else {
        return Ok(ReportRefAdjudication::unverifiable());
    };
    let Some(items) = parse_invariant_members(&report.invariant_items) else {
        return Ok(ReportRefAdjudication::unverifiable());
    };
    let Some(mut resolver) = Resolver::new(tx, &wire) else {
        return Ok(ReportRefAdjudication::unverifiable());
    };
    if !resolver.bound_set_standing() {
        return Ok(ReportRefAdjudication::unverifiable());
    }
    let mut violated_ids = Vec::new();
    let mut inconclusive_ids = Vec::new();
    let mut invalid_conforms = false;
    for item in &items {
        let standing = resolver.standing(&item.refs);
        let verdict = adjudicated_verdict(item.verdict, standing);
        if item.verdict == crate::worker_v2::ReportItemVerdict::Violates {
            violated_ids.push(item.id.clone());
        }
        if verdict == crate::observation::AssessmentVerdict::Inconclusive {
            inconclusive_ids.push(item.id.clone());
        }
        if item.verdict == crate::worker_v2::ReportItemVerdict::Conforms
            && standing == RefsStanding::Invalid
        {
            invalid_conforms = true;
        }
    }
    if invalid_conforms {
        return Ok(ReportRefAdjudication::unverifiable());
    }
    Ok(ReportRefAdjudication {
        unverifiable: false,
        violated_ids,
        inconclusive_ids,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RefsStanding {
    Empty,
    Valid,
    Invalid,
}

struct Resolver<'a> {
    tx: &'a dyn ReadView,
    wire: &'a WorkerRequestV2,
    artifact: &'a ArtifactRef,
    invariant_set: &'a InvariantSetRef,
    verification_evidence: &'a [VerificationEvidence],
    results: Option<Result<Vec<VerificationResult>, StoreError>>,
    cache: BTreeMap<EvidenceRef, bool>,
}

impl<'a> Resolver<'a> {
    fn new(tx: &'a dyn ReadView, wire: &'a WorkerRequestV2) -> Option<Self> {
        let TaskBody::InvariantCheck {
            artifact,
            invariant_set,
            verification_evidence,
        } = &wire.task
        else {
            return None;
        };
        Some(Self {
            tx,
            wire,
            artifact,
            invariant_set,
            verification_evidence,
            results: None,
            cache: BTreeMap::new(),
        })
    }

    fn standing(&mut self, refs: &[EvidenceRef]) -> RefsStanding {
        if refs.is_empty() {
            return RefsStanding::Empty;
        }
        if refs.iter().all(|r| self.valid_ref(r)) {
            RefsStanding::Valid
        } else {
            RefsStanding::Invalid
        }
    }

    /// The request-bound approved invariant-set body must still resolve
    /// and verify at decision time: an unavailable or corrupted set
    /// makes the report's coverage unverifiable even when every member
    /// cites no refs or only refs that still resolve (#871).
    fn bound_set_standing(&self) -> bool {
        let path = format!("bodies/invariant-set/{}", self.invariant_set.digest);
        let Ok(Some(bytes)) = self.tx.read_retained_body(CAS_CATEGORY, &path) else {
            return false;
        };
        let Ok(body) = InvariantSetBody::parse(&bytes) else {
            return false;
        };
        body.id == self.invariant_set.id
            && body.revision == self.invariant_set.revision
            && invariant_set_digest(&body) == self.invariant_set.digest
    }

    fn valid_ref(&mut self, evidence_ref: &EvidenceRef) -> bool {
        if let Some(known) = self.cache.get(evidence_ref) {
            return *known;
        }
        let valid = self.resolve(evidence_ref);
        self.cache.insert(evidence_ref.clone(), valid);
        valid
    }

    fn resolve(&mut self, evidence_ref: &EvidenceRef) -> bool {
        let Some((kind, rest)) = evidence_ref.id.split_once(':') else {
            return false;
        };
        match kind {
            ARTIFACT_EVIDENCE_TYPE => self.resolve_artifact(rest, &evidence_ref.digest),
            VERIFICATION_RESULT_EVIDENCE_TYPE | "verification" => {
                self.resolve_verification_result(rest, &evidence_ref.digest)
            }
            VERIFICATION_EVIDENCE_TYPE => {
                self.resolve_verification_evidence(rest, &evidence_ref.digest)
            }
            INVARIANT_SET_EVIDENCE_TYPE => self.resolve_invariant_set(rest, &evidence_ref.digest),
            _ => false,
        }
    }

    fn resolve_artifact(&mut self, id: &str, digest: &str) -> bool {
        if id != self.artifact.artifact_id || digest != self.artifact.manifest_digest {
            return false;
        }
        let work_id = WorkId(self.wire.work_id.clone());
        let artifact_id = self.artifact.artifact_id.clone();
        let produced = self.artifact.produced.clone();
        let manifest_digest = self.artifact.manifest_digest.clone();
        if artifact_id.starts_with(ADOPTED_ARTIFACT_PREFIX) {
            return self
                .tx
                .adopted_artifact(&artifact_id)
                .ok()
                .flatten()
                .is_some_and(|row| {
                    row.work_id == work_id
                        && row.produced == produced
                        && row.manifest_digest == manifest_digest
                });
        }
        self.tx
            .artifact_handoff(&artifact_id)
            .ok()
            .flatten()
            .is_some_and(|row: ArtifactHandoff| {
                row.work_id == work_id
                    && row.state == HandoffState::Acknowledged
                    && row.produced.as_deref() == Some(produced.as_str())
                    && row.manifest_digest.as_deref() == Some(manifest_digest.as_str())
            })
    }

    fn resolve_verification_result(&mut self, id: &str, digest: &str) -> bool {
        if self.results.is_none() {
            let loaded = self.tx.verification_results(&self.artifact.artifact_id);
            self.results = Some(loaded);
        }
        let Some(Ok(rows)) = self.results.as_ref() else {
            return false;
        };
        let Some(row) = rows.iter().find(|row| row.id == id) else {
            return false;
        };
        if row.artifact_id != self.artifact.artifact_id
            || row.produced != self.artifact.produced
            || is_bound_marker(&row.environment_digest)
        {
            return false;
        }
        verification_result_digest(row) == digest
    }

    fn backing_result_standing(&mut self, evidence_id: &str) -> bool {
        if self.results.is_none() {
            let loaded = self.tx.verification_results(&self.artifact.artifact_id);
            self.results = Some(loaded);
        }
        match self.results.as_ref() {
            Some(Ok(rows)) => rows
                .iter()
                .find(|row| row.id == evidence_id)
                .is_some_and(|row| {
                    row.artifact_id == self.artifact.artifact_id
                        && row.produced == self.artifact.produced
                        && !is_bound_marker(&row.environment_digest)
                }),
            _ => false,
        }
    }

    fn resolve_verification_evidence(&mut self, evidence_id: &str, digest: &str) -> bool {
        let Some(entry) = self
            .verification_evidence
            .iter()
            .find(|entry| entry.evidence_id == evidence_id)
        else {
            return false;
        };
        if entry.digest != digest || !self.backing_result_standing(evidence_id) {
            return false;
        }
        let path = format!("bodies/verification-evidence/{}", entry.digest);
        let Ok(Some(bytes)) = self.tx.read_retained_body(CAS_CATEGORY, &path) else {
            return false;
        };
        let Ok(body) = VerificationEvidenceBody::parse(&bytes) else {
            return false;
        };
        if verification_evidence_digest(&body) != digest {
            return false;
        }
        body.evidence_id == evidence_id
            && body.kind == entry.kind
            && body.artifact_id == self.artifact.artifact_id
            && body.work_id == self.wire.work_id
            && body.produced == self.artifact.produced
    }

    fn resolve_invariant_set(&mut self, rest: &str, digest: &str) -> bool {
        let Some((id, revision)) = rest.rsplit_once('@') else {
            return false;
        };
        let Ok(revision) = revision.parse::<u64>() else {
            return false;
        };
        if id != self.invariant_set.id
            || revision != self.invariant_set.revision
            || digest != self.invariant_set.digest
        {
            return false;
        }
        let path = format!("bodies/invariant-set/{}", self.invariant_set.digest);
        let Ok(Some(bytes)) = self.tx.read_retained_body(CAS_CATEGORY, &path) else {
            return false;
        };
        let Ok(body) = InvariantSetBody::parse(&bytes) else {
            return false;
        };
        body.id == id && body.revision == revision && invariant_set_digest(&body) == digest
    }
}

fn verification_result_digest(result: &VerificationResult) -> String {
    let bytes =
        canonical_json(&serde_json::to_value(result).expect("verification result serializes"));
    sha256_hex("verification-result-v1", &bytes)
}

fn verification_evidence_digest(body: &VerificationEvidenceBody) -> String {
    sha256_hex("verification-evidence-v1", &body.canonical_bytes())
}

fn invariant_set_digest(body: &InvariantSetBody) -> String {
    sha256_hex("invariant-set-v1", &body.canonical_bytes())
}

use crate::worker_v2::ReportItemVerdict;

fn adjudicated_verdict(
    verdict: ReportItemVerdict,
    standing: RefsStanding,
) -> crate::observation::AssessmentVerdict {
    use crate::observation::AssessmentVerdict;
    match verdict {
        ReportItemVerdict::Conforms if standing != RefsStanding::Invalid => {
            AssessmentVerdict::Positive
        }
        ReportItemVerdict::Violates if standing == RefsStanding::Valid => {
            AssessmentVerdict::Negative
        }
        ReportItemVerdict::Conforms | ReportItemVerdict::Violates => {
            AssessmentVerdict::Inconclusive
        }
        ReportItemVerdict::Inconclusive => AssessmentVerdict::Inconclusive,
    }
}
