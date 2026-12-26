//! Invariant evidence-reference validation (#871).
//!
//! A worker's `invariant_items[].refs` are claims about retained
//! evidence. They become a substantiated verdict only when every cited
//! reference resolves to its declared evidence type, its canonical
//! bytes recompute the declared digest, and the record binds to the
//! exact revision under review. An unknown type, fabricated digest,
//! missing record, wrong revision, or infrastructure fault is never
//! authority: the member adjudicates `inconclusive` (re-drivable)
//! instead of `violates` or `conforms`.
//!
//! Closed evidence types and what each resolver checks:
//!
//! | type prefix | resolved bytes/digest | check |
//! | --- | --- | --- |
//! | `artifact:<artifact_id>` | no manifest re-read | the cited `id`/`digest` equal the request artifact's `artifact_id`/`manifest_digest`, and the owning acknowledged handoff or adopted-head row binds the exact work, produced revision, and manifest digest |
//! | `verification_result:<id>` | `canonical_json(VerificationResult)` as recorded for the artifact | recomputed `sha256("verification-result-v1", bytes)` |
//! | `verification_evidence:<evidence_id>` | `VerificationEvidenceBody::canonical_bytes()` | `VerificationEvidenceBody::wire_digest()` (`verification-evidence-v1`) backed by a non-bound-marker `VerificationResult` row |
//! | `invariant_set:<id>@<revision>` | `InvariantSetBody::canonical_bytes()` | `InvariantSetBody::wire_digest()` (`invariant-set-v1`) |
//!
//! The artifact manifest is coordinator-derived and already digest-
//! verified at handoff; `resolve_artifact` therefore never reads the
//! manifest or recomputes its digest. It compares the cited string
//! pair against the request's artifact binding and checks the durable
//! handoff/adopted row that owns the exact work, produced revision,
//! and manifest digest. The three body/row types resolve their actual
//! bytes and recompute each digest directly. The `verification_result:`
//! / legacy `verification:` form authenticates a full recorded
//! `VerificationResult` row (its digest covers `environment_digest`,
//! `recorded_seq`, and full output) and is accepted for durable
//! coordinator-authored references; staged InvariantCheck inputs expose
//! only `verification_evidence:` bodies, which Workers cite directly.

use std::collections::BTreeMap;

use workloop_core::domain::{
    ADOPTED_ARTIFACT_PREFIX, ArtifactHandoff, HandoffState, VerificationResult, WorkId,
    canonical_json, is_bound_marker, sha256_hex,
};
use workloop_core::identity::EvidenceRef;
use workloop_core::observation::AssessmentVerdict;
use workloop_core::store::{Store, StoreError};
use workloop_core::worker_v2::{
    ArtifactRef, InvariantSetBody, InvariantSetRef, ReportInvariantItem, ReportItemVerdict,
    TaskBody, VerificationEvidence, VerificationEvidenceBody, WorkerRequestV2,
};

use crate::bodies::{BodyStore, CAS_CATEGORY};

pub(crate) const ARTIFACT_EVIDENCE_TYPE: &str = "artifact";
pub(crate) const VERIFICATION_RESULT_EVIDENCE_TYPE: &str = "verification_result";
pub(crate) const VERIFICATION_EVIDENCE_TYPE: &str = "verification_evidence";
pub(crate) const INVARIANT_SET_EVIDENCE_TYPE: &str = "invariant_set";

/// Canonical bytes of one recorded verification-result row.
pub(crate) fn verification_result_canonical_bytes(result: &VerificationResult) -> Vec<u8> {
    canonical_json(&serde_json::to_value(result).expect("verification result serializes"))
}

/// Digest of the canonical verification-result bytes.
pub(crate) fn verification_result_digest(result: &VerificationResult) -> String {
    sha256_hex(
        "verification-result-v1",
        &verification_result_canonical_bytes(result),
    )
}

/// Canonical bytes of one retained verification-evidence body.
pub(crate) fn verification_evidence_canonical_bytes(body: &VerificationEvidenceBody) -> Vec<u8> {
    body.canonical_bytes()
}

/// Digest of the canonical verification-evidence body bytes.
pub(crate) fn verification_evidence_digest(body: &VerificationEvidenceBody) -> String {
    sha256_hex(
        "verification-evidence-v1",
        &verification_evidence_canonical_bytes(body),
    )
}

/// Canonical bytes of one approved invariant-set body.
pub(crate) fn invariant_set_canonical_bytes(body: &InvariantSetBody) -> Vec<u8> {
    body.canonical_bytes()
}

/// Digest of the canonical invariant-set body bytes.
pub(crate) fn invariant_set_digest(body: &InvariantSetBody) -> String {
    sha256_hex("invariant-set-v1", &invariant_set_canonical_bytes(body))
}

/// Whether one member's cited references resolve to real retained
/// evidence bound to this exact reviewed revision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RefsStanding {
    /// No references cited.
    Empty,
    /// Every cited reference resolved and matched its binding.
    Valid,
    /// At least one reference was unknown, missing, stale, or failed
    /// to recompute its declared digest.
    Invalid,
}

/// Resolve `invariant_items[].refs` against one InvariantCheck
/// request's durable evidence. Caches per-reference results so a
/// bounded member set performs each body/store lookup at most once.
pub(crate) struct InvariantEvidenceResolver<'a, S: Store + ?Sized> {
    store: &'a S,
    bodies: &'a BodyStore,
    wire: &'a WorkerRequestV2,
    artifact: &'a ArtifactRef,
    invariant_set: &'a InvariantSetRef,
    verification_evidence: &'a [VerificationEvidence],
    results: Option<Result<Vec<VerificationResult>, StoreError>>,
    cache: BTreeMap<EvidenceRef, bool>,
}

impl<'a, S: Store + ?Sized> InvariantEvidenceResolver<'a, S> {
    pub(crate) fn new(
        store: &'a S,
        bodies: &'a BodyStore,
        wire: &'a WorkerRequestV2,
    ) -> Option<Self> {
        let TaskBody::InvariantCheck {
            artifact,
            invariant_set,
            verification_evidence,
        } = &wire.task
        else {
            return None;
        };
        Some(Self {
            store,
            bodies,
            wire,
            artifact,
            invariant_set,
            verification_evidence,
            results: None,
            cache: BTreeMap::new(),
        })
    }

    /// Validate one member's `refs`. Empty refs are `Empty`; every
    /// non-empty list must resolve completely.
    pub(crate) fn standing(&mut self, refs: &[EvidenceRef]) -> RefsStanding {
        if refs.is_empty() {
            return RefsStanding::Empty;
        }
        if refs.iter().all(|r| self.valid_ref(r)) {
            RefsStanding::Valid
        } else {
            RefsStanding::Invalid
        }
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
        let adopted = artifact_id.starts_with(ADOPTED_ARTIFACT_PREFIX);
        let found = self.store.transact(|tx| {
            if adopted {
                return Ok::<_, StoreError>(tx.adopted_artifact(&artifact_id)?.is_some_and(
                    |row| {
                        row.work_id == work_id
                            && row.produced == produced
                            && row.manifest_digest == manifest_digest
                    },
                ));
            }
            Ok(tx
                .artifact_handoff(&artifact_id)?
                .is_some_and(|row: ArtifactHandoff| {
                    row.work_id == work_id
                        && row.state == HandoffState::Acknowledged
                        && row.produced.as_deref() == Some(produced.as_str())
                        && row.manifest_digest.as_deref() == Some(manifest_digest.as_str())
                }))
        });
        matches!(found, Ok(true))
    }

    fn resolve_verification_result(&mut self, id: &str, digest: &str) -> bool {
        if self.results.is_none() {
            let loaded = self
                .store
                .transact(|tx| tx.verification_results(&self.artifact.artifact_id));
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

    fn resolve_verification_evidence(&mut self, evidence_id: &str, digest: &str) -> bool {
        let Some(entry) = self
            .verification_evidence
            .iter()
            .find(|entry| entry.evidence_id == evidence_id)
        else {
            return false;
        };
        if entry.digest != digest {
            return false;
        }
        // The body must still be backed by the artifact's recorded
        // verification result row; a bound-marker placeholder (deadline,
        // deferred, conflict, operational) is never authority (#871).
        if self.results.is_none() {
            let loaded = self
                .store
                .transact(|tx| tx.verification_results(&self.artifact.artifact_id));
            self.results = Some(loaded);
        }
        let row_standing = match self.results.as_ref() {
            Some(Ok(rows)) => rows
                .iter()
                .find(|row| row.id == evidence_id)
                .is_some_and(|row| {
                    row.artifact_id == self.artifact.artifact_id
                        && row.produced == self.artifact.produced
                        && !is_bound_marker(&row.environment_digest)
                }),
            _ => false,
        };
        if !row_standing {
            return false;
        }
        let path = format!("bodies/verification-evidence/{}", entry.digest);
        let catalog = self.store.body_catalog();
        let resolved = match self.bodies.resolve_at(catalog, CAS_CATEGORY, &path) {
            Ok(Some(resolved)) => resolved,
            // Missing/reclaimed/corrupt/unreadable evidence is never
            // authority; an infrastructure fault on one referenced
            // body likewise degrades this claim to unsubstantiated
            // instead of wedging collection.
            Ok(None) | Err(_) => return false,
        };
        let Ok(body) = VerificationEvidenceBody::parse(&resolved.bytes) else {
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
        let catalog = self.store.body_catalog();
        let resolved = match self.bodies.resolve_at(catalog, CAS_CATEGORY, &path) {
            Ok(Some(resolved)) => resolved,
            Ok(None) | Err(_) => return false,
        };
        let Ok(body) = InvariantSetBody::parse(&resolved.bytes) else {
            return false;
        };
        body.id == id && body.revision == revision && invariant_set_digest(&body) == digest
    }
}

/// Adjudication of one report member's claimed verdict under the
/// validated standing of its cited references. Invalid or missing
/// evidence never conforms and never substantiates a violation.
pub(crate) fn adjudicated_verdict(
    verdict: ReportItemVerdict,
    standing: RefsStanding,
) -> AssessmentVerdict {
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

/// Adjudicate one parsed report member against the resolver.
#[allow(dead_code)]
pub(crate) fn adjudicate_item<S: Store + ?Sized>(
    resolver: &mut InvariantEvidenceResolver<'_, S>,
    item: &ReportInvariantItem,
) -> AssessmentVerdict {
    let standing = resolver.standing(&item.refs);
    adjudicated_verdict(item.verdict, standing)
}

#[cfg(test)]
mod tests {
    use super::*;
    use workloop_core::domain::VerificationOutcome;

    #[test]
    fn canonical_bytes_and_digests_are_type_tagged() {
        let result = VerificationResult {
            id: "vr-1".into(),
            artifact_id: "a-1".into(),
            requirement: "verification_argv[0]".into(),
            argv: vec!["cargo".into(), "test".into()],
            produced: "deadbeef".into(),
            environment_digest: "env-1".into(),
            result: VerificationOutcome::Pass,
            output: "ok".into(),
            recorded_seq: 7,
        };
        let bytes = verification_result_canonical_bytes(&result);
        assert_eq!(
            verification_result_digest(&result),
            sha256_hex("verification-result-v1", &bytes)
        );

        let set = InvariantSetBody::new("invariants-1", 4, vec!["shadow-read-only".into()]);
        assert_eq!(invariant_set_digest(&set), set.wire_digest());

        let evidence = VerificationEvidenceBody {
            format: workloop_core::worker_v2::VERIFICATION_EVIDENCE_FORMAT.into(),
            work_id: "w-1".into(),
            artifact_id: "a-1".into(),
            evidence_id: "vr-1".into(),
            kind: "verification".into(),
            requirement: "verification_argv[0]".into(),
            argv: vec!["cargo".into(), "test".into()],
            produced: "deadbeef".into(),
            result: "pass".into(),
            output: "ok".into(),
        };
        assert_eq!(
            verification_evidence_digest(&evidence),
            evidence.wire_digest()
        );
    }

    #[test]
    fn invalid_evidence_never_conforms_or_substantiates() {
        assert_eq!(
            adjudicated_verdict(ReportItemVerdict::Conforms, RefsStanding::Invalid),
            AssessmentVerdict::Inconclusive
        );
        assert_eq!(
            adjudicated_verdict(ReportItemVerdict::Violates, RefsStanding::Empty),
            AssessmentVerdict::Inconclusive
        );
        assert_eq!(
            adjudicated_verdict(ReportItemVerdict::Violates, RefsStanding::Invalid),
            AssessmentVerdict::Inconclusive
        );
        assert_eq!(
            adjudicated_verdict(ReportItemVerdict::Violates, RefsStanding::Valid),
            AssessmentVerdict::Negative
        );
        assert_eq!(
            adjudicated_verdict(ReportItemVerdict::Conforms, RefsStanding::Empty),
            AssessmentVerdict::Positive
        );
        assert_eq!(
            adjudicated_verdict(ReportItemVerdict::Conforms, RefsStanding::Valid),
            AssessmentVerdict::Positive
        );
    }
}
