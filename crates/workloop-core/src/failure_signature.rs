//! Equivalent-failure signature semantics shared by the required-check
//! and bound-verification repair paths (#914).
//!
//! A failure signature is the tuple of:
//!
//! 1. the failed **requirement identity** (for example the failing
//!    invariant item, or `checks` for the required-check path),
//! 2. the **stable failure kind**, and
//! 3. the normalized, sorted, deduplicated **failure identity set**.
//!
//! Equivalence is exact equality of the canonical signature only. A
//! subset, superset, partial overlap, or an identity-unknown observation
//! is never equivalent. The module also owns the streak update and limit
//! decision so both verification paths apply the same counting contract:
//! the first observation counts as 1; the same signature increments; a
//! different signature resets to 1; an unknown observation breaks
//! continuity without incrementing.

use serde::Serialize;

use crate::domain::WorkUsage;
use crate::verification_output::{MAX_FAILURE_IDENTITIES, bound_normalized_identity};

/// Requirement identity used by the required-checks failure path.
pub const REQUIRED_CHECKS_REQUIREMENT: &str = "checks";
/// Stable kind used by the required-checks failure path.
pub const REQUIRED_CHECKS_FAILURE_KIND: &str = "failure";
/// Stable failure kind used by bound-verification failures.
pub const BOUND_VERIFICATION_FAILURE_KIND: &str = "bound_verification_failure";

/// One normalized failure signature. `requirements` and `identities` are
/// always sorted and deduplicated through [`FailureSignature::new`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FailureSignature {
    pub requirements: Vec<String>,
    pub kind: String,
    pub identities: Vec<String>,
}

impl FailureSignature {
    /// Build a normalized signature. Returns `None` when either the
    /// requirement set or the failure identity set is empty — an empty
    /// identity set is identity-unknown, never an equivalence claim.
    pub fn new(
        requirements: impl IntoIterator<Item = String>,
        kind: impl Into<String>,
        identities: impl IntoIterator<Item = String>,
    ) -> Option<Self> {
        let requirements = bounded_sorted_unique(requirements, "requirements");
        let identities = bounded_sorted_unique(identities, "identities");
        if requirements.is_empty() || identities.is_empty() {
            return None;
        }
        Some(Self {
            requirements,
            kind: kind.into(),
            identities,
        })
    }

    /// The required-checks path signature. Its canonical key keeps the
    /// legacy `checks:<ids>:failure` spelling existing durable rows and
    /// contract tests already carry.
    pub fn required_checks(failing_checks: impl IntoIterator<Item = String>) -> Option<Self> {
        Self::new(
            [REQUIRED_CHECKS_REQUIREMENT.to_string()],
            REQUIRED_CHECKS_FAILURE_KIND,
            failing_checks,
        )
    }

    /// The bound-verification path signature.
    pub fn bound_verification(
        requirements: impl IntoIterator<Item = String>,
        identities: impl IntoIterator<Item = String>,
    ) -> Option<Self> {
        Self::new(requirements, BOUND_VERIFICATION_FAILURE_KIND, identities)
    }

    /// The durable string stored in `work_usage.equivalent_signature`.
    /// Exact string equality is the equivalence relation.
    pub fn canonical_key(&self) -> String {
        if self.kind == REQUIRED_CHECKS_FAILURE_KIND
            && self.requirements.as_slice() == [REQUIRED_CHECKS_REQUIREMENT]
        {
            // The legacy `checks:<id>:failure` spelling is kept only for a
            // single check id without `+`. Any multi-member set joined with
            // `+` could collide with a pre-upgrade durable single-check key
            // whose id itself contains `+` (`{a, b}` vs `{a+b}`), so every
            // multi-member set uses the unambiguous JSON encoding.
            if self.identities.len() == 1 && !self.identities[0].contains('+') {
                return format!(
                    "{}:{}:{}",
                    REQUIRED_CHECKS_REQUIREMENT, self.identities[0], REQUIRED_CHECKS_FAILURE_KIND
                );
            }
            return format!(
                "checks-json:{}",
                serde_json::to_string(&self.identities).unwrap_or_default()
            );
        }
        serde_json::to_string(self).unwrap_or_default()
    }
}

/// Whether a stored canonical key belongs to the bound-verification
/// failure signature path (as opposed to the legacy required-checks
/// spelling). A passing bound verification always ends that streak.
pub fn is_bound_verification_signature_key(key: &str) -> bool {
    key.starts_with('{') && key.contains("\"kind\":\"bound_verification_failure\"")
}

/// Whether a stored required-checks canonical key names this check in
/// its failing set. Bound-verification keys and malformed keys answer
/// false.
pub fn required_checks_signature_contains(key: &str, check_id: &str) -> bool {
    let bounded = bound_normalized_identity(check_id);
    let matches = |id: &str| id == check_id || id == bounded;
    if let Some(json) = key.strip_prefix("checks-json:") {
        return serde_json::from_str::<Vec<String>>(json)
            .is_ok_and(|ids| ids.iter().any(|id| matches(id)));
    }
    if let Some(checks) = key
        .strip_prefix("checks:")
        .and_then(|rest| rest.strip_suffix(":failure"))
    {
        if checks.starts_with("!overflow:identities:") {
            // The overflow marker carries only a set digest; callers
            // resolve exact membership from recorded observations.
            return false;
        }
        if matches(checks) {
            return true;
        }
        return checks.split('+').any(matches);
    }
    false
}

/// What one observed failure contributes to the equivalent-failure
/// streak. `Unknown` is a real observation — it never increments and it
/// breaks continuity so identical failures separated by an unknown
/// observation are not treated as consecutive.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FailureObservation {
    Known(FailureSignature),
    Unknown,
}

impl FailureObservation {
    /// Convert an optional extracted signature: extraction failure maps
    /// to `Unknown`, never to an empty known signature.
    pub fn from_optional(signature: Option<FailureSignature>) -> Self {
        match signature {
            Some(signature) => Self::Known(signature),
            None => Self::Unknown,
        }
    }
}

/// Record one new failure observation on the Work's durable usage row.
/// Returns whether the equivalent-failure limit is reached after the
/// update. Callers must deduplicate repeated processing of the *same*
/// verification evidence before calling this.
pub fn record_failure_observation(
    usage: &mut WorkUsage,
    observation: FailureObservation,
    limit: u32,
) -> bool {
    match observation {
        FailureObservation::Known(signature) => {
            let key = signature.canonical_key();
            if usage.equivalent_signature.as_deref() == Some(key.as_str()) {
                usage.equivalent_failure_streak = usage.equivalent_failure_streak.saturating_add(1);
            } else {
                usage.equivalent_failure_streak = 1;
                usage.equivalent_signature = Some(key);
            }
            usage.equivalent_failure_streak >= limit
        }
        FailureObservation::Unknown => {
            usage.equivalent_failure_streak = 0;
            usage.equivalent_signature = None;
            false
        }
    }
}

/// Whether a material-progress event clears the equivalent-failure
/// streak. Accepting a produced artifact is not evidence the failure
/// cleared — the produced revision may carry the identical failure
/// (#914) — so only a passing validation resets the streak. The other
/// progress bases still advance the no-progress clock.
pub fn resets_equivalent_failure(basis: crate::domain::MaterialProgressBasis) -> bool {
    matches!(basis, crate::domain::MaterialProgressBasis::CheckNowPassing)
}

fn sorted_unique(values: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut values: Vec<String> = values.into_iter().filter(|v| !v.is_empty()).collect();
    values.sort_unstable();
    values.dedup();
    values
}

/// Normalize a signature member set and keep it bounded before it can
/// reach durable `WorkUsage.equivalent_signature`: every member is
/// bounded with a digest tail, and an oversized set collapses to a
/// deterministic digest marker that still distinguishes exact sets.
fn bounded_sorted_unique(values: impl IntoIterator<Item = String>, label: &str) -> Vec<String> {
    let values = sorted_unique(
        values
            .into_iter()
            .map(|value| bound_normalized_identity(&value)),
    );
    if values.len() <= MAX_FAILURE_IDENTITIES {
        return values;
    }
    let material = serde_json::to_string(&values).unwrap_or_default();
    let digest = crate::domain::sha256_hex(
        "verification-failure-signature-overflow-v1",
        format!("{label}:{material}").as_bytes(),
    );
    vec![format!("!overflow:{label}:{}:{digest}", values.len())]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::WorkUsage;

    fn signature(requirements: &[&str], identities: &[&str]) -> FailureSignature {
        FailureSignature::new(
            requirements.iter().map(|s| s.to_string()),
            BOUND_VERIFICATION_FAILURE_KIND,
            identities.iter().map(|s| s.to_string()),
        )
        .expect("non-empty signature")
    }

    fn usage() -> WorkUsage {
        WorkUsage::new(&crate::domain::WorkId("w-test".into()))
    }

    #[test]
    fn exact_set_equivalence_table() {
        let a = signature(&["checks-pass"], &["A"]).canonical_key();
        let b = signature(&["checks-pass"], &["B"]).canonical_key();
        let ab = signature(&["checks-pass"], &["A", "B"]).canonical_key();
        let ba = signature(&["checks-pass"], &["B", "A"]).canonical_key();
        let aab = signature(&["checks-pass"], &["A", "A", "B"]).canonical_key();
        let a_only = signature(&["checks-pass"], &["A"]).canonical_key();
        assert_eq!(ab, ba, "{{A,B}} and {{B,A}} normalize to one signature");
        assert_eq!(ab, aab, "{{A,B}} and {{A,A,B}} normalize to one signature");
        assert_eq!(a, a_only);
        assert_ne!(ab, a_only, "{{A,B}} vs {{A}} is not equivalent");
        assert_ne!(a_only, ab, "{{A}} vs {{A,B}} is not equivalent");
        assert_ne!(a, b, "{{A}} vs {{B}} is not equivalent");
    }

    #[test]
    fn requirement_and_kind_are_part_of_the_signature() {
        let one = signature(&["checks-pass"], &["A"]).canonical_key();
        let other_requirement = signature(&["other-check"], &["A"]).canonical_key();
        let other_kind =
            FailureSignature::new(["checks-pass".to_string()], "other_kind", ["A".to_string()])
                .unwrap()
                .canonical_key();
        assert_ne!(one, other_requirement);
        assert_ne!(one, other_kind);
    }

    #[test]
    fn required_checks_canonical_key_keeps_single_check_legacy_spelling() {
        let sig = FailureSignature::required_checks(["ci".into()]).unwrap();
        assert_eq!(sig.canonical_key(), "checks:ci:failure");
        let multi = FailureSignature::required_checks(["lint".into(), "ci".into()]).unwrap();
        assert_eq!(
            multi.canonical_key(),
            "checks-json:[\"ci\",\"lint\"]",
            "multi-member sets use the unambiguous encoding"
        );
        let dup =
            FailureSignature::required_checks(["ci".into(), "lint".into(), "ci".into()]).unwrap();
        assert_eq!(multi, dup);
    }

    #[test]
    fn required_checks_canonical_key_uses_unambiguous_encoding_for_plus_ids() {
        // Regression for the shadow verdict collision: a single check named
        // `a+b` and the two-check set `{a, b}` must not serialize alike.
        let single_plus = FailureSignature::required_checks(["a+b".into()])
            .unwrap()
            .canonical_key();
        let pair = FailureSignature::required_checks(["a".into(), "b".into()])
            .unwrap()
            .canonical_key();
        assert_ne!(single_plus, pair);
        assert_eq!(pair, "checks-json:[\"a\",\"b\"]");
        assert!(
            single_plus.starts_with("checks-json:"),
            "single plus id uses the unambiguous encoding: {single_plus}"
        );
        assert_ne!(
            pair, "checks:a+b:failure",
            "a new multi-member set cannot collide with a pre-upgrade single-plus key"
        );

        // Cross-pair collision shape: `{a+b, c}` vs `{a, b+c}`.
        let left = FailureSignature::required_checks(["a+b".into(), "c".into()])
            .unwrap()
            .canonical_key();
        let right = FailureSignature::required_checks(["a".into(), "b+c".into()])
            .unwrap()
            .canonical_key();
        assert_ne!(left, right);

        // The same set with and without duplicates/order still normalizes to
        // one unambiguous key.
        let left_dup = FailureSignature::required_checks(["c".into(), "a+b".into(), "c".into()])
            .unwrap()
            .canonical_key();
        assert_eq!(left, left_dup);
    }

    #[test]
    fn required_checks_membership_handles_bounded_and_overflowed_ids() {
        let long = "x".repeat(300);
        let long_key = FailureSignature::required_checks([long.clone()])
            .unwrap()
            .canonical_key();
        assert!(required_checks_signature_contains(&long_key, &long));
        assert!(!required_checks_signature_contains(&long_key, "other"));

        let plus_key = "checks:a+b:failure";
        assert!(required_checks_signature_contains(plus_key, "a+b"));

        let many: Vec<String> = (0..20).map(|i| format!("check-{i:02}")).collect();
        let overflow_key = FailureSignature::required_checks(many)
            .unwrap()
            .canonical_key();
        assert!(overflow_key.contains("!overflow:identities:"));
        assert!(
            !required_checks_signature_contains(&overflow_key, "check-00"),
            "an opaque overflow key never claims blanket membership"
        );
    }

    #[test]
    fn empty_identity_set_is_unknown_not_a_signature() {
        assert!(
            FailureSignature::new(
                ["checks-pass".to_string()],
                BOUND_VERIFICATION_FAILURE_KIND,
                Vec::<String>::new(),
            )
            .is_none()
        );
        assert!(
            FailureSignature::new(
                Vec::<String>::new(),
                BOUND_VERIFICATION_FAILURE_KIND,
                ["A".to_string()],
            )
            .is_none()
        );
    }

    #[test]
    fn first_observation_is_one_and_second_reaches_limit_two() {
        let mut u = usage();
        let sig = signature(&["checks-pass"], &["A"]);
        assert!(!record_failure_observation(
            &mut u,
            FailureObservation::Known(sig.clone()),
            2
        ));
        assert_eq!(u.equivalent_failure_streak, 1);
        assert!(
            record_failure_observation(&mut u, FailureObservation::Known(sig), 2),
            "the second identical failure reaches limit 2"
        );
        assert_eq!(u.equivalent_failure_streak, 2);
    }

    #[test]
    fn different_signature_resets_to_one_and_unknown_breaks_continuity() {
        let mut u = usage();
        let a = signature(&["checks-pass"], &["A"]);
        let b = signature(&["checks-pass"], &["B"]);
        record_failure_observation(&mut u, FailureObservation::Known(a.clone()), 2);
        assert_eq!(u.equivalent_failure_streak, 1);
        assert!(
            !record_failure_observation(&mut u, FailureObservation::Known(b.clone()), 2),
            "a different signature resets instead of incrementing"
        );
        assert_eq!(u.equivalent_failure_streak, 1);
        assert_eq!(
            u.equivalent_signature.as_deref(),
            Some(b.canonical_key().as_str())
        );

        // {A,B} vs {A} is not equivalent.
        let ab = signature(&["checks-pass"], &["A", "B"]);
        let a_only = signature(&["checks-pass"], &["A"]);
        record_failure_observation(&mut u, FailureObservation::Known(ab), 2);
        assert_eq!(u.equivalent_failure_streak, 1);
        record_failure_observation(&mut u, FailureObservation::Known(a_only), 2);
        assert_eq!(u.equivalent_failure_streak, 1);

        // Unknown clears continuity and never reaches the limit.
        assert!(!record_failure_observation(
            &mut u,
            FailureObservation::Unknown,
            2
        ));
        assert_eq!(u.equivalent_failure_streak, 0);
        assert!(u.equivalent_signature.is_none());
        assert!(
            !record_failure_observation(&mut u, FailureObservation::Known(a), 2),
            "the same failure after Unknown restarts at 1, never 2"
        );
        assert_eq!(u.equivalent_failure_streak, 1);
    }

    #[test]
    fn produced_artifact_progress_does_not_reset_equivalent_failure() {
        assert!(!resets_equivalent_failure(
            crate::domain::MaterialProgressBasis::AcceptedArtifact
        ));
        assert!(resets_equivalent_failure(
            crate::domain::MaterialProgressBasis::CheckNowPassing
        ));
    }

    #[test]
    fn signature_bounds_identity_length_and_count() {
        let long = "x".repeat(5000);
        let sig = FailureSignature::new(
            ["checks-pass".to_string()],
            BOUND_VERIFICATION_FAILURE_KIND,
            [long.clone()],
        )
        .expect("non-empty long signature");
        assert_eq!(sig.identities.len(), 1);
        assert!(
            sig.identities[0].chars().count()
                <= crate::verification_output::MAX_FAILURE_IDENTITY_CHARS,
            "long identity string is bounded: {} chars",
            sig.identities[0].chars().count()
        );
        let key = sig.canonical_key();
        assert!(
            key.len() < 1024,
            "canonical key stays bounded: {} bytes",
            key.len()
        );
        assert!(!key.contains(&long));

        let many: Vec<String> = (0..100).map(|i| format!("failure-{i:03}")).collect();
        let mut many_reordered = many.clone();
        many_reordered.reverse();
        let sig_many = FailureSignature::new(
            ["checks-pass".to_string()],
            BOUND_VERIFICATION_FAILURE_KIND,
            many.clone(),
        )
        .unwrap();
        let sig_many_reordered = FailureSignature::new(
            ["checks-pass".to_string()],
            BOUND_VERIFICATION_FAILURE_KIND,
            many_reordered,
        )
        .unwrap();
        assert_eq!(
            sig_many.canonical_key(),
            sig_many_reordered.canonical_key(),
            "overflow digest is order-independent"
        );
        assert!(
            sig_many.canonical_key().len() < 1024,
            "oversized identity set serializes to a bounded digest marker"
        );
        let mut other = many;
        other[99] = "failure-different".to_string();
        let sig_other = FailureSignature::new(
            ["checks-pass".to_string()],
            BOUND_VERIFICATION_FAILURE_KIND,
            other,
        )
        .unwrap();
        assert_ne!(sig_many.canonical_key(), sig_other.canonical_key());
        assert_ne!(
            sig_many.canonical_key(),
            signature(&["checks-pass"], &["failure-000"]).canonical_key()
        );
    }
}
