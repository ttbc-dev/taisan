use workloop_core::policy_conflict::escalation_for_conflict;

// The allow/forbidden/escalate decision is owned by workloop-config's
// canonical scope matcher (`scope::evaluate_path`, `PathScope`) and is
// exercised there (`scope_contract.rs`). This module owns only the
// deterministic escalation record. The caller passes the matcher's
// canonical spelling for the candidate; the record stores it verbatim
// so the id matches the record evaluate_path itself produces.
#[test]
fn an_established_conflict_records_the_pair() {
    let record = escalation_for_conflict("secret/file", "secret", "secret/file");
    assert_eq!(record.path, "secret/file");
    assert_eq!(record.scoped_permission, "secret");
    assert_eq!(record.global_forbidden, "secret/file");
    assert_eq!(record.reason, record.reason.trim());
    assert!(
        record.decision_needed.contains("operator") || record.decision_needed.contains("decide")
    );
}

#[test]
fn repeated_observation_reuses_the_same_escalation_identity() {
    let first = escalation_for_conflict("secret/file", "secret", "secret/file");
    let second = escalation_for_conflict("secret/file", "secret", "secret/file");
    assert_eq!(first.escalation_id, second.escalation_id);
    assert_eq!(first.schema_version, 1);
}

#[test]
fn a_differently_spelled_conflict_is_a_different_identity() {
    // Normalization belongs to the canonical matcher, not the record:
    // a spelling the matcher would resolve differently must not fold
    // into another conflict's id, or a re-observation would suppress a
    // distinct operator decision.
    let folded = escalation_for_conflict("./secret/file", "secret", "secret/file");
    let plain = escalation_for_conflict("secret/file", "secret", "secret/file");
    assert_ne!(folded.escalation_id, plain.escalation_id);
    assert_eq!(folded.path, "./secret/file");
}
