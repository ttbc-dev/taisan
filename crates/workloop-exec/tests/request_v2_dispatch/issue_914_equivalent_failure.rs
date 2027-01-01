use super::*;

const TAP_TWO_FAILURES: &str = "TAP version 13\n\
not ok 3400 - a deliberately failing fixture still cleans its owned directory in a child test process\n\
not ok 3401 - an early top-level setup throw still cleans its owned directory\n\
# tests 3523\n# pass 3521\n# fail 2\n";

const TAP_TWO_FAILURES_REORDERED: &str = "TAP version 13\n\
not ok 2207 - an early top-level setup throw still cleans its owned directory\n\
not ok 12 - a deliberately failing fixture still cleans its owned directory in a child test process\n\
# tests 3523\n# pass 3521\n# fail 2\n";

const TAP_ONE_FAILURE: &str = "not ok 3400 - a deliberately failing fixture still cleans its owned directory in a child test process\n# fail 1\n";

const TAP_OTHER_FAILURE: &str = "not ok 2207 - the readiness deadline starts after the version probe, not at function entry (issue #249 review)\n# fail 1\n";

const TAP_SUMMARY_ONLY: &str = "# tests 3523\n# pass 3521\n# fail 2\n";

const RUSTFMT_DIFF_ONE: &str = "Diff in /tmp/canary-run/src/lib.rs:12:\n fn main() {\n\u{1b}[31m-    let x=1;\n\u{1b}[0m\u{1b}[32m+    let x = 1;\n\u{1b}[0m }\n\n";

const RUSTFMT_DIFF_SHIFTED: &str = "Diff in /tmp/other-run/src/lib.rs:99:\n fn main() {\n\u{1b}[31m-    let x=1;\n\u{1b}[0m\u{1b}[32m+    let x = 1;\n\u{1b}[0m }\n\n";

const RUSTFMT_DIFF_OTHER_FILE: &str =
    "Diff in /tmp/canary-run/src/other.rs:1:\n-fn y(){}\n+fn y() {}\n\n";

/// Seed one bound result for `verification_argv[1]` with an explicit
/// outcome and captured output.
#[allow(clippy::too_many_arguments)]
fn seed_bound_result_on(
    store: &SqliteStore,
    id: &str,
    artifact_id: &str,
    produced: &str,
    outcome: VerificationOutcome,
    output: &str,
) {
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id: id.into(),
                    artifact_id: artifact_id.into(),
                    requirement: "verification_argv[1]".into(),
                    argv: vec!["cargo".into(), "clippy".into()],
                    produced: produced.into(),
                    environment_digest: "env-1".into(),
                    result: outcome,
                    output: output.into(),
                    recorded_seq: seq,
                },
            })
        })
        .unwrap();
}

/// Seed one bound `Fail` result for `verification_argv[1]` with an
/// explicit captured output.
fn seed_bound_failure_on(
    store: &SqliteStore,
    id: &str,
    artifact_id: &str,
    produced: &str,
    output: &str,
) {
    seed_bound_result_on(
        store,
        id,
        artifact_id,
        produced,
        VerificationOutcome::Fail,
        output,
    );
}

fn seed_bound_failure(rig: &AssessRig, id: &str, artifact_id: &str, produced: &str, output: &str) {
    seed_bound_failure_on(&rig.store, id, artifact_id, produced, output);
}

fn mechanical_failure_rig(tag: &str, output: &str, limit: u32) -> (WorkloopConfig, AssessRig) {
    let items = bound_only_set("verification_argv[1]");
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    cfg.policy.equivalent_failure_limit = limit;
    let rig = assess_rig_full(tag, ic_argv("[]"), true, &cfg, items);
    seed_bound_failure(
        &rig,
        "vr-914-initial",
        &rig.artifact_id,
        &rig.produced,
        output,
    );
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    for _ in 0..20 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Paused {
            break;
        }
    }
    (cfg, rig)
}

/// Simulate the next produced Fix revision: an acknowledged handoff
/// artifact, the ingested `Artifact Present` progress fact, one bound
/// `Fail` verification row for the new artifact, and a reopened
/// waiting lane for the next mechanical settle.
fn add_fix_revision(
    rig: &AssessRig,
    cfg: &WorkloopConfig,
    invocation_id: &str,
    produced: &str,
    output: Option<&str>,
) -> String {
    let artifact_id = pending_v2_fix_produced(rig, invocation_id, produced);
    // Ingest the accepted-artifact progress fact through the real
    // observation path so the material-progress streak rule is covered.
    handle_observation(
        &rig.store,
        cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: Some(rig.execution_id.clone()),
            fact: ObservationFact::Artifact {
                invocation_id: InvocationId(invocation_id.into()),
                required_artifact: "artifact.json".into(),
                state: ArtifactFact::Present {
                    digest: "ef".repeat(32),
                },
            },
            observed_unix_seconds: NOW + 1,
        },
        NOW + 1,
    )
    .unwrap();
    if let Some(output) = output {
        seed_bound_failure(
            rig,
            &format!("vr-{invocation_id}"),
            &artifact_id,
            produced,
            output,
        );
    }
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    artifact_id
}

fn usage(rig: &AssessRig) -> WorkUsage {
    rig.store
        .transact(|tx| tx.work_usage(&rig.work_id))
        .unwrap()
        .expect("work usage recorded")
}

fn equivalent_failure_decisions(rig: &AssessRig) -> Vec<RecoveryDecision> {
    rig.store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap()
        .into_iter()
        .filter(|d| d.classification == "equivalent_failure")
        .collect()
}

fn fix_invocations(rig: &AssessRig) -> usize {
    rig.store
        .transact(|tx| tx.invocations_for_execution(&rig.execution_id))
        .unwrap()
        .iter()
        .filter(|i| i.role == InvocationRole::Fix)
        .count()
}

fn settle_once(rig: &AssessRig, cfg: &WorkloopConfig) {
    for _ in 0..5 {
        sweep(&rig.store, cfg, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Paused {
            break;
        }
    }
}

#[test]
fn repeated_bound_verification_failure_stops_at_equivalent_limit_without_new_fix() {
    let (cfg, rig) = mechanical_failure_rig("ic-914-limit", TAP_TWO_FAILURES, 2);
    let first = usage(&rig);
    assert_eq!(first.equivalent_failure_streak, 1);
    let first_signature = first
        .equivalent_signature
        .clone()
        .expect("signature recorded");
    assert_eq!(invariant_violation_decisions(&rig).len(), 1);
    assert_eq!(
        execution(&rig.store, &rig.execution_id).repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue]
    );

    // The first failure's authorized requeue fires; one Fix invocation
    // was already paid for before the second identical failure lands.
    let scan = consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
    assert_eq!(scan.requeued, 1, "{scan:?}");
    rig.store
        .transact(|tx| {
            let mut u = tx.work_usage(&rig.work_id)?.unwrap();
            u.fix_invocations_used = 1;
            tx.apply(&Effect::UpdateWorkUsage { usage: u })
        })
        .unwrap();

    // The fix produced a new revision; the same two failures recur in a
    // different output order with different test numbers.
    add_fix_revision(
        &rig,
        &cfg,
        "inv-fix-914-limit",
        "head-fix-914-limit",
        Some(TAP_TWO_FAILURES_REORDERED),
    );
    settle_once(&rig, &cfg);

    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision],
        "the limit turns the repair continuation into the operator hold: {e:?}"
    );
    let after = usage(&rig);
    assert_eq!(
        after.equivalent_failure_streak, 2,
        "the same signature continues across produced revisions"
    );
    assert_eq!(
        after.equivalent_signature,
        Some(first_signature),
        "the normalized signature is stable across revisions"
    );
    assert_eq!(
        after.fix_invocations_used, 1,
        "budget accounting is preserved"
    );
    let decisions = equivalent_failure_decisions(&rig);
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    assert_eq!(
        decisions[0].prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
    assert!(decisions[0].detail.contains("equivalent"), "{decisions:?}");
    assert_eq!(invariant_violation_decisions(&rig).len(), 1);

    // The invariant gate stayed closed on negative evidence.
    let (complete, _, verdicts) =
        newest_assessment(&rig.store, &rig.work_id).expect("negative assessment recorded");
    assert!(!complete);
    assert_eq!(
        verdicts.as_slice(),
        [("tests-pass".to_string(), AssessmentVerdict::Negative)]
    );

    // No new Fix is admitted after the limit; the scheduled requeue is
    // suppressed and the pending Fix request set stays empty.
    let fixes_before = fix_invocations(&rig);
    assert_eq!(fixes_before, 1);
    let scan = consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
    assert_eq!(scan.requeued, 0, "{scan:?}");
    assert!(
        scan.held
            .iter()
            .any(|(_, reason)| reason == "equivalent_failure_suppressed"),
        "the existing requeue suppression holds the limit pause: {scan:?}"
    );
    let scan = rig
        .store
        .transact(|tx| dispatch_scan(tx, &cfg, &mut || NOW, None, None))
        .unwrap();
    assert!(
        scan.admitted.is_empty(),
        "no Fix admitted after the limit: {scan:?}"
    );
    assert_eq!(fix_invocations(&rig), fixes_before);
    assert_eq!(usage(&rig).fix_invocations_used, 1);
    assert!(
        rig.store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .all(|r| r.role != InvocationRole::Fix),
        "no new Fix request minted after the limit"
    );
}

#[test]
fn different_bound_failure_resets_the_equivalent_streak() {
    let (cfg, rig) = mechanical_failure_rig("ic-914-different", TAP_ONE_FAILURE, 2);
    let first_signature = usage(&rig).equivalent_signature.expect("signature");
    consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
    add_fix_revision(
        &rig,
        &cfg,
        "inv-fix-914-different",
        "head-fix-914-different",
        Some(TAP_OTHER_FAILURE),
    );
    settle_once(&rig, &cfg);

    let after = usage(&rig);
    assert_eq!(
        after.equivalent_failure_streak, 1,
        "a different failure signature resets the streak"
    );
    assert_ne!(after.equivalent_signature, Some(first_signature));
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue],
        "below the limit the robot continues the bounded repair: {e:?}"
    );
    assert!(equivalent_failure_decisions(&rig).is_empty());
}

#[test]
fn passing_bound_verification_resets_equivalent_failure_streak() {
    let (cfg, rig) = mechanical_failure_rig("ic-914-pass-reset", TAP_ONE_FAILURE, 2);
    let first_signature = usage(&rig).equivalent_signature.expect("signature");
    assert_eq!(usage(&rig).equivalent_failure_streak, 1);
    consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();

    // The next produced Fix revision passes its bound verification.
    let artifact_id = pending_v2_fix_produced(&rig, "inv-fix-914-pass", "head-fix-914-pass");
    handle_observation(
        &rig.store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: Some(rig.execution_id.clone()),
            fact: ObservationFact::Artifact {
                invocation_id: InvocationId("inv-fix-914-pass".into()),
                required_artifact: "artifact.json".into(),
                state: ArtifactFact::Present {
                    digest: "ef".repeat(32),
                },
            },
            observed_unix_seconds: NOW + 1,
        },
        NOW + 1,
    )
    .unwrap();
    seed_bound_result_on(
        &rig.store,
        "vr-pass-914",
        &artifact_id,
        "head-fix-914-pass",
        VerificationOutcome::Pass,
        "test result: ok. 1 passed; 0 failed\n",
    );
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    settle_once(&rig, &cfg);

    let after_pass = usage(&rig);
    assert_eq!(
        after_pass.equivalent_failure_streak, 0,
        "a passing bound verification resets the streak"
    );
    assert!(
        after_pass.equivalent_signature.is_none(),
        "a passing bound verification clears the last failure signature"
    );

    // Re-driving the already-recorded all-positive assessment must not
    // clear a later unrelated required-check failure streak.
    rig.store
        .transact(|tx| {
            let mut u = tx.work_usage(&rig.work_id)?.unwrap();
            u.equivalent_failure_streak = 1;
            u.equivalent_signature = Some("checks:ci:failure".into());
            tx.apply(&Effect::UpdateWorkUsage { usage: u })
        })
        .unwrap();
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    settle_once(&rig, &cfg);
    let replayed = usage(&rig);
    assert_eq!(
        replayed.equivalent_failure_streak, 1,
        "replaying the same all-positive assessment does not clear a later streak"
    );
    assert_eq!(
        replayed.equivalent_signature.as_deref(),
        Some("checks:ci:failure")
    );

    // A later identical failure starts a fresh streak at 1, never 2,
    // so a non-consecutive failure does not trip the limit.
    add_fix_revision(
        &rig,
        &cfg,
        "inv-fix-914-pass-then-fail",
        "head-fix-914-pass-then-fail",
        Some(TAP_ONE_FAILURE),
    );
    settle_once(&rig, &cfg);
    let after_fail = usage(&rig);
    assert_eq!(
        after_fail.equivalent_failure_streak, 1,
        "failures separated by a pass are not consecutive"
    );
    assert_eq!(
        after_fail.equivalent_signature,
        Some(first_signature),
        "the same failure identity restarts at 1 after the pass"
    );
    assert!(equivalent_failure_decisions(&rig).is_empty());
    assert_eq!(
        execution(&rig.store, &rig.execution_id).repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue]
    );
}

#[test]
fn unknown_failure_identity_does_not_increment_or_authorize_automatic_fix() {
    let (cfg, rig) = mechanical_failure_rig("ic-914-unknown", TAP_ONE_FAILURE, 2);
    let first_signature = usage(&rig).equivalent_signature.expect("signature");
    consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
    add_fix_revision(
        &rig,
        &cfg,
        "inv-fix-914-unknown",
        "head-fix-914-unknown",
        Some(TAP_SUMMARY_ONLY),
    );
    settle_once(&rig, &cfg);

    let unknown = usage(&rig);
    assert_eq!(
        unknown.equivalent_failure_streak, 0,
        "an unknown-identity observation is never counted"
    );
    assert!(unknown.equivalent_signature.is_none());
    assert!(equivalent_failure_decisions(&rig).is_empty());
    let held = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        held.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision],
        "unclassifiable diagnostics hold for classification or human action, \
         never authorizing another automatic correction: {held:?}"
    );
    assert!(
        held.next_role.is_none(),
        "no automatic Fix continuation is armed: {held:?}"
    );
    let unknown_decision = invariant_violation_decisions(&rig)
        .into_iter()
        .find(|d| d.detail.contains("failure identity is unknown"))
        .expect("the unknown-identity hold is a durable recorded decision");
    assert_eq!(
        unknown_decision.prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
    assert!(
        !unknown_decision
            .detail
            .contains("[equivalent-failure-observation-counted-v1]"),
        "unknown identity is not marked as counted: {unknown_decision:?}"
    );
    assert!(
        unknown_decision
            .detail
            .contains("[equivalent-failure-observation-unknown-v1]"),
        "unknown identity carries its own processed marker: {unknown_decision:?}"
    );
    let scan = consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
    assert_eq!(
        scan.requeued, 0,
        "unknown identity never authorizes a Fix requeue: {scan:?}"
    );
    assert!(
        scan.held
            .iter()
            .any(|(_, reason)| reason == "operator_hold"),
        "the automatic pass holds on the operator requirement: {scan:?}"
    );
    // Replaying the same unknown evidence never changes the hold.
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    settle_once(&rig, &cfg);
    assert_eq!(
        execution(&rig.store, &rig.execution_id).repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision],
        "reprocessed unknown evidence still holds instead of arming a Fix"
    );
    assert_eq!(usage(&rig).equivalent_failure_streak, 0);

    // The same failure as step 1 returning after the unknown observation
    // restarts at 1 — continuity is not carried across the unknown step.
    add_fix_revision(
        &rig,
        &cfg,
        "inv-fix-914-after-unknown",
        "head-fix-914-after-unknown",
        Some(TAP_ONE_FAILURE),
    );
    settle_once(&rig, &cfg);
    let after = usage(&rig);
    assert_eq!(after.equivalent_failure_streak, 1);
    assert_eq!(after.equivalent_signature, Some(first_signature));
    assert!(equivalent_failure_decisions(&rig).is_empty());
    assert_eq!(
        execution(&rig.store, &rig.execution_id).repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue]
    );
}

#[test]
fn rustfmt_diff_failure_identity_authorizes_automatic_fix_requeue() {
    let (cfg, rig) = mechanical_failure_rig("ic-914-rustfmt", RUSTFMT_DIFF_ONE, 2);
    let first = usage(&rig);
    assert_eq!(
        first.equivalent_failure_streak, 1,
        "a rustfmt diff is a classifiable failure identity"
    );
    let first_signature = first.equivalent_signature.clone().expect("signature");
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue],
        "a known format failure authorizes the bounded automatic fix: {e:?}"
    );
    assert_eq!(
        e.next_role,
        Some(InvocationRole::Fix),
        "the continuation role is Fix: {e:?}"
    );
    let decision = invariant_violation_decisions(&rig)
        .into_iter()
        .next()
        .expect("invariant violation recorded");
    assert!(
        !decision.detail.contains("failure identity is unknown"),
        "format diff must not fall into the unclassifiable hold: {decision:?}"
    );
    let scan = consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
    assert_eq!(
        scan.requeued, 1,
        "the automatic Fix requeue is admitted: {scan:?}"
    );

    // A different run root and shifted line number normalize to the
    // same identity, so the second occurrence reaches the limit.
    rig.store
        .transact(|tx| {
            let mut u = tx.work_usage(&rig.work_id)?.unwrap();
            u.fix_invocations_used = 1;
            tx.apply(&Effect::UpdateWorkUsage { usage: u })
        })
        .unwrap();
    add_fix_revision(
        &rig,
        &cfg,
        "inv-fix-914-rustfmt",
        "head-fix-914-rustfmt",
        Some(RUSTFMT_DIFF_SHIFTED),
    );
    settle_once(&rig, &cfg);
    let after = usage(&rig);
    assert_eq!(after.equivalent_failure_streak, 2);
    assert_eq!(after.equivalent_signature, Some(first_signature));
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision],
        "repeated identical format failure stops at the limit: {e:?}"
    );
    assert!(e.next_role.is_none(), "no further automatic Fix: {e:?}");

    // A different file is a distinct format identity and resets the streak.
    let (cfg, rig) = mechanical_failure_rig("ic-914-rustfmt-other", RUSTFMT_DIFF_ONE, 2);
    let first_signature = usage(&rig).equivalent_signature.expect("signature");
    consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
    add_fix_revision(
        &rig,
        &cfg,
        "inv-fix-914-rustfmt-other",
        "head-fix-914-rustfmt-other",
        Some(RUSTFMT_DIFF_OTHER_FILE),
    );
    settle_once(&rig, &cfg);
    let after = usage(&rig);
    assert_eq!(after.equivalent_failure_streak, 1);
    assert_ne!(after.equivalent_signature, Some(first_signature));
}

#[test]
fn reprocessing_the_same_bound_verification_evidence_does_not_double_count() {
    let (cfg, rig) = mechanical_failure_rig("ic-914-reprocess", TAP_ONE_FAILURE, 2);
    let first_signature = usage(&rig).equivalent_signature.expect("signature");
    assert_eq!(invariant_violation_decisions(&rig).len(), 1);
    consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);

    for _ in 0..3 {
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue],
        "{e:?}"
    );
    let after = usage(&rig);
    assert_eq!(
        after.equivalent_failure_streak, 1,
        "same evidence reprocessing never double-counts"
    );
    assert_eq!(after.equivalent_signature, Some(first_signature));
    assert_eq!(invariant_violation_decisions(&rig).len(), 1);
    assert!(equivalent_failure_decisions(&rig).is_empty());
}

fn force_waiting_for_mechanical(store: &SqliteStore, execution_id: &ExecutionId) {
    store
        .transact(|tx| {
            let mut e = tx.execution(execution_id)?.expect("execution exists");
            let expected = e.state.clone();
            e.state = ExecutionState::Waiting;
            e.waiting_reason = Some(WaitingReason::Reconciliation);
            e.pause_reason = None;
            e.repair_prerequisites.clear();
            e.next_role = None;
            e.desired_action = None;
            e.paused_since_unix_seconds = None;
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: expected,
            })
        })
        .unwrap();
}

#[test]
fn bound_verification_streak_survives_store_restart_without_recount() {
    let root = tmp_root("ic-914-restart");
    let db = root.join("store.db");
    let items = bound_only_set("verification_argv[1]");
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    cfg.policy.equivalent_failure_limit = 2;
    let spec_argv = vec![
        vec!["cargo".to_string(), "test".to_string()],
        vec!["cargo".to_string(), "clippy".to_string()],
        vec!["cargo".to_string(), "doc".to_string()],
    ];
    let (work_id, execution_id, first_signature) = {
        let store = SqliteStore::open(&db, 1).unwrap();
        let (work_id, execution_id, rid0) = admit_ex_cfg(
            &store,
            "v2-914-restart",
            vec![],
            spec_argv.clone(),
            vec![],
            &cfg,
        );
        let artifact_id = done_writer_with_handoff(
            &store,
            &work_id,
            &execution_id,
            &rid0,
            "base-sha",
            "produced-1",
        );
        seed_bound_failure_on(
            &store,
            "vr-914-restart-1",
            &artifact_id,
            "produced-1",
            TAP_ONE_FAILURE,
        );
        force_waiting_for_mechanical(&store, &execution_id);
        sweep(&store, &cfg, NOW).unwrap();
        let u = store
            .transact(|tx| tx.work_usage(&work_id))
            .unwrap()
            .expect("usage recorded");
        assert_eq!(u.equivalent_failure_streak, 1);
        let signature = u.equivalent_signature.expect("signature recorded");
        (work_id, execution_id, signature)
    };

    // Restart: the streak, signature, and counted-evidence decision are
    // durable; reprocessing the same verification evidence does not
    // increment the streak again.
    let store = SqliteStore::open(&db, 1).unwrap();
    let reopened = store
        .transact(|tx| tx.work_usage(&work_id))
        .unwrap()
        .expect("usage survives restart");
    assert_eq!(reopened.equivalent_failure_streak, 1);
    assert_eq!(reopened.equivalent_signature, Some(first_signature.clone()));
    force_waiting_for_mechanical(&store, &execution_id);
    sweep(&store, &cfg, NOW).unwrap();
    let replayed = store
        .transact(|tx| tx.work_usage(&work_id))
        .unwrap()
        .expect("usage survives replay");
    assert_eq!(
        replayed.equivalent_failure_streak, 1,
        "replayed evidence after restart never double-counts"
    );
    assert_eq!(replayed.equivalent_signature, Some(first_signature.clone()));

    // The next produced revision with the same normalized failure
    // continues the durable streak to the limit after the restart.
    insert_request(
        &store,
        &work_id,
        &execution_id,
        "req-fix-914-restart",
        InvocationRole::Fix,
        serde_json::json!({"required_artifacts": []}),
    );
    let artifact_id = done_writer_named_role_with_handoff(
        &store,
        &work_id,
        &execution_id,
        "inv-fix-914-restart",
        "req-fix-914-restart",
        "base-sha",
        "produced-2",
        InvocationRole::Fix,
    );
    save_v2_request_body(
        &store,
        &work_id,
        &execution_id,
        "req-fix-914-restart",
        "inv-fix-914-restart",
        "base-sha",
    );
    seed_bound_failure_on(
        &store,
        "vr-914-restart-2",
        &artifact_id,
        "produced-2",
        "not ok 99 - a deliberately failing fixture still cleans its owned directory in a child test process\n# fail 1\n",
    );
    force_waiting_for_mechanical(&store, &execution_id);
    for _ in 0..5 {
        sweep(&store, &cfg, NOW).unwrap();
        if execution(&store, &execution_id).state == ExecutionState::Paused {
            break;
        }
    }
    let e = execution(&store, &execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
    let at_limit = store
        .transact(|tx| tx.work_usage(&work_id))
        .unwrap()
        .expect("usage recorded");
    assert_eq!(at_limit.equivalent_failure_streak, 2);
    assert_eq!(at_limit.equivalent_signature, Some(first_signature));
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    assert_eq!(
        decisions
            .iter()
            .filter(|d| d.classification == "equivalent_failure")
            .count(),
        1,
        "{decisions:?}"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn passing_check_does_not_clear_bound_failure_streak_until_required_check_turns_passing() {
    let items = bound_only_set("verification_argv[1]");
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    cfg.policy.equivalent_failure_limit = 2;
    cfg.required_checks = vec!["ci".into(), "sec".into()];
    let rig = assess_rig_full("ic-914-check-reset", ic_argv("[]"), true, &cfg, items);
    seed_bound_failure(
        &rig,
        "vr-914-check-reset",
        &rig.artifact_id,
        &rig.produced,
        TAP_ONE_FAILURE,
    );
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    for _ in 0..20 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Paused {
            break;
        }
    }
    let before = usage(&rig);
    assert_eq!(before.equivalent_failure_streak, 1);
    let signature = before
        .equivalent_signature
        .clone()
        .expect("bound-verification signature recorded");
    assert!(
        workloop_core::failure_signature::is_bound_verification_signature_key(&signature),
        "{signature}"
    );

    let post_check = |check_id: &str, head: CommitRevision, conclusion: CheckConclusion| {
        handle_observation(
            &rig.store,
            &cfg,
            &Observation {
                delivery: None,
                subject_work_id: Some(rig.work_id.clone()),
                subject_execution_id: Some(rig.execution_id.clone()),
                fact: ObservationFact::Check {
                    change: rig.change.clone(),
                    head,
                    check_id: check_id.into(),
                    producer: cfg.host.actors[0].actor.clone(),
                    conclusion,
                },
                observed_unix_seconds: NOW + 5,
            },
            NOW + 5,
        )
        .unwrap();
    };

    // An unrelated passing check on the current head never resets the
    // bound-verification streak.
    post_check("unrelated", rig.head.clone(), CheckConclusion::Success);
    let after_unrelated = usage(&rig);
    assert_eq!(after_unrelated.equivalent_failure_streak, 1);
    assert_eq!(
        after_unrelated.equivalent_signature.as_deref(),
        Some(signature.as_str())
    );

    // A required check success for a stale head never resets it either.
    let stale_head = CommitRevision::new(repo(), "0".repeat(40)).unwrap();
    post_check("ci", stale_head, CheckConclusion::Success);
    let after_stale = usage(&rig);
    assert_eq!(after_stale.equivalent_failure_streak, 1);
    assert_eq!(
        after_stale.equivalent_signature.as_deref(),
        Some(signature.as_str())
    );

    // Even a required check success on the current head does not clear
    // a bound-verification signature.
    post_check("ci", rig.head.clone(), CheckConclusion::Success);
    let after_required = usage(&rig);
    assert_eq!(after_required.equivalent_failure_streak, 1);
    assert_eq!(
        after_required.equivalent_signature.as_deref(),
        Some(signature.as_str())
    );

    // A sibling required check must have a decisive conclusion before
    // the failing set can be evaluated on this head.
    post_check("sec", rig.head.clone(), CheckConclusion::Success);
    let after_sec = usage(&rig);
    assert_eq!(after_sec.equivalent_failure_streak, 1);
    assert_eq!(
        after_sec.equivalent_signature.as_deref(),
        Some(signature.as_str())
    );

    // A required check actually turning from failing resets the
    // required-check streak.
    post_check("ci", rig.head.clone(), CheckConclusion::Failure);
    let after_failure = usage(&rig);
    assert_eq!(after_failure.equivalent_failure_streak, 1);
    assert_eq!(
        after_failure.equivalent_signature.as_deref(),
        Some("checks:ci:failure")
    );
    // A sibling required check passing must not re-record the
    // still-failing set and increment the streak without a new failed
    // validation.
    post_check("sec", rig.head.clone(), CheckConclusion::Success);
    let after_sibling = usage(&rig);
    assert_eq!(
        after_sibling.equivalent_failure_streak, 1,
        "a passing sibling check must not increment the failing set"
    );
    assert_eq!(
        after_sibling.equivalent_signature.as_deref(),
        Some("checks:ci:failure")
    );
    post_check("ci", rig.head.clone(), CheckConclusion::Success);
    let after_turn = usage(&rig);
    assert_eq!(after_turn.equivalent_failure_streak, 0);
    assert!(after_turn.equivalent_signature.is_none());

    // A repeated passing observation that is not turning from failing
    // does not clear a standing required-check streak.
    rig.store
        .transact(|tx| {
            let mut u = tx.work_usage(&rig.work_id)?.unwrap();
            u.equivalent_failure_streak = 1;
            u.equivalent_signature = Some("checks:ci:failure".into());
            tx.apply(&Effect::UpdateWorkUsage { usage: u })
        })
        .unwrap();
    post_check("ci", rig.head.clone(), CheckConclusion::Success);
    let after_repeat = usage(&rig);
    assert_eq!(after_repeat.equivalent_failure_streak, 1);
    assert_eq!(
        after_repeat.equivalent_signature.as_deref(),
        Some("checks:ci:failure")
    );
}

#[test]
fn replayed_bound_evidence_does_not_use_another_paths_limit() {
    let (cfg, rig) = mechanical_failure_rig("ic-914-replay-other-limit", TAP_ONE_FAILURE, 2);
    assert_eq!(usage(&rig).equivalent_failure_streak, 1);
    // Another validation path pushed the shared usage row to its limit.
    rig.store
        .transact(|tx| {
            let mut u = tx.work_usage(&rig.work_id)?.unwrap();
            u.equivalent_failure_streak = 2;
            u.equivalent_signature = Some("checks:ci:failure".into());
            tx.apply(&Effect::UpdateWorkUsage { usage: u })
        })
        .unwrap();
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    settle_once(&rig, &cfg);

    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue],
        "replaying already-counted bound evidence must not claim another path's limit: {e:?}"
    );
    assert!(equivalent_failure_decisions(&rig).is_empty());
    let after = usage(&rig);
    assert_eq!(
        after.equivalent_failure_streak, 2,
        "the other path's streak is left untouched"
    );
    assert_eq!(
        after.equivalent_signature.as_deref(),
        Some("checks:ci:failure")
    );
}

#[test]
fn required_check_reset_ignores_pending_in_between_and_delayed_success() {
    let items = bound_only_set("verification_argv[1]");
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    cfg.policy.equivalent_failure_limit = 2;
    cfg.required_checks = vec!["ci".into()];
    let rig = assess_rig_full("ic-914-check-order", ic_argv("[]"), true, &cfg, items);
    let post = |conclusion: CheckConclusion, at: i64| {
        handle_observation(
            &rig.store,
            &cfg,
            &Observation {
                delivery: None,
                subject_work_id: Some(rig.work_id.clone()),
                subject_execution_id: Some(rig.execution_id.clone()),
                fact: ObservationFact::Check {
                    change: rig.change.clone(),
                    head: rig.head.clone(),
                    check_id: "ci".into(),
                    producer: cfg.host.actors[0].actor.clone(),
                    conclusion,
                },
                observed_unix_seconds: at,
            },
            at,
        )
        .unwrap();
    };

    post(CheckConclusion::Failure, NOW + 10);
    assert_eq!(usage(&rig).equivalent_failure_streak, 1);
    post(CheckConclusion::Pending, NOW + 15);
    assert_eq!(
        usage(&rig).equivalent_failure_streak,
        1,
        "a pending re-run does not erase the failure streak"
    );
    post(CheckConclusion::Success, NOW + 20);
    let after_pending_then_success = usage(&rig);
    assert_eq!(
        after_pending_then_success.equivalent_failure_streak, 0,
        "a success after failure+pending still turns the check passing"
    );
    assert!(after_pending_then_success.equivalent_signature.is_none());

    post(CheckConclusion::Failure, NOW + 30);
    assert_eq!(usage(&rig).equivalent_failure_streak, 1);
    // A delayed delivery of an older Success must not clear the newer
    // failure's streak.
    post(CheckConclusion::Success, NOW + 25);
    let after_delayed_older_success = usage(&rig);
    assert_eq!(
        after_delayed_older_success.equivalent_failure_streak, 1,
        "a delayed older success cannot outrank the newer failure"
    );
    assert_eq!(
        after_delayed_older_success.equivalent_signature.as_deref(),
        Some("checks:ci:failure")
    );
    post(CheckConclusion::Success, NOW + 40);
    assert_eq!(usage(&rig).equivalent_failure_streak, 0);
}

#[test]
fn required_check_failure_counts_only_new_failed_validation() {
    let items = bound_only_set("verification_argv[1]");
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    cfg.policy.equivalent_failure_limit = 2;
    cfg.required_checks = vec!["ci".into(), "sec".into()];
    let rig = assess_rig_full(
        "ic-914-check-failure-dedupe",
        ic_argv("[]"),
        true,
        &cfg,
        items,
    );
    let post_with = |check_id: &str,
                     head: CommitRevision,
                     conclusion: CheckConclusion,
                     actor: &str,
                     at: i64| {
        handle_observation(
            &rig.store,
            &cfg,
            &Observation {
                delivery: None,
                subject_work_id: Some(rig.work_id.clone()),
                subject_execution_id: Some(rig.execution_id.clone()),
                fact: ObservationFact::Check {
                    change: rig.change.clone(),
                    head,
                    check_id: check_id.into(),
                    producer: HostActorRef {
                        host: host(),
                        actor: HostActorId::trusted(actor),
                    },
                    conclusion,
                },
                observed_unix_seconds: at,
            },
            at,
        )
        .unwrap();
    };
    let post = |check_id: &str, head: CommitRevision, conclusion: CheckConclusion, at: i64| {
        post_with(check_id, head, conclusion, "poll", at);
    };

    post("ci", rig.head.clone(), CheckConclusion::Failure, NOW + 10);
    let first = usage(&rig);
    assert_eq!(
        first.equivalent_failure_streak, 1,
        "a never-observed sibling does not suppress a known failing check"
    );
    assert_eq!(
        first.equivalent_signature.as_deref(),
        Some("checks:ci:failure")
    );

    // A duplicate failure conclusion for the same check/head is not a
    // new failed validation, even within the same observed second.
    post("ci", rig.head.clone(), CheckConclusion::Failure, NOW + 12);
    post("ci", rig.head.clone(), CheckConclusion::Failure, NOW + 12);
    let duplicate = usage(&rig);
    assert_eq!(duplicate.equivalent_failure_streak, 1);
    assert_eq!(
        duplicate.equivalent_signature.as_deref(),
        Some("checks:ci:failure")
    );

    // A non-required check failure does not re-record the required set.
    post(
        "probe",
        rig.head.clone(),
        CheckConclusion::Failure,
        NOW + 14,
    );
    assert_eq!(usage(&rig).equivalent_failure_streak, 1);

    // A failure on a stale head is ignored.
    let stale_head = CommitRevision::new(repo(), "0".repeat(40)).unwrap();
    post("ci", stale_head, CheckConclusion::Failure, NOW + 16);
    assert_eq!(usage(&rig).equivalent_failure_streak, 1);

    // A new required-check failure completes the failing set.
    post("sec", rig.head.clone(), CheckConclusion::Failure, NOW + 18);
    let expanded = usage(&rig);
    assert_eq!(expanded.equivalent_failure_streak, 1);
    assert_eq!(
        expanded.equivalent_signature.as_deref(),
        Some("checks-json:[\"ci\",\"sec\"]")
    );
    assert!(equivalent_failure_decisions(&rig).is_empty());

    // Periodic polling re-emits the same failing checks unchanged;
    // those re-reads must not increment the streak.
    post("ci", rig.head.clone(), CheckConclusion::Failure, NOW + 20);
    post("sec", rig.head.clone(), CheckConclusion::Failure, NOW + 22);
    let polled = usage(&rig);
    assert_eq!(
        polled.equivalent_failure_streak, 1,
        "unchanged periodic poll re-reads are not new failed validations"
    );
    assert_eq!(
        polled.equivalent_signature.as_deref(),
        Some("checks-json:[\"ci\",\"sec\"]")
    );

    // A distinct producer's recurring failure is a new validation.
    post_with(
        "ci",
        rig.head.clone(),
        CheckConclusion::Failure,
        "ci-agent-2",
        NOW + 24,
    );
    let recurring = usage(&rig);
    assert_eq!(
        recurring.equivalent_failure_streak, 2,
        "a distinct producer's recurring failure counts toward the limit"
    );
    assert_eq!(
        recurring.equivalent_signature.as_deref(),
        Some("checks-json:[\"ci\",\"sec\"]")
    );
}

#[test]
fn required_check_success_resets_across_earlier_head_failure() {
    let items = bound_only_set("verification_argv[1]");
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    cfg.policy.equivalent_failure_limit = 2;
    cfg.required_checks = vec!["ci".into()];
    let rig = assess_rig_full(
        "ic-914-check-earlier-head",
        ic_argv("[]"),
        true,
        &cfg,
        items,
    );
    let post = |head: CommitRevision, conclusion: CheckConclusion, at: i64| {
        handle_observation(
            &rig.store,
            &cfg,
            &Observation {
                delivery: None,
                subject_work_id: Some(rig.work_id.clone()),
                subject_execution_id: Some(rig.execution_id.clone()),
                fact: ObservationFact::Check {
                    change: rig.change.clone(),
                    head,
                    check_id: "ci".into(),
                    producer: cfg.host.actors[0].actor.clone(),
                    conclusion,
                },
                observed_unix_seconds: at,
            },
            at,
        )
        .unwrap();
    };

    let prior_head = CommitRevision::new(repo(), "0".repeat(40)).unwrap();
    post(prior_head, CheckConclusion::Failure, NOW + 10);
    rig.store
        .transact(|tx| {
            let mut u = tx.work_usage(&rig.work_id)?.unwrap();
            u.equivalent_failure_streak = 1;
            u.equivalent_signature = Some("checks:ci:failure".into());
            tx.apply(&Effect::UpdateWorkUsage { usage: u })
        })
        .unwrap();
    post(rig.head.clone(), CheckConclusion::Success, NOW + 20);
    let after = usage(&rig);
    assert_eq!(
        after.equivalent_failure_streak, 0,
        "a required check passing on the new head resets its earlier-head failure streak"
    );
    assert!(after.equivalent_signature.is_none());
}

#[test]
fn older_bound_pass_does_not_clear_newer_required_check_failure() {
    let items = bound_only_set("verification_argv[1]");
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    cfg.policy.equivalent_failure_limit = 2;
    cfg.required_checks = vec!["ci".into()];
    let rig = assess_rig_full("ic-914-older-bound-pass", ic_argv("[]"), true, &cfg, items);
    // The bound verification passes first; the mechanical assessment is
    // minted lazily on the next sweep.
    seed_bound_result_on(
        &rig.store,
        "vr-914-older-pass",
        &rig.artifact_id,
        &rig.produced,
        VerificationOutcome::Pass,
        "test result: ok. 1 passed; 0 failed\n",
    );
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    handle_observation(
        &rig.store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: Some(rig.execution_id.clone()),
            fact: ObservationFact::Check {
                change: rig.change.clone(),
                head: rig.head.clone(),
                check_id: "ci".into(),
                producer: cfg.host.actors[0].actor.clone(),
                conclusion: CheckConclusion::Failure,
            },
            observed_unix_seconds: NOW + 5,
        },
        NOW + 5,
    )
    .unwrap();
    assert_eq!(usage(&rig).equivalent_failure_streak, 1);
    for _ in 0..20 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if matches!(
            execution(&rig.store, &rig.execution_id).state,
            ExecutionState::Paused | ExecutionState::Succeeded
        ) {
            break;
        }
    }
    let assessments = assessment_facts(&rig.store, &rig.work_id);
    assert!(
        assessments.iter().any(|(complete, items)| {
            *complete
                && items.iter().any(|(id, verdict)| {
                    id == "tests-pass" && *verdict == AssessmentVerdict::Positive
                })
        }),
        "the bound pass minted its all-positive assessment: {assessments:?}"
    );
    let after = usage(&rig);
    assert_eq!(
        after.equivalent_failure_streak, 1,
        "the lazily minted older bound pass must not clear the newer required-check failure streak"
    );
    assert_eq!(
        after.equivalent_signature.as_deref(),
        Some("checks:ci:failure")
    );
}

#[test]
fn legacy_plus_check_key_resets_on_matching_success() {
    let items = bound_only_set("verification_argv[1]");
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    cfg.policy.equivalent_failure_limit = 2;
    cfg.required_checks = vec!["a+b".into()];
    let rig = assess_rig_full("ic-914-legacy-plus", ic_argv("[]"), true, &cfg, items);
    let post = |head: CommitRevision, conclusion: CheckConclusion, at: i64| {
        handle_observation(
            &rig.store,
            &cfg,
            &Observation {
                delivery: None,
                subject_work_id: Some(rig.work_id.clone()),
                subject_execution_id: Some(rig.execution_id.clone()),
                fact: ObservationFact::Check {
                    change: rig.change.clone(),
                    head,
                    check_id: "a+b".into(),
                    producer: cfg.host.actors[0].actor.clone(),
                    conclusion,
                },
                observed_unix_seconds: at,
            },
            at,
        )
        .unwrap();
    };
    let prior_head = CommitRevision::new(repo(), "0".repeat(40)).unwrap();
    post(prior_head, CheckConclusion::Failure, NOW + 10);
    rig.store
        .transact(|tx| {
            let mut u = tx.work_usage(&rig.work_id)?.unwrap();
            u.equivalent_failure_streak = 1;
            u.equivalent_signature = Some("checks:a+b:failure".into());
            tx.apply(&Effect::UpdateWorkUsage { usage: u })
        })
        .unwrap();
    post(rig.head.clone(), CheckConclusion::Success, NOW + 20);
    let after = usage(&rig);
    assert_eq!(after.equivalent_failure_streak, 0);
    assert!(after.equivalent_signature.is_none());
}

#[test]
fn overflow_required_check_reset_uses_exact_membership() {
    let names: Vec<String> = (0..18).map(|i| format!("check-{i:02}")).collect();
    let items = bound_only_set("verification_argv[1]");
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    cfg.policy.equivalent_failure_limit = 2;
    cfg.required_checks = names.clone();
    let rig = assess_rig_full(
        "ic-914-overflow-membership",
        ic_argv("[]"),
        true,
        &cfg,
        items,
    );
    let post = |check_id: &str, head: CommitRevision, conclusion: CheckConclusion, at: i64| {
        handle_observation(
            &rig.store,
            &cfg,
            &Observation {
                delivery: None,
                subject_work_id: Some(rig.work_id.clone()),
                subject_execution_id: Some(rig.execution_id.clone()),
                fact: ObservationFact::Check {
                    change: rig.change.clone(),
                    head,
                    check_id: check_id.into(),
                    producer: cfg.host.actors[0].actor.clone(),
                    conclusion,
                },
                observed_unix_seconds: at,
            },
            at,
        )
        .unwrap();
    };
    post(
        "check-17",
        rig.head.clone(),
        CheckConclusion::Success,
        NOW + 8,
    );
    for (index, name) in names[..17].iter().enumerate() {
        post(
            name,
            rig.head.clone(),
            CheckConclusion::Failure,
            NOW + 10 + index as i64,
        );
    }
    let overflow = usage(&rig);
    assert_eq!(overflow.equivalent_failure_streak, 1);
    let overflow_signature = overflow
        .equivalent_signature
        .clone()
        .expect("overflow signature recorded");
    assert!(
        overflow_signature.contains("!overflow:identities:"),
        "{overflow_signature}"
    );

    post(
        "check-17",
        rig.head.clone(),
        CheckConclusion::Success,
        NOW + 100,
    );
    let after_outside = usage(&rig);
    assert_eq!(
        after_outside.equivalent_failure_streak, 1,
        "a check outside the overflowed failing set does not reset the streak"
    );
    assert_eq!(
        after_outside.equivalent_signature.as_deref(),
        Some(overflow_signature.as_str())
    );

    // An intervening Pending re-run does not erase the overflowed
    // failing set from membership reconstruction.
    post(
        "check-00",
        rig.head.clone(),
        CheckConclusion::Pending,
        NOW + 105,
    );
    post(
        "check-00",
        rig.head.clone(),
        CheckConclusion::Success,
        NOW + 110,
    );
    let after_member = usage(&rig);
    assert_eq!(
        after_member.equivalent_failure_streak, 0,
        "a check inside the overflowed failing set resets the streak"
    );
    assert!(after_member.equivalent_signature.is_none());
}

#[test]
fn replaying_unknown_bound_evidence_preserves_a_newer_streak() {
    let (cfg, rig) = mechanical_failure_rig("ic-914-unknown-replay-newer", TAP_ONE_FAILURE, 2);
    consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
    add_fix_revision(
        &rig,
        &cfg,
        "inv-fix-914-unknown-replay",
        "head-fix-914-unknown-replay",
        Some(TAP_SUMMARY_ONLY),
    );
    settle_once(&rig, &cfg);
    assert_eq!(usage(&rig).equivalent_failure_streak, 0);

    // A newer validation path records its own streak after the unknown
    // evidence was already observed.
    rig.store
        .transact(|tx| {
            let mut u = tx.work_usage(&rig.work_id)?.unwrap();
            u.equivalent_failure_streak = 1;
            u.equivalent_signature = Some("checks:ci:failure".into());
            tx.apply(&Effect::UpdateWorkUsage { usage: u })
        })
        .unwrap();
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    settle_once(&rig, &cfg);
    let after = usage(&rig);
    assert_eq!(
        after.equivalent_failure_streak, 1,
        "replaying unknown evidence must not clear a newer streak"
    );
    assert_eq!(
        after.equivalent_signature.as_deref(),
        Some("checks:ci:failure")
    );
}

#[test]
fn multi_check_failures_accumulate_across_fix_revisions() {
    let items = bound_only_set("verification_argv[1]");
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    cfg.policy.equivalent_failure_limit = 2;
    cfg.required_checks = vec!["ci".into(), "sec".into()];
    let rig = assess_rig_full("ic-914-multi-revision", ic_argv("[]"), true, &cfg, items);
    let post = |check_id: &str, head: CommitRevision, conclusion: CheckConclusion, at: i64| {
        handle_observation(
            &rig.store,
            &cfg,
            &Observation {
                delivery: None,
                subject_work_id: Some(rig.work_id.clone()),
                subject_execution_id: Some(rig.execution_id.clone()),
                fact: ObservationFact::Check {
                    change: rig.change.clone(),
                    head,
                    check_id: check_id.into(),
                    producer: cfg.host.actors[0].actor.clone(),
                    conclusion,
                },
                observed_unix_seconds: at,
            },
            at,
        )
        .unwrap();
    };
    post("ci", rig.head.clone(), CheckConclusion::Failure, NOW + 10);
    post("sec", rig.head.clone(), CheckConclusion::Failure, NOW + 12);
    let first = usage(&rig);
    assert_eq!(first.equivalent_failure_streak, 1);
    assert_eq!(
        first.equivalent_signature.as_deref(),
        Some("checks-json:[\"ci\",\"sec\"]")
    );

    let fix_head = CommitRevision::new(repo(), "1".repeat(40)).unwrap();
    handle_observation(
        &rig.store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: Some(rig.execution_id.clone()),
            fact: ObservationFact::ChangeHead {
                change: rig.change.clone(),
                head: fix_head.clone(),
            },
            observed_unix_seconds: NOW + 20,
        },
        NOW + 20,
    )
    .unwrap();
    post("ci", fix_head.clone(), CheckConclusion::Failure, NOW + 30);
    let mid = usage(&rig);
    assert_eq!(
        mid.equivalent_failure_streak, 1,
        "a partial fix-revision set waits for the sibling check to conclude"
    );
    assert_eq!(
        mid.equivalent_signature.as_deref(),
        Some("checks-json:[\"ci\",\"sec\"]")
    );
    post("sec", fix_head, CheckConclusion::Failure, NOW + 32);
    let end = usage(&rig);
    assert_eq!(
        end.equivalent_failure_streak, 2,
        "the completed identical set on the fix revision continues the streak"
    );
    assert_eq!(
        end.equivalent_signature.as_deref(),
        Some("checks-json:[\"ci\",\"sec\"]")
    );
}

#[test]
fn bound_failure_recorded_after_check_observation_still_counts() {
    let items = bound_only_set("verification_argv[1]");
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    cfg.policy.equivalent_failure_limit = 2;
    cfg.required_checks = vec!["ci".into()];
    let rig = assess_rig_full("ic-914-bound-after-check", ic_argv("[]"), true, &cfg, items);
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    handle_observation(
        &rig.store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: Some(rig.execution_id.clone()),
            fact: ObservationFact::Check {
                change: rig.change.clone(),
                head: rig.head.clone(),
                check_id: "ci".into(),
                producer: cfg.host.actors[0].actor.clone(),
                conclusion: CheckConclusion::Failure,
            },
            observed_unix_seconds: NOW + 5,
        },
        NOW + 5,
    )
    .unwrap();
    assert_eq!(
        usage(&rig).equivalent_signature.as_deref(),
        Some("checks:ci:failure")
    );

    // The bound failure evidence is recorded after the check observation;
    // a later settle must count it rather than treating the old check
    // observation as newer.
    seed_bound_failure(
        &rig,
        "vr-bound-after-check",
        &rig.artifact_id,
        &rig.produced,
        TAP_ONE_FAILURE,
    );
    for _ in 0..20 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Paused {
            break;
        }
    }
    let after = usage(&rig);
    assert!(
        after
            .equivalent_signature
            .as_deref()
            .is_some_and(workloop_core::failure_signature::is_bound_verification_signature_key),
        "the newer bound failure evidence is counted: {:?}",
        after.equivalent_signature
    );
    assert_eq!(after.equivalent_failure_streak, 1);
}

#[test]
fn older_bound_failure_deferred_at_check_ingest_is_not_counted_on_later_sweep() {
    let items = bound_only_set("verification_argv[1]");
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    cfg.policy.equivalent_failure_limit = 2;
    cfg.required_checks = vec!["ci".into()];
    let rig = assess_rig_full("ic-914-older-bound-defer", ic_argv("[]"), true, &cfg, items);
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    seed_bound_failure(
        &rig,
        "vr-older-bound-defer",
        &rig.artifact_id,
        &rig.produced,
        TAP_ONE_FAILURE,
    );
    handle_observation(
        &rig.store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: Some(rig.execution_id.clone()),
            fact: ObservationFact::Check {
                change: rig.change.clone(),
                head: rig.head.clone(),
                check_id: "ci".into(),
                producer: cfg.host.actors[0].actor.clone(),
                conclusion: CheckConclusion::Failure,
            },
            observed_unix_seconds: NOW + 5,
        },
        NOW + 5,
    )
    .unwrap();
    for _ in 0..10 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    let after = usage(&rig);
    assert_eq!(
        after.equivalent_signature.as_deref(),
        Some("checks:ci:failure"),
        "older bound evidence deferred at check ingest stays deferred on later sweeps"
    );
    assert_eq!(after.equivalent_failure_streak, 1);
    let decisions = invariant_violation_decisions(&rig);
    assert_eq!(
        decisions.len(),
        1,
        "the deferred evidence keeps exactly one durable decision: {decisions:?}"
    );
    assert!(
        decisions[0]
            .detail
            .contains("[equivalent-failure-observation-deferred-v1]"),
        "the single decision records the deferred state: {decisions:?}"
    );
}

#[test]
fn legacy_required_checks_keys_migrate_and_continue_streak() {
    let items = bound_only_set("verification_argv[1]");
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    cfg.policy.equivalent_failure_limit = 3;
    cfg.required_checks = vec!["ci".into(), "lint".into()];
    let rig = assess_rig_full("ic-914-legacy-multi", ic_argv("[]"), true, &cfg, items);
    let post = |check_id: &str, actor: &str, at: i64| {
        handle_observation(
            &rig.store,
            &cfg,
            &Observation {
                delivery: None,
                subject_work_id: Some(rig.work_id.clone()),
                subject_execution_id: Some(rig.execution_id.clone()),
                fact: ObservationFact::Check {
                    change: rig.change.clone(),
                    head: rig.head.clone(),
                    check_id: check_id.into(),
                    producer: HostActorRef {
                        host: host(),
                        actor: HostActorId::trusted(actor),
                    },
                    conclusion: CheckConclusion::Failure,
                },
                observed_unix_seconds: at,
            },
            at,
        )
        .unwrap();
    };
    post("ci", "ci-agent", NOW + 10);
    post("lint", "lint-agent", NOW + 12);
    rig.store
        .transact(|tx| {
            let mut u = tx.work_usage(&rig.work_id)?.unwrap();
            u.equivalent_failure_streak = 1;
            u.equivalent_signature = Some("checks:ci+lint:failure".into());
            tx.apply(&Effect::UpdateWorkUsage { usage: u })
        })
        .unwrap();
    post("ci", "ci-agent-2", NOW + 20);
    let after = usage(&rig);
    assert_eq!(after.equivalent_failure_streak, 2);
    assert_eq!(
        after.equivalent_signature.as_deref(),
        Some("checks-json:[\"ci\",\"lint\"]")
    );
    // A duplicate re-read on a legacy row migrates the key without
    // incrementing the streak.
    rig.store
        .transact(|tx| {
            let mut u = tx.work_usage(&rig.work_id)?.unwrap();
            u.equivalent_failure_streak = 2;
            u.equivalent_signature = Some("checks:ci+lint:failure".into());
            tx.apply(&Effect::UpdateWorkUsage { usage: u })
        })
        .unwrap();
    post("ci", "ci-agent-2", NOW + 22);
    let after_dup = usage(&rig);
    assert_eq!(after_dup.equivalent_failure_streak, 2);
    assert_eq!(
        after_dup.equivalent_signature.as_deref(),
        Some("checks-json:[\"ci\",\"lint\"]")
    );
}

#[test]
fn legacy_single_plus_key_migrates_and_continues_streak() {
    let items = bound_only_set("verification_argv[1]");
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    cfg.policy.equivalent_failure_limit = 3;
    cfg.required_checks = vec!["a+b".into()];
    let rig = assess_rig_full(
        "ic-914-legacy-plus-migrate",
        ic_argv("[]"),
        true,
        &cfg,
        items,
    );
    let post = |actor: &str, at: i64| {
        handle_observation(
            &rig.store,
            &cfg,
            &Observation {
                delivery: None,
                subject_work_id: Some(rig.work_id.clone()),
                subject_execution_id: Some(rig.execution_id.clone()),
                fact: ObservationFact::Check {
                    change: rig.change.clone(),
                    head: rig.head.clone(),
                    check_id: "a+b".into(),
                    producer: HostActorRef {
                        host: host(),
                        actor: HostActorId::trusted(actor),
                    },
                    conclusion: CheckConclusion::Failure,
                },
                observed_unix_seconds: at,
            },
            at,
        )
        .unwrap();
    };
    post("agent-1", NOW + 10);
    rig.store
        .transact(|tx| {
            let mut u = tx.work_usage(&rig.work_id)?.unwrap();
            u.equivalent_failure_streak = 1;
            u.equivalent_signature = Some("checks:a+b:failure".into());
            tx.apply(&Effect::UpdateWorkUsage { usage: u })
        })
        .unwrap();
    post("agent-2", NOW + 20);
    let after = usage(&rig);
    assert_eq!(after.equivalent_failure_streak, 2);
    assert_eq!(
        after.equivalent_signature.as_deref(),
        Some("checks-json:[\"a+b\"]")
    );
}

#[test]
fn ambiguous_legacy_required_checks_key_does_not_migrate() {
    let items = bound_only_set("verification_argv[1]");
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    cfg.policy.equivalent_failure_limit = 3;
    cfg.required_checks = vec!["a+b".into(), "c".into(), "a".into(), "b+c".into()];
    let rig = assess_rig_full("ic-914-legacy-ambiguous", ic_argv("[]"), true, &cfg, items);
    let post = |check_id: &str, actor: &str, conclusion: CheckConclusion, at: i64| {
        handle_observation(
            &rig.store,
            &cfg,
            &Observation {
                delivery: None,
                subject_work_id: Some(rig.work_id.clone()),
                subject_execution_id: Some(rig.execution_id.clone()),
                fact: ObservationFact::Check {
                    change: rig.change.clone(),
                    head: rig.head.clone(),
                    check_id: check_id.into(),
                    producer: HostActorRef {
                        host: host(),
                        actor: HostActorId::trusted(actor),
                    },
                    conclusion,
                },
                observed_unix_seconds: at,
            },
            at,
        )
        .unwrap();
    };
    post("a+b", "ab-agent", CheckConclusion::Success, NOW + 8);
    post("c", "c-agent", CheckConclusion::Success, NOW + 9);
    post("a", "a-agent", CheckConclusion::Failure, NOW + 10);
    post("b+c", "bc-agent", CheckConclusion::Failure, NOW + 12);
    rig.store
        .transact(|tx| {
            let mut u = tx.work_usage(&rig.work_id)?.unwrap();
            u.equivalent_failure_streak = 1;
            u.equivalent_signature = Some("checks:a+b+c:failure".into());
            tx.apply(&Effect::UpdateWorkUsage { usage: u })
        })
        .unwrap();
    post("a", "a-agent-2", CheckConclusion::Failure, NOW + 20);
    let after = usage(&rig);
    assert_eq!(
        after.equivalent_failure_streak, 1,
        "ambiguous legacy key must not continue a different failing set's streak"
    );
    assert_eq!(
        after.equivalent_signature.as_deref(),
        Some("checks-json:[\"a\",\"b+c\"]")
    );
}

#[test]
fn non_required_and_stale_check_failures_do_not_persist_bound_deferral() {
    let items = bound_only_set("verification_argv[1]");
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    cfg.policy.equivalent_failure_limit = 2;
    cfg.required_checks = vec!["ci".into()];
    let rig = assess_rig_full("ic-914-deferral-guards", ic_argv("[]"), true, &cfg, items);
    seed_bound_failure(
        &rig,
        "vr-deferral-guards",
        &rig.artifact_id,
        &rig.produced,
        TAP_ONE_FAILURE,
    );
    rig.store
        .transact(|tx| {
            let mut e = tx.execution(&rig.execution_id)?.unwrap();
            let expected = e.state.clone();
            e.state = ExecutionState::Paused;
            e.waiting_reason = None;
            e.pause_reason = None;
            e.repair_prerequisites.clear();
            e.next_role = None;
            e.desired_action = None;
            e.paused_since_unix_seconds = None;
            let mut u = tx.work_usage(&rig.work_id)?.unwrap();
            u.equivalent_failure_streak = 1;
            u.equivalent_signature = Some("checks:ci:failure".into());
            tx.apply(&Effect::UpdateWorkUsage { usage: u })?;
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: expected,
            })
        })
        .unwrap();
    let post = |check_id: &str, head: CommitRevision, at: i64| {
        handle_observation(
            &rig.store,
            &cfg,
            &Observation {
                delivery: None,
                subject_work_id: Some(rig.work_id.clone()),
                subject_execution_id: Some(rig.execution_id.clone()),
                fact: ObservationFact::Check {
                    change: rig.change.clone(),
                    head,
                    check_id: check_id.into(),
                    producer: cfg.host.actors[0].actor.clone(),
                    conclusion: CheckConclusion::Failure,
                },
                observed_unix_seconds: at,
            },
            at,
        )
        .unwrap();
    };
    post("probe", rig.head.clone(), NOW + 10);
    let stale_head = CommitRevision::new(repo(), "0".repeat(40)).unwrap();
    post("ci", stale_head, NOW + 12);
    let decisions = invariant_violation_decisions(&rig);
    assert!(
        decisions.is_empty(),
        "stale/non-required checks must not persist deferred decisions: {decisions:?}"
    );
}

fn two_check_required_rig(tag: &str) -> (WorkloopConfig, AssessRig) {
    let items = bound_only_set("verification_argv[1]");
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    cfg.policy.equivalent_failure_limit = 2;
    cfg.required_checks = vec!["ci".into(), "sec".into()];
    let rig = assess_rig_full(tag, ic_argv("[]"), true, &cfg, items);
    (cfg, rig)
}

#[test]
fn new_head_first_failing_check_does_not_inherit_prior_head_sibling_membership() {
    for (order, tag) in [
        ("ci_then_sec_pass", "ic-914-order-a"),
        ("sec_pass_then_ci", "ic-914-order-b"),
    ] {
        let (cfg, rig) = two_check_required_rig(tag);
        let post = |check_id: &str, head: CommitRevision, conclusion: CheckConclusion, at: i64| {
            handle_observation(
                &rig.store,
                &cfg,
                &Observation {
                    delivery: None,
                    subject_work_id: Some(rig.work_id.clone()),
                    subject_execution_id: Some(rig.execution_id.clone()),
                    fact: ObservationFact::Check {
                        change: rig.change.clone(),
                        head,
                        check_id: check_id.into(),
                        producer: cfg.host.actors[0].actor.clone(),
                        conclusion,
                    },
                    observed_unix_seconds: at,
                },
                at,
            )
            .unwrap();
        };
        post("ci", rig.head.clone(), CheckConclusion::Failure, NOW + 10);
        post("sec", rig.head.clone(), CheckConclusion::Failure, NOW + 12);
        let first = usage(&rig);
        assert_eq!(first.equivalent_failure_streak, 1);
        assert_eq!(
            first.equivalent_signature.as_deref(),
            Some("checks-json:[\"ci\",\"sec\"]")
        );
        let fix_head = CommitRevision::new(repo(), "1".repeat(40)).unwrap();
        handle_observation(
            &rig.store,
            &cfg,
            &Observation {
                delivery: None,
                subject_work_id: Some(rig.work_id.clone()),
                subject_execution_id: Some(rig.execution_id.clone()),
                fact: ObservationFact::ChangeHead {
                    change: rig.change.clone(),
                    head: fix_head.clone(),
                },
                observed_unix_seconds: NOW + 20,
            },
            NOW + 20,
        )
        .unwrap();
        if order == "ci_then_sec_pass" {
            post("ci", fix_head.clone(), CheckConclusion::Failure, NOW + 30);
            post("sec", fix_head, CheckConclusion::Success, NOW + 32);
        } else {
            post("sec", fix_head.clone(), CheckConclusion::Success, NOW + 30);
            post("ci", fix_head, CheckConclusion::Failure, NOW + 32);
        }
        let after = usage(&rig);
        assert_eq!(
            after.equivalent_failure_streak, 1,
            "order {order}: sibling pass must not inherit prior-head membership: {:?}",
            after.equivalent_signature
        );
        assert_eq!(
            after.equivalent_signature.as_deref(),
            Some("checks:ci:failure")
        );
        assert!(
            equivalent_failure_decisions(&rig).is_empty(),
            "order {order}: no premature equivalent_failure hold"
        );
    }
}

#[test]
fn older_unknown_bound_evidence_does_not_reset_newer_required_check_streak() {
    let items = bound_only_set("verification_argv[1]");
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    cfg.policy.equivalent_failure_limit = 2;
    cfg.required_checks = vec!["ci".into()];
    let rig = assess_rig_full("ic-914-older-unknown", ic_argv("[]"), true, &cfg, items);
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    seed_bound_failure(
        &rig,
        "vr-older-unknown",
        &rig.artifact_id,
        &rig.produced,
        TAP_SUMMARY_ONLY,
    );
    let post = |actor: &str, at: i64| {
        handle_observation(
            &rig.store,
            &cfg,
            &Observation {
                delivery: None,
                subject_work_id: Some(rig.work_id.clone()),
                subject_execution_id: Some(rig.execution_id.clone()),
                fact: ObservationFact::Check {
                    change: rig.change.clone(),
                    head: rig.head.clone(),
                    check_id: "ci".into(),
                    producer: HostActorRef {
                        host: host(),
                        actor: HostActorId::trusted(actor),
                    },
                    conclusion: CheckConclusion::Failure,
                },
                observed_unix_seconds: at,
            },
            at,
        )
        .unwrap();
    };
    post("ci-agent", NOW + 5);
    let after = usage(&rig);
    assert_eq!(
        after.equivalent_signature.as_deref(),
        Some("checks:ci:failure"),
        "older unknown bound evidence must not erase newer required streak"
    );
    assert_eq!(after.equivalent_failure_streak, 1);
    let deferred = invariant_violation_decisions(&rig);
    assert!(
        deferred
            .iter()
            .all(|d| !d.detail.contains("failure identity is unknown")),
        "older unknown bound evidence must not replace check repair continuation with unknown hold"
    );
    assert!(
        deferred.iter().any(|d| d
            .detail
            .contains("[equivalent-failure-observation-unknown-deferred-v1]")),
        "older unknown bound evidence persists an unknown-deferred marker: {deferred:?}"
    );
    assert!(
        deferred.iter().all(|d| !d
            .detail
            .contains("[equivalent-failure-observation-counted-v1]")),
        "unknown-deferred evidence is never marked counted: {deferred:?}"
    );
    for _ in 0..5 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    let after_sweeps = usage(&rig);
    assert_eq!(
        after_sweeps.equivalent_signature.as_deref(),
        Some("checks:ci:failure"),
        "subsequent sweeps keep the newer required streak"
    );
    assert_eq!(after_sweeps.equivalent_failure_streak, 1);
    assert_eq!(
        invariant_violation_decisions(&rig).len(),
        deferred.len(),
        "sweeps do not duplicate the unknown-deferred decision"
    );
    post("ci-agent-2", NOW + 10);
    let later = usage(&rig);
    assert_eq!(later.equivalent_failure_streak, 2);
    assert_eq!(
        later.equivalent_signature.as_deref(),
        Some("checks:ci:failure")
    );
    assert_eq!(equivalent_failure_decisions(&rig).len(), 1);
}

#[test]
fn required_check_pending_sibling_does_not_block_known_failure_accounting() {
    let (cfg, rig) = two_check_required_rig("ic-914-pending-sibling");
    let post = |check_id: &str, conclusion: CheckConclusion, actor: &str, at: i64| {
        handle_observation(
            &rig.store,
            &cfg,
            &Observation {
                delivery: None,
                subject_work_id: Some(rig.work_id.clone()),
                subject_execution_id: Some(rig.execution_id.clone()),
                fact: ObservationFact::Check {
                    change: rig.change.clone(),
                    head: rig.head.clone(),
                    check_id: check_id.into(),
                    producer: HostActorRef {
                        host: host(),
                        actor: HostActorId::trusted(actor),
                    },
                    conclusion,
                },
                observed_unix_seconds: at,
            },
            at,
        )
        .unwrap();
    };
    post("sec", CheckConclusion::Pending, "sec-agent", NOW + 5);
    post("ci", CheckConclusion::Failure, "ci-agent", NOW + 10);
    let after = usage(&rig);
    assert_eq!(
        after.equivalent_failure_streak, 1,
        "a pending sibling must not suppress a known failing check"
    );
    assert_eq!(
        after.equivalent_signature.as_deref(),
        Some("checks:ci:failure")
    );
    post("ci", CheckConclusion::Failure, "ci-agent-2", NOW + 20);
    let limited = usage(&rig);
    assert_eq!(limited.equivalent_failure_streak, 2);
    assert_eq!(equivalent_failure_decisions(&rig).len(), 1);
}

#[test]
fn older_unknown_bound_evidence_survives_store_restart_without_overwrite() {
    let root = tmp_root("ic-914-unknown-restart");
    let db = root.join("store.db");
    let items = bound_only_set("verification_argv[1]");
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    cfg.policy.equivalent_failure_limit = 2;
    cfg.required_checks = vec!["ci".into()];
    let spec_argv = vec![
        vec!["cargo".to_string(), "test".to_string()],
        vec!["cargo".to_string(), "clippy".to_string()],
        vec!["cargo".to_string(), "doc".to_string()],
    ];
    let change = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-unknown-restart"),
        display_number: Some(1),
    };
    let head = CommitRevision::new(repo(), "produced-unknown-restart").unwrap();
    let (work_id, execution_id) = {
        let store = SqliteStore::open(&db, 1).unwrap();
        let (work_id, execution_id, rid0) = admit_ex_cfg(
            &store,
            "v2-914-unknown-restart",
            vec![],
            spec_argv,
            vec![],
            &cfg,
        );
        let artifact_id = done_writer_with_handoff(
            &store,
            &work_id,
            &execution_id,
            &rid0,
            "base-sha",
            "produced-unknown-restart",
        );
        open_change_target(&store, &work_id, &change, &head, "main");
        seed_bound_failure_on(
            &store,
            "vr-unknown-restart",
            &artifact_id,
            "produced-unknown-restart",
            TAP_SUMMARY_ONLY,
        );
        force_waiting_for_mechanical(&store, &execution_id);
        handle_observation(
            &store,
            &cfg,
            &Observation {
                delivery: None,
                subject_work_id: Some(work_id.clone()),
                subject_execution_id: Some(execution_id.clone()),
                fact: ObservationFact::Check {
                    change: change.clone(),
                    head: head.clone(),
                    check_id: "ci".into(),
                    producer: cfg.host.actors[0].actor.clone(),
                    conclusion: CheckConclusion::Failure,
                },
                observed_unix_seconds: NOW + 5,
            },
            NOW + 5,
        )
        .unwrap();
        let u = store
            .transact(|tx| tx.work_usage(&work_id))
            .unwrap()
            .expect("usage recorded");
        assert_eq!(u.equivalent_signature.as_deref(), Some("checks:ci:failure"));
        assert_eq!(u.equivalent_failure_streak, 1);
        (work_id, execution_id)
    };

    let store = SqliteStore::open(&db, 1).unwrap();
    force_waiting_for_mechanical(&store, &execution_id);
    for _ in 0..5 {
        sweep(&store, &cfg, NOW + 10).unwrap();
    }
    let reopened = store
        .transact(|tx| tx.work_usage(&work_id))
        .unwrap()
        .expect("usage survives restart");
    assert_eq!(
        reopened.equivalent_signature.as_deref(),
        Some("checks:ci:failure"),
        "restart/sweep preserves the newer required-check streak"
    );
    assert_eq!(reopened.equivalent_failure_streak, 1);
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    let unknown_deferred: Vec<_> = decisions
        .iter()
        .filter(|d| {
            d.detail
                .contains("[equivalent-failure-observation-unknown-deferred-v1]")
        })
        .collect();
    assert_eq!(
        unknown_deferred.len(),
        1,
        "exactly one durable unknown-deferred decision survives restart: {decisions:?}"
    );
    assert!(
        decisions.iter().all(|d| !d
            .detail
            .contains("[equivalent-failure-observation-counted-v1]")),
        "unknown evidence is never marked counted"
    );
    let _ = std::fs::remove_dir_all(&root);
}
