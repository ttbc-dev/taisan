use super::*;

/// Seed a newer Execution (higher ordinal) with a completed Coding writer
/// and acknowledged v2 handoff for `produced`. Returns the artifact id so
/// callers can record verification evidence for it.
fn seed_newer_coding_execution(rig: &AssessRig, tag: &str, produced: &str) -> String {
    let mut newer = execution(&rig.store, &rig.execution_id);
    newer.id = ExecutionId(format!("exec-{tag}"));
    newer.ordinal += 1;
    newer.state = ExecutionState::Succeeded;
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertExecution {
                execution: newer.clone(),
            })
        })
        .unwrap();
    let request_id = format!("req-{tag}");
    let invocation_id = format!("inv-{tag}");
    insert_request(
        &rig.store,
        &rig.work_id,
        &newer.id,
        &request_id,
        InvocationRole::Coding,
        serde_json::json!({"required_artifacts": []}),
    );
    let artifact_id = done_writer_named_with_handoff(
        &rig.store,
        &rig.work_id,
        &newer.id,
        &invocation_id,
        &request_id,
        &rig.base,
        produced,
    );
    save_v2_request_body(
        &rig.store,
        &rig.work_id,
        &newer.id,
        &request_id,
        &invocation_id,
        &rig.base,
    );
    artifact_id
}

/// #915 / w-209-w-210: after the mechanical negative assessment
/// authorized its #713 automatic requeue, a preempted requeue and a
/// newer produced Fix artifact awaiting verification must hold the
/// lane on that verification — never re-pause the operator on the old
/// head's mechanical assessment with "invariant assessment recorded a
/// violation", and never append a duplicate invariant_violation
/// decision.
#[test]
fn a_mechanical_negative_waits_for_newer_produced_verification_instead_of_pausing_the_operator() {
    let (cfg, rig) = mechanical_negative_rig("ic-915-stale-mech", false);
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue],
        "the mechanical negative authorized the #713 requeue: {e:?}"
    );
    let first = invariant_violation_decisions(&rig);
    assert_eq!(first.len(), 1, "{first:?}");
    assert_eq!(
        first[0].prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue]
    );

    // The authorized requeue fires, then the admission path preempts it
    // into another hold: the lane re-opens waiting with a newer produced
    // v2 Fix handoff whose verification has not landed.
    let scan = consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
    assert_eq!(scan.requeued, 1, "{scan:?}");
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    let fix_produced = "head-fix-915".to_string();
    pending_v2_fix_produced(&rig, "inv-fix-915", &fix_produced);

    for _ in 0..3 {
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Waiting,
        "the pending verification holds the lane; a stale mechanical \
         assessment must not park it for an operator decision: {e:?}"
    );
    let decisions = invariant_violation_decisions(&rig);
    assert_eq!(
        decisions.len(),
        1,
        "the repeated passes record no duplicate invariant_violation \
         decision: {decisions:?}"
    );
    assert_eq!(
        decisions[0].prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue],
        "the one recorded decision keeps the automatic-repair \
         prerequisite: {decisions:?}"
    );
    assert!(
        decisions
            .iter()
            .all(|d| d.detail != "invariant assessment recorded a violation"),
        "the mechanical assessment never raises the semantic operator hold: {decisions:?}"
    );
    assert_ne!(
        e.pause_reason.as_deref(),
        Some("invariant assessment recorded a violation"),
        "{e:?}"
    );
}

/// #915 acceptance 2: a negative assessment bound to a superseded
/// produced revision never pauses the lane. The lane binds reads to the
/// newest produced artifact, so the old head's negative assessment is
/// history while the newer produced revision awaits judgment.
#[test]
fn a_negative_assessment_on_a_superseded_produced_revision_never_pauses_the_lane() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full("ic-915-stale-sem", ic_argv("[]"), true, &cfg, items);
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    pending_v2_fix_produced(&rig, "inv-fix-915-sem", "head-fix-915-sem");
    // The superseded head's semantic negative assessment stays durable
    // history, bound to the old target the newer produced revision moved past.
    let old_target = workloop_core::identity::DiffTarget {
        change: rig.change.clone(),
        head: rig.head.clone(),
        base: None,
        target_revision: Some(fixture_target_revision()),
    };
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(rig.work_id.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::Assessment {
                        invocation_id: None,
                        target: old_target,
                        set_digest: "invariants-1".into(),
                        complete: false,
                        items: vec![AssessmentItem {
                            id: "no-todo".into(),
                            verdict: AssessmentVerdict::Negative,
                            refs: vec![],
                        }],
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();

    sweep(&rig.store, &cfg, NOW).unwrap();
    let e = execution(&rig.store, &rig.execution_id);
    assert_ne!(
        e.pause_reason.as_deref(),
        Some("invariant assessment recorded a violation"),
        "the superseded assessment must not pause the lane: {e:?}"
    );
    let decisions = invariant_violation_decisions(&rig);
    assert!(
        decisions
            .iter()
            .all(|d| d.detail != "invariant assessment recorded a violation"),
        "no stale operator pause decision is recorded: {decisions:?}"
    );
}

/// #915 acceptance 3 + shadow review: identical mechanical
/// invariant_violation evidence (same artifact, verification results,
/// and negative items) records one durable recovery decision. Repeated
/// passes while paused schedule no duplicate intent, and once the
/// single requeue intent was consumed and the lane reopens waiting,
/// the same decision re-arms one fresh pending requeue so the bounded
/// fix/escalation path stays reachable.
#[test]
fn identical_mechanical_violation_evidence_records_one_decision_and_rearms_after_consume() {
    let (cfg, rig) = mechanical_negative_rig("ic-915-dedupe", false);
    assert_eq!(invariant_violation_decisions(&rig).len(), 1);
    assert_eq!(invariant_violation_requeue_intents(&rig).len(), 1);
    for _ in 0..3 {
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    assert_eq!(
        invariant_violation_decisions(&rig).len(),
        1,
        "unchanged evidence records one decision, not duplicates"
    );
    assert_eq!(
        invariant_violation_requeue_intents(&rig).len(),
        1,
        "repeated passes while paused schedule no duplicate requeue intent"
    );

    let scan = consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
    assert_eq!(scan.requeued, 1, "{scan:?}");
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);

    for _ in 0..3 {
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    let decisions = invariant_violation_decisions(&rig);
    assert_eq!(
        decisions.len(),
        1,
        "unchanged evidence records one decision, not duplicates: {decisions:?}"
    );
    let intents = invariant_violation_requeue_intents(&rig);
    assert_eq!(
        intents
            .iter()
            .filter(|i| i.state == RecoveryIntentState::Pending)
            .count(),
        1,
        "the reopened lane re-arms exactly one pending requeue: {intents:?}"
    );
    assert_eq!(
        intents.len(),
        2,
        "the consumed requeue is replaced by one fresh pending requeue: {intents:?}"
    );
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "the repeated pass re-pauses under the same hold instead of stranding Waiting: {e:?}"
    );
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue],
        "{e:?}"
    );
}

/// #915 review finding FIND-001 + shadow review: repeated evaluation
/// of the same mechanical negative after its first requeue intent was
/// consumed re-arms the repair hold and still never authorizes a
/// publish over the live mechanical violation.
#[test]
fn repeated_mechanical_negative_after_consumed_requeue_rearms_without_publishing() {
    let (cfg, rig) = mechanical_negative_rig("ic-915-repeat-blocked", false);
    let scan = consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
    assert_eq!(scan.requeued, 1, "{scan:?}");
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    // Make every publication precondition available: if the gate ever
    // let the live mechanical negative through, a PushRef intent would mint.
    authorize_push(&rig.store);

    for _ in 0..3 {
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "the reopened lane re-arms its repair hold instead of stranding Waiting: {e:?}"
    );
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue],
        "{e:?}"
    );
    assert_ne!(e.terminal_code.as_deref(), Some("succeeded"), "{e:?}");
    assert!(
        work_intents(&rig)
            .iter()
            .all(|i| !matches!(i.action, HostAction::PushRef { .. })),
        "the live mechanical negative never authorizes a publish: {:?}",
        work_intents(&rig)
    );
    assert_eq!(
        invariant_violation_decisions(&rig).len(),
        1,
        "the repeated pass records one decision"
    );
    let intents = invariant_violation_requeue_intents(&rig);
    assert_eq!(
        intents
            .iter()
            .filter(|i| i.state == RecoveryIntentState::Pending)
            .count(),
        1,
        "the re-armed hold has one live pending recovery intent: {intents:?}"
    );
    assert_eq!(
        intents.len(),
        2,
        "one consumed requeue plus one fresh re-armed requeue: {intents:?}"
    );
}

/// #915 shadow review: the re-armed continuation after a consumed
/// requeue reaches the bounded Work-wide fix account. With the bound
/// spent, firing the fresh requeue's admission re-pauses on the
/// operator gate (`fix_budget_exhausted`) instead of leaving the
/// unchanged evidence with no path to escalation.
#[test]
fn identical_mechanical_negative_rearm_reaches_fix_budget_escalation() {
    let (cfg, rig) = mechanical_negative_rig("ic-915-rearm-escalate", false);
    // Spend the Work-wide fix account the way an admitted Fix would.
    rig.store
        .transact(|tx| {
            let mut work = tx.work(&rig.work_id)?.unwrap();
            let expected = work.version;
            work.policy.max_fix_invocations = 1;
            tx.apply(&Effect::UpdateWork { work, expected })?;
            let mut usage = tx.work_usage(&rig.work_id)?.unwrap();
            usage.fix_invocations_used = 1;
            tx.apply(&Effect::UpdateWorkUsage { usage })
        })
        .unwrap();
    let scan = consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
    assert_eq!(scan.requeued, 1, "{scan:?}");
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    sweep(&rig.store, &cfg, NOW).unwrap();
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue],
        "{e:?}"
    );
    assert_eq!(invariant_violation_decisions(&rig).len(), 1);

    // Fire the fresh requeue; admission re-checks the Work-wide fix bound.
    let scan = consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
    assert_eq!(scan.requeued, 1, "{scan:?}");
    let scan = rig
        .store
        .transact(|tx| dispatch_scan(tx, &cfg, &mut || NOW, None, None))
        .unwrap();
    assert!(
        scan.admitted.is_empty(),
        "the spent bound refuses another Fix: {scan:?}"
    );
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    assert!(
        e.repair_prerequisites
            .contains(&RepairPrerequisite::OperatorDecision),
        "the spent bound re-pauses for the operator: {e:?}"
    );
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        decisions
            .iter()
            .any(|d| d.classification == "fix_budget_exhausted"),
        "the recorded decision names the spent bound: {decisions:?}"
    );
}

/// #915 pi review FIND-001: the re-armed continuation after a consumed
/// requeue drives the next bounded Fix through admission while the
/// durable invariant_violation decision stays singular.
#[test]
fn identical_mechanical_negative_rearm_dispatches_next_bounded_fix() {
    let (cfg, rig) = mechanical_negative_rig("ic-915-rearm-dispatch", false);
    let scan = consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
    assert_eq!(scan.requeued, 1, "{scan:?}");
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    sweep(&rig.store, &cfg, NOW).unwrap();
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue],
        "{e:?}"
    );

    let scan = consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
    assert_eq!(scan.requeued, 1, "{scan:?}");
    let scan = rig
        .store
        .transact(|tx| dispatch_scan(tx, &cfg, &mut || NOW, None, None))
        .unwrap();
    assert_eq!(
        scan.admitted,
        vec![rig.execution_id.clone()],
        "the re-armed requeue admits the next bounded Fix: {scan:?}"
    );
    let usage = rig
        .store
        .transact(|tx| tx.work_usage(&rig.work_id))
        .unwrap()
        .unwrap();
    assert_eq!(
        usage.fix_invocations_used, 1,
        "admission charges the next bounded Fix: {usage:?}"
    );
    assert_eq!(
        invariant_violation_decisions(&rig).len(),
        1,
        "the repeated evidence records no duplicate decision"
    );
}

/// #915 pi review FIND-003: a re-arm while the first requeue intent is
/// still pending keeps exactly one pending intent and one decision.
#[test]
fn rearm_with_existing_pending_requeue_keeps_single_pending_intent() {
    let (cfg, rig) = mechanical_negative_rig("ic-915-rearm-pending", false);
    assert_eq!(
        invariant_violation_requeue_intents(&rig)
            .iter()
            .filter(|i| i.state == RecoveryIntentState::Pending)
            .count(),
        1
    );
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    sweep(&rig.store, &cfg, NOW).unwrap();
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue],
        "{e:?}"
    );
    assert_eq!(invariant_violation_decisions(&rig).len(), 1);
    let intents = invariant_violation_requeue_intents(&rig);
    assert_eq!(
        intents.len(),
        1,
        "the pending guard keeps one intent: {intents:?}"
    );
    assert_eq!(
        intents[0].state,
        RecoveryIntentState::Pending,
        "{intents:?}"
    );
}

/// #915 shadow verdict e9fbdb3e998f: stale complete-positive
/// Assessment bound to the old accepted head must not satisfy the
/// invariant lane once a newer produced revision supersedes it.
///
/// The old Execution carries a trailing v2 InvariantCheck (Done+exit0,
/// success report, bound to the accepted head), so `check_subject` is
/// `CurrentHead` and `invariant_lane_gate` reaches its bound-positive
/// assessment read. A newer Execution then records a produced
/// revision whose earliest `Artifact` fact follows the accepted
/// `ChangeHead`, making `lane_assessment_target` drop the displaced
/// head. If the positive read still consulted `current_target`, the
/// stale positive fact would authorize a push over the superseding
/// revision.
#[test]
fn stale_positive_assessment_on_superseded_produced_revision_never_satisfies_gate() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full(
        "ic-915-stale-positive",
        ic_argv(IC_CONFORMS),
        true,
        &cfg,
        items,
    );
    let check_request = "req-check-915-stale-positive".to_string();
    let check_invocation = "inv-check-915-stale-positive".to_string();
    insert_request(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &check_request,
        InvocationRole::InvariantCheck,
        serde_json::json!({"required_artifacts": []}),
    );
    save_v2_invariant_check_body(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &check_request,
        &check_invocation,
        &rig.base,
        &rig.artifact_id,
        &rig.head.object,
    );
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId(check_invocation.clone()),
                    request_id: check_request.clone(),
                    execution_id: rig.execution_id.clone(),
                    role: InvocationRole::InvariantCheck,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: check_request.clone(),
            })?;
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: None,
                    subject_execution_id: Some(rig.execution_id.clone()),
                    fact: ObservationFact::ProcessState {
                        invocation_id: InvocationId(check_invocation.clone()),
                        process_identity: "pid-check".into(),
                        state: ProcessStateFact::Exited,
                        exit_code: Some(0),
                    },
                    observed_unix_seconds: NOW,
                },
            })?;
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: None,
                    subject_execution_id: Some(rig.execution_id.clone()),
                    fact: ObservationFact::WorkerReport {
                        invocation_id: InvocationId(check_invocation.clone()),
                        request_id: check_request.clone(),
                        classification: ReportClassification::Success,
                        reason_code: None,
                        detail: None,
                        report: None,
                        log: None,
                        violated_ids: vec![],
                        inconclusive_ids: vec![],
                    },
                    observed_unix_seconds: NOW,
                },
            })?;
            let old_target = workloop_core::identity::DiffTarget {
                change: rig.change.clone(),
                head: rig.head.clone(),
                base: None,
                target_revision: Some(fixture_target_revision()),
            };
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(rig.work_id.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::Assessment {
                        invocation_id: Some(InvocationId(check_invocation.clone())),
                        target: old_target,
                        set_digest: "invariants-1".into(),
                        complete: true,
                        items: vec![
                            AssessmentItem {
                                id: "no-todo".into(),
                                verdict: AssessmentVerdict::Positive,
                                refs: vec![],
                            },
                            AssessmentItem {
                                id: "tests-pass".into(),
                                verdict: AssessmentVerdict::Positive,
                                refs: vec![],
                            },
                        ],
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();
    // A newer Execution records a produced revision after the accepted
    // ChangeHead — it supersedes the older Execution's accepted target.
    let mut newer = execution(&rig.store, &rig.execution_id);
    newer.id = ExecutionId("exec-915-stale-positive-newer".into());
    newer.ordinal += 1;
    newer.state = ExecutionState::Succeeded;
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertExecution {
                execution: newer.clone(),
            })
        })
        .unwrap();
    let newer_request = "req-newer-915-stale-positive";
    let newer_invocation = "inv-newer-915-stale-positive";
    insert_request(
        &rig.store,
        &rig.work_id,
        &newer.id,
        newer_request,
        InvocationRole::Coding,
        serde_json::json!({"required_artifacts": []}),
    );
    done_writer_named_with_handoff(
        &rig.store,
        &rig.work_id,
        &newer.id,
        newer_invocation,
        newer_request,
        &rig.base,
        "head-915-stale-positive-newer",
    );
    save_v2_request_body(
        &rig.store,
        &rig.work_id,
        &newer.id,
        newer_request,
        newer_invocation,
        &rig.base,
    );
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    authorize_push(&rig.store);
    sweep(&rig.store, &cfg, NOW).unwrap();
    assert!(
        work_intents(&rig)
            .iter()
            .all(|i| !matches!(i.action, HostAction::PushRef { .. })),
        "the stale positive assessment never authorizes a publish: {:?}",
        work_intents(&rig)
    );
    let e = execution(&rig.store, &rig.execution_id);
    assert_ne!(
        e.terminal_code.as_deref(),
        Some("succeeded"),
        "the lane never completes on the superseded positive head: {e:?}"
    );
}

/// #915 shadow verdict b56b41362452: Work-wide mechanical proof from a
/// newer Execution must not authorize an older Execution's stale produced
/// revision. `mechanical_lane_settle` judges the Work-wide newest artifact
/// (`head-915-mech-cross`), while the older Execution's own publish subject
/// is still `rig.head`; the older lane holds instead of minting PushRef.
#[test]
fn mechanical_proven_from_newer_execution_never_publishes_stale_execution_revision() {
    let items = bound_only_set("verification_argv[0]");
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full("ic-915-mech-cross-exec", ic_argv("[]"), true, &cfg, items);
    let newer_artifact = seed_newer_coding_execution(&rig, "915-mech-cross", "head-915-mech-cross");
    recorded_verification(&rig.store, &newer_artifact, "head-915-mech-cross");
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    authorize_push(&rig.store);
    sweep(&rig.store, &cfg, NOW).unwrap();
    assert!(
        work_intents(&rig)
            .iter()
            .all(|i| !matches!(i.action, HostAction::PushRef { .. })),
        "a newer Execution's mechanical proof never authorizes the stale Execution's publish: {:?}",
        work_intents(&rig)
    );
    let e = execution(&rig.store, &rig.execution_id);
    assert_ne!(
        e.terminal_code.as_deref(),
        Some("succeeded"),
        "the stale Execution never completes on the newer Execution's proof: {e:?}"
    );
}

/// #915 shadow verdict b56b41362452: a PendingProduced success report from
/// the older Execution must not authorize publication once a newer Execution
/// has produced a superseding revision. `check_subject` still reads
/// PendingProduced for the older Execution's own pending revision, so the
/// success/override returns must consult the Work-wide newest producer.
#[test]
fn pending_produced_success_from_newer_execution_never_publishes_stale_execution_revision() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full(
        "ic-915-pending-cross-exec",
        ic_argv(IC_CONFORMS),
        true,
        &cfg,
        items,
    );
    let pending_produced = "head-915-pending-stale";
    let pending_artifact =
        pending_v2_fix_produced(&rig, "inv-fix-915-pending-stale", pending_produced);
    let check_request = "req-check-915-pending-stale".to_string();
    let check_invocation = "inv-check-915-pending-stale".to_string();
    insert_request(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &check_request,
        InvocationRole::InvariantCheck,
        serde_json::json!({"required_artifacts": []}),
    );
    save_v2_invariant_check_body(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        &check_request,
        &check_invocation,
        &rig.base,
        &pending_artifact,
        pending_produced,
    );
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId(check_invocation.clone()),
                    request_id: check_request.clone(),
                    execution_id: rig.execution_id.clone(),
                    role: InvocationRole::InvariantCheck,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: check_request.clone(),
            })?;
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: None,
                    subject_execution_id: Some(rig.execution_id.clone()),
                    fact: ObservationFact::ProcessState {
                        invocation_id: InvocationId(check_invocation.clone()),
                        process_identity: "pid-check".into(),
                        state: ProcessStateFact::Exited,
                        exit_code: Some(0),
                    },
                    observed_unix_seconds: NOW,
                },
            })?;
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: None,
                    subject_execution_id: Some(rig.execution_id.clone()),
                    fact: ObservationFact::WorkerReport {
                        invocation_id: InvocationId(check_invocation.clone()),
                        request_id: check_request.clone(),
                        classification: ReportClassification::Success,
                        reason_code: None,
                        detail: None,
                        report: None,
                        log: None,
                        violated_ids: vec![],
                        inconclusive_ids: vec![],
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();
    seed_newer_coding_execution(&rig, "915-pending-newer", "head-915-pending-newer");
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    authorize_push(&rig.store);
    sweep(&rig.store, &cfg, NOW).unwrap();
    assert!(
        work_intents(&rig)
            .iter()
            .all(|i| !matches!(i.action, HostAction::PushRef { .. })),
        "a PendingProduced success from a superseded Execution never publishes its stale pending: {:?}",
        work_intents(&rig)
    );
    let e = execution(&rig.store, &rig.execution_id);
    assert_ne!(
        e.terminal_code.as_deref(),
        Some("succeeded"),
        "the superseded Execution never completes on its stale pending: {e:?}"
    );
}

/// #915 review finding FIND-002: only a wholly verification-ref-backed
/// Core-minted fact is mechanical evidence. A legacy semantic negative
/// mixed with a verification-ref sibling keeps the operator hold.
#[test]
fn legacy_semantic_negative_with_verification_ref_still_pauses_for_operator_decision() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full("ic-915-legacy-mixed", ic_argv("[]"), true, &cfg, items);
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    let target = workloop_core::identity::DiffTarget {
        change: rig.change.clone(),
        head: rig.head.clone(),
        base: None,
        target_revision: Some(fixture_target_revision()),
    };
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(rig.work_id.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::Assessment {
                        invocation_id: None,
                        target,
                        set_digest: "invariants-1".into(),
                        complete: false,
                        items: vec![
                            AssessmentItem {
                                id: "no-todo".into(),
                                verdict: AssessmentVerdict::Negative,
                                refs: vec![],
                            },
                            AssessmentItem {
                                id: "tests-pass".into(),
                                verdict: AssessmentVerdict::Positive,
                                refs: vec![EvidenceRef {
                                    id: "verification:vr-1".into(),
                                    digest: "a".repeat(64),
                                }],
                            },
                        ],
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();

    sweep(&rig.store, &cfg, NOW).unwrap();
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    let decisions = invariant_violation_decisions(&rig);
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    assert_eq!(
        decisions[0].prerequisites,
        vec![RepairPrerequisite::OperatorDecision],
        "the semantic negative keeps the operator gate: {decisions:?}"
    );
    assert_eq!(
        decisions[0].detail, "invariant assessment recorded a violation",
        "{decisions:?}"
    );
}

/// #915 review round 2 FIND-001a: a legacy non-v2 artifact token whose
/// produced value differs from the accepted head keeps the existing
/// semantic assessment read (no request body proves supersession), so
/// its negative assessment still pauses for operator decision.
#[test]
fn legacy_non_v2_target_with_changed_produced_token_keeps_semantic_violation_hold() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full("ic-915-legacy-token", ic_argv("[]"), true, &cfg, items);
    rig.store
        .transact(|tx| {
            let mut handoff = tx
                .artifact_handoff(&rig.artifact_id)?
                .expect("legacy handoff row exists");
            let expected_seq = handoff.recorded_seq;
            handoff.produced = Some("legacy-produced-token".into());
            handoff.recorded_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertHandoff {
                handoff,
                expected_seq,
            })
        })
        .unwrap();
    assert!(
        rig.store
            .transact(|tx| tx.worker_request_body(&format!("{}:inv:0", rig.execution_id.0)))
            .unwrap()
            .is_none(),
        "the legacy producer carries no v2 request body"
    );
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    let target = workloop_core::identity::DiffTarget {
        change: rig.change.clone(),
        head: rig.head.clone(),
        base: None,
        target_revision: Some(fixture_target_revision()),
    };
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(rig.work_id.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::Assessment {
                        invocation_id: None,
                        target,
                        set_digest: "invariants-1".into(),
                        complete: false,
                        items: vec![AssessmentItem {
                            id: "no-todo".into(),
                            verdict: AssessmentVerdict::Negative,
                            refs: vec![],
                        }],
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();
    sweep(&rig.store, &cfg, NOW).unwrap();
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    let decisions = invariant_violation_decisions(&rig);
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    assert_eq!(
        decisions[0].detail, "invariant assessment recorded a violation",
        "{decisions:?}"
    );
}

/// #915 review round 2 FIND-001b: with the newest produced Fix handoff
/// still in flight (`PendingNewest`) and push capability authorized, a
/// superseded head's negative assessment never authorizes publication.
#[test]
fn pending_newer_produced_verification_never_mints_publish_intent() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full("ic-915-pending-newest", ic_argv("[]"), true, &cfg, items);
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    authorize_push(&rig.store);
    pending_handoff_v2_fix(&rig, "inv-fix-915-pending");
    let old_target = workloop_core::identity::DiffTarget {
        change: rig.change.clone(),
        head: rig.head.clone(),
        base: None,
        target_revision: Some(fixture_target_revision()),
    };
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(rig.work_id.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::Assessment {
                        invocation_id: None,
                        target: old_target,
                        set_digest: "invariants-1".into(),
                        complete: false,
                        items: vec![AssessmentItem {
                            id: "no-todo".into(),
                            verdict: AssessmentVerdict::Negative,
                            refs: vec![],
                        }],
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();
    for _ in 0..3 {
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    assert!(
        work_intents(&rig)
            .iter()
            .all(|i| !matches!(i.action, HostAction::PushRef { .. })),
        "PendingNewest holds the lane and never mints a publish intent: {:?}",
        work_intents(&rig)
    );
    let e = execution(&rig.store, &rig.execution_id);
    assert_ne!(
        e.state,
        ExecutionState::Paused,
        "PendingNewest holds without parking the lane on the stale negative: {e:?}"
    );
    assert!(
        !e.repair_prerequisites
            .contains(&RepairPrerequisite::OperatorDecision),
        "no operator hold is recorded for the superseded negative: {e:?}"
    );
    let decisions = rig
        .store
        .transact(|tx| tx.recovery_decisions(&rig.work_id))
        .unwrap();
    assert!(
        decisions
            .iter()
            .all(|d| d.detail != "invariant assessment recorded a violation"),
        "the stale negative assessment never raises the operator hold: {decisions:?}"
    );
}

/// #915 review round 2 FIND-002: multiple failed verification results
/// produce one canonical signature, so repeated passes still record one
/// decision and one requeue intent.
#[test]
fn identical_mechanical_violation_evidence_with_multiple_results_dedupes() {
    let items = vec![InvariantItem::Bound(InvariantItemBody {
        id: "tests-pass".into(),
        proof: InvariantProof {
            mechanical: vec!["verification_argv[1]".into(), "verification_argv[2]".into()],
        },
    })];
    let cfg = stamped_cfg(&items);
    let rig = assess_rig_full("ic-915-multi-fail-dedupe", ic_argv("[]"), true, &cfg, items);
    recorded_verification(&rig.store, &rig.artifact_id, &rig.produced);
    seed_verification_row(
        &rig.store,
        "vr-doc-fail",
        &rig.artifact_id,
        "verification_argv[2]",
        &["cargo", "doc"],
        &rig.produced,
        "env-1",
        VerificationOutcome::Fail,
    );
    writer_exited(&rig.store, &rig.work_id, &rig.execution_id);
    for _ in 0..20 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        if execution(&rig.store, &rig.execution_id).state == ExecutionState::Paused {
            break;
        }
    }
    assert_eq!(invariant_violation_decisions(&rig).len(), 1);
    assert_eq!(invariant_violation_requeue_intents(&rig).len(), 1);
    let scan = consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
    assert_eq!(scan.requeued, 1, "{scan:?}");
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    for _ in 0..3 {
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    assert_eq!(
        invariant_violation_decisions(&rig).len(),
        1,
        "multiple failed results still dedupe to one decision"
    );
    let intents = invariant_violation_requeue_intents(&rig);
    assert_eq!(
        intents
            .iter()
            .filter(|i| i.state == RecoveryIntentState::Pending)
            .count(),
        1,
        "multiple failed results still keep one pending requeue: {intents:?}"
    );
}
