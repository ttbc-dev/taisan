use super::*;

/// #915 shadow review FIND-001: an external push moving the accepted
/// head past the newest Work-produced v2 commit does not make the
/// current head stale; a negative assessment bound to that current
/// head still pauses for an operator decision.
#[test]
fn external_head_move_past_produced_keeps_current_head_violation_hold() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full("ic-915-external-head", ic_argv("[]"), true, &cfg, items);
    pending_v2_fix_produced(&rig, "inv-fix-915-external", "internal-produced-head");
    let external_head = CommitRevision::new(repo(), "external-head-915").unwrap();
    handle_observation(
        &rig.store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::ChangeHead {
                change: rig.change.clone(),
                head: external_head.clone(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    let target = workloop_core::identity::DiffTarget {
        change: rig.change.clone(),
        head: external_head,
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
        "the external current head's negative assessment keeps its hold: {decisions:?}"
    );
}

/// #915 shadow review FIND-002: an external or legacy Assessment that
/// merely carries verification:* refs is not Core-minted mechanical
/// evidence; its negative item still pauses for an operator decision.
#[test]
fn external_semantic_assessment_with_verification_refs_still_pauses_for_operator_decision() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full("ic-915-external-mech-ref", ic_argv("[]"), true, &cfg, items);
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
                    delivery: Some(workloop_core::observation::DeliveryId {
                        scope: workloop_core::observation::DeliveryScope::Host { host: host() },
                        source: "external.semantic".into(),
                        event_id: "ev-external-semantic-915".into(),
                    }),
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
                            refs: vec![EvidenceRef {
                                id: "verification:external-1".into(),
                                digest: "b".repeat(64),
                            }],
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
        "external verification refs never impost as Core mechanical provenance: {decisions:?}"
    );
}

/// #915 shadow review round 4: a legacy non-v2 newest writer has no
/// handoff row or v2 body, so it never produces `PendingNewest`; the
/// Work's durable head keeps its semantic violation hold.
#[test]
fn legacy_non_v2_newest_writer_keeps_work_owned_head_violation_hold() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full("ic-915-legacy-v1-writer", ic_argv("[]"), true, &cfg, items);
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("inv-legacy-v1-newest".into()),
                    request_id: "req-legacy-v1-newest".into(),
                    execution_id: rig.execution_id.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![RequiredArtifact {
                        kind: "artifact.json".into(),
                        path: "artifact.json".into(),
                        expected_digest: None,
                    }],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: None,
                    subject_execution_id: Some(rig.execution_id.clone()),
                    fact: ObservationFact::Artifact {
                        invocation_id: InvocationId("inv-legacy-v1-newest".into()),
                        required_artifact: "artifact.json".into(),
                        state: ArtifactFact::Present {
                            digest: "ef".repeat(32),
                        },
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();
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

/// #915 shadow review round 3: an `adopted_artifact` provenance row
/// minted for the current accepted head is not proof that the head is
/// Work-owned — the adopted sweep mints rows for external pushes too.
/// An older acknowledged v2 handoff must not suppress the externally
/// moved current head's negative assessment through that row.
#[test]
fn adopted_artifact_row_for_external_head_keeps_current_head_violation_hold() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full("ic-915-adopted-ext-head", ic_argv("[]"), true, &cfg, items);
    pending_v2_fix_produced(&rig, "inv-fix-915-adopted-ext", "internal-produced-head");
    let external_head = CommitRevision::new(repo(), "external-adopted-head-915").unwrap();
    handle_observation(
        &rig.store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::ChangeHead {
                change: rig.change.clone(),
                head: external_head.clone(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let artifact_id = format!(
        "{ADOPTED_ARTIFACT_PREFIX}{}/{}",
        rig.work_id.0, external_head.object
    );
    rig.store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertAdoptedArtifact {
                artifact: AdoptedArtifact {
                    artifact_id,
                    work_id: rig.work_id.clone(),
                    produced: external_head.object.clone(),
                    base: rig.base.clone(),
                    verification_placement: None,
                    manifest_digest: "ef".repeat(32),
                    recorded_seq: seq,
                },
            })
        })
        .unwrap();
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    let target = workloop_core::identity::DiffTarget {
        change: rig.change.clone(),
        head: external_head,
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

/// #915 shadow review round 2 FIND-001: a pending in-flight production
/// must not hide a current-head negative assessment when the accepted
/// head is not a Work-owned produced revision (external move).
#[test]
fn external_head_move_past_pending_produced_keeps_current_head_violation_hold() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_full("ic-915-external-pending", ic_argv("[]"), true, &cfg, items);
    // The pending production is recorded first: the external push moves
    // the accepted head past it afterwards, so the pending revision is
    // older than the current head and must not supersede it.
    pending_newest_with_produced_revision(
        &rig,
        "inv-fix-915-pending-ext",
        "internal-pending-produced-915",
    );
    let external_head = CommitRevision::new(repo(), "external-head-pending-915").unwrap();
    handle_observation(
        &rig.store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::ChangeHead {
                change: rig.change.clone(),
                head: external_head.clone(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    let target = workloop_core::identity::DiffTarget {
        change: rig.change.clone(),
        head: external_head,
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

/// #915 shadow review round 3 FIND-001: when an external push first
/// moves the accepted head and a later Coding/Fix produces a newer
/// artifact (durable Ready or PendingNewest), the produced revision
/// supersedes that external head; the stale external-head negative
/// assessment must not trigger the operator `invariant_violation`
/// pause while the newer revision's evidence is awaited.
#[test]
fn external_head_move_then_newer_produced_revision_drops_stale_external_assessment() {
    for kind in ["durable", "pending"] {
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
            &format!("ic-915-external-then-produced-{kind}"),
            ic_argv("[]"),
            true,
            &cfg,
            items,
        );
        let external_head =
            CommitRevision::new(repo(), format!("external-head-before-produced-{kind}")).unwrap();
        handle_observation(
            &rig.store,
            &cfg,
            &Observation {
                delivery: None,
                subject_work_id: Some(rig.work_id.clone()),
                subject_execution_id: None,
                fact: ObservationFact::ChangeHead {
                    change: rig.change.clone(),
                    head: external_head.clone(),
                },
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
        match kind {
            "durable" => {
                pending_v2_fix_produced(&rig, "inv-fix-915-after-ext", "head-produced-after-ext")
                    .to_string();
            }
            _ => pending_newest_with_produced_revision(
                &rig,
                "inv-fix-915-after-ext-pending",
                "head-produced-after-ext-pending",
            ),
        }
        reopen_waiting_without_hold(&rig.store, &rig.execution_id);
        let target = workloop_core::identity::DiffTarget {
            change: rig.change.clone(),
            head: external_head,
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
        for _ in 0..3 {
            sweep(&rig.store, &cfg, NOW).unwrap();
        }
        let decisions = invariant_violation_decisions(&rig);
        assert!(
            decisions
                .iter()
                .all(|d| d.detail != "invariant assessment recorded a violation"),
            "{kind}: the stale external-head negative is superseded by the later produced revision: {decisions:?}"
        );
        let e = execution(&rig.store, &rig.execution_id);
        assert!(
            !e.repair_prerequisites
                .contains(&RepairPrerequisite::OperatorDecision),
            "{kind}: the superseded external negative must not operator-pause: {e:?}"
        );
    }
}

/// #915 shadow review round 5 FIND-001: a late second Artifact fact
/// for a multi-artifact writer never moves the production anchor past
/// a later external head push, so the external current head's negative
/// assessment keeps its operator hold.
#[test]
fn external_head_after_produced_then_late_artifact_fact_keeps_current_head_violation_hold() {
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
        "ic-915-external-late-artifact",
        ic_argv("[]"),
        true,
        &cfg,
        items,
    );
    pending_v2_fix_produced(
        &rig,
        "inv-fix-915-late-artifact",
        "produced-before-external",
    );
    let external_head = CommitRevision::new(repo(), "external-head-late-artifact-915").unwrap();
    handle_observation(
        &rig.store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::ChangeHead {
                change: rig.change.clone(),
                head: external_head.clone(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    // A second artifact fact for the same producing invocation lands
    // after the external head push.
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: None,
                    subject_execution_id: Some(rig.execution_id.clone()),
                    fact: ObservationFact::Artifact {
                        invocation_id: InvocationId("inv-fix-915-late-artifact".into()),
                        required_artifact: "manifest.json".into(),
                        state: ArtifactFact::Present {
                            digest: "ef".repeat(32),
                        },
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    let target = workloop_core::identity::DiffTarget {
        change: rig.change.clone(),
        head: external_head,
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
        "the late artifact fact never flips direction past the external head: {decisions:?}"
    );
}

/// #915 pi review round 13 FIND-001: an `adopted_artifact` provenance
/// row for the accepted head never proves Work ownership when the
/// direction check falls back to the ownership predicate, so the
/// external head's negative assessment keeps its operator hold.
#[test]
fn adopted_artifact_row_never_proves_ownership_in_direction_fallback() {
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
        "ic-915-adopted-row-ownership-fallback",
        ic_argv("[]"),
        true,
        &cfg,
        items,
    );
    pending_v2_fix_produced(
        &rig,
        "inv-fix-915-owned-handoff",
        "produced-before-external",
    );
    // Point the producing handoff row at an invocation with no Artifact
    // facts so direction ordering has no production position and falls
    // back to the ownership predicate.
    let artifact_id = "inv-fix-915-owned-handoff/artifact.json";
    rig.store
        .transact(|tx| {
            let mut row = tx
                .artifact_handoff(artifact_id)?
                .expect("producing handoff row exists");
            let expected_seq = row.recorded_seq;
            row.invocation_id = InvocationId("inv-ownerless-fallback".into());
            row.recorded_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertHandoff {
                handoff: row,
                expected_seq,
            })
        })
        .unwrap();
    let external_head =
        CommitRevision::new(repo(), "external-head-ownership-fallback-915").unwrap();
    handle_observation(
        &rig.store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::ChangeHead {
                change: rig.change.clone(),
                head: external_head.clone(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let adopted_id = format!(
        "{ADOPTED_ARTIFACT_PREFIX}{}/{}",
        rig.work_id.0, external_head.object
    );
    rig.store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertAdoptedArtifact {
                artifact: AdoptedArtifact {
                    artifact_id: adopted_id,
                    work_id: rig.work_id.clone(),
                    produced: external_head.object.clone(),
                    base: rig.base.clone(),
                    verification_placement: None,
                    manifest_digest: "ef".repeat(32),
                    recorded_seq: seq,
                },
            })
        })
        .unwrap();
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    let target = workloop_core::identity::DiffTarget {
        change: rig.change.clone(),
        head: external_head,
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
        "the adopted_artifact row never proves ownership in the fallback: {decisions:?}"
    );
}

/// #915 shadow review round 4 FIND-001: re-observing the same
/// external head after a newer produced revision does not move the
/// direction anchor from the transition observation, so the produced
/// revision still supersedes the external head.
#[test]
fn external_head_reobserved_after_produced_revision_still_supersedes() {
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
        "ic-915-external-reobserved",
        ic_argv("[]"),
        true,
        &cfg,
        items,
    );
    let external_head = CommitRevision::new(repo(), "external-head-reobserved-915").unwrap();
    let observe_head = |store: &SqliteStore| {
        handle_observation(
            store,
            &cfg,
            &Observation {
                delivery: None,
                subject_work_id: Some(rig.work_id.clone()),
                subject_execution_id: None,
                fact: ObservationFact::ChangeHead {
                    change: rig.change.clone(),
                    head: external_head.clone(),
                },
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    };
    observe_head(&rig.store);
    pending_v2_fix_produced(&rig, "inv-fix-915-reobserved", "produced-before-reobserve");
    // The poller re-reports the same external head after the newer
    // produced revision landed.
    observe_head(&rig.store);
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    let target = workloop_core::identity::DiffTarget {
        change: rig.change.clone(),
        head: external_head,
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
    for _ in 0..3 {
        sweep(&rig.store, &cfg, NOW).unwrap();
    }
    let decisions = invariant_violation_decisions(&rig);
    assert!(
        decisions
            .iter()
            .all(|d| d.detail != "invariant assessment recorded a violation"),
        "the repeated head observation never flips direction: {decisions:?}"
    );
    let e = execution(&rig.store, &rig.execution_id);
    assert!(
        !e.repair_prerequisites
            .contains(&RepairPrerequisite::OperatorDecision),
        "the superseded external negative must not operator-pause: {e:?}"
    );
}

/// #915 shadow review round 4 FIND-001: a producing writer's exit
/// observation recorded after a later external head push never flips
/// direction — the Artifact fact alone is the produce evidence, so the
/// external head's negative assessment keeps its operator hold.
#[test]
fn external_head_after_produced_then_writer_exit_keeps_current_head_violation_hold() {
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
        "ic-915-external-late-exit",
        ic_argv("[]"),
        true,
        &cfg,
        items,
    );
    pending_v2_fix_produced(&rig, "inv-fix-915-late-exit", "produced-before-external");
    let external_head = CommitRevision::new(repo(), "external-head-late-exit-915").unwrap();
    handle_observation(
        &rig.store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(rig.work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::ChangeHead {
                change: rig.change.clone(),
                head: external_head.clone(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    // The writer's exit observation lands after the external head push;
    // it is not produce-direction evidence.
    rig.store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: None,
                    subject_execution_id: Some(rig.execution_id.clone()),
                    fact: ObservationFact::ProcessState {
                        invocation_id: InvocationId("inv-fix-915-late-exit".into()),
                        process_identity: "pid-late-exit".into(),
                        state: ProcessStateFact::Exited,
                        exit_code: Some(0),
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);
    let target = workloop_core::identity::DiffTarget {
        change: rig.change.clone(),
        head: external_head,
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
        "the late writer exit never flips direction past the external head: {decisions:?}"
    );
}

/// #915 shadow review round 2 FIND-002: even a Core-delivery
/// assessment carrying semantic/non-verification items is not treated
/// as mechanical evidence; its negative item keeps the operator hold.
#[test]
fn core_minted_mechanical_assessment_with_semantic_negative_item_still_pauses_for_operator_decision()
 {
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
        "ic-915-core-semantic-mixed",
        ic_argv("[]"),
        true,
        &cfg,
        items,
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
                    delivery: Some(workloop_core::observation::DeliveryId {
                        scope: workloop_core::observation::DeliveryScope::Local,
                        source: "core".into(),
                        event_id: "mech-assessment:forged-semantic-items".into(),
                    }),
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

/// #915 shadow review round 2 FIND-003: dedupe must be evidence-scoped
/// — a new failed artifact still records its own invariant_violation
/// decision and requeue intent.
#[test]
fn a_new_failed_artifact_records_a_new_violation_decision_and_intent() {
    let (cfg, rig) = mechanical_negative_rig("ic-915-new-failed-artifact", false);
    assert_eq!(invariant_violation_decisions(&rig).len(), 1);
    assert_eq!(invariant_violation_requeue_intents(&rig).len(), 1);
    let scan = consume_due_recovery_intents(&rig.store, &cfg, &mut || NOW, None, None, 16).unwrap();
    assert_eq!(scan.requeued, 1, "{scan:?}");
    reopen_waiting_without_hold(&rig.store, &rig.execution_id);

    let fix_produced = "head-fix-915-second".to_string();
    insert_request(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        "req-fix-915-second",
        InvocationRole::Fix,
        serde_json::json!({"required_artifacts": []}),
    );
    let fix_artifact = done_writer_named_role_with_handoff(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        "inv-fix-915-second",
        "req-fix-915-second",
        &rig.base,
        &fix_produced,
        InvocationRole::Fix,
    );
    save_v2_request_body(
        &rig.store,
        &rig.work_id,
        &rig.execution_id,
        "req-fix-915-second",
        "inv-fix-915-second",
        &rig.base,
    );
    seed_verification_row(
        &rig.store,
        "vr-second-fail",
        &fix_artifact,
        "verification_argv[1]",
        &["cargo", "clippy"],
        &fix_produced,
        "env-1",
        VerificationOutcome::Fail,
    );
    sweep(&rig.store, &cfg, NOW).unwrap();
    assert_eq!(
        invariant_violation_decisions(&rig).len(),
        2,
        "a new failed artifact earns a second violation decision"
    );
    assert_eq!(
        invariant_violation_requeue_intents(&rig).len(),
        2,
        "a new failed artifact earns its own requeue intent"
    );
}

/// #915 pi review round 3 FIND-001: each mechanical-exemption
/// subcondition is independently pinned — mixed verification/semantic
/// items, missing event prefix, and non-core source all keep the
/// semantic operator hold.
#[test]
fn mechanical_exemption_requires_core_mech_provenance_and_all_verification_items() {
    let cases = [
        (
            "mixed-items",
            workloop_core::observation::DeliveryId {
                scope: workloop_core::observation::DeliveryScope::Local,
                source: "core".into(),
                event_id: "mech-assessment:mixed".into(),
            },
            vec![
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
                        digest: "b".repeat(64),
                    }],
                },
            ],
            None,
        ),
        (
            "wrong-event-prefix",
            workloop_core::observation::DeliveryId {
                scope: workloop_core::observation::DeliveryScope::Local,
                source: "core".into(),
                event_id: "not-mech-assessment:1".into(),
            },
            vec![AssessmentItem {
                id: "no-todo".into(),
                verdict: AssessmentVerdict::Negative,
                refs: vec![EvidenceRef {
                    id: "verification:vr-1".into(),
                    digest: "b".repeat(64),
                }],
            }],
            None,
        ),
        (
            "non-core-source",
            workloop_core::observation::DeliveryId {
                scope: workloop_core::observation::DeliveryScope::Local,
                source: "external.semantic".into(),
                event_id: "mech-assessment:1".into(),
            },
            vec![AssessmentItem {
                id: "no-todo".into(),
                verdict: AssessmentVerdict::Negative,
                refs: vec![EvidenceRef {
                    id: "verification:vr-1".into(),
                    digest: "b".repeat(64),
                }],
            }],
            None,
        ),
        (
            "invocation-bound",
            workloop_core::observation::DeliveryId {
                scope: workloop_core::observation::DeliveryScope::Local,
                source: "core".into(),
                event_id: "mech-assessment:inv".into(),
            },
            vec![AssessmentItem {
                id: "no-todo".into(),
                verdict: AssessmentVerdict::Negative,
                refs: vec![EvidenceRef {
                    id: "verification:vr-1".into(),
                    digest: "b".repeat(64),
                }],
            }],
            Some(InvocationId("inv-check-915".into())),
        ),
    ];
    for (tag, delivery, items, invocation_id) in cases {
        let set = vec![
            InvariantItem::Id("no-todo".into()),
            InvariantItem::Id("tests-pass".into()),
        ];
        let mut cfg = stamped_cfg(&set);
        cfg.lanes = LanePolicy {
            invariant_check: true,
            code_review: false,
        };
        let rig = assess_rig_full(
            &format!("ic-915-provenance-{tag}"),
            ic_argv("[]"),
            true,
            &cfg,
            set,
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
                        delivery: Some(delivery),
                        subject_work_id: Some(rig.work_id.clone()),
                        subject_execution_id: None,
                        fact: ObservationFact::Assessment {
                            invocation_id,
                            target,
                            set_digest: "invariants-1".into(),
                            complete: false,
                            items,
                        },
                        observed_unix_seconds: NOW,
                    },
                })
            })
            .unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        let e = execution(&rig.store, &rig.execution_id);
        assert_eq!(e.state, ExecutionState::Paused, "{tag}: {e:?}");
        let decisions = invariant_violation_decisions(&rig);
        assert_eq!(decisions.len(), 1, "{tag}: {decisions:?}");
        assert_eq!(
            decisions[0].detail, "invariant assessment recorded a violation",
            "{tag}: {decisions:?}"
        );
    }
}
/// #915 pi review round 3 FIND-003: stale incomplete/unproven
/// assessments on a superseded head must not hold, terminal, or park
/// the lane through the incomplete/unproven reads either.
#[test]
fn superseded_incomplete_unproven_assessment_does_not_hold_or_park_the_lane() {
    for (tag, fact) in [
        ("incomplete", (false, Vec::<AssessmentItem>::new())),
        (
            "unproven",
            (
                true,
                vec![AssessmentItem {
                    id: "no-todo".into(),
                    verdict: AssessmentVerdict::Inconclusive,
                    refs: vec![],
                }],
            ),
        ),
    ] {
        let set = vec![
            InvariantItem::Id("no-todo".into()),
            InvariantItem::Id("tests-pass".into()),
        ];
        let mut cfg = stamped_cfg(&set);
        cfg.lanes = LanePolicy {
            invariant_check: true,
            code_review: false,
        };
        let rig = assess_rig_full(
            &format!("ic-915-stale-{tag}"),
            ic_argv("[]"),
            true,
            &cfg,
            set,
        );
        pending_v2_fix_produced(
            &rig,
            &format!("inv-fix-915-stale-{tag}"),
            "newer-produced-915",
        );
        reopen_waiting_without_hold(&rig.store, &rig.execution_id);
        let target = workloop_core::identity::DiffTarget {
            change: rig.change.clone(),
            head: rig.head.clone(),
            base: None,
            target_revision: Some(fixture_target_revision()),
        };
        let (complete, items) = fact;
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
                            complete,
                            items,
                        },
                        observed_unix_seconds: NOW,
                    },
                })
            })
            .unwrap();
        sweep(&rig.store, &cfg, NOW).unwrap();
        let e = execution(&rig.store, &rig.execution_id);
        assert_ne!(
            e.state,
            ExecutionState::Failed,
            "{tag}: stale assessment must not terminal the lane: {e:?}"
        );
        assert!(
            e.terminal_code.is_none(),
            "{tag}: stale assessment sets no terminal code: {e:?}"
        );
        assert!(
            e.repair_prerequisites.is_empty(),
            "{tag}: stale assessment adds no repair prerequisite: {e:?}"
        );
        let decisions = rig
            .store
            .transact(|tx| tx.recovery_decisions(&rig.work_id))
            .unwrap();
        assert!(
            !decisions.iter().any(|d| {
                matches!(
                    d.classification.as_str(),
                    "invariant_violation"
                        | "invariant_unproven"
                        | "invariant_assessment_incomplete"
                )
            }),
            "{tag}: stale assessment records no hold/terminal decision: {decisions:?}"
        );
    }
}

/// #915 acceptance 4: a semantic checker violation — a bound v2 check
/// report whose negative assessment carries no mechanical verification
/// refs — still pauses for an operator decision; the mechanical
/// exemption never weakens the semantic hold.
#[test]
fn a_semantic_checker_violation_still_pauses_for_operator_decision() {
    let items = vec![
        InvariantItem::Id("no-todo".into()),
        InvariantItem::Id("tests-pass".into()),
    ];
    let mut cfg = stamped_cfg(&items);
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    let rig = assess_rig_cfg(
        "ic-915-semantic-negative",
        ic_argv(
            r#"[{"id":"no-todo","verdict":"violates","refs":[{"id":"artifact:inv-prev/artifact.json","digest":"abababababababababababababababababababababababababababababababab"}]},{"id":"tests-pass","verdict":"conforms"}]"#,
        ),
        true,
        &cfg,
    );
    run_assessment_role(&rig, 1, InvocationRole::InvariantCheck);
    for _ in 0..3 {
        rig.sup.run_once(&rig.store, NOW).unwrap();
    }
    let e = execution(&rig.store, &rig.execution_id);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    let decisions = invariant_violation_decisions(&rig);
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    assert_eq!(
        decisions[0].prerequisites,
        vec![RepairPrerequisite::OperatorDecision],
        "semantic negatives keep the operator gate: {decisions:?}"
    );
    assert_eq!(
        decisions[0].detail, "invariant assessment recorded a violation",
        "the semantic violation keeps its operator hold wording: {decisions:?}"
    );
}
