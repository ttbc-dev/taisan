//! Conflict detection triggers: a mergeability conflict bound to the
//! exact `(head, base)` pair produces one bounded Fix-class request;
//! the same steady episode never mints a second trigger, and an
//! unbindable conflict escalates to Attention with its paths.

use std::collections::BTreeSet;

use workloop_core::command::{CommandBody, CommandDecision, CommandRequest, RejectionCode};
use workloop_core::domain::{
    Actor, ActorKind, AllowedEffects, DesiredAction, ExecutionBudget, ExecutionState,
    InvocationRole, LanePolicy, Origin, RepairPrerequisite, WorkPolicy, WorkUsage,
};
use workloop_core::identity::{
    ActorRole, AdapterId, ChangeRequestId, ChangeRequestRef, CommitRevision, CredentialRef,
    DiffTarget, HostActorId, HostActorRef, HostCapability, HostInstanceId, IssueId, IssueRef,
    RepositoryId, RepositoryRef, RoleBinding, SourceGate, SourceSnapshot,
};
use workloop_core::mergeability::{
    ConflictDisposition, ConflictEpisode, ConflictEscalation, ConflictFixRequest,
    MAX_CONFLICT_PATH_CHARS, MAX_CONFLICT_PATHS, MAX_MERGEABILITY_REASON_CHARS, MergeabilityState,
    plan_conflict,
};
use workloop_core::observation::{
    Completeness, DeliveryId, DeliveryScope, HostActionStatus, Observation, ObservationFact,
    ReadSubject,
};
use workloop_core::projection;
use workloop_core::store::{Effect, Store};
use workloop_core::work::{HostTemplate, WorkloopConfig, handle_command, handle_observation};
use workloop_store::sqlite::SqliteStore;

const NOW: i64 = 1_700_000_000;

fn host() -> HostInstanceId {
    HostInstanceId::trusted("conflict-host")
}

fn repo() -> RepositoryRef {
    RepositoryRef::new(host(), RepositoryId::trusted("conflict-repo"))
}

fn rev(object: &str) -> CommitRevision {
    CommitRevision::new(repo(), object).unwrap()
}

fn change() -> ChangeRequestRef {
    ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-conflict"),
        display_number: Some(7),
    }
}

fn config() -> WorkloopConfig {
    WorkloopConfig {
        placement: Ok(workloop_core::placement::PlacementPolicy::default()),
        reviewer: workloop_core::stage::Reviewer::Both,
        review_arm_revisit_seconds: 3600,
        review_arm_debounce_seconds: 300,
        host: HostTemplate {
            adapter: AdapterId::trusted("fixture"),
            repository: repo(),
            contract_version: 1,
            actors: vec![RoleBinding {
                role: ActorRole::Publication,
                actor: HostActorRef {
                    host: host(),
                    actor: HostActorId::trusted("publisher"),
                },
                credential_ref: CredentialRef::trusted("default"),
            }],
        },
        declared_capabilities: BTreeSet::from([
            HostCapability::RepositoryRead,
            HostCapability::PushRef,
            HostCapability::ChangeRequestCreate,
            HostCapability::ChangeRequestRead,
            HostCapability::ChecksRead,
            HostCapability::ReviewFindingsRead,
            HostCapability::IssueRead,
        ]),
        lanes: LanePolicy::default(),
        required_checks: vec![],
        invariant_set: None,
        invariant_sets: vec![],
        invariant_set_error: None,
        allowed_effects: AllowedEffects {
            workspace_write: true,
            host_write: true,
            network: false,
        },
        budget: ExecutionBudget::default(),
        policy: WorkPolicy::default(),
    }
}

fn issue(number: u64) -> IssueRef {
    IssueRef {
        repository: repo(),
        issue: IssueId::trusted(format!("issue-{number}")),
        display_number: Some(number),
    }
}

fn submit(
    store: &SqliteStore,
    config: &WorkloopConfig,
    key: &str,
) -> workloop_core::domain::WorkId {
    submit_with_sources(store, config, key, vec![])
}

fn submit_with_sources(
    store: &SqliteStore,
    config: &WorkloopConfig,
    key: &str,
    sources: Vec<SourceSnapshot>,
) -> workloop_core::domain::WorkId {
    let decision = handle_command(
        store,
        config,
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("conflict-tests".into()),
            idempotency_key: key.into(),
            body: CommandBody::Submit {
                intent: "conflict repair contract".into(),
                sources,
                constraints: vec![],
                verification_argv: vec![],
                verification_writable_paths: vec![],
            },
        },
        NOW,
    )
    .unwrap();
    let CommandDecision::Accepted {
        work_id: Some(work_id),
        ..
    } = decision
    else {
        panic!("submit accepted: {decision:?}");
    };
    work_id
}

fn cmd(key: &str, body: CommandBody) -> CommandRequest {
    CommandRequest {
        actor: Actor {
            kind: ActorKind::Human,
            external_id: "operator".into(),
        },
        origin: Origin("conflict-tests".into()),
        idempotency_key: key.into(),
        body,
    }
}

/// A matching source read resolved the gate — the state the live
/// flow reaches through `ObservationFact::Issue`, staged directly so
/// the obligation tests stay on the resume path.
fn satisfy_source_gate(store: &SqliteStore, work_id: &workloop_core::domain::WorkId) {
    store
        .transact(|tx| {
            let mut work = tx.work(work_id)?.expect("work");
            let expected = work.version;
            work.source_gate = SourceGate::Matches;
            tx.apply(&Effect::UpdateWork { work, expected })
        })
        .unwrap();
}

fn work_version(store: &SqliteStore, work_id: &workloop_core::domain::WorkId) -> u64 {
    store
        .transact(|tx| tx.work(work_id))
        .unwrap()
        .expect("work")
        .version
}

fn resume_cmd(
    key: &str,
    work_id: &workloop_core::domain::WorkId,
    version: u64,
    execution_id: workloop_core::domain::ExecutionId,
) -> CommandRequest {
    cmd(
        key,
        CommandBody::Resume {
            work_id: work_id.clone(),
            expected_work_version: version,
            execution_id,
            note: None,
            override_invariant: None,
            rationale: None,
        },
    )
}

fn finish(store: &SqliteStore, work_id: &workloop_core::domain::WorkId) {
    store
        .transact(|tx| {
            let execution = tx.active_execution(work_id)?.expect("active execution");
            let mut next = execution.clone();
            next.state = ExecutionState::Succeeded;
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: execution.state,
            })?;
            tx.apply(&Effect::ReleaseSlot {
                execution_id: execution.id,
            })?;
            Ok(())
        })
        .unwrap();
}

fn mergeability(
    event: &str,
    work_id: &workloop_core::domain::WorkId,
    target: DiffTarget,
    state: MergeabilityState,
    paths: &[&str],
) -> Observation {
    Observation {
        delivery: Some(DeliveryId {
            scope: DeliveryScope::Local,
            source: "conflict-test".into(),
            event_id: event.into(),
        }),
        subject_work_id: Some(work_id.clone()),
        subject_execution_id: None,
        fact: ObservationFact::Mergeability {
            target,
            state,
            conflicting_paths: paths.iter().map(|p| (*p).to_string()).collect(),
            reason: (state == MergeabilityState::Unknown).then(|| "host unknown".into()),
        },
        observed_unix_seconds: NOW,
    }
}

#[test]
fn an_episode_identity_binds_both_revisions() {
    let episode = ConflictEpisode::new(change(), rev("head-1"), rev("base-2")).unwrap();
    let request = ConflictFixRequest::new(episode.clone(), vec!["src/a.rs".into()]);
    assert_eq!(request.role(), InvocationRole::Fix);
    assert_eq!(request.source_revision().object, "head-1");
    assert_eq!(request.target_revision().object, "base-2");
    assert_eq!(
        request.payload["source_revision"],
        serde_json::json!(rev("head-1"))
    );
    assert_eq!(
        request.payload["target_revision"],
        serde_json::json!(rev("base-2"))
    );
    assert_eq!(request.payload["head"], serde_json::json!(rev("head-1")));
    assert_eq!(request.payload["base"], serde_json::json!(rev("base-2")));
    assert_eq!(request.payload["episode_id"], episode.episode_id());

    // A different base tip on the same head is a different episode.
    let advanced = ConflictEpisode::new(change(), rev("head-1"), rev("base-3")).unwrap();
    assert_ne!(episode.episode_id(), advanced.episode_id());
}

#[test]
fn a_conflict_without_a_bindable_pair_escalates_with_its_paths() {
    let target = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: None,
        target_revision: None,
    };
    let disposition = plan_conflict(
        Some(&target),
        MergeabilityState::Conflicting,
        &["src/a.rs".into(), "src/b.rs".into()],
        None,
    );
    let ConflictDisposition::Escalate(escalation) = disposition else {
        panic!("missing base must escalate, got {disposition:?}");
    };
    assert_eq!(escalation.paths, ["src/a.rs", "src/b.rs"]);
    assert!(escalation.reason.contains("source and target revision"));
}

#[test]
fn a_conflict_mints_one_fix_request_and_repeats_do_not_mint_again() {
    let store = SqliteStore::in_memory(2).unwrap();
    let config = config();
    let work_id = submit(&store, &config, "conflict-work");
    finish(&store, &work_id);
    let target = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: Some(rev("base-2")),
        target_revision: Some(rev("base-2")),
    };
    handle_observation(
        &store,
        &config,
        &mergeability(
            "conflict-1",
            &work_id,
            target.clone(),
            MergeabilityState::Conflicting,
            &["src/a.rs", "src/b.rs"],
        ),
        NOW,
    )
    .unwrap();

    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(requests.len(), 1, "one bounded fix request: {requests:?}");
    let request = &requests[0];
    assert_eq!(request.role, InvocationRole::Fix);
    assert_eq!(
        request.payload["kind"],
        serde_json::json!("conflict_repair")
    );
    assert_eq!(
        request.payload["source_revision"],
        serde_json::json!(rev("head-1"))
    );
    assert_eq!(
        request.payload["target_revision"],
        serde_json::json!(rev("base-2"))
    );
    assert_eq!(
        request.payload["conflicting_paths"],
        serde_json::json!(["src/a.rs", "src/b.rs"])
    );

    // The steady conflicted state is the same episode even under a new
    // delivery identity: it must not mint a second trigger.
    handle_observation(
        &store,
        &config,
        &mergeability(
            "conflict-2",
            &work_id,
            target.clone(),
            MergeabilityState::Conflicting,
            &["src/a.rs", "src/b.rs"],
        ),
        NOW + 1,
    )
    .unwrap();
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(
        requests.len(),
        1,
        "the steady conflict stays idempotent: {requests:?}"
    );
    let executions = store
        .transact(|tx| tx.executions_for_work(&work_id))
        .unwrap();
    assert_eq!(executions.len(), 2, "one terminal + one repair successor");

    // Complete the first repair, then advance the target tip: the
    // advanced base is a new episode and may trigger a fresh repair.
    finish(&store, &work_id);
    let advanced = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: Some(rev("base-3")),
        target_revision: Some(rev("base-3")),
    };
    handle_observation(
        &store,
        &config,
        &mergeability(
            "conflict-3",
            &work_id,
            advanced,
            MergeabilityState::Conflicting,
            &["src/a.rs"],
        ),
        NOW + 2,
    )
    .unwrap();
    let executions = store
        .transact(|tx| tx.executions_for_work(&work_id))
        .unwrap();
    assert_eq!(executions.len(), 3, "advanced base is a new episode");
}

#[test]
fn an_unbindable_conflict_escalates_to_attention_with_paths() {
    let store = SqliteStore::in_memory(2).unwrap();
    let config = config();
    let work_id = submit(&store, &config, "conflict-unbindable");
    finish(&store, &work_id);
    let target = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: None,
        target_revision: None,
    };
    handle_observation(
        &store,
        &config,
        &mergeability(
            "unbindable-1",
            &work_id,
            target,
            MergeabilityState::Conflicting,
            &["src/a.rs", "src/b.rs"],
        ),
        NOW,
    )
    .unwrap();

    let executions = store
        .transact(|tx| tx.executions_for_work(&work_id))
        .unwrap();
    let current = executions.last().expect("escalation execution");
    assert_eq!(current.state, ExecutionState::Paused);
    let reason = current.pause_reason.as_deref().unwrap_or_default();
    assert!(reason.contains("src/a.rs"), "{reason}");
    assert!(reason.contains("src/b.rs"), "{reason}");

    // A steady unbindable conflict is still one episode: another scan
    // must not stack a second paused successor.
    let target = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: None,
        target_revision: None,
    };
    handle_observation(
        &store,
        &config,
        &mergeability(
            "unbindable-2",
            &work_id,
            target,
            MergeabilityState::Conflicting,
            &["src/a.rs", "src/b.rs"],
        ),
        NOW + 1,
    )
    .unwrap();
    assert_eq!(
        store
            .transact(|tx| tx.executions_for_work(&work_id))
            .unwrap()
            .len(),
        2,
        "the steady unbindable conflict does not escalate twice"
    );

    let attention = store
        .transact(|tx| projection::attention(tx, Some(&work_id), NOW))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value, .. } = attention else {
        panic!("attention projection found");
    };
    assert_eq!(value.len(), 1, "one conflict escalation: {value:?}");
    assert_eq!(value[0].reason, "paused_judgment");
}

#[test]
fn an_automatic_time_exhausted_work_escalates_a_conflict_instead_of_failing_terminal() {
    let store = SqliteStore::in_memory(2).unwrap();
    let config = config();
    let work_id = submit(&store, &config, "conflict-timeout");
    finish(&store, &work_id);
    // First dispatch was more than the default four hours ago, so the
    // Work-wide automatic-time budget is already spent when the merge
    // is observed now.
    store
        .transact(|tx| {
            let mut usage = tx
                .work_usage(&work_id)?
                .unwrap_or_else(|| WorkUsage::new(&work_id));
            usage.first_dispatch_unix_seconds = Some(NOW - 5 * 3600);
            tx.apply(&Effect::UpdateWorkUsage { usage })?;
            Ok(())
        })
        .unwrap();
    let target = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: Some(rev("base-2")),
        target_revision: Some(rev("base-2")),
    };
    handle_observation(
        &store,
        &config,
        &mergeability(
            "conflict-timeout-1",
            &work_id,
            target,
            MergeabilityState::Conflicting,
            &["src/a.rs"],
        ),
        NOW,
    )
    .unwrap();

    // The exhausted budget forbids a new automatic dispatch, but the
    // conflict is never terminally failed with a bare budget code: it
    // is held for an operator decision carrying the conflict paths.
    assert_eq!(
        store.transact(|tx| tx.pending_requests()).unwrap().len(),
        0,
        "no Fix request is admitted past the automatic-time ceiling"
    );
    let executions = store
        .transact(|tx| tx.executions_for_work(&work_id))
        .unwrap();
    assert!(
        executions
            .iter()
            .all(|execution| execution.state != ExecutionState::Failed),
        "the completed Work is not failed with automatic_time_exhausted: {executions:?}"
    );
    let current = executions.last().expect("escalation execution");
    assert_eq!(current.state, ExecutionState::Paused);
    let reason = current.pause_reason.as_deref().unwrap_or_default();
    assert!(reason.contains("automatic time"), "{reason}");
    assert!(reason.contains("src/a.rs"), "{reason}");
}

#[test]
fn a_fix_budget_exhausted_work_escalates_a_conflict_with_its_paths() {
    let store = SqliteStore::in_memory(2).unwrap();
    let config = config();
    let work_id = submit(&store, &config, "conflict-fix-bound");
    finish(&store, &work_id);
    // The Work-wide fix bound is already spent when the merge is
    // observed: admission would hold the successor under a bare
    // `fix_budget_exhausted`, but the recorded episode never
    // re-triggers — the hold must carry the conflict cause and paths.
    store
        .transact(|tx| {
            let mut usage = tx
                .work_usage(&work_id)?
                .unwrap_or_else(|| WorkUsage::new(&work_id));
            usage.fix_invocations_used = config.policy.max_fix_invocations;
            tx.apply(&Effect::UpdateWorkUsage { usage })?;
            Ok(())
        })
        .unwrap();
    let target = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: Some(rev("base-2")),
        target_revision: Some(rev("base-2")),
    };
    handle_observation(
        &store,
        &config,
        &mergeability(
            "conflict-fix-bound-1",
            &work_id,
            target,
            MergeabilityState::Conflicting,
            &["src/a.rs"],
        ),
        NOW,
    )
    .unwrap();

    assert_eq!(
        store.transact(|tx| tx.pending_requests()).unwrap().len(),
        0,
        "no Fix request is admitted past the Work-wide fix bound"
    );
    let executions = store
        .transact(|tx| tx.executions_for_work(&work_id))
        .unwrap();
    let current = executions.last().expect("escalation execution");
    assert_eq!(current.state, ExecutionState::Paused);
    let reason = current.pause_reason.as_deref().unwrap_or_default();
    assert!(reason.contains("fix invocation"), "{reason}");
    assert!(reason.contains("src/a.rs"), "{reason}");
}

#[test]
fn a_conflict_while_the_active_execution_is_paused_is_recorded_not_dropped() {
    let store = SqliteStore::in_memory(2).unwrap();
    let config = config();
    let work_id = submit(&store, &config, "conflict-paused");
    // A human-held pause already carries its own recorded reason: the
    // new conflict episode must not overwrite it — but it must not
    // drop silently either, since an identical re-observation dedupes
    // at ingest and could never mint the hold again.
    store
        .transact(|tx| {
            let execution = tx.active_execution(&work_id)?.expect("active execution");
            let mut next = execution.clone();
            next.state = ExecutionState::Paused;
            next.pause_reason = Some("repair: earlier operator hold".into());
            next.repair_prerequisites = vec![RepairPrerequisite::OperatorDecision];
            next.paused_since_unix_seconds = Some(NOW);
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: execution.state,
            })?;
            Ok(())
        })
        .unwrap();
    let target = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: Some(rev("base-2")),
        target_revision: Some(rev("base-2")),
    };
    handle_observation(
        &store,
        &config,
        &mergeability(
            "conflict-paused-1",
            &work_id,
            target,
            MergeabilityState::Conflicting,
            &["src/c.rs"],
        ),
        NOW + 1,
    )
    .unwrap();

    // No repair is minted and the held pause keeps its recorded path…
    let executions = store
        .transact(|tx| tx.executions_for_work(&work_id))
        .unwrap();
    assert_eq!(executions.len(), 1);
    let current = &executions[0];
    assert_eq!(current.state, ExecutionState::Paused);
    assert_eq!(
        current.pause_reason.as_deref(),
        Some("repair: earlier operator hold")
    );
    assert_eq!(
        store.transact(|tx| tx.pending_requests()).unwrap().len(),
        0,
        "a held Work mints no automatic repair"
    );
    // …but the escalation is not dropped: the decision ledger carries
    // the conflict reason and paths.
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    assert_eq!(decisions.len(), 1, "one recorded escalation: {decisions:?}");
    let decision = &decisions[0];
    assert_eq!(decision.classification, "conflict_unresolvable");
    assert_eq!(
        decision.prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
    assert!(decision.detail.contains("src/c.rs"), "{}", decision.detail);
}

#[test]
fn a_conflict_while_the_active_execution_is_stopping_is_recorded_not_dropped() {
    let store = SqliteStore::in_memory(2).unwrap();
    let config = config();
    let work_id = submit(&store, &config, "conflict-stopping");
    store
        .transact(|tx| {
            let execution = tx.active_execution(&work_id)?.expect("active execution");
            let mut next = execution.clone();
            next.state = ExecutionState::Stopping;
            next.desired_action = Some(DesiredAction::Pause);
            next.pause_reason = Some("repair: earlier operator hold".into());
            next.repair_prerequisites = vec![RepairPrerequisite::OperatorDecision];
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: execution.state,
            })?;
            Ok(())
        })
        .unwrap();
    let target = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: Some(rev("base-2")),
        target_revision: Some(rev("base-2")),
    };
    handle_observation(
        &store,
        &config,
        &mergeability(
            "conflict-stopping-1",
            &work_id,
            target,
            MergeabilityState::Conflicting,
            &["src/d.rs"],
        ),
        NOW + 1,
    )
    .unwrap();

    let executions = store
        .transact(|tx| tx.executions_for_work(&work_id))
        .unwrap();
    assert_eq!(executions.len(), 1);
    let current = &executions[0];
    assert_eq!(current.state, ExecutionState::Stopping);
    assert_eq!(
        current.pause_reason.as_deref(),
        Some("repair: earlier operator hold")
    );
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    assert_eq!(decisions.len(), 1, "one recorded escalation: {decisions:?}");
    let decision = &decisions[0];
    assert_eq!(decision.classification, "conflict_unresolvable");
    assert!(decision.detail.contains("src/d.rs"), "{}", decision.detail);
}

#[test]
fn a_conflict_escalation_for_a_reclaimed_issue_records_the_hold() {
    let store = SqliteStore::in_memory(4).unwrap();
    let config = config();
    let source = |number: u64| SourceSnapshot {
        issue: issue(number),
        source_revision: "rev-1".into(),
        content_digest: "digest-1".into(),
    };
    // The completed Work's issue claim was released at terminal
    // settlement; a newer Work now owns it — the exact state an
    // escalation arrives into.
    let owner = submit_with_sources(&store, &config, "conflict-owner-1", vec![source(7)]);
    finish(&store, &owner);
    store
        .transact(|tx| {
            tx.apply(&Effect::ReleaseIssueClaims {
                work_id: owner.clone(),
            })
        })
        .unwrap();
    let holder = submit_with_sources(&store, &config, "conflict-owner-2", vec![source(7)]);
    assert_eq!(
        store.transact(|tx| tx.issue_claim(&issue(7))).unwrap(),
        Some(holder.clone()),
        "the newer Work owns the reclaimed issue"
    );

    // An unbindable conflict for the completed Work escalates: the
    // paused successor holds no claims, so the ingest must not roll
    // back on the owner row — the hold is recorded, the claim stays.
    let target = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: None,
        target_revision: None,
    };
    handle_observation(
        &store,
        &config,
        &mergeability(
            "conflict-owner-esc",
            &owner,
            target,
            MergeabilityState::Conflicting,
            &["src/a.rs"],
        ),
        NOW + 1,
    )
    .unwrap();
    let executions = store.transact(|tx| tx.executions_for_work(&owner)).unwrap();
    let current = executions.last().expect("escalation successor");
    assert_eq!(current.state, ExecutionState::Paused);
    let reason = current.pause_reason.as_deref().unwrap_or_default();
    assert!(reason.contains("src/a.rs"), "{reason}");
    assert_eq!(
        store.transact(|tx| tx.issue_claim(&issue(7))).unwrap(),
        Some(holder),
        "the live Work's claim is untouched by the escalation"
    );
}

#[test]
fn a_conflict_while_paused_surfaces_attention_with_the_conflict_detail() {
    let store = SqliteStore::in_memory(2).unwrap();
    let config = config();
    let work_id = submit(&store, &config, "conflict-paused-attention");
    store
        .transact(|tx| {
            let execution = tx.active_execution(&work_id)?.expect("active execution");
            let mut next = execution.clone();
            next.state = ExecutionState::Paused;
            next.pause_reason = Some("repair: earlier operator hold".into());
            next.repair_prerequisites = vec![RepairPrerequisite::OperatorDecision];
            next.paused_since_unix_seconds = Some(NOW);
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: execution.state,
            })?;
            Ok(())
        })
        .unwrap();
    // The earlier hold's attention was already acknowledged — the new
    // conflict episode must still reach the operator with its own
    // reason and paths.
    let acknowledged = store
        .transact(|tx| projection::attention(tx, Some(&work_id), NOW))
        .unwrap();
    let workloop_core::projection::QueryResult::Found {
        value: acknowledged,
        ..
    } = acknowledged
    else {
        panic!("attention projection found");
    };
    for view in &acknowledged {
        assert_eq!(view.reason, "paused_judgment");
        store
            .transact(|tx| {
                tx.apply(&Effect::InsertAttentionAck {
                    work_id: work_id.clone(),
                    attention_id: view.attention_id.clone(),
                    actor_id: "operator".into(),
                })
            })
            .unwrap();
    }
    let target = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: Some(rev("base-2")),
        target_revision: Some(rev("base-2")),
    };
    handle_observation(
        &store,
        &config,
        &mergeability(
            "conflict-paused-attention-1",
            &work_id,
            target,
            MergeabilityState::Conflicting,
            &["src/c.rs"],
        ),
        NOW + 1,
    )
    .unwrap();

    let attention = store
        .transact(|tx| projection::attention(tx, Some(&work_id), NOW + 2))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value, .. } = attention else {
        panic!("attention projection found");
    };
    let conflict = value
        .iter()
        .find(|view| view.reason == "conflict_unresolvable")
        .unwrap_or_else(|| panic!("the escalated conflict surfaces on Attention: {value:?}"));
    assert!(
        conflict.evidence.iter().any(|e| e.contains("src/c.rs")),
        "the surfaced attention carries the conflict paths: {conflict:?}"
    );
}

#[test]
fn a_moved_conflict_escalation_does_not_double_surface() {
    let store = SqliteStore::in_memory(2).unwrap();
    let config = config();
    let work_id = submit(&store, &config, "conflict-moved-attention");
    // An unbindable conflict on an active Execution escalates by moving
    // it: the pause reason already carries the detail, so the decision
    // ledger entry must not mint a second Attention for the same hold.
    let target = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: None,
        target_revision: None,
    };
    handle_observation(
        &store,
        &config,
        &mergeability(
            "conflict-moved-attention-1",
            &work_id,
            target,
            MergeabilityState::Conflicting,
            &["src/e.rs"],
        ),
        NOW,
    )
    .unwrap();

    let executions = store
        .transact(|tx| tx.executions_for_work(&work_id))
        .unwrap();
    let current = executions.last().expect("escalation execution");
    assert_eq!(current.state, ExecutionState::Paused);
    let reason = current.pause_reason.as_deref().unwrap_or_default();
    assert!(reason.contains("src/e.rs"), "{reason}");

    let attention = store
        .transact(|tx| projection::attention(tx, Some(&work_id), NOW))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value, .. } = attention else {
        panic!("attention projection found");
    };
    assert_eq!(value.len(), 1, "one surfaced hold: {value:?}");
    assert_eq!(value[0].reason, "paused_judgment");
}

/// #816: an unbindable conflict escalated over an `uncertain`
/// Execution carrying a recorded `fail` intent supersedes that intent
/// with the repair pause — the fail's recorded cause goes with the
/// intent rather than lingering on the now-pause-bound record.
#[test]
fn a_conflict_escalation_drops_the_superseded_fail_cause() {
    let store = SqliteStore::in_memory(2).unwrap();
    let config = config();
    let work_id = submit(&store, &config, "conflict-uncertain-fail");
    // The shape a fail stop intent leaves on an unverifiable writer:
    // `uncertain` + `desired=fail` + its recorded cause (#816).
    store
        .transact(|tx| {
            let execution = tx.active_execution(&work_id)?.expect("active execution");
            let mut next = execution.clone();
            next.state = ExecutionState::Uncertain;
            next.desired_action = Some(DesiredAction::Fail);
            next.stop_cause = Some("automatic_time_exhausted".into());
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: execution.state,
            })
        })
        .unwrap();
    let target = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: None,
        target_revision: None,
    };
    handle_observation(
        &store,
        &config,
        &mergeability(
            "conflict-uncertain-fail-1",
            &work_id,
            target,
            MergeabilityState::Conflicting,
            &["src/a.rs", "src/b.rs"],
        ),
        NOW,
    )
    .unwrap();

    let e = store
        .transact(|tx| tx.active_execution(&work_id))
        .unwrap()
        .expect("active execution");
    assert_eq!(e.state, ExecutionState::Uncertain);
    assert_eq!(
        e.desired_action,
        Some(DesiredAction::Pause),
        "the escalation supersedes the recorded fail intent"
    );
    assert_eq!(
        e.stop_cause, None,
        "the superseded intent's cause goes with it"
    );
}

#[test]
fn a_resolved_conflict_escalation_does_not_resurface_after_resume() {
    let store = SqliteStore::in_memory(2).unwrap();
    let config = config();
    let work_id = submit(&store, &config, "conflict-resume-attention");
    store
        .transact(|tx| {
            let execution = tx.active_execution(&work_id)?.expect("active execution");
            let mut next = execution.clone();
            next.state = ExecutionState::Paused;
            next.pause_reason = Some("repair: earlier operator hold".into());
            next.repair_prerequisites = vec![RepairPrerequisite::OperatorDecision];
            next.paused_since_unix_seconds = Some(NOW);
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: execution.state,
            })?;
            Ok(())
        })
        .unwrap();
    let target = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: Some(rev("base-2")),
        target_revision: Some(rev("base-2")),
    };
    handle_observation(
        &store,
        &config,
        &mergeability(
            "conflict-resume-attention-1",
            &work_id,
            target,
            MergeabilityState::Conflicting,
            &["src/c.rs"],
        ),
        NOW + 1,
    )
    .unwrap();
    let attention = store
        .transact(|tx| projection::attention(tx, Some(&work_id), NOW + 2))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value, .. } = attention else {
        panic!("attention projection found");
    };
    assert!(
        value.iter().any(|v| v.reason == "conflict_unresolvable"),
        "the held escalation surfaces while the Execution stays paused: {value:?}"
    );

    // The operator resumes the paused Execution: the hold clears, the
    // execution requeues — production `paused_requeue_effects` also
    // re-stamps `enqueued_seq`, retiring the queue generation the
    // escalation was recorded under. The recorded decision no longer
    // describes an escalation that could not move the Execution, so it
    // must not resurface as a ghost Attention for the rest of its
    // lifetime.
    store
        .transact(|tx| {
            let execution = tx.active_execution(&work_id)?.expect("active execution");
            let mut next = execution.clone();
            next.state = ExecutionState::Queued;
            next.enqueued_seq = tx.alloc_seq()?;
            next.pause_reason = None;
            next.repair_prerequisites = vec![];
            next.paused_since_unix_seconds = None;
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: execution.state,
            })?;
            Ok(())
        })
        .unwrap();
    let attention = store
        .transact(|tx| projection::attention(tx, Some(&work_id), NOW + 3))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value, .. } = attention else {
        panic!("attention projection found");
    };
    assert!(
        value.iter().all(|v| v.reason != "conflict_unresolvable"),
        "a resolved escalation does not resurface after resume: {value:?}"
    );
}

#[test]
fn host_reported_conflict_paths_are_bounded_before_they_reach_durable_state() {
    // The host controls the path list: an over-limit report must be
    // trimmed to the same bound the human-facing pause reason applies
    // before it reaches the request payload, the escalation record, or
    // the worker prompt — an unbounded report cannot grow durable
    // state or the prompt without bound.
    let episode = ConflictEpisode::new(change(), rev("head-1"), rev("base-2")).unwrap();
    let paths: Vec<String> = (0..40).map(|i| format!("src/path-{i:02}.rs")).collect();
    let request = ConflictFixRequest::new(episode, paths);
    assert_eq!(request.paths.len(), MAX_CONFLICT_PATHS);
    assert_eq!(
        request.payload["conflicting_paths"],
        serde_json::json!(request.paths),
        "the payload carries the same bounded set"
    );

    // The character cap drops a single over-long entry but keeps the
    // smaller ones that still fit within the bound.
    let paths = vec![
        "x".repeat(MAX_CONFLICT_PATH_CHARS + 1),
        "src/kept.rs".into(),
    ];
    let request = ConflictFixRequest::new(
        ConflictEpisode::new(change(), rev("head-1"), rev("base-2")).unwrap(),
        paths,
    );
    assert_eq!(request.paths, ["src/kept.rs"]);

    // An unbindable conflict escalates under the same bound.
    let target = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: None,
        target_revision: None,
    };
    let paths: Vec<String> = (0..40).map(|i| format!("src/path-{i:02}.rs")).collect();
    let ConflictDisposition::Escalate(escalation) =
        plan_conflict(Some(&target), MergeabilityState::Conflicting, &paths, None)
    else {
        panic!("missing base must escalate");
    };
    assert_eq!(escalation.paths.len(), MAX_CONFLICT_PATHS);
}

#[test]
fn a_stored_mergeability_fact_is_bounded_at_the_ingest_boundary() {
    // The ingest boundary — not the producer — is the choke point: a
    // Mergeability fact carrying an over-limit path list and a giant
    // reason must be stored only in bounded form, so any producer that
    // skips adapter-side construction is still covered.
    let store = SqliteStore::in_memory(2).unwrap();
    let config = config();
    let work_id = submit(&store, &config, "mergeability-sink-bound");
    let target = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: Some(rev("base-2")),
        target_revision: Some(rev("base-2")),
    };
    let path_strings: Vec<String> = (0..40).map(|i| format!("src/path-{i:02}.rs")).collect();
    let path_refs: Vec<&str> = path_strings.iter().map(String::as_str).collect();
    let mut obs = mergeability(
        "sink-bound-1",
        &work_id,
        target,
        MergeabilityState::Conflicting,
        &path_refs,
    );
    if let ObservationFact::Mergeability { reason, .. } = &mut obs.fact {
        *reason = Some("r".repeat(MAX_CONFLICT_PATH_CHARS * 2));
    }
    handle_observation(&store, &config, &obs, NOW + 1).unwrap();

    let stored = store
        .transact(|tx| tx.observations_for_work(&work_id))
        .unwrap();
    let ObservationFact::Mergeability {
        conflicting_paths,
        reason,
        ..
    } = &stored
        .iter()
        .find(|o| matches!(o.fact, ObservationFact::Mergeability { .. }))
        .expect("mergeability observation recorded")
        .fact
    else {
        unreachable!()
    };
    assert!(conflicting_paths.len() <= MAX_CONFLICT_PATHS);
    assert!(
        conflicting_paths
            .iter()
            .map(|p| p.chars().count())
            .sum::<usize>()
            <= MAX_CONFLICT_PATH_CHARS
    );
    assert_eq!(
        reason.as_deref().map(|r| r.chars().count()),
        Some(MAX_CONFLICT_PATH_CHARS),
        "the stored reason is truncated at the ingest boundary"
    );
}

#[test]
fn a_stored_review_or_host_read_reason_is_bounded_at_the_ingest_boundary() {
    // The ingest boundary — not the producer — is the choke point for
    // completeness reasons too: gh-derived ApiError detail runs to
    // 64 MiB of raw stdout/stderr including control characters, and a
    // Review/HostRead fact carrying it must be stored only in bounded
    // form, whatever producer delivered it (#795 shadow verdict).
    let store = SqliteStore::in_memory(4).unwrap();
    let config = config();
    let work_id = submit(&store, &config, "completeness-sink-bound");
    let hostile = format!(
        "read failed: {}\nforged-line",
        "r".repeat(MAX_MERGEABILITY_REASON_CHARS * 2)
    );
    let target = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: None,
        target_revision: None,
    };
    handle_observation(
        &store,
        &config,
        &Observation {
            delivery: Some(DeliveryId {
                scope: DeliveryScope::Local,
                source: "conflict-test".into(),
                event_id: "review-unavail-1".into(),
            }),
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::Review {
                target: target.clone(),
                source: "github.reviews".into(),
                source_revision: None,
                completeness: Completeness::Unavailable {
                    reason: hostile.clone(),
                },
                occurrences: vec![],
            },
            observed_unix_seconds: NOW,
        },
        NOW + 1,
    )
    .unwrap();
    handle_observation(
        &store,
        &config,
        &Observation {
            delivery: Some(DeliveryId {
                scope: DeliveryScope::Local,
                source: "conflict-test".into(),
                event_id: "host-read-unavail-1".into(),
            }),
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::HostRead {
                subject: ReadSubject::Head {
                    repository: repo(),
                    branch: "work/completeness-sink-bound".into(),
                },
                revision: None,
                subject_version: 0,
                actor: HostActorRef {
                    host: host(),
                    actor: HostActorId::trusted("github.poll"),
                },
                completeness: Completeness::Partial {
                    reason: hostile.clone(),
                },
            },
            observed_unix_seconds: NOW,
        },
        NOW + 1,
    )
    .unwrap();

    let stored = store
        .transact(|tx| tx.observations_for_work(&work_id))
        .unwrap();
    let reasons: Vec<String> = stored
        .iter()
        .filter_map(|o| match &o.fact {
            ObservationFact::Review { completeness, .. }
            | ObservationFact::HostRead { completeness, .. } => match completeness {
                Completeness::Partial { reason } | Completeness::Unavailable { reason } => {
                    Some(reason.clone())
                }
                Completeness::Complete => None,
            },
            _ => None,
        })
        .collect();
    assert_eq!(
        reasons.len(),
        2,
        "one Review and one HostRead reason recorded: {stored:?}"
    );
    for reason in &reasons {
        assert!(
            reason.chars().count() <= MAX_MERGEABILITY_REASON_CHARS,
            "the stored reason is truncated at the ingest boundary: {} chars",
            reason.chars().count()
        );
        assert!(
            !reason.chars().any(|c| c.is_control()),
            "the stored reason carries no control characters: {reason:?}"
        );
        assert!(
            reason.starts_with("read failed: "),
            "the bounded reason keeps the endpoint label: {reason:?}"
        );
    }
}

#[test]
fn a_stored_host_action_result_reason_is_bounded_at_the_ingest_boundary() {
    // HostActionResult status reasons are the same untrusted class:
    // the adapter feeds raw ApiError transport detail into Failed/
    // Unknown reasons (up to the 64 MiB capture, control characters
    // included), so the ingest boundary — not the producer — must be
    // the choke point for every producer (#795 shadow verdict).
    let store = SqliteStore::in_memory(4).unwrap();
    let config = config();
    let work_id = submit(&store, &config, "action-result-sink-bound");
    let hostile = format!(
        "write failed: {}\nforged-line",
        "r".repeat(MAX_MERGEABILITY_REASON_CHARS * 2)
    );
    for (index, status) in [
        HostActionStatus::Failed {
            reason: hostile.clone(),
        },
        HostActionStatus::Unknown {
            reason: hostile.clone(),
        },
    ]
    .into_iter()
    .enumerate()
    {
        handle_observation(
            &store,
            &config,
            &Observation {
                delivery: Some(DeliveryId {
                    scope: DeliveryScope::Local,
                    source: "conflict-test".into(),
                    event_id: format!("action-result-{index}"),
                }),
                subject_work_id: Some(work_id.clone()),
                subject_execution_id: None,
                fact: ObservationFact::HostActionResult {
                    action_id: format!("act-{index}"),
                    authenticated_actor: None,
                    status,
                    effects: vec![],
                },
                observed_unix_seconds: NOW,
            },
            NOW + 1,
        )
        .unwrap();
    }

    let stored = store
        .transact(|tx| tx.observations_for_work(&work_id))
        .unwrap();
    let reasons: Vec<String> = stored
        .iter()
        .filter_map(|o| match &o.fact {
            ObservationFact::HostActionResult {
                status: HostActionStatus::Failed { reason } | HostActionStatus::Unknown { reason },
                ..
            } => Some(reason.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        reasons.len(),
        2,
        "one Failed and one Unknown reason recorded: {stored:?}"
    );
    for reason in &reasons {
        assert!(
            reason.chars().count() <= MAX_MERGEABILITY_REASON_CHARS,
            "the stored reason is truncated at the ingest boundary: {} chars",
            reason.chars().count()
        );
        assert!(
            !reason.chars().any(|c| c.is_control()),
            "the stored reason carries no control characters: {reason:?}"
        );
        assert!(
            reason.starts_with("write failed: "),
            "the bounded reason keeps the failure label: {reason:?}"
        );
    }
}

#[test]
fn a_prior_episode_escalation_does_not_resurface_after_a_later_pause() {
    let store = SqliteStore::in_memory(2).unwrap();
    let config = config();
    let work_id = submit(&store, &config, "conflict-ghost-attention");
    store
        .transact(|tx| {
            let execution = tx.active_execution(&work_id)?.expect("active execution");
            let mut next = execution.clone();
            next.state = ExecutionState::Paused;
            next.pause_reason = Some("repair: earlier operator hold".into());
            next.repair_prerequisites = vec![RepairPrerequisite::OperatorDecision];
            next.paused_since_unix_seconds = Some(NOW);
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: execution.state,
            })?;
            Ok(())
        })
        .unwrap();
    let target = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: Some(rev("base-2")),
        target_revision: Some(rev("base-2")),
    };
    handle_observation(
        &store,
        &config,
        &mergeability(
            "conflict-ghost-1",
            &work_id,
            target,
            MergeabilityState::Conflicting,
            &["src/c.rs"],
        ),
        NOW + 1,
    )
    .unwrap();
    let attention = store
        .transact(|tx| projection::attention(tx, Some(&work_id), NOW + 2))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value, .. } = attention else {
        panic!("attention projection found");
    };
    assert!(
        value.iter().any(|v| v.reason == "conflict_unresolvable"),
        "the held escalation surfaces while the Execution stays paused: {value:?}"
    );

    // The operator resumes: the real resume re-stamps `enqueued_seq`,
    // so the recorded decision belongs to the hold that just cleared.
    // A later pause for an unrelated reason is a new episode — the old
    // decision must not resurface as a ghost Attention on it.
    store
        .transact(|tx| {
            let execution = tx.active_execution(&work_id)?.expect("active execution");
            let mut next = execution.clone();
            next.state = ExecutionState::Queued;
            next.pause_reason = None;
            next.repair_prerequisites = vec![];
            next.paused_since_unix_seconds = None;
            next.enqueued_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: execution.state,
            })?;
            Ok(())
        })
        .unwrap();
    store
        .transact(|tx| {
            let execution = tx.active_execution(&work_id)?.expect("active execution");
            let mut next = execution.clone();
            next.state = ExecutionState::Paused;
            next.pause_reason = Some("budget exhausted: needs top-up".into());
            next.repair_prerequisites = vec![RepairPrerequisite::OperatorDecision];
            next.paused_since_unix_seconds = Some(NOW + 3);
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: execution.state,
            })?;
            Ok(())
        })
        .unwrap();
    let attention = store
        .transact(|tx| projection::attention(tx, Some(&work_id), NOW + 4))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value, .. } = attention else {
        panic!("attention projection found");
    };
    assert!(
        value.iter().all(|v| v.reason != "conflict_unresolvable"),
        "a prior-episode escalation does not resurface on a later hold: {value:?}"
    );

    // A fresh conflict during the new hold is a decision recorded after
    // the latest queueing: it still surfaces on its own.
    handle_observation(
        &store,
        &config,
        &mergeability(
            "conflict-ghost-2",
            &work_id,
            DiffTarget {
                change: change(),
                head: rev("head-1"),
                base: Some(rev("base-3")),
                target_revision: Some(rev("base-3")),
            },
            MergeabilityState::Conflicting,
            &["src/d.rs"],
        ),
        NOW + 5,
    )
    .unwrap();
    let attention = store
        .transact(|tx| projection::attention(tx, Some(&work_id), NOW + 6))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value, .. } = attention else {
        panic!("attention projection found");
    };
    assert!(
        value.iter().any(|v| v.reason == "conflict_unresolvable"),
        "a conflict in the current hold still surfaces: {value:?}"
    );
}

/// #830: a conflict episode escalated because admission was blocked
/// still owes the Work its bounded repair. The obligation rides the
/// recorded decision's signature, and `resume` — the operator's formal
/// intervention — re-evaluates it once the blocker clears.
#[test]
fn a_blocked_conflict_obligation_repairs_after_budget_extension_and_resume() {
    let store = SqliteStore::in_memory(2).unwrap();
    let config = config();
    let work_id = submit(&store, &config, "conflict-obligation");
    finish(&store, &work_id);
    // The Work-wide automatic-time budget is spent when the conflict is
    // observed: the repair cannot be admitted, so the episode escalates
    // instead of terminally failing the completed Work.
    store
        .transact(|tx| {
            let mut usage = tx
                .work_usage(&work_id)?
                .unwrap_or_else(|| WorkUsage::new(&work_id));
            usage.first_dispatch_unix_seconds = Some(NOW - 5 * 3600);
            tx.apply(&Effect::UpdateWorkUsage { usage })?;
            Ok(())
        })
        .unwrap();
    let target = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: Some(rev("base-2")),
        target_revision: Some(rev("base-2")),
    };
    handle_observation(
        &store,
        &config,
        &mergeability(
            "conflict-ob-1",
            &work_id,
            target.clone(),
            MergeabilityState::Conflicting,
            &["src/a.rs"],
        ),
        NOW,
    )
    .unwrap();

    let executions = store
        .transact(|tx| tx.executions_for_work(&work_id))
        .unwrap();
    let blocked = executions.last().expect("escalation successor");
    assert_eq!(blocked.state, ExecutionState::Paused);
    assert_eq!(
        store.transact(|tx| tx.pending_requests()).unwrap().len(),
        0,
        "the blocked admission mints no request"
    );

    // The obligation is durable: the decision signature rebuilds the
    // exact bounded request — the episode needs no fresh observation
    // and no moved revision to stay eligible.
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    let obligation = decisions
        .iter()
        .find(|d| {
            d.execution_id.as_ref() == Some(&blocked.id)
                && d.classification == "conflict_unresolvable"
        })
        .expect("the blocked admission records its obligation");
    let request = ConflictEscalation::obligation_request(
        obligation
            .signature
            .as_deref()
            .expect("the obligation signature"),
    )
    .expect("the recorded obligation rebinds a request");
    assert_eq!(request.source_revision().object, "head-1");
    assert_eq!(request.target_revision().object, "base-2");

    // A resume while the blocker still stands is refused with the
    // blocker named — the hold persists for the next intervention.
    let d = handle_command(
        &store,
        &config,
        &resume_cmd(
            "resume-too-early",
            &work_id,
            work_version(&store, &work_id),
            blocked.id.clone(),
        ),
        NOW + 1,
    )
    .unwrap();
    let CommandDecision::Rejected {
        reason,
        evidence,
        transient,
        ..
    } = &d
    else {
        panic!("a still-blocked obligation refuses the resume: {d:?}");
    };
    assert_eq!(*reason, RejectionCode::Ineligible);
    assert!(*transient, "a marker-state refusal persists no decision");
    assert!(
        evidence.iter().any(|e| e.contains("automatic time")),
        "the refusal names the standing blocker: {evidence:?}"
    );
    let still = store
        .transact(|tx| tx.execution(&blocked.id))
        .unwrap()
        .expect("blocked successor");
    assert_eq!(still.state, ExecutionState::Paused);

    // The operator clears the blocker and resumes: the recorded
    // obligation re-evaluates through the formal path — the resumed
    // lane IS the bounded repair.
    let d = handle_command(
        &store,
        &config,
        &cmd(
            "extend-1",
            CommandBody::ExtendBudget {
                work_id: work_id.clone(),
                expected_work_version: work_version(&store, &work_id),
                additional_seconds: 20_000,
                rationale: "admit the recorded conflict repair".into(),
            },
        ),
        NOW + 2,
    )
    .unwrap();
    assert!(
        matches!(d, CommandDecision::Accepted { .. }),
        "extend accepted: {d:?}"
    );
    let d = handle_command(
        &store,
        &config,
        &resume_cmd(
            "resume-1",
            &work_id,
            work_version(&store, &work_id),
            blocked.id.clone(),
        ),
        NOW + 3,
    )
    .unwrap();
    assert!(
        matches!(d, CommandDecision::Accepted { .. }),
        "resume accepted: {d:?}"
    );
    let armed = store
        .transact(|tx| tx.execution(&blocked.id))
        .unwrap()
        .expect("resumed successor");
    assert_eq!(armed.state, ExecutionState::Queued);
    assert_eq!(armed.next_role, Some(InvocationRole::Fix));
    assert_eq!(
        armed.input.input["kind"],
        serde_json::json!("conflict_repair"),
        "the resumed lane carries the recorded conflict payload"
    );

    // Admission mints exactly one Fix bound to the recorded pair.
    let admitted = store
        .transact(|tx| workloop_core::work::admit_queued(tx, &config, &blocked.id, NOW + 4))
        .unwrap();
    assert!(admitted.is_some(), "the armed repair admits");
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(requests.len(), 1, "one bounded repair mints: {requests:?}");
    let request = &requests[0];
    assert_eq!(request.role, InvocationRole::Fix);
    assert_eq!(request.execution_id, blocked.id);
    assert_eq!(
        request.payload["source_revision"],
        serde_json::json!(rev("head-1"))
    );
    assert_eq!(
        request.payload["target_revision"],
        serde_json::json!(rev("base-2"))
    );

    // Dedup is preserved: the steady conflicted pair — whether the
    // observation count or the armed payload witnesses it — still
    // never mints a second trigger for the same episode.
    handle_observation(
        &store,
        &config,
        &mergeability(
            "conflict-ob-2",
            &work_id,
            target,
            MergeabilityState::Conflicting,
            &["src/a.rs"],
        ),
        NOW + 5,
    )
    .unwrap();
    assert_eq!(
        store.transact(|tx| tx.pending_requests()).unwrap().len(),
        1,
        "the same episode mints no second repair"
    );
    assert_eq!(
        store
            .transact(|tx| tx.executions_for_work(&work_id))
            .unwrap()
            .len(),
        2,
        "no stacked successor for the fulfilled obligation"
    );
}

/// #830: the Work-wide fix bound is the second admission blocker the
/// escalation records — its extension plus resume is the same formal
/// re-evaluation path.
#[test]
fn a_fix_bound_blocked_conflict_repairs_after_fix_budget_extension_and_resume() {
    let store = SqliteStore::in_memory(2).unwrap();
    let config = config();
    let work_id = submit(&store, &config, "conflict-fix-bound-obligation");
    finish(&store, &work_id);
    store
        .transact(|tx| {
            let mut usage = tx
                .work_usage(&work_id)?
                .unwrap_or_else(|| WorkUsage::new(&work_id));
            usage.fix_invocations_used = config.policy.max_fix_invocations;
            tx.apply(&Effect::UpdateWorkUsage { usage })?;
            Ok(())
        })
        .unwrap();
    let target = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: Some(rev("base-2")),
        target_revision: Some(rev("base-2")),
    };
    handle_observation(
        &store,
        &config,
        &mergeability(
            "conflict-fb-1",
            &work_id,
            target,
            MergeabilityState::Conflicting,
            &["src/a.rs"],
        ),
        NOW,
    )
    .unwrap();
    let blocked = store
        .transact(|tx| tx.executions_for_work(&work_id))
        .unwrap()
        .last()
        .expect("escalation successor")
        .clone();
    assert_eq!(blocked.state, ExecutionState::Paused);

    // Still blocked: the resume refuses and the hold persists.
    let d = handle_command(
        &store,
        &config,
        &resume_cmd(
            "resume-still-bound",
            &work_id,
            work_version(&store, &work_id),
            blocked.id.clone(),
        ),
        NOW + 1,
    )
    .unwrap();
    let CommandDecision::Rejected { reason, .. } = &d else {
        panic!("a still-bound obligation refuses the resume: {d:?}");
    };
    assert_eq!(*reason, RejectionCode::Ineligible);

    // The fix account widens; the resumed obligation admits as the
    // bounded repair.
    let d = handle_command(
        &store,
        &config,
        &cmd(
            "extend-fix-1",
            CommandBody::ExtendFixBudget {
                work_id: work_id.clone(),
                expected_work_version: work_version(&store, &work_id),
                additional_invocations: 2,
                rationale: "admit the recorded conflict repair".into(),
            },
        ),
        NOW + 2,
    )
    .unwrap();
    assert!(
        matches!(d, CommandDecision::Accepted { .. }),
        "fix budget extension accepted: {d:?}"
    );
    let d = handle_command(
        &store,
        &config,
        &resume_cmd(
            "resume-fix-1",
            &work_id,
            work_version(&store, &work_id),
            blocked.id.clone(),
        ),
        NOW + 3,
    )
    .unwrap();
    assert!(
        matches!(d, CommandDecision::Accepted { .. }),
        "resume accepted: {d:?}"
    );
    let admitted = store
        .transact(|tx| workloop_core::work::admit_queued(tx, &config, &blocked.id, NOW + 4))
        .unwrap();
    assert!(admitted.is_some(), "the armed repair admits");
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(requests.len(), 1, "one bounded repair mints: {requests:?}");
    assert_eq!(requests[0].role, InvocationRole::Fix);
    assert_eq!(
        requests[0].payload["kind"],
        serde_json::json!("conflict_repair")
    );
}

/// #830: the escalation that paused a live Execution records the same
/// obligation — resuming it converts the held lane into the bounded
/// repair, the same re-entry `trigger_conflict_repair` writes on a
/// queued Execution.
#[test]
fn a_paused_executions_conflict_obligation_repairs_on_resume() {
    let store = SqliteStore::in_memory(2).unwrap();
    let config = config();
    // The Work carries a source claim: an Execution paused in place
    // keeps it, so the resumed lane must not try to re-insert the row
    // it already holds — claim inserts conflict on re-insert.
    let work_id = submit_with_sources(
        &store,
        &config,
        "conflict-writer-obligation",
        vec![SourceSnapshot {
            issue: issue(7),
            source_revision: "rev-1".into(),
            content_digest: "digest-1".into(),
        }],
    );
    assert_eq!(
        store.transact(|tx| tx.issue_claim(&issue(7))).unwrap(),
        Some(work_id.clone()),
        "the submitted Work owns its source claim"
    );
    satisfy_source_gate(&store, &work_id);
    // A writer in flight when the conflict lands: the escalation never
    // overwrites it — it pauses for the operator with the episode kept.
    store
        .transact(|tx| {
            let execution = tx.active_execution(&work_id)?.expect("active execution");
            let mut next = execution.clone();
            next.state = ExecutionState::Running;
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: execution.state,
            })?;
            Ok(())
        })
        .unwrap();
    let target = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: Some(rev("base-2")),
        target_revision: Some(rev("base-2")),
    };
    handle_observation(
        &store,
        &config,
        &mergeability(
            "conflict-writer-1",
            &work_id,
            target,
            MergeabilityState::Conflicting,
            &["src/c.rs"],
        ),
        NOW + 1,
    )
    .unwrap();
    let held = store
        .transact(|tx| tx.active_execution(&work_id))
        .unwrap()
        .expect("held execution");
    assert_eq!(held.state, ExecutionState::Stopping);
    assert_eq!(held.desired_action, Some(DesiredAction::Pause));

    // The writer's stop proof settles the hold to `paused`; the
    // recorded decision carries the obligation's signature.
    store
        .transact(|tx| {
            let execution = tx.active_execution(&work_id)?.expect("active execution");
            let mut next = execution.clone();
            next.state = ExecutionState::Paused;
            next.desired_action = None;
            next.paused_since_unix_seconds = Some(NOW + 2);
            tx.apply(&Effect::UpdateExecution {
                execution: next,
                expected_state: execution.state,
            })?;
            Ok(())
        })
        .unwrap();
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    let obligation = decisions
        .iter()
        .find(|d| d.classification == "conflict_unresolvable")
        .expect("the escalation records the obligation");
    assert!(
        ConflictEscalation::obligation_request(obligation.signature.as_deref().expect("signature"))
            .is_some(),
        "the recorded obligation rebinds a request"
    );

    // Resume is the formal re-evaluation: the held lane requeues as the
    // conflict repair it owed.
    let d = handle_command(
        &store,
        &config,
        &resume_cmd(
            "resume-writer",
            &work_id,
            work_version(&store, &work_id),
            held.id.clone(),
        ),
        NOW + 3,
    )
    .unwrap();
    assert!(
        matches!(d, CommandDecision::Accepted { .. }),
        "resume accepted: {d:?}"
    );
    let armed = store
        .transact(|tx| tx.execution(&held.id))
        .unwrap()
        .expect("resumed execution");
    assert_eq!(armed.state, ExecutionState::Queued);
    assert_eq!(armed.next_role, Some(InvocationRole::Fix));
    assert_eq!(
        armed.input.input["kind"],
        serde_json::json!("conflict_repair")
    );
    let admitted = store
        .transact(|tx| workloop_core::work::admit_queued(tx, &config, &held.id, NOW + 4))
        .unwrap();
    assert!(admitted.is_some(), "the resumed repair admits");
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(requests.len(), 1, "one bounded repair mints: {requests:?}");
    assert_eq!(requests[0].execution_id, held.id);
    assert_eq!(
        requests[0].payload["conflicting_paths"],
        serde_json::json!(["src/c.rs"])
    );
    assert_eq!(
        store.transact(|tx| tx.issue_claim(&issue(7))).unwrap(),
        Some(work_id.clone()),
        "the claim the paused lane already held is retained, not re-inserted"
    );
}

/// #834 review: a foreign live claim on a source Issue is the third
/// admission blocker the obligation re-evaluates — resume refuses
/// `ineligible` while it stands and re-acquires the claim once the
/// owner releases it.
#[test]
fn a_foreign_claim_blocks_the_obligation_until_the_owner_releases() {
    let store = SqliteStore::in_memory(3).unwrap();
    let config = config();
    let source = |number: u64| SourceSnapshot {
        issue: issue(number),
        source_revision: "rev-1".into(),
        content_digest: "digest-1".into(),
    };
    let work_id = submit_with_sources(&store, &config, "conflict-foreign-claim", vec![source(7)]);
    satisfy_source_gate(&store, &work_id);
    finish(&store, &work_id);
    store
        .transact(|tx| {
            tx.apply(&Effect::ReleaseIssueClaims {
                work_id: work_id.clone(),
            })
        })
        .unwrap();
    // A newer Work owns the source Issue when the conflict is
    // observed: the foreign claim is the blocker that escalates the
    // episode — the same predicate the resume re-evaluates.
    let holder = submit_with_sources(&store, &config, "conflict-foreign-holder", vec![source(7)]);
    assert_eq!(
        store.transact(|tx| tx.issue_claim(&issue(7))).unwrap(),
        Some(holder.clone())
    );
    let target = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: Some(rev("base-2")),
        target_revision: Some(rev("base-2")),
    };
    handle_observation(
        &store,
        &config,
        &mergeability(
            "conflict-foreign-1",
            &work_id,
            target,
            MergeabilityState::Conflicting,
            &["src/a.rs"],
        ),
        NOW,
    )
    .unwrap();
    let blocked = store
        .transact(|tx| tx.executions_for_work(&work_id))
        .unwrap()
        .last()
        .expect("escalation successor")
        .clone();
    assert_eq!(blocked.state, ExecutionState::Paused);
    assert!(
        blocked
            .pause_reason
            .as_deref()
            .unwrap_or_default()
            .contains("owned by"),
        "the escalation names the foreign owner: {:?}",
        blocked.pause_reason
    );

    // While the holder's claim stands the resume refuses with the
    // live owner named — arming the repair would write into the Issue
    // another Work owns. The refusal is transient: a live claim is a
    // re-checkable marker, so nothing persists under the caller's key.
    let blocked_resume = resume_cmd(
        "resume-foreign-blocked",
        &work_id,
        work_version(&store, &work_id),
        blocked.id.clone(),
    );
    let d = handle_command(&store, &config, &blocked_resume, NOW + 1).unwrap();
    let CommandDecision::Rejected {
        reason,
        evidence,
        transient,
        ..
    } = &d
    else {
        panic!("a foreign claim refuses the resume: {d:?}");
    };
    assert_eq!(*reason, RejectionCode::Ineligible);
    assert!(*transient, "a marker-state refusal persists no decision");
    assert!(
        evidence.iter().any(|e| e.contains("owned by")),
        "the refusal names the live owner: {evidence:?}"
    );
    let still = store
        .transact(|tx| tx.execution(&blocked.id))
        .unwrap()
        .expect("blocked successor");
    assert_eq!(still.state, ExecutionState::Paused);

    // The owner releases: the resumed obligation admits and takes the
    // claim for the repair's lifetime. The verbatim refused command
    // resubmits under its own key — the transient refusal recorded
    // nothing, so the replay re-decides against the cleared marker.
    store
        .transact(|tx| {
            tx.apply(&Effect::ReleaseIssueClaims {
                work_id: holder.clone(),
            })
        })
        .unwrap();
    let d = handle_command(&store, &config, &blocked_resume, NOW + 2).unwrap();
    assert!(
        matches!(d, CommandDecision::Accepted { .. }),
        "resume accepted once the claim clears: {d:?}"
    );
    assert_eq!(
        store.transact(|tx| tx.issue_claim(&issue(7))).unwrap(),
        Some(work_id.clone()),
        "the resumed repair re-acquires the claim"
    );
    let admitted = store
        .transact(|tx| workloop_core::work::admit_queued(tx, &config, &blocked.id, NOW + 3))
        .unwrap();
    assert!(admitted.is_some(), "the armed repair admits");
    assert_eq!(
        store.transact(|tx| tx.pending_requests()).unwrap().len(),
        1,
        "one bounded repair mints"
    );
}

/// #834 review: the resume re-evaluation reads the automatic-time
/// bound on the same basis `extend-budget` sizes against — the
/// still-open pause folded into human-decision waiting — or a held
/// Work's pause span re-blocks a repair the extension already cleared.
#[test]
fn a_resume_reevaluates_against_the_pause_adjusted_automatic_consumption() {
    let store = SqliteStore::in_memory(2).unwrap();
    let config = config();
    let work_id = submit(&store, &config, "conflict-obligation-pause-basis");
    finish(&store, &work_id);
    store
        .transact(|tx| {
            let mut usage = tx
                .work_usage(&work_id)?
                .unwrap_or_else(|| WorkUsage::new(&work_id));
            usage.first_dispatch_unix_seconds = Some(NOW - 5 * 3600);
            tx.apply(&Effect::UpdateWorkUsage { usage })?;
            Ok(())
        })
        .unwrap();
    let target = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: Some(rev("base-2")),
        target_revision: Some(rev("base-2")),
    };
    handle_observation(
        &store,
        &config,
        &mergeability(
            "conflict-pb-1",
            &work_id,
            target,
            MergeabilityState::Conflicting,
            &["src/a.rs"],
        ),
        NOW,
    )
    .unwrap();
    let blocked = store
        .transact(|tx| tx.executions_for_work(&work_id))
        .unwrap()
        .last()
        .expect("escalation successor")
        .clone();
    assert_eq!(blocked.state, ExecutionState::Paused);

    // The hold sits for two hours before the operator answers: the
    // extension is sized against the pause-adjusted consumption
    // (18_000s), so it clears only just. A gate that read the raw
    // usage — the open pause billed as automatic — would still see
    // 25_200s spent and refuse the resume the extension cleared.
    let d = handle_command(
        &store,
        &config,
        &cmd(
            "extend-tight",
            CommandBody::ExtendBudget {
                work_id: work_id.clone(),
                expected_work_version: work_version(&store, &work_id),
                additional_seconds: 18_001 - 14_400,
                rationale: "admit the recorded conflict repair".into(),
            },
        ),
        NOW + 2 * 3600,
    )
    .unwrap();
    assert!(
        matches!(d, CommandDecision::Accepted { .. }),
        "a tight extension clears the pause-adjusted figure: {d:?}"
    );
    let d = handle_command(
        &store,
        &config,
        &resume_cmd(
            "resume-held",
            &work_id,
            work_version(&store, &work_id),
            blocked.id.clone(),
        ),
        NOW + 2 * 3600 + 1,
    )
    .unwrap();
    assert!(
        matches!(d, CommandDecision::Accepted { .. }),
        "the held span never bills as automatic: {d:?}"
    );
    let armed = store
        .transact(|tx| tx.execution(&blocked.id))
        .unwrap()
        .expect("resumed successor");
    assert_eq!(armed.state, ExecutionState::Queued);
    assert_eq!(armed.next_role, Some(InvocationRole::Fix));
    assert_eq!(
        armed.input.input["kind"],
        serde_json::json!("conflict_repair")
    );
    let admitted = store
        .transact(|tx| {
            workloop_core::work::admit_queued(tx, &config, &blocked.id, NOW + 2 * 3600 + 2)
        })
        .unwrap();
    assert!(admitted.is_some(), "the armed repair admits");
    assert_eq!(
        store.transact(|tx| tx.pending_requests()).unwrap().len(),
        1,
        "one bounded repair mints"
    );
}

/// #834 review: the paused escalation successor holds no source claims
/// by rule, so resuming its obligation re-acquires them — the same
/// take `retry` and the conflict successor mint perform. Without it
/// the repair would write while another Work owns the Issue.
#[test]
fn a_resumed_conflict_obligation_reacquires_the_source_claims() {
    let store = SqliteStore::in_memory(3).unwrap();
    let config = config();
    let source = |number: u64| SourceSnapshot {
        issue: issue(number),
        source_revision: "rev-1".into(),
        content_digest: "digest-1".into(),
    };
    let work_id = submit_with_sources(
        &store,
        &config,
        "conflict-claim-obligation",
        vec![source(7)],
    );
    satisfy_source_gate(&store, &work_id);
    finish(&store, &work_id);
    store
        .transact(|tx| {
            tx.apply(&Effect::ReleaseIssueClaims {
                work_id: work_id.clone(),
            })
        })
        .unwrap();
    store
        .transact(|tx| {
            let mut usage = tx
                .work_usage(&work_id)?
                .unwrap_or_else(|| WorkUsage::new(&work_id));
            usage.fix_invocations_used = config.policy.max_fix_invocations;
            tx.apply(&Effect::UpdateWorkUsage { usage })?;
            Ok(())
        })
        .unwrap();
    let target = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: Some(rev("base-2")),
        target_revision: Some(rev("base-2")),
    };
    handle_observation(
        &store,
        &config,
        &mergeability(
            "conflict-claim-1",
            &work_id,
            target,
            MergeabilityState::Conflicting,
            &["src/a.rs"],
        ),
        NOW,
    )
    .unwrap();
    let blocked = store
        .transact(|tx| tx.executions_for_work(&work_id))
        .unwrap()
        .last()
        .expect("escalation successor")
        .clone();
    assert_eq!(blocked.state, ExecutionState::Paused);
    assert_eq!(
        store.transact(|tx| tx.issue_claim(&issue(7))).unwrap(),
        None,
        "the paused successor holds no claim"
    );

    // Widening the fix account and resuming arms the repair — and the
    // Work owns its source Issue again for the repair's lifetime.
    let d = handle_command(
        &store,
        &config,
        &cmd(
            "extend-fix-claim",
            CommandBody::ExtendFixBudget {
                work_id: work_id.clone(),
                expected_work_version: work_version(&store, &work_id),
                additional_invocations: 2,
                rationale: "admit the recorded conflict repair".into(),
            },
        ),
        NOW + 1,
    )
    .unwrap();
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");
    let d = handle_command(
        &store,
        &config,
        &resume_cmd(
            "resume-claim",
            &work_id,
            work_version(&store, &work_id),
            blocked.id.clone(),
        ),
        NOW + 2,
    )
    .unwrap();
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");
    assert_eq!(
        store.transact(|tx| tx.issue_claim(&issue(7))).unwrap(),
        Some(work_id.clone()),
        "the resumed repair owns the source claim"
    );

    // One owner per issue: a later Work claiming the same source is
    // refused while the repair holds it.
    let d = handle_command(
        &store,
        &config,
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("conflict-tests".into()),
            idempotency_key: "overlapping-submit".into(),
            body: CommandBody::Submit {
                intent: "overlapping work".into(),
                sources: vec![source(7)],
                constraints: vec![],
                verification_argv: vec![],
                verification_writable_paths: vec![],
            },
        },
        NOW + 3,
    )
    .unwrap();
    assert!(
        matches!(d, CommandDecision::Rejected { .. }),
        "the armed repair's claim excludes overlapping Work: {d:?}"
    );
}

#[test]
fn an_episode_less_escalation_leaves_no_obligation_marker() {
    // An unbindable escalation carries no episode, so it records no
    // signature — nothing malformed can arm a repair for it.
    let escalation = ConflictEscalation {
        episode: None,
        reason: "unbindable".into(),
        paths: vec!["src/lib.rs".into()],
    };
    assert_eq!(escalation.obligation_signature(), None);
    // A malformed or episode-less signature rebinds no request either.
    assert_eq!(ConflictEscalation::obligation_request("not-json"), None);
    assert_eq!(
        ConflictEscalation::obligation_request(&serde_json::to_string(&escalation).unwrap()),
        None
    );
}

/// Finding (work.rs:8615): a cancelled terminal Work never gets an
/// automatic conflict-repair Fix successor; the conflict episode is
/// suppressed by the durable Work terminal intent.
#[test]
fn a_cancelled_work_never_mints_a_conflict_repair_successor() {
    let store = SqliteStore::in_memory(2).unwrap();
    let config = config();
    let work_id = submit(&store, &config, "cfix1");
    finish(&store, &work_id);
    let version = work_version(&store, &work_id);
    let decision = handle_command(
        &store,
        &config,
        &cmd(
            "cc1",
            CommandBody::Cancel {
                work_id: work_id.clone(),
                expected_work_version: version,
                execution_id: None,
            },
        ),
        NOW + 1,
    )
    .unwrap();
    assert!(matches!(decision, CommandDecision::Accepted { .. }));
    let target = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: Some(rev("base-2")),
        target_revision: Some(rev("base-2")),
    };
    handle_observation(
        &store,
        &config,
        &mergeability(
            "conflict-cancelled-1",
            &work_id,
            target,
            MergeabilityState::Conflicting,
            &["src/a.rs"],
        ),
        NOW + 2,
    )
    .unwrap();
    assert_eq!(
        store
            .transact(|tx| tx.executions_for_work(&work_id))
            .unwrap()
            .len(),
        1,
        "no Fix successor minted for the cancelled Work"
    );
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "no conflict-repair request minted"
    );
}

/// Finding (work.rs:8615): the unbindable-conflict escalation path also
/// never mints a paused successor under a cancelled Work.
#[test]
fn a_cancelled_work_never_mints_a_paused_conflict_successor() {
    let store = SqliteStore::in_memory(2).unwrap();
    let config = config();
    let work_id = submit(&store, &config, "cesc1");
    finish(&store, &work_id);
    let version = work_version(&store, &work_id);
    let decision = handle_command(
        &store,
        &config,
        &cmd(
            "cc2",
            CommandBody::Cancel {
                work_id: work_id.clone(),
                expected_work_version: version,
                execution_id: None,
            },
        ),
        NOW + 1,
    )
    .unwrap();
    assert!(matches!(decision, CommandDecision::Accepted { .. }));
    let target = DiffTarget {
        change: change(),
        head: rev("head-1"),
        base: None,
        target_revision: None,
    };
    handle_observation(
        &store,
        &config,
        &mergeability(
            "conflict-cancelled-2",
            &work_id,
            target,
            MergeabilityState::Conflicting,
            &["src/b.rs"],
        ),
        NOW + 2,
    )
    .unwrap();
    assert_eq!(
        store
            .transact(|tx| tx.executions_for_work(&work_id))
            .unwrap()
            .len(),
        1,
        "no paused successor minted for the cancelled Work"
    );
    assert!(
        store
            .transact(|tx| tx.recovery_decisions(&work_id))
            .unwrap()
            .iter()
            .all(|d| d.classification != "conflict_unresolvable"),
        "no automatic escalation decision raised for the cancelled Work"
    );
}
