//! Source-refresh scheduling regressions for #885: progression-critical
//! observations are not starved by historical merge maintenance, deferred
//! targets keep rotating across ticks/restarts, retirement keeps real
//! settlement obligations, and slow/failing external sources cannot pin
//! the queue head.

use std::collections::BTreeSet;

use workloop_core::command::{CommandBody, CommandDecision, CommandRequest};
use workloop_core::domain::{
    Actor, ActorKind, AllowedEffects, ChangeBinding, ExecutionBudget, ExecutionState, LanePolicy,
    Origin, PollTarget, WorkId, WorkPolicy, WorkUsage,
};
use workloop_core::identity::{
    ActorRole, AdapterId, ChangeRequestId, ChangeRequestRef, CommitRevision, CredentialRef,
    HostActorId, HostActorRef, HostCapability, HostInstanceId, IssueId, IssueRef, RepositoryId,
    RepositoryRef, RoleBinding, SourceSnapshot,
};
use workloop_core::mergeability::MergeabilityState;
use workloop_core::observation::{
    BranchState, DeliveryId, DeliveryScope, HostActionStatus, IssueState, NormalizedEffectFact,
    Observation, ObservationFact,
};
use workloop_core::store::{Effect, HostAction, HostActionIntent, IntakeSettingsRecord, Store};
use workloop_core::work::{HostTemplate, WorkloopConfig, handle_command, handle_observation};
use workloop_github::adapter::GitHubAdapter;
use workloop_github::api::{DeadlineCut, GitHubApi};
use workloop_github::fixture::FixtureGithub;
use workloop_store::sqlite::SqliteStore;

mod support;
use support::InMemoryGitHub;

const NOW: i64 = 1_700_000_000;

fn host() -> HostInstanceId {
    HostInstanceId::trusted("fair-host")
}

fn repo() -> RepositoryRef {
    RepositoryRef::new(host(), RepositoryId::trusted("fair-repo"))
}

fn actor() -> HostActorRef {
    HostActorRef {
        host: host(),
        actor: HostActorId::trusted("publisher"),
    }
}

fn change(id: &str) -> ChangeRequestRef {
    ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted(id),
        display_number: Some(1),
    }
}

fn rev(object: &str) -> CommitRevision {
    CommitRevision::new(repo(), object).unwrap()
}

fn issue(number: u64) -> IssueRef {
    IssueRef {
        repository: repo(),
        issue: IssueId::trusted(format!("issue-{number}")),
        display_number: Some(number),
    }
}

fn source(number: u64, revision: &str, digest: &str) -> SourceSnapshot {
    SourceSnapshot {
        issue: issue(number),
        source_revision: revision.into(),
        content_digest: digest.into(),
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
                actor: actor(),
                credential_ref: CredentialRef::trusted("cred"),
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

fn lift_pending_limit(store: &SqliteStore) {
    store
        .transact(|tx| {
            tx.apply(&Effect::SetIntakeSettings {
                settings: IntakeSettingsRecord {
                    settings_revision: "fairness-test-1".into(),
                    pending_queue_limit: 100,
                    recorded_seq: 0,
                },
                expected_revision: None,
            })
        })
        .unwrap();
}

fn remote() -> InMemoryGitHub {
    let mut api = InMemoryGitHub::new();
    api.set_viewer("publisher");
    api.set_host_instance("fair-host");
    api
}

fn submit_with_sources(store: &SqliteStore, key: &str, sources: Vec<SourceSnapshot>) -> WorkId {
    let d = handle_command(
        store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("source-refresh-fairness".into()),
            idempotency_key: key.into(),
            body: CommandBody::Submit {
                intent: format!("intent-{key}"),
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
    } = d
    else {
        panic!("submit {key}: {d:?}");
    };
    work_id
}

fn submit(store: &SqliteStore, key: &str) -> WorkId {
    submit_with_sources(store, key, vec![])
}

fn finish_execution(store: &SqliteStore, work: &WorkId) {
    store
        .transact(|tx| {
            let execution = tx.active_execution(work)?.expect("active execution");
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

fn record_change(store: &SqliteStore, work: &WorkId, change: &ChangeRequestRef, target: &str) {
    store
        .transact(|tx| {
            let action_id = tx.alloc_id("act")?;
            let created_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id,
                    work_id: work.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: actor(),
                    action: HostAction::OpenChangeRequest {
                        source_branch: format!("work/{}", work.0),
                        target_branch: target.into(),
                        title: "fair".into(),
                        body: String::new(),
                    },
                    payload_digest: "fair-change".into(),
                    status: HostActionStatus::Applied,
                    authenticated_actor: Some(actor()),
                    effects: vec![NormalizedEffectFact::ChangeOpened {
                        change: change.clone(),
                        head: rev(&format!("{}-head", change.change_request.as_str())),
                        source_branch: format!("work/{}", work.0),
                        target_branch: target.into(),
                    }],
                    created_seq,
                },
            })?;
            Ok(())
        })
        .unwrap();
}

fn ingest_head(
    store: &SqliteStore,
    work: &WorkId,
    change: &ChangeRequestRef,
    head: &str,
    observed_at: i64,
) {
    handle_observation(
        store,
        &config(),
        &Observation {
            delivery: Some(DeliveryId {
                scope: DeliveryScope::Local,
                source: "fair-test".into(),
                event_id: format!("head:{}:{}:{}", work.0, change.change_request, head),
            }),
            subject_work_id: Some(work.clone()),
            subject_execution_id: None,
            fact: ObservationFact::ChangeHead {
                change: change.clone(),
                head: rev(head),
            },
            observed_unix_seconds: observed_at,
        },
        observed_at,
    )
    .unwrap();
}

fn ingest_merged(
    store: &SqliteStore,
    work: &WorkId,
    change: &ChangeRequestRef,
    head: &str,
    base: &str,
    target: &str,
) {
    handle_observation(
        store,
        &config(),
        &Observation {
            delivery: Some(DeliveryId {
                scope: DeliveryScope::Local,
                source: "fair-test".into(),
                event_id: format!("merged:{}:{}:{head}:{base}", work.0, change.change_request),
            }),
            subject_work_id: Some(work.clone()),
            subject_execution_id: None,
            fact: ObservationFact::ChangeMerged {
                change: change.clone(),
                head: rev(head),
                base: rev(base),
                target_branch: target.into(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}

fn ingest_closed(store: &SqliteStore, work: &WorkId, change: &ChangeRequestRef, observed_at: i64) {
    handle_observation(
        store,
        &config(),
        &Observation {
            delivery: Some(DeliveryId {
                scope: DeliveryScope::Local,
                source: "fair-test".into(),
                event_id: format!("closed:{}:{}", work.0, change.change_request),
            }),
            subject_work_id: Some(work.clone()),
            subject_execution_id: None,
            fact: ObservationFact::ChangeClosed {
                change: change.clone(),
            },
            observed_unix_seconds: observed_at,
        },
        observed_at,
    )
    .unwrap();
}

fn merge_check_count(store: &SqliteStore, work: &WorkId) -> usize {
    store
        .transact(|tx| tx.work_usage(work))
        .unwrap()
        .map(|usage| usage.merge_check_services.len())
        .unwrap_or(0)
}

fn branch_state_count(store: &SqliteStore, work: &WorkId) -> usize {
    store
        .transact(|tx| {
            Ok(tx
                .observations_for_work(work)?
                .into_iter()
                .filter(|o| matches!(o.fact, ObservationFact::BranchState { .. }))
                .count())
        })
        .unwrap()
}

/// Record a durable adoption binding on an existing Work without any
/// action intent or ChangeHead observation: the coordinator-authorized
/// attribution path an obligation lookup must still recognize.
fn record_binding(store: &SqliteStore, work: &WorkId, change: &ChangeRequestRef, target: &str) {
    store
        .transact(|tx| {
            let adopted_seq = tx.alloc_seq()?;
            let mut entry = tx.work(work)?.expect("work");
            let expected = entry.version;
            entry.change_binding = Some(Box::new(ChangeBinding {
                change: change.clone(),
                source_branch: format!("work/{}", work.0),
                target_branch: target.into(),
                head: rev("binding-head"),
                base: rev("binding-base"),
                adopted_by: Actor {
                    kind: ActorKind::Human,
                    external_id: "operator".into(),
                },
                adopted_seq,
            }));
            tx.apply(&Effect::UpdateWork {
                work: entry,
                expected,
            })?;
            Ok(())
        })
        .unwrap();
}

fn open_change_work(
    store: &SqliteStore,
    api: &mut InMemoryGitHub,
    key: &str,
    head: &str,
    target: &str,
) -> (WorkId, ChangeRequestRef) {
    api.seed_branch(&repo(), &format!("work/{key}"), head);
    let pull = api
        .open_pull(&repo(), &format!("work/{key}"), target, key, "")
        .unwrap();
    let change = change(&pull.id);
    let work = submit(store, key);
    record_change(store, &work, &change, target);
    ingest_head(store, &work, &change, head, NOW);
    (work, change)
}

fn four_slot_pass(adapter: &mut GitHubAdapter<InMemoryGitHub>, store: &SqliteStore, base: i64) {
    let mut calls = 0i64;
    adapter
        .refresh_sources(
            store,
            &config(),
            &mut || {
                calls += 1;
                base + calls
            },
            Some(base + 5),
            None,
        )
        .unwrap();
}

#[test]
fn sustained_parallel_workload_serves_progress_observation_before_historical_backlog() {
    let store = SqliteStore::in_memory(128).unwrap();
    lift_pending_limit(&store);
    let mut api = remote();
    api.seed_branch(&repo(), "main", "main-base");

    // 14 Works / capacity 6 equivalent: six change-bearing active Works
    // with declared issue sources, eight more source-only active Works.
    let mut active_changes: Vec<(WorkId, ChangeRequestRef, String)> = Vec::new();
    for index in 0..6 {
        let work = submit_with_sources(
            &store,
            &format!("active-{index}"),
            vec![source(100 + index as u64, "rev-1", "d-1")],
        );
        api.set_issue(&issue(100 + index as u64), "rev-1", "d-1", IssueState::Open);
        api.seed_branch(
            &repo(),
            &format!("work/active-{index}"),
            &format!("old-head-{index}"),
        );
        let pull = api
            .open_pull(
                &repo(),
                &format!("work/active-{index}"),
                "main",
                &format!("active-{index}"),
                "",
            )
            .unwrap();
        let change = change(&pull.id);
        record_change(&store, &work, &change, "main");
        let moved = format!("moved-head-{index}");
        api.set_pull_head(&repo(), &pull.id, &moved);
        ingest_head(&store, &work, &change, &format!("old-head-{index}"), NOW);
        active_changes.push((work, change, moved));
    }
    for index in 0..8 {
        let work = submit_with_sources(
            &store,
            &format!("source-{index}"),
            vec![source(200 + index as u64, "rev-1", "d-1")],
        );
        api.set_issue(&issue(200 + index as u64), "rev-1", "d-1", IssueState::Open);
        let _ = work;
    }
    // 34 historical terminal Works each holding one unmerged recorded
    // change — the maintenance backlog that dominated production.
    let mut historical = Vec::new();
    for index in 0..34 {
        let key = format!("historical-{index}");
        let (work, _) = open_change_work(
            &store,
            &mut api,
            &key,
            &format!("hist-head-{index}"),
            "main",
        );
        finish_execution(&store, &work);
        historical.push(work);
    }
    let mut adapter = GitHubAdapter::new(api);

    let first = {
        let mut calls = 0i64;
        adapter
            .refresh_sources(
                &store,
                &config(),
                &mut || {
                    calls += 1;
                    NOW + calls
                },
                Some(NOW + 5),
                None,
            )
            .unwrap()
    };
    assert!(
        first.poll_tasks >= 50,
        "sustained workload exposes 50+ poll tasks: {first:?}"
    );
    assert!(first.progress_processed > 0, "{first:?}");
    assert!(
        historical
            .iter()
            .all(|work| merge_check_facts_empty(&store, work)),
        "the first bounded window serves progress-critical observations before the historical merge backlog: {first:?}"
    );
    let any_branch_observed = active_changes.iter().any(|(work, ..)| {
        store
            .transact(|tx| {
                Ok(tx
                    .observations_for_work(work)?
                    .iter()
                    .any(|o| matches!(o.fact, ObservationFact::BranchState { .. })))
            })
            .unwrap()
    });
    assert!(
        any_branch_observed,
        "an active Work's target-branch observation lands in the first window"
    );

    // Multi-tick liveness: over subsequent ticks every active change
    // (and intake source) is serviced, and historical maintenance still
    // advances instead of starving forever.
    for pass in 1..=12i64 {
        let base = NOW + pass * 10;
        let mut calls = 0i64;
        adapter
            .refresh_sources(
                &store,
                &config(),
                &mut || {
                    calls += 1;
                    base + calls
                },
                Some(base + 5),
                None,
            )
            .unwrap();
    }
    for (work, change, moved) in &active_changes {
        let heads: Vec<String> = store
            .transact(|tx| {
                Ok(tx
                    .observations_for_work(work)?
                    .into_iter()
                    .filter_map(|o| match o.fact {
                        ObservationFact::ChangeHead { change: c, head } if c == *change => {
                            Some(head.object)
                        }
                        _ => None,
                    })
                    .collect())
            })
            .unwrap();
        assert!(
            heads.iter().any(|head| head == moved),
            "active change {change} observed moved head within bounded ticks: {heads:?}"
        );
    }
    assert!(
        historical
            .iter()
            .any(|work| merge_check_count(&store, work) > 0),
        "historical maintenance still gets bounded service opportunities"
    );
}

fn merge_check_facts_empty(store: &SqliteStore, work: &WorkId) -> bool {
    merge_check_count(store, work) == 0
}

#[test]
fn recorded_merges_on_one_target_group_and_do_not_delay_live_target_observation() {
    let store = SqliteStore::in_memory(128).unwrap();
    let mut api = remote();
    api.seed_branch(&repo(), "main", "main-base");
    // One live change-bearing Work on main.
    let live = submit(&store, "live-target");
    api.seed_branch(&repo(), "work/live-target", "live-old");
    let pull = api
        .open_pull(&repo(), "work/live-target", "main", "live-target", "")
        .unwrap();
    let live_change = change(&pull.id);
    record_change(&store, &live, &live_change, "main");
    ingest_head(&store, &live, &live_change, "live-old", NOW);
    api.set_pull_head(&repo(), &pull.id, "live-moved");
    // 40 historical terminal merged changes on main, all with merge
    // evidence recorded and an open managed sibling obligation (the
    // live Work), so they group into one target scan instead of 40
    // queue occupiers.
    let mut historical = Vec::new();
    for index in 0..40 {
        let work = submit(&store, &format!("merged-{index}"));
        let change = change(&format!("cr-merged-{index}"));
        record_change(&store, &work, &change, "main");
        ingest_head(&store, &work, &change, &format!("merged-head-{index}"), NOW);
        ingest_merged(
            &store,
            &work,
            &change,
            &format!("merged-head-{index}"),
            "old-base",
            "main",
        );
        finish_execution(&store, &work);
        historical.push(work);
    }
    let mut adapter = GitHubAdapter::new(api);
    let report = adapter
        .refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert!(
        report.poll_tasks <= 6,
        "40 recorded merges on one target collapse to one scan task: {report:?}"
    );
    assert!(
        report.maintenance_processed + report.progress_processed > 0,
        "{report:?}"
    );
    let heads: Vec<String> = store
        .transact(|tx| {
            Ok(tx
                .observations_for_work(&live)?
                .into_iter()
                .filter_map(|o| match o.fact {
                    ObservationFact::ChangeHead { head, .. } => Some(head.object),
                    _ => None,
                })
                .collect())
        })
        .unwrap();
    assert!(
        heads.iter().any(|head| head == "live-moved"),
        "the live target observation lands despite the historical merge mass: {heads:?}"
    );
    let branch_observed = store
        .transact(|tx| {
            Ok(tx
                .observations_for_work(&live)?
                .iter()
                .any(|o| matches!(o.fact, ObservationFact::BranchState { .. })))
        })
        .unwrap();
    assert!(
        branch_observed,
        "target-branch revision observed for the live Work"
    );
    assert!(
        historical
            .iter()
            .all(|work| merge_check_count(&store, work) > 0),
        "the grouped scan stamps every bound historical merge's cursor"
    );
}

#[test]
fn slow_deadline_cut_source_rotates_and_never_starves_the_others() {
    let store = SqliteStore::in_memory(8).unwrap();
    let (w1, _) = (
        submit_with_sources(&store, "slow-a", vec![source(301, "rev-1", "d-1")]),
        (),
    );
    let (w2, _) = (
        submit_with_sources(&store, "slow-b", vec![source(302, "rev-1", "d-1")]),
        (),
    );
    let mut api = remote();
    api.set_issue(&issue(301), "rev-1", "d-1", IssueState::Open);
    api.set_issue(&issue(302), "rev-1", "d-1", IssueState::Open);
    // Two passes with a cut first attempted read: each pass rotates the
    // attempted source, so both receive a service opportunity instead of
    // one pinning the queue head.
    api.lose_response_with_deadline_cut(
        "read_issue",
        "read_issue timed out",
        DeadlineCut::SharedReadDeadline,
    );
    let mut adapter = GitHubAdapter::new(api);
    let first = adapter
        .refresh_sources(&store, &config(), &mut || NOW, Some(NOW + 90), None)
        .unwrap();
    assert!(first.deadline_cut, "{first:?}");
    assert!(first.intake_deferred >= 1, "{first:?}");
    adapter.client_mut().lose_response_with_deadline_cut(
        "read_issue",
        "read_issue timed out",
        DeadlineCut::SharedReadDeadline,
    );
    let second = adapter
        .refresh_sources(&store, &config(), &mut || NOW + 1, Some(NOW + 91), None)
        .unwrap();
    assert!(second.deadline_cut, "{second:?}");
    let attempted = |work: &WorkId| {
        store
            .transact(|tx| tx.work_usage(work))
            .unwrap()
            .is_some_and(|usage| !usage.source_refresh_services.is_empty())
    };
    assert!(
        attempted(&w1) && attempted(&w2),
        "both sources received a bounded attempt across the two cut ticks"
    );
    // The external source recovers: both deferred sources are retried
    // and become available instead of being starved by one slow read.
    let recovered = adapter
        .refresh_sources(&store, &config(), &mut || NOW + 2, Some(NOW + 92), None)
        .unwrap();
    assert_eq!(recovered.ingested, 2, "{recovered:?}");
    for work in [&w1, &w2] {
        let observed = store
            .transact(|tx| {
                Ok(tx
                    .observations_for_work(work)?
                    .iter()
                    .any(|o| matches!(o.fact, ObservationFact::Issue { .. })))
            })
            .unwrap();
        assert!(
            observed,
            "source for {} recovered after the cut ticks",
            work.0
        );
    }
}

#[test]
fn sequential_merges_observe_change_merged_and_target_branch_within_bounded_ticks() {
    let store = SqliteStore::in_memory(64).unwrap();
    let mut api = remote();
    api.seed_branch(&repo(), "main", "base-0");
    // One live observer Work whose change stays open on main.
    let observer = submit(&store, "merge-observer");
    api.seed_branch(&repo(), "work/merge-observer", "observer-head");
    let observer_pull = api
        .open_pull(&repo(), "work/merge-observer", "main", "merge-observer", "")
        .unwrap();
    let observer_change = change(&observer_pull.id);
    record_change(&store, &observer, &observer_change, "main");
    ingest_head(&store, &observer, &observer_change, "observer-head", NOW);
    // Five terminal Works whose changes merge sequentially.
    let mut merged_changes = Vec::new();
    for index in 0..5 {
        let key = format!("merge-seq-{index}");
        api.seed_branch(
            &repo(),
            &format!("work/{key}"),
            &format!("seq-head-{index}"),
        );
        let pull = api
            .open_pull(&repo(), &format!("work/{key}"), "main", &key, "")
            .unwrap();
        let change = change(&pull.id);
        let work = submit(&store, &key);
        record_change(&store, &work, &change, "main");
        ingest_head(&store, &work, &change, &format!("seq-head-{index}"), NOW);
        finish_execution(&store, &work);
        merged_changes.push((pull.id, change, work));
    }
    let mut adapter = GitHubAdapter::new(api);
    let mut tick = NOW;
    for (round, (pull_id, change, work)) in merged_changes.iter().enumerate() {
        let new_base = format!("base-{}", round + 1);
        adapter.client_mut().set_pull_merged(&repo(), pull_id);
        adapter.client_mut().seed_branch(&repo(), "main", &new_base);
        let mut observed = false;
        for _ in 0..6 {
            let base = tick + 10;
            four_slot_pass(&mut adapter, &store, base);
            tick = base;
            let merged_seen = store
                .transact(|tx| {
                    Ok(tx
                        .observations_for_work(work)?
                        .iter()
                        .any(|o| matches!(&o.fact, ObservationFact::ChangeMerged { change: c, .. } if c == change)))
                })
                .unwrap();
            let branch_fresh = store
                .transact(|tx| {
                    Ok(tx.observations_for_work(&observer)?.iter().any(|o| {
                        matches!(
                            &o.fact,
                            ObservationFact::BranchState {
                                branch,
                                state: BranchState::At { revision },
                                ..
                            } if branch == "main" && revision.object == new_base
                        )
                    }))
                })
                .unwrap();
            if merged_seen && branch_fresh {
                observed = true;
                break;
            }
        }
        assert!(
            observed,
            "round {round}: change_merged and fresh target-branch revision observed within bounded ticks"
        );
    }
}

#[test]
fn terminal_task_retirement_keeps_settlement_obligations() {
    let store = SqliteStore::in_memory(16).unwrap();
    let mut api = remote();
    api.seed_branch(&repo(), "main", "new-base");
    // A terminal merged Work on `quiet-target`: fully recorded and no
    // open sibling -> its merge-check poll target retires.
    let quiet = submit(&store, "quiet-merged");
    let quiet_change = change("cr-quiet");
    record_change(&store, &quiet, &quiet_change, "quiet-target");
    ingest_head(&store, &quiet, &quiet_change, "quiet-head", NOW);
    ingest_merged(
        &store,
        &quiet,
        &quiet_change,
        "quiet-head",
        "quiet-old-base",
        "quiet-target",
    );
    finish_execution(&store, &quiet);
    // A terminal merged Work on `main` where a live sibling remains
    // open -> settlement obligation keeps the target scan alive.
    let retained = submit(&store, "retained-merged");
    let retained_change = change("cr-retained");
    record_change(&store, &retained, &retained_change, "main");
    ingest_head(&store, &retained, &retained_change, "retained-head", NOW);
    ingest_merged(
        &store,
        &retained,
        &retained_change,
        "retained-head",
        "old-base",
        "main",
    );
    finish_execution(&store, &retained);
    let sibling = submit(&store, "live-sibling");
    api.seed_branch(&repo(), "work/live-sibling", "sibling-head");
    let sibling_pull = api
        .open_pull(&repo(), "work/live-sibling", "main", "live-sibling", "")
        .unwrap();
    let sibling_change = change(&sibling_pull.id);
    record_change(&store, &sibling, &sibling_change, "main");
    ingest_head(&store, &sibling, &sibling_change, "sibling-head", NOW);
    api.set_pull_mergeability(
        &repo(),
        &sibling_pull.id,
        Some(false),
        "dirty",
        "new-base",
        &["src/shared.rs"],
    );

    let mut adapter = GitHubAdapter::new(api);
    let report = adapter
        .refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert!(
        report.retired >= 1,
        "the obligation-free target retires: {report:?}"
    );
    assert!(
        report.deferred.iter().all(|d| !d.contains("cr-quiet")),
        "the retired target is not a deferred subject: {report:?}"
    );
    assert_eq!(
        merge_check_count(&store, &quiet),
        0,
        "the retired merge-check target never stamps a service cursor"
    );
    assert!(
        merge_check_count(&store, &retained) > 0,
        "the retained target with an open sibling keeps its settlement obligation"
    );
    let sibling_observed = store
        .transact(|tx| {
            Ok(tx
                .observations_for_work(&sibling)?
                .iter()
                .any(|o| matches!(o.fact, ObservationFact::Mergeability { .. })))
        })
        .unwrap();
    assert!(
        sibling_observed,
        "the kept scan still observes the sibling conflict"
    );
    assert!(
        report.sibling_conflicts >= 1,
        "the conflict-repair source observation landed: {report:?}"
    );
}

#[test]
fn coordinator_restart_preserves_fairness_rotation() {
    let store = SqliteStore::in_memory(8).unwrap();
    let w1 = submit(&store, "restart-1");
    let w2 = submit(&store, "restart-2");
    // Two live change pairs via applied opening intents.
    let mut gh = FixtureGithub::new();
    let mut changes = Vec::new();
    for (work, key) in [(&w1, "restart-1"), (&w2, "restart-2")] {
        let change = change(&format!("cr-{key}"));
        record_change(&store, work, &change, "main");
        changes.push(change);
    }
    for (index, change) in changes.iter().enumerate() {
        gh.set_change_head(change, &format!("restart-moved-{index}"), &actor());
    }
    // One-slot window: pass 1 services one pair and stamps its durable
    // cursor; the other pair holds the older arrival position.
    let mut calls = 0i64;
    let first = gh
        .refresh_sources(
            &store,
            &config(),
            &mut || {
                calls += 1;
                NOW + calls
            },
            Some(NOW + 3),
            None,
        )
        .unwrap();
    assert!(!first.deferred.is_empty(), "{first:?}");
    let serviced_after_first: Vec<bool> = [&w1, &w2]
        .iter()
        .map(|work| {
            store
                .transact(|tx| tx.work_usage(work))
                .unwrap()
                .is_some_and(|usage| !usage.change_poll_services.is_empty())
        })
        .collect();
    assert_eq!(serviced_after_first.iter().filter(|v| **v).count(), 1);

    // Coordinator restart: a fresh fixture over the same durable store.
    let mut restarted = FixtureGithub::new();
    for (index, change) in changes.iter().enumerate() {
        restarted.set_change_head(change, &format!("restart-moved-{index}"), &actor());
    }
    let mut calls = 0i64;
    let second = restarted
        .refresh_sources(
            &store,
            &config(),
            &mut || {
                calls += 1;
                NOW + 10 + calls
            },
            Some(NOW + 13),
            None,
        )
        .unwrap();
    assert!(!second.deferred.is_empty(), "{second:?}");
    let serviced_after_restart: Vec<bool> = [&w1, &w2]
        .iter()
        .map(|work| {
            store
                .transact(|tx| tx.work_usage(work))
                .unwrap()
                .is_some_and(|usage| !usage.change_poll_services.is_empty())
        })
        .collect();
    assert!(
        serviced_after_restart.iter().all(|v| *v),
        "the restart resumed the rotation instead of re-serving the same leading target: {serviced_after_restart:?}"
    );
}

#[test]
fn rate_limit_failure_stamps_cursor_and_does_not_block_other_targets() {
    let store = SqliteStore::in_memory(8).unwrap();
    let mut api = remote();
    api.seed_branch(&repo(), "main", "base");
    let (w1, _c1) = open_change_work(&store, &mut api, "limited-1", "head-1", "main");
    let (w2, _c2) = open_change_work(&store, &mut api, "limited-2", "head-2", "main");
    finish_execution(&store, &w1);
    finish_execution(&store, &w2);
    // The first attempted detection read hits a rate limit every tick;
    // the consumed attempt still stamps its cursor so the second target
    // keeps its bounded service opportunity.
    api.lose_response_with("read_pull", "HTTP 429: rate limit exceeded");
    let mut adapter = GitHubAdapter::new(api);
    let first = adapter
        .refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert!(
        merge_check_count(&store, &w1) > 0 || merge_check_count(&store, &w2) > 0,
        "a rate-limited detection read still advances a durable cursor: {first:?}"
    );
    adapter
        .client_mut()
        .lose_response_with("read_pull", "HTTP 429: rate limit exceeded");
    let second = adapter
        .refresh_sources(&store, &config(), &mut || NOW + 1, None, None)
        .unwrap();
    assert!(
        merge_check_count(&store, &w1) > 0 && merge_check_count(&store, &w2) > 0,
        "the second target was serviced despite the repeated rate limit: {second:?}"
    );
    assert!(
        first.deferred.len() + second.deferred.len() <= 2,
        "bounded retries leave no unbounded deferral: {first:?} {second:?}"
    );
}

#[test]
fn scoped_refresh_keeps_out_of_scope_sibling_obligation_and_enqueue() {
    let store = SqliteStore::in_memory(8).unwrap();
    let mut api = remote();
    api.seed_branch(&repo(), "main", "new-base");

    // A terminal Work whose merge is fully recorded on the target.
    let merged_work = submit(&store, "scoped-merged");
    let merged_change = change("cr-scoped-merged");
    record_change(&store, &merged_work, &merged_change, "main");
    ingest_head(&store, &merged_work, &merged_change, "merged-head", NOW);
    ingest_merged(
        &store,
        &merged_work,
        &merged_change,
        "merged-head",
        "old-base",
        "main",
    );
    finish_execution(&store, &merged_work);

    // An out-of-scope live sibling with an open unmerged change on the
    // same target keeps the merge target's settlement obligation alive.
    let outside_work = submit(&store, "scoped-outside");
    api.seed_branch(&repo(), "work/scoped-outside", "outside-head");
    let outside_pull = api
        .open_pull(&repo(), "work/scoped-outside", "main", "scoped-outside", "")
        .unwrap();
    let outside_change = change(&outside_pull.id);
    record_change(&store, &outside_work, &outside_change, "main");
    ingest_head(&store, &outside_work, &outside_change, "outside-head", NOW);

    // Seed a durable arrival record for the scoped merge-check target:
    // a scoped pass must not delete it as a side effect of retiring a
    // target that still has a store-wide obligation.
    store
        .transact(|tx| {
            let mut usage = tx
                .work_usage(&merged_work)?
                .unwrap_or_else(|| WorkUsage::new(&merged_work));
            usage.record_poll_enqueue(PollTarget::MergeCheck(merged_change.clone()), NOW, 1);
            tx.apply(&Effect::UpdateWorkUsage { usage })?;
            Ok(())
        })
        .unwrap();

    let mut adapter = GitHubAdapter::new(api);
    // A past-deadline scoped pass registers nothing and can service
    // nothing, so any retirement/deletion here is purely the scoped
    // obligation decision under test.
    let first = adapter
        .refresh_sources(
            &store,
            &config(),
            &mut || NOW,
            Some(NOW),
            Some(&merged_work),
        )
        .unwrap();
    assert_eq!(
        first.retired, 0,
        "the target still owes the out-of-scope sibling a conflict-repair scan: {first:?}"
    );
    let enqueue_present = store
        .transact(|tx| {
            Ok(tx.work_usage(&merged_work)?.is_some_and(|usage| {
                usage
                    .poll_enqueues
                    .iter()
                    .any(|e| e.target == PollTarget::MergeCheck(merged_change.clone()))
            }))
        })
        .unwrap();
    assert!(
        enqueue_present,
        "the scoped pass preserved the target's durable arrival record"
    );

    let second = adapter
        .refresh_sources(&store, &config(), &mut || NOW + 1, None, Some(&merged_work))
        .unwrap();
    assert_eq!(second.retired, 0, "{second:?}");
    assert!(
        merge_check_count(&store, &merged_work) > 0,
        "the kept obligation services the target on the next scoped pass: {second:?}"
    );
    assert!(
        second.progress_processed >= 1,
        "the store-wide out-of-scope live obligation keeps the target scan progress-critical: {second:?}"
    );
    assert_eq!(
        merge_check_count(&store, &outside_work),
        0,
        "the scoped pass still records nothing for the out-of-scope Work"
    );
}

#[test]
fn fixture_retires_recorded_merge_from_durable_evidence_without_remote_merged_flag() {
    let store = SqliteStore::in_memory(8).unwrap();
    let work = submit(&store, "fixture-restart-merged");
    let change = change("cr-fixture-restart-merged");
    record_change(&store, &work, &change, "main");
    ingest_head(&store, &work, &change, "restart-head", NOW);
    ingest_merged(&store, &work, &change, "restart-head", "old-base", "main");
    finish_execution(&store, &work);
    // A fresh fixture after restart has no remote in-memory merged flag
    // and no change_sources entry; only the durable store evidence
    // proves the merge is already recorded.
    let fixture = FixtureGithub::new();
    let report = fixture
        .refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert!(
        report.retired >= 1,
        "recorded merge with no open obligation retires from durable evidence: {report:?}"
    );
    assert_eq!(
        merge_check_count(&store, &work),
        0,
        "the retired fixture target stamps no service cursor"
    );
    assert_eq!(
        report.poll_tasks, 0,
        "poll_tasks counts tasks eligible for scheduling after retirement: {report:?}"
    );
}

#[test]
fn fixture_branch_state_uses_durable_target_branch_without_remote_sources() {
    let store = SqliteStore::in_memory(8).unwrap();
    let work = submit(&store, "fixture-branch-target");
    let change = change("cr-fixture-branch-target");
    record_change(&store, &work, &change, "release");
    ingest_head(&store, &work, &change, "branch-head", NOW);
    let mut fixture = FixtureGithub::new();
    // Remote knows the change head/updated head but never the target
    // branch tuple; the durable applied ChangeOpened effect carries it.
    fixture.set_change_head(&change, "branch-head-moved", &actor());
    fixture.set_branch(&repo(), "release", "release-sha", &actor());
    fixture.set_branch(&repo(), "main", "main-sha", &actor());
    fixture
        .refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    let branch_states: Vec<(String, String)> = store
        .transact(|tx| {
            Ok(tx
                .observations_for_work(&work)?
                .into_iter()
                .filter_map(|o| match o.fact {
                    ObservationFact::BranchState {
                        branch,
                        state: BranchState::At { revision },
                        ..
                    } => Some((branch, revision.object)),
                    _ => None,
                })
                .collect())
        })
        .unwrap();
    assert!(
        branch_states
            .iter()
            .any(|(branch, revision)| branch == "release" && revision == "release-sha"),
        "durable target branch and revision observed: {branch_states:?}"
    );
    assert!(
        !branch_states
            .iter()
            .any(|(branch, revision)| branch == "main" && revision == "main-sha"),
        "the fixture did not guess main over durable target evidence: {branch_states:?}"
    );
}

#[test]
fn fixture_merge_group_uses_durable_target_branch_from_non_first_bound_work() {
    let store = SqliteStore::in_memory(8).unwrap();
    // First bound Work attributes the change through a discussion intent
    // with no target-branch evidence.
    let first = submit(&store, "bound-no-target");
    let shared = change("cr-shared-release");
    store
        .transact(|tx| {
            let action_id = tx.alloc_id("act")?;
            let created_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id,
                    work_id: first.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: actor(),
                    action: HostAction::PostComment {
                        change: shared.clone(),
                        expected_head: rev("shared-head"),
                        marker: "m".into(),
                        body: "attribution".into(),
                    },
                    payload_digest: "attr-only".into(),
                    status: HostActionStatus::Pending,
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq,
                },
            })?;
            Ok(())
        })
        .unwrap();
    // A second bound Work carries the durable target branch on release.
    let second = submit(&store, "bound-with-target");
    record_change(&store, &second, &shared, "release");
    // A peer change on release proves grouping uses the resolved branch.
    let peer_work = submit(&store, "bound-peer-release");
    let peer = change("cr-peer-release");
    record_change(&store, &peer_work, &peer, "release");
    for work in [&first, &second, &peer_work] {
        finish_execution(&store, work);
    }
    let mut fixture = FixtureGithub::new();
    fixture.set_change_head(&shared, "shared-head", &actor());
    fixture.set_change_head(&peer, "peer-head", &actor());
    fixture.set_branch(&repo(), "release", "release-base", &actor());
    fixture.set_branch(&repo(), "main", "main-base", &actor());
    fixture.set_merged(&shared);
    fixture.set_merged(&peer);
    let report = fixture
        .refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert_eq!(
        report.poll_tasks, 1,
        "both release-target merges group into one scan task: {report:?}"
    );
    let emitted_targets: Vec<String> = store
        .transact(|tx| {
            let mut out = Vec::new();
            for work in [&first, &second, &peer_work] {
                for o in tx.observations_for_work(work)? {
                    if let ObservationFact::ChangeMerged { target_branch, .. } = o.fact {
                        out.push(target_branch);
                    }
                }
            }
            Ok(out)
        })
        .unwrap();
    assert!(
        emitted_targets.iter().any(|target| target == "release"),
        "merge evidence binds the durable release target: {emitted_targets:?}"
    );
}

#[test]
fn fixture_branch_state_uses_durable_target_branch_from_non_first_bound_work() {
    let store = SqliteStore::in_memory(8).unwrap();
    let first = submit(&store, "branch-bound-no-target");
    let shared = change("cr-branch-shared-release");
    store
        .transact(|tx| {
            let action_id = tx.alloc_id("act")?;
            let created_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id,
                    work_id: first.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: actor(),
                    action: HostAction::PostComment {
                        change: shared.clone(),
                        expected_head: rev("shared-head"),
                        marker: "m".into(),
                        body: "attribution".into(),
                    },
                    payload_digest: "attr-only".into(),
                    // A pending intent carrying a stale effect must not
                    // become durable target-branch evidence.
                    status: HostActionStatus::Pending,
                    authenticated_actor: None,
                    effects: vec![NormalizedEffectFact::ChangeOpened {
                        change: shared.clone(),
                        head: rev("shared-head"),
                        source_branch: "work/branch-bound-no-target".into(),
                        target_branch: "wrong-branch".into(),
                    }],
                    created_seq,
                },
            })?;
            Ok(())
        })
        .unwrap();
    let second = submit(&store, "branch-bound-with-target");
    record_change(&store, &second, &shared, "release");
    let mut fixture = FixtureGithub::new();
    fixture.set_change_head(&shared, "shared-head", &actor());
    fixture.set_branch(&repo(), "release", "release-sha", &actor());
    fixture.set_branch(&repo(), "main", "main-sha", &actor());
    fixture
        .refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    let branch_states: Vec<(String, String)> = store
        .transact(|tx| {
            Ok(tx
                .observations_for_work(&first)?
                .into_iter()
                .filter_map(|o| match o.fact {
                    ObservationFact::BranchState {
                        branch,
                        state: BranchState::At { revision },
                        ..
                    } => Some((branch, revision.object)),
                    _ => None,
                })
                .collect())
        })
        .unwrap();
    assert!(
        branch_states
            .iter()
            .any(|(branch, revision)| branch == "release" && revision == "release-sha"),
        "non-first bound Work durable target branch observed: {branch_states:?}"
    );
    assert!(
        !branch_states.iter().any(
            |(branch, revision)| branch == "main" && revision == "main-sha"
                || branch == "wrong-branch"
        ),
        "no guess from main or an un-applied intent effect: {branch_states:?}"
    );
}

#[test]
fn host_error_issue_read_stamps_attempt_cursor_and_records_unavailable() {
    let store = SqliteStore::in_memory(4).unwrap();
    let work = submit_with_sources(
        &store,
        "host-error-source",
        vec![source(401, "rev-1", "d-1")],
    );
    let mut api = remote();
    api.set_issue(&issue(401), "rev-1", "d-1", IssueState::Open);
    api.lose_response_with("read_issue", "HTTP 429: rate limit exceeded");
    let mut adapter = GitHubAdapter::new(api);
    let report = adapter
        .refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert!(!report.deadline_cut, "{report:?}");
    let attempts = store
        .transact(|tx| tx.work_usage(&work))
        .unwrap()
        .map(|usage| usage.source_refresh_services.len())
        .unwrap_or(0);
    assert_eq!(
        attempts, 1,
        "a failed attempt stamps its durable rotation cursor"
    );
    let observations: Vec<IssueState> = store
        .transact(|tx| {
            Ok(tx
                .observations_for_work(&work)?
                .into_iter()
                .filter_map(|o| match o.fact {
                    ObservationFact::Issue { state, .. } => Some(state),
                    _ => None,
                })
                .collect())
        })
        .unwrap();
    assert_eq!(
        observations.last(),
        Some(&IssueState::Unavailable),
        "a host answer failure still records unavailable: {observations:?}"
    );
}

#[test]
fn fixture_scoped_refresh_keeps_out_of_scope_sibling_obligation_and_enqueue() {
    let store = SqliteStore::in_memory(8).unwrap();
    let merged_work = submit(&store, "fixture-scoped-merged");
    let merged_change = change("cr-fixture-scoped-merged");
    record_change(&store, &merged_work, &merged_change, "main");
    ingest_head(&store, &merged_work, &merged_change, "merged-head", NOW);
    ingest_merged(
        &store,
        &merged_work,
        &merged_change,
        "merged-head",
        "old-base",
        "main",
    );
    finish_execution(&store, &merged_work);
    let outside_work = submit(&store, "fixture-scoped-outside");
    let outside_change = change("cr-fixture-scoped-outside");
    record_change(&store, &outside_work, &outside_change, "main");
    ingest_head(&store, &outside_work, &outside_change, "outside-head", NOW);
    store
        .transact(|tx| {
            let mut usage = tx
                .work_usage(&merged_work)?
                .unwrap_or_else(|| WorkUsage::new(&merged_work));
            usage.record_poll_enqueue(PollTarget::MergeCheck(merged_change.clone()), NOW, 1);
            tx.apply(&Effect::UpdateWorkUsage { usage })?;
            Ok(())
        })
        .unwrap();
    let mut fixture = FixtureGithub::new();
    fixture.set_change_head(&merged_change, "merged-head", &actor());
    fixture.set_change_head(&outside_change, "outside-head", &actor());
    fixture.set_branch(&repo(), "main", "new-base", &actor());
    let first = fixture
        .refresh_sources(
            &store,
            &config(),
            &mut || NOW,
            Some(NOW),
            Some(&merged_work),
        )
        .unwrap();
    assert_eq!(
        first.retired, 0,
        "fixture scoped pass preserves the out-of-scope sibling obligation: {first:?}"
    );
    let enqueue_present = store
        .transact(|tx| {
            Ok(tx.work_usage(&merged_work)?.is_some_and(|usage| {
                usage
                    .poll_enqueues
                    .iter()
                    .any(|e| e.target == PollTarget::MergeCheck(merged_change.clone()))
            }))
        })
        .unwrap();
    assert!(
        enqueue_present,
        "fixture scoped pass preserved the arrival record"
    );
    let second = fixture
        .refresh_sources(&store, &config(), &mut || NOW + 1, None, Some(&merged_work))
        .unwrap();
    assert_eq!(second.retired, 0, "{second:?}");
    assert!(merge_check_count(&store, &merged_work) > 0, "{second:?}");
    assert!(
        second.progress_processed >= 1,
        "fixture keeps the scan progress-critical from the store-wide live obligation: {second:?}"
    );
    assert_eq!(
        merge_check_count(&store, &outside_work),
        0,
        "fixture scoped pass records nothing for the out-of-scope Work"
    );
}

#[test]
fn shared_closed_change_retires_change_poll_per_bound_work() {
    let store = SqliteStore::in_memory(8).unwrap();
    let w1 = submit(&store, "shared-closed-1");
    let w2 = submit(&store, "shared-closed-2");
    let change = change("cr-shared-closed");
    record_change(&store, &w1, &change, "main");
    record_change(&store, &w2, &change, "main");
    ingest_head(&store, &w1, &change, "closed-head", NOW);
    ingest_head(&store, &w2, &change, "closed-head", NOW);
    for work in [&w1, &w2] {
        handle_observation(
            &store,
            &config(),
            &Observation {
                delivery: None,
                subject_work_id: Some(work.clone()),
                subject_execution_id: None,
                fact: ObservationFact::ChangeClosed {
                    change: change.clone(),
                },
                observed_unix_seconds: NOW + 1,
            },
            NOW + 1,
        )
        .unwrap();
    }
    let mut fixture = FixtureGithub::new();
    fixture.set_change_head(&change, "closed-head", &actor());
    let report = fixture
        .refresh_sources(&store, &config(), &mut || NOW + 2, None, None)
        .unwrap();
    assert_eq!(
        report.retired, 3,
        "two per-Work ChangePoll retirements plus one shared merge candidate: {report:?}"
    );
    assert_eq!(
        report.poll_tasks, 0,
        "no retired target remains scheduled: {report:?}"
    );
}

#[test]
fn fixture_unchanged_branch_state_is_not_re_emitted_every_poll() {
    let store = SqliteStore::in_memory(8).unwrap();
    let work = submit(&store, "fixture-branch-dedupe");
    let change = change("cr-fixture-branch-dedupe");
    record_change(&store, &work, &change, "main");
    let mut fixture = FixtureGithub::new();
    fixture.set_change_head(&change, "moved-head", &actor());
    fixture.set_branch(&repo(), "main", "main-sha", &actor());
    fixture
        .refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert_eq!(
        branch_state_count(&store, &work),
        1,
        "the first poll emits one target-branch observation"
    );
    fixture
        .refresh_sources(&store, &config(), &mut || NOW + 1, None, None)
        .unwrap();
    assert_eq!(
        branch_state_count(&store, &work),
        1,
        "an unchanged re-poll does not append an identical BranchState observation"
    );
}

#[test]
fn fixture_branch_state_dedupes_against_execution_scoped_observation() {
    let store = SqliteStore::in_memory(8).unwrap();
    let work = submit(&store, "fixture-execution-scope");
    let change = change("cr-fixture-execution-scope");
    record_change(&store, &work, &change, "main");
    let execution = store
        .transact(|tx| tx.active_execution(&work))
        .unwrap()
        .expect("active execution");
    let mut fixture = FixtureGithub::new();
    fixture.set_change_head(&change, "moved-head", &actor());
    fixture.set_branch(&repo(), "main", "main-sha", &actor());
    // Outbox reconciliation emits BranchState under the Work's Execution;
    // the change poll must run the same execution-scoped freshness check
    // and emit under that Execution too, never append a None-scoped twin.
    fixture
        .emit(
            &store,
            &config(),
            Observation {
                delivery: None,
                subject_work_id: Some(work.clone()),
                subject_execution_id: Some(execution.id.clone()),
                fact: ObservationFact::BranchState {
                    repository: repo(),
                    branch: "main".into(),
                    state: BranchState::At {
                        revision: rev("main-sha"),
                    },
                },
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    fixture
        .refresh_sources(&store, &config(), &mut || NOW + 1, None, None)
        .unwrap();
    let states = store
        .transact(|tx| {
            Ok(tx
                .observations_for_work(&work)?
                .into_iter()
                .filter_map(|o| match o.fact {
                    ObservationFact::BranchState {
                        branch,
                        state: BranchState::At { revision },
                        ..
                    } if branch == "main" => Some((o.subject_execution_id, revision.object)),
                    _ => None,
                })
                .collect::<Vec<_>>())
        })
        .unwrap();
    assert_eq!(
        states.len(),
        1,
        "the poll dedupes against the execution-scoped reconciliation observation: {states:?}"
    );
    assert_eq!(
        states[0].0,
        Some(execution.id.clone()),
        "the existing BranchState stays bound to the Work's Execution"
    );
    fixture.set_branch(&repo(), "main", "moved-sha", &actor());
    fixture
        .refresh_sources(&store, &config(), &mut || NOW + 2, None, None)
        .unwrap();
    let states = store
        .transact(|tx| {
            Ok(tx
                .observations_for_work(&work)?
                .into_iter()
                .filter_map(|o| match o.fact {
                    ObservationFact::BranchState {
                        branch,
                        state: BranchState::At { revision },
                        ..
                    } if branch == "main" => Some((o.subject_execution_id, revision.object)),
                    _ => None,
                })
                .collect::<Vec<_>>())
        })
        .unwrap();
    assert_eq!(
        states.len(),
        2,
        "a moved target branch records one fresh BranchState: {states:?}"
    );
    assert!(
        states
            .iter()
            .all(|(exec, _)| exec.as_ref() == Some(&execution.id)),
        "every target-branch observation is bound to the Work's Execution: {states:?}"
    );
    assert!(states.iter().any(|(_, o)| o == "moved-sha"), "{states:?}");
}

#[test]
fn intent_attributed_open_sibling_keeps_recorded_merge_obligation() {
    let store = SqliteStore::in_memory(8).unwrap();
    let mut api = remote();
    api.seed_branch(&repo(), "main", "new-base");
    let merged_work = submit(&store, "intent-merged");
    let merged_change = change("cr-intent-merged");
    record_change(&store, &merged_work, &merged_change, "main");
    ingest_head(&store, &merged_work, &merged_change, "merged-head", NOW);
    ingest_merged(
        &store,
        &merged_work,
        &merged_change,
        "merged-head",
        "old-base",
        "main",
    );
    finish_execution(&store, &merged_work);
    // An open sibling attributed only by a recorded action intent —
    // no ChangeHead observation has landed for it yet.
    let sibling_work = submit(&store, "intent-sibling");
    api.seed_branch(&repo(), "work/intent-sibling", "sibling-head");
    let sibling_pull = api
        .open_pull(&repo(), "work/intent-sibling", "main", "intent-sibling", "")
        .unwrap();
    let sibling_change = change(&sibling_pull.id);
    record_change(&store, &sibling_work, &sibling_change, "main");
    api.set_pull_mergeability(
        &repo(),
        &sibling_pull.id,
        Some(false),
        "dirty",
        "new-base",
        &["src/shared.rs"],
    );
    let mut adapter = GitHubAdapter::new(api);
    let report = adapter
        .refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert_eq!(
        report.retired, 0,
        "intent-attributed open sibling keeps the recorded merge target alive: {report:?}"
    );
    assert!(
        merge_check_count(&store, &merged_work) > 0,
        "the kept merge target still services its scan: {report:?}"
    );
    let sibling_observed = store
        .transact(|tx| {
            Ok(tx
                .observations_for_work(&sibling_work)?
                .iter()
                .any(|o| matches!(o.fact, ObservationFact::Mergeability { .. })))
        })
        .unwrap();
    assert!(
        sibling_observed,
        "the sibling scan recognized the intent-attributed open change"
    );
}

#[test]
fn closed_merged_change_with_open_sibling_keeps_target_scan() {
    let store = SqliteStore::in_memory(8).unwrap();
    let mut api = remote();
    api.seed_branch(&repo(), "main", "new-base");
    let merged_work = submit(&store, "closed-merged");
    let merged_change = change("cr-closed-merged");
    record_change(&store, &merged_work, &merged_change, "main");
    ingest_head(&store, &merged_work, &merged_change, "merged-head", NOW);
    ingest_merged(
        &store,
        &merged_work,
        &merged_change,
        "merged-head",
        "old-base",
        "main",
    );
    ingest_closed(&store, &merged_work, &merged_change, NOW + 1);
    finish_execution(&store, &merged_work);
    let sibling_work = submit(&store, "closed-merged-sibling");
    api.seed_branch(&repo(), "work/closed-merged-sibling", "sibling-head");
    let sibling_pull = api
        .open_pull(
            &repo(),
            "work/closed-merged-sibling",
            "main",
            "closed-merged-sibling",
            "",
        )
        .unwrap();
    let sibling_change = change(&sibling_pull.id);
    record_change(&store, &sibling_work, &sibling_change, "main");
    ingest_head(&store, &sibling_work, &sibling_change, "sibling-head", NOW);
    api.set_pull_mergeability(
        &repo(),
        &sibling_pull.id,
        Some(false),
        "dirty",
        "new-base",
        &["src/shared.rs"],
    );
    let mut adapter = GitHubAdapter::new(api);
    let report = adapter
        .refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert_eq!(
        report.retired, 0,
        "a recorded merge with a newer close still owes the open sibling a scan: {report:?}"
    );
    assert!(
        merge_check_count(&store, &merged_work) > 0,
        "the kept target scan services the closed merged change: {report:?}"
    );
    let sibling_observed = store
        .transact(|tx| {
            Ok(tx
                .observations_for_work(&sibling_work)?
                .iter()
                .any(|o| matches!(o.fact, ObservationFact::Mergeability { .. })))
        })
        .unwrap();
    assert!(
        sibling_observed,
        "the kept target scan still observes the open sibling conflict"
    );
}

#[test]
fn fixture_closed_merged_change_with_open_sibling_keeps_target_scan() {
    let store = SqliteStore::in_memory(8).unwrap();
    let merged_work = submit(&store, "fixture-closed-merged");
    let merged_change = change("cr-fixture-closed-merged");
    record_change(&store, &merged_work, &merged_change, "main");
    ingest_head(&store, &merged_work, &merged_change, "merged-head", NOW);
    ingest_merged(
        &store,
        &merged_work,
        &merged_change,
        "merged-head",
        "old-base",
        "main",
    );
    ingest_closed(&store, &merged_work, &merged_change, NOW + 1);
    finish_execution(&store, &merged_work);
    let sibling_work = submit(&store, "fixture-closed-sibling");
    let sibling_change = change("cr-fixture-closed-sibling");
    record_change(&store, &sibling_work, &sibling_change, "main");
    let mut fixture = FixtureGithub::new();
    fixture.set_change_head(&sibling_change, "sibling-head", &actor());
    fixture.set_merged(&merged_change);
    fixture.set_branch(&repo(), "main", "new-base", &actor());
    fixture.set_change_mergeability(
        &sibling_change,
        MergeabilityState::Conflicting,
        &["src/shared.rs"],
    );
    let report = fixture
        .refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert_eq!(
        report.retired, 0,
        "fixture keeps the target scan for a closed recorded merge with an open sibling: {report:?}"
    );
    assert!(
        merge_check_count(&store, &merged_work) > 0,
        "fixture services the kept target scan: {report:?}"
    );
    let sibling_observed = store
        .transact(|tx| {
            Ok(tx
                .observations_for_work(&sibling_work)?
                .iter()
                .any(|o| matches!(o.fact, ObservationFact::Mergeability { .. })))
        })
        .unwrap();
    assert!(
        sibling_observed,
        "fixture target scan still observes the open sibling conflict"
    );
}

#[test]
fn grouped_merge_scan_deadline_cut_counts_one_deferred_task() {
    let store = SqliteStore::in_memory(8).unwrap();
    for index in 0..2 {
        let key = format!("grouped-merged-{index}");
        let work = submit(&store, &key);
        let change = change(&format!("cr-{key}"));
        record_change(&store, &work, &change, "main");
        ingest_head(&store, &work, &change, &format!("{key}-head"), NOW);
        ingest_merged(
            &store,
            &work,
            &change,
            &format!("{key}-head"),
            "old-base",
            "main",
        );
    }
    let sibling_work = submit(&store, "grouped-sibling");
    let sibling_change = change("cr-grouped-sibling");
    record_change(&store, &sibling_work, &sibling_change, "main");
    finish_execution(&store, &sibling_work);
    let mut fixture = FixtureGithub::new();
    fixture.set_branch(&repo(), "main", "base", &actor());
    let report = fixture
        .refresh_sources(&store, &config(), &mut || NOW, Some(NOW), None)
        .unwrap();
    assert_eq!(
        report.progress_deferred, 1,
        "a grouped MergeScan is one progress poll task left for later: {report:?}"
    );
    assert_eq!(
        report.progress_processed, 0,
        "the deferred group was not processed: {report:?}"
    );
}

#[test]
fn fixture_intent_attributed_open_sibling_keeps_recorded_merge_obligation() {
    let store = SqliteStore::in_memory(8).unwrap();
    let merged_work = submit(&store, "fixture-intent-merged");
    let merged_change = change("cr-fixture-intent-merged");
    record_change(&store, &merged_work, &merged_change, "main");
    ingest_head(&store, &merged_work, &merged_change, "merged-head", NOW);
    ingest_merged(
        &store,
        &merged_work,
        &merged_change,
        "merged-head",
        "old-base",
        "main",
    );
    finish_execution(&store, &merged_work);
    let sibling_work = submit(&store, "fixture-intent-sibling");
    let sibling_change = change("cr-fixture-intent-sibling");
    record_change(&store, &sibling_work, &sibling_change, "main");
    let mut fixture = FixtureGithub::new();
    fixture.set_change_head(&sibling_change, "sibling-head", &actor());
    fixture.set_branch(&repo(), "main", "new-base", &actor());
    fixture.set_change_mergeability(
        &sibling_change,
        MergeabilityState::Conflicting,
        &["src/shared.rs"],
    );
    let report = fixture
        .refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert_eq!(
        report.retired, 0,
        "fixture keeps the recorded merge target for an intent-attributed sibling: {report:?}"
    );
    assert!(
        merge_check_count(&store, &merged_work) > 0,
        "fixture services the kept merge target: {report:?}"
    );
    let sibling_observed = store
        .transact(|tx| {
            Ok(tx
                .observations_for_work(&sibling_work)?
                .iter()
                .any(|o| matches!(o.fact, ObservationFact::Mergeability { .. })))
        })
        .unwrap();
    assert!(
        sibling_observed,
        "fixture sibling scan recognized the intent-attributed open change"
    );
}

#[test]
fn fixture_fresh_branch_state_poll_counts_as_ingested() {
    let store = SqliteStore::in_memory(8).unwrap();
    let work = submit(&store, "fixture-branch-ingested");
    let change = change("cr-fixture-branch-ingested");
    record_change(&store, &work, &change, "main");
    let mut fixture = FixtureGithub::new();
    fixture.set_change_head(&change, "stable-head", &actor());
    fixture.set_branch(&repo(), "main", "main-sha", &actor());
    let first = fixture
        .refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert_eq!(
        first.ingested, 1,
        "first poll records head and branch: {first:?}"
    );
    assert_eq!(first.unchanged, 0, "{first:?}");
    // Only the target branch moves; the head stays unchanged, but the
    // fresh BranchState is a recorded poll fact and counts as ingested.
    fixture.set_branch(&repo(), "main", "moved-sha", &actor());
    let second = fixture
        .refresh_sources(&store, &config(), &mut || NOW + 1, None, None)
        .unwrap();
    assert_eq!(
        second.ingested, 1,
        "a fresh BranchState with an unchanged head is ingested: {second:?}"
    );
    assert_eq!(
        second.unchanged, 0,
        "the task is not unchanged when BranchState was recorded: {second:?}"
    );
    assert!(second.progress_processed >= 1, "{second:?}");
}

#[test]
fn fixture_sibling_scan_resolves_durable_non_main_target() {
    let store = SqliteStore::in_memory(8).unwrap();
    let merged_work = submit(&store, "fixture-durable-sibling-merged");
    let merged_change = change("cr-fixture-durable-sibling-merged");
    record_change(&store, &merged_work, &merged_change, "release");
    ingest_head(&store, &merged_work, &merged_change, "merged-head", NOW);
    ingest_merged(
        &store,
        &merged_work,
        &merged_change,
        "merged-head",
        "old-release-base",
        "release",
    );
    finish_execution(&store, &merged_work);
    let sibling_work = submit(&store, "fixture-durable-sibling");
    let sibling_change = change("cr-fixture-durable-sibling");
    record_change(&store, &sibling_work, &sibling_change, "release");
    let mut fixture = FixtureGithub::new();
    // Both change heads are known to the remote, but neither carries a
    // change_sources tuple: the non-main target branch comes only from
    // durable applied opening effects / merge evidence.
    fixture.set_change_head(&merged_change, "merged-head", &actor());
    fixture.set_change_head(&sibling_change, "sibling-head", &actor());
    fixture.set_branch(&repo(), "release", "fresh-release-base", &actor());
    fixture.set_change_mergeability(
        &sibling_change,
        MergeabilityState::Conflicting,
        &["src/shared.rs"],
    );
    let report = fixture
        .refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    let sibling_observed = store
        .transact(|tx| {
            Ok(tx
                .observations_for_work(&sibling_work)?
                .iter()
                .any(|o| matches!(o.fact, ObservationFact::Mergeability { .. })))
        })
        .unwrap();
    assert!(
        sibling_observed,
        "fixture sibling scan resolves the durable release target and observes the sibling: {report:?}"
    );
    assert!(
        report.sibling_conflicts >= 1,
        "the durable release sibling conflict is reported: {report:?}"
    );
}

#[test]
fn adoption_binding_attributed_open_sibling_keeps_recorded_merge_obligation() {
    let store = SqliteStore::in_memory(8).unwrap();
    let mut api = remote();
    api.seed_branch(&repo(), "main", "new-base");
    let merged_work = submit(&store, "binding-merged");
    let merged_change = change("cr-binding-merged");
    record_change(&store, &merged_work, &merged_change, "main");
    ingest_head(&store, &merged_work, &merged_change, "merged-head", NOW);
    ingest_merged(
        &store,
        &merged_work,
        &merged_change,
        "merged-head",
        "old-base",
        "main",
    );
    finish_execution(&store, &merged_work);
    // An open sibling attributed only by an adoption binding — no
    // intent, effect, or ChangeHead observation exists for it.
    let sibling_work = submit(&store, "binding-sibling");
    api.seed_branch(&repo(), "work/binding-sibling", "sibling-head");
    let sibling_pull = api
        .open_pull(
            &repo(),
            "work/binding-sibling",
            "main",
            "binding-sibling",
            "",
        )
        .unwrap();
    let sibling_change = change(&sibling_pull.id);
    record_binding(&store, &sibling_work, &sibling_change, "main");
    api.set_pull_mergeability(
        &repo(),
        &sibling_pull.id,
        Some(false),
        "dirty",
        "new-base",
        &["src/shared.rs"],
    );
    let mut adapter = GitHubAdapter::new(api);
    let report = adapter
        .refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert_eq!(
        report.retired, 0,
        "adoption-binding open sibling keeps the recorded merge target alive: {report:?}"
    );
    assert!(
        merge_check_count(&store, &merged_work) > 0,
        "the kept merge target still services its scan: {report:?}"
    );
    let sibling_observed = store
        .transact(|tx| {
            Ok(tx
                .observations_for_work(&sibling_work)?
                .iter()
                .any(|o| matches!(o.fact, ObservationFact::Mergeability { .. })))
        })
        .unwrap();
    assert!(
        sibling_observed,
        "the sibling scan recognized the adoption-binding open change"
    );
}
