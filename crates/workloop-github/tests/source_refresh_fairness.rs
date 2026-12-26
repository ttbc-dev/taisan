//! Source-refresh scheduling regressions for #885: progression-critical
//! observations are not starved by historical merge maintenance, deferred
//! targets keep rotating across ticks/restarts, retirement keeps real
//! settlement obligations, and slow/failing external sources cannot pin
//! the queue head.

use std::collections::BTreeSet;

use workloop_core::command::{CommandBody, CommandDecision, CommandRequest};
use workloop_core::domain::{
    Actor, ActorKind, AllowedEffects, ExecutionBudget, ExecutionState, LanePolicy, Origin, WorkId,
    WorkPolicy,
};
use workloop_core::identity::{
    ActorRole, AdapterId, ChangeRequestId, ChangeRequestRef, CommitRevision, CredentialRef,
    HostActorId, HostActorRef, HostCapability, HostInstanceId, IssueId, IssueRef, RepositoryId,
    RepositoryRef, RoleBinding, SourceSnapshot,
};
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

fn merge_check_count(store: &SqliteStore, work: &WorkId) -> usize {
    store
        .transact(|tx| tx.work_usage(work))
        .unwrap()
        .map(|usage| usage.merge_check_services.len())
        .unwrap_or(0)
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
