//! A recorded managed merge re-checks the remaining open managed
//! changes on the same target and turns each newly-conflicted pair
//! into one bounded Fix trigger. The scan is bounded per pass and a
//! steady conflicted pair never mints a second trigger.

use std::collections::BTreeSet;

use workloop_core::command::{CommandBody, CommandDecision, CommandRequest};
use workloop_core::domain::{
    Actor, ActorKind, AllowedEffects, ExecutionBudget, ExecutionState, InvocationRole, LanePolicy,
    Origin, WorkId, WorkPolicy,
};
use workloop_core::identity::{
    ActorRole, AdapterId, ChangeRequestId, ChangeRequestRef, CommitRevision, CredentialRef,
    HostActorId, HostActorRef, HostCapability, HostInstanceId, RepositoryId, RepositoryRef,
    RoleBinding,
};
use workloop_core::mergeability::{
    MAX_CONFLICT_RECHECKS_PER_PASS, MAX_MERGE_CHECKS_PER_PASS, MAX_MERGE_RECHECKS_PER_PASS,
    MAX_MERGEABILITY_REASON_CHARS, MergeabilityState,
};
use workloop_core::observation::{
    Completeness, DeliveryId, DeliveryScope, HostActionStatus, NormalizedEffectFact, Observation,
    ObservationFact,
};
use workloop_core::store::{Effect, HostAction, HostActionIntent, Store};
use workloop_core::work::{HostTemplate, WorkloopConfig, handle_command};
use workloop_github::adapter::GitHubAdapter;
use workloop_github::api::{GitHubApi, PullState, RemotePull};
use workloop_github::fixture::FixtureGithub;
use workloop_store::sqlite::SqliteStore;

mod support;
use support::InMemoryGitHub;

const NOW: i64 = 1_700_000_000;

fn host() -> HostInstanceId {
    HostInstanceId::trusted("conflict-host")
}

fn repo() -> RepositoryRef {
    RepositoryRef::new(host(), RepositoryId::trusted("conflict-repo"))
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

fn submit(store: &SqliteStore, config: &WorkloopConfig, key: &str) -> WorkId {
    let decision = handle_command(
        store,
        config,
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("sibling-conflicts".into()),
            idempotency_key: key.into(),
            body: CommandBody::Submit {
                intent: "sibling conflict contract".into(),
                sources: vec![],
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

/// Record the durable `ChangeOpened` effect that attributes a change to
/// a Work — the stable ownership edge the sibling scan reads.
fn record_change(store: &SqliteStore, work: &WorkId, change: &ChangeRequestRef) {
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
                        target_branch: "main".into(),
                        title: "sibling".into(),
                        body: String::new(),
                    },
                    payload_digest: "sibling-conflict".into(),
                    status: HostActionStatus::Applied,
                    authenticated_actor: Some(actor()),
                    effects: vec![NormalizedEffectFact::ChangeOpened {
                        change: change.clone(),
                        head: rev(&format!("{}-head", change.change_request.as_str())),
                        source_branch: format!("work/{}", work.0),
                        target_branch: "main".into(),
                    }],
                    created_seq,
                },
            })?;
            Ok(())
        })
        .unwrap();
}

/// How many pairs on the Work hold a service record. The merge-check
/// service is a per-pair cursor on the usage row — one bounded record
/// per pair, overwritten in place, never an observation per pass.
fn merge_check_facts(store: &SqliteStore, work: &WorkId) -> usize {
    store
        .transact(|tx| tx.work_usage(work))
        .unwrap()
        .map(|usage| usage.merge_check_services.len())
        .unwrap_or(0)
}

/// The Work's service records `(observed, seq)`: the positions the
/// least-recently-serviced ordering reads, one per serviced pair.
fn merge_check_positions(store: &SqliteStore, work: &WorkId) -> Vec<(i64, i64)> {
    store
        .transact(|tx| tx.work_usage(work))
        .unwrap()
        .map(|usage| {
            usage
                .merge_check_services
                .iter()
                .map(|s| (s.observed_unix_seconds, s.serviced_seq))
                .collect()
        })
        .unwrap_or_default()
}

/// Settle the Work's active Execution: a terminal Work owes no head
/// poll, so every pull read it still causes is merge detection.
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

/// Seed `count` terminal Works each holding one recorded, never-merged
/// open change — the merge-detection backlog the bound must cover.
fn unmerged_works(
    store: &SqliteStore,
    config: &WorkloopConfig,
    api: &mut InMemoryGitHub,
    prefix: &str,
    count: usize,
) -> Vec<WorkId> {
    (0..count)
        .map(|index| {
            let work = submit(store, config, &format!("{prefix}-{index}"));
            api.seed_branch(
                &repo(),
                &format!("work/{prefix}-{index}"),
                &format!("{prefix}-head-{index}"),
            );
            let pull = api
                .open_pull(
                    &repo(),
                    &format!("work/{prefix}-{index}"),
                    "main",
                    &format!("{prefix}-{index}"),
                    "",
                )
                .unwrap();
            let change = change(&pull.id);
            record_change(store, &work, &change);
            ingest_head(
                store,
                config,
                &work,
                &change,
                &format!("{prefix}-head-{index}"),
            );
            finish_execution(store, &work);
            work
        })
        .collect()
}

/// How many `ChangeHead` observations the Work carries for one change —
/// the durable evidence the pair's head poll actually ran.
fn head_facts(store: &SqliteStore, work: &WorkId, change: &ChangeRequestRef) -> usize {
    store
        .transact(|tx| tx.observations_for_work(work))
        .unwrap()
        .iter()
        .filter(|o| matches!(&o.fact, ObservationFact::ChangeHead { change: c, .. } if c == change))
        .count()
}

/// How many `ChangeMerged` observations the Work carries — the merge
/// evidence each bound Work must hold for its own lane, not a shared
/// record another Work's lane read once.
fn merged_facts(store: &SqliteStore, work: &WorkId) -> usize {
    store
        .transact(|tx| tx.observations_for_work(work))
        .unwrap()
        .iter()
        .filter(|o| matches!(o.fact, ObservationFact::ChangeMerged { .. }))
        .count()
}

fn mergeability_facts(store: &SqliteStore, work: &WorkId) -> usize {
    store
        .transact(|tx| tx.observations_for_work(work))
        .unwrap()
        .iter()
        .filter(|o| matches!(o.fact, ObservationFact::Mergeability { .. }))
        .count()
}

fn fix_requests(store: &SqliteStore, work: &WorkId) -> usize {
    store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .filter(|r| &r.work_id == work && r.role == InvocationRole::Fix)
        .count()
}

#[test]
fn a_recorded_merge_rechecks_siblings_and_one_steady_conflict_triggers_once() {
    let store = SqliteStore::in_memory(4).unwrap();
    let config = config();
    let merged_work = submit(&store, &config, "merged-work");
    let sibling_work = submit(&store, &config, "sibling-work");
    let merged = change("cr-merged");
    let sibling = change("cr-sibling");
    record_change(&store, &merged_work, &merged);
    record_change(&store, &sibling_work, &sibling);

    let mut fixture = FixtureGithub::new();
    fixture.set_change_head(&merged, "merged-head", &actor());
    fixture.set_change_head(&sibling, "sibling-head", &actor());
    fixture.set_branch(&repo(), "main", "new-base", &actor());
    fixture.set_merged(&merged);
    fixture.set_change_mergeability(
        &sibling,
        MergeabilityState::Conflicting,
        &["src/a.rs", "src/b.rs"],
    );

    let report = fixture
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    assert_eq!(report.sibling_conflicts, 1);
    assert_eq!(mergeability_facts(&store, &sibling_work), 1);
    assert_eq!(fix_requests(&store, &sibling_work), 1);
    let request = store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .find(|r| r.work_id == sibling_work && r.role == InvocationRole::Fix)
        .unwrap();
    assert_eq!(
        request.payload["source_revision"],
        serde_json::json!(rev("sibling-head"))
    );
    assert_eq!(
        request.payload["target_revision"],
        serde_json::json!(rev("new-base"))
    );
    assert_eq!(
        request.payload["conflicting_paths"],
        serde_json::json!(["src/a.rs", "src/b.rs"])
    );

    // A second pass re-observes the same merged state: the conflicted
    // pair's verdict is already recorded and settled, so it is never
    // re-read — no new fact, no second trigger.
    let report = fixture
        .refresh_sources(&store, &config, &mut || NOW + 1, None, None)
        .unwrap();
    assert_eq!(report.sibling_conflicts, 0);
    assert_eq!(mergeability_facts(&store, &sibling_work), 1);
    assert_eq!(fix_requests(&store, &sibling_work), 1);
}

#[test]
fn sibling_rechecks_stop_at_the_per_pass_bound() {
    let store = SqliteStore::in_memory(2).unwrap();
    let config = config();
    let merged_work = submit(&store, &config, "merged-work-bound");
    let merged = change("cr-merged-bound");
    record_change(&store, &merged_work, &merged);

    let mut fixture = FixtureGithub::new();
    fixture.set_change_head(&merged, "merged-head", &actor());
    fixture.set_branch(&repo(), "main", "new-base", &actor());
    fixture.set_merged(&merged);
    let siblings = MAX_CONFLICT_RECHECKS_PER_PASS + 2;
    for index in 0..siblings {
        let work = submit(&store, &config, &format!("sibling-{index}"));
        let change = change(&format!("cr-sibling-{index}"));
        record_change(&store, &work, &change);
        fixture.set_change_head(&change, &format!("head-{index}"), &actor());
        fixture.set_change_mergeability(
            &change,
            MergeabilityState::Conflicting,
            &["src/shared.rs"],
        );
    }

    let report = fixture
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    assert_eq!(report.sibling_conflicts, MAX_CONFLICT_RECHECKS_PER_PASS);
    assert!(
        report
            .deferred
            .iter()
            .any(|d| d.starts_with("merge-siblings:")),
        "the remainder is deferred, not silently dropped: {:?}",
        report.deferred
    );
}

#[test]
fn historical_merges_on_one_target_are_scanned_once() {
    let store = SqliteStore::in_memory(4).unwrap();
    let config = config();
    let mut fixture = FixtureGithub::new();
    // Three historical merges already landed on `main`; each would have
    // triggered its own full scan if the recheck were per merge.
    for index in 0..3 {
        let work = submit(&store, &config, &format!("history-merged-{index}"));
        let change = change(&format!("cr-history-merged-{index}"));
        record_change(&store, &work, &change);
        fixture.set_change_head(&change, &format!("history-head-{index}"), &actor());
        fixture.set_merged(&change);
    }
    let sibling_work = submit(&store, &config, "history-sibling");
    let sibling = change("cr-history-sibling");
    record_change(&store, &sibling_work, &sibling);
    fixture.set_change_head(&sibling, "history-sibling-head", &actor());
    fixture.set_branch(&repo(), "main", "new-base", &actor());
    fixture.set_change_mergeability(&sibling, MergeabilityState::Conflicting, &["src/shared.rs"]);

    let report = fixture
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    assert!(
        report.merge_rechecks <= 2,
        "one merge scan plus its one sibling, not one per historical merge: {report:?}"
    );
    assert_eq!(
        report.sibling_conflicts, 1,
        "the conflicting sibling is observed once, not once per merge: {report:?}"
    );
    assert_eq!(mergeability_facts(&store, &sibling_work), 1);
    assert_eq!(fix_requests(&store, &sibling_work), 1);

    // A later pass still scans the target once, but the steady
    // conflicted pair's recorded verdict is settled: it is never
    // re-read, so no second trigger can mint.
    let report = fixture
        .refresh_sources(&store, &config, &mut || NOW + 1, None, None)
        .unwrap();
    assert!(report.merge_rechecks <= 2, "{report:?}");
    assert_eq!(report.sibling_conflicts, 0);
    assert_eq!(mergeability_facts(&store, &sibling_work), 1);
    assert_eq!(fix_requests(&store, &sibling_work), 1);
}

#[test]
fn the_production_adapter_does_not_rescan_each_historical_merge() {
    let store = SqliteStore::in_memory(4).unwrap();
    let config = config();
    let mut api = InMemoryGitHub::new();
    api.seed_branch(&repo(), "main", "old-base");
    // Three historical merges on `main`, each with its own pull and
    // recorded head — the accumulated history the recheck must not
    // multiply.
    let mut merged_pulls = Vec::new();
    for index in 0..3 {
        let work = submit(&store, &config, &format!("adapter-history-{index}"));
        let branch = format!("work/history-{index}");
        let head = format!("history-head-{index}");
        api.seed_branch(&repo(), &branch, &head);
        let pull = api
            .open_pull(&repo(), &branch, "main", &format!("history-{index}"), "")
            .unwrap();
        let merged = change(&pull.id);
        record_change(&store, &work, &merged);
        ingest_head(&store, &config, &work, &merged, &head);
        merged_pulls.push(pull.id);
    }
    let sibling_work = submit(&store, &config, "adapter-history-sibling");
    api.seed_branch(&repo(), "work/history-sibling", "history-sibling-head");
    let sibling_pull = api
        .open_pull(
            &repo(),
            "work/history-sibling",
            "main",
            "history-sibling",
            "",
        )
        .unwrap();
    let sibling = change(&sibling_pull.id);
    record_change(&store, &sibling_work, &sibling);
    ingest_head(
        &store,
        &config,
        &sibling_work,
        &sibling,
        "history-sibling-head",
    );
    api.seed_branch(&repo(), "main", "new-base");
    for pull_id in &merged_pulls {
        api.set_pull_merged(&repo(), pull_id);
    }
    api.set_pull_mergeability(
        &repo(),
        &sibling_pull.id,
        Some(false),
        "dirty",
        "new-base",
        &["src/shared.rs"],
    );

    let mut adapter = GitHubAdapter::new(api);
    let first = adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    assert!(
        first.merge_rechecks <= 2,
        "three historical merges on one target take one scan: {first:?}"
    );
    assert_eq!(
        first.sibling_conflicts, 1,
        "the conflicting sibling is observed once, not once per merge: {first:?}"
    );

    let second = adapter
        .refresh_sources(&store, &config, &mut || NOW + 1, None, None)
        .unwrap();
    assert!(
        second.merge_rechecks <= 2,
        "a recorded merge is not re-read and the target is scanned once: {second:?}"
    );
    // The steady conflicted pair's recorded verdict is settled, so the
    // second pass never re-reads it — no new fact, no second trigger.
    assert_eq!(second.sibling_conflicts, 0);
    assert_eq!(mergeability_facts(&store, &sibling_work), 1);
    assert_eq!(fix_requests(&store, &sibling_work), 1);
}

#[test]
fn siblings_deferred_by_the_per_pass_bound_are_checked_on_a_later_pass() {
    // Enough capacity slots that every sibling's Fix request can be
    // admitted; the per-pass bound under test is the conflict re-check
    // budget, not the execution capacity gate.
    let store = SqliteStore::in_memory(32).unwrap();
    let config = config();
    let merged_work = submit(&store, &config, "merged-work-progress");
    let merged = change("cr-merged-progress");
    record_change(&store, &merged_work, &merged);

    let mut fixture = FixtureGithub::new();
    fixture.set_change_head(&merged, "merged-head", &actor());
    fixture.set_branch(&repo(), "main", "new-base", &actor());
    fixture.set_merged(&merged);
    let siblings = MAX_CONFLICT_RECHECKS_PER_PASS + 2;
    let mut works = Vec::new();
    for index in 0..siblings {
        let work = submit(&store, &config, &format!("progress-sibling-{index}"));
        let change = change(&format!("cr-progress-sibling-{index}"));
        record_change(&store, &work, &change);
        fixture.set_change_head(&change, &format!("progress-head-{index}"), &actor());
        fixture.set_change_mergeability(
            &change,
            MergeabilityState::Conflicting,
            &["src/shared.rs"],
        );
        works.push(work);
    }

    let first = fixture
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    assert_eq!(first.sibling_conflicts, MAX_CONFLICT_RECHECKS_PER_PASS);
    for (index, work) in works
        .iter()
        .enumerate()
        .skip(MAX_CONFLICT_RECHECKS_PER_PASS)
    {
        assert_eq!(mergeability_facts(&store, work), 0, "sibling {index} waits");
        assert_eq!(fix_requests(&store, work), 0, "sibling {index} waits");
    }

    // A steady pass reaches the deferred tail first: the leading
    // siblings' recorded verdicts are settled for the same pair, so
    // they are never re-read and the whole bound lands on the
    // unrecorded remainder.
    let second = fixture
        .refresh_sources(&store, &config, &mut || NOW + 1, None, None)
        .unwrap();
    assert_eq!(
        second.sibling_conflicts,
        siblings - MAX_CONFLICT_RECHECKS_PER_PASS
    );
    for (index, work) in works.iter().enumerate() {
        assert_eq!(
            mergeability_facts(&store, work),
            1,
            "sibling {index} is observed"
        );
        assert_eq!(
            fix_requests(&store, work),
            1,
            "sibling {index} triggers exactly once"
        );
    }

    // With every pair recorded and settled, a steady pass reads nothing
    // at all — re-reading a settled pair could only re-mint a deduped
    // fact — even when the leading set has since merged away.
    for index in 0..MAX_CONFLICT_RECHECKS_PER_PASS {
        fixture.set_merged(&change(&format!("cr-progress-sibling-{index}")));
    }
    let third = fixture
        .refresh_sources(&store, &config, &mut || NOW + 2, None, None)
        .unwrap();
    assert_eq!(third.sibling_conflicts, 0);
}

#[test]
fn a_settled_pair_is_not_re_read_but_a_provisional_one_is_resolved() {
    // Two siblings on one target: one settles Conflicting on the first
    // pass, the other is still provisional. A settled verdict at an
    // exact `(head, base)` pair is final for the episode — a later
    // pass never re-reads it, so a same-pair host change mints
    // nothing — while a provisional `Unknown` verdict is re-read until
    // it settles.
    let store = SqliteStore::in_memory(4).unwrap();
    let config = config();
    let merged_work = submit(&store, &config, "settle-merged");
    let settled_work = submit(&store, &config, "settle-sibling");
    let pending_work = submit(&store, &config, "pending-sibling");
    let merged = change("cr-settle-merged");
    let settled = change("cr-settle-sibling");
    let pending = change("cr-pending-sibling");
    record_change(&store, &merged_work, &merged);
    record_change(&store, &settled_work, &settled);
    record_change(&store, &pending_work, &pending);

    let mut fixture = FixtureGithub::new();
    fixture.set_change_head(&merged, "merged-head", &actor());
    fixture.set_change_head(&settled, "settled-head", &actor());
    fixture.set_change_head(&pending, "pending-head", &actor());
    fixture.set_branch(&repo(), "main", "new-base", &actor());
    fixture.set_merged(&merged);
    fixture.set_change_mergeability(&settled, MergeabilityState::Conflicting, &["src/a.rs"]);
    fixture.set_change_mergeability(&pending, MergeabilityState::Unknown, &[]);

    let first = fixture
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    assert_eq!(first.sibling_conflicts, 1);
    assert_eq!(mergeability_facts(&store, &settled_work), 1);
    assert_eq!(mergeability_facts(&store, &pending_work), 1);
    assert_eq!(fix_requests(&store, &pending_work), 0);

    fixture.set_change_mergeability(&settled, MergeabilityState::Mergeable, &[]);
    fixture.set_change_mergeability(&pending, MergeabilityState::Conflicting, &["src/b.rs"]);
    let second = fixture
        .refresh_sources(&store, &config, &mut || NOW + 1, None, None)
        .unwrap();
    assert_eq!(
        second.sibling_conflicts, 1,
        "only the provisional sibling is re-read"
    );
    assert_eq!(
        mergeability_facts(&store, &settled_work),
        1,
        "a settled pair is never re-read"
    );
    assert_eq!(
        mergeability_facts(&store, &pending_work),
        2,
        "the provisional verdict resolves to a new fact"
    );
    assert_eq!(fix_requests(&store, &pending_work), 1);
}

#[test]
fn the_pass_deadline_defers_the_merge_recheck() {
    let store = SqliteStore::in_memory(4).unwrap();
    let config = config();
    let merged_work = submit(&store, &config, "deadline-merged");
    let sibling_work = submit(&store, &config, "deadline-sibling");
    let merged = change("cr-deadline-merged");
    let sibling = change("cr-deadline-sibling");
    record_change(&store, &merged_work, &merged);
    record_change(&store, &sibling_work, &sibling);

    let mut fixture = FixtureGithub::new();
    fixture.set_change_head(&merged, "merged-head", &actor());
    fixture.set_change_head(&sibling, "sibling-head", &actor());
    fixture.set_branch(&repo(), "main", "new-base", &actor());
    fixture.set_merged(&merged);
    fixture.set_change_mergeability(&sibling, MergeabilityState::Conflicting, &["src/shared.rs"]);

    // The clock advances on every read: the pass begins inside the
    // deadline and crosses it mid-pass, so the explicit bound must
    // defer the merge re-check on the live clock — a comparison
    // against the refresh-start timestamp could never fire.
    let mut tick = 0i64;
    let mut clock = move || {
        tick += 1;
        NOW + tick
    };
    let report = fixture
        .refresh_sources(&store, &config, &mut clock, Some(NOW + 4), None)
        .unwrap();
    assert!(
        report.deferred.iter().any(|d| d.starts_with("merge:")),
        "the merge re-check defers once the live clock passes the deadline: {:?}",
        report.deferred
    );
    assert_eq!(mergeability_facts(&store, &sibling_work), 0);
}

/// Record the pair's merge evidence directly — the durable proof the
/// merge-scan leg reads instead of re-reading the pull.
fn ingest_merge(
    store: &SqliteStore,
    config: &WorkloopConfig,
    work: &WorkId,
    change: &ChangeRequestRef,
    head: &str,
    base: &str,
    target_branch: &str,
) {
    workloop_core::work::handle_observation(
        store,
        config,
        &Observation {
            delivery: Some(DeliveryId {
                scope: DeliveryScope::Local,
                source: "sibling-test".into(),
                event_id: format!("merged:{}:{}", work.0, change.change_request.as_str()),
            }),
            subject_work_id: Some(work.clone()),
            subject_execution_id: None,
            fact: ObservationFact::ChangeMerged {
                change: change.clone(),
                head: rev(head),
                base: rev(base),
                target_branch: target_branch.into(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}

fn ingest_head(
    store: &SqliteStore,
    config: &WorkloopConfig,
    work: &WorkId,
    change: &ChangeRequestRef,
    head: &str,
) {
    workloop_core::work::handle_observation(
        store,
        config,
        &Observation {
            delivery: Some(DeliveryId {
                scope: DeliveryScope::Local,
                source: "sibling-test".into(),
                event_id: format!("head:{}:{}", work.0, change.change_request.as_str()),
            }),
            subject_work_id: Some(work.clone()),
            subject_execution_id: None,
            fact: ObservationFact::ChangeHead {
                change: change.clone(),
                head: rev(head),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}

#[test]
fn the_production_adapter_rechecks_siblings_after_a_merged_read() {
    let store = SqliteStore::in_memory(4).unwrap();
    let config = config();
    let merged_work = submit(&store, &config, "adapter-merged-work");
    let sibling_work = submit(&store, &config, "adapter-sibling-work");

    let mut api = InMemoryGitHub::new();
    api.seed_branch(&repo(), "work/merged", "merged-head");
    api.seed_branch(&repo(), "work/sibling", "sibling-head");
    api.seed_branch(&repo(), "main", "old-base");
    let merged_pull = api
        .open_pull(&repo(), "work/merged", "main", "merged", "")
        .unwrap();
    let sibling_pull = api
        .open_pull(&repo(), "work/sibling", "main", "sibling", "")
        .unwrap();
    let merged = change(&merged_pull.id);
    let sibling = change(&sibling_pull.id);
    record_change(&store, &merged_work, &merged);
    record_change(&store, &sibling_work, &sibling);
    ingest_head(&store, &config, &merged_work, &merged, "merged-head");
    ingest_head(&store, &config, &sibling_work, &sibling, "sibling-head");
    api.seed_branch(&repo(), "main", "new-base");
    api.set_pull_merged(&repo(), &merged_pull.id);
    api.set_pull_mergeability(
        &repo(),
        &sibling_pull.id,
        Some(false),
        "dirty",
        "new-base",
        &["src/a.rs"],
    );

    let mut adapter = GitHubAdapter::new(api);
    let report = adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    assert_eq!(report.sibling_conflicts, 1);
    assert_eq!(mergeability_facts(&store, &sibling_work), 1);
    assert_eq!(fix_requests(&store, &sibling_work), 1);
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    let request = requests
        .iter()
        .find(|r| r.work_id == sibling_work && r.role == InvocationRole::Fix)
        .unwrap();
    assert_eq!(
        request.payload["source_revision"],
        serde_json::json!(rev("sibling-head"))
    );
    assert_eq!(
        request.payload["target_revision"],
        serde_json::json!(rev("new-base"))
    );
}

#[test]
fn the_production_adapter_makes_progress_on_deferred_siblings() {
    // Enough capacity slots for every sibling's Fix request; the bound
    // under test is the conflict re-check budget.
    let store = SqliteStore::in_memory(32).unwrap();
    let config = config();
    let merged_work = submit(&store, &config, "adapter-progress-merged");
    let mut api = InMemoryGitHub::new();
    api.seed_branch(&repo(), "work/merged-progress", "merged-progress-head");
    api.seed_branch(&repo(), "main", "old-base");
    let merged_pull = api
        .open_pull(
            &repo(),
            "work/merged-progress",
            "main",
            "merged-progress",
            "",
        )
        .unwrap();
    let merged = change(&merged_pull.id);
    record_change(&store, &merged_work, &merged);
    ingest_head(
        &store,
        &config,
        &merged_work,
        &merged,
        "merged-progress-head",
    );

    let siblings = MAX_CONFLICT_RECHECKS_PER_PASS + 2;
    let mut works = Vec::new();
    for index in 0..siblings {
        let work = submit(
            &store,
            &config,
            &format!("adapter-progress-sibling-{index}"),
        );
        api.seed_branch(
            &repo(),
            &format!("work/progress-{index}"),
            &format!("progress-head-{index}"),
        );
        let pull = api
            .open_pull(
                &repo(),
                &format!("work/progress-{index}"),
                "main",
                &format!("progress-{index}"),
                "",
            )
            .unwrap();
        let sibling = change(&pull.id);
        record_change(&store, &work, &sibling);
        ingest_head(
            &store,
            &config,
            &work,
            &sibling,
            &format!("progress-head-{index}"),
        );
        works.push((work, pull.id));
    }
    api.seed_branch(&repo(), "main", "new-base");
    api.set_pull_merged(&repo(), &merged_pull.id);
    for (_, pull_id) in &works {
        api.set_pull_mergeability(
            &repo(),
            pull_id,
            Some(false),
            "dirty",
            "new-base",
            &["src/shared.rs"],
        );
    }

    let mut adapter = GitHubAdapter::new(api);
    let first = adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    assert_eq!(first.sibling_conflicts, MAX_CONFLICT_RECHECKS_PER_PASS);
    for (index, (work, _)) in works
        .iter()
        .enumerate()
        .skip(MAX_CONFLICT_RECHECKS_PER_PASS)
    {
        assert_eq!(mergeability_facts(&store, work), 0, "sibling {index} waits");
    }

    // A steady pass reaches the deferred tail first: the leading
    // siblings' recorded verdicts are settled for the same pair, so
    // they are never re-read and the whole bound lands on the
    // unrecorded remainder.
    let second = adapter
        .refresh_sources(&store, &config, &mut || NOW + 1, None, None)
        .unwrap();
    assert_eq!(
        second.sibling_conflicts,
        works.len() - MAX_CONFLICT_RECHECKS_PER_PASS
    );
    for (index, (work, _)) in works.iter().enumerate() {
        assert_eq!(
            mergeability_facts(&store, work),
            1,
            "sibling {index} is observed"
        );
        assert_eq!(
            fix_requests(&store, work),
            1,
            "sibling {index} triggers exactly once"
        );
    }

    // With every pair recorded and settled, a steady pass reads nothing
    // at all — re-reading a settled pair could only re-mint a deduped
    // fact — even when the leading set has since merged away.
    for (_, pull_id) in works.iter().take(MAX_CONFLICT_RECHECKS_PER_PASS) {
        adapter.client_mut().set_pull_merged(&repo(), pull_id);
    }
    let third = adapter
        .refresh_sources(&store, &config, &mut || NOW + 2, None, None)
        .unwrap();
    assert_eq!(third.sibling_conflicts, 0);
}

#[test]
fn the_pass_deadline_defers_sibling_rechecks_mid_scan() {
    let store = SqliteStore::in_memory(4).unwrap();
    let config = config();
    let merged_work = submit(&store, &config, "deadline-adapter-merged");
    let sibling_work = submit(&store, &config, "deadline-adapter-sibling");
    let mut api = InMemoryGitHub::new();
    api.seed_branch(&repo(), "work/deadline-merged", "merged-head");
    api.seed_branch(&repo(), "work/deadline-sibling", "sibling-head");
    api.seed_branch(&repo(), "main", "old-base");
    let merged_pull = api
        .open_pull(
            &repo(),
            "work/deadline-merged",
            "main",
            "deadline-merged",
            "",
        )
        .unwrap();
    let sibling_pull = api
        .open_pull(
            &repo(),
            "work/deadline-sibling",
            "main",
            "deadline-sibling",
            "",
        )
        .unwrap();
    let merged = change(&merged_pull.id);
    let sibling = change(&sibling_pull.id);
    record_change(&store, &merged_work, &merged);
    record_change(&store, &sibling_work, &sibling);
    ingest_head(&store, &config, &merged_work, &merged, "merged-head");
    ingest_head(&store, &config, &sibling_work, &sibling, "sibling-head");
    api.seed_branch(&repo(), "main", "new-base");
    api.set_pull_merged(&repo(), &merged_pull.id);
    api.set_pull_mergeability(
        &repo(),
        &sibling_pull.id,
        Some(false),
        "dirty",
        "new-base",
        &["src/shared.rs"],
    );

    let mut adapter = GitHubAdapter::new(api);
    // The clock advances on every read: the merge scan itself starts
    // inside the deadline, but the sibling re-check's live-clock
    // read lands past it and must defer — a comparison against the
    // refresh-start timestamp could never fire.
    let mut tick = 0i64;
    let mut clock = move || {
        tick += 1;
        NOW + tick
    };
    let report = adapter
        .refresh_sources(&store, &config, &mut clock, Some(NOW + 6), None)
        .unwrap();
    assert!(
        report
            .deferred
            .iter()
            .any(|d| d.starts_with("merge-siblings:")),
        "the sibling re-check defers once the live clock passes the deadline: {:?}",
        report.deferred
    );
    assert_eq!(mergeability_facts(&store, &sibling_work), 0);
}

#[test]
fn a_scoped_refresh_never_rechecks_a_sibling_outside_the_scope() {
    let store = SqliteStore::in_memory(4).unwrap();
    let config = config();
    let merged_work = submit(&store, &config, "scoped-merged");
    let outside_work = submit(&store, &config, "scoped-outside");
    let merged = change("cr-scoped-merged");
    let outside = change("cr-scoped-outside");
    record_change(&store, &merged_work, &merged);
    record_change(&store, &outside_work, &outside);

    let mut fixture = FixtureGithub::new();
    fixture.set_change_head(&merged, "merged-head", &actor());
    fixture.set_change_head(&outside, "outside-head", &actor());
    fixture.set_branch(&repo(), "main", "new-base", &actor());
    fixture.set_merged(&merged);
    fixture.set_change_mergeability(&outside, MergeabilityState::Conflicting, &["src/shared.rs"]);

    // The merge belongs to the scoped Work, but the only conflicted
    // sibling belongs to another Work: a scoped (`run --work`) pass
    // must record nothing for it.
    let report = fixture
        .refresh_sources(&store, &config, &mut || NOW, None, Some(&merged_work))
        .unwrap();
    assert_eq!(report.sibling_conflicts, 0);
    assert_eq!(mergeability_facts(&store, &outside_work), 0);
    assert_eq!(fix_requests(&store, &outside_work), 0);
}

#[test]
fn the_production_adapter_does_not_recheck_an_out_of_scope_sibling() {
    let store = SqliteStore::in_memory(4).unwrap();
    let config = config();
    let merged_work = submit(&store, &config, "adapter-scoped-merged");
    let outside_work = submit(&store, &config, "adapter-scoped-outside");
    let mut api = InMemoryGitHub::new();
    api.seed_branch(&repo(), "work/scoped-merged", "merged-head");
    api.seed_branch(&repo(), "work/scoped-outside", "outside-head");
    api.seed_branch(&repo(), "main", "old-base");
    let merged_pull = api
        .open_pull(&repo(), "work/scoped-merged", "main", "merged", "")
        .unwrap();
    let outside_pull = api
        .open_pull(&repo(), "work/scoped-outside", "main", "outside", "")
        .unwrap();
    let merged = change(&merged_pull.id);
    let outside = change(&outside_pull.id);
    record_change(&store, &merged_work, &merged);
    record_change(&store, &outside_work, &outside);
    ingest_head(&store, &config, &merged_work, &merged, "merged-head");
    ingest_head(&store, &config, &outside_work, &outside, "outside-head");
    api.seed_branch(&repo(), "main", "new-base");
    api.set_pull_merged(&repo(), &merged_pull.id);
    api.set_pull_mergeability(
        &repo(),
        &outside_pull.id,
        Some(false),
        "dirty",
        "new-base",
        &["src/shared.rs"],
    );

    let mut adapter = GitHubAdapter::new(api);
    let report = adapter
        .refresh_sources(&store, &config, &mut || NOW, None, Some(&merged_work))
        .unwrap();
    assert_eq!(report.sibling_conflicts, 0);
    assert_eq!(mergeability_facts(&store, &outside_work), 0);
    assert_eq!(fix_requests(&store, &outside_work), 0);
}

#[test]
fn an_unusable_sibling_head_is_bound_to_the_last_recorded_head() {
    let store = SqliteStore::in_memory(4).unwrap();
    let config = config();
    let merged_work = submit(&store, &config, "unknown-head-merged");
    let sibling_work = submit(&store, &config, "unknown-head-sibling");
    let mut api = InMemoryGitHub::new();
    api.seed_branch(&repo(), "work/unknown-merged", "merged-head");
    api.seed_branch(&repo(), "work/unknown-sibling", "sibling-head");
    api.seed_branch(&repo(), "main", "old-base");
    let merged_pull = api
        .open_pull(&repo(), "work/unknown-merged", "main", "merged", "")
        .unwrap();
    let sibling_pull = api
        .open_pull(&repo(), "work/unknown-sibling", "main", "sibling", "")
        .unwrap();
    let merged = change(&merged_pull.id);
    let sibling = change(&sibling_pull.id);
    record_change(&store, &merged_work, &merged);
    record_change(&store, &sibling_work, &sibling);
    ingest_head(&store, &config, &merged_work, &merged, "merged-head");
    ingest_head(&store, &config, &sibling_work, &sibling, "sibling-head");
    // The sibling's own head poll has nothing current to read; finish
    // it so the re-check (not the ordinary head poll) exercises the
    // unusable-head path.
    store
        .transact(|tx| {
            let execution = tx
                .active_execution(&sibling_work)?
                .expect("active execution");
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
    // The mergeability read carries no usable head.
    api.set_pull_head(&repo(), &sibling_pull.id, "");
    api.seed_branch(&repo(), "main", "new-base");
    api.set_pull_merged(&repo(), &merged_pull.id);
    api.set_pull_mergeability(
        &repo(),
        &sibling_pull.id,
        Some(false),
        "dirty",
        "new-base",
        &["src/shared.rs"],
    );

    let mut adapter = GitHubAdapter::new(api);
    adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();

    let observed = store
        .transact(|tx| tx.observations_for_work(&sibling_work))
        .unwrap();
    let target = observed
        .iter()
        .find_map(|o| match &o.fact {
            ObservationFact::Mergeability { target, .. } => Some(target.clone()),
            _ => None,
        })
        .expect("the reported paths are retained as an unknown observation");
    assert_eq!(target.head.object, "sibling-head");
    assert_eq!(
        target.base.as_ref().map(|b| b.object.as_str()),
        Some("new-base"),
        "the unknown observation must not fabricate a head==base pair"
    );
}

#[test]
fn merge_detection_reads_are_bounded_per_pass() {
    let store = SqliteStore::in_memory(8).unwrap();
    let config = config();
    let mut api = InMemoryGitHub::new();
    api.seed_branch(&repo(), "main", "old-base");
    // More recorded changes than one pass may check. Every Work's
    // Execution is terminal — the documented detection set still
    // includes a completed Work's open change — so the bounded
    // detection loop is the only pull reader this pass.
    let unmerged = MAX_MERGE_CHECKS_PER_PASS + 2;
    let works = unmerged_works(&store, &config, &mut api, "detect", unmerged);

    let mut adapter = GitHubAdapter::new(api);
    let first = adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    assert_eq!(first.merge_detections, MAX_MERGE_CHECKS_PER_PASS);
    assert_eq!(
        adapter.client().pull_reads(),
        MAX_MERGE_CHECKS_PER_PASS,
        "a terminal backlog cannot make remote reads unbounded"
    );
    assert_eq!(
        first
            .deferred
            .iter()
            .filter(|d| d.starts_with("merge-check:"))
            .count(),
        unmerged - MAX_MERGE_CHECKS_PER_PASS,
        "the remainder is deferred, not silently dropped: {:?}",
        first.deferred
    );
    let checked: usize = works.iter().map(|w| merge_check_facts(&store, w)).sum();
    assert_eq!(checked, MAX_MERGE_CHECKS_PER_PASS);

    // The deferred tail is reached next pass: the pairs already
    // checked hold the newest durable records, so the never-checked
    // remainder orders first — the rest of the bound re-reads the
    // least recently checked pairs.
    let second = adapter
        .refresh_sources(&store, &config, &mut || NOW + 1, None, None)
        .unwrap();
    assert_eq!(second.merge_detections, MAX_MERGE_CHECKS_PER_PASS);
    for (index, work) in works.iter().enumerate() {
        assert!(
            merge_check_facts(&store, work) >= 1,
            "change {index} was checked"
        );
    }

    // A steady pass still re-reads inside the bound — least recently
    // checked first — instead of walking the whole backlog.
    let third = adapter
        .refresh_sources(&store, &config, &mut || NOW + 2, None, None)
        .unwrap();
    assert_eq!(third.merge_detections, MAX_MERGE_CHECKS_PER_PASS);
    assert_eq!(adapter.client().pull_reads(), 3 * MAX_MERGE_CHECKS_PER_PASS);

    // Honest attribution (#329 review): the remainder was set aside by
    // the per-pass item bound, never by the read window — a deadline
    // that never tripped stamps no cut flag, so the phase cannot label
    // this `cut=maintenance.source_refresh`.
    assert!(
        !first.deadline_cut,
        "an item-bound remainder is not a window cut: {:?}",
        first.deferred
    );

    // A scoped pass detects only the scoped Work's pair: one read,
    // its service record re-stamped, nothing recorded for the other
    // Works.
    let before = works
        .iter()
        .map(|w| merge_check_positions(&store, w))
        .collect::<Vec<_>>();
    adapter
        .refresh_sources(&store, &config, &mut || NOW + 3, None, Some(&works[0]))
        .unwrap();
    assert_eq!(
        adapter.client().pull_reads(),
        3 * MAX_MERGE_CHECKS_PER_PASS + 1
    );
    for (index, work) in works.iter().enumerate() {
        let after = merge_check_positions(&store, work);
        if index == 0 {
            assert!(
                after.first() > before[index].first(),
                "a scoped pass re-stamps the scoped work's service record"
            );
        } else {
            assert_eq!(
                after, before[index],
                "a scoped pass records nothing for another work's pair"
            );
        }
    }

    // The check record is inert: recorded with no subject execution it
    // resolves nothing and mints no trigger — a merge-detection pass
    // must leave every work's request ledger and execution state
    // untouched.
    for work in &works {
        assert_eq!(
            fix_requests(&store, work),
            0,
            "a merge check is not a repair trigger"
        );
        assert!(
            store
                .transact(|tx| tx.active_execution(work))
                .unwrap()
                .is_none(),
            "a merge check resolves no execution"
        );
    }
}

/// Honest attribution (#329 review): when the detection bound and the
/// deadline both govern the same remainder, the item bound takes
/// precedence — the bound already stopped the work, so a clock that
/// crosses the window while the bound-held remainder is being deferred
/// stamps no cut.
#[test]
fn an_item_bound_merge_check_remainder_is_not_a_window_cut() {
    let store = SqliteStore::in_memory(8).unwrap();
    let config = config();
    let mut api = InMemoryGitHub::new();
    api.seed_branch(&repo(), "main", "old-base");
    let unmerged = MAX_MERGE_CHECKS_PER_PASS + 2;
    let _works = unmerged_works(&store, &config, &mut api, "bound-cut", unmerged);

    let mut adapter = GitHubAdapter::new(api);
    // The clock advances on every read: the pass spends the detection
    // bound inside the deadline and crosses it only once the bound is
    // holding the remainder — one clock read per attributed pair and
    // one per serviced candidate puts the crossing on the first
    // bound-held candidate.
    let mut tick = 0i64;
    let mut clock = move || {
        tick += 1;
        NOW + tick
    };
    let report = adapter
        .refresh_sources(
            &store,
            &config,
            &mut clock,
            Some(NOW + 2 * MAX_MERGE_CHECKS_PER_PASS as i64 + 4),
            None,
        )
        .unwrap();
    assert_eq!(report.merge_detections, MAX_MERGE_CHECKS_PER_PASS);
    assert_eq!(
        report
            .deferred
            .iter()
            .filter(|d| d.starts_with("merge-check:"))
            .count(),
        unmerged - MAX_MERGE_CHECKS_PER_PASS,
        "the remainder is deferred, not silently dropped: {:?}",
        report.deferred
    );
    assert!(
        !report.deadline_cut,
        "the item bound, not the window, held the remainder: {:?}",
        report.deferred
    );
}

/// Honest attribution (#329 review): the merge-scan leg follows the
/// same precedence — a remainder the scan bound already holds is never
/// relabeled a window cut when the clock crosses mid-deferral.
#[test]
fn an_item_bound_merge_scan_remainder_is_not_a_window_cut() {
    let store = SqliteStore::in_memory(16).unwrap();
    let config = config();
    let mut api = InMemoryGitHub::new();
    api.seed_branch(&repo(), "main", "old-base");
    let targets = MAX_MERGE_RECHECKS_PER_PASS + 1;
    for index in 0..targets {
        let target = format!("scan-cut-target-{index}");
        api.seed_branch(&repo(), &target, &format!("scan-cut-base-{index}"));
        let work = submit(&store, &config, &format!("scan-cut-{index}"));
        let change = change(&format!("cr-scan-cut-{index}"));
        record_change(&store, &work, &change);
        ingest_head(
            &store,
            &config,
            &work,
            &change,
            &format!("scan-cut-head-{index}"),
        );
        ingest_merge(
            &store,
            &config,
            &work,
            &change,
            &format!("scan-cut-head-{index}"),
            &format!("scan-cut-base-{index}"),
            &target,
        );
        finish_execution(&store, &work);
        // A second bound Work that has not recorded the merge keeps the
        // target's settlement obligation alive (#885), so the scan-bound
        // remainder path below stays exercised instead of retiring.
        let witness = submit(&store, &config, &format!("scan-cut-witness-{index}"));
        record_change(&store, &witness, &change);
        ingest_head(
            &store,
            &config,
            &witness,
            &change,
            &format!("scan-cut-head-{index}"),
        );
        finish_execution(&store, &witness);
    }

    let mut adapter = GitHubAdapter::new(api);
    // One clock read per attributed pair, then one per scanned merge:
    // the deadline lands on the first candidate the scan bound holds.
    let mut tick = 0i64;
    let mut clock = move || {
        tick += 1;
        NOW + tick
    };
    let report = adapter
        .refresh_sources(
            &store,
            &config,
            &mut clock,
            Some(NOW + targets as i64 + MAX_MERGE_RECHECKS_PER_PASS as i64 + 2),
            None,
        )
        .unwrap();
    assert_eq!(
        report
            .deferred
            .iter()
            .filter(|d| d.starts_with("merge:"))
            .count(),
        targets - MAX_MERGE_RECHECKS_PER_PASS,
        "the bound-held remainder is deferred, not dropped: {report:?}",
    );
    assert!(
        !report.deadline_cut,
        "the scan bound, not the window, held the remainder: {:?}",
        report.deferred
    );
}

/// The fixture adapter mirrors the production ordering (#329 review):
/// a detection remainder the item bound holds is never relabeled a
/// window cut when the clock crosses mid-deferral.
#[test]
fn the_fixture_mirrors_item_bound_precedence_over_the_window() {
    let store = SqliteStore::in_memory(8).unwrap();
    let config = config();
    let unmerged = MAX_MERGE_CHECKS_PER_PASS + 2;
    let mut fixture = FixtureGithub::new();
    for index in 0..unmerged {
        let work = submit(&store, &config, &format!("fixture-bound-cut-{index}"));
        let change = change(&format!("cr-fixture-bound-cut-{index}"));
        record_change(&store, &work, &change);
        fixture.set_change_head(&change, &format!("bound-cut-head-{index}"), &actor());
    }

    // Same ticking clock as the production test: the deadline lands on
    // the first bound-held candidate.
    let mut tick = 0i64;
    let mut clock = move || {
        tick += 1;
        NOW + tick
    };
    let report = fixture
        .refresh_sources(
            &store,
            &config,
            &mut clock,
            Some(NOW + 2 * MAX_MERGE_CHECKS_PER_PASS as i64 + 4),
            None,
        )
        .unwrap();
    assert_eq!(report.merge_detections, MAX_MERGE_CHECKS_PER_PASS);
    assert_eq!(
        report
            .deferred
            .iter()
            .filter(|d| d.starts_with("merge-check:"))
            .count(),
        unmerged - MAX_MERGE_CHECKS_PER_PASS,
        "the remainder is deferred, not silently dropped: {:?}",
        report.deferred
    );
    assert!(
        !report.deadline_cut,
        "the item bound, not the window, held the remainder: {:?}",
        report.deferred
    );
}

/// Honest attribution (#329 review): the changed-source loop arms the
/// deadline only for a candidate the pass would actually service. A
/// window that crosses while only unserviceable candidates remain —
/// here, changes attributed to a repository this installation does
/// not serve — has stopped no work, so it stamps no cut and names no
/// deferred remainder.
#[test]
fn an_unserviceable_refresh_tail_never_arms_the_window() {
    let store = SqliteStore::in_memory(8).unwrap();
    let config = config();
    let api = InMemoryGitHub::new();
    for index in 0..3 {
        let work = submit(&store, &config, &format!("foreign-tail-{index}"));
        let foreign = ChangeRequestRef {
            repository: RepositoryRef::new(host(), RepositoryId::trusted("elsewhere")),
            change_request: ChangeRequestId::trusted(format!("cr-foreign-{index}")),
            display_number: Some(1),
        };
        record_change(&store, &work, &foreign);
    }

    let mut adapter = GitHubAdapter::new(api);
    // The clock crosses the deadline during the candidate walk: every
    // candidate is foreign, so none of them may arm the window.
    let mut tick = 0i64;
    let mut clock = move || {
        tick += 1;
        NOW + tick
    };
    let report = adapter
        .refresh_sources(&store, &config, &mut clock, Some(NOW + 2), None)
        .unwrap();
    assert!(
        !report.deadline_cut,
        "a tail the pass cannot service is not a window cut: {:?}",
        report.deferred
    );
    assert!(
        report.deferred.is_empty(),
        "no serviceable item was deferred: {:?}",
        report.deferred
    );
}

/// The same loop's deadline arm still governs real candidates: an
/// eligible (work, change) pair the window has already crossed defers
/// under the pass's own cut, so the tail is never silently dropped.
#[test]
fn a_serviceable_candidate_past_the_window_still_cuts() {
    let store = SqliteStore::in_memory(4).unwrap();
    let config = config();
    let api = InMemoryGitHub::new();
    let work = submit(&store, &config, "cut-eligible");
    record_change(&store, &work, &change("cr-cut-eligible"));

    let mut adapter = GitHubAdapter::new(api);
    let mut tick = 0i64;
    let mut clock = move || {
        tick += 1;
        NOW + tick
    };
    let report = adapter
        .refresh_sources(&store, &config, &mut clock, Some(NOW + 2), None)
        .unwrap();
    assert!(report.deadline_cut, "{report:?}");
    assert!(
        report
            .deferred
            .iter()
            .any(|d| d.starts_with(&format!("{}:", work.0))),
        "the unserviced pair is named in the remainder: {:?}",
        report.deferred
    );
}

/// The fixture mirrors the production adapter's filter-before-arm
/// ordering (#329 review): a refresh walk whose only candidates are
/// unserviceable — a change on a repository this installation does
/// not serve, and a change bound to a Work configured for another
/// repository — stamps no cut and names no deferred remainder when
/// the window closes mid-walk. The same filters apply to the
/// merge-detection candidates, so no `merge-check:` cut arms either.
#[test]
fn the_fixture_never_arms_the_window_over_an_unserviceable_tail() {
    let store = SqliteStore::in_memory(8).unwrap();
    let config = config();
    let mut fixture = FixtureGithub::new();

    // A change on a repository this installation does not serve.
    let foreign_work = submit(&store, &config, "foreign-change");
    let foreign = ChangeRequestRef {
        repository: RepositoryRef::new(host(), RepositoryId::trusted("elsewhere")),
        change_request: ChangeRequestId::trusted("cr-foreign"),
        display_number: Some(1),
    };
    record_change(&store, &foreign_work, &foreign);
    fixture.set_change_head(&foreign, "head-foreign", &actor());

    // A change on the served repository whose only bound Work is
    // configured for another repository — the binding filter, not the
    // repository match, decides this one.
    let mut other_config = config.clone();
    other_config.host.repository = RepositoryRef::new(host(), RepositoryId::trusted("other-repo"));
    let other_work = submit(&store, &other_config, "foreign-bound");
    let misbound = change("cr-misbound");
    record_change(&store, &other_work, &misbound);
    fixture.set_change_head(&misbound, "head-misbound", &actor());

    // The clock crosses the deadline during the walk: every candidate
    // is unserviceable, so none of them may arm the window.
    let mut tick = 0i64;
    let mut clock = move || {
        tick += 1;
        NOW + tick
    };
    let report = fixture
        .refresh_sources(&store, &config, &mut clock, Some(NOW + 2), None)
        .unwrap();
    assert!(
        !report.deadline_cut,
        "a tail the pass cannot service is not a window cut: {:?}",
        report.deferred
    );
    assert!(
        report.deferred.is_empty(),
        "no serviceable item was deferred: {:?}",
        report.deferred
    );
}

/// The same filters gate the head poll itself: a Work whose Execution
/// reached a terminal state owes no live-head read — merge detection
/// still tracks the recorded pair (a terminal Work's change can still
/// merge), but the poll services nothing and ingests nothing.
#[test]
fn the_fixture_owes_a_terminal_work_no_change_head_poll() {
    let store = SqliteStore::in_memory(8).unwrap();
    let config = config();
    let mut fixture = FixtureGithub::new();
    let work = submit(&store, &config, "terminal-work");
    let change = change("cr-terminal");
    record_change(&store, &work, &change);
    finish_execution(&store, &work);
    fixture.set_change_head(&change, "head-terminal", &actor());

    let report = fixture
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    assert_eq!(
        report.ingested, 0,
        "a terminal Work owes no head poll: {report:?}"
    );
    assert_eq!(
        report.merge_detections, 1,
        "merge detection still services the recorded pair: {report:?}"
    );
}

/// The fixture's deadline arm still governs real candidates: a
/// serviceable change the window has already crossed defers under the
/// pass's own cut, so the remainder is never silently dropped.
#[test]
fn the_fixture_still_cuts_on_a_serviceable_change_past_the_window() {
    let store = SqliteStore::in_memory(4).unwrap();
    let config = config();
    let mut fixture = FixtureGithub::new();
    let work = submit(&store, &config, "fixture-cut-eligible");
    let change = change("cr-fixture-cut");
    record_change(&store, &work, &change);
    fixture.set_change_head(&change, "head-cut", &actor());

    let mut tick = 0i64;
    let mut clock = move || {
        tick += 1;
        NOW + tick
    };
    let report = fixture
        .refresh_sources(&store, &config, &mut clock, Some(NOW + 2), None)
        .unwrap();
    assert!(report.deadline_cut, "{report:?}");
    assert!(
        report
            .deferred
            .iter()
            .any(|d| d == &format!("{}:{change}", work.0)),
        "the unserviced (Work, change) pair is named in the remainder: {:?}",
        report.deferred
    );
}

/// #329 review: the refresh worklist rotates least-recently-serviced —
/// a window that defers a backlog tail resumes it under the next
/// window instead of re-walking the leading items every pass
/// (docs/execution-loop.md §29).
#[test]
fn the_refresh_remainder_resumes_under_the_next_window() {
    let store = SqliteStore::in_memory(8).unwrap();
    let config = config();
    let mut api = InMemoryGitHub::new();
    api.seed_branch(&repo(), "main", "base");
    let mut pairs = Vec::new();
    for index in 0..4 {
        let work = submit(&store, &config, &format!("refresh-resume-{index}"));
        api.seed_branch(
            &repo(),
            &format!("work/refresh-resume-{index}"),
            &format!("head-{index}"),
        );
        let pull = api
            .open_pull(
                &repo(),
                &format!("work/refresh-resume-{index}"),
                "main",
                &format!("resume-{index}"),
                "",
            )
            .unwrap();
        let change = change(&pull.id);
        record_change(&store, &work, &change);
        pairs.push((work, change));
    }
    let mut adapter = GitHubAdapter::new(api);

    // Pass 1: the window covers the pass start plus the head of the
    // worklist — the rest of the backlog defers.
    let mut tick = 0i64;
    let mut clock = move || {
        tick += 1;
        NOW + tick
    };
    let first = adapter
        .refresh_sources(&store, &config, &mut clock, Some(NOW + 3), None)
        .unwrap();
    assert!(first.deadline_cut, "{first:?}");
    // The pass-1 deferred head is the first refresh item the window
    // left over — merge-leg `merge-check:` entries trail it.
    let deferred_head = first
        .deferred
        .iter()
        .find(|d| !d.starts_with("merge-check:"))
        .expect("a refresh candidate deferred: {first:?}");
    let (work, change) = pairs
        .iter()
        .find(|(w, _)| deferred_head.starts_with(&format!("{}:", w.0)))
        .expect("the deferred entry names a work's pair");
    assert_eq!(
        head_facts(&store, work, change),
        0,
        "the window cut before the deferred head polled"
    );

    // Pass 2 under the same tight window: the deferred tail services
    // FIRST — the leading candidate does not re-read while the tail
    // waits.
    let mut tick = 0i64;
    let mut clock = move || {
        tick += 1;
        NOW + tick
    };
    let second = adapter
        .refresh_sources(&store, &config, &mut clock, Some(NOW + 3), None)
        .unwrap();
    assert!(second.deadline_cut, "{second:?}");
    // The pass-1 deferred head's pair now holds its head evidence.
    assert_eq!(
        head_facts(&store, work, change),
        1,
        "the deferred tail resumes first: {:?} -> {:?}",
        first.deferred,
        second.deferred
    );
}

/// The fixture's refresh walk carries the same least-recently-serviced
/// cursor the production adapter stamps: a deferred tail leads the
/// next pass, so a fake-backed pass honors the same §29 resume.
#[test]
fn the_fixture_refresh_remainder_resumes_under_the_next_window() {
    let store = SqliteStore::in_memory(8).unwrap();
    let config = config();
    let mut fixture = FixtureGithub::new();
    let mut pairs = Vec::new();
    for index in 0..4 {
        let work = submit(&store, &config, &format!("fixture-resume-{index}"));
        let change = change(&format!("cr-resume-{index}"));
        record_change(&store, &work, &change);
        fixture.set_change_head(&change, &format!("head-{index}"), &actor());
        pairs.push((work, change));
    }

    let mut tick = 0i64;
    let mut clock = move || {
        tick += 1;
        NOW + tick
    };
    let first = fixture
        .refresh_sources(&store, &config, &mut clock, Some(NOW + 3), None)
        .unwrap();
    assert!(first.deadline_cut, "{first:?}");
    // The pass-1 deferred head is the first refresh item the window
    // left over — merge-leg `merge-check:` entries trail it.
    let deferred_head = first
        .deferred
        .iter()
        .find(|d| !d.starts_with("merge-check:"))
        .expect("a refresh candidate deferred: {first:?}");
    let (work, change) = pairs
        .iter()
        .find(|(w, _)| deferred_head.starts_with(&format!("{}:", w.0)))
        .expect("the deferred entry names a work's pair");
    assert_eq!(
        head_facts(&store, work, change),
        0,
        "the window cut before the deferred head polled"
    );

    let mut tick = 0i64;
    let mut clock = move || {
        tick += 1;
        NOW + tick
    };
    let second = fixture
        .refresh_sources(&store, &config, &mut clock, Some(NOW + 3), None)
        .unwrap();
    assert!(second.deadline_cut, "{second:?}");
    assert_eq!(
        head_facts(&store, work, change),
        1,
        "the deferred tail resumes first: {:?} -> {:?}",
        first.deferred,
        second.deferred
    );
}

#[test]
fn the_pass_deadline_defers_merge_detection() {
    let store = SqliteStore::in_memory(8).unwrap();
    let config = config();
    let mut api = InMemoryGitHub::new();
    api.seed_branch(&repo(), "main", "old-base");
    let unmerged = 2;
    let _works = unmerged_works(&store, &config, &mut api, "deadline-detect", unmerged);

    let mut adapter = GitHubAdapter::new(api);
    // The clock advances on every read: detection candidates must check
    // the live clock before paying a pull read, exactly like the merge
    // scan and sibling rechecks ahead of them.
    let mut tick = 0i64;
    let mut clock = move || {
        tick += 1;
        NOW + tick
    };
    let report = adapter
        .refresh_sources(&store, &config, &mut clock, Some(NOW + 2), None)
        .unwrap();
    assert_eq!(report.merge_detections, 0);
    assert_eq!(
        adapter.client().pull_reads(),
        0,
        "the deadline gates every detection read"
    );
    assert_eq!(
        report
            .deferred
            .iter()
            .filter(|d| d.starts_with("merge-check:"))
            .count(),
        unmerged,
        "both unmerged pairs defer on the live clock: {:?}",
        report.deferred
    );
}

#[test]
fn merge_detection_reaches_the_tail_at_equal_timestamps() {
    let store = SqliteStore::in_memory(8).unwrap();
    let config = config();
    let mut api = InMemoryGitHub::new();
    api.seed_branch(&repo(), "main", "old-base");
    let unmerged = MAX_MERGE_CHECKS_PER_PASS + 2;
    let works = unmerged_works(&store, &config, &mut api, "equal-ts", unmerged);

    // Every pass reports the same `now`: the least-recently-checked key
    // is second-granular, but never-checked pairs always sort first, so
    // the whole backlog is still reached within ceil(N/bound) passes.
    let mut adapter = GitHubAdapter::new(api);
    let passes = unmerged.div_ceil(MAX_MERGE_CHECKS_PER_PASS);
    for _ in 0..passes {
        adapter
            .refresh_sources(&store, &config, &mut || NOW, None, None)
            .unwrap();
    }
    for (index, work) in works.iter().enumerate() {
        assert!(
            merge_check_facts(&store, work) >= 1,
            "change {index} was checked within {passes} passes at equal timestamps"
        );
    }
}

#[test]
fn a_failed_detection_read_still_advances_the_ordering_key() {
    let store = SqliteStore::in_memory(8).unwrap();
    let config = config();
    let mut api = InMemoryGitHub::new();
    api.seed_branch(&repo(), "main", "old-base");
    let unmerged = MAX_MERGE_CHECKS_PER_PASS + 1;
    let works = unmerged_works(&store, &config, &mut api, "lost-detect", unmerged);

    let mut adapter = GitHubAdapter::new(api);
    adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    // Exactly one pair was deferred — it is still never-checked, so it
    // leads the ordering next pass and its read is the first issued.
    let deferred: Vec<&WorkId> = works
        .iter()
        .filter(|w| merge_check_facts(&store, w) == 0)
        .collect();
    assert_eq!(deferred.len(), 1, "one pair stayed never-checked");
    let deferred = deferred[0].clone();

    // The leading read is refused this pass: it consumed the bound and
    // must leave the durable ordering record — bound to the last
    // recorded head, the only truthful head the pair has — or the
    // failing pair would lead the queue forever and starve the tail.
    adapter.client_mut().lose_response("read_pull");
    adapter
        .refresh_sources(&store, &config, &mut || NOW + 1, None, None)
        .unwrap();
    let checks: Vec<String> = store
        .transact(|tx| tx.work_usage(&deferred))
        .unwrap()
        .map(|usage| {
            usage
                .merge_check_services
                .iter()
                .map(|s| s.head.object.clone())
                .collect()
        })
        .unwrap_or_default();
    assert_eq!(
        checks.len(),
        1,
        "a failed detection read records the check against the last recorded head"
    );
    assert!(
        checks[0].starts_with("lost-detect-head-"),
        "the record binds the pair's recorded head, got {checks:?}"
    );

    // The next pass reads the remaining backlog — the failed pair
    // holds the newest key and waits its turn like any checked pair.
    adapter
        .refresh_sources(&store, &config, &mut || NOW + 2, None, None)
        .unwrap();
    for (index, work) in works.iter().enumerate() {
        assert!(
            merge_check_facts(&store, work) >= 1,
            "change {index} was checked within three passes"
        );
    }
}

#[test]
fn an_unbindable_merged_read_still_advances_the_ordering_key() {
    let store = SqliteStore::in_memory(4).unwrap();
    let config = config();
    let mut api = InMemoryGitHub::new();
    // `main` is never seeded: the merged pull's new base can neither be
    // read nor hinted, so the merge can never be bound. The detection
    // read still ran — it must advance the ordering key every pass or
    // the unbindable pair would lead the queue forever.
    let merged_work = submit(&store, &config, "unbindable-merge");
    api.seed_branch(&repo(), "work/unbindable", "unbindable-head");
    let pull = api
        .open_pull(&repo(), "work/unbindable", "main", "unbindable", "")
        .unwrap();
    let change = change(&pull.id);
    record_change(&store, &merged_work, &change);
    ingest_head(&store, &config, &merged_work, &change, "unbindable-head");
    finish_execution(&store, &merged_work);
    api.set_pull_merged(&repo(), &pull.id);

    let mut adapter = GitHubAdapter::new(api);
    adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    let first = merge_check_positions(&store, &merged_work);
    adapter
        .refresh_sources(&store, &config, &mut || NOW + 1, None, None)
        .unwrap();
    let second = merge_check_positions(&store, &merged_work);
    assert_eq!(
        second.len(),
        1,
        "the service record is one bounded cursor, not a log"
    );
    assert!(
        second > first,
        "every issued detection read advances the ordering key"
    );
    let merges = store
        .transact(|tx| tx.observations_for_work(&merged_work))
        .unwrap()
        .iter()
        .filter(|o| matches!(o.fact, ObservationFact::ChangeMerged { .. }))
        .count();
    assert_eq!(merges, 0, "an unbindable merge is never recorded");
}

#[test]
fn the_fixture_records_a_check_when_no_current_head_exists() {
    let store = SqliteStore::in_memory(4).unwrap();
    let config = config();
    let work = submit(&store, &config, "fixture-no-head");
    let change = change("cr-fixture-no-head");
    record_change(&store, &work, &change);
    // The recorded head is the only revision the pair has; the fixture
    // has no current head for the change, so the issued check must
    // still leave the ordering record bound to the recorded head.
    let fixture = FixtureGithub::new();
    ingest_head(&store, &config, &work, &change, "fixture-no-head");
    finish_execution(&store, &work);

    let report = fixture
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    assert_eq!(report.merge_detections, 1);
    assert_eq!(
        merge_check_facts(&store, &work),
        1,
        "an issued detection check leaves the ordering record even with no current head"
    );
}

#[test]
fn the_fixture_bounds_merge_detection_the_same_way() {
    let store = SqliteStore::in_memory(8).unwrap();
    let config = config();
    let unmerged = MAX_MERGE_CHECKS_PER_PASS + 2;
    let mut works = Vec::new();
    let mut fixture = FixtureGithub::new();
    for index in 0..unmerged {
        let work = submit(&store, &config, &format!("fixture-detect-{index}"));
        let change = change(&format!("cr-fixture-detect-{index}"));
        record_change(&store, &work, &change);
        fixture.set_change_head(&change, &format!("detect-head-{index}"), &actor());
        works.push(work);
    }

    let first = fixture
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    assert_eq!(first.merge_detections, MAX_MERGE_CHECKS_PER_PASS);
    assert_eq!(
        first
            .deferred
            .iter()
            .filter(|d| d.starts_with("merge-check:"))
            .count(),
        unmerged - MAX_MERGE_CHECKS_PER_PASS,
        "the remainder is deferred, not silently dropped: {:?}",
        first.deferred
    );
    let checked: usize = works.iter().map(|w| merge_check_facts(&store, w)).sum();
    assert_eq!(checked, MAX_MERGE_CHECKS_PER_PASS);

    let second = fixture
        .refresh_sources(&store, &config, &mut || NOW + 1, None, None)
        .unwrap();
    assert_eq!(second.merge_detections, MAX_MERGE_CHECKS_PER_PASS);
    for (index, work) in works.iter().enumerate() {
        assert!(
            merge_check_facts(&store, work) >= 1,
            "change {index} was checked"
        );
    }
}

#[test]
fn recorded_merges_on_distinct_targets_do_not_starve_the_tail() {
    // More recorded merges on distinct target branches than the
    // per-pass scan bound: the leading recorded set must not consume
    // the bound every pass — detection reads and merge scans share
    // one least-recently-serviced ordering, so the deferred tail is
    // reached on a later pass.
    let store = SqliteStore::in_memory(32).unwrap();
    let config = config();
    let mut api = InMemoryGitHub::new();
    let targets = MAX_MERGE_RECHECKS_PER_PASS + 1;
    let mut tail_sibling_work = None;
    for index in 0..targets {
        let target = format!("scan-target-{index}");
        let merged_work = submit(&store, &config, &format!("scan-merged-{index}"));
        let sibling_work = submit(&store, &config, &format!("scan-sibling-{index}"));
        api.seed_branch(
            &repo(),
            &format!("work/scan-merged-{index}"),
            &format!("scan-merged-head-{index}"),
        );
        api.seed_branch(
            &repo(),
            &format!("work/scan-sibling-{index}"),
            &format!("scan-sibling-head-{index}"),
        );
        api.seed_branch(&repo(), &target, &format!("scan-base-{index}"));
        let merged_pull = api
            .open_pull(
                &repo(),
                &format!("work/scan-merged-{index}"),
                &target,
                &format!("scan-merged-{index}"),
                "",
            )
            .unwrap();
        let sibling_pull = api
            .open_pull(
                &repo(),
                &format!("work/scan-sibling-{index}"),
                &target,
                &format!("scan-sibling-{index}"),
                "",
            )
            .unwrap();
        let merged = change(&merged_pull.id);
        let sibling = change(&sibling_pull.id);
        record_change(&store, &merged_work, &merged);
        record_change(&store, &sibling_work, &sibling);
        ingest_head(
            &store,
            &config,
            &merged_work,
            &merged,
            &format!("scan-merged-head-{index}"),
        );
        ingest_head(
            &store,
            &config,
            &sibling_work,
            &sibling,
            &format!("scan-sibling-head-{index}"),
        );
        api.set_pull_merged(&repo(), &merged_pull.id);
        api.set_pull_mergeability(
            &repo(),
            &sibling_pull.id,
            Some(false),
            "dirty",
            &format!("scan-base-{index}"),
            &["src/shared.rs"],
        );
        // A merged Work is done: its recorded pair still seeds merge
        // detection and the sibling scan, and settling it keeps the
        // queued set under the pending-queue limit.
        finish_execution(&store, &merged_work);
        tail_sibling_work = Some(sibling_work);
    }
    let tail_sibling_work = tail_sibling_work.unwrap();

    let mut adapter = GitHubAdapter::new(api);
    // The detection bound services only the leading pairs in the
    // first pass; the tail merge is not recorded yet and its target's
    // sibling is unobserved.
    let first = adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    assert_eq!(first.merge_detections, MAX_MERGE_CHECKS_PER_PASS);
    assert_eq!(mergeability_facts(&store, &tail_sibling_work), 0);

    // Serviced pairs sort behind the never-serviced remainder, so the
    // queue drains toward the tail: within a bounded number of passes
    // the last merge's detection, scan, and sibling re-check all land
    // instead of starving behind a constant leading set.
    let mut passes = 1usize;
    while mergeability_facts(&store, &tail_sibling_work) == 0 && passes < 4 {
        adapter
            .refresh_sources(&store, &config, &mut || NOW + passes as i64, None, None)
            .unwrap();
        passes += 1;
    }
    assert_eq!(
        mergeability_facts(&store, &tail_sibling_work),
        1,
        "the deferred tail's sibling is observed within {passes} passes"
    );
    assert_eq!(fix_requests(&store, &tail_sibling_work), 1);

    // The recorded conflicted pair is settled for its episode: a
    // steady pass mints no second trigger.
    adapter
        .refresh_sources(&store, &config, &mut || NOW + 10, None, None)
        .unwrap();
    assert_eq!(fix_requests(&store, &tail_sibling_work), 1);
}

#[test]
fn the_fixture_does_not_starve_deferred_merge_scans() {
    // The fixture mirrors the production bound: more merged changes on
    // distinct targets than the scan bound must still reach the
    // deferred tail on a later pass.
    let store = SqliteStore::in_memory(32).unwrap();
    let config = config();
    let mut fixture = FixtureGithub::new();
    let targets = MAX_MERGE_RECHECKS_PER_PASS + 1;
    let mut tail_sibling_work = None;
    for index in 0..targets {
        let target = format!("fixture-scan-target-{index}");
        let merged_work = submit(&store, &config, &format!("fixture-scan-merged-{index}"));
        let sibling_work = submit(&store, &config, &format!("fixture-scan-sibling-{index}"));
        let merged = change(&format!("cr-fixture-scan-merged-{index}"));
        let sibling = change(&format!("cr-fixture-scan-sibling-{index}"));
        record_change(&store, &merged_work, &merged);
        record_change(&store, &sibling_work, &sibling);
        fixture.register_change(
            &merged,
            &format!("work/fscan-merged-{index}"),
            &target,
            &format!("fscan-merged-head-{index}"),
            &actor(),
        );
        fixture.register_change(
            &sibling,
            &format!("work/fscan-sibling-{index}"),
            &target,
            &format!("fscan-sibling-head-{index}"),
            &actor(),
        );
        fixture.set_branch(&repo(), &target, &format!("fscan-base-{index}"), &actor());
        fixture.set_merged(&merged);
        fixture.set_change_mergeability(
            &sibling,
            MergeabilityState::Conflicting,
            &["src/shared.rs"],
        );
        finish_execution(&store, &merged_work);
        tail_sibling_work = Some(sibling_work);
    }
    let tail_sibling_work = tail_sibling_work.unwrap();

    let first = fixture
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    assert_eq!(first.sibling_conflicts, MAX_MERGE_RECHECKS_PER_PASS);
    assert_eq!(mergeability_facts(&store, &tail_sibling_work), 0);

    let second = fixture
        .refresh_sources(&store, &config, &mut || NOW + 1, None, None)
        .unwrap();
    assert_eq!(second.sibling_conflicts, 1);
    assert_eq!(
        mergeability_facts(&store, &tail_sibling_work),
        1,
        "the deferred target's sibling is reached on a later pass"
    );
    assert_eq!(fix_requests(&store, &tail_sibling_work), 1);
}

#[test]
fn same_second_merge_checks_keep_the_scan_rotation_moving() {
    // A fixed clock stamps every service record in the same second:
    // without a durable secondary key the stable order would freeze on
    // the leading set after the first full round and the tail pair
    // would never be re-scanned.
    let store = SqliteStore::in_memory(32).unwrap();
    let config = config();
    let mut api = InMemoryGitHub::new();
    let targets = MAX_MERGE_RECHECKS_PER_PASS + 1;
    let mut merged_works = Vec::new();
    for index in 0..targets {
        let target = format!("rot-target-{index}");
        let merged_work = submit(&store, &config, &format!("rot-merged-{index}"));
        api.seed_branch(
            &repo(),
            &format!("work/rot-merged-{index}"),
            &format!("rot-merged-head-{index}"),
        );
        api.seed_branch(&repo(), &target, &format!("rot-base-{index}"));
        let merged_pull = api
            .open_pull(
                &repo(),
                &format!("work/rot-merged-{index}"),
                &target,
                &format!("rot-merged-{index}"),
                "",
            )
            .unwrap();
        let merged = change(&merged_pull.id);
        record_change(&store, &merged_work, &merged);
        ingest_head(
            &store,
            &config,
            &merged_work,
            &merged,
            &format!("rot-merged-head-{index}"),
        );
        api.set_pull_merged(&repo(), &merged_pull.id);
        finish_execution(&store, &merged_work);
        merged_works.push(merged_work);
    }
    let tail_work = merged_works.last().unwrap().clone();

    let mut adapter = GitHubAdapter::new(api);
    // Every stamp lands in the same second, so ordering turns on the
    // durable record order alone.
    let mut passes = 0usize;
    while merged_works
        .iter()
        .any(|work| merge_check_facts(&store, work) == 0)
        && passes < 8
    {
        adapter
            .refresh_sources(&store, &config, &mut || NOW, None, None)
            .unwrap();
        passes += 1;
    }
    assert!(
        merged_works
            .iter()
            .all(|work| merge_check_facts(&store, work) >= 1),
        "every recorded merge is serviced once within {passes} passes"
    );

    let before = merge_check_positions(&store, &tail_work);
    // After a full same-second round every recorded merge is fully
    // recorded and has no open sibling obligation left: the target
    // retires instead of re-scanning forever (#885).
    let retired = adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    assert!(
        retired.retired >= targets,
        "the obligation-free recorded merges retire: {retired:?}"
    );
    assert_eq!(
        merge_check_positions(&store, &tail_work),
        before,
        "a retired target is not re-serviced"
    );
}

#[test]
fn merge_check_services_are_one_bounded_record_not_an_observation_log() {
    // Repeated detection passes must not grow the durable log: the
    // service record is a per-pair cursor overwritten in place, so the
    // only thing a steady pass moves is the pair's position.
    let store = SqliteStore::in_memory(4).unwrap();
    let config = config();
    let mut api = InMemoryGitHub::new();
    api.seed_branch(&repo(), "main", "old-base");
    let works = unmerged_works(&store, &config, &mut api, "bounded-check", 1);
    let work = &works[0];

    let observation_count = |store: &SqliteStore| {
        store
            .transact(|tx| tx.observations_for_work(work))
            .unwrap()
            .len()
    };
    let mut adapter = GitHubAdapter::new(api);
    adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    let first = observation_count(&store);
    let first_position = merge_check_positions(&store, work);
    for pass in 1..4i64 {
        adapter
            .refresh_sources(&store, &config, &mut || NOW + pass, None, None)
            .unwrap();
    }
    assert_eq!(
        observation_count(&store),
        first,
        "detection passes append nothing to the observation log"
    );
    assert_eq!(
        merge_check_facts(&store, work),
        1,
        "the service record stays one bounded cursor"
    );
    assert!(
        merge_check_positions(&store, work) > first_position,
        "every pass still advances the pair's position"
    );
}

#[test]
fn a_recorded_merge_is_never_re_stamped_with_a_later_base() {
    // A merge the first pass records binds the target revision observed
    // at that time; a later pass whose branch advanced still scans the
    // siblings against the fresh base but must never re-ingest the
    // recorded merge with the later base.
    let store = SqliteStore::in_memory(4).unwrap();
    let config = config();
    let mut api = InMemoryGitHub::new();
    let merged_work = submit(&store, &config, "restamp-merged");
    let sibling_work = submit(&store, &config, "restamp-sibling");
    api.seed_branch(&repo(), "work/restamp-merged", "restamp-merged-head");
    api.seed_branch(&repo(), "work/restamp-sibling", "restamp-sibling-head");
    api.seed_branch(&repo(), "main", "restamp-base-1");
    let merged_pull = api
        .open_pull(&repo(), "work/restamp-merged", "main", "restamp-merged", "")
        .unwrap();
    let sibling_pull = api
        .open_pull(
            &repo(),
            "work/restamp-sibling",
            "main",
            "restamp-sibling",
            "",
        )
        .unwrap();
    let merged = change(&merged_pull.id);
    let sibling = change(&sibling_pull.id);
    record_change(&store, &merged_work, &merged);
    record_change(&store, &sibling_work, &sibling);
    ingest_head(
        &store,
        &config,
        &merged_work,
        &merged,
        "restamp-merged-head",
    );
    ingest_head(
        &store,
        &config,
        &sibling_work,
        &sibling,
        "restamp-sibling-head",
    );
    finish_execution(&store, &merged_work);
    api.set_pull_merged(&repo(), &merged_pull.id);

    let merged_pairs = |store: &SqliteStore| -> Vec<(String, String)> {
        store
            .transact(|tx| tx.observations_for_work(&merged_work))
            .unwrap()
            .iter()
            .filter_map(|o| match &o.fact {
                ObservationFact::ChangeMerged { head, base, .. } => {
                    Some((head.object.clone(), base.object.clone()))
                }
                _ => None,
            })
            .collect()
    };
    let mut adapter = GitHubAdapter::new(api);
    adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    assert_eq!(
        merged_pairs(&store),
        vec![(
            "restamp-merged-head".to_string(),
            "restamp-base-1".to_string()
        )],
        "the merge binds the target revision observed at detection"
    );

    // The target branch advances; the scan still reads the fresh base —
    // the sibling verdict binds it — but the recorded merge is durable
    // proof and is never re-stamped.
    adapter
        .client_mut()
        .seed_branch(&repo(), "main", "restamp-base-2");
    adapter.client_mut().set_pull_mergeability(
        &repo(),
        &sibling_pull.id,
        Some(false),
        "dirty",
        "restamp-base-2",
        &["src/shared.rs"],
    );
    adapter
        .refresh_sources(&store, &config, &mut || NOW + 1, None, None)
        .unwrap();
    assert_eq!(
        merged_pairs(&store),
        vec![(
            "restamp-merged-head".to_string(),
            "restamp-base-1".to_string()
        )],
        "a recorded merge is never re-ingested with a later base"
    );
    let sibling_base = store
        .transact(|tx| tx.observations_for_work(&sibling_work))
        .unwrap()
        .iter()
        .filter_map(|o| match &o.fact {
            ObservationFact::Mergeability { target, .. } => {
                target.base.as_ref().map(|b| b.object.clone())
            }
            _ => None,
        })
        .next_back();
    assert_eq!(
        sibling_base.as_deref(),
        Some("restamp-base-2"),
        "the sibling scan still binds the fresh base"
    );
    assert_eq!(fix_requests(&store, &sibling_work), 1);
}

#[test]
fn the_mergeability_verdict_never_guesses_a_conflict_from_the_tristate() {
    let pull = |mergeable: Option<bool>, state: &str| RemotePull {
        id: "pr-1".into(),
        display_number: 1,
        head_sha: "h".into(),
        source_branch: "work/w-1".into(),
        target_branch: "main".into(),
        title: String::new(),
        body: String::new(),
        state: PullState::Open,
        merged: false,
        draft: None,
        mergeable,
        mergeable_state: state.into(),
        base_sha: "b".into(),
        conflicting_paths: vec![],
    };
    // An explicit conflict state is a conflict verdict either way.
    for mergeable in [None, Some(false)] {
        for state in ["dirty", "conflicting"] {
            assert_eq!(
                pull(mergeable, state).mergeability_state(),
                MergeabilityState::Conflicting,
                "{mergeable:?}/{state}"
            );
        }
    }
    // A negative tri-state without an explicit conflict state is not a
    // conflict: `mergeable=false` also answers a required-review or
    // check block, a stale head, and a draft.
    for state in ["blocked", "behind", "draft", "unknown", ""] {
        assert_eq!(
            pull(Some(false), state).mergeability_state(),
            MergeabilityState::Unknown,
            "Some(false)/{state} is provisional, never a repair trigger"
        );
    }
    // Positive answers stay mergeable.
    assert_eq!(
        pull(Some(true), "clean").mergeability_state(),
        MergeabilityState::Mergeable
    );
    assert_eq!(
        pull(None, "unstable").mergeability_state(),
        MergeabilityState::Mergeable
    );
    // A contradictory negative tri-state under a positive state is
    // Unknown, not a clean pass.
    assert_eq!(
        pull(Some(false), "clean").mergeability_state(),
        MergeabilityState::Unknown
    );
}

#[test]
fn a_blocked_sibling_is_unknown_not_a_conflict_trigger() {
    let store = SqliteStore::in_memory(4).unwrap();
    let config = config();
    let mut api = InMemoryGitHub::new();
    api.seed_branch(&repo(), "main", "old-base");
    let merged_work = submit(&store, &config, "blocked-merged-work");
    api.seed_branch(&repo(), "work/blocked-merged", "merged-head");
    let merged_pull = api
        .open_pull(&repo(), "work/blocked-merged", "main", "merged", "")
        .unwrap();
    let merged = change(&merged_pull.id);
    record_change(&store, &merged_work, &merged);
    ingest_head(&store, &config, &merged_work, &merged, "merged-head");

    let sibling_work = submit(&store, &config, "blocked-sibling-work");
    api.seed_branch(&repo(), "work/blocked-sibling", "sibling-head");
    let sibling_pull = api
        .open_pull(&repo(), "work/blocked-sibling", "main", "sibling", "")
        .unwrap();
    let sibling = change(&sibling_pull.id);
    record_change(&store, &sibling_work, &sibling);
    ingest_head(&store, &config, &sibling_work, &sibling, "sibling-head");

    api.seed_branch(&repo(), "main", "new-base");
    api.set_pull_merged(&repo(), &merged_pull.id);
    // Required reviews/checks block the sibling: `mergeable=false`
    // with a non-conflict state is a provisional Unknown, never a
    // repair trigger.
    api.set_pull_mergeability(
        &repo(),
        &sibling_pull.id,
        Some(false),
        "blocked",
        "new-base",
        &[],
    );

    let mut adapter = GitHubAdapter::new(api);
    let report = adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    assert_eq!(report.sibling_conflicts, 0);
    assert_eq!(mergeability_facts(&store, &sibling_work), 1);
    assert_eq!(fix_requests(&store, &sibling_work), 0);
    let state = store
        .transact(|tx| tx.observations_for_work(&sibling_work))
        .unwrap()
        .iter()
        .find_map(|o| match &o.fact {
            ObservationFact::Mergeability { state, .. } => Some(*state),
            _ => None,
        })
        .expect("a mergeability fact was recorded");
    assert_eq!(state, MergeabilityState::Unknown);
}

/// #744: the merge-check worklist is derived per change, not per
/// (Work, change) pair — several Works bound to the same pull produce
/// one `merge-check:` key, so the deferred remainder never lists the
/// same change twice.
#[test]
fn merge_check_worklist_is_derived_per_change_not_per_work_pair() {
    let store = SqliteStore::in_memory(8).unwrap();
    let config = config();
    let mut api = InMemoryGitHub::new();
    api.seed_branch(&repo(), "main", "old-base");
    api.seed_branch(&repo(), "work/shared", "shared-head");
    api.seed_branch(&repo(), "work/solo", "solo-head");
    let shared_pull = api
        .open_pull(&repo(), "work/shared", "main", "shared", "")
        .unwrap();
    let solo_pull = api
        .open_pull(&repo(), "work/solo", "main", "solo", "")
        .unwrap();
    let shared = change(&shared_pull.id);
    let solo = change(&solo_pull.id);
    for key in ["shared-work-a", "shared-work-b"] {
        let work = submit(&store, &config, key);
        record_change(&store, &work, &shared);
        ingest_head(&store, &config, &work, &shared, "shared-head");
        finish_execution(&store, &work);
    }
    let solo_work = submit(&store, &config, "solo-work");
    record_change(&store, &solo_work, &solo);
    ingest_head(&store, &config, &solo_work, &solo, "solo-head");
    finish_execution(&store, &solo_work);

    let mut adapter = GitHubAdapter::new(api);
    // A deadline already past defers every outstanding candidate: the
    // report must name each distinct change once — the two Works
    // bound to `shared` are one worklist entry, not a repeated key.
    let report = adapter
        .refresh_sources(&store, &config, &mut || NOW + 1, Some(NOW), None)
        .unwrap();
    let keys: Vec<&String> = report
        .deferred
        .iter()
        .filter(|d| d.starts_with("merge-check:"))
        .collect();
    assert_eq!(
        keys.len(),
        2,
        "one deferred key per distinct change: {keys:?}"
    );
    assert_eq!(
        keys.iter()
            .filter(|d| d.as_str() == format!("merge-check:{shared}"))
            .count(),
        1,
        "the shared change is named once: {keys:?}"
    );
    assert_eq!(adapter.client().pull_reads(), 0);
}

/// #744: with N distinct outstanding `merge-check:` keys and a static
/// outstanding set, every key is serviced within any window of N
/// consecutive passes. Works sharing a change share its service — one
/// read stamps every bound Work's cursor — so per-source fan-out
/// cannot stretch the window past the documented bound.
#[test]
fn merge_check_rotation_services_every_distinct_key_within_n_passes() {
    let store = SqliteStore::in_memory(64).unwrap();
    let config = config();
    let mut api = InMemoryGitHub::new();
    api.seed_branch(&repo(), "main", "old-base");
    // N distinct changes, each shared by more Works than the per-pass
    // bound: a pair-level worklist would need more than N passes to
    // reach the last key; a change-level one reaches it in
    // ceil(N/bound).
    let distinct = MAX_MERGE_CHECKS_PER_PASS + 1;
    let fanout = MAX_MERGE_CHECKS_PER_PASS + 1;
    let mut works = Vec::new();
    for c in 0..distinct {
        let branch = format!("work/fanout-{c}");
        api.seed_branch(&repo(), &branch, &format!("fanout-head-{c}"));
        let pull = api
            .open_pull(&repo(), &branch, "main", &format!("fanout-{c}"), "")
            .unwrap();
        let shared = change(&pull.id);
        for w in 0..fanout {
            let work = submit(&store, &config, &format!("fanout-{c}-{w}"));
            record_change(&store, &work, &shared);
            ingest_head(&store, &config, &work, &shared, &format!("fanout-head-{c}"));
            finish_execution(&store, &work);
            works.push(work);
        }
    }

    let mut adapter = GitHubAdapter::new(api);
    for pass in 0..distinct {
        adapter
            .refresh_sources(&store, &config, &mut || NOW + pass as i64, None, None)
            .unwrap();
    }
    for (index, work) in works.iter().enumerate() {
        assert!(
            merge_check_facts(&store, work) >= 1,
            "bound work {index} was serviced within {distinct} passes"
        );
    }
}

/// #744: a merge detected on a change several Works hold consumes one
/// remote read — merge evidence and the durable service cursor are
/// recorded for every bound Work instead of re-reading per pair.
#[test]
fn one_merge_detection_services_every_work_bound_to_the_change() {
    let store = SqliteStore::in_memory(8).unwrap();
    let config = config();
    let mut api = InMemoryGitHub::new();
    api.seed_branch(&repo(), "work/shared-merge", "shared-merge-head");
    api.seed_branch(&repo(), "main", "new-base");
    let pull = api
        .open_pull(&repo(), "work/shared-merge", "main", "shared-merge", "")
        .unwrap();
    let shared = change(&pull.id);
    let work_a = submit(&store, &config, "merged-work-a");
    let work_b = submit(&store, &config, "merged-work-b");
    for work in [&work_a, &work_b] {
        record_change(&store, work, &shared);
        ingest_head(&store, &config, work, &shared, "shared-merge-head");
        finish_execution(&store, work);
    }
    api.set_pull_merged(&repo(), &pull.id);

    let mut adapter = GitHubAdapter::new(api);
    let report = adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    assert_eq!(
        adapter.client().pull_reads(),
        1,
        "one detection read services every Work bound to the change"
    );
    assert_eq!(report.merge_detections, 1);
    for work in [&work_a, &work_b] {
        assert_eq!(
            merged_facts(&store, work),
            1,
            "the merge evidence lands on every bound Work's lane"
        );
        assert!(
            merge_check_facts(&store, work) >= 1,
            "the shared service stamps every bound Work's cursor"
        );
    }
}

/// #794: a store seeded with terminal Works' declared sources must
/// not starve a live Work's read. Dead pairs hold no queue position
/// and consume none of the read window — the liveness check runs
/// before the deadline accounting — so the live head poll observes
/// the live target revision inside one pass even when every dead
/// subject would have expired the deadline first.
#[test]
fn terminal_works_never_starve_a_live_works_head_read() {
    let store = SqliteStore::in_memory(32).unwrap();
    let config = config();
    let mut api = InMemoryGitHub::new();
    let dead = unmerged_works(
        &store,
        &config,
        &mut api,
        "starve-dead",
        MAX_MERGE_CHECKS_PER_PASS + 1,
    );

    // One live Work, submitted after every dead pair: queue order
    // alone would put its read last.
    let live = submit(&store, &config, "starve-live");
    api.seed_branch(&repo(), "work/starve-live", "live-head");
    api.seed_branch(&repo(), "main", "main-base");
    let live_pull = api
        .open_pull(&repo(), "work/starve-live", "main", "starve-live", "")
        .unwrap();
    let live_change = change(&live_pull.id);
    record_change(&store, &live, &live_change);

    let mut adapter = GitHubAdapter::new(api);
    // The pass's opening clock read and the first queue position's
    // deadline check are inside the window, every later read is past
    // it: a queue that lets terminal pairs consume clock calls
    // expires before the live pair is ever reached. With the liveness
    // skip the dead pairs hold no position, so the live pair's
    // deadline check is the second clock read of the pass.
    let mut ticks = 0u32;
    let report = adapter
        .refresh_sources(
            &store,
            &config,
            &mut || {
                ticks += 1;
                if ticks <= 2 { NOW } else { NOW + 60 }
            },
            Some(NOW + 30),
            None,
        )
        .unwrap();

    let heads: Vec<String> = store
        .transact(|tx| {
            Ok(tx
                .observations_for_work(&live)?
                .iter()
                .filter_map(|o| match &o.fact {
                    ObservationFact::ChangeHead { head, .. } => Some(head.object.clone()),
                    _ => None,
                })
                .collect())
        })
        .unwrap();
    assert!(
        heads.contains(&"live-head".to_string()),
        "the live work's head is observed inside the window: {heads:?}"
    );
    assert!(
        report.deferred.iter().all(|d| !d.contains(live.0.as_str())),
        "the live pair was never deferred: {:?}",
        report.deferred
    );
    // A terminal Work's pair is not even a deferred subject: it
    // holds no queue position to report.
    assert!(
        !report
            .deferred
            .iter()
            .any(|d| dead.iter().any(|w| d.contains(w.0.as_str()))),
        "no terminal pair occupies the queue: {:?}",
        report.deferred
    );
}

/// #794: within one pass a live lane's merge check is scheduled
/// before every equally overdue dead-Work subject. The shared
/// least-recently-serviced ordering still bounds the queue — the
/// deferred dead tail rotates on later passes — but the liveness
/// tiebreak puts the live candidate ahead of a dead set the bound
/// cannot fully cover.
#[test]
fn a_live_merge_check_outranks_equally_overdue_dead_subjects() {
    let store = SqliteStore::in_memory(32).unwrap();
    let config = config();
    let mut api = InMemoryGitHub::new();
    let dead = unmerged_works(
        &store,
        &config,
        &mut api,
        "lrs-dead",
        MAX_MERGE_CHECKS_PER_PASS + 1,
    );
    let live = submit(&store, &config, "lrs-live");
    api.seed_branch(&repo(), "work/lrs-live", "lrs-live-head");
    api.seed_branch(&repo(), "main", "main-base");
    let live_pull = api
        .open_pull(&repo(), "work/lrs-live", "main", "lrs-live", "")
        .unwrap();
    let live_change = change(&live_pull.id);
    record_change(&store, &live, &live_change);
    ingest_head(&store, &config, &live, &live_change, "lrs-live-head");

    let mut adapter = GitHubAdapter::new(api);
    let report = adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();

    // Every candidate is never-serviced (`i64::MIN` keys): the live
    // one leads its key class, so the bound services it in the first
    // pass instead of the dead majority ahead of it in pair order.
    assert_eq!(
        merge_check_facts(&store, &live),
        1,
        "the live pair was serviced this pass"
    );
    assert_eq!(report.merge_detections, MAX_MERGE_CHECKS_PER_PASS);
    let deferred_checks = report
        .deferred
        .iter()
        .filter(|d| d.starts_with("merge-check:"))
        .count();
    assert_eq!(
        dead.len() + 1 - MAX_MERGE_CHECKS_PER_PASS,
        deferred_checks,
        "the dead remainder is deferred, never silently dropped: {:?}",
        report.deferred
    );
}

/// #794: liveness is the primary ordering class, not a same-key
/// tiebreak — a live pair already serviced once still leads a queue
/// of never-serviced (`i64::MIN`) dead candidates, so terminal
/// works accumulating faster than the per-pass bound can never
/// starve the live merge check.
#[test]
fn a_live_merge_check_outranks_never_serviced_dead_subjects() {
    let store = SqliteStore::in_memory(32).unwrap();
    let config = config();
    let mut api = InMemoryGitHub::new();
    let live = submit(&store, &config, "svc-live");
    api.seed_branch(&repo(), "work/svc-live", "svc-live-head");
    api.seed_branch(&repo(), "main", "main-base");
    let live_pull = api
        .open_pull(&repo(), "work/svc-live", "main", "svc-live", "")
        .unwrap();
    let live_change = change(&live_pull.id);
    record_change(&store, &live, &live_change);
    ingest_head(&store, &config, &live, &live_change, "svc-live-head");

    let mut adapter = GitHubAdapter::new(api);
    // First pass services the live pair alone, stamping its service
    // cursor above `i64::MIN` — the position a liveness-tiebreak
    // ordering would lose to every never-serviced dead candidate.
    adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    assert_eq!(
        merge_check_facts(&store, &live),
        1,
        "the live pair was serviced once, its cursor is stamped"
    );

    // Dead works arrive after the live pair was serviced: every one
    // holds the never-serviced `i64::MIN` key that would out-rank the
    // live pair's stamped cursor under cursor-primary ordering.
    let dead = unmerged_works(
        &store,
        &config,
        adapter.client_mut(),
        "svc-dead",
        MAX_MERGE_CHECKS_PER_PASS + 1,
    );

    let report = adapter
        .refresh_sources(&store, &config, &mut || NOW + 1, None, None)
        .unwrap();

    assert!(
        merge_check_positions(&store, &live)
            .iter()
            .all(|(observed, _)| *observed == NOW + 1),
        "the live pair leads the queue again despite every dead candidate holding a smaller cursor: {:?}",
        merge_check_positions(&store, &live)
    );
    assert_eq!(report.merge_detections, MAX_MERGE_CHECKS_PER_PASS);
    let deferred_checks = report
        .deferred
        .iter()
        .filter(|d| d.starts_with("merge-check:"))
        .count();
    assert_eq!(
        dead.len() + 1 - MAX_MERGE_CHECKS_PER_PASS,
        deferred_checks,
        "only the dead remainder is deferred: {:?}",
        report.deferred
    );
}

/// #794: an `unavailable` observation carries the failure the
/// transport actually reported — a lost response, a refusal, a read
/// deadline — appended to the endpoint label, never a bare label
/// that drops the cause.
#[test]
fn an_unavailable_review_records_the_typed_transport_error() {
    let store = SqliteStore::in_memory(4).unwrap();
    let config = config();
    let work = submit(&store, &config, "unavail-reason");
    let mut api = InMemoryGitHub::new();
    api.seed_branch(&repo(), "work/unavail-reason", "work-head");
    api.seed_branch(&repo(), "main", "main-base");
    let pull = api
        .open_pull(&repo(), "work/unavail-reason", "main", "unavail-reason", "")
        .unwrap();
    let change = change(&pull.id);
    record_change(&store, &work, &change);
    ingest_head(&store, &config, &work, &change, "work-head");
    api.lose_response("reviews");

    let mut adapter = GitHubAdapter::new(api);
    adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();

    let reasons: Vec<String> = store
        .transact(|tx| {
            Ok(tx
                .observations_for_work(&work)?
                .iter()
                .filter_map(|o| match &o.fact {
                    ObservationFact::Review {
                        completeness: Completeness::Unavailable { reason },
                        ..
                    } => Some(reason.clone()),
                    _ => None,
                })
                .collect())
        })
        .unwrap();
    assert_eq!(
        reasons.len(),
        1,
        "one unavailable review recorded: {reasons:?}"
    );
    assert!(
        reasons[0].contains("reviews read failed"),
        "the endpoint label is kept: {:?}",
        reasons[0]
    );
    assert!(
        reasons[0].contains("response lost"),
        "the typed transport error is carried: {:?}",
        reasons[0]
    );

    // A steady failure mode still deduplicates: re-arm the identical
    // transport error and re-run the pass — the recorded reason is
    // identical, so no second unavailable fact is minted.
    adapter.client_mut().lose_response("reviews");
    adapter
        .refresh_sources(&store, &config, &mut || NOW + 1, None, None)
        .unwrap();
    let reasons_after: Vec<String> = store
        .transact(|tx| {
            Ok(tx
                .observations_for_work(&work)?
                .iter()
                .filter_map(|o| match &o.fact {
                    ObservationFact::Review {
                        completeness: Completeness::Unavailable { reason },
                        ..
                    } => Some(reason.clone()),
                    _ => None,
                })
                .collect())
        })
        .unwrap();
    assert_eq!(
        reasons_after.len(),
        1,
        "a steady failure mode records one unavailable fact, not one per pass: {reasons_after:?}"
    );
}

/// An over-bound or control-char transport failure still deduplicates:
/// the fact the adapter compares against the stored row carries the
/// same bounded bytes the store retains, so a steady failure records
/// one unavailable fact — never one per refresh pass (#795 shadow
/// verdict: ingest-only bounding broke raw-vs-stored dedupe).
#[test]
fn an_over_bound_unavailable_reason_still_deduplicates() {
    let store = SqliteStore::in_memory(4).unwrap();
    let config = config();
    let work = submit(&store, &config, "unavail-dedup");
    let mut api = InMemoryGitHub::new();
    api.seed_branch(&repo(), "work/unavail-dedup", "work-head");
    api.seed_branch(&repo(), "main", "main-base");
    let pull = api
        .open_pull(&repo(), "work/unavail-dedup", "main", "unavail-dedup", "")
        .unwrap();
    let change = change(&pull.id);
    record_change(&store, &work, &change);
    ingest_head(&store, &config, &work, &change, "work-head");
    let hostile = format!("lost after {}\nspoofed-line", "r".repeat(4096));
    api.lose_response_with("reviews", &hostile);

    let mut adapter = GitHubAdapter::new(api);
    adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    adapter.client_mut().lose_response_with("reviews", &hostile);
    adapter
        .refresh_sources(&store, &config, &mut || NOW + 1, None, None)
        .unwrap();

    let reasons: Vec<String> = store
        .transact(|tx| {
            Ok(tx
                .observations_for_work(&work)?
                .iter()
                .filter_map(|o| match &o.fact {
                    ObservationFact::Review {
                        completeness: Completeness::Unavailable { reason },
                        ..
                    } => Some(reason.clone()),
                    _ => None,
                })
                .collect())
        })
        .unwrap();
    assert_eq!(
        reasons.len(),
        1,
        "a steady over-bound failure still records one unavailable fact, not one per pass: {reasons:?}"
    );
    assert!(
        reasons[0].chars().count() <= MAX_MERGEABILITY_REASON_CHARS,
        "the recorded reason is bounded: {} chars",
        reasons[0].chars().count()
    );
    assert!(
        !reasons[0].chars().any(|c| c.is_control()),
        "the recorded reason carries no control characters: {:?}",
        reasons[0]
    );
    assert!(
        reasons[0].starts_with("reviews read failed: "),
        "the bounded reason keeps the endpoint label: {:?}",
        reasons[0]
    );
}

/// #794 fixture mirror: the in-memory host applies the same liveness
/// scope — terminal Works' changes hold no head-poll position and the
/// live Work's head is observed inside the window.
#[test]
fn the_fixture_never_starves_a_live_works_head_read() {
    let store = SqliteStore::in_memory(32).unwrap();
    let config = config();
    let mut fixture = FixtureGithub::new();
    // Terminal Works whose change ids sort ahead of the live one in
    // the fixture's poll order — the positions that used to consume
    // the window first.
    for index in 0..(MAX_MERGE_CHECKS_PER_PASS + 1) {
        let work = submit(&store, &config, &format!("fix-dead-{index}"));
        let change = change(&format!("cr-dead-{index}"));
        record_change(&store, &work, &change);
        fixture.set_change_head(&change, &format!("dead-head-{index}"), &actor());
        ingest_head(
            &store,
            &config,
            &work,
            &change,
            &format!("dead-head-{index}"),
        );
        finish_execution(&store, &work);
    }
    let live = submit(&store, &config, "fix-live");
    let live_change = change("cr-live");
    record_change(&store, &live, &live_change);
    fixture.set_change_head(&live_change, "live-head", &actor());

    // Same window arithmetic the production test applies: the pass's
    // opening read plus the first queue position's deadline check are
    // inside it; dead subjects ahead of the live change would consume
    // those calls and expire the window first.
    let mut ticks = 0u32;
    fixture
        .refresh_sources(
            &store,
            &config,
            &mut || {
                ticks += 1;
                if ticks <= 2 { NOW } else { NOW + 60 }
            },
            Some(NOW + 30),
            None,
        )
        .unwrap();

    let heads: Vec<String> = store
        .transact(|tx| {
            Ok(tx
                .observations_for_work(&live)?
                .iter()
                .filter_map(|o| match &o.fact {
                    ObservationFact::ChangeHead { head, .. } => Some(head.object.clone()),
                    _ => None,
                })
                .collect())
        })
        .unwrap();
    assert!(
        heads.contains(&"live-head".to_string()),
        "the live work's head is observed inside the window: {heads:?}"
    );
}

/// #852: the production adapter schedules issue sources, change pairs
/// and merge checks by one durable least-recently-serviced ordering.
/// A deterministic window admitting one poll slot per pass rotates
/// the change-pair queue and reaches merge checks instead of starving
/// the tail Work or the merge targets behind it.
#[test]
fn source_refresh_fair_scheduler_rotates_change_pairs_and_merge_checks() {
    let store = SqliteStore::in_memory(8).unwrap();
    let config = config();
    let mut api = InMemoryGitHub::new();
    api.seed_branch(&repo(), "main", "main-base");
    let mut works = Vec::new();
    let mut changes = Vec::new();
    let mut moved_heads = Vec::new();
    for i in 0..3 {
        let key = format!("fair-work-{i}");
        let work = submit(&store, &config, &key);
        let branch = format!("work/{key}");
        let head = format!("fair-head-{i}");
        api.seed_branch(&repo(), &branch, &head);
        let pull = api.open_pull(&repo(), &branch, "main", &key, "").unwrap();
        let change = change(&pull.id);
        record_change(&store, &work, &change);
        ingest_head(&store, &config, &work, &change, &head);
        works.push(work);
        changes.push(change);
        let moved = format!("fair-moved-{i}");
        api.set_pull_head(&repo(), &pull.id, &moved);
        moved_heads.push(moved);
    }

    let mut adapter = GitHubAdapter::new(api);
    // Each pass resets its clock script: the opening read is NOW+1 and
    // each per-task check advances one second; deadline NOW+3 admits
    // exactly one consumed slot before deferring the remainder.
    for pass in 0..6 {
        let mut calls = 0i64;
        let report = adapter
            .refresh_sources(
                &store,
                &config,
                &mut || {
                    calls += 1;
                    NOW + calls
                },
                Some(NOW + 3),
                None,
            )
            .unwrap();
        assert!(
            !report.deferred.is_empty(),
            "pass {pass} admitted one target and deferred the tail: {report:?}"
        );
    }
    assert_eq!(
        adapter.client().pull_reads(),
        6,
        "six passes consumed six poll slots across change pairs and merge checks"
    );
    for (i, work) in works.iter().enumerate() {
        let usage = store.transact(|tx| tx.work_usage(work)).unwrap().unwrap();
        assert_eq!(
            usage.change_poll_services.len(),
            1,
            "work {i} change pair was polled within the rotation"
        );
        assert!(
            !usage.merge_check_services.is_empty(),
            "work {i} merge-check target was reached without reverse starvation"
        );
        let heads: Vec<String> = store
            .transact(|tx| {
                Ok(tx
                    .observations_for_work(work)?
                    .iter()
                    .filter_map(|o| match &o.fact {
                        ObservationFact::ChangeHead { head, .. } => Some(head.object.clone()),
                        _ => None,
                    })
                    .collect())
            })
            .unwrap();
        assert_eq!(
            heads.last().map(String::as_str),
            Some(moved_heads[i].as_str()),
            "work {i} polled its current head: {heads:?}"
        );
    }
}

/// #852: a failing change poll still stamps its durable service cursor
/// so the next window reaches the following pair instead of re-reading
/// the failing pair at the head of the queue forever.
#[test]
fn a_failing_change_poll_stamps_its_cursor_and_rotates() {
    let store = SqliteStore::in_memory(4).unwrap();
    let config = config();
    let mut api = InMemoryGitHub::new();
    api.seed_branch(&repo(), "main", "main-base");
    let mut works = Vec::new();
    let mut changes = Vec::new();
    for i in 0..2 {
        let key = format!("fail-work-{i}");
        let work = submit(&store, &config, &key);
        let branch = format!("work/{key}");
        let head = format!("fail-head-{i}");
        api.seed_branch(&repo(), &branch, &head);
        let pull = api.open_pull(&repo(), &branch, "main", &key, "").unwrap();
        let change = change(&pull.id);
        record_change(&store, &work, &change);
        works.push(work);
        changes.push(change);
    }
    // The first pair's pull read fails once; the consumed slot must
    // still stamp its cursor so the second pair is reached next.
    api.lose_response("read_pull");
    let mut adapter = GitHubAdapter::new(api);
    let mut calls = 0i64;
    let first = adapter
        .refresh_sources(
            &store,
            &config,
            &mut || {
                calls += 1;
                NOW + calls
            },
            Some(NOW + 3),
            None,
        )
        .unwrap();
    assert_eq!(
        first.deferred.len(),
        1,
        "one pair consumed the slot and one deferred: {first:?}"
    );
    let stamped: Vec<bool> = works
        .iter()
        .map(|work| {
            store
                .transact(|tx| tx.work_usage(work))
                .unwrap()
                .is_some_and(|usage| !usage.change_poll_services.is_empty())
        })
        .collect();
    assert_eq!(
        stamped.iter().filter(|stamped| **stamped).count(),
        1,
        "the failed poll consumed and stamped one cursor: {stamped:?}"
    );

    // Second window: the unserved pair holds the never-serviced
    // minimum key, so it leads and its head lands despite pass 1's
    // failure.
    let second = adapter
        .refresh_sources(&store, &config, &mut || NOW + 1, None, None)
        .unwrap();
    assert!(second.deferred.is_empty());
    let observed = works
        .iter()
        .map(|work| {
            store
                .transact(|tx| {
                    Ok(tx
                        .observations_for_work(work)?
                        .iter()
                        .any(|o| matches!(o.fact, ObservationFact::ChangeHead { .. })))
                })
                .unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        observed.iter().filter(|observed| **observed).count(),
        2,
        "both pairs were polled within two windows: {observed:?}"
    );
}

/// #852: when a merge-detection read discovers a merge but the deadline
/// closes before the scan starts, the consumed detection slot must
/// still stamp the pair's durable service cursor so the candidate
/// rotates behind the deferred tail instead of leading again forever.
#[test]
fn a_merge_detected_but_deferred_scan_stamps_its_cursor_and_rotates() {
    let store = SqliteStore::in_memory(8).unwrap();
    let config = config();
    let mut api = InMemoryGitHub::new();
    api.seed_branch(&repo(), "main", "main-base");
    let mut works = Vec::new();
    let mut changes = Vec::new();
    for i in 0..2 {
        let key = format!("detect-defer-{i}");
        let work = submit(&store, &config, &key);
        let branch = format!("work/{key}");
        let head = format!("detect-defer-head-{i}");
        api.seed_branch(&repo(), &branch, &head);
        let pull = api.open_pull(&repo(), &branch, "main", &key, "").unwrap();
        let change = change(&pull.id);
        record_change(&store, &work, &change);
        ingest_head(&store, &config, &work, &change, &head);
        finish_execution(&store, &work);
        works.push(work);
        changes.push(change);
    }
    // The first pair's pull is merged: its detection read consumes the
    // window and discovers the merge, but the scan check then expires.
    api.set_pull_merged(&repo(), changes[0].change_request.as_str());
    let mut adapter = GitHubAdapter::new(api);
    let mut calls = 0i64;
    let first = adapter
        .refresh_sources(
            &store,
            &config,
            &mut || {
                calls += 1;
                NOW + calls
            },
            Some(NOW + 3),
            None,
        )
        .unwrap();
    assert_eq!(
        first.merge_detections, 1,
        "one detection read consumed the window: {first:?}"
    );
    assert_eq!(
        adapter.client().pull_reads(),
        1,
        "only the detection read was issued"
    );
    let first_usage = store
        .transact(|tx| tx.work_usage(&works[0]))
        .unwrap()
        .unwrap();
    assert!(
        !first_usage.merge_check_services.is_empty(),
        "the consumed detection stamped the cursor even though the scan deferred"
    );
    let second_usage = store
        .transact(|tx| tx.work_usage(&works[1]))
        .unwrap()
        .unwrap();
    assert!(
        second_usage.merge_check_services.is_empty(),
        "the deferred pair consumed no slot"
    );

    // Second window: the unserviced pair holds the old enqueue position
    // and leads; the merged pair is deferred behind it rather than
    // re-leading and repeating its detection.
    let mut calls = 0i64;
    let second = adapter
        .refresh_sources(
            &store,
            &config,
            &mut || {
                calls += 1;
                NOW + calls
            },
            Some(NOW + 3),
            None,
        )
        .unwrap();
    assert_eq!(
        second.merge_detections, 1,
        "the other pair was serviced next: {second:?}"
    );
    assert!(
        store
            .transact(|tx| tx.work_usage(&works[1]))
            .unwrap()
            .is_some_and(|usage| !usage.merge_check_services.is_empty()),
        "the previously deferred pair advanced"
    );
    assert_eq!(
        adapter.client().pull_reads(),
        2,
        "the stamped merged pair rotated behind instead of re-reading"
    );
}

/// #852/#794: terminal-Work merge maintenance with older service cursors
/// must not starve a newly bound live Work's head poll. The live lane
/// interleaves first, so a one-slot window still reaches the live head
/// instead of spending the window on the older dead backlog.
#[test]
fn older_dead_merge_targets_do_not_starve_a_live_head_poll() {
    let store = SqliteStore::in_memory(16).unwrap();
    let config = config();
    let mut api = InMemoryGitHub::new();
    api.seed_branch(&repo(), "main", "main-base");
    let dead = unmerged_works(&store, &config, &mut api, "older-dead", 2);
    let mut adapter = GitHubAdapter::new(api);
    // Pass 1 services the dead backlog, leaving older service cursors.
    adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    let dead_positions: Vec<_> = dead
        .iter()
        .map(|work| merge_check_positions(&store, work))
        .collect();
    assert!(dead_positions.iter().all(|positions| !positions.is_empty()));

    // A live Work appears later with a newer head.
    let key = "older-dead-live";
    let work = submit(&store, &config, key);
    let branch = format!("work/{key}");
    let head = "older-dead-live-head";
    let moved = "older-dead-live-moved";
    adapter.client_mut().seed_branch(&repo(), &branch, head);
    let pull = adapter
        .client_mut()
        .open_pull(&repo(), &branch, "main", key, "")
        .unwrap();
    let change = change(&pull.id);
    record_change(&store, &work, &change);
    ingest_head(&store, &config, &work, &change, head);
    adapter.client_mut().set_pull_head(&repo(), &pull.id, moved);

    // One-slot window: the live head poll leads and consumes the slot;
    // the older dead backlog defers behind it.
    let mut calls = 0i64;
    let report = adapter
        .refresh_sources(
            &store,
            &config,
            &mut || {
                calls += 1;
                NOW + 10 + calls
            },
            Some(NOW + 13),
            None,
        )
        .unwrap();
    let heads: Vec<String> = store
        .transact(|tx| {
            Ok(tx
                .observations_for_work(&work)?
                .iter()
                .filter_map(|o| match &o.fact {
                    ObservationFact::ChangeHead { head, .. } => Some(head.object.clone()),
                    _ => None,
                })
                .collect())
        })
        .unwrap();
    assert!(
        heads.iter().any(|observed| observed == moved),
        "the live head was polled ahead of older dead maintenance: {heads:?}, report={report:?}"
    );
    for (index, work) in dead.iter().enumerate() {
        assert_eq!(
            merge_check_positions(&store, work),
            dead_positions[index],
            "dead target {index} was deferred behind the live lane"
        );
    }
    assert!(
        report
            .deferred
            .iter()
            .any(|key| key.starts_with("merge-check:")),
        "the dead merge-check remainder is deferred: {report:?}"
    );
}
