//! The producer-liveness arming gate (`docs/review-arming.md`, #311):
//! deferral on a live bound producer, immediate arming on a settled
//! one, proof-pending `binding_unresolvable` re-resolution, head
//! supersession, the D4 bounded revisit + drop Attention, the D6 quiet
//! window, the D7 per-change bound, the D1 reviewer-axis skip, and the
//! D2 adopted review-only Work.

use std::collections::BTreeSet;

use workloop_core::arm::*;
use workloop_core::command::*;
use workloop_core::coverage::{CoverageClass, ObservedPull, ScanBounds, scan_repository_coverage};
use workloop_core::domain::*;
use workloop_core::identity::*;
use workloop_core::observation::*;
use workloop_core::store::*;
use workloop_core::work::{HostTemplate, WorkloopConfig, handle_command, handle_observation};
use workloop_core::worker_v2::ReportClassification;
use workloop_store::sqlite::SqliteStore;

const NOW: i64 = 1_700_000_000;
const DEBOUNCE: u64 = 300;
const REVISIT: u64 = 3600;

fn host() -> HostInstanceId {
    HostInstanceId::trusted("test-host")
}

fn repo() -> RepositoryRef {
    RepositoryRef::new(host(), RepositoryId::trusted("local-repo"))
}

fn rev(object: &str) -> CommitRevision {
    CommitRevision::new(repo(), object).unwrap()
}

fn change() -> ChangeRequestRef {
    ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-1"),
        display_number: Some(1),
    }
}

fn publisher() -> HostActorRef {
    HostActorRef {
        host: host(),
        actor: HostActorId::trusted("pub-agent"),
    }
}

fn config() -> WorkloopConfig {
    WorkloopConfig {
        placement: Ok(workloop_core::placement::PlacementPolicy::default()),
        reviewer: workloop_core::stage::Reviewer::Both,
        review_arm_revisit_seconds: REVISIT,
        review_arm_debounce_seconds: DEBOUNCE,
        host: HostTemplate {
            adapter: AdapterId::trusted("fixture"),
            repository: repo(),
            contract_version: 1,
            actors: vec![RoleBinding {
                role: ActorRole::Publication,
                actor: publisher(),
                credential_ref: CredentialRef::trusted("cred-publication"),
            }],
        },
        declared_capabilities: BTreeSet::from([
            HostCapability::RepositoryRead,
            HostCapability::PushRef,
            HostCapability::ChangeRequestCreate,
            HostCapability::ChangeRequestRead,
            HostCapability::ChangeRequestUpdate,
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

fn store() -> SqliteStore {
    SqliteStore::in_memory(1).unwrap()
}

/// A publish branch under this store's own installation namespace
/// (#470): `work/<install-id>/<work-id>`.
fn own_work_branch(store: &SqliteStore, work_id: &str) -> String {
    let install = store.transact(|tx| tx.store_id()).unwrap();
    format!("work/{}/{}", install.as_str(), work_id)
}

/// A lane Work whose bound Execution starts `queued`.
fn submit(store: &SqliteStore, key: &str) -> (WorkId, ExecutionId) {
    let decision = handle_command(
        store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: key.into(),
            body: CommandBody::Submit {
                intent: "change".into(),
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
        work_id: Some(work),
        effect: CommandEffect::WorkCreated { execution_id },
        ..
    } = decision
    else {
        panic!("submit must succeed: {decision:?}")
    };
    (work, execution_id)
}

fn set_execution_state(
    store: &SqliteStore,
    execution_id: &ExecutionId,
    from: ExecutionState,
    to: ExecutionState,
) {
    store
        .transact(|tx| {
            let mut execution = tx.execution(execution_id)?.unwrap();
            execution.state = to;
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: from,
            })
        })
        .unwrap();
}

/// The durable lane binding a committed `open_change_request` receipt
/// writes: `(repository, change) -> work`.
fn bind_change(store: &SqliteStore, work_id: &WorkId) {
    bind_change_for(store, work_id, change().change_request.as_str());
}

fn bind_change_for(store: &SqliteStore, work_id: &WorkId, change_request: &str) {
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertChangeBinding {
                binding: workloop_core::arm::ChangeBinding {
                    repository: repo(),
                    change_request: change_request.to_string(),
                    work_id: work_id.clone(),
                    target_branch: Some("main".into()),
                    base: None,
                    target_revision: None,
                    provenance: BindingProvenance::Lane,
                    recorded_seq: seq,
                },
                expected_seq: 0,
            })
        })
        .unwrap();
}

/// Mark a recorded Invocation resolved — the producing writer is no
/// longer live.
fn settle_invocation(store: &SqliteStore, execution_id: &ExecutionId, id: &str) {
    store
        .transact(|tx| {
            let mut invocation = tx
                .invocations_for_execution(execution_id)?
                .into_iter()
                .find(|i| i.id.0 == id)
                .expect("invocation exists");
            invocation.state = InvocationState::Done;
            tx.apply(&Effect::UpdateInvocation {
                invocation,
                expected_state: InvocationState::Running,
            })
        })
        .unwrap();
}

fn insert_invocation(
    store: &SqliteStore,
    execution_id: &ExecutionId,
    id: &str,
    role: InvocationRole,
    state: InvocationState,
) {
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId(id.into()),
                    request_id: format!("{}:{id}", execution_id.0),
                    execution_id: execution_id.clone(),
                    role,
                    state,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })
        })
        .unwrap();
}

fn insert_intent(
    store: &SqliteStore,
    work_id: &WorkId,
    action_id: &str,
    action: HostAction,
    status: HostActionStatus,
) {
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: action_id.into(),
                    work_id: work_id.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: publisher(),
                    action,
                    payload_digest: format!("digest-{action_id}"),
                    status,
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq: 0,
                },
            })
        })
        .unwrap();
}

fn request(source_branch: Option<&str>, head: &str) -> ArmRequest {
    ArmRequest {
        change: change(),
        event_head: rev(head),
        source: ArmSource::Webhook,
        author: Some("human-author".into()),
        delivery: None,
        emitted_at_unix_seconds: Some(NOW),
        source_branch: source_branch.map(str::to_string),
        target_branch: Some("main".into()),
        base: None,
        target_revision: None,
    }
}

fn open_arm(store: &SqliteStore) -> Option<ReviewArm> {
    store
        .transact(|tx| tx.open_arm(&repo(), change().change_request.as_str()))
        .unwrap()
}

fn decisions(store: &SqliteStore, arm_id: &str) -> Vec<ArmDecision> {
    store.transact(|tx| tx.arm_decisions(arm_id)).unwrap()
}

/// The arm waits out the quiet window, then the service pass evaluates it.
fn service(store: &SqliteStore, at: i64) -> ArmServiceReport {
    service_with(store, &config(), at)
}

fn service_with(store: &SqliteStore, config: &WorkloopConfig, at: i64) -> ArmServiceReport {
    service_review_arms(store, config, at, &mut || at, None, None).unwrap()
}

fn service_scoped(store: &SqliteStore, scope: &WorkId, at: i64) -> ArmServiceReport {
    service_review_arms(store, &config(), at, &mut || at, None, Some(scope)).unwrap()
}

fn arm_for(store: &SqliteStore, change_request: &str) -> Option<ReviewArm> {
    store
        .transact(|tx| tx.open_arm(&repo(), change_request))
        .unwrap()
}

/// The newest arm for a change regardless of state — `open_arm` only
/// sees pending/deferred arms.
fn arm_latest(store: &SqliteStore, change_request: &str) -> Option<ReviewArm> {
    store
        .transact(|tx| {
            Ok(tx
                .arms_for_change(&repo(), change_request)?
                .into_iter()
                .last())
        })
        .unwrap()
}

fn arms_for_change(store: &SqliteStore) -> Vec<ReviewArm> {
    store
        .transact(|tx| tx.arms_for_change(&repo(), change().change_request.as_str()))
        .unwrap()
}

// --- AC: no bound live producer arms immediately -------------------------

#[test]
fn an_arm_with_no_bound_live_producer_arms_after_the_quiet_window() {
    let store = store();
    let (work, execution) = submit(&store, "a");
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Queued,
        ExecutionState::Waiting,
    );
    bind_change(&store, &work);

    let outcome = arm_review(
        &store,
        &config(),
        &request(Some("work/w-other"), "aaa"),
        NOW,
    )
    .unwrap();
    // D6: the quiet window holds the fresh arm pending — nothing mints.
    let ArmOutcome::Recorded { arm_id } = outcome else {
        panic!("fresh arm must record pending, got {outcome:?}")
    };
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty()
    );

    service(&store, NOW + DEBOUNCE as i64);
    let arm = store
        .transact(|tx| {
            Ok(tx
                .arms_for_change(&repo(), change().change_request.as_str())?
                .into_iter()
                .next()
                .unwrap())
        })
        .unwrap();
    assert_eq!(arm.arm_id, arm_id);
    assert_eq!(arm.state, ArmState::Armed);
    assert_eq!(arm.resolved_head, Some(rev("aaa")));
    // A Review request was minted under the bound waiting Execution (D3).
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert!(
        requests
            .iter()
            .any(|r| r.role == InvocationRole::Review && r.execution_id == execution),
        "a Review request must be minted: {requests:?}"
    );
    let reasons: Vec<String> = decisions(&store, &arm_id)
        .iter()
        .map(|d| d.decision.clone())
        .collect();
    let reasons: Vec<&str> = reasons.iter().map(String::as_str).collect();
    assert!(reasons.contains(&"recorded") && reasons.contains(&"armed"));
}

// --- AC: a bound live producer defers, and releases on settle ------------

#[test]
fn an_arm_defers_while_the_bound_producer_is_live_and_releases_on_settle() {
    let store = store();
    let (work, execution) = submit(&store, "b");
    bind_change(&store, &work);
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Queued,
        ExecutionState::Running,
    );
    insert_invocation(
        &store,
        &execution,
        "coding-1",
        InvocationRole::Coding,
        InvocationState::Running,
    );

    let outcome = arm_review(&store, &config(), &request(None, "aaa"), NOW).unwrap();
    assert!(matches!(outcome, ArmOutcome::Recorded { .. }));
    service(&store, NOW + DEBOUNCE as i64);

    let arm = open_arm(&store).unwrap();
    assert_eq!(arm.state, ArmState::Deferred);
    assert_eq!(arm.hold_reason, Some(ArmHold::ProducerLive));
    assert_eq!(arm.bound_work_id.as_ref(), Some(&work));

    // The producer settles into `waiting` with its writer resolved;
    // the next service pass releases the arm against the verified
    // live head.
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Running,
        ExecutionState::Waiting,
    );
    settle_invocation(&store, &execution, "coding-1");
    let report = service(&store, NOW + DEBOUNCE as i64 + 10);
    assert_eq!(report.armed, 1);
    let arm = store
        .transact(|tx| {
            Ok(tx
                .arms_for_change(&repo(), change().change_request.as_str())?
                .into_iter()
                .next()
                .unwrap())
        })
        .unwrap();
    assert_eq!(arm.state, ArmState::Armed);
    let ds: Vec<String> = decisions(&store, &arm.arm_id)
        .iter()
        .map(|d| d.decision.clone())
        .collect();
    let ds: Vec<&str> = ds.iter().map(String::as_str).collect();
    assert!(ds.contains(&"deferred") && ds.contains(&"released") && ds.contains(&"armed"));
}

// --- AC: release binds the verified live head, not the deferred sha ------

#[test]
fn a_released_arm_binds_the_newest_observed_head_only() {
    let store = store();
    let (work, execution) = submit(&store, "c");
    bind_change(&store, &work);
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Queued,
        ExecutionState::Running,
    );
    insert_invocation(
        &store,
        &execution,
        "coding-1",
        InvocationRole::Coding,
        InvocationState::Running,
    );

    arm_review(&store, &config(), &request(None, "old-head"), NOW).unwrap();
    service(&store, NOW + DEBOUNCE as i64);
    assert_eq!(open_arm(&store).unwrap().state, ArmState::Deferred);

    // A newer head supersedes the deferred arm's recorded head in place.
    let outcome = arm_review(&store, &config(), &request(None, "new-head"), NOW + 10).unwrap();
    assert!(matches!(
        outcome,
        ArmOutcome::Deferred { .. } | ArmOutcome::Recorded { .. }
    ));

    // The verified live head also advances by host observation.
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work.clone()),
            subject_execution_id: Some(execution.clone()),
            fact: ObservationFact::ChangeHead {
                change: change(),
                head: rev("new-head"),
            },
            observed_unix_seconds: NOW + 20,
        },
        NOW + 20,
    )
    .unwrap();

    set_execution_state(
        &store,
        &execution,
        ExecutionState::Running,
        ExecutionState::Waiting,
    );
    settle_invocation(&store, &execution, "coding-1");
    service(&store, NOW + DEBOUNCE as i64 + 30);
    let arm = store
        .transact(|tx| {
            Ok(tx
                .arms_for_change(&repo(), change().change_request.as_str())?
                .into_iter()
                .next()
                .unwrap())
        })
        .unwrap();
    assert_eq!(arm.state, ArmState::Armed);
    assert_eq!(
        arm.resolved_head,
        Some(rev("new-head")),
        "the released arm must bind the newest head only"
    );
}

// --- AC: binding_unresolvable is proof-pending, never a silent deferral --

#[test]
fn an_unresolvable_binding_defers_with_reason_and_re_resolves_on_the_binding_write() {
    let store = store();
    let (work, execution) = submit(&store, "d");
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Queued,
        ExecutionState::Waiting,
    );
    // No binding yet; the lane's open intent is still outstanding — the
    // publish→bind race is plausible, so the arm is proof-pending.
    insert_intent(
        &store,
        &work,
        "open-1",
        HostAction::OpenChangeRequest {
            source_branch: "work/w-unknown".into(),
            target_branch: "main".into(),
            title: "t".into(),
            body: "b".into(),
        },
        HostActionStatus::Pending,
    );

    let outcome = arm_review(
        &store,
        &config(),
        &request(Some("work/w-unknown"), "aaa"),
        NOW,
    )
    .unwrap();
    assert!(matches!(outcome, ArmOutcome::Recorded { .. }));
    service(&store, NOW + DEBOUNCE as i64);
    let arm = open_arm(&store).unwrap();
    assert_eq!(arm.state, ArmState::Deferred);
    assert_eq!(arm.hold_reason, Some(ArmHold::BindingUnresolvable));
    let all = decisions(&store, &arm.arm_id);
    let deferred = all
        .iter()
        .find(|d| d.decision == "deferred")
        .expect("the deferral must record a decision");
    assert_eq!(deferred.reason.as_deref(), Some("binding_unresolvable"));
    assert_eq!(deferred.source, ArmSource::Webhook);

    // The binding write lands (the open receipt applied) — the next
    // pass resolves the arm against the now-bound Work.
    bind_change(&store, &work);
    insert_intent(
        &store,
        &work,
        "open-2",
        HostAction::OpenChangeRequest {
            source_branch: format!("work/{}", work.0),
            target_branch: "main".into(),
            title: "t".into(),
            body: "b".into(),
        },
        HostActionStatus::Applied,
    );
    service(&store, NOW + DEBOUNCE as i64 + 10);
    let arm = store
        .transact(|tx| {
            Ok(tx
                .arms_for_change(&repo(), change().change_request.as_str())?
                .into_iter()
                .next()
                .unwrap())
        })
        .unwrap();
    assert_eq!(arm.state, ArmState::Armed);
    assert_eq!(arm.bound_work_id.as_ref(), Some(&work));
}

// --- AC: a dead/unknowable producer cannot hold a deferral forever -------

#[test]
fn an_uncertain_deferral_past_the_revisit_bound_drops_with_attention() {
    let store = store();
    let (work, execution) = submit(&store, "e");
    bind_change(&store, &work);
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Queued,
        ExecutionState::Uncertain,
    );

    arm_review(&store, &config(), &request(None, "aaa"), NOW).unwrap();
    service(&store, NOW + DEBOUNCE as i64);
    let arm = open_arm(&store).unwrap();
    assert_eq!(arm.state, ArmState::Deferred);
    assert_eq!(arm.hold_reason, Some(ArmHold::ProducerLive));

    // Still unknowable past the revisit bound: D4 drops with a reason
    // and the bound Work's recovery ledger carries the Attention record.
    let report = service(&store, NOW + DEBOUNCE as i64 + REVISIT as i64 + 10);
    assert_eq!(report.dropped, 1);
    let arm = store
        .transact(|tx| {
            Ok(tx
                .arms_for_change(&repo(), change().change_request.as_str())?
                .into_iter()
                .next()
                .unwrap())
        })
        .unwrap();
    assert_eq!(arm.state, ArmState::Dropped);
    assert_eq!(arm.closed_reason.as_deref(), Some("producer_unknown"));
    let recovery = store.transact(|tx| tx.recovery_decisions(&work)).unwrap();
    assert!(
        recovery
            .iter()
            .any(|d| d.classification == "review_arm_dropped:producer_unknown"),
        "the dropped arm must record on the bound Work's ledger: {recovery:?}"
    );
    // The projection derives the named Attention for the bound Work.
    let attention = store
        .transact(|tx| workloop_core::projection::attention(tx, Some(&work), NOW + 10000))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value: views, .. } = attention else {
        panic!("attention query must resolve")
    };
    assert!(
        views.iter().any(|v| v.reason == "review_arm_dropped"),
        "the dropped arm must surface as Attention: {views:?}"
    );
}

// --- D6: the quiet window defers dispatch ---------------------------------

#[test]
fn a_fresh_arm_stays_pending_inside_the_quiet_window() {
    let store = store();
    let (work, execution) = submit(&store, "f");
    bind_change(&store, &work);
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Queued,
        ExecutionState::Waiting,
    );

    arm_review(&store, &config(), &request(None, "aaa"), NOW).unwrap();
    // Inside the window the service pass must not evaluate the arm.
    let report = service(&store, NOW + DEBOUNCE as i64 - 1);
    assert_eq!(report.scanned, 0);
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty()
    );
    let report = service(&store, NOW + DEBOUNCE as i64);
    assert_eq!(report.scanned, 1);
    assert_eq!(report.armed, 1);
}

// --- D1: a devin-only reviewer axis never arms ----------------------------

#[test]
fn a_devin_only_reviewer_axis_records_the_axis_skip() {
    let store = store();
    let (work, _execution) = submit(&store, "g");
    bind_change(&store, &work);
    let mut config = config();
    config.reviewer = workloop_core::stage::Reviewer::Devin;

    let outcome = arm_review(&store, &config, &request(None, "aaa"), NOW).unwrap();
    let ArmOutcome::Skipped { reason, .. } = outcome else {
        panic!("devin axis must skip: {outcome:?}")
    };
    assert_eq!(reason, "reviewer_axis");
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty()
    );
}

// --- D7: bounded review spend per change ---------------------------------

#[test]
fn the_per_change_arm_bound_drops_further_arms() {
    let store = store();
    let (work, execution) = submit(&store, "h");
    bind_change(&store, &work);
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Queued,
        ExecutionState::Waiting,
    );
    let mut config = config();
    config.policy.max_review_arms_per_change = 1;

    arm_review(&store, &config, &request(None, "aaa"), NOW).unwrap();
    service_with(&store, &config, NOW + DEBOUNCE as i64);
    let arm = store
        .transact(|tx| {
            Ok(tx
                .arms_for_change(&repo(), change().change_request.as_str())?
                .into_iter()
                .next()
                .unwrap())
        })
        .unwrap();
    assert_eq!(arm.state, ArmState::Armed);

    let all_arms = store
        .transact(|tx| tx.arms_for_change(&repo(), change().change_request.as_str()))
        .unwrap();
    assert_eq!(
        all_arms
            .iter()
            .filter(|a| a.state == ArmState::Armed)
            .count(),
        1,
        "one armed arm must charge the bound: {all_arms:?}"
    );
    // A second, newer head would spend arm two — the bound refuses it.
    let outcome = arm_review(&store, &config, &request(None, "bbb"), NOW + 100).unwrap();
    assert!(matches!(outcome, ArmOutcome::Recorded { .. }));
    service_with(&store, &config, NOW + 100 + DEBOUNCE as i64);
    let arm2 = store
        .transact(|tx| {
            Ok(tx
                .arms_for_change(&repo(), change().change_request.as_str())?
                .into_iter()
                .last()
                .unwrap())
        })
        .unwrap();
    assert_eq!(
        arm2.state,
        ArmState::Dropped,
        "arm2 must drop under the per-change bound, got {:?} hold={:?}",
        arm2.state,
        arm2.hold_reason
    );
    assert_eq!(arm2.closed_reason.as_deref(), Some("arm_bound"));
}

// --- The Work-wide automatic-time ceiling bounds the successor mint (#694) ---

/// A terminal bound Execution past the Work-wide automatic-time
/// ceiling settles the arm instead of minting a successor that could
/// only fail `automatic_time_exhausted` at admission — the same rule
/// admission, the sweep, and resume apply at every other seam.
/// Without the gate the arm re-defers and mints one successor per
/// pass, forever.
#[test]
fn a_spent_automatic_time_ceiling_drops_the_arm_without_minting() {
    let store = store();
    let (work, execution) = submit(&store, "ceiling");
    bind_change(&store, &work);
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Queued,
        ExecutionState::Failed,
    );
    // The Work's automatic-time budget is already spent.
    let limit = config().policy.automatic_time_limit_seconds;
    store
        .transact(|tx| {
            let mut usage = tx
                .work_usage(&work)?
                .unwrap_or_else(|| WorkUsage::new(&work));
            usage.first_dispatch_unix_seconds = Some(NOW - limit as i64 - 3600);
            tx.apply(&Effect::UpdateWorkUsage { usage })
        })
        .unwrap();

    arm_review(&store, &config(), &request(None, "aaa"), NOW).unwrap();
    let report = service(&store, NOW + DEBOUNCE as i64);
    assert_eq!(report.dropped, 1);
    let arm = arms_for_change(&store).into_iter().next().unwrap();
    assert_eq!(arm.state, ArmState::Dropped);
    assert_eq!(
        arm.closed_reason.as_deref(),
        Some("automatic_time_exhausted")
    );
    // No successor Execution and no request were minted.
    let executions = store.transact(|tx| tx.executions_for_work(&work)).unwrap();
    assert_eq!(
        executions.len(),
        1,
        "a spent ceiling must not mint a successor: {executions:?}"
    );
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty()
    );
    // The drop anchors the bound Work's recovery ledger.
    let recovery = store.transact(|tx| tx.recovery_decisions(&work)).unwrap();
    assert!(
        recovery
            .iter()
            .any(|d| d.classification == "review_arm_dropped:automatic_time_exhausted"),
        "the dropped arm must record on the bound Work's ledger: {recovery:?}"
    );
    // The arm is terminal: later passes neither mint nor re-decide.
    let report = service(&store, NOW + DEBOUNCE as i64 + REVISIT as i64 + 10);
    assert_eq!(report.scanned, 0);
    assert_eq!(
        store
            .transact(|tx| tx.executions_for_work(&work))
            .unwrap()
            .len(),
        1,
        "the settled arm cannot resume minting"
    );
}

// --- D2: a positively unowned change adopts a review-only Work ------------

#[test]
fn a_foreign_change_adopts_a_review_only_work_and_arms() {
    let store = store();
    let mut req = request(Some("contributor/feature"), "aaa");
    req.base = Some(rev("base-0"));
    req.target_revision = Some(rev("main-tip"));

    let outcome = arm_review(&store, &config(), &req, NOW).unwrap();
    assert!(matches!(outcome, ArmOutcome::Recorded { .. }));
    service(&store, NOW + DEBOUNCE as i64);

    let arm = store
        .transact(|tx| {
            Ok(tx
                .arms_for_change(&repo(), change().change_request.as_str())?
                .into_iter()
                .next()
                .unwrap())
        })
        .unwrap();
    assert_eq!(arm.state, ArmState::Armed);
    let bound = arm
        .bound_work_id
        .expect("the adopted binding records a work");
    let work = store
        .transact(|tx| tx.work(&bound))
        .unwrap()
        .expect("adopted work exists");
    assert_eq!(work.provenance, WorkProvenance::Adopted);
    let binding = store
        .transact(|tx| tx.change_binding(&repo(), change().change_request.as_str()))
        .unwrap()
        .expect("adopted binding exists");
    assert_eq!(binding.provenance, BindingProvenance::Adopted);
    assert_eq!(binding.base, Some(rev("base-0")));
    assert_eq!(binding.target_revision, Some(rev("main-tip")));
    // The review vehicle dispatched under the adopted Work.
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert!(
        requests
            .iter()
            .any(|r| r.role == InvocationRole::Review && r.work_id == bound),
        "the adopted review must mint a Review request: {requests:?}"
    );
}

#[test]
fn a_foreign_change_without_base_evidence_is_a_capability_skip() {
    let store = store();
    // No base revision: the adopted review could never prove its diff —
    // a recorded capability skip, not a deferral.
    let outcome = arm_review(
        &store,
        &config(),
        &request(Some("contributor/feature"), "aaa"),
        NOW,
    )
    .unwrap();
    assert!(matches!(outcome, ArmOutcome::Recorded { .. }));
    service(&store, NOW + DEBOUNCE as i64);
    let arm = store
        .transact(|tx| {
            Ok(tx
                .arms_for_change(&repo(), change().change_request.as_str())?
                .into_iter()
                .next()
                .unwrap())
        })
        .unwrap();
    assert_eq!(arm.state, ArmState::Skipped);
    assert_eq!(arm.closed_reason.as_deref(), Some("capability"));
}

/// #470: another installation's namespaced publish branch shares the
/// bare `work/` prefix but is not this installation's own lane publish.
/// It is an externally unowned change and takes the adoption path — it
/// must never defer as `binding_unresolvable` and drop past revisit.
#[test]
fn a_foreign_installation_publish_branch_is_adopted_not_deferred() {
    let store = store();
    let mut req = request(Some("work/store-foreign-install/w-1"), "aaa");
    req.base = Some(rev("base-0"));
    req.target_revision = Some(rev("main-tip"));

    let outcome = arm_review(&store, &config(), &req, NOW).unwrap();
    assert!(matches!(outcome, ArmOutcome::Recorded { .. }));
    service(&store, NOW + DEBOUNCE as i64);

    let arm = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(
        arm.state,
        ArmState::Armed,
        "a foreign installation's publish branch is adopted, not deferred: {arm:?}"
    );
    let bound = arm
        .bound_work_id
        .expect("the adopted binding records a work");
    let work = store
        .transact(|tx| tx.work(&bound))
        .unwrap()
        .expect("adopted work exists");
    assert_eq!(work.provenance, WorkProvenance::Adopted);
    let binding = store
        .transact(|tx| tx.change_binding(&repo(), change().change_request.as_str()))
        .unwrap()
        .expect("adopted binding exists");
    assert_eq!(binding.provenance, BindingProvenance::Adopted);
    assert!(
        decisions(&store, &arm.arm_id)
            .iter()
            .all(|d| d.reason.as_deref() != Some("binding_unresolvable")),
        "a foreign work/ branch must never record a lane proof-pending deferral"
    );
}

/// #470 (shadow review, arm.rs `lane_publish_plausible`): a branch that
/// copies THIS installation's namespace but names no Work id the store
/// mints — the suffix is not the `w-<digits>` mint shape — is not a
/// publish ref. An external head like `work/<install-id>/feature` is
/// positively unowned and takes the adoption path, never a
/// `binding_unresolvable` proof-pending deferral.
#[test]
fn a_namespaced_branch_with_a_foreign_suffix_adopts_instead_of_proof_pending() {
    for suffix in ["feature", ".hidden", "foo.lock", "w-feature", "w-"] {
        let store = store();
        let mut req = request(Some(&own_work_branch(&store, suffix)), "aaa");
        req.base = Some(rev("base-0"));
        req.target_revision = Some(rev("main-tip"));

        let outcome = arm_review(&store, &config(), &req, NOW).unwrap();
        assert!(matches!(outcome, ArmOutcome::Recorded { .. }));
        service(&store, NOW + DEBOUNCE as i64);

        let arm = arms_for_change(&store).into_iter().last().unwrap();
        assert_eq!(
            arm.state,
            ArmState::Armed,
            "a namespace-copied branch with foreign suffix {suffix:?} is \
             adopted, not deferred: {arm:?}"
        );
        assert!(
            decisions(&store, &arm.arm_id)
                .iter()
                .all(|d| d.reason.as_deref() != Some("binding_unresolvable")),
            "a foreign suffix {suffix:?} must never record a lane proof-pending \
             deferral"
        );
    }
}

/// #470 (shadow review round 10, arm.rs `work_id_shape`): the store
/// mints `w-<n>` from an i64 counter starting at 1 — canonical
/// positive decimal, no leading zeros, bounded by the counter range.
/// `w-0`, leading-zero spellings, and digit strings beyond the i64
/// counter are never minted, so a branch carrying one copies the
/// namespace without naming a Work: positively unowned, adoption
/// path — never a `binding_unresolvable` proof-pending deferral.
#[test]
fn a_namespaced_branch_with_a_non_minted_work_id_adopts_instead_of_proof_pending() {
    for suffix in [
        "w-0",
        "w-00",
        "w-01",
        "w-0000000000000000000001",
        "w-99999999999999999999",
    ] {
        let store = store();
        let mut req = request(Some(&own_work_branch(&store, suffix)), "aaa");
        req.base = Some(rev("base-0"));
        req.target_revision = Some(rev("main-tip"));

        let outcome = arm_review(&store, &config(), &req, NOW).unwrap();
        assert!(matches!(outcome, ArmOutcome::Recorded { .. }));
        service(&store, NOW + DEBOUNCE as i64);

        let arm = arms_for_change(&store).into_iter().last().unwrap();
        assert_eq!(
            arm.state,
            ArmState::Armed,
            "a namespace-copied branch with non-minted work id {suffix:?} is \
             adopted, not deferred: {arm:?}"
        );
        assert!(
            decisions(&store, &arm.arm_id)
                .iter()
                .all(|d| d.reason.as_deref() != Some("binding_unresolvable")),
            "a non-minted work id {suffix:?} must never record a lane \
             proof-pending deferral"
        );
    }
}

// --- #599: adopt re-binds change_bindings to the live Work ----------------

/// A 40-hex object spelling — `adopt` pins exact commit objects, so
/// bound test heads/bases are hex-shaped.
fn hex40(tag: char) -> String {
    tag.to_string().repeat(40)
}

/// An operator `adopt` over `cr-1` (#382): acceptance mints the Work,
/// its queued Execution, and — since #599 — the durable
/// `change_bindings` row naming it.
fn adopt_decision(store: &SqliteStore, key: &str, head: &str) -> CommandDecision {
    handle_command(
        store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: key.into(),
            body: CommandBody::Adopt {
                intent: "converge the existing change".into(),
                sources: vec![],
                constraints: vec![],
                verification_argv: vec![],
                verification_writable_paths: vec![],
                invariant_set: None,
                binding: Box::new(AdoptBinding {
                    change: change(),
                    source_branch: "contrib/feature".into(),
                    target_branch: "main".into(),
                    head: rev(head),
                    base: rev(&"0".repeat(40)),
                }),
            },
        },
        NOW,
    )
    .unwrap()
}

fn adopt(store: &SqliteStore, key: &str, head: &str) -> (WorkId, ExecutionId, EventSequence) {
    let decision = adopt_decision(store, key, head);
    let CommandDecision::Accepted {
        work_id: Some(work),
        effect: CommandEffect::WorkCreated { execution_id },
        committed_at,
        ..
    } = decision
    else {
        panic!("adopt must succeed: {decision:?}")
    };
    (work, execution_id, committed_at)
}

fn bound_row(store: &SqliteStore) -> workloop_core::arm::ChangeBinding {
    store
        .transact(|tx| tx.change_binding(&repo(), change().change_request.as_str()))
        .unwrap()
        .expect("the adoption writes the durable binding row")
}

/// The observed shape (#599): sequential adopts — w-1 cancelled, w-2
/// confirmed-failed, w-3 live — leave the `change_bindings` row naming
/// the live Work, re-bound inside each acceptance commit. The arm gate
/// then resolves the live Work and mints under it; the dead producers
/// receive nothing.
#[test]
fn an_adopt_rebinds_the_binding_row_to_the_live_work() {
    let store = store();
    let head = hex40('a');
    let (w1, e1, seq1) = adopt(&store, "adopt-1", &head);
    // The acceptance commit itself leaves the row naming the admitted
    // Work, carrying the adopted binding's target/base revisions.
    let binding = bound_row(&store);
    assert_eq!(binding.work_id, w1);
    assert_eq!(
        binding.provenance,
        BindingProvenance::CliAdopted,
        "the CLI-adopt re-bind names its own write path, not the D2 tag"
    );
    assert_eq!(binding.target_branch.as_deref(), Some("main"));
    assert_eq!(
        binding.base.as_ref().map(|r| r.object.as_str()),
        Some("0".repeat(40).as_str())
    );
    assert_eq!(
        binding.recorded_seq, seq1,
        "the row's recorded position is the acceptance commit"
    );

    // While the bound Work is live a second adopt stays `ineligible`,
    // naming the owning Work.
    let d = adopt_decision(&store, "adopt-live", &head);
    assert!(
        matches!(
            &d,
            CommandDecision::Rejected {
                reason: RejectionCode::Ineligible,
                current_work_id: Some(id),
                ..
            } if *id == w1
        ),
        "a live bound Work refuses the adoption: {d:?}"
    );

    // w-1 cancelled → the next adopt re-binds inside its commit.
    set_execution_state(
        &store,
        &e1,
        ExecutionState::Queued,
        ExecutionState::Cancelled,
    );
    let (w2, e2, _) = adopt(&store, "adopt-2", &head);
    assert_eq!(bound_row(&store).work_id, w2);
    // w-2 confirmed-failed → w-3's acceptance re-binds the same way.
    set_execution_state(&store, &e2, ExecutionState::Queued, ExecutionState::Failed);
    let (w3, e3, seq3) = adopt(&store, "adopt-3", &head);
    let binding = bound_row(&store);
    assert_eq!(binding.work_id, w3);
    assert_eq!(
        binding.recorded_seq, seq3,
        "the row's recorded position is w-3's acceptance commit"
    );

    // A re-review arm on the moved head resolves the row to the live
    // Work and mints its review under it — nothing mints under the
    // terminal works.
    let outcome = arm_review(
        &store,
        &config(),
        &request(Some("contrib/feature"), &hex40('c')),
        NOW,
    )
    .unwrap();
    assert!(matches!(outcome, ArmOutcome::Recorded { .. }));
    service(&store, NOW + DEBOUNCE as i64);
    let arm = arm_latest(&store, "cr-1").expect("the arm recorded");
    assert_eq!(arm.state, ArmState::Armed, "{arm:?}");
    assert_eq!(
        arm.bound_work_id.as_ref(),
        Some(&w3),
        "the arm resolves the live bound Work"
    );
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert!(
        requests
            .iter()
            .any(|r| r.role == InvocationRole::Review && r.work_id == w3 && r.execution_id == e3),
        "the re-review mints under the live Work: {requests:?}"
    );
    for dead in [&w1, &w2, &w3] {
        assert_eq!(
            store
                .transact(|tx| tx.executions_for_work(dead))
                .unwrap()
                .len(),
            1,
            "no successor Execution mints under {dead:?}"
        );
    }

    // The settle gate's work-scoped round lookup resolves the live
    // Work's own seal on the current target — the PR-cluster wedge
    // where rounds could only ever seal under the dead producer is
    // gone.
    store
        .transact(|tx| {
            let target = workloop_core::work::current_target(tx, &w3)?
                .expect("the adopted Work derives a diff target");
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertReviewRound {
                round: ReviewRound {
                    id: "round-w3".into(),
                    work_id: w3.clone(),
                    target: target.clone(),
                    source: "reviewer".into(),
                    source_revision: None,
                    completeness: "complete".into(),
                    set_digest: "set-w3".into(),
                    generation: 0,
                    seq,
                },
                occurrences: vec![],
            })?;
            let sealed = workloop_core::work::latest_round_for_target(tx, &w3, &target)?;
            assert_eq!(
                sealed.map(|r| r.id),
                Some("round-w3".to_string()),
                "the live Work's own sealed round satisfies the gate"
            );
            Ok(())
        })
        .unwrap();
}

/// An adopt that re-binds the change's row away from a superseded Work
/// re-checks that Work's execution-less wait in the same commit: the
/// binding row and the embedded adoption record that held it closed are
/// stale linkage once the row names the new Work, so the marker anchors
/// at the re-bind rather than leaking automatic time until an unrelated
/// transition (#831).
#[test]
fn an_adopt_rebind_settles_the_superseded_works_wait() {
    let store = store();
    let head = hex40('a');
    let (w1, e1, _seq1) = adopt(&store, "adopt-1", &head);
    // An open arm on the bound head — the machinery continuation that,
    // with the binding row and w-1's embedded adoption record, keeps
    // its execution-less wait held closed.
    let outcome = arm_review(
        &store,
        &config(),
        &request(Some("contrib/feature"), &head),
        NOW,
    )
    .unwrap();
    assert!(matches!(outcome, ArmOutcome::Recorded { .. }));
    // w-1's Execution goes terminal: with those linkages live the wait
    // stays machinery-owned — no marker anchors.
    set_execution_state(
        &store,
        &e1,
        ExecutionState::Queued,
        ExecutionState::Cancelled,
    );
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&w1))
            .unwrap()
            .and_then(|u| u.human_wait_open_since_unix_seconds),
        None,
        "the change's linkage keeps the soon-superseded Work's wait closed"
    );
    // adopt-2 re-binds the row to w-2; the same commit re-checks w-1's
    // wait and the marker anchors at the re-bind.
    let (w2, _e2, _seq2) = adopt(&store, "adopt-2", &head);
    assert_eq!(bound_row(&store).work_id, w2);
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&w1))
            .unwrap()
            .and_then(|u| u.human_wait_open_since_unix_seconds),
        Some(NOW),
        "the re-bind opens the superseded Work's wait marker"
    );
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&w2))
            .unwrap()
            .and_then(|u| u.human_wait_open_since_unix_seconds),
        None,
        "the admitted Work's own Execution keeps its wait closed"
    );
}

/// #831: an arm opening on a re-bound change must not close a
/// stale-linked Work's wait. w-1's embedded adoption record still
/// names the change after the re-bind to w-2 — it is superseded
/// linkage, so the arm-open `close_wait` may only fold the wait of the
/// Work the machinery actually continues.
#[test]
fn an_arm_open_does_not_close_a_stale_linked_works_wait() {
    let store = store();
    let head = hex40('a');
    let (w1, e1, _seq1) = adopt(&store, "adopt-1", &head);
    set_execution_state(
        &store,
        &e1,
        ExecutionState::Queued,
        ExecutionState::Cancelled,
    );
    let (w2, e2, _seq2) = adopt(&store, "adopt-2", &head);
    assert_eq!(bound_row(&store).work_id, w2);
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&w1))
            .unwrap()
            .and_then(|u| u.human_wait_open_since_unix_seconds),
        Some(NOW),
        "the re-bind opens the superseded Work's wait marker"
    );
    // A terminal non-cancelled Work (its `failed` Execution) opens its
    // execution-less wait; the fresh arm is its machinery continuation.
    set_execution_state(&store, &e2, ExecutionState::Queued, ExecutionState::Failed);
    store
        .transact(|tx| {
            let mut usage = tx.work_usage(&w2)?.expect("usage row");
            usage.human_wait_open_since_unix_seconds = Some(NOW);
            tx.apply(&Effect::UpdateWorkUsage { usage })
        })
        .unwrap();

    let outcome = arm_review(
        &store,
        &config(),
        &request(Some("contrib/feature"), &head),
        NOW,
    )
    .unwrap();
    assert!(matches!(outcome, ArmOutcome::Recorded { .. }));

    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&w1))
            .unwrap()
            .and_then(|u| u.human_wait_open_since_unix_seconds),
        Some(NOW),
        "the stale-linked superseded Work's marker stays open"
    );
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&w2))
            .unwrap()
            .and_then(|u| u.human_wait_open_since_unix_seconds),
        None,
        "the arm is w-2's continuation — its marker closes"
    );
}

/// The row check carries the same `ineligible` shape when the bound
/// Work is a live lane Work the `change_binding` column never carried
/// (#599): adoption stays refused, naming the owner.
#[test]
fn an_adopt_against_a_live_bound_lane_work_is_ineligible() {
    let store = store();
    let (work, _execution) = submit(&store, "lane");
    bind_change(&store, &work);
    let d = adopt_decision(&store, "adopt-vs-lane", &hex40('a'));
    assert!(
        matches!(
            &d,
            CommandDecision::Rejected {
                reason: RejectionCode::Ineligible,
                current_work_id: Some(id),
                ..
            } if *id == work
        ),
        "a live bound lane Work refuses the adoption: {d:?}"
    );
}

/// Regression (#326): a live-binding adopt refusal is a bounded
/// re-checkable condition — never persisted for replay — so the
/// identical resubmission after the bound Work settles is decided
/// fresh, not replayed as a stale rejection.
#[test]
fn an_adopt_binding_refusal_is_rechecked_never_replayed() {
    let store = store();
    let head = hex40('a');
    let (w1, e1, _) = adopt(&store, "adopt-holder", &head);
    let refused = adopt_decision(&store, "adopt-recheck", &head);
    assert!(
        matches!(
            &refused,
            CommandDecision::Rejected {
                reason: RejectionCode::Ineligible,
                current_work_id: Some(id),
                ..
            } if *id == w1
        ),
        "a live bound Work refuses the adoption: {refused:?}"
    );
    // No persisted decision under the refusal's key — a saved
    // rejection would freeze the marker's verdict past the marker's
    // own death.
    assert!(
        store
            .transact_deferred(|tx| tx.stored_decision(
                &Origin("cli".into()),
                &Actor {
                    kind: ActorKind::Human,
                    external_id: "operator".into(),
                },
                "adopt-recheck"
            ))
            .unwrap()
            .is_none(),
        "a live-binding adopt refusal must never persist for replay"
    );
    // The bound Work settles and the identical resubmission re-decides
    // — admitted, re-binding the row inside its commit.
    set_execution_state(
        &store,
        &e1,
        ExecutionState::Queued,
        ExecutionState::Cancelled,
    );
    let retried = adopt_decision(&store, "adopt-recheck", &head);
    let CommandDecision::Accepted {
        work_id: Some(w2), ..
    } = &retried
    else {
        panic!("the freed binding admits the resubmission fresh: {retried:?}")
    };
    assert_ne!(*w2, w1);
    assert_eq!(bound_row(&store).work_id, *w2);
}

/// A CLI-`adopt`ed Work is write-capable (#382): the `cli_adopted`
/// provenance its binding row carries (#599) must not exempt it from
/// the producer-liveness clauses — an outstanding head-moving intent
/// defers the arm `producer_live` exactly as it would on a lane
/// binding, and the arm releases once the intent applies
/// (review-arming.md §2.7 invariant 1).
#[test]
fn an_adopted_works_pending_head_moving_intent_defers_the_arm() {
    let store = store();
    let (w1, e1, _) = adopt(&store, "adopt-push", &hex40('a'));
    // The adopted Work converged and now waits on its own evidence
    // while a republish of its produced head is still outstanding.
    set_execution_state(&store, &e1, ExecutionState::Queued, ExecutionState::Waiting);
    insert_intent(
        &store,
        &w1,
        "push-1",
        HostAction::PushRef {
            branch: "contrib/feature".into(),
            produced: rev(&hex40('b')),
            expected_prior: Some(rev(&hex40('a'))),
        },
        HostActionStatus::Pending,
    );

    arm_review(
        &store,
        &config(),
        &request(Some("contrib/feature"), &hex40('c')),
        NOW,
    )
    .unwrap();
    service(&store, NOW + DEBOUNCE as i64);
    let arm = open_arm(&store).unwrap();
    assert_eq!(arm.state, ArmState::Deferred);
    assert_eq!(arm.hold_reason, Some(ArmHold::ProducerLive));
    assert_eq!(arm.bound_work_id.as_ref(), Some(&w1));
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "no review mints while a head-moving intent is outstanding"
    );

    // The push lands — the next pass releases the arm and admits the
    // review under the waiting Execution (D3).
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateHostActionIntent {
                action_id: "push-1".into(),
                status: HostActionStatus::Applied,
                authenticated_actor: None,
                effects: vec![],
            })
        })
        .unwrap();
    let report = service(&store, NOW + DEBOUNCE as i64 + 10);
    assert_eq!(report.armed, 1);
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert!(
        requests
            .iter()
            .any(|r| r.role == InvocationRole::Review && r.work_id == w1 && r.execution_id == e1),
        "the released arm mints its review under the adopted Work: {requests:?}"
    );
}

/// A queued Execution on a write-capable adopted Work whose recorded
/// next role is not Review is a queued producer, not the arm's review
/// vehicle — the arm defers `producer_live` on it, then mints a
/// review successor once the producer settles. The adoption-vehicle
/// exemption covers `next_role = Review` only.
#[test]
fn an_adopted_works_queued_producer_defers_the_arm() {
    let store = store();
    let (w1, e1, _) = adopt(&store, "adopt-coding", &hex40('a'));
    // A convergence re-queue: the bound Execution is queued to
    // produce, not to review.
    store
        .transact(|tx| {
            let mut execution = tx.execution(&e1)?.unwrap();
            execution.next_role = Some(InvocationRole::Coding);
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: ExecutionState::Queued,
            })
        })
        .unwrap();

    arm_review(
        &store,
        &config(),
        &request(Some("contrib/feature"), &hex40('c')),
        NOW,
    )
    .unwrap();
    service(&store, NOW + DEBOUNCE as i64);
    let arm = open_arm(&store).unwrap();
    assert_eq!(arm.state, ArmState::Deferred);
    assert_eq!(arm.hold_reason, Some(ArmHold::ProducerLive));
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "no review mints into a queued producer vehicle"
    );

    // The producer settles terminal (contract-eligible `failed` — a
    // `cancelled` vehicle never mints a successor, #910) — the arm
    // mints its review successor under the live adopted Work.
    set_execution_state(&store, &e1, ExecutionState::Queued, ExecutionState::Failed);
    let report = service(&store, NOW + DEBOUNCE as i64 + 10);
    assert_eq!(report.armed, 1);
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert!(
        requests
            .iter()
            .any(|r| r.role == InvocationRole::Review && r.work_id == w1 && r.execution_id != e1),
        "the successor mints under the adopted Work: {requests:?}"
    );
}

/// Re-binding the durable row to the admitted Work re-attributes
/// arm-observed heads to it (#599): `resolve_change_work` reads the
/// live binding before the fallback's stale intents and subject-bound
/// observations — the prior bound Work's own recorded intent still
/// names it — so the head-claim lands on the live Work's subject and
/// `current_target` derives the arm-claimed head, never the admission
/// anchor.
#[test]
fn a_rebound_adoption_attributes_arm_heads_to_the_live_work() {
    let store = store();
    let (w1, e1, _) = adopt(&store, "adopt-attr-1", &hex40('a'));
    // The prior bound Work's recorded intent still carries the
    // change — the attribution the fallback would resolve ahead of
    // the re-bound row.
    insert_intent(
        &store,
        &w1,
        "upd-1",
        HostAction::UpdateChangeRequest {
            change: change(),
            expected_head: rev(&hex40('a')),
            title: None,
            body: None,
        },
        HostActionStatus::Applied,
    );
    set_execution_state(
        &store,
        &e1,
        ExecutionState::Queued,
        ExecutionState::Cancelled,
    );
    let (w2, _e2, _) = adopt(&store, "adopt-attr-2", &hex40('a'));

    let resolved = store
        .transact(|tx| workloop_core::coverage::resolve_change_work(tx, &change()))
        .unwrap();
    assert_eq!(
        resolved,
        Some(w2.clone()),
        "the durable binding row is the live owner, not the stale intent's Work"
    );

    // An arm claim for the moved head subject-binds to the live bound
    // Work — the row — not the prior owner's intents.
    let mut req = request(Some("contrib/feature"), &hex40('c'));
    req.emitted_at_unix_seconds = Some(NOW + 10);
    arm_review(&store, &config(), &req, NOW + 10).unwrap();
    let subjects: Vec<Option<WorkId>> = store
        .transact(|tx| {
            Ok(tx
                .observations_for_change(&change())?
                .iter()
                .filter(|o| {
                    matches!(
                        &o.fact,
                        ObservationFact::ChangeHead { head, .. } if *head == rev(&hex40('c'))
                    )
                })
                .map(|o| o.subject_work_id.clone())
                .collect())
        })
        .unwrap();
    assert_eq!(
        subjects,
        vec![Some(w2.clone())],
        "the arm-observed head attributes to the rebound Work: {subjects:?}"
    );
    let target = store
        .transact(|tx| workloop_core::work::current_target(tx, &w2))
        .unwrap()
        .expect("the adopted Work derives a diff target");
    assert_eq!(
        target.head,
        rev(&hex40('c')),
        "the bound Work's current target resolves the arm-observed head, \
         not the admission anchor"
    );
}

/// A re-bind never inherits the previous bound Work's recorded
/// revisions (#599): the adoption write replaces `base` and
/// `target_revision` outright — no arm evidence means NULL — and
/// carries the freshest arm-recorded base-branch revision when the
/// ledger holds one.
#[test]
fn a_rebound_adoption_replaces_the_stale_target_revision() {
    let store = store();
    let (w1, e1, _) = adopt(&store, "adopt-stale-1", &hex40('a'));
    set_execution_state(
        &store,
        &e1,
        ExecutionState::Queued,
        ExecutionState::Cancelled,
    );
    // A stale row left by the prior owner: recorded revisions that no
    // longer name the re-bound Work's evidence.
    let prior_seq = bound_row(&store).recorded_seq;
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertChangeBinding {
                binding: workloop_core::arm::ChangeBinding {
                    repository: repo(),
                    change_request: change().change_request.as_str().to_string(),
                    work_id: w1.clone(),
                    target_branch: Some("main".into()),
                    base: Some(rev(&hex40('9'))),
                    target_revision: Some(rev(&hex40('9'))),
                    provenance: BindingProvenance::Adopted,
                    recorded_seq: seq,
                },
                expected_seq: prior_seq,
            })
        })
        .unwrap();
    assert_eq!(
        bound_row(&store).target_revision,
        Some(rev(&hex40('9'))),
        "the seeded stale revision is on file"
    );

    // With no arm-recorded base-branch revision on file the re-bind
    // clears the column — the stale value cannot survive.
    let (w2, e2, _) = adopt(&store, "adopt-stale-2", &hex40('a'));
    let binding = bound_row(&store);
    assert_eq!(binding.work_id, w2);
    assert_eq!(binding.provenance, BindingProvenance::CliAdopted);
    assert_eq!(
        binding.target_revision, None,
        "the previous bound Work's recorded revision does not ride the re-bind"
    );
    assert_eq!(
        binding.base.as_ref().map(|r| r.object.as_str()),
        Some("0".repeat(40).as_str()),
        "the row's base is the adoption record's own fork point"
    );

    // When the arm ledger holds a host-read base-branch revision for
    // the change, the re-bind carries the freshest one — exactly as
    // the arm-side adoption records `arm.target_revision` (D2).
    set_execution_state(
        &store,
        &e2,
        ExecutionState::Queued,
        ExecutionState::Cancelled,
    );
    let mut req = request(Some("contrib/feature"), &hex40('c'));
    req.target_revision = Some(rev("main-tip"));
    req.emitted_at_unix_seconds = Some(NOW + 10);
    arm_review(&store, &config(), &req, NOW + 10).unwrap();
    // The arm's head claim is the newest recorded position, so the
    // adoption binds that head.
    let (w3, _e3, _) = adopt(&store, "adopt-stale-3", &hex40('c'));
    let binding = bound_row(&store);
    assert_eq!(binding.work_id, w3);
    assert_eq!(
        binding.target_revision,
        Some(rev("main-tip")),
        "the freshest arm-recorded base-branch revision rides the re-bind"
    );
}

// --- Idempotent delivery --------------------------------------------------

#[test]
fn a_repeated_delivery_is_a_recorded_duplicate() {
    let store = store();
    let (work, execution) = submit(&store, "i");
    bind_change(&store, &work);
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Queued,
        ExecutionState::Waiting,
    );
    let mut req = request(None, "aaa");
    req.delivery = Some(DeliveryId {
        scope: DeliveryScope::Host { host: host() },
        source: "github.webhook".into(),
        event_id: "delivery-1".into(),
    });

    arm_review(&store, &config(), &req, NOW).unwrap();
    let outcome = arm_review(&store, &config(), &req, NOW + 1).unwrap();
    assert!(matches!(outcome, ArmOutcome::Duplicate { .. }));
}

// --- The timed sweep honors the tick deadline mid-scan -------------------

#[test]
fn a_mid_scan_deadline_stops_the_arm_sweep() {
    let store = store();
    // Two open arms on distinct changes, both past the quiet window.
    let branch_a = own_work_branch(&store, "w-1");
    let branch_b = own_work_branch(&store, "w-2");
    let mut second = request(Some(&branch_b), "aaa");
    second.change.change_request = ChangeRequestId::trusted("cr-2");
    for req in [request(Some(&branch_a), "aaa"), second] {
        arm_review(&store, &config(), &req, NOW).unwrap();
    }
    // The deadline lands between items: the first arm evaluates, the
    // second stays pending, and the report marks the cut.
    let base = NOW + DEBOUNCE as i64;
    let mut ticks = [base, base + 100].into_iter();
    let mut clock = move || ticks.next().unwrap_or(base + 100);
    let report =
        service_review_arms(&store, &config(), base, &mut clock, Some(base + 50), None).unwrap();
    assert!(
        report.deferred_scan,
        "a mid-scan deadline cut must be reported: {report:?}"
    );
    assert_eq!(report.scanned, 1);
    assert_eq!(arm_for(&store, "cr-1").unwrap().state, ArmState::Deferred);
    assert_eq!(
        arm_for(&store, "cr-2").unwrap().state,
        ArmState::Pending,
        "the unvisited tail must wait for the next pass"
    );
}

/// #329 review: a window that expires while only arms the pass would
/// skip remain has stopped no serviceable work — an arm still inside
/// its quiet window must not arm the sweep deadline, so the report
/// carries no cut (the same filter-before-arm rule the refresh and
/// retention loops apply).
#[test]
fn a_non_due_arm_never_arms_the_sweep_window() {
    let store = store();
    // One open arm still inside its quiet window — nothing is due.
    arm_review(&store, &config(), &request(Some("work/w-a"), "aaa"), NOW).unwrap();
    // The deadline already passed before the pass ran: the non-due arm
    // must not stamp a cut.
    let report = service_review_arms(
        &store,
        &config(),
        NOW,
        &mut || NOW + 100,
        Some(NOW + 50),
        None,
    )
    .unwrap();
    assert_eq!(report.scanned, 0, "{report:?}");
    assert!(
        !report.deferred_scan,
        "an unserviceable arm arms no window cut: {report:?}"
    );
    // And a due arm still arms it — the ordering swap did not mute the
    // real cut.
    let base = NOW + DEBOUNCE as i64;
    let mut ticks = [base + 100].into_iter();
    let mut clock = move || ticks.next().unwrap_or(base + 100);
    let report =
        service_review_arms(&store, &config(), base, &mut clock, Some(base + 50), None).unwrap();
    assert!(
        report.deferred_scan,
        "a due arm still arms the expired window: {report:?}"
    );
}

// --- A failing arm cannot abort the timed sweep --------------------------

#[test]
fn a_failing_arm_does_not_abort_the_service_pass() {
    let store = store();
    // A binding whose Work points at a spec revision that was never
    // written: dispatch on its terminal bound Execution errors
    // (`review successor Work has no spec`) mid-evaluation.
    let (broken_work, broken_execution) = submit(&store, "broken");
    set_execution_state(
        &store,
        &broken_execution,
        ExecutionState::Queued,
        ExecutionState::Failed,
    );
    store
        .transact(|tx| {
            let mut work = tx.work(&broken_work)?.expect("work exists");
            work.spec += 1;
            tx.apply(&Effect::UpdateWork { work, expected: 1 })
        })
        .unwrap();
    bind_change(&store, &broken_work);
    arm_review(
        &store,
        &config(),
        &request(Some("work/w-broken"), "aaa"),
        NOW,
    )
    .unwrap();

    // A second, healthy arm on another change.
    let (good_work, good_execution) = submit(&store, "good");
    set_execution_state(
        &store,
        &good_execution,
        ExecutionState::Queued,
        ExecutionState::Waiting,
    );
    bind_change_for(&store, &good_work, "cr-2");
    let mut second = request(Some("work/w-good"), "bbb");
    second.change.change_request = ChangeRequestId::trusted("cr-2");
    arm_review(&store, &config(), &second, NOW).unwrap();

    // The corrupt arm's failure rolls back only its own attempt: the
    // pass completes, the failure is recorded as a deferred decision,
    // and the healthy arm still arms.
    let report = service(&store, NOW + DEBOUNCE as i64);
    let broken = arm_for(&store, "cr-1").unwrap();
    assert!(
        broken.state.is_open(),
        "a failed evaluation leaves the arm open: {:?}",
        broken.state
    );
    assert!(
        decisions(&store, &broken.arm_id)
            .iter()
            .any(|d| d.decision == "deferred" && d.reason.as_deref() == Some("eval_error")),
        "the failed evaluation must record an eval_error decision"
    );
    assert_eq!(
        arm_latest(&store, "cr-2").unwrap().state,
        ArmState::Armed,
        "the failing arm must not take the healthy arm's pass with it"
    );
    assert_eq!(report.armed, 1);
    // Eval failures are surfaced on their own counter, never folded
    // into the honest-deferral count — the phase report names them.
    assert_eq!(report.deferred, 0);
    assert_eq!(report.failed_ids, vec![broken.arm_id.clone()]);
}

// --- D4: an unbound drop still reaches the operator ------------------------

#[test]
fn an_unbound_drop_surfaces_in_the_global_attention_scan() {
    let store = store();
    // A lane-plausible branch whose binding never lands — D4 drops it
    // past the revisit bound with no Work to anchor a ledger record.
    let branch = own_work_branch(&store, "w-1");
    arm_review(&store, &config(), &request(Some(&branch), "aaa"), NOW).unwrap();
    service(&store, NOW + DEBOUNCE as i64);
    let arm = open_arm(&store).unwrap();
    assert_eq!(arm.state, ArmState::Deferred);
    assert_eq!(arm.hold_reason, Some(ArmHold::BindingUnresolvable));

    let report = service(&store, NOW + DEBOUNCE as i64 + REVISIT as i64 + 10);
    assert_eq!(report.dropped, 1);
    let arm = arms_for_change(&store).into_iter().next().unwrap();
    assert_eq!(arm.state, ArmState::Dropped);
    assert_eq!(arm.closed_reason.as_deref(), Some("binding_unresolvable"));

    // The global attention scan carries the standing arm record.
    let attention = store
        .transact(|tx| workloop_core::projection::attention(tx, None, NOW + 10000))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value: views, .. } = attention else {
        panic!("attention query must resolve")
    };
    let item = views
        .iter()
        .find(|v| v.reason == "review_arm_dropped")
        .unwrap_or_else(|| panic!("the unbound drop must surface as Attention: {views:?}"));
    assert!(item.work_id.is_none());
    assert!(item.attention_id.contains(&arm.arm_id));
}

// --- Armed-arm coverage: an outstanding review covers, a discharged one re-arms ---

#[test]
fn an_armed_review_that_resolved_without_a_complete_round_re_arms() {
    let store = store();
    let (work, execution) = submit(&store, "cov-1");
    bind_change(&store, &work);
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Queued,
        ExecutionState::Waiting,
    );

    arm_review(&store, &config(), &request(None, "aaa"), NOW).unwrap();
    service(&store, NOW + DEBOUNCE as i64);
    let arm = arms_for_change(&store).into_iter().next().unwrap();
    assert_eq!(arm.state, ArmState::Armed);
    let request_id = arm.armed_request_id.clone().unwrap();

    // While the minted request is still pending, a same-head re-emit
    // dedups to covered.
    let outcome = arm_review(&store, &config(), &request(None, "aaa"), NOW + 5).unwrap();
    assert!(
        matches!(outcome, ArmOutcome::Skipped { ref reason, .. } if reason == "covered"),
        "an outstanding armed review must cover its head: {outcome:?}"
    );

    // The review resolved without a sealed round: request consumed,
    // invocation done, execution back to waiting.
    store
        .transact(|tx| {
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: request_id.clone(),
            })?;
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("review-1".into()),
                    request_id,
                    execution_id: execution.clone(),
                    role: InvocationRole::Review,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })
        })
        .unwrap();
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Ready,
        ExecutionState::Waiting,
    );

    // The head is uncovered again: a re-emit records a fresh arm and
    // the next pass re-arms it — §6's bounded re-arm for `failed`
    // coverage.
    let outcome = arm_review(&store, &config(), &request(None, "aaa"), NOW + 10).unwrap();
    assert!(
        matches!(outcome, ArmOutcome::Recorded { .. }),
        "a discharged armed review must not cover its head: {outcome:?}"
    );
    service(&store, NOW + 10 + DEBOUNCE as i64);
    let arms = arms_for_change(&store);
    assert_eq!(arms.last().unwrap().state, ArmState::Armed);
}

#[test]
fn a_paused_vehicle_covers_while_live_and_frees_the_head_when_terminal() {
    let store = store();
    let (work, execution) = submit(&store, "cov-2");
    bind_change(&store, &work);
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Queued,
        ExecutionState::Paused,
    );

    arm_review(&store, &config(), &request(None, "aaa"), NOW).unwrap();
    service(&store, NOW + DEBOUNCE as i64);
    let arm = arms_for_change(&store).into_iter().next().unwrap();
    assert_eq!(arm.state, ArmState::Armed);
    assert!(
        arm.armed_request_id.is_none(),
        "the paused vehicle records next_role, not a request"
    );

    // The recorded next_role keeps the head covered while the
    // Execution lives.
    let outcome = arm_review(&store, &config(), &request(None, "aaa"), NOW + 5).unwrap();
    assert!(
        matches!(outcome, ArmOutcome::Skipped { ref reason, .. } if reason == "covered"),
        "{outcome:?}"
    );

    // The vehicle dies before the resume dispatches the review — the
    // head frees and a fresh arm dispatches a successor.
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Paused,
        ExecutionState::Failed,
    );
    let outcome = arm_review(&store, &config(), &request(None, "aaa"), NOW + 10).unwrap();
    assert!(
        matches!(outcome, ArmOutcome::Recorded { .. }),
        "{outcome:?}"
    );
    service(&store, NOW + 10 + DEBOUNCE as i64);
    let rearmed = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(rearmed.state, ArmState::Armed);
    assert_ne!(
        rearmed.armed_execution_id, arm.armed_execution_id,
        "the re-arm must mint a successor vehicle"
    );
}

#[test]
fn a_refused_armed_review_frees_the_head_for_rearm() {
    let store = store();
    let (work, execution) = submit(&store, "cov-3");
    bind_change(&store, &work);
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Queued,
        ExecutionState::Waiting,
    );

    arm_review(&store, &config(), &request(None, "aaa"), NOW).unwrap();
    service(&store, NOW + DEBOUNCE as i64);
    let arm = arms_for_change(&store).into_iter().next().unwrap();
    assert_eq!(arm.state, ArmState::Armed);
    let request_id = arm.armed_request_id.clone().unwrap();

    // A dispatch refusal is terminal for the request row: the
    // supervisor's refuse_dispatch consumes it with no Invocation
    // ever recorded. The dead vehicle must not cover the head.
    store
        .transact(|tx| {
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: request_id.clone(),
            })
        })
        .unwrap();
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Ready,
        ExecutionState::Paused,
    );

    let outcome = arm_review(&store, &config(), &request(None, "aaa"), NOW + 5).unwrap();
    assert!(
        matches!(outcome, ArmOutcome::Recorded { .. }),
        "a refused armed review must free its head: {outcome:?}"
    );

    // The successor re-arms on the next pass.
    service(&store, NOW + 5 + DEBOUNCE as i64);
    let rearmed = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(rearmed.state, ArmState::Armed);
}

#[test]
fn a_parked_review_failure_keeps_its_head_covered() {
    let store = store();
    let (work, execution) = submit(&store, "cov-4");
    bind_change(&store, &work);
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Queued,
        ExecutionState::Waiting,
    );

    arm_review(&store, &config(), &request(None, "aaa"), NOW).unwrap();
    service(&store, NOW + DEBOUNCE as i64);
    let arm = arms_for_change(&store).into_iter().next().unwrap();
    assert_eq!(arm.state, ArmState::Armed);
    let request_id = arm.armed_request_id.clone().unwrap();

    // The #320 park shape: the minted request was consumed, the
    // review Invocation resolved, and the failure settle parked the
    // recorded vehicle with `next_role = Review` — the continuation
    // the resume mint consumes. A failure-class report binds no
    // `Review` observation, so without the vehicle check the coverage
    // scan re-arms the deterministically-refused review the taxonomy
    // already parked.
    store
        .transact(|tx| {
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: request_id.clone(),
            })?;
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("review-1".into()),
                    request_id,
                    execution_id: execution.clone(),
                    role: InvocationRole::Review,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            let mut parked = tx.execution(&execution)?.unwrap();
            parked.state = ExecutionState::Paused;
            parked.next_role = Some(InvocationRole::Review);
            tx.apply(&Effect::UpdateExecution {
                execution: parked,
                expected_state: ExecutionState::Ready,
            })
        })
        .unwrap();

    let outcome = arm_review(&store, &config(), &request(None, "aaa"), NOW + 5).unwrap();
    assert!(
        matches!(outcome, ArmOutcome::Skipped { ref reason, .. } if reason == "covered"),
        "a parked review vehicle must keep its head covered: {outcome:?}"
    );

    // The vehicle dies before the resume mints — the park frees the
    // head and a re-emit records a fresh arm.
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Paused,
        ExecutionState::Failed,
    );
    let outcome = arm_review(&store, &config(), &request(None, "aaa"), NOW + 10).unwrap();
    assert!(
        matches!(outcome, ArmOutcome::Recorded { .. }),
        "a dead parked vehicle frees the head: {outcome:?}"
    );
}

// --- A re-affirmed deferral writes nothing --------------------------------

#[test]
fn a_reaffirmed_deferral_writes_nothing() {
    let store = store();
    let (work, execution) = submit(&store, "noop");
    bind_change(&store, &work);
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Queued,
        ExecutionState::Running,
    );
    insert_invocation(
        &store,
        &execution,
        "coding-1",
        InvocationRole::Coding,
        InvocationState::Running,
    );

    arm_review(&store, &config(), &request(None, "aaa"), NOW).unwrap();
    service(&store, NOW + DEBOUNCE as i64);
    let arm = open_arm(&store).unwrap();
    assert_eq!(arm.state, ArmState::Deferred);
    let recorded_seq = arm.recorded_seq;
    let decision_count = decisions(&store, &arm.arm_id).len();

    // Two unrelated observations each re-evaluate the arm inside the
    // ingest transaction; the re-affirmed hold writes nothing.
    for i in 0..2 {
        handle_observation(
            &store,
            &config(),
            &Observation {
                delivery: None,
                subject_work_id: Some(work.clone()),
                subject_execution_id: Some(execution.clone()),
                fact: ObservationFact::ChangeHead {
                    change: change(),
                    head: rev("aaa"),
                },
                observed_unix_seconds: NOW + 100 + i,
            },
            NOW + 100 + i,
        )
        .unwrap();
    }
    let arm = open_arm(&store).unwrap();
    assert_eq!(
        arm.recorded_seq, recorded_seq,
        "a re-affirmed deferral must not re-stamp the row"
    );
    assert_eq!(
        decisions(&store, &arm.arm_id).len(),
        decision_count,
        "a re-affirmed deferral must not append a decision row"
    );

    // Fresher evidence still re-writes: a newer observed head updates
    // the arm's resolved head and lands a decision row.
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work.clone()),
            subject_execution_id: Some(execution.clone()),
            fact: ObservationFact::ChangeHead {
                change: change(),
                head: rev("bbb"),
            },
            observed_unix_seconds: NOW + 200,
        },
        NOW + 200,
    )
    .unwrap();
    let arm = open_arm(&store).unwrap();
    assert_eq!(arm.resolved_head, Some(rev("bbb")));
    assert_ne!(arm.recorded_seq, recorded_seq);
    assert!(decisions(&store, &arm.arm_id).len() > decision_count);
}

// --- A delayed emit never rewinds the open arm -----------------------------

#[test]
fn a_delayed_emit_for_an_older_head_never_retargets_the_open_arm() {
    let store = store();
    arm_review(&store, &config(), &request(None, "aaa"), NOW).unwrap();
    // A newer head retargets the open arm in place; its stamp anchors
    // the quiet window.
    let mut newer = request(None, "bbb");
    newer.emitted_at_unix_seconds = Some(NOW + 10);
    let outcome = arm_review(&store, &config(), &newer, NOW + 10).unwrap();
    assert!(matches!(outcome, ArmOutcome::Recorded { .. }));
    let arm = open_arm(&store).unwrap();
    assert_eq!(arm.event_head, rev("bbb"));
    assert_eq!(arm.last_head_update_unix_seconds, NOW + 10);

    // The delayed event for the older head — emitted before the
    // retarget, delivered after — is evidence for its own revision: a
    // `stale` decision, never a head rewind or a window re-anchor.
    let outcome = arm_review(&store, &config(), &request(None, "aaa"), NOW + 20).unwrap();
    let ArmOutcome::Stale { arm_id } = outcome else {
        panic!("a delayed older-head emit must be stale: {outcome:?}")
    };
    let arm = open_arm(&store).unwrap();
    assert_eq!(arm.arm_id, arm_id);
    assert_eq!(
        arm.event_head,
        rev("bbb"),
        "the stale emit must not rewind the recorded head"
    );
    assert_eq!(
        arm.last_head_update_unix_seconds,
        NOW + 10,
        "the stale emit must not re-anchor the quiet window"
    );
    let ds: Vec<String> = decisions(&store, &arm_id)
        .iter()
        .map(|d| d.decision.clone())
        .collect();
    assert!(
        ds.contains(&"stale".to_string()),
        "the stale emit must record its own decision row: {ds:?}"
    );
}

// --- Ingest boundary guards ------------------------------------------------

#[test]
fn an_event_head_naming_a_foreign_repository_is_rejected() {
    let store = store();
    let mut req = request(None, "aaa");
    req.event_head = CommitRevision::new(
        RepositoryRef::new(host(), RepositoryId::trusted("other-repo")),
        "aaa",
    )
    .unwrap();
    let outcome = arm_review(&store, &config(), &req, NOW).unwrap();
    let ArmOutcome::Rejected { .. } = outcome else {
        panic!("a cross-repository head must be rejected: {outcome:?}")
    };
    assert!(
        open_arm(&store).is_none(),
        "a rejected request must not write an arm"
    );
}

#[test]
fn a_delivery_identity_with_unvalidated_bytes_is_rejected() {
    let store = store();
    let mut req = request(None, "aaa");
    req.delivery = Some(DeliveryId {
        scope: DeliveryScope::Host { host: host() },
        source: "github.webhook\n".into(),
        event_id: "delivery-1".into(),
    });
    let outcome = arm_review(&store, &config(), &req, NOW).unwrap();
    assert!(
        matches!(outcome, ArmOutcome::Rejected { .. }),
        "control bytes in the delivery identity must be rejected: {outcome:?}"
    );
    assert!(open_arm(&store).is_none());
}

#[test]
fn a_request_with_unvalidated_branch_or_author_bytes_is_rejected() {
    // The same bare-string guard the delivery identity gets applies to
    // every string the request persists — the arm row's author, and the
    // branch evidence adopt_change writes into change_bindings.
    for (author, source_branch, target_branch) in [
        (
            Some("human-author".to_string()),
            Some("contrib/evil\nbranch".to_string()),
            Some("main".to_string()),
        ),
        (
            Some("human-author".to_string()),
            Some("contrib/ok".to_string()),
            Some("main\u{0}".to_string()),
        ),
        (
            Some("bad\u{7}author".to_string()),
            Some("contrib/ok".to_string()),
            Some("main".to_string()),
        ),
    ] {
        let store = store();
        let mut req = request(None, "aaa");
        req.author = author;
        req.source_branch = source_branch;
        req.target_branch = target_branch;
        let outcome = arm_review(&store, &config(), &req, NOW).unwrap();
        let ArmOutcome::Rejected { reason } = outcome else {
            panic!("unvalidated bytes in bare-string evidence must be rejected: {outcome:?}")
        };
        // The refusal names the field kind only — it never echoes the
        // offending bytes (a control byte must not ride the reason back).
        assert!(
            !reason.chars().any(char::is_control),
            "the refusal reason must not echo offending bytes: {reason:?}"
        );
        assert!(
            open_arm(&store).is_none(),
            "a rejected request must not write an arm"
        );
    }
}

#[test]
fn a_delivery_reused_under_different_content_is_rejected() {
    let store = store();
    let mut req = request(None, "aaa");
    req.delivery = Some(DeliveryId {
        scope: DeliveryScope::Host { host: host() },
        source: "github.webhook".into(),
        event_id: "delivery-1".into(),
    });
    arm_review(&store, &config(), &req, NOW).unwrap();
    let arm_id = open_arm(&store).unwrap().arm_id;

    // Identical content under the recorded delivery is a replay.
    let outcome = arm_review(&store, &config(), &req, NOW + 1).unwrap();
    assert!(matches!(outcome, ArmOutcome::Duplicate { .. }));

    // Different content under the same delivery identity is a producer
    // conflict — refused, never folded into the recorded arm.
    let mut conflicting = req.clone();
    conflicting.event_head = rev("bbb");
    let outcome = arm_review(&store, &config(), &conflicting, NOW + 2).unwrap();
    let ArmOutcome::Rejected { reason } = outcome else {
        panic!("conflicting delivery content must be rejected: {outcome:?}")
    };
    assert!(
        reason.contains("delivery"),
        "the refusal must name the delivery conflict: {reason}"
    );
    let arm = open_arm(&store).unwrap();
    assert_eq!(arm.arm_id, arm_id);
    assert_eq!(
        arm.event_head,
        rev("aaa"),
        "the conflicting emit must not rewrite the arm"
    );
}

// --- A scoped pass services only the scoped Work's arms -------------------

#[test]
fn a_scoped_service_pass_leaves_foreign_and_unbound_arms_alone() {
    let store = store();
    let (work1, exec1) = submit(&store, "scope-1");
    let (work2, exec2) = submit(&store, "scope-2");
    bind_change_for(&store, &work1, "cr-1");
    bind_change_for(&store, &work2, "cr-2");
    for (exec, inv) in [(&exec1, "coding-1"), (&exec2, "coding-2")] {
        set_execution_state(
            &store,
            exec,
            ExecutionState::Queued,
            ExecutionState::Running,
        );
        insert_invocation(
            &store,
            exec,
            inv,
            InvocationRole::Coding,
            InvocationState::Running,
        );
    }
    let mut req2 = request(None, "ccc");
    req2.change.change_request = ChangeRequestId::trusted("cr-2");
    arm_review(&store, &config(), &request(None, "aaa"), NOW).unwrap();
    arm_review(&store, &config(), &req2, NOW).unwrap();
    service(&store, NOW + DEBOUNCE as i64);
    for change_request in ["cr-1", "cr-2"] {
        let arm = arm_for(&store, change_request).unwrap();
        assert_eq!(arm.state, ArmState::Deferred, "{change_request}");
    }
    // An unbound arm past its quiet window: due for an unscoped pass,
    // but no bound Work can scope it.
    let mut req3 = request(Some("work/w-foreign"), "ddd");
    req3.change.change_request = ChangeRequestId::trusted("cr-3");
    arm_review(&store, &config(), &req3, NOW).unwrap();

    // Both bound producers settle — under an unscoped pass both arms
    // would release now.
    for (exec, inv) in [(&exec1, "coding-1"), (&exec2, "coding-2")] {
        set_execution_state(
            &store,
            exec,
            ExecutionState::Running,
            ExecutionState::Waiting,
        );
        settle_invocation(&store, exec, inv);
    }

    let report = service_scoped(&store, &work1, NOW + DEBOUNCE as i64 + 10);
    assert_eq!(
        report.scanned, 1,
        "only the scoped Work's arm evaluates: {report:?}"
    );
    assert_eq!(arm_latest(&store, "cr-1").unwrap().state, ArmState::Armed);
    assert_eq!(
        arm_for(&store, "cr-2").unwrap().state,
        ArmState::Deferred,
        "a foreign arm waits for an unscoped pass"
    );
    assert_eq!(
        arm_for(&store, "cr-3").unwrap().state,
        ArmState::Pending,
        "an unbound arm waits for an unscoped pass"
    );
}

// --- An evaluation failure is contained to its arm ------------------------

#[test]
fn an_evaluation_failure_rolls_back_only_that_arms_attempt() {
    let store = store();
    let (work1, exec1) = submit(&store, "eval-err-1");
    let (work2, exec2) = submit(&store, "eval-err-2");
    bind_change_for(&store, &work1, "cr-1");
    bind_change_for(&store, &work2, "cr-2");
    for (exec, inv) in [(&exec1, "coding-1"), (&exec2, "coding-2")] {
        set_execution_state(
            &store,
            exec,
            ExecutionState::Queued,
            ExecutionState::Running,
        );
        insert_invocation(
            &store,
            exec,
            inv,
            InvocationRole::Coding,
            InvocationState::Running,
        );
    }
    let mut req2 = request(None, "ccc");
    req2.change.change_request = ChangeRequestId::trusted("cr-2");
    arm_review(&store, &config(), &request(None, "aaa"), NOW).unwrap();
    arm_review(&store, &config(), &req2, NOW).unwrap();
    service(&store, NOW + DEBOUNCE as i64);
    let arm1 = arm_for(&store, "cr-1").unwrap();
    assert_eq!(arm1.state, ArmState::Deferred);
    let seq_before = arm1.recorded_seq;

    // The first bound producer fails with its writer settled — the
    // arm would dispatch a review successor — but the Work's spec
    // pointer is corrupt, so the evaluation errors mid-attempt. The
    // second producer settles cleanly and its arm still releases.
    set_execution_state(
        &store,
        &exec1,
        ExecutionState::Running,
        ExecutionState::Failed,
    );
    settle_invocation(&store, &exec1, "coding-1");
    set_execution_state(
        &store,
        &exec2,
        ExecutionState::Running,
        ExecutionState::Waiting,
    );
    settle_invocation(&store, &exec2, "coding-2");
    store
        .transact(|tx| {
            let mut work = tx.work(&work1)?.unwrap();
            let expected = work.version;
            work.spec = 99;
            tx.apply(&Effect::UpdateWork { work, expected })
        })
        .unwrap();

    // The ingest still commits — the contained failure never rolls
    // back the recorded observation — and the other arm's evaluation
    // still lands.
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work2.clone()),
            subject_execution_id: Some(exec2.clone()),
            fact: ObservationFact::ChangeHead {
                change: ChangeRequestRef {
                    repository: repo(),
                    change_request: ChangeRequestId::trusted("cr-2"),
                    display_number: Some(2),
                },
                head: rev("ddd"),
            },
            observed_unix_seconds: NOW + 100,
        },
        NOW + 100,
    )
    .unwrap();

    let arm1 = arm_for(&store, "cr-1").unwrap();
    assert_eq!(
        arm1.state,
        ArmState::Deferred,
        "the failed attempt must not rewrite the arm"
    );
    assert_eq!(
        arm1.recorded_seq, seq_before,
        "the reverted attempt must not re-stamp the arm"
    );
    let ds = decisions(&store, &arm1.arm_id);
    let eval_error = ds
        .iter()
        .find(|d| d.reason.as_deref() == Some("eval_error"))
        .expect("the contained failure must record an eval_error decision");
    assert_eq!(eval_error.decision, "deferred");
    assert_eq!(
        arm_latest(&store, "cr-2").unwrap().state,
        ArmState::Armed,
        "the sibling arm's evaluation still commits"
    );
}

/// #910: after cancellation, the only way back is explicit operator
/// recovery — a new Work via `adopt`, which re-binds the change. The
/// old armed arm stays ledger history but neither covers nor charges
/// the D7 bound, and the new Work receives its own review vehicle.
#[test]
fn an_explicit_adopt_recovers_a_cancelled_work_and_reopens_review_arming() {
    let store = store();
    let head = hex40('a');
    let (w1, e1, _seq1) = adopt(&store, "adopt-recover-1", &head);
    let mut cfg = config();
    cfg.policy.max_review_arms_per_change = 1;

    arm_review(&store, &cfg, &request(Some("contrib/feature"), &head), NOW).unwrap();
    service_with(&store, &cfg, NOW + DEBOUNCE as i64);
    let arm1 = arm_latest(&store, "cr-1").expect("the first arm exists");
    assert_eq!(arm1.state, ArmState::Armed, "{arm1:?}");
    assert_eq!(arm1.bound_work_id.as_ref(), Some(&w1));

    // Park the reviewed Execution paused (the observed production shape)
    // so the operator cancel lands it terminal and frees its slot.
    store
        .transact(|tx| {
            let mut execution = tx.execution(&e1)?.unwrap();
            let from = execution.state.clone();
            execution.state = ExecutionState::Paused;
            execution.pause_reason = Some("operator hold".into());
            execution.paused_since_unix_seconds = Some(NOW + 350);
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: from,
            })
        })
        .unwrap();

    let decision = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "cancel-recover-1".into(),
            body: CommandBody::Cancel {
                work_id: w1.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW + 400,
    )
    .unwrap();
    assert!(
        matches!(decision, CommandDecision::Accepted { .. }),
        "cancel commits: {decision:?}"
    );
    let cancelled = store.transact(|tx| tx.work(&w1)).unwrap().unwrap();
    assert_eq!(cancelled.version, 2);
    assert_eq!(
        cancelled.terminal_intent,
        Some(WorkTerminalIntent::Cancelled)
    );
    assert_eq!(
        store
            .transact(|tx| tx.execution(&e1))
            .unwrap()
            .unwrap()
            .state,
        ExecutionState::Cancelled
    );

    // An automatic event after cancel writes no new arm row or decision,
    // but still records the moved head observation so recovery can name it.
    let moved_head = hex40('b');
    let arms_before = arms_for_change(&store).len();
    let decisions_before = decisions(&store, &arm1.arm_id).len();
    let outcome = arm_review(
        &store,
        &cfg,
        &request(Some("contrib/feature"), &moved_head),
        NOW + 500,
    )
    .unwrap();
    assert!(
        matches!(&outcome, ArmOutcome::Skipped { reason, .. } if reason == "work_cancelled"),
        "cancelled Work suppresses the event: {outcome:?}"
    );
    assert_eq!(arms_for_change(&store).len(), arms_before);
    assert_eq!(decisions(&store, &arm1.arm_id).len(), decisions_before);

    // Explicit recovery: adopt the same open change at its currently
    // observed head into a new Work. The old cancelled Work stays
    // terminal and keeps its single Execution.
    let (w2, e2, _seq2) = adopt(&store, "adopt-recover-2", &moved_head);
    assert_ne!(w2, w1);
    assert_eq!(bound_row(&store).work_id, w2);
    assert_eq!(
        store
            .transact(|tx| tx.executions_for_work(&w1))
            .unwrap()
            .len(),
        1,
        "the cancelled Work mints no successor"
    );

    let outcome = arm_review(
        &store,
        &cfg,
        &request(Some("contrib/feature"), &moved_head),
        NOW + 600,
    )
    .unwrap();
    assert!(
        matches!(
            outcome,
            ArmOutcome::Recorded { .. } | ArmOutcome::Armed { .. }
        ),
        "the recovered Work's arm records/arms: {outcome:?}"
    );
    service_with(&store, &cfg, NOW + 600 + DEBOUNCE as i64);
    let arm2 = arm_latest(&store, "cr-1").expect("the recovered arm exists");
    assert_ne!(arm2.arm_id, arm1.arm_id);
    assert_eq!(
        arm2.state,
        ArmState::Armed,
        "the old cancelled Work's armed row does not saturate the D7 bound: {arm2:?}"
    );
    assert_eq!(arm2.bound_work_id.as_ref(), Some(&w2));
    assert_eq!(arm2.bound_execution_id.as_ref(), Some(&e2));
    assert_eq!(
        store
            .transact(|tx| tx.executions_for_work(&w2))
            .unwrap()
            .len(),
        1,
        "the recovered Work reviews on its own admitted vehicle"
    );
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.role == InvocationRole::Review && r.work_id == w2 && r.execution_id == e2),
        "the recovered Work mints its own Review request"
    );
}

/// Finding (coverage.rs:292/314): a dropped
/// `automatic_time_exhausted` arm bound to the operator-cancelled Work
/// must not keep the unchanged head declined after explicit recovery
/// re-binds the change to a new Work via `adopt`; the scan un-declines
/// and re-arms it.
#[test]
fn explicit_adopt_un_declines_a_ceiling_drop_bound_to_the_cancelled_work() {
    let store = store();
    let head = hex40('d');
    let (w1, e1, _seq1) = adopt(&store, "adopt-decline-1", &head);
    let limit = config().policy.automatic_time_limit_seconds;
    store
        .transact(|tx| {
            let mut usage = tx.work_usage(&w1)?.unwrap_or_else(|| WorkUsage::new(&w1));
            usage.first_dispatch_unix_seconds = Some(NOW - limit as i64 - 3600);
            tx.apply(&Effect::UpdateWorkUsage { usage })
        })
        .unwrap();
    set_execution_state(&store, &e1, ExecutionState::Queued, ExecutionState::Failed);
    arm_review(
        &store,
        &config(),
        &request(Some("contrib/feature"), &head),
        NOW,
    )
    .unwrap();
    service(&store, NOW + DEBOUNCE as i64 + 1);
    let dropped = arm_latest(&store, "cr-1").expect("the dropped arm exists");
    assert_eq!(dropped.state, ArmState::Dropped, "{dropped:?}");
    assert_eq!(
        dropped.closed_reason.as_deref(),
        Some("automatic_time_exhausted")
    );
    assert_eq!(dropped.bound_work_id.as_ref(), Some(&w1));

    let decision = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "cancel-decline-1".into(),
            body: CommandBody::Cancel {
                work_id: w1.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW + DEBOUNCE as i64 + 2,
    )
    .unwrap();
    assert!(
        matches!(decision, CommandDecision::Accepted { .. }),
        "cancel commits: {decision:?}"
    );
    assert_eq!(
        store
            .transact(|tx| tx.work(&w1))
            .unwrap()
            .unwrap()
            .terminal_intent,
        Some(WorkTerminalIntent::Cancelled)
    );

    let scan_at = |at: i64| {
        store
            .transact(|tx| {
                scan_repository_coverage(
                    tx,
                    &config(),
                    &repo(),
                    &[ObservedPull {
                        change: change(),
                        head: rev(&head),
                    }],
                    &ScanBounds {
                        max_repositories_per_tick: 4,
                        max_pulls_per_repository: 16,
                    },
                    at,
                    None,
                    &mut || at,
                )
            })
            .unwrap()
    };
    let report = scan_at(NOW + DEBOUNCE as i64 + 10);
    assert_eq!(
        report.armed, 0,
        "the cancelled Work keeps the unchanged head declined: {report:?}"
    );

    let (w2, _e2, _seq2) = adopt(&store, "adopt-decline-2", &head);
    assert_ne!(w2, w1);
    let report = scan_at(NOW + DEBOUNCE as i64 + 20);
    assert_eq!(
        report.armed, 1,
        "explicit recovery un-declines the head: {report:?}"
    );
    let rows = store.transact(|tx| tx.review_coverage(&repo())).unwrap();
    let row = rows
        .iter()
        .find(|r| r.change == change())
        .expect("the coverage row recorded");
    assert_eq!(row.class, CoverageClass::Failed, "{row:?}");
    assert!(row.decision.starts_with("rearm:"), "{row:?}");
    let recovered = arm_latest(&store, "cr-1").expect("the re-armed row exists");
    assert_ne!(recovered.arm_id, dropped.arm_id);
}

/// #910 migration: a v44 store has no `works.terminal_intent` column.
/// Opening it adds the column and backfills `cancelled` for a Work that
/// already carries durable cancellation evidence, so a later-created
/// Execution can never infer that Work back to live.
#[test]
fn a_v44_store_backfills_terminal_intent_for_a_cancelled_work() {
    let dir = std::env::temp_dir().join(format!("workloop-terminal-intent-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("workloop.db");
    let work;
    {
        let store = SqliteStore::open(&db, 1).unwrap();
        let (w, _e) = submit(&store, "mig-910");
        work = w;
        let decision = handle_command(
            &store,
            &config(),
            &CommandRequest {
                actor: Actor {
                    kind: ActorKind::Human,
                    external_id: "operator".into(),
                },
                origin: Origin("cli".into()),
                idempotency_key: "mig-cancel".into(),
                body: CommandBody::Cancel {
                    work_id: work.clone(),
                    expected_work_version: 1,
                    execution_id: None,
                },
            },
            NOW + 10,
        )
        .unwrap();
        assert!(matches!(decision, CommandDecision::Accepted { .. }));
    }
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "ALTER TABLE works DROP COLUMN terminal_intent; \
             ALTER TABLE works DROP COLUMN terminal_intent_seq; \
             PRAGMA user_version=44;",
        )
        .unwrap();
    }
    let store = SqliteStore::open(&db, 1).unwrap();
    let migrated = store
        .transact(|tx| tx.work(&work))
        .unwrap()
        .expect("the cancelled Work survives migration");
    assert_eq!(migrated.version, 2);
    assert_eq!(
        migrated.terminal_intent,
        Some(WorkTerminalIntent::Cancelled),
        "the v45 backfill recovers durable cancellation evidence"
    );
    assert!(
        migrated.terminal_intent_seq.is_some(),
        "the v46 backfill pins the migrated cancellation boundary"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// --- Schema v21 migration -------------------------------------------------

/// Finding (sqlite.rs:1740): a v44 store whose Work was mid-cancel
/// (`stopping` with desired `cancel`) backfills the durable Work
/// terminal intent on upgrade, not only an already-settled cancelled
/// Execution.
#[test]
fn a_v44_store_backfills_terminal_intent_for_an_in_flight_cancel() {
    let dir = std::env::temp_dir().join(format!(
        "workloop-terminal-intent-stop-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("workloop.db");
    let work;
    {
        let store = SqliteStore::open(&db, 1).unwrap();
        let (w, e) = submit(&store, "mig-stop");
        work = w;
        store
            .transact(|tx| {
                assert!(workloop_core::work::admit_queued(tx, &config(), &e, NOW)?.is_some());
                Ok(())
            })
            .unwrap();
        let decision = handle_command(
            &store,
            &config(),
            &CommandRequest {
                actor: Actor {
                    kind: ActorKind::Human,
                    external_id: "operator".into(),
                },
                origin: Origin("cli".into()),
                idempotency_key: "mig1".into(),
                body: CommandBody::Cancel {
                    work_id: work.clone(),
                    expected_work_version: 1,
                    execution_id: None,
                },
            },
            NOW + 10,
        )
        .unwrap();
        assert!(matches!(decision, CommandDecision::Accepted { .. }));
        let execution = store.transact(|tx| tx.execution(&e)).unwrap().unwrap();
        assert_eq!(execution.state, ExecutionState::Stopping);
        assert_eq!(execution.desired_action, Some(DesiredAction::Cancel));
    }
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "ALTER TABLE works DROP COLUMN terminal_intent; \
             ALTER TABLE works DROP COLUMN terminal_intent_seq; \
             PRAGMA user_version=44;",
        )
        .unwrap();
    }
    let store = SqliteStore::open(&db, 1).unwrap();
    let migrated = store
        .transact(|tx| tx.work(&work))
        .unwrap()
        .expect("the in-flight cancel Work survives migration");
    assert_eq!(migrated.version, 2);
    assert_eq!(
        migrated.terminal_intent,
        Some(WorkTerminalIntent::Cancelled),
        "the v45 backfill recognizes an in-flight cancel stop"
    );
    assert!(
        migrated.terminal_intent_seq.is_some(),
        "the v46 backfill pins the in-flight cancel boundary"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// #910 migration: a v45 store has `terminal_intent` but no
/// `terminal_intent_seq`; opening it adds the column and backfills a
/// durable boundary so historical arm drops retire without pinning the
/// Work's earlier accepted commands.
#[test]
fn a_v45_store_backfills_terminal_intent_seq() {
    let dir = std::env::temp_dir().join(format!(
        "workloop-terminal-intent-seq-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("workloop.db");
    let work;
    {
        let store = SqliteStore::open(&db, 1).unwrap();
        let (w, _e) = submit(&store, "mig-seq");
        work = w;
        let decision = handle_command(
            &store,
            &config(),
            &CommandRequest {
                actor: Actor {
                    kind: ActorKind::Human,
                    external_id: "operator".into(),
                },
                origin: Origin("cli".into()),
                idempotency_key: "mig-seq-cancel".into(),
                body: CommandBody::Cancel {
                    work_id: work.clone(),
                    expected_work_version: 1,
                    execution_id: None,
                },
            },
            NOW + 10,
        )
        .unwrap();
        assert!(matches!(decision, CommandDecision::Accepted { .. }));
        let stored = store.transact(|tx| tx.work(&work)).unwrap().unwrap();
        assert!(stored.terminal_intent_seq.is_some());
    }
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "ALTER TABLE works DROP COLUMN terminal_intent_seq; \
             PRAGMA user_version=45;",
        )
        .unwrap();
    }
    let store = SqliteStore::open(&db, 1).unwrap();
    let migrated = store
        .transact(|tx| tx.work(&work))
        .unwrap()
        .expect("the cancelled Work survives migration");
    assert_eq!(migrated.version, 2);
    assert_eq!(
        migrated.terminal_intent,
        Some(WorkTerminalIntent::Cancelled),
        "the v45 terminal intent survives the v46 upgrade"
    );
    assert!(
        migrated.terminal_intent_seq.is_some_and(|seq| seq > 0),
        "the v46 backfill pins a durable cancellation boundary"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A v20 store — `works` without `provenance`, no arm ledger — migrates
/// forward: the existing row decodes to `lane` provenance and the new
/// tables serve the arm surface.
#[test]
fn a_v20_store_migrates_the_arm_ledger() {
    let dir = std::env::temp_dir().join(format!("workloop-arming-mig-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("workloop.db");
    let (work, _) = {
        let store = SqliteStore::open(&db, 1).unwrap();
        submit(&store, "m")
    };
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "DROP TABLE change_bindings; DROP TABLE review_arms; \
             DROP TABLE review_arm_decisions; \
             DROP TABLE review_coverage; \
             DROP TABLE review_repository_service; \
             ALTER TABLE works DROP COLUMN provenance; \
             PRAGMA user_version=20;",
        )
        .unwrap();
    }
    let store = SqliteStore::open(&db, 1).unwrap();
    let migrated = store
        .transact(|tx| tx.work(&work))
        .unwrap()
        .expect("the v20 work row survives migration");
    assert_eq!(migrated.provenance, WorkProvenance::Lane);
    bind_change(&store, &work);
    assert!(
        store
            .transact(|tx| tx.change_binding(&repo(), change().change_request.as_str()))
            .unwrap()
            .is_some(),
        "the migrated schema must serve the binding surface"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A v21 store — the ingest-slice arm ledger (#310's split host/repository
/// identity, bare-string heads, JSON author) — upgrades to the gate shape:
/// the rows carry over re-encoded through the codec's helpers and the
/// per-event `review_arm_events` log retires (delivery dedup lives on the
/// arm row's `delivery` column).
#[test]
fn a_v21_store_carries_its_arms_into_the_gate_shape() {
    let dir = std::env::temp_dir().join(format!("workloop-arming-v21-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("workloop.db");
    {
        let _store = SqliteStore::open(&db, 1).unwrap();
    }
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "DROP TABLE review_arms; DROP TABLE change_bindings; \
             DROP TABLE review_arm_decisions; \
             DROP TABLE review_coverage; \
             DROP TABLE review_repository_service; \
             CREATE TABLE review_arms ( \
                 arm_id TEXT PRIMARY KEY, \
                 host TEXT NOT NULL, \
                 repository TEXT NOT NULL, \
                 change_request TEXT NOT NULL, \
                 display_number INTEGER, \
                 event_head TEXT NOT NULL, \
                 resolved_head TEXT, \
                 source TEXT NOT NULL, \
                 author TEXT, \
                 delivery TEXT, \
                 state TEXT NOT NULL, \
                 hold_reason TEXT, \
                 state_reason TEXT, \
                 revisit_count INTEGER NOT NULL DEFAULT 0, \
                 revisit_due_unix_seconds INTEGER, \
                 emitted_at INTEGER NOT NULL, \
                 last_event_unix_seconds INTEGER NOT NULL, \
                 recorded_seq INTEGER NOT NULL, \
                 armed_seq INTEGER); \
             CREATE TABLE review_arm_events ( \
                 recorded_seq INTEGER PRIMARY KEY, \
                 arm_id TEXT, host TEXT NOT NULL, repository TEXT NOT NULL, \
                 change_request TEXT NOT NULL, event_head TEXT NOT NULL, \
                 source TEXT NOT NULL, action TEXT, author TEXT, \
                 emitted_at INTEGER NOT NULL, decision TEXT NOT NULL, \
                 reason TEXT, delivery_scope TEXT, delivery_host TEXT, \
                 delivery_source TEXT, delivery_event_id TEXT); \
             INSERT INTO review_arms (arm_id, host, repository, change_request, \
                 display_number, event_head, resolved_head, source, author, \
                 delivery, state, hold_reason, state_reason, revisit_count, \
                 revisit_due_unix_seconds, emitted_at, last_event_unix_seconds, \
                 recorded_seq, armed_seq) \
             VALUES ('arm-v21-deferred', 'test-host', 'local-repo', 'cr-1', 1, \
                 'aaa', NULL, 'webhook', '{\"host\":\"test-host\",\"actor\":\"alice\"}', \
                 NULL, 'deferred', 'producer_live', 'still live', 2, 1700003600, \
                 1700000000, 1700000050, 42, NULL), \
                ('arm-v21-armed', 'test-host', 'local-repo', 'cr-2', NULL, \
                 'ccc', 'bbb', 'lane_emit', NULL, NULL, 'armed', NULL, \
                 'dispatch recorded', 0, NULL, 1700000001, 1700000100, 43, 99); \
             INSERT INTO review_arm_events (recorded_seq, arm_id, host, \
                 repository, change_request, event_head, source, emitted_at, \
                 decision) \
             VALUES (1, 'arm-v21-deferred', 'test-host', 'local-repo', 'cr-1', \
                 'aaa', 'webhook', 1700000000, 'recorded'); \
             PRAGMA user_version=21;",
        )
        .unwrap();
    }
    let store = SqliteStore::open(&db, 1).unwrap();
    let version: i64 = {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap()
    };
    assert_eq!(version, 47, "the v21 upgrade lands on the current format");
    let deferred = store
        .transact(|tx| tx.open_arm(&repo(), "cr-1"))
        .unwrap()
        .expect("the v21 deferred arm carries over");
    assert_eq!(deferred.arm_id, "arm-v21-deferred");
    assert_eq!(deferred.event_head, rev("aaa"));
    assert_eq!(deferred.state, ArmState::Deferred);
    assert_eq!(deferred.hold_reason, Some(ArmHold::ProducerLive));
    assert_eq!(deferred.author.as_deref(), Some("alice"));
    assert_eq!(deferred.emitted_at_unix_seconds, Some(1_700_000_000));
    assert_eq!(deferred.last_head_update_unix_seconds, 1_700_000_050);
    assert_eq!(deferred.next_revisit_unix_seconds, Some(1_700_003_600));
    assert_eq!(deferred.revisit_count, 2);
    assert_eq!(deferred.closed_reason.as_deref(), Some("still live"));
    assert_eq!(deferred.recorded_seq, 42);
    let armed = store
        .transact(|tx| tx.arms_for_change(&repo(), "cr-2"))
        .unwrap()
        .into_iter()
        .next()
        .expect("the v21 armed arm carries over");
    assert_eq!(armed.state, ArmState::Armed);
    assert_eq!(armed.resolved_head, Some(rev("bbb")));
    assert_eq!(armed.armed_seq, Some(99));
    assert_eq!(armed.author, None);
    let events_gone: bool = {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master \
             WHERE type='table' AND name='review_arm_events')",
            [],
            |r| r.get(0),
        )
        .unwrap()
    };
    assert!(!events_gone, "the ingest-side event log retires at v25");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A v25 or v26 store — `review_coverage.class` checked against the
/// five original classes — migrates forward: the widened constraint
/// admits `declined` (#694) and the existing rows carry over.
#[test]
fn a_pre_v27_store_widens_the_coverage_class_check() {
    for stamp in [25i64, 26] {
        let dir =
            std::env::temp_dir().join(format!("workloop-arming-v{stamp}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("workloop.db");
        {
            let _store = SqliteStore::open(&db, 1).unwrap();
        }
        {
            let conn = rusqlite::Connection::open(&db).unwrap();
            conn.execute_batch(&format!(
                "DROP TABLE review_coverage; \
                 CREATE TABLE review_coverage ( \
                     repository TEXT NOT NULL, \
                     change_request TEXT NOT NULL, \
                     \"change\" TEXT NOT NULL, \
                     head TEXT NOT NULL, \
                     class TEXT NOT NULL CHECK (class IN \
                         ('covered', 'never_run', 'in_flight', 'failed', 'incomplete')), \
                     decision TEXT NOT NULL, \
                     work_id TEXT, \
                     arm_id TEXT, \
                     observed_unix_seconds INTEGER NOT NULL, \
                     recorded_seq INTEGER NOT NULL, \
                     PRIMARY KEY (repository, change_request, head)); \
                 INSERT INTO review_coverage (repository, change_request, \
                     \"change\", head, class, decision, work_id, arm_id, \
                     observed_unix_seconds, recorded_seq) \
                 VALUES ('test-host/local-repo', \
                     'cr-1', '{{\"repository\":{{\"host\":\"test-host\",\"repository\":\"local-repo\"}},\"change_request\":\"cr-1\",\"display_number\":1}}', \
                     'aaa', \
                     'failed', 'rearm:arm-1', NULL, 'arm-1', 1700000000, 7); \
                 PRAGMA user_version={stamp};",
            ))
            .unwrap();
        }
        let store = SqliteStore::open(&db, 1).unwrap();
        let version: i64 = {
            let conn = rusqlite::Connection::open(&db).unwrap();
            conn.query_row("PRAGMA user_version", [], |r| r.get(0))
                .unwrap()
        };
        assert_eq!(
            version, 47,
            "the v{stamp} upgrade lands on the current format"
        );
        let rows = store.transact(|tx| tx.review_coverage(&repo())).unwrap();
        assert_eq!(rows.len(), 1, "the v{stamp} coverage row carries over");
        assert_eq!(rows[0].class, CoverageClass::Failed);
        assert_eq!(rows[0].decision, "rearm:arm-1");
        assert_eq!(rows[0].recorded_seq, 7);
        // The widened constraint admits `declined`.
        {
            let conn = rusqlite::Connection::open(&db).unwrap();
            conn.execute(
                "INSERT INTO review_coverage (repository, change_request, \
                 \"change\", head, class, decision, work_id, arm_id, \
                 observed_unix_seconds, recorded_seq) \
                 VALUES ('test-host/local-repo', \
                     'cr-1', '{\"repository\":{\"host\":\"test-host\",\"repository\":\"local-repo\"},\"change_request\":\"cr-1\",\"display_number\":1}', \
                     'bbb', \
                     'declined', 'declined:arm-1', NULL, 'arm-1', 1700000001, 8)",
                [],
            )
            .unwrap();
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A v32 store — `change_bindings` carrying the two-tag provenance
/// CHECK — migrates forward: the table is reshaped for the
/// `cli_adopted` tag (#599), its rows carry over, and the widened
/// constraint admits the new tag.
#[test]
fn a_v32_store_widens_the_binding_provenance_check() {
    let dir = std::env::temp_dir().join(format!("workloop-arming-v32-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("workloop.db");
    let (work, _) = {
        let store = SqliteStore::open(&db, 1).unwrap();
        let (work, execution) = submit(&store, "m");
        bind_change(&store, &work);
        (work, execution)
    };
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        // Rebuild the table in its pre-v33 shape — the two-tag CHECK —
        // carrying the lane row, then stamp the file v32.
        conn.execute_batch(
            "ALTER TABLE change_bindings RENAME TO change_bindings_cur; \
             DROP INDEX change_bindings_work; \
             CREATE TABLE change_bindings ( \
                 repository TEXT NOT NULL, \
                 change_request TEXT NOT NULL, \
                 work_id TEXT NOT NULL REFERENCES works(id), \
                 target_branch TEXT, \
                 base TEXT, \
                 target_revision TEXT, \
                 provenance TEXT NOT NULL \
                     CHECK (provenance IN ('lane','adopted')), \
                 recorded_seq INTEGER NOT NULL, \
                 PRIMARY KEY (repository, change_request)); \
             CREATE INDEX change_bindings_work ON change_bindings (work_id); \
             INSERT INTO change_bindings (repository, change_request, work_id, \
                 target_branch, base, target_revision, provenance, recorded_seq) \
             SELECT repository, change_request, work_id, target_branch, base, \
                 target_revision, provenance, recorded_seq \
             FROM change_bindings_cur; \
             DROP TABLE change_bindings_cur; \
             PRAGMA user_version=32;",
        )
        .unwrap();
    }
    let store = SqliteStore::open(&db, 1).unwrap();
    let version: i64 = {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap()
    };
    assert_eq!(version, 47, "the v32 upgrade lands on the current format");
    let migrated = store
        .transact(|tx| tx.change_binding(&repo(), change().change_request.as_str()))
        .unwrap()
        .expect("the v32 binding row survives the reshape");
    assert_eq!(migrated.work_id, work);
    assert_eq!(migrated.provenance, BindingProvenance::Lane);
    // The widened constraint admits the CLI-adopt tag.
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertChangeBinding {
                binding: workloop_core::arm::ChangeBinding {
                    repository: repo(),
                    change_request: change().change_request.as_str().to_string(),
                    work_id: work.clone(),
                    target_branch: Some("main".into()),
                    base: None,
                    target_revision: None,
                    provenance: BindingProvenance::CliAdopted,
                    recorded_seq: seq,
                },
                expected_seq: migrated.recorded_seq,
            })
        })
        .unwrap();
    let rebound = store
        .transact(|tx| tx.change_binding(&repo(), change().change_request.as_str()))
        .unwrap()
        .expect("the upserted binding reads back");
    assert_eq!(rebound.provenance, BindingProvenance::CliAdopted);
    let _ = std::fs::remove_dir_all(&dir);
}

// --- Supersession moves the delivery-dedup identity to the newer event ----
//
// INV-001: the open arm's recorded content after supersession is the
// newer event's, so its delivery identity replaces the superseded one —
// a faithful at-least-once retry of the superseded delivery is `stale`
// evidence for its own revision, never a "delivery identity reused"
// conflict, and a retry of the superseding delivery dedups.

#[test]
fn a_superseding_event_moves_delivery_dedup_to_the_newer_delivery() {
    let store = store();
    let delivery = |event_id: &str| DeliveryId {
        scope: DeliveryScope::Host { host: host() },
        source: "github.webhook".into(),
        event_id: event_id.into(),
    };
    let mut first = request(None, "aaa");
    first.delivery = Some(delivery("d1"));
    arm_review(&store, &config(), &first, NOW).unwrap();

    let mut newer = request(None, "bbb");
    newer.delivery = Some(delivery("d2"));
    newer.emitted_at_unix_seconds = Some(NOW + 10);
    let outcome = arm_review(&store, &config(), &newer, NOW + 10).unwrap();
    assert!(matches!(outcome, ArmOutcome::Recorded { .. }));
    let arm = open_arm(&store).unwrap();
    assert_eq!(arm.event_head, rev("bbb"));
    assert_eq!(
        arm.delivery,
        Some(delivery("d2")),
        "the superseding delivery becomes the recorded one"
    );

    // A faithful retry of the newer delivery dedups against the arm.
    let outcome = arm_review(&store, &config(), &newer, NOW + 20).unwrap();
    assert!(
        matches!(outcome, ArmOutcome::Duplicate { .. }),
        "{outcome:?}"
    );

    // A faithful retry of the superseded delivery — the at-least-once
    // replay the dedup exists for — predates the recorded head update:
    // stale evidence for its own revision, never a false conflict.
    let outcome = arm_review(&store, &config(), &first, NOW + 30).unwrap();
    let ArmOutcome::Stale { arm_id } = outcome else {
        panic!("a replayed superseded delivery must be stale, not a delivery conflict: {outcome:?}")
    };
    assert_eq!(arm_id, arm.arm_id);
    let arm = open_arm(&store).unwrap();
    assert_eq!(arm.event_head, rev("bbb"));
    assert_eq!(arm.delivery, Some(delivery("d2")));
}

// --- An unbound arm drop is acknowledgeable --------------------------------
//
// INV-002: every surfaced Attention must be acknowledgeable. An unbound
// `att:arm:` item carries no Work, so `acknowledge` without a Work
// scope writes the same ack row under the arm's own scope, and the
// derivable-only rule still gates the id.

fn global_attention(store: &SqliteStore) -> Vec<workloop_core::projection::AttentionView> {
    let result = store
        .transact(|tx| workloop_core::projection::attention(tx, None, NOW + 10000))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value: views, .. } = result else {
        panic!("attention query must resolve")
    };
    views
}

fn acknowledge(key: &str, body: CommandBody) -> CommandRequest {
    CommandRequest {
        actor: Actor {
            kind: ActorKind::Human,
            external_id: "operator".into(),
        },
        origin: Origin("cli".into()),
        idempotency_key: key.into(),
        body,
    }
}

#[test]
fn an_unbound_arm_drop_is_acknowledged_without_a_work_scope() {
    let store = store();
    // The wedge the projection covers: an unbound arm drops past the
    // revisit bound and surfaces in the global scan with `work_id: None`.
    let branch = own_work_branch(&store, "w-1");
    arm_review(&store, &config(), &request(Some(&branch), "aaa"), NOW).unwrap();
    service(&store, NOW + DEBOUNCE as i64);
    assert_eq!(
        open_arm(&store).unwrap().hold_reason,
        Some(ArmHold::BindingUnresolvable)
    );
    service(&store, NOW + DEBOUNCE as i64 + REVISIT as i64 + 10);
    let arm = arms_for_change(&store).into_iter().next().unwrap();
    assert_eq!(arm.state, ArmState::Dropped);

    let attention_id = global_attention(&store)
        .iter()
        .find(|v| v.reason == "review_arm_dropped")
        .expect("the unbound drop surfaces")
        .attention_id
        .clone();

    let decision = handle_command(
        &store,
        &config(),
        &acknowledge(
            "ack-unbound",
            CommandBody::Acknowledge {
                work_id: None,
                expected_work_version: None,
                attention_id: attention_id.clone(),
            },
        ),
        NOW + 20000,
    )
    .unwrap();
    assert!(
        matches!(decision, CommandDecision::Accepted { .. }),
        "the unbound ack must be accepted: {decision:?}"
    );
    assert!(
        !global_attention(&store)
            .iter()
            .any(|v| v.attention_id == attention_id),
        "the acknowledged item retires from the global scan"
    );
}

#[test]
fn an_unbound_acknowledgement_still_requires_a_derivable_id() {
    let store = store();
    let decision = handle_command(
        &store,
        &config(),
        &acknowledge(
            "ack-bogus",
            CommandBody::Acknowledge {
                work_id: None,
                expected_work_version: None,
                attention_id: "att:arm:nope:review_arm_dropped:x".into(),
            },
        ),
        NOW,
    )
    .unwrap();
    assert!(
        matches!(decision, CommandDecision::Rejected { .. }),
        "an id the scan does not derive is refused: {decision:?}"
    );

    // A mismatched pair — a Work without its version — is a request
    // error, never an unbound ack.
    let (work, _) = submit(&store, "ack-pair");
    let work = store
        .transact(|tx| tx.work(&work))
        .unwrap()
        .expect("work exists");
    let decision = handle_command(
        &store,
        &config(),
        &acknowledge(
            "ack-half",
            CommandBody::Acknowledge {
                work_id: Some(work.id.clone()),
                expected_work_version: None,
                attention_id: "att:x".into(),
            },
        ),
        NOW,
    )
    .unwrap();
    let CommandDecision::Rejected { reason, .. } = decision else {
        panic!("a half-scoped ack is invalid: {decision:?}")
    };
    assert_eq!(reason, RejectionCode::InvalidRequest);
}

// --- An adopted review-only Work can complete ------------------------------
//
// INV-003: the adopted Work never mints a producing writer or
// write-scoped stage intents, so the writer and `push_ref` /
// `open_change_request` gates cannot apply to it — its completion is
// the review lane's discharge alone: a sealed complete round on the
// bound change's current target.

#[test]
fn an_adopted_work_succeeds_on_its_review_lane_evidence() {
    let store = store();
    let mut req = request(Some("contributor/feature"), "aaa");
    req.base = Some(rev("base-0"));
    req.target_revision = Some(rev("main-tip"));
    arm_review(&store, &config(), &req, NOW).unwrap();
    service(&store, NOW + DEBOUNCE as i64);

    let arm = arms_for_change(&store).into_iter().next().unwrap();
    assert_eq!(arm.state, ArmState::Armed);
    let work_id = arm.bound_work_id.clone().unwrap();
    let work = store.transact(|tx| tx.work(&work_id)).unwrap().unwrap();
    assert_eq!(work.provenance, WorkProvenance::Adopted);
    let execution = store
        .transact(|tx| tx.active_execution(&work_id))
        .unwrap()
        .expect("the adopted Work has a live Execution");
    let request_id = arm
        .armed_request_id
        .clone()
        .expect("the armed review minted a request");

    // The review vehicle resolves: request consumed, Review Invocation
    // done, Execution waiting on evidence.
    store
        .transact(|tx| {
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: request_id.clone(),
            })?;
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("review-1".into()),
                    request_id,
                    execution_id: execution.id.clone(),
                    role: InvocationRole::Review,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })
        })
        .unwrap();
    set_execution_state(
        &store,
        &execution.id,
        ExecutionState::Ready,
        ExecutionState::Waiting,
    );

    // The review delivers: a sealed complete round on the bound
    // change's current target (head + the adopted binding's recorded
    // target-branch revision).
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::Review {
                target: DiffTarget {
                    change: change(),
                    head: rev("aaa"),
                    base: None,
                    target_revision: Some(rev("main-tip")),
                },
                source: "reviewer".into(),
                source_revision: None,
                completeness: Completeness::Complete,
                occurrences: vec![],
            },
            observed_unix_seconds: NOW + 500,
        },
        NOW + 500,
    )
    .unwrap();

    let report = workloop_core::work::sweep(&store, &config(), NOW + 600).unwrap();
    let e = store
        .transact(|tx| tx.execution(&execution.id))
        .unwrap()
        .unwrap();
    assert_eq!(
        e.state,
        ExecutionState::Succeeded,
        "an adopted review-only Work completes on the review lane alone: {e:?} {report:?}"
    );
    assert_eq!(
        e.outcome.as_ref().and_then(|o| o.code.as_deref()),
        Some("succeeded")
    );
}

/// The negative half of INV-003: waiving the writer and stage-effect
/// gates for an adopted Work never waives the review lane itself — a
/// discharged review that sealed no round leaves the adopted Work
/// waiting, not succeeded.
#[test]
fn an_adopted_work_without_a_sealed_round_stays_waiting() {
    let store = store();
    let mut req = request(Some("contributor/feature"), "aaa");
    req.base = Some(rev("base-0"));
    req.target_revision = Some(rev("main-tip"));
    arm_review(&store, &config(), &req, NOW).unwrap();
    service(&store, NOW + DEBOUNCE as i64);

    let arm = arms_for_change(&store).into_iter().next().unwrap();
    let work_id = arm.bound_work_id.clone().unwrap();
    let execution = store
        .transact(|tx| tx.active_execution(&work_id))
        .unwrap()
        .unwrap();
    let request_id = arm.armed_request_id.clone().unwrap();
    store
        .transact(|tx| {
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: request_id.clone(),
            })?;
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("review-1".into()),
                    request_id,
                    execution_id: execution.id.clone(),
                    role: InvocationRole::Review,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })
        })
        .unwrap();
    set_execution_state(
        &store,
        &execution.id,
        ExecutionState::Ready,
        ExecutionState::Waiting,
    );

    let report = workloop_core::work::sweep(&store, &config(), NOW + 600).unwrap();
    let e = store
        .transact(|tx| tx.execution(&execution.id))
        .unwrap()
        .unwrap();
    assert_eq!(
        e.state,
        ExecutionState::Waiting,
        "no sealed round means the review lane is undischarged: {e:?} {report:?}"
    );
}

/// The judgment-driven half of INV-003 on the arm-bound flavor: an
/// all-dismiss release on a complete round covering the bound change's
/// head authorizes no further mint — a recorded `Coding` role has no
/// Done writer whose produce could be owed (the judged head came from
/// outside this lane), and the unarmed `Review` default is already
/// discharged by the judged round. The terminal judgment routes the
/// Execution to the settle lane, which completes the Work on the
/// reviewed head alone — never re-covering it.
#[test]
fn all_dismiss_judgment_release_settles_a_review_arm_work() {
    let store = store();
    let mut req = request(Some("contributor/feature"), "aaa");
    req.base = Some(rev("base-0"));
    req.target_revision = Some(rev("main-tip"));
    arm_review(&store, &config(), &req, NOW).unwrap();
    service(&store, NOW + DEBOUNCE as i64);

    let arm = arms_for_change(&store).into_iter().next().unwrap();
    assert_eq!(arm.state, ArmState::Armed);
    let work_id = arm.bound_work_id.clone().unwrap();
    let work = store.transact(|tx| tx.work(&work_id)).unwrap().unwrap();
    assert_eq!(work.provenance, WorkProvenance::Adopted);
    assert_eq!(
        work.change_binding, None,
        "the arm-bound flavor carries its binding in the ledger"
    );
    let execution = store
        .transact(|tx| tx.active_execution(&work_id))
        .unwrap()
        .expect("the adopted Work has a live Execution");
    let request_id = arm
        .armed_request_id
        .clone()
        .expect("the armed review minted a request");

    // The armed review vehicle resolves: request consumed, Review
    // Invocation done, Execution waiting on evidence.
    store
        .transact(|tx| {
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: request_id.clone(),
            })?;
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("review-1".into()),
                    request_id,
                    execution_id: execution.id.clone(),
                    role: InvocationRole::Review,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })
        })
        .unwrap();
    set_execution_state(
        &store,
        &execution.id,
        ExecutionState::Ready,
        ExecutionState::Waiting,
    );

    // The review delivers a finding on the bound change's current
    // target — the undispositioned-findings gate pauses for judgment.
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::Review {
                target: DiffTarget {
                    change: change(),
                    head: rev("aaa"),
                    base: None,
                    target_revision: Some(rev("main-tip")),
                },
                source: "reviewer".into(),
                source_revision: None,
                completeness: Completeness::Complete,
                occurrences: vec![OccurrenceInput {
                    source_key: "f1".into(),
                    content_digest: None,
                    severity: None,
                    position: None,
                    thread_id: None,
                    summary: None,
                    disposition: None,
                }],
            },
            observed_unix_seconds: NOW + 500,
        },
        NOW + 500,
    )
    .unwrap();
    let e = store
        .transact(|tx| tx.execution(&execution.id))
        .unwrap()
        .unwrap();
    assert_eq!(e.state, ExecutionState::Paused);

    // All-dismiss judgment on the sealed round, then release requeues.
    let version = store
        .transact(|tx| Ok(tx.work(&work_id)?.unwrap().version))
        .unwrap();
    let judge = handle_command(
        &store,
        &config(),
        &acknowledge(
            "jdg-1",
            CommandBody::JudgeFindings {
                work_id: work_id.clone(),
                expected_work_version: version,
                expected_head: rev("aaa"),
                decisions: store
                    .transact(|tx| {
                        let round = tx.latest_round(&work_id)?.expect("sealed round");
                        Ok(tx
                            .occurrences(&round.id)?
                            .into_iter()
                            .map(|o| FindingDecision {
                                occurrence_id: o.id,
                                choice: FindingChoice::Dismiss,
                                rationale: Some("accepted".into()),
                            })
                            .collect::<Vec<_>>())
                    })
                    .unwrap(),
            },
        ),
        NOW + 600,
    )
    .unwrap();
    assert!(
        matches!(judge, CommandDecision::Accepted { .. }),
        "{judge:?}"
    );
    let version = store
        .transact(|tx| Ok(tx.work(&work_id)?.unwrap().version))
        .unwrap();
    let release = handle_command(
        &store,
        &config(),
        &acknowledge(
            "rel-1",
            CommandBody::ReleaseJudgment {
                work_id: work_id.clone(),
                expected_work_version: version,
                expected_head: rev("aaa"),
            },
        ),
        NOW + 700,
    )
    .unwrap();
    assert!(
        matches!(release, CommandDecision::Accepted { .. }),
        "{release:?}"
    );
    let e = store
        .transact(|tx| tx.execution(&execution.id))
        .unwrap()
        .unwrap();
    assert_eq!(e.state, ExecutionState::Queued);

    // Even recorded as `Coding`, admission mints nothing: with no Done
    // writer the produce obligation is absent, and the terminal
    // judgment routes the Execution to the settle lane.
    store
        .transact(|tx| {
            let mut e = tx.execution(&execution.id)?.unwrap();
            e.next_role = Some(InvocationRole::Coding);
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: ExecutionState::Queued,
            })
        })
        .unwrap();
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &execution.id, NOW + 800)?
                    .is_none(),
                "no Done writer is not an owed produce"
            );
            Ok(())
        })
        .unwrap();
    let e = store
        .transact(|tx| tx.execution(&execution.id))
        .unwrap()
        .unwrap();
    assert_eq!(e.state, ExecutionState::Waiting);
    assert_eq!(e.next_role, None);
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "no Coding request is minted"
    );

    // The unarmed default — `Review` for an adopted Work — is likewise
    // discharged: re-covering the judged head mints nothing.
    set_execution_state(
        &store,
        &execution.id,
        ExecutionState::Waiting,
        ExecutionState::Queued,
    );
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &execution.id, NOW + 810)?
                    .is_none(),
                "the judged round already discharges the review lane"
            );
            Ok(())
        })
        .unwrap();
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "no Review request is re-minted"
    );

    // The settle lane completes the Work on the reviewed head alone.
    let report = workloop_core::work::sweep(&store, &config(), NOW + 900).unwrap();
    let e = store
        .transact(|tx| tx.execution(&execution.id))
        .unwrap()
        .unwrap();
    assert_eq!(
        e.state,
        ExecutionState::Succeeded,
        "an adopted Work settles on the judged head: {e:?} {report:?}"
    );
    assert_eq!(
        e.outcome.as_ref().and_then(|o| o.code.as_deref()),
        Some("succeeded")
    );
}

/// The unbound ack replays the same recorded decision under its
/// idempotency key — `Some(T)` serializes as `T`, so the Option-shaped
/// body keeps the work-scoped canonical payload byte-identical.
#[test]
fn an_unbound_acknowledgement_replays_the_same_decision() {
    let store = store();
    let branch = own_work_branch(&store, "w-1");
    arm_review(&store, &config(), &request(Some(&branch), "aaa"), NOW).unwrap();
    service(&store, NOW + DEBOUNCE as i64);
    service(&store, NOW + DEBOUNCE as i64 + REVISIT as i64 + 10);
    let attention_id = global_attention(&store)
        .iter()
        .find(|v| v.reason == "review_arm_dropped")
        .expect("the unbound drop surfaces")
        .attention_id
        .clone();
    let request = acknowledge(
        "ack-replay",
        CommandBody::Acknowledge {
            work_id: None,
            expected_work_version: None,
            attention_id,
        },
    );

    let first = handle_command(&store, &config(), &request, NOW + 20000).unwrap();
    let second = handle_command(&store, &config(), &request, NOW + 20010).unwrap();
    assert_eq!(
        serde_json::to_string(&first).unwrap(),
        serde_json::to_string(&second).unwrap(),
        "the replay returns the recorded decision byte-for-byte"
    );
    assert!(
        matches!(first, CommandDecision::Accepted { .. }),
        "{first:?}"
    );
}

/// The positive half of the widened unarmed default: an arm-bound Work —
/// `provenance: Adopted`, `change_binding: NULL` — requeued with no
/// recorded role resolves `Review`, not `Coding`, so a non-judgment
/// requeue mints a reviewer for the adopted lane.
#[test]
fn an_arm_bound_works_unarmed_requeue_mints_review() {
    let store = store();
    let mut req = request(Some("contributor/feature"), "aaa");
    req.base = Some(rev("base-0"));
    req.target_revision = Some(rev("main-tip"));
    arm_review(&store, &config(), &req, NOW).unwrap();
    service(&store, NOW + DEBOUNCE as i64);

    let arm = arms_for_change(&store).into_iter().next().unwrap();
    let work_id = arm.bound_work_id.clone().unwrap();
    let execution = store
        .transact(|tx| tx.active_execution(&work_id))
        .unwrap()
        .unwrap();
    let request_id = arm.armed_request_id.clone().unwrap();

    // The armed vehicle resolves; the Execution requeues with no
    // recorded role — the state a non-judgment requeue leaves.
    store
        .transact(|tx| {
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: request_id.clone(),
            })?;
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("review-1".into()),
                    request_id,
                    execution_id: execution.id.clone(),
                    role: InvocationRole::Review,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })
        })
        .unwrap();
    set_execution_state(
        &store,
        &execution.id,
        ExecutionState::Ready,
        ExecutionState::Waiting,
    );
    set_execution_state(
        &store,
        &execution.id,
        ExecutionState::Waiting,
        ExecutionState::Queued,
    );
    store
        .transact(|tx| {
            let mut e = tx.execution(&execution.id)?.unwrap();
            e.next_role = None;
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: ExecutionState::Queued,
            })
        })
        .unwrap();

    // The widened default resolves `Review` — and mints it.
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &execution.id, NOW + 800)?
                    .is_some(),
                "an adopted Work's unarmed requeue resolves the review lane"
            );
            Ok(())
        })
        .unwrap();
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(requests.len(), 1, "{requests:?}");
    assert_eq!(requests[0].role, InvocationRole::Review);
}

// --- #618: a review-arm successor settles on the arm's review evidence ----
//
// The r6b wedge: a `kind: review_arm` successor minted over a terminal
// bound Execution owns no producing writer, so the completion gate's
// execution-scoped `Coding|Fix & Done` read could never fire and the
// successor parked `waiting|reconciliation` after its review round
// sealed. The discharge is the review lane's own evidence: a sealed
// complete round on the Work's current target.

/// The r6b produce lane durable state: a `Done` coding writer with its
/// artifact evidence, the satisfied invariant check, the applied
/// publish intents, and the opened-change receipt plus live head —
/// everything `maybe_publish`'s `invariant_unproven` settle reads but
/// the deciding assessment.
fn seed_prior_ship(store: &SqliteStore, w: &WorkId, eid: &ExecutionId, head: &str) {
    set_execution_state(store, eid, ExecutionState::Queued, ExecutionState::Waiting);
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("coding-1".into()),
                    request_id: format!("{}:inv:0", eid.0),
                    execution_id: eid.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![RequiredArtifact {
                        kind: "artifact.json".into(),
                        path: "artifact.json".into(),
                        expected_digest: Some("artifact-digest".into()),
                    }],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("check-1".into()),
                    request_id: format!("{}:inv:1", eid.0),
                    execution_id: eid.clone(),
                    role: InvocationRole::InvariantCheck,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            // The check's proven `Exited{0}` and the artifact evidence,
            // both execution-scoped.
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: None,
                    subject_execution_id: Some(eid.clone()),
                    fact: ObservationFact::ProcessState {
                        invocation_id: InvocationId("check-1".into()),
                        process_identity: String::new(),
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
                    subject_execution_id: Some(eid.clone()),
                    fact: ObservationFact::Artifact {
                        invocation_id: InvocationId("coding-1".into()),
                        required_artifact: "artifact.json".into(),
                        state: ArtifactFact::Present {
                            digest: "artifact-digest".into(),
                        },
                    },
                    observed_unix_seconds: NOW,
                },
            })?;
            // The applied publish intents and the opened-change receipt
            // `current_target` derives from.
            for (action_id, action) in [
                (
                    "act-push".to_string(),
                    HostAction::PushRef {
                        branch: format!("work/{}", w.0),
                        produced: rev("artifact-digest"),
                        expected_prior: None,
                    },
                ),
                (
                    "act-open".to_string(),
                    HostAction::OpenChangeRequest {
                        source_branch: format!("work/{}", w.0),
                        target_branch: "main".into(),
                        title: w.0.clone(),
                        body: String::new(),
                    },
                ),
            ] {
                tx.apply(&Effect::InsertHostActionIntent {
                    intent: HostActionIntent {
                        action_id,
                        work_id: w.clone(),
                        host: host(),
                        repository: repo(),
                        role: ActorRole::Publication,
                        actor: publisher(),
                        action,
                        payload_digest: "test".into(),
                        status: HostActionStatus::Applied,
                        authenticated_actor: None,
                        effects: vec![],
                        created_seq: 0,
                    },
                })?;
            }
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(w.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::HostActionResult {
                        action_id: "act-open".into(),
                        authenticated_actor: Some(publisher()),
                        status: HostActionStatus::Applied,
                        effects: vec![NormalizedEffectFact::ChangeOpened {
                            change: change(),
                            head: rev(head),
                            source_branch: format!("work/{}", w.0),
                            target_branch: "main".into(),
                        }],
                    },
                    observed_unix_seconds: NOW,
                },
            })?;
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(w.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::ChangeHead {
                        change: change(),
                        head: rev(head),
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();
}

/// Record the acknowledged handoff the Work-wide produced-head gate
/// reads for the coding Invocation `seed_prior_ship` leaves behind.
fn acknowledged_produced_handoff(
    store: &SqliteStore,
    w: &WorkId,
    eid: &ExecutionId,
    produced: &str,
) {
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertHandoff {
                handoff: ArtifactHandoff {
                    artifact_id: "coding-1/artifact.json".into(),
                    invocation_id: InvocationId("coding-1".into()),
                    request_id: format!("{}:inv:0", eid.0),
                    work_id: w.clone(),
                    execution_id: eid.clone(),
                    base: "base-pin".into(),
                    produced: Some(produced.into()),
                    manifest_digest: Some("manifest-digest".into()),
                    state: HandoffState::Acknowledged,
                    invalid_reason: None,
                    attempt: 0,
                    verification_placement: None,
                    recorded_seq: seq,
                },
                expected_seq: 0,
            })
        })
        .unwrap();
}

/// A work-scoped fact delivery through the real ingest path — the
/// observation tail resolves the current Execution and runs
/// `maybe_publish` / `assess_completion` against it.
fn emit_fact(store: &SqliteStore, w: &WorkId, fact: ObservationFact, at: i64) {
    handle_observation(
        store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: None,
            fact,
            observed_unix_seconds: at,
        },
        at,
    )
    .unwrap();
}

/// The same delivery pinned to one Execution — the shape a
/// `WorkerReport` fact takes, since the report binds the Invocation
/// it resolves, never the Work's current lane.
fn emit_fact_on(
    store: &SqliteStore,
    w: &WorkId,
    eid: &ExecutionId,
    fact: ObservationFact,
    at: i64,
) {
    handle_observation(
        store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: Some(eid.clone()),
            fact,
            observed_unix_seconds: at,
        },
        at,
    )
    .unwrap();
}

fn lane_target(head: &str) -> DiffTarget {
    DiffTarget {
        change: change(),
        head: rev(head),
        base: None,
        target_revision: None,
    }
}

/// Drive the armed review vehicle to its `waiting` terminal-input
/// state through the harness's established transition: the request
/// consumed, the Review Invocation `Done`, the Execution back to
/// `waiting` on evidence.
fn resolve_armed_review(
    store: &SqliteStore,
    execution_id: &ExecutionId,
    request_id: &str,
    id: &str,
) {
    store
        .transact(|tx| {
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: request_id.to_string(),
            })?;
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId(id.into()),
                    request_id: request_id.to_string(),
                    execution_id: execution_id.clone(),
                    role: InvocationRole::Review,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })
        })
        .unwrap();
    let current = store
        .transact(|tx| tx.execution(execution_id))
        .unwrap()
        .unwrap()
        .state;
    set_execution_state(store, execution_id, current, ExecutionState::Waiting);
}

/// The durable v2 `CodeReview` body a real dispatch records for the
/// armed request — the only proof of which `(change, head, target
/// revision)` the review Invocation examined. Bound under the
/// request id the arm minted.
fn bind_review_request_body(
    store: &SqliteStore,
    w: &WorkId,
    eid: &ExecutionId,
    request_id: &str,
    review_invocation_id: &str,
    head: &str,
    target_revision: &str,
) {
    use workloop_core::worker_v2::*;
    let repository = WireRepository {
        host: "test-host".into(),
        repository: "local-repo".into(),
    };
    let mut request = WorkerRequestV2 {
        format_version: WORKER_REQUEST_V2_FORMAT.into(),
        request_id: request_id.into(),
        invocation_id: review_invocation_id.into(),
        request_digest: String::new(),
        store_id: "store".into(),
        work_id: w.0.clone(),
        execution_id: eid.0.clone(),
        role: InvocationRole::Review,
        repository: repository.clone(),
        base: RequestBase {
            repository,
            object: "0".repeat(40),
        },
        spec: SpecRef {
            revision: 1,
            digest: "0".repeat(64),
        },
        workspace: WorkspaceGrant {
            workspace_id: format!("ws-{}", w.0),
            mount: "/workspace".into(),
            read_only: true,
        },
        budget: RequestBudget {
            deadline_unix_seconds: NOW + 3600,
            max_runtime_seconds: 1800,
            max_turns: 200,
            max_report_bytes: 1_048_576,
            max_log_bytes: 33_554_432,
            max_verification_commands: 8,
            max_continuation_refs: 4,
        },
        required_capabilities: RequiredCapabilities {
            role: InvocationRole::Review,
            protocol_versions: vec![
                "taisan.worker.request/2".into(),
                "taisan.worker.report/2".into(),
            ],
            capabilities: vec![],
            resume: "unsupported".into(),
            verification_egress_hosts: vec![],
            verification_writable_paths: vec![],
        },
        continuation: vec![],
        task: TaskBody::CodeReview {
            target: DiffTarget {
                change: change().change_request.as_str().to_string(),
                base: "0".repeat(40),
                head: head.to_string(),
                diff_digest: "5".repeat(64),
                target_revision: Some(target_revision.to_string()),
            },
            review_source: ReviewSourceRef {
                source: "reviewer".into(),
                bytes: 0,
                digest: "6".repeat(64),
                source_revision: "0".repeat(40),
            },
        },
    };
    request.request_digest = request.digest();
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertWorkerRequestBody {
                body: WorkerRequestBody {
                    request_id: request.request_id.clone(),
                    format_version: WORKER_REQUEST_V2_FORMAT.into(),
                    canonical_body: request.to_canonical_bytes(),
                    body_digest: request.digest(),
                },
            })
        })
        .unwrap();
}

fn review_fact(head: &str) -> ObservationFact {
    review_fact_with(head, vec![])
}

fn review_fact_with(head: &str, occurrences: Vec<OccurrenceInput>) -> ObservationFact {
    ObservationFact::Review {
        target: lane_target(head),
        source: "reviewer".into(),
        source_revision: None,
        completeness: Completeness::Complete,
        occurrences,
    }
}

/// The wedge itself: the prior ship settles `invariant_unproven`, the
//  arm gate mints the review-only successor on the same lane Work, its
//  review seals a complete round on the arm's claimed head — and the
//  successor must settle instead of parking on a producing `Done` it
//  can never own.
#[test]
fn a_sealed_round_discharges_the_review_arm_successor() {
    let store = store();
    let (work, e1) = submit(&store, "d2");
    bind_change(&store, &work);
    seed_prior_ship(&store, &work, &e1, "sha-1");

    // The prior ship fails the way r6b's did: a complete assessment
    // with an inconclusive item settles `invariant_unproven`.
    emit_fact(
        &store,
        &work,
        ObservationFact::Assessment {
            invocation_id: None,
            target: lane_target("sha-1"),
            set_digest: "invariants".into(),
            complete: true,
            items: vec![AssessmentItem {
                id: "tests-pass".into(),
                verdict: AssessmentVerdict::Inconclusive,
                refs: vec![],
            }],
        },
        NOW + 1,
    );
    // The level-triggered settle: `maybe_publish`'s invariant gate —
    // not the ingest tail — owns the `invariant_unproven` terminal.
    workloop_core::work::sweep(&store, &config(), NOW + 5).unwrap();
    let ship = store
        .transact(|tx| tx.execution(&e1))
        .unwrap()
        .expect("ship execution");
    assert_eq!(ship.state, ExecutionState::Failed, "{ship:?}");
    assert_eq!(ship.terminal_code.as_deref(), Some("invariant_unproven"));

    // The arm gate mints the review-only successor on the same lane
    // Work, carrying the failed ship's outcome forward.
    arm_review(
        &store,
        &config(),
        &request(Some(&format!("work/{}", work.0)), "sha-1"),
        NOW + 10,
    )
    .unwrap();
    service(&store, NOW + 10 + DEBOUNCE as i64);
    let arm = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(arm.state, ArmState::Armed);
    let e2 = arm
        .armed_execution_id
        .clone()
        .expect("the arm bound a vehicle");
    assert_ne!(e2, e1, "the vehicle is a successor, not the dead ship");
    let successor = store
        .transact(|tx| tx.execution(&e2))
        .unwrap()
        .expect("successor execution");
    assert_eq!(
        successor.input.input.get("kind").and_then(|k| k.as_str()),
        Some("review_arm")
    );
    assert_eq!(
        successor
            .input
            .previous_execution_outcome
            .as_ref()
            .and_then(|o| o.code.as_deref()),
        Some("invariant_unproven"),
        "the successor carries the prior ship's outcome: {successor:?}"
    );

    // The review resolves and its round seals on the arm's claimed
    // head — the r6b shape, minus the wedge.
    resolve_armed_review(
        &store,
        &e2,
        &arm.armed_request_id.clone().unwrap(),
        "review-1",
    );
    emit_fact(&store, &work, review_fact("sha-1"), NOW + 20);

    // The discharge: the successor settles terminally on the sealed
    // round — never `succeeded`, which would mark the failed ship's
    // lane complete.
    let report = workloop_core::work::sweep(&store, &config(), NOW + 30).unwrap();
    let settled = store
        .transact(|tx| tx.execution(&e2))
        .unwrap()
        .expect("successor execution");
    assert_eq!(
        settled.state,
        ExecutionState::Failed,
        "the discharged successor settles terminally, not `waiting` forever: {settled:?} {report:?}"
    );
    assert_eq!(settled.terminal_code.as_deref(), Some("review_discharged"));
    assert_eq!(
        settled.outcome.as_ref().and_then(|o| o.code.as_deref()),
        Some("review_discharged")
    );
    assert!(
        settled
            .outcome
            .as_ref()
            .is_some_and(|o| o.evidence_refs.iter().any(|r| r.id.starts_with("round:"))),
        "the discharge records the sealed round as evidence: {:?}",
        settled.outcome
    );
    assert!(settled.waiting_reason.is_none(), "{settled:?}");

    // Requirement 2: the prior ship's outcome is untouched, and no
    // Execution on the Work is `Succeeded`.
    let executions = store.transact(|tx| tx.executions_for_work(&work)).unwrap();
    assert_eq!(executions.len(), 2);
    assert_eq!(
        executions[0].terminal_code.as_deref(),
        Some("invariant_unproven"),
        "the prior ship's failed outcome is preserved: {executions:?}"
    );
    assert!(
        executions
            .iter()
            .all(|e| e.state != ExecutionState::Succeeded),
        "the Work as a whole is never marked succeeded: {executions:?}"
    );
    // The discharged vehicle frees the head: the arm's recorded
    // `armed` row is ledger history — coverage no longer counts it,
    // so a moved head arms fresh under a new successor.
    emit_fact(
        &store,
        &work,
        ObservationFact::ChangeHead {
            change: change(),
            head: rev("sha-2"),
        },
        NOW + 40,
    );
    let outcome = arm_review(&store, &config(), &request(None, "sha-2"), NOW + 50).unwrap();
    assert!(
        matches!(outcome, ArmOutcome::Recorded { .. }),
        "the discharged arm must not cover the moved head: {outcome:?}"
    );
    service(&store, NOW + 50 + DEBOUNCE as i64);
    let rearmed = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(rearmed.state, ArmState::Armed);
    let e3 = rearmed.armed_execution_id.clone().unwrap();
    assert_ne!(e3, e2, "the moved head re-arms under a fresh vehicle");
}

/// #894 (e-2272 sequence): the predecessor ship left a Work-wide
/// acknowledged handoff at `sha-1`; an external push advances the
/// observed change head to `sha-2`. The arm gate mints the terminal
/// ship's `kind: review_arm` successor, which owes the review for the
/// NEW observed target head — never the predecessor handoff's older
/// produced commit. It admits (mints one Review request) instead of
/// parking on `unpublished_produced_head` with a dead requeue intent,
/// and neither restart nor replay mints a duplicate successor/request.
#[test]
fn an_external_head_push_admits_the_review_arm_successor_across_restart() {
    let unique = format!(
        "workloop-arming-e2272-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    );
    let dir = std::env::temp_dir().join(unique);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("workloop.db");

    let (work, successor_id, request_id) = {
        let store = SqliteStore::open(&db, 1).unwrap();
        let (work, e1) = submit(&store, "e2272");
        bind_change(&store, &work);
        seed_prior_ship(&store, &work, &e1, "sha-1");
        acknowledged_produced_handoff(&store, &work, &e1, "sha-1");

        // The prior ship fails `invariant_unproven` (the terminal
        // class the review-arm successor inherits).
        emit_fact(
            &store,
            &work,
            ObservationFact::Assessment {
                invocation_id: None,
                target: lane_target("sha-1"),
                set_digest: "invariants".into(),
                complete: true,
                items: vec![AssessmentItem {
                    id: "tests-pass".into(),
                    verdict: AssessmentVerdict::Inconclusive,
                    refs: vec![],
                }],
            },
            NOW + 1,
        );
        workloop_core::work::sweep(&store, &config(), NOW + 5).unwrap();
        assert_eq!(
            store
                .transact(|tx| tx.execution(&e1))
                .unwrap()
                .unwrap()
                .state,
            ExecutionState::Failed
        );

        // The external head push lands after the handoff: the accepted
        // target is now `sha-2`, outside the predecessor's produced
        // lineage, and the arm claims review coverage for it.
        emit_fact(
            &store,
            &work,
            ObservationFact::ChangeHead {
                change: change(),
                head: rev("sha-2"),
            },
            NOW + 8,
        );
        arm_review(
            &store,
            &config(),
            &request(Some(&format!("work/{}", work.0)), "sha-2"),
            NOW + 10,
        )
        .unwrap();
        service(&store, NOW + 10 + DEBOUNCE as i64);

        let arm = arms_for_change(&store).into_iter().last().unwrap();
        assert_eq!(
            arm.state,
            ArmState::Armed,
            "the review_arm successor admits past the stale handoff: {arm:?}"
        );
        assert_eq!(
            arm.resolved_head.as_ref(),
            Some(&rev("sha-2")),
            "the arm resolves the new observed head"
        );
        let successor_id = arm
            .armed_execution_id
            .clone()
            .expect("the arm bound a successor vehicle");
        assert_ne!(successor_id, e1, "the vehicle is a successor Execution");
        let request_id = arm
            .armed_request_id
            .clone()
            .expect("the admitted successor minted a Review request");

        let successor = store
            .transact(|tx| tx.execution(&successor_id))
            .unwrap()
            .unwrap();
        assert_eq!(
            successor.input.input.get("kind").and_then(|k| k.as_str()),
            Some("review_arm")
        );
        assert_eq!(
            successor.state,
            ExecutionState::Ready,
            "the review_arm successor is not paused on the predecessor handoff: {successor:?}"
        );
        assert!(
            successor.pause_reason.is_none(),
            "no unpublished_produced_head pause: {successor:?}"
        );
        assert!(
            !successor
                .repair_prerequisites
                .contains(&RepairPrerequisite::OperatorDecision),
            "no operator hold on the review successor: {successor:?}"
        );

        let pending = store.transact(|tx| tx.pending_requests()).unwrap();
        assert_eq!(
            pending.len(),
            1,
            "one Review request is minted: {pending:?}"
        );
        assert_eq!(pending[0].request_id, request_id);
        assert_eq!(pending[0].role, InvocationRole::Review);
        assert!(
            store
                .transact(|tx| tx.invocations_for_execution(&successor_id))
                .unwrap()
                .is_empty(),
            "the review vehicle owns no writer invocation"
        );
        let decisions = store.transact(|tx| tx.recovery_decisions(&work)).unwrap();
        assert!(
            decisions
                .iter()
                .all(|d| d.classification != "unpublished_produced_head"),
            "the old work-wide handoff never recorded a stale pause: {decisions:?}"
        );
        assert!(
            store
                .transact(|tx| {
                    Ok(tx
                        .recovery_intents()?
                        .iter()
                        .all(|i| i.state != RecoveryIntentState::Pending))
                })
                .unwrap(),
            "no dead requeue intent stays pending for the successor"
        );
        (work, successor_id, request_id)
    };

    // The coordinator restarts on the same durable store. The admitted
    // review successor and its one request persist verbatim; replay
    // passes mint no duplicate successor, request, or recovery intent.
    let store = SqliteStore::open(&db, 1).unwrap();
    let arm = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(arm.state, ArmState::Armed, "{arm:?}");
    assert_eq!(arm.armed_execution_id.as_ref(), Some(&successor_id));
    assert_eq!(arm.armed_request_id.as_deref(), Some(request_id.as_str()));
    let successor = store
        .transact(|tx| tx.execution(&successor_id))
        .unwrap()
        .unwrap();
    assert_eq!(successor.state, ExecutionState::Ready, "{successor:?}");

    let counts = |store: &SqliteStore| {
        store
            .transact(|tx| {
                Ok((
                    tx.executions_for_work(&work)?.len(),
                    tx.pending_requests()?.len(),
                    tx.invocations_for_execution(&successor_id)?.len(),
                    tx.arms_for_change(&repo(), change().change_request.as_str())?
                        .len(),
                ))
            })
            .unwrap()
    };
    let before = counts(&store);
    assert_eq!(before, (2, 1, 0, 1), "one successor, one Review request");
    service(&store, NOW + 1000);
    workloop_core::work::sweep(&store, &config(), NOW + 1001).unwrap();
    workloop_core::work::consume_due_recovery_intents(
        &store,
        &config(),
        &mut || NOW + 1002,
        None,
        None,
        16,
    )
    .unwrap();
    assert_eq!(
        counts(&store),
        before,
        "restart replay mints no duplicate successor, request, invocation, or arm"
    );

    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Requirement 3: a sealed review on the stale head never satisfies
/// the arm once the change head moved — the successor waits for the
/// current target's own round.
#[test]
fn a_stale_head_round_does_not_discharge_the_review_arm_successor() {
    let store = store();
    let (work, e1) = submit(&store, "d2-stale");
    bind_change(&store, &work);
    seed_prior_ship(&store, &work, &e1, "sha-1");
    emit_fact(
        &store,
        &work,
        ObservationFact::Assessment {
            invocation_id: None,
            target: lane_target("sha-1"),
            set_digest: "invariants".into(),
            complete: true,
            items: vec![AssessmentItem {
                id: "tests-pass".into(),
                verdict: AssessmentVerdict::Inconclusive,
                refs: vec![],
            }],
        },
        NOW + 1,
    );
    workloop_core::work::sweep(&store, &config(), NOW + 5).unwrap();
    arm_review(
        &store,
        &config(),
        &request(Some(&format!("work/{}", work.0)), "sha-1"),
        NOW + 10,
    )
    .unwrap();
    service(&store, NOW + 10 + DEBOUNCE as i64);
    let arm = arms_for_change(&store).into_iter().last().unwrap();
    let e2 = arm.armed_execution_id.clone().unwrap();
    resolve_armed_review(
        &store,
        &e2,
        &arm.armed_request_id.clone().unwrap(),
        "review-1",
    );

    // The head moves before the review reports: the round seals on
    // the stale head, but the claim follows the current target.
    emit_fact(
        &store,
        &work,
        ObservationFact::ChangeHead {
            change: change(),
            head: rev("sha-2"),
        },
        NOW + 15,
    );
    emit_fact(&store, &work, review_fact("sha-1"), NOW + 20);
    let report = workloop_core::work::sweep(&store, &config(), NOW + 30).unwrap();
    let parked = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert_eq!(
        parked.state,
        ExecutionState::Waiting,
        "a stale-head round must not discharge the moved claim: {parked:?} {report:?}"
    );

    // A fresh arm on the moved head binds the live successor — the
    // `waiting` vehicle admits its review — and that head's round
    // discharges the Execution.
    let outcome = arm_review(&store, &config(), &request(None, "sha-2"), NOW + 40).unwrap();
    assert!(
        matches!(outcome, ArmOutcome::Recorded { .. }),
        "{outcome:?}"
    );
    service(&store, NOW + 40 + DEBOUNCE as i64);
    let rearmed = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(rearmed.state, ArmState::Armed);
    assert_eq!(
        rearmed.armed_execution_id.as_ref(),
        Some(&e2),
        "the waiting successor admits the moved head's review"
    );
    resolve_armed_review(
        &store,
        &e2,
        &rearmed.armed_request_id.clone().unwrap(),
        "review-2",
    );
    emit_fact(&store, &work, review_fact("sha-2"), NOW + 60);
    let report = workloop_core::work::sweep(&store, &config(), NOW + 70).unwrap();
    let settled = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert_eq!(
        settled.state,
        ExecutionState::Failed,
        "the current target's own round discharges: {settled:?} {report:?}"
    );
    assert_eq!(settled.terminal_code.as_deref(), Some("review_discharged"));
}

/// #320 regression: a review failure settles only the target the
/// request bound. A deterministic refusal recorded under a request
/// dispatched against the superseded head is stale fact — the
/// vehicle stays `waiting`, and the moved head's own review arms and
/// mints. The same refusal bound to the *current* head still earns
/// the named park.
#[test]
fn a_superseded_head_review_failure_never_parks_the_current_target() {
    let store = store();
    let (work, e1) = submit(&store, "d2-stale-fail");
    bind_change(&store, &work);
    seed_prior_ship(&store, &work, &e1, "sha-1");
    emit_fact(
        &store,
        &work,
        ObservationFact::Assessment {
            invocation_id: None,
            target: lane_target("sha-1"),
            set_digest: "invariants".into(),
            complete: true,
            items: vec![AssessmentItem {
                id: "tests-pass".into(),
                verdict: AssessmentVerdict::Inconclusive,
                refs: vec![],
            }],
        },
        NOW + 1,
    );
    workloop_core::work::sweep(&store, &config(), NOW + 5).unwrap();
    // The target-branch revision every real review dispatch pins
    // (request_v2 refuses to mint without it) — observed after the
    // ship settles so the arm mints a successor vehicle.
    emit_fact(
        &store,
        &work,
        ObservationFact::BranchState {
            repository: repo(),
            branch: "main".into(),
            state: BranchState::At {
                revision: rev("tr-1"),
            },
        },
        NOW + 6,
    );
    arm_review(
        &store,
        &config(),
        &request(Some(&format!("work/{}", work.0)), "sha-1"),
        NOW + 10,
    )
    .unwrap();
    service(&store, NOW + 10 + DEBOUNCE as i64);
    let arm = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(arm.state, ArmState::Armed);
    let e2 = arm.armed_execution_id.clone().unwrap();
    assert_ne!(e2, e1, "the vehicle is a successor, not the dead ship");
    let request_id = arm.armed_request_id.clone().unwrap();
    // The dispatch bound sha-1 + tr-1 — the durable body the settle
    // reads to know which target this review examined.
    bind_review_request_body(&store, &work, &e2, &request_id, "review-1", "sha-1", "tr-1");
    resolve_armed_review(&store, &e2, &request_id, "review-1");

    // The head moves before the stale review's report lands.
    emit_fact(
        &store,
        &work,
        ObservationFact::ChangeHead {
            change: change(),
            head: rev("sha-2"),
        },
        NOW + 15,
    );
    emit_fact_on(
        &store,
        &work,
        &e2,
        ObservationFact::WorkerReport {
            violated_ids: vec![],
            inconclusive_ids: vec![],
            invocation_id: InvocationId("review-1".into()),
            request_id: request_id.clone(),
            classification: ReportClassification::Failure {
                code: "provider_refused".into(),
            },
            reason_code: None,
            detail: None,
            report: None,
            log: None,
        },
        NOW + 20,
    );

    let report = workloop_core::work::sweep(&store, &config(), NOW + 30).unwrap();
    let after = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert_eq!(
        after.state,
        ExecutionState::Waiting,
        "a refusal bound to the superseded head is stale fact — it parks nothing: {after:?} {report:?}"
    );
    assert_eq!(
        after.next_role, None,
        "no park continuation is minted: {after:?}"
    );

    // The moved head owes its own review: a fresh arm records, the
    // waiting vehicle admits it, and the mint happens — never
    // covered-as-parked by a verdict sha-2 never earned.
    let outcome = arm_review(&store, &config(), &request(None, "sha-2"), NOW + 40).unwrap();
    assert!(
        matches!(outcome, ArmOutcome::Recorded { .. }),
        "{outcome:?}"
    );
    service(&store, NOW + 40 + DEBOUNCE as i64);
    let rearmed = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(rearmed.state, ArmState::Armed);
    assert_eq!(rearmed.armed_execution_id.as_ref(), Some(&e2));
    assert!(
        rearmed.armed_request_id.is_some(),
        "the current head's review must mint, not wait on a stale park: {rearmed:?}"
    );

    // The same refusal bound to the current head still earns the
    // named park — the settle is bound, not disabled.
    let request_id2 = rearmed.armed_request_id.clone().unwrap();
    bind_review_request_body(
        &store,
        &work,
        &e2,
        &request_id2,
        "review-2",
        "sha-2",
        "tr-1",
    );
    resolve_armed_review(&store, &e2, &request_id2, "review-2");
    emit_fact_on(
        &store,
        &work,
        &e2,
        ObservationFact::WorkerReport {
            violated_ids: vec![],
            inconclusive_ids: vec![],
            invocation_id: InvocationId("review-2".into()),
            request_id: request_id2.clone(),
            classification: ReportClassification::Failure {
                code: "provider_refused".into(),
            },
            reason_code: None,
            detail: None,
            report: None,
            log: None,
        },
        NOW + 60,
    );
    let report = workloop_core::work::sweep(&store, &config(), NOW + 70).unwrap();
    let parked = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert_eq!(
        parked.state,
        ExecutionState::Paused,
        "a refusal bound to the current head still parks: {parked:?} {report:?}"
    );
    assert_eq!(parked.next_role, Some(InvocationRole::Review));
    assert!(
        parked
            .pause_reason
            .as_deref()
            .is_some_and(|r| r.contains("review refused")),
        "{parked:?}"
    );
    // And the legitimately parked vehicle keeps its head covered —
    // no fresh arm re-spends a deterministic refusal.
    let outcome = arm_review(&store, &config(), &request(None, "sha-2"), NOW + 80).unwrap();
    assert!(
        matches!(outcome, ArmOutcome::Skipped { ref reason, .. } if reason == "covered"),
        "the parked vehicle still owns the head it legitimately earned: {outcome:?}"
    );
}

/// The same refusal recorded under a request with no retained v2
/// body — a legacy v1 dispatch — proves no binding at all, so it can
/// never park the current lane: the verdict keeps the retry-eligible
/// reading the arm ledger bounds.
#[test]
fn a_review_failure_without_a_bound_body_never_parks() {
    let store = store();
    let (work, e1) = submit(&store, "d2-unbound-fail");
    bind_change(&store, &work);
    seed_prior_ship(&store, &work, &e1, "sha-1");
    emit_fact(
        &store,
        &work,
        ObservationFact::Assessment {
            invocation_id: None,
            target: lane_target("sha-1"),
            set_digest: "invariants".into(),
            complete: true,
            items: vec![AssessmentItem {
                id: "tests-pass".into(),
                verdict: AssessmentVerdict::Inconclusive,
                refs: vec![],
            }],
        },
        NOW + 1,
    );
    workloop_core::work::sweep(&store, &config(), NOW + 5).unwrap();
    arm_review(
        &store,
        &config(),
        &request(Some(&format!("work/{}", work.0)), "sha-1"),
        NOW + 10,
    )
    .unwrap();
    service(&store, NOW + 10 + DEBOUNCE as i64);
    let arm = arms_for_change(&store).into_iter().last().unwrap();
    let e2 = arm.armed_execution_id.clone().unwrap();
    let request_id = arm.armed_request_id.clone().unwrap();
    // No `worker_request_body` — the v1 shape, where nothing proves
    // which head the review examined.
    resolve_armed_review(&store, &e2, &request_id, "review-1");
    emit_fact_on(
        &store,
        &work,
        &e2,
        ObservationFact::WorkerReport {
            violated_ids: vec![],
            inconclusive_ids: vec![],
            invocation_id: InvocationId("review-1".into()),
            request_id: request_id.clone(),
            classification: ReportClassification::Failure {
                code: "provider_refused".into(),
            },
            reason_code: None,
            detail: None,
            report: None,
            log: None,
        },
        NOW + 20,
    );
    let report = workloop_core::work::sweep(&store, &config(), NOW + 30).unwrap();
    let after = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert_eq!(
        after.state,
        ExecutionState::Waiting,
        "an unbound refusal is retry-eligible evidence, never a park: {after:?} {report:?}"
    );
    assert_eq!(after.next_role, None, "{after:?}");
}

/// The bound verdict decides even when a newer retry resolved
/// `Abandoned` without a report: the abandoned attempt adds no
/// verdict, so the older review bound to this target still parks —
/// the classes that park are exactly the ones an identical re-issue
/// reproduces.
#[test]
fn a_bound_review_verdict_parks_after_an_abandoned_retry() {
    let store = store();
    let (work, e1) = submit(&store, "d2-late-report");
    bind_change(&store, &work);
    seed_prior_ship(&store, &work, &e1, "sha-1");
    emit_fact(
        &store,
        &work,
        ObservationFact::Assessment {
            invocation_id: None,
            target: lane_target("sha-1"),
            set_digest: "invariants".into(),
            complete: true,
            items: vec![AssessmentItem {
                id: "tests-pass".into(),
                verdict: AssessmentVerdict::Inconclusive,
                refs: vec![],
            }],
        },
        NOW + 1,
    );
    workloop_core::work::sweep(&store, &config(), NOW + 5).unwrap();
    emit_fact(
        &store,
        &work,
        ObservationFact::BranchState {
            repository: repo(),
            branch: "main".into(),
            state: BranchState::At {
                revision: rev("tr-1"),
            },
        },
        NOW + 6,
    );
    arm_review(
        &store,
        &config(),
        &request(Some(&format!("work/{}", work.0)), "sha-1"),
        NOW + 10,
    )
    .unwrap();
    service(&store, NOW + 10 + DEBOUNCE as i64);
    let arm = arms_for_change(&store).into_iter().last().unwrap();
    let e2 = arm.armed_execution_id.clone().unwrap();
    let request_id = arm.armed_request_id.clone().unwrap();
    bind_review_request_body(&store, &work, &e2, &request_id, "review-1", "sha-1", "tr-1");
    resolve_armed_review(&store, &e2, &request_id, "review-1");

    // The head never moved: coverage re-arms the uncovered head and
    // mints the retry — the shape a transient-driven re-arm leaves.
    let outcome = arm_review(&store, &config(), &request(None, "sha-1"), NOW + 20).unwrap();
    assert!(
        matches!(outcome, ArmOutcome::Recorded { .. }),
        "{outcome:?}"
    );
    service(&store, NOW + 20 + DEBOUNCE as i64);
    let rearmed = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(rearmed.state, ArmState::Armed);
    assert_eq!(rearmed.armed_execution_id.as_ref(), Some(&e2));
    let request_id2 = rearmed.armed_request_id.clone().unwrap();
    // The retry resolved `Abandoned` without a report — a resolved
    // non-`Done` newest review is the only shape that reaches the
    // verdict picker (`assess_completion` defers entirely while any
    // invocation is unresolved).
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("review-2".into()),
                    request_id: request_id2.clone(),
                    execution_id: e2.clone(),
                    role: InvocationRole::Review,
                    state: InvocationState::Abandoned,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })
        })
        .unwrap();
    set_execution_state(&store, &e2, ExecutionState::Ready, ExecutionState::Waiting);

    // The resolved review's report lands late — after its retry was
    // already minted and abandoned. Its verdict is still the freshest
    // bound verdict for this target.
    emit_fact_on(
        &store,
        &work,
        &e2,
        ObservationFact::WorkerReport {
            violated_ids: vec![],
            inconclusive_ids: vec![],
            invocation_id: InvocationId("review-1".into()),
            request_id: request_id.clone(),
            classification: ReportClassification::Failure {
                code: "provider_refused".into(),
            },
            reason_code: None,
            detail: None,
            report: None,
            log: None,
        },
        NOW + 40,
    );
    let report = workloop_core::work::sweep(&store, &config(), NOW + 50).unwrap();
    let parked = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert_eq!(
        parked.state,
        ExecutionState::Paused,
        "a bound verdict parks even while the retry it makes pointless is in flight: {parked:?} {report:?}"
    );
    assert_eq!(parked.next_role, Some(InvocationRole::Review));
}

/// The unarmed default on the lane flavor: a `kind: review_arm`
/// successor requeued with no recorded role resolves `Review`, never
/// `Coding` — the head it reviews was produced by the bound ship, so
/// the Execution owns no produce to mint (#618).
#[test]
fn a_review_arm_successors_unarmed_requeue_mints_review() {
    let store = store();
    let (work, e1) = submit(&store, "d2-unarmed");
    bind_change(&store, &work);
    seed_prior_ship(&store, &work, &e1, "sha-1");
    emit_fact(
        &store,
        &work,
        ObservationFact::Assessment {
            invocation_id: None,
            target: lane_target("sha-1"),
            set_digest: "invariants".into(),
            complete: true,
            items: vec![AssessmentItem {
                id: "tests-pass".into(),
                verdict: AssessmentVerdict::Inconclusive,
                refs: vec![],
            }],
        },
        NOW + 1,
    );
    workloop_core::work::sweep(&store, &config(), NOW + 5).unwrap();
    arm_review(
        &store,
        &config(),
        &request(Some(&format!("work/{}", work.0)), "sha-1"),
        NOW + 10,
    )
    .unwrap();
    service(&store, NOW + 10 + DEBOUNCE as i64);
    let arm = arms_for_change(&store).into_iter().last().unwrap();
    let e2 = arm.armed_execution_id.clone().unwrap();
    resolve_armed_review(
        &store,
        &e2,
        &arm.armed_request_id.clone().unwrap(),
        "review-1",
    );

    // The Execution requeues with no recorded role — the state a
    // non-judgment requeue leaves.
    set_execution_state(&store, &e2, ExecutionState::Waiting, ExecutionState::Queued);

    // The widened default resolves `Review` — and mints it.
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e2, NOW + 800)?.is_some(),
                "a review_arm successor's unarmed requeue resolves the review lane"
            );
            Ok(())
        })
        .unwrap();
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(requests.len(), 1, "{requests:?}");
    assert_eq!(requests[0].role, InvocationRole::Review);
}

/// The negative half of the widened default: a plain lane Execution —
/// non-adopted, no `kind` — requeued with no recorded role still
/// resolves `Coding`. The review_arm widening never reaches it (#618).
#[test]
fn a_lane_executions_unarmed_requeue_mints_coding() {
    let store = store();
    let (_work, e1) = submit(&store, "d2-default-coding");

    // The submit-armed role is spent — the Execution requeues with no
    // recorded role, the state a non-judgment requeue leaves.
    store
        .transact(|tx| {
            let mut e = tx.execution(&e1)?.unwrap();
            e.next_role = None;
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: ExecutionState::Queued,
            })
        })
        .unwrap();
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 800)?.is_some(),
                "a lane execution's unarmed requeue resolves Coding"
            );
            Ok(())
        })
        .unwrap();
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(requests.len(), 1, "{requests:?}");
    assert_eq!(requests[0].role, InvocationRole::Coding);
}

/// The judgment-driven half on the lane flavor: a findings-bearing
/// round pauses the review-arm successor for human judgment, and an
/// all-dismiss release returns it to the settle lane — the admission
/// mints nothing on the review-only vehicle, and the discharge settles
/// `review_discharged` on the judged round (#618).
#[test]
fn a_judged_findings_round_discharges_the_review_arm_successor() {
    let store = store();
    let (work, e1) = submit(&store, "d2-judged");
    bind_change(&store, &work);
    seed_prior_ship(&store, &work, &e1, "sha-1");
    emit_fact(
        &store,
        &work,
        ObservationFact::Assessment {
            invocation_id: None,
            target: lane_target("sha-1"),
            set_digest: "invariants".into(),
            complete: true,
            items: vec![AssessmentItem {
                id: "tests-pass".into(),
                verdict: AssessmentVerdict::Inconclusive,
                refs: vec![],
            }],
        },
        NOW + 1,
    );
    workloop_core::work::sweep(&store, &config(), NOW + 5).unwrap();
    arm_review(
        &store,
        &config(),
        &request(Some(&format!("work/{}", work.0)), "sha-1"),
        NOW + 10,
    )
    .unwrap();
    service(&store, NOW + 10 + DEBOUNCE as i64);
    let arm = arms_for_change(&store).into_iter().last().unwrap();
    let e2 = arm.armed_execution_id.clone().unwrap();
    resolve_armed_review(
        &store,
        &e2,
        &arm.armed_request_id.clone().unwrap(),
        "review-1",
    );

    // A findings-bearing round on the arm's claimed head pauses the
    // successor for human judgment.
    emit_fact(
        &store,
        &work,
        review_fact_with(
            "sha-1",
            vec![OccurrenceInput {
                source_key: "f1".into(),
                content_digest: None,
                severity: None,
                position: None,
                thread_id: None,
                summary: None,
                disposition: None,
            }],
        ),
        NOW + 20,
    );
    let e = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "undispositioned findings pause for judgment: {e:?}"
    );

    // All-dismiss judgment on the sealed round, then release requeues.
    let version = store
        .transact(|tx| Ok(tx.work(&work)?.unwrap().version))
        .unwrap();
    let judge = handle_command(
        &store,
        &config(),
        &acknowledge(
            "jdg-1",
            CommandBody::JudgeFindings {
                work_id: work.clone(),
                expected_work_version: version,
                expected_head: rev("sha-1"),
                decisions: store
                    .transact(|tx| {
                        let round = tx.latest_round(&work)?.expect("sealed round");
                        Ok(tx
                            .occurrences(&round.id)?
                            .into_iter()
                            .map(|o| FindingDecision {
                                occurrence_id: o.id,
                                choice: FindingChoice::Dismiss,
                                rationale: Some("accepted".into()),
                            })
                            .collect::<Vec<_>>())
                    })
                    .unwrap(),
            },
        ),
        NOW + 30,
    )
    .unwrap();
    assert!(
        matches!(judge, CommandDecision::Accepted { .. }),
        "{judge:?}"
    );
    let version = store
        .transact(|tx| Ok(tx.work(&work)?.unwrap().version))
        .unwrap();
    let release = handle_command(
        &store,
        &config(),
        &acknowledge(
            "rel-1",
            CommandBody::ReleaseJudgment {
                work_id: work.clone(),
                expected_work_version: version,
                expected_head: rev("sha-1"),
            },
        ),
        NOW + 40,
    )
    .unwrap();
    assert!(
        matches!(release, CommandDecision::Accepted { .. }),
        "{release:?}"
    );
    let e = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert_eq!(e.state, ExecutionState::Queued);

    // Admission mints nothing: the judged round already discharges the
    // review lane, and the review-only successor owes no produce — the
    // release routes it back to `waiting` for the discharge.
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e2, NOW + 50)?.is_none(),
                "the judged round routes the successor to the settle lane, never a produce it cannot own"
            );
            Ok(())
        })
        .unwrap();
    let e = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert_eq!(e.state, ExecutionState::Waiting);
    assert_eq!(
        e.waiting_reason,
        Some(WaitingReason::Reconciliation),
        "the suppression parks the successor on the settle lane: {e:?}"
    );
    assert_eq!(e.next_role, None);
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "no Coding request is minted"
    );

    // The settle lane discharges the successor on the judged round.
    let report = workloop_core::work::sweep(&store, &config(), NOW + 60).unwrap();
    let settled = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert_eq!(
        settled.state,
        ExecutionState::Failed,
        "the judged round discharges the successor: {settled:?} {report:?}"
    );
    assert_eq!(settled.terminal_code.as_deref(), Some("review_discharged"));
}

/// #773: the production incident — a pause → resume cycle on a
/// `review_arm` successor must never re-review the head a sealed
/// `complete` round already covers. The requeue's resolved `Review`
/// parks on the settle lane, charges no round, and the level-triggered
/// findings gate re-asserts the human-disposition hold — the only
/// legal continuation while findings stay undispositioned.
#[test]
fn a_resume_after_findings_seal_never_re_reviews_the_same_head() {
    let store = store();
    let (work, e1) = submit(&store, "i773-incident");
    bind_change(&store, &work);
    seed_prior_ship(&store, &work, &e1, "sha-1");
    emit_fact(
        &store,
        &work,
        ObservationFact::Assessment {
            invocation_id: None,
            target: lane_target("sha-1"),
            set_digest: "invariants".into(),
            complete: true,
            items: vec![AssessmentItem {
                id: "tests-pass".into(),
                verdict: AssessmentVerdict::Inconclusive,
                refs: vec![],
            }],
        },
        NOW,
    );
    workloop_core::work::sweep(&store, &config(), NOW + 5).unwrap();

    arm_review(
        &store,
        &config(),
        &request(Some(&format!("work/{}", work.0)), "sha-1"),
        NOW + 10,
    )
    .unwrap();
    service(&store, NOW + 10 + DEBOUNCE as i64);
    let arm = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(arm.state, ArmState::Armed);
    let e2 = arm.armed_execution_id.clone().unwrap();
    resolve_armed_review(
        &store,
        &e2,
        &arm.armed_request_id.clone().unwrap(),
        "review-1",
    );
    assert!(
        store
            .transact(|tx| tx.execution(&e2))
            .unwrap()
            .unwrap()
            .next_role
            .is_none(),
        "the minted armed request discharges the recorded continuation"
    );

    // The review's findings seal a complete round on the claimed head
    // and the undispositioned-finding gate pauses the successor —
    // exactly where w-145's operator ran `resume`.
    emit_fact(
        &store,
        &work,
        review_fact_with(
            "sha-1",
            vec![OccurrenceInput {
                source_key: "f1".into(),
                content_digest: None,
                severity: None,
                position: None,
                thread_id: None,
                summary: None,
                disposition: None,
            }],
        ),
        NOW + 20,
    );
    let parked = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert_eq!(parked.state, ExecutionState::Paused);
    assert_eq!(
        parked.pause_reason.as_deref(),
        Some("review findings require human disposition")
    );
    assert_eq!(
        parked.review_rounds_used, 1,
        "the armed review charged one round"
    );

    // The resume requeues; the requeue's resolved `Review` must not
    // mint a second covering pass over the identical head.
    let version = store
        .transact(|tx| tx.work(&work))
        .unwrap()
        .unwrap()
        .version;
    let decision = handle_command(
        &store,
        &config(),
        &acknowledge(
            "resume",
            CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                work_id: work.clone(),
                expected_work_version: version,
                execution_id: e2.clone(),
                note: None,
            },
        ),
        NOW + 30,
    )
    .unwrap();
    assert!(matches!(decision, CommandDecision::Accepted { .. }));
    assert!(
        store
            .transact(|tx| workloop_core::work::admit_queued(tx, &config(), &e2, NOW + 30))
            .unwrap()
            .is_none(),
        "the suppressed re-review mints no request"
    );
    let suppressed = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert_eq!(suppressed.state, ExecutionState::Waiting);
    assert_eq!(
        suppressed.waiting_reason,
        Some(WaitingReason::Reconciliation)
    );
    assert_eq!(
        suppressed.next_role, None,
        "the discharged review continuation clears durably"
    );
    assert_eq!(
        suppressed.review_rounds_used, 1,
        "the suppressed mint charges nothing"
    );
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "no second review request exists"
    );

    // The disposition path is the legal continuation: the sweep's
    // level-triggered findings gate re-asserts the human hold instead
    // of a second review pass.
    workloop_core::work::sweep(&store, &config(), NOW + 40).unwrap();
    let reheld = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert_eq!(
        reheld.pause_reason.as_deref(),
        Some("review findings require human disposition"),
        "the disposition hold re-asserts, not another review: {reheld:?}"
    );
    assert_eq!(reheld.state, ExecutionState::Paused);
}

/// #773: the recorded-role producer — an arm's `paused`-dispatch
/// `next_role = Review` armed while the head was uncovered — resolves
/// only when the resume readmits. A complete round sealing inside the
/// pause discharges the recorded continuation without a mint; a moved
/// head afterwards legitimately re-arms and mints.
#[test]
fn a_recorded_review_on_a_now_covered_head_discharges_without_a_mint() {
    let store = store();
    let (work, e1) = submit(&store, "i773-recorded");
    bind_change(&store, &work);
    seed_prior_ship(&store, &work, &e1, "sha-1");
    set_execution_state(&store, &e1, ExecutionState::Waiting, ExecutionState::Paused);

    // The arm evaluates while the head is uncovered and the vehicle is
    // paused: the paused dispatch records `next_role = Review` for the
    // resume to carry, under an `armed` arm that owes the request.
    arm_review(
        &store,
        &config(),
        &request(Some(&format!("work/{}", work.0)), "sha-1"),
        NOW + 10,
    )
    .unwrap();
    service(&store, NOW + 10 + DEBOUNCE as i64);
    let arm = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(arm.state, ArmState::Armed);
    assert!(arm.armed_request_id.is_none());
    let recorded = store.transact(|tx| tx.execution(&e1)).unwrap().unwrap();
    assert_eq!(recorded.state, ExecutionState::Paused);
    assert_eq!(recorded.next_role, Some(InvocationRole::Review));

    // Inside the pause the head gets covered: a complete sealed round
    // lands on the identical target the armed review would re-examine.
    emit_fact(
        &store,
        &work,
        review_fact_with(
            "sha-1",
            vec![OccurrenceInput {
                source_key: "f1".into(),
                content_digest: None,
                severity: None,
                position: None,
                thread_id: None,
                summary: None,
                disposition: None,
            }],
        ),
        NOW + 20,
    );

    let version = store
        .transact(|tx| tx.work(&work))
        .unwrap()
        .unwrap()
        .version;
    let decision = handle_command(
        &store,
        &config(),
        &acknowledge(
            "resume",
            CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                work_id: work.clone(),
                expected_work_version: version,
                execution_id: e1.clone(),
                note: None,
            },
        ),
        NOW + 30,
    )
    .unwrap();
    assert!(matches!(decision, CommandDecision::Accepted { .. }));
    assert!(
        store
            .transact(|tx| workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 30))
            .unwrap()
            .is_none(),
        "the covered head must not mint the recorded re-review"
    );
    let suppressed = store.transact(|tx| tx.execution(&e1)).unwrap().unwrap();
    assert_eq!(suppressed.state, ExecutionState::Waiting);
    assert_eq!(suppressed.next_role, None);
    assert_eq!(
        suppressed.review_rounds_used, 0,
        "the suppressed mint charged nothing"
    );
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty()
    );

    // Legitimate re-review is untouched: the head moves, the arm
    // re-evaluates, and its dispatch mints the review the uncovered
    // target owes — the same `admit_queued` family, charged exactly
    // once.
    emit_fact(
        &store,
        &work,
        ObservationFact::ChangeHead {
            change: change(),
            head: rev("sha-2"),
        },
        NOW + 50,
    );
    arm_review(&store, &config(), &request(None, "sha-2"), NOW + 60).unwrap();
    service(&store, NOW + 60 + DEBOUNCE as i64);
    let rearmed = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(rearmed.state, ArmState::Armed);
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert!(
        pending
            .iter()
            .any(|r| r.role == InvocationRole::Review && r.execution_id == e1),
        "the moved head's review mints: {pending:?}"
    );
    let minted = store.transact(|tx| tx.execution(&e1)).unwrap().unwrap();
    assert_eq!(
        minted.review_rounds_used, 1,
        "only the genuinely new head's review charges a round"
    );
}

/// The bound ship's terminal class carries forward: a successor minted
/// over a `Succeeded` ship discharges `Succeeded` under
/// `review_discharged` — the Work stays `Completed`, and no
/// `confirmed_failure` Attention is manufactured for a ship that did
/// not fail (#618).
#[test]
fn a_discharge_over_a_succeeded_ship_preserves_the_completion() {
    let store = store();
    let (work, e1) = submit(&store, "d2-succeeded");
    bind_change(&store, &work);
    seed_prior_ship(&store, &work, &e1, "sha-1");
    store
        .transact(|tx| {
            let mut e = tx.execution(&e1)?.unwrap();
            e.state = ExecutionState::Succeeded;
            e.terminal_code = Some("succeeded".into());
            e.outcome = Some(Outcome {
                state: ExecutionState::Succeeded,
                code: Some("succeeded".into()),
                detail: Some("ship completed".into()),
                evidence_refs: vec![],
                recorded_seq: 0,
            });
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: ExecutionState::Waiting,
            })
        })
        .unwrap();

    arm_review(
        &store,
        &config(),
        &request(Some(&format!("work/{}", work.0)), "sha-1"),
        NOW + 10,
    )
    .unwrap();
    service(&store, NOW + 10 + DEBOUNCE as i64);
    let arm = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(arm.state, ArmState::Armed);
    let e2 = arm.armed_execution_id.clone().unwrap();
    resolve_armed_review(
        &store,
        &e2,
        &arm.armed_request_id.clone().unwrap(),
        "review-1",
    );
    emit_fact(&store, &work, review_fact("sha-1"), NOW + 20);

    let report = workloop_core::work::sweep(&store, &config(), NOW + 30).unwrap();
    let settled = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert_eq!(
        settled.state,
        ExecutionState::Succeeded,
        "the discharge preserves the succeeded ship's outcome, never a manufactured failure: {settled:?} {report:?}"
    );
    assert_eq!(settled.terminal_code.as_deref(), Some("review_discharged"));
    assert_eq!(
        settled.outcome.as_ref().map(|o| o.state.clone()),
        Some(ExecutionState::Succeeded)
    );
    assert_eq!(
        workloop_core::projection::phase_of(&settled, &[]),
        workloop_core::projection::WorkPhase::Completed,
        "the Work's phase stays Completed"
    );

    // The release tail applies under every terminal class: the
    // successor's slot is freed and no `budget` RecoveryDecision is
    // recorded — nothing here spent a bound.
    let holders = store.transact(|tx| tx.slot_holders()).unwrap();
    assert!(
        holders.iter().all(|(id, _)| id != &e2),
        "the discharged successor holds no slot: {holders:?}"
    );
    let decisions = store.transact(|tx| tx.recovery_decisions(&work)).unwrap();
    assert!(
        decisions.iter().all(|d| d.classification != "budget"),
        "a discharge spends no bound: {decisions:?}"
    );

    let attention = store
        .transact(|tx| workloop_core::projection::attention(tx, Some(&work), NOW + 40))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value: views, .. } = attention else {
        panic!("attention query must resolve")
    };
    assert!(
        views.iter().all(|v| v.reason != "confirmed_failure"),
        "a succeeded ship owes no retry/repair decision: {views:?}"
    );

    // The class propagates through a chain: a moved head arms a fresh
    // successor bound to the discharged one — its carried outcome is
    // `Succeeded/review_discharged`, so the second discharge preserves
    // the same class instead of degrading to `Failed`.
    emit_fact(
        &store,
        &work,
        ObservationFact::ChangeHead {
            change: change(),
            head: rev("sha-2"),
        },
        NOW + 50,
    );
    let outcome = arm_review(&store, &config(), &request(None, "sha-2"), NOW + 60).unwrap();
    assert!(
        matches!(outcome, ArmOutcome::Recorded { .. }),
        "{outcome:?}"
    );
    service(&store, NOW + 60 + DEBOUNCE as i64);
    let rearmed = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(rearmed.state, ArmState::Armed);
    let e3 = rearmed.armed_execution_id.clone().unwrap();
    assert_ne!(e3, e2, "the moved head arms a chained successor");
    resolve_armed_review(
        &store,
        &e3,
        &rearmed.armed_request_id.clone().unwrap(),
        "review-2",
    );
    emit_fact(&store, &work, review_fact("sha-2"), NOW + 70);
    let report = workloop_core::work::sweep(&store, &config(), NOW + 80).unwrap();
    let chained = store.transact(|tx| tx.execution(&e3)).unwrap().unwrap();
    assert_eq!(
        chained.state,
        ExecutionState::Succeeded,
        "the chained discharge preserves the inherited class: {chained:?} {report:?}"
    );
    assert_eq!(chained.terminal_code.as_deref(), Some("review_discharged"));
}

/// The c10 contract (#910): a `Cancelled` ship is not a contract-
/// eligible terminal state for a review successor (`docs/review-arming.md`
/// D3 lists succeeded/failed only). The arm gate closes the arm with
/// `work_cancelled`, mints no successor and no Review request, and the
/// Work's stopped phase carries no `confirmed_failure` Attention.
#[test]
fn a_discharge_over_a_cancelled_ship_keeps_the_stopped_phase() {
    let store = store();
    let (work, e1) = submit(&store, "d2-cancelled");
    bind_change(&store, &work);
    seed_prior_ship(&store, &work, &e1, "sha-1");
    store
        .transact(|tx| {
            let mut e = tx.execution(&e1)?.unwrap();
            e.state = ExecutionState::Cancelled;
            e.terminal_code = Some("cancelled".into());
            e.outcome = Some(Outcome {
                state: ExecutionState::Cancelled,
                code: Some("cancelled".into()),
                detail: Some("operator cancelled".into()),
                evidence_refs: vec![],
                recorded_seq: 0,
            });
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: ExecutionState::Waiting,
            })
        })
        .unwrap();

    arm_review(
        &store,
        &config(),
        &request(Some(&format!("work/{}", work.0)), "sha-1"),
        NOW + 10,
    )
    .unwrap();
    service(&store, NOW + 10 + DEBOUNCE as i64);
    let arm = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(arm.state, ArmState::Skipped, "{arm:?}");
    assert_eq!(arm.closed_reason.as_deref(), Some("work_cancelled"));
    let executions = store.transact(|tx| tx.executions_for_work(&work)).unwrap();
    assert_eq!(
        executions.len(),
        1,
        "a cancelled ship never mints a review successor: {executions:?}"
    );
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "no review request mints for the cancelled ship"
    );
    assert_eq!(
        workloop_core::projection::phase_of(&executions[0], &[]),
        workloop_core::projection::WorkPhase::Stopped,
        "the Work's stopped phase is preserved"
    );

    let attention = store
        .transact(|tx| workloop_core::projection::attention(tx, Some(&work), NOW + 40))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value: views, .. } = attention else {
        panic!("attention query must resolve")
    };
    assert!(
        views.iter().all(|v| v.reason != "confirmed_failure"),
        "a cancelled ship owes no failure decision: {views:?}"
    );
}

/// The retry hole in mint-time capture: when the armed review vehicle
/// itself fails before discharge (invocation/budget/automatic time),
/// `decide_retry` mints the next Execution with
/// `previous_execution_outcome = the failed attempt's outcome` — not
/// the bound ship's. The discharge must still settle the retried
/// vehicle in the bound ship's class, resolved from the arm ledger's
/// durable binding (#618, shadow verdict c38e83ff).
#[test]
fn a_retried_review_arm_successor_preserves_the_bound_ships_class() {
    let store = store();
    let (work, e1) = submit(&store, "d3-retried");
    bind_change(&store, &work);
    seed_prior_ship(&store, &work, &e1, "sha-1");
    store
        .transact(|tx| {
            let mut e = tx.execution(&e1)?.unwrap();
            e.state = ExecutionState::Succeeded;
            e.terminal_code = Some("succeeded".into());
            e.outcome = Some(Outcome {
                state: ExecutionState::Succeeded,
                code: Some("succeeded".into()),
                detail: Some("ship completed".into()),
                evidence_refs: vec![],
                recorded_seq: 0,
            });
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: ExecutionState::Waiting,
            })
        })
        .unwrap();

    arm_review(
        &store,
        &config(),
        &request(Some(&format!("work/{}", work.0)), "sha-1"),
        NOW + 10,
    )
    .unwrap();
    service(&store, NOW + 10 + DEBOUNCE as i64);
    let arm = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(arm.state, ArmState::Armed);
    let e2 = arm.armed_execution_id.clone().unwrap();

    // The review vehicle itself fails before the round seals — the
    // operator-visible confirmed_failure path the reviewer named. The
    // settle mirrors `fail_terminal`: slot, reservations, and issue
    // claims release with the terminal commit.
    let e2_state = store
        .transact(|tx| tx.execution(&e2))
        .unwrap()
        .unwrap()
        .state;
    store
        .transact(|tx| {
            let mut e = tx.execution(&e2)?.unwrap();
            e.state = ExecutionState::Failed;
            e.terminal_code = Some("invocation_failed".into());
            e.outcome = Some(Outcome {
                state: ExecutionState::Failed,
                code: Some("invocation_failed".into()),
                detail: Some("review invocation failed".into()),
                evidence_refs: vec![],
                recorded_seq: 0,
            });
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: e2_state,
            })?;
            tx.apply(&Effect::ReleaseSlot {
                execution_id: e2.clone(),
            })?;
            let keys = tx
                .reservations()?
                .iter()
                .map(|r| r.resource_key.clone())
                .collect::<Vec<_>>();
            tx.apply(&Effect::DeleteReservations {
                resource_keys: keys,
                holder: ReservationHolder::Execution {
                    execution_id: e2.clone(),
                },
            })?;
            tx.apply(&Effect::ReleaseIssueClaims {
                work_id: work.clone(),
            })
        })
        .unwrap();

    // The operator retries the Work: the successor carries the failed
    // attempt's outcome in its input — the generic decide_retry
    // semantic — and the widened unarmed default routes it back
    // through Review.
    let version = store
        .transact(|tx| tx.work(&work))
        .unwrap()
        .unwrap()
        .version;
    let decision = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "d3-retry".into(),
            body: CommandBody::Retry {
                work_id: work.clone(),
                expected_work_version: version,
                expected_execution_id: e2.clone(),
            },
        },
        NOW + 20,
    )
    .unwrap();
    assert!(
        matches!(decision, CommandDecision::Accepted { .. }),
        "the retry must be accepted: {decision:?}"
    );
    let e3 = store
        .transact(|tx| tx.executions_for_work(&work))
        .unwrap()
        .into_iter()
        .last()
        .unwrap()
        .id
        .clone();
    assert_ne!(e3, e2);

    // Drive the retried vehicle through admission and its review, then
    // seal the round: the discharge must settle the bound ship's class
    // even though the retried input names the failed attempt.
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e3, NOW + 25)?.is_some(),
                "the retried review_arm successor re-admits on the review lane"
            );
            Ok(())
        })
        .unwrap();
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    let review_request = requests
        .iter()
        .find(|r| r.execution_id == e3)
        .expect("a review request for the retried successor");
    assert_eq!(review_request.role, InvocationRole::Review);
    resolve_armed_review(&store, &e3, &review_request.request_id, "review-2");
    emit_fact(&store, &work, review_fact("sha-1"), NOW + 30);

    let report = workloop_core::work::sweep(&store, &config(), NOW + 40).unwrap();
    let settled = store.transact(|tx| tx.execution(&e3)).unwrap().unwrap();
    assert_eq!(
        settled.state,
        ExecutionState::Succeeded,
        "the retried vehicle discharges in the bound ship's class, not its failed attempt's: {settled:?} {report:?}"
    );
    assert_eq!(settled.terminal_code.as_deref(), Some("review_discharged"));
    assert_eq!(
        workloop_core::projection::phase_of(&settled, &[]),
        workloop_core::projection::WorkPhase::Completed,
        "the Work stays Completed across the retry"
    );

    let attention = store
        .transact(|tx| workloop_core::projection::attention(tx, Some(&work), NOW + 50))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value: views, .. } = attention else {
        panic!("attention query must resolve")
    };
    assert!(
        views.iter().all(|v| v.reason != "confirmed_failure"),
        "a discharged retry over a succeeded ship owes no failure decision: {views:?}"
    );
}

// --- r7-D1: discharge is terminal for the arm's obligation (#622) ---

/// The operator/automation `retry` command against the Work's current
/// Execution — the generic failed-execution retry path the r7 churn rode.
fn retry_command(
    store: &SqliteStore,
    key: &str,
    work: &WorkId,
    execution: &ExecutionId,
) -> CommandDecision {
    let version = store
        .transact(|tx| tx.work(work))
        .unwrap()
        .expect("work exists")
        .version;
    handle_command(
        store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: key.into(),
            body: CommandBody::Retry {
                work_id: work.clone(),
                expected_work_version: version,
                expected_execution_id: execution.clone(),
            },
        },
        NOW + 200,
    )
    .unwrap()
}

/// Pending `retry` recovery intents bound to this Execution — the other
/// half of the churn path: a discharge must never schedule one.
fn pending_retry_intents(store: &SqliteStore, execution: &ExecutionId) -> Vec<RecoveryIntent> {
    store
        .transact(|tx| {
            Ok(tx
                .recovery_intents()?
                .into_iter()
                .filter(|i| {
                    i.execution_id.as_ref() == Some(execution)
                        && i.kind == "retry"
                        && i.state == RecoveryIntentState::Pending
                })
                .collect())
        })
        .unwrap()
}

/// The r7-D1 wedge (#622): a `failed`-class discharge — the bound ship
/// failed, so the successor settles `Failed`/`review_discharged` — fed
/// the generic failed-execution retry path, minting a successor that
/// re-discharged on the still-sealed round, `failed` again, retried
/// again (live arm-5: e-4…e-40). The discharge must be terminal for
/// the arm's obligation: no `retry` intent scheduled at settle, and
/// `decide_retry` refuses the discharged Execution as a successor
/// source.
#[test]
fn a_review_discharged_execution_never_produces_a_retry_successor() {
    let store = store();
    let (work, e1) = submit(&store, "d4");
    bind_change(&store, &work);
    seed_prior_ship(&store, &work, &e1, "sha-1");
    emit_fact(
        &store,
        &work,
        ObservationFact::Assessment {
            invocation_id: None,
            target: lane_target("sha-1"),
            set_digest: "invariants".into(),
            complete: true,
            items: vec![AssessmentItem {
                id: "tests-pass".into(),
                verdict: AssessmentVerdict::Inconclusive,
                refs: vec![],
            }],
        },
        NOW + 1,
    );
    workloop_core::work::sweep(&store, &config(), NOW + 5).unwrap();
    assert_eq!(
        store
            .transact(|tx| tx.execution(&e1))
            .unwrap()
            .unwrap()
            .state,
        ExecutionState::Failed
    );

    arm_review(
        &store,
        &config(),
        &request(Some(&format!("work/{}", work.0)), "sha-1"),
        NOW + 10,
    )
    .unwrap();
    service(&store, NOW + 10 + DEBOUNCE as i64);
    let arm = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(arm.state, ArmState::Armed);
    let e2 = arm.armed_execution_id.clone().unwrap();

    // While the vehicle is live it owns the lane: the bound ship is
    // not yet an admissible retry target.
    let premature = retry_command(&store, "d4-ship-retry-live", &work, &e1);
    assert!(
        matches!(
            &premature,
            CommandDecision::Rejected {
                reason: RejectionCode::Ineligible,
                evidence,
                ..
            } if evidence.iter().any(|e| e.contains("not the current Execution"))
        ),
        "a live vehicle keeps the ship unreachable: {premature:?}"
    );

    resolve_armed_review(
        &store,
        &e2,
        &arm.armed_request_id.clone().unwrap(),
        "review-1",
    );
    emit_fact(&store, &work, review_fact("sha-1"), NOW + 20);
    workloop_core::work::sweep(&store, &config(), NOW + 30).unwrap();
    let settled = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert_eq!(settled.state, ExecutionState::Failed, "{settled:?}");
    assert_eq!(settled.terminal_code.as_deref(), Some("review_discharged"));

    // The settle schedules no `retry` recovery intent — nothing is left
    // pending to re-drive the discharged Execution.
    assert!(
        pending_retry_intents(&store, &e2).is_empty(),
        "a review_discharged settle schedules no retry intent"
    );

    // And it surfaces the bound ship's confirmed failure: the ship is
    // the failure that still owes a decision, and retry naming it is
    // admissible once the vehicle discharges — the derivation's
    // "eligible retry or repair decision" condition holds on the ship.
    let attention = store
        .transact(|tx| workloop_core::projection::attention(tx, Some(&work), NOW + 40))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value: views, .. } = attention else {
        panic!("attention query must resolve")
    };
    let ship_failure = views
        .iter()
        .find(|v| v.reason == "confirmed_failure")
        .unwrap_or_else(|| panic!("the bound ship's confirmed failure surfaces: {views:?}"));
    assert!(
        ship_failure.next_action.contains(&e1.0),
        "the attention names the bound ship as the retry target: {ship_failure:?}"
    );

    // The generic failed-execution retry path refuses the discharged
    // Execution: this acceptance is what minted the churn's successors.
    // The evidence pins the discharge-terminal admission, not the
    // confirmed-failed one.
    let decision = retry_command(&store, "d4-retry", &work, &e2);
    assert!(
        matches!(
            &decision,
            CommandDecision::Rejected {
                reason: RejectionCode::Ineligible,
                evidence,
                ..
            } if evidence.iter().any(|e| e.contains("review_discharged Execution is terminal"))
        ),
        "a review_discharged Execution is terminal for the arm's obligation: {decision:?}"
    );

    // And the bound-ship admission opens for the ledger-resolved id
    // only: under a discharged current, any other Execution id is
    // still not the retry source.
    let foreign = retry_command(
        &store,
        "d4-retry-foreign",
        &work,
        &ExecutionId("e-foreign".into()),
    );
    assert!(
        matches!(
            &foreign,
            CommandDecision::Rejected {
                reason: RejectionCode::Ineligible,
                evidence,
                ..
            } if evidence.iter().any(|e| e.contains("not the current Execution"))
        ),
        "a non-bound id is refused under a discharged current: {foreign:?}"
    );

    // Repeated settle/recovery/service passes mint no chain — the
    // obligations the discharge closed never re-open.
    workloop_core::work::sweep(&store, &config(), NOW + 40).unwrap();
    let scan = workloop_core::work::consume_due_recovery_intents(
        &store,
        &config(),
        &mut || NOW + 40,
        None,
        None,
        16,
    )
    .unwrap();
    assert!(
        scan.consumed == 0 && pending_retry_intents(&store, &e2).is_empty(),
        "no intent fires for a discharged Execution: {scan:?}"
    );
    service(&store, NOW + 40);
    workloop_core::work::sweep(&store, &config(), NOW + 50).unwrap();
    let executions = store.transact(|tx| tx.executions_for_work(&work)).unwrap();
    assert_eq!(
        executions.len(),
        2,
        "no successor chain across repeated passes: {executions:?}"
    );
    assert_eq!(executions.last().unwrap().id, e2);

    // Head coverage is preserved: the discharged arm's sealed round
    // still covers the head — a re-emitted event is a coverage skip and
    // the ledger keeps no open obligation for the discharged arm.
    let outcome = arm_review(&store, &config(), &request(None, "sha-1"), NOW + 60).unwrap();
    assert!(
        matches!(outcome, ArmOutcome::Skipped { .. }),
        "the discharged round still covers the head: {outcome:?}"
    );
    assert!(
        open_arm(&store).is_none(),
        "no open arm obligation remains after discharge"
    );
    let executions = store.transact(|tx| tx.executions_for_work(&work)).unwrap();
    assert_eq!(executions.len(), 2, "{executions:?}");

    // The failed bound ship is the retryable failure the vehicle's
    // refusal made unreachable: once the vehicle is discharged, a
    // retry naming the ship is admitted and mints a producing
    // successor — a fresh ship that earns a fresh head (and a fresh
    // arm), never another review vehicle on the sealed round.
    let ship_retry = retry_command(&store, "d4-ship-retry", &work, &e1);
    let CommandDecision::Accepted {
        effect: CommandEffect::ExecutionCreated { execution_id },
        ..
    } = &ship_retry
    else {
        panic!("the bound ship's retry is admitted: {ship_retry:?}")
    };
    let ship = store.transact(|tx| tx.execution(&e1)).unwrap().unwrap();
    let retried = store
        .transact(|tx| tx.execution(execution_id))
        .unwrap()
        .unwrap();
    assert_eq!(
        retried.input.input, ship.input.input,
        "the successor carries the ship's input, not the vehicle's"
    );
    assert_eq!(
        retried
            .input
            .previous_execution_outcome
            .as_ref()
            .and_then(|o| o.code.as_deref()),
        ship.outcome.as_ref().and_then(|o| o.code.as_deref()),
        "the successor's prior outcome is the failed ship's"
    );
    assert_eq!(retried.ordinal, settled.ordinal + 1);
    let executions = store.transact(|tx| tx.executions_for_work(&work)).unwrap();
    assert_eq!(executions.len(), 3, "{executions:?}");
}

/// The e-41 shape: a discharge over a `succeeded` ship settles
/// `Succeeded`/`review_discharged` — `decide_retry`'s discharge-terminal
/// admission refuses it ahead of the confirmed-failed one, so the
/// refusal names the discharge, and repeated passes mint nothing
/// (#622).
#[test]
fn a_review_discharged_successor_over_a_succeeded_ship_mints_no_retry_successor() {
    let store = store();
    let (work, e1) = submit(&store, "d5");
    bind_change(&store, &work);
    seed_prior_ship(&store, &work, &e1, "sha-1");
    store
        .transact(|tx| {
            let mut e = tx.execution(&e1)?.unwrap();
            e.state = ExecutionState::Succeeded;
            e.terminal_code = Some("succeeded".into());
            e.outcome = Some(Outcome {
                state: ExecutionState::Succeeded,
                code: Some("succeeded".into()),
                detail: Some("ship completed".into()),
                evidence_refs: vec![],
                recorded_seq: 0,
            });
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: ExecutionState::Waiting,
            })
        })
        .unwrap();

    arm_review(
        &store,
        &config(),
        &request(Some(&format!("work/{}", work.0)), "sha-1"),
        NOW + 10,
    )
    .unwrap();
    service(&store, NOW + 10 + DEBOUNCE as i64);
    let arm = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(arm.state, ArmState::Armed);
    let e2 = arm.armed_execution_id.clone().unwrap();
    resolve_armed_review(
        &store,
        &e2,
        &arm.armed_request_id.clone().unwrap(),
        "review-1",
    );
    emit_fact(&store, &work, review_fact("sha-1"), NOW + 20);
    workloop_core::work::sweep(&store, &config(), NOW + 30).unwrap();
    let settled = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert_eq!(settled.state, ExecutionState::Succeeded, "{settled:?}");
    assert_eq!(settled.terminal_code.as_deref(), Some("review_discharged"));

    assert!(
        pending_retry_intents(&store, &e2).is_empty(),
        "a review_discharged settle schedules no retry intent"
    );
    let decision = retry_command(&store, "d5-retry", &work, &e2);
    assert!(
        matches!(
            &decision,
            CommandDecision::Rejected {
                reason: RejectionCode::Ineligible,
                evidence,
                ..
            } if evidence.iter().any(|e| e.contains("review_discharged Execution is terminal"))
        ),
        "the discharge-terminal admission refuses a review_discharged Execution in any class: {decision:?}"
    );

    // Repeated passes over the discharged obligation mint nothing.
    workloop_core::work::sweep(&store, &config(), NOW + 40).unwrap();
    let scan = workloop_core::work::consume_due_recovery_intents(
        &store,
        &config(),
        &mut || NOW + 40,
        None,
        None,
        16,
    )
    .unwrap();
    service(&store, NOW + 40);
    workloop_core::work::sweep(&store, &config(), NOW + 50).unwrap();
    let executions = store.transact(|tx| tx.executions_for_work(&work)).unwrap();
    assert_eq!(
        executions.len(),
        2,
        "no successor chain across repeated passes: {executions:?} {scan:?}"
    );

    // The bound ship itself succeeded — there is no confirmed failure
    // to retry, so naming it refuses under the confirmed-failed
    // admission rather than the discharge one, and the Work derives
    // no `confirmed_failure` Attention.
    let ship_retry = retry_command(&store, "d5-ship-retry", &work, &e1);
    assert!(
        matches!(
            &ship_retry,
            CommandDecision::Rejected {
                reason: RejectionCode::Ineligible,
                evidence,
                ..
            } if evidence.iter().any(|e| e.contains("confirmed failed"))
        ),
        "a succeeded bound ship owes no retry: {ship_retry:?}"
    );
    let attention = store
        .transact(|tx| workloop_core::projection::attention(tx, Some(&work), NOW + 40))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value: views, .. } = attention else {
        panic!("attention query must resolve")
    };
    assert!(
        views.iter().all(|v| v.reason != "confirmed_failure"),
        "a non-failed bound ship derives no confirmed_failure: {views:?}"
    );
}

/// The unresolved edge of the same contract: a `Failed`/
/// `review_discharged` vehicle whose `arm_id` resolves to no bound
/// ship has nothing actionable to name — it derives no
/// `confirmed_failure`, and a retry naming the would-be ship refuses
/// as not the current Execution.
#[test]
fn a_failed_discharge_without_a_resolvable_bound_ship_derives_no_confirmed_failure() {
    let store = store();
    let (work, e1) = submit(&store, "d6");
    bind_change(&store, &work);
    seed_prior_ship(&store, &work, &e1, "sha-1");
    emit_fact(
        &store,
        &work,
        ObservationFact::Assessment {
            invocation_id: None,
            target: lane_target("sha-1"),
            set_digest: "invariants".into(),
            complete: true,
            items: vec![AssessmentItem {
                id: "tests-pass".into(),
                verdict: AssessmentVerdict::Inconclusive,
                refs: vec![],
            }],
        },
        NOW + 1,
    );
    workloop_core::work::sweep(&store, &config(), NOW + 5).unwrap();
    assert_eq!(
        store
            .transact(|tx| tx.execution(&e1))
            .unwrap()
            .unwrap()
            .state,
        ExecutionState::Failed
    );

    arm_review(
        &store,
        &config(),
        &request(Some(&format!("work/{}", work.0)), "sha-1"),
        NOW + 10,
    )
    .unwrap();
    service(&store, NOW + 10 + DEBOUNCE as i64);
    let arm = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(arm.state, ArmState::Armed);
    let e2 = arm.armed_execution_id.clone().unwrap();
    resolve_armed_review(
        &store,
        &e2,
        &arm.armed_request_id.clone().unwrap(),
        "review-1",
    );
    emit_fact(&store, &work, review_fact("sha-1"), NOW + 20);
    workloop_core::work::sweep(&store, &config(), NOW + 30).unwrap();
    let settled = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert_eq!(settled.state, ExecutionState::Failed, "{settled:?}");
    assert_eq!(settled.terminal_code.as_deref(), Some("review_discharged"));

    // Strip the vehicle's arm binding — the ledger can no longer
    // resolve which ship the discharge carried.
    store
        .transact(|tx| {
            let mut e = tx.execution(&e2)?.unwrap();
            e.input.input["arm_id"] = serde_json::json!("unknown-arm");
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: ExecutionState::Failed,
            })
        })
        .unwrap();

    // Nothing actionable exists to name: no confirmed_failure
    // Attention, and a retry naming the would-be ship refuses as not
    // the current Execution.
    let attention = store
        .transact(|tx| workloop_core::projection::attention(tx, Some(&work), NOW + 40))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value: views, .. } = attention else {
        panic!("attention query must resolve")
    };
    assert!(
        views.iter().all(|v| v.reason != "confirmed_failure"),
        "an unresolvable bound ship derives no confirmed_failure: {views:?}"
    );
    let ship_retry = retry_command(&store, "d6-ship-retry", &work, &e1);
    assert!(
        matches!(
            &ship_retry,
            CommandDecision::Rejected {
                reason: RejectionCode::Ineligible,
                evidence,
                ..
            } if evidence.iter().any(|e| e.contains("not the current Execution"))
        ),
        "no bound ship resolves, so the ship stays unreachable: {ship_retry:?}"
    );
}

/// A fresh arm binds `executions.last()` — a discharged vehicle while
/// no producing Execution is active — so a chained discharge carries
/// an intermediate review vehicle as its bound "ship". The retryable
/// failure is the producing ship at the end of the bound chain:
/// Attention anchors on it and `retry` naming it is admitted, while
/// the intermediate vehicle stays terminal.
#[test]
fn a_discharged_chain_resolves_retry_and_attention_to_the_producing_ship() {
    let store = store();
    let (work, e1) = submit(&store, "d7");
    bind_change(&store, &work);
    seed_prior_ship(&store, &work, &e1, "sha-1");
    emit_fact(
        &store,
        &work,
        ObservationFact::Assessment {
            invocation_id: None,
            target: lane_target("sha-1"),
            set_digest: "invariants".into(),
            complete: true,
            items: vec![AssessmentItem {
                id: "tests-pass".into(),
                verdict: AssessmentVerdict::Inconclusive,
                refs: vec![],
            }],
        },
        NOW + 1,
    );
    workloop_core::work::sweep(&store, &config(), NOW + 5).unwrap();
    assert_eq!(
        store
            .transact(|tx| tx.execution(&e1))
            .unwrap()
            .unwrap()
            .state,
        ExecutionState::Failed
    );

    arm_review(
        &store,
        &config(),
        &request(Some(&format!("work/{}", work.0)), "sha-1"),
        NOW + 10,
    )
    .unwrap();
    service(&store, NOW + 10 + DEBOUNCE as i64);
    let arm = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(arm.state, ArmState::Armed);
    let e2 = arm.armed_execution_id.clone().unwrap();
    resolve_armed_review(
        &store,
        &e2,
        &arm.armed_request_id.clone().unwrap(),
        "review-1",
    );
    emit_fact(&store, &work, review_fact("sha-1"), NOW + 20);
    workloop_core::work::sweep(&store, &config(), NOW + 30).unwrap();
    let settled = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert_eq!(settled.state, ExecutionState::Failed, "{settled:?}");
    assert_eq!(settled.terminal_code.as_deref(), Some("review_discharged"));

    // A fresh head re-arms while the lane is dead: the new arm binds
    // the last execution — the discharged vehicle itself. The host's
    // observed head moves with the event (#626: the decision-time
    // coverage re-check binds the resolved live head — without the
    // `sha-2` ChangeHead the dispatch would still resolve `sha-1`,
    // which the sealed round already covers).
    emit_fact(
        &store,
        &work,
        ObservationFact::ChangeHead {
            change: change(),
            head: rev("sha-2"),
        },
        NOW + 35,
    );
    arm_review(
        &store,
        &config(),
        &request(Some(&format!("work/{}", work.0)), "sha-2"),
        NOW + 40,
    )
    .unwrap();
    service(&store, NOW + 40 + DEBOUNCE as i64);
    let chained_arm = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(chained_arm.state, ArmState::Armed);
    assert_eq!(
        chained_arm.bound_execution_id.as_ref(),
        Some(&e2),
        "the fresh arm binds the discharged vehicle: {chained_arm:?}"
    );
    let e3 = chained_arm.armed_execution_id.clone().unwrap();
    resolve_armed_review(
        &store,
        &e3,
        &chained_arm.armed_request_id.clone().unwrap(),
        "review-2",
    );
    emit_fact(&store, &work, review_fact("sha-2"), NOW + 50);
    workloop_core::work::sweep(&store, &config(), NOW + 60).unwrap();
    let settled = store.transact(|tx| tx.execution(&e3)).unwrap().unwrap();
    assert_eq!(settled.state, ExecutionState::Failed, "{settled:?}");
    assert_eq!(settled.terminal_code.as_deref(), Some("review_discharged"));

    // The chained discharge surfaces the producing ship's confirmed
    // failure, not the intermediate vehicle's — the ship is the
    // retryable target at the end of the bound chain.
    let attention = store
        .transact(|tx| workloop_core::projection::attention(tx, Some(&work), NOW + 70))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value: views, .. } = attention else {
        panic!("attention query must resolve")
    };
    let ship_failure = views
        .iter()
        .find(|v| v.reason == "confirmed_failure")
        .unwrap_or_else(|| panic!("the producing ship's confirmed failure surfaces: {views:?}"));
    assert!(
        ship_failure.next_action.contains(&e1.0),
        "the attention names the producing ship, not the vehicle: {ship_failure:?}"
    );

    // The intermediate vehicle is itself discharged and stays
    // terminal; retrying the Work names the producing ship and mints
    // a producing successor.
    let vehicle_retry = retry_command(&store, "d7-retry-vehicle", &work, &e2);
    assert!(
        matches!(
            &vehicle_retry,
            CommandDecision::Rejected {
                reason: RejectionCode::Ineligible,
                ..
            }
        ),
        "an intermediate discharged vehicle is never the retry source: {vehicle_retry:?}"
    );
    let ship_retry = retry_command(&store, "d7-ship-retry", &work, &e1);
    let CommandDecision::Accepted {
        effect: CommandEffect::ExecutionCreated { execution_id },
        ..
    } = &ship_retry
    else {
        panic!("the producing ship's retry is admitted through the chain: {ship_retry:?}")
    };
    let ship = store.transact(|tx| tx.execution(&e1)).unwrap().unwrap();
    let retried = store
        .transact(|tx| tx.execution(execution_id))
        .unwrap()
        .unwrap();
    assert_eq!(
        retried.input.input, ship.input.input,
        "the successor carries the producing ship's input, not a vehicle's"
    );
    let executions = store.transact(|tx| tx.executions_for_work(&work)).unwrap();
    assert_eq!(executions.len(), 4, "{executions:?}");
}

// --- r8: coverage landing while an arm holds open closes it (#626) ---

/// The r8 defect (#626): arm-1 armed a remote Review on the ship's
/// published head; while that review was still in flight — its request
/// consumed with no invocation row landed yet, so the head carried no
/// coverage — the same head re-delivered and arm-2 recorded `pending`
/// (r8 seq-299). The sibling review's complete round then sealed
/// inside arm-2's quiet window and the vehicle discharged
/// `review_discharged` (seq-370). Without a decision-time coverage
/// re-check, arm-2's `armed` decision minted a second vehicle and a
/// second remote Review on the already-covered head (seq-391).
#[test]
fn a_pending_arm_closes_covered_once_the_sibling_review_seals_its_head() {
    let store = store();
    let (work, e1) = submit(&store, "r8");
    bind_change(&store, &work);
    seed_prior_ship(&store, &work, &e1, "sha-1");
    emit_fact(
        &store,
        &work,
        ObservationFact::Assessment {
            invocation_id: None,
            target: lane_target("sha-1"),
            set_digest: "invariants".into(),
            complete: true,
            items: vec![AssessmentItem {
                id: "tests-pass".into(),
                verdict: AssessmentVerdict::Inconclusive,
                refs: vec![],
            }],
        },
        NOW + 1,
    );
    workloop_core::work::sweep(&store, &config(), NOW + 5).unwrap();
    assert_eq!(
        store
            .transact(|tx| tx.execution(&e1))
            .unwrap()
            .unwrap()
            .state,
        ExecutionState::Failed
    );

    // arm-1 arms the review-only successor on the published head.
    arm_review(
        &store,
        &config(),
        &request(Some(&format!("work/{}", work.0)), "sha-1"),
        NOW + 10,
    )
    .unwrap();
    service(&store, NOW + 10 + DEBOUNCE as i64);
    let arm1 = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(arm1.state, ArmState::Armed);
    let e2 = arm1.armed_execution_id.clone().unwrap();
    let request_id = arm1.armed_request_id.clone().unwrap();

    // The remote review is in flight: its request is consumed but no
    // invocation row has landed, so the head carries no coverage and
    // the same-head re-delivery legally records arm-2 pending.
    store
        .transact(|tx| {
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: request_id.clone(),
            })
        })
        .unwrap();
    let outcome = arm_review(&store, &config(), &request(None, "sha-1"), NOW + 20).unwrap();
    let ArmOutcome::Recorded { arm_id: arm2_id } = outcome else {
        panic!("a same-head re-delivery inside the coverage gap records: {outcome:?}")
    };

    // The sibling review reports and its complete round seals inside
    // arm-2's quiet window; the vehicle discharges on it.
    resolve_armed_review(&store, &e2, &request_id, "review-1");
    emit_fact(&store, &work, review_fact("sha-1"), NOW + 30);
    workloop_core::work::sweep(&store, &config(), NOW + 40).unwrap();
    let settled = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert_eq!(
        settled.terminal_code.as_deref(),
        Some("review_discharged"),
        "{settled:?}"
    );

    // The decision-time re-check closes arm-2 covered: no armed
    // decision, no successor vehicle, no second remote Review request.
    let report = service(&store, NOW + DEBOUNCE as i64);
    assert_eq!(report.armed, 0, "{report:?}");
    assert_eq!(report.skipped, 1, "{report:?}");
    let arm2 = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(arm2.arm_id, arm2_id);
    assert_eq!(arm2.state, ArmState::Skipped);
    assert_eq!(arm2.closed_reason.as_deref(), Some("covered"));
    let ds: Vec<String> = decisions(&store, &arm2_id)
        .iter()
        .map(|d| d.decision.clone())
        .collect();
    let ds: Vec<&str> = ds.iter().map(String::as_str).collect();
    assert!(
        ds.contains(&"recorded") && ds.contains(&"skipped"),
        "{ds:?}"
    );
    let executions = store.transact(|tx| tx.executions_for_work(&work)).unwrap();
    assert_eq!(
        executions.len(),
        2,
        "no second vehicle mints on the covered head: {executions:?}"
    );
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "no second remote Review request mints"
    );

    // The discharged coverage still holds at record time too: a
    // re-emitted head event is a coverage skip, and no open arm
    // obligation remains for the sealed head.
    let outcome = arm_review(&store, &config(), &request(None, "sha-1"), NOW + 60).unwrap();
    assert!(
        matches!(outcome, ArmOutcome::Skipped { ref reason, .. } if reason == "covered"),
        "{outcome:?}"
    );
    assert!(open_arm(&store).is_none());
}

/// The deferred half of the same defect: arm-2 records while the
/// sibling's vehicle is still live and defers `producer_live`; the
/// sealed round and the discharge land while it holds open. A
/// `deferred` arm re-evaluates on every event-driven and timed pass —
/// each re-evaluation must re-check coverage, not only liveness.
#[test]
fn a_deferred_arm_closes_covered_once_the_sibling_review_discharges() {
    let store = store();
    let (work, e1) = submit(&store, "r8-deferred");
    bind_change(&store, &work);
    seed_prior_ship(&store, &work, &e1, "sha-1");
    emit_fact(
        &store,
        &work,
        ObservationFact::Assessment {
            invocation_id: None,
            target: lane_target("sha-1"),
            set_digest: "invariants".into(),
            complete: true,
            items: vec![AssessmentItem {
                id: "tests-pass".into(),
                verdict: AssessmentVerdict::Inconclusive,
                refs: vec![],
            }],
        },
        NOW + 1,
    );
    workloop_core::work::sweep(&store, &config(), NOW + 5).unwrap();

    arm_review(
        &store,
        &config(),
        &request(Some(&format!("work/{}", work.0)), "sha-1"),
        NOW + 10,
    )
    .unwrap();
    service(&store, NOW + 10 + DEBOUNCE as i64);
    let arm1 = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(arm1.state, ArmState::Armed);
    let e2 = arm1.armed_execution_id.clone().unwrap();
    let request_id = arm1.armed_request_id.clone().unwrap();

    // The review is in flight — request consumed, no invocation row —
    // and the vehicle is mid-run. The same-head re-delivery records
    // arm-2 past its quiet window, so it defers `producer_live` on the
    // live vehicle immediately.
    store
        .transact(|tx| {
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: request_id.clone(),
            })
        })
        .unwrap();
    set_execution_state(&store, &e2, ExecutionState::Ready, ExecutionState::Running);
    let outcome = arm_review(&store, &config(), &request(None, "sha-1"), NOW + 320).unwrap();
    let ArmOutcome::Deferred {
        arm_id: arm2_id,
        reason: ArmHold::ProducerLive,
    } = outcome
    else {
        panic!("the live vehicle defers the second arm: {outcome:?}")
    };

    // The sibling review reports, its complete round seals, and the
    // vehicle discharges — coverage lands while arm-2 holds open.
    resolve_armed_review(&store, &e2, &request_id, "review-1");
    emit_fact(&store, &work, review_fact("sha-1"), NOW + 330);
    workloop_core::work::sweep(&store, &config(), NOW + 340).unwrap();
    let settled = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert_eq!(
        settled.terminal_code.as_deref(),
        Some("review_discharged"),
        "{settled:?}"
    );

    // Coverage closed arm-2 the moment the round sealed; repeated
    // service passes mint nothing further.
    let report = service(&store, NOW + 400);
    assert_eq!(report.armed, 0, "{report:?}");
    let arm2 = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(arm2.arm_id, arm2_id);
    assert_eq!(arm2.state, ArmState::Skipped);
    assert_eq!(arm2.closed_reason.as_deref(), Some("covered"));
    let executions = store.transact(|tx| tx.executions_for_work(&work)).unwrap();
    assert_eq!(
        executions.len(),
        2,
        "no second vehicle mints on the covered head: {executions:?}"
    );
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty()
    );
    assert!(open_arm(&store).is_none());
}

/// The over-suppression guard: coverage binds the *resolved* head at
/// decision time, so an arm whose head moved past the covered revision
/// still evaluates and arms normally.
#[test]
fn a_pending_arm_retargeted_to_a_moved_head_still_arms() {
    let store = store();
    let (work, execution) = submit(&store, "r8-move");
    bind_change(&store, &work);
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Queued,
        ExecutionState::Waiting,
    );

    // The arm records on `aaa`; a complete round seals on `aaa` during
    // its quiet window — coverage exists for the old head only.
    arm_review(&store, &config(), &request(None, "aaa"), NOW).unwrap();
    emit_fact(&store, &work, review_fact("aaa"), NOW + 10);

    // The head moves to `bbb`: the open arm re-targets it, and the old
    // head's coverage must not suppress the moved head's evaluation.
    emit_fact(
        &store,
        &work,
        ObservationFact::ChangeHead {
            change: change(),
            head: rev("bbb"),
        },
        NOW + 20,
    );
    let outcome = arm_review(&store, &config(), &request(None, "bbb"), NOW + 30).unwrap();
    assert!(
        matches!(outcome, ArmOutcome::Recorded { .. }),
        "the moved head supersedes the open arm in place: {outcome:?}"
    );

    service(&store, NOW + DEBOUNCE as i64 + 30);
    let arm = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(arm.state, ArmState::Armed);
    assert_eq!(
        arm.resolved_head,
        Some(rev("bbb")),
        "the arm dispatches on the moved head — old-head coverage never suppresses it"
    );
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert!(
        requests
            .iter()
            .any(|r| r.role == InvocationRole::Review && r.execution_id == execution),
        "the moved head mints its Review normally: {requests:?}"
    );
}

/// The backstop the #626 re-check must never defeat: the reconciler
/// enumerates the live head and arms it while recording the
/// enumeration itself as the verified `ChangeHead` — nothing else
/// polls a lane with no live Execution — so a stale observation still
/// naming the sealed revision can pin neither the arm's resolved head
/// nor the dispatch-side target onto the covered revision.
#[test]
fn a_reconciler_arm_past_a_stale_observation_still_arms() {
    let store = store();
    let (work, execution) = submit(&store, "r8-backstop");
    bind_change(&store, &work);
    seed_prior_ship(&store, &work, &execution, "sha-1");

    // A complete round seals `sha-1`; the lane then dies — the last
    // ChangeHead still names `sha-1` and nothing fresher lands.
    emit_fact(&store, &work, review_fact("sha-1"), NOW + 10);

    // The coverage scan enumerates the moved head `sha-2` — the emit
    // branch records the enumeration as the verified observation and
    // emits the arm it owes.
    let report = store
        .transact(|tx| {
            scan_repository_coverage(
                tx,
                &config(),
                &repo(),
                &[ObservedPull {
                    change: change(),
                    head: rev("sha-2"),
                }],
                &ScanBounds {
                    max_repositories_per_tick: 4,
                    max_pulls_per_repository: 16,
                },
                NOW + 30,
                None,
                &mut || NOW + 30,
            )
        })
        .unwrap();
    assert_eq!(
        report.armed, 1,
        "the uncovered head emits an arm: {report:?}"
    );

    service(&store, NOW + 30 + DEBOUNCE as i64);
    let arm = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(
        arm.state,
        ArmState::Armed,
        "the enumerated head owes its review — old-head coverage must not suppress it: {arm:?}"
    );
    assert_eq!(arm.resolved_head, Some(rev("sha-2")));
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert!(
        requests.iter().any(|r| r.role == InvocationRole::Review),
        "the enumerated head mints its Review: {requests:?}"
    );

    // The same evidence the arm resolved to drives the dispatch side:
    // `current_target` derives the enumerated head, so the minted
    // review binds it — never the stale, already-sealed revision.
    let target = store
        .transact(|tx| workloop_core::work::current_target(tx, &work))
        .unwrap()
        .expect("the lane work has a diff target");
    assert_eq!(target.head, rev("sha-2"));
}

/// The record-side companion: an emit that enumerates the head while
/// the change is still unbound records it unattributed — a lane work's
/// `current_target` reads only subject-bound observations, so the
/// evidence must be re-recorded once the change gains its binding.
/// The dedup key is therefore (head, subject), not head alone: a scan
/// whose newest observation names the same head *for this work*
/// records nothing.
#[test]
fn a_reconciler_emitted_head_is_resubjected_once_the_change_gains_a_lane_binding() {
    let store = store();
    let (work, _execution) = submit(&store, "r8-resubject");

    let scan = |at: i64| {
        store
            .transact(|tx| {
                scan_repository_coverage(
                    tx,
                    &config(),
                    &repo(),
                    &[ObservedPull {
                        change: change(),
                        head: rev("sha-2"),
                    }],
                    &ScanBounds {
                        max_repositories_per_tick: 4,
                        max_pulls_per_repository: 16,
                    },
                    at,
                    None,
                    &mut || at,
                )
            })
            .unwrap()
    };
    let subject_heads = |store: &workloop_store::sqlite::SqliteStore| {
        store
            .transact(|tx| tx.observations_for_work(&work))
            .unwrap()
            .iter()
            .filter_map(|o| match &o.fact {
                ObservationFact::ChangeHead { head, .. } => Some(head.clone()),
                _ => None,
            })
            .collect::<Vec<_>>()
    };

    // Unbound at emit time: the record lands unattributed and never
    // reaches the work's subject-bound read.
    scan(NOW + 30);
    assert!(
        subject_heads(&store).is_empty(),
        "an unattributed record must not reach the work's read: {:?}",
        subject_heads(&store)
    );

    // Still unbound past the revisit bound: the first eval stamps the
    // deferral, the bound-elapsed pass drops the arm, and the head's
    // coverage falls to recorded failure — the next emit for it is
    // what re-runs the record.
    service(&store, NOW + 30 + DEBOUNCE as i64);
    service(&store, NOW + 30 + DEBOUNCE as i64 + REVISIT as i64 + 10);
    assert_eq!(
        arms_for_change(&store).into_iter().last().unwrap().state,
        ArmState::Dropped
    );

    // The change gains its lane binding: the applied open receipt
    // lands — the intent carries the normalized `ChangeOpened` effect
    // `resolve_change_work` attributes on, and the work-scoped receipt
    // observation proves the open for `applied_opened_change`.
    bind_change(&store, &work);
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-open".into(),
                    work_id: work.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: publisher(),
                    action: HostAction::OpenChangeRequest {
                        source_branch: format!("work/{}", work.0),
                        target_branch: "main".into(),
                        title: work.0.clone(),
                        body: String::new(),
                    },
                    payload_digest: "test".into(),
                    status: HostActionStatus::Applied,
                    authenticated_actor: None,
                    effects: vec![NormalizedEffectFact::ChangeOpened {
                        change: change(),
                        head: rev("sha-1"),
                        source_branch: format!("work/{}", work.0),
                        target_branch: "main".into(),
                    }],
                    created_seq: 0,
                },
            })?;
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(work.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::HostActionResult {
                        action_id: "act-open".into(),
                        authenticated_actor: Some(publisher()),
                        status: HostActionStatus::Applied,
                        effects: vec![NormalizedEffectFact::ChangeOpened {
                            change: change(),
                            head: rev("sha-1"),
                            source_branch: format!("work/{}", work.0),
                            target_branch: "main".into(),
                        }],
                    },
                    observed_unix_seconds: NOW + 40,
                },
            })
        })
        .unwrap();

    // The next emit for the same head re-records subject-bound — the
    // earlier row's subject (None) differs from the resolved work.
    let rescan = NOW + 30 + DEBOUNCE as i64 + REVISIT as i64 + 20;
    scan(rescan);
    assert_eq!(
        subject_heads(&store),
        vec![rev("sha-2")],
        "the work's subject-bound read must see the enumerated head"
    );
    let target = store
        .transact(|tx| workloop_core::work::current_target(tx, &work))
        .unwrap()
        .expect("the lane work has a diff target");
    assert_eq!(target.head, rev("sha-2"));

    // Boundedness lives in the entry's dedup: a claim at the same
    // stamp is a replay and writes nothing — the scan path is covered
    // here only through the open arm, so drive the entry directly.
    let mut req = request(None, "sha-2");
    req.emitted_at_unix_seconds = Some(rescan);
    arm_review(&store, &config(), &req, rescan + 60).unwrap();
    assert_eq!(
        subject_heads(&store),
        vec![rev("sha-2")],
        "a same-stamp replay of the claim appends nothing"
    );

    // A fresher claim of the same head is new attestation and records
    // again — an older row must not stand in for a fresh claim, or a
    // delayed write for another head could slide into the gap.
    req.emitted_at_unix_seconds = Some(rescan + 60);
    arm_review(&store, &config(), &req, rescan + 60).unwrap();
    assert_eq!(subject_heads(&store).len(), 2);
}

/// The dedup must never suppress a *fresher* claim for the arm's own
/// head: a same-(head, subject) observation older than the claim is
/// stale attestation, not coverage for it. Suppressing it leaves the
/// ledger behind the arm's head-claim anchor — a delayed delivery for
/// a different head stamped inside the gap then becomes the newest
/// observation while the arm keeps resolving its own head, and the
/// minted review binds the covered revision.
#[test]
fn a_fresher_claim_is_never_suppressed_by_an_older_same_head_observation() {
    let store = store();
    let (work, execution) = submit(&store, "r8-gap");
    bind_change(&store, &work);
    seed_prior_ship(&store, &work, &execution, "sha-1");
    emit_fact(&store, &work, review_fact("sha-1"), NOW + 10);

    // The head moves to sha-2 — the lane's poll records it while the
    // Execution is still live, then the lane dies.
    emit_fact(
        &store,
        &work,
        ObservationFact::ChangeHead {
            change: change(),
            head: rev("sha-2"),
        },
        NOW + 20,
    );

    // A webhook emit re-asserts sha-2 at a newer claim time: the arm
    // opens on it, and the claim must record even though the newest
    // observation already names (sha-2, work) — that row is older.
    let mut req = request(None, "sha-2");
    req.emitted_at_unix_seconds = Some(NOW + 30);
    arm_review(&store, &config(), &req, NOW + 30).unwrap();

    // A delayed delivery for the covered sha-1 lands, emitted between
    // the stale observation and the fresh claim.
    let mut req = request(None, "sha-1");
    req.emitted_at_unix_seconds = Some(NOW + 25);
    arm_review(&store, &config(), &req, NOW + 50).unwrap();

    service(&store, NOW + 50 + DEBOUNCE as i64);
    let arm = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(arm.state, ArmState::Armed);
    assert_eq!(arm.resolved_head, Some(rev("sha-2")));
    let target = store
        .transact(|tx| workloop_core::work::current_target(tx, &work))
        .unwrap()
        .expect("the lane work has a diff target");
    assert_eq!(
        target.head,
        rev("sha-2"),
        "the delayed sha-1 claim must not slide past the arm's recorded head"
    );
}

/// The webhook sibling of `a_reconciler_arm_past_a_stale_observation_still_arms`:
/// `deliver_pull_request_event` emits the arm with the delivered head but
/// records no `ChangeHead` of its own — the shared emit entry records the
/// claimed head at its claim time so a dead lane's stale observation can
/// pin neither the arm's resolved head nor the dispatch-side target onto
/// the covered revision.
#[test]
fn a_webhook_arm_past_a_stale_observation_still_arms_the_delivered_head() {
    let store = store();
    let (work, execution) = submit(&store, "r8-webhook");
    bind_change(&store, &work);
    seed_prior_ship(&store, &work, &execution, "sha-1");

    // A complete round seals `sha-1`; the lane then dies — the last
    // ChangeHead still names `sha-1` and nothing fresher lands.
    emit_fact(&store, &work, review_fact("sha-1"), NOW + 10);

    // GitHub delivers `pull_request.synchronize` for `sha-2`: the
    // delivered head is host-attested evidence — the emit records it
    // stamped at its claim time.
    let mut req = request(None, "sha-2");
    req.emitted_at_unix_seconds = Some(NOW + 30);
    arm_review(&store, &config(), &req, NOW + 30).unwrap();

    service(&store, NOW + 30 + DEBOUNCE as i64);
    let arm = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(
        arm.state,
        ArmState::Armed,
        "the delivered head owes its review — old-head coverage must not suppress it: {arm:?}"
    );
    assert_eq!(arm.resolved_head, Some(rev("sha-2")));

    // The same evidence the arm resolved to drives the dispatch side:
    // `current_target` derives the delivered head, so the minted
    // review binds it — never the stale, already-sealed revision.
    let target = store
        .transact(|tx| workloop_core::work::current_target(tx, &work))
        .unwrap()
        .expect("the lane work has a diff target");
    assert_eq!(target.head, rev("sha-2"));
}

/// Claim-time stamping keeps a delayed delivery from outranking fresher
/// evidence: a stale `synchronize` for the already-covered `sha-1`
/// records its claim at its emit time, so the newer `sha-2` observation
/// stays the dispatch-side target — an ingest-time stamp would regress
/// it onto the superseded revision.
#[test]
fn a_delayed_event_for_an_older_head_never_regresses_the_dispatch_target() {
    let store = store();
    let (work, execution) = submit(&store, "r8-delayed");
    bind_change(&store, &work);
    seed_prior_ship(&store, &work, &execution, "sha-1");

    emit_fact(&store, &work, review_fact("sha-1"), NOW + 10);
    // The lane's newer head is already observed…
    emit_fact(
        &store,
        &work,
        ObservationFact::ChangeHead {
            change: change(),
            head: rev("sha-2"),
        },
        NOW + 20,
    );

    // …then a delayed delivery for the old head lands, emitted before
    // the sha-2 observation was recorded.
    let mut req = request(None, "sha-1");
    req.emitted_at_unix_seconds = Some(NOW + 15);
    let outcome = arm_review(&store, &config(), &req, NOW + 50).unwrap();
    assert!(
        matches!(outcome, ArmOutcome::Skipped { .. }),
        "the stale claim names covered evidence: {outcome:?}"
    );

    // The stale claim is still recorded — stamped at its claim time,
    // so it stays evidence for its own revision without outranking
    // sha-2.
    let sha1_stamps = |store: &SqliteStore| {
        store
            .transact(|tx| {
                Ok(tx
                    .all_observations()?
                    .iter()
                    .filter(|o| {
                        matches!(&o.fact, ObservationFact::ChangeHead { head, .. } if *head == rev("sha-1"))
                            && o.subject_work_id.as_ref() == Some(&work)
                    })
                    .map(|o| o.observed_unix_seconds)
                    .collect::<Vec<_>>())
            })
            .unwrap()
    };
    assert_eq!(sha1_stamps(&store), vec![NOW, NOW + 15]);

    // A redelivery of the same stale claim appends nothing — an
    // equally-fresh (head, subject) record already attests it.
    arm_review(&store, &config(), &req, NOW + 60).unwrap();
    assert_eq!(sha1_stamps(&store), vec![NOW, NOW + 15]);

    let target = store
        .transact(|tx| workloop_core::work::current_target(tx, &work))
        .unwrap()
        .expect("the lane work has a diff target");
    assert_eq!(target.head, rev("sha-2"));
}

/// An open arm retargeted by a newer claim records the retargeted head
/// as subject-bound evidence in the same entry — after the supersede,
/// the dispatch side's `current_target` derives the head the arm now
/// resolves to, not the claim it was first recorded on.
#[test]
fn a_superseded_arms_retargeted_head_reaches_the_dispatch_side() {
    let store = store();
    let (work, execution) = submit(&store, "r8-retarget");
    bind_change(&store, &work);
    seed_prior_ship(&store, &work, &execution, "sha-1");
    emit_fact(&store, &work, review_fact("sha-1"), NOW + 10);

    // The arm records on `sha-2`; a newer delivery retargets it to
    // `sha-3` in place.
    let mut req = request(None, "sha-2");
    req.emitted_at_unix_seconds = Some(NOW + 30);
    arm_review(&store, &config(), &req, NOW + 30).unwrap();
    let mut req = request(None, "sha-3");
    req.emitted_at_unix_seconds = Some(NOW + 40);
    arm_review(&store, &config(), &req, NOW + 40).unwrap();

    service(&store, NOW + 40 + DEBOUNCE as i64);
    let arm = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(arm.state, ArmState::Armed);
    assert_eq!(arm.event_head, rev("sha-3"));
    assert_eq!(arm.resolved_head, Some(rev("sha-3")));
    let target = store
        .transact(|tx| workloop_core::work::current_target(tx, &work))
        .unwrap()
        .expect("the lane work has a diff target");
    assert_eq!(
        target.head,
        rev("sha-3"),
        "the retargeted head, not the superseded claim"
    );
}

/// The symmetric freshness case: a ChangeHead observation recorded
/// *after* the arm's own head claim is genuinely newer evidence and
/// resolves the arm — the event head only wins against observations
/// that predate the claim.
#[test]
fn an_arm_resolves_to_an_observation_newer_than_its_head_claim() {
    let store = store();
    let (work, execution) = submit(&store, "r8-fresher-obs");
    bind_change(&store, &work);
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Queued,
        ExecutionState::Waiting,
    );

    let mut req = request(None, "aaa");
    req.emitted_at_unix_seconds = Some(NOW + 10);
    arm_review(&store, &config(), &req, NOW + 10).unwrap();

    // The host moves the head after the arm's claim: the observation
    // stamped later than `last_head_update` outranks `event_head`.
    emit_fact(
        &store,
        &work,
        ObservationFact::ChangeHead {
            change: change(),
            head: rev("bbb"),
        },
        NOW + 20,
    );

    service(&store, NOW + 20 + DEBOUNCE as i64);
    let arm = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(arm.state, ArmState::Armed);
    assert_eq!(
        arm.resolved_head,
        Some(rev("bbb")),
        "the newer observation resolves the arm: {arm:?}"
    );
}

// --- final pass: coordinator restart with the review lane in flight (#386) ---

/// The acceptance restart case: the Work sits Review-waiting — the arm
/// armed its vehicle, the review request is consumed, and a Review
/// Invocation is still `running` — when the coordinator stops. A new
/// store on the same persistent db resumes processing: the
/// Review-waiting state persists verbatim, stale-head review evidence
/// does not discharge the lane, the in-flight review's sealed round
/// on the target head does, and repeated resume sweeps mint no
/// duplicate Review request, invocation, or writer.
#[test]
fn a_restart_during_review_waiting_resumes_without_duplicate_review_mints() {
    let dir = std::env::temp_dir().join(format!("workloop-arming-restart-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("workloop.db");

    let (work, e2, request_id) = {
        let store = SqliteStore::open(&db, 1).unwrap();
        let (work, e1) = submit(&store, "restart-review");
        bind_change(&store, &work);
        seed_prior_ship(&store, &work, &e1, "sha-1");
        emit_fact(
            &store,
            &work,
            ObservationFact::Assessment {
                invocation_id: None,
                target: lane_target("sha-1"),
                set_digest: "invariants".into(),
                complete: true,
                items: vec![AssessmentItem {
                    id: "tests-pass".into(),
                    verdict: AssessmentVerdict::Inconclusive,
                    refs: vec![],
                }],
            },
            NOW + 1,
        );
        workloop_core::work::sweep(&store, &config(), NOW + 5).unwrap();
        assert_eq!(
            store
                .transact(|tx| tx.execution(&e1))
                .unwrap()
                .unwrap()
                .state,
            ExecutionState::Failed
        );

        arm_review(
            &store,
            &config(),
            &request(Some(&format!("work/{}", work.0)), "sha-1"),
            NOW + 10,
        )
        .unwrap();
        service(&store, NOW + 10 + DEBOUNCE as i64);
        let arm1 = arms_for_change(&store).into_iter().last().unwrap();
        assert_eq!(arm1.state, ArmState::Armed);
        let e2 = arm1.armed_execution_id.clone().unwrap();
        let request_id = arm1.armed_request_id.clone().unwrap();

        // The remote review is in flight at restart time: the request
        // consumed, a Review Invocation `running`, the vehicle live.
        store
            .transact(|tx| {
                tx.apply(&Effect::MarkRequestConsumed {
                    request_id: request_id.clone(),
                })?;
                tx.apply(&Effect::InsertInvocation {
                    invocation: Invocation {
                        id: InvocationId("review-1".into()),
                        request_id: request_id.clone(),
                        execution_id: e2.clone(),
                        role: InvocationRole::Review,
                        state: InvocationState::Running,
                        process_identity: None,
                        required_artifacts: vec![],
                        evidence_refs: vec![],
                        descendants: vec![],
                    },
                })
            })
            .unwrap();
        set_execution_state(&store, &e2, ExecutionState::Ready, ExecutionState::Running);
        (work, e2, request_id)
    };
    // The first store is dropped — the coordinator is stopped.

    // A new coordinator instance opens the SAME persistent db.
    let store = SqliteStore::open(&db, 1).unwrap();

    // Pre-restart state persisted verbatim: the Work, the armed arm
    // and its Review-waiting vehicle, the consumed request and the
    // still-running writer, and the published target head.
    assert!(store.transact(|tx| tx.work(&work)).unwrap().is_some());
    let arm1 = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(arm1.state, ArmState::Armed, "{arm1:?}");
    assert_eq!(arm1.armed_execution_id.as_ref(), Some(&e2));
    assert_eq!(arm1.armed_request_id.as_deref(), Some(request_id.as_str()));
    let vehicle = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert_eq!(vehicle.state, ExecutionState::Running, "{vehicle:?}");
    let writers = store
        .transact(|tx| tx.invocations_for_execution(&e2))
        .unwrap();
    assert_eq!(writers.len(), 1, "{writers:?}");
    assert_eq!(writers[0].state, InvocationState::Running);
    assert!(writers[0].state.is_unresolved_writer());
    assert!(
        store
            .transact(|tx| Ok(tx.all_observations()?.iter().any(|o| matches!(
                &o.fact,
                ObservationFact::ChangeHead { head, .. } if head.object == "sha-1"
            ))))
            .unwrap(),
        "the published target head persists across the restart"
    );

    // Normal resume processing mints nothing new — no duplicate
    // request, no second writer, no fresh execution or arm.
    let counts = |store: &SqliteStore| {
        store
            .transact(|tx| {
                Ok((
                    tx.executions_for_work(&work)?.len(),
                    tx.pending_requests()?.len(),
                    tx.invocations_for_execution(&e2)?.len(),
                    tx.arms_for_change(&repo(), change().change_request.as_str())?
                        .len(),
                ))
            })
            .unwrap()
    };
    let before = counts(&store);
    workloop_core::work::sweep(&store, &config(), NOW + 50).unwrap();
    service(&store, NOW + 50);
    assert_eq!(counts(&store), before, "resume sweeps mint nothing new");

    // Stale-head review evidence must not count: a complete round on a
    // superseded revision leaves the lane still owing its review.
    emit_fact(&store, &work, review_fact("sha-stale"), NOW + 60);
    workloop_core::work::sweep(&store, &config(), NOW + 70).unwrap();
    let vehicle = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert!(
        !vehicle.state.is_terminal(),
        "stale-head evidence must not discharge the lane: {vehicle:?}"
    );

    // The in-flight review reports: its writer resolves, the vehicle
    // returns to waiting on evidence, and the complete round on the
    // target head discharges the lane.
    store
        .transact(|tx| {
            let mut invocation = tx
                .invocations_for_execution(&e2)?
                .into_iter()
                .next()
                .expect("the review writer exists");
            invocation.state = InvocationState::Done;
            tx.apply(&Effect::UpdateInvocation {
                invocation,
                expected_state: InvocationState::Running,
            })
        })
        .unwrap();
    set_execution_state(
        &store,
        &e2,
        ExecutionState::Running,
        ExecutionState::Waiting,
    );
    emit_fact(&store, &work, review_fact("sha-1"), NOW + 80);
    workloop_core::work::sweep(&store, &config(), NOW + 90).unwrap();
    let settled = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert_eq!(
        settled.terminal_code.as_deref(),
        Some("review_discharged"),
        "the target-head round discharges the lane after restart: {settled:?}"
    );
    let rounds = store.transact(|tx| tx.rounds_for_work(&work)).unwrap();
    assert!(
        rounds
            .iter()
            .any(|r| r.target.head == rev("sha-1") && r.completeness == "complete"),
        "the discharging round binds the target head: {rounds:?}"
    );

    // Extra sweeps post-settle mint nothing further.
    let before = counts(&store);
    workloop_core::work::sweep(&store, &config(), NOW + 100).unwrap();
    service(&store, NOW + 100);
    workloop_core::work::sweep(&store, &config(), NOW + 110).unwrap();
    service(&store, NOW + 110);
    assert_eq!(
        counts(&store),
        before,
        "post-settle sweeps mint nothing new"
    );
    assert!(open_arm(&store).is_none());

    let _ = std::fs::remove_dir_all(&dir);
}

/// The other half of the restart case (#386): the Work sits
/// Review-waiting — the vehicle Execution is `Waiting` with its Review
/// request issued but not yet consumed, so no review for the head has
/// started — when the coordinator stops. A reopened store on the same
/// db resumes processing: exactly ONE Review request exists for the
/// head (no re-issue), stale-head evidence does not complete the
/// waiting transition, the target-head round discharges the lane, and
/// repeated sweeps mint no duplicate request/invocation/writer.
#[test]
fn a_restart_while_waiting_for_an_unstarted_review_mints_no_duplicate_request() {
    let dir = std::env::temp_dir().join(format!(
        "workloop-arming-restart-waiting-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("workloop.db");

    let (work, e2, request_id) = {
        let store = SqliteStore::open(&db, 1).unwrap();
        let (work, e1) = submit(&store, "restart-waiting");
        bind_change(&store, &work);
        seed_prior_ship(&store, &work, &e1, "sha-1");
        emit_fact(
            &store,
            &work,
            ObservationFact::Assessment {
                invocation_id: None,
                target: lane_target("sha-1"),
                set_digest: "invariants".into(),
                complete: true,
                items: vec![AssessmentItem {
                    id: "tests-pass".into(),
                    verdict: AssessmentVerdict::Inconclusive,
                    refs: vec![],
                }],
            },
            NOW + 1,
        );
        workloop_core::work::sweep(&store, &config(), NOW + 5).unwrap();

        arm_review(
            &store,
            &config(),
            &request(Some(&format!("work/{}", work.0)), "sha-1"),
            NOW + 10,
        )
        .unwrap();
        service(&store, NOW + 10 + DEBOUNCE as i64);
        let arm1 = arms_for_change(&store).into_iter().last().unwrap();
        assert_eq!(arm1.state, ArmState::Armed);
        let e2 = arm1.armed_execution_id.clone().unwrap();
        let request_id = arm1.armed_request_id.clone().unwrap();

        // The vehicle sits `Waiting` on the review lane with the
        // request issued but unconsumed — no review for the head has
        // started or completed.
        set_execution_state(&store, &e2, ExecutionState::Ready, ExecutionState::Waiting);
        let vehicle = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
        assert_eq!(vehicle.state, ExecutionState::Waiting, "{vehicle:?}");
        assert!(
            store
                .transact(|tx| tx.invocations_for_execution(&e2))
                .unwrap()
                .is_empty(),
            "no review invocation started for the head"
        );
        let pending = store.transact(|tx| tx.pending_requests()).unwrap();
        assert_eq!(pending.len(), 1, "{pending:?}");
        assert_eq!(pending[0].request_id, request_id);
        assert!(
            store
                .transact(|tx| tx.rounds_for_work(&work))
                .unwrap()
                .is_empty(),
            "no review round exists for the head"
        );
        (work, e2, request_id)
    };
    // The first store is dropped — the coordinator is stopped.

    // A new coordinator instance opens the SAME persistent db.
    let store = SqliteStore::open(&db, 1).unwrap();

    // The Review-waiting state persisted: armed arm and vehicle, the
    // `Waiting` execution, the still-pending request, no writer.
    let arm1 = arms_for_change(&store).into_iter().last().unwrap();
    assert_eq!(arm1.state, ArmState::Armed, "{arm1:?}");
    assert_eq!(arm1.armed_execution_id.as_ref(), Some(&e2));
    let vehicle = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert_eq!(vehicle.state, ExecutionState::Waiting, "{vehicle:?}");

    // Normal resume processing: arm evaluation + sweep mint no
    // duplicate — exactly ONE Review request exists for the head.
    let counts = |store: &SqliteStore| {
        store
            .transact(|tx| {
                Ok((
                    tx.executions_for_work(&work)?.len(),
                    tx.pending_requests()?.len(),
                    tx.invocations_for_execution(&e2)?.len(),
                    tx.arms_for_change(&repo(), change().change_request.as_str())?
                        .len(),
                ))
            })
            .unwrap()
    };
    let before = counts(&store);
    service(&store, NOW + 50);
    workloop_core::work::sweep(&store, &config(), NOW + 50).unwrap();
    service(&store, NOW + 55);
    workloop_core::work::sweep(&store, &config(), NOW + 55).unwrap();
    assert_eq!(counts(&store), before, "resume sweeps mint nothing new");
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(
        pending.len(),
        1,
        "exactly one Review request was ever issued for the head: {pending:?}"
    );
    assert_eq!(pending[0].request_id, request_id);

    // Stale-head review evidence does not complete the waiting
    // transition: the lane still owes the review of the target head.
    emit_fact(&store, &work, review_fact("sha-stale"), NOW + 60);
    workloop_core::work::sweep(&store, &config(), NOW + 70).unwrap();
    let vehicle = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert!(
        !vehicle.state.is_terminal(),
        "stale-head evidence must not complete the waiting transition: {vehicle:?}"
    );

    // The issued review runs and reports: request consumed, writer
    // done, the complete round on the target head discharges the lane.
    store
        .transact(|tx| {
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: request_id.clone(),
            })?;
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("review-1".into()),
                    request_id: request_id.clone(),
                    execution_id: e2.clone(),
                    role: InvocationRole::Review,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })
        })
        .unwrap();
    emit_fact(&store, &work, review_fact("sha-1"), NOW + 80);
    workloop_core::work::sweep(&store, &config(), NOW + 90).unwrap();
    let settled = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    assert_eq!(
        settled.terminal_code.as_deref(),
        Some("review_discharged"),
        "the target-head round completes the waiting transition: {settled:?}"
    );
    let rounds = store.transact(|tx| tx.rounds_for_work(&work)).unwrap();
    assert!(
        rounds
            .iter()
            .any(|r| r.target.head == rev("sha-1") && r.completeness == "complete"),
        "the completing round binds the target head: {rounds:?}"
    );

    // Extra sweeps post-settle mint nothing further.
    let before = counts(&store);
    workloop_core::work::sweep(&store, &config(), NOW + 100).unwrap();
    service(&store, NOW + 100);
    workloop_core::work::sweep(&store, &config(), NOW + 110).unwrap();
    service(&store, NOW + 110);
    assert_eq!(
        counts(&store),
        before,
        "post-settle sweeps mint nothing new"
    );
    assert!(open_arm(&store).is_none());

    let _ = std::fs::remove_dir_all(&dir);
}
