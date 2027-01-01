//! The §6 coverage scan contract over the review-arm ledger
//! (`docs/review-arming.md` §3, §6, D7, #322), ported onto the
//! producer-liveness gate's arm ledger (#311):
//!
//! - the scan classifies each `(change, head)` into the §6 classes —
//!   the arm ledger for every change, sealed rounds for owned ones —
//!   and emits at most one arm per uncovered head through the same
//!   `arm_review` entry every producer uses;
//! - a re-observed `superseded`/`dropped` head classifies `failed`
//!   and re-arms under the bound; an open arm retargets to the live
//!   head the enumeration asserts;
//! - the scan bounds enumeration by pull limit and deadline, rotates
//!   its least-recently-serviced cursor, and records per-head coverage
//!   evidence;
//! - a `dropped{arm_bound}` arm for an owned change surfaces
//!   Attention against the owning Work through the bound Work's
//!   recovery ledger.
//!
//! The ledger mechanics themselves (the one-open-arm index, the
//! `expected_seq` CAS, delivery dedup, the `arm_review` decision
//! vocabulary, the D4 revisit bound) are #311's surface and covered in
//! `review_arming.rs`; this file pins the scan.
//!
//! Two ordering notes against the old ingest-slice ledger: the emit
//! path checks an open arm *before* head coverage, so a re-emit for a
//! covered head while another head holds the open arm retargets the
//! open arm in place (the gate's own ordering, unchanged by the scan
//! port); and the D7 bound lives inside `evaluate` — a scan emit lands
//! inside the quiet window as `recorded`, and the bound bite arrives
//! at the service pass as a `dropped{arm_bound}` arm row.

use workloop_core::arm::*;
use workloop_core::command::*;
use workloop_core::coverage::*;
use workloop_core::domain::*;
use workloop_core::identity::*;
use workloop_core::observation::*;
use workloop_core::store::*;
use workloop_core::work::{HostTemplate, WorkloopConfig, handle_command, handle_observation};
use workloop_store::sqlite::SqliteStore;

const NOW: i64 = 1_700_000_000;
const DEBOUNCE: u64 = 300;

fn host() -> HostInstanceId {
    HostInstanceId::trusted("test-host")
}

fn repo() -> RepositoryRef {
    RepositoryRef::new(host(), RepositoryId::trusted("local-repo"))
}

fn other_repo() -> RepositoryRef {
    RepositoryRef::new(host(), RepositoryId::trusted("other-repo"))
}

fn rev(object: &str) -> CommitRevision {
    CommitRevision::new(repo(), object).unwrap()
}

fn change(id: &str, display: u64) -> ChangeRequestRef {
    ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted(id),
        display_number: Some(display),
    }
}

fn pull(id: &str, display: u64, object: &str) -> ObservedPull {
    ObservedPull {
        change: change(id, display),
        head: rev(object),
    }
}

/// A reconciler emit for the enumerated live head — the request the
/// scan submits (no delivery, no branch evidence, `now` as the stamp).
fn request(change: &ChangeRequestRef, head: &CommitRevision) -> ArmRequest {
    ArmRequest {
        change: change.clone(),
        event_head: head.clone(),
        source: ArmSource::Reconciler,
        author: None,
        delivery: None,
        emitted_at_unix_seconds: Some(NOW),
        source_branch: None,
        target_branch: None,
        base: None,
        target_revision: None,
    }
}

/// An emit already past the quiet window — the gate evaluates it in
/// the same transaction, so the D7 bound bites at emit time.
fn due_request(change: &ChangeRequestRef, head: &CommitRevision) -> ArmRequest {
    let mut req = request(change, head);
    req.emitted_at_unix_seconds = Some(NOW - DEBOUNCE as i64 - 1);
    req
}

fn arm_now(store: &SqliteStore, request: &ArmRequest) -> ArmOutcome {
    arm_review(store, &config(), request, NOW).unwrap()
}

fn arm_now_bounded(store: &SqliteStore, request: &ArmRequest, max_arms: u32) -> ArmOutcome {
    let mut config = config();
    config.policy.max_review_arms_per_change = max_arms;
    arm_review(store, &config, request, NOW).unwrap()
}

fn arms_of(store: &SqliteStore, change: &ChangeRequestRef) -> Vec<ReviewArm> {
    store
        .transact(|tx| tx.arms_for_change(&change.repository, change.change_request.as_str()))
        .unwrap()
}

fn open_arm(store: &SqliteStore, change: &ChangeRequestRef) -> Option<ReviewArm> {
    store
        .transact(|tx| tx.open_arm(&change.repository, change.change_request.as_str()))
        .unwrap()
}

fn coverage_of(store: &SqliteStore, repository: &RepositoryRef) -> Vec<ReviewCoverage> {
    store.transact(|tx| tx.review_coverage(repository)).unwrap()
}

fn scan(
    store: &SqliteStore,
    repository: &RepositoryRef,
    pulls: &[ObservedPull],
    max_pulls: usize,
    deadline: Option<i64>,
) -> CoverageScanReport {
    scan_with(store, &config(), repository, pulls, max_pulls, deadline)
}

fn scan_with(
    store: &SqliteStore,
    config: &WorkloopConfig,
    repository: &RepositoryRef,
    pulls: &[ObservedPull],
    max_pulls: usize,
    deadline: Option<i64>,
) -> CoverageScanReport {
    let bounds = ScanBounds {
        max_repositories_per_tick: 4,
        max_pulls_per_repository: max_pulls,
    };
    store
        .transact(|tx| {
            let mut clock = || NOW;
            scan_repository_coverage(
                tx, config, repository, pulls, &bounds, NOW, deadline, &mut clock,
            )
        })
        .unwrap()
}

/// One service pass over the open-arm ledger — the evaluation point
/// where `pending` arms past the quiet window meet the gate.
fn service(store: &SqliteStore, config: &WorkloopConfig, at: i64) {
    service_review_arms(store, config, at, &mut || at, None, None).unwrap();
}

/// A durable arm row for test setup — the shape the gate's own writes
/// leave (a terminal row for the head's dispatch history).
fn arm_row(
    arm_id: &str,
    change: &ChangeRequestRef,
    head: &CommitRevision,
    state: ArmState,
) -> ReviewArm {
    ReviewArm {
        arm_id: arm_id.into(),
        change: change.clone(),
        event_head: head.clone(),
        resolved_head: (state == ArmState::Armed).then(|| head.clone()),
        source: ArmSource::Reconciler,
        author: None,
        delivery: None,
        emitted_at_unix_seconds: Some(NOW),
        source_branch: None,
        target_branch: None,
        base: None,
        target_revision: None,
        state,
        hold_reason: (state == ArmState::Deferred).then_some(ArmHold::ProducerLive),
        bound_work_id: None,
        bound_execution_id: None,
        deferred_since_unix_seconds: (state == ArmState::Deferred).then_some(NOW),
        revisit_count: 0,
        next_revisit_unix_seconds: None,
        last_head_update_unix_seconds: NOW,
        recorded_seq: 0,
        armed_seq: (state == ArmState::Armed).then_some(1),
        armed_execution_id: None,
        armed_request_id: None,
        closed_reason: (state == ArmState::Dropped).then(|| "arm_bound".to_string()),
    }
}

/// An `armed` row whose dispatched review is still outstanding — the
/// vehicle evidence `head_covered` and the scan's armed leg derive
/// coverage from.
fn armed_row(
    arm_id: &str,
    change: &ChangeRequestRef,
    head: &CommitRevision,
    work: &WorkId,
    execution_id: &ExecutionId,
) -> ReviewArm {
    let mut arm = arm_row(arm_id, change, head, ArmState::Armed);
    arm.bound_work_id = Some(work.clone());
    arm.armed_execution_id = Some(execution_id.clone());
    arm
}

fn insert_arm(store: &SqliteStore, arm: ReviewArm) {
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            let mut arm = arm;
            arm.recorded_seq = seq;
            tx.apply(&Effect::UpsertReviewArm {
                arm,
                expected_seq: 0,
            })
        })
        .unwrap();
}

/// Move the change's open arm to `armed` — the same guarded full-row
/// write the gate performs, CAS'd on the seq the caller read. The
/// recorded vehicle is the bound Execution itself, so the arm's
/// outstanding-review derivation reads like a real dispatch.
fn mark_armed(
    store: &SqliteStore,
    change: &ChangeRequestRef,
    work: &WorkId,
    execution_id: &ExecutionId,
) {
    store
        .transact(|tx| {
            let mut arm = tx
                .open_arm(&change.repository, change.change_request.as_str())?
                .unwrap();
            let expected_seq = arm.recorded_seq;
            let seq = tx.alloc_seq()?;
            arm.state = ArmState::Armed;
            arm.resolved_head = Some(arm.event_head.clone());
            arm.armed_seq = Some(seq);
            arm.bound_work_id = Some(work.clone());
            arm.armed_execution_id = Some(execution_id.clone());
            tx.apply(&Effect::UpsertReviewArm { arm, expected_seq })
        })
        .unwrap();
}

/// Move the change's open arm to a terminal `superseded`/`dropped`
/// row — the durable history a live-head re-observation reads.
fn mark_terminal(store: &SqliteStore, change: &ChangeRequestRef, state: ArmState) {
    store
        .transact(|tx| {
            let mut arm = tx
                .open_arm(&change.repository, change.change_request.as_str())?
                .unwrap();
            let expected_seq = arm.recorded_seq;
            arm.state = state;
            arm.closed_reason = Some("test terminal".into());
            arm.recorded_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertReviewArm { arm, expected_seq })
        })
        .unwrap();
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
        review_arm_revisit_seconds: 3600,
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
        declared_capabilities: std::collections::BTreeSet::from([
            HostCapability::RepositoryRead,
            HostCapability::PushRef,
            HostCapability::ChangeRequestCreate,
            HostCapability::ChangeRequestRead,
            HostCapability::ChecksRead,
            HostCapability::ReviewFindingsRead,
        ]),
        lanes: LanePolicy::default(),
        required_checks: vec!["ci".into()],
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

/// A submitted Work with its first Execution — the attribution target
/// a bound-change arm drop Attention reports against, and the live
/// vehicle an `armed` row's outstanding review derives from.
fn submit_work(store: &SqliteStore, key: &str) -> (WorkId, ExecutionId) {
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
        panic!("submit must succeed")
    };
    (work, execution_id)
}

/// The durable lane binding a committed `open_change_request` receipt
/// writes: `(repository, change) -> work`.
fn bind_change(store: &SqliteStore, work_id: &WorkId, change: &ChangeRequestRef) {
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertChangeBinding {
                binding: workloop_core::arm::ChangeBinding {
                    repository: change.repository.clone(),
                    change_request: change.change_request.as_str().to_string(),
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

/// Attribute `change` to `work` the way a lane-produced change does:
/// a recorded `change_head` observation naming the Work.
fn attribute_change(
    store: &SqliteStore,
    work: &WorkId,
    change: &ChangeRequestRef,
    head: &CommitRevision,
) {
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(work.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::ChangeHead {
                        change: change.clone(),
                        head: head.clone(),
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();
}

/// A reconciler emit persists the §3 record — producer `source`,
/// asserted head, open state — and reads back through the ledger's
/// own queries.
#[test]
fn a_reconciler_emit_records_the_durable_row() {
    let store = SqliteStore::in_memory(2).unwrap();
    let change = change("cr-1", 1);
    let outcome = arm_now(&store, &request(&change, &rev("h-1")));
    let ArmOutcome::Recorded { arm_id } = outcome else {
        panic!("a fresh request records: {outcome:?}")
    };
    let arms = arms_of(&store, &change);
    assert_eq!(arms.len(), 1);
    let arm = &arms[0];
    assert_eq!(arm.arm_id, arm_id);
    assert_eq!(arm.change, change);
    assert_eq!(arm.event_head, rev("h-1"));
    assert_eq!(arm.state, ArmState::Pending);
    assert_eq!(arm.source, ArmSource::Reconciler);
    assert_eq!(arm.emitted_at_unix_seconds, Some(NOW));
    assert_eq!(arm.hold_reason, None);
    assert_eq!(arm.armed_seq, None);
    let open = open_arm(&store, &change).expect("the recorded arm is the open arm");
    assert_eq!(open.arm_id, arm_id);
}

/// A re-emit for the head the open arm already names dedups; an emit
/// for the live head retargets the open arm in place — the change
/// keeps one open row whose head follows the newest observation.
#[test]
fn an_open_arm_dedups_and_retargets() {
    let store = SqliteStore::in_memory(2).unwrap();
    let change = change("cr-1", 1);

    let first = arm_now(&store, &request(&change, &rev("h-1")));
    let ArmOutcome::Recorded { arm_id } = first else {
        panic!("fresh emit records: {first:?}")
    };
    let dup = arm_now(&store, &request(&change, &rev("h-1")));
    assert!(
        matches!(dup, ArmOutcome::Duplicate { .. }),
        "a same-head re-emit is a duplicate: {dup:?}"
    );
    assert_eq!(arms_of(&store, &change).len(), 1, "no second row");

    let second = arm_now(&store, &request(&change, &rev("h-2")));
    let ArmOutcome::Recorded { arm_id: retargeted } = second else {
        panic!("a newer head retargets the open arm in place: {second:?}")
    };
    assert_eq!(retargeted, arm_id, "retarget keeps the arm's identity");
    let arms = arms_of(&store, &change);
    assert_eq!(arms.len(), 1, "retarget keeps the arm's identity");
    assert_eq!(arms[0].state, ArmState::Pending);
    assert_eq!(arms[0].event_head, rev("h-2"));
}

/// An `armed` arm owns its head's dispatch while the review it sent
/// is still outstanding — a re-emit for that head is the gate's
/// coverage skip, recorded as its own terminal row. A `superseded`
/// row does not block: it never dispatched, so a head the host
/// reports live again has no coverage and re-arms under the bound.
#[test]
fn an_armed_head_stays_covered_a_reobserved_superseded_head_rearms() {
    let store = SqliteStore::in_memory(2).unwrap();
    let change = change("cr-1", 1);
    let (work, execution) = submit_work(&store, "k-armed");

    // h-1 armed: a re-emit for h-1 is the coverage skip — the armed
    // row's live vehicle still owes the head's review.
    arm_now(&store, &request(&change, &rev("h-1")));
    mark_armed(&store, &change, &work, &execution);
    let dup = arm_now(&store, &request(&change, &rev("h-1")));
    assert!(
        matches!(dup, ArmOutcome::Skipped { ref reason, .. } if reason == "covered"),
        "the armed head's arm owns its dispatch: {dup:?}"
    );
    assert_eq!(
        arms_of(&store, &change).len(),
        2,
        "the skip records its own terminal row, the armed arm untouched"
    );

    // h-1 superseded: re-observing it live re-arms — the superseded
    // row never dispatched and nothing covers that head now.
    let store = SqliteStore::in_memory(2).unwrap();
    arm_now(&store, &request(&change, &rev("h-1")));
    mark_terminal(&store, &change, ArmState::Superseded);
    let rearm = arm_now(&store, &request(&change, &rev("h-1")));
    let ArmOutcome::Recorded { arm_id } = rearm else {
        panic!("the re-observed head re-arms under the bound: {rearm:?}")
    };
    let open = open_arm(&store, &change).expect("the re-armed head holds the open arm");
    assert_eq!(open.arm_id, arm_id);
    assert_eq!(open.event_head, rev("h-1"));
    assert_eq!(arms_of(&store, &change).len(), 2);
}

/// A delayed transport event for a head the open arm already moved
/// past is evidence for its own revision only — it records `stale`
/// and never rewinds the arm's head.
#[test]
fn a_stale_emit_never_rewinds_the_open_arm() {
    let store = SqliteStore::in_memory(2).unwrap();
    let change = change("cr-1", 1);
    arm_now(&store, &request(&change, &rev("h-1")));
    arm_now(&store, &request(&change, &rev("h-2")));

    // A delayed webhook delivery for h-1 predates the arm's newest
    // observed head.
    let mut stale = request(&change, &rev("h-1"));
    stale.source = ArmSource::Webhook;
    stale.delivery = Some(DeliveryId {
        scope: DeliveryScope::Local,
        source: "github".into(),
        event_id: "delivery-1".into(),
    });
    stale.emitted_at_unix_seconds = Some(NOW - 100);
    let outcome = arm_now(&store, &stale);
    assert!(
        matches!(outcome, ArmOutcome::Stale { .. }),
        "a stale emit cannot rewind the arm: {outcome:?}"
    );
    let arms = arms_of(&store, &change);
    assert_eq!(arms.len(), 1, "no new row minted");
    assert_eq!(arms[0].event_head, rev("h-2"), "the arm keeps its head");
}

/// A re-observed superseded head classifies `failed` and the emit
/// records a fresh open arm — classification and issuance agree, so
/// the coverage row never records a `failed` the ledger then refuses
/// to act on.
#[test]
fn a_reobserved_superseded_head_rearms_through_the_scan() {
    let store = SqliteStore::in_memory(2).unwrap();
    let repository = repo();
    let cr = change("cr-1", 1);
    let (work, execution) = submit_work(&store, "k-rearm");

    arm_now(&store, &request(&cr, &rev("h-1")));
    mark_terminal(&store, &cr, ArmState::Superseded);
    arm_now(&store, &request(&cr, &rev("h-2")));
    mark_armed(&store, &cr, &work, &execution);

    // The host moved back to h-1: the scan classifies `failed`, emits
    // under the bound, and the coverage row records the re-arm.
    let report = scan(&store, &repository, &[pull("cr-1", 1, "h-1")], 16, None);
    assert_eq!(report.armed, 1);
    let row = coverage_of(&store, &repository)
        .into_iter()
        .find(|r| r.change == cr)
        .expect("the coverage row recorded");
    assert_eq!(row.class, CoverageClass::Failed);
    assert!(
        row.decision.starts_with("rearm:"),
        "the emit re-armed, not duplicated: {row:?}"
    );
    let open = open_arm(&store, &cr).expect("the re-observed head holds the open arm");
    assert_eq!(open.event_head, rev("h-1"));
}

/// A `dropped{automatic_time_exhausted}` arm whose bound Work's
/// ceiling is still spent is a decided verdict for the head: the scan
/// classifies `declined`, records the decline as coverage evidence,
/// and emits no arm — without it every scan re-arms a copy that can
/// only drop the same way, an unbounded ledger for one spent budget
/// (#694). Raising the bound Work's budget un-declines the head: the
/// next scan re-arms under the bound.
#[test]
fn a_spent_ceiling_drop_declines_the_head_until_the_budget_moves() {
    let store = SqliteStore::in_memory(2).unwrap();
    let repository = repo();
    let cr = change("cr-1", 1);
    let (work, _execution) = submit_work(&store, "k-declined");

    arm_now(&store, &request(&cr, &rev("h-1")));
    // The gate's terminal drop for the head, bound to the Work.
    store
        .transact(|tx| {
            let mut arm = tx
                .open_arm(&cr.repository, cr.change_request.as_str())?
                .unwrap();
            let expected_seq = arm.recorded_seq;
            arm.state = ArmState::Dropped;
            arm.closed_reason = Some("automatic_time_exhausted".into());
            arm.bound_work_id = Some(work.clone());
            arm.recorded_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertReviewArm { arm, expected_seq })
        })
        .unwrap();
    // The bound Work's automatic-time budget is already spent.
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

    // Every scan records the decline — no emit, no new arm row.
    for _ in 0..2 {
        let report = scan(&store, &repository, &[pull("cr-1", 1, "h-1")], 16, None);
        assert_eq!(report.armed, 0, "a declined head emits nothing");
        let row = coverage_of(&store, &repository)
            .into_iter()
            .find(|r| r.change == cr)
            .expect("the coverage row recorded");
        assert_eq!(row.class, CoverageClass::Declined);
        assert!(
            row.decision.starts_with("declined:"),
            "the decline names its arm evidence: {row:?}"
        );
        assert_eq!(arms_of(&store, &cr).len(), 1, "no re-arm row minted");
    }

    // A raised budget un-declines the head — the next scan re-arms
    // under the bound.
    store
        .transact(|tx| {
            let mut work_row = tx.work(&work)?.expect("work exists");
            let expected = work_row.spec;
            work_row.policy.automatic_time_limit_seconds += 100_000;
            work_row.spec += 1;
            tx.apply(&Effect::UpdateWork {
                work: work_row,
                expected,
            })
        })
        .unwrap();
    let report = scan(&store, &repository, &[pull("cr-1", 1, "h-1")], 16, None);
    assert_eq!(report.armed, 1, "an unspent ceiling re-arms the head");
    let row = coverage_of(&store, &repository)
        .into_iter()
        .find(|r| r.change == cr)
        .expect("the coverage row recorded");
    assert_eq!(row.class, CoverageClass::Failed);
    assert_eq!(
        arms_of(&store, &cr).len(),
        2,
        "the re-arm minted a fresh arm"
    );
}

/// A `dropped{arm_bound}` arm while the change's armed count still
/// meets the bound is a decided verdict for the head — the same
/// decline the spent-ceiling drop earns (#694). The w-125 production
/// loop (#815): the level-triggered scan re-observed one unchanged
/// head whose newest arm had dropped `arm_bound`, classified it
/// `failed`, and re-emitted every pass — each emit minted a fresh arm
/// the gate could only drop the same way, growing the arm ledger,
/// the bound Work's recovery decisions, and its Attention set without
/// bound (1,585 drops for one head). The bound is re-evaluated each
/// scan, so an operator raising `max_review_arms_per_change`
/// un-declines the head and the next emit arms legitimately.
#[test]
fn an_exhausted_arm_bound_declines_the_unchanged_head() {
    let store = SqliteStore::in_memory(2).unwrap();
    let repository = repo();
    let cr = change("cr-1", 1);
    let (work, execution) = submit_work(&store, "k-bound-decline");
    bind_change(&store, &work, &cr);
    // The bound Work's producing Execution is terminal — the w-125
    // shape (its bound Execution had failed out of the lane).
    store
        .transact(|tx| {
            let mut e = tx.execution(&execution)?.unwrap();
            e.state = ExecutionState::Failed;
            e.terminal_code = Some("automatic_time_exhausted".into());
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: ExecutionState::Queued,
            })
        })
        .unwrap();
    let mut config = config();
    config.policy.max_review_arms_per_change = 1;
    // One armed arm already charges the bound; its recorded vehicle is
    // the terminal Execution, so the review it sent is not outstanding
    // and the head is uncovered.
    let mut charged = armed_row("arm-a", &cr, &rev("h-1"), &work, &execution);
    charged.bound_execution_id = Some(execution.clone());
    insert_arm(&store, charged);

    // First scan emits — the head's newest row is `armed`, not a
    // recorded drop, so coverage owes the re-arm its one durable
    // refusal. The bound drops it at the service pass.
    let report = scan_with(
        &store,
        &config,
        &repository,
        &[pull("cr-1", 1, "h-1")],
        16,
        None,
    );
    assert_eq!(report.armed, 1, "the uncovered head emits once");
    service(&store, &config, NOW + DEBOUNCE as i64);
    let arms = arms_of(&store, &cr);
    assert_eq!(arms.len(), 2, "one refusal recorded for the head");
    let dropped = arms
        .iter()
        .find(|a| a.state == ArmState::Dropped)
        .expect("the emitted arm dropped");
    assert_eq!(dropped.closed_reason.as_deref(), Some("arm_bound"));
    assert_eq!(dropped.bound_work_id.as_ref(), Some(&work));

    // Every further pass over the unchanged head records the decline —
    // no arm, no recovery decision, no Attention growth.
    for cycle in 1_i64..=3 {
        let at = NOW + DEBOUNCE as i64 + 100 * cycle;
        let report = scan_with(
            &store,
            &config,
            &repository,
            &[pull("cr-1", 1, "h-1")],
            16,
            Some(at),
        );
        assert_eq!(report.armed, 0, "a declined head emits nothing");
        service(&store, &config, at + DEBOUNCE as i64);
    }
    let arms = arms_of(&store, &cr);
    assert_eq!(
        arms.len(),
        2,
        "no unbounded arm minting for the exhausted obligation: {arms:?}"
    );
    let recovery = store.transact(|tx| tx.recovery_decisions(&work)).unwrap();
    assert_eq!(
        recovery
            .iter()
            .filter(|d| d.classification == "review_arm_dropped:arm_bound")
            .count(),
        1,
        "one recovery decision per unchanged obligation: {recovery:?}"
    );
    let executions = store.transact(|tx| tx.executions_for_work(&work)).unwrap();
    assert_eq!(executions.len(), 1, "no successor minted: {executions:?}");
    let attention = store
        .transact(|tx| workloop_core::projection::attention(tx, Some(&work), NOW + 10000))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value, .. } = attention else {
        panic!("attention resolves")
    };
    assert_eq!(
        value
            .iter()
            .filter(|a| a.reason == "review_arm_dropped")
            .count(),
        1,
        "the recorded drop surfaces once, never per scan: {value:?}"
    );
    let row = coverage_of(&store, &repository)
        .into_iter()
        .find(|r| r.change == cr)
        .expect("the coverage row recorded");
    assert_eq!(row.class, CoverageClass::Declined);
    assert!(
        row.decision.starts_with("declined:"),
        "the decline names its arm evidence: {row:?}"
    );

    // A new head is a different obligation: it earns its own emit and
    // its own one-time refusal record.
    let report = scan_with(
        &store,
        &config,
        &repository,
        &[pull("cr-1", 1, "h-2")],
        16,
        None,
    );
    assert_eq!(report.armed, 1, "a new head emits under the bound");
    service(&store, &config, NOW + DEBOUNCE as i64 + 500);
    let arms = arms_of(&store, &cr);
    assert_eq!(
        arms.iter().filter(|a| a.state == ArmState::Dropped).count(),
        2,
        "each head records its own refusal: {arms:?}"
    );

    // A raised bound is the explicit operator policy: the unchanged
    // head un-declines and arms legitimately — the terminal bound
    // Execution gets its review successor.
    let mut raised = config.clone();
    raised.policy.max_review_arms_per_change = 2;
    let report = scan_with(
        &store,
        &raised,
        &repository,
        &[pull("cr-1", 1, "h-1")],
        16,
        None,
    );
    assert_eq!(report.armed, 1, "a freed bound re-arms the head");
    service(&store, &raised, NOW + DEBOUNCE as i64 + 600);
    let latest = arms_of(&store, &cr).into_iter().last().unwrap();
    assert_eq!(
        latest.state,
        ArmState::Armed,
        "the re-armed head dispatches legitimately: {latest:?}"
    );
    let executions = store.transact(|tx| tx.executions_for_work(&work)).unwrap();
    assert_eq!(
        executions.len(),
        2,
        "the review successor minted for the legitimate arm: {executions:?}"
    );
}

/// A `dropped{binding_unresolvable}` arm whose change still has no
/// resolvable binding is a decided verdict for the head — the same
/// decline the spent-ceiling (#694) and exhausted-bound (#815) drops
/// earn. Without it every scan re-observes the unchanged head,
/// classifies it `failed`, and emits a fresh arm the gate can only
/// defer and drop again (#872: 261 dropped arms for one foreign PR).
/// A later binding write un-declines the head and re-arms it.
#[test]
fn a_binding_unresolvable_drop_declines_the_unchanged_head() {
    let store = SqliteStore::in_memory(2).unwrap();
    let repository = repo();
    let cr = change("cr-1", 1);
    let (work, _execution) = submit_work(&store, "k-binding-decline");
    let mut dropped = arm_row("arm-foreign", &cr, &rev("h-1"), ArmState::Dropped);
    dropped.closed_reason = Some("binding_unresolvable".into());
    dropped.hold_reason = Some(ArmHold::BindingUnresolvable);
    insert_arm(&store, dropped);

    // Every scan over the unchanged, unresolvable head records the
    // decline — no emit, no new arm row.
    for _ in 0..2 {
        let report = scan(&store, &repository, &[pull("cr-1", 1, "h-1")], 16, None);
        assert_eq!(report.armed, 0, "a declined head emits nothing");
        let row = coverage_of(&store, &repository)
            .into_iter()
            .find(|r| r.change == cr)
            .expect("the coverage row recorded");
        assert_eq!(row.class, CoverageClass::Declined);
        assert!(
            row.decision.starts_with("declined:"),
            "the decline names its arm evidence: {row:?}"
        );
        assert_eq!(arms_of(&store, &cr).len(), 1, "no re-arm row minted");
    }

    // A binding write makes the change resolvable again: the next
    // scan un-declines the head and emits a legitimate arm.
    bind_change(&store, &work, &cr);
    let report = scan(&store, &repository, &[pull("cr-1", 1, "h-1")], 16, None);
    assert_eq!(report.armed, 1, "a resolvable binding re-arms the head");
    let row = coverage_of(&store, &repository)
        .into_iter()
        .find(|r| r.change == cr)
        .expect("the coverage row recorded");
    assert_eq!(row.class, CoverageClass::Failed);
    assert_eq!(
        arms_of(&store, &cr).len(),
        2,
        "the re-arm minted a fresh arm"
    );
}

/// An `attribute_change` fallback (a `change_head` observation naming
/// a Work) resolves the binding just as a durable row does, so the
/// decline lifts and the head re-arms instead of staying suppressed.
#[test]
fn a_binding_unresolvable_decline_lifts_on_attribute_change_fallback() {
    let store = SqliteStore::in_memory(2).unwrap();
    let repository = repo();
    let cr = change("cr-1", 1);
    let (work, _execution) = submit_work(&store, "k-binding-fallback");
    let mut dropped = arm_row("arm-foreign", &cr, &rev("h-1"), ArmState::Dropped);
    dropped.closed_reason = Some("binding_unresolvable".into());
    dropped.hold_reason = Some(ArmHold::BindingUnresolvable);
    insert_arm(&store, dropped);

    let report = scan(&store, &repository, &[pull("cr-1", 1, "h-1")], 16, None);
    assert_eq!(report.armed, 0, "the unresolvable head is declined");
    assert_eq!(
        arms_of(&store, &cr).len(),
        1,
        "no arm minted while unresolvable"
    );

    attribute_change(&store, &work, &cr, &rev("h-1"));
    let report = scan(&store, &repository, &[pull("cr-1", 1, "h-1")], 16, None);
    assert_eq!(report.armed, 1, "the fallback binding un-declines the head");
    let row = coverage_of(&store, &repository)
        .into_iter()
        .find(|r| r.change == cr)
        .expect("the coverage row recorded");
    assert_eq!(row.class, CoverageClass::Failed);
    assert_eq!(
        arms_of(&store, &cr).len(),
        2,
        "the un-declined head minted a fresh arm"
    );
}

/// The gate also defers `binding_unresolvable` when a durable binding
/// names a missing Work or a Work with no bound Execution. Coverage's
/// decline must cover those causes too, or every scan re-arms a head
/// the gate can only defer and drop again (#872).
#[test]
fn a_binding_unresolvable_decline_covers_missing_work_and_no_execution() {
    let root = std::env::temp_dir().join(format!(
        "workloop-issue872-binding-decline-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let db = root.join("store.db");
    let repository = repo();
    let missing_change = change("cr-missing", 101);
    let no_exec_change = change("cr-no-exec", 102);
    let missing_work;
    let no_exec_work;
    let no_exec_execution;
    {
        let store = SqliteStore::open(&db, 2).unwrap();
        let (w1, _) = submit_work(&store, "k-binding-missing-work");
        let (w2, e2) = submit_work(&store, "k-binding-no-execution");
        bind_change(&store, &w1, &missing_change);
        bind_change(&store, &w2, &no_exec_change);
        missing_work = w1;
        no_exec_work = w2;
        no_exec_execution = store
            .transact(|tx| tx.execution(&e2))
            .unwrap()
            .expect("execution exists");
    }
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch("PRAGMA foreign_keys=OFF;").unwrap();
        conn.execute(
            "UPDATE change_bindings SET work_id='w-missing-872' WHERE work_id=?1",
            [missing_work.0.as_str()],
        )
        .unwrap();
        conn.execute(
            "DELETE FROM executions WHERE work_id=?1",
            [no_exec_work.0.as_str()],
        )
        .unwrap();
    }
    let store = SqliteStore::open(&db, 2).unwrap();
    for (arm_id, cr, head) in [
        ("arm-missing-work", &missing_change, "h-missing"),
        ("arm-no-execution", &no_exec_change, "h-no-exec"),
    ] {
        let mut dropped = arm_row(arm_id, cr, &rev(head), ArmState::Dropped);
        dropped.closed_reason = Some("binding_unresolvable".into());
        dropped.hold_reason = Some(ArmHold::BindingUnresolvable);
        insert_arm(&store, dropped);
    }

    let report = scan(
        &store,
        &repository,
        &[
            pull("cr-missing", 101, "h-missing"),
            pull("cr-no-exec", 102, "h-no-exec"),
        ],
        16,
        None,
    );
    assert_eq!(report.armed, 0, "neither unresolvable head re-arms");
    let rows = coverage_of(&store, &repository);
    for cr in [&missing_change, &no_exec_change] {
        let row = rows
            .iter()
            .find(|r| &r.change == cr)
            .expect("the coverage row recorded");
        assert_eq!(row.class, CoverageClass::Declined, "{cr:?}: {row:?}");
        assert!(
            row.decision.starts_with("declined:"),
            "the decline names its arm evidence: {row:?}"
        );
        assert_eq!(arms_of(&store, cr).len(), 1, "no re-arm row minted");
    }

    // Resolution lifts the decline: restore the deleted Execution and
    // re-point the missing-Work binding at the live Work, then the next
    // scan re-arms both heads.
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertExecution {
                execution: no_exec_execution,
            })?;
            let current = tx
                .change_binding(
                    &missing_change.repository,
                    missing_change.change_request.as_str(),
                )?
                .expect("binding exists");
            let expected = current.recorded_seq;
            let mut resolved = current;
            resolved.work_id = missing_work.clone();
            resolved.recorded_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertChangeBinding {
                binding: resolved,
                expected_seq: expected,
            })
        })
        .unwrap();
    let report = scan(
        &store,
        &repository,
        &[
            pull("cr-missing", 101, "h-missing"),
            pull("cr-no-exec", 102, "h-no-exec"),
        ],
        16,
        None,
    );
    assert_eq!(report.armed, 2, "resolved bindings re-arm both heads");
    let rows = coverage_of(&store, &repository);
    for cr in [&missing_change, &no_exec_change] {
        let row = rows
            .iter()
            .find(|r| &r.change == cr)
            .expect("the coverage row recorded");
        assert_eq!(row.class, CoverageClass::Failed, "{cr:?}: {row:?}");
        assert_eq!(arms_of(&store, cr).len(), 2, "the re-arm minted a new arm");
    }
}

/// A `deferred` open arm retargeted by a newer head keeps its hold and
/// revisit bookkeeping — only the target moves.
#[test]
fn a_deferred_arm_retargets_keeping_its_hold() {
    let store = SqliteStore::in_memory(2).unwrap();
    let change = change("cr-1", 1);
    arm_now(&store, &request(&change, &rev("h-1")));
    store
        .transact(|tx| {
            let mut arm = tx
                .open_arm(&change.repository, change.change_request.as_str())?
                .unwrap();
            let expected_seq = arm.recorded_seq;
            arm.state = ArmState::Deferred;
            arm.hold_reason = Some(ArmHold::ProducerLive);
            arm.deferred_since_unix_seconds = Some(NOW - 100);
            arm.revisit_count = 2;
            arm.next_revisit_unix_seconds = Some(NOW + 60);
            arm.recorded_seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertReviewArm { arm, expected_seq })
        })
        .unwrap();

    let out = arm_now(&store, &request(&change, &rev("h-2")));
    let ArmOutcome::Deferred { arm_id, reason } = out else {
        panic!("a deferred arm retargets in place: {out:?}")
    };
    assert_eq!(reason, ArmHold::ProducerLive, "the hold reports through");
    let arms = arms_of(&store, &change);
    assert_eq!(arms.len(), 1, "retarget keeps the arm's identity");
    let arm = &arms[0];
    assert_eq!(arm.arm_id, arm_id);
    assert_eq!(arm.state, ArmState::Deferred);
    assert_eq!(
        arm.hold_reason,
        Some(ArmHold::ProducerLive),
        "the hold survives the retarget"
    );
    assert_eq!(arm.revisit_count, 2);
    assert_eq!(arm.next_revisit_unix_seconds, Some(NOW + 60));
    assert_eq!(arm.event_head, rev("h-2"));
}

/// INV-006: armed arms charge `max_review_arms_per_change`; with no
/// open arm and the ledger at the bound, an emit past the quiet
/// window evaluates and drops — the refusal is the minted arm's own
/// `dropped{arm_bound}` row, not a rejected request.
#[test]
fn the_per_change_arm_bound_drops_past_the_bound() {
    let store = SqliteStore::in_memory(2).unwrap();
    let change = change("cr-1", 1);
    let (work, _execution) = submit_work(&store, "k-bound");
    bind_change(&store, &work, &change);
    let max = 2;

    // Two armed arm rows charge the bound; the open slot is free.
    insert_arm(
        &store,
        arm_row("arm-a", &change, &rev("h-1"), ArmState::Armed),
    );
    insert_arm(
        &store,
        arm_row("arm-b", &change, &rev("h-2"), ArmState::Armed),
    );
    assert_eq!(arms_of(&store, &change).len(), 2, "bound reached");

    let drop = arm_now_bounded(&store, &due_request(&change, &rev("h-3")), max);
    let ArmOutcome::Dropped { arm_id, reason } = drop else {
        panic!("past the bound the arm drops: {drop:?}")
    };
    assert_eq!(reason, "arm_bound");
    let arms = arms_of(&store, &change);
    assert_eq!(
        arms.len(),
        3,
        "the refusal is the minted arm's own dropped row"
    );
    let decisions = store.transact(|tx| tx.arm_decisions(&arm_id)).unwrap();
    assert!(
        decisions
            .iter()
            .any(|d| d.decision == "dropped" && d.reason.as_deref() == Some("arm_bound")),
        "the drop records its decision row: {decisions:?}"
    );

    // A different head drops the same way — every emit records its
    // own arm; head churn cannot mint unbounded spend.
    let next = arm_now_bounded(&store, &due_request(&change, &rev("h-4")), max);
    assert!(
        matches!(next, ArmOutcome::Dropped { ref reason, .. } if reason == "arm_bound"),
        "the next emit drops the same way: {next:?}"
    );
    assert_eq!(arms_of(&store, &change).len(), 4);
}

/// A `dropped` arm covers its head as recorded failure: the next emit
/// for that head re-arms under the bound rather than deduplicating —
/// `dropped` is the `failed` class's bounded re-arm source.
#[test]
fn a_dropped_head_rearms_under_the_bound() {
    let store = SqliteStore::in_memory(2).unwrap();
    let change = change("cr-1", 1);

    // A `dropped{arm_bound}` row for the head — the ledger's recorded
    // refusal. The emit for the re-observed live head re-arms.
    insert_arm(
        &store,
        arm_row("arm-d", &change, &rev("h-1"), ArmState::Dropped),
    );
    let rearm = arm_now(&store, &request(&change, &rev("h-1")));
    let ArmOutcome::Recorded { arm_id } = rearm else {
        panic!("the dropped head re-arms under the bound: {rearm:?}")
    };
    let open = open_arm(&store, &change).expect("the re-armed head holds the open arm");
    assert_eq!(open.arm_id, arm_id);
    assert_eq!(open.event_head, rev("h-1"));
}

/// INV-005: the classification of one `(change, head)` is exactly the
/// §6 classes — driven by the arm ledger for every change and by
/// sealed rounds for owned ones.
#[test]
fn coverage_classification_follows_the_six_classes() {
    let store = SqliteStore::in_memory(2).unwrap();
    let cr = change("cr-1", 1);
    let (work, execution) = submit_work(&store, "k-armed2");

    let class = store
        .transact(|tx| classify_coverage(tx, &cr, &rev("h-1"), None, &config(), NOW))
        .unwrap();
    assert_eq!(class, CoverageClass::NeverRun, "no arm, no round");

    arm_now(&store, &request(&cr, &rev("h-1")));
    let class = store
        .transact(|tx| classify_coverage(tx, &cr, &rev("h-1"), None, &config(), NOW))
        .unwrap();
    assert_eq!(class, CoverageClass::Covered, "the open arm names the head");
    let class = store
        .transact(|tx| classify_coverage(tx, &cr, &rev("h-2"), None, &config(), NOW))
        .unwrap();
    assert_eq!(
        class,
        CoverageClass::InFlight,
        "the open arm names an older head"
    );

    // h-1's arm superseded, h-2's armed with its review still
    // outstanding: h-1's newest row is `superseded` — recorded failure
    // the scan re-arms under the bound — while the armed h-2 is
    // covered.
    mark_terminal(&store, &cr, ArmState::Superseded);
    arm_now(&store, &request(&cr, &rev("h-2")));
    mark_armed(&store, &cr, &work, &execution);
    let class = store
        .transact(|tx| classify_coverage(tx, &cr, &rev("h-1"), None, &config(), NOW))
        .unwrap();
    assert_eq!(class, CoverageClass::Failed, "superseded re-observed");
    let class = store
        .transact(|tx| classify_coverage(tx, &cr, &rev("h-2"), None, &config(), NOW))
        .unwrap();
    assert_eq!(class, CoverageClass::Covered, "armed owns the head");

    // A sealed-but-incomplete round on an owned head classifies
    // `incomplete`; a complete round classifies `covered`.
    let (work, _e) = submit_work(&store, "k-class");
    let owned = change("cr-9", 9);
    let object = "h-owned";
    let owned_head = rev(object);
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertReviewRound {
                round: ReviewRound {
                    id: "round-1".into(),
                    work_id: work.clone(),
                    target: DiffTarget {
                        change: owned.clone(),
                        head: owned_head.clone(),
                        base: None,
                        target_revision: None,
                    },
                    source: "reviewer".into(),
                    source_revision: None,
                    completeness: "partial:timeout".into(),
                    set_digest: "digest-1".into(),
                    generation: 1,
                    seq,
                },
                occurrences: vec![],
            })
        })
        .unwrap();
    let class = store
        .transact(|tx| classify_coverage(tx, &owned, &owned_head, Some(&work), &config(), NOW))
        .unwrap();
    assert_eq!(class, CoverageClass::Incomplete);
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertReviewRound {
                round: ReviewRound {
                    id: "round-2".into(),
                    work_id: work.clone(),
                    target: DiffTarget {
                        change: owned.clone(),
                        head: owned_head.clone(),
                        base: None,
                        target_revision: None,
                    },
                    source: "reviewer".into(),
                    source_revision: None,
                    completeness: "complete".into(),
                    set_digest: "digest-2".into(),
                    generation: 1,
                    seq,
                },
                occurrences: vec![],
            })
        })
        .unwrap();
    let class = store
        .transact(|tx| classify_coverage(tx, &owned, &owned_head, Some(&work), &config(), NOW))
        .unwrap();
    assert_eq!(class, CoverageClass::Covered);
}

/// INV-002: the scan bounds every pass — the pull limit defers the
/// tail as stable change ids, the tick deadline stops mid-scan, and a
/// later pass services the deferred tail through the
/// least-recently-serviced cursor rather than restarting at the head.
#[test]
fn the_scan_bounds_each_pass_and_rotates_the_cursor() {
    let store = SqliteStore::in_memory(2).unwrap();
    let repository = repo();
    let pulls = vec![
        pull("cr-1", 1, "h-1"),
        pull("cr-2", 2, "h-2"),
        pull("cr-3", 3, "h-3"),
    ];

    // The pull bound defers the tail; every serviced head records its
    // coverage row and mints one arm.
    let report = scan(&store, &repository, &pulls, 2, None);
    assert_eq!(report.scanned, 2);
    assert_eq!(report.armed, 2);
    assert_eq!(report.deferred, vec!["cr-3".to_string()]);
    assert_eq!(coverage_of(&store, &repository).len(), 2);

    // The deferred tail is serviced first next pass: the cursor orders
    // never-serviced changes before every stamped one.
    let report = scan(&store, &repository, &pulls, 2, None);
    assert_eq!(report.scanned, 2);
    assert_eq!(
        coverage_of(&store, &repository).len(),
        3,
        "all three heads now carry coverage rows"
    );
    let arms = arms_of(&store, &change("cr-3", 3));
    assert_eq!(arms.len(), 1, "cr-3 armed on the second pass");

    // The serviced rows' decisions: cr-1 re-classified `covered` on
    // the second pass — the arm minted on pass one now names the
    // head, so the per-head dedup held across scans; cr-2 stayed
    // deferred under the bound and kept its pass-one row.
    let rows = coverage_of(&store, &repository);
    let covered = rows
        .iter()
        .filter(|r| r.decision.starts_with("open_arm:"))
        .count();
    assert_eq!(covered, 1, "the rescanned head dedups as covered");
    assert!(
        rows.iter()
            .any(|r| r.change.change_request.as_str() == "cr-2" && r.decision.starts_with("arm:")),
        "cr-2's untouched row still records its arm: {rows:?}"
    );

    // A deadline already past stops the scan before any candidate.
    let report = scan(&store, &repository, &pulls, 16, Some(NOW - 1));
    assert_eq!(report.scanned, 0);
    assert_eq!(report.deferred.len(), 3, "the whole scan defers");
}

/// INV-006: a `dropped{arm_bound}` arm for an owned change surfaces
/// `review_arm_dropped` Attention against the owning Work — the drop
/// rides the bound Work's recovery ledger, so attribution is the
/// binding the gate resolved, never the coverage row's cache.
#[test]
fn a_dropped_bound_decision_surfaces_attention_on_the_owning_work() {
    let store = SqliteStore::in_memory(2).unwrap();
    let (work, _execution) = submit_work(&store, "k-attn");
    let owned = change("cr-1", 1);
    bind_change(&store, &work, &owned);

    // The bound is already spent: one armed row charges a bound of
    // one, and the due emit evaluates inside its own transaction.
    let max = 1;
    insert_arm(
        &store,
        arm_row("arm-a", &owned, &rev("h-1"), ArmState::Armed),
    );
    let outcome = arm_now_bounded(&store, &due_request(&owned, &rev("h-2")), max);
    assert!(
        matches!(outcome, ArmOutcome::Dropped { ref reason, .. } if reason == "arm_bound"),
        "the due emit drops on the bound: {outcome:?}"
    );

    let attention = store
        .transact(|tx| workloop_core::projection::attention(tx, Some(&work), NOW))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value, .. } = attention else {
        panic!("attention resolves")
    };
    let bound = value
        .iter()
        .find(|a| a.reason == "review_arm_dropped")
        .expect("the bound drop surfaces Attention");
    assert_eq!(bound.work_id, Some(work.clone()));

    // An unowned change's drop owns no Work — the attribution is
    // evidence, never a fabrication.
    let (other_work, _e) = submit_work(&store, "k-attn-2");
    let attention = store
        .transact(|tx| workloop_core::projection::attention(tx, Some(&other_work), NOW))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value, .. } = attention else {
        panic!("attention resolves")
    };
    assert!(
        value.iter().all(|a| a.reason != "review_arm_dropped"),
        "no foreign attention: {value:?}"
    );
}

/// #831: an open arm bound to the Work's change can still mint a
/// successor — the wait belongs to the machinery, so the terminal
/// settle does NOT open the execution-less marker. When the gate then
/// drops that arm and nothing remains able to act, the same commit
/// opens the marker: from there the wait is the operator's.
#[test]
fn an_open_arm_keeps_the_wait_machinery_owned_until_it_drops() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, e1) = submit_work(&store, "k-wait");
    let owned = change("cr-wait", 7);
    bind_change(&store, &work, &owned);
    // The change's D7 bound is already spent by the armed row, so the
    // pending arm's next evaluation drops it; while it holds open it is
    // the machinery's pending continuation.
    insert_arm(
        &store,
        arm_row("arm-spent", &owned, &rev("h-0"), ArmState::Armed),
    );
    insert_arm(
        &store,
        arm_row("arm-open", &owned, &rev("h-1"), ArmState::Pending),
    );

    // The last Execution settles — but the open arm can still mint, so
    // the execution-less wait stays closed.
    fail_execution(&store, &e1);
    assert_eq!(read_execution_state(&store, &e1), ExecutionState::Failed);
    let usage = store
        .transact(|tx| tx.work_usage(&work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds, None,
        "the open arm is still able to mint — the wait is the machinery's"
    );

    // The gate evaluates the due arm, the spent bound drops it, and the
    // bound drop re-checks the marker: nothing left able to act, so the
    // execution-less wait opens inside the same service pass.
    let mut config = config();
    config.policy.max_review_arms_per_change = 1;
    let at = NOW + DEBOUNCE as i64;
    service(&store, &config, at);
    assert!(
        open_arm(&store, &owned).is_none(),
        "the spent bound drops the pending arm: {:?}",
        arms_of(&store, &owned)
    );
    let usage = store
        .transact(|tx| tx.work_usage(&work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds,
        Some(at),
        "the bound drop left nothing able to act — the wait opens"
    );
}

/// #831: a fresh `pending` arm on the bound Work's change is a pending
/// continuation — the machinery owns the wait again, so the anchored
/// execution-less marker closes and its span folds into
/// `human_wait_seconds_total` at the record.
#[test]
fn a_fresh_arm_closes_the_dead_works_execution_less_wait() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, e1) = submit_work(&store, "k-link");
    let owned = change("cr-link", 8);
    bind_change(&store, &work, &owned);
    // The last Execution settles with nothing able to act — the
    // execution-less wait opens at the settle.
    fail_execution(&store, &e1);
    set_wait_marker(&store, &work, NOW);
    assert_eq!(read_execution_state(&store, &e1), ExecutionState::Failed);
    let usage = store
        .transact(|tx| tx.work_usage(&work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds,
        Some(NOW),
        "nothing able to act — the wait opens"
    );

    // The arm records open against the bound change: the wait is the
    // machinery's again from that instant.
    let outcome = arm_review(&store, &config(), &request(&owned, &rev("h-2")), NOW + 100).unwrap();
    assert!(
        matches!(outcome, ArmOutcome::Recorded { .. }),
        "the emit records: {outcome:?}"
    );
    let usage = store
        .transact(|tx| tx.work_usage(&work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds, None,
        "the open arm is able to mint — the machinery owns the wait"
    );
    assert_eq!(
        usage.human_wait_seconds_total, 100,
        "the closed span folded into recorded human-decision waiting"
    );
}

/// #831: an adoption record written before host-instance unification
/// persists the raw endpoint spelling (`api.github.com`) — Serialize
/// emits the stored fields verbatim while Deserialize canonicalizes
/// the host. The linked-Work re-check narrows store-side on the
/// repository id and confirms the exact change on the deserialized
/// record, so the arm still closes the dead Work's wait.
#[test]
fn a_raw_spelling_adoption_record_still_links_the_arm() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, e1) = submit_work(&store, "k-raw");
    let raw_repo = RepositoryRef::new(
        HostInstanceId::trusted("api.github.com"),
        RepositoryId::trusted("local-repo"),
    );
    let canonical_repo = RepositoryRef::new(
        HostInstanceId::trusted("github.com"),
        RepositoryId::trusted("local-repo"),
    );
    let owned = ChangeRequestRef {
        repository: canonical_repo.clone(),
        change_request: ChangeRequestId::trusted("cr-raw"),
        display_number: Some(7),
    };
    store
        .transact(|tx| {
            let mut w = tx.work(&work)?.expect("work exists");
            let expected = w.version;
            w.change_binding = Some(Box::new(workloop_core::domain::ChangeBinding {
                change: ChangeRequestRef {
                    repository: raw_repo.clone(),
                    change_request: ChangeRequestId::trusted("cr-raw"),
                    display_number: Some(7),
                },
                source_branch: "pr-branch".into(),
                target_branch: "main".into(),
                head: CommitRevision::new(raw_repo.clone(), "h-1").unwrap(),
                base: CommitRevision::new(raw_repo.clone(), "h-0").unwrap(),
                adopted_by: Actor {
                    kind: ActorKind::Human,
                    external_id: "operator".into(),
                },
                adopted_seq: 1,
            }));
            tx.apply(&Effect::UpdateWork { work: w, expected })
        })
        .unwrap();
    // The last Execution settles with nothing able to act — the
    // execution-less wait opens.
    fail_execution(&store, &e1);
    set_wait_marker(&store, &work, NOW);
    assert_eq!(read_execution_state(&store, &e1), ExecutionState::Failed);
    let usage = store
        .transact(|tx| tx.work_usage(&work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds,
        Some(NOW),
        "nothing able to act — the wait opens"
    );

    // The arm records against the canonical spelling of the same
    // change: the stored record's raw host canonicalizes on read, the
    // link is seen, and the wait folds closed.
    let head = CommitRevision::new(canonical_repo, "h-2").unwrap();
    let outcome = arm_review(&store, &config(), &request(&owned, &head), NOW + 100).unwrap();
    assert!(
        matches!(outcome, ArmOutcome::Recorded { .. }),
        "the emit records: {outcome:?}"
    );
    let usage = store
        .transact(|tx| tx.work_usage(&work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds, None,
        "the raw-spelling adoption record still links the arm — the machinery owns the wait"
    );
    assert_eq!(
        usage.human_wait_seconds_total, 100,
        "the closed span folded into recorded human-decision waiting"
    );
}

/// #831: a `change_bindings` row persisted before host-instance
/// unification carries the raw endpoint spelling (`api.github.com`) —
/// Serialize emits the stored fields verbatim while Deserialize
/// canonicalizes the host. The arm open transition must still find the
/// linked Work through that raw-spelling binding row and close its
/// execution-less wait.
#[test]
fn a_raw_spelling_binding_still_links_the_arm_to_the_works_wait() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, e1) = submit_work(&store, "k-raw-bind");
    let raw_repo = RepositoryRef::new(
        HostInstanceId::trusted("api.github.com"),
        RepositoryId::trusted("local-repo"),
    );
    let canonical_repo = RepositoryRef::new(
        HostInstanceId::trusted("github.com"),
        RepositoryId::trusted("local-repo"),
    );
    let owned = ChangeRequestRef {
        repository: canonical_repo.clone(),
        change_request: ChangeRequestId::trusted("cr-raw-bind"),
        display_number: Some(7),
    };
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertChangeBinding {
                binding: workloop_core::arm::ChangeBinding {
                    repository: raw_repo,
                    change_request: "cr-raw-bind".into(),
                    work_id: work.clone(),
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
    // The last Execution settles with nothing able to act — the
    // execution-less wait opens.
    fail_execution(&store, &e1);
    set_wait_marker(&store, &work, NOW);
    assert_eq!(read_execution_state(&store, &e1), ExecutionState::Failed);
    let usage = store
        .transact(|tx| tx.work_usage(&work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds,
        Some(NOW),
        "nothing able to act — the wait opens"
    );

    let head = CommitRevision::new(canonical_repo, "h-2").unwrap();
    let outcome = arm_review(&store, &config(), &request(&owned, &head), NOW + 100).unwrap();
    assert!(
        matches!(outcome, ArmOutcome::Recorded { .. }),
        "the emit records: {outcome:?}"
    );
    let usage = store
        .transact(|tx| tx.work_usage(&work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds, None,
        "the raw-spelling binding still links the arm — the machinery owns the wait"
    );
    assert_eq!(
        usage.human_wait_seconds_total, 100,
        "the closed span folded into recorded human-decision waiting"
    );
}

/// #831: a `review_arms` row persisted with a raw host spelling
/// (`api.github.com`) still counts as an open arm for the Work's
/// execution-less wait predicate, so the last Execution settling does
/// not open the wait marker while the machinery can still mint.
#[test]
fn a_raw_spelling_open_arm_holds_the_works_wait_closed() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, e1) = submit_work(&store, "k-raw-arm");
    let raw_repo = RepositoryRef::new(
        HostInstanceId::trusted("api.github.com"),
        RepositoryId::trusted("local-repo"),
    );
    let canonical_repo = RepositoryRef::new(
        HostInstanceId::trusted("github.com"),
        RepositoryId::trusted("local-repo"),
    );
    let owned = ChangeRequestRef {
        repository: canonical_repo.clone(),
        change_request: ChangeRequestId::trusted("cr-raw-arm"),
        display_number: Some(8),
    };
    bind_change(&store, &work, &owned);
    let raw_change = ChangeRequestRef {
        repository: raw_repo,
        change_request: ChangeRequestId::trusted("cr-raw-arm"),
        display_number: Some(8),
    };
    let head = CommitRevision::new(canonical_repo, "h-1").unwrap();
    insert_arm(
        &store,
        arm_row("arm-raw-open", &raw_change, &head, ArmState::Pending),
    );

    fail_execution(&store, &e1);
    assert_eq!(read_execution_state(&store, &e1), ExecutionState::Failed);
    let usage = store
        .transact(|tx| tx.work_usage(&work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds, None,
        "the raw-spelling open arm can still mint — the wait is the machinery's"
    );
}

/// #831: the repository-id fallback narrows candidates but the
/// deserialized canonical `RepositoryRef` confirm rejects a different
/// host sharing the same repository id — no false linkage.
#[test]
fn a_cross_host_repository_id_collision_is_not_linked() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, _e1) = submit_work(&store, "k-cross-host");
    let github_repo = RepositoryRef::new(
        HostInstanceId::trusted("github.com"),
        RepositoryId::trusted("local-repo"),
    );
    let gitlab_repo = RepositoryRef::new(
        HostInstanceId::trusted("gitlab.com"),
        RepositoryId::trusted("local-repo"),
    );
    let gitlab_change = ChangeRequestRef {
        repository: gitlab_repo.clone(),
        change_request: ChangeRequestId::trusted("cr-collide"),
        display_number: Some(12),
    };
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertChangeBinding {
                binding: workloop_core::arm::ChangeBinding {
                    repository: gitlab_repo,
                    change_request: "cr-collide".into(),
                    work_id: work,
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
    let head = CommitRevision::new(github_repo.clone(), "h-1").unwrap();
    insert_arm(
        &store,
        arm_row("arm-gitlab", &gitlab_change, &head, ArmState::Pending),
    );

    let binding = store
        .transact(|tx| tx.change_binding(&github_repo, "cr-collide"))
        .unwrap();
    assert!(
        binding.is_none(),
        "same repository id on another host is not a binding match"
    );
    let arm = store
        .transact(|tx| tx.open_arm(&github_repo, "cr-collide"))
        .unwrap();
    assert!(
        arm.is_none(),
        "same repository id on another host is not an open-arm match"
    );
}

/// #831: an applied `open_change_request` receipt writes the durable
/// binding that links a previously-unbound open arm to the Work. That
/// binding write must re-evaluate the Work's execution-less wait marker
/// so a marker opened at terminal settle closes and folds — the open
/// arm is now a durable machinery continuation.
#[test]
fn an_applied_open_receipt_binding_closes_the_works_wait() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, e1) = submit_work(&store, "k-open-bind-wait");
    let owned = change("cr-open-bind-wait", 14);
    // An open arm on a change with no binding to the Work yet.
    insert_arm(
        &store,
        arm_row("arm-open-bind", &owned, &rev("h-1"), ArmState::Pending),
    );
    let decision = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "k-open-bind-wait-cancel".into(),
            body: CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(
        matches!(decision, CommandDecision::Accepted { .. }),
        "cancel commits: {decision:?}"
    );
    assert_eq!(read_execution_state(&store, &e1), ExecutionState::Cancelled);
    let usage = store
        .transact(|tx| tx.work_usage(&work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds,
        Some(NOW),
        "the unbound arm does not hold the wait — the marker opens"
    );

    let actor = HostActorRef {
        host: host(),
        actor: HostActorId::trusted("pub-agent"),
    };
    let source_branch = format!("work/{}", work.0);
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-open-bind".into(),
                    work_id: work.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: actor.clone(),
                    action: HostAction::OpenChangeRequest {
                        source_branch: source_branch.clone(),
                        target_branch: "main".into(),
                        title: "open".into(),
                        body: String::new(),
                    },
                    payload_digest: "test".into(),
                    status: HostActionStatus::Pending,
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq: 0,
                },
            })
        })
        .unwrap();
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work.clone()),
            subject_execution_id: None,
            fact: ObservationFact::HostActionResult {
                action_id: "act-open-bind".into(),
                authenticated_actor: Some(actor),
                status: HostActionStatus::Applied,
                effects: vec![NormalizedEffectFact::ChangeOpened {
                    change: owned.clone(),
                    head: rev("h-2"),
                    source_branch,
                    target_branch: "main".into(),
                }],
            },
            observed_unix_seconds: NOW + 100,
        },
        NOW + 100,
    )
    .unwrap();
    let binding = store
        .transact(|tx| tx.change_binding(&owned.repository, "cr-open-bind-wait"))
        .unwrap()
        .expect("the applied receipt writes the binding");
    assert_eq!(binding.work_id, work);
    let usage = store
        .transact(|tx| tx.work_usage(&work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds, None,
        "the binding links the open arm — the wait marker closes"
    );
    assert_eq!(
        usage.human_wait_seconds_total, 100,
        "the closed span folds into recorded human-decision waiting"
    );
}

/// #831: an applied open receipt whose observation time predates the
/// marker's anchor must not fold a negative wait span — the fold
/// clamps the non-positive span to zero and still closes the marker.
#[test]
fn an_applied_open_receipt_with_earlier_observation_time_does_not_fold_negative_wait() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, e1) = submit_work(&store, "k-open-bind-early");
    let owned = change("cr-open-bind-early", 15);
    insert_arm(
        &store,
        arm_row(
            "arm-open-bind-early",
            &owned,
            &rev("h-1"),
            ArmState::Pending,
        ),
    );
    let cancel_at = NOW + 100;
    let decision = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "k-open-bind-early-cancel".into(),
            body: CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        cancel_at,
    )
    .unwrap();
    assert!(
        matches!(decision, CommandDecision::Accepted { .. }),
        "cancel commits: {decision:?}"
    );
    assert_eq!(read_execution_state(&store, &e1), ExecutionState::Cancelled);
    let usage = store
        .transact(|tx| tx.work_usage(&work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds,
        Some(cancel_at),
        "the marker anchors at the terminal settle"
    );

    let actor = HostActorRef {
        host: host(),
        actor: HostActorId::trusted("pub-agent"),
    };
    let source_branch = format!("work/{}", work.0);
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-open-bind-early".into(),
                    work_id: work.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: actor.clone(),
                    action: HostAction::OpenChangeRequest {
                        source_branch: source_branch.clone(),
                        target_branch: "main".into(),
                        title: "open".into(),
                        body: String::new(),
                    },
                    payload_digest: "test".into(),
                    status: HostActionStatus::Pending,
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq: 0,
                },
            })
        })
        .unwrap();
    let earlier = NOW + 50;
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work.clone()),
            subject_execution_id: None,
            fact: ObservationFact::HostActionResult {
                action_id: "act-open-bind-early".into(),
                authenticated_actor: Some(actor),
                status: HostActionStatus::Applied,
                effects: vec![NormalizedEffectFact::ChangeOpened {
                    change: owned.clone(),
                    head: rev("h-2"),
                    source_branch,
                    target_branch: "main".into(),
                }],
            },
            observed_unix_seconds: earlier,
        },
        earlier,
    )
    .unwrap();
    let usage = store
        .transact(|tx| tx.work_usage(&work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds, None,
        "the binding links the open arm — the wait marker closes"
    );
    assert_eq!(
        usage.human_wait_seconds_total, 0,
        "an observation time before the marker anchor folds zero, never negative"
    );
}

/// #831: the receipt-path re-bind twin — an applied `open_change_request`
/// receipt that re-binds the change's row to its lane Work re-checks the
/// superseded Work's execution-less wait in the same commit. The stale
/// row no longer names it, so its marker anchors at the receipt rather
/// than leaking automatic time until an unrelated transition.
#[test]
fn an_applied_open_receipt_rebind_settles_the_superseded_works_wait() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (old_work, e_old) = submit_work(&store, "k-rebind-old");
    let owned = change("cr-rebind-wait", 16);
    insert_arm(
        &store,
        arm_row("arm-rebind", &owned, &rev("h-1"), ArmState::Pending),
    );
    // The change's row still names the old lane Work: its linkage
    // holds that Work's wait closed through the terminal settle.
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertChangeBinding {
                binding: workloop_core::arm::ChangeBinding {
                    repository: owned.repository.clone(),
                    change_request: owned.change_request.as_str().to_string(),
                    work_id: old_work.clone(),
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
    fail_execution(&store, &e_old);
    assert_eq!(read_execution_state(&store, &e_old), ExecutionState::Failed);
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&old_work))
            .unwrap()
            .and_then(|u| u.human_wait_open_since_unix_seconds),
        None,
        "the change's linkage keeps the soon-superseded Work's wait closed"
    );

    // The lane Work's applied open receipt re-binds the row to it.
    let (new_work, _e_new) = submit_work(&store, "k-rebind-new");
    let actor = HostActorRef {
        host: host(),
        actor: HostActorId::trusted("pub-agent"),
    };
    let source_branch = format!("work/{}", new_work.0);
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-rebind".into(),
                    work_id: new_work.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: actor.clone(),
                    action: HostAction::OpenChangeRequest {
                        source_branch: source_branch.clone(),
                        target_branch: "main".into(),
                        title: "open".into(),
                        body: String::new(),
                    },
                    payload_digest: "test".into(),
                    status: HostActionStatus::Pending,
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq: 0,
                },
            })
        })
        .unwrap();
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(new_work.clone()),
            subject_execution_id: None,
            fact: ObservationFact::HostActionResult {
                action_id: "act-rebind".into(),
                authenticated_actor: Some(actor),
                status: HostActionStatus::Applied,
                effects: vec![NormalizedEffectFact::ChangeOpened {
                    change: owned.clone(),
                    head: rev("h-2"),
                    source_branch,
                    target_branch: "main".into(),
                }],
            },
            observed_unix_seconds: NOW + 100,
        },
        NOW + 100,
    )
    .unwrap();
    assert_eq!(
        store
            .transact(|tx| tx.change_binding(&owned.repository, "cr-rebind-wait"))
            .unwrap()
            .map(|b| b.work_id),
        Some(new_work.clone()),
        "the receipt re-binds the row to its lane Work"
    );
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&old_work))
            .unwrap()
            .and_then(|u| u.human_wait_open_since_unix_seconds),
        Some(NOW + 100),
        "the re-bind opens the superseded Work's wait marker at the receipt"
    );
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&new_work))
            .unwrap()
            .and_then(|u| u.human_wait_open_since_unix_seconds),
        None,
        "the bound Work's own Execution keeps its wait closed"
    );
}

/// #831: the same re-bind while the superseded Work still carries a
/// live Execution — its own accounting stays machinery-owned and the
/// re-check opens no marker.
#[test]
fn an_applied_open_receipt_rebind_on_a_live_superseded_work_opens_no_wait() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (old_work, _e_old) = submit_work(&store, "k-rebind-live-old");
    let owned = change("cr-rebind-live", 17);
    insert_arm(
        &store,
        arm_row("arm-rebind-live", &owned, &rev("h-1"), ArmState::Pending),
    );
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertChangeBinding {
                binding: workloop_core::arm::ChangeBinding {
                    repository: owned.repository.clone(),
                    change_request: owned.change_request.as_str().to_string(),
                    work_id: old_work.clone(),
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
    let (new_work, _e_new) = submit_work(&store, "k-rebind-live-new");
    let actor = HostActorRef {
        host: host(),
        actor: HostActorId::trusted("pub-agent"),
    };
    let source_branch = format!("work/{}", new_work.0);
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-rebind-live".into(),
                    work_id: new_work.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: actor.clone(),
                    action: HostAction::OpenChangeRequest {
                        source_branch: source_branch.clone(),
                        target_branch: "main".into(),
                        title: "open".into(),
                        body: String::new(),
                    },
                    payload_digest: "test".into(),
                    status: HostActionStatus::Pending,
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq: 0,
                },
            })
        })
        .unwrap();
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(new_work.clone()),
            subject_execution_id: None,
            fact: ObservationFact::HostActionResult {
                action_id: "act-rebind-live".into(),
                authenticated_actor: Some(actor),
                status: HostActionStatus::Applied,
                effects: vec![NormalizedEffectFact::ChangeOpened {
                    change: owned.clone(),
                    head: rev("h-2"),
                    source_branch,
                    target_branch: "main".into(),
                }],
            },
            observed_unix_seconds: NOW + 100,
        },
        NOW + 100,
    )
    .unwrap();
    assert_eq!(
        store
            .transact(|tx| tx.change_binding(&owned.repository, "cr-rebind-live"))
            .unwrap()
            .map(|b| b.work_id),
        Some(new_work),
        "the receipt re-binds the row to its lane Work"
    );
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&old_work))
            .unwrap()
            .and_then(|u| u.human_wait_open_since_unix_seconds),
        None,
        "the superseded Work's live Execution keeps its own accounting — no marker"
    );
}

/// #831: a Work linked to the change only through its embedded
/// `works.change_binding` adoption record — the live binding row never
/// named it — is stale-linked the moment the row re-binds. The write
/// itself re-checks its wait in the same commit: `wait_linked_works`
/// excludes stale-linked Works from an arm transition's settle set, so
/// without the write-seam re-check a closed marker keeps charging
/// human-decision waiting as automatic time.
#[test]
fn a_rebind_settles_a_work_linked_only_by_its_adoption_record() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (old_work, e_old) = submit_work(&store, "k-record-old");
    let owned = change("cr-record-rebind", 21);
    insert_arm(
        &store,
        arm_row("arm-record", &owned, &rev("h-1"), ArmState::Pending),
    );
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertChangeBinding {
                binding: workloop_core::arm::ChangeBinding {
                    repository: owned.repository.clone(),
                    change_request: owned.change_request.as_str().to_string(),
                    work_id: old_work.clone(),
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
    // The record-linked Work: its embedded adoption record names the
    // change but the live row never did — linkage already stale (a
    // record outliving the row's move to the lane Work).
    let (recorded_work, e_rec) = submit_work(&store, "k-record-side");
    let mut recorded = store
        .transact(|tx| tx.work(&recorded_work))
        .unwrap()
        .expect("the record-linked Work exists");
    let recorded_version = recorded.version;
    recorded.change_binding = Some(Box::new(workloop_core::domain::ChangeBinding {
        change: owned.clone(),
        source_branch: "src".into(),
        target_branch: "main".into(),
        head: rev("h-1"),
        base: rev("b-0"),
        adopted_by: Actor {
            kind: ActorKind::Human,
            external_id: "operator".into(),
        },
        adopted_seq: 1,
    }));
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateWork {
                work: recorded,
                expected: recorded_version,
            })
        })
        .unwrap();
    // Its execution ends while the linkage is already stale, so the
    // settle opens the marker — then fold it shut to stage the closed
    // state the write seam must reopen: a marker left closed by a
    // store written before the settle coverage existed.
    fail_execution(&store, &e_rec);
    set_wait_marker(&store, &recorded_work, NOW);
    assert_eq!(read_execution_state(&store, &e_rec), ExecutionState::Failed);
    assert!(
        store
            .transact(|tx| tx.work_usage(&recorded_work))
            .unwrap()
            .and_then(|u| u.human_wait_open_since_unix_seconds)
            .is_some(),
        "a stale-linked Work's settle already opens its marker"
    );
    store
        .transact(|tx| {
            let mut usage = tx.work_usage(&recorded_work)?.expect("usage row");
            usage.human_wait_open_since_unix_seconds = None;
            tx.apply(&Effect::UpdateWorkUsage { usage })
        })
        .unwrap();
    // The live linkage still holds the soon-superseded Work's wait
    // closed through its terminal settle.
    fail_execution(&store, &e_old);
    assert_eq!(read_execution_state(&store, &e_old), ExecutionState::Failed);
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&old_work))
            .unwrap()
            .and_then(|u| u.human_wait_open_since_unix_seconds),
        None,
        "the change's live linkage keeps the bound Work's wait closed"
    );

    // The lane Work's applied open receipt re-binds the row to it.
    let (new_work, _e_new) = submit_work(&store, "k-record-new");
    let actor = HostActorRef {
        host: host(),
        actor: HostActorId::trusted("pub-agent"),
    };
    let source_branch = format!("work/{}", new_work.0);
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-record".into(),
                    work_id: new_work.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: actor.clone(),
                    action: HostAction::OpenChangeRequest {
                        source_branch: source_branch.clone(),
                        target_branch: "main".into(),
                        title: "open".into(),
                        body: String::new(),
                    },
                    payload_digest: "test".into(),
                    status: HostActionStatus::Pending,
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq: 0,
                },
            })
        })
        .unwrap();
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(new_work.clone()),
            subject_execution_id: None,
            fact: ObservationFact::HostActionResult {
                action_id: "act-record".into(),
                authenticated_actor: Some(actor),
                status: HostActionStatus::Applied,
                effects: vec![NormalizedEffectFact::ChangeOpened {
                    change: owned.clone(),
                    head: rev("h-2"),
                    source_branch,
                    target_branch: "main".into(),
                }],
            },
            observed_unix_seconds: NOW + 100,
        },
        NOW + 100,
    )
    .unwrap();
    assert_eq!(
        store
            .transact(|tx| tx.change_binding(&owned.repository, "cr-record-rebind"))
            .unwrap()
            .map(|b| b.work_id),
        Some(new_work.clone()),
        "the receipt re-binds the row to its lane Work"
    );
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&recorded_work))
            .unwrap()
            .and_then(|u| u.human_wait_open_since_unix_seconds),
        Some(NOW + 100),
        "the re-bind opens the record-linked Work's marker at the receipt"
    );
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&old_work))
            .unwrap()
            .and_then(|u| u.human_wait_open_since_unix_seconds),
        Some(NOW + 100),
        "the re-bind still opens the superseded row Work's marker"
    );
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&new_work))
            .unwrap()
            .and_then(|u| u.human_wait_open_since_unix_seconds),
        None,
        "the bound Work's own Execution keeps its wait closed"
    );
}

/// #831: a Work linked to the change only through an open arm's
/// `bound_work_id` that no longer matches the live row — linkage a
/// store written before the settle coverage existed can leave behind —
/// keeps its execution-less wait closed past its terminal settle, and
/// no arm transition ever rechecks it (`wait_linked_works` treats the
/// arm as stale). The next binding write re-settles it in the same
/// commit; without the arm-bound direction the closed marker keeps
/// charging human-decision waiting as automatic time.
#[test]
fn a_rebind_settles_a_work_linked_only_by_a_stale_bound_arm() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (bound_work, e_bound) = submit_work(&store, "k-bound-arm");
    let owned = change("cr-bound-arm", 22);
    // The consistent post-bind state: the live row names the bound
    // Work and the open arm's bound_work_id copies it.
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertChangeBinding {
                binding: workloop_core::arm::ChangeBinding {
                    repository: owned.repository.clone(),
                    change_request: owned.change_request.as_str().to_string(),
                    work_id: bound_work.clone(),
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
    let mut arm = arm_row("arm-bound", &owned, &rev("h-1"), ArmState::Pending);
    arm.bound_work_id = Some(bound_work.clone());
    insert_arm(&store, arm);
    // Terminal settle while the linkage is live: the marker stays
    // closed.
    fail_execution(&store, &e_bound);
    assert_eq!(
        read_execution_state(&store, &e_bound),
        ExecutionState::Failed
    );
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&bound_work))
            .unwrap()
            .and_then(|u| u.human_wait_open_since_unix_seconds),
        None,
        "the live linkage keeps the bound Work's wait closed"
    );
    // A store written before the settle coverage existed re-points the
    // live row without rechecking the bound Work — its only remaining
    // linkage is the arm's now-stale bound_work_id.
    let (other_work, e_other) = submit_work(&store, "k-bound-other");
    store
        .transact(|tx| {
            let existing = tx
                .change_binding(&owned.repository, owned.change_request.as_str())?
                .expect("live binding row exists");
            let seq = tx.alloc_seq()?;
            let mut binding = existing.clone();
            binding.work_id = other_work.clone();
            binding.recorded_seq = seq;
            tx.apply(&Effect::UpsertChangeBinding {
                binding,
                expected_seq: existing.recorded_seq,
            })
        })
        .unwrap();
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&bound_work))
            .unwrap()
            .and_then(|u| u.human_wait_open_since_unix_seconds),
        None,
        "nothing rechecks the Work whose arm linkage went stale"
    );
    // The row's new owner also goes terminal while the row still
    // names it — its marker likewise stays closed through the settle.
    fail_execution(&store, &e_other);
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&other_work))
            .unwrap()
            .and_then(|u| u.human_wait_open_since_unix_seconds),
        None,
        "the live row keeps its owner's wait closed too"
    );

    // The lane Work's applied open receipt re-binds the row to it —
    // the write seam settles the arm-bound Work in the same commit.
    let (new_work, _e_new) = submit_work(&store, "k-bound-new");
    let actor = HostActorRef {
        host: host(),
        actor: HostActorId::trusted("pub-agent"),
    };
    let source_branch = format!("work/{}", new_work.0);
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-bound".into(),
                    work_id: new_work.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: actor.clone(),
                    action: HostAction::OpenChangeRequest {
                        source_branch: source_branch.clone(),
                        target_branch: "main".into(),
                        title: "open".into(),
                        body: String::new(),
                    },
                    payload_digest: "test".into(),
                    status: HostActionStatus::Pending,
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq: 0,
                },
            })
        })
        .unwrap();
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(new_work.clone()),
            subject_execution_id: None,
            fact: ObservationFact::HostActionResult {
                action_id: "act-bound".into(),
                authenticated_actor: Some(actor),
                status: HostActionStatus::Applied,
                effects: vec![NormalizedEffectFact::ChangeOpened {
                    change: owned.clone(),
                    head: rev("h-2"),
                    source_branch,
                    target_branch: "main".into(),
                }],
            },
            observed_unix_seconds: NOW + 100,
        },
        NOW + 100,
    )
    .unwrap();
    assert_eq!(
        store
            .transact(|tx| tx.change_binding(&owned.repository, "cr-bound-arm"))
            .unwrap()
            .map(|b| b.work_id),
        Some(new_work.clone()),
        "the receipt re-binds the row to its lane Work"
    );
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&bound_work))
            .unwrap()
            .and_then(|u| u.human_wait_open_since_unix_seconds),
        Some(NOW + 100),
        "the re-bind opens the arm-bound Work's marker at the receipt"
    );
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&other_work))
            .unwrap()
            .and_then(|u| u.human_wait_open_since_unix_seconds),
        Some(NOW + 100),
        "the re-bind still opens the superseded row Work's marker"
    );
}

/// #831: the stale-bound residue heals at the *arm* transition too,
/// not only at binding writes — the gate's bound_work_id overwrite
/// would otherwise erase the only evidence by which the stale-linked
/// Work could be found, leaving its marker closed forever.
#[test]
fn a_gate_rebind_settles_the_stale_bound_works_wait() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (bound_work, e_bound) = submit_work(&store, "k-gate-bound");
    let owned = change("cr-gate-bound", 23);
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertChangeBinding {
                binding: workloop_core::arm::ChangeBinding {
                    repository: owned.repository.clone(),
                    change_request: owned.change_request.as_str().to_string(),
                    work_id: bound_work.clone(),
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
    let mut arm = arm_row("arm-gate", &owned, &rev("h-1"), ArmState::Pending);
    arm.bound_work_id = Some(bound_work.clone());
    insert_arm(&store, arm);
    // Terminal settle while the linkage is live: the marker stays
    // closed.
    fail_execution(&store, &e_bound);
    assert_eq!(
        read_execution_state(&store, &e_bound),
        ExecutionState::Failed
    );
    // The residue: a store written before the settle coverage existed
    // re-points the row to a live Work without rechecking the bound
    // Work.
    let (other_work, _e_other) = submit_work(&store, "k-gate-other");
    store
        .transact(|tx| {
            let existing = tx
                .change_binding(&owned.repository, owned.change_request.as_str())?
                .expect("live binding row exists");
            let seq = tx.alloc_seq()?;
            let mut binding = existing.clone();
            binding.work_id = other_work.clone();
            binding.recorded_seq = seq;
            tx.apply(&Effect::UpsertChangeBinding {
                binding,
                expected_seq: existing.recorded_seq,
            })
        })
        .unwrap();
    // The service pass evaluates the arm past the quiet window: the
    // gate resolves the live binding and re-points bound_work_id at
    // the row's Work — settling the stale-bound Work in the same
    // commit before the evidence is overwritten.
    service(&store, &config(), NOW + DEBOUNCE as i64);
    let arm = store
        .transact(|tx| {
            Ok(tx
                .arms_for_change(&owned.repository, "cr-gate-bound")?
                .into_iter()
                .find(|a| a.arm_id.as_str() == "arm-gate")
                .expect("the arm row exists"))
        })
        .unwrap();
    assert_eq!(
        arm.bound_work_id,
        Some(other_work),
        "the gate re-points the arm at the live binding's Work"
    );
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&bound_work))
            .unwrap()
            .and_then(|u| u.human_wait_open_since_unix_seconds),
        Some(NOW + DEBOUNCE as i64),
        "the bound_work_id overwrite settles the stale-bound Work"
    );
}

/// #831: the same residue heals when the arm *closes* before any
/// binding write — a covered head skips the arm ahead of binding
/// resolution, and without the bound-work leg of the close's settle
/// set the stale-bound Work's marker would stay closed forever.
#[test]
fn an_arm_close_settles_the_stale_bound_works_wait() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (bound_work, e_bound) = submit_work(&store, "k-close-bound");
    let owned = change("cr-close-bound", 24);
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertChangeBinding {
                binding: workloop_core::arm::ChangeBinding {
                    repository: owned.repository.clone(),
                    change_request: owned.change_request.as_str().to_string(),
                    work_id: bound_work.clone(),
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
    let mut arm = arm_row("arm-close", &owned, &rev("h-1"), ArmState::Pending);
    arm.bound_work_id = Some(bound_work.clone());
    insert_arm(&store, arm);
    fail_execution(&store, &e_bound);
    assert_eq!(
        read_execution_state(&store, &e_bound),
        ExecutionState::Failed
    );
    // The residue: the row moves to a live Work without rechecking
    // the bound Work.
    let (other_work, _e_other) = submit_work(&store, "k-close-other");
    store
        .transact(|tx| {
            let existing = tx
                .change_binding(&owned.repository, owned.change_request.as_str())?
                .expect("live binding row exists");
            let seq = tx.alloc_seq()?;
            let mut binding = existing.clone();
            binding.work_id = other_work.clone();
            binding.recorded_seq = seq;
            tx.apply(&Effect::UpsertChangeBinding {
                binding,
                expected_seq: existing.recorded_seq,
            })
        })
        .unwrap();
    // A sealed complete round on the arm's head covers it — the gate
    // skips the arm before ever reaching binding resolution, so the
    // stale bound_work_id on the closing row is the last evidence.
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertReviewRound {
                round: ReviewRound {
                    id: "round-covered".into(),
                    work_id: other_work.clone(),
                    target: DiffTarget {
                        change: owned.clone(),
                        head: rev("h-1"),
                        base: None,
                        target_revision: None,
                    },
                    source: "reviewer".into(),
                    source_revision: None,
                    completeness: "complete".into(),
                    set_digest: "digest-covered".into(),
                    generation: 1,
                    seq,
                },
                occurrences: vec![],
            })
        })
        .unwrap();
    service(&store, &config(), NOW + DEBOUNCE as i64);
    let arm = store
        .transact(|tx| {
            Ok(tx
                .arms_for_change(&owned.repository, "cr-close-bound")?
                .into_iter()
                .find(|a| a.arm_id.as_str() == "arm-close")
                .expect("the arm row exists"))
        })
        .unwrap();
    assert_eq!(
        arm.state,
        ArmState::Skipped,
        "the covered head skips the arm"
    );
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&bound_work))
            .unwrap()
            .and_then(|u| u.human_wait_open_since_unix_seconds),
        Some(NOW + DEBOUNCE as i64),
        "the arm close settles the stale-bound Work"
    );
}

/// #831: a wait re-check carrying an older caller timestamp must not
/// move an already-open marker backwards — the existing anchor stays
/// put while the dropped arm's re-check runs.
#[test]
fn an_older_recheck_never_moves_the_wait_marker_backwards() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, e1) = submit_work(&store, "k-older-recheck");
    let anchor_at = NOW + 1000;
    let decision = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "k-older-recheck-cancel".into(),
            body: CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        anchor_at,
    )
    .unwrap();
    assert!(
        matches!(decision, CommandDecision::Accepted { .. }),
        "cancel commits: {decision:?}"
    );
    assert_eq!(read_execution_state(&store, &e1), ExecutionState::Cancelled);
    let usage = store
        .transact(|tx| tx.work_usage(&work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds,
        Some(anchor_at),
        "the marker anchors at the terminal settle"
    );

    // Link the Work to an arm set after the marker opened: the spent
    // bound will drop the pending arm at a service pass whose clock is
    // older than the marker anchor.
    let owned = change("cr-older-recheck", 16);
    bind_change(&store, &work, &owned);
    insert_arm(
        &store,
        arm_row("arm-spent-old", &owned, &rev("h-0"), ArmState::Armed),
    );
    insert_arm(
        &store,
        arm_row("arm-open-old", &owned, &rev("h-1"), ArmState::Pending),
    );
    let mut config = config();
    config.policy.max_review_arms_per_change = 1;
    let older = NOW + 400;
    service(&store, &config, older);
    assert!(
        open_arm(&store, &owned).is_none(),
        "the spent bound drops the pending arm: {:?}",
        arms_of(&store, &owned)
    );
    let usage = store
        .transact(|tx| tx.work_usage(&work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds,
        Some(anchor_at),
        "the older re-check keeps the existing marker anchor"
    );
    assert_eq!(
        usage.human_wait_seconds_total, 0,
        "a non-positive re-check span folds zero"
    );
}

/// #831: a settle re-check on an already-open marker folds the elapsed
/// span exactly once and re-anchors the marker at the re-check instant —
/// not at the original anchor — so repeated settles tile the wait
/// without ever counting a span both folded and still-open.
#[test]
fn a_later_recheck_moves_the_wait_anchor_forward_without_double_counting() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, e1) = submit_work(&store, "k-later-recheck");
    let decision = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "k-later-recheck-cancel".into(),
            body: CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(
        matches!(decision, CommandDecision::Accepted { .. }),
        "cancel commits: {decision:?}"
    );
    assert_eq!(read_execution_state(&store, &e1), ExecutionState::Cancelled);
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&work))
            .unwrap()
            .and_then(|u| u.human_wait_open_since_unix_seconds),
        Some(NOW),
        "the terminal settle opens the wait"
    );

    // A spent bound drops the pending arm at a service pass whose clock
    // is newer than the marker anchor — the re-check folds the elapsed
    // span once and moves the anchor to its own timestamp.
    let owned = change("cr-later-recheck", 17);
    bind_change(&store, &work, &owned);
    insert_arm(
        &store,
        arm_row("arm-spent-later", &owned, &rev("h-0"), ArmState::Armed),
    );
    insert_arm(
        &store,
        arm_row("arm-open-later", &owned, &rev("h-1"), ArmState::Pending),
    );
    let mut config = config();
    config.policy.max_review_arms_per_change = 1;
    let later = NOW + DEBOUNCE as i64;
    service(&store, &config, later);
    assert!(
        open_arm(&store, &owned).is_none(),
        "the spent bound drops the pending arm: {:?}",
        arms_of(&store, &owned)
    );
    let usage = store
        .transact(|tx| tx.work_usage(&work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_seconds_total,
        (later - NOW) as u64,
        "the elapsed span folds exactly once"
    );
    assert_eq!(
        usage.human_wait_open_since_unix_seconds,
        Some(later),
        "the marker re-anchors at the re-check instant, not the original anchor"
    );

    // A second re-check folds only the span since the last anchor: the
    // recorded total plus the still-open span equals the whole wait —
    // repeated settles never inflate the excluded human waiting.
    insert_arm(
        &store,
        arm_row("arm-open-later-2", &owned, &rev("h-2"), ArmState::Pending),
    );
    let later_2 = later + DEBOUNCE as i64;
    service(&store, &config, later_2);
    assert!(
        open_arm(&store, &owned).is_none(),
        "the second pending arm drops too: {:?}",
        arms_of(&store, &owned)
    );
    let usage = store
        .transact(|tx| tx.work_usage(&work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_seconds_total,
        (later_2 - NOW) as u64,
        "the second fold covers only the span since the last anchor"
    );
    assert_eq!(
        usage.human_wait_open_since_unix_seconds,
        Some(later_2),
        "the anchor advances with each re-check — total + open span tiles the wait"
    );
}

/// #831: an arm skipped *before* binding resolution still holds
/// `bound_work_id = None` — the death re-check must reach the linked
/// Work through the change binding, not only through the bound slot.
#[test]
fn an_unbound_arms_skip_reopens_the_linked_works_wait() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, e1) = submit_work(&store, "k-skip");
    let owned = change("cr-skip", 9);
    bind_change(&store, &work, &owned);
    // The pending arm's head is already covered by an armed row whose
    // recorded review vehicle is still outstanding — the first
    // evaluation skips it `covered` before binding resolution, leaving
    // `bound_work_id` unset.
    let (vehicle_work, e2) = submit_work(&store, "k-vehicle");
    insert_arm(
        &store,
        armed_row("arm-cover", &owned, &rev("h-1"), &vehicle_work, &e2),
    );
    insert_arm(
        &store,
        arm_row("arm-open", &owned, &rev("h-1"), ArmState::Pending),
    );

    // The last Execution settles — but the open arm can still mint, so
    // the execution-less wait stays closed.
    fail_execution(&store, &e1);
    assert_eq!(read_execution_state(&store, &e1), ExecutionState::Failed);
    let usage = store
        .transact(|tx| tx.work_usage(&work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds, None,
        "the open arm is still able to mint — the wait is the machinery's"
    );

    // The gate skips the arm covered: nothing is left able to act, so
    // the wait opens inside the same service pass — resolved through
    // the change binding even though `bound_work_id` was never set.
    let at = NOW + DEBOUNCE as i64;
    service(&store, &config(), at);
    assert!(
        open_arm(&store, &owned).is_none(),
        "the covered head skips the pending arm: {:?}",
        arms_of(&store, &owned)
    );
    let usage = store
        .transact(|tx| tx.work_usage(&work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds,
        Some(at),
        "the unbound skip left nothing able to act — the wait opens"
    );
}

/// #831: a Work may hold several `change_bindings` rows over its life.
/// The wait predicate must consult every one: an older binding's open
/// arm is still a durable machinery continuation even when the newest
/// binding's change has no open arm, so the last Execution settling
/// must not open the execution-less wait.
#[test]
fn an_older_bindings_open_arm_keeps_the_wait_closed() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, e1) = submit_work(&store, "k-multi-bind");
    let older = change("cr-older", 10);
    let newest = change("cr-newest", 11);
    // The older binding carries the open arm; the newer binding (the
    // one `change_binding_for_work`'s latest-row read would return)
    // carries none.
    bind_change(&store, &work, &older);
    insert_arm(
        &store,
        arm_row("arm-older-open", &older, &rev("h-1"), ArmState::Pending),
    );
    bind_change(&store, &work, &newest);

    fail_execution(&store, &e1);
    assert_eq!(read_execution_state(&store, &e1), ExecutionState::Failed);
    let usage = store
        .transact(|tx| tx.work_usage(&work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds, None,
        "the older binding's open arm can still mint — the wait is the machinery's"
    );
}

/// Finding (arm.rs:1892): an operator cancellation that closes an
/// open arm re-settles the execution-less wait of every Work the arm
/// links to — including a stale recorded bound Work whose only
/// evidence the close erases — in the same commit.
#[test]
fn cancelling_a_work_settles_the_stale_bound_works_wait_after_closing_its_arm() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (cancelled_work, cancelled_exec) = submit_work(&store, "k-cancel-own-wait");
    let (stale_work, stale_exec) = submit_work(&store, "k-stale-bound-wait");
    let cr = change("cr-stale-bound-wait", 60);
    bind_change(&store, &cancelled_work, &cr);
    let mut arm = arm_row("arm-stale-bound-wait", &cr, &rev("h-1"), ArmState::Pending);
    arm.bound_work_id = Some(stale_work.clone());
    insert_arm(&store, arm);
    fail_execution(&store, &stale_exec);
    assert_eq!(
        read_execution_state(&store, &stale_exec),
        ExecutionState::Failed
    );
    let usage = store
        .transact(|tx| tx.work_usage(&stale_work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(usage.human_wait_open_since_unix_seconds, None);

    let decision = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "cancel-own-wait".into(),
            body: CommandBody::Cancel {
                work_id: cancelled_work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    match decision {
        CommandDecision::Accepted {
            work_version: Some(2),
            ..
        } => {}
        other => panic!("cancel commits: {other:?}"),
    }
    assert_eq!(
        read_execution_state(&store, &cancelled_exec),
        ExecutionState::Cancelled
    );
    let closed = arms_of(&store, &cr)
        .into_iter()
        .find(|a| a.arm_id.as_str() == "arm-stale-bound-wait")
        .expect("the arm remains as history");
    assert_eq!(closed.state, ArmState::Skipped);
    assert_eq!(closed.closed_reason.as_deref(), Some("work_cancelled"));
    let usage = store
        .transact(|tx| tx.work_usage(&stale_work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds,
        Some(NOW),
        "closing the arm re-settles the stale bound Work's wait in the same commit"
    );
}

/// Finding (arm.rs:1932): the live `change_bindings` row outranks a
/// recorded stale `bound_work_id` when cancelling a superseded Work:
/// the open arm now belongs to the live rebound Work and stays open.
#[test]
fn cancelling_a_superseded_work_leaves_the_live_bound_works_open_arm_untouched() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (superseded, _superseded_exec) = submit_work(&store, "k-superseded");
    let (live_work, _live_exec) = submit_work(&store, "k-live-owner");
    let cr = change("cr-live-owner", 61);
    bind_change(&store, &live_work, &cr);
    let mut stale = arm_row(
        "arm-owned-by-live-work",
        &cr,
        &rev("h-1"),
        ArmState::Pending,
    );
    stale.bound_work_id = Some(superseded.clone());
    insert_arm(&store, stale);

    let decision = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "cancel-superseded".into(),
            body: CommandBody::Cancel {
                work_id: superseded.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    match decision {
        CommandDecision::Accepted {
            work_version: Some(2),
            ..
        } => {}
        other => panic!("cancel commits: {other:?}"),
    }
    let arm = arms_of(&store, &cr)
        .into_iter()
        .find(|a| a.arm_id.as_str() == "arm-owned-by-live-work")
        .expect("the arm remains");
    assert_eq!(
        arm.state,
        ArmState::Pending,
        "cancelling the superseded Work must not close the live-bound Work's arm: {arm:?}"
    );
    assert_eq!(arm.closed_reason, None);
    assert!(
        !store
            .transact(|tx| tx.arm_decisions("arm-owned-by-live-work"))
            .unwrap()
            .iter()
            .any(|d| d.decision == "skipped" && d.reason.as_deref() == Some("work_cancelled")),
        "no work_cancelled close decision may be recorded for the live-bound Work's arm"
    );
}

/// Finding (arm.rs:1817): an armed arm bound to a live superseded
/// Work no longer satisfies coverage for the live Work that is itself
/// cancelled — the live Work's cancellation is consulted even though
/// the stale recorded bound id names a live Work.
#[test]
fn armed_arm_bound_to_a_live_superseded_work_does_not_cover_a_cancelled_live_work() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (stale_work, stale_exec) = submit_work(&store, "k-stale-live");
    let (live_work, _live_exec) = submit_work(&store, "k-cancelled-live");
    let cr = change("cr-cancelled-live", 63);
    bind_change(&store, &live_work, &cr);
    let head = rev("h-cancelled-live");
    insert_arm(
        &store,
        armed_row("arm-stale-live-armed", &cr, &head, &stale_work, &stale_exec),
    );
    let decision = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "cancel-live-owner".into(),
            body: CommandBody::Cancel {
                work_id: live_work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(
        matches!(decision, CommandDecision::Accepted { .. }),
        "cancel commits: {decision:?}"
    );
    let class = store
        .transact(|tx| classify_coverage(tx, &cr, &head, Some(&stale_work), &config(), NOW))
        .unwrap();
    assert_ne!(
        class,
        CoverageClass::Covered,
        "the stale live Work's armed arm must not cover the cancelled live Work"
    );
    assert_eq!(
        class,
        CoverageClass::Declined,
        "the live bound Work's cancellation is consulted even through a stale passed work_id"
    );
}

/// #910: operator cancellation is a durable Work-level terminal intent.
/// It closes open arms with a recorded reason, declines coverage on
/// repeated scans, mints no successor or arm under external movement,
/// preserves cancellation cleanup (reservations released, pending
/// intents retired, unknown effects reconcilable), survives restart,
/// and leaves another live-bound PR's review path untouched.
#[test]
fn a_cancelled_work_closes_arms_declines_coverage_and_survives_restart() {
    let dir = std::env::temp_dir().join(format!("workloop-cancel-910-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("store.db");
    let repository = repo();
    let work;
    let e1;
    let cr = change("cr-cancel-910", 31);

    {
        let store = SqliteStore::open(&db, 2).unwrap();
        let (w, e) = submit_work(&store, "k-cancel-910");
        work = w;
        e1 = e;
        bind_change(&store, &work, &cr);
        // Admit, then park paused holding both reservations so the
        // cancellation cleanup is observable.
        store
            .transact(|tx| {
                assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
                Ok(())
            })
            .unwrap();
        store
            .transact(|tx| {
                let mut execution = tx.execution(&e1)?.unwrap();
                let from = execution.state.clone();
                execution.state = ExecutionState::Paused;
                execution.pause_reason = Some("operator hold".into());
                execution.paused_since_unix_seconds = Some(NOW);
                tx.apply(&Effect::UpdateExecution {
                    execution,
                    expected_state: from,
                })
            })
            .unwrap();
        // One pending intent (must retire) and one unknown intent (must
        // remain reconcilable).
        for (action_id, status) in [
            ("act-cancel-910-pending", HostActionStatus::Pending),
            (
                "act-cancel-910-unknown",
                HostActionStatus::Unknown {
                    reason: "transport lost".into(),
                },
            ),
        ] {
            store
                .transact(|tx| {
                    tx.apply(&Effect::InsertHostActionIntent {
                        intent: HostActionIntent {
                            action_id: action_id.into(),
                            work_id: work.clone(),
                            host: host(),
                            repository: repository.clone(),
                            role: ActorRole::Publication,
                            actor: publisher(),
                            action: HostAction::PushRef {
                                branch: format!("work/{}", work.0),
                                produced: rev("artifact-910"),
                                expected_prior: None,
                            },
                            payload_digest: "test".into(),
                            status,
                            authenticated_actor: None,
                            effects: vec![],
                            created_seq: 0,
                        },
                    })
                })
                .unwrap();
        }
        // One armed arm (does not hold coverage or a successor) and one
        // open pending arm (must close with the recorded reason).
        let mut armed = armed_row("arm-armed-910", &cr, &rev("h-1"), &work, &e1);
        armed.bound_execution_id = Some(e1.clone());
        insert_arm(&store, armed);
        insert_arm(
            &store,
            arm_row("arm-open-910", &cr, &rev("h-2"), ArmState::Pending),
        );
        assert_eq!(
            store.transact(|tx| tx.reservations()).unwrap().len(),
            2,
            "admission held workspace + branch"
        );

        let decision = handle_command(
            &store,
            &config(),
            &CommandRequest {
                actor: Actor {
                    kind: ActorKind::Human,
                    external_id: "operator".into(),
                },
                origin: Origin("cli".into()),
                idempotency_key: "cancel-910".into(),
                body: CommandBody::Cancel {
                    work_id: work.clone(),
                    expected_work_version: 1,
                    execution_id: None,
                },
            },
            NOW,
        )
        .unwrap();
        assert!(
            matches!(decision, CommandDecision::Accepted { .. }),
            "cancel commits: {decision:?}"
        );
    }

    // Reopen the same store: the Work-level terminal intent and the
    // closed arm ledger survive restart.
    let store = SqliteStore::open(&db, 2).unwrap();
    let stored = store
        .transact(|tx| tx.work(&work))
        .unwrap()
        .expect("work survives restart");
    assert_eq!(stored.version, 2);
    assert_eq!(
        stored.terminal_intent,
        Some(WorkTerminalIntent::Cancelled),
        "the Work-level terminal intent is durable"
    );
    assert_eq!(read_execution_state(&store, &e1), ExecutionState::Cancelled);
    let arms = arms_of(&store, &cr);
    let open = arms
        .iter()
        .find(|a| a.arm_id == "arm-open-910")
        .expect("the open arm row remains as history");
    assert_eq!(open.state, ArmState::Skipped);
    assert_eq!(open.closed_reason.as_deref(), Some("work_cancelled"));
    assert!(
        store
            .transact(|tx| tx.arm_decisions("arm-open-910"))
            .unwrap()
            .iter()
            .any(|d| d.decision == "skipped" && d.reason.as_deref() == Some("work_cancelled")),
        "the close reason is recorded on the decision log"
    );
    assert!(
        store.transact(|tx| tx.reservations()).unwrap().is_empty(),
        "cancellation released the retained reservations"
    );
    let intents = store.transact(|tx| tx.action_intents()).unwrap();
    assert_eq!(
        intents
            .iter()
            .find(|i| i.action_id == "act-cancel-910-pending")
            .unwrap()
            .status,
        HostActionStatus::Retired {
            reason: "execution_terminal".into()
        }
    );
    assert!(matches!(
        intents
            .iter()
            .find(|i| i.action_id == "act-cancel-910-unknown")
            .unwrap()
            .status,
        HostActionStatus::Unknown { .. }
    ));

    let arm_ids: Vec<String> = arms.iter().map(|a| a.arm_id.clone()).collect();
    let decision_count = |store: &SqliteStore| -> usize {
        arm_ids
            .iter()
            .map(|id| store.transact(|tx| tx.arm_decisions(id)).unwrap().len())
            .sum()
    };
    let before_decisions = decision_count(&store);
    let before_executions = store
        .transact(|tx| tx.executions_for_work(&work))
        .unwrap()
        .len();
    assert_eq!(before_executions, 1);

    // Repeated scans over unchanged and moved heads record the decline,
    // emit no arm, add no decision, mint no successor and reserve nothing.
    for (head, display) in [("h-1", 31), ("h-2", 31), ("h-3", 31)] {
        let report = scan(
            &store,
            &repository,
            &[pull("cr-cancel-910", display, head)],
            16,
            None,
        );
        assert_eq!(report.armed, 0, "a cancelled Work emits no arm: {report:?}");
        let row = coverage_of(&store, &repository)
            .into_iter()
            .find(|r| r.change == cr)
            .expect("the scan records per-head coverage evidence");
        assert_eq!(row.class, CoverageClass::Declined, "{row:?}");
        assert!(row.decision.starts_with("declined"), "{row:?}");
        service(&store, &config(), NOW + DEBOUNCE as i64);
    }
    assert_eq!(arms_of(&store, &cr).len(), arms.len(), "no new arm row");
    assert_eq!(
        decision_count(&store),
        before_decisions,
        "no new arm decision"
    );
    assert_eq!(
        store
            .transact(|tx| tx.executions_for_work(&work))
            .unwrap()
            .len(),
        before_executions,
        "no successor Execution"
    );
    assert!(
        store.transact(|tx| tx.reservations()).unwrap().is_empty(),
        "no reservations acquired for the cancelled Work"
    );

    // A concurrent external push after cancel does not arm or mint, and
    // writes no new arm row or decision.
    let outcome = arm_now(&store, &request(&cr, &rev("h-4")));
    assert!(
        matches!(&outcome, ArmOutcome::Skipped { reason, .. } if reason == "work_cancelled"),
        "external movement on the cancelled Work is a terminal skip: {outcome:?}"
    );
    assert_eq!(arms_of(&store, &cr).len(), arms.len(), "no new arm row");
    assert_eq!(decision_count(&store), before_decisions);

    // Replay of the cancel key and a second cancel under a different key
    // are both accepted no-ops with no new version.
    for (key, expected_version) in [("cancel-910", 1), ("cancel-910-again", 2)] {
        let decision = handle_command(
            &store,
            &config(),
            &CommandRequest {
                actor: Actor {
                    kind: ActorKind::Human,
                    external_id: "operator".into(),
                },
                origin: Origin("cli".into()),
                idempotency_key: key.into(),
                body: CommandBody::Cancel {
                    work_id: work.clone(),
                    expected_work_version: expected_version,
                    execution_id: None,
                },
            },
            NOW + 100,
        )
        .unwrap();
        assert!(
            matches!(
                decision,
                CommandDecision::Accepted {
                    work_version: Some(2),
                    ..
                }
            ),
            "second cancel is an accepted no-op: {decision:?}"
        );
    }
    let after_cancel = store.transact(|tx| tx.work(&work)).unwrap().unwrap();
    assert_eq!(after_cancel.version, 2, "no new version on the no-op");

    // Another live-bound PR keeps its genuine review path: the terminal
    // Work's suppression is scoped to its own bound Work.
    let (live_work, live_exec) = submit_work(&store, "k-live-910");
    let cr_live = change("cr-live-910", 32);
    bind_change(&store, &live_work, &cr_live);
    store
        .transact(|tx| {
            let mut execution = tx.execution(&live_exec)?.unwrap();
            let from = execution.state.clone();
            execution.state = ExecutionState::Waiting;
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: from,
            })
        })
        .unwrap();
    let outcome = arm_now(&store, &request(&cr_live, &rev("h-live")));
    assert!(
        matches!(outcome, ArmOutcome::Recorded { .. }),
        "the live-bound PR still records its arm: {outcome:?}"
    );
    service(&store, &config(), NOW + DEBOUNCE as i64);
    let live_arm = arms_of(&store, &cr_live)
        .into_iter()
        .last()
        .expect("the live-bound arm exists");
    assert_eq!(live_arm.state, ArmState::Armed, "{live_arm:?}");
    assert_eq!(live_arm.bound_work_id.as_ref(), Some(&live_work));
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.role == InvocationRole::Review && r.work_id == live_work),
        "the live-bound PR still mints its Review request"
    );

    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #910 positive controls: `failed` and `succeeded` terminal Works keep
/// the legitimate review-arm successor path (docs/review-arming.md D3),
/// and it stays bounded by the automatic-time ceiling.
#[test]
fn failed_and_succeeded_works_keep_the_review_successor_path() {
    for (label, terminal) in [
        ("failed", ExecutionState::Failed),
        ("succeeded", ExecutionState::Succeeded),
    ] {
        let store = SqliteStore::in_memory(2).unwrap();
        let (work, e1) = submit_work(&store, &format!("k-pos-{label}"));
        let cr = change(&format!("cr-pos-{label}"), 40);
        bind_change(&store, &work, &cr);
        store
            .transact(|tx| {
                let mut execution = tx.execution(&e1)?.unwrap();
                let from = execution.state.clone();
                execution.state = terminal.clone();
                execution.terminal_code = Some(label.into());
                tx.apply(&Effect::UpdateExecution {
                    execution,
                    expected_state: from,
                })
            })
            .unwrap();

        let outcome = arm_now(&store, &request(&cr, &rev("h-1")));
        assert!(
            matches!(outcome, ArmOutcome::Recorded { .. }),
            "{label}: the arm records pending: {outcome:?}"
        );
        service(&store, &config(), NOW + DEBOUNCE as i64);
        let arm = arms_of(&store, &cr)
            .into_iter()
            .last()
            .expect("the arm row exists");
        assert_eq!(arm.state, ArmState::Armed, "{label}: {arm:?}");
        let executions = store.transact(|tx| tx.executions_for_work(&work)).unwrap();
        assert_eq!(
            executions.len(),
            2,
            "{label}: a terminal Work mints its review successor: {executions:?}"
        );
        let successor = executions.last().unwrap();
        assert_eq!(
            successor.input.input.get("kind").and_then(|v| v.as_str()),
            Some("review_arm"),
            "{label}: the successor is the review-arm vehicle"
        );
        assert!(
            store
                .transact(|tx| tx.pending_requests())
                .unwrap()
                .iter()
                .any(|r| r.role == InvocationRole::Review
                    && r.work_id == work
                    && r.execution_id == successor.id),
            "{label}: the successor admits its Review request"
        );

        // The automatic-time ceiling still settles the arm dropped with
        // no successor instead of minting unboundedly.
        let store2 = SqliteStore::in_memory(2).unwrap();
        let (work2, e2) = submit_work(&store2, &format!("k-pos-limit-{label}"));
        let cr2 = change(&format!("cr-pos-limit-{label}"), 41);
        bind_change(&store2, &work2, &cr2);
        store2
            .transact(|tx| {
                let mut execution = tx.execution(&e2)?.unwrap();
                let from = execution.state.clone();
                execution.state = terminal.clone();
                execution.terminal_code = Some(label.into());
                tx.apply(&Effect::UpdateExecution {
                    execution,
                    expected_state: from,
                })?;
                let limit = config().policy.automatic_time_limit_seconds;
                let mut usage = tx
                    .work_usage(&work2)?
                    .unwrap_or_else(|| WorkUsage::new(&work2));
                usage.first_dispatch_unix_seconds = Some(NOW - limit as i64 - 3600);
                tx.apply(&Effect::UpdateWorkUsage { usage })
            })
            .unwrap();
        arm_now(&store2, &request(&cr2, &rev("h-limit")));
        service(&store2, &config(), NOW + DEBOUNCE as i64);
        let limited = arms_of(&store2, &cr2)
            .into_iter()
            .last()
            .expect("the limited arm exists");
        assert_eq!(
            limited.state,
            ArmState::Dropped,
            "{label}: ceiling settles the arm dropped: {limited:?}"
        );
        assert_eq!(
            limited.closed_reason.as_deref(),
            Some("automatic_time_exhausted")
        );
        assert_eq!(
            store2
                .transact(|tx| tx.executions_for_work(&work2))
                .unwrap()
                .len(),
            1,
            "{label}: no successor past the spent ceiling"
        );
    }
}

/// Finding (coverage.rs:195): a change linked only through a Work's
/// embedded adoption record still resolves that Work for coverage, so a
/// sealed complete round remains `Covered` even when the Work is
/// operator-cancelled; an uncovered head stays `Declined`.
#[test]
fn a_cancelled_adoption_record_work_keeps_its_sealed_round_covered() {
    let store = SqliteStore::in_memory(2).unwrap();
    let (work, _e1) = submit_work(&store, "k-embed");
    let cr = change("cr-embed", 51);
    let mut work_row = store.transact(|tx| tx.work(&work)).unwrap().unwrap();
    let expected = work_row.version;
    work_row.change_binding = Some(Box::new(workloop_core::domain::ChangeBinding {
        change: cr.clone(),
        source_branch: "src".into(),
        target_branch: "main".into(),
        head: rev("h-1"),
        base: rev("h-0"),
        adopted_by: Actor {
            kind: ActorKind::Human,
            external_id: "operator".into(),
        },
        adopted_seq: 1,
    }));
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateWork {
                work: work_row,
                expected,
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
            idempotency_key: "ck1".into(),
            body: CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(decision, CommandDecision::Accepted { .. }));
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertReviewRound {
                round: ReviewRound {
                    id: "round-embed-910".into(),
                    work_id: work.clone(),
                    target: DiffTarget {
                        change: cr.clone(),
                        head: rev("h-1"),
                        base: None,
                        target_revision: None,
                    },
                    source: "reviewer".into(),
                    source_revision: None,
                    completeness: "complete".into(),
                    set_digest: "digest-embed-910".into(),
                    generation: 1,
                    seq,
                },
                occurrences: vec![],
            })
        })
        .unwrap();
    let class = store
        .transact(|tx| classify_coverage(tx, &cr, &rev("h-1"), None, &config(), NOW))
        .unwrap();
    assert_eq!(
        class,
        CoverageClass::Covered,
        "the embedded adoption Work's sealed round stays truthful evidence"
    );
    let uncovered = store
        .transact(|tx| classify_coverage(tx, &cr, &rev("h-2"), None, &config(), NOW))
        .unwrap();
    assert_eq!(uncovered, CoverageClass::Declined);
}

/// Finding (projection.rs:1324): an in-flight cancel keeps its real
/// phases — `stopping` while the writer stop is requested, `unknown`
/// while uncertain — instead of reporting an already-stopped Work.
#[test]
fn work_list_reports_in_flight_cancel_phases() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, e1) = submit_work(&store, "k-inflight");
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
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
            idempotency_key: "ck2".into(),
            body: CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(decision, CommandDecision::Accepted { .. }));
    assert_eq!(read_execution_state(&store, &e1), ExecutionState::Stopping);
    let result = store
        .transact(|tx| workloop_core::projection::work_list(tx, NOW))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value, .. } = result else {
        panic!("work_list resolves")
    };
    let item = value
        .items
        .iter()
        .find(|i| i.work_id == work)
        .expect("the Work is listed");
    assert_eq!(
        item.phase,
        workloop_core::projection::WorkPhase::Stopping,
        "an in-flight cancel is not a stopped Work"
    );

    // The same rule holds for an `uncertain` cancellation.
    let store = SqliteStore::in_memory(1).unwrap();
    let (work2, e2) = submit_work(&store, "k-inflight-unknown");
    let mut execution = store.transact(|tx| tx.execution(&e2)).unwrap().unwrap();
    execution.state = ExecutionState::Uncertain;
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: ExecutionState::Queued,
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
            idempotency_key: "ck3".into(),
            body: CommandBody::Cancel {
                work_id: work2.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(decision, CommandDecision::Accepted { .. }));
    assert_eq!(read_execution_state(&store, &e2), ExecutionState::Uncertain);
    let result = store
        .transact(|tx| workloop_core::projection::work_list(tx, NOW))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value, .. } = result else {
        panic!("work_list resolves")
    };
    let item = value
        .items
        .iter()
        .find(|i| i.work_id == work2)
        .expect("the uncertain Work is listed");
    assert_eq!(
        item.phase,
        workloop_core::projection::WorkPhase::Unknown,
        "an uncertain cancellation stays unknown"
    );
}

/// Finding (work.rs:4574): a legacy nonterminal successor under an
/// already-cancelled Work is still stoppable through `cancel`; a repeat
/// cancel after that in-flight stop remains the accepted no-op.
#[test]
fn cancel_stops_a_legacy_successor_under_durable_terminal_intent() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, e1) = submit_work(&store, "k-legacy-active");
    let decision = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "ck4".into(),
            body: CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(decision, CommandDecision::Accepted { .. }));
    let original_intent_seq = store
        .transact(|tx| tx.work(&work))
        .unwrap()
        .unwrap()
        .terminal_intent_seq
        .expect("the first cancel records its committed boundary");
    let legacy_id = ExecutionId("e-legacy-910".into());
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            let mut legacy = tx.execution(&e1)?.unwrap();
            legacy.id = legacy_id.clone();
            legacy.ordinal = 1;
            legacy.state = ExecutionState::Running;
            legacy.terminal_code = None;
            legacy.outcome = None;
            legacy.desired_action = None;
            legacy.enqueued_seq = seq;
            tx.apply(&Effect::InsertExecution { execution: legacy })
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
            idempotency_key: "ck5".into(),
            body: CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: 2,
                execution_id: None,
            },
        },
        NOW + 100,
    )
    .unwrap();
    match decision {
        CommandDecision::Accepted {
            work_version: Some(3),
            ..
        } => {}
        other => panic!("the legacy successor cancel records a stop: {other:?}"),
    }
    let legacy = store
        .transact(|tx| tx.execution(&legacy_id))
        .unwrap()
        .unwrap();
    assert_eq!(legacy.state, ExecutionState::Stopping);
    assert_eq!(legacy.desired_action, Some(DesiredAction::Cancel));
    let stored = store.transact(|tx| tx.work(&work)).unwrap().unwrap();
    assert_eq!(stored.version, 3);
    assert_eq!(stored.terminal_intent, Some(WorkTerminalIntent::Cancelled));
    assert_eq!(
        stored.terminal_intent_seq,
        Some(original_intent_seq),
        "stopping the legacy successor preserves the original cancel boundary"
    );

    // Once the stop is in flight, a repeat cancel is the documented no-op.
    let decision = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "ck6".into(),
            body: CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: 3,
                execution_id: None,
            },
        },
        NOW + 200,
    )
    .unwrap();
    assert!(matches!(
        decision,
        CommandDecision::Accepted {
            work_version: Some(3),
            ..
        }
    ));
    assert_eq!(
        store
            .transact(|tx| tx.work(&work))
            .unwrap()
            .unwrap()
            .version,
        3
    );
}

/// Finding (work.rs:4588): cancelling a terminal Work with no active
/// Execution still records the durable terminal intent and closes its
/// pending review arms, so the arm gate cannot mint a successor later.
#[test]
fn cancel_on_a_terminal_work_records_intent_and_closes_pending_arms() {
    for (label, terminal) in [
        ("failed", ExecutionState::Failed),
        ("succeeded", ExecutionState::Succeeded),
    ] {
        let store = SqliteStore::in_memory(2).unwrap();
        let (work, e1) = submit_work(&store, &format!("k-term-{label}"));
        let cr = change(&format!("cr-term-{label}"), 52);
        bind_change(&store, &work, &cr);
        store
            .transact(|tx| {
                let mut execution = tx.execution(&e1)?.unwrap();
                let from = execution.state.clone();
                execution.state = terminal.clone();
                execution.terminal_code = Some(label.into());
                execution.outcome = Some(Outcome {
                    state: terminal.clone(),
                    code: Some(label.into()),
                    detail: Some("terminal".into()),
                    evidence_refs: vec![],
                    recorded_seq: 0,
                });
                tx.apply(&Effect::UpdateExecution {
                    execution,
                    expected_state: from,
                })
            })
            .unwrap();
        let mut arm = arm_row("arm-pending-term", &cr, &rev("h-1"), ArmState::Pending);
        arm.bound_work_id = Some(work.clone());
        insert_arm(&store, arm);

        let decision = handle_command(
            &store,
            &config(),
            &CommandRequest {
                actor: Actor {
                    kind: ActorKind::Human,
                    external_id: "operator".into(),
                },
                origin: Origin("cli".into()),
                idempotency_key: "ck7".into(),
                body: CommandBody::Cancel {
                    work_id: work.clone(),
                    expected_work_version: 1,
                    execution_id: None,
                },
            },
            NOW,
        )
        .unwrap();
        match decision {
            CommandDecision::Accepted {
                work_version: Some(2),
                ..
            } => {}
            other => panic!("{label}: cancel records the Work intent: {other:?}"),
        }
        let stored = store.transact(|tx| tx.work(&work)).unwrap().unwrap();
        assert_eq!(stored.version, 2, "{label}");
        assert_eq!(
            stored.terminal_intent,
            Some(WorkTerminalIntent::Cancelled),
            "{label}"
        );
        let arm = arms_of(&store, &cr)
            .into_iter()
            .find(|a| a.arm_id == "arm-pending-term")
            .expect("the pending arm remains as history");
        assert_eq!(arm.state, ArmState::Skipped, "{label}: {arm:?}");
        assert_eq!(arm.closed_reason.as_deref(), Some("work_cancelled"));

        let outcome = arm_now(&store, &request(&cr, &rev("h-1")));
        assert!(
            matches!(&outcome, ArmOutcome::Skipped { reason, .. } if reason == "work_cancelled"),
            "{label}: the arm gate never mints a successor: {outcome:?}"
        );
        service(&store, &config(), NOW + DEBOUNCE as i64);
        assert_eq!(
            store
                .transact(|tx| tx.executions_for_work(&work))
                .unwrap()
                .len(),
            1,
            "{label}: no successor Execution after the terminal cancel"
        );
    }
}

/// Finding (sqlite.rs:1740 / work.rs:10220): cancellation that settles
/// from an in-flight stop records the Work terminal intent and closes
/// pending arms at writer-stop settlement, even when the Work row was
/// written without intent (pre-v45 shape).
#[test]
fn writer_stop_settlement_records_terminal_intent_and_closes_arms() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, e1) = submit_work(&store, "k-settle-intent");
    let cr = change("cr-settle-intent", 53);
    bind_change(&store, &work, &cr);
    let mut arm = arm_row("arm-settle-intent", &cr, &rev("h-1"), ArmState::Pending);
    arm.bound_work_id = Some(work.clone());
    insert_arm(&store, arm);
    let mut execution = store.transact(|tx| tx.execution(&e1)).unwrap().unwrap();
    execution.state = ExecutionState::Stopping;
    execution.desired_action = Some(DesiredAction::Cancel);
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: ExecutionState::Queued,
            })
        })
        .unwrap();
    assert!(
        workloop_core::work::settle_writerless_stop(&store, &config(), &e1, NOW).unwrap(),
        "the writerless stop settles"
    );
    assert_eq!(read_execution_state(&store, &e1), ExecutionState::Cancelled);
    let stored = store.transact(|tx| tx.work(&work)).unwrap().unwrap();
    assert_eq!(
        stored.terminal_intent,
        Some(WorkTerminalIntent::Cancelled),
        "settlement records the Work terminal intent"
    );
    assert_eq!(
        stored.version, 2,
        "the Work mutation advances the optimistic-concurrency version"
    );
    let arm = arms_of(&store, &cr)
        .into_iter()
        .find(|a| a.arm_id == "arm-settle-intent")
        .expect("the arm remains");
    assert_eq!(arm.state, ArmState::Skipped);
    assert_eq!(arm.closed_reason.as_deref(), Some("work_cancelled"));
    let class = store
        .transact(|tx| classify_coverage(tx, &cr, &rev("h-1"), Some(&work), &config(), NOW))
        .unwrap();
    assert_eq!(class, CoverageClass::Declined);
}

/// Finding (projection.rs:445): a live legacy successor under a durable
/// terminal intent stays the current Execution, so an in-flight cancel
/// reports `stopping`/`unknown`, never an older cancelled row.
#[test]
fn current_execution_keeps_an_in_flight_legacy_successor_visible() {
    for (label, state, phase) in [
        (
            "stopping",
            ExecutionState::Stopping,
            workloop_core::projection::WorkPhase::Stopping,
        ),
        (
            "uncertain",
            ExecutionState::Uncertain,
            workloop_core::projection::WorkPhase::Unknown,
        ),
    ] {
        let store = SqliteStore::in_memory(1).unwrap();
        let (work, e1) = submit_work(&store, &format!("k-cur-{label}"));
        let decision = handle_command(
            &store,
            &config(),
            &CommandRequest {
                actor: Actor {
                    kind: ActorKind::Human,
                    external_id: "operator".into(),
                },
                origin: Origin("cli".into()),
                idempotency_key: "ck8".into(),
                body: CommandBody::Cancel {
                    work_id: work.clone(),
                    expected_work_version: 1,
                    execution_id: None,
                },
            },
            NOW,
        )
        .unwrap();
        assert!(matches!(decision, CommandDecision::Accepted { .. }));
        let legacy_id = ExecutionId(format!("e-cur-{label}"));
        store
            .transact(|tx| {
                let seq = tx.alloc_seq()?;
                let mut legacy = tx.execution(&e1)?.unwrap();
                legacy.id = legacy_id.clone();
                legacy.ordinal = 1;
                legacy.state = state.clone();
                legacy.terminal_code = None;
                legacy.outcome = None;
                legacy.desired_action = Some(DesiredAction::Cancel);
                legacy.enqueued_seq = seq;
                tx.apply(&Effect::InsertExecution { execution: legacy })
            })
            .unwrap();
        let result = store
            .transact(|tx| workloop_core::projection::work_list(tx, NOW))
            .unwrap();
        let workloop_core::projection::QueryResult::Found { value, .. } = result else {
            panic!("work_list resolves")
        };
        let item = value
            .items
            .iter()
            .find(|i| i.work_id == work)
            .expect("the Work is listed");
        assert_eq!(item.phase, phase, "{label}: {item:?}");
        assert_eq!(item.current_execution_id.as_ref(), Some(&legacy_id));
    }
}

/// Finding (work.rs:6136): admission and automatic recovery-requeue
/// seams refuse a legacy Execution under a cancelled Work.
#[test]
fn cancelled_work_blocks_legacy_admission_and_recovery_requeue() {
    // (a) queued legacy Execution cannot be admitted, restored, or
    // explicitly re-admitted by role.
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, e1) = submit_work(&store, "k-admit-block");
    let decision = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "ck9".into(),
            body: CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(decision, CommandDecision::Accepted { .. }));
    let legacy_id = ExecutionId("e-legacy-admit".into());
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            let mut legacy = tx.execution(&e1)?.unwrap();
            legacy.id = legacy_id.clone();
            legacy.ordinal = 1;
            legacy.state = ExecutionState::Queued;
            legacy.terminal_code = None;
            legacy.outcome = None;
            legacy.desired_action = None;
            legacy.next_role = None;
            legacy.paused_waiting_reason = Some(WaitingReason::Reconciliation);
            legacy.enqueued_seq = seq;
            tx.apply(&Effect::InsertExecution { execution: legacy })
        })
        .unwrap();
    let admitted = store
        .transact(|tx| workloop_core::work::admit_queued(tx, &config(), &legacy_id, NOW))
        .unwrap();
    assert!(
        admitted.is_none(),
        "cancelled Work blocks dispatch admission"
    );
    let explicit = store
        .transact(|tx| {
            workloop_core::work::admit_queued_role(
                tx,
                &config(),
                &legacy_id,
                InvocationRole::Coding,
                NOW,
            )
        })
        .unwrap();
    assert!(
        explicit.is_none(),
        "cancelled Work blocks explicit role admission"
    );
    assert_eq!(
        read_execution_state(&store, &legacy_id),
        ExecutionState::Queued
    );
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty()
    );

    // (b) automatic recovery requeue/retry intents retire instead of
    // firing on the cancelled Work, leaving the legacy Execution parked.
    let store = SqliteStore::in_memory(2).unwrap();
    let (work, e1) = submit_work(&store, "k-recovery-block");
    let decision = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "ck10".into(),
            body: CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(decision, CommandDecision::Accepted { .. }));
    let paused_id = ExecutionId("e-legacy-paused".into());
    let mut intents = Vec::new();
    store
        .transact(|tx| {
            let base = tx.execution(&e1)?.unwrap();
            let seq = tx.alloc_seq()?;
            let mut paused = base.clone();
            paused.id = paused_id.clone();
            paused.ordinal = 1;
            paused.state = ExecutionState::Paused;
            paused.pause_reason = Some("test pause".into());
            paused.repair_prerequisites = vec![];
            paused.paused_since_unix_seconds = Some(NOW);
            paused.terminal_code = None;
            paused.outcome = None;
            paused.desired_action = None;
            paused.enqueued_seq = seq;
            // Replace the cancelled row's ordinal with a terminal one
            // first so the unique per-Work order stays intact.
            tx.apply(&Effect::InsertExecution { execution: paused })?;
            let intent_id = tx.alloc_id("ri")?;
            let scheduled_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertRecoveryIntent {
                intent: RecoveryIntent {
                    intent_id: intent_id.clone(),
                    work_id: work.clone(),
                    execution_id: Some(paused_id.clone()),
                    kind: "requeue".into(),
                    due_at_unix_seconds: NOW - 1,
                    generation: 2,
                    evidence_basis: "test".into(),
                    state: RecoveryIntentState::Pending,
                    retirement_reason: None,
                    retirement_generation: None,
                    scheduled_seq,
                },
            })?;
            intents.push((intent_id, "requeue".to_string(), paused_id.clone()));
            Ok(())
        })
        .unwrap();
    let scan = workloop_core::work::consume_due_recovery_intents(
        &store,
        &config(),
        &mut || NOW,
        None,
        None,
        16,
    )
    .unwrap();
    assert_eq!(
        scan.consumed, 0,
        "cancelled Work consumes no recovery intent"
    );
    assert_eq!(scan.retired, 1, "the due requeue intent retires: {scan:?}");
    assert_eq!(
        read_execution_state(&store, &paused_id),
        ExecutionState::Paused
    );
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty()
    );
    let intent = store
        .transact(|tx| {
            Ok(tx
                .recovery_intents()?
                .into_iter()
                .find(|i| i.intent_id == intents[0].0))
        })
        .unwrap()
        .expect("intent exists");
    assert_eq!(intent.state, RecoveryIntentState::Retired);
    assert_eq!(intent.retirement_reason.as_deref(), Some("work_cancelled"));
}

/// Finding (work.rs:18754): the durable Work terminal-intent check runs
/// before every Execution-state hold in both recovery fire paths, so a
/// due retry on a legacy paused Execution or a due requeue on a
/// stopping/uncertain Execution under a cancelled Work retires
/// `work_cancelled` instead of staying pending forever.
#[test]
fn cancelled_work_retires_due_recovery_intents_on_paused_and_stopping_executions() {
    for (label, state, kind) in [
        ("paused-retry", ExecutionState::Paused, "retry"),
        ("stopping-requeue", ExecutionState::Stopping, "requeue"),
        ("uncertain-requeue", ExecutionState::Uncertain, "requeue"),
        ("paused-requeue", ExecutionState::Paused, "requeue"),
    ] {
        let store = SqliteStore::in_memory(1).unwrap();
        let (work, e1) = submit_work(&store, &format!("k-rec-{label}"));
        let cancel = handle_command(
            &store,
            &config(),
            &CommandRequest {
                actor: Actor {
                    kind: ActorKind::Human,
                    external_id: "operator".into(),
                },
                origin: Origin("cli".into()),
                idempotency_key: format!("ck-rec-{label}"),
                body: CommandBody::Cancel {
                    work_id: work.clone(),
                    expected_work_version: 1,
                    execution_id: None,
                },
            },
            NOW,
        )
        .unwrap();
        assert!(matches!(cancel, CommandDecision::Accepted { .. }));
        let legacy_id = ExecutionId(format!("e-rec-{label}"));
        let intent_id = store
            .transact(|tx| {
                let base = tx.execution(&e1)?.unwrap();
                let seq = tx.alloc_seq()?;
                let mut legacy = base.clone();
                legacy.id = legacy_id.clone();
                legacy.ordinal = 1;
                legacy.state = state.clone();
                legacy.desired_action = None;
                legacy.terminal_code = None;
                legacy.outcome = None;
                legacy.enqueued_seq = seq;
                tx.apply(&Effect::InsertExecution { execution: legacy })?;
                let intent_id = tx.alloc_id("ri")?;
                let scheduled_seq = tx.alloc_seq()?;
                tx.apply(&Effect::InsertRecoveryIntent {
                    intent: RecoveryIntent {
                        intent_id: intent_id.clone(),
                        work_id: work.clone(),
                        execution_id: Some(legacy_id.clone()),
                        kind: kind.into(),
                        due_at_unix_seconds: NOW - 1,
                        generation: 2,
                        evidence_basis: "test".into(),
                        state: RecoveryIntentState::Pending,
                        retirement_reason: None,
                        retirement_generation: None,
                        scheduled_seq,
                    },
                })?;
                Ok(intent_id)
            })
            .unwrap();

        let scan = workloop_core::work::consume_due_recovery_intents(
            &store,
            &config(),
            &mut || NOW,
            None,
            None,
            16,
        )
        .unwrap();
        assert_eq!(
            scan.retired, 1,
            "{label}: the due {kind} intent retires: {scan:?}"
        );
        assert_eq!(scan.held.len(), 0, "{label}: nothing stays held: {scan:?}");
        let intent = store
            .transact(|tx| {
                Ok(tx
                    .recovery_intents()?
                    .into_iter()
                    .find(|i| i.intent_id == intent_id))
            })
            .unwrap()
            .expect("intent exists");
        assert_eq!(intent.state, RecoveryIntentState::Retired, "{label}");
        assert_eq!(
            intent.retirement_reason.as_deref(),
            Some("work_cancelled"),
            "{label}"
        );
        assert_eq!(
            read_execution_state(&store, &legacy_id),
            state,
            "{label}: the legacy Execution stays parked"
        );
    }
}

/// Finding (coverage.rs:210): classify_coverage consults the live Work
/// cancellation even when the caller passes a stale non-cancelled
/// Work id — the early open-arm return must not classify `Covered`.
#[test]
fn classify_coverage_consults_live_cancellation_over_a_stale_passed_work_id() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (stale_work, _stale_exec) = submit_work(&store, "k-stale-passed");
    let (live_work, _live_exec) = submit_work(&store, "k-cancelled-passed");
    let cr = change("cr-cancelled-passed", 67);
    let head = rev("h-cancelled-passed");
    bind_change(&store, &live_work, &cr);
    let cancel = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "ck-cancelled-passed".into(),
            body: CommandBody::Cancel {
                work_id: live_work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(cancel, CommandDecision::Accepted { .. }));
    let mut open = arm_row("arm-passed-open", &cr, &head, ArmState::Pending);
    open.bound_work_id = Some(stale_work.clone());
    insert_arm(&store, open);
    let class = store
        .transact(|tx| classify_coverage(tx, &cr, &head, Some(&stale_work), &config(), NOW))
        .unwrap();
    assert_eq!(
        class,
        CoverageClass::Declined,
        "the live bound Work's cancellation outranks a stale passed work_id"
    );
}

/// Move an Execution to terminal `Failed` without an operator cancel:
/// these #831 wait-linkage tests need a terminal Work that still has a
/// live machinery continuation, which a cancelled Work deliberately no
/// longer is (#910 closes its open arms).
fn fail_execution(store: &SqliteStore, id: &ExecutionId) {
    store
        .transact(|tx| {
            let mut execution = tx.execution(id)?.expect("execution exists");
            let from = execution.state.clone();
            execution.state = ExecutionState::Failed;
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: from,
            })
        })
        .unwrap();
}

fn set_wait_marker(store: &SqliteStore, work_id: &WorkId, at: i64) {
    store
        .transact(|tx| {
            let mut usage = tx
                .work_usage(work_id)?
                .unwrap_or_else(|| WorkUsage::new(work_id));
            usage.human_wait_open_since_unix_seconds = Some(at);
            tx.apply(&Effect::UpdateWorkUsage { usage })
        })
        .unwrap();
}

fn read_execution_state(store: &SqliteStore, id: &ExecutionId) -> ExecutionState {
    store
        .transact(|tx| tx.execution(id))
        .unwrap()
        .expect("execution exists")
        .state
}

/// INV-002: the repository-level cursor services the stalest scope
/// first — a repository with no coverage rows precedes every serviced
/// one, and a bounded pass rotates instead of always leading with the
/// first configured repository.
#[test]
fn repositories_service_least_recently_serviced_first() {
    let store = SqliteStore::in_memory(2).unwrap();
    let repository = repo();
    let other = other_repo();

    // Service `repository` once so `other` is the never-serviced tail.
    scan(&store, &repository, &[pull("cr-1", 1, "h-1")], 16, None);
    let ordered = store
        .transact(|tx| order_repositories_by_service(tx, &[repository.clone(), other.clone()]))
        .unwrap();
    assert_eq!(ordered, vec![other.clone(), repository.clone()]);

    // After `other` is serviced too the older stamp still loses.
    let stale_change = ChangeRequestRef {
        repository: other.clone(),
        change_request: ChangeRequestId::trusted("cr-9"),
        display_number: Some(9),
    };
    scan(
        &store,
        &other,
        &[ObservedPull {
            change: stale_change,
            head: CommitRevision::new(other.clone(), "h-9").unwrap(),
        }],
        16,
        None,
    );
    let ordered = store
        .transact(|tx| order_repositories_by_service(tx, &[repository.clone(), other.clone()]))
        .unwrap();
    assert_eq!(ordered, vec![repository.clone(), other.clone()]);
}

/// The scan's emits charge the same Work-wide ledger the entry
/// enforces for every producer — one bound, no reconciler carve-out.
/// The bound lives inside `evaluate`: the scan's emit lands inside
/// the quiet window as `recorded`, and the service pass applies the
/// refusal as a `dropped{arm_bound}` row against the bound Work.
#[test]
fn the_scan_shares_the_entry_arm_bound() {
    let store = SqliteStore::in_memory(2).unwrap();
    let repository = repo();
    let cr = change("cr-1", 1);
    let (work, _execution) = submit_work(&store, "k-scanbound");
    bind_change(&store, &work, &cr);
    let mut config = config();
    config.policy.max_review_arms_per_change = 1;

    insert_arm(&store, arm_row("arm-a", &cr, &rev("h-1"), ArmState::Armed));
    let report = scan_with(
        &store,
        &config,
        &repository,
        &[pull("cr-1", 1, "h-2")],
        16,
        None,
    );
    // The emit mints the arm — the bound is the gate's call, made at
    // evaluation, never a scan-side refusal.
    assert_eq!(report.armed, 1);
    let row = coverage_of(&store, &repository)
        .into_iter()
        .find(|r| r.change == cr)
        .expect("the coverage row recorded");
    assert!(
        row.decision.starts_with("arm:"),
        "the scan records the emit it made: {row:?}"
    );

    // The minted arm meets the bound at the service pass and drops —
    // the same refusal any producer's arm would record.
    service(&store, &config, NOW + DEBOUNCE as i64);
    let dropped = arms_of(&store, &cr)
        .into_iter()
        .find(|a| a.state == ArmState::Dropped)
        .expect("the scan's arm drops under the bound");
    assert_eq!(dropped.closed_reason.as_deref(), Some("arm_bound"));
    assert_eq!(
        dropped.bound_work_id.as_ref(),
        Some(&work),
        "the drop anchors the bound Work"
    );
}

/// Every emit past the bound records its own `dropped{arm_bound}`
/// row — the ledger keeps each refusal as the minted arm's terminal
/// record. There is no per-head drop dedup: a head the host keeps
/// reporting live keeps recording refusals (bounded by the emit
/// volume itself, and one open arm per change bounds the churn an
/// inside-window scan can mint).
#[test]
fn each_emit_past_the_bound_records_its_own_dropped_arm() {
    let store = SqliteStore::in_memory(2).unwrap();
    let change = change("cr-1", 1);
    let (work, _execution) = submit_work(&store, "k-drops");
    bind_change(&store, &work, &change);
    let max = 1;

    insert_arm(
        &store,
        arm_row("arm-a", &change, &rev("h-1"), ArmState::Armed),
    );

    let dropped = |store: &SqliteStore| -> usize {
        arms_of(store, &change)
            .iter()
            .filter(|a| a.state == ArmState::Dropped)
            .count()
    };

    for _ in 0..3 {
        let out = arm_now_bounded(&store, &due_request(&change, &rev("h-2")), max);
        assert!(
            matches!(out, ArmOutcome::Dropped { ref reason, .. } if reason == "arm_bound"),
            "each due emit drops on the bound: {out:?}"
        );
    }
    assert_eq!(
        dropped(&store),
        3,
        "every emit mints its own dropped row — no per-head dedup"
    );

    let out = arm_now_bounded(&store, &due_request(&change, &rev("h-3")), max);
    assert!(matches!(out, ArmOutcome::Dropped { .. }));
    let out = arm_now_bounded(&store, &due_request(&change, &rev("h-3")), max);
    assert!(matches!(out, ArmOutcome::Dropped { .. }));
    assert_eq!(dropped(&store), 5, "each head records its own drops");
}

/// An `armed` arm owns its resolved head while the review it sent is
/// still outstanding: the scan classifies the head `covered` and
/// names the dispatch — never `in_flight` — even while the change's
/// open arm names a different head. (Emit-side ordering note: an
/// *event* for the armed head while another head holds the open arm
/// retargets the open arm — supersession precedes the coverage dedup
/// in `arm_review_tx`, by the gate's own design.)
#[test]
fn an_armed_head_stays_covered_while_another_head_holds_the_open_arm() {
    let store = SqliteStore::in_memory(2).unwrap();
    let repository = repo();
    let cr = change("cr-1", 1);
    let (work, execution) = submit_work(&store, "k-armedhold");

    arm_now(&store, &request(&cr, &rev("h-1")));
    mark_armed(&store, &cr, &work, &execution);
    arm_now(&store, &request(&cr, &rev("h-2")));

    // An event for the armed head retargets the open arm — the gate's
    // supersession ordering — and records `superseded`; the scan still
    // classifies the head covered off the armed arm.
    let out = arm_now(&store, &request(&cr, &rev("h-1")));
    assert!(
        matches!(out, ArmOutcome::Recorded { .. }),
        "the armed head's emit retargets the open arm: {out:?}"
    );
    let open = open_arm(&store, &cr).expect("the open arm survives");
    assert_eq!(open.event_head, rev("h-1"));

    let class = store
        .transact(|tx| classify_coverage(tx, &cr, &rev("h-1"), None, &config(), NOW))
        .unwrap();
    assert_eq!(
        class,
        CoverageClass::Covered,
        "the armed arm's resolved head is covered, not in_flight"
    );

    let report = scan(&store, &repository, &[pull("cr-1", 1, "h-1")], 16, None);
    assert_eq!(report.armed, 0);
    let row = coverage_of(&store, &repository)
        .into_iter()
        .find(|r| r.change == cr)
        .expect("the coverage row recorded");
    assert_eq!(row.class, CoverageClass::Covered);
}

/// A head covered by a sealed round reports `sealed_round`, never an
/// `armed:` dispatch claim — the newest terminal arm row for the head
/// stays evidence (`arm_id`), not a phantom dispatch.
#[test]
fn a_sealed_round_covering_a_terminal_armed_head_reports_sealed_round() {
    let store = SqliteStore::in_memory(2).unwrap();
    let repository = repo();
    let (work, _e) = submit_work(&store, "k-sealed");
    let owned = change("cr-2", 2);
    let head = rev("h-owned");
    attribute_change(&store, &work, &owned, &head);

    insert_arm(&store, arm_row("arm-d", &owned, &head, ArmState::Dropped));
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertReviewRound {
                round: ReviewRound {
                    id: "round-s".into(),
                    work_id: work.clone(),
                    target: DiffTarget {
                        change: owned.clone(),
                        head: head.clone(),
                        base: None,
                        target_revision: None,
                    },
                    source: "reviewer".into(),
                    source_revision: None,
                    completeness: "complete".into(),
                    set_digest: "digest-s".into(),
                    generation: 1,
                    seq,
                },
                occurrences: vec![],
            })
        })
        .unwrap();

    let report = scan(&store, &repository, &[pull("cr-2", 2, "h-owned")], 16, None);
    assert_eq!(report.armed, 0);
    let row = coverage_of(&store, &repository)
        .into_iter()
        .find(|r| r.change == owned)
        .expect("the coverage row recorded");
    assert_eq!(row.class, CoverageClass::Covered);
    assert_eq!(row.decision, "sealed_round");
    assert_eq!(
        row.arm_id.as_deref(),
        Some("arm-d"),
        "the terminal row is evidence, not a dispatch claim"
    );
}

/// Finding (coverage.rs:542/582): a cancelled Work resolvable only
/// through its embedded adoption record still records the scan's
/// post-cancel head observation and the coverage row's Work id, so a
/// later explicit `adopt` recovery naming that observed head succeeds.
#[test]
fn cancelled_work_scan_records_observed_head_and_work_id_for_adopt_recovery() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, _e1) = submit_work(&store, "k-cancel-scan-head");
    let old_head = rev(&"1".repeat(40));
    let new_head = rev(&"2".repeat(40));
    let base = rev(&"3".repeat(40));
    let cr = change("cr-cancel-scan-head", 65);
    let mut work_row = store.transact(|tx| tx.work(&work)).unwrap().unwrap();
    let expected = work_row.version;
    work_row.change_binding = Some(Box::new(workloop_core::domain::ChangeBinding {
        change: cr.clone(),
        source_branch: "contrib/scan".into(),
        target_branch: "main".into(),
        head: old_head.clone(),
        base: base.clone(),
        adopted_by: Actor {
            kind: ActorKind::Human,
            external_id: "operator".into(),
        },
        adopted_seq: 1,
    }));
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateWork {
                work: work_row,
                expected,
            })
        })
        .unwrap();
    let cancel = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "ck-cancel-scan-head".into(),
            body: CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(cancel, CommandDecision::Accepted { .. }));
    // The cancelled Work's arm entry records the post-cancel head under
    // its embedded-adoption subject even before the coverage scan runs.
    let skipped = arm_now(&store, &request(&cr, &new_head));
    assert!(
        matches!(&skipped, ArmOutcome::Skipped { reason, .. } if reason == "work_cancelled"),
        "the cancelled arm entry skips: {skipped:?}"
    );
    let claimed_subject = store
        .transact(|tx| {
            Ok(tx
                .observations_for_change(&cr)?
                .into_iter()
                .find(|o| {
                    matches!(
                        &o.fact,
                        ObservationFact::ChangeHead { head, .. } if *head == new_head
                    )
                })
                .and_then(|o| o.subject_work_id))
        })
        .unwrap();
    assert_eq!(
        claimed_subject.as_ref(),
        Some(&work),
        "the embedded-adoption Work is the head claim's subject"
    );
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(work.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::ChangeHead {
                        change: cr.clone(),
                        head: old_head.clone(),
                    },
                    observed_unix_seconds: NOW - 100,
                },
            })?;
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertReviewRound {
                round: ReviewRound {
                    id: "round-cancel-scan-head".into(),
                    work_id: work.clone(),
                    target: DiffTarget {
                        change: cr.clone(),
                        head: new_head.clone(),
                        base: None,
                        target_revision: None,
                    },
                    source: "reviewer".into(),
                    source_revision: None,
                    completeness: "complete".into(),
                    set_digest: "digest-cancel-scan-head".into(),
                    generation: 1,
                    seq,
                },
                occurrences: vec![],
            })
        })
        .unwrap();

    let report = scan(
        &store,
        &repo(),
        &[pull("cr-cancel-scan-head", 65, &"2".repeat(40))],
        16,
        None,
    );
    assert_eq!(report.scanned, 1);
    let row = coverage_of(&store, &repo())
        .into_iter()
        .find(|r| r.change == cr)
        .expect("the coverage row recorded");
    assert_eq!(row.class, CoverageClass::Covered);
    assert_eq!(row.decision, "sealed_round");
    assert_eq!(
        row.work_id.as_ref(),
        Some(&work),
        "the embedded adoption Work is recorded on the coverage row"
    );
    let latest_head = store
        .transact(|tx| {
            Ok(tx
                .observations_for_change(&cr)?
                .into_iter()
                .filter_map(|o| match o.fact {
                    ObservationFact::ChangeHead { head, .. } => {
                        Some((o.observed_unix_seconds, head))
                    }
                    _ => None,
                })
                .max_by_key(|(t, _)| *t)
                .map(|(_, head)| head))
        })
        .unwrap();
    assert_eq!(
        latest_head,
        Some(new_head.clone()),
        "the cancelled Work's scan records the observed post-cancel head"
    );

    let adopted = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "ck-adopt-cancel-scan-head".into(),
            body: CommandBody::Adopt {
                intent: "recover the cancelled scanned change".into(),
                sources: vec![],
                constraints: vec![],
                verification_argv: vec![],
                verification_writable_paths: vec![],
                invariant_set: None,
                binding: Box::new(AdoptBinding {
                    change: cr.clone(),
                    source_branch: "contrib/scan".into(),
                    target_branch: "main".into(),
                    head: new_head.clone(),
                    base: base.clone(),
                }),
            },
        },
        NOW + 100,
    )
    .unwrap();
    assert!(
        matches!(
            adopted,
            CommandDecision::Accepted {
                effect: CommandEffect::WorkCreated { .. },
                ..
            }
        ),
        "recovery adopts the observed head: {adopted:?}"
    );
}

/// Finding (coverage.rs:556): a cancelled Work's `Armed` arm row does
/// not cover its head (`armed_review_outstanding` is false), so a head
/// covered by that Work's sealed complete round reports `sealed_round`,
/// never a phantom `armed:` dispatch.
#[test]
fn a_sealed_round_on_a_cancelled_work_reports_sealed_round_not_armed() {
    let store = SqliteStore::in_memory(2).unwrap();
    let repository = repo();
    let (work, _e) = submit_work(&store, "k-cancel-sealed");
    let owned = change("cr-cancel-sealed", 3);
    let head = rev("h-cancel-owned");
    bind_change(&store, &work, &owned);
    let cancel = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "ck-cancel-sealed".into(),
            body: CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(cancel, CommandDecision::Accepted { .. }));

    let mut armed = arm_row("arm-cancelled", &owned, &head, ArmState::Armed);
    armed.bound_work_id = Some(work.clone());
    insert_arm(&store, armed);
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertReviewRound {
                round: ReviewRound {
                    id: "round-cancel-sealed".into(),
                    work_id: work.clone(),
                    target: DiffTarget {
                        change: owned.clone(),
                        head: head.clone(),
                        base: None,
                        target_revision: None,
                    },
                    source: "reviewer".into(),
                    source_revision: None,
                    completeness: "complete".into(),
                    set_digest: "digest-cancel-sealed".into(),
                    generation: 1,
                    seq,
                },
                occurrences: vec![],
            })
        })
        .unwrap();

    let report = scan(
        &store,
        &repository,
        &[pull("cr-cancel-sealed", 3, "h-cancel-owned")],
        16,
        None,
    );
    assert_eq!(report.armed, 0);
    let row = coverage_of(&store, &repository)
        .into_iter()
        .find(|r| r.change == owned)
        .expect("the coverage row recorded");
    assert_eq!(row.class, CoverageClass::Covered);
    assert_eq!(
        row.decision, "sealed_round",
        "the cancelled Work's armed row is evidence, not a dispatch claim"
    );
    assert_eq!(
        row.arm_id.as_deref(),
        Some("arm-cancelled"),
        "the newest terminal row remains the evidence id"
    );
}

/// Finding (arm.rs:1141): the gate's cancelled-work early skip replaces
/// a stale `bound_work_id` with the cancelled live Work; it still settles
/// the previous bound Work's execution-less wait in the same commit.
#[test]
fn cancelled_work_gate_skip_settles_the_previous_stale_bound_work_wait() {
    let store = SqliteStore::in_memory(2).unwrap();
    let owned = change("cr-stale-bound", 9);
    let head = rev("h-stale-bound");
    let (previous, e_prev) = submit_work(&store, "k-stale-bound-prev");
    bind_change(&store, &previous, &owned);
    let mut open = arm_row("arm-stale-bound", &owned, &head, ArmState::Pending);
    open.bound_work_id = Some(previous.clone());
    insert_arm(&store, open);
    // The previous Work's last Execution is terminal: while the open
    // arm names it, its execution-less wait stays held closed.
    store
        .transact(|tx| {
            let mut execution = tx.execution(&e_prev)?.unwrap();
            let from = execution.state.clone();
            execution.state = ExecutionState::Failed;
            execution.terminal_code = Some("failed".into());
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: from,
            })
        })
        .unwrap();
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&previous))
            .unwrap()
            .and_then(|u| u.human_wait_open_since_unix_seconds),
        None,
        "the open arm holds the previous Work's wait closed"
    );

    // The live binding now names a cancelled Work; the stale-bound arm
    // evaluates to the cancelled skip and must re-check the previous
    // Work's wait before overwriting its bound_work_id.
    let (cancelled_work, _e_cancelled) = submit_work(&store, "k-stale-bound-cancelled");
    let cancel = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "ck-stale-bound-cancel".into(),
            body: CommandBody::Cancel {
                work_id: cancelled_work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(cancel, CommandDecision::Accepted { .. }));
    store
        .transact(|tx| {
            let existing = tx
                .change_binding(&owned.repository, owned.change_request.as_str())?
                .expect("the initial binding exists");
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertChangeBinding {
                binding: workloop_core::arm::ChangeBinding {
                    repository: owned.repository.clone(),
                    change_request: owned.change_request.as_str().to_string(),
                    work_id: cancelled_work.clone(),
                    target_branch: Some("main".into()),
                    base: None,
                    target_revision: None,
                    provenance: BindingProvenance::Lane,
                    recorded_seq: seq,
                },
                expected_seq: existing.recorded_seq,
            })
        })
        .unwrap();

    let at = NOW + DEBOUNCE as i64;
    service(&store, &config(), at);
    let arm = arms_of(&store, &owned)
        .into_iter()
        .find(|a| a.arm_id == "arm-stale-bound")
        .expect("the arm row exists");
    assert_eq!(arm.state, ArmState::Skipped, "{arm:?}");
    assert_eq!(arm.closed_reason.as_deref(), Some("work_cancelled"));
    assert_eq!(arm.bound_work_id.as_ref(), Some(&cancelled_work));
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&previous))
            .unwrap()
            .and_then(|u| u.human_wait_open_since_unix_seconds),
        Some(at),
        "the previous stale-bound Work's execution-less wait re-opens in the closing commit"
    );
}

/// A repository whose enumeration returns no pulls still advances its
/// least-recently-serviced stamp — the cursor is a durable
/// per-repository record, not the newest coverage row, so a quiet
/// repository cannot permanently lead the ordering ahead of
/// repositories holding open PRs.
#[test]
fn a_repository_with_no_open_pulls_still_advances_its_service_stamp() {
    let store = SqliteStore::in_memory(2).unwrap();
    let repository = repo();
    let other = other_repo();

    let report = scan(&store, &repository, &[], 16, None);
    assert_eq!(report.scanned, 0);
    assert!(coverage_of(&store, &repository).is_empty());

    let ordered = store
        .transact(|tx| order_repositories_by_service(tx, &[repository.clone(), other.clone()]))
        .unwrap();
    assert_eq!(
        ordered,
        vec![other.clone(), repository.clone()],
        "the serviced repository rotates behind the never-serviced one"
    );
}

/// The coverage scan's position writes — the per-head coverage row
/// and the per-repository service stamp — are bounded cells, not
/// audited history: they must never mint an `event_log` row. Their
/// stamps draw from `id_counters` (`next_counter`, the merge-check
/// precedent); only audited arm writes grow the log. A scan over a
/// covered head writes nothing else, so `last_seq` must not move.
#[test]
fn coverage_position_writes_mint_no_event_log_rows() {
    let store = SqliteStore::in_memory(2).unwrap();
    let repository = repo();
    let cr = change("cr-4", 4);
    let (work, execution) = submit_work(&store, "k-position");

    // An armed row whose review is still outstanding covers the head
    // — the scan emits nothing for it.
    insert_arm(
        &store,
        armed_row("arm-c", &cr, &rev("h-c"), &work, &execution),
    );
    let before = store.transact(|tx| tx.last_seq()).unwrap();

    let report = scan(&store, &repository, &[pull("cr-4", 4, "h-c")], 16, None);
    assert_eq!(report.armed, 0);
    assert!(
        coverage_of(&store, &repository)
            .iter()
            .any(|r| r.change == cr),
        "the coverage row still records"
    );
    assert_eq!(
        store.transact(|tx| tx.last_seq()).unwrap(),
        before,
        "position stamps come from id_counters, never event_log"
    );

    // The cursor still advances: the serviced repository rotates
    // behind a never-serviced one.
    let ordered = store
        .transact(|tx| order_repositories_by_service(tx, &[repository.clone(), other_repo()]))
        .unwrap();
    assert_eq!(ordered.first(), Some(&other_repo()));
}

/// A `partial` review observation for an owned `(change, head)` —
/// recorded evidence that never sealed — classifies `incomplete` and
/// re-arms under the bound: the class is reachable without a sealed
/// round row.
#[test]
fn a_partial_review_observation_classifies_incomplete() {
    let store = SqliteStore::in_memory(2).unwrap();
    let repository = repo();
    let (work, _e) = submit_work(&store, "k-partial");
    let owned = change("cr-3", 3);
    let head = rev("h-partial");
    attribute_change(&store, &work, &owned, &head);

    store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(work.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::Review {
                        target: DiffTarget {
                            change: owned.clone(),
                            head: head.clone(),
                            base: None,
                            target_revision: None,
                        },
                        source: "reviewer".into(),
                        source_revision: None,
                        completeness: Completeness::Partial {
                            reason: "timeout".into(),
                        },
                        occurrences: vec![],
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();

    let class = store
        .transact(|tx| classify_coverage(tx, &owned, &head, Some(&work), &config(), NOW))
        .unwrap();
    assert_eq!(class, CoverageClass::Incomplete);

    let report = scan(
        &store,
        &repository,
        &[pull("cr-3", 3, "h-partial")],
        16,
        None,
    );
    assert_eq!(report.armed, 1);
    let row = coverage_of(&store, &repository)
        .into_iter()
        .find(|r| r.change == owned)
        .expect("the coverage row recorded");
    assert_eq!(row.class, CoverageClass::Incomplete);
    assert!(
        row.decision.starts_with("rearm:"),
        "the scan re-arms under the bound: {row:?}"
    );
}

/// #831 (verdict 769f6f01df46): a store can carry open arms for the
/// same logical change under different repository spellings (a
/// pre-unification raw-host row beside a canonical one, and multiple
/// raw spellings). The host-insensitive `open_arm` resolves the newest
/// as the live arm, and the arm write converges that row's stored
/// repository text to the canonical spelling. Every other open spelling
/// must be closed in the same write, or the canonicalizing UPDATE
/// collides with the textual `one_open_arm_per_change` unique index and
/// wedges the arm.
#[test]
fn an_arm_write_converges_open_rows_across_spellings() {
    let root = std::env::temp_dir().join(format!(
        "workloop-issue831-arm-spelling-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let db = root.join("store.db");
    let store = SqliteStore::open(&db, 2).unwrap();
    let raw_repo = RepositoryRef::new(
        HostInstanceId::trusted("api.github.com"),
        RepositoryId::trusted("local-repo"),
    );
    let raw_scheme_repo = RepositoryRef::new(
        HostInstanceId::trusted("https://api.github.com"),
        RepositoryId::trusted("local-repo"),
    );
    let canonical_repo = RepositoryRef::new(
        HostInstanceId::trusted("github.com"),
        RepositoryId::trusted("local-repo"),
    );
    let owned = ChangeRequestRef {
        repository: canonical_repo.clone(),
        change_request: ChangeRequestId::trusted("cr-spell-converge"),
        display_number: Some(9),
    };
    let raw_change = ChangeRequestRef {
        repository: raw_repo.clone(),
        change_request: ChangeRequestId::trusted("cr-spell-converge"),
        display_number: Some(9),
    };
    let raw_scheme_change = ChangeRequestRef {
        repository: raw_scheme_repo.clone(),
        change_request: ChangeRequestId::trusted("cr-spell-converge"),
        display_number: Some(9),
    };
    let other_host_change = ChangeRequestRef {
        repository: RepositoryRef::new(
            HostInstanceId::trusted("github.example.com"),
            RepositoryId::trusted("local-repo"),
        ),
        change_request: ChangeRequestId::trusted("cr-spell-converge"),
        display_number: Some(9),
    };
    let old_head = CommitRevision::new(canonical_repo.clone(), "h-1").unwrap();
    insert_arm(
        &store,
        arm_row("arm-spell-canonical", &owned, &old_head, ArmState::Pending),
    );
    insert_arm(
        &store,
        arm_row("arm-spell-raw", &raw_change, &old_head, ArmState::Pending),
    );
    insert_arm(
        &store,
        arm_row(
            "arm-spell-raw-scheme",
            &raw_scheme_change,
            &old_head,
            ArmState::Pending,
        ),
    );
    insert_arm(
        &store,
        arm_row(
            "arm-spell-other-host",
            &other_host_change,
            &old_head,
            ArmState::Pending,
        ),
    );

    let new_head = CommitRevision::new(canonical_repo, "h-2").unwrap();
    let outcome = arm_review(&store, &config(), &request(&owned, &new_head), NOW + 10)
        .expect("the arm write converges instead of colliding on the unique index");
    assert!(
        matches!(outcome, ArmOutcome::Recorded { .. }),
        "the emit re-targets the live arm: {outcome:?}"
    );
    let arms = arms_of(&store, &owned);
    assert_eq!(
        arms.len(),
        3,
        "all canonically-equal rows remain as history"
    );
    let open: Vec<_> = arms.iter().filter(|a| a.state.is_open()).collect();
    assert_eq!(open.len(), 1, "one logical open arm remains: {arms:?}");
    assert_eq!(
        open[0].arm_id.as_str(),
        "arm-spell-raw-scheme",
        "the newest row is the live arm"
    );
    assert_eq!(open[0].event_head.object, "h-2");
    for closed_id in ["arm-spell-canonical", "arm-spell-raw"] {
        let closed = arms.iter().find(|a| a.arm_id == closed_id).unwrap();
        assert_eq!(
            closed.state,
            ArmState::Superseded,
            "the older spelling {closed_id} is superseded residue"
        );
    }
    let other_host = store
        .transact(|tx| tx.review_arms())
        .unwrap()
        .into_iter()
        .find(|a| a.arm_id == "arm-spell-other-host")
        .expect("the different-host arm exists");
    assert_eq!(
        other_host.state,
        ArmState::Pending,
        "a same-repository-id row on another host is not converged"
    );
    drop(store);
    // Closed siblings keep their original stored spelling (the helper
    // updates only state/closed_reason); the live arm's repository
    // text converged to canonical.
    let conn = rusqlite::Connection::open(&db).unwrap();
    let stored_host = |arm_id: &str| -> String {
        conn.query_row(
            "SELECT json_extract(repository, '$.host') FROM review_arms WHERE arm_id=?1",
            [arm_id],
            |r| r.get(0),
        )
        .unwrap()
    };
    assert_eq!(stored_host("arm-spell-canonical"), "github.com");
    assert_eq!(stored_host("arm-spell-raw"), "api.github.com");
    assert_eq!(stored_host("arm-spell-raw-scheme"), "github.com");
    drop(conn);
    let _ = std::fs::remove_dir_all(&root);
}

/// Finding (projection.rs:462): a Work cancelled after its last Execution
/// already settled still projects as stopped, derives no retryable
/// `confirmed_failure`, and retires arm-drop Attention recorded before the
/// terminal outcome.
#[test]
fn cancelled_terminal_work_projects_stopped_and_retires_terminal_attention() {
    for (label, terminal) in [
        ("failed", ExecutionState::Failed),
        ("succeeded", ExecutionState::Succeeded),
    ] {
        let store = SqliteStore::in_memory(1).unwrap();
        let (work, e1) = submit_work(&store, &format!("k-cancel-proj-{label}"));
        let decision_seq = store
            .transact(|tx| {
                let decision_seq = tx.alloc_seq()?;
                tx.apply(&Effect::InsertRecoveryDecision {
                    decision: RecoveryDecision {
                        id: format!("rd-proj-{label}"),
                        work_id: work.clone(),
                        execution_id: Some(e1.clone()),
                        classification: "review_arm_dropped:arm_bound".into(),
                        signature: None,
                        prerequisites: vec![],
                        detail: "arm dropped before the terminal outcome".into(),
                        usage_after: serde_json::to_value(WorkUsage::new(&work))
                            .unwrap_or_default(),
                        seq: decision_seq,
                    },
                })?;
                let mut execution = tx.execution(&e1)?.unwrap();
                let from = execution.state.clone();
                let recorded_seq = tx.alloc_seq()?;
                execution.state = terminal.clone();
                execution.terminal_code = Some(label.into());
                execution.outcome = Some(Outcome {
                    state: terminal.clone(),
                    code: Some(label.into()),
                    detail: Some("terminal".into()),
                    evidence_refs: vec![],
                    recorded_seq,
                });
                tx.apply(&Effect::UpdateExecution {
                    execution,
                    expected_state: from,
                })?;
                Ok(decision_seq)
            })
            .unwrap();
        let _ = decision_seq;
        let decision = handle_command(
            &store,
            &config(),
            &CommandRequest {
                actor: Actor {
                    kind: ActorKind::Human,
                    external_id: "operator".into(),
                },
                origin: Origin("cli".into()),
                idempotency_key: format!("ck-proj-{label}"),
                body: CommandBody::Cancel {
                    work_id: work.clone(),
                    expected_work_version: 1,
                    execution_id: None,
                },
            },
            NOW,
        )
        .unwrap();
        assert!(
            matches!(decision, CommandDecision::Accepted { .. }),
            "{label}: cancel records the terminal intent: {decision:?}"
        );
        let result = store
            .transact(|tx| workloop_core::projection::work_list(tx, NOW))
            .unwrap();
        let workloop_core::projection::QueryResult::Found { value, .. } = result else {
            panic!("work_list resolves")
        };
        let item = value
            .items
            .iter()
            .find(|i| i.work_id == work)
            .expect("the cancelled Work is listed");
        assert_eq!(
            item.phase,
            workloop_core::projection::WorkPhase::Stopped,
            "{label}: a cancelled terminal Work is stopped, not completed/failed: {item:?}"
        );
        assert_eq!(
            item.outcome.as_ref().map(|o| &o.state),
            Some(&ExecutionState::Cancelled),
            "{label}: the projected outcome reflects the Work cancellation"
        );
        assert_eq!(
            item.attention_count, 0,
            "{label}: a cancelled Work owes no actionable Attention: {item:?}"
        );

        let detail = store
            .transact(|tx| workloop_core::projection::work_detail(tx, &work, NOW))
            .unwrap();
        let workloop_core::projection::QueryResult::Found { value: detail, .. } = detail else {
            panic!("work_detail resolves")
        };
        assert!(
            detail
                .attention
                .iter()
                .all(|a| a.reason != "confirmed_failure" && a.reason != "review_arm_dropped"),
            "{label}: cancelled Work derives neither retry nor arm-drop Attention: {:?}",
            detail.attention
        );
        let attention = store
            .transact(|tx| workloop_core::projection::attention(tx, Some(&work), NOW))
            .unwrap();
        let workloop_core::projection::QueryResult::Found { value: views, .. } = attention else {
            panic!("attention resolves")
        };
        assert!(
            views
                .iter()
                .all(|v| v.reason != "confirmed_failure" && v.reason != "review_arm_dropped"),
            "{label}: cancelled Work leaves no open Attention: {views:?}"
        );
    }
}

/// Finding (projection.rs:476): a terminal Work cancelled after its last
/// Execution settled uses the operator cancel's committed sequence as the
/// `work_terminal` boundary — an arm drop recorded after the prior
/// `failed`/`succeeded` settle but before the cancellation is retired,
/// while a fresh drop recorded after the cancellation stays actionable.
#[test]
fn cancelled_terminal_work_bounds_work_terminal_attention_at_the_cancel() {
    for (label, terminal) in [
        ("failed", ExecutionState::Failed),
        ("succeeded", ExecutionState::Succeeded),
    ] {
        let store = SqliteStore::in_memory(1).unwrap();
        let (work, e1) = submit_work(&store, &format!("k-cancel-bound-{label}"));
        let (prior_decision_seq, cancel_seq) = store
            .transact(|tx| {
                let mut execution = tx.execution(&e1)?.unwrap();
                let from = execution.state.clone();
                let recorded_seq = tx.alloc_seq()?;
                execution.state = terminal.clone();
                execution.terminal_code = Some(label.into());
                execution.outcome = Some(Outcome {
                    state: terminal.clone(),
                    code: Some(label.into()),
                    detail: Some("terminal".into()),
                    evidence_refs: vec![],
                    recorded_seq,
                });
                tx.apply(&Effect::UpdateExecution {
                    execution,
                    expected_state: from,
                })?;
                let decision_seq = tx.alloc_seq()?;
                tx.apply(&Effect::InsertRecoveryDecision {
                    decision: RecoveryDecision {
                        id: format!("rd-bound-{label}"),
                        work_id: work.clone(),
                        execution_id: Some(e1.clone()),
                        classification: "review_arm_dropped:arm_bound".into(),
                        signature: None,
                        prerequisites: vec![],
                        detail: "arm dropped after the prior settle, before cancel".into(),
                        usage_after: serde_json::to_value(WorkUsage::new(&work))
                            .unwrap_or_default(),
                        seq: decision_seq,
                    },
                })?;
                Ok((decision_seq, tx.last_seq()?))
            })
            .unwrap();
        // Before cancellation the drop is actionable on both terminal shapes.
        let detail = store
            .transact(|tx| workloop_core::projection::work_detail(tx, &work, NOW))
            .unwrap();
        let workloop_core::projection::QueryResult::Found { value: detail, .. } = detail else {
            panic!("work_detail resolves")
        };
        assert!(
            detail
                .attention
                .iter()
                .any(|a| a.reason == "review_arm_dropped"),
            "{label}: the pre-cancel drop surfaces before cancellation: {:?}",
            detail.attention
        );

        let decision = handle_command(
            &store,
            &config(),
            &CommandRequest {
                actor: Actor {
                    kind: ActorKind::Human,
                    external_id: "operator".into(),
                },
                origin: Origin("cli".into()),
                idempotency_key: format!("ck-cancel-bound-{label}"),
                body: CommandBody::Cancel {
                    work_id: work.clone(),
                    expected_work_version: 1,
                    execution_id: None,
                },
            },
            NOW,
        )
        .unwrap();
        assert!(
            matches!(decision, CommandDecision::Accepted { .. }),
            "{label}: cancel records the terminal intent: {decision:?}"
        );
        let cancel_committed_at = match &decision {
            CommandDecision::Accepted { committed_at, .. } => *committed_at,
            _ => unreachable!(),
        };
        assert!(
            cancel_committed_at > prior_decision_seq && cancel_committed_at >= cancel_seq,
            "{label}: the cancel boundary follows the pre-cancel drop: {cancel_committed_at} <= {prior_decision_seq}"
        );
        let stored = store.transact(|tx| tx.work(&work)).unwrap().unwrap();
        assert_eq!(
            stored.terminal_intent_seq,
            Some(cancel_committed_at),
            "{label}: the Work records the cancel command's committed sequence"
        );
        // A repeat cancel under a different key is a no-op and must not
        // move the recorded boundary forward.
        let repeat = handle_command(
            &store,
            &config(),
            &CommandRequest {
                actor: Actor {
                    kind: ActorKind::Human,
                    external_id: "operator".into(),
                },
                origin: Origin("cli".into()),
                idempotency_key: format!("ck-cancel-bound-repeat-{label}"),
                body: CommandBody::Cancel {
                    work_id: work.clone(),
                    expected_work_version: 2,
                    execution_id: None,
                },
            },
            NOW + 100,
        )
        .unwrap();
        assert!(
            matches!(
                repeat,
                CommandDecision::Accepted {
                    work_version: Some(2),
                    ..
                }
            ),
            "{label}: repeat cancel is a no-op: {repeat:?}"
        );
        let stored = store.transact(|tx| tx.work(&work)).unwrap().unwrap();
        assert_eq!(
            stored.terminal_intent_seq,
            Some(cancel_committed_at),
            "{label}: a repeat cancel leaves the boundary unchanged"
        );

        let scan = store
            .transact(|tx| {
                workloop_core::projection::attention_bounded(
                    tx,
                    Some(&work),
                    NOW,
                    usize::MAX,
                    0,
                    &mut || NOW,
                    None,
                )
            })
            .unwrap();
        let workloop_core::projection::QueryResult::Found { value: scan, .. } = scan else {
            panic!("attention scan resolves")
        };
        assert!(
            scan.views.iter().all(|v| v.reason != "review_arm_dropped"),
            "{label}: the pre-cancel arm drop leaves the actionable set: {:?}",
            scan.views
        );
        assert!(
            scan.superseded.iter().any(|s| s.scope == work
                && s.superseded == workloop_core::projection::AttentionSupersession::WorkTerminal),
            "{label}: the pre-cancel drop retires as work_terminal: {:?}",
            scan.superseded
        );

        // A fresh drop recorded after the cancellation is a new obligation.
        store
            .transact(|tx| {
                let seq = tx.alloc_seq()?;
                tx.apply(&Effect::InsertRecoveryDecision {
                    decision: RecoveryDecision {
                        id: format!("rd-fresh-after-cancel-{label}"),
                        work_id: work.clone(),
                        execution_id: Some(e1.clone()),
                        classification: "review_arm_dropped:arm_bound".into(),
                        signature: None,
                        prerequisites: vec![],
                        detail: "fresh drop after the cancellation".into(),
                        usage_after: serde_json::to_value(WorkUsage::new(&work))
                            .unwrap_or_default(),
                        seq,
                    },
                })
            })
            .unwrap();
        let attention = store
            .transact(|tx| workloop_core::projection::attention(tx, Some(&work), NOW))
            .unwrap();
        let workloop_core::projection::QueryResult::Found { value: views, .. } = attention else {
            panic!("attention resolves")
        };
        assert!(
            views.iter().any(|v| v.reason == "review_arm_dropped"),
            "{label}: a fresh post-cancel arm drop remains actionable: {views:?}"
        );
    }
}

/// Finding (work.rs:5047): an operator cancel arriving while the Execution
/// is already stopping/uncertain with `desired_action=fail` records the
/// durable Work terminal intent, closes open arms, and advances the Work
/// version on the first cancel; when the stop settles `failed` the Work
/// stays cancelled and automatic review paths stay suppressed.
#[test]
fn cancel_during_a_fail_stop_records_durable_terminal_intent() {
    for (label, state) in [
        ("stopping", ExecutionState::Stopping),
        ("uncertain", ExecutionState::Uncertain),
    ] {
        let store = SqliteStore::in_memory(1).unwrap();
        let (work, e1) = submit_work(&store, &format!("k-fail-stop-{label}"));
        let cr = change(&format!("cr-fail-stop-{label}"), 63);
        bind_change(&store, &work, &cr);
        let issue_ref = IssueRef {
            repository: repo(),
            issue: IssueId::trusted(format!("issue-fail-stop-{label}")),
            display_number: Some(63),
        };
        let mut arm = arm_row(
            &format!("arm-fail-stop-{label}"),
            &cr,
            &rev("h-1"),
            ArmState::Pending,
        );
        arm.bound_work_id = Some(work.clone());
        insert_arm(&store, arm);
        store
            .transact(|tx| {
                let mut execution = tx.execution(&e1)?.unwrap();
                execution.state = state.clone();
                execution.desired_action = Some(DesiredAction::Fail);
                execution.stop_cause = Some("runtime_budget_exhausted".into());
                tx.apply(&Effect::UpdateExecution {
                    execution,
                    expected_state: ExecutionState::Queued,
                })?;
                tx.apply(&Effect::InsertIssueClaims {
                    work_id: work.clone(),
                    issues: vec![issue_ref.clone()],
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
                idempotency_key: format!("ck-fail-stop-{label}"),
                body: CommandBody::Cancel {
                    work_id: work.clone(),
                    expected_work_version: 1,
                    execution_id: None,
                },
            },
            NOW,
        )
        .unwrap();
        assert!(
            matches!(
                decision,
                CommandDecision::Accepted {
                    work_version: Some(2),
                    ..
                }
            ),
            "{label}: the first operator cancel records intent and bumps the version: {decision:?}"
        );
        let stored = store.transact(|tx| tx.work(&work)).unwrap().unwrap();
        assert_eq!(stored.version, 2, "{label}");
        assert_eq!(
            stored.terminal_intent,
            Some(WorkTerminalIntent::Cancelled),
            "{label}: operator cancel records durable terminal intent"
        );
        let execution = store.transact(|tx| tx.execution(&e1)).unwrap().unwrap();
        assert_eq!(execution.state, state, "{label}: stop continues");
        assert_eq!(
            execution.desired_action,
            Some(DesiredAction::Fail),
            "{label}: the recorded stop cause is retained"
        );
        assert_eq!(
            execution.stop_cause.as_deref(),
            Some("runtime_budget_exhausted"),
            "{label}"
        );
        let arm = arms_of(&store, &cr)
            .into_iter()
            .find(|a| a.arm_id == format!("arm-fail-stop-{label}"))
            .expect("the arm remains as history");
        assert_eq!(arm.state, ArmState::Skipped, "{label}: {arm:?}");
        assert_eq!(arm.closed_reason.as_deref(), Some("work_cancelled"));
        assert_eq!(
            store
                .transact(|tx| tx.issue_claim(&issue_ref))
                .unwrap()
                .as_ref(),
            Some(&work),
            "{label}: cancel while a writer stop is unproven keeps the issue claim"
        );

        if state == ExecutionState::Stopping {
            assert!(
                workloop_core::work::settle_writerless_stop(&store, &config(), &e1, NOW).unwrap(),
                "{label}: the writerless stop settles"
            );
            let execution = store.transact(|tx| tx.execution(&e1)).unwrap().unwrap();
            assert_eq!(execution.state, ExecutionState::Failed, "{label}");
            assert_eq!(
                execution.terminal_code.as_deref(),
                Some("runtime_budget_exhausted"),
                "{label}: the recorded failure cause lands"
            );
            let stored = store.transact(|tx| tx.work(&work)).unwrap().unwrap();
            assert_eq!(
                stored.terminal_intent,
                Some(WorkTerminalIntent::Cancelled),
                "{label}: settle keeps the durable operator cancellation"
            );
            assert_eq!(
                store.transact(|tx| tx.issue_claim(&issue_ref)).unwrap(),
                None,
                "{label}: the settled stop releases the issue claim"
            );
        }

        // Projection, coverage, and the arm gate all honour the durable
        // cancellation even though the stop settled `failed`.
        let result = store
            .transact(|tx| workloop_core::projection::work_list(tx, NOW))
            .unwrap();
        let workloop_core::projection::QueryResult::Found { value, .. } = result else {
            panic!("work_list resolves")
        };
        let item = value
            .items
            .iter()
            .find(|i| i.work_id == work)
            .expect("the Work is listed");
        if state == ExecutionState::Stopping {
            assert_eq!(
                item.phase,
                workloop_core::projection::WorkPhase::Stopped,
                "{label}: the cancelled Work is stopped: {item:?}"
            );
            assert_eq!(
                item.outcome.as_ref().map(|o| &o.state),
                Some(&ExecutionState::Cancelled),
                "{label}: the projected outcome is the Work cancellation"
            );
        } else {
            assert_eq!(
                item.phase,
                workloop_core::projection::WorkPhase::Unknown,
                "{label}: the uncertain stop still projects its real unknown phase: {item:?}"
            );
        }
        assert_eq!(
            item.attention_count, 0,
            "{label}: the cancelled Work derives no retry Attention: {item:?}"
        );
        let class = store
            .transact(|tx| classify_coverage(tx, &cr, &rev("h-1"), Some(&work), &config(), NOW))
            .unwrap();
        assert_eq!(class, CoverageClass::Declined, "{label}");
        let outcome = arm_now(&store, &request(&cr, &rev("h-1")));
        assert!(
            matches!(&outcome, ArmOutcome::Skipped { reason, .. } if reason == "work_cancelled"),
            "{label}: automatic arming stays suppressed: {outcome:?}"
        );

        // A repeat cancel against the already intended Work stays the
        // documented no-op with no new version.
        let repeat = handle_command(
            &store,
            &config(),
            &CommandRequest {
                actor: Actor {
                    kind: ActorKind::Human,
                    external_id: "operator".into(),
                },
                origin: Origin("cli".into()),
                idempotency_key: format!("ck-fail-stop-repeat-{label}"),
                body: CommandBody::Cancel {
                    work_id: work.clone(),
                    expected_work_version: 2,
                    execution_id: None,
                },
            },
            NOW + 100,
        )
        .unwrap();
        assert!(
            matches!(
                repeat,
                CommandDecision::Accepted {
                    work_version: Some(2),
                    ..
                }
            ),
            "{label}: repeat cancel is a no-op: {repeat:?}"
        );
    }
}

/// Finding (projection.rs:899): while an operator cancel stop is still
/// in flight (`stopping`/`uncertain`), arm drops recorded before the
/// cancel command already retire as `work_terminal` at its committed
/// sequence boundary.
#[test]
fn in_flight_cancel_retires_pre_cancel_arm_drops_at_the_cancel_boundary() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, e1) = submit_work(&store, "k-cancel-inflight-attn");
    store
        .transact(|tx| {
            let mut execution = tx.execution(&e1)?.unwrap();
            let from = execution.state.clone();
            execution.state = ExecutionState::Running;
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: from,
            })?;
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertRecoveryDecision {
                decision: RecoveryDecision {
                    id: "rd-before-inflight-cancel".into(),
                    work_id: work.clone(),
                    execution_id: Some(e1.clone()),
                    classification: "review_arm_dropped:arm_bound".into(),
                    signature: None,
                    prerequisites: vec![],
                    detail: "arm dropped before the operator cancel".into(),
                    usage_after: serde_json::to_value(WorkUsage::new(&work)).unwrap_or_default(),
                    seq,
                },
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
            idempotency_key: "ck-inflight-attn".into(),
            body: CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    let cancel_seq = match &decision {
        CommandDecision::Accepted { committed_at, .. } => *committed_at,
        other => panic!("cancel accepted: {other:?}"),
    };
    let execution = store.transact(|tx| tx.execution(&e1)).unwrap().unwrap();
    assert_eq!(execution.state, ExecutionState::Stopping);
    let stored = store.transact(|tx| tx.work(&work)).unwrap().unwrap();
    assert_eq!(stored.terminal_intent_seq, Some(cancel_seq));

    let scan = store
        .transact(|tx| {
            workloop_core::projection::attention_bounded(
                tx,
                Some(&work),
                NOW,
                usize::MAX,
                0,
                &mut || NOW,
                None,
            )
        })
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value: scan, .. } = scan else {
        panic!("attention scan resolves")
    };
    assert!(
        scan.views.iter().all(|v| v.reason != "review_arm_dropped"),
        "the pre-cancel arm drop is not actionable while the stop is in flight: {:?}",
        scan.views
    );
    assert!(
        scan.superseded.iter().any(|s| s.scope == work
            && s.superseded == workloop_core::projection::AttentionSupersession::WorkTerminal),
        "the pre-cancel arm drop retires as work_terminal at the cancel boundary: {:?}",
        scan.superseded
    );
}

/// Finding (projection.rs:488 / 1262): a Work cancelled while its
/// Execution is still running records the cancel command's committed
/// sequence as the `work_terminal` boundary; an arm drop recorded after
/// the operator cancel but before writer-stop settlement stays actionable
/// even after the Execution row settles `cancelled` later.
#[test]
fn arm_drop_after_cancel_before_writer_stop_settlement_stays_actionable() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, e1) = submit_work(&store, "k-cancel-midstop");
    store
        .transact(|tx| {
            let mut execution = tx.execution(&e1)?.unwrap();
            let from = execution.state.clone();
            execution.state = ExecutionState::Running;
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
            idempotency_key: "ck-cancel-midstop".into(),
            body: CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    let cancel_committed_at = match &decision {
        CommandDecision::Accepted {
            committed_at,
            work_version: Some(2),
            ..
        } => *committed_at,
        other => panic!("cancel records terminal intent: {other:?}"),
    };
    let stored = store.transact(|tx| tx.work(&work)).unwrap().unwrap();
    assert_eq!(stored.terminal_intent_seq, Some(cancel_committed_at));
    let execution = store.transact(|tx| tx.execution(&e1)).unwrap().unwrap();
    assert_eq!(execution.state, ExecutionState::Stopping);

    // The drop lands after the operator cancel, while the writer stop is
    // still unproven, before writer-stop settlement records the terminal
    // Execution outcome.
    let decision_seq = store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertRecoveryDecision {
                decision: RecoveryDecision {
                    id: "rd-after-cancel-midstop".into(),
                    work_id: work.clone(),
                    execution_id: Some(e1.clone()),
                    classification: "review_arm_dropped:arm_bound".into(),
                    signature: None,
                    prerequisites: vec![],
                    detail: "arm dropped after cancel, before writer-stop settlement".into(),
                    usage_after: serde_json::to_value(WorkUsage::new(&work)).unwrap_or_default(),
                    seq,
                },
            })?;
            Ok(seq)
        })
        .unwrap();
    assert!(decision_seq > cancel_committed_at);
    assert!(
        workloop_core::work::settle_writerless_stop(&store, &config(), &e1, NOW).unwrap(),
        "the writerless stop settles"
    );
    let settled = store.transact(|tx| tx.execution(&e1)).unwrap().unwrap();
    assert_eq!(settled.state, ExecutionState::Cancelled);
    assert!(
        settled
            .outcome
            .as_ref()
            .is_some_and(|outcome| outcome.recorded_seq > decision_seq),
        "settlement records a later outcome sequence than the arm drop"
    );

    let scan = store
        .transact(|tx| {
            workloop_core::projection::attention_bounded(
                tx,
                Some(&work),
                NOW,
                usize::MAX,
                0,
                &mut || NOW,
                None,
            )
        })
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value: scan, .. } = scan else {
        panic!("attention scan resolves")
    };
    assert!(
        scan.views.iter().any(|v| v.reason == "review_arm_dropped"),
        "the post-cancel arm drop stays actionable after settlement: {:?}",
        scan.views
    );
    assert!(
        scan.superseded
            .iter()
            .all(|s| s.superseded != workloop_core::projection::AttentionSupersession::WorkTerminal),
        "settlement must not move the work_terminal boundary past the cancel: {:?}",
        scan.superseded
    );
}

/// Finding (arm.rs:385): a cancelled Work's arm entry still records the
/// incoming `ChangeHead` observation before returning the terminal skip,
/// so a later authorized `adopt` recovery naming that post-cancel head is
/// not refused `stale_head` against the pre-cancel observation.
#[test]
fn cancelled_work_arm_skip_records_head_claim_for_later_adopt_recovery() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, _e1) = submit_work(&store, "k-cancel-head-claim");
    let cr = change("cr-cancel-head-claim", 64);
    bind_change(&store, &work, &cr);
    let old_head = rev(&"c".repeat(40));
    let new_head = rev(&"d".repeat(40));
    let base = rev(&"e".repeat(40));
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(work.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::ChangeHead {
                        change: cr.clone(),
                        head: old_head.clone(),
                    },
                    observed_unix_seconds: NOW - 100,
                },
            })
        })
        .unwrap();
    let cancel = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "ck-cancel-head-claim".into(),
            body: CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(cancel, CommandDecision::Accepted { .. }));

    let outcome = arm_now(&store, &request(&cr, &new_head));
    assert!(
        matches!(&outcome, ArmOutcome::Skipped { reason, .. } if reason == "work_cancelled"),
        "the cancelled Work's arm entry is a terminal skip: {outcome:?}"
    );
    let latest_head = store
        .transact(|tx| {
            Ok(tx
                .observations_for_change(&cr)?
                .into_iter()
                .filter_map(|o| match o.fact {
                    ObservationFact::ChangeHead { head, .. } => {
                        Some((o.observed_unix_seconds, head))
                    }
                    _ => None,
                })
                .max_by_key(|(t, _)| *t)
                .map(|(_, head)| head))
        })
        .unwrap();
    assert_eq!(
        latest_head,
        Some(new_head.clone()),
        "the skipped arm still records the observed post-cancel head"
    );

    let adopted = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "ck-adopt-after-cancel".into(),
            body: CommandBody::Adopt {
                intent: "recover the cancelled change".into(),
                sources: vec![],
                constraints: vec![],
                verification_argv: vec![],
                verification_writable_paths: vec![],
                invariant_set: None,
                binding: Box::new(AdoptBinding {
                    change: cr.clone(),
                    source_branch: "contrib/recovered".into(),
                    target_branch: "main".into(),
                    head: new_head.clone(),
                    base: base.clone(),
                }),
            },
        },
        NOW + 100,
    )
    .unwrap();
    assert!(
        matches!(
            adopted,
            CommandDecision::Accepted {
                effect: CommandEffect::WorkCreated { .. },
                ..
            }
        ),
        "recovery adopts the currently observed head: {adopted:?}"
    );
}

/// Finding (arm.rs:407): a cancelled Work's delivery-bound skip persists
/// the delivery identity with the head observation, so a redelivery
/// reusing that identity with different content is rejected and cannot
/// inject a newer `ChangeHead` observation for recovery.
#[test]
fn cancelled_work_delivery_skip_rejects_reused_delivery_id() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, _e1) = submit_work(&store, "k-cancel-delivery");
    let cr = change("cr-cancel-delivery", 66);
    bind_change(&store, &work, &cr);
    let cancel = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "ck-cancel-delivery".into(),
            body: CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(cancel, CommandDecision::Accepted { .. }));

    let delivery = DeliveryId {
        scope: DeliveryScope::Host { host: host() },
        source: "github.webhook".into(),
        event_id: "evt-cancel-1".into(),
    };
    let head1 = rev(&"4".repeat(40));
    let head2 = rev(&"5".repeat(40));
    let mut req = request(&cr, &head1);
    req.source = ArmSource::Webhook;
    req.delivery = Some(delivery.clone());
    req.emitted_at_unix_seconds = Some(NOW);
    let first = arm_now(&store, &req);
    assert!(
        matches!(&first, ArmOutcome::Skipped { reason, .. } if reason == "work_cancelled"),
        "the first cancelled skip commits: {first:?}"
    );
    let recorded = store
        .transact(|tx| {
            Ok(tx.observations_for_change(&cr)?.into_iter().find(|o| {
                matches!(
                    &o.fact,
                    ObservationFact::ChangeHead { head, .. } if *head == head1
                ) && o.delivery.is_some()
            }))
        })
        .unwrap()
        .expect("the cancelled skip persists its delivery identity");
    assert!(
        matches!(
            &recorded.fact,
            ObservationFact::ChangeHead { head, .. } if *head == head1
        ),
        "the recorded claim names the delivered head: {recorded:?}"
    );

    // Identical replay is not a conflict (even when the emit stamp is
    // absent or was clamped against an earlier `now`) and writes no
    // duplicate row.
    let replay = arm_now(&store, &req);
    assert!(
        matches!(&replay, ArmOutcome::Skipped { reason, .. } if reason == "work_cancelled"),
        "an identical redelivery stays the cancelled skip: {replay:?}"
    );
    for (label, replay_req) in [
        ("absent-emit", {
            let mut r = req.clone();
            r.delivery = Some(DeliveryId {
                scope: DeliveryScope::Host { host: host() },
                source: "github.webhook".into(),
                event_id: "evt-cancel-no-emit".into(),
            });
            r.emitted_at_unix_seconds = None;
            r
        }),
        ("future-emit", {
            let mut r = req.clone();
            r.delivery = Some(DeliveryId {
                scope: DeliveryScope::Host { host: host() },
                source: "github.webhook".into(),
                event_id: "evt-cancel-future".into(),
            });
            r.emitted_at_unix_seconds = Some(NOW + 10_000);
            r
        }),
    ] {
        let first = arm_now(&store, &replay_req);
        assert!(
            matches!(&first, ArmOutcome::Skipped { reason, .. } if reason == "work_cancelled"),
            "{label}: first delivery skipped: {first:?}"
        );
        // Replay at a later observed clock with the same emit stamp.
        let later =
            workloop_core::arm::arm_review(&store, &config(), &replay_req, NOW + 5_000).unwrap();
        assert!(
            matches!(&later, ArmOutcome::Skipped { reason, .. } if reason == "work_cancelled"),
            "{label}: faithful later replay stays skipped, not conflict: {later:?}"
        );
    }

    // Different content under the same delivery identity is refused and
    // never records the conflicting head observation.
    let mut conflicting = req.clone();
    conflicting.event_head = head2.clone();
    let rejected = arm_now(&store, &conflicting);
    let ArmOutcome::Rejected { reason } = rejected else {
        panic!("conflicting delivery content must be rejected: {rejected:?}")
    };
    assert!(
        reason.contains("delivery"),
        "the refusal names the delivery conflict: {reason}"
    );
    let latest_head = store
        .transact(|tx| {
            Ok(tx
                .observations_for_change(&cr)?
                .into_iter()
                .filter_map(|o| match o.fact {
                    ObservationFact::ChangeHead { head, .. } => {
                        Some((o.observed_unix_seconds, head))
                    }
                    _ => None,
                })
                .max_by_key(|(t, _)| *t)
                .map(|(_, head)| head))
        })
        .unwrap();
    assert_eq!(
        latest_head,
        Some(head1.clone()),
        "the rejected redelivery cannot inject a newer head observation"
    );

    // Even when the head claim itself dedups against an equal-or-fresher
    // observation, the delivery identity must still be persisted so a
    // later conflicting reuse is refused.
    let mut deduped = req.clone();
    let delivery2 = DeliveryId {
        scope: DeliveryScope::Host { host: host() },
        source: "github.webhook".into(),
        event_id: "evt-cancel-dedup".into(),
    };
    deduped.delivery = Some(delivery2.clone());
    let recorded_dedup = arm_now(&store, &deduped);
    assert!(
        matches!(&recorded_dedup, ArmOutcome::Skipped { reason, .. } if reason == "work_cancelled"),
        "the deduped head claim is still a cancelled skip: {recorded_dedup:?}"
    );
    assert!(
        store
            .transact(|tx| {
                Ok(tx.observations_for_change(&cr)?.into_iter().any(|o| {
                    o.delivery.is_some()
                        && matches!(
                            o.fact,
                            ObservationFact::ChangeHead { ref head, .. } if *head == head1
                        )
                }))
            })
            .unwrap(),
        "the delivery identity persists even when the head observation dedups"
    );
    let mut deduped_conflict = deduped.clone();
    deduped_conflict.event_head = head2.clone();
    let rejected_dedup = arm_now(&store, &deduped_conflict);
    assert!(
        matches!(&rejected_dedup, ArmOutcome::Rejected { reason } if reason.contains("delivery")),
        "a conflicting reuse after a deduped claim is rejected: {rejected_dedup:?}"
    );

    // Same change+head but different arm content is still the same
    // delivery-id conflict class.
    let mut content_conflict = req.clone();
    content_conflict.author = Some("different-author".into());
    content_conflict.source_branch = Some("other/branch".into());
    let rejected_content = arm_now(&store, &content_conflict);
    assert!(
        matches!(&rejected_content, ArmOutcome::Rejected { reason } if reason.contains("delivery")),
        "changed arm content under the delivery id is rejected: {rejected_content:?}"
    );
}

/// Finding (arm.rs:470): a delivery id first recorded by a cancelled-Work
/// skip deduplicates a faithful redelivery after explicit recovery
/// re-binds the change to a live Work — no arm or head observation is
/// minted and the outcome is `Duplicate`.
#[test]
fn cancelled_work_skip_delivery_dedups_after_recovery() {
    let store = SqliteStore::in_memory(2).unwrap();
    let (work, _e1) = submit_work(&store, "k-cancel-dedup-after");
    let cr = change("cr-cancel-dedup-after", 68);
    let head = rev(&"6".repeat(40));
    let base = rev(&"7".repeat(40));
    bind_change(&store, &work, &cr);
    let cancel = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "ck-cancel-dedup-after".into(),
            body: CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(cancel, CommandDecision::Accepted { .. }));

    let delivery = DeliveryId {
        scope: DeliveryScope::Host { host: host() },
        source: "github.webhook".into(),
        event_id: "evt-cancel-recovered".into(),
    };
    let mut req = request(&cr, &head);
    req.source = ArmSource::Webhook;
    req.delivery = Some(delivery.clone());
    req.emitted_at_unix_seconds = None;
    let skipped = arm_now(&store, &req);
    assert!(
        matches!(&skipped, ArmOutcome::Skipped { reason, .. } if reason == "work_cancelled"),
        "the cancelled skip records the delivery: {skipped:?}"
    );
    let observations_before = store
        .transact(|tx| Ok(tx.observations_for_change(&cr)?.len()))
        .unwrap();

    let adopted = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "ck-adopt-dedup-after".into(),
            body: CommandBody::Adopt {
                intent: "recover the cancelled change".into(),
                sources: vec![],
                constraints: vec![],
                verification_argv: vec![],
                verification_writable_paths: vec![],
                invariant_set: None,
                binding: Box::new(AdoptBinding {
                    change: cr.clone(),
                    source_branch: "contrib/recovered-dedup".into(),
                    target_branch: "main".into(),
                    head: head.clone(),
                    base: base.clone(),
                }),
            },
        },
        NOW + 100,
    )
    .unwrap();
    assert!(
        matches!(
            adopted,
            CommandDecision::Accepted {
                effect: CommandEffect::WorkCreated { .. },
                ..
            }
        ),
        "adoption recovery commits: {adopted:?}"
    );
    let arms_before = arms_of(&store, &cr).len();

    // Faithful redelivery at a later clock consumes the delivery id.
    let replay = workloop_core::arm::arm_review(&store, &config(), &req, NOW + 5_000).unwrap();
    assert!(
        matches!(replay, ArmOutcome::Duplicate { .. }),
        "the recovered Work's faithful redelivery is a duplicate: {replay:?}"
    );
    assert_eq!(
        arms_of(&store, &cr).len(),
        arms_before,
        "the duplicate redelivery mints no arm row"
    );
    assert_eq!(
        store
            .transact(|tx| Ok(tx.observations_for_change(&cr)?.len()))
            .unwrap(),
        observations_before,
        "the duplicate redelivery records no new head observation"
    );
}

/// Finding (arm.rs:470): a real ChangeHead observation already ingested
/// under the transport delivery id never collides with the namespaced
/// cancelled-Work skip marker — the live arm request still records.
#[test]
fn live_arm_delivery_is_not_mistaken_for_a_cancelled_work_skip_marker() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, _e1) = submit_work(&store, "k-live-delivery-obs");
    let cr = change("cr-live-delivery-obs", 69);
    bind_change(&store, &work, &cr);
    let head = rev(&"8".repeat(40));
    let delivery = DeliveryId {
        scope: DeliveryScope::Host { host: host() },
        source: "github.webhook".into(),
        event_id: "evt-live-real".into(),
    };
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: Some(delivery.clone()),
                    subject_work_id: Some(work.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::ChangeHead {
                        change: cr.clone(),
                        head: head.clone(),
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();
    let mut req = request(&cr, &head);
    req.source = ArmSource::Webhook;
    req.delivery = Some(delivery);
    req.emitted_at_unix_seconds = Some(NOW);
    let outcome = arm_now(&store, &req);
    assert!(
        matches!(
            outcome,
            ArmOutcome::Recorded { .. } | ArmOutcome::Armed { .. }
        ),
        "a live delivery with an existing ingest observation still records its arm: {outcome:?}"
    );
}

/// Finding (work.rs:4978): cancel on a Work with no active Execution still
/// validates a supplied target Execution — a mismatched id is refused
/// before any intent, version bump, or arm close commits.
#[test]
fn cancel_on_terminal_work_rejects_a_mismatched_execution_id() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, e1) = submit_work(&store, "k-cancel-target");
    let cr = change("cr-cancel-target", 61);
    bind_change(&store, &work, &cr);
    let mut arm = arm_row("arm-cancel-target", &cr, &rev("h-1"), ArmState::Pending);
    arm.bound_work_id = Some(work.clone());
    insert_arm(&store, arm);
    store
        .transact(|tx| {
            let mut execution = tx.execution(&e1)?.unwrap();
            let from = execution.state.clone();
            execution.state = ExecutionState::Failed;
            execution.terminal_code = Some("failed".into());
            execution.outcome = Some(Outcome {
                state: ExecutionState::Failed,
                code: Some("failed".into()),
                detail: Some("terminal".into()),
                evidence_refs: vec![],
                recorded_seq: 0,
            });
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: from,
            })
        })
        .unwrap();

    let mismatch = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "ck-target-mismatch".into(),
            body: CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: 1,
                execution_id: Some(ExecutionId("e-not-current".into())),
            },
        },
        NOW,
    )
    .unwrap();
    match mismatch {
        CommandDecision::Rejected {
            reason, evidence, ..
        } => {
            assert_eq!(reason, RejectionCode::Ineligible);
            assert!(
                evidence
                    .iter()
                    .any(|e| e.contains("execution_id is not the active Execution")),
                "the refusal names the target mismatch: {evidence:?}"
            );
        }
        other => panic!("a mismatched Execution id is refused: {other:?}"),
    }
    let stored = store.transact(|tx| tx.work(&work)).unwrap().unwrap();
    assert_eq!(
        stored.version, 1,
        "a refused cancel does not advance the Work version"
    );
    assert_eq!(
        stored.terminal_intent, None,
        "a refused cancel records no terminal intent"
    );
    let arm = arms_of(&store, &cr)
        .into_iter()
        .find(|a| a.arm_id == "arm-cancel-target")
        .expect("the pending arm remains");
    assert_eq!(
        arm.state,
        ArmState::Pending,
        "a refused cancel closes no review arm"
    );

    // Naming the Work's current settled Execution is accepted.
    let matched = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "ck-target-match".into(),
            body: CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: 1,
                execution_id: Some(e1.clone()),
            },
        },
        NOW,
    )
    .unwrap();
    assert!(
        matches!(
            matched,
            CommandDecision::Accepted {
                work_version: Some(2),
                ..
            }
        ),
        "the matching current Execution is accepted: {matched:?}"
    );
    let stored = store.transact(|tx| tx.work(&work)).unwrap().unwrap();
    assert_eq!(stored.terminal_intent, Some(WorkTerminalIntent::Cancelled));
}

/// Finding (arm.rs:2074): cancelling an attributed lane Work closes an
/// open arm for that change even when no `change_bindings` row or
/// embedded adoption record names it yet.
#[test]
fn cancel_closes_an_open_arm_for_an_attributed_lane_work() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, _e1) = submit_work(&store, "k-cancel-attributed-arm");
    let cr = change("cr-cancel-attributed-arm", 71);
    let head = rev(&"b".repeat(40));
    attribute_change(&store, &work, &cr, &head);
    insert_arm(
        &store,
        arm_row("arm-attributed-open", &cr, &head, ArmState::Pending),
    );
    let cancel = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "ck-cancel-attributed-arm".into(),
            body: CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(cancel, CommandDecision::Accepted { .. }));
    let arm = arms_of(&store, &cr)
        .into_iter()
        .find(|a| a.arm_id == "arm-attributed-open")
        .expect("the open arm exists");
    assert_eq!(
        arm.state,
        ArmState::Skipped,
        "the cancellation closes the attributed change's open arm: {arm:?}"
    );
    assert_eq!(arm.closed_reason.as_deref(), Some("work_cancelled"));
}

/// Finding (work.rs:10251): a late applied `OpenChangeRequest` receipt
/// from a durably cancelled Work does not steal the change binding back
/// from the Work that explicit adoption recovery re-bound it to.
#[test]
fn late_open_receipt_from_cancelled_work_cannot_steal_recovered_binding() {
    let store = SqliteStore::in_memory(2).unwrap();
    let (cancelled_work, _e1) = submit_work(&store, "k-late-open-cancelled");
    let cr = change("cr-late-open-recovered", 72);
    let head = rev(&"c".repeat(40));
    let base = rev(&"d".repeat(40));
    let cancel = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "ck-late-open-cancel".into(),
            body: CommandBody::Cancel {
                work_id: cancelled_work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(cancel, CommandDecision::Accepted { .. }));
    let actor = publisher();
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-late-open".into(),
                    work_id: cancelled_work.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: actor.clone(),
                    action: HostAction::OpenChangeRequest {
                        source_branch: format!("work/{}", cancelled_work.0),
                        target_branch: "main".into(),
                        title: "late".into(),
                        body: String::new(),
                    },
                    payload_digest: "test".into(),
                    status: HostActionStatus::Unknown {
                        reason: "attempt_started".into(),
                    },
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq: 0,
                },
            })
        })
        .unwrap();
    let adopted = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "ck-late-open-adopt".into(),
            body: CommandBody::Adopt {
                intent: "recover the cancelled change".into(),
                sources: vec![],
                constraints: vec![],
                verification_argv: vec![],
                verification_writable_paths: vec![],
                invariant_set: None,
                binding: Box::new(AdoptBinding {
                    change: cr.clone(),
                    source_branch: "contrib/late-open".into(),
                    target_branch: "main".into(),
                    head: head.clone(),
                    base: base.clone(),
                }),
            },
        },
        NOW + 100,
    )
    .unwrap();
    let recovered_work = match adopted {
        CommandDecision::Accepted {
            work_id: Some(w),
            effect: CommandEffect::WorkCreated { .. },
            ..
        } => w,
        other => panic!("adoption recovery commits: {other:?}"),
    };
    let rebound = store
        .transact(|tx| tx.change_binding(&cr.repository, cr.change_request.as_str()))
        .unwrap()
        .expect("the adoption wrote the binding row");
    assert_eq!(rebound.work_id, recovered_work);

    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(cancelled_work.clone()),
            subject_execution_id: None,
            fact: ObservationFact::HostActionResult {
                action_id: "act-late-open".into(),
                authenticated_actor: Some(actor),
                status: HostActionStatus::Applied,
                effects: vec![NormalizedEffectFact::ChangeOpened {
                    change: cr.clone(),
                    head: head.clone(),
                    source_branch: format!("work/{}", cancelled_work.0),
                    target_branch: "main".into(),
                }],
            },
            observed_unix_seconds: NOW + 200,
        },
        NOW + 200,
    )
    .unwrap();
    let after = store
        .transact(|tx| tx.change_binding(&cr.repository, cr.change_request.as_str()))
        .unwrap()
        .expect("the binding row remains");
    assert_eq!(
        after.work_id, recovered_work,
        "the cancelled Work's late receipt cannot steal the recovered binding"
    );
}

/// Finding (arm.rs:336): observation ingest rejects delivery identities
/// carrying control characters, so untrusted observations cannot enter
/// the reserved internal skip-marker namespace.
#[test]
fn observation_ingest_rejects_control_characters_in_delivery_identity() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, _e1) = submit_work(&store, "k-bad-delivery");
    let cr = change("cr-bad-delivery", 73);
    let head = rev(&"e".repeat(40));
    let receipt = workloop_core::work::handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: Some(DeliveryId {
                scope: DeliveryScope::Host { host: host() },
                source: "\u{1}arm-skipped".into(),
                event_id: "attacker".into(),
            }),
            subject_work_id: Some(work),
            subject_execution_id: None,
            fact: ObservationFact::ChangeHead {
                change: cr.clone(),
                head,
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    assert!(
        matches!(&receipt, workloop_core::work::IngestReceipt::Rejected(reason) if reason.contains("delivery identity")),
        "the reserved delivery namespace is refused at ingest: {receipt:?}"
    );
    assert!(
        store
            .transact(|tx| tx.observations_for_change(&cr))
            .unwrap()
            .is_empty(),
        "the rejected observation is not stored"
    );
}

/// Finding (work.rs:2262): attribution through observations/intents
/// alone keeps a cancelled lane Work with a nonterminal stop as the
/// change's live owner, refusing adoption until it settles.
#[test]
fn adopt_waits_for_an_attributed_lane_works_in_flight_cancel_stop() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, e1) = submit_work(&store, "k-adopt-attributed");
    let cr = change("cr-adopt-attributed", 70);
    let head = rev(&"9".repeat(40));
    let base = rev(&"a".repeat(40));
    attribute_change(&store, &work, &cr, &head);
    store
        .transact(|tx| {
            let mut execution = tx.execution(&e1)?.unwrap();
            let from = execution.state.clone();
            execution.state = ExecutionState::Running;
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: from,
            })
        })
        .unwrap();
    let cancel = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "ck-attributed-cancel".into(),
            body: CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(cancel, CommandDecision::Accepted { .. }));
    assert_eq!(
        store
            .transact(|tx| tx.execution(&e1))
            .unwrap()
            .unwrap()
            .state,
        ExecutionState::Stopping
    );

    let adopted = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "ck-adopt-attributed".into(),
            body: CommandBody::Adopt {
                intent: "converge the existing change".into(),
                sources: vec![],
                constraints: vec![],
                verification_argv: vec![],
                verification_writable_paths: vec![],
                invariant_set: None,
                binding: Box::new(AdoptBinding {
                    change: cr.clone(),
                    source_branch: "contrib/attributed".into(),
                    target_branch: "main".into(),
                    head: head.clone(),
                    base: base.clone(),
                }),
            },
        },
        NOW + 100,
    )
    .unwrap();
    assert!(
        matches!(
            &adopted,
            CommandDecision::Rejected {
                reason: RejectionCode::Ineligible,
                current_work_id: Some(id),
                ..
            } if *id == work
        ),
        "an attributed lane Work with an in-flight stop refuses adoption: {adopted:?}"
    );
}

/// Finding (work.rs:2150): a cancelled Work with an in-flight, nonterminal
/// Execution is still a live owner, so adopting the same change refuses
/// until that writer is proven stopped.
#[test]
fn adopt_waits_for_an_in_flight_cancel_execution_to_settle() {
    let store = SqliteStore::in_memory(1).unwrap();
    let cr = change("cr-adopt-inflight", 62);
    let head = rev(&"a".repeat(40));
    let base = rev(&"b".repeat(40));
    let adopt_request = |key: &str| CommandRequest {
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
                change: cr.clone(),
                source_branch: "contrib/feature".into(),
                target_branch: "main".into(),
                head: head.clone(),
                base: base.clone(),
            }),
        },
    };
    let first = handle_command(&store, &config(), &adopt_request("adopt-inflight-1"), NOW).unwrap();
    let (work, execution) = match first {
        CommandDecision::Accepted {
            work_id: Some(w),
            effect: CommandEffect::WorkCreated { execution_id },
            ..
        } => (w, execution_id),
        other => panic!("the first adoption succeeds: {other:?}"),
    };
    store
        .transact(|tx| {
            let mut execution = tx.execution(&execution)?.unwrap();
            let from = execution.state.clone();
            execution.state = ExecutionState::Running;
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: from,
            })
        })
        .unwrap();
    let cancelled = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "operator".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "cancel-inflight-1".into(),
            body: CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(cancelled, CommandDecision::Accepted { .. }));
    assert_eq!(
        read_execution_state(&store, &execution),
        ExecutionState::Stopping,
        "the cancel stop is in flight, not proven stopped"
    );

    let blocked =
        handle_command(&store, &config(), &adopt_request("adopt-inflight-2"), NOW).unwrap();
    assert!(
        matches!(
            &blocked,
            CommandDecision::Rejected {
                reason: RejectionCode::Ineligible,
                current_work_id: Some(id),
                ..
            } if *id == work
        ),
        "the in-flight cancel Work stays a live owner: {blocked:?}"
    );

    // Once the writer is proven stopped the cancelled Work is terminal and
    // explicit adoption recovery proceeds.
    store
        .transact(|tx| {
            let mut execution = tx.execution(&execution)?.unwrap();
            let from = execution.state.clone();
            execution.state = ExecutionState::Cancelled;
            execution.desired_action = None;
            execution.terminal_code = Some("cancelled".into());
            execution.outcome = Some(Outcome {
                state: ExecutionState::Cancelled,
                code: Some("cancelled".into()),
                detail: Some("stopped".into()),
                evidence_refs: vec![],
                recorded_seq: 0,
            });
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: from,
            })
        })
        .unwrap();
    let recovered =
        handle_command(&store, &config(), &adopt_request("adopt-inflight-3"), NOW).unwrap();
    let new_work = match recovered {
        CommandDecision::Accepted {
            work_id: Some(w), ..
        } => w,
        other => panic!("adoption recovers once the writer is terminal: {other:?}"),
    };
    assert_ne!(new_work, work);
}
