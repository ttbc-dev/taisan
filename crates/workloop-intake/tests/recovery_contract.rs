//! Recovery contract tests for intake (#208): `recover_intake`
//! against durable runs whose recorded owners are live, dead, or
//! uninspectable — owner-proof gating, ledger reconciliation of
//! pending/unknown candidates, and idempotent re-runs.

use std::process::Command;

use workloop_core::command::{CommandBody, CommandDecision, CommandRequest};
use workloop_core::domain::{Actor, ActorKind, Origin};
use workloop_core::identity::{
    ActorRole, AdapterId, CredentialRef, HostActorId, HostActorRef, HostCapability, HostInstanceId,
    RepositoryId, RepositoryRef, RoleBinding,
};
use workloop_core::ports::{ProcessControlPort, ProcessEvidence};
use workloop_core::store::{
    Effect, IntakeCandidate, IntakeCandidateStatus, IntakeRun, IntakeRunState, IntakeTrigger, Store,
};
use workloop_core::work::{HostTemplate, WorkloopConfig, handle_command};
use workloop_exec::supervisor::PosixProcessControl;
use workloop_intake::{
    IntakeReleaseError, RecoveryOutcome, STALL_MARGIN_SECONDS, new_lease_owner, recover_intake,
    release_intake_run, run_is_stalled,
};
use workloop_store::sqlite::{RunLeaseError, RunLeaseGrant, RunLeaseOwner, SqliteStore};

const NOW: i64 = 1_700_000_000;

fn host() -> HostInstanceId {
    HostInstanceId::trusted("test-host")
}

fn repo() -> RepositoryRef {
    RepositoryRef::new(host(), RepositoryId::trusted("local-repo"))
}

fn publisher() -> HostActorRef {
    HostActorRef {
        host: host(),
        actor: HostActorId::trusted("pub-agent"),
    }
}

fn config() -> WorkloopConfig {
    use std::collections::BTreeSet;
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
                actor: publisher(),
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
        ]),
        lanes: Default::default(),
        required_checks: vec![],
        invariant_set: None,
        invariant_sets: vec![],
        invariant_set_error: None,
        allowed_effects: workloop_core::domain::AllowedEffects {
            workspace_write: true,
            host_write: true,
            network: false,
        },
        budget: workloop_core::domain::ExecutionBudget::default(),
        policy: workloop_core::domain::WorkPolicy::default(),
    }
}

fn actor() -> Actor {
    Actor {
        kind: ActorKind::Human,
        external_id: "op".into(),
    }
}

/// A spawned-then-reaped child: its pid is provably absent from the
/// process table, so owner inspection reports `Stopped`.
fn dead_owner() -> (i32, String) {
    let mut child = Command::new("sleep").arg("30").spawn().unwrap();
    let pid = child.id() as i32;
    let identity = PosixProcessControl::identity_of(pid).unwrap();
    child.kill().unwrap();
    child.wait().unwrap();
    (identity.pid, identity.started_at)
}

/// This test process — provably alive for the whole test.
fn live_owner() -> (i32, String) {
    let identity = PosixProcessControl::identity_of(std::process::id() as i32).unwrap();
    (identity.pid, identity.started_at)
}

fn run_record(
    run_id: &str,
    state: IntakeRunState,
    owner_pid: i32,
    owner_started_at: &str,
) -> IntakeRun {
    IntakeRun {
        run_id: run_id.into(),
        trigger: IntakeTrigger::ScheduledInterval,
        selector_id: AdapterId::trusted("test-sel"),
        selector_version: 1,
        policy_revision: 7,
        settings_revision: None,
        state,
        detail_code: None,
        request_payload: b"{}".to_vec(),
        request_digest: "d".repeat(64),
        owner_pid,
        owner_started_at: owner_started_at.into(),
        owner_nonce: new_lease_owner().unwrap().nonce,
        created_unix_seconds: NOW,
        finished_unix_seconds: None,
        recorded_seq: 1,
    }
}

fn insert_run(store: &SqliteStore, run: IntakeRun) {
    store
        .transact(|tx| tx.apply(&Effect::InsertIntakeRun { run }))
        .unwrap();
}

fn lease_owner(run: &IntakeRun) -> RunLeaseOwner {
    RunLeaseOwner {
        pid: run.owner_pid,
        started_at: run.owner_started_at.clone(),
        nonce: run.owner_nonce.clone(),
    }
}

fn candidate(
    run_id: &str,
    ordinal: u32,
    key: &str,
    status: IntakeCandidateStatus,
) -> IntakeCandidate {
    IntakeCandidate {
        run_id: run_id.into(),
        ordinal,
        proposal_key: format!("prop-{key}"),
        replay_key: format!("proposal/test-sel:{key}"),
        payload: br#"{"schema_version":1}"#.to_vec(),
        payload_digest: format!("payload-{key}"),
        status,
        status_reason: None,
        command_id: None,
        work_id: None,
        committed_seq: None,
        recorded_seq: 2,
    }
}

fn admit_batch(store: &SqliteStore, run_id: &str, candidates: Vec<IntakeCandidate>) {
    store
        .transact(|tx| {
            tx.apply(&Effect::AdmitIntakeBatch {
                run_id: run_id.into(),
                candidates,
            })
        })
        .unwrap();
}

/// A replay key shaped like a real proposal's, 64 lowercase hex.
fn replay_key(tag: &str) -> String {
    let digest = workloop_selector::proposal_key(
        "test-sel",
        1,
        7,
        &[],
        &workloop_selector::TaskInput {
            intent: format!("intent-{tag}"),
            constraints: vec![],
            verification_argv: vec![],
            additional_verification_argv: vec![],
            verification_writable_paths: vec![],
        },
        &[],
    );
    format!("proposal/test-sel:{digest}")
}

/// Persist an ordinary accepted submit under the selector origin and
/// replay identity — exactly what a mid-run crash leaves behind.
fn seed_decision(
    store: &SqliteStore,
    cfg: &WorkloopConfig,
    actor: &Actor,
    replay_key: &str,
) -> (String, Option<String>) {
    let d = handle_command(
        store,
        cfg,
        &CommandRequest {
            actor: actor.clone(),
            origin: Origin("selector".into()),
            idempotency_key: replay_key.into(),
            body: CommandBody::Submit {
                intent: format!("seeded-{replay_key}"),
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
        command_id,
        work_id,
        ..
    } = d
    else {
        panic!("seeded submit must accept: {d:?}");
    };
    (command_id.0.clone(), work_id.map(|w| w.0.clone()))
}

fn candidate_with_key(
    run_id: &str,
    ordinal: u32,
    replay_key: &str,
    status: IntakeCandidateStatus,
) -> IntakeCandidate {
    IntakeCandidate {
        replay_key: replay_key.into(),
        proposal_key: replay_key.trim_start_matches("proposal/test-sel:").into(),
        ..candidate(run_id, ordinal, "x", status)
    }
}

fn run_state(store: &SqliteStore, run_id: &str) -> Option<IntakeRunState> {
    store
        .transact_deferred(|tx| Ok(tx.intake_run(run_id)?.map(|r| r.state)))
        .unwrap()
}

fn candidate_row(store: &SqliteStore, run_id: &str, ordinal: u32) -> IntakeCandidate {
    store
        .transact_deferred(|tx| tx.intake_candidates(run_id))
        .unwrap()
        .into_iter()
        .find(|c| c.ordinal == ordinal)
        .unwrap()
}

#[test]
fn recovery_without_an_active_run_is_a_noop() {
    let store = SqliteStore::in_memory(1).unwrap();
    let report = recover_intake(&store, &actor(), NOW).unwrap();
    assert!(matches!(report.outcome, RecoveryOutcome::NoActiveRun));
    assert_eq!(report.active_run, None);
    assert_eq!(report.candidates_reconciled, 0);
}

#[test]
fn a_live_owner_retains_the_run_untouched() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (pid, started) = live_owner();
    insert_run(
        &store,
        run_record("r-live", IntakeRunState::Open, pid, &started),
    );
    let report = recover_intake(&store, &actor(), NOW).unwrap();
    assert!(matches!(report.outcome, RecoveryOutcome::OwnerAlive));
    assert_eq!(report.active_run.as_deref(), Some("r-live"));
    assert_eq!(run_state(&store, "r-live"), Some(IntakeRunState::Open));
}

#[test]
fn an_uninspectable_owner_retains_the_run_untouched() {
    let store = SqliteStore::in_memory(1).unwrap();
    // pid -1 makes `ps` fail: liveness is unprovable, so exclusion
    // is retained rather than reclaimed.
    insert_run(
        &store,
        run_record("r-unknown", IntakeRunState::Open, -1, "bogus-start"),
    );
    let report = recover_intake(&store, &actor(), NOW).unwrap();
    assert!(matches!(report.outcome, RecoveryOutcome::OwnerUnknown));
    assert_eq!(run_state(&store, "r-unknown"), Some(IntakeRunState::Open));
}

#[test]
fn a_dead_owner_open_run_interrupts_without_a_validated_batch() {
    let store = SqliteStore::in_memory(1).unwrap();
    let act = actor();
    let (pid, started) = dead_owner();
    insert_run(
        &store,
        run_record("r-open", IntakeRunState::Open, pid, &started),
    );
    let report = recover_intake(&store, &act, NOW).unwrap();
    match report.outcome {
        RecoveryOutcome::Recovered { final_state } => {
            assert_eq!(final_state, IntakeRunState::Interrupted)
        }
        other => panic!("expected Recovered, got {other:?}"),
    }
    let run = store
        .transact_deferred(|tx| tx.intake_run("r-open"))
        .unwrap()
        .unwrap();
    assert_eq!(run.state, IntakeRunState::Interrupted);
    assert_eq!(run.detail_code.as_deref(), Some("no_conforming_response"));
    assert_eq!(run.finished_unix_seconds, Some(NOW));
}

#[test]
fn recovery_reconciles_candidates_against_the_ledger() {
    let store = SqliteStore::in_memory(2).unwrap();
    let cfg = config();
    let act = actor();
    let (pid, started) = dead_owner();

    // An `admitting` run whose batch committed before the crash:
    // candidate 0 has a saved accepted decision, candidate 1 was
    // mid-submit (unknown), candidate 2 never reached the ledger.
    let key_decided = replay_key("decided");
    let (command_id, work_id) = seed_decision(&store, &cfg, &act, &key_decided);
    insert_run(
        &store,
        run_record("r-mid", IntakeRunState::Open, pid, &started),
    );
    admit_batch(
        &store,
        "r-mid",
        vec![
            candidate_with_key("r-mid", 0, &key_decided, IntakeCandidateStatus::Pending),
            candidate_with_key(
                "r-mid",
                1,
                &replay_key("unknown"),
                IntakeCandidateStatus::Pending,
            ),
            candidate_with_key(
                "r-mid",
                2,
                &replay_key("lost"),
                IntakeCandidateStatus::Pending,
            ),
        ],
    );
    // Candidate 1's submit outcome was undetermined when the owner
    // died — the `unknown` status the coordinator records for it.
    let c1_row = candidate_row(&store, "r-mid", 1);
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateIntakeCandidate {
                candidate: IntakeCandidate {
                    status: IntakeCandidateStatus::Unknown,
                    status_reason: Some("submit_outcome_unknown".into()),
                    ..c1_row
                },
                expected_status: IntakeCandidateStatus::Pending,
            })
        })
        .unwrap();

    let report = recover_intake(&store, &act, NOW).unwrap();
    match report.outcome {
        RecoveryOutcome::Recovered { final_state } => {
            assert_eq!(final_state, IntakeRunState::Interrupted)
        }
        other => panic!("expected Recovered, got {other:?}"),
    }
    assert_eq!(report.candidates_reconciled, 3);

    // Found decision → replayed with the original links.
    let c0 = candidate_row(&store, "r-mid", 0);
    assert_eq!(c0.status, IntakeCandidateStatus::Replayed);
    assert_eq!(
        c0.command_id.as_ref().map(|c| c.0.as_str()),
        Some(command_id.as_str())
    );
    assert_eq!(
        c0.work_id.as_ref().map(|w| w.0.as_str()),
        work_id.as_deref()
    );
    assert!(c0.committed_seq.is_some());

    // No saved decision → interrupted, never silently accepted.
    for ordinal in [1, 2] {
        let c = candidate_row(&store, "r-mid", ordinal);
        assert_eq!(c.status, IntakeCandidateStatus::Interrupted);
        assert_eq!(c.status_reason.as_deref(), Some("no_saved_decision"));
        assert!(c.command_id.is_none());
        assert!(c.work_id.is_none());
    }
}

#[test]
fn an_admitting_run_with_all_candidates_decided_closes_completed() {
    let store = SqliteStore::in_memory(2).unwrap();
    let cfg = config();
    let act = actor();
    let (pid, started) = dead_owner();

    // Candidate 0 already reached `accepted` before the crash; its
    // saved decision exists. Candidate 1 is pending but its decision
    // also committed — recovery links it as replayed.
    let key0 = replay_key("done");
    let (command0, work0) = seed_decision(&store, &cfg, &act, &key0);
    let key1 = replay_key("linked");
    let (command1, work1) = seed_decision(&store, &cfg, &act, &key1);
    insert_run(
        &store,
        run_record("r-done", IntakeRunState::Open, pid, &started),
    );
    let c0 = candidate_with_key("r-done", 0, &key0, IntakeCandidateStatus::Pending);
    let c1 = candidate_with_key("r-done", 1, &key1, IntakeCandidateStatus::Pending);
    admit_batch(&store, "r-done", vec![c0, c1]);
    // Candidate 0 resolved to `accepted` before the crash — the same
    // guarded transition the coordinator itself writes.
    let c0_row = candidate_row(&store, "r-done", 0);
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateIntakeCandidate {
                candidate: IntakeCandidate {
                    status: IntakeCandidateStatus::Accepted,
                    command_id: Some(workloop_core::command::CommandId(command0.clone())),
                    work_id: work0.clone().map(workloop_core::domain::WorkId),
                    committed_seq: Some(1),
                    ..c0_row
                },
                expected_status: IntakeCandidateStatus::Pending,
            })
        })
        .unwrap();

    let report = recover_intake(&store, &act, NOW).unwrap();
    match report.outcome {
        RecoveryOutcome::Recovered { final_state } => {
            assert_eq!(final_state, IntakeRunState::Completed)
        }
        other => panic!("expected Recovered/Completed, got {other:?}"),
    }
    // A run recovered to `completed` carries no failure diagnostic —
    // `detail_code` is reserved for failed/interrupted/skipped runs.
    let detail = store
        .transact_deferred(|tx| Ok(tx.intake_run("r-done")?.and_then(|r| r.detail_code)))
        .unwrap();
    assert_eq!(detail, None);
    let c1 = candidate_row(&store, "r-done", 1);
    assert_eq!(c1.status, IntakeCandidateStatus::Replayed);
    assert_eq!(
        c1.command_id.as_ref().map(|c| c.0.as_str()),
        Some(command1.as_str())
    );
    assert_eq!(c1.work_id.as_ref().map(|w| w.0.as_str()), work1.as_deref());
    // The already-decided candidate is untouched.
    let c0 = candidate_row(&store, "r-done", 0);
    assert_eq!(c0.status, IntakeCandidateStatus::Accepted);
}

#[test]
fn recovery_is_idempotent_and_finishes_interrupted_run_leftovers() {
    let store = SqliteStore::in_memory(1).unwrap();
    let cfg = config();
    let act = actor();
    let (pid, started) = dead_owner();

    // First pass: dead owner, open run, one decided + one lost
    // candidate.
    let key = replay_key("leftover");
    seed_decision(&store, &cfg, &act, &key);
    insert_run(
        &store,
        run_record("r-left", IntakeRunState::Open, pid, &started),
    );
    admit_batch(
        &store,
        "r-left",
        vec![
            candidate_with_key("r-left", 0, &key, IntakeCandidateStatus::Pending),
            candidate_with_key(
                "r-left",
                1,
                &replay_key("orphan"),
                IntakeCandidateStatus::Pending,
            ),
        ],
    );
    let first = recover_intake(&store, &act, NOW).unwrap();
    assert!(matches!(
        first.outcome,
        RecoveryOutcome::Recovered {
            final_state: IntakeRunState::Interrupted
        }
    ));

    // Second pass: the run is terminal, so no active run exists — but
    // a hypothetical leftover would still be swept. Assert the pass
    // is clean and changes nothing.
    let second = recover_intake(&store, &act, NOW + 1).unwrap();
    assert!(matches!(second.outcome, RecoveryOutcome::NoActiveRun));
    assert_eq!(second.candidates_reconciled, 0);
    assert_eq!(
        run_state(&store, "r-left"),
        Some(IntakeRunState::Interrupted)
    );
}

#[test]
fn the_sweep_finishes_candidates_under_an_interrupted_run() {
    let store = SqliteStore::in_memory(1).unwrap();
    let cfg = config();
    let act = actor();

    // A previous recovery died mid-reconcile: the run is already
    // `interrupted` but a candidate is still `pending`. The next
    // pass — with no active run — must finish it against the ledger.
    let key = replay_key("swept");
    let (command_id, work_id) = seed_decision(&store, &cfg, &act, &key);
    insert_run(
        &store,
        run_record("r-swept", IntakeRunState::Open, -1, "gone"),
    );
    admit_batch(
        &store,
        "r-swept",
        vec![candidate_with_key(
            "r-swept",
            0,
            &key,
            IntakeCandidateStatus::Pending,
        )],
    );
    // Interrupt the run the way a partial recovery leaves it.
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateIntakeRun {
                run_id: "r-swept".into(),
                state: IntakeRunState::Interrupted,
                detail_code: Some("owner_lost".into()),
                finished_unix_seconds: Some(NOW),
                expected_state: IntakeRunState::Admitting,
            })
        })
        .unwrap();

    let report = recover_intake(&store, &act, NOW).unwrap();
    assert!(matches!(report.outcome, RecoveryOutcome::NoActiveRun));
    assert_eq!(report.candidates_reconciled, 1);
    let c = candidate_row(&store, "r-swept", 0);
    assert_eq!(c.status, IntakeCandidateStatus::Replayed);
    assert_eq!(
        c.command_id.as_ref().map(|c| c.0.as_str()),
        Some(command_id.as_str())
    );
    assert_eq!(c.work_id.as_ref().map(|w| w.0.as_str()), work_id.as_deref());
}

#[test]
fn an_admitting_run_with_a_preexisting_interrupted_candidate_stays_interrupted() {
    // An earlier recovery can die between reconciling candidates and
    // closing the run, leaving an `interrupted` candidate under an
    // `admitting` run. A later pass must not close that run
    // `completed` just because this pass interrupted nothing itself.
    let store = SqliteStore::in_memory(2).unwrap();
    let cfg = config();
    let act = actor();
    let (pid, started) = dead_owner();

    let key1 = replay_key("linked");
    let (command1, work1) = seed_decision(&store, &cfg, &act, &key1);
    insert_run(
        &store,
        run_record("r-partial", IntakeRunState::Open, pid, &started),
    );
    let c0 = candidate_with_key(
        "r-partial",
        0,
        &replay_key("gone"),
        IntakeCandidateStatus::Pending,
    );
    let c1 = candidate_with_key("r-partial", 1, &key1, IntakeCandidateStatus::Pending);
    admit_batch(&store, "r-partial", vec![c0, c1]);
    // The earlier partial recovery already marked candidate 0
    // interrupted; candidate 1 still waits for this pass.
    let c0_row = candidate_row(&store, "r-partial", 0);
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateIntakeCandidate {
                candidate: IntakeCandidate {
                    status: IntakeCandidateStatus::Interrupted,
                    status_reason: Some("no_saved_decision".into()),
                    ..c0_row
                },
                expected_status: IntakeCandidateStatus::Pending,
            })
        })
        .unwrap();

    let report = recover_intake(&store, &act, NOW).unwrap();
    match report.outcome {
        RecoveryOutcome::Recovered { final_state } => {
            assert_eq!(final_state, IntakeRunState::Interrupted)
        }
        other => panic!("expected Recovered/Interrupted, got {other:?}"),
    }
    let detail = store
        .transact_deferred(|tx| Ok(tx.intake_run("r-partial")?.and_then(|r| r.detail_code)))
        .unwrap();
    assert_eq!(detail.as_deref(), Some("owner_lost"));
    // The decided candidate still reconciles normally.
    let c1 = candidate_row(&store, "r-partial", 1);
    assert_eq!(c1.status, IntakeCandidateStatus::Replayed);
    assert_eq!(
        c1.command_id.as_ref().map(|c| c.0.as_str()),
        Some(command1.as_str())
    );
    assert_eq!(c1.work_id.as_ref().map(|w| w.0.as_str()), work1.as_deref());
    // The pre-existing interrupted candidate is untouched.
    let c0 = candidate_row(&store, "r-partial", 0);
    assert_eq!(c0.status, IntakeCandidateStatus::Interrupted);
}

#[test]
fn concurrent_recovery_passes_do_not_report_a_store_fault() {
    // Two recovery passes (e.g. the run driver's tick and a manual
    // `taisan intake`) can observe the same dead-owner run. The
    // loser's guarded close conflicts — recovery is idempotent, so
    // both callers must see success, never a store error.
    let store = SqliteStore::in_memory(2).unwrap();
    let cfg = config();
    let act = actor();
    let (pid, started) = dead_owner();

    let key = replay_key("raced");
    seed_decision(&store, &cfg, &act, &key);
    insert_run(
        &store,
        run_record("r-raced", IntakeRunState::Open, pid, &started),
    );
    admit_batch(
        &store,
        "r-raced",
        vec![candidate_with_key(
            "r-raced",
            0,
            &key,
            IntakeCandidateStatus::Pending,
        )],
    );

    let store_ref = &store;
    let act_ref = &act;
    let results: Vec<_> = std::thread::scope(|scope| {
        let a = scope.spawn(|| recover_intake(store_ref, act_ref, NOW));
        let b = scope.spawn(|| recover_intake(store_ref, act_ref, NOW));
        vec![a.join().unwrap(), b.join().unwrap()]
    });
    for result in results {
        assert!(result.is_ok(), "concurrent recovery failed: {result:?}");
    }
    // The run reached a terminal state exactly once.
    assert_eq!(
        run_state(&store, "r-raced"),
        Some(IntakeRunState::Completed)
    );
}

// ---- Stall classification and operator release (#326) ----

/// A run record whose recorded request carries the bounded exchange
/// deadline — the request context the coordinator persists for the
/// adapter invocation.
fn run_with_deadline(
    run_id: &str,
    state: IntakeRunState,
    owner_pid: i32,
    owner_started_at: &str,
    deadline_unix_ms: i64,
) -> IntakeRun {
    IntakeRun {
        request_payload: format!("{{\"deadline_unix_ms\":{deadline_unix_ms}}}").into_bytes(),
        ..run_record(run_id, state, owner_pid, owner_started_at)
    }
}

/// `run_is_stalled` reads the run's declared bound: only an
/// `open`/`admitting` row past `deadline + margin` is a stall — a
/// terminal row or an in-bound run never is, and an unreadable
/// request payload falls back to `created + maximum adapter bound`.
#[test]
fn run_is_stalled_obeys_the_declared_bound() {
    let (pid, started) = live_owner();
    let deadline_ms = (NOW - 4000) * 1000;
    let open = run_with_deadline("r-s", IntakeRunState::Open, pid, &started, deadline_ms);
    let deadline = deadline_ms / 1000;
    assert!(!run_is_stalled(&open, deadline + STALL_MARGIN_SECONDS));
    assert!(run_is_stalled(&open, deadline + STALL_MARGIN_SECONDS + 1));
    // An in-bound run is never a stall.
    let fresh = run_with_deadline(
        "r-f",
        IntakeRunState::Open,
        pid,
        &started,
        (NOW + 5000) * 1000,
    );
    assert!(!run_is_stalled(&fresh, NOW));
    // A terminal row is never a stall however old the bound.
    let done = run_with_deadline("r-d", IntakeRunState::Completed, pid, &started, deadline_ms);
    assert!(!run_is_stalled(&done, NOW));
    // An unreadable request payload falls back to `created +` the
    // protocol's maximum adapter bound: stale only after the
    // conservative outer bound.
    let mut opaque = run_record("r-o", IntakeRunState::Open, pid, &started);
    opaque.created_unix_seconds = NOW - 100;
    assert!(!run_is_stalled(&opaque, NOW));
    let outer = opaque.created_unix_seconds
        + workloop_selector::protocol::MAX_DEADLINE_AHEAD_MS / 1_000
        + STALL_MARGIN_SECONDS;
    assert!(!run_is_stalled(&opaque, outer));
    assert!(run_is_stalled(&opaque, outer + 1));
}

/// A live owner's run that outlived its declared bound reports
/// `Stalled` — it is a stall record, not a valid in-flight run — and
/// keeps its marker: a live owner is never closed by a pass (#326).
#[test]
fn a_run_past_its_bound_under_a_live_owner_reports_stalled() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (pid, started) = live_owner();
    insert_run(
        &store,
        run_with_deadline(
            "r-stalled",
            IntakeRunState::Open,
            pid,
            &started,
            (NOW - 4000) * 1000,
        ),
    );
    let report = recover_intake(&store, &actor(), NOW).unwrap();
    match report.outcome {
        RecoveryOutcome::Stalled { evidence } => {
            assert!(matches!(evidence, ProcessEvidence::Alive { .. }))
        }
        other => panic!("expected Stalled, got {other:?}"),
    }
    assert_eq!(report.active_run.as_deref(), Some("r-stalled"));
    // Stall is a report, not a close — the marker stays until the
    // owner dies or the operator releases it.
    assert_eq!(run_state(&store, "r-stalled"), Some(IntakeRunState::Open));
}

/// Same classification when liveness cannot be proven: the run is
/// past its bound, so it reports `Stalled` — still untouched, since
/// an unproven owner is never closed either.
#[test]
fn a_run_past_its_bound_under_an_uninspectable_owner_reports_stalled() {
    let store = SqliteStore::in_memory(1).unwrap();
    insert_run(
        &store,
        run_with_deadline(
            "r-ustalled",
            IntakeRunState::Open,
            -1,
            "bogus-start",
            (NOW - 4000) * 1000,
        ),
    );
    // `admitting` is reachable only through the guarded transition.
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateIntakeRun {
                run_id: "r-ustalled".into(),
                state: IntakeRunState::Admitting,
                detail_code: None,
                finished_unix_seconds: None,
                expected_state: IntakeRunState::Open,
            })
        })
        .unwrap();
    let report = recover_intake(&store, &actor(), NOW).unwrap();
    match report.outcome {
        RecoveryOutcome::Stalled { evidence } => {
            assert!(matches!(evidence, ProcessEvidence::Unknown { .. }))
        }
        other => panic!("expected Stalled, got {other:?}"),
    }
    assert_eq!(
        run_state(&store, "r-ustalled"),
        Some(IntakeRunState::Admitting)
    );
}

/// A stalled marker under a *proven-gone* owner recovers the same as
/// any dead-owned run — owner proof dominates the stall report.
#[test]
fn a_stalled_run_still_recovers_when_the_owner_is_proven_gone() {
    let store = SqliteStore::in_memory(1).unwrap();
    let act = actor();
    let (pid, started) = dead_owner();
    insert_run(
        &store,
        run_with_deadline(
            "r-dead",
            IntakeRunState::Open,
            pid,
            &started,
            (NOW - 4000) * 1000,
        ),
    );
    let report = recover_intake(&store, &act, NOW).unwrap();
    match report.outcome {
        RecoveryOutcome::Recovered { final_state } => {
            assert_eq!(final_state, IntakeRunState::Interrupted)
        }
        other => panic!("expected Recovered, got {other:?}"),
    }
    assert_eq!(
        run_state(&store, "r-dead"),
        Some(IntakeRunState::Interrupted)
    );
}

/// The operator release path (#326): an active run whose owner is
/// proven gone closes `interrupted` with `operator_release`, every
/// unresolved candidate reconciles against the command ledger exactly
/// as a recovery close does, and the lease row under the run's
/// recorded owner is freed.
#[test]
fn operator_release_closes_the_run_and_frees_the_lease() {
    let store = SqliteStore::in_memory(2).unwrap();
    let cfg = config();
    let act = actor();
    let (pid, started) = dead_owner();
    let run = run_record("r-rel", IntakeRunState::Open, pid, &started);
    // A lease row under the run's recorded owner — the shape a wedged
    // invocation leaves behind.
    let owner = lease_owner(&run);
    insert_run(&store, run);
    store
        .acquire_intake_lease(&owner, |r| PosixProcessControl.inspect(r), NOW)
        .unwrap();
    // One candidate decided before the wedge, one still pending —
    // the decided one fixes `replayed`, the pending one interrupts.
    let key_decided = replay_key("rel-decided");
    let (command_id, work_id) = seed_decision(&store, &cfg, &act, &key_decided);
    admit_batch(
        &store,
        "r-rel",
        vec![
            candidate_with_key("r-rel", 0, &key_decided, IntakeCandidateStatus::Pending),
            candidate_with_key(
                "r-rel",
                1,
                &replay_key("rel-pending"),
                IntakeCandidateStatus::Pending,
            ),
        ],
    );

    let report = release_intake_run(&store, &act, "r-rel", NOW).unwrap();
    match report.outcome {
        RecoveryOutcome::Recovered { final_state } => {
            assert_eq!(final_state, IntakeRunState::Interrupted)
        }
        other => panic!("expected Recovered, got {other:?}"),
    }
    assert_eq!(report.candidates_reconciled, 2);
    let run = store
        .transact_deferred(|tx| tx.intake_run("r-rel"))
        .unwrap()
        .unwrap();
    assert_eq!(run.state, IntakeRunState::Interrupted);
    assert_eq!(run.detail_code.as_deref(), Some("operator_release"));
    assert_eq!(run.finished_unix_seconds, Some(NOW));

    // Reconciliation is the ledger contract, not a new path: the
    // decided candidate links the original decision, the undecided
    // one is interrupted, never silently acknowledged.
    let c0 = candidate_row(&store, "r-rel", 0);
    assert_eq!(c0.status, IntakeCandidateStatus::Replayed);
    assert_eq!(
        c0.command_id.as_ref().map(|c| c.0.as_str()),
        Some(command_id.as_str())
    );
    assert_eq!(
        c0.work_id.as_ref().map(|w| w.0.as_str()),
        work_id.as_deref()
    );
    let c1 = candidate_row(&store, "r-rel", 1);
    assert_eq!(c1.status, IntakeCandidateStatus::Interrupted);
    assert_eq!(c1.status_reason.as_deref(), Some("no_saved_decision"));

    // The lease row under the run's owner is freed — a fresh owner
    // acquires without reclaiming.
    let (new_pid, new_started) = live_owner();
    let new_owner = RunLeaseOwner {
        pid: new_pid,
        started_at: new_started,
        nonce: format!("nonce-{new_pid}"),
    };
    let grant = store
        .acquire_intake_lease(&new_owner, |r| PosixProcessControl.inspect(r), NOW)
        .unwrap();
    assert!(matches!(grant, RunLeaseGrant::Acquired));
}

/// An uninspectable owner is NOT releasable — inspection failure is
/// never death proof (#326): the release fails closed with
/// `owner_unknown`, the run stays `open`, and its lease row survives
/// untouched, the same rule the lease acquire and the recovery sweep
/// apply. The owner pid `-1` makes `ps` itself fail, so inspection
/// reports `Unknown` rather than `Stopped`.
#[test]
fn operator_release_refuses_an_uninspectable_owner() {
    let store = SqliteStore::in_memory(1).unwrap();
    let run = run_record("r-unk", IntakeRunState::Open, -1, "bogus-start");
    let owner = lease_owner(&run);
    insert_run(&store, run);
    store
        .acquire_intake_lease(&owner, |r| PosixProcessControl.inspect(r), NOW)
        .unwrap();
    match release_intake_run(&store, &actor(), "r-unk", NOW).unwrap_err() {
        IntakeReleaseError::OwnerUnknown { run_id, .. } => assert_eq!(run_id, "r-unk"),
        other => panic!("expected OwnerUnknown, got {other:?}"),
    }
    let run = store
        .transact_deferred(|tx| tx.intake_run("r-unk"))
        .unwrap()
        .unwrap();
    assert_eq!(run.state, IntakeRunState::Open);
    assert_eq!(run.detail_code, None);
    assert_eq!(run.finished_unix_seconds, None);
    // The lease row survives the refusal: a fresh owner hits the
    // recorded owner — whose inspection fails closed `Unavailable` —
    // instead of acquiring a free row.
    let (new_pid, new_started) = live_owner();
    let new_owner = RunLeaseOwner {
        pid: new_pid,
        started_at: new_started,
        nonce: format!("nonce-{new_pid}"),
    };
    match store.acquire_intake_lease(&new_owner, |r| PosixProcessControl.inspect(r), NOW) {
        Err(RunLeaseError::Unavailable { .. }) => {}
        other => panic!("expected Unavailable, got {other:?}"),
    }
}

/// `release_intake_run` frees the lease only when the run actually
/// closed (#326): a reconcile write the guarded store refuses — here
/// a `pending` row left carrying a decision link no unresolved status
/// may hold — stops recovery `incomplete`. The run is still
/// `admitting`, so the lease must survive for the operator's retry.
#[test]
fn operator_release_keeps_the_lease_while_the_run_is_still_open() {
    let dir =
        std::env::temp_dir().join(format!("taisan-release-incomplete-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("store.db");
    let store = SqliteStore::open(&db, 1).unwrap();
    let (pid, started) = dead_owner();
    let run = run_record("r-half", IntakeRunState::Open, pid, &started);
    let owner = lease_owner(&run);
    insert_run(&store, run);
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateIntakeRun {
                run_id: "r-half".into(),
                state: IntakeRunState::Admitting,
                detail_code: None,
                finished_unix_seconds: None,
                expected_state: IntakeRunState::Open,
            })
        })
        .unwrap();
    store
        .acquire_intake_lease(&owner, |r| PosixProcessControl.inspect(r), NOW)
        .unwrap();
    // A contradictory leftover the admit path can never write: a
    // `pending` row carrying a decision link. Reconciling it against
    // the ledger finds no saved decision and the `interrupted` write
    // clones the links — the links rule refuses, so recovery stops
    // `incomplete` instead of pretending the row acknowledged.
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch(
            "PRAGMA foreign_keys = OFF;
             INSERT INTO intake_candidates (run_id, ordinal, proposal_key, \
             replay_key, payload, payload_digest, status, status_reason, \
             command_id, work_id, committed_seq, recorded_seq) \
             VALUES ('r-half', 0, 'prop-x', 'proposal/test-sel:x', \
             X'7B7D', 'payload-x', 'pending', NULL, 'bogus-command', \
             NULL, NULL, 2)",
        )
        .unwrap();

    let report = release_intake_run(&store, &actor(), "r-half", NOW).unwrap();
    assert!(
        matches!(report.outcome, RecoveryOutcome::Incomplete),
        "reconcile conflict stops recovery incomplete: {report:?}"
    );
    // The run never closed — the lease row must still be held for the
    // retry, so a fresh owner finds it and reclaims the dead holder
    // rather than acquiring under a still-open run.
    assert_eq!(run_state(&store, "r-half"), Some(IntakeRunState::Admitting));
    let (new_pid, new_started) = live_owner();
    let new_owner = RunLeaseOwner {
        pid: new_pid,
        started_at: new_started,
        nonce: format!("nonce-{new_pid}"),
    };
    let grant = store
        .acquire_intake_lease(&new_owner, |r| PosixProcessControl.inspect(r), NOW)
        .unwrap();
    assert!(
        matches!(grant, RunLeaseGrant::Reclaimed { .. }),
        "an incomplete release leaves the lease held: {grant:?}"
    );
}

/// Operator release refuses a live owner — a running invocation is
/// never torn down from outside; the marker stays put.
#[test]
fn operator_release_refuses_a_live_owner() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (pid, started) = live_owner();
    insert_run(
        &store,
        run_record("r-alive", IntakeRunState::Open, pid, &started),
    );
    match release_intake_run(&store, &actor(), "r-alive", NOW).unwrap_err() {
        IntakeReleaseError::OwnerAlive { run_id, owner_pid } => {
            assert_eq!(run_id, "r-alive");
            assert_eq!(owner_pid, pid);
        }
        other => panic!("expected OwnerAlive, got {other:?}"),
    }
    assert_eq!(run_state(&store, "r-alive"), Some(IntakeRunState::Open));
}

/// Operator release refuses what is not an active marker — unknown
/// ids and already-terminal runs are refusals, never silent no-ops.
#[test]
fn operator_release_refuses_terminal_and_unknown_runs() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (pid, started) = dead_owner();
    // `skipped` is the one terminal state insertable directly.
    let mut done = run_record("r-done", IntakeRunState::Skipped, pid, &started);
    done.detail_code = Some("queue_full".into());
    done.finished_unix_seconds = Some(NOW - 10);
    insert_run(&store, done);
    match release_intake_run(&store, &actor(), "r-done", NOW).unwrap_err() {
        IntakeReleaseError::NotActive { run_id, state } => {
            assert_eq!(run_id, "r-done");
            assert_eq!(state, "skipped");
        }
        other => panic!("expected NotActive, got {other:?}"),
    }
    match release_intake_run(&store, &actor(), "r-missing", NOW).unwrap_err() {
        IntakeReleaseError::UnknownRun { run_id } => assert_eq!(run_id, "r-missing"),
        other => panic!("expected UnknownRun, got {other:?}"),
    }
}
