//! Contract tests: Commands, Admission, Reservations from docs/v0.1.md.

use std::collections::BTreeSet;

use workloop_core::command::*;
use workloop_core::domain::*;
use workloop_core::identity::*;
use workloop_core::observation::*;
use workloop_core::store::*;
use workloop_core::work::{
    HostTemplate, IngestReceipt, IntentWriteGate, WorkloopConfig, dispatch_once, gate_intent_write,
    handle_command, handle_observation, sweep,
};
use workloop_core::worker_v2::ReportClassification;
use workloop_store::sqlite::SqliteStore;

const NOW: i64 = 1_700_000_000;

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

fn target(head: &str) -> DiffTarget {
    DiffTarget {
        change: change(),
        head: rev(head),
        base: None,
        target_revision: None,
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
        review_arm_revisit_seconds: 3600,
        review_arm_debounce_seconds: 300,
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

fn config_with_budget(budget: ExecutionBudget) -> WorkloopConfig {
    WorkloopConfig { budget, ..config() }
}

/// Run one recovery-scheduling pass at `at`: due intents fire, others
/// stay pending.
fn fire_due_recovery(store: &SqliteStore, at: i64) {
    let mut clock = || at;
    workloop_core::work::consume_due_recovery_intents(store, &config(), &mut clock, None, None, 16)
        .unwrap();
}

fn actor() -> Actor {
    Actor {
        kind: ActorKind::Human,
        external_id: "op".into(),
    }
}

fn req(key: &str, body: CommandBody) -> CommandRequest {
    CommandRequest {
        actor: actor(),
        origin: Origin("cli".into()),
        idempotency_key: key.into(),
        body,
    }
}

fn submit(key: &str) -> CommandRequest {
    req(
        key,
        CommandBody::Submit {
            intent: "do the thing".into(),
            sources: vec![],
            constraints: vec![],
            verification_argv: vec![],
            verification_writable_paths: vec![],
        },
    )
}

fn accepted(d: &CommandDecision) {
    match d {
        CommandDecision::Accepted { .. } => {}
        other => panic!("expected accepted, got {other:?}"),
    }
}

fn accepted_with_execution(d: &CommandDecision) -> (WorkId, ExecutionId) {
    match d {
        CommandDecision::Accepted {
            work_id, effect, ..
        } => {
            let eid = match effect {
                CommandEffect::WorkCreated { execution_id }
                | CommandEffect::ExecutionCreated { execution_id } => execution_id.clone(),
                other => panic!("expected an execution effect, got {other:?}"),
            };
            (work_id.clone().expect("work_id"), eid)
        }
        other => panic!("expected accepted, got {other:?}"),
    }
}

fn reject_reason(d: &CommandDecision) -> RejectionCode {
    match d {
        CommandDecision::Rejected { reason, .. } => reason.clone(),
        other => panic!("expected rejected, got {other:?}"),
    }
}

/// Apply raw effects to set up states commands can't reach yet (e.g. a
/// failed Execution) — the fixture equivalent of prior history.
fn apply_effects(store: &SqliteStore, effects: &[Effect]) {
    store
        .transact(|tx| {
            for e in effects {
                tx.apply(e)?;
            }
            Ok(())
        })
        .expect("setup effects apply");
}

fn read_execution(store: &SqliteStore, id: &ExecutionId) -> Execution {
    store
        .transact(|tx| tx.execution(id))
        .expect("read")
        .expect("execution exists")
}

/// The `release_slot` records `event_log` holds for `id`, in commit order
/// — each claiming the execution's held row was freed.
fn release_records(store: &SqliteStore, id: &ExecutionId) -> Vec<Effect> {
    store
        .events("effect")
        .unwrap()
        .iter()
        .map(|p| serde_json::from_str::<Effect>(p).expect("effect record parses"))
        .filter(|e| matches!(e, Effect::ReleaseSlot { execution_id } if execution_id == id))
        .collect()
}

/// The `claim_slot` records `event_log` holds for `id`, in commit order
/// — each claiming the execution took a slot row.
fn claim_records(store: &SqliteStore, id: &ExecutionId) -> Vec<Effect> {
    store
        .events("effect")
        .unwrap()
        .iter()
        .map(|p| serde_json::from_str::<Effect>(p).expect("effect record parses"))
        .filter(|e| matches!(e, Effect::ClaimSlot { execution_id } if execution_id == id))
        .collect()
}

/// Move an Execution to a target state through the store's guarded update.
fn force_state(store: &SqliteStore, id: &ExecutionId, to: ExecutionState) {
    let from = read_execution(store, id).state;
    let mut e = read_execution(store, id);
    e.state = to.clone();
    if to.is_terminal() {
        e.terminal_code = Some("setup".into());
        e.outcome = Some(Outcome {
            state: to.clone(),
            code: Some("setup".into()),
            detail: None,
            evidence_refs: vec![],
            recorded_seq: 0,
        });
    }
    apply_effects(
        store,
        &[Effect::UpdateExecution {
            execution: e,
            expected_state: from,
        }],
    );
}

/// Record the persisted open+head evidence `judge_findings` and
/// `release_judgment` compare against: the applied `open_change_request`
/// intent, its `ChangeOpened` receipt inside a `HostActionResult`, then
/// the head observation.
fn seed_change(store: &SqliteStore, work_id: &WorkId, head: &str, observed_at: i64) {
    // Only an applied intent validates the receipt — tests that record
    // their own `act-open` intent keep their own status.
    let already = store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .iter()
                .any(|i| i.action_id == "act-open"))
        })
        .unwrap();
    if !already {
        apply_effects(
            store,
            &[Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-open".into(),
                    work_id: work_id.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: publisher(),
                    action: HostAction::OpenChangeRequest {
                        source_branch: format!("work/{}", work_id.0),
                        target_branch: "main".into(),
                        title: "seed".into(),
                        body: String::new(),
                    },
                    payload_digest: "test".into(),
                    status: HostActionStatus::Applied,
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq: 0,
                },
            }],
        );
    }
    apply_effects(
        store,
        &[
            Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(work_id.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::HostActionResult {
                        action_id: "act-open".into(),
                        authenticated_actor: Some(publisher()),
                        status: HostActionStatus::Applied,
                        effects: vec![NormalizedEffectFact::ChangeOpened {
                            change: change(),
                            head: rev(head),
                            source_branch: format!("work/{}", work_id.0),
                            target_branch: "main".into(),
                        }],
                    },
                    observed_unix_seconds: observed_at,
                },
            },
            Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(work_id.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::ChangeHead {
                        change: change(),
                        head: rev(head),
                    },
                    observed_unix_seconds: observed_at,
                },
            },
        ],
    );
}

/// Record only a fresh head observation for the already-opened change —
/// the adapter's `ChangeHead` for a moved head.
fn seed_head(store: &SqliteStore, work_id: &WorkId, head: &str, observed_at: i64) {
    apply_effects(
        store,
        &[Effect::InsertObservation {
            observation: Observation {
                delivery: None,
                subject_work_id: Some(work_id.clone()),
                subject_execution_id: None,
                fact: ObservationFact::ChangeHead {
                    change: change(),
                    head: rev(head),
                },
                observed_unix_seconds: observed_at,
            },
        }],
    );
}

/// Deliver a complete review collection: seals the immutable round for
/// the given head and bumps the Work version.
fn seal_review(store: &SqliteStore, work_id: &WorkId, head: &str, source_keys: &[&str]) {
    workloop_core::work::handle_observation(
        store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::Review {
                target: target(head),
                source: "reviewer".into(),
                source_revision: None,
                completeness: Completeness::Complete,
                occurrences: source_keys
                    .iter()
                    .map(|key| OccurrenceInput {
                        source_key: key.to_string(),
                        content_digest: None,
                        severity: None,
                        position: None,
                        thread_id: None,
                        summary: None,
                        disposition: None,
                    })
                    .collect(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}

/// The occurrence ids of the Work's latest sealed round — the exact set
/// a `JudgeFindings` decision list must cover.
fn occurrence_ids(store: &SqliteStore, work_id: &WorkId) -> Vec<String> {
    store
        .transact(|tx| {
            let Some(round) = tx.latest_round(work_id)? else {
                return Ok(vec![]);
            };
            Ok(tx
                .occurrences(&round.id)?
                .into_iter()
                .map(|o| o.id)
                .collect::<Vec<_>>())
        })
        .unwrap()
}

/// A `JudgeFindings` request covering every occurrence of the current
/// sealed round with `choice`.
fn judge_request(
    store: &SqliteStore,
    key: &str,
    work_id: &WorkId,
    version: WorkVersion,
    head: &str,
    choice: FindingChoice,
) -> CommandRequest {
    let decisions = occurrence_ids(store, work_id)
        .into_iter()
        .map(|occurrence_id| FindingDecision {
            occurrence_id,
            choice: choice.clone(),
            rationale: match choice {
                FindingChoice::Accept | FindingChoice::Dismiss => Some("accepted".into()),
                _ => None,
            },
        })
        .collect();
    req(
        key,
        CommandBody::JudgeFindings {
            work_id: work_id.clone(),
            expected_work_version: version,
            expected_head: rev(head),
            decisions,
        },
    )
}

fn release_request(
    key: &str,
    work_id: &WorkId,
    version: WorkVersion,
    head: &str,
) -> CommandRequest {
    req(
        key,
        CommandBody::ReleaseJudgment {
            work_id: work_id.clone(),
            expected_work_version: version,
            expected_head: rev(head),
        },
    )
}

/// Drive one Command through `handle_command` twice and prove the second
/// call is served from the stored decision: identical decision JSON, no new
/// event sequence, and the same decision recoverable via `command_result`.
/// `now` is the original attempt's clock; `replay_now` lets a test replay
/// after time has passed (e.g. past a claim's TTL midpoint).
fn assert_replay_locked(
    store: &SqliteStore,
    request: &CommandRequest,
    now: i64,
    replay_now: i64,
) -> CommandDecision {
    let first = handle_command(store, &config(), request, now).expect("first handle_command");
    let first_json = serde_json::to_string(&first).expect("decision serializes");
    let seq_before = store.transact(|tx| tx.last_seq()).expect("read last_seq");
    let second =
        handle_command(store, &config(), request, replay_now).expect("replay handle_command");
    assert_eq!(
        first_json,
        serde_json::to_string(&second).expect("decision serializes"),
        "replay returns the saved decision"
    );
    let seq_after = store.transact(|tx| tx.last_seq()).expect("read last_seq");
    assert_eq!(
        seq_before, seq_after,
        "replay allocates no new sequence and applies no effect"
    );
    let recovered = store
        .transact(|tx| tx.command_decision(first.command_id()))
        .expect("command_result read")
        .expect("command_result recovers the decision");
    assert_eq!(
        first_json,
        serde_json::to_string(&recovered).expect("decision serializes"),
        "command_result returns the same decision"
    );
    first
}

// ---- Commands: idempotency ----

#[test]
fn submit_replays_the_same_decision() {
    let store = SqliteStore::in_memory(1).unwrap();
    let d = assert_replay_locked(&store, &submit("k1"), NOW, NOW);
    accepted(&d);
}

#[test]
fn same_key_different_payload_is_idempotency_conflict() {
    let store = SqliteStore::in_memory(1).unwrap();
    handle_command(&store, &config(), &submit("k2"), NOW).unwrap();
    let mut other = submit("k2");
    if let CommandBody::Submit { intent, .. } = &mut other.body {
        *intent = "different intent".into();
    }
    let d = handle_command(&store, &config(), &other, NOW).unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::IdempotencyConflict);
}

// ---- Commands: submit/retry/resume/cancel ----

#[test]
fn submit_creates_work_and_queued_execution() {
    let store = SqliteStore::in_memory(1).unwrap();
    let d = handle_command(&store, &config(), &submit("s1"), NOW).unwrap();
    let (work_id, eid) = accepted_with_execution(&d);
    let e = read_execution(&store, &eid);
    assert_eq!(e.state, ExecutionState::Queued);
    assert_eq!(e.work_id, work_id);
    assert_eq!(e.ordinal, 0);
}

#[test]
fn retry_requires_confirmed_failure() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("r1"), NOW).unwrap());
    // E1 is queued, not failed.
    let d = handle_command(
        &store,
        &config(),
        &req(
            "r2",
            CommandBody::Retry {
                work_id: work_id.clone(),
                expected_work_version: 1,
                expected_execution_id: e1.clone(),
            },
        ),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::Ineligible);

    // After a confirmed failure, retry creates the next queued Execution.
    force_state(&store, &e1, ExecutionState::Failed);
    let d = handle_command(
        &store,
        &config(),
        &req(
            "r3",
            CommandBody::Retry {
                work_id: work_id.clone(),
                expected_work_version: 1,
                expected_execution_id: e1.clone(),
            },
        ),
        NOW,
    )
    .unwrap();
    let (_, e2) = accepted_with_execution(&d);
    let e2 = read_execution(&store, &e2);
    assert_eq!(e2.state, ExecutionState::Queued);
    assert_eq!(e2.ordinal, 1);
}

/// Seed the Work's usage row so `first_dispatch` sits `used` automatic
/// seconds before `NOW` — the durable record `automatic_seconds_used`
/// reads.
fn spend_automatic_seconds(store: &SqliteStore, work_id: &WorkId, used: u64) {
    store
        .transact(|tx| {
            let mut usage = tx
                .work_usage(work_id)?
                .unwrap_or_else(|| WorkUsage::new(work_id));
            usage.first_dispatch_unix_seconds = Some(NOW - used as i64);
            tx.apply(&Effect::UpdateWorkUsage { usage })
        })
        .expect("usage row seeds");
}

fn retry_cmd(
    key: &str,
    work_id: &WorkId,
    version: WorkVersion,
    eid: &ExecutionId,
) -> CommandRequest {
    req(
        key,
        CommandBody::Retry {
            work_id: work_id.clone(),
            expected_work_version: version,
            expected_execution_id: eid.clone(),
        },
    )
}

#[test]
fn retry_refuses_once_the_automatic_time_ceiling_is_consumed() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("at1"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Failed);
    let work = store.transact(|tx| tx.work(&work_id)).unwrap().unwrap();
    let limit = work.policy.automatic_time_limit_seconds;
    let used = limit + 100;
    spend_automatic_seconds(&store, &work_id, used);

    let d = handle_command(
        &store,
        &config(),
        &retry_cmd("at2", &work_id, work.version, &e1),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::Ineligible);
    let evidence = rejection_evidence(&d).join(" ");
    assert!(
        evidence.contains(&format!("{used} s used of {limit} s limit")),
        "the refusal names the consumed figure and the limit: {evidence}"
    );
    assert!(
        evidence.contains("extend-budget") && evidence.contains("new Work"),
        "the refusal names the repair path: {evidence}"
    );
    // No dead-letter Execution is minted and no version is burned.
    assert_eq!(
        store
            .transact(|tx| tx.executions_for_work(&work_id))
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        store
            .transact(|tx| tx.work(&work_id))
            .unwrap()
            .unwrap()
            .version,
        work.version
    );
}

#[test]
fn retry_refuses_at_the_exact_automatic_time_boundary() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ab1"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Failed);
    let work = store.transact(|tx| tx.work(&work_id)).unwrap().unwrap();
    let limit = work.policy.automatic_time_limit_seconds;
    // `used == limit`: zero automatic seconds remain, so the refusal is
    // "meets or exceeds", stricter than the dispatch seam's `>`.
    spend_automatic_seconds(&store, &work_id, limit);

    let d = handle_command(
        &store,
        &config(),
        &retry_cmd("ab2", &work_id, work.version, &e1),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::Ineligible);
    assert_eq!(
        store
            .transact(|tx| tx.executions_for_work(&work_id))
            .unwrap()
            .len(),
        1,
        "the boundary mints no successor"
    );
}

#[test]
fn retry_accepted_after_the_automatic_time_limit_is_extended() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ax1"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Failed);
    let work = store.transact(|tx| tx.work(&work_id)).unwrap().unwrap();
    let limit = work.policy.automatic_time_limit_seconds;
    spend_automatic_seconds(&store, &work_id, limit + 100);

    // The recorded extension widens the stored policy bound — what an
    // extend-budget decision writes. The gate reads the current policy
    // row, not a cached one.
    store
        .transact(|tx| {
            let mut work_row = tx.work(&work_id)?.expect("work exists");
            let expected = work_row.version;
            work_row.policy.automatic_time_limit_seconds += 1_000;
            tx.apply(&Effect::UpdateWork {
                work: work_row,
                expected,
            })
        })
        .unwrap();

    let d = handle_command(
        &store,
        &config(),
        &retry_cmd("ax2", &work_id, work.version, &e1),
        NOW,
    )
    .unwrap();
    let (_, e2) = accepted_with_execution(&d);
    let e2 = read_execution(&store, &e2);
    assert_eq!(e2.state, ExecutionState::Queued);
    assert_eq!(e2.ordinal, 1);
}

#[test]
fn stale_work_version_is_rejected() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("v1"), NOW).unwrap());
    let d = handle_command(
        &store,
        &config(),
        &req(
            "v2",
            CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id,
                expected_work_version: 99,
                execution_id: e1,
            },
        ),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::StaleWorkVersion);
}

#[test]
fn resume_requeues_paused_and_rejects_others() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("p1"), NOW).unwrap());
    // queued → ineligible
    let d = handle_command(
        &store,
        &config(),
        &req(
            "p2",
            CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: work_id.clone(),
                expected_work_version: 1,
                execution_id: e1.clone(),
            },
        ),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::Ineligible);
    // paused → requeued with a new enqueue sequence, budget preserved
    force_state(&store, &e1, ExecutionState::Paused);
    let before = read_execution(&store, &e1).enqueued_seq;
    let d = handle_command(
        &store,
        &config(),
        &req(
            "p3",
            CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id,
                expected_work_version: 1,
                execution_id: e1.clone(),
            },
        ),
        NOW,
    )
    .unwrap();
    accepted(&d);
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Queued);
    assert!(e.enqueued_seq > before);
}

#[test]
fn cancel_queued_is_terminal_and_second_cancel_is_noop() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("c1"), NOW).unwrap());
    let d = handle_command(
        &store,
        &config(),
        &req(
            "c2",
            CommandBody::Cancel {
                work_id: work_id.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        ),
        NOW,
    )
    .unwrap();
    accepted(&d);
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Cancelled);
    // Second cancel with a different key: accepted no-op.
    let d = handle_command(
        &store,
        &config(),
        &req(
            "c3",
            CommandBody::Cancel {
                work_id,
                expected_work_version: 2,
                execution_id: None,
            },
        ),
        NOW,
    )
    .unwrap();
    accepted(&d);
}

// ---- Reservations ----

fn branch_res() -> WriteResource {
    WriteResource::Branch {
        repository: repo(),
        branch: "wip/main".into(),
    }
}

#[test]
fn claim_conflict_returns_holder_and_expiry_frees() {
    let store = SqliteStore::in_memory(1).unwrap();
    let claim = CommandBody::ClaimResources {
        resources: vec![branch_res()],
        ttl_seconds: 60,
    };
    accepted(&handle_command(&store, &config(), &req("cl1", claim.clone()), NOW).unwrap());

    // Another actor conflicts and sees the holder.
    let mut other_actor = req("cl2", claim.clone());
    other_actor.actor.external_id = "someone-else".into();
    let d = handle_command(&store, &config(), &other_actor, NOW).unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::ResourceConflict);

    // Same actor renews.
    accepted(&handle_command(&store, &config(), &req("cl3", claim.clone()), NOW + 30).unwrap());

    // After expiry a different actor can claim.
    let mut late = req("cl4", claim);
    late.actor.external_id = "someone-else".into();
    accepted(&handle_command(&store, &config(), &late, NOW + 120).unwrap());
}

#[test]
fn release_only_frees_the_claimers_rows() {
    let store = SqliteStore::in_memory(1).unwrap();
    let claim = CommandBody::ClaimResources {
        resources: vec![branch_res()],
        ttl_seconds: 60,
    };
    accepted(&handle_command(&store, &config(), &req("rc1", claim), NOW).unwrap());

    let release = CommandBody::ReleaseResources {
        resources: vec![branch_res()],
    };
    // Another actor cannot release it.
    let mut other = req("rc2", release.clone());
    other.actor.external_id = "someone-else".into();
    let d = handle_command(&store, &config(), &other, NOW).unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::Unauthorized);

    // The claimer can.
    accepted(&handle_command(&store, &config(), &req("rc3", release), NOW).unwrap());
}

// ---- Admission ----

#[test]
fn dispatch_admits_oldest_eligible_and_reserves_atomically() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("a1"), NOW).unwrap());

    store
        .transact(|tx| {
            let admitted = workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?;
            assert!(admitted.is_some());
            Ok(())
        })
        .unwrap();

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Ready);
    // Slot, reservation, and request all exist after the same commit.
    let (slots, reservations, requests) = store
        .transact(|tx| {
            Ok((
                tx.slot_holders()?.len(),
                tx.reservations()?.len(),
                tx.pending_requests()?.len(),
            ))
        })
        .unwrap();
    assert_eq!(slots, 1);
    assert_eq!(reservations, 2, "workspace + branch");
    assert_eq!(requests, 1);
}

#[test]
fn queued_execution_defers_when_capacity_is_full() {
    let store = SqliteStore::in_memory(0).unwrap(); // no slots at all
    let (_, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("q1"), NOW).unwrap());
    store
        .transact(|tx| {
            let admitted = workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?;
            assert!(admitted.is_none());
            Ok(())
        })
        .unwrap();
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Queued);
    let deferrals = store.transact(|tx| Ok(tx.slot_holders()?.len())).unwrap();
    assert_eq!(deferrals, 0);
}

#[test]
fn earlier_external_claim_defers_queued_execution() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("x1"), NOW).unwrap());
    // An external writer claims the work branch before dispatch.
    let claim = CommandBody::ClaimResources {
        resources: vec![WriteResource::Branch {
            repository: repo(),
            branch: format!("work/{}", work_id.0),
        }],
        ttl_seconds: 300,
    };
    accepted(&handle_command(&store, &config(), &req("x2", claim), NOW).unwrap());

    store
        .transact(|tx| {
            let admitted = workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?;
            assert!(admitted.is_none(), "external claim wins over queued");
            Ok(())
        })
        .unwrap();
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Queued);
}

#[test]
fn dispatch_conflict_defers_that_item_and_later_items_still_admit() {
    let store = SqliteStore::in_memory(2).unwrap();
    let (w1, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("dc1"), NOW).unwrap());
    let (_, e2) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("dc2"), NOW).unwrap());

    // Seed a request row with the exact ID the first admission will
    // mint (`{execution}:inv:{invocations_used}`), so the mid-admission
    // InsertRequest trips the uniqueness constraint — the shape of a
    // lost request-ID race with another process.
    let seeded = InvocationRequest {
        resume_note: None,
        placement: None,
        request_id: format!("{}:inv:0", e1.0),
        work_id: w1,
        execution_id: e1.clone(),
        role: InvocationRole::Coding,
        spec_revision: 1,
        payload: serde_json::json!({}),
        adapter_binding: None,
    };
    apply_effects(&store, &[Effect::InsertRequest { request: seeded }]);

    let admitted = store
        .transact(|tx| dispatch_once(tx, &config(), NOW))
        .expect("a dispatch-time conflict is not a tick error");
    assert!(
        !admitted.contains(&e1),
        "the conflicted item is not admitted: {admitted:?}"
    );
    assert!(
        admitted.contains(&e2),
        "later independent queued items still admit: {admitted:?}"
    );

    // The failed admission left no partial effects: e1 stays queued
    // (its queued→ready update and slot claim rolled back) with a
    // retryable diagnostic; e2 holds the only slot and request.
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Queued);
    assert_eq!(read_execution(&store, &e2).state, ExecutionState::Ready);
    let (slots, deferrals) = store
        .transact(|tx| {
            Ok((
                tx.slot_holders()?.len(),
                tx.deferrals()?
                    .into_iter()
                    .find(|d| d.execution_id == e1)
                    .expect("conflicted item is deferred"),
            ))
        })
        .unwrap();
    assert_eq!(slots, 1, "only the later item claims a slot");
    assert_eq!(deferrals.reason, "dispatch_conflict");
}

// ---- Regression: review findings on slice-0 decision core ----

#[test]
fn conflicting_payload_replays_the_conflict_decision() {
    let store = SqliteStore::in_memory(1).unwrap();
    handle_command(&store, &config(), &submit("f1"), NOW).unwrap();
    let mut other = submit("f1");
    if let CommandBody::Submit { intent, .. } = &mut other.body {
        *intent = "different intent".into();
    }
    let first = handle_command(&store, &config(), &other, NOW).unwrap();
    assert_eq!(reject_reason(&first), RejectionCode::IdempotencyConflict);
    // The same conflicting payload replays the stored conflict decision.
    let second = handle_command(&store, &config(), &other, NOW).unwrap();
    assert_eq!(reject_reason(&second), RejectionCode::IdempotencyConflict);
    assert_eq!(
        serde_json::to_string(&first).unwrap(),
        serde_json::to_string(&second).unwrap(),
        "conflict replay returns the stored decision"
    );
}

#[test]
fn external_claim_names_only_branch_pairs() {
    let store = SqliteStore::in_memory(1).unwrap();
    let ws = WriteResource::Workspace {
        workspace_id: "ws-w-1".into(),
    };
    let d = handle_command(
        &store,
        &config(),
        &req(
            "w1",
            CommandBody::ClaimResources {
                resources: vec![ws.clone()],
                ttl_seconds: 60,
            },
        ),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::InvalidRequest);
    let d = handle_command(
        &store,
        &config(),
        &req(
            "w2",
            CommandBody::ReleaseResources {
                resources: vec![ws],
            },
        ),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::InvalidRequest);
}

/// #672 admission: a malformed writable-path declaration rejects
/// `invalid_request` — the spec never stamps an unusable grant — and
/// a valid declaration stamps into the recorded spec payload.
#[test]
fn a_malformed_writable_path_declaration_rejects_at_admission() {
    let store = SqliteStore::in_memory(1).unwrap();
    for bad in ["../etc", "/abs", ".git/hooks", "a//b", "."] {
        let d = handle_command(
            &store,
            &config(),
            &req(
                &format!("wp-{bad}"),
                CommandBody::Submit {
                    intent: "declare an output area".into(),
                    sources: vec![],
                    constraints: vec![],
                    verification_argv: vec![],
                    verification_writable_paths: vec![bad.into()],
                },
            ),
            NOW,
        )
        .unwrap();
        assert_eq!(
            reject_reason(&d),
            RejectionCode::InvalidRequest,
            "{bad:?} rejects"
        );
    }
    // A valid declaration stamps into the recorded spec.
    let d = handle_command(
        &store,
        &config(),
        &req(
            "wp-ok",
            CommandBody::Submit {
                intent: "declare an output area".into(),
                sources: vec![],
                constraints: vec![],
                verification_argv: vec![],
                verification_writable_paths: vec!["dist".into(), "target".into()],
            },
        ),
        NOW,
    )
    .unwrap();
    let (work_id, _) = accepted_with_execution(&d);
    let spec = store
        .transact(|tx| tx.spec(&work_id, None))
        .unwrap()
        .expect("spec recorded");
    assert_eq!(
        spec.payload.verification_writable_paths,
        Some(vec!["dist".to_string(), "target".to_string()])
    );
    // An undeclared spec carries `None` — the recorded payload
    // re-serializes to pre-#672 bytes (no member).
    let d = handle_command(&store, &config(), &submit("wp-none"), NOW).unwrap();
    let (work_id, _) = accepted_with_execution(&d);
    let spec = store
        .transact(|tx| tx.spec(&work_id, None))
        .unwrap()
        .expect("spec recorded");
    assert_eq!(spec.payload.verification_writable_paths, None);
    let json = serde_json::to_value(&spec.payload).unwrap();
    assert!(
        json.get("verification_writable_paths").is_none(),
        "absent member keeps pre-#672 payload bytes: {json}"
    );
}

#[test]
fn cancel_noop_reports_the_current_version() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("n1"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Stopping);
    // A failure stop already in flight retains its recorded cause: the
    // contract's idempotent no-op covers only this and the repeat
    // `desired=cancel` case — a repair-pause desire is overridden
    // instead (see cancel_during_repair_stop_* below).
    let mut stopping = read_execution(&store, &e1);
    stopping.desired_action = Some(DesiredAction::Fail);
    apply_effects(
        &store,
        &[Effect::UpdateExecution {
            execution: stopping,
            expected_state: ExecutionState::Stopping,
        }],
    );
    let d = handle_command(
        &store,
        &config(),
        &req(
            "n2",
            CommandBody::Cancel {
                work_id,
                expected_work_version: 1,
                execution_id: None,
            },
        ),
        NOW,
    )
    .unwrap();
    match d {
        CommandDecision::Accepted { work_version, .. } => {
            assert_eq!(
                work_version,
                Some(1),
                "an accepted no-op carries no new version"
            );
        }
        other => panic!("expected accepted, got {other:?}"),
    }
}

#[test]
fn release_judgment_requires_a_matching_recorded_judgment() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("j1"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Paused);

    // Nothing observed yet: no change request exists, so the release is
    // source-unavailable rather than stale.
    let d = handle_command(
        &store,
        &config(),
        &release_request("j2", &work_id, 1, "h1"),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::SourceUnavailable);

    // The adapter recorded the head; the round must be sealed before a
    // judgment may bind to it.
    seed_change(&store, &work_id, "h1", NOW);
    seal_review(&store, &work_id, "h1", &["f1"]);
    accepted(
        &handle_command(
            &store,
            &config(),
            &judge_request(&store, "j3", &work_id, 2, "h1", FindingChoice::Fix),
            NOW,
        )
        .unwrap(),
    );

    // A stale head cannot release the recorded judgment.
    let d = handle_command(
        &store,
        &config(),
        &release_request("j4", &work_id, 3, "h2"),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::StaleHead);

    let d = handle_command(
        &store,
        &config(),
        &release_request("j5", &work_id, 3, "h1"),
        NOW,
    )
    .unwrap();
    accepted(&d);
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Queued);
}

#[test]
fn resume_readmission_keeps_reservations_sequence_and_budget_anchor() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("m1"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    let first = read_execution(&store, &e1);

    // Pause per the lifecycle contract: release the slot, keep reservations.
    force_state(&store, &e1, ExecutionState::Paused);
    apply_effects(
        &store,
        &[Effect::ReleaseSlot {
            execution_id: e1.clone(),
        }],
    );
    let d = handle_command(
        &store,
        &config(),
        &req(
            "m2",
            CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id,
                expected_work_version: 1,
                execution_id: e1.clone(),
            },
        ),
        NOW,
    )
    .unwrap();
    accepted(&d);

    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 10)?.is_some(),
                "own retained reservations must not conflict"
            );
            Ok(())
        })
        .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.invocations_used, 2);
    assert_eq!(
        e.started_seq, first.started_seq,
        "the first dispatch anchors the runtime budget"
    );
    assert_eq!(e.started_unix_seconds, first.started_unix_seconds);

    let (reservations, request_ids) = store
        .transact(|tx| {
            Ok((
                tx.reservations()?.len(),
                tx.pending_requests()?
                    .into_iter()
                    .map(|r| r.request_id)
                    .collect::<Vec<_>>(),
            ))
        })
        .unwrap();
    assert_eq!(reservations, 2, "workspace + branch, no duplicates");
    assert_eq!(
        request_ids,
        vec![format!("{}:inv:0", e1.0), format!("{}:inv:1", e1.0),]
    );
}

// ---- Converge round 2: shadow-review regression coverage ----

#[test]
fn workspace_claim_cannot_block_dispatch() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ws1"), NOW).unwrap());
    // An external actor names the Work's own managed workspace key.
    let ws = WriteResource::Workspace {
        workspace_id: format!("ws-{}", work_id.0),
    };
    let d = handle_command(
        &store,
        &config(),
        &req(
            "ws2",
            CommandBody::ClaimResources {
                resources: vec![ws.clone()],
                ttl_seconds: 60,
            },
        ),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::InvalidRequest);
    let d = handle_command(
        &store,
        &config(),
        &req(
            "ws3",
            CommandBody::ReleaseResources {
                resources: vec![ws],
            },
        ),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::InvalidRequest);
    assert!(
        store.transact(|tx| tx.reservations()).unwrap().is_empty(),
        "no external claim may hold a workspace: key"
    );

    // Dispatch is not blocked: the Execution reserves both keys itself.
    store
        .transact(|tx| {
            let admitted = workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?;
            assert!(admitted.is_some(), "workspace squat cannot defer dispatch");
            Ok(())
        })
        .unwrap();
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Ready);
    let (reservations, requests) = store
        .transact(|tx| Ok((tx.reservations()?.len(), tx.pending_requests()?.len())))
        .unwrap();
    assert_eq!(
        reservations, 2,
        "workspace + branch, both held by the Execution"
    );
    assert_eq!(requests, 1);
}

#[test]
fn resume_replays_and_readmits_once() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("rp1"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    let first_dispatch = read_execution(&store, &e1);
    force_state(&store, &e1, ExecutionState::Paused);
    apply_effects(
        &store,
        &[Effect::ReleaseSlot {
            execution_id: e1.clone(),
        }],
    );

    let resume = req(
        "rp2",
        CommandBody::Resume {
            override_invariant: None,
            rationale: None,
            note: None,
            work_id: work_id.clone(),
            expected_work_version: 1,
            execution_id: e1.clone(),
        },
    );
    let d = assert_replay_locked(&store, &resume, NOW, NOW);
    accepted(&d);
    let committed_at = match &d {
        CommandDecision::Accepted { committed_at, .. } => *committed_at,
        other => panic!("expected accepted, got {other:?}"),
    };

    // The replay must not re-decide against the now-stale version 1.
    let work = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .expect("work exists");
    assert_eq!(work.version, 2, "replay must not bump the version again");
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Queued);
    assert_eq!(
        e.enqueued_seq, committed_at,
        "replay must not requeue with a fresh sequence"
    );

    // Re-admission reuses the retained reservations instead of conflicting.
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 10)?.is_some(),
                "own retained reservations must not conflict"
            );
            Ok(())
        })
        .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.invocations_used, 2);
    assert_eq!(
        e.started_seq, first_dispatch.started_seq,
        "the first dispatch anchors the runtime budget"
    );
    assert_eq!(e.started_unix_seconds, first_dispatch.started_unix_seconds);

    let (reservations, request_ids) = store
        .transact(|tx| {
            Ok((
                tx.reservations()?.len(),
                tx.pending_requests()?
                    .into_iter()
                    .map(|r| r.request_id)
                    .collect::<Vec<_>>(),
            ))
        })
        .unwrap();
    assert_eq!(reservations, 2, "workspace + branch, no duplicates");
    assert_eq!(
        request_ids,
        vec![format!("{}:inv:0", e1.0), format!("{}:inv:1", e1.0)]
    );
}

#[test]
fn retry_replays_the_same_decision() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("tr1"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Failed);
    let retry = req(
        "tr2",
        CommandBody::Retry {
            work_id: work_id.clone(),
            expected_work_version: 1,
            expected_execution_id: e1.clone(),
        },
    );
    let d = assert_replay_locked(&store, &retry, NOW, NOW);
    accepted(&d);
    // A re-decision would be StaleWorkVersion (the Work is now version 2)
    // or would create a third Execution.
    let work = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .expect("work exists");
    assert_eq!(work.version, 2, "replay must not bump the version again");
    let ordinals = store
        .transact(|tx| tx.executions_for_work(&work_id))
        .unwrap()
        .into_iter()
        .map(|e| e.ordinal)
        .collect::<Vec<_>>();
    assert_eq!(ordinals, vec![0, 1], "no third Execution on replay");
}

#[test]
fn cancel_replays_the_same_decision() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ca1"), NOW).unwrap());
    let cancel = req(
        "ca2",
        CommandBody::Cancel {
            work_id: work_id.clone(),
            expected_work_version: 1,
            execution_id: None,
        },
    );
    let d = assert_replay_locked(&store, &cancel, NOW, NOW);
    accepted(&d);
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Cancelled);
    // A re-decision would be StaleWorkVersion or a second version bump.
    let work = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .expect("work exists");
    assert_eq!(work.version, 2, "replay must not bump the version again");
}

#[test]
fn claim_resources_replays_without_renewing() {
    let store = SqliteStore::in_memory(1).unwrap();
    let claim = req(
        "cpr1",
        CommandBody::ClaimResources {
            resources: vec![branch_res()],
            ttl_seconds: 60,
        },
    );
    // Replay after the TTL midpoint: re-deciding would renew to NOW + 90.
    let d = assert_replay_locked(&store, &claim, NOW, NOW + 30);
    accepted(&d);
    let reservations = store.transact(|tx| tx.reservations()).unwrap();
    assert_eq!(reservations.len(), 1, "one reservation row survives replay");
    assert_eq!(
        reservations[0].expires_at_unix_seconds,
        Some(NOW + 60),
        "replay must not renew the TTL"
    );
}

#[test]
fn release_resources_replays_the_same_decision() {
    let store = SqliteStore::in_memory(1).unwrap();
    let claim = CommandBody::ClaimResources {
        resources: vec![branch_res()],
        ttl_seconds: 60,
    };
    accepted(&handle_command(&store, &config(), &req("rrs1", claim), NOW).unwrap());
    let release = req(
        "rrs2",
        CommandBody::ReleaseResources {
            resources: vec![branch_res()],
        },
    );
    let d = assert_replay_locked(&store, &release, NOW, NOW);
    match &d {
        CommandDecision::Accepted {
            effect: CommandEffect::ResourcesReleased,
            ..
        } => {}
        other => panic!("expected ResourcesReleased, got {other:?}"),
    }
    assert!(
        store.transact(|tx| tx.reservations()).unwrap().is_empty(),
        "replay must not resurrect the reservation"
    );
}

#[test]
fn acknowledge_replays_the_same_decision() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ak1"), NOW).unwrap());
    // `acknowledge` only accepts an Attention version the saved state
    // currently derives; a paused Execution derives the paused-judgment id.
    force_state(&store, &e1, ExecutionState::Paused);
    let ack = req(
        "ak2",
        CommandBody::Acknowledge {
            work_id: Some(work_id.clone()),
            expected_work_version: Some(1),
            attention_id: store
                .transact(|tx| {
                    let workloop_core::projection::QueryResult::Found { value, .. } =
                        workloop_core::projection::work_detail(tx, &work_id, NOW)?
                    else {
                        panic!("work must exist");
                    };
                    Ok(value.attention[0].attention_id.clone())
                })
                .unwrap(),
        },
    );
    let d = assert_replay_locked(&store, &ack, NOW, NOW);
    accepted(&d);
    // The sequence stability asserted inside the helper proves the ack row
    // was not re-applied; the Work carries no new version either.
    let work = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .expect("work exists");
    assert_eq!(work.version, 1, "acknowledge never bumps the Work version");
}

#[test]
fn judge_findings_replays_the_same_decision() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("jf1"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    seal_review(&store, &work_id, "h1", &["f1"]);
    let judge = judge_request(&store, "jf2", &work_id, 2, "h1", FindingChoice::Fix);
    let decisions = match &judge.body {
        CommandBody::JudgeFindings { decisions, .. } => decisions.clone(),
        other => panic!("expected judge body, got {other:?}"),
    };
    let d = assert_replay_locked(&store, &judge, NOW, NOW);
    accepted(&d);
    // A re-decision would be StaleWorkVersion (now version 3) or collide on
    // the judgment's primary key.
    let work = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .expect("work exists");
    assert_eq!(work.version, 3, "replay must not bump to version 4");
    let recorded = store
        .transact(|tx| tx.latest_judgment(&work_id))
        .unwrap()
        .expect("judgment recorded");
    let round = store
        .transact(|tx| tx.latest_round(&work_id))
        .unwrap()
        .expect("round recorded");
    assert_eq!(
        recorded.round_id, round.id,
        "one judgment on the sealed round"
    );
    assert_eq!(
        serde_json::to_string(&recorded.decisions).unwrap(),
        serde_json::to_string(&decisions).unwrap(),
        "one judgment with the original decisions"
    );
}

#[test]
fn release_judgment_replays_the_same_decision() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("rj1"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Paused);
    seed_change(&store, &work_id, "h1", NOW);
    seal_review(&store, &work_id, "h1", &["f1"]);
    accepted(
        &handle_command(
            &store,
            &config(),
            &judge_request(&store, "rj2", &work_id, 2, "h1", FindingChoice::Accept),
            NOW,
        )
        .unwrap(),
    );
    let release = release_request("rj3", &work_id, 3, "h1");
    let d = assert_replay_locked(&store, &release, NOW, NOW);
    accepted(&d);
    let committed_at = match &d {
        CommandDecision::Accepted { committed_at, .. } => *committed_at,
        other => panic!("expected accepted, got {other:?}"),
    };
    // Re-deciding now would be StaleWorkVersion (the Work is version 4) or
    // Ineligible (the Execution is no longer paused).
    let work = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .expect("work exists");
    assert_eq!(work.version, 4, "replay must not bump to version 5");
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Queued);
    assert_eq!(
        e.enqueued_seq, committed_at,
        "replay must not requeue with a fresh sequence"
    );
}

// ---- Converge round 3: invocation-budget bounds + head provenance ----

fn budget_config(max_invocations: u32, max_review_rounds: u32) -> WorkloopConfig {
    config_with_budget(ExecutionBudget {
        max_invocations,
        max_review_rounds,
        ..ExecutionBudget::default()
    })
}

fn rejection_evidence(d: &CommandDecision) -> Vec<String> {
    match d {
        CommandDecision::Rejected { evidence, .. } => evidence.clone(),
        other => panic!("expected rejected, got {other:?}"),
    }
}

#[test]
fn admission_never_exceeds_max_invocations() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = budget_config(1, 5);
    let (_, e1) =
        accepted_with_execution(&handle_command(&store, &config, &submit("b1"), NOW).unwrap());

    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config, &e1, NOW)?.is_some(),
                "first admission is within budget"
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(read_execution(&store, &e1).invocations_used, 1);

    // Back to the queue as a resume/retry sweep would leave it; the budget
    // is now spent and the next admission must fail terminally.
    force_state(&store, &e1, ExecutionState::Queued);
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config, &e1, NOW + 10)?.is_none(),
                "budget-spent admission must not emit a second request"
            );
            Ok(())
        })
        .unwrap();

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Failed);
    assert_eq!(
        e.terminal_code.as_deref(),
        Some("invocation_budget_exhausted")
    );
    assert_eq!(e.invocations_used, 1, "no counter increment past the bound");
    let outcome = e.outcome.expect("budget failure records an Outcome");
    assert_eq!(outcome.state, ExecutionState::Failed);
    assert_eq!(outcome.code.as_deref(), Some("invocation_budget_exhausted"));

    let (slots, reservations, requests) = store
        .transact(|tx| {
            Ok((
                tx.slot_holders()?.len(),
                tx.reservations()?.len(),
                tx.pending_requests()?.len(),
            ))
        })
        .unwrap();
    assert_eq!(slots, 0, "the slot is released");
    assert_eq!(reservations, 0, "self-held reservations are released");
    assert_eq!(requests, 1, "exactly one request was ever inserted");
}

#[test]
fn resume_fails_when_invocation_budget_exhausted() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = budget_config(1, 5);
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config, &submit("rb1"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config, &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    force_state(&store, &e1, ExecutionState::Paused);
    apply_effects(
        &store,
        &[Effect::ReleaseSlot {
            execution_id: e1.clone(),
        }],
    );

    let resume = req(
        "rb2",
        CommandBody::Resume {
            override_invariant: None,
            rationale: None,
            note: None,
            work_id: work_id.clone(),
            expected_work_version: 1,
            execution_id: e1.clone(),
        },
    );
    let d = assert_replay_locked(&store, &resume, NOW, NOW);
    match &d {
        CommandDecision::Accepted { work_version, .. } => {
            assert_eq!(*work_version, Some(2), "the Command commits one bump");
        }
        other => panic!("expected accepted, got {other:?}"),
    }

    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Failed,
        "a spent budget must fail, not requeue"
    );
    assert_eq!(
        e.terminal_code.as_deref(),
        Some("invocation_budget_exhausted")
    );
    assert!(e.outcome.is_some(), "terminal code plus recorded Outcome");
    let work = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .expect("work exists");
    assert_eq!(work.version, 2, "replay must not bump the version again");
    let reservations = store.transact(|tx| tx.reservations()).unwrap();
    assert!(
        reservations.is_empty(),
        "the failed resume releases the Execution's reservations"
    );
}

/// Regression (#139): a manual `resume` of a paused Execution whose
/// coding budget is spent must defer the terminal settlement while a
/// host write is still outstanding — the same rule admission and
/// recovery-intent firing apply. Recording failure first would let the
/// outbox drain apply the pending write under it.
#[test]
fn resume_defers_terminal_settlement_while_a_host_write_is_outstanding() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = budget_config(1, 5);
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config, &submit("rbo1"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config, &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    force_state(&store, &e1, ExecutionState::Paused);
    apply_effects(
        &store,
        &[Effect::ReleaseSlot {
            execution_id: e1.clone(),
        }],
    );
    apply_effects(
        &store,
        &[Effect::InsertHostActionIntent {
            intent: HostActionIntent {
                action_id: "act-resume-outstanding".into(),
                work_id: work_id.clone(),
                host: host(),
                repository: repo(),
                role: ActorRole::Publication,
                actor: publisher(),
                action: HostAction::PushRef {
                    branch: format!("work/{}", work_id.0),
                    produced: rev("artifact-digest"),
                    expected_prior: None,
                },
                payload_digest: "test".into(),
                status: HostActionStatus::Pending,
                authenticated_actor: None,
                effects: vec![],
                created_seq: 0,
            },
        }],
    );

    let resume = req(
        "rbo2",
        CommandBody::Resume {
            override_invariant: None,
            rationale: None,
            note: None,
            work_id: work_id.clone(),
            expected_work_version: 1,
            execution_id: e1.clone(),
        },
    );
    let d = handle_command(&store, &config, &resume, NOW).unwrap();
    assert!(
        matches!(
            d,
            CommandDecision::Rejected {
                reason: RejectionCode::Ineligible,
                ..
            }
        ),
        "the terminal settlement is deferred, not applied: {d:?}"
    );
    assert!(
        rejection_evidence(&d)
            .iter()
            .any(|e| e.contains("outstanding host writes")),
        "the refusal names the reconciliation wait: {d:?}"
    );
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "a paused Execution is not terminally settled under an outstanding host write"
    );
    assert!(e.terminal_code.is_none());
    assert!(
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .any(|d| d.execution_id == e1 && d.reason == "outbox_reconciliation")
    );
    assert_eq!(
        store
            .transact(|tx| tx.work(&work_id))
            .unwrap()
            .unwrap()
            .version,
        1,
        "a deferred resume does not bump the Work version"
    );

    // Once the host write reconciles, a fresh resume records the spent
    // budget terminally.
    apply_effects(
        &store,
        &[Effect::UpdateHostActionIntent {
            action_id: "act-resume-outstanding".into(),
            status: HostActionStatus::Applied,
            authenticated_actor: Some(publisher()),
            effects: vec![],
        }],
    );
    let resume_after = req(
        "rbo3",
        CommandBody::Resume {
            override_invariant: None,
            rationale: None,
            note: None,
            work_id: work_id.clone(),
            expected_work_version: 1,
            execution_id: e1.clone(),
        },
    );
    let d = handle_command(&store, &config, &resume_after, NOW).unwrap();
    assert!(
        matches!(d, CommandDecision::Accepted { .. }),
        "reconciled effect lets the terminal settlement land: {d:?}"
    );
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Failed);
    assert_eq!(
        e.terminal_code.as_deref(),
        Some("invocation_budget_exhausted")
    );
}

/// Regression: a `pending` intent under a denied `host_write` grant
/// can never be attempted — deferring the terminal settlement on it
/// would stall the outcome forever with no in-flight effect to wait
/// for. The intent record itself stays `pending` (a denied permission
/// is a deferral, not a capability verdict); it just does not block
/// the settle.
#[test]
fn resume_settles_terminally_when_the_only_outstanding_write_can_never_apply() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = budget_config(1, 5);
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config, &submit("rbd"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config, &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    force_state(&store, &e1, ExecutionState::Paused);
    apply_effects(
        &store,
        &[Effect::ReleaseSlot {
            execution_id: e1.clone(),
        }],
    );
    // Deny the Execution's write grant: the drain's `host_write` gate
    // keys the latest Execution, so the pending intent below can never
    // be attempted — no effect exists to settle behind.
    store
        .transact(|tx| {
            let mut e = tx.execution(&e1)?.unwrap();
            let expected_state = e.state.clone();
            e.allowed_effects.host_write = false;
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state,
            })
        })
        .unwrap();
    apply_effects(
        &store,
        &[Effect::InsertHostActionIntent {
            intent: HostActionIntent {
                action_id: "act-never-attemptable".into(),
                work_id: work_id.clone(),
                host: host(),
                repository: repo(),
                role: ActorRole::Publication,
                actor: publisher(),
                action: HostAction::PushRef {
                    branch: format!("work/{}", work_id.0),
                    produced: rev("artifact-digest"),
                    expected_prior: None,
                },
                payload_digest: "test".into(),
                status: HostActionStatus::Pending,
                authenticated_actor: None,
                effects: vec![],
                created_seq: 0,
            },
        }],
    );

    let resume = req(
        "rbd2",
        CommandBody::Resume {
            override_invariant: None,
            rationale: None,
            note: None,
            work_id: work_id.clone(),
            expected_work_version: 1,
            execution_id: e1.clone(),
        },
    );
    let d = handle_command(&store, &config, &resume, NOW).unwrap();
    assert!(
        matches!(d, CommandDecision::Accepted { .. }),
        "an unattemptable write must not defer terminal settlement: {d:?}"
    );
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Failed);
    assert_eq!(
        e.terminal_code.as_deref(),
        Some("invocation_budget_exhausted")
    );
    assert!(
        !store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .any(|d| d.execution_id == e1 && d.reason == "outbox_reconciliation"),
        "no outbox-reconciliation deferral for an unattemptable intent"
    );
    // The intent record itself is untouched by a verdict — but the
    // terminal commit retires it: a dead Execution owns no live write,
    // and a `pending` row left behind would fire under whatever
    // Execution identity a later drain finds (#576).
    let status = store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .find(|i| i.action_id == "act-never-attemptable")
                .map(|i| i.status))
        })
        .unwrap();
    assert_eq!(
        status,
        Some(HostActionStatus::Retired {
            reason: "execution_terminal".into()
        })
    );
}

/// Regression (#576): a cancel commits the Execution's terminal record
/// *and* retires the Work's `pending` host intents in the same commit.
/// An unattempted write survives nothing once its owning Execution is
/// dead — a `pending` row left behind fires under whatever Execution
/// identity the next drain finds. An `unknown` intent is never
/// retired: an effect that may have landed stays reconcilable
/// (lifecycle.md rule 6).
#[test]
fn cancel_retires_pending_host_intents() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("cx1"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    force_state(&store, &e1, ExecutionState::Paused);
    for (action_id, status) in [
        ("act-pending-owner", HostActionStatus::Pending),
        (
            "act-unknown-owner",
            HostActionStatus::Unknown {
                reason: "transport lost".into(),
            },
        ),
    ] {
        apply_effects(
            &store,
            &[Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: action_id.into(),
                    work_id: work_id.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: publisher(),
                    action: HostAction::PushRef {
                        branch: format!("work/{}", work_id.0),
                        produced: rev("artifact-digest"),
                        expected_prior: None,
                    },
                    payload_digest: "test".into(),
                    status,
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq: 0,
                },
            }],
        );
    }

    let cancel = req(
        "cx2",
        CommandBody::Cancel {
            work_id: work_id.clone(),
            expected_work_version: 1,
            execution_id: Some(e1.clone()),
        },
    );
    let d = handle_command(&store, &config(), &cancel, NOW).unwrap();
    accepted(&d);
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Cancelled);
    let statuses = store.transact(|tx| tx.action_intents()).unwrap();
    let pending = statuses
        .iter()
        .find(|i| i.action_id == "act-pending-owner")
        .expect("the pending intent still exists");
    assert_eq!(
        pending.status,
        HostActionStatus::Retired {
            reason: "execution_terminal".into()
        },
        "the cancel's commit tombstones the unattempted write"
    );
    let unknown = statuses
        .iter()
        .find(|i| i.action_id == "act-unknown-owner")
        .expect("the unknown intent still exists");
    assert!(
        matches!(unknown.status, HostActionStatus::Unknown { .. }),
        "an in-flight effect stays reconcilable past the cancel"
    );
}

/// Regression (#576): the direct terminal commit is not the only dead
/// line — a cancel of a live Execution retires the unattempted write
/// at the *decision*, so the drain can never fire it during the
/// stopping window either.
#[test]
fn cancel_from_waiting_retires_pending_intents_at_the_decision() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("cw1"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    force_state(&store, &e1, ExecutionState::Waiting);
    apply_effects(
        &store,
        &[Effect::InsertHostActionIntent {
            intent: HostActionIntent {
                action_id: "act-waiting-owner".into(),
                work_id: work_id.clone(),
                host: host(),
                repository: repo(),
                role: ActorRole::Publication,
                actor: publisher(),
                action: HostAction::PushRef {
                    branch: format!("work/{}", work_id.0),
                    produced: rev("artifact-digest"),
                    expected_prior: None,
                },
                payload_digest: "test".into(),
                status: HostActionStatus::Pending,
                authenticated_actor: None,
                effects: vec![],
                created_seq: 0,
            },
        }],
    );

    let cancel = req(
        "cw2",
        CommandBody::Cancel {
            work_id: work_id.clone(),
            expected_work_version: 1,
            execution_id: Some(e1.clone()),
        },
    );
    let d = handle_command(&store, &config(), &cancel, NOW).unwrap();
    accepted(&d);
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Stopping,
        "a live Execution still settles through stopping"
    );
    let intent = store
        .transact(|tx| tx.action_intents())
        .unwrap()
        .into_iter()
        .find(|i| i.action_id == "act-waiting-owner")
        .expect("the intent still exists");
    assert_eq!(
        intent.status,
        HostActionStatus::Retired {
            reason: "execution_terminal".into()
        },
        "the cancel decision tombstones the write before the stop settles"
    );
}

/// Regression (#576): a successor Execution inherits nothing from a
/// dead lineage. A `pending` intent that outlived its owning Execution
/// — the durable state a pre-fix cancel left behind — retires at the
/// retry's commit, never fires under the new Execution's identity.
#[test]
fn a_successor_execution_inherits_no_dead_intents() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("sx1"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Failed);
    // A stranded durable row: minted under e1, still `pending` after
    // e1's terminal record committed.
    apply_effects(
        &store,
        &[Effect::InsertHostActionIntent {
            intent: HostActionIntent {
                action_id: "act-stranded".into(),
                work_id: work_id.clone(),
                host: host(),
                repository: repo(),
                role: ActorRole::Publication,
                actor: publisher(),
                action: HostAction::PushRef {
                    branch: format!("work/{}", work_id.0),
                    produced: rev("artifact-digest"),
                    expected_prior: None,
                },
                payload_digest: "test".into(),
                status: HostActionStatus::Pending,
                authenticated_actor: None,
                effects: vec![],
                created_seq: 0,
            },
        }],
    );

    let retry = req(
        "sx2",
        CommandBody::Retry {
            work_id: work_id.clone(),
            expected_work_version: 1,
            expected_execution_id: e1.clone(),
        },
    );
    let d = handle_command(&store, &config(), &retry, NOW).unwrap();
    accepted(&d);
    let intent = store
        .transact(|tx| tx.action_intents())
        .unwrap()
        .into_iter()
        .find(|i| i.action_id == "act-stranded")
        .expect("the stranded intent still exists");
    assert_eq!(
        intent.status,
        HostActionStatus::Retired {
            reason: "execution_terminal".into()
        },
        "the successor's commit retires the dead lineage's write"
    );
}

#[test]
fn review_admission_never_exceeds_max_review_rounds() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = budget_config(3, 1);
    let (_, e1) =
        accepted_with_execution(&handle_command(&store, &config, &submit("rv1"), NOW).unwrap());

    store
        .transact(|tx| {
            let admitted = workloop_core::work::admit_queued_role(
                tx,
                &config,
                &e1,
                InvocationRole::Review,
                NOW,
            )?;
            assert!(admitted.is_some(), "first review round is within budget");
            Ok(())
        })
        .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Ready);
    assert_eq!(
        e.invocations_used, 1,
        "a review admission consumes an invocation"
    );
    assert_eq!(e.review_rounds_used, 1, "and one review round");
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].role, InvocationRole::Review);
    assert_eq!(requests[0].request_id, format!("{}:inv:0", e1.0));
    assert_eq!(
        requests[0].payload["required_artifacts"],
        serde_json::json!([]),
        "the read-only review records an explicitly empty required set, \
         never the writer default that would seed an artifact handoff"
    );

    force_state(&store, &e1, ExecutionState::Queued);
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued_role(
                    tx,
                    &config,
                    &e1,
                    InvocationRole::Review,
                    NOW + 10,
                )?
                .is_none(),
                "the spent review bound must fail admission"
            );
            Ok(())
        })
        .unwrap();

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Failed);
    assert_eq!(e.terminal_code.as_deref(), Some("review_budget_exhausted"));
    assert_eq!(e.invocations_used, 1, "invocation budget still has room");
    assert_eq!(e.review_rounds_used, 1, "no round counted past the bound");
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(requests.len(), 1, "no second review request");
}

/// A Review admission is read-only like the invariant check: its
/// request payload carries an explicitly empty required-artifact set
/// so the recorded Invocation never waits on a workspace artifact the
/// role does not produce.
#[test]
fn review_admission_records_an_empty_required_artifact_set() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = budget_config(3, 1);
    let (_, e1) =
        accepted_with_execution(&handle_command(&store, &config, &submit("rart"), NOW).unwrap());

    store
        .transact(|tx| {
            let admitted = workloop_core::work::admit_queued_role(
                tx,
                &config,
                &e1,
                InvocationRole::Review,
                NOW,
            )?;
            assert!(admitted.is_some(), "first review round is within budget");
            Ok(())
        })
        .unwrap();

    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].role, InvocationRole::Review);
    assert_eq!(
        requests[0].payload.get("required_artifacts"),
        Some(&serde_json::json!([])),
        "the review request declares no required artifacts: {:?}",
        requests[0].payload
    );
}

/// The installation binds a dedicated reviewer App identity for the
/// review role.
fn config_with_reviewer() -> WorkloopConfig {
    let mut cfg = config();
    cfg.host.actors.push(RoleBinding {
        role: ActorRole::Review,
        actor: HostActorRef {
            host: host(),
            actor: HostActorId::trusted("s1-reviewer[bot]"),
        },
        credential_ref: CredentialRef::trusted("cred-review"),
    });
    cfg
}

/// S-5 (#149): the review lane binds the configured reviewer App
/// identity. Under a binding that names a review actor, only a review
/// reported under that actor seals a round — the generic automation
/// identity's review stays recorded as an observation but never becomes
/// authoritative review evidence, and the sealed round carries the App
/// slug, never `github-actions[bot]`.
#[test]
fn review_rounds_seal_only_for_the_bound_reviewer_actor() {
    let store = SqliteStore::in_memory(1).unwrap();
    let cfg = config_with_reviewer();
    let (w, _e) =
        accepted_with_execution(&handle_command(&store, &cfg, &submit("revbind"), NOW).unwrap());
    let emit_review = |source: &str| {
        workloop_core::work::handle_observation(
            &store,
            &cfg,
            &Observation {
                delivery: None,
                subject_work_id: Some(w.clone()),
                subject_execution_id: None,
                fact: ObservationFact::Review {
                    target: target("head-1"),
                    source: source.into(),
                    source_revision: None,
                    completeness: Completeness::Complete,
                    occurrences: vec![],
                },
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    };
    // The generic automation identity is not the configured reviewer:
    // its complete review is ingested but seals no round.
    emit_review("github-actions[bot]");
    assert!(
        store
            .transact(|tx| tx.rounds_for_work(&w))
            .unwrap()
            .is_empty(),
        "a foreign-source review never seals a round"
    );
    // The configured reviewer App's review seals, and the durable
    // round records that App slug as its source.
    emit_review("s1-reviewer[bot]");
    let rounds = store.transact(|tx| tx.rounds_for_work(&w)).unwrap();
    assert_eq!(rounds.len(), 1);
    assert_eq!(rounds[0].source, "s1-reviewer[bot]");
}

#[test]
fn judge_rejects_head_with_no_observation() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("jn1"), NOW).unwrap());

    let d = handle_command(
        &store,
        &config(),
        &req(
            "jn2",
            CommandBody::JudgeFindings {
                work_id: work_id.clone(),
                expected_work_version: 1,
                expected_head: rev("h1"),
                decisions: vec![],
            },
        ),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::SourceUnavailable);
    assert!(
        rejection_evidence(&d)
            .iter()
            .any(|e| e.contains(&work_id.0)),
        "evidence names the Work with no observed change"
    );
    let work = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .expect("work exists");
    assert_eq!(work.version, 1, "an unverifiable head bumps nothing");
    assert!(
        store
            .transact(|tx| tx.latest_judgment(&work_id))
            .unwrap()
            .is_none(),
        "no judgment row is written"
    );
}

#[test]
fn judge_rejects_arbitrary_head() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ja1"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);

    let d = handle_command(
        &store,
        &config(),
        &req(
            "ja2",
            CommandBody::JudgeFindings {
                work_id: work_id.clone(),
                expected_work_version: 1,
                expected_head: rev("h2"),
                decisions: vec![],
            },
        ),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::StaleHead);
    assert!(
        rejection_evidence(&d).iter().any(|e| e.contains("h1")),
        "evidence names the observed head"
    );
    let work = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .expect("work exists");
    assert_eq!(work.version, 1, "a stale-head judgment bumps nothing");
    assert!(
        store
            .transact(|tx| tx.latest_judgment(&work_id))
            .unwrap()
            .is_none(),
        "no judgment row is written"
    );
}

#[test]
fn judge_accepts_the_observed_head() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("jc1"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    seal_review(&store, &work_id, "h1", &["f1"]);

    let d = handle_command(
        &store,
        &config(),
        &judge_request(&store, "jc2", &work_id, 2, "h1", FindingChoice::Fix),
        NOW,
    )
    .unwrap();
    accepted(&d);
    let work = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .expect("work exists");
    assert_eq!(work.version, 3);
    let judgment = store
        .transact(|tx| tx.latest_judgment(&work_id))
        .unwrap()
        .expect("judgment recorded");
    let round = store
        .transact(|tx| tx.latest_round(&work_id))
        .unwrap()
        .expect("round recorded");
    assert_eq!(
        judgment.round_id, round.id,
        "the judgment binds the sealed round"
    );
    assert_eq!(
        round.target.head,
        rev("h1"),
        "the judgment's round carries the observed head"
    );
}

#[test]
fn release_rejects_head_changed_after_judgment() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("hc1"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    seal_review(&store, &work_id, "h1", &["f1"]);
    accepted(
        &handle_command(
            &store,
            &config(),
            &judge_request(&store, "hc2", &work_id, 2, "h1", FindingChoice::Fix),
            NOW,
        )
        .unwrap(),
    );
    // The change head moves after the judgment was accepted.
    seed_head(&store, &work_id, "h2", NOW + 10);
    force_state(&store, &e1, ExecutionState::Paused);

    let d = handle_command(
        &store,
        &config(),
        &release_request("hc3", &work_id, 3, "h1"),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::StaleHead);
    assert!(
        rejection_evidence(&d).iter().any(|e| e.contains("h2")),
        "evidence names the head that moved"
    );
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Paused,
        "a stale-head release never requeues"
    );
    let work = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .expect("work exists");
    assert_eq!(work.version, 3, "no version bump for the rejection");
}

#[test]
fn stale_head_observation_cannot_move_head_backward() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("sb1"), NOW).unwrap());
    // A delayed delivery for the older head arrives after the newer one.
    seed_change(&store, &work_id, "h2", NOW + 10);
    seed_head(&store, &work_id, "h1", NOW + 5);
    seal_review(&store, &work_id, "h2", &["f1"]);

    let d = handle_command(
        &store,
        &config(),
        &judge_request(&store, "sb2", &work_id, 2, "h2", FindingChoice::Fix),
        NOW + 10,
    )
    .unwrap();
    accepted(&d); // the newest observed head judges fine

    let d = handle_command(
        &store,
        &config(),
        &req(
            "sb3",
            CommandBody::JudgeFindings {
                work_id: work_id.clone(),
                expected_work_version: 3,
                expected_head: rev("h1"),
                decisions: vec![],
            },
        ),
        NOW + 15,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::StaleHead);
    assert!(
        rejection_evidence(&d).iter().any(|e| e.contains("h2")),
        "the delayed h1 observation never becomes the current head"
    );
}

#[test]
fn admission_rolls_back_on_request_persistence_failure() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("pf1"), NOW).unwrap());
    // Occupy the request ID admission will derive from invocations_used = 0.
    apply_effects(
        &store,
        &[Effect::InsertRequest {
            request: InvocationRequest {
                resume_note: None,
                placement: None,
                request_id: format!("{}:inv:0", e1.0),
                work_id: work_id.clone(),
                execution_id: e1.clone(),
                role: InvocationRole::Coding,
                spec_revision: 1,
                payload: serde_json::json!({}),
                adapter_binding: None,
            },
        }],
    );

    let result = store.transact(|tx| {
        workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?;
        Ok(())
    });
    assert!(
        result.is_err(),
        "a conflicting request ID aborts the admission transaction"
    );

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Queued, "nothing committed");
    assert_eq!(
        e.invocations_used, 0,
        "no counter committed without the request"
    );
    let (slots, reservations, requests) = store
        .transact(|tx| {
            Ok((
                tx.slot_holders()?.len(),
                tx.reservations()?.len(),
                tx.pending_requests()?,
            ))
        })
        .unwrap();
    assert_eq!(slots, 0, "no slot claim committed");
    assert_eq!(reservations, 0, "no reservation committed");
    assert_eq!(requests.len(), 1, "only the pre-inserted row remains");
    assert_eq!(requests[0].request_id, format!("{}:inv:0", e1.0));
}

// ---- Converge round 1: terminal cancel releases retained reservations ----

/// A resumed Execution re-enters `queued` still holding its workspace and
/// branch rows (lifecycle: reservations are held while nonterminal and
/// released in the terminal commit). Cancelling it from `queued` must
/// release them in the same commit, or the keys strand under a cancelled
/// owner for the lifetime of the store.
#[test]
fn cancel_resumed_queued_execution_releases_retained_reservations() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("cr1"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some(),
                "admission reserves workspace + branch"
            );
            Ok(())
        })
        .unwrap();
    // Pause per the lifecycle contract: release the slot, keep reservations.
    force_state(&store, &e1, ExecutionState::Paused);
    apply_effects(
        &store,
        &[Effect::ReleaseSlot {
            execution_id: e1.clone(),
        }],
    );
    accepted(
        &handle_command(
            &store,
            &config(),
            &req(
                "cr2",
                CommandBody::Resume {
                    override_invariant: None,
                    rationale: None,
                    note: None,
                    work_id: work_id.clone(),
                    expected_work_version: 1,
                    execution_id: e1.clone(),
                },
            ),
            NOW,
        )
        .unwrap(),
    );
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Queued);
    assert_eq!(
        store.transact(|tx| tx.reservations()).unwrap().len(),
        2,
        "the resumed Execution still holds workspace + branch"
    );

    accepted(
        &handle_command(
            &store,
            &config(),
            &req(
                "cr3",
                CommandBody::Cancel {
                    work_id,
                    expected_work_version: 2,
                    execution_id: None,
                },
            ),
            NOW,
        )
        .unwrap(),
    );
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Cancelled);
    assert!(
        store.transact(|tx| tx.reservations()).unwrap().is_empty(),
        "the terminal cancel releases the retained write-resource reservations"
    );
}

/// Cancelling a never-admitted `queued` Execution emits a holder-scoped
/// release for reservations it does not hold; an external claim on the same
/// branch key must survive untouched.
#[test]
fn cancel_from_queued_leaves_foreign_claims_alone() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("cr4"), NOW).unwrap());
    let work_branch = WriteResource::Branch {
        repository: repo(),
        branch: format!("work/{}", work_id.0),
    };
    let mut claim = req(
        "cr5",
        CommandBody::ClaimResources {
            resources: vec![work_branch],
            ttl_seconds: 600,
        },
    );
    claim.actor.external_id = "outsider".into();
    accepted(&handle_command(&store, &config(), &claim, NOW).unwrap());
    assert_eq!(
        store.transact(|tx| tx.reservations()).unwrap().len(),
        1,
        "the external claim holds the work branch while the Execution is queued"
    );

    accepted(
        &handle_command(
            &store,
            &config(),
            &req(
                "cr6",
                CommandBody::Cancel {
                    work_id,
                    expected_work_version: 1,
                    execution_id: None,
                },
            ),
            NOW,
        )
        .unwrap(),
    );
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Cancelled);
    let reservations = store.transact(|tx| tx.reservations()).unwrap();
    assert_eq!(reservations.len(), 1, "the foreign claim is not deleted");
    assert!(
        reservations[0].holder.eq(&ReservationHolder::External {
            actor_id: "outsider".into()
        }),
        "the surviving row is still the external claim"
    );
}

// ---- Converge round 1: admission rechecks the judgment's head ----

/// `release_judgment` requeues E1 under the target it verified, but the
/// target can move while E1 waits in the queue. Dispatch admission must
/// recheck the recorded judgment against the currently derived target
/// before saving the Invocation request: a judgment on the old round
/// cannot authorize a worker on the new target, and the moved-target
/// state pauses for a fresh judgment without reserving capacity or
/// emitting a request.
#[test]
fn admission_refuses_to_honor_a_judgment_for_a_moved_head() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ah1"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    seal_review(&store, &work_id, "h1", &["f1"]);

    // Human-gate cycle: pause, judge on h1, release — E1 requeues under the
    // judgment bound to the h1 round.
    force_state(&store, &e1, ExecutionState::Paused);
    accepted(
        &handle_command(
            &store,
            &config(),
            &judge_request(&store, "ah2", &work_id, 2, "h1", FindingChoice::Fix),
            NOW,
        )
        .unwrap(),
    );
    accepted(
        &handle_command(
            &store,
            &config(),
            &release_request("ah3", &work_id, 3, "h1"),
            NOW,
        )
        .unwrap(),
    );
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Queued);

    // The change head moves while E1 waits in the queue.
    seed_head(&store, &work_id, "h2", NOW + 10);

    // Dispatch must not authorize a worker on the stale h1 judgment.
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 20)?.is_none(),
                "a judgment for the old target cannot authorize admission"
            );
            Ok(())
        })
        .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "a moved target re-pauses for a fresh judgment"
    );
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue],
        "no unjudged findings stand on h2 — the stale seal resolves without an operator command"
    );
    assert_eq!(
        e.next_role,
        Some(InvocationRole::Review),
        "the recorded continuation seals a fresh round on the moved head"
    );
    let (slots, requests) = store
        .transact(|tx| Ok((tx.slot_holders()?.len(), tx.pending_requests()?.len())))
        .unwrap();
    assert_eq!(slots, 0, "the stale-target pause reserves no capacity");
    assert_eq!(requests, 0, "no Invocation request is saved");

    // A fresh sealed round and judgment on h2 releases the gate; admission
    // then proceeds.
    seal_review(&store, &work_id, "h2", &["f2"]);
    accepted(
        &handle_command(
            &store,
            &config(),
            &judge_request(&store, "ah4", &work_id, 5, "h2", FindingChoice::Fix),
            NOW + 30,
        )
        .unwrap(),
    );
    accepted(
        &handle_command(
            &store,
            &config(),
            &release_request("ah5", &work_id, 6, "h2"),
            NOW + 30,
        )
        .unwrap(),
    );
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 40)?.is_some(),
                "the current-target judgment admits"
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Ready);
    assert_eq!(
        store.transact(|tx| tx.pending_requests()).unwrap().len(),
        1,
        "exactly one request is saved after the fresh judgment"
    );
}

// ---- Mechanical stale-seal auto-resolution (#784) ----

/// Seed the judged-fix-moved-head setup shared by the #784 tests: a
/// judgment with a `fix` disposition released on h1, then the produced
/// head observed as h2 while the Execution waits queued — the exact
/// stale seal w-148/e-2178 hit.
fn seed_stale_seal(store: &SqliteStore, key: &str) -> (WorkId, ExecutionId) {
    let (work_id, e1) =
        accepted_with_execution(&handle_command(store, &config(), &submit(key), NOW).unwrap());
    seed_change(store, &work_id, "h1", NOW);
    seal_review(store, &work_id, "h1", &["f1"]);
    force_state(store, &e1, ExecutionState::Paused);
    accepted(
        &handle_command(
            store,
            &config(),
            &judge_request(
                store,
                &format!("{key}-j"),
                &work_id,
                2,
                "h1",
                FindingChoice::Fix,
            ),
            NOW,
        )
        .unwrap(),
    );
    accepted(
        &handle_command(
            store,
            &config(),
            &release_request(&format!("{key}-r"), &work_id, 3, "h1"),
            NOW,
        )
        .unwrap(),
    );
    assert_eq!(read_execution(store, &e1).state, ExecutionState::Queued);
    seed_head(store, &work_id, "h2", NOW + 10);
    (work_id, e1)
}

/// #784: a stale seal with no unjudged findings on the moved head is
/// mechanical, not a judgment call — the pause records an automatic
/// requeue with a `Review` continuation, the scheduled intent fires
/// without any operator command, and the resolved mint seals the round
/// the next judgment binds. Findings on that fresh round still pause
/// for a human disposition.
#[test]
fn a_stale_seal_pause_auto_resolves_into_a_fresh_review_round() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = seed_stale_seal(&store, "ar1");

    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 20)?.is_none(),
                "the writer mint holds for the uncovered moved head"
            );
            Ok(())
        })
        .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue],
        "a mechanical stale seal authorizes its own continuation"
    );
    assert_eq!(e.next_role, Some(InvocationRole::Review));
    // The resolution is recorded as an attributed automatic event —
    // which act (the admission gate's stale-seal resolution), against
    // which head, on whose authority.
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    let recorded = decisions
        .iter()
        .find(|d| d.classification == "target_moved_after_judgment")
        .expect("the pause records its recovery decision");
    assert_eq!(
        recorded.prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue]
    );
    assert!(
        recorded.detail.contains("h2") && recorded.detail.contains("automatic requeue"),
        "the record names the moved head and the automatic authority: {}",
        recorded.detail
    );

    // No operator command: the scheduled requeue intent fires, and the
    // resolved Review mints the round for the moved head.
    fire_due_recovery(&store, NOW + 30);
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Queued);
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 40)?.is_some(),
                "the resolved Review admits"
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Ready);
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.role == InvocationRole::Review),
        "the re-review request is minted without an operator command"
    );

    // The fresh round's findings still pause for a human disposition —
    // auto-resolution never decides a finding.
    force_state(&store, &e1, ExecutionState::Waiting);
    seal_review(&store, &work_id, "h2", &["f2"]);
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision],
        "undispositioned occurrences on the new round hold for judge-findings"
    );
}

/// #784: a complete sealed round already covering the moved head with
/// no undispositioned occurrences resolves the stale seal on the spot —
/// the writer admits without an operator command, and the ledger
/// records the attributed automatic event exactly once.
#[test]
fn a_complete_round_covering_the_moved_head_releases_the_stale_seal() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = seed_stale_seal(&store, "ar2");
    seal_review(&store, &work_id, "h2", &[]);

    let covering = store
        .transact(|tx| workloop_core::work::latest_round_for_target(tx, &work_id, &target("h2")))
        .unwrap()
        .expect("the clean h2 round sealed");
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 20)?.is_some(),
                "the clean covering round resolves the seal — the writer admits"
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Ready);

    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    let recorded: Vec<_> = decisions
        .iter()
        .filter(|d| d.classification == "stale_seal_auto_resolved")
        .collect();
    assert_eq!(recorded.len(), 1, "one attributed automatic resolution");
    assert!(
        recorded[0].detail.contains("h2")
            && recorded[0].detail.contains(&covering.id)
            && recorded[0].detail.contains("lane's authority"),
        "the record names head, covering round, and authority: {}",
        recorded[0].detail
    );

    // A repeated admission under the same staleness re-resolves
    // silently — the ledger does not append a duplicate event.
    force_state(&store, &e1, ExecutionState::Queued);
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 30)?.is_some());
            Ok(())
        })
        .unwrap();
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    assert_eq!(
        decisions
            .iter()
            .filter(|d| d.classification == "stale_seal_auto_resolved")
            .count(),
        1,
        "the resolution dedupes on (execution, judgment, covering round)"
    );
}

/// #784: a manual `resume` issued ahead of the automatic resolution
/// stays valid — it fires the authorized continuation early — and the
/// scheduled intent then retires instead of double-resolving the pause.
#[test]
fn a_manual_resume_ahead_of_the_automatic_resolution_is_idempotent() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = seed_stale_seal(&store, "ar3");

    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 20)?.is_none());
            Ok(())
        })
        .unwrap();
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Paused);

    // The operator's resume lands first: the automatic requeue is
    // already authorized, so the Command is eligible.
    accepted(
        &handle_command(
            &store,
            &config(),
            &req(
                "ar3-resume",
                CommandBody::Resume {
                    override_invariant: None,
                    rationale: None,
                    note: None,
                    work_id: work_id.clone(),
                    expected_work_version: 4,
                    execution_id: e1.clone(),
                },
            ),
            NOW + 30,
        )
        .unwrap(),
    );
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Queued);
    assert_eq!(e.next_role, Some(InvocationRole::Review));

    // The scheduled intent observes the resolved pause and retires —
    // it does not requeue a second time.
    fire_due_recovery(&store, NOW + 40);
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Queued,
        "the retired intent does not re-fire the resolved pause"
    );
    let intents = store.transact(|tx| tx.recovery_intents()).unwrap();
    assert!(
        intents.iter().all(|i| {
            !(i.execution_id.as_ref() == Some(&e1)
                && i.kind == "requeue"
                && i.state == RecoveryIntentState::Pending)
        }),
        "no requeue intent stays pending past the manual resolution: {intents:?}"
    );
}

/// #784: undispositioned occurrences on the moved head's covering round
/// are a real judgment pause, never an automatic resolution — the
/// writer gate keeps the operator hold.
#[test]
fn undispositioned_findings_on_the_moved_head_keep_the_operator_hold() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = seed_stale_seal(&store, "ar4");
    // A complete round seals on h2 with occurrences and no judgment —
    // the level-triggered findings gate may already have parked the
    // Execution; force the queued mint to exercise the writer gate.
    seal_review(&store, &work_id, "h2", &["f2"]);
    force_state(&store, &e1, ExecutionState::Queued);

    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 20)?.is_none());
            Ok(())
        })
        .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision],
        "unjudged occurrences on the current target keep the human hold"
    );
    assert!(
        e.pause_reason
            .as_deref()
            .is_some_and(|r| r.contains("sealed target")),
        "the stale-seal pause reason is recorded: {:?}",
        e.pause_reason
    );

    // The scheduled requeue intent holds on the operator prerequisite —
    // firing changes nothing.
    fire_due_recovery(&store, NOW + 30);
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Paused,
        "the operator hold never resolves automatically"
    );
}

/// A 40-hex commit object spelling — the adopt binding pins exact
/// objects, so bound heads/bases are hex-shaped. `tag` is a hex digit;
/// distinct tags give distinct objects.
fn hex40(tag: char) -> String {
    tag.to_string().repeat(40)
}

/// An `adopt` command over `change_id`: the binding carries the
/// durable change id and exact 40-hex head/base, like the CLI mints
/// after its boundary resolution. The adopted Work owes no open
/// receipt — its recorded binding is the diff-target authority
/// (review-arming.md §4.1, D2). One live adoption per change: tests
/// adopting twice must name distinct change ids.
fn adopt(key: &str, head: char, change_id: &str) -> CommandRequest {
    req(
        key,
        CommandBody::Adopt {
            intent: "converge the existing change".into(),
            sources: vec![],
            constraints: vec![],
            verification_argv: vec![],
            verification_writable_paths: vec![],
            invariant_set: None,
            binding: Box::new(AdoptBinding {
                change: ChangeRequestRef {
                    repository: repo(),
                    change_request: ChangeRequestId::trusted(change_id),
                    display_number: None,
                },
                source_branch: "feat-adopted".into(),
                target_branch: "main".into(),
                head: rev(&hex40(head)),
                base: rev(&hex40('b')),
            }),
        },
    )
}

/// #573/G19: the judgment gate binds writers only. A judgment recorded
/// for a superseded target keeps refusing writer admissions — but the
/// armed Review is read-only evidence collection: it must still admit,
/// because the round it produces is the only evidence a fresh judgment
/// can bind. Gating it deadlocked the lane on the stale judgment with
/// no in-band escape.
#[test]
fn an_armed_review_admission_survives_a_judgment_for_a_moved_head() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("rg1"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    seal_review(&store, &work_id, "h1", &["f1"]);
    force_state(&store, &e1, ExecutionState::Paused);
    accepted(
        &handle_command(
            &store,
            &config(),
            &judge_request(&store, "rg2", &work_id, 2, "h1", FindingChoice::Fix),
            NOW,
        )
        .unwrap(),
    );
    accepted(
        &handle_command(
            &store,
            &config(),
            &release_request("rg3", &work_id, 3, "h1"),
            NOW,
        )
        .unwrap(),
    );
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Queued);

    // The judged fix republished: the head moved while E1 queued.
    seed_head(&store, &work_id, "h2", NOW + 10);

    // A writer is still refused — the stale judgment authorizes nothing.
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 20)?.is_none(),
                "a judgment for the old target cannot authorize a writer"
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Paused);

    // The review arm's paused-vehicle path records the read-only role
    // durably; the requeued Execution must admit it under the stale
    // judgment — gating it starves the only escape route.
    let mut seeded = read_execution(&store, &e1);
    seeded.state = ExecutionState::Queued;
    seeded.next_role = Some(InvocationRole::Review);
    apply_effects(
        &store,
        &[Effect::UpdateExecution {
            execution: seeded,
            expected_state: ExecutionState::Paused,
        }],
    );
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 30)?.is_some(),
                "the read-only Review admits under a stale-target judgment"
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Ready);
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.role == InvocationRole::Review),
        "the review request is minted"
    );

    // The admitted review produces the round for the moved head; with
    // no judgment recorded on it, the lane pauses for disposition and
    // the ordinary judge → release cycle frees it under the fix role.
    force_state(&store, &e1, ExecutionState::Waiting);
    seal_review(&store, &work_id, "h2", &["f2"]);
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Paused,
        "the fresh undecided round pauses for judgment"
    );
    accepted(
        &handle_command(
            &store,
            &config(),
            &judge_request(&store, "rg4", &work_id, 5, "h2", FindingChoice::Fix),
            NOW + 40,
        )
        .unwrap(),
    );
    accepted(
        &handle_command(
            &store,
            &config(),
            &release_request("rg5", &work_id, 6, "h2"),
            NOW + 40,
        )
        .unwrap(),
    );
    let e = read_execution(&store, &e1);
    assert_eq!(e.next_role, Some(InvocationRole::Fix));
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 50)?.is_some(),
                "the current-target judgment admits the fix"
            );
            Ok(())
        })
        .unwrap();
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(requests.last().unwrap().role, InvocationRole::Fix);
}

/// The current sealed round's latest judgment, used to set the
/// `expected_work_version` of the command that follows it without
/// hardcoding the version counter.
fn work_version(store: &SqliteStore, work_id: &WorkId) -> WorkVersion {
    store
        .transact(|tx| Ok(tx.work(work_id)?.expect("work exists").version))
        .unwrap()
}

/// r5-D1: an all-dismiss judgment must NOT relaunch a writer. Releasing
/// the human gate requeues the Execution, but admission routes it to the
/// settle lane — `waiting`, no request minted — and the sweep confirms
/// `succeeded` on the same reviewed head the publish receipt recorded.
#[test]
fn all_dismiss_judgment_release_settles_on_the_reviewed_head() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ad1"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    // The producing writer that delivered h1 with its declared artifact
    // proven, plus the invariant lane's own completed check Invocation.
    let mut writer = recorded_invocation(&e1, "ad1-coding");
    writer.state = InvocationState::Done;
    writer.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }];
    let mut check = recorded_invocation(&e1, "ad1-check");
    check.role = InvocationRole::InvariantCheck;
    check.state = InvocationState::Done;
    check.request_id = format!("{}:inv:1", e1.0);
    let producing = writer.clone();
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation { invocation: writer },
            Effect::InsertInvocation { invocation: check },
            Effect::InsertObservation {
                observation: check_exit_observation(&e1, "ad1-check"),
            },
            Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: None,
                    subject_execution_id: Some(e1.clone()),
                    fact: ObservationFact::Artifact {
                        invocation_id: InvocationId("ad1-coding".into()),
                        required_artifact: "artifact.json".into(),
                        state: ArtifactFact::Present {
                            digest: "artifact-digest".into(),
                        },
                    },
                    observed_unix_seconds: NOW,
                },
            },
            // The applied push whose receipt recorded h1 as the
            // published head — the durable record `succeeded` binds.
            Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-ad1-push".into(),
                    work_id: work_id.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: publisher(),
                    action: HostAction::PushRef {
                        branch: format!("work/{}", work_id.0),
                        produced: rev("h1"),
                        expected_prior: None,
                    },
                    payload_digest: "test".into(),
                    status: HostActionStatus::Applied,
                    authenticated_actor: Some(publisher()),
                    effects: vec![NormalizedEffectFact::RefPublished {
                        repository: repo(),
                        branch: format!("work/{}", work_id.0),
                        produced: rev("h1"),
                        observed: rev("h1"),
                        relation: RefRelation::Equal,
                    }],
                    created_seq: 0,
                },
            },
        ],
    );
    durable_handoff(&store, &work_id, &e1, &producing);
    emit_work_fact(
        &store,
        &work_id,
        ObservationFact::Check {
            change: change(),
            head: rev("h1"),
            check_id: "ci".into(),
            producer: publisher(),
            conclusion: CheckConclusion::Success,
        },
    );
    emit_work_fact(&store, &work_id, positive_assessment("h1"));

    // The findings round seals over h1 and pauses for human disposition.
    force_state(&store, &e1, ExecutionState::Waiting);
    seal_review(&store, &work_id, "h1", &["f1"]);
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Paused);

    // All-dismiss judgment, then release — E1 requeues under it.
    let v = work_version(&store, &work_id);
    accepted(
        &handle_command(
            &store,
            &config(),
            &judge_request(&store, "ad2", &work_id, v, "h1", FindingChoice::Dismiss),
            NOW,
        )
        .unwrap(),
    );
    accepted(
        &handle_command(
            &store,
            &config(),
            &release_request("ad3", &work_id, v + 1, "h1"),
            NOW,
        )
        .unwrap(),
    );
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Queued);

    // Admission mints NO writer: the terminal judgment routes the
    // Execution to the settle lane.
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 10)?.is_none(),
                "an all-dismiss judgment authorizes no writer"
            );
            Ok(())
        })
        .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Waiting);
    assert_eq!(e.next_role, None);
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "no Coding/Fix request is minted"
    );

    // The settle lane confirms the reviewed head — the same head the
    // publish receipt delivered — and records `succeeded`.
    let report = sweep(&store, &config(), NOW + 20).unwrap();
    assert_eq!(report.completed, 1, "{report:?}");
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Succeeded);
    let outcome = e.outcome.expect("completion records an outcome");
    assert!(
        outcome.detail.as_deref().is_some_and(|d| d.contains("h1")),
        "the verified head is the reviewed, published head: {:?}",
        outcome.detail
    );
    assert!(
        store
            .transact(|tx| tx.invocations_for_execution(&e1))
            .unwrap()
            .iter()
            .all(|i| !i.state.is_unresolved_writer()),
        "no writer was launched past the judgment"
    );
}

/// The inverse half of the same gate (#577): the terminal judgment
/// suppresses a re-cover, but it never forgives an owed produce — a
/// writer whose durable produce record settled `invalid:nothing_produced`
/// delivered no revision at all, so admission still mints the
/// producing role.
#[test]
fn all_dismiss_judgment_release_still_admits_an_owed_empty_produce() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("oe1"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    let mut writer = recorded_invocation(&e1, "oe1-coding");
    writer.state = InvocationState::Done;
    writer.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }];
    let mut check = recorded_invocation(&e1, "oe1-check");
    check.role = InvocationRole::InvariantCheck;
    check.state = InvocationState::Done;
    check.request_id = format!("{}:inv:1", e1.0);
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation { invocation: writer },
            Effect::InsertInvocation { invocation: check },
            Effect::InsertObservation {
                observation: check_exit_observation(&e1, "oe1-check"),
            },
            // The terminal produce verdict: the writer exited cleanly
            // having produced no revision (#577).
            Effect::UpsertHandoff {
                handoff: ArtifactHandoff {
                    artifact_id: "oe1-coding/artifact.json".into(),
                    invocation_id: InvocationId("oe1-coding".into()),
                    request_id: format!("{}:inv:0", e1.0),
                    work_id: work_id.clone(),
                    execution_id: e1.clone(),
                    base: "base-sha".into(),
                    produced: None,
                    manifest_digest: None,
                    state: HandoffState::Invalid,
                    invalid_reason: Some("nothing_produced".into()),
                    attempt: 0,
                    verification_placement: None,
                    recorded_seq: 0,
                },
                expected_seq: 0,
            },
        ],
    );

    force_state(&store, &e1, ExecutionState::Waiting);
    seal_review(&store, &work_id, "h1", &["f1"]);
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Paused);

    let v = work_version(&store, &work_id);
    accepted(
        &handle_command(
            &store,
            &config(),
            &judge_request(&store, "oe2", &work_id, v, "h1", FindingChoice::Dismiss),
            NOW,
        )
        .unwrap(),
    );
    accepted(
        &handle_command(
            &store,
            &config(),
            &release_request("oe3", &work_id, v + 1, "h1"),
            NOW,
        )
        .unwrap(),
    );
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Queued);

    // The owed produce is not suppressed: admission mints the writer.
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 10)?.is_some(),
                "a terminally empty produce is still owed past the judgment"
            );
            Ok(())
        })
        .unwrap();
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].role, InvocationRole::Coding);
}

/// The suppression gate requires a `complete` judged round: a partial
/// round still owes a covering pass, so an all-dismiss judgment over it
/// authorizes the re-cover — admission must mint, never park the
/// Execution in the settle lane waiting for a discharge that cannot
/// arrive.
#[test]
fn all_dismiss_judgment_still_mints_when_the_judged_round_is_incomplete() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("pi1"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    let mut writer = recorded_invocation(&e1, "pi1-coding");
    writer.state = InvocationState::Done;
    apply_effects(&store, &[Effect::InsertInvocation { invocation: writer }]);

    // A `partial:` round over the current target — the read never
    // covered the whole source — judged all-dismiss. Sealed directly:
    // the `Review` observation path only seals `complete` rounds.
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertReviewRound {
                round: ReviewRound {
                    id: "round-pi1".into(),
                    work_id: work_id.clone(),
                    target: target("h1"),
                    source: "reviewer".into(),
                    source_revision: None,
                    completeness: "partial:bounded".into(),
                    set_digest: "digest-pi1".into(),
                    generation: 1,
                    seq,
                },
                occurrences: vec![FindingOccurrence {
                    id: "round-pi1-occ-0".into(),
                    round_id: "round-pi1".into(),
                    source_key: "f1".into(),
                    content_digest: None,
                    severity: None,
                    position: None,
                    thread_id: None,
                    summary: None,
                    disposition: None,
                }],
            })?;
            tx.apply(&Effect::InsertRoundJudgment {
                judgment: RoundJudgment {
                    id: "judgment-pi1".into(),
                    work_id: work_id.clone(),
                    round_id: "round-pi1".into(),
                    set_digest: "digest-pi1".into(),
                    decisions: vec![FindingDecision {
                        occurrence_id: "round-pi1-occ-0".into(),
                        choice: FindingChoice::Dismiss,
                        rationale: Some("accepted".into()),
                    }],
                    actor_id: "operator".into(),
                    seq,
                },
            })
        })
        .unwrap();

    // Queued under the terminal judgment — but the judged round is
    // partial, so suppression does not fire and the writer mints.
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Queued);
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 10)?.is_some(),
                "a partial judged round still owes a covering pass"
            );
            Ok(())
        })
        .unwrap();
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].role, InvocationRole::Coding);
}

/// A retry/recovery successor is not the judgment's requeue: it is a
/// fresh Execution whose produce scan is empty because its writer has
/// not run yet. Under a complete all-dismiss judgment on the Work,
/// suppressing its mint would park the successor in `waiting` — the
/// settle lane requires a Done writer on the SAME Execution
/// (`assess_completion`), which can never arrive — so admission must
/// mint the producing role.
#[test]
fn all_dismiss_judgment_still_admits_a_retry_successors_owed_produce() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("rt1"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    // E1 produced h1, was reviewed, and was judged all-dismiss; it then
    // failed past the judgment (e.g. the settle lane's evidence never
    // arrived inside the runtime bound).
    let mut writer = recorded_invocation(&e1, "rt1-coding");
    writer.state = InvocationState::Done;
    apply_effects(&store, &[Effect::InsertInvocation { invocation: writer }]);
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertReviewRound {
                round: ReviewRound {
                    id: "round-rt1".into(),
                    work_id: work_id.clone(),
                    target: target("h1"),
                    source: "reviewer".into(),
                    source_revision: None,
                    completeness: "complete".into(),
                    set_digest: "digest-rt1".into(),
                    generation: 1,
                    seq,
                },
                occurrences: vec![FindingOccurrence {
                    id: "round-rt1-occ-0".into(),
                    round_id: "round-rt1".into(),
                    source_key: "f1".into(),
                    content_digest: None,
                    severity: None,
                    position: None,
                    thread_id: None,
                    summary: None,
                    disposition: None,
                }],
            })?;
            tx.apply(&Effect::InsertRoundJudgment {
                judgment: RoundJudgment {
                    id: "judgment-rt1".into(),
                    work_id: work_id.clone(),
                    round_id: "round-rt1".into(),
                    set_digest: "digest-rt1".into(),
                    decisions: vec![FindingDecision {
                        occurrence_id: "round-rt1-occ-0".into(),
                        choice: FindingChoice::Dismiss,
                        rationale: Some("accepted".into()),
                    }],
                    actor_id: "operator".into(),
                    seq,
                },
            })
        })
        .unwrap();
    force_state(&store, &e1, ExecutionState::Failed);

    // The operator retries: E2 is a fresh Queued Execution owning no
    // invocations at all.
    let v = work_version(&store, &work_id);
    let d = handle_command(
        &store,
        &config(),
        &req(
            "rt2",
            CommandBody::Retry {
                work_id: work_id.clone(),
                expected_work_version: v,
                expected_execution_id: e1.clone(),
            },
        ),
        NOW,
    )
    .unwrap();
    let (_, e2) = accepted_with_execution(&d);
    assert_eq!(read_execution(&store, &e2).state, ExecutionState::Queued);

    // Admission mints the writer — the successor's empty scan is an
    // owed produce, not a discharged one.
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e2, NOW + 10)?.is_some(),
                "a successor owes its own produce — the judgment discharged E1's, not E2's"
            );
            Ok(())
        })
        .unwrap();
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].role, InvocationRole::Coding);
}

/// r5-D1/r5-D3: an applied `push_ref` whose receipt delivered a head
/// past the verified target holds `succeeded` — the Execution waits for
/// the moved head's own verify+review evidence; it can never settle on
/// the stale reviewed target. Once the moved head's evidence lands,
/// completion confirms THAT head.
#[test]
fn settle_holds_when_the_published_head_moved_past_the_verified_target() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("mv1"), NOW).unwrap());
    seed_completion_evidence_minus_assessment(&store, &w, &e1, "mv1");
    // A re-run pushed h2: the receipt is applied and recorded BEFORE the
    // settle pass while the `ChangeHead` observation still lags —
    // `current_target` is still sha-1. The r5 window.
    apply_effects(
        &store,
        &[Effect::InsertHostActionIntent {
            intent: HostActionIntent {
                action_id: "act-mv1-push-h2".into(),
                work_id: w.clone(),
                host: host(),
                repository: repo(),
                role: ActorRole::Publication,
                actor: publisher(),
                action: HostAction::PushRef {
                    branch: format!("work/{}", w.0),
                    produced: rev("h2"),
                    expected_prior: None,
                },
                payload_digest: "test".into(),
                status: HostActionStatus::Applied,
                authenticated_actor: Some(publisher()),
                effects: vec![NormalizedEffectFact::RefPublished {
                    repository: repo(),
                    branch: format!("work/{}", w.0),
                    produced: rev("h2"),
                    observed: rev("h2"),
                    relation: RefRelation::Equal,
                }],
                created_seq: 1,
            },
        }],
    );
    // The last lane fact for the OLD target lands off-path — everything
    // sha-1 needs is now present, but the published head already moved.
    record_unassessed_observation(&store, &w, positive_assessment("sha-1"));

    let report = sweep(&store, &config(), NOW).unwrap();
    assert_eq!(
        report.completed, 0,
        "no settle while the published head is past the verified target: {report:?}"
    );
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Waiting,
        "the run waits for the moved head's own evidence"
    );

    // The head observation lands and re-binds the target; h2 still owes
    // its own check + review + assessment, so the run keeps waiting —
    // it cannot borrow h1's evidence.
    seed_head(&store, &w, "h2", NOW + 10);
    let report = sweep(&store, &config(), NOW + 20).unwrap();
    assert_eq!(report.completed, 0, "{report:?}");
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Waiting);

    // Once h2's own evidence lands, completion confirms THAT head —
    // published == verified == reviewed.
    emit_work_fact(
        &store,
        &w,
        ObservationFact::Check {
            change: change(),
            head: rev("h2"),
            check_id: "ci".into(),
            producer: publisher(),
            conclusion: CheckConclusion::Success,
        },
    );
    seal_review(&store, &w, "h2", &[]);
    emit_work_fact(&store, &w, positive_assessment("h2"));
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Succeeded);
    let outcome = e.outcome.expect("completion records an outcome");
    assert!(
        outcome.detail.as_deref().is_some_and(|d| d.contains("h2")),
        "the confirmed head is the published one: {:?}",
        outcome.detail
    );
}

/// `seal_review` over an explicit diff target — adopted bindings carry
/// a `ChangeRequestRef` rendered differently than `target()`'s fixture
/// default (`display_number: None`), and the judgment gate compares
/// targets exactly.
fn seal_review_for_target(
    store: &SqliteStore,
    config: &WorkloopConfig,
    work_id: &WorkId,
    target: &DiffTarget,
    source_keys: &[&str],
) {
    workloop_core::work::handle_observation(
        store,
        config,
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::Review {
                target: target.clone(),
                source: "reviewer".into(),
                source_revision: None,
                completeness: Completeness::Complete,
                occurrences: source_keys
                    .iter()
                    .map(|key| OccurrenceInput {
                        source_key: key.to_string(),
                        content_digest: None,
                        severity: None,
                        position: None,
                        thread_id: None,
                        summary: None,
                        disposition: None,
                    })
                    .collect(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}

/// The adopted (review-only) flavor of the same judgment: the release's
/// unarmed default is `Review` (`change_binding`), but the complete
/// judged round already discharges the review lane — re-covering the
/// same head seals a fresh round, re-pauses on a recurring finding set,
/// and burns `review_rounds_used` until the bound fails. The terminal
/// judgment routes the Execution to the settle lane instead.
#[test]
fn all_dismiss_judgment_release_settles_an_adopted_review_work() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = WorkloopConfig {
        lanes: LanePolicy {
            invariant_check: false,
            code_review: true,
        },
        ..config()
    };
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config, &adopt("adp1", 'c', "cr-1"), NOW).unwrap(),
    );
    // The binding-derived diff target: the adopted change's recorded
    // head; no target-revision observation exists.
    let adopted_target = DiffTarget {
        change: ChangeRequestRef {
            repository: repo(),
            change_request: ChangeRequestId::trusted("cr-1"),
            display_number: None,
        },
        head: rev(&hex40('c')),
        base: None,
        target_revision: None,
    };
    // The converge lane's first pass mints and discharges its review.
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config, &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    let review_request = store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .next()
        .expect("the adopted Work's recorded Review role mints a request");
    assert_eq!(review_request.role, InvocationRole::Review);
    let mut review = recorded_invocation(&e1, "adp1-review");
    review.role = InvocationRole::Review;
    review.request_id = review_request.request_id.clone();
    review.state = InvocationState::Done;
    apply_effects(
        &store,
        &[
            Effect::MarkRequestConsumed {
                request_id: review_request.request_id,
            },
            Effect::InsertInvocation { invocation: review },
        ],
    );
    force_state(&store, &e1, ExecutionState::Waiting);

    // The review delivers a complete round over the bound head carrying
    // one finding → the #574 pause for human disposition.
    seal_review_for_target(&store, &config, &work_id, &adopted_target, &["f1"]);
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Paused);

    // The settle lane's remaining evidence: the required check on the
    // bound head.
    emit_work_fact(
        &store,
        &work_id,
        ObservationFact::Check {
            change: adopted_target.change.clone(),
            head: adopted_target.head.clone(),
            check_id: "ci".into(),
            producer: publisher(),
            conclusion: CheckConclusion::Success,
        },
    );

    // All-dismiss judgment, then release — E1 requeues under it.
    let v = work_version(&store, &work_id);
    accepted(
        &handle_command(
            &store,
            &config,
            &judge_request(
                &store,
                "adp2",
                &work_id,
                v,
                &hex40('c'),
                FindingChoice::Dismiss,
            ),
            NOW,
        )
        .unwrap(),
    );
    accepted(
        &handle_command(
            &store,
            &config,
            &release_request("adp3", &work_id, v + 1, &hex40('c')),
            NOW,
        )
        .unwrap(),
    );
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Queued);

    // The requeued default is the adopted Work's Review — and the
    // terminal judgment suppresses it: no new round, no burned round
    // account, the Execution waits on the settle lane.
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config, &e1, NOW + 10)?.is_none(),
                "an all-dismiss judgment authorizes no re-review"
            );
            Ok(())
        })
        .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Waiting);
    assert_eq!(e.next_role, None);
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "no Review request is minted"
    );
    assert_eq!(
        e.review_rounds_used, 1,
        "the discharged round is not re-covered"
    );

    // The settle lane confirms the reviewed head — the adopted Work
    // completes on the review lane's discharge alone.
    let report = sweep(&store, &config, NOW + 20).unwrap();
    assert_eq!(report.completed, 1, "{report:?}");
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Succeeded);
    let outcome = e.outcome.expect("completion records an outcome");
    assert!(
        outcome
            .detail
            .as_deref()
            .is_some_and(|d| d.contains(&hex40('c'))),
        "the verified head is the reviewed one: {:?}",
        outcome.detail
    );
}

/// #574/G25: findings that land while a writer still runs reach the
/// human-decision gate when the Execution settles into `waiting` — the
/// gate is level-triggered on the sealed record, not edge-triggered on
/// the review observation. Findings never pause a live writer.
#[test]
fn findings_recorded_while_running_pause_on_settle_into_waiting() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("mw1"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    apply_effects(
        &store,
        &[Effect::InsertInvocation {
            invocation: recorded_invocation(&e1, "inv-mw1"),
        }],
    );
    let emit = |fact: ObservationFact| {
        workloop_core::work::handle_observation(
            &store,
            &config(),
            &Observation {
                delivery: None,
                subject_work_id: None,
                subject_execution_id: Some(e1.clone()),
                fact,
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    };
    emit(ObservationFact::ProcessState {
        invocation_id: InvocationId("inv-mw1".into()),
        process_identity: "1@1".into(),
        state: ProcessStateFact::Running,
        exit_code: None,
    });
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Running);

    // Findings land mid-run: the round seals but the live writer's own
    // settle owns the state transition — never a mid-write pause.
    seal_review(&store, &work_id, "h1", &["f1"]);
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Running,
        "findings recorded under a live writer do not pause it"
    );

    // The writer exits; settling into `waiting` reaches the gate —
    // writers are resolved, so the recorded pause settles to `paused`
    // in the same pass.
    emit(ObservationFact::ProcessState {
        invocation_id: InvocationId("inv-mw1".into()),
        process_identity: "1@1".into(),
        state: ProcessStateFact::Exited,
        exit_code: Some(0),
    });
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert_eq!(
        e.pause_reason.as_deref(),
        Some("review findings require human disposition")
    );
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );

    // The ordinary judgment cycle releases it under the judged role.
    accepted(
        &handle_command(
            &store,
            &config(),
            &judge_request(&store, "mw2", &work_id, 2, "h1", FindingChoice::Fix),
            NOW,
        )
        .unwrap(),
    );
    accepted(
        &handle_command(
            &store,
            &config(),
            &release_request("mw3", &work_id, 3, "h1"),
            NOW,
        )
        .unwrap(),
    );
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Queued);
    assert_eq!(e.next_role, Some(InvocationRole::Fix));
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(requests.last().unwrap().role, InvocationRole::Fix);
}

/// A `waiting` Execution whose current round already carries a recorded
/// judgment releases straight back to `queued` under the judged role —
/// writers are resolved by construction, so no `paused` detour is
/// required — but a still-unresolved writer keeps the release ineligible.
#[test]
fn release_judgment_requeues_a_waiting_execution() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("rw1"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    seal_review(&store, &work_id, "h1", &["f1"]);
    accepted(
        &handle_command(
            &store,
            &config(),
            &judge_request(&store, "rw2", &work_id, 2, "h1", FindingChoice::Fix),
            NOW,
        )
        .unwrap(),
    );

    // The wait-shape wedge: the Execution sits `waiting` holding its
    // capacity slot, its producing writer already resolved.
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    assert_eq!(store.transact(|tx| tx.slot_holders()).unwrap().len(), 1);
    let mut resolved = recorded_invocation(&e1, "inv-rw1");
    resolved.state = InvocationState::Done;
    apply_effects(
        &store,
        &[Effect::InsertInvocation {
            invocation: resolved,
        }],
    );
    force_state(&store, &e1, ExecutionState::Waiting);

    // A still-live writer may act — the release defers until it settles.
    let mut live = recorded_invocation(&e1, "inv-rw2");
    live.request_id = format!("{}:inv:1", e1.0);
    apply_effects(&store, &[Effect::InsertInvocation { invocation: live }]);
    let d = handle_command(
        &store,
        &config(),
        &release_request("rw3", &work_id, 3, "h1"),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::Ineligible);
    let mut settled = recorded_invocation(&e1, "inv-rw2");
    settled.request_id = format!("{}:inv:1", e1.0);
    settled.state = InvocationState::Done;
    apply_effects(
        &store,
        &[Effect::UpdateInvocation {
            invocation: settled,
            expected_state: InvocationState::Prepared,
        }],
    );

    accepted(
        &handle_command(
            &store,
            &config(),
            &release_request("rw4", &work_id, 3, "h1"),
            NOW,
        )
        .unwrap(),
    );
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Queued);
    assert_eq!(e.next_role, Some(InvocationRole::Fix));
    assert_eq!(e.waiting_reason, None);
    assert!(
        store.transact(|tx| tx.slot_holders()).unwrap().is_empty(),
        "the requeue hands the wait-held slot back for re-admission"
    );
}

/// #593: a `waiting` Execution requeued by conflict repair must release the
/// capacity slot it held — a `queued` Execution holds no reservation, and a
/// `paused` one holds none either. Before the fix the retained row travelled
/// `waiting → queued → paused` untouched, and `paused → cancelled` — which
/// assumes there is nothing to release — left a terminal Execution holding
/// the slot forever.
#[test]
fn a_conflict_repair_requeue_releases_the_waiting_slot() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("cr1"), NOW).unwrap());
    // Admit so the Execution holds the only capacity slot, then settle into
    // the wait shape the reported wedge carried: `waiting` on mergeability.
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    assert_eq!(store.transact(|tx| tx.slot_holders()).unwrap().len(), 1);
    force_state(&store, &e1, ExecutionState::Waiting);
    // An unavailable source gates the repair's re-admission into the pause
    // path — the exact `queued → paused` leg the leaked row travelled.
    store
        .transact(|tx| {
            let mut work = tx.work(&work_id)?.expect("work");
            let expected = work.version;
            work.source_gate = SourceGate::Unavailable;
            tx.apply(&Effect::UpdateWork { work, expected })
        })
        .unwrap();

    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::Mergeability {
                target: DiffTarget {
                    change: change(),
                    head: rev("h1"),
                    base: Some(rev("b1")),
                    target_revision: Some(rev("b1")),
                },
                state: workloop_core::mergeability::MergeabilityState::Conflicting,
                conflicting_paths: vec!["src/a.rs".into()],
                reason: None,
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();

    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "the requeued repair holds for the unavailable source: {e:?}"
    );
    assert!(
        store.transact(|tx| tx.slot_holders()).unwrap().is_empty(),
        "a paused Execution holds no capacity slot"
    );

    // The reported wedge: cancelling the paused Execution must free the
    // slot — the terminal transition owns the release, not the settle lane.
    accepted(
        &handle_command(
            &store,
            &config(),
            &req(
                "cr2",
                CommandBody::Cancel {
                    work_id,
                    expected_work_version: 1,
                    execution_id: None,
                },
            ),
            NOW,
        )
        .unwrap(),
    );
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Cancelled);
    assert!(
        store.transact(|tx| tx.slot_holders()).unwrap().is_empty(),
        "a terminal Execution holds no capacity_slots row"
    );
}

/// #593 belt: however a `paused` Execution came to hold a slot row, its
/// terminal transition frees it — the release is bound to the durable
/// state write, not to the deciding path remembering an effect. A stale
/// deferral is cleared by the same rule every other terminal path applies.
#[test]
fn a_cancelled_paused_execution_releases_its_capacity_slot() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("cp1"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    assert_eq!(store.transact(|tx| tx.slot_holders()).unwrap().len(), 1);
    apply_effects(
        &store,
        &[Effect::RecordDeferral {
            execution_id: e1.clone(),
            reason: "capacity_exhausted".into(),
            diagnostic: "stale".into(),
        }],
    );
    force_state(&store, &e1, ExecutionState::Paused);

    accepted(
        &handle_command(
            &store,
            &config(),
            &req(
                "cp2",
                CommandBody::Cancel {
                    work_id,
                    expected_work_version: 1,
                    execution_id: None,
                },
            ),
            NOW,
        )
        .unwrap(),
    );
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Cancelled);
    assert!(
        store.transact(|tx| tx.slot_holders()).unwrap().is_empty(),
        "the slot row is freed at the terminal transition"
    );
    assert!(
        store.transact(|tx| tx.deferrals()).unwrap().is_empty(),
        "a terminal Execution is never a deferred one"
    );
}

/// #710: cancelling while `paused` deliberately does NOT fold the open
/// pause span on the Execution row — the terminal row keeps
/// `paused_since` recorded and `paused_seconds_total` untouched. A
/// cancelled row is never swept, so the open marker can never leak into
/// a later active-time check. The Work-side ledger closes differently
/// (#831): the wait the span recorded was human-decision waiting, and
/// `cancelled` ends it — the same commit folds the span into
/// `human_wait_seconds_total` and opens the execution-less wait marker,
/// since nothing remains that could still mint a successor.
#[test]
fn a_cancelled_paused_execution_keeps_its_open_pause_span_unfolded() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = admit_then_pause(&store, "cpn", Some(NOW));
    accepted(
        &handle_command(
            &store,
            &config(),
            &req(
                "cpn2",
                CommandBody::Cancel {
                    work_id: work_id.clone(),
                    expected_work_version: 1,
                    execution_id: None,
                },
            ),
            NOW + 3600,
        )
        .unwrap(),
    );
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Cancelled);
    assert_eq!(
        e.paused_since_unix_seconds,
        Some(NOW),
        "the open span marker is retained on the terminal row"
    );
    assert_eq!(
        e.paused_seconds_total, 0,
        "cancel does not fold the pause span on the Execution row"
    );
    // The Work-side ledger closes what the row leaves open: the ended
    // pause span joins human-decision waiting and the execution-less
    // wait marker opens at the settle instant (#831).
    let usage = store
        .transact(|tx| tx.work_usage(&work_id))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_seconds_total, 3600,
        "the ended pause span folds into human wait at cancel"
    );
    assert_eq!(
        usage.human_wait_open_since_unix_seconds,
        Some(NOW + 3600),
        "nothing left to act — the execution-less wait opens"
    );
    // A terminal row is never re-evaluated: sweeping past the wall
    // deadline leaves it cancelled, not failed.
    let report = sweep(&store, &config(), NOW + 10 * 3600).unwrap();
    assert_eq!(report.terminal_failures, 0, "{report:?}");
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Cancelled);
}

/// #593: the release is bound to the durable terminal transition itself —
/// a settle path that writes `failed`/`cancelled`/`succeeded` without ever
/// pushing `Effect::ReleaseSlot` still frees the row in the same commit,
/// while a live Execution's row is unaffected.
#[test]
fn a_terminal_update_releases_the_slot_without_a_release_effect() {
    let store = SqliteStore::in_memory(4).unwrap();
    let mut ids = Vec::new();
    for key in ["tu1", "tu2", "tu3", "tu4"] {
        let (_, eid) =
            accepted_with_execution(&handle_command(&store, &config(), &submit(key), NOW).unwrap());
        store
            .transact(|tx| {
                assert!(workloop_core::work::admit_queued(tx, &config(), &eid, NOW)?.is_some());
                Ok(())
            })
            .unwrap();
        ids.push(eid);
    }
    assert_eq!(store.transact(|tx| tx.slot_holders()).unwrap().len(), 4);

    // `force_state` applies only `Effect::UpdateExecution` — no ReleaseSlot
    // — so the row can only be freed by the terminal transition itself.
    force_state(&store, &ids[0], ExecutionState::Failed);
    force_state(&store, &ids[1], ExecutionState::Cancelled);
    force_state(&store, &ids[2], ExecutionState::Succeeded);

    let holders = store.transact(|tx| tx.slot_holders()).unwrap();
    assert_eq!(
        holders.len(),
        1,
        "every terminal transition freed its row: {holders:?}"
    );
    assert_eq!(holders[0].0, ids[3], "the live Execution keeps its slot");
}

/// #593: the terminal release is a *logged* release — a bare terminal
/// `UpdateExecution` frees the held row and leaves a `release_slot`
/// record on `event_log` that replays as `Effect::ReleaseSlot`, so the
/// audit log cannot diverge from the live table.
#[test]
fn a_terminal_update_records_the_release_it_performs() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("tl1"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    assert_eq!(store.transact(|tx| tx.slot_holders()).unwrap().len(), 1);
    assert!(release_records(&store, &e1).is_empty());

    force_state(&store, &e1, ExecutionState::Failed);

    assert!(
        store.transact(|tx| tx.slot_holders()).unwrap().is_empty(),
        "the row is freed by the terminal transition"
    );
    let releases = release_records(&store, &e1);
    assert_eq!(
        releases.len(),
        1,
        "the bound release leaves exactly one release_slot record: {releases:?}"
    );
}

/// #593/#324: a settle path that also pushes `Effect::ReleaseSlot`
/// records the release exactly once — the release bound to the
/// non-holding `UpdateExecution` and the pushed effect must never mint
/// two records for the one release the commit performed.
#[test]
fn a_decide_emitted_release_is_not_double_recorded() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("dr1"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    // Carry the held row into `stopping` — a holding state, so the row
    // stays — and give the settle its recorded writer; the
    // `ProcessState::Exited` fact then drives `settle_after_writer_gone`,
    // which emits `UpdateExecution` plus the pushed `ReleaseSlot` in the
    // same commit.
    force_state(&store, &e1, ExecutionState::Stopping);
    assert_eq!(store.transact(|tx| tx.slot_holders()).unwrap().len(), 1);
    apply_effects(
        &store,
        &[Effect::InsertInvocation {
            invocation: recorded_invocation(&e1, "inv-dr1"),
        }],
    );

    workloop_core::work::handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::ProcessState {
                invocation_id: InvocationId("inv-dr1".into()),
                process_identity: "1@1".into(),
                state: ProcessStateFact::Exited,
                exit_code: Some(0),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();

    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Failed);
    assert!(store.transact(|tx| tx.slot_holders()).unwrap().is_empty());
    let releases = release_records(&store, &e1);
    assert_eq!(
        releases.len(),
        1,
        "the settle emitted UpdateExecution + ReleaseSlot but the one release it performed is recorded once: {releases:?}"
    );
}

/// #593: the single-record rule is order-independent — applied
/// `[ReleaseSlot, terminal UpdateExecution]` records the release once,
/// just as the decide-order `[UpdateExecution, ReleaseSlot]` does.
#[test]
fn a_release_before_a_terminal_update_is_recorded_once() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ro1"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    // `stopping` is the holding state that carries the row into the
    // commit — `paused`/`queued` can never hold under #324's rule.
    force_state(&store, &e1, ExecutionState::Stopping);
    assert_eq!(store.transact(|tx| tx.slot_holders()).unwrap().len(), 1);

    let mut e = read_execution(&store, &e1);
    let from = e.state.clone();
    e.state = ExecutionState::Failed;
    e.terminal_code = Some("setup".into());
    e.outcome = Some(Outcome {
        state: ExecutionState::Failed,
        code: Some("setup".into()),
        detail: None,
        evidence_refs: vec![],
        recorded_seq: 0,
    });
    apply_effects(
        &store,
        &[
            Effect::ReleaseSlot {
                execution_id: e1.clone(),
            },
            Effect::UpdateExecution {
                execution: e,
                expected_state: from,
            },
        ],
    );

    assert!(store.transact(|tx| tx.slot_holders()).unwrap().is_empty());
    let releases = release_records(&store, &e1);
    assert_eq!(
        releases.len(),
        1,
        "the pushed release freed the row and the bound release found none — still one record: {releases:?}"
    );
}

/// #593: no phantom records — a non-terminal update, and a release that
/// finds no held row, mint no `release_slot` record; the log records the
/// mutation, not the attempt.
#[test]
fn a_release_that_frees_nothing_mints_no_record() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("np1"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();

    // A non-terminal update writes no synthetic release record, even
    // while a row is held.
    force_state(&store, &e1, ExecutionState::Running);
    assert!(release_records(&store, &e1).is_empty());

    // A release against an execution that holds no row frees nothing and
    // records nothing.
    let phantom = ExecutionId("e-never-held".into());
    apply_effects(
        &store,
        &[Effect::ReleaseSlot {
            execution_id: phantom.clone(),
        }],
    );
    assert!(release_records(&store, &phantom).is_empty());
}

/// #324: the accounting rule is one predicate — `paused` and `queued`
/// provably hold nothing, so a transition into either frees a retained
/// row in the same commit, exactly as a terminal transition does. The
/// writer-serving states retain it: `stopping` and `uncertain` hold
/// until writer-stop or fencing proof settles the record.
#[test]
fn a_transition_into_a_nonholding_state_releases_the_held_row() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("nh1"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    let held = |store: &SqliteStore| store.transact(|tx| tx.slot_holders()).unwrap().len();

    // The terminal-blocked states retain: a status label never
    // releases — only writer proof does.
    force_state(&store, &e1, ExecutionState::Stopping);
    assert_eq!(held(&store), 1, "stopping retains the slot");
    force_state(&store, &e1, ExecutionState::Uncertain);
    assert_eq!(held(&store), 1, "uncertain retains the slot");

    // `paused` provably holds none — the bound release frees the row
    // the same commit the transition lands, no ReleaseSlot effect
    // required.
    force_state(&store, &e1, ExecutionState::Paused);
    assert_eq!(held(&store), 0, "entering paused freed the row");

    // `queued` provably holds none the same way: a retained row on a
    // queued record — the leak shape a skipped release used to leave —
    // frees on the next transition into a non-holding state.
    store
        .transact(|tx| {
            tx.apply(&Effect::ClaimSlot {
                execution_id: e1.clone(),
            })
        })
        .unwrap();
    assert_eq!(held(&store), 1);
    force_state(&store, &e1, ExecutionState::Queued);
    assert_eq!(held(&store), 0, "entering queued freed the row");
}

/// #324 review: the claim side binds the same way — an update landing an
/// Execution in a holding state with no held row claims a free one in
/// the same commit, so a `queued`/`paused` record suppressed or
/// discharged into `waiting` physically holds the slot the accounting
/// rule counts it under. A holder never takes a second row, and a
/// saturated pool claims nothing — the transition still commits. Each
/// bound claim is a *logged* claim: `event_log` holds an
/// `Effect::ClaimSlot` record per row actually taken, so the audit log
/// cannot diverge from the live table.
#[test]
fn a_transition_into_a_holding_state_claims_a_free_row() {
    let store = SqliteStore::in_memory(2).unwrap();
    let (_w1, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("hc1"), NOW).unwrap());
    let (_w2, e2) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("hc2"), NOW).unwrap());
    let (_w3, e3) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("hc3"), NOW).unwrap());
    let held = |store: &SqliteStore| store.transact(|tx| tx.slot_holders()).unwrap().len();

    // `waiting` holds one slot: a never-admitted `queued` record parked
    // on the settle lane claims a free row, and the row is released and
    // re-claimed across the `waiting → paused → waiting` span. Each
    // actual claim leaves its own `claim_slot` record — never a phantom
    // record for a no-op transition.
    force_state(&store, &e1, ExecutionState::Waiting);
    assert_eq!(held(&store), 1, "queued → waiting claimed a free row");
    assert_eq!(claim_records(&store, &e1).len(), 1, "the claim is logged");
    force_state(&store, &e1, ExecutionState::Paused);
    assert_eq!(held(&store), 0, "entering paused freed the row");
    force_state(&store, &e1, ExecutionState::Waiting);
    assert_eq!(held(&store), 1, "paused → waiting re-claimed");
    assert_eq!(
        claim_records(&store, &e1).len(),
        2,
        "each actual claim is logged once"
    );

    // A holder never takes a second row across holding-state moves —
    // and never mints a claim record for the no-op.
    force_state(&store, &e1, ExecutionState::Uncertain);
    assert_eq!(held(&store), 1, "still exactly one row");
    assert_eq!(claim_records(&store, &e1).len(), 2, "no phantom record");

    // A saturated pool claims nothing: the suppression/discharge
    // transition is correctness-mandatory and still commits — `used`
    // already reads the limit there, and no claim record is minted.
    force_state(&store, &e2, ExecutionState::Waiting);
    assert_eq!(held(&store), 2);
    assert_eq!(claim_records(&store, &e2).len(), 1);
    force_state(&store, &e3, ExecutionState::Waiting);
    assert_eq!(read_execution(&store, &e3).state, ExecutionState::Waiting);
    assert_eq!(held(&store), 2, "a full pool commits without a row");
    assert!(
        claim_records(&store, &e3).is_empty(),
        "a saturated pool mints no record"
    );

    // The unbacked hold is surfaced, never silent: the capacity view
    // names the rowless `waiting` resident — the mirror image of
    // `leaks` — while every row-backed resident stays off the list.
    use workloop_core::projection::{QueryResult, capacity};
    let QueryResult::Found { value: view, .. } = store.transact(|tx| capacity(tx)).unwrap() else {
        panic!("capacity view found")
    };
    assert_eq!(view.unbacked, vec![e3.clone()], "the rowless hold is named");
}

/// #324 review: the bound claim honors the same saturation rule
/// admission enforces — a pool at or over the configured limit claims
/// nothing, even while a free row sits below the bound. After a shrink
/// leaves a held row past the bound, that overhang still counts toward
/// `used`: a transition into a holding state must not push `used`
/// further above the limit — the resident lands `unbacked` and the
/// transition still commits.
#[test]
fn a_shrink_overhang_blocks_the_bound_claim_below_the_bound() {
    let root = std::env::temp_dir().join(format!("workloop-shrink-claim-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let db = root.join("store.db");
    let (e2, e3);
    {
        let store = SqliteStore::open(&db, 2).unwrap();
        let (_w1, e1) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("ov1"), NOW).unwrap(),
        );
        let (_w2, e2_) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("ov2"), NOW).unwrap(),
        );
        let (_w3, e3_) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("ov3"), NOW).unwrap(),
        );
        e2 = e2_;
        e3 = e3_;
        force_state(&store, &e1, ExecutionState::Waiting);
        force_state(&store, &e2, ExecutionState::Waiting);
        // e1 drains slot 0 — the freed low row is what used to invite a
        // claim the overhang should have refused.
        force_state(&store, &e1, ExecutionState::Paused);
        assert_eq!(
            store.transact(|tx| tx.slot_holders()).unwrap().len(),
            1,
            "e2 holds slot 1 alone"
        );
    }
    // Reopening with a smaller capacity keeps e2's held row past the
    // bound: `used` already reads the limit before anything new lands.
    let store = SqliteStore::open(&db, 1).unwrap();
    assert_eq!(store.transact(|tx| tx.slot_limit()).unwrap(), 1);
    assert_eq!(store.transact(|tx| tx.slot_holders()).unwrap().len(), 1);

    force_state(&store, &e3, ExecutionState::Waiting);
    assert_eq!(read_execution(&store, &e3).state, ExecutionState::Waiting);
    assert_eq!(
        store.transact(|tx| tx.slot_holders()).unwrap().len(),
        1,
        "the over-limit pool claims nothing — used must not grow past the bound"
    );
    assert!(
        claim_records(&store, &e3).is_empty(),
        "no claim record is minted"
    );

    // The rowless hold is named, not silent — the same surface a
    // saturated pool uses.
    use workloop_core::projection::{QueryResult, capacity};
    let QueryResult::Found { value: view, .. } = store.transact(|tx| capacity(tx)).unwrap() else {
        panic!("capacity view found")
    };
    assert_eq!(
        view.unbacked,
        vec![e3.clone()],
        "the overhang hold is named"
    );

    // When the overhang drains, the resident re-claims on its next
    // holding-state update.
    force_state(&store, &e2, ExecutionState::Paused);
    force_state(&store, &e3, ExecutionState::Uncertain);
    assert_eq!(
        store.transact(|tx| tx.slot_holders()).unwrap().len(),
        1,
        "e3 claims once a row below the bound is actually free"
    );
    assert_eq!(claim_records(&store, &e3).len(), 1);
}

/// #324: a terminal-blocked record whose writer is unproven keeps its
/// slot and the capacity surface reports the hold as
/// retained-pending-proof, naming the missing proof — the status label
/// alone never releases, and the hold never reads as a leak while the
/// writer question is open. Once the writer-stop proof lands the
/// settle frees the row.
#[test]
fn an_unproven_terminal_blocked_record_is_retained_and_surfaced() {
    use workloop_core::projection::{QueryResult, SlotHold, capacity};

    let store = SqliteStore::in_memory(1).unwrap();
    let (_work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("up1"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    // A stop is in flight with no recorded writer proof yet — the
    // `stopping` label alone releases nothing.
    force_state(&store, &e1, ExecutionState::Stopping);
    assert_eq!(
        store.transact(|tx| tx.slot_holders()).unwrap().len(),
        1,
        "the unproven writer keeps the slot"
    );

    let QueryResult::Found { value: view, .. } = store.transact(|tx| capacity(tx)).unwrap() else {
        panic!("capacity view found")
    };
    assert!(view.leaks.is_empty(), "an open writer question is no leak");
    match &view.holders[0].hold {
        SlotHold::RetainedPendingProof { missing_proof } => assert!(
            missing_proof.contains("stop or fencing proof"),
            "the surface names the missing proof: {missing_proof}"
        ),
        other => panic!("expected retained_pending_proof, got {other:?}"),
    }

    // The writer-stop proof lands: the settle emits the terminal
    // transition and the held row frees.
    apply_effects(
        &store,
        &[Effect::InsertInvocation {
            invocation: recorded_invocation(&e1, "inv-up1"),
        }],
    );
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::ProcessState {
                invocation_id: InvocationId("inv-up1".into()),
                process_identity: "1@1".into(),
                state: ProcessStateFact::Exited,
                exit_code: Some(0),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    assert!(store.transact(|tx| tx.slot_holders()).unwrap().is_empty());
}

/// #324: a provisioned-but-never-started admission releases its
/// reservation — the refused-before-spawn record leaves `ready` for
/// `paused` and the held row frees, because no writer can ever appear
/// for it.
#[test]
fn a_never_started_admission_releases_its_reservation() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ns1"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    assert_eq!(store.transact(|tx| tx.slot_holders()).unwrap().len(), 1);
    apply_effects(
        &store,
        &[Effect::InsertInvocation {
            invocation: recorded_invocation(&e1, "inv-ns1"),
        }],
    );
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::LaunchRefused {
                invocation_id: InvocationId("inv-ns1".into()),
                reason: "worker rejected the launch".into(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Paused);
    assert!(
        store.transact(|tx| tx.slot_holders()).unwrap().is_empty(),
        "the never-started record released the slot it can never serve"
    );
}

/// #324: held slots with no live holder are first-class on the
/// capacity surface — a row held by a record that provably holds none
/// (a `queued` Execution can never hold), or one naming no Execution
/// record at all, reports as a leak.
#[test]
fn a_held_slot_with_no_live_holder_is_reported_as_a_leak() {
    use workloop_core::projection::{QueryResult, SlotHold, capacity};

    let store = SqliteStore::in_memory(2).unwrap();
    let (_work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("lk1"), NOW).unwrap());
    // The never-admitted record is still `queued`: a raw claim writes
    // the retained-row leak shape directly.
    store
        .transact(|tx| {
            tx.apply(&Effect::ClaimSlot {
                execution_id: e1.clone(),
            })
        })
        .unwrap();
    // And a row whose holder has no Execution record at all.
    let ghost = ExecutionId("e-ghost".into());
    store
        .transact(|tx| {
            tx.apply(&Effect::ClaimSlot {
                execution_id: ghost.clone(),
            })
        })
        .unwrap();

    let QueryResult::Found { value: view, .. } = store.transact(|tx| capacity(tx)).unwrap() else {
        panic!("capacity view found")
    };
    assert_eq!(view.used, 2);
    assert_eq!(
        view.leaks,
        vec![e1.clone(), ghost.clone()],
        "both holds report as leaks: {view:?}"
    );
    for holder in &view.holders {
        assert!(
            matches!(holder.hold, SlotHold::Leak { .. }),
            "{holder:?} classifies as a leak"
        );
    }
}

/// #593: when the conflict-repair requeue admits cleanly, the released
/// `waiting` slot is re-claimed in the same transaction — exactly one
/// holder, still this Execution, so capacity does not drift.
#[test]
fn a_successful_conflict_repair_requeue_keeps_exactly_one_slot_holder() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ck1"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    assert_eq!(store.transact(|tx| tx.slot_holders()).unwrap().len(), 1);
    force_state(&store, &e1, ExecutionState::Waiting);

    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::Mergeability {
                target: DiffTarget {
                    change: change(),
                    head: rev("h1"),
                    base: Some(rev("b1")),
                    target_revision: Some(rev("b1")),
                },
                state: workloop_core::mergeability::MergeabilityState::Conflicting,
                conflicting_paths: vec!["src/a.rs".into()],
                reason: None,
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();

    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Ready);
    let holders = store.transact(|tx| tx.slot_holders()).unwrap();
    assert_eq!(
        holders.len(),
        1,
        "release + re-claim keeps exactly one holder: {holders:?}"
    );
    assert_eq!(holders[0].0, e1);
}

/// A bare `resume` after a `fix` judgment requeues the judged role: the
/// recorded disposition outranks even an arm-recorded `Review`, because
/// dispatching the review first would seal a round the fix's judgment
/// never bound — the review loop that starved adopted Works (#574).
#[test]
fn resume_requeues_the_judged_fix_role() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("rs1"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    seal_review(&store, &work_id, "h1", &["f1"]);
    accepted(
        &handle_command(
            &store,
            &config(),
            &judge_request(&store, "rs2", &work_id, 2, "h1", FindingChoice::Fix),
            NOW,
        )
        .unwrap(),
    );
    let mut seeded = read_execution(&store, &e1);
    seeded.state = ExecutionState::Paused;
    seeded.next_role = Some(InvocationRole::Review);
    apply_effects(
        &store,
        &[Effect::UpdateExecution {
            execution: seeded,
            expected_state: ExecutionState::Queued,
        }],
    );
    accepted(
        &handle_command(
            &store,
            &config(),
            &req(
                "rs3",
                CommandBody::Resume {
                    override_invariant: None,
                    rationale: None,
                    note: None,
                    work_id: work_id.clone(),
                    expected_work_version: 3,
                    execution_id: e1.clone(),
                },
            ),
            NOW,
        )
        .unwrap(),
    );
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Queued);
    assert_eq!(
        e.next_role,
        Some(InvocationRole::Fix),
        "the recorded fix disposition routes the requeue"
    );

    // With no judgment on the current round, a recorded role survives:
    // the wiring is a disposition lookup, never an overwrite.
    let (work_id2, e2) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("rs4"), NOW).unwrap());
    let mut seeded = read_execution(&store, &e2);
    seeded.state = ExecutionState::Paused;
    seeded.next_role = Some(InvocationRole::Review);
    apply_effects(
        &store,
        &[Effect::UpdateExecution {
            execution: seeded,
            expected_state: ExecutionState::Queued,
        }],
    );
    accepted(
        &handle_command(
            &store,
            &config(),
            &req(
                "rs5",
                CommandBody::Resume {
                    override_invariant: None,
                    rationale: None,
                    note: None,
                    work_id: work_id2,
                    expected_work_version: 1,
                    execution_id: e2.clone(),
                },
            ),
            NOW,
        )
        .unwrap(),
    );
    assert_eq!(
        read_execution(&store, &e2).next_role,
        Some(InvocationRole::Review)
    );
}

/// The sweep's level-triggered re-assessment reaches the findings gate
/// for an Execution already parked `waiting` when the findings were
/// recorded — the acceptance-DB wedge's self-heal path (#574).
#[test]
fn sweep_pauses_a_waiting_execution_with_undispositioned_findings() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("sw1"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    seal_review(&store, &work_id, "h1", &["f1"]);
    force_state(&store, &e1, ExecutionState::Waiting);

    sweep(&store, &config(), NOW).unwrap();

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert_eq!(
        e.pause_reason.as_deref(),
        Some("review findings require human disposition")
    );
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
}

/// #574/G25 on the shape CV-1 hit it: the adopted Work's diff target
/// resolves through its recorded binding — `applied_opened_change`
/// returns the binding pair without an open receipt, and the head
/// falls back to the admission anchor — so the level-triggered
/// findings gate must reach it through that fallback, not the lane's
/// observation chain.
#[test]
fn sweep_pauses_a_waiting_adopted_execution_with_undispositioned_findings() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config(), &adopt("ad-sweep", 'a', "cr-1"), NOW).unwrap(),
    );
    seal_review(&store, &work_id, &hex40('a'), &["f1"]);
    force_state(&store, &e1, ExecutionState::Waiting);

    sweep(&store, &config(), NOW).unwrap();

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert_eq!(
        e.pause_reason.as_deref(),
        Some("review findings require human disposition")
    );
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
}

/// The findings gate is lane-independent: an adopted Work whose frozen
/// spec disabled `invariant_check` owes no check mint at all, yet
/// undispositioned findings still pause it — the gate runs ahead of
/// the lane flag, not inside it (#574, manifest-matching FIND-001).
#[test]
fn sweep_pauses_a_waiting_adopted_execution_without_invariant_lane() {
    let lane_off = WorkloopConfig {
        lanes: LanePolicy {
            invariant_check: false,
            ..LanePolicy::default()
        },
        ..config()
    };
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &lane_off, &adopt("ad-sweep-off", 'e', "cr-1"), NOW).unwrap(),
    );
    seal_review(&store, &work_id, &hex40('e'), &["f1"]);
    force_state(&store, &e1, ExecutionState::Waiting);

    sweep(&store, &lane_off, NOW).unwrap();

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
}

/// The unresolved-writer hold applies before the adopted branch's
/// gate: a live writer keeps both the findings pause and
/// `release_judgment` ineligible on the adopted shape (#574,
/// manifest-matching FIND-002).
#[test]
fn an_unresolved_writer_holds_the_adopted_findings_gate_and_release() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config(), &adopt("ad-hold", 'f', "cr-1"), NOW).unwrap(),
    );
    seal_review(&store, &work_id, &hex40('f'), &["f1"]);
    let mut live = recorded_invocation(&e1, "inv-ad-hold1");
    live.role = InvocationRole::Fix;
    apply_effects(&store, &[Effect::InsertInvocation { invocation: live }]);
    force_state(&store, &e1, ExecutionState::Waiting);

    // Undispositioned findings plus a live writer: the gate must hold
    // — pausing mid-write would strand the writer's own evidence.
    sweep(&store, &config(), NOW).unwrap();
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Waiting,
        "a live writer holds the findings gate open"
    );

    // The judgment records fine over a live writer (`decide_judge`
    // gates on the round, not on writers), but the release it arms
    // stays ineligible until the writer resolves.
    accepted(
        &handle_command(
            &store,
            &config(),
            &judge_request(
                &store,
                "ad-hold2",
                &work_id,
                2,
                &hex40('f'),
                FindingChoice::Fix,
            ),
            NOW,
        )
        .unwrap(),
    );
    let d = handle_command(
        &store,
        &config(),
        &release_request("ad-hold3", &work_id, 3, &hex40('f')),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::Ineligible);
}

/// The `waiting` release reaches the adopted Work the same way: a
/// round sealed on the binding-derived target carries the judgment
/// `release_judgment` binds, and the judged `fix` outranks the
/// adopted Execution's arm-recorded `Review` (#574).
#[test]
fn release_judgment_requeues_a_waiting_adopted_execution() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config(), &adopt("ad-rel", 'c', "cr-1"), NOW).unwrap(),
    );
    seal_review(&store, &work_id, &hex40('c'), &["f1"]);
    accepted(
        &handle_command(
            &store,
            &config(),
            &judge_request(
                &store,
                "ad-rel2",
                &work_id,
                2,
                &hex40('c'),
                FindingChoice::Fix,
            ),
            NOW,
        )
        .unwrap(),
    );
    force_state(&store, &e1, ExecutionState::Waiting);

    accepted(
        &handle_command(
            &store,
            &config(),
            &release_request("ad-rel3", &work_id, 3, &hex40('c')),
            NOW,
        )
        .unwrap(),
    );
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Queued);
    assert_eq!(e.next_role, Some(InvocationRole::Fix));
    assert_eq!(e.waiting_reason, None);
}

/// CV-1's starvation shape exactly: the adopted Execution's recorded
/// role is `Review` — admitting a review first would seal a round the
/// `fix` judgment never bound — so a bare `resume` must requeue the
/// judged `fix`, and only while that judgment binds the current
/// target (#574).
#[test]
fn resume_on_an_adopted_work_requeues_the_judged_fix_role() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config(), &adopt("ad-resume", 'd', "cr-1"), NOW).unwrap(),
    );
    assert_eq!(
        read_execution(&store, &e1).next_role,
        Some(InvocationRole::Review),
        "the adopted Work's recorded role is the review arm's"
    );
    seal_review(&store, &work_id, &hex40('d'), &["f1"]);
    accepted(
        &handle_command(
            &store,
            &config(),
            &judge_request(
                &store,
                "ad-resume2",
                &work_id,
                2,
                &hex40('d'),
                FindingChoice::Fix,
            ),
            NOW,
        )
        .unwrap(),
    );
    force_state(&store, &e1, ExecutionState::Paused);

    accepted(
        &handle_command(
            &store,
            &config(),
            &req(
                "ad-resume3",
                CommandBody::Resume {
                    override_invariant: None,
                    rationale: None,
                    note: None,
                    work_id: work_id.clone(),
                    expected_work_version: 3,
                    execution_id: e1.clone(),
                },
            ),
            NOW,
        )
        .unwrap(),
    );
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Queued);
    assert_eq!(
        e.next_role,
        Some(InvocationRole::Fix),
        "the judged fix outranks the adopted Work's recorded Review"
    );

    // With no judgment on the current round the recorded role
    // survives: the wiring is a disposition lookup, never an
    // overwrite.
    let (work_id2, e2) = accepted_with_execution(
        &handle_command(&store, &config(), &adopt("ad-resume4", 'e', "cr-2"), NOW).unwrap(),
    );
    force_state(&store, &e2, ExecutionState::Paused);
    accepted(
        &handle_command(
            &store,
            &config(),
            &req(
                "ad-resume5",
                CommandBody::Resume {
                    override_invariant: None,
                    rationale: None,
                    note: None,
                    work_id: work_id2,
                    expected_work_version: 1,
                    execution_id: e2.clone(),
                },
            ),
            NOW,
        )
        .unwrap(),
    );
    assert_eq!(
        read_execution(&store, &e2).next_role,
        Some(InvocationRole::Review)
    );
}

// ---- Converge round 2: recording the Invocation consumes its request ----

fn pending_request_ids(store: &SqliteStore) -> Vec<String> {
    store
        .transact(|tx| {
            Ok(tx
                .pending_requests()?
                .into_iter()
                .map(|r| r.request_id)
                .collect::<Vec<_>>())
        })
        .unwrap()
}

/// `pending_requests` is the durable handoff `execution` scans on wake and
/// after restart. Recording the Invocation for a request is its consumption,
/// so that request must leave the pending list — and only it — keeping a
/// fresh request distinguishable from one already started.
#[test]
fn recording_an_invocation_consumes_only_its_request() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("pc1"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    let consumed_id = format!("{}:inv:0", e1.0);
    assert_eq!(pending_request_ids(&store), vec![consumed_id.clone()]);

    // `execution` records the Invocation before launch — the consumption.
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("inv-1".into()),
                    request_id: consumed_id.clone(),
                    execution_id: e1.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Prepared,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            },
            Effect::MarkRequestConsumed {
                request_id: consumed_id.clone(),
            },
        ],
    );
    assert!(
        pending_request_ids(&store).is_empty(),
        "a request whose Invocation was recorded must not stay pending"
    );
    assert_eq!(
        store
            .transact(|tx| tx.invocations_for_execution(&e1))
            .unwrap()
            .len(),
        1,
        "the recorded Invocation survives for reconciliation by request ID"
    );

    // The next admission saves a fresh request; the handoff must offer it
    // while still withholding the consumed one.
    force_state(&store, &e1, ExecutionState::Queued);
    apply_effects(
        &store,
        &[Effect::ReleaseSlot {
            execution_id: e1.clone(),
        }],
    );
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 10)?.is_some());
            Ok(())
        })
        .unwrap();
    assert_eq!(
        pending_request_ids(&store),
        vec![format!("{}:inv:1", e1.0)],
        "only the fresh request is pending; the consumed one stays consumed"
    );
}

/// The consumption mark matches by request ID; an Invocation whose request
/// row is absent must still record (no aborted write) and must not disturb
/// the request that is genuinely pending.
#[test]
fn recording_an_invocation_without_a_request_row_leaves_pending_alone() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("pc2"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("inv-orphan".into()),
                    request_id: format!("{}:inv:ghost", e1.0),
                    execution_id: e1.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            },
            Effect::MarkRequestConsumed {
                request_id: format!("{}:inv:ghost", e1.0),
            },
        ],
    );
    assert_eq!(
        pending_request_ids(&store),
        vec![format!("{}:inv:0", e1.0)],
        "the unmatched Invocation leaves the real request pending"
    );
}

// ---- docs/v0.1.md Commands row: payload-change conflict for every kind ----

/// The Commands matrix says "Idempotent replay of every accepted Command; a
/// payload change under the same key yields `idempotency_conflict`". Replay
/// of the accepted decision is covered per kind above; this proves the
/// payload-change half for every `CommandBody` kind — the digest is compared
/// before any Command-specific validation, so a mutated body under a stored
/// key must reject as `idempotency_conflict` without reaching `decide`, and
/// the conflicting payload itself replays its stored conflict decision.
#[test]
fn every_command_kind_conflicts_on_a_payload_change_under_the_same_key() {
    /// A distinguishing payload edit per Command kind.
    fn mutate(body: &mut CommandBody) {
        match body {
            CommandBody::Submit { intent, .. } | CommandBody::Adopt { intent, .. } => {
                *intent = "different intent".into()
            }
            CommandBody::ClaimResources { ttl_seconds, .. } => *ttl_seconds += 1,
            CommandBody::ReleaseResources { resources } => {
                resources.push(WriteResource::Branch {
                    repository: repo(),
                    branch: "wip/other".into(),
                });
            }
            CommandBody::Retry {
                expected_work_version,
                ..
            }
            | CommandBody::Resume {
                expected_work_version,
                ..
            }
            | CommandBody::ExtendBudget {
                expected_work_version,
                ..
            }
            | CommandBody::ExtendFixBudget {
                expected_work_version,
                ..
            }
            | CommandBody::Cancel {
                expected_work_version,
                ..
            } => *expected_work_version = 99,
            CommandBody::Acknowledge { attention_id, .. } => *attention_id = "att-other".into(),
            CommandBody::AcknowledgeMany { reason, .. } => *reason = Some("other_reason".into()),
            CommandBody::JudgeFindings { decisions, .. } => decisions.push(FindingDecision {
                occurrence_id: "occ-other".into(),
                choice: FindingChoice::Wait,
                rationale: None,
            }),
            CommandBody::ReleaseJudgment { expected_head, .. } => *expected_head = rev("h2"),
        }
    }

    let pair = |original: CommandRequest| {
        let mut mutant = original.clone();
        mutate(&mut mutant.body);
        (original, mutant)
    };

    // One case per CommandBody kind: a store where the original is Accepted.
    let mut cases: Vec<(&str, SqliteStore, CommandRequest, CommandRequest)> = Vec::new();
    {
        let store = SqliteStore::in_memory(1).unwrap();
        let (original, mutant) = pair(submit("mx-submit"));
        cases.push(("submit", store, original, mutant));
    }
    {
        let store = SqliteStore::in_memory(1).unwrap();
        let (original, mutant) = pair(req(
            "mx-claim",
            CommandBody::ClaimResources {
                resources: vec![branch_res()],
                ttl_seconds: 60,
            },
        ));
        cases.push(("claim_resources", store, original, mutant));
    }
    {
        let store = SqliteStore::in_memory(1).unwrap();
        accepted(
            &handle_command(
                &store,
                &config(),
                &req(
                    "mx-release-seed",
                    CommandBody::ClaimResources {
                        resources: vec![branch_res()],
                        ttl_seconds: 60,
                    },
                ),
                NOW,
            )
            .unwrap(),
        );
        let (original, mutant) = pair(req(
            "mx-release",
            CommandBody::ReleaseResources {
                resources: vec![branch_res()],
            },
        ));
        cases.push(("release_resources", store, original, mutant));
    }
    {
        let store = SqliteStore::in_memory(1).unwrap();
        let (work_id, e1) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("mx-retry-seed"), NOW).unwrap(),
        );
        force_state(&store, &e1, ExecutionState::Failed);
        let (original, mutant) = pair(req(
            "mx-retry",
            CommandBody::Retry {
                work_id,
                expected_work_version: 1,
                expected_execution_id: e1,
            },
        ));
        cases.push(("retry", store, original, mutant));
    }
    {
        let store = SqliteStore::in_memory(1).unwrap();
        let (work_id, e1) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("mx-resume-seed"), NOW).unwrap(),
        );
        force_state(&store, &e1, ExecutionState::Paused);
        let (original, mutant) = pair(req(
            "mx-resume",
            CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id,
                expected_work_version: 1,
                execution_id: e1,
            },
        ));
        cases.push(("resume", store, original, mutant));
    }
    {
        let store = SqliteStore::in_memory(1).unwrap();
        let (work_id, _) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("mx-cancel-seed"), NOW).unwrap(),
        );
        let (original, mutant) = pair(req(
            "mx-cancel",
            CommandBody::Cancel {
                work_id,
                expected_work_version: 1,
                execution_id: None,
            },
        ));
        cases.push(("cancel", store, original, mutant));
    }
    {
        let store = SqliteStore::in_memory(1).unwrap();
        let (work_id, e1) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("mx-ack-seed"), NOW).unwrap(),
        );
        // A paused Execution derives an Attention id the original may name.
        force_state(&store, &e1, ExecutionState::Paused);
        let (original, mutant) = pair(req(
            "mx-ack",
            CommandBody::Acknowledge {
                work_id: Some(work_id.clone()),
                expected_work_version: Some(1),
                attention_id: store
                    .transact(|tx| {
                        let workloop_core::projection::QueryResult::Found { value, .. } =
                            workloop_core::projection::work_detail(tx, &work_id, NOW)?
                        else {
                            panic!("work must exist");
                        };
                        Ok(value.attention[0].attention_id.clone())
                    })
                    .unwrap(),
            },
        ));
        cases.push(("acknowledge", store, original, mutant));
    }
    {
        let store = SqliteStore::in_memory(1).unwrap();
        let (work_id, e1) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("mx-ackmany-seed"), NOW).unwrap(),
        );
        // A paused Execution derives an open Attention the class
        // sweep retires.
        force_state(&store, &e1, ExecutionState::Paused);
        let (original, mutant) = pair(req(
            "mx-ackmany",
            CommandBody::AcknowledgeMany {
                work_id: Some(work_id.clone()),
                expected_work_version: Some(1),
                reason: Some("paused_judgment".into()),
            },
        ));
        cases.push(("acknowledge_many", store, original, mutant));
    }
    {
        let store = SqliteStore::in_memory(1).unwrap();
        let (work_id, _) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("mx-judge-seed"), NOW).unwrap(),
        );
        seed_change(&store, &work_id, "h1", NOW);
        seal_review(&store, &work_id, "h1", &["f1"]);
        let (original, mutant) = pair(judge_request(
            &store,
            "mx-judge",
            &work_id,
            2,
            "h1",
            FindingChoice::Fix,
        ));
        cases.push(("judge_findings", store, original, mutant));
    }
    {
        let store = SqliteStore::in_memory(1).unwrap();
        let (work_id, e1) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("mx-rj-seed"), NOW).unwrap(),
        );
        force_state(&store, &e1, ExecutionState::Paused);
        seed_change(&store, &work_id, "h1", NOW);
        seal_review(&store, &work_id, "h1", &["f1"]);
        accepted(
            &handle_command(
                &store,
                &config(),
                &judge_request(
                    &store,
                    "mx-rj-judge",
                    &work_id,
                    2,
                    "h1",
                    FindingChoice::Accept,
                ),
                NOW,
            )
            .unwrap(),
        );
        let (original, mutant) = pair(release_request("mx-release-judgment", &work_id, 3, "h1"));
        cases.push(("release_judgment", store, original, mutant));
    }
    {
        let store = SqliteStore::in_memory(1).unwrap();
        let (work_id, _) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("mx-extend-seed"), NOW).unwrap(),
        );
        let (original, mutant) = pair(extend_budget("mx-extend", &work_id, 1, 3600, "reason"));
        cases.push(("extend_budget", store, original, mutant));
    }
    {
        let store = SqliteStore::in_memory(1).unwrap();
        let (work_id, _) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("mx-extend-fix-seed"), NOW).unwrap(),
        );
        let (original, mutant) = pair(extend_fix_budget("mx-extend-fix", &work_id, 1, 2, "reason"));
        cases.push(("extend_fix_budget", store, original, mutant));
    }
    {
        let store = SqliteStore::in_memory(1).unwrap();
        let (original, mutant) = pair(adopt("mx-adopt", 'a', "cr-1"));
        cases.push(("adopt", store, original, mutant));
    }
    assert_eq!(cases.len(), 13, "one case per CommandBody kind");

    for (label, store, original, mutant) in cases {
        let first = handle_command(&store, &config(), &original, NOW).unwrap();
        assert!(
            matches!(first, CommandDecision::Accepted { .. }),
            "{label}: the original must be accepted, got {first:?}"
        );
        let seq_before = store.transact(|tx| tx.last_seq()).expect("read last_seq");
        let conflict = handle_command(&store, &config(), &mutant, NOW).unwrap();
        assert_eq!(
            reject_reason(&conflict),
            RejectionCode::IdempotencyConflict,
            "{label}"
        );
        let seq_after = store.transact(|tx| tx.last_seq()).expect("read last_seq");
        assert_eq!(
            seq_before, seq_after,
            "{label}: a conflict rejection allocates no new sequence"
        );
        let replay = handle_command(&store, &config(), &mutant, NOW).unwrap();
        assert_eq!(
            serde_json::to_string(&conflict).unwrap(),
            serde_json::to_string(&replay).unwrap(),
            "{label}: the conflicting payload replays its stored conflict decision"
        );
    }
}

// ---- Head coverage: cancel versions, judgment replay surface,
// launch refusal, and work-scoped completion evidence ----

#[test]
fn cancel_noop_reports_the_stored_version() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("n1"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    // ready → stopping bumps the version once.
    let d = handle_command(
        &store,
        &config(),
        &req(
            "n2",
            CommandBody::Cancel {
                work_id: work_id.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        ),
        NOW,
    )
    .unwrap();
    accepted(&d);
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Stopping);
    // A repeated cancel while already stopping is an accepted no-op: it
    // reports the stored version, never one the commit did not produce.
    let d = handle_command(
        &store,
        &config(),
        &req(
            "n3",
            CommandBody::Cancel {
                work_id: work_id.clone(),
                expected_work_version: 2,
                execution_id: None,
            },
        ),
        NOW,
    )
    .unwrap();
    match &d {
        CommandDecision::Accepted { work_version, .. } => {
            assert_eq!(*work_version, Some(2));
        }
        other => panic!("expected accepted no-op, got {other:?}"),
    }
    let stored = store.transact(|tx| tx.work(&work_id)).unwrap().unwrap();
    assert_eq!(stored.version, 2, "a no-op produced no version bump");
}
/// Regression (#576, v0.4 acceptance r4): a cancel accepted while the
/// Execution is `stopping` under a recorded repair-pause desire is not
/// a no-op — the contract's idempotent no-op covers only the
/// desired=cancel/fail stops already in flight. The operator's kill
/// overrides the in-flight stop: the decision records `desired=cancel`
/// and retires the Work's `pending` host intents in the same
/// transaction, so the writer-gone settle lands `cancelled` — never
/// `paused` with live writes a later drain (post-restart included)
/// fires under the Execution's identity.
#[test]
fn cancel_during_repair_stop_records_cancel_and_retires_pending_intents() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("rs1"), NOW).unwrap());
    // Admission reserves workspace + branch and takes the slot — the
    // holdings the cancelled settle must release.
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some(),
                "admission reserves workspace + branch"
            );
            Ok(())
        })
        .unwrap();
    // Park the Execution mid-stop on a repair desire — what
    // `pause_for_repair` records while writer-stop proof is pending.
    let mut parked = read_execution(&store, &e1);
    let from = parked.state.clone();
    parked.state = ExecutionState::Stopping;
    parked.desired_action = Some(DesiredAction::Pause);
    parked.pause_reason = Some("fix_budget_exhausted".into());
    parked.repair_prerequisites = vec![RepairPrerequisite::OperatorDecision];
    apply_effects(
        &store,
        &[Effect::UpdateExecution {
            execution: parked,
            expected_state: from,
        }],
    );
    // A `pending` write minted before the stop — the republish push a
    // repair hold parks on — plus the pause's own requeue schedule.
    apply_effects(
        &store,
        &[
            Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-rs-pending".into(),
                    work_id: work_id.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: publisher(),
                    action: HostAction::PushRef {
                        branch: format!("work/{}", work_id.0),
                        produced: rev("produced-d04"),
                        expected_prior: None,
                    },
                    payload_digest: "test".into(),
                    status: HostActionStatus::Pending,
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq: 0,
                },
            },
            Effect::InsertRecoveryIntent {
                intent: RecoveryIntent {
                    intent_id: "ri-rs".into(),
                    work_id: work_id.clone(),
                    execution_id: Some(e1.clone()),
                    kind: "requeue".into(),
                    due_at_unix_seconds: 0,
                    generation: 0,
                    evidence_basis: "fix_budget_exhausted".into(),
                    state: RecoveryIntentState::Pending,
                    retirement_reason: None,
                    retirement_generation: None,
                    scheduled_seq: 0,
                },
            },
        ],
    );
    // The operator cancels while the stop is still in flight — a real
    // transition, not a swallowed no-op: `desired=cancel` records with
    // a version bump and the unattempted write tombstones with the
    // decision, never waiting for the terminal record.
    let d = handle_command(
        &store,
        &config(),
        &req(
            "rs2",
            CommandBody::Cancel {
                work_id: work_id.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        ),
        NOW,
    )
    .unwrap();
    match &d {
        CommandDecision::Accepted { work_version, .. } => {
            assert_eq!(*work_version, Some(2), "the override commits a new version");
        }
        other => panic!("expected accepted, got {other:?}"),
    }
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Stopping);
    assert_eq!(
        e.desired_action,
        Some(DesiredAction::Cancel),
        "the operator's kill overrides the in-flight repair stop"
    );
    let status_of = |action_id: &str| {
        store
            .transact(|tx| {
                Ok(tx
                    .action_intents()?
                    .into_iter()
                    .find(|i| i.action_id == action_id)
                    .map(|i| i.status))
            })
            .unwrap()
            .expect("intent exists")
    };
    assert_eq!(
        status_of("act-rs-pending"),
        HostActionStatus::Retired {
            reason: "execution_terminal".into()
        },
        "the unattempted write is tombstoned with the cancel decision"
    );
    // The window the override creates: between the recorded cancel and
    // writer-stop proof the Execution is still `stopping`. A due
    // recovery pass must hold the pause's requeue schedule — firing it
    // mid-stop would be the same leak class this fix closes.
    fire_due_recovery(&store, NOW);
    let held = store
        .transact(|tx| {
            Ok(tx
                .recovery_intents()?
                .into_iter()
                .find(|i| i.intent_id == "ri-rs")
                .map(|i| i.state))
        })
        .unwrap()
        .expect("recovery intent exists");
    assert_eq!(
        held,
        RecoveryIntentState::Pending,
        "the stopping window holds the requeue intent"
    );
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Stopping,
        "a held recovery pass does not disturb the in-flight stop"
    );
    // Writer-stop proof lands the recorded desire — `cancelled`, never
    // `paused` holding live writes.
    workloop_core::work::handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::ProcessState {
                invocation_id: InvocationId("inv-rs".into()),
                process_identity: "1@1".into(),
                state: ProcessStateFact::Exited,
                exit_code: Some(0),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Cancelled);
    assert_eq!(e.terminal_code.as_deref(), Some("cancelled"));
    // The cancelled settle releases what admission reserved and held.
    assert!(
        store.transact(|tx| tx.reservations()).unwrap().is_empty(),
        "the cancelled settle releases the retained reservations"
    );
    assert!(
        store.transact(|tx| tx.slot_holders()).unwrap().is_empty(),
        "the cancelled settle frees the held slot"
    );
    // Post-restart drain safety: the retired write resolves at the
    // gate — it can never fire under the dead Execution's identity.
    assert_eq!(
        gate_intent_write(&store, &work_id, "act-rs-pending", true).unwrap(),
        IntentWriteGate::Resolve
    );
    // The pause's own requeue schedule is tombstoned terminal — it can
    // never requeue the cancelled Execution.
    fire_due_recovery(&store, NOW);
    let intent = store
        .transact(|tx| {
            Ok(tx
                .recovery_intents()?
                .into_iter()
                .find(|i| i.intent_id == "ri-rs"))
        })
        .unwrap()
        .expect("recovery intent exists");
    assert_eq!(intent.state, RecoveryIntentState::Retired);
}
/// Contract: a cancel accepted while the Execution is `stopping` under
/// a recorded `fail` desire is an idempotent no-op — the failure cause
/// is retained and the stop continues (lifecycle.md). `pending` writes
/// stay live until the terminal record: the drain's gate refuses them
/// under the non-live parent, so the writer-gone settle retires them
/// in the same commit rather than draining them (#453).
#[test]
fn cancel_during_fail_stop_is_idempotent_noop() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("fs1"), NOW).unwrap());
    let mut parked = read_execution(&store, &e1);
    parked.state = ExecutionState::Stopping;
    parked.desired_action = Some(DesiredAction::Fail);
    apply_effects(
        &store,
        &[Effect::UpdateExecution {
            execution: parked,
            expected_state: ExecutionState::Queued,
        }],
    );
    apply_effects(
        &store,
        &[Effect::InsertHostActionIntent {
            intent: HostActionIntent {
                action_id: "act-fs-pending".into(),
                work_id: work_id.clone(),
                host: host(),
                repository: repo(),
                role: ActorRole::Publication,
                actor: publisher(),
                action: HostAction::PushRef {
                    branch: format!("work/{}", work_id.0),
                    produced: rev("produced-f00"),
                    expected_prior: None,
                },
                payload_digest: "test".into(),
                status: HostActionStatus::Pending,
                authenticated_actor: None,
                effects: vec![],
                created_seq: 0,
            },
        }],
    );
    let d = handle_command(
        &store,
        &config(),
        &req(
            "fs2",
            CommandBody::Cancel {
                work_id: work_id.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        ),
        NOW,
    )
    .unwrap();
    match &d {
        CommandDecision::Accepted { work_version, .. } => {
            assert_eq!(
                *work_version,
                Some(1),
                "an idempotent no-op reports the stored version"
            );
        }
        other => panic!("expected accepted no-op, got {other:?}"),
    }
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.desired_action,
        Some(DesiredAction::Fail),
        "the recorded failure cause is retained"
    );
    assert_eq!(
        store
            .transact(|tx| tx.work(&work_id))
            .unwrap()
            .unwrap()
            .version,
        1,
        "a no-op produced no version bump"
    );
    let status = store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .find(|i| i.action_id == "act-fs-pending")
                .map(|i| i.status))
        })
        .unwrap()
        .expect("intent exists");
    assert_eq!(
        status,
        HostActionStatus::Pending,
        "outstanding effects drain before the terminal record under desired=fail"
    );
}
/// Regression (#453 verdict): a `pending` intent under a `stopping`
/// Execution with a recorded `fail` desire can never be attempted —
/// the drain's admission gate refuses it under the non-live parent —
/// so it must not defer the writer-gone settle. The terminal commit
/// lands `failed`, retires the unattempted intent in the same
/// transaction, and releases the slot/reservations/claims
/// (lifecycle.md rule 6); deferring on it would wedge the Execution
/// in `stopping` forever.
#[test]
fn fail_stop_settles_and_retires_an_unattemptable_pending_intent() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("fw1"), NOW).unwrap());
    // Admission reserves workspace + branch and takes the slot — the
    // holdings the failed settle must release.
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some(),
                "admission reserves workspace + branch"
            );
            Ok(())
        })
        .unwrap();
    // The exhaustion-stop shape: `stopping` + `desired=fail` + the
    // recorded cause as the runtime-limit/automatic-time sweep records
    // it — unlike a cancel decision, that transition does not retire
    // `pending` intents.
    let mut parked = read_execution(&store, &e1);
    let from = parked.state.clone();
    parked.state = ExecutionState::Stopping;
    parked.desired_action = Some(DesiredAction::Fail);
    parked.stop_cause = Some("automatic_time_exhausted".into());
    apply_effects(
        &store,
        &[Effect::UpdateExecution {
            execution: parked,
            expected_state: from,
        }],
    );
    apply_effects(
        &store,
        &[
            Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-fw-pending".into(),
                    work_id: work_id.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: publisher(),
                    action: HostAction::PushRef {
                        branch: format!("work/{}", work_id.0),
                        produced: rev("produced-f0w"),
                        expected_prior: None,
                    },
                    payload_digest: "test".into(),
                    status: HostActionStatus::Pending,
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq: 0,
                },
            },
            // An active issue claim the failed settle must release.
            Effect::InsertIssueClaims {
                work_id: work_id.clone(),
                issues: vec![issue(453)],
            },
        ],
    );
    // Writer-stop proof: the only outstanding intent is a `pending`
    // write the drain can never attempt under the non-live parent —
    // nothing defers the recorded failure.
    workloop_core::work::handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::ProcessState {
                invocation_id: InvocationId("inv-fw".into()),
                process_identity: "1@1".into(),
                state: ProcessStateFact::Exited,
                exit_code: Some(0),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Failed,
        "an unattemptable pending intent never wedges the settle"
    );
    assert_eq!(e.terminal_code.as_deref(), Some("automatic_time_exhausted"));
    let outcome = e.outcome.as_ref().expect("a terminal outcome");
    assert_eq!(outcome.code.as_deref(), Some("automatic_time_exhausted"));
    assert_eq!(
        outcome.detail.as_deref(),
        Some("writer stop proven; recorded failure"),
        "the detail names the stop mechanism; the code carries the cause"
    );
    let status = store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .find(|i| i.action_id == "act-fw-pending")
                .map(|i| i.status))
        })
        .unwrap();
    assert_eq!(
        status,
        Some(HostActionStatus::Retired {
            reason: "execution_terminal".into()
        }),
        "the terminal commit retires the unattempted write (rule 6)"
    );
    assert!(
        store.transact(|tx| tx.reservations()).unwrap().is_empty(),
        "the failed settle releases the retained reservations"
    );
    assert!(
        store.transact(|tx| tx.slot_holders()).unwrap().is_empty(),
        "the failed settle frees the held slot"
    );
    assert_eq!(
        store.transact(|tx| tx.issue_claim(&issue(453))).unwrap(),
        None,
        "the failed settle releases the Work's issue claims"
    );
}

/// #864 fixture: a submitted Work (no request minted) with one
/// writerless `stopping` Execution holding its slot, both reservations
/// and one issue claim.
fn writerless_stopping_fixture(store: &SqliteStore, key: &str) -> (WorkId, ExecutionId) {
    let (work_id, e1) =
        accepted_with_execution(&handle_command(store, &config(), &submit(key), NOW).unwrap());
    let work = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .expect("work exists");
    let mut effects = vec![Effect::ClaimSlot {
        execution_id: e1.clone(),
    }];
    for resource in workloop_core::work::work_resources(&work) {
        effects.push(Effect::InsertReservation {
            reservation: ResourceReservation {
                resource_key: resource.key(),
                resource,
                holder: ReservationHolder::Execution {
                    execution_id: e1.clone(),
                },
                expires_at_unix_seconds: None,
            },
        });
    }
    effects.push(Effect::InsertIssueClaims {
        work_id: work_id.clone(),
        issues: vec![issue(864)],
    });
    let mut parked = read_execution(store, &e1);
    let from = parked.state.clone();
    parked.state = ExecutionState::Stopping;
    parked.desired_action = Some(DesiredAction::Fail);
    parked.stop_cause = Some("automatic_time_exhausted".into());
    effects.push(Effect::UpdateExecution {
        execution: parked,
        expected_state: from,
    });
    apply_effects(store, &effects);
    (work_id, e1)
}

/// #864: the sweep is the level-triggered owner of the writerless stop:
/// a `stopping` Execution with no request or Invocation row settles
/// `failed` under its recorded stop_cause, releases its slot,
/// reservations and claim, and a following sweep finds no stopping row.
#[test]
fn writerless_stopping_execution_settles_on_sweep_864() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_work_id, e1) = writerless_stopping_fixture(&store, "wl864");
    assert!(
        store
            .transact(|tx| tx.requests_for_execution(&e1))
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .transact(|tx| tx.invocations_for_execution(&e1))
            .unwrap()
            .is_empty()
    );
    assert_eq!(store.transact(|tx| tx.slot_holders()).unwrap().len(), 1);
    assert_eq!(store.transact(|tx| tx.reservations()).unwrap().len(), 2);
    assert!(
        store
            .transact(|tx| tx.issue_claim(&issue(864)))
            .unwrap()
            .is_some()
    );

    let report = sweep(&store, &config(), NOW).unwrap();
    assert_eq!(report.terminal_failures, 1, "{report:?}");
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Failed);
    assert_eq!(e.terminal_code.as_deref(), Some("automatic_time_exhausted"));
    assert_eq!(
        e.outcome.as_ref().and_then(|o| o.code.as_deref()),
        Some("automatic_time_exhausted")
    );
    assert!(store.transact(|tx| tx.slot_holders()).unwrap().is_empty());
    assert!(store.transact(|tx| tx.reservations()).unwrap().is_empty());
    assert_eq!(
        store.transact(|tx| tx.issue_claim(&issue(864))).unwrap(),
        None
    );

    let next = sweep(&store, &config(), NOW + 1).unwrap();
    assert_eq!(
        next.examined, 0,
        "the terminal row is no longer listed: {next:?}"
    );
    assert_eq!(next.terminal_failures, 0);
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Failed);
    assert!(store.transact(|tx| tx.slot_holders()).unwrap().is_empty());
}

/// #864/INV-003: the writerless settle still defers on a blocking outbox
/// obligation — an `unknown` host action keeps a zero-row stopping
/// Execution in `stopping` with its slot, reservations and claim held.
#[test]
fn writerless_stopping_settles_defer_on_blocking_outbox_864() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = writerless_stopping_fixture(&store, "wl864out");
    apply_effects(
        &store,
        &[Effect::InsertHostActionIntent {
            intent: HostActionIntent {
                action_id: "act-wl864-unknown".into(),
                work_id,
                host: host(),
                repository: repo(),
                role: ActorRole::Publication,
                actor: publisher(),
                action: HostAction::PushRef {
                    branch: "work/wl864".into(),
                    produced: rev("produced-wl864"),
                    expected_prior: None,
                },
                payload_digest: "test".into(),
                status: HostActionStatus::Unknown {
                    reason: "transport lost".into(),
                },
                authenticated_actor: None,
                effects: vec![],
                created_seq: 0,
            },
        }],
    );
    let report = sweep(&store, &config(), NOW).unwrap();
    assert_eq!(report.terminal_failures, 0, "{report:?}");
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Stopping);
    assert_eq!(store.transact(|tx| tx.slot_holders()).unwrap().len(), 1);
    assert_eq!(store.transact(|tx| tx.reservations()).unwrap().len(), 2);
    assert!(
        store
            .transact(|tx| tx.issue_claim(&issue(864)))
            .unwrap()
            .is_some()
    );
}

/// #864 guard: an Invocation row — even with no request row — is a
/// writer record, so the writerless sweep settle must skip it and keep
/// the stopping Execution and its slot held.
#[test]
fn stopping_with_unresolved_writer_is_not_settled_by_sweep_864() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config(), &submit("wl864inv"), NOW).unwrap(),
    );
    store
        .transact(|tx| {
            tx.apply(&Effect::ClaimSlot {
                execution_id: e1.clone(),
            })
        })
        .unwrap();
    apply_effects(
        &store,
        &[Effect::InsertInvocation {
            invocation: recorded_invocation(&e1, "inv-wl864"),
        }],
    );
    let mut parked = read_execution(&store, &e1);
    let from = parked.state.clone();
    parked.state = ExecutionState::Stopping;
    parked.desired_action = Some(DesiredAction::Fail);
    parked.stop_cause = Some("automatic_time_exhausted".into());
    apply_effects(
        &store,
        &[Effect::UpdateExecution {
            execution: parked,
            expected_state: from,
        }],
    );
    assert!(
        store
            .transact(|tx| tx.requests_for_execution(&e1))
            .unwrap()
            .is_empty(),
        "the fixture has no request row"
    );
    assert_eq!(
        store
            .transact(|tx| tx.invocations_for_execution(&e1))
            .unwrap()
            .len(),
        1
    );

    let report = sweep(&store, &config(), NOW).unwrap();
    assert_eq!(report.terminal_failures, 0, "{report:?}");
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Stopping);
    assert_eq!(store.transact(|tx| tx.slot_holders()).unwrap().len(), 1);
}

/// #864 data finding: a terminal writerless settle must clear a stale
/// deferral row exactly like `fail_terminal` and the other terminal
/// settles — a terminal Execution is never a deferred one, and the
/// capacity Query must not keep surfacing the old stall explanation.
#[test]
fn writerless_terminal_settle_clears_stale_deferral_864() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_work_id, e1) = writerless_stopping_fixture(&store, "wl864def");
    apply_effects(
        &store,
        &[Effect::RecordDeferral {
            execution_id: e1.clone(),
            reason: "capacity_exhausted".into(),
            diagnostic: "stale stall explanation".into(),
        }],
    );
    assert!(
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .any(|d| d.execution_id == e1)
    );

    let report = sweep(&store, &config(), NOW).unwrap();
    assert_eq!(report.terminal_failures, 1, "{report:?}");
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Failed);
    assert!(
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .all(|d| d.execution_id != e1),
        "a terminal Execution is never a deferred one"
    );
}

/// #816: a `fail` stop intent recorded without a cause — a row
/// predating `stop_cause`, or a `stopping` record that never named one
/// — still settles `failed`, but the terminal code keeps `stopped`,
/// the unknown-provenance code, rather than inventing a cause.
#[test]
fn a_causeless_fail_stop_settles_with_the_unknown_provenance_code() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("fw2"), NOW).unwrap());
    let mut parked = read_execution(&store, &e1);
    let from = parked.state.clone();
    parked.state = ExecutionState::Stopping;
    parked.desired_action = Some(DesiredAction::Fail);
    apply_effects(
        &store,
        &[Effect::UpdateExecution {
            execution: parked,
            expected_state: from,
        }],
    );
    workloop_core::work::handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::ProcessState {
                invocation_id: InvocationId("inv-fw2".into()),
                process_identity: "1@1".into(),
                state: ProcessStateFact::Exited,
                exit_code: Some(0),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Failed);
    assert_eq!(
        e.terminal_code.as_deref(),
        Some("stopped"),
        "no recorded cause means no invented provenance"
    );
    assert_eq!(
        e.outcome.as_ref().and_then(|o| o.code.as_deref()),
        Some("stopped")
    );
}
/// #816: the work-wide automatic-time mint records its cause on the
/// stop intent, and the writer-stop settle reports the cause — not the
/// stop mechanism — as the terminal code the production checkup lost.
#[test]
fn the_automatic_time_sweep_carries_its_cause_through_the_stop() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ate1"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some(),
                "admission puts the Execution on a live lane"
            );
            Ok(())
        })
        .unwrap();
    let limit = WorkPolicy::default().automatic_time_limit_seconds as i64;
    store
        .transact(|tx| {
            let mut usage = tx
                .work_usage(&work_id)?
                .unwrap_or_else(|| WorkUsage::new(&work_id));
            usage.first_dispatch_unix_seconds = Some(NOW - limit - 60);
            tx.apply(&Effect::UpdateWorkUsage { usage })
        })
        .unwrap();
    let report = sweep(&store, &config(), NOW).unwrap();
    assert_eq!(report.stops_recorded, 1);
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Stopping);
    assert_eq!(e.desired_action, Some(DesiredAction::Fail));
    assert_eq!(
        e.stop_cause.as_deref(),
        Some("automatic_time_exhausted"),
        "the mint records the typed cause on the intent"
    );
    workloop_core::work::handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::ProcessState {
                invocation_id: InvocationId("inv-ate1".into()),
                process_identity: "1@1".into(),
                state: ProcessStateFact::Exited,
                exit_code: Some(0),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Failed);
    assert_eq!(e.terminal_code.as_deref(), Some("automatic_time_exhausted"));
    let outcome = e.outcome.as_ref().expect("a terminal outcome");
    assert_eq!(outcome.code.as_deref(), Some("automatic_time_exhausted"));
    assert_eq!(
        outcome.detail.as_deref(),
        Some("writer stop proven; recorded failure")
    );
    assert_eq!(e.stop_cause, None, "the settle consumes the intent's cause");
    // A replayed exit report is inert — the recorded outcome stands.
    let recorded_seq = outcome.recorded_seq;
    workloop_core::work::handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::ProcessState {
                invocation_id: InvocationId("inv-ate1".into()),
                process_identity: "1@1".into(),
                state: ProcessStateFact::Exited,
                exit_code: Some(0),
            },
            observed_unix_seconds: NOW + 5,
        },
        NOW + 5,
    )
    .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.terminal_code.as_deref(), Some("automatic_time_exhausted"));
    assert_eq!(
        e.outcome.as_ref().map(|o| o.recorded_seq),
        Some(recorded_seq),
        "a replayed stop proof never rewrites the recorded outcome"
    );
}
/// #816: the per-Execution runtime bound records its own cause through
/// the same stop — `runtime_budget_exhausted`, not the mechanism.
#[test]
fn the_runtime_sweep_carries_its_cause_through_the_stop() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("rtb1"), NOW).unwrap());
    let mut running = read_execution(&store, &e1);
    let from = running.state.clone();
    running.state = ExecutionState::Running;
    running.started_seq = Some(1);
    running.started_unix_seconds = Some(NOW - running.budget.runtime_limit_seconds as i64 - 60);
    apply_effects(
        &store,
        &[Effect::UpdateExecution {
            execution: running,
            expected_state: from,
        }],
    );
    let report = sweep(&store, &config(), NOW).unwrap();
    assert_eq!(report.stops_recorded, 1);
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Stopping);
    assert_eq!(
        e.stop_cause.as_deref(),
        Some("runtime_budget_exhausted"),
        "the runtime mint records its own typed cause"
    );
    workloop_core::work::handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::ProcessState {
                invocation_id: InvocationId("inv-rtb1".into()),
                process_identity: "1@1".into(),
                state: ProcessStateFact::Exited,
                exit_code: Some(0),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Failed);
    assert_eq!(e.terminal_code.as_deref(), Some("runtime_budget_exhausted"));
}
/// #816: an unverifiable writer mid-stop moves the Execution to
/// `uncertain` keeping the recorded intent — and its cause — so a
/// later stop proof still settles on the recorded reason.
#[test]
fn an_uncertain_fail_stop_keeps_its_recorded_cause() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("unc1"), NOW).unwrap());
    let mut parked = read_execution(&store, &e1);
    let from = parked.state.clone();
    parked.state = ExecutionState::Stopping;
    parked.desired_action = Some(DesiredAction::Fail);
    parked.stop_cause = Some("automatic_time_exhausted".into());
    apply_effects(
        &store,
        &[Effect::UpdateExecution {
            execution: parked,
            expected_state: from,
        }],
    );
    workloop_core::work::handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::ProcessState {
                invocation_id: InvocationId("inv-unc1".into()),
                process_identity: "1@1".into(),
                state: ProcessStateFact::Unknown,
                exit_code: None,
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Uncertain);
    assert_eq!(
        e.stop_cause.as_deref(),
        Some("automatic_time_exhausted"),
        "the recorded cause follows the intent through uncertainty"
    );
    workloop_core::work::handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::ProcessState {
                invocation_id: InvocationId("inv-unc1".into()),
                process_identity: "1@1".into(),
                state: ProcessStateFact::Exited,
                exit_code: Some(0),
            },
            observed_unix_seconds: NOW + 5,
        },
        NOW + 5,
    )
    .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Failed);
    assert_eq!(e.terminal_code.as_deref(), Some("automatic_time_exhausted"));
}
/// #816: the recorded cause is durable — a store restart between the
/// stop intent and the writer-gone proof settles on the same recorded
/// cause, not a re-derived or forgotten one.
#[test]
fn a_recorded_stop_cause_survives_a_store_restart() {
    let root = std::env::temp_dir().join(format!("workloop-stop-cause-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let db = root.join("store.db");
    let e1;
    {
        let store = SqliteStore::open(&db, 1).unwrap();
        let (_work_id, e1_) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("rsc1"), NOW).unwrap(),
        );
        e1 = e1_;
        let mut parked = read_execution(&store, &e1);
        let from = parked.state.clone();
        parked.state = ExecutionState::Stopping;
        parked.desired_action = Some(DesiredAction::Fail);
        parked.stop_cause = Some("automatic_time_exhausted".into());
        apply_effects(
            &store,
            &[Effect::UpdateExecution {
                execution: parked,
                expected_state: from,
            }],
        );
    }
    let store = SqliteStore::open(&db, 1).expect("the recorded intent reopens");
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.stop_cause.as_deref(),
        Some("automatic_time_exhausted"),
        "the recorded cause is durable across a restart"
    );
    workloop_core::work::handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::ProcessState {
                invocation_id: InvocationId("inv-rsc1".into()),
                process_identity: "1@1".into(),
                state: ProcessStateFact::Exited,
                exit_code: Some(0),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Failed);
    assert_eq!(
        e.terminal_code.as_deref(),
        Some("automatic_time_exhausted"),
        "the settle reports the durably recorded cause"
    );
    let _ = std::fs::remove_dir_all(&root);
}
/// A repeat cancel while the first cancel's stop is still resolving is
/// the same contractual idempotent no-op as `desired=fail`: no version
/// bump, and the recorded `cancel` desire is retained (lifecycle.md).
#[test]
fn cancel_during_cancel_stop_is_idempotent_noop() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("cs1"), NOW).unwrap());
    let mut parked = read_execution(&store, &e1);
    parked.state = ExecutionState::Stopping;
    parked.desired_action = Some(DesiredAction::Cancel);
    apply_effects(
        &store,
        &[Effect::UpdateExecution {
            execution: parked,
            expected_state: ExecutionState::Queued,
        }],
    );
    let d = handle_command(
        &store,
        &config(),
        &req(
            "cs2",
            CommandBody::Cancel {
                work_id: work_id.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        ),
        NOW,
    )
    .unwrap();
    match &d {
        CommandDecision::Accepted { work_version, .. } => {
            assert_eq!(
                *work_version,
                Some(1),
                "a repeat cancel is an idempotent no-op"
            );
        }
        other => panic!("expected accepted no-op, got {other:?}"),
    }
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.desired_action,
        Some(DesiredAction::Cancel),
        "the in-flight cancel's desire is retained"
    );
}
/// An `unknown{attempt_started}` intent — an effect that may already
/// have landed — is never tombstoned by the cancel: it stays
/// reconcilable and keeps the terminal settle deferred until its
/// receipt lands (lifecycle.md rule 6).
#[test]
fn cancel_during_repair_stop_keeps_unknown_reconcilable() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("uk1"), NOW).unwrap());
    let mut parked = read_execution(&store, &e1);
    parked.state = ExecutionState::Stopping;
    parked.desired_action = Some(DesiredAction::Pause);
    parked.pause_reason = Some("fix_budget_exhausted".into());
    parked.repair_prerequisites = vec![RepairPrerequisite::OperatorDecision];
    apply_effects(
        &store,
        &[Effect::UpdateExecution {
            execution: parked,
            expected_state: ExecutionState::Queued,
        }],
    );
    apply_effects(
        &store,
        &[Effect::InsertHostActionIntent {
            intent: HostActionIntent {
                action_id: "act-uk-inflight".into(),
                work_id: work_id.clone(),
                host: host(),
                repository: repo(),
                role: ActorRole::Publication,
                actor: publisher(),
                action: HostAction::PushRef {
                    branch: format!("work/{}", work_id.0),
                    produced: rev("produced-a1"),
                    expected_prior: None,
                },
                payload_digest: "test".into(),
                status: HostActionStatus::Unknown {
                    reason: "attempt_started".into(),
                },
                authenticated_actor: None,
                effects: vec![],
                created_seq: 0,
            },
        }],
    );
    let d = handle_command(
        &store,
        &config(),
        &req(
            "uk2",
            CommandBody::Cancel {
                work_id: work_id.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        ),
        NOW,
    )
    .unwrap();
    accepted(&d);
    let e = read_execution(&store, &e1);
    assert_eq!(e.desired_action, Some(DesiredAction::Cancel));
    let status_of = |action_id: &str| {
        store
            .transact(|tx| {
                Ok(tx
                    .action_intents()?
                    .into_iter()
                    .find(|i| i.action_id == action_id)
                    .map(|i| i.status))
            })
            .unwrap()
            .expect("intent exists")
    };
    assert_eq!(
        status_of("act-uk-inflight"),
        HostActionStatus::Unknown {
            reason: "attempt_started".into()
        },
        "a possibly-landed effect stays reconcilable — never retired"
    );
    let exit = || Observation {
        delivery: None,
        subject_work_id: None,
        subject_execution_id: Some(e1.clone()),
        fact: ObservationFact::ProcessState {
            invocation_id: InvocationId("inv-uk".into()),
            process_identity: "1@1".into(),
            state: ProcessStateFact::Exited,
            exit_code: Some(0),
        },
        observed_unix_seconds: NOW,
    };
    // Writer-stop proof arrives, but the outstanding effect defers the
    // terminal settle — a cancellation is not recorded while a write
    // may still be reconciled.
    workloop_core::work::handle_observation(&store, &config(), &exit(), NOW).unwrap();
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Stopping,
        "the terminal record waits on the outstanding effect"
    );
    apply_effects(
        &store,
        &[Effect::UpdateHostActionIntent {
            action_id: "act-uk-inflight".into(),
            status: HostActionStatus::Applied,
            authenticated_actor: Some(publisher()),
            effects: vec![],
        }],
    );
    workloop_core::work::handle_observation(&store, &config(), &exit(), NOW).unwrap();
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Cancelled,
        "the reconciled effect lets the recorded cancel settle"
    );
}
#[test]
fn cancel_queued_releases_the_resumed_executions_reservations() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("n4"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    // Pause retains the workspace/branch claims; resume requeues the
    // Execution still holding them.
    force_state(&store, &e1, ExecutionState::Paused);
    accepted(
        &handle_command(
            &store,
            &config(),
            &req(
                "n5",
                CommandBody::Resume {
                    override_invariant: None,
                    rationale: None,
                    note: None,
                    work_id: work_id.clone(),
                    expected_work_version: 1,
                    execution_id: e1.clone(),
                },
            ),
            NOW,
        )
        .unwrap(),
    );
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Queued);
    // Cancelling the requeued Execution must release its retained claims —
    // execution-held reservations have no TTL.
    let d = handle_command(
        &store,
        &config(),
        &req(
            "n6",
            CommandBody::Cancel {
                work_id: work_id.clone(),
                expected_work_version: 2,
                execution_id: None,
            },
        ),
        NOW,
    )
    .unwrap();
    accepted(&d);
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Cancelled);
    let reservations = store.transact(|tx| tx.reservations()).unwrap();
    assert!(
        reservations.is_empty(),
        "cancelled execution released its reservations"
    );
    let slots = store.transact(|tx| tx.slot_holders()).unwrap();
    assert!(
        slots.is_empty(),
        "cancelled execution released its capacity slot"
    );
}
#[test]
fn judgments_bind_to_the_recorded_head() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("j1"), NOW).unwrap());
    let judge = |key: &str, head: &str, version: u64| {
        handle_command(
            &store,
            &config(),
            &req(
                key,
                CommandBody::JudgeFindings {
                    work_id: work_id.clone(),
                    expected_work_version: version,
                    expected_head: rev(head),
                    decisions: occurrence_ids(&store, &work_id)
                        .into_iter()
                        .map(|occurrence_id| FindingDecision {
                            occurrence_id,
                            choice: FindingChoice::Accept,
                            rationale: Some("accepted".into()),
                        })
                        .collect(),
                },
            ),
            NOW,
        )
        .unwrap()
    };
    let release = |key: &str, head: &str, version: u64| {
        handle_command(
            &store,
            &config(),
            &release_request(key, &work_id, version, head),
            NOW,
        )
        .unwrap()
    };
    // Nothing observed to judge against: an unverifiable head is a
    // source-unavailable rejection, not a stale one.
    assert_eq!(
        reject_reason(&judge("j2", "sha-x", 1)),
        RejectionCode::SourceUnavailable
    );
    seed_change(&store, &work_id, "sha-x", NOW);
    // A judgment for a different head than the recorded one is stale.
    assert_eq!(
        reject_reason(&judge("j3", "sha-old", 1)),
        RejectionCode::StaleHead
    );
    // The current-head judgment is recorded against the sealed round.
    seal_review(&store, &work_id, "sha-x", &["f1"]);
    accepted(&judge("j4", "sha-x", 2));
    force_state(&store, &e1, ExecutionState::Paused);
    // The head moved under the recorded judgment: releasing it is stale.
    seed_head(&store, &work_id, "sha-y", NOW + 10);
    assert_eq!(
        reject_reason(&release("j5", "sha-x", 3)),
        RejectionCode::StaleHead
    );
    // The new head has no sealed round yet — the recorded round is for the
    // old target, so the gate stays shut as stale.
    assert_eq!(
        reject_reason(&release("j6", "sha-y", 3)),
        RejectionCode::StaleHead
    );
    // A sealed round and judgment on the current head lets release
    // requeue the Execution.
    seal_review(&store, &work_id, "sha-y", &["f2"]);
    accepted(&judge("j7", "sha-y", 4));
    accepted(&release("j8", "sha-y", 5));
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Queued);
}
#[test]
fn repeated_idempotency_conflict_replays_the_saved_decision() {
    let store = SqliteStore::in_memory(1).unwrap();
    handle_command(&store, &config(), &submit("k9"), NOW).unwrap();
    let mut other = submit("k9");
    if let CommandBody::Submit { intent, .. } = &mut other.body {
        *intent = "different intent".into();
    }
    let first = handle_command(&store, &config(), &other, NOW).unwrap();
    assert_eq!(reject_reason(&first), RejectionCode::IdempotencyConflict);
    // The identical conflict delivered again must replay the durable
    // conflict decision, not hit the decision-table uniqueness index.
    let second = handle_command(&store, &config(), &other, NOW).unwrap();
    assert_eq!(
        serde_json::to_string(&first).unwrap(),
        serde_json::to_string(&second).unwrap()
    );
}
#[test]
fn resumed_execution_reuses_its_own_reservations() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("rr1"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    // A paused Execution retains its workspace/branch claims and its
    // invocation counter; resume requeues the same Execution.
    force_state(&store, &e1, ExecutionState::Paused);
    accepted(
        &handle_command(
            &store,
            &config(),
            &req(
                "rr2",
                CommandBody::Resume {
                    override_invariant: None,
                    rationale: None,
                    note: None,
                    work_id,
                    expected_work_version: 1,
                    execution_id: e1.clone(),
                },
            ),
            NOW,
        )
        .unwrap(),
    );
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some(),
                "self-held reservations must not defer re-admission"
            );
            Ok(())
        })
        .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Ready);
    assert_eq!(e.invocations_used, 2);
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(requests.len(), 2, "one durable request per attempt");
    assert_ne!(requests[0].request_id, requests[1].request_id);
}
#[test]
fn invocation_budget_exhaustion_is_a_committed_failure() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.budget.max_invocations = 1;
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &cfg, &submit("b1"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &cfg, &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    force_state(&store, &e1, ExecutionState::Paused);
    accepted(
        &handle_command(
            &store,
            &cfg,
            &req(
                "b2",
                CommandBody::Resume {
                    override_invariant: None,
                    rationale: None,
                    note: None,
                    work_id,
                    expected_work_version: 1,
                    execution_id: e1.clone(),
                },
            ),
            NOW,
        )
        .unwrap(),
    );
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &cfg, &e1, NOW)?.is_none());
            Ok(())
        })
        .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Failed);
    assert_eq!(
        e.terminal_code.as_deref(),
        Some("invocation_budget_exhausted")
    );
}
// ---- Observations: launch refusal (docs/lifecycle.md: `ready` → paused) ----

fn recorded_invocation(eid: &ExecutionId, id: &str) -> Invocation {
    Invocation {
        id: InvocationId(id.into()),
        request_id: format!("{}:inv:0", eid.0),
        execution_id: eid.clone(),
        role: InvocationRole::Coding,
        state: InvocationState::Prepared,
        process_identity: None,
        required_artifacts: vec![],
        evidence_refs: vec![],
        descendants: vec![],
    }
}

/// The durable produce record completing a writer's `Present`
/// artifact fact: the acknowledged handoff is what commits the
/// writer's produced revision — facts alone leave it in flight
/// (Stage C, M01).
fn durable_handoff(store: &SqliteStore, w: &WorkId, eid: &ExecutionId, invocation: &Invocation) {
    for required in &invocation.required_artifacts {
        apply_effects(
            store,
            &[Effect::UpsertHandoff {
                handoff: ArtifactHandoff {
                    artifact_id: format!("{}/{}", invocation.id.0, required.kind),
                    invocation_id: invocation.id.clone(),
                    request_id: invocation.request_id.clone(),
                    work_id: w.clone(),
                    execution_id: eid.clone(),
                    base: "base-sha".into(),
                    produced: Some("artifact-digest".into()),
                    manifest_digest: Some("manifest-digest".into()),
                    state: HandoffState::Acknowledged,
                    invalid_reason: None,
                    attempt: 0,
                    verification_placement: None,
                    recorded_seq: 0,
                },
                expected_seq: 0,
            }],
        );
    }
}

/// The invariant lane's own durable record: a completed read-only
/// check Invocation after the producing one — the publish gate and
/// completion both require it.
fn recorded_check_invocation(eid: &ExecutionId, id: &str) -> Invocation {
    Invocation {
        id: InvocationId(id.into()),
        request_id: format!("{}:inv:check", eid.0),
        execution_id: eid.clone(),
        role: InvocationRole::InvariantCheck,
        state: InvocationState::Done,
        process_identity: None,
        required_artifacts: vec![],
        evidence_refs: vec![],
        descendants: vec![],
    }
}

/// The check Invocation's own process evidence: the publish and
/// completion gates count only a proven `Exited{0}` — a `Done` record
/// alone is resolved-but-unproven.
fn check_exit_observation(eid: &ExecutionId, check_id: &str) -> Observation {
    Observation {
        delivery: None,
        subject_work_id: None,
        subject_execution_id: Some(eid.clone()),
        fact: ObservationFact::ProcessState {
            invocation_id: InvocationId(check_id.into()),
            process_identity: String::new(),
            state: ProcessStateFact::Exited,
            exit_code: Some(0),
        },
        observed_unix_seconds: NOW,
    }
}

fn launch_refused(store: &SqliteStore, eid: &ExecutionId, invocation_id: &InvocationId) {
    workloop_core::work::handle_observation(
        store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(eid.clone()),
            fact: ObservationFact::LaunchRefused {
                invocation_id: invocation_id.clone(),
                reason: "spawn refused before any process existed".into(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}
#[test]
fn launch_refused_parks_a_ready_execution_and_resolves_the_invocation() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("lr1"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    let inv = recorded_invocation(&e1, "inv-lr1");
    apply_effects(
        &store,
        &[Effect::InsertInvocation {
            invocation: inv.clone(),
        }],
    );
    launch_refused(&store, &e1, &inv.id);

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert_eq!(
        e.pause_reason.as_deref(),
        Some("repair: launch refused before spawn")
    );
    let (holders, reservations, invs) = store
        .transact(|tx| {
            Ok((
                tx.slot_holders()?.len(),
                tx.reservations()?.len(),
                tx.invocations_for_execution(&e1)?,
            ))
        })
        .unwrap();
    assert_eq!(holders, 0, "the slot is released for repair");
    assert_eq!(
        reservations, 2,
        "writer reservations stay held while paused"
    );
    assert_eq!(invs[0].state, InvocationState::Abandoned, "no process ran");
}

#[test]
fn late_launch_refusal_never_overwrites_a_stopping_execution() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("lr2"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    let inv = recorded_invocation(&e1, "inv-lr2");
    apply_effects(
        &store,
        &[Effect::InsertInvocation {
            invocation: inv.clone(),
        }],
    );
    // Cancel wins the race with the spawn attempt.
    accepted(
        &handle_command(
            &store,
            &config(),
            &req(
                "lr2-cancel",
                CommandBody::Cancel {
                    work_id: w.clone(),
                    expected_work_version: 1,
                    execution_id: None,
                },
            ),
            NOW,
        )
        .unwrap(),
    );
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Stopping);

    launch_refused(&store, &e1, &inv.id);

    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Stopping,
        "a late refusal must not park a stopping Execution in paused"
    );
    assert_eq!(e.desired_action, Some(DesiredAction::Cancel));
    let (holders, invs) = store
        .transact(|tx| Ok((tx.slot_holders()?.len(), tx.invocations_for_execution(&e1)?)))
        .unwrap();
    assert_eq!(holders, 1, "the slot stays held until the stop settles");
    assert_eq!(
        invs[0].state,
        InvocationState::Abandoned,
        "the refusal still resolves the never-started writer"
    );
}

#[test]
fn late_launch_refusal_never_resurrects_a_terminal_execution() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("lr3"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Cancelled);

    launch_refused(&store, &e1, &InvocationId("inv-lr3".into()));

    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Cancelled,
        "a terminal Execution is not resurrected to paused"
    );
    assert_eq!(e.terminal_code.as_deref(), Some("setup"));
    assert!(e.outcome.is_some(), "the recorded outcome survives");
}

/// Seed `next_role` the way a `fix` disposition's release judgment
/// leaves it, then run the ordinary admission seam.
fn admit_judged_role(
    store: &SqliteStore,
    config: &WorkloopConfig,
    eid: &ExecutionId,
    role: InvocationRole,
) {
    let mut seeded = read_execution(store, eid);
    seeded.next_role = Some(role);
    apply_effects(
        store,
        &[Effect::UpdateExecution {
            execution: seeded.clone(),
            expected_state: seeded.state.clone(),
        }],
    );
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, config, eid, NOW)?.is_some(),
                "the judged role admits"
            );
            Ok(())
        })
        .unwrap();
}

/// The supervisor abandons a refused Invocation in its own transaction
/// before reporting `LaunchRefused` — the refusal observation always
/// lands on an already-resolved writer.
fn abandon_invocation(store: &SqliteStore, invocation: &Invocation) {
    let mut next = invocation.clone();
    next.state = InvocationState::Abandoned;
    apply_effects(
        store,
        &[Effect::UpdateInvocation {
            invocation: next,
            expected_state: invocation.state.clone(),
        }],
    );
}

/// A launch proven never to have spawned hands back the role-scoped
/// account the attempt's admission charged: the Work-wide fix account
/// refunds so a re-issued dispatch is charged exactly once, while the
/// minted request still counts against the invocation-attempt bound.
/// Issue #447.
#[test]
fn launch_refused_refunds_the_fix_account() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config, &submit("lr-fix"), NOW).unwrap());
    admit_judged_role(&store, &config, &e1, InvocationRole::Fix);

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Ready);
    assert_eq!(e.invocations_used, 1);
    assert_eq!(e.next_role, None, "admission consumed the judged role");
    let refused_rid = format!("{}:inv:0", e1.0);
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(requests[0].role, InvocationRole::Fix);
    assert_eq!(requests[0].request_id, refused_rid);
    let usage = store.transact(|tx| tx.work_usage(&w)).unwrap().unwrap();
    assert_eq!(
        usage.fix_invocations_used, 1,
        "admission charged the fix account"
    );

    let mut inv = recorded_invocation(&e1, "inv-lr-fix");
    inv.role = InvocationRole::Fix;
    inv.request_id = refused_rid.clone();
    apply_effects(
        &store,
        &[Effect::InsertInvocation {
            invocation: inv.clone(),
        }],
    );
    // The supervisor abandons the refused Invocation in its own
    // transaction before the refusal observation lands.
    abandon_invocation(&store, &inv);
    launch_refused(&store, &e1, &inv.id);

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert_eq!(
        e.invocations_used, 1,
        "the minted request still counts against the attempt bound"
    );
    let usage = store.transact(|tx| tx.work_usage(&w)).unwrap().unwrap();
    assert_eq!(
        usage.fix_invocations_used, 0,
        "a launch that never spawned refunds the fix account"
    );

    // A second, distinct refusal delivery on the paused Execution is a
    // no-op — the refund cannot decrement twice.
    let mut dup = recorded_invocation(&e1, "inv-lr-fix-dup");
    dup.role = InvocationRole::Fix;
    dup.request_id = format!("{}:inv:dup", e1.0);
    apply_effects(
        &store,
        &[Effect::InsertInvocation {
            invocation: dup.clone(),
        }],
    );
    launch_refused(&store, &e1, &dup.id);
    let usage = store.transact(|tx| tx.work_usage(&w)).unwrap().unwrap();
    assert_eq!(
        usage.fix_invocations_used, 0,
        "a refusal landing on a paused Execution refunds nothing more"
    );
}

/// The refused attempt's recorded role re-arms as `next_role`, so a
/// `resume` re-issues the judged role — a Fix pinned to the produced
/// head — instead of degrading to a Coding request pinned to base.
/// Issue #448.
#[test]
fn launch_refused_rearms_the_judged_role_for_resume() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config, &submit("lr-role"), NOW).unwrap());
    admit_judged_role(&store, &config, &e1, InvocationRole::Fix);
    let refused_rid = format!("{}:inv:0", e1.0);

    let mut inv = recorded_invocation(&e1, "inv-lr-role");
    inv.role = InvocationRole::Fix;
    inv.request_id = refused_rid.clone();
    apply_effects(
        &store,
        &[Effect::InsertInvocation {
            invocation: inv.clone(),
        }],
    );
    abandon_invocation(&store, &inv);
    launch_refused(&store, &e1, &inv.id);

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert_eq!(
        e.next_role,
        Some(InvocationRole::Fix),
        "the refused attempt's role re-arms for resume"
    );

    // Resume re-issues the judged role: the fresh request is a Fix and
    // the account is charged exactly once for it — the cascading
    // Coding request pinned to base never happens.
    let version = store.transact(|tx| tx.work(&w)).unwrap().unwrap().version;
    let d = handle_command(
        &store,
        &config,
        &req(
            "lr-role-resume",
            CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: w.clone(),
                expected_work_version: version,
                execution_id: e1.clone(),
            },
        ),
        NOW,
    )
    .unwrap();
    accepted(&d);
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config, &e1, NOW + 10)?.is_some(),
                "the resumed Execution readmits"
            );
            Ok(())
        })
        .unwrap();
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    let reissued = requests
        .iter()
        .find(|r| r.request_id != refused_rid)
        .expect("a fresh request was minted");
    assert_eq!(
        reissued.role,
        InvocationRole::Fix,
        "resume re-issues the judged role, not Coding"
    );
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.invocations_used, 2,
        "the re-issue counts as a new attempt"
    );
    let usage = store.transact(|tx| tx.work_usage(&w)).unwrap().unwrap();
    assert_eq!(
        usage.fix_invocations_used, 1,
        "the re-issued dispatch charges the refunded account once"
    );
}

/// #867: a workspace-preparation launch refusal is a pre-spawn
/// `LaunchRefused`: the Fix role account refunds exactly once, the
/// charged invocation-attempt counter stays counted, and resume mints
/// a fresh request id under the re-armed Fix role.
#[test]
fn issue_867_workspace_preparation_refusal_refunds_the_fix_account_once_and_mints_a_new_request_id()
{
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let (w, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("lr-ws-prep-867"), NOW).unwrap(),
    );
    admit_judged_role(&store, &config, &e1, InvocationRole::Fix);
    let refused_rid = format!("{}:inv:0", e1.0);
    let e = read_execution(&store, &e1);
    assert_eq!(e.invocations_used, 1);
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&w))
            .unwrap()
            .unwrap()
            .fix_invocations_used,
        1,
        "admission charged the fix account"
    );

    let mut inv = recorded_invocation(&e1, "inv-lr-ws-prep-867");
    inv.role = InvocationRole::Fix;
    inv.request_id = refused_rid.clone();
    apply_effects(
        &store,
        &[Effect::InsertInvocation {
            invocation: inv.clone(),
        }],
    );
    abandon_invocation(&store, &inv);
    workloop_core::work::handle_observation(
        &store,
        &config,
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::LaunchRefused {
                invocation_id: inv.id.clone(),
                reason: "workspace preparation refused: missing base: base object is not \
                         present in the source; refresh failed at fetch_refs: exit 128: \
                         fatal: origin unreachable"
                    .into(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert_eq!(
        e.invocations_used, 1,
        "the workspace-preparation refusal keeps the attempt charged"
    );
    assert_eq!(e.next_role, Some(InvocationRole::Fix));
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&w))
            .unwrap()
            .unwrap()
            .fix_invocations_used,
        0,
        "the refused Fix attempt refunds its role account"
    );

    let version = store.transact(|tx| tx.work(&w)).unwrap().unwrap().version;
    let d = handle_command(
        &store,
        &config,
        &req(
            "lr-ws-prep-867-resume",
            CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: w.clone(),
                expected_work_version: version,
                execution_id: e1.clone(),
            },
        ),
        NOW,
    )
    .unwrap();
    accepted(&d);
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config, &e1, NOW + 10)?.is_some(),
                "the resumed Execution readmits"
            );
            Ok(())
        })
        .unwrap();
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    let reissued = requests
        .iter()
        .find(|r| r.request_id != refused_rid)
        .expect("resume mints a fresh request id");
    assert_eq!(reissued.role, InvocationRole::Fix);
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.invocations_used, 2,
        "the resumed attempt gets a fresh request id and charges a new attempt"
    );
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&w))
            .unwrap()
            .unwrap()
            .fix_invocations_used,
        1,
        "the re-issued dispatch charges the refunded account exactly once"
    );
}

/// The same refund for a refused dispatch: the request was minted but
/// never materialized a body, so its role's charge comes back.
#[test]
fn dispatch_refused_refunds_the_judged_role() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config, &submit("dr-fix"), NOW).unwrap());
    admit_judged_role(&store, &config, &e1, InvocationRole::Fix);
    let refused_rid = format!("{}:inv:0", e1.0);
    let usage = store.transact(|tx| tx.work_usage(&w)).unwrap().unwrap();
    assert_eq!(usage.fix_invocations_used, 1);

    workloop_core::work::handle_observation(
        &store,
        &config,
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::DispatchRefused {
                request_id: refused_rid.clone(),
                code: "request.body_missing".into(),
                detail: "no durable v2 request body".into(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert_eq!(
        e.next_role,
        Some(InvocationRole::Fix),
        "the refused request's role re-arms for resume"
    );
    let usage = store.transact(|tx| tx.work_usage(&w)).unwrap().unwrap();
    assert_eq!(
        usage.fix_invocations_used, 0,
        "a refused materialization refunds the request's charge"
    );

    // Resume re-issues the judged role here too — a dispatch refusal
    // is the same refused attempt, so the fresh request is a Fix.
    let version = store.transact(|tx| tx.work(&w)).unwrap().unwrap().version;
    let d = handle_command(
        &store,
        &config,
        &req(
            "dr-fix-resume",
            CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: w.clone(),
                expected_work_version: version,
                execution_id: e1.clone(),
            },
        ),
        NOW,
    )
    .unwrap();
    accepted(&d);
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config, &e1, NOW + 10)?.is_some(),
                "the resumed Execution readmits"
            );
            Ok(())
        })
        .unwrap();
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    let reissued = requests
        .iter()
        .find(|r| r.request_id != refused_rid)
        .expect("a fresh request was minted");
    assert_eq!(
        reissued.role,
        InvocationRole::Fix,
        "resume re-issues the judged role, not Coding"
    );
    let usage = store.transact(|tx| tx.work_usage(&w)).unwrap().unwrap();
    assert_eq!(
        usage.fix_invocations_used, 1,
        "the re-issued dispatch charges the refunded account once"
    );
}

/// The review-round ledger refunds on a refused dispatch the same way:
/// the refused review request burns no round and its role re-arms.
#[test]
fn dispatch_refused_refunds_the_review_round_ledger() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = budget_config(3, 1);
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config, &submit("dr-rv"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued_role(
                    tx,
                    &config,
                    &e1,
                    InvocationRole::Review,
                    NOW
                )?
                .is_some()
            );
            Ok(())
        })
        .unwrap();
    let refused_rid = format!("{}:inv:0", e1.0);
    assert_eq!(read_execution(&store, &e1).review_rounds_used, 1);

    workloop_core::work::handle_observation(
        &store,
        &config,
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::DispatchRefused {
                request_id: refused_rid,
                code: "request.body_missing".into(),
                detail: "no durable v2 request body".into(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert_eq!(
        e.review_rounds_used, 0,
        "a refused dispatch refunds the review round"
    );
    assert_eq!(e.next_role, Some(InvocationRole::Review));

    // The refunded bound admits again — without the refund a
    // max_review_rounds=1 Execution would fail terminally here.
    let version = store.transact(|tx| tx.work(&w)).unwrap().unwrap().version;
    let d = handle_command(
        &store,
        &config,
        &req(
            "dr-rv-resume",
            CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: w,
                expected_work_version: version,
                execution_id: e1.clone(),
            },
        ),
        NOW,
    )
    .unwrap();
    accepted(&d);
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config, &e1, NOW + 10)?.is_some(),
                "the refunded review round admits again"
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(read_execution(&store, &e1).review_rounds_used, 1);
}

/// A refusal delivered for a non-Ready Execution refunds nothing and
/// restores no role — terminal state is never resurrected and the
/// accounts never double-refund.
#[test]
fn late_launch_refusal_refunds_nothing_on_a_terminal_execution() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config, &submit("lr-term"), NOW).unwrap());
    admit_judged_role(&store, &config, &e1, InvocationRole::Fix);
    let mut inv = recorded_invocation(&e1, "inv-lr-term");
    inv.role = InvocationRole::Fix;
    apply_effects(
        &store,
        &[Effect::InsertInvocation {
            invocation: inv.clone(),
        }],
    );
    force_state(&store, &e1, ExecutionState::Cancelled);
    abandon_invocation(&store, &inv);

    launch_refused(&store, &e1, &inv.id);

    let usage = store.transact(|tx| tx.work_usage(&w)).unwrap().unwrap();
    assert_eq!(
        usage.fix_invocations_used, 1,
        "a terminal Execution keeps the charge standing"
    );
}

/// The review-round ledger refunds the same way a refused review
/// launch burns no round, and the re-armed role lets the refunded
/// bound admit again.
#[test]
fn launch_refused_refunds_the_review_round_ledger() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = budget_config(3, 1);
    let (_w, e1) =
        accepted_with_execution(&handle_command(&store, &config, &submit("lr-rv"), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued_role(
                    tx,
                    &config,
                    &e1,
                    InvocationRole::Review,
                    NOW
                )?
                .is_some()
            );
            Ok(())
        })
        .unwrap();
    let mut inv = recorded_invocation(&e1, "inv-lr-rv");
    inv.role = InvocationRole::Review;
    apply_effects(
        &store,
        &[Effect::InsertInvocation {
            invocation: inv.clone(),
        }],
    );
    abandon_invocation(&store, &inv);
    launch_refused(&store, &e1, &inv.id);

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert_eq!(e.review_rounds_used, 0, "the refused round refunds");
    assert_eq!(e.next_role, Some(InvocationRole::Review));

    // The refunded bound admits again — without the refund a
    // max_review_rounds=1 Execution would fail terminally here.
    let version = store
        .transact(|tx| tx.work(&e.work_id))
        .unwrap()
        .unwrap()
        .version;
    let d = handle_command(
        &store,
        &config,
        &req(
            "lr-rv-resume",
            CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: e.work_id.clone(),
                expected_work_version: version,
                execution_id: e1.clone(),
            },
        ),
        NOW,
    )
    .unwrap();
    accepted(&d);
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config, &e1, NOW + 10)?.is_some(),
                "the refunded review round admits again"
            );
            Ok(())
        })
        .unwrap();
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(
        requests
            .iter()
            .filter(|r| r.role == InvocationRole::Review)
            .count(),
        2,
        "both review requests are recorded, the re-issued one charged"
    );
    assert_eq!(read_execution(&store, &e1).review_rounds_used, 1);
}

/// A refusal re-delivered under a fresh delivery id — the delivery
/// dedupe is per delivery, not per attempt — for an Invocation that
/// already resolved refunds nothing during a later `ready` window: the
/// charge belongs to the live attempt now, not the resolved one.
#[test]
fn a_stale_launch_refusal_during_a_new_ready_window_never_refunds_twice() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let (w, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("lr-stale"), NOW).unwrap(),
    );
    admit_judged_role(&store, &config, &e1, InvocationRole::Fix);

    let mut inv = recorded_invocation(&e1, "inv-lr-stale");
    inv.role = InvocationRole::Fix;
    inv.request_id = format!("{}:inv:0", e1.0);
    apply_effects(
        &store,
        &[Effect::InsertInvocation {
            invocation: inv.clone(),
        }],
    );
    abandon_invocation(&store, &inv);
    launch_refused(&store, &e1, &inv.id);
    let usage = store.transact(|tx| tx.work_usage(&w)).unwrap().unwrap();
    assert_eq!(usage.fix_invocations_used, 0, "the first refusal refunds");

    // Resume mints and charges a fresh attempt — the Execution is
    // `ready` again with a live request.
    let version = store.transact(|tx| tx.work(&w)).unwrap().unwrap().version;
    let d = handle_command(
        &store,
        &config,
        &req(
            "lr-stale-resume",
            CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: w.clone(),
                expected_work_version: version,
                execution_id: e1.clone(),
            },
        ),
        NOW,
    )
    .unwrap();
    accepted(&d);
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config, &e1, NOW + 10)?.is_some(),
                "the resumed Execution readmits"
            );
            Ok(())
        })
        .unwrap();
    let usage = store.transact(|tx| tx.work_usage(&w)).unwrap().unwrap();
    assert_eq!(
        usage.fix_invocations_used, 1,
        "the live attempt carries the charge"
    );

    // The stale re-delivery still resolves nothing new: the Invocation
    // is already abandoned, so the live attempt's charge stands.
    launch_refused(&store, &e1, &inv.id);
    let usage = store.transact(|tx| tx.work_usage(&w)).unwrap().unwrap();
    assert_eq!(
        usage.fix_invocations_used, 1,
        "a stale refusal never refunds the live attempt's charge"
    );
}

/// A Review dispatch refused because the target-branch revision has
/// not been observed yet waits for the next `branch_state` observation
/// instead of pausing for an operator decision; repeated admission
/// while unobserved mints nothing, and the next observation admits a
/// fresh Review request automatically.
#[test]
fn target_unobserved_review_refusal_waits_for_observation() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = budget_config(10, 5);
    let (w, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("target-wait"), NOW).unwrap(),
    );
    seed_change(&store, &w, "h1", NOW);
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued_role(
                    tx,
                    &config,
                    &e1,
                    InvocationRole::Review,
                    NOW,
                )?
                .is_some()
            );
            Ok(())
        })
        .unwrap();
    let refused_rid = format!("{}:inv:0", e1.0);
    assert_eq!(read_execution(&store, &e1).review_rounds_used, 1);

    handle_observation(
        &store,
        &config,
        &Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::DispatchRefused {
                request_id: refused_rid.clone(),
                code: "request.target_unobserved".into(),
                detail: "the target-branch revision is not yet observed".into(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    apply_effects(
        &store,
        &[Effect::MarkRequestConsumed {
            request_id: refused_rid.clone(),
        }],
    );

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Waiting, "{e:?}");
    assert_eq!(e.waiting_reason, Some(WaitingReason::TargetObservation));
    assert_eq!(e.next_role, Some(InvocationRole::Review));
    assert_eq!(
        e.review_rounds_used, 0,
        "the refused Review attempt refunds its round charge"
    );
    assert!(
        e.repair_prerequisites.is_empty(),
        "a transient target observation is not an operator decision: {e:?}"
    );
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "the refused request is consumed and no replacement mints before the observation"
    );
    let decisions = store.transact(|tx| tx.recovery_decisions(&w)).unwrap();
    let wait = decisions
        .iter()
        .rev()
        .find(|d| d.classification == "target_observation_wait")
        .expect("the bounded wait decision is recorded");
    assert_eq!(wait.execution_id.as_ref(), Some(&e1));
    assert_eq!(wait.prerequisites, vec![]);
    let signature: serde_json::Value =
        serde_json::from_str(wait.signature.as_deref().unwrap()).unwrap();
    assert_eq!(
        signature
            .get("deadline_unix_seconds")
            .and_then(|v| v.as_i64()),
        Some(NOW + config.policy.target_observation_wait_seconds as i64)
    );
    assert_eq!(
        signature.get("branch").and_then(|v| v.as_str()),
        Some("main")
    );

    // Any admission attempt while the revision is still unobserved
    // leaves the wait intact and mints nothing.
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config, &e1, NOW + 1)?.is_none(),
                "no Review request mints while the target revision is unobserved"
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Waiting);
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty()
    );

    // The next source refresh's BranchState observation releases the
    // wait and admits a fresh Review request without any operator action.
    emit_branch_state(&store, &w, "r-target", NOW + 2);
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Ready, "{e:?}");
    assert_eq!(e.waiting_reason, None);
    assert_eq!(e.next_role, None);
    assert_eq!(e.review_rounds_used, 1);
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(pending.len(), 1, "{pending:?}");
    assert_eq!(pending[0].request_id, format!("{}:inv:1", e1.0));
    assert_eq!(pending[0].role, InvocationRole::Review);
    let decisions = store.transact(|tx| tx.recovery_decisions(&w)).unwrap();
    assert!(
        decisions
            .iter()
            .any(|d| d.classification == "target_observation_resolved"),
        "the resolved wait records its closure: {decisions:?}"
    );
}

/// The target-observation wait is bounded: if no `branch_state`
/// observation arrives by the Work's wait deadline, the timed sweep
/// escalates the Execution to an operator decision.
#[test]
fn target_observation_wait_deadline_escalates_to_operator() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut config = budget_config(10, 5);
    config.policy.target_observation_wait_seconds = 30;
    let (w, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("target-timeout"), NOW).unwrap(),
    );
    seed_change(&store, &w, "h1", NOW);
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued_role(
                    tx,
                    &config,
                    &e1,
                    InvocationRole::Review,
                    NOW,
                )?
                .is_some()
            );
            Ok(())
        })
        .unwrap();
    let refused_rid = format!("{}:inv:0", e1.0);
    handle_observation(
        &store,
        &config,
        &Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::DispatchRefused {
                request_id: refused_rid.clone(),
                code: "request.target_unobserved".into(),
                detail: "the target-branch revision is not yet observed".into(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    apply_effects(
        &store,
        &[Effect::MarkRequestConsumed {
            request_id: refused_rid,
        }],
    );

    sweep(&store, &config, NOW + 29).unwrap();
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Waiting,
        "the wait holds inside its deadline"
    );

    sweep(&store, &config, NOW + 30).unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
    assert!(
        e.pause_reason
            .as_deref()
            .is_some_and(|r| r.contains("target-branch revision")),
        "the pause names the unobserved target-branch revision: {:?}",
        e.pause_reason
    );
    let decisions = store.transact(|tx| tx.recovery_decisions(&w)).unwrap();
    assert!(
        decisions.iter().any(|d| {
            d.classification == "target_observation_timeout"
                && d.execution_id.as_ref() == Some(&e1)
                && d.prerequisites == vec![RepairPrerequisite::OperatorDecision]
        }),
        "the timeout decision records the operator escalation: {decisions:?}"
    );
}

/// A genuine target-head move still keeps the existing
/// `request.head_stale` refusal and operator pause, and a later
/// target-branch observation never resumes it automatically.
#[test]
fn moved_target_head_refusal_keeps_operator_pause() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = budget_config(10, 5);
    let (w, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("target-moved"), NOW).unwrap(),
    );
    seed_change(&store, &w, "h1", NOW);
    emit_branch_state(&store, &w, "r1", NOW + 1);
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued_role(
                    tx,
                    &config,
                    &e1,
                    InvocationRole::Review,
                    NOW + 1,
                )?
                .is_some()
            );
            Ok(())
        })
        .unwrap();
    let refused_rid = format!("{}:inv:0", e1.0);
    handle_observation(
        &store,
        &config,
        &Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::DispatchRefused {
                request_id: refused_rid.clone(),
                code: "request.head_stale".into(),
                detail: "the current target head h2 moved past the produced commit h1 \
                         the workspace pins"
                    .into(),
            },
            observed_unix_seconds: NOW + 2,
        },
        NOW + 2,
    )
    .unwrap();
    apply_effects(
        &store,
        &[Effect::MarkRequestConsumed {
            request_id: refused_rid,
        }],
    );
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
    assert_ne!(e.waiting_reason, Some(WaitingReason::TargetObservation));
    let decisions = store.transact(|tx| tx.recovery_decisions(&w)).unwrap();
    assert!(
        !decisions
            .iter()
            .any(|d| d.classification == "target_observation_wait"),
        "a genuine head move never enters the target-observation wait: {decisions:?}"
    );

    emit_branch_state(&store, &w, "r2", NOW + 3);
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "a later revision observation does not silently resume the operator hold: {e:?}"
    );
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty()
    );
}

/// While a Review waits for the target-branch observation, its armed
/// review arm still owns the head so coverage does not re-arm a
/// duplicate review or burn the per-change arm bound.
#[test]
fn armed_review_stays_outstanding_while_target_observation_waits() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = budget_config(10, 5);
    let (w, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("target-wait-arm"), NOW).unwrap(),
    );
    seed_change(&store, &w, "h1", NOW);
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued_role(
                    tx,
                    &config,
                    &e1,
                    InvocationRole::Review,
                    NOW,
                )?
                .is_some()
            );
            Ok(())
        })
        .unwrap();
    let refused_rid = format!("{}:inv:0", e1.0);
    handle_observation(
        &store,
        &config,
        &Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::DispatchRefused {
                request_id: refused_rid.clone(),
                code: "request.target_unobserved".into(),
                detail: "the target-branch revision is not yet observed".into(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    apply_effects(
        &store,
        &[Effect::MarkRequestConsumed {
            request_id: refused_rid.clone(),
        }],
    );
    apply_effects(
        &store,
        &[Effect::UpsertReviewArm {
            arm: workloop_core::arm::ReviewArm {
                arm_id: "arm-target-wait".into(),
                change: change(),
                event_head: rev("h1"),
                resolved_head: Some(rev("h1")),
                source: workloop_core::arm::ArmSource::Reconciler,
                author: None,
                delivery: None,
                emitted_at_unix_seconds: Some(NOW),
                source_branch: None,
                target_branch: Some("main".into()),
                base: None,
                target_revision: None,
                state: workloop_core::arm::ArmState::Armed,
                hold_reason: None,
                bound_work_id: Some(w.clone()),
                bound_execution_id: Some(e1.clone()),
                deferred_since_unix_seconds: None,
                revisit_count: 0,
                next_revisit_unix_seconds: None,
                last_head_update_unix_seconds: NOW,
                recorded_seq: 0,
                armed_seq: Some(1),
                armed_execution_id: Some(e1.clone()),
                armed_request_id: Some(refused_rid),
                closed_reason: None,
            },
            expected_seq: 0,
        }],
    );
    let coverage = store
        .transact(|tx| {
            workloop_core::coverage::classify_coverage(
                tx,
                &change(),
                &rev("h1"),
                Some(&w),
                &config,
                NOW + 1,
            )
        })
        .unwrap();
    assert!(
        matches!(coverage, workloop_core::coverage::CoverageClass::Covered),
        "the waiting review still covers the head: {coverage:?}"
    );
}

/// The dispatch-refusal twin: the durable request row outlives its
/// attempt, so a stale re-delivery naming the old request id must not
/// refund the live attempt's charge.
#[test]
fn a_stale_dispatch_refusal_during_a_new_ready_window_never_refunds_twice() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let (w, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("dr-stale"), NOW).unwrap(),
    );
    admit_judged_role(&store, &config, &e1, InvocationRole::Fix);
    let stale_rid = format!("{}:inv:0", e1.0);

    workloop_core::work::handle_observation(
        &store,
        &config,
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::DispatchRefused {
                request_id: stale_rid.clone(),
                code: "request.body_missing".into(),
                detail: "no durable v2 request body".into(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let usage = store.transact(|tx| tx.work_usage(&w)).unwrap().unwrap();
    assert_eq!(usage.fix_invocations_used, 0, "the first refusal refunds");

    let version = store.transact(|tx| tx.work(&w)).unwrap().unwrap().version;
    let d = handle_command(
        &store,
        &config,
        &req(
            "dr-stale-resume",
            CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: w.clone(),
                expected_work_version: version,
                execution_id: e1.clone(),
            },
        ),
        NOW,
    )
    .unwrap();
    accepted(&d);
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config, &e1, NOW + 10)?.is_some(),
                "the resumed Execution readmits"
            );
            Ok(())
        })
        .unwrap();
    let usage = store.transact(|tx| tx.work_usage(&w)).unwrap().unwrap();
    assert_eq!(usage.fix_invocations_used, 1);

    workloop_core::work::handle_observation(
        &store,
        &config,
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::DispatchRefused {
                request_id: stale_rid,
                code: "request.body_missing".into(),
                detail: "no durable v2 request body".into(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let usage = store.transact(|tx| tx.work_usage(&w)).unwrap().unwrap();
    assert_eq!(
        usage.fix_invocations_used, 1,
        "a refusal naming an earlier request never refunds the live attempt"
    );
}

/// Work-scoped observation delivery: the fact types that name only the
/// Work still resolve the current Execution for assessment.
fn emit_work_fact(store: &SqliteStore, w: &WorkId, fact: ObservationFact) {
    workloop_core::work::handle_observation(
        store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: None,
            fact,
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}

/// Record an observation as a durable fact WITHOUT running ingest
/// assessment — the fixture equivalent of evidence that completed
/// through a path that never triggered `assess` (a deduplicated or
/// lost delivery, a command-side decision, a producer gap).
fn record_unassessed_observation(store: &SqliteStore, w: &WorkId, fact: ObservationFact) {
    apply_effects(
        store,
        &[Effect::InsertObservation {
            observation: Observation {
                delivery: None,
                subject_work_id: Some(w.clone()),
                subject_execution_id: None,
                fact,
                observed_unix_seconds: NOW,
            },
        }],
    );
}

fn positive_assessment(head: &str) -> ObservationFact {
    ObservationFact::Assessment {
        invocation_id: None,
        target: target(head),
        set_digest: "invariants".into(),
        complete: true,
        items: vec![AssessmentItem {
            id: "inv-1".into(),
            verdict: AssessmentVerdict::Positive,
            refs: vec![],
        }],
    }
}

/// Durable state one positive `Assessment` short of completion: the
/// applied publish intents, the Done coding Invocation with its
/// artifact evidence, the invariant-check Invocation with proven
/// `Exited{0}`, and the ingested head/check/review facts sealing the
/// current-target round. `key` keeps Invocation and action ids unique
/// per Work. The Execution is left `waiting` — the wedge state the
/// sweep re-assessment tests build on.
fn seed_completion_evidence_minus_assessment(
    store: &SqliteStore,
    w: &WorkId,
    eid: &ExecutionId,
    key: &str,
) {
    force_state(store, eid, ExecutionState::Waiting);
    let coding_id = format!("{key}-coding");
    let check_id = format!("{key}-check");
    let mut invocation = recorded_invocation(eid, &coding_id);
    invocation.state = InvocationState::Done;
    invocation.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }];
    let mut check = recorded_invocation(eid, &check_id);
    check.role = InvocationRole::InvariantCheck;
    check.state = InvocationState::Done;
    check.request_id = format!("{}:inv:1", eid.0);
    let producing = invocation.clone();
    apply_effects(
        store,
        &[
            Effect::InsertInvocation { invocation },
            // The invariant lane also requires the check's own durable
            // Invocation: a completed `invariant_check` recorded after
            // the producing Invocation, declaring no workspace
            // artifacts — plus its proven `Exited{0}` process evidence.
            Effect::InsertInvocation { invocation: check },
            Effect::InsertObservation {
                observation: check_exit_observation(eid, &check_id),
            },
            // The artifact evidence for the required artifact.
            Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: None,
                    subject_execution_id: Some(eid.clone()),
                    fact: ObservationFact::Artifact {
                        invocation_id: InvocationId(coding_id),
                        required_artifact: "artifact.json".into(),
                        state: ArtifactFact::Present {
                            digest: "artifact-digest".into(),
                        },
                    },
                    observed_unix_seconds: NOW,
                },
            },
        ],
    );
    durable_handoff(store, w, eid, &producing);
    seed_publish_and_lane_evidence(store, w, eid, key);
}

/// The publish receipts and lane-evidence half of
/// `seed_completion_evidence_minus_assessment`, for fixtures that
/// place their own writer set: the applied intents, the opened-change
/// receipt, and the head's check/review facts — everything completion
/// requires except the producing writer's artifact and the final
/// assessment.
fn seed_publish_and_lane_evidence(store: &SqliteStore, w: &WorkId, eid: &ExecutionId, key: &str) {
    // Completion requires the applied publish intents for the Work.
    for (action_id, action) in [
        (
            format!("act-{key}-push"),
            HostAction::PushRef {
                branch: format!("work/{}", w.0),
                produced: rev("artifact-digest"),
                expected_prior: None,
            },
        ),
        (
            format!("act-{key}-open"),
            HostAction::OpenChangeRequest {
                source_branch: format!("work/{}", w.0),
                target_branch: "main".into(),
                title: key.into(),
                body: String::new(),
            },
        ),
    ] {
        apply_effects(
            store,
            &[Effect::InsertHostActionIntent {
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
            }],
        );
    }
    // The opened-change receipt `current_target` derives from.
    emit_work_fact(
        store,
        w,
        ObservationFact::HostActionResult {
            action_id: format!("act-{key}-open"),
            authenticated_actor: Some(publisher()),
            status: HostActionStatus::Applied,
            effects: vec![NormalizedEffectFact::ChangeOpened {
                change: change(),
                head: rev("sha-1"),
                source_branch: format!("work/{}", w.0),
                target_branch: "main".into(),
            }],
        },
    );
    emit_work_fact(
        store,
        w,
        ObservationFact::ChangeHead {
            change: change(),
            head: rev("sha-1"),
        },
    );
    emit_work_fact(
        store,
        w,
        ObservationFact::Check {
            change: change(),
            head: rev("sha-1"),
            check_id: "ci".into(),
            producer: publisher(),
            conclusion: CheckConclusion::Success,
        },
    );
    assert_eq!(
        read_execution(store, eid).state,
        ExecutionState::Waiting,
        "checks alone are not completion evidence"
    );
    emit_work_fact(
        store,
        w,
        ObservationFact::Review {
            target: target("sha-1"),
            source: "rev".into(),
            source_revision: None,
            completeness: Completeness::Complete,
            occurrences: vec![],
        },
    );
    assert_eq!(
        read_execution(store, eid).state,
        ExecutionState::Waiting,
        "the invariant lane still needs a positive assessment"
    );
}

#[test]
fn work_scoped_check_and_review_evidence_completes_the_work() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("sc1"), NOW).unwrap());
    seed_completion_evidence_minus_assessment(&store, &w, &e1, "sc1");
    // A delivery that names only the Work: the fact type makes the
    // execution subject optional, and it must still be assessed.
    emit_work_fact(&store, &w, positive_assessment("sha-1"));
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Succeeded,
        "work-scoped check + review + assessment evidence completes the Work"
    );
    let outcome = e.outcome.expect("completion records an outcome");
    assert_eq!(outcome.code.as_deref(), Some("succeeded"));
    assert!(
        outcome
            .detail
            .as_deref()
            .is_some_and(|d| d.contains("sha-1")),
        "the verified head is preserved: {:?}",
        outcome.detail
    );
    // Further work-scoped deliveries against the terminal Work are inert.
    emit_work_fact(&store, &w, positive_assessment("sha-1"));
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Succeeded);
}

/// #187: completion is no longer edge-triggered on observation ingest.
/// A Waiting Execution whose recorded evidence already satisfies every
/// gate settles `succeeded` on the timed sweep — the level-triggered
/// fallback for evidence that completed without a new observation (a
/// deduplicated or lost delivery, a command-side decision, a producer
/// gap).
#[test]
fn sweep_reassessment_settles_a_waiting_execution_whose_evidence_completed_off_path() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ra1"), NOW).unwrap());
    seed_completion_evidence_minus_assessment(&store, &w, &e1, "ra1");
    // The final gate fact lands as a durable record with no ingest
    // assessment — the wedge state the issue describes.
    record_unassessed_observation(&store, &w, positive_assessment("sha-1"));
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Waiting,
        "no observation means no ingest assessment — the wedge"
    );

    let report = sweep(&store, &config(), NOW).unwrap();
    assert_eq!(report.completed, 1, "{report:?}");
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Succeeded);
    assert_eq!(
        e.outcome.as_ref().and_then(|o| o.code.as_deref()),
        Some("succeeded")
    );
}

/// Insert a superseded writer — resolved `Done` after its replacement
/// was admitted — carrying one stale artifact `fact` bound to its own
/// Invocation identity, evidence no later observation can supersede
/// under that identity.
fn superseded_done_writer(store: &SqliteStore, eid: &ExecutionId, key: &str, fact: ArtifactFact) {
    let mut stale = recorded_invocation(eid, &format!("{key}-stale"));
    stale.state = InvocationState::Done;
    stale.request_id = format!("{}:inv:stale", eid.0);
    stale.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: None,
    }];
    apply_effects(
        store,
        &[
            Effect::InsertInvocation { invocation: stale },
            Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: None,
                    subject_execution_id: Some(eid.clone()),
                    fact: ObservationFact::Artifact {
                        invocation_id: InvocationId(format!("{key}-stale")),
                        required_artifact: "artifact.json".into(),
                        state: fact,
                    },
                    observed_unix_seconds: NOW,
                },
            },
        ],
    );
}

/// A superseded writer's declared artifact set is stale exactly like
/// its evidence (WC-REV-01): the collision it recorded can never be
/// re-reported under its own identity, so holding the completion gate
/// on its required set would park the Execution in `waiting` until the
/// runtime bound — never succeeding on the current writer's complete
/// evidence, never failing with `artifact_unfulfillable`.
#[test]
fn a_superseded_writers_unsatisfied_required_set_never_blocks_completion() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("sup1"), NOW).unwrap());
    superseded_done_writer(
        &store,
        &e1,
        "sup1",
        ArtifactFact::Unfulfillable {
            reason: "workspace-root artifact.json is tracked repository content".into(),
        },
    );
    // The current writer's complete evidence set: its own `Present`
    // artifact, the publish receipts, and the lane evidence.
    seed_completion_evidence_minus_assessment(&store, &w, &e1, "sup1");
    emit_work_fact(&store, &w, positive_assessment("sha-1"));
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Succeeded,
        "the superseded writer's unsatisfiable declared set is stale evidence, not a live obligation: {e:?}"
    );
}

/// The same waiver covers every stale terminal fact class: a
/// superseded writer whose latest fact is `Missing` is just as
/// unrefreshable under its own identity — recovery reports under the
/// CURRENT writer — so its declared set cannot gate either.
#[test]
fn a_superseded_writers_missing_fact_never_blocks_completion() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("sup2"), NOW).unwrap());
    superseded_done_writer(&store, &e1, "sup2", ArtifactFact::Missing);
    seed_completion_evidence_minus_assessment(&store, &w, &e1, "sup2");
    emit_work_fact(&store, &w, positive_assessment("sha-1"));
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Succeeded,
        "a superseded writer's `Missing` is stale evidence, not a live obligation: {e:?}"
    );
}

/// Supersession waives only the stale writer's obligation, never the
/// current one's: a later `Missing` reported under the CURRENT
/// writer's own identity re-opens the declared-set gate and the
/// Execution drops back to bounded recovery instead of completing.
#[test]
fn the_current_writers_own_missing_fact_still_gates_completion() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("sup3"), NOW).unwrap());
    superseded_done_writer(
        &store,
        &e1,
        "sup3",
        ArtifactFact::Unfulfillable {
            reason: "workspace-root artifact.json is tracked repository content".into(),
        },
    );
    seed_completion_evidence_minus_assessment(&store, &w, &e1, "sup3");
    // The current writer's newest evidence reports the artifact gone:
    // the latest-fact-per-kind selection every artifact gate shares.
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::Artifact {
                invocation_id: InvocationId("sup3-coding".into()),
                required_artifact: "artifact.json".into(),
                state: ArtifactFact::Missing,
            },
            observed_unix_seconds: NOW + 1,
        },
        NOW + 1,
    )
    .unwrap();
    emit_work_fact(&store, &w, positive_assessment("sha-1"));
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Waiting,
        "the current writer's own unsatisfied set still gates: {e:?}"
    );
    assert_eq!(
        e.waiting_reason,
        Some(WaitingReason::ArtifactRecovery),
        "the hold is bounded artifact recovery, not a stall: {e:?}"
    );
}

/// Supersession requires a *resolved* successor: a later writer that
/// never reached `Done` took over nothing, and the last Done writer's
/// declared set still gates — an `Abandoned` tail writer cannot waive
/// it and let the Execution drift to `succeeded` on receipts alone.
#[test]
fn a_non_done_successor_does_not_waive_the_previous_writers_declared_set() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("sup4"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Waiting);
    // The producing writer resolved `Done` without ever reporting its
    // declared artifact; the successor dispatched after it was
    // abandoned before it could produce anything.
    let mut writer = recorded_invocation(&e1, "sup4-coding");
    writer.state = InvocationState::Done;
    writer.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: None,
    }];
    let mut successor = recorded_invocation(&e1, "sup4-fix");
    successor.role = InvocationRole::Fix;
    successor.state = InvocationState::Abandoned;
    successor.request_id = format!("{}:inv:fix", e1.0);
    successor.required_artifacts = writer.required_artifacts.clone();
    let mut check = recorded_invocation(&e1, "sup4-check");
    check.role = InvocationRole::InvariantCheck;
    check.state = InvocationState::Done;
    check.request_id = format!("{}:inv:check", e1.0);
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation { invocation: writer },
            Effect::InsertInvocation {
                invocation: successor,
            },
            Effect::InsertInvocation { invocation: check },
            Effect::InsertObservation {
                observation: check_exit_observation(&e1, "sup4-check"),
            },
        ],
    );
    // Receipts and lane evidence all satisfied: the declared-set gate
    // is the only thing that can hold this Execution.
    seed_publish_and_lane_evidence(&store, &w, &e1, "sup4");
    emit_work_fact(&store, &w, positive_assessment("sha-1"));
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Waiting,
        "an abandoned successor transferred no obligation: {e:?}"
    );
}

/// The refusal and the declared-set gate share the same producer
/// binding (latest writer resolved `Done`): with only an abandoned
/// tail after it, the producing writer's own collision is still the
/// current evidence and fails fast `artifact_unfulfillable` instead of
/// parking until the runtime bound.
#[test]
fn an_abandoned_tail_does_not_stale_the_producing_writers_collision() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("sup5"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Waiting);
    let mut writer = recorded_invocation(&e1, "sup5-coding");
    writer.state = InvocationState::Done;
    writer.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: None,
    }];
    let mut tail = recorded_invocation(&e1, "sup5-fix");
    tail.role = InvocationRole::Fix;
    tail.state = InvocationState::Abandoned;
    tail.request_id = format!("{}:inv:fix", e1.0);
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation { invocation: writer },
            Effect::InsertInvocation { invocation: tail },
            Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: None,
                    subject_execution_id: Some(e1.clone()),
                    fact: ObservationFact::Artifact {
                        invocation_id: InvocationId("sup5-coding".into()),
                        required_artifact: "artifact.json".into(),
                        state: ArtifactFact::Unfulfillable {
                            reason: "workspace-root artifact.json is tracked repository content"
                                .into(),
                        },
                    },
                    observed_unix_seconds: NOW,
                },
            },
        ],
    );
    let report = sweep(&store, &config(), NOW).unwrap();
    assert_eq!(report.terminal_failures, 1, "{report:?}");
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Failed,
        "the producing writer's collision stays current evidence: {e:?}"
    );
    assert_eq!(e.terminal_code.as_deref(), Some("artifact_unfulfillable"));
}

/// The same binding never reads the abandoned tail's own stale facts:
/// a `Done` writer's complete evidence settles `succeeded` even when a
/// later `Abandoned` record carries an `Unfulfillable` it could never
/// have produced — that record is not the producing Invocation.
#[test]
fn an_abandoned_tails_stale_collision_never_fails_the_execution() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("sup6"), NOW).unwrap());
    // Complete evidence under the producing writer first.
    seed_completion_evidence_minus_assessment(&store, &w, &e1, "sup6");
    // Then a successor is dispatched, abandoned, and its durable
    // record somehow carries a collision — stale by construction.
    let mut tail = recorded_invocation(&e1, "sup6-fix");
    tail.role = InvocationRole::Fix;
    tail.state = InvocationState::Abandoned;
    tail.request_id = format!("{}:inv:fix", e1.0);
    tail.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: None,
    }];
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation { invocation: tail },
            Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: None,
                    subject_execution_id: Some(e1.clone()),
                    fact: ObservationFact::Artifact {
                        invocation_id: InvocationId("sup6-fix".into()),
                        required_artifact: "artifact.json".into(),
                        state: ArtifactFact::Unfulfillable {
                            reason: "workspace-root artifact.json is tracked repository content"
                                .into(),
                        },
                    },
                    observed_unix_seconds: NOW + 1,
                },
            },
        ],
    );
    emit_work_fact(&store, &w, positive_assessment("sha-1"));
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Succeeded,
        "an abandoned record is never the producing Invocation: {e:?}"
    );
}

/// Re-assessment settles in both directions: a Waiting Execution
/// whose recorded evidence proves a terminal refusal — the producing
/// writer's `Unfulfillable` artifact collision — fails on the sweep
/// pass, and the report counts that failure in `terminal_failures`
/// like any bound exhaustion instead of reporting an unchanged pass.
#[test]
fn sweep_reassessment_failure_counts_as_a_terminal_failure() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("rf1"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Waiting);
    let mut invocation = recorded_invocation(&e1, "rf1-coding");
    invocation.state = InvocationState::Done;
    invocation.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: None,
    }];
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation { invocation },
            // The collision fact lands as a durable record with no
            // ingest assessment — the same off-path shape the
            // completion re-assessment exists for.
            Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: None,
                    subject_execution_id: Some(e1.clone()),
                    fact: ObservationFact::Artifact {
                        invocation_id: InvocationId("rf1-coding".into()),
                        required_artifact: "artifact.json".into(),
                        state: ArtifactFact::Unfulfillable {
                            reason: "workspace-root artifact.json is tracked repository content"
                                .into(),
                        },
                    },
                    observed_unix_seconds: NOW,
                },
            },
        ],
    );
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Waiting,
        "no ingest assessment ran — the sweep owns the settle"
    );

    let report = sweep(&store, &config(), NOW).unwrap();
    assert_eq!(report.terminal_failures, 1, "{report:?}");
    assert_eq!(report.completed, 0, "{report:?}");
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Failed);
    assert_eq!(e.terminal_code.as_deref(), Some("artifact_unfulfillable"));
}

/// Re-assessment re-applies the same gates: a superseded-target
/// Assessment and a missing Assessment never succeed, no matter how
/// often the sweep runs — and the same Execution completes on a later
/// pass once its real evidence lands.
#[test]
fn sweep_reassessment_never_succeeds_on_stale_partial_or_superseded_evidence() {
    let store = SqliteStore::in_memory(1).unwrap();
    // Superseded target: the Assessment binds an old head.
    let (w1, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ra2"), NOW).unwrap());
    seed_completion_evidence_minus_assessment(&store, &w1, &e1, "ra2");
    record_unassessed_observation(&store, &w1, positive_assessment("sha-0"));
    // Partial: the Assessment never landed at all.
    let (w2, e2) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ra3"), NOW).unwrap());
    seed_completion_evidence_minus_assessment(&store, &w2, &e2, "ra3");

    let report = sweep(&store, &config(), NOW).unwrap();
    assert_eq!(report.completed, 0, "{report:?}");
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Waiting);
    assert_eq!(read_execution(&store, &e2).state, ExecutionState::Waiting);

    // The real evidence lands off-path again; the next sweep — not a
    // new observation — settles it. Level-triggered and repeatable.
    record_unassessed_observation(&store, &w1, positive_assessment("sha-1"));
    let report = sweep(&store, &config(), NOW).unwrap();
    assert_eq!(report.completed, 1, "{report:?}");
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Succeeded);
    assert_eq!(
        read_execution(&store, &e2).state,
        ExecutionState::Waiting,
        "the partial Execution still lacks its Assessment"
    );
}

/// Protective bounds keep precedence over re-assessment: a Waiting
/// Execution past its runtime bound is stopped even when its recorded
/// evidence already satisfies every completion gate.
#[test]
fn sweep_bounds_precede_completion_reassessment() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ra4"), NOW).unwrap());
    seed_completion_evidence_minus_assessment(&store, &w, &e1, "ra4");
    record_unassessed_observation(&store, &w, positive_assessment("sha-1"));
    let mut e = read_execution(&store, &e1);
    e.started_unix_seconds = Some(NOW);
    apply_effects(
        &store,
        &[Effect::UpdateExecution {
            execution: e,
            expected_state: ExecutionState::Waiting,
        }],
    );

    let over = NOW + (6 * 3600) + 1;
    let report = sweep(&store, &config(), over).unwrap();
    assert_eq!(report.stops_recorded, 1, "{report:?}");
    assert_eq!(report.completed, 0, "{report:?}");
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Stopping);
    assert_eq!(e.desired_action, Some(DesiredAction::Fail));
}

/// Admit a submitted Execution at `NOW` (anchoring its runtime budget)
/// and park it `paused` with its slot released and reservations held.
/// `paused_since` records when the pause began — `None` leaves a row
/// carrying no pause accounting.
fn admit_then_pause(
    store: &SqliteStore,
    key: &str,
    paused_since: Option<i64>,
) -> (WorkId, ExecutionId) {
    let (work_id, e1) =
        accepted_with_execution(&handle_command(store, &config(), &submit(key), NOW).unwrap());
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    force_state(store, &e1, ExecutionState::Paused);
    if let Some(since) = paused_since {
        let mut e = read_execution(store, &e1);
        e.paused_since_unix_seconds = Some(since);
        apply_effects(
            store,
            &[Effect::UpdateExecution {
                execution: e,
                expected_state: ExecutionState::Paused,
            }],
        );
    }
    apply_effects(
        store,
        &[Effect::ReleaseSlot {
            execution_id: e1.clone(),
        }],
    );
    (work_id, e1)
}

/// #710: the runtime bound measures *active* time — a pause that began
/// only after the active clock was already spent cannot rescue the
/// Execution: the sweep still settles `runtime_budget_exhausted`; up to
/// the deadline it leaves the row alone.
#[test]
fn sweep_fails_a_paused_execution_past_its_runtime_deadline() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = admit_then_pause(
        &store,
        "pr1",
        Some(NOW + config().budget.runtime_limit_seconds as i64 + 1),
    );
    assert_eq!(read_execution(&store, &e1).started_unix_seconds, Some(NOW));
    let held = store.transact(|tx| tx.reservations()).unwrap().len();
    assert!(held > 0, "the pause retains the reservation");

    let at_deadline = NOW + 6 * 3600;
    let report = sweep(&store, &config(), at_deadline).unwrap();
    assert_eq!(report.terminal_failures, 0, "{report:?}");
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused, "within budget: untouched");
    assert!(e.terminal_code.is_none() && e.outcome.is_none());
    assert_eq!(store.transact(|tx| tx.reservations()).unwrap().len(), held);

    let report = sweep(&store, &config(), at_deadline + 1).unwrap();
    assert_eq!(report.terminal_failures, 1, "{report:?}");
    assert_eq!(report.stops_recorded, 0, "{report:?}");
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Failed);
    assert_eq!(e.terminal_code.as_deref(), Some("runtime_budget_exhausted"));
    let outcome = e.outcome.expect("terminal code plus recorded Outcome");
    assert_eq!(outcome.code.as_deref(), Some("runtime_budget_exhausted"));
    assert!(
        store.transact(|tx| tx.reservations()).unwrap().is_empty(),
        "the terminal commit releases the write-resource reservation"
    );
    assert!(
        store
            .transact(|tx| tx.nonterminal_executions())
            .unwrap()
            .iter()
            .all(|e| e.work_id != work_id),
        "nothing is left parked"
    );
}

/// A within-budget `paused` Execution survives the sweep and `resume`
/// requeues it exactly as before.
#[test]
fn sweep_leaves_a_within_budget_paused_execution_resumable() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = admit_then_pause(&store, "pr2", Some(NOW));
    let before = serde_json::to_value(read_execution(&store, &e1)).unwrap();

    let report = sweep(&store, &config(), NOW + 3600).unwrap();
    assert_eq!(report.terminal_failures, 0, "{report:?}");
    assert_eq!(
        serde_json::to_value(read_execution(&store, &e1)).unwrap(),
        before
    );

    let resume = req(
        "pr2-resume",
        CommandBody::Resume {
            override_invariant: None,
            rationale: None,
            note: None,
            work_id,
            expected_work_version: 1,
            execution_id: e1.clone(),
        },
    );
    let d = handle_command(&store, &config(), &resume, NOW + 3600).unwrap();
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Queued);
    assert_eq!(e.started_unix_seconds, Some(NOW), "the anchor is kept");
}

/// #710: the deadline binds *active* time on every way out of `paused`,
/// not only the sweep — an Execution parked `paused` well past the old
/// absolute deadline requeues on `resume`, and the completed pause span
/// folds durably into `paused_seconds_total` (#710).
#[test]
fn resume_requeues_a_paused_execution_past_the_old_wall_deadline() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = admit_then_pause(&store, "pr4", Some(NOW));
    let past = NOW + config().budget.runtime_limit_seconds as i64 + 1;

    let resume = req(
        "pr4-resume",
        CommandBody::Resume {
            override_invariant: None,
            rationale: None,
            note: None,
            work_id: work_id.clone(),
            expected_work_version: 1,
            execution_id: e1.clone(),
        },
    );
    let d = handle_command(&store, &config(), &resume, past).unwrap();
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Queued);
    assert_eq!(e.paused_since_unix_seconds, None);
    assert_eq!(
        e.paused_seconds_total,
        config().budget.runtime_limit_seconds + 1,
        "the whole parked span folds into the durable total"
    );
    assert_eq!(e.started_unix_seconds, Some(NOW), "the anchor is kept");
    assert!(
        !store.transact(|tx| tx.reservations()).unwrap().is_empty(),
        "a requeue retains the write-resource reservation"
    );
}

/// A scheduled requeue firing past the old wall deadline requeues the
/// same way: the parked span never consumed the active bound (#710).
#[test]
fn recovery_requeue_requeues_a_paused_execution_past_the_old_wall_deadline() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = admit_then_pause(&store, "pr5", Some(NOW));
    apply_effects(
        &store,
        &[Effect::InsertRecoveryIntent {
            intent: RecoveryIntent {
                intent_id: "ri-pr5".into(),
                work_id: work_id.clone(),
                execution_id: Some(e1.clone()),
                kind: "requeue".into(),
                due_at_unix_seconds: 0,
                generation: 0,
                evidence_basis: "test".into(),
                state: RecoveryIntentState::Pending,
                retirement_reason: None,
                retirement_generation: None,
                scheduled_seq: 0,
            },
        }],
    );

    fire_due_recovery(
        &store,
        NOW + config().budget.runtime_limit_seconds as i64 + 1,
    );
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Queued);
    assert_eq!(e.paused_since_unix_seconds, None);
    assert_eq!(
        e.paused_seconds_total,
        config().budget.runtime_limit_seconds + 1
    );
    assert!(
        !store.transact(|tx| tx.reservations()).unwrap().is_empty(),
        "a requeue retains the write-resource reservation"
    );
}

/// A resumed Execution's active clock continues where the pause left
/// it: the parked span is excluded, and admission still refuses the
/// dispatch once *active* time crosses the deadline rather than
/// launching a writer the sweep would have to stop (#710).
#[test]
fn admission_fails_a_resumed_execution_past_its_runtime_deadline() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = admit_then_pause(&store, "pr6", Some(NOW));
    let resume = req(
        "pr6-resume",
        CommandBody::Resume {
            override_invariant: None,
            rationale: None,
            note: None,
            work_id,
            expected_work_version: 1,
            execution_id: e1.clone(),
        },
    );
    accepted(&handle_command(&store, &config(), &resume, NOW + 10).unwrap());
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Queued);
    assert_eq!(e.paused_seconds_total, 10, "the short pause is charged");

    // Active time at admission: (limit + 11) elapsed - 10 paused = limit
    // + 1 — over the bound.
    let over = NOW + config().budget.runtime_limit_seconds as i64 + 11;
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, over)?.is_none());
            Ok(())
        })
        .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Failed);
    assert_eq!(e.terminal_code.as_deref(), Some("runtime_budget_exhausted"));
}

/// #704: `resume --note` records the bounded operator instruction on
/// the Execution; the next Coding mint moves it onto the durable
/// request row and clears the Execution in the same commit — one-shot.
#[test]
fn a_resume_note_is_recorded_and_consumed_by_the_next_mint() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = admit_then_pause(&store, "rn1", Some(NOW));
    let resume = req(
        "rn1-resume",
        CommandBody::Resume {
            override_invariant: None,
            rationale: None,
            note: Some("fix only the TS2554 errors".into()),
            work_id,
            expected_work_version: 1,
            execution_id: e1.clone(),
        },
    );
    accepted(&handle_command(&store, &config(), &resume, NOW).unwrap());
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Queued);
    assert_eq!(
        e.resume_note.as_deref(),
        Some("fix only the TS2554 errors"),
        "the accepted resume records the note on the Execution"
    );

    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(requests.len(), 2, "the first mint plus the resumed mint");
    assert_eq!(
        requests[1].resume_note.as_deref(),
        Some("fix only the TS2554 errors"),
        "the resumed mint's request row carries the note"
    );
    assert_eq!(
        read_execution(&store, &e1).resume_note,
        None,
        "the mint consumes the Execution's note in the same commit"
    );
}

/// #704: a resume without `--note` records `None` — a pending note can
/// never survive a later note-less resume, and nothing re-emits.
#[test]
fn a_note_less_resume_clears_a_pending_resume_note() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = admit_then_pause(&store, "rn2", Some(NOW));
    accepted(
        &handle_command(
            &store,
            &config(),
            &req(
                "rn2-resume-note",
                CommandBody::Resume {
                    override_invariant: None,
                    rationale: None,
                    note: Some("first instruction".into()),
                    work_id: work_id.clone(),
                    expected_work_version: 1,
                    execution_id: e1.clone(),
                },
            ),
            NOW,
        )
        .unwrap(),
    );
    assert_eq!(
        read_execution(&store, &e1).resume_note.as_deref(),
        Some("first instruction")
    );

    // Pause again and resume without a note: the second resume writes
    // `None` — no stale note can reach the mint.
    force_state(&store, &e1, ExecutionState::Paused);
    accepted(
        &handle_command(
            &store,
            &config(),
            &req(
                "rn2-resume-bare",
                CommandBody::Resume {
                    override_invariant: None,
                    rationale: None,
                    note: None,
                    work_id,
                    expected_work_version: 2,
                    execution_id: e1.clone(),
                },
            ),
            NOW + 1,
        )
        .unwrap(),
    );
    assert_eq!(
        read_execution(&store, &e1).resume_note,
        None,
        "the note-less resume clears the pending note"
    );
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 1)?.is_some());
            Ok(())
        })
        .unwrap();
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(requests.len(), 2, "the first mint plus the resumed mint");
    assert_eq!(
        requests[1].resume_note, None,
        "the next mint carries no stale note"
    );
}

/// #704: a launch proven never to have spawned hands the consumed note
/// back — the refund rolls back the mint's consume in the same commit
/// that re-arms the role, so the pending instruction survives on the
/// paused Execution instead of dying on a request no worker ever saw.
#[test]
fn launch_refused_restores_the_consumed_resume_note() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = admit_then_pause(&store, "rn5", Some(NOW));
    accepted(
        &handle_command(
            &store,
            &config(),
            &req(
                "rn5-resume-note",
                CommandBody::Resume {
                    override_invariant: None,
                    rationale: None,
                    note: Some("rebase onto main first".into()),
                    work_id,
                    expected_work_version: 1,
                    execution_id: e1.clone(),
                },
            ),
            NOW,
        )
        .unwrap(),
    );
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    let refused_rid = format!("{}:inv:1", e1.0);
    assert_eq!(read_execution(&store, &e1).resume_note, None);

    let mut inv = recorded_invocation(&e1, "inv-rn5");
    inv.request_id = refused_rid.clone();
    apply_effects(
        &store,
        &[Effect::InsertInvocation {
            invocation: inv.clone(),
        }],
    );
    abandon_invocation(&store, &inv);
    launch_refused(&store, &e1, &inv.id);

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert_eq!(
        e.resume_note.as_deref(),
        Some("rebase onto main first"),
        "a launch that never spawned restores the pending instruction"
    );
    let request = store
        .transact(|tx| tx.request(&refused_rid))
        .unwrap()
        .expect("the refused request row remains for audit");
    assert_eq!(
        request.resume_note.as_deref(),
        Some("rebase onto main first"),
        "the refused request keeps its copy for audit"
    );
}

/// #704: the same restore for a dispatch refused before any launch —
/// the minted request never materialized a body, so its consumed note
/// comes back onto the Execution.
#[test]
fn dispatch_refused_restores_the_consumed_resume_note() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = admit_then_pause(&store, "rn6", Some(NOW));
    accepted(
        &handle_command(
            &store,
            &config(),
            &req(
                "rn6-resume-note",
                CommandBody::Resume {
                    override_invariant: None,
                    rationale: None,
                    note: Some("keep the public API unchanged".into()),
                    work_id,
                    expected_work_version: 1,
                    execution_id: e1.clone(),
                },
            ),
            NOW,
        )
        .unwrap(),
    );
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    let refused_rid = format!("{}:inv:1", e1.0);

    workloop_core::work::handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::DispatchRefused {
                request_id: refused_rid.clone(),
                code: "request.body_missing".into(),
                detail: "no durable v2 request body".into(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert_eq!(
        e.resume_note.as_deref(),
        Some("keep the public API unchanged"),
        "a refused dispatch restores the pending instruction"
    );
}

/// #704: an over-bound note is a typed `invalid_request` refusal whose
/// evidence names a length and a digest, never the operator's text;
/// nothing moves.
#[test]
fn an_over_bound_resume_note_is_a_typed_refusal() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = admit_then_pause(&store, "rn3", Some(NOW));
    let note = "x".repeat(MAX_RESUME_NOTE_BYTES + 1);
    let d = handle_command(
        &store,
        &config(),
        &req(
            "rn3-resume",
            CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: Some(note.clone()),
                work_id,
                expected_work_version: 1,
                execution_id: e1.clone(),
            },
        ),
        NOW,
    )
    .unwrap();
    match d {
        CommandDecision::Rejected {
            reason, evidence, ..
        } => {
            assert_eq!(reason, RejectionCode::InvalidRequest);
            let joined = evidence.join(" ");
            assert!(
                joined.contains(&(MAX_RESUME_NOTE_BYTES + 1).to_string()),
                "the refusal names the offending length: {joined}"
            );
            assert!(joined.contains("sha256:"), "the refusal names a digest");
            assert!(
                !joined.contains(&note[..64]),
                "the refusal never echoes the note text"
            );
        }
        other => panic!("expected rejected, got {other:?}"),
    }
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused, "nothing moved");
    assert_eq!(e.resume_note, None);
}

/// #704: exactly `MAX_RESUME_NOTE_BYTES` is inside the bound — the
/// byte boundary is inclusive on the UTF-8 length.
#[test]
fn a_resume_note_at_the_byte_bound_is_accepted() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = admit_then_pause(&store, "rn4", Some(NOW));
    let note = "x".repeat(MAX_RESUME_NOTE_BYTES);
    accepted(
        &handle_command(
            &store,
            &config(),
            &req(
                "rn4-resume",
                CommandBody::Resume {
                    override_invariant: None,
                    rationale: None,
                    note: Some(note.clone()),
                    work_id,
                    expected_work_version: 1,
                    execution_id: e1.clone(),
                },
            ),
            NOW,
        )
        .unwrap(),
    );
    assert_eq!(read_execution(&store, &e1).resume_note, Some(note));
}

/// #710: an Execution parked `paused` past the old absolute deadline —
/// the observed overnight `paused_judgment` — stays live: the open
/// pause span is human-decision waiting and never consumes the bound.
#[test]
fn sweep_leaves_an_overnight_paused_execution_alive_past_the_old_wall_deadline() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_work_id, e1) = admit_then_pause(&store, "pr7", Some(NOW));

    let report = sweep(
        &store,
        &config(),
        NOW + config().budget.runtime_limit_seconds as i64 + 1,
    )
    .unwrap();
    assert_eq!(report.terminal_failures, 0, "{report:?}");
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert!(e.terminal_code.is_none() && e.outcome.is_none());
    assert!(
        !store.transact(|tx| tx.reservations()).unwrap().is_empty(),
        "a live pause retains the write-resource reservation"
    );
}

/// #710: the pause exclusion is durable — closing and reopening the
/// store mid-pause preserves `paused_since`, so the sweep still leaves
/// the Execution live past the old wall deadline, and the resume then
/// folds the whole span into the durable total.
#[test]
fn restart_mid_pause_preserves_the_paused_subtraction() {
    let root = std::env::temp_dir().join(format!("workloop-paused-runtime-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let db = root.join("store.db");

    let (work_id, e1) = {
        let store = SqliteStore::open(&db, 1).unwrap();
        admit_then_pause(&store, "pr8", Some(NOW))
    }; // The first store drops here — a restart.

    let store = SqliteStore::open(&db, 1).unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert_eq!(e.paused_since_unix_seconds, Some(NOW));

    let report = sweep(
        &store,
        &config(),
        NOW + config().budget.runtime_limit_seconds as i64 + 1,
    )
    .unwrap();
    assert_eq!(report.terminal_failures, 0, "{report:?}");
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Paused);

    let resume = req(
        "pr8-resume",
        CommandBody::Resume {
            override_invariant: None,
            rationale: None,
            note: None,
            work_id,
            expected_work_version: 1,
            execution_id: e1.clone(),
        },
    );
    let past = NOW + config().budget.runtime_limit_seconds as i64 + 2;
    accepted(&handle_command(&store, &config(), &resume, past).unwrap());
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Queued);
    assert_eq!(
        e.paused_seconds_total,
        config().budget.runtime_limit_seconds + 2,
        "the parked span folded durably across the restart"
    );

    let _ = std::fs::remove_dir_all(&root);
}

/// #710: the exclusion is evidence-driven — a `paused` row carrying no
/// `paused_since` (a legacy or inconsistent record) subtracts nothing,
/// so the wall-clock bound still applies and it is never silently
/// parked forever.
#[test]
fn sweep_fails_a_paused_execution_with_no_recorded_pause_span() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_work_id, e1) = admit_then_pause(&store, "pr10", None);

    let report = sweep(
        &store,
        &config(),
        NOW + config().budget.runtime_limit_seconds as i64 + 1,
    )
    .unwrap();
    assert_eq!(report.terminal_failures, 1, "{report:?}");
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Failed);
    assert_eq!(e.terminal_code.as_deref(), Some("runtime_budget_exhausted"));
}

/// #710: repeated pause/resume cycles accumulate — each completed span
/// folds into `paused_seconds_total` exactly once, and the bound
/// subtracts all of them.
#[test]
fn pause_resume_cycles_accumulate_paused_seconds_total() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = admit_then_pause(&store, "pr9", Some(NOW));

    // First span: [NOW, NOW + 10).
    let resume = req(
        "pr9-resume-1",
        CommandBody::Resume {
            override_invariant: None,
            rationale: None,
            note: None,
            work_id: work_id.clone(),
            expected_work_version: 1,
            execution_id: e1.clone(),
        },
    );
    accepted(&handle_command(&store, &config(), &resume, NOW + 10).unwrap());
    let e = read_execution(&store, &e1);
    assert_eq!(e.paused_seconds_total, 10);
    assert_eq!(e.paused_since_unix_seconds, None);

    // Second span: [NOW + 20, NOW + 40).
    store
        .transact(|tx| {
            let mut e = tx.execution(&e1)?.expect("execution");
            e.state = ExecutionState::Paused;
            e.paused_since_unix_seconds = Some(NOW + 20);
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: ExecutionState::Queued,
            })
        })
        .unwrap();
    let resume = req(
        "pr9-resume-2",
        CommandBody::Resume {
            override_invariant: None,
            rationale: None,
            note: None,
            work_id,
            expected_work_version: 2,
            execution_id: e1.clone(),
        },
    );
    accepted(&handle_command(&store, &config(), &resume, NOW + 40).unwrap());
    let e = read_execution(&store, &e1);
    assert_eq!(e.paused_seconds_total, 30, "10 + 20 across two spans");

    // The bound subtracts the accumulated total: elapsed limit + 30 is
    // exactly limit active — live; +31 is limit + 1 active — over.
    let limit = config().budget.runtime_limit_seconds as i64;
    assert!(!e.over_runtime(NOW + limit + 30));
    assert!(e.over_runtime(NOW + limit + 31));
}

/// #710: pause spans closed *before* the first-dispatch anchor are
/// queue-side waits — they charge `human_wait_seconds_total` but never
/// the active-time bound. A `queued` repair pause or a successor created
/// `paused` parks with `started` unset; on resume the span still folds
/// durably, and the first admission's anchor discards it — the bound is
/// `started + runtime_limit`, never `started + limit + <parked span>`.
#[test]
fn the_first_dispatch_anchor_does_not_inherit_pre_dispatch_pause_time() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ppa"), NOW).unwrap());
    // A queued repair pause / a paused successor: the row parks before
    // `started` ever anchors.
    let mut e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Queued);
    assert_eq!(e.started_unix_seconds, None);
    e.state = ExecutionState::Paused;
    e.paused_since_unix_seconds = Some(NOW);
    apply_effects(
        &store,
        &[
            Effect::UpdateExecution {
                execution: e,
                expected_state: ExecutionState::Queued,
            },
            Effect::ReleaseSlot {
                execution_id: e1.clone(),
            },
        ],
    );

    // Parked far past the runtime limit, then resumed — the open span
    // still folds into the durable total and into human wait…
    let limit = config().budget.runtime_limit_seconds;
    let resume_at = NOW + 4 * limit as i64;
    let resume = req(
        "ppa-resume",
        CommandBody::Resume {
            override_invariant: None,
            rationale: None,
            note: None,
            work_id: work_id.clone(),
            expected_work_version: 1,
            execution_id: e1.clone(),
        },
    );
    accepted(&handle_command(&store, &config(), &resume, resume_at).unwrap());
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Queued);
    assert_eq!(e.paused_seconds_total, 4 * limit, "the parked span folds");
    assert_eq!(
        store
            .transact(|tx| tx.work_usage(&work_id))
            .unwrap()
            .expect("usage")
            .human_wait_seconds_total,
        4 * limit,
        "the pre-dispatch wait is still charged as human wait"
    );

    // …but the first-dispatch anchor starts the exclusion ledger empty:
    // the bound is `started + limit`, not `started + limit + parked`.
    let dispatch_at = resume_at + 5;
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, dispatch_at)?.is_some());
            Ok(())
        })
        .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.started_unix_seconds, Some(dispatch_at));
    assert_eq!(
        e.paused_seconds_total, 0,
        "pre-anchor pause time never extends the active bound"
    );
    assert_eq!(
        e.runtime_deadline_unix_seconds(dispatch_at),
        Some(dispatch_at + limit as i64)
    );
    assert!(!e.over_runtime(dispatch_at + limit as i64));
    assert!(e.over_runtime(dispatch_at + limit as i64 + 1));
}

/// #710: the settle seams read the same boundary the dispatch surface
/// refuses on. A `paused` Execution whose active clock reached the
/// limit *exactly* has its derived deadline pinned to every `now` by
/// the sliding open span — `now > deadline` can never fire — while
/// `build_request_body` must refuse `deadline <= now` with zero
/// `max_runtime_seconds`. Requeueing it therefore mints a doomed
/// request and the refusal re-parks the row: resume → admit → refuse
/// → pause forever. `resume` settles `runtime_budget_exhausted`
/// instead; the strict sweep bound still leaves the row parked — the
/// active clock reached but did not cross the bound.
#[test]
fn resume_fails_a_paused_execution_at_exactly_its_runtime_deadline() {
    let store = SqliteStore::in_memory(1).unwrap();
    // Paused at the instant active time reaches the limit:
    // `paused_since - started == runtime_limit`.
    let (work_id, e1) = admit_then_pause(
        &store,
        "pr11",
        Some(NOW + config().budget.runtime_limit_seconds as i64),
    );

    let at_boundary = NOW + config().budget.runtime_limit_seconds as i64;
    let report = sweep(&store, &config(), at_boundary + 30).unwrap();
    assert_eq!(
        report.terminal_failures, 0,
        "the strict sweep bound leaves the boundary row parked: {report:?}"
    );
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Paused);

    let resume = req(
        "pr11-resume",
        CommandBody::Resume {
            override_invariant: None,
            rationale: None,
            note: None,
            work_id,
            expected_work_version: 1,
            execution_id: e1.clone(),
        },
    );
    let d = handle_command(&store, &config(), &resume, at_boundary + 30).unwrap();
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Failed,
        "a bound with nothing left to grant is spent, not requeueable"
    );
    assert_eq!(e.terminal_code.as_deref(), Some("runtime_budget_exhausted"));
}

/// #710: admission applies the same boundary the request builder
/// refuses — a `queued` Execution whose derived deadline equals `now`
/// has no dispatchable instant left, so admitting it only guarantees a
/// refusal-pause. It settles `runtime_budget_exhausted` instead.
#[test]
fn admission_fails_an_execution_at_exactly_its_runtime_deadline() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = admit_then_pause(&store, "pr12", Some(NOW));
    let resume = req(
        "pr12-resume",
        CommandBody::Resume {
            override_invariant: None,
            rationale: None,
            note: None,
            work_id,
            expected_work_version: 1,
            execution_id: e1.clone(),
        },
    );
    accepted(&handle_command(&store, &config(), &resume, NOW + 10).unwrap());
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Queued);
    assert_eq!(e.paused_seconds_total, 10, "the short pause is charged");

    // Active time at admission: (limit + 10) elapsed - 10 paused =
    // limit exactly — the deadline instant itself.
    let at = NOW + config().budget.runtime_limit_seconds as i64 + 10;
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, at)?.is_none());
            Ok(())
        })
        .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Failed);
    assert_eq!(e.terminal_code.as_deref(), Some("runtime_budget_exhausted"));
}

/// An outstanding host write defers the paused runtime settle the same
/// way it defers every other terminal outcome, and the next sweep after
/// reconciliation records the failure. The pause began after the active
/// clock was spent — a spent bound is never revived by parking (#710).
#[test]
fn sweep_defers_the_paused_runtime_failure_while_a_host_write_is_outstanding() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = admit_then_pause(
        &store,
        "pr3",
        Some(NOW + config().budget.runtime_limit_seconds as i64 + 1),
    );
    apply_effects(
        &store,
        &[Effect::InsertHostActionIntent {
            intent: HostActionIntent {
                action_id: "act-paused-runtime".into(),
                work_id: work_id.clone(),
                host: host(),
                repository: repo(),
                role: ActorRole::Publication,
                actor: publisher(),
                action: HostAction::PushRef {
                    branch: format!("work/{}", work_id.0),
                    produced: rev("artifact-digest"),
                    expected_prior: None,
                },
                payload_digest: "test".into(),
                status: HostActionStatus::Pending,
                authenticated_actor: None,
                effects: vec![],
                created_seq: 0,
            },
        }],
    );

    let over = NOW + 6 * 3600 + 1;
    let report = sweep(&store, &config(), over).unwrap();
    assert_eq!(report.terminal_failures, 0, "{report:?}");
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert!(e.terminal_code.is_none());
    assert!(
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .any(|d| d.execution_id == e1
                && d.reason == "outbox_reconciliation"
                && d.diagnostic.contains("runtime_budget_exhausted")),
        "the stall names the deferred terminal code"
    );
    assert!(
        !store.transact(|tx| tx.reservations()).unwrap().is_empty(),
        "a deferred settle releases nothing"
    );

    apply_effects(
        &store,
        &[Effect::UpdateHostActionIntent {
            action_id: "act-paused-runtime".into(),
            status: HostActionStatus::Applied,
            authenticated_actor: Some(publisher()),
            effects: vec![],
        }],
    );
    let report = sweep(&store, &config(), over).unwrap();
    assert_eq!(report.terminal_failures, 1, "{report:?}");
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Failed);
    assert_eq!(e.terminal_code.as_deref(), Some("runtime_budget_exhausted"));
    assert!(
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .all(|d| d.execution_id != e1),
        "the settled Execution carries no stall explanation"
    );
    assert!(store.transact(|tx| tx.reservations()).unwrap().is_empty());
}

/// A store wrapper that fails exactly ONE `transact` call — the Nth —
/// so a test can inject a per-item store conflict at a precise sweep
/// boundary (the same harness shape contract_queries.rs uses).
struct FailNthTransact<'a> {
    inner: &'a SqliteStore,
    calls: std::cell::Cell<u32>,
    fail_at: u32,
}

impl Store for FailNthTransact<'_> {
    fn transact<R>(
        &self,
        f: impl FnOnce(&mut dyn TxView) -> Result<R, StoreError>,
    ) -> Result<R, StoreError> {
        let n = self.calls.get() + 1;
        self.calls.set(n);
        if n == self.fail_at {
            return Err(StoreError::ConstraintConflict {
                detail: "injected per-item conflict".into(),
            });
        }
        self.inner.transact(f)
    }
}

/// A store conflict inside the re-assessment transaction takes the
/// same `sweep_conflict` deferral path as any other sweep decision:
/// recorded against the Execution, the phase continues, and the next
/// pass re-runs the re-assessment and settles.
#[test]
fn sweep_conflict_during_reassessment_is_deferred_not_fatal() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ra5"), NOW).unwrap());
    seed_completion_evidence_minus_assessment(&store, &w, &e1, "ra5");
    record_unassessed_observation(&store, &w, positive_assessment("sha-1"));

    // transact call 1 lists the nonterminal Executions; call 2 is the
    // Execution's own sweep transaction — the one carrying the
    // re-assessment.
    let injected = FailNthTransact {
        inner: &store,
        calls: std::cell::Cell::new(0),
        fail_at: 2,
    };
    let report = sweep(&injected, &config(), NOW).expect("a per-item conflict is not a tick error");
    assert_eq!(report.completed, 0, "{report:?}");
    assert_eq!(report.conflicts, vec![e1.clone()]);
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Waiting);
    assert!(
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .any(|d| d.execution_id == e1 && d.reason == "sweep_conflict"),
        "the conflict is recorded against the Execution"
    );

    // The next clean pass re-runs the same re-assessment; settlement
    // clears the recorded conflict.
    let report = sweep(&store, &config(), NOW).unwrap();
    assert_eq!(report.completed, 1, "{report:?}");
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Succeeded);
    assert!(
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .all(|d| d.execution_id != e1),
        "settlement resolves the recorded conflict"
    );
}

/// An assessment the check declared incomplete — `complete:false`
/// with no judged items — the honest "could not evaluate" that parked
/// the lane forever before the #515 re-drive.
fn incomplete_assessment(head: &str) -> ObservationFact {
    ObservationFact::Assessment {
        invocation_id: None,
        target: target(head),
        set_digest: "invariants".into(),
        complete: false,
        items: vec![],
    }
}

/// An inconclusive lane assessment fact on the current target — the
/// verdict that parked the lane forever before the #469 re-drive and
/// the #575 `invariant_unproven` settle.
fn inconclusive_assessment(head: &str) -> ObservationFact {
    ObservationFact::Assessment {
        invocation_id: None,
        target: target(head),
        set_digest: "invariants".into(),
        complete: true,
        items: vec![AssessmentItem {
            id: "inv-1".into(),
            verdict: AssessmentVerdict::Inconclusive,
            refs: vec![],
        }],
    }
}

/// A conclusive lane violation fact on the current target — the shape
/// `bind_invariant_check` records for a `Negative` report
/// (`complete:false` with the violating member's `Negative` verdict),
/// conclusive evidence, never "could not evaluate".
fn violation_assessment(head: &str) -> ObservationFact {
    ObservationFact::Assessment {
        invocation_id: None,
        target: target(head),
        set_digest: "invariants".into(),
        complete: false,
        items: vec![AssessmentItem {
            id: "inv-1".into(),
            verdict: AssessmentVerdict::Negative,
            refs: vec![],
        }],
    }
}

/// The same lane-assessment fact bound to the check Invocation that
/// produced it — the shape `bind_invariant_check` records under a v2
/// dispatch (#653).
fn bound_to_check(fact: ObservationFact, check_id: &str) -> ObservationFact {
    match fact {
        ObservationFact::Assessment {
            target,
            set_digest,
            complete,
            items,
            ..
        } => ObservationFact::Assessment {
            invocation_id: Some(InvocationId(check_id.into())),
            target,
            set_digest,
            complete,
            items,
        },
        other => other,
    }
}

/// Record one verification result row exactly as `handoff::verify`
/// writes them — on an acknowledged artifact handoff, lazily seeded
/// the first time a result lands for `artifact_id` (the results table
/// foreign-keys to `artifact_handoffs`). Returns the durable evidence
/// id the run was given.
fn record_verification_result(
    store: &SqliteStore,
    eid: &ExecutionId,
    artifact_id: &str,
    requirement: &str,
    outcome: VerificationOutcome,
) -> String {
    store
        .transact(|tx| {
            if tx.artifact_handoff(artifact_id)?.is_none() {
                let invocations = tx.invocations_for_execution(eid)?;
                let producing = invocations
                    .iter()
                    .find(|i| {
                        i.required_artifacts
                            .iter()
                            .any(|a| format!("{}/{}", i.id.0, a.kind) == artifact_id)
                    })
                    .expect("a producing invocation declares the artifact");
                let work_id = tx.execution(eid)?.expect("the execution exists").work_id;
                let handoff_seq = tx.alloc_seq()?;
                tx.apply(&Effect::UpsertHandoff {
                    handoff: ArtifactHandoff {
                        artifact_id: artifact_id.into(),
                        invocation_id: producing.id.clone(),
                        request_id: producing.request_id.clone(),
                        work_id,
                        execution_id: eid.clone(),
                        base: "base-sha".into(),
                        produced: Some("produced-commit".into()),
                        manifest_digest: Some("manifest-digest".into()),
                        state: HandoffState::Acknowledged,
                        invalid_reason: None,
                        attempt: 1,
                        verification_placement: None,
                        recorded_seq: handoff_seq,
                    },
                    expected_seq: 0,
                })?;
            }
            let id = tx.alloc_id("verify")?;
            let recorded_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id: id.clone(),
                    artifact_id: artifact_id.into(),
                    requirement: requirement.into(),
                    argv: vec!["verify".into()],
                    produced: "produced-commit".into(),
                    environment_digest: "0".repeat(64),
                    result: outcome,
                    output: String::new(),
                    recorded_seq,
                },
            })?;
            Ok(id)
        })
        .expect("verification result records")
}

/// The durable v2 request body for the seeded check Invocation's
/// request, binding `evidence` as the verification results that check
/// judged — the fixture equivalent of the bound request a real v2
/// dispatch wrote before launch. The request id and the check's
/// subject commit are spelled out so the settlement tests can place
/// the same bound-request record under different check dispatches and
/// diff targets (#653).
fn check_request_v2(
    w: &WorkId,
    eid: &ExecutionId,
    request_id: &str,
    check_invocation_id: &str,
    artifact_id: &str,
    produced: &str,
    evidence: &[String],
) -> workloop_core::worker_v2::WorkerRequestV2 {
    use workloop_core::worker_v2::*;
    let repository = WireRepository {
        host: "test-host".into(),
        repository: "local-repo".into(),
    };
    let mut request = WorkerRequestV2 {
        format_version: WORKER_REQUEST_V2_FORMAT.into(),
        request_id: request_id.into(),
        invocation_id: check_invocation_id.into(),
        request_digest: String::new(),
        store_id: "store".into(),
        work_id: w.0.clone(),
        execution_id: eid.0.clone(),
        role: InvocationRole::InvariantCheck,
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
            role: InvocationRole::InvariantCheck,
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
        task: TaskBody::InvariantCheck {
            artifact: ArtifactRef {
                artifact_id: artifact_id.into(),
                manifest_digest: "1".repeat(64),
                produced: produced.into(),
            },
            invariant_set: InvariantSetRef {
                id: "invariants".into(),
                revision: 1,
                digest: "3".repeat(64),
            },
            verification_evidence: evidence
                .iter()
                .map(|id| VerificationEvidence {
                    evidence_id: id.clone(),
                    kind: "verification".into(),
                    digest: "4".repeat(64),
                })
                .collect(),
        },
    };
    request.request_digest = request.digest();
    request
}

/// The durable body row alone — for a request the lane's own mint
/// already recorded (a recheck the `waiting → ready` admission
/// produced), where re-inserting the request row would conflict.
#[allow(clippy::too_many_arguments)]
fn bind_check_body_on(
    store: &SqliteStore,
    w: &WorkId,
    eid: &ExecutionId,
    request_id: &str,
    check_invocation_id: &str,
    artifact_id: &str,
    produced: &str,
    evidence: &[String],
) {
    let request = check_request_v2(
        w,
        eid,
        request_id,
        check_invocation_id,
        artifact_id,
        produced,
        evidence,
    );
    apply_effects(
        store,
        &[Effect::InsertWorkerRequestBody {
            body: workloop_core::worker_v2::WorkerRequestBody {
                request_id: request.request_id.clone(),
                format_version: workloop_core::worker_v2::WORKER_REQUEST_V2_FORMAT.into(),
                canonical_body: request.to_canonical_bytes(),
                body_digest: request.digest(),
            },
        }],
    );
}

/// The full bound-request record: the consumed request row a real
/// dispatch wrote at mint, plus its exported body.
#[allow(clippy::too_many_arguments)]
fn bind_check_request_body_on(
    store: &SqliteStore,
    w: &WorkId,
    eid: &ExecutionId,
    request_id: &str,
    check_invocation_id: &str,
    artifact_id: &str,
    produced: &str,
    evidence: &[String],
) {
    let request = check_request_v2(
        w,
        eid,
        request_id,
        check_invocation_id,
        artifact_id,
        produced,
        evidence,
    );
    apply_effects(
        store,
        &[
            // The request row the body exports for — a real dispatch
            // wrote it at mint and consumed it at spawn.
            Effect::InsertRequest {
                request: InvocationRequest {
                    resume_note: None,
                    placement: None,
                    request_id: request.request_id.clone(),
                    work_id: w.clone(),
                    execution_id: eid.clone(),
                    role: InvocationRole::InvariantCheck,
                    spec_revision: 1,
                    payload: serde_json::json!({}),
                    adapter_binding: None,
                },
            },
            Effect::MarkRequestConsumed {
                request_id: request.request_id.clone(),
            },
            Effect::InsertWorkerRequestBody {
                body: workloop_core::worker_v2::WorkerRequestBody {
                    request_id: request.request_id.clone(),
                    format_version: workloop_core::worker_v2::WORKER_REQUEST_V2_FORMAT.into(),
                    canonical_body: request.to_canonical_bytes(),
                    body_digest: request.digest(),
                },
            },
        ],
    );
}

/// #469: an inconclusive lane assessment is not terminal evidence —
/// when a conclusive `VerificationResult` exists that the satisfied
/// check's bound request never carried, the timed sweep re-mints the
/// invariant check so the unjudged evidence gets a re-judged
/// assessment instead of parking the lane on the stale verdict.
#[test]
fn sweep_remints_the_invariant_check_on_unjudged_conclusive_evidence() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("uc1"), NOW).unwrap());
    seed_completion_evidence_minus_assessment(&store, &w, &e1, "uc1");
    let artifact = "uc1-coding/artifact.json";
    // The satisfied check's bound request judged the inconclusive run.
    let judged = record_verification_result(
        &store,
        &e1,
        artifact,
        "verification_argv[0]",
        VerificationOutcome::Inconclusive,
    );
    // The check binds the pending produced revision — the acknowledged
    // handoff's `produced`, the subject the lane is settling (#660) —
    // so the remint proves the unjudged conclusive evidence, not a
    // superseded subject.
    bind_check_request_body_on(
        &store,
        &w,
        &e1,
        &format!("{}:inv:1", e1.0),
        "uc1-check",
        artifact,
        "artifact-digest",
        &[judged],
    );
    // The check's accepted `success` report and its bound incomplete
    // verdict — the v2 lane's deciding evidence (#653).
    record_check_report(
        &store,
        &e1,
        &format!("{}:inv:1", e1.0),
        "uc1-check",
        ReportClassification::Success,
    );
    record_unassessed_observation(
        &store,
        &w,
        bound_to_check(inconclusive_assessment("produced-commit"), "uc1-check"),
    );
    // A later verification run converged on a different requirement —
    // conclusive evidence the bound request never carried.
    record_verification_result(
        &store,
        &e1,
        artifact,
        "verification_argv[1]",
        VerificationOutcome::Pass,
    );

    let report = sweep(&store, &config(), NOW).unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Ready,
        "the lane re-minted its check for the unjudged evidence: {report:?}"
    );
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert!(
        pending
            .iter()
            .any(|r| r.execution_id == e1 && r.role == InvocationRole::InvariantCheck),
        "a new InvariantCheck request is durable: {pending:?}"
    );
}

/// The re-drive needs *newer* conclusive evidence: an inconclusive
/// lane with only its judged results settles `invariant_unproven`
/// (#575) rather than minting a recheck — no churn — and a rerun
/// that is itself still inconclusive never mints either.
#[test]
fn the_invariant_lane_does_not_remint_without_newer_conclusive_evidence() {
    let store = SqliteStore::in_memory(2).unwrap();
    let (w1, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("uc2"), NOW).unwrap());
    seed_completion_evidence_minus_assessment(&store, &w1, &e1, "uc2");
    let artifact1 = "uc2-coding/artifact.json";
    let judged = record_verification_result(
        &store,
        &e1,
        artifact1,
        "verification_argv[0]",
        VerificationOutcome::Inconclusive,
    );
    bind_check_request_body_on(
        &store,
        &w1,
        &e1,
        &format!("{}:inv:1", e1.0),
        "uc2-check",
        artifact1,
        "artifact-digest",
        &[judged],
    );
    record_check_report(
        &store,
        &e1,
        &format!("{}:inv:1", e1.0),
        "uc2-check",
        ReportClassification::Unproven,
    );
    record_unassessed_observation(
        &store,
        &w1,
        bound_to_check(inconclusive_assessment("produced-commit"), "uc2-check"),
    );

    // A newer run that is itself still inconclusive is not conclusive
    // evidence either.
    let (w2, e2) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("uc3"), NOW).unwrap());
    seed_completion_evidence_minus_assessment(&store, &w2, &e2, "uc3");
    let artifact2 = "uc3-coding/artifact.json";
    let judged = record_verification_result(
        &store,
        &e2,
        artifact2,
        "verification_argv[0]",
        VerificationOutcome::Inconclusive,
    );
    bind_check_request_body_on(
        &store,
        &w2,
        &e2,
        &format!("{}:inv:1", e2.0),
        "uc3-check",
        artifact2,
        "artifact-digest",
        &[judged],
    );
    record_check_report(
        &store,
        &e2,
        &format!("{}:inv:1", e2.0),
        "uc3-check",
        ReportClassification::Unproven,
    );
    record_unassessed_observation(
        &store,
        &w2,
        bound_to_check(inconclusive_assessment("produced-commit"), "uc3-check"),
    );
    record_verification_result(
        &store,
        &e2,
        artifact2,
        "verification_argv[1]",
        VerificationOutcome::Inconclusive,
    );

    let report = sweep(&store, &config(), NOW).unwrap();
    for eid in [&e1, &e2] {
        let e = read_execution(&store, eid);
        assert_eq!(
            e.state,
            ExecutionState::Failed,
            "the inconclusive lane settles a named terminal: {report:?}"
        );
        assert_eq!(
            e.terminal_code.as_deref(),
            Some("invariant_unproven"),
            "{report:?}"
        );
    }
    assert_eq!(report.terminal_failures, 2, "{report:?}");
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert!(
        pending
            .iter()
            .all(|r| r.role != InvocationRole::InvariantCheck),
        "no check re-minted: {pending:?}"
    );
}

/// "Newer" is ordered against the bound set, not just against
/// membership: an unbound conclusive result recorded BEFORE the newest
/// bound result is older evidence the request's evidence window
/// skipped — it does not save the lane from the `invariant_unproven`
/// settle (#575), and it must not mint a recheck either.
#[test]
fn an_older_unbound_conclusive_result_does_not_remint() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("uc4"), NOW).unwrap());
    seed_completion_evidence_minus_assessment(&store, &w, &e1, "uc4");
    let artifact = "uc4-coding/artifact.json";
    // Recorded first but never bound — an older run the request's
    // evidence window skipped.
    record_verification_result(
        &store,
        &e1,
        artifact,
        "verification_argv[0]",
        VerificationOutcome::Pass,
    );
    let judged = record_verification_result(
        &store,
        &e1,
        artifact,
        "verification_argv[1]",
        VerificationOutcome::Inconclusive,
    );
    bind_check_request_body_on(
        &store,
        &w,
        &e1,
        &format!("{}:inv:1", e1.0),
        "uc4-check",
        artifact,
        "artifact-digest",
        &[judged],
    );
    record_check_report(
        &store,
        &e1,
        &format!("{}:inv:1", e1.0),
        "uc4-check",
        ReportClassification::Unproven,
    );
    record_unassessed_observation(
        &store,
        &w,
        bound_to_check(inconclusive_assessment("produced-commit"), "uc4-check"),
    );

    let report = sweep(&store, &config(), NOW).unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Failed,
        "an older unbound result is not newer evidence — the lane settles: {report:?}"
    );
    assert_eq!(
        e.terminal_code.as_deref(),
        Some("invariant_unproven"),
        "{report:?}"
    );
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert!(
        pending
            .iter()
            .all(|r| r.role != InvocationRole::InvariantCheck),
        "no check re-minted: {pending:?}"
    );
}

/// A bound-marker row is non-authority even when its outcome field reads
/// a terminal verdict: filtering it out of the staged request must not
/// make the unjudged-evidence scan treat it as fresh conclusive evidence
/// and mint rechecks forever.
#[test]
fn a_bound_marker_terminal_row_never_counts_as_unjudged_conclusive_evidence() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("uc5"), NOW).unwrap());
    seed_completion_evidence_minus_assessment(&store, &w, &e1, "uc5");
    let artifact = "uc5-coding/artifact.json";
    let judged = record_verification_result(
        &store,
        &e1,
        artifact,
        "verification_argv[0]",
        VerificationOutcome::Inconclusive,
    );
    bind_check_request_body_on(
        &store,
        &w,
        &e1,
        &format!("{}:inv:1", e1.0),
        "uc5-check",
        artifact,
        "artifact-digest",
        &[judged],
    );
    record_check_report(
        &store,
        &e1,
        &format!("{}:inv:1", e1.0),
        "uc5-check",
        ReportClassification::Unproven,
    );
    record_unassessed_observation(
        &store,
        &w,
        bound_to_check(inconclusive_assessment("produced-commit"), "uc5-check"),
    );
    // A newer terminal-looking row that is actually a deadline marker.
    store
        .transact(|tx| {
            let recorded_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id: "verify-marker".into(),
                    artifact_id: artifact.into(),
                    requirement: "verification_argv[1]".into(),
                    argv: vec!["verify".into()],
                    produced: "produced-commit".into(),
                    environment_digest: deadline_bound_marker(),
                    result: VerificationOutcome::Pass,
                    output: String::new(),
                    recorded_seq,
                },
            })?;
            Ok::<_, StoreError>(())
        })
        .unwrap();

    let report = sweep(&store, &config(), NOW).unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Failed,
        "a marker row is not newer conclusive evidence: {report:?}"
    );
    assert_eq!(
        e.terminal_code.as_deref(),
        Some("invariant_unproven"),
        "{report:?}"
    );
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert!(
        pending
            .iter()
            .all(|r| r.role != InvocationRole::InvariantCheck),
        "no check re-minted: {pending:?}"
    );
}

/// #575: a complete assessment that still carries `inconclusive`
/// items is settled evidence — the check judged every required
/// invariant and honestly reported the ones it cannot prove, a
/// verdict no recheck on the same produced revision can overturn.
/// The lane settles `failed` with the `invariant_unproven` terminal
/// code naming the unproven items, instead of publishing and then
/// parking at `waiting` forever.
#[test]
fn an_inconclusive_assessment_settles_to_invariant_unproven() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("up1"), NOW).unwrap());
    seed_completion_evidence_minus_assessment(&store, &w, &e1, "up1");
    // A finished pass with mixed verdicts: one item proven, two the
    // check honestly could not prove.
    record_unassessed_observation(
        &store,
        &w,
        ObservationFact::Assessment {
            invocation_id: None,
            target: target("sha-1"),
            set_digest: "invariants".into(),
            complete: true,
            items: vec![
                AssessmentItem {
                    id: "tests-pass".into(),
                    verdict: AssessmentVerdict::Positive,
                    refs: vec![],
                },
                AssessmentItem {
                    id: "no-todo".into(),
                    verdict: AssessmentVerdict::Inconclusive,
                    refs: vec![],
                },
                AssessmentItem {
                    id: "fmt-clean".into(),
                    verdict: AssessmentVerdict::Inconclusive,
                    refs: vec![],
                },
            ],
        },
    );

    let report = sweep(&store, &config(), NOW).unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Failed,
        "the unproven lane settles a named terminal instead of parking: {report:?}"
    );
    assert_eq!(e.terminal_code.as_deref(), Some("invariant_unproven"));
    assert_eq!(report.terminal_failures, 1, "{report:?}");
    let detail = e
        .outcome
        .as_ref()
        .and_then(|o| o.detail.as_deref())
        .unwrap_or("");
    assert!(
        detail.contains("no-todo") && detail.contains("fmt-clean"),
        "the terminal record names every unproven item: {detail:?}"
    );
    assert!(
        !detail.contains("tests-pass"),
        "proven items are not named as unproven: {detail:?}"
    );
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .all(|r| r.role != InvocationRole::InvariantCheck),
        "a settled verdict mints no recheck"
    );

    // The settle is durable: a further sweep never re-arms it.
    let report = sweep(&store, &config(), NOW).unwrap();
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Failed,
        "{report:?}"
    );
}

/// #515: a `complete:false` assessment is not lane-terminal — the
/// timed sweep re-mints the invariant check through the same
/// `waiting → ready` path the missing-check trigger uses, bounded to
/// two rechecks per produced revision, then pauses for an operator
/// decision instead of minting checks forever.
#[test]
fn an_incomplete_assessment_rechecks_then_pauses_for_the_operator() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ic1"), NOW).unwrap());
    seed_completion_evidence_minus_assessment(&store, &w, &e1, "ic1");
    // The wedge shape: the newest assessment declares itself
    // incomplete — honest evidence the completion gate can never
    // accept, re-collected only if a fresh check judges it.
    record_unassessed_observation(&store, &w, incomplete_assessment("sha-1"));

    // One recheck's resolution: the re-minted check resolved `Done` on
    // a proven exit 0 and judged the evidence incomplete again.
    let recheck = |check_id: &str| {
        force_state(&store, &e1, ExecutionState::Waiting);
        let mut invocation = recorded_check_invocation(&e1, check_id);
        invocation.request_id = format!("{}:inv:{}", e1.0, check_id);
        apply_effects(
            &store,
            &[
                Effect::InsertInvocation { invocation },
                Effect::InsertObservation {
                    observation: check_exit_observation(&e1, check_id),
                },
            ],
        );
        record_unassessed_observation(&store, &w, incomplete_assessment("sha-1"));
    };
    let pending_checks = |store: &SqliteStore| {
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .filter(|r| r.role == InvocationRole::InvariantCheck)
            .count()
    };

    // Recheck 1: the lane re-arms through the same mint the
    // missing-check and unjudged-evidence triggers use.
    let report = sweep(&store, &config(), NOW).unwrap();
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Ready,
        "the incomplete assessment re-minted the check: {report:?}"
    );
    assert_eq!(pending_checks(&store), 1);

    // Recheck 2 judges incomplete again — one mint remains.
    recheck("ic1-check-2");
    let report = sweep(&store, &config(), NOW).unwrap();
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Ready,
        "{report:?}"
    );
    assert_eq!(pending_checks(&store), 2);

    // The bound is spent: the lane pauses with an operator-decision
    // prerequisite — the same hold an unsupported intent takes —
    // instead of minting a third recheck.
    recheck("ic1-check-3");
    let report = sweep(&store, &config(), NOW).unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "the spent bound hands the wedge to an operator: {report:?}"
    );
    assert!(
        e.repair_prerequisites
            .iter()
            .any(|p| matches!(p, RepairPrerequisite::OperatorDecision)),
        "the hold requires an operator decision: {:?}",
        e.repair_prerequisites
    );
    assert!(
        e.pause_reason
            .as_deref()
            .is_some_and(|r| r.contains("invariant assessment still incomplete")),
        "the pause names its cause: {:?}",
        e.pause_reason
    );
    assert_eq!(pending_checks(&store), 2, "no third check was minted");

    // The lane holds: a further sweep never re-arms it.
    let report = sweep(&store, &config(), NOW).unwrap();
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Paused,
        "{report:?}"
    );
    assert_eq!(pending_checks(&store), 2);
}

/// A `Negative` item is a conclusive violation, never the #515
/// "could not evaluate" shape — `bind_invariant_check` seals a
/// `Negative` report as `complete:false` too (`complete = covered &&
/// !Negative`), so the verdict item, not the flag, separates them.
/// The lane pauses for an operator decision on the spot with the
/// violation named, rather than spending the recheck bound re-judging
/// a verdict no recheck on the same revision can overturn.
#[test]
fn a_recorded_violation_pauses_the_lane_without_rechecks() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("iv1"), NOW).unwrap());
    seed_completion_evidence_minus_assessment(&store, &w, &e1, "iv1");
    // The settled violation: the newest assessment on the current
    // target carries a `Negative` verdict — the check affirmatively
    // judged an invariant violated.
    record_unassessed_observation(&store, &w, violation_assessment("sha-1"));

    let pending_checks = |store: &SqliteStore| {
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .filter(|r| r.role == InvocationRole::InvariantCheck)
            .count()
    };

    // One pass settles the lane to the operator hold — conclusive
    // evidence never mints a recheck.
    let report = sweep(&store, &config(), NOW).unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "the recorded violation hands the lane to an operator: {report:?}"
    );
    assert!(
        e.repair_prerequisites
            .iter()
            .any(|p| matches!(p, RepairPrerequisite::OperatorDecision)),
        "the hold requires an operator decision: {:?}",
        e.repair_prerequisites
    );
    assert!(
        e.pause_reason
            .as_deref()
            .is_some_and(|r| r.contains("violation")),
        "the pause names the violation, not 'still incomplete': {:?}",
        e.pause_reason
    );
    assert_eq!(pending_checks(&store), 0, "no recheck was minted");

    // The lane holds: a further sweep never re-arms it.
    let report = sweep(&store, &config(), NOW).unwrap();
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Paused,
        "{report:?}"
    );
    assert_eq!(pending_checks(&store), 0);
}

/// The one thing that outranks a recorded violation: *unjudged*
/// conclusive evidence. A newer `Pass` the satisfied check's bound
/// request never carried makes the recorded verdict stale — the lane
/// re-mints its check for a fresh judgment instead of pausing on the
/// old one.
#[test]
fn a_violation_with_unjudged_evidence_rejudges_instead_of_pausing() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("iv2"), NOW).unwrap());
    seed_completion_evidence_minus_assessment(&store, &w, &e1, "iv2");
    let artifact = "iv2-coding/artifact.json";
    // The check judged an inconclusive run…
    let judged = record_verification_result(
        &store,
        &e1,
        artifact,
        "verification_argv[0]",
        VerificationOutcome::Inconclusive,
    );
    bind_check_request_body_on(
        &store,
        &w,
        &e1,
        &format!("{}:inv:1", e1.0),
        "iv2-check",
        artifact,
        "sha-1",
        &[judged],
    );
    // …and reported `negative` — the bound violation verdict — but a
    // newer conclusive result the bound request never carried means
    // the violation is not the freshest judgment.
    record_check_report(
        &store,
        &e1,
        &format!("{}:inv:1", e1.0),
        "iv2-check",
        ReportClassification::Negative,
    );
    record_unassessed_observation(
        &store,
        &w,
        bound_to_check(violation_assessment("sha-1"), "iv2-check"),
    );
    record_verification_result(
        &store,
        &e1,
        artifact,
        "verification_argv[1]",
        VerificationOutcome::Pass,
    );

    let report = sweep(&store, &config(), NOW).unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Ready,
        "unjudged conclusive evidence takes precedence over the recorded violation: {report:?}"
    );
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert!(
        pending
            .iter()
            .any(|r| r.execution_id == e1 && r.role == InvocationRole::InvariantCheck),
        "a new InvariantCheck re-judges the fresher evidence: {pending:?}"
    );
}

// ---- Invariant-lane settlement without the missing-assessment wedge (#653) ----

/// The accepted `WorkerReport` fact the check's collection pass
/// records — execution-scoped, first-write-wins, minus the CAS bodies
/// no lane decision reads.
fn record_check_report(
    store: &SqliteStore,
    eid: &ExecutionId,
    request_id: &str,
    check_invocation_id: &str,
    classification: ReportClassification,
) {
    apply_effects(
        store,
        &[Effect::InsertObservation {
            observation: Observation {
                delivery: None,
                subject_work_id: None,
                subject_execution_id: Some(eid.clone()),
                fact: ObservationFact::WorkerReport {
                    violated_ids: vec![],
                    inconclusive_ids: vec![],
                    invocation_id: InvocationId(check_invocation_id.into()),
                    request_id: request_id.into(),
                    classification,
                    reason_code: None,
                    detail: None,
                    report: None,
                    log: None,
                },
                observed_unix_seconds: NOW,
            },
        }],
    );
}

/// The same report delivered through the observation ingest — the
/// event-driven entry the supervisor's `report()` writes.
fn emit_check_report(
    store: &SqliteStore,
    w: &WorkId,
    eid: &ExecutionId,
    request_id: &str,
    check_invocation_id: &str,
    classification: ReportClassification,
) {
    handle_observation(
        store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: Some(eid.clone()),
            fact: ObservationFact::WorkerReport {
                violated_ids: vec![],
                inconclusive_ids: vec![],
                invocation_id: InvocationId(check_invocation_id.into()),
                request_id: request_id.into(),
                classification,
                reason_code: None,
                detail: None,
                report: None,
                log: None,
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}

/// One seeded settled-check wedge: Done writer, Done+exit0
/// invariant-check Invocation with a durable v2 request body, the
/// applied publish intents and the sealed review facts — everything
/// minus the check's report and its Assessment. `produced` is the
/// subject commit the check's bound request judged.
fn check_wedge_on(store: &SqliteStore, tag: &str, produced: &str) -> (WorkId, ExecutionId) {
    let (w, e1) =
        accepted_with_execution(&handle_command(store, &config(), &submit(tag), NOW).unwrap());
    seed_completion_evidence_minus_assessment(store, &w, &e1, tag);
    bind_check_request_body_on(
        store,
        &w,
        &e1,
        &format!("{}:inv:1", e1.0),
        &format!("{tag}-check"),
        &format!("{tag}-coding/artifact.json"),
        produced,
        &[],
    );
    // The seeded writer + check stand in for the dispatches `:inv:0`
    // and `:inv:1` produced: a recheck mints under the next counter.
    let mut e = read_execution(store, &e1);
    let from = e.state.clone();
    e.invocations_used = 2;
    apply_effects(
        store,
        &[Effect::UpdateExecution {
            execution: e,
            expected_state: from,
        }],
    );
    (w, e1)
}

/// `check_wedge_on` with the seeded writer's produced commit — neither
/// the landed head nor a stale revision — as the check's subject.
fn check_wedge(store: &SqliteStore, tag: &str) -> (WorkId, ExecutionId) {
    check_wedge_on(store, tag, "artifact-digest")
}

/// The lane's assessment facts on a Work — `(complete, items)` — for
/// "never mint Assessment evidence" assertions.
fn lane_assessments(store: &SqliteStore, w: &WorkId) -> Vec<ObservationFact> {
    store
        .transact(|tx| tx.observations_for_work(w))
        .unwrap()
        .into_iter()
        .filter(|o| matches!(o.fact, ObservationFact::Assessment { .. }))
        .map(|o| o.fact)
        .collect()
}

/// #653 — the observed producing-path wedge: the check resolved
/// `Done` on a proven `Exited{0}` but its accepted report classified
/// `failure` — `invalid_request` the way the T-1a schema mismatch
/// emitted it, `internal_error` the way the adopted-path run did —
/// the report contract's no-automatic-retry class (v0.3 §6.1).
/// `Done`+exit0 alone was never usable evidence: the lane settles to
/// a named repair pause instead of parking `waiting|reconciliation`
/// until the runtime bound, and the disposition is identical whether
/// the report lands through observation ingest or a sweep pass sees
/// it already durable.
#[test]
fn a_failed_check_report_pauses_the_lane() {
    for (entry, code) in [("ingest", "invalid_request"), ("sweep", "internal_error")] {
        let tag = format!("fr-{entry}");
        let store = SqliteStore::in_memory(1).unwrap();
        let (w, e1) = check_wedge(&store, &tag);
        let check_id = format!("{tag}-check");
        let classification = ReportClassification::Failure { code: code.into() };
        if entry == "ingest" {
            emit_check_report(
                &store,
                &w,
                &e1,
                &format!("{}:inv:1", e1.0),
                &check_id,
                classification,
            );
        } else {
            record_check_report(
                &store,
                &e1,
                &format!("{}:inv:1", e1.0),
                &check_id,
                classification,
            );
            sweep(&store, &config(), NOW).unwrap();
        }
        let e = read_execution(&store, &e1);
        assert_eq!(
            e.state,
            ExecutionState::Paused,
            "{entry}: the failed check settles to a named operator hold"
        );
        assert_eq!(
            e.repair_prerequisites,
            vec![RepairPrerequisite::OperatorDecision],
            "{entry}: the hold requires an operator decision"
        );
        let reason = e.pause_reason.as_deref().unwrap_or("");
        assert!(
            reason.contains(code),
            "{entry}: the pause names the closed reason code: {reason:?}"
        );
        let decisions = store.transact(|tx| tx.recovery_decisions(&w)).unwrap();
        assert!(
            decisions
                .iter()
                .any(|d| d.classification == "invariant_check_failed"),
            "{entry}: the decision ledger names the classification: {decisions:?}"
        );
        assert!(
            store
                .transact(|tx| tx.pending_requests())
                .unwrap()
                .iter()
                .all(|r| r.role != InvocationRole::InvariantCheck),
            "{entry}: §6.1 authorizes no automatic retry mint"
        );
        assert!(
            lane_assessments(&store, &w).is_empty(),
            "{entry}: no Assessment evidence is manufactured"
        );
    }
}

/// #653 — the adopted-path wedge: an `adopt`-bound Work's check ran
/// against the adopted head and reported `failed/internal_error`.
/// The adopted scope reads every recorded check the same way — the
/// same named pause, through the same decision row.
#[test]
fn a_failed_check_report_pauses_the_adopted_lane() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) = accepted_with_execution(
        &handle_command(&store, &config(), &adopt("ad-fr", 'a', "cr-8"), NOW).unwrap(),
    );
    let check_id = "ad-fr-check".to_string();
    let request_id = format!("{}:inv:check", e1.0);
    let mut check = recorded_check_invocation(&e1, &check_id);
    check.request_id = request_id.clone();
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation { invocation: check },
            Effect::InsertObservation {
                observation: check_exit_observation(&e1, &check_id),
            },
        ],
    );
    bind_check_request_body_on(
        &store,
        &w,
        &e1,
        &request_id,
        &check_id,
        "adopted/artifact.json",
        &hex40('a'),
        &[],
    );
    force_state(&store, &e1, ExecutionState::Waiting);
    emit_check_report(
        &store,
        &w,
        &e1,
        &request_id,
        &check_id,
        ReportClassification::Failure {
            code: "internal_error".into(),
        },
    );
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "the adopted lane settles the same way"
    );
    assert!(
        e.pause_reason
            .as_deref()
            .is_some_and(|r| r.contains("internal_error")),
        "{:?}",
        e.pause_reason
    );
    assert!(lane_assessments(&store, &w).is_empty());
}

/// #653 D6/D5 — `unavailable`, `absent`, and `invalid` check reports
/// are settled non-positive evidence the lane answers with the same
/// bounded recheck a missing check gets: `waiting → ready` under the
/// per-produced-revision bound — never a park, never `checked`.
#[test]
fn nonpositive_check_reports_recheck_the_lane() {
    for (tag, classification) in [
        ("rc-unavail", ReportClassification::Unavailable),
        (
            "rc-invalid",
            ReportClassification::Invalid {
                reasons: vec!["report.malformed".into()],
            },
        ),
        ("rc-absent", ReportClassification::Absent),
    ] {
        let store = SqliteStore::in_memory(1).unwrap();
        let (w, e1) = check_wedge(&store, tag);
        emit_check_report(
            &store,
            &w,
            &e1,
            &format!("{}:inv:1", e1.0),
            &format!("{tag}-check"),
            classification,
        );
        let e = read_execution(&store, &e1);
        assert_eq!(
            e.state,
            ExecutionState::Ready,
            "{tag}: the non-positive report re-drives the lane"
        );
        assert!(
            store
                .transact(|tx| tx.pending_requests())
                .unwrap()
                .iter()
                .any(|r| r.execution_id == e1 && r.role == InvocationRole::InvariantCheck),
            "{tag}: a fresh check is minted under the lane bound"
        );
        assert!(
            lane_assessments(&store, &w).is_empty(),
            "{tag}: no Assessment evidence is manufactured"
        );
    }
}

/// #653 — `invalid` sealed solely for `limit_exceeded` is #650's
/// undeliverable-collection wedge on the check's own report: the
/// report exists but could not be delivered under the bound, so a
/// recheck only re-runs the same pass to re-seal the same refusal.
/// The lane takes the producing writer's disposition instead — since
/// #670 the sealed refusal is permanent under the bound, so the
/// Execution fails terminal as `collection_limit_exceeded`, never a
/// doomed recheck mint, never a pause that only burns the runtime bound.
#[test]
fn an_over_bound_check_report_fails_terminal() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) = check_wedge(&store, "rc-limit");
    emit_check_report(
        &store,
        &w,
        &e1,
        &format!("{}:inv:1", e1.0),
        "rc-limit-check",
        ReportClassification::Invalid {
            reasons: vec!["limit_exceeded".into()],
        },
    );
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Failed,
        "the undeliverable check report settles the Execution terminal"
    );
    assert_eq!(
        e.terminal_code.as_deref(),
        Some("collection_limit_exceeded"),
        "the terminal code names the durable refusal"
    );
    let decisions = store.transact(|tx| tx.recovery_decisions(&w)).unwrap();
    assert!(
        decisions
            .iter()
            .any(|d| d.detail.contains("collection_limit_exceeded")),
        "the decision ledger names the classification: {decisions:?}"
    );
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .all(|r| r.role != InvocationRole::InvariantCheck),
        "no recheck re-runs a pass that can only re-seal the refusal"
    );
    assert!(
        lane_assessments(&store, &w).is_empty(),
        "no Assessment evidence is manufactured"
    );
}

/// #653 D5/D6 exhaustion — the recheck bound is per produced
/// revision: non-positive reports that keep resolving burn the lane
/// bound and then pause with the classification naming the cause,
/// never minting checks forever. `unavailable` spends its own bound
/// instead (#456): `recovery.unavailable_retries` (3) tolerates three
/// unavailable results before the fourth pauses the lane.
#[test]
fn nonpositive_check_reports_exhaust_the_lane_bound() {
    for (tag, classification, classification_name, rechecks) in [
        (
            "rx-absent",
            ReportClassification::Absent,
            "invariant_check_unsatisfied",
            2,
        ),
        (
            "rx-unavail",
            ReportClassification::Unavailable,
            "invariant_check_unavailable",
            3,
        ),
    ] {
        let store = SqliteStore::in_memory(1).unwrap();
        let (w, e1) = check_wedge(&store, tag);
        record_check_report(
            &store,
            &e1,
            &format!("{}:inv:1", e1.0),
            &format!("{tag}-check"),
            classification.clone(),
        );
        // Each re-minted check resolves `Done` on a proven exit 0 and
        // reports the same non-positive class under its own request.
        for seq in 1..=rechecks {
            sweep(&store, &config(), NOW).unwrap();
            assert_eq!(
                read_execution(&store, &e1).state,
                ExecutionState::Ready,
                "{tag}: recheck {seq} minted"
            );
            let bound_request_ids: std::collections::BTreeSet<String> = store
                .transact(|tx| {
                    Ok(tx
                        .invocations_for_execution(&e1)?
                        .iter()
                        .map(|i| i.request_id.clone())
                        .collect())
                })
                .unwrap();
            let pending = store.transact(|tx| tx.pending_requests()).unwrap();
            let request_id = pending
                .iter()
                .find(|r| {
                    r.execution_id == e1
                        && r.role == InvocationRole::InvariantCheck
                        && !bound_request_ids.contains(&r.request_id)
                })
                .map(|r| r.request_id.clone())
                .unwrap_or_else(|| panic!("{tag}: a check request is durable"));
            let check_id = format!("{tag}-check-{seq}");
            force_state(&store, &e1, ExecutionState::Waiting);
            let mut check = recorded_check_invocation(&e1, &check_id);
            check.request_id = request_id.clone();
            apply_effects(
                &store,
                &[
                    Effect::InsertInvocation { invocation: check },
                    // The dispatch consumed the minted request at spawn.
                    Effect::MarkRequestConsumed {
                        request_id: request_id.clone(),
                    },
                    Effect::InsertObservation {
                        observation: check_exit_observation(&e1, &check_id),
                    },
                ],
            );
            // The lane's mint already recorded the request row; the
            // dispatch's exported body is what binds the subject — the
            // pending produced revision the lane is settling (#660:
            // the bound is per judged subject).
            bind_check_body_on(
                &store,
                &w,
                &e1,
                &request_id,
                &check_id,
                &format!("{tag}-coding/artifact.json"),
                "artifact-digest",
                &[],
            );
            record_check_report(&store, &e1, &request_id, &check_id, classification.clone());
        }
        // The bound is spent — the lane pauses instead of minting past
        // it: two rechecks on one produced revision for `absent`, three
        // consumed unavailable retries Work-wide for `unavailable` (#456).
        let report = sweep(&store, &config(), NOW).unwrap();
        let e = read_execution(&store, &e1);
        assert_eq!(
            e.state,
            ExecutionState::Paused,
            "{tag}: the spent bound hands the lane to an operator: {report:?}"
        );
        let decisions = store.transact(|tx| tx.recovery_decisions(&w)).unwrap();
        assert!(
            decisions
                .iter()
                .any(|d| d.classification == classification_name),
            "{tag}: exhaustion is named and observable: {decisions:?}"
        );
        assert!(
            store
                .transact(|tx| tx.pending_requests())
                .unwrap()
                .iter()
                .all(|r| r.role != InvocationRole::InvariantCheck),
            "{tag}: no check past the bound"
        );
    }
}

/// #456 run 5 — the `unavailable` report is never `checked`: it spends
/// one unit of the Work-wide `recovery.unavailable_retries` account and
/// the lane mints a fresh check through the same `waiting → ready`
/// admission. The re-issued check's `success` then completes the Work
/// through the ordinary publish → bound-assessment path.
#[test]
fn an_unavailable_check_reissues_and_a_success_completes() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) = check_wedge(&store, "uok");
    record_check_report(
        &store,
        &e1,
        &format!("{}:inv:1", e1.0),
        "uok-check",
        ReportClassification::Unavailable,
    );
    // The first unavailable result spends one retry and re-issues.
    sweep(&store, &config(), NOW).unwrap();
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Ready,
        "an unavailable report re-requests the check inside the account"
    );
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    let request_id = pending
        .iter()
        .find(|r| r.execution_id == e1 && r.role == InvocationRole::InvariantCheck)
        .map(|r| r.request_id.clone())
        .expect("the re-issued check request is durable");
    // The re-issued check runs to `Done`+exit0 under the same bound
    // subject and reports `success` through the ingest path.
    let check_id = "uok-check-1";
    force_state(&store, &e1, ExecutionState::Waiting);
    let mut check = recorded_check_invocation(&e1, check_id);
    check.request_id = request_id.clone();
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation { invocation: check },
            Effect::MarkRequestConsumed {
                request_id: request_id.clone(),
            },
            Effect::InsertObservation {
                observation: check_exit_observation(&e1, check_id),
            },
        ],
    );
    bind_check_body_on(
        &store,
        &w,
        &e1,
        &request_id,
        check_id,
        "uok-coding/artifact.json",
        "artifact-digest",
        &[],
    );
    emit_check_report(
        &store,
        &w,
        &e1,
        &request_id,
        check_id,
        ReportClassification::Success,
    );
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Waiting,
        "the success authorized the publish; completion waits on the bound assessment"
    );
    // The publish lands the judged revision as the head; the deferred
    // bind — check, review, and the positive assessment the check
    // earned — completes the Work.
    emit_work_fact(
        &store,
        &w,
        ObservationFact::ChangeHead {
            change: change(),
            head: rev("artifact-digest"),
        },
    );
    emit_work_fact(
        &store,
        &w,
        ObservationFact::Check {
            change: change(),
            head: rev("artifact-digest"),
            check_id: "ci".into(),
            producer: publisher(),
            conclusion: CheckConclusion::Success,
        },
    );
    emit_work_fact(
        &store,
        &w,
        ObservationFact::Review {
            target: target("artifact-digest"),
            source: "rev".into(),
            source_revision: None,
            completeness: Completeness::Complete,
            occurrences: vec![],
        },
    );
    emit_work_fact(
        &store,
        &w,
        bound_to_check(positive_assessment("artifact-digest"), check_id),
    );
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Succeeded,
        "the re-issued check's success completes the Work"
    );
    assert_eq!(e.outcome.unwrap().code.as_deref(), Some("succeeded"));
}

/// #456 — the unavailable account is policy-configured and stamped at
/// acceptance: a Work admitted under `recovery.unavailable_retries = 1`
/// mints exactly one re-issue, and the second unavailable result pauses
/// the lane naming the exhausted account — never an indefinite
/// `waiting` park, and a config change can never reset the count.
#[test]
fn the_unavailable_retry_account_is_policy_configured() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.policy.unavailable_retries = 1;
    // `check_wedge` under the tightened policy: the configured bound is
    // stamped into the Work's `WorkPolicy` at acceptance — every field
    // frozen but the `extend-budget`-widenable
    // `automatic_time_limit_seconds` (#709).
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &cfg, &submit("uacfg"), NOW).unwrap());
    seed_completion_evidence_minus_assessment(&store, &w, &e1, "uacfg");
    bind_check_request_body_on(
        &store,
        &w,
        &e1,
        &format!("{}:inv:1", e1.0),
        "uacfg-check",
        "uacfg-coding/artifact.json",
        "artifact-digest",
        &[],
    );
    let mut e = read_execution(&store, &e1);
    let from = e.state.clone();
    e.invocations_used = 2;
    apply_effects(
        &store,
        &[Effect::UpdateExecution {
            execution: e,
            expected_state: from,
        }],
    );
    record_check_report(
        &store,
        &e1,
        &format!("{}:inv:1", e1.0),
        "uacfg-check",
        ReportClassification::Unavailable,
    );
    // used=1 against bound=1: the one configured retry still mints.
    sweep(&store, &cfg, NOW).unwrap();
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Ready,
        "the configured retry re-issues the check"
    );
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    let request_id = pending
        .iter()
        .find(|r| r.execution_id == e1 && r.role == InvocationRole::InvariantCheck)
        .map(|r| r.request_id.clone())
        .expect("the re-issued check request is durable");
    let check_id = "uacfg-check-1";
    force_state(&store, &e1, ExecutionState::Waiting);
    let mut check = recorded_check_invocation(&e1, check_id);
    check.request_id = request_id.clone();
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation { invocation: check },
            Effect::MarkRequestConsumed {
                request_id: request_id.clone(),
            },
            Effect::InsertObservation {
                observation: check_exit_observation(&e1, check_id),
            },
        ],
    );
    bind_check_body_on(
        &store,
        &w,
        &e1,
        &request_id,
        check_id,
        "uacfg-coding/artifact.json",
        "artifact-digest",
        &[],
    );
    record_check_report(
        &store,
        &e1,
        &request_id,
        check_id,
        ReportClassification::Unavailable,
    );
    // used=2 against bound=1: the account is spent — the lane pauses
    // for an operator decision naming the cause, not another mint.
    sweep(&store, &cfg, NOW).unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "the spent account hands the lane to an operator"
    );
    assert!(
        e.pause_reason
            .as_deref()
            .is_some_and(|r| r.contains("recovery.unavailable_retries")),
        "the pause names the exhausted account: {:?}",
        e.pause_reason
    );
    let decisions = store.transact(|tx| tx.recovery_decisions(&w)).unwrap();
    assert!(
        decisions
            .iter()
            .any(|d| d.classification == "invariant_check_unavailable"),
        "exhaustion is named and observable: {decisions:?}"
    );
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .all(|r| r.role != InvocationRole::InvariantCheck),
        "no check past the account"
    );
}

/// #653 D3 — a `Done`+exit0 check whose report collection has not
/// recorded a verdict yet is evidence in flight, never `checked`: the
/// lane waits — the deferred-report sweep bounds the collection —
/// and mints no replacement and no publish.
#[test]
fn a_check_awaiting_its_report_waits() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) = check_wedge(&store, "pend");
    sweep(&store, &config(), NOW).unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Waiting,
        "collection in flight is a wait, never a settle"
    );
    assert_eq!(
        e.waiting_reason,
        Some(WaitingReason::Ci),
        "the wait the world entered is the one it keeps: {:?}",
        e.waiting_reason
    );
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .all(|r| r.role != InvocationRole::InvariantCheck),
        "no duplicate check is minted over in-flight collection"
    );
    assert!(lane_assessments(&store, &w).is_empty());
}

/// #653 D9/D12 — a `success` report whose bound subject is neither
/// the current target head nor the pending produced revision judges a
/// stale artifact: evidence for a revision the lane no longer
/// publishes, so it earns a bounded recheck — not the stale verdict.
/// A subject matching the accepted head while a newer produced
/// revision is still pending is the same superseded shape (#660).
#[test]
fn a_check_report_for_a_stale_subject_rechecks() {
    let store = SqliteStore::in_memory(1).unwrap();
    // The check's bound subject is a commit that is neither the
    // accepted head (`sha-1`) nor the produced token.
    let (w, e1) = check_wedge_on(&store, "stale", &hex40('9'));
    emit_check_report(
        &store,
        &w,
        &e1,
        &format!("{}:inv:1", e1.0),
        "stale-check",
        ReportClassification::Success,
    );
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Ready,
        "a stale-subject check earns a bounded recheck"
    );
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .any(|r| r.execution_id == e1 && r.role == InvocationRole::InvariantCheck),
        "a fresh check is minted for the live subject"
    );
}

/// #653 D10 — a `success` report whose bound subject IS the current
/// target head — the produced revision whose publish already landed,
/// nothing newer pending — waits for the deferred bind: the binder
/// owes the member verdicts and the lane parks on the report's
/// pending assessment, never `checked` and never re-minted.
#[test]
fn a_success_report_awaiting_its_assessment_waits() {
    let store = SqliteStore::in_memory(1).unwrap();
    // The produced revision landed: the accepted head reads it, so a
    // check bound to it judges the current head itself — the only
    // `CurrentHead` shape under the pending-aware subject rule (#660).
    let (w, e1) = check_wedge_on(&store, "wait-bind", "artifact-digest");
    emit_work_fact(
        &store,
        &w,
        ObservationFact::ChangeHead {
            change: change(),
            head: rev("artifact-digest"),
        },
    );
    emit_check_report(
        &store,
        &w,
        &e1,
        &format!("{}:inv:1", e1.0),
        "wait-bind-check",
        ReportClassification::Success,
    );
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Waiting,
        "the bind is in flight — neither settle nor recheck"
    );
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .all(|r| r.role != InvocationRole::InvariantCheck),
        "no recheck while the deferred bind owns the verdict"
    );
}

/// #653 — the parameterized gate row: an earlier positive
/// `Assessment` the current check never earned — stale, superseded,
/// or unbound under a v2 lane — must NOT satisfy the gate when the
/// check's own newer report is `failed`, `absent`, or `invalid`.
/// Pre-fix the bare `Done`+exit0 record plus any positive fact
/// completed the lane regardless of the report; post-fix the
/// report's class drives the named disposition and the unearned
/// positive never counts.
#[test]
fn a_stale_positive_assessment_never_satisfies_the_gate() {
    for (tag, classification, settled) in [
        (
            "sp-failed",
            ReportClassification::Failure {
                code: "internal_error".into(),
            },
            ExecutionState::Paused,
        ),
        (
            "sp-absent",
            ReportClassification::Absent,
            ExecutionState::Ready,
        ),
        (
            "sp-invalid",
            ReportClassification::Invalid {
                reasons: vec!["report.malformed".into()],
            },
            ExecutionState::Ready,
        ),
    ] {
        let store = SqliteStore::in_memory(1).unwrap();
        let (w, e1) = check_wedge(&store, tag);
        // The earlier positive the current check did not earn —
        // recorded against the same target, bound to nothing the
        // lane's latest check produced.
        emit_work_fact(&store, &w, positive_assessment("sha-1"));
        emit_check_report(
            &store,
            &w,
            &e1,
            &format!("{}:inv:1", e1.0),
            &format!("{tag}-check"),
            classification,
        );
        let e = read_execution(&store, &e1);
        assert_eq!(
            e.state, settled,
            "{tag}: the newer non-positive report — not the stale positive — settles the lane: {e:?}"
        );
        assert_ne!(
            e.state,
            ExecutionState::Succeeded,
            "{tag}: a stale positive never opens the publish gate"
        );
    }
}

/// #653 — late and duplicate report evidence re-derives the same
/// disposition: the first accepted report stands, a replayed
/// identical fact mints nothing twice, and a `WorkerReportConflict`
/// changes no settled verdict.
#[test]
fn a_duplicate_or_conflicting_check_report_never_double_settles() {
    for (tag, classification, settled) in [
        (
            "dup-failed",
            ReportClassification::Failure {
                code: "internal_error".into(),
            },
            ExecutionState::Paused,
        ),
        (
            "dup-absent",
            ReportClassification::Absent,
            ExecutionState::Ready,
        ),
    ] {
        let store = SqliteStore::in_memory(1).unwrap();
        let (w, e1) = check_wedge(&store, tag);
        let check_id = format!("{tag}-check");
        let request_id = format!("{}:inv:1", e1.0);
        emit_check_report(
            &store,
            &w,
            &e1,
            &request_id,
            &check_id,
            classification.clone(),
        );
        assert_eq!(
            read_execution(&store, &e1).state,
            settled,
            "{tag}: the first accepted report drives the named disposition"
        );
        // Re-deliver the identical fact — an at-least-once replay —
        // then the conflicting-bytes marker the collector records when
        // a second read disagrees.
        emit_check_report(&store, &w, &e1, &request_id, &check_id, classification);
        emit_work_fact(
            &store,
            &w,
            ObservationFact::WorkerReportConflict {
                invocation_id: InvocationId(check_id.clone()),
                request_id: request_id.clone(),
                accepted_report: None,
                observed_report: None,
            },
        );
        sweep(&store, &config(), NOW).unwrap();
        let e = read_execution(&store, &e1);
        assert_eq!(
            e.state, settled,
            "{tag}: replayed and conflicting evidence re-derives the same state"
        );
        let checks: Vec<_> = store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .into_iter()
            .filter(|r| r.execution_id == e1 && r.role == InvocationRole::InvariantCheck)
            .collect();
        assert!(
            checks.len() <= 1,
            "{tag}: no duplicate mint over replayed evidence: {checks:?}"
        );
        let decisions = store.transact(|tx| tx.recovery_decisions(&w)).unwrap();
        let named = decisions
            .iter()
            .filter(|d| d.classification.starts_with("invariant_check_"))
            .count();
        assert!(
            named <= 1,
            "{tag}: the disposition is recorded once: {decisions:?}"
        );
    }
}

/// Settlement clears recorded deferrals on EVERY completion path: a
/// `sweep_conflict` left against a `waiting` Execution must not
/// survive when ingest assessment settles it. Terminal Executions are
/// never revisited by the sweep listing, and the `capacity` Query
/// surfaces every deferral row — a stale explanation would persist
/// forever.
#[test]
fn ingest_completion_clears_a_recorded_deferral() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("df1"), NOW).unwrap());
    seed_completion_evidence_minus_assessment(&store, &w, &e1, "df1");
    // A prior sweep conflict left its explanation behind.
    apply_effects(
        &store,
        &[Effect::RecordDeferral {
            execution_id: e1.clone(),
            reason: "sweep_conflict".into(),
            diagnostic: "injected per-item conflict".into(),
        }],
    );
    // Ingest assessment — not the sweep — settles the Execution.
    emit_work_fact(&store, &w, positive_assessment("sha-1"));
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Succeeded);
    assert!(
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .all(|d| d.execution_id != e1),
        "a terminal Execution is never a deferred one"
    );
}

/// #516: an outbox hold row is one record per `action_id` —
/// re-recording preserves `since_seq` and advances `last_seen_seq`,
/// `ClearOutboxHold` deletes it, and a settle receipt
/// (`UpdateHostActionIntent`) supersedes it on every path.
#[test]
fn an_outbox_hold_is_upserted_cleared_and_superseded_on_settle() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, _e) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("oh1"), NOW).unwrap());
    let record = |kind: OutboxHoldKind, reason: &str| Effect::RecordOutboxHold {
        action_id: "act-hold".into(),
        work_id: w.clone(),
        hold_kind: kind,
        reason: reason.into(),
    };
    let holds = |store: &SqliteStore| store.transact(|tx| tx.outbox_holds()).unwrap();

    apply_effects(
        &store,
        &[record(OutboxHoldKind::Skipped, "missing_execution")],
    );
    let first = holds(&store);
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].kind, OutboxHoldKind::Skipped);
    assert_eq!(first[0].reason, "missing_execution");
    assert_eq!(first[0].since_seq, first[0].last_seen_seq);

    apply_effects(&store, &[record(OutboxHoldKind::Deferred, "max_items")]);
    let again = holds(&store);
    assert_eq!(again.len(), 1, "one row per intent, not a log per pass");
    assert_eq!(again[0].since_seq, first[0].since_seq);
    assert!(again[0].last_seen_seq > first[0].last_seen_seq);
    assert_eq!(again[0].kind, OutboxHoldKind::Deferred);

    // A receipt is the intent's newest outcome: the hold is
    // superseded even when the update names no live intent row.
    apply_effects(
        &store,
        &[Effect::UpdateHostActionIntent {
            action_id: "act-hold".into(),
            status: HostActionStatus::Applied,
            authenticated_actor: None,
            effects: vec![],
        }],
    );
    assert!(holds(&store).is_empty(), "a settle supersedes the hold");

    apply_effects(&store, &[record(OutboxHoldKind::Skipped, "host_mismatch")]);
    apply_effects(
        &store,
        &[Effect::ClearOutboxHold {
            action_id: "act-hold".into(),
        }],
    );
    assert!(holds(&store).is_empty(), "an explicit clear deletes too");
}

/// S-3a (#149) review fix: `Done` records only that the check process
/// resolved — the publish gate counts it solely on its own proven
/// `Exited{0}` evidence. A failed, signaled, or status-unproven check
/// exit is resolved-but-not-conforming: no publish intent is recorded
/// and the lane re-requests the check under the same reservation.
#[test]
fn a_failed_or_unproven_check_exit_never_opens_the_publish_gate() {
    // `emit_exit` = whether the check's own `Exited` observation is
    // delivered; `exit_code` is the status the port proved — `None`
    // models a reparented, signaled, or otherwise unproven exit.
    for (label, emit_exit, exit_code) in [
        ("check-nonzero", true, Some(1)),
        ("check-unproven", true, None),
        ("check-missing", false, None),
    ] {
        let store = SqliteStore::in_memory(1).unwrap();
        let (_w, eid) = accepted_with_execution(
            &handle_command(&store, &config(), &submit(label), NOW).unwrap(),
        );
        force_state(&store, &eid, ExecutionState::Waiting);
        let mut coding = recorded_invocation(&eid, "coding");
        coding.state = InvocationState::Done;
        coding.required_artifacts = vec![RequiredArtifact {
            kind: "artifact.json".into(),
            path: "artifact.json".into(),
            expected_digest: None,
        }];
        let artifact = || Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(eid.clone()),
            fact: ObservationFact::Artifact {
                invocation_id: InvocationId("coding".into()),
                required_artifact: "artifact.json".into(),
                state: ArtifactFact::Present {
                    digest: "artifact-digest".into(),
                },
            },
            observed_unix_seconds: NOW,
        };
        apply_effects(
            &store,
            &[
                Effect::InsertInvocation { invocation: coding },
                Effect::InsertObservation {
                    observation: artifact(),
                },
                Effect::InsertInvocation {
                    invocation: recorded_check_invocation(&eid, "check"),
                },
            ],
        );
        // Drive `maybe_publish`: the check's own exit fact, or — when
        // no exit evidence exists at all — a repeated artifact report.
        let trigger = if emit_exit {
            Observation {
                delivery: None,
                subject_work_id: None,
                subject_execution_id: Some(eid.clone()),
                fact: ObservationFact::ProcessState {
                    invocation_id: InvocationId("check".into()),
                    process_identity: String::new(),
                    state: ProcessStateFact::Exited,
                    exit_code,
                },
                observed_unix_seconds: NOW,
            }
        } else {
            artifact()
        };
        workloop_core::work::handle_observation(&store, &config(), &trigger, NOW).unwrap();
        let intents = store.transact(|tx| tx.action_intents()).unwrap();
        assert!(
            intents
                .iter()
                .all(|i| !matches!(i.action, HostAction::PushRef { .. })),
            "{label}: a non-conforming check exit must never publish: {intents:?}"
        );
        let pending = store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .into_iter()
            .filter(|r| r.execution_id == eid)
            .collect::<Vec<_>>();
        assert!(
            pending
                .iter()
                .any(|r| r.role == InvocationRole::InvariantCheck),
            "{label}: the unsatisfied lane re-requests the check"
        );
    }
}

#[test]
fn completion_requires_artifacts_publication_and_resolved_writers() {
    for scenario in [
        "no_coding",
        "missing",
        "corrupt",
        "writer",
        "unpublished",
        "complete",
    ] {
        let store = SqliteStore::in_memory(1).unwrap();
        let (w, eid) = accepted_with_execution(
            &handle_command(&store, &config(), &submit(scenario), NOW).unwrap(),
        );
        force_state(&store, &eid, ExecutionState::Waiting);
        store
            .transact(|tx| {
                if scenario != "no_coding" {
                    let mut invocation = recorded_invocation(&eid, "coding");
                    invocation.state = if scenario == "writer" {
                        InvocationState::Running
                    } else {
                        InvocationState::Done
                    };
                    invocation.required_artifacts = vec![RequiredArtifact {
                        kind: "artifact.json".into(),
                        path: "artifact.json".into(),
                        expected_digest: None,
                    }];
                    tx.apply(&Effect::InsertInvocation { invocation })?;
                    if scenario == "complete" {
                        // Completion additionally requires the
                        // invariant-check Invocation's own durable
                        // record after the producing Invocation, plus
                        // its proven `Exited{0}` process evidence.
                        let mut check = recorded_invocation(&eid, "check");
                        check.role = InvocationRole::InvariantCheck;
                        check.state = InvocationState::Done;
                        check.request_id = format!("{}:inv:1", eid.0);
                        tx.apply(&Effect::InsertInvocation { invocation: check })?;
                        tx.apply(&Effect::InsertObservation {
                            observation: check_exit_observation(&eid, "check"),
                        })?;
                        // The produced revision's durable record
                        // (Stage C, M01): the acknowledged handoff
                        // commits the produced commit — artifact facts
                        // alone leave the newest produce in flight.
                        tx.apply(&Effect::UpsertHandoff {
                            handoff: ArtifactHandoff {
                                artifact_id: "coding/artifact.json".into(),
                                invocation_id: InvocationId("coding".into()),
                                request_id: format!("{}:inv:0", eid.0),
                                work_id: w.clone(),
                                execution_id: eid.clone(),
                                base: "base-sha".into(),
                                produced: Some("artifact-digest".into()),
                                manifest_digest: Some("manifest-digest".into()),
                                state: HandoffState::Acknowledged,
                                invalid_reason: None,
                                attempt: 0,
                                verification_placement: None,
                                recorded_seq: 0,
                            },
                            expected_seq: 0,
                        })?;
                    }
                    if scenario != "missing" {
                        tx.apply(&Effect::InsertObservation {
                            observation: Observation {
                                delivery: None,
                                subject_work_id: Some(w.clone()),
                                subject_execution_id: Some(eid.clone()),
                                fact: ObservationFact::Artifact {
                                    invocation_id: InvocationId("coding".into()),
                                    required_artifact: "artifact.json".into(),
                                    state: if scenario == "corrupt" {
                                        ArtifactFact::Corrupt { reason: None }
                                    } else {
                                        ArtifactFact::Present {
                                            digest: "artifact-digest".into(),
                                        }
                                    },
                                },
                                observed_unix_seconds: NOW,
                            },
                        })?;
                    }
                }
                for (action_id, action, status) in [
                    (
                        "act-push",
                        HostAction::PushRef {
                            branch: format!("work/{}", w.0),
                            produced: rev("artifact-digest"),
                            expected_prior: None,
                        },
                        HostActionStatus::Applied,
                    ),
                    (
                        "act-open",
                        HostAction::OpenChangeRequest {
                            source_branch: format!("work/{}", w.0),
                            target_branch: "main".into(),
                            title: "change".into(),
                            body: String::new(),
                        },
                        if scenario == "unpublished" {
                            HostActionStatus::Failed {
                                reason: "declined".into(),
                            }
                        } else {
                            HostActionStatus::Applied
                        },
                    ),
                ] {
                    tx.apply(&Effect::InsertHostActionIntent {
                        intent: HostActionIntent {
                            action_id: action_id.into(),
                            work_id: w.clone(),
                            host: host(),
                            repository: repo(),
                            role: ActorRole::Publication,
                            actor: publisher(),
                            action,
                            payload_digest: "test".into(),
                            status,
                            authenticated_actor: None,
                            effects: vec![],
                            created_seq: 0,
                        },
                    })?;
                }
                Ok(())
            })
            .unwrap();
        seed_change(&store, &w, "head", NOW);
        for fact in [
            ObservationFact::Check {
                change: change(),
                head: rev("head"),
                check_id: "ci".into(),
                producer: publisher(),
                conclusion: CheckConclusion::Success,
            },
            ObservationFact::Review {
                target: target("head"),
                source: "reviewer".into(),
                source_revision: None,
                completeness: Completeness::Complete,
                occurrences: vec![],
            },
            ObservationFact::Assessment {
                invocation_id: None,
                target: target("head"),
                set_digest: "invariants".into(),
                complete: true,
                items: vec![AssessmentItem {
                    id: "inv-1".into(),
                    verdict: AssessmentVerdict::Positive,
                    refs: vec![],
                }],
            },
        ] {
            workloop_core::work::handle_observation(
                &store,
                &config(),
                &Observation {
                    delivery: None,
                    subject_work_id: Some(w.clone()),
                    subject_execution_id: None,
                    fact,
                    observed_unix_seconds: NOW,
                },
                NOW,
            )
            .unwrap();
        }
        assert_eq!(
            read_execution(&store, &eid).state,
            if scenario == "complete" {
                ExecutionState::Succeeded
            } else if scenario == "unpublished" {
                // The lane's gate evidence landing re-drives
                // `maybe_publish`: no satisfied check exists, so the
                // bounded re-mint runs — the same disposition a sweep
                // pass reaches (#653).
                ExecutionState::Ready
            } else {
                ExecutionState::Waiting
            },
            "{scenario}"
        );
    }
}

#[test]
fn dispatch_state_conflict_defers_only_the_conflicted_execution() {
    let root = std::env::temp_dir().join(format!(
        "workloop-dispatch-state-conflict-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&root).unwrap();
    let db = root.join("store.db");
    let store = SqliteStore::open(&db, 2).unwrap();
    let (_, first) = accepted_with_execution(
        &handle_command(&store, &config(), &submit("state-conflict-first"), NOW).unwrap(),
    );
    let (_, second) = accepted_with_execution(
        &handle_command(&store, &config(), &submit("state-conflict-second"), NOW).unwrap(),
    );
    let connection = rusqlite::Connection::open(&db).unwrap();
    connection
        .execute_batch(
            "CREATE TRIGGER refuse_first_admission BEFORE UPDATE OF state ON executions
         WHEN OLD.enqueued_seq = (SELECT MIN(enqueued_seq) FROM executions)
          AND NEW.state = 'ready'
         BEGIN SELECT RAISE(IGNORE); END;",
        )
        .unwrap();
    let admitted = store
        .transact(|tx| dispatch_once(tx, &config(), NOW))
        .expect("a guarded state conflict must not abort the dispatch scan");
    assert_eq!(admitted, vec![second.clone()]);
    assert_eq!(read_execution(&store, &first).state, ExecutionState::Queued);
    assert_eq!(read_execution(&store, &second).state, ExecutionState::Ready);
    store
        .transact(|tx| {
            assert_eq!(tx.slot_holders()?.len(), 1);
            assert_eq!(tx.reservations()?.len(), 2);
            assert_eq!(tx.pending_requests()?.len(), 1);
            let deferrals = tx.deferrals()?;
            assert_eq!(deferrals.len(), 1);
            assert_eq!(deferrals[0].execution_id, first);
            assert_eq!(deferrals[0].reason, "dispatch_conflict");
            Ok(())
        })
        .unwrap();
    connection
        .execute_batch("DROP TRIGGER refuse_first_admission;")
        .unwrap();
}

fn temp_root(tag: &str) -> std::path::PathBuf {
    let root = std::env::temp_dir().join(format!(
        "workloop-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&root).unwrap();
    root
}

/// Regression (acceptance): a target-branch-only move makes the sealed
/// round's recorded target stale — the head did not move, the diff
/// target did, and a judgment against the old set is refused.
#[test]
fn target_branch_move_stales_the_sealed_round() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _) = accepted_with_execution(
        &handle_command(&store, &config(), &submit("k-target-move"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    seal_review(&store, &work_id, "h1", &["a"]);
    // The target branch advances under an unchanged head.
    apply_effects(
        &store,
        &[Effect::InsertObservation {
            observation: Observation {
                delivery: None,
                subject_work_id: Some(work_id.clone()),
                subject_execution_id: None,
                fact: ObservationFact::BranchState {
                    repository: repo(),
                    branch: "main".into(),
                    state: BranchState::At {
                        revision: rev("main-2"),
                    },
                },
                observed_unix_seconds: NOW + 1,
            },
        }],
    );
    let decision = handle_command(
        &store,
        &config(),
        &judge_request(&store, "j-tm", &work_id, 2, "h1", FindingChoice::Fix),
        NOW + 2,
    )
    .unwrap();
    assert_eq!(
        reject_reason(&decision),
        RejectionCode::StaleHead,
        "a target-branch move stales the round's recorded target"
    );
}

/// Emit a target-branch revision observation through the ordinary
/// ingest path so `current_target` and the assessment pass observe the
/// move together.
fn emit_branch_state(store: &SqliteStore, work_id: &WorkId, revision: &str, at: i64) {
    workloop_core::work::handle_observation(
        store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::BranchState {
                repository: repo(),
                branch: "main".into(),
                state: BranchState::At {
                    revision: rev(revision),
                },
            },
            observed_unix_seconds: at,
        },
        at,
    )
    .unwrap();
}

fn moved_target(head: &str, target_revision: &str) -> DiffTarget {
    DiffTarget {
        change: change(),
        head: rev(head),
        base: None,
        target_revision: Some(rev(target_revision)),
    }
}

/// The change identity part of a review_target_moved_reassessment
/// decision signature for one change pair.
fn reassessment_decision_signature(change: &ChangeRequestRef) -> String {
    serde_json::json!({
        "change": {
            "repository": &change.repository,
            "change_request": &change.change_request,
        }
    })
    .to_string()
}

/// Seal a complete round with producer decidability marks over an
/// explicit diff target (the #860 moved-target fixtures need an
/// explicit `target_revision`).
fn seal_review_marked_for_target(
    store: &SqliteStore,
    work_id: &WorkId,
    target: &DiffTarget,
    occurrences: &[(&str, Option<FindingDecidability>)],
) {
    handle_observation(
        store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::Review {
                target: target.clone(),
                source: "reviewer".into(),
                source_revision: None,
                completeness: Completeness::Complete,
                occurrences: occurrences
                    .iter()
                    .map(|(key, disposition)| OccurrenceInput {
                        source_key: (*key).into(),
                        content_digest: None,
                        severity: None,
                        position: None,
                        thread_id: None,
                        summary: None,
                        disposition: *disposition,
                    })
                    .collect(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}

/// Set the review ledger and state on an Execution so the #893 target-move
/// fixtures start from a realistic charged-round world.
fn set_review_execution_state(
    store: &SqliteStore,
    id: &ExecutionId,
    state: ExecutionState,
    invocations_used: u32,
    review_rounds_used: u32,
) {
    let mut e = read_execution(store, id);
    let from = e.state.clone();
    e.state = state.clone();
    e.waiting_reason = if state == ExecutionState::Waiting {
        Some(WaitingReason::Reconciliation)
    } else {
        None
    };
    e.invocations_used = invocations_used;
    e.review_rounds_used = review_rounds_used;
    e.next_role = None;
    apply_effects(
        store,
        &[Effect::UpdateExecution {
            execution: e,
            expected_state: from,
        }],
    );
}

/// Seal a complete review with occurrences and record an all-accept
/// judgment covering exactly that set, so the moved-round disposition
/// gate does not intercept the target-move reassessment fixture.
fn seal_judged_review_for_target(
    store: &SqliteStore,
    config: &WorkloopConfig,
    work_id: &WorkId,
    target: &DiffTarget,
    source_keys: &[&str],
) -> String {
    seal_review_for_target(store, config, work_id, target, source_keys);
    let (round_id, set_digest, occurrence_ids) = store
        .transact(|tx| {
            let round = tx.latest_round(work_id)?.expect("sealed round");
            let occurrences = tx.occurrences(&round.id)?;
            Ok::<_, StoreError>((
                round.id.clone(),
                round.set_digest.clone(),
                occurrences.into_iter().map(|o| o.id).collect::<Vec<_>>(),
            ))
        })
        .unwrap();
    let decisions = occurrence_ids
        .into_iter()
        .map(|occurrence_id| FindingDecision {
            occurrence_id,
            choice: FindingChoice::Accept,
            rationale: Some("accepted".into()),
        })
        .collect();
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertRoundJudgment {
                judgment: RoundJudgment {
                    id: format!("jdg-{round_id}"),
                    work_id: work_id.clone(),
                    round_id: round_id.clone(),
                    set_digest,
                    decisions,
                    actor_id: "op".into(),
                    seq,
                },
            })
        })
        .unwrap();
    round_id
}

/// Consume the pending Review request a reassessment admission minted so
/// the next target move sees no duplicate owner.
fn consume_pending_review_request(store: &SqliteStore, execution_id: &ExecutionId) {
    let pending = store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .find(|r| r.execution_id == *execution_id && r.role == InvocationRole::Review)
        .expect("pending Review request");
    apply_effects(
        store,
        &[Effect::MarkRequestConsumed {
            request_id: pending.request_id,
        }],
    );
}

/// The durable v2 `CodeReview` body a real dispatch records for a
/// Review Invocation — the proof `review_binds_target` reads to know
/// which `(change, head, target_revision)` the review examined (#860).
fn bind_review_request_body_for_target(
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
    apply_effects(
        store,
        &[Effect::InsertWorkerRequestBody {
            body: workloop_core::worker_v2::WorkerRequestBody {
                request_id: request.request_id.clone(),
                format_version: workloop_core::worker_v2::WORKER_REQUEST_V2_FORMAT.into(),
                canonical_body: request.to_canonical_bytes(),
                body_digest: request.digest(),
            },
        }],
    );
}

/// #860: a target-branch-only move after a complete round with
/// undispositioned findings does not leave the waiting Execution
/// silently held — the old same-head round still reaches the human
/// disposition gate with the move named, and its continuation is a
/// fresh Review for the current target.
#[test]
fn waiting_execution_with_moved_target_gates_old_findings() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config(), &submit("tm860-f"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    let old_target = moved_target("h1", "r1");
    seal_review_for_target(&store, &config(), &work_id, &old_target, &["f1"]);
    let old_round = latest_round_id(&store, &work_id);
    force_state(&store, &e1, ExecutionState::Waiting);

    emit_branch_state(&store, &work_id, "r2", NOW + 2);

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision],
        "unmarked findings keep the human gate after the target moves"
    );
    assert_eq!(
        e.next_role,
        Some(InvocationRole::Review),
        "the moved-target continuation is a fresh review, not a stale-evidence writer"
    );
    assert!(
        e.pause_reason
            .as_deref()
            .is_some_and(|r| r.contains("review_target_moved")),
        "the operator gate names the target move: {:?}",
        e.pause_reason
    );
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    assert!(
        decisions.iter().any(|d| {
            d.classification == "review_target_moved"
                && d.prerequisites == vec![RepairPrerequisite::OperatorDecision]
                && d.detail.contains(&old_round)
        }),
        "the recorded decision names the stale round: {decisions:?}"
    );
    assert!(
        round_decisions(&store, &old_round).is_empty(),
        "undecidable findings record no machine disposition"
    );
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "the disposition gate must not mint a Review past the hold"
    );
    assert_eq!(
        read_execution(&store, &e1).review_rounds_used,
        0,
        "no review round is charged while the disposition gate holds"
    );
}

/// #860: producer-decidable findings on the stale same-head round are
/// still auto-dispositioned after the target moves, the pause carries
/// the automatic Review continuation, and firing it mints the fresh
/// review for the current target.
#[test]
fn waiting_execution_auto_dispositions_moved_target_findings() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config(), &submit("tm860-a"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    seal_review_marked_for_target(
        &store,
        &work_id,
        &moved_target("h1", "r1"),
        &[("f1", Some(FindingDecidability::Finding))],
    );
    let old_round = latest_round_id(&store, &work_id);
    force_state(&store, &e1, ExecutionState::Waiting);

    emit_branch_state(&store, &work_id, "r2", NOW + 2);

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue]
    );
    assert_eq!(e.next_role, Some(InvocationRole::Review));
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "the automatic finding gate holds before the due intent fires"
    );
    assert_eq!(
        read_execution(&store, &e1).review_rounds_used,
        0,
        "no review round is charged at pause time"
    );
    let records = round_decisions(&store, &old_round);
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0].choice, FindingChoice::Fix);
    assert_eq!(records[0].actor_id, "auto-disposition");

    fire_due_recovery(&store, NOW + 3);
    let queued = read_execution(&store, &e1);
    assert_eq!(queued.state, ExecutionState::Queued, "{queued:?}");
    assert_eq!(queued.next_role, Some(InvocationRole::Review));
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 4)?.is_some(),
                "the fresh review admits for the current target"
            );
            Ok(())
        })
        .unwrap();
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(
        pending
            .iter()
            .filter(|r| r.role == InvocationRole::Review)
            .count(),
        1,
        "the continuation mints exactly one Review bound to the moved target: {pending:?}"
    );
}

/// #860: a clean complete round on the stale target revision (zero
/// findings) re-enters the review lane for the current target without
/// an operator command, instead of holding the waiting Execution.
#[test]
fn waiting_execution_with_clean_moved_target_round_mints_review_for_new_target() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config(), &submit("tm860-c"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    seal_review_for_target(&store, &config(), &work_id, &moved_target("h1", "r1"), &[]);
    force_state(&store, &e1, ExecutionState::Waiting);

    emit_branch_state(&store, &work_id, "r2", NOW + 2);

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Ready, "{e:?}");
    assert_eq!(
        e.review_rounds_used, 1,
        "the fresh review charges exactly one round"
    );
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(pending.len(), 1, "{pending:?}");
    assert_eq!(pending[0].role, InvocationRole::Review);
    assert_eq!(pending[0].execution_id, e1);
}

/// #860: the target does not move — a complete current-target round
/// keeps existing behavior unchanged and mints no extra review.
#[test]
fn unchanged_target_does_not_mint_extra_review() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config(), &submit("tm860-u"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    seal_review(&store, &work_id, "h1", &[]);
    force_state(&store, &e1, ExecutionState::Waiting);

    sweep(&store, &config(), NOW + 1).unwrap();

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Waiting, "{e:?}");
    assert_eq!(e.review_rounds_used, 0);
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "a complete current-target round mints no extra review"
    );
}

/// #860: reassessing the same moved target never mints a duplicate
/// Review — neither while the first Review request is still pending nor
/// once a Review Invocation bound to the current target exists.
#[test]
fn moved_target_reassessment_does_not_mint_duplicate_review() {
    // Pending-request branch.
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config(), &submit("tm860-d1"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    seal_review_for_target(&store, &config(), &work_id, &moved_target("h1", "r1"), &[]);
    force_state(&store, &e1, ExecutionState::Waiting);
    emit_branch_state(&store, &work_id, "r2", NOW + 2);
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Ready);
    let first_request = store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .next()
        .expect("the first Review request minted");
    force_state(&store, &e1, ExecutionState::Waiting);
    emit_branch_state(&store, &work_id, "r2", NOW + 3);
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(
        pending.len(),
        1,
        "a pending Review request suppresses a duplicate mint: {pending:?}"
    );
    assert_eq!(pending[0].request_id, first_request.request_id);
    let e = read_execution(&store, &e1);
    assert_eq!(e.review_rounds_used, 1);
    assert_eq!(e.state, ExecutionState::Waiting);

    // Bound-Invocation branch.
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config(), &submit("tm860-d2"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    seal_review_for_target(&store, &config(), &work_id, &moved_target("h1", "r1"), &[]);
    force_state(&store, &e1, ExecutionState::Waiting);
    emit_branch_state(&store, &work_id, "r2", NOW + 2);
    let request_id = store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .next()
        .expect("the first Review request minted")
        .request_id;
    apply_effects(
        &store,
        &[
            Effect::MarkRequestConsumed {
                request_id: request_id.clone(),
            },
            Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("review-860".into()),
                    request_id: request_id.clone(),
                    execution_id: e1.clone(),
                    role: InvocationRole::Review,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            },
        ],
    );
    bind_review_request_body_for_target(
        &store,
        &work_id,
        &e1,
        &request_id,
        "review-860",
        "h1",
        "r2",
    );
    force_state(&store, &e1, ExecutionState::Waiting);
    emit_branch_state(&store, &work_id, "r2", NOW + 3);
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "a Review Invocation bound to the current target suppresses a duplicate mint"
    );
    let e = read_execution(&store, &e1);
    assert_eq!(e.review_rounds_used, 1);
    assert_eq!(e.state, ExecutionState::Waiting);
}

/// #860 review: once a fresh Review is bound to the current target, a
/// stale same-head round's undispositioned findings must not preempt the
/// fresh review's deterministic failure park on every waiting pass.
#[test]
fn moved_target_stale_findings_pause_does_not_preempt_review_failure() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config(), &submit("tm860-df"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    seal_review_for_target(
        &store,
        &config(),
        &work_id,
        &moved_target("h1", "r1"),
        &["f1"],
    );
    // The producing writer is Done so the failure taxonomy past the
    // produce lane's early gate is reachable.
    apply_effects(
        &store,
        &[
            Effect::InsertRequest {
                request: InvocationRequest {
                    request_id: format!("{}:inv:0", e1.0),
                    work_id: work_id.clone(),
                    execution_id: e1.clone(),
                    role: InvocationRole::Coding,
                    spec_revision: 1,
                    payload: serde_json::json!({}),
                    adapter_binding: None,
                    placement: None,
                    resume_note: None,
                },
            },
            Effect::MarkRequestConsumed {
                request_id: format!("{}:inv:0", e1.0),
            },
            Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("coding-860".into()),
                    request_id: format!("{}:inv:0", e1.0),
                    execution_id: e1.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            },
        ],
    );
    force_state(&store, &e1, ExecutionState::Waiting);
    emit_branch_state(&store, &work_id, "r2", NOW + 2);
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Paused);

    // A fresh Review Invocation bound to the current target resolved
    // with a deterministic refusal while the Execution waits again.
    force_state(&store, &e1, ExecutionState::Waiting);
    let request_id = "e-1:inv:review-860";
    apply_effects(
        &store,
        &[
            Effect::InsertRequest {
                request: InvocationRequest {
                    request_id: request_id.into(),
                    work_id: work_id.clone(),
                    execution_id: e1.clone(),
                    role: InvocationRole::Review,
                    spec_revision: 1,
                    payload: serde_json::json!({}),
                    adapter_binding: None,
                    placement: None,
                    resume_note: None,
                },
            },
            Effect::MarkRequestConsumed {
                request_id: request_id.into(),
            },
            Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("review-860-fail".into()),
                    request_id: request_id.into(),
                    execution_id: e1.clone(),
                    role: InvocationRole::Review,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            },
        ],
    );
    bind_review_request_body_for_target(
        &store,
        &work_id,
        &e1,
        request_id,
        "review-860-fail",
        "h1",
        "r2",
    );
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::WorkerReport {
                violated_ids: vec![],
                inconclusive_ids: vec![],
                invocation_id: InvocationId("review-860-fail".into()),
                request_id: request_id.into(),
                classification: ReportClassification::Unavailable,
                reason_code: Some("missing_required_input".into()),
                detail: Some("the provider refused the request deterministically".into()),
                report: None,
                log: None,
            },
            observed_unix_seconds: NOW + 3,
        },
        NOW + 3,
    )
    .unwrap();

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    assert!(
        decisions
            .iter()
            .any(|d| d.classification == "review_refused"),
        "the deterministic review failure parks under its own class: {decisions:?}"
    );
    let latest = decisions
        .iter()
        .max_by_key(|d| d.seq)
        .expect("a decision is recorded");
    assert_eq!(
        latest.classification, "review_refused",
        "the stale findings gate must not re-assert over the fresh review failure"
    );
}

/// #860 review: a transiently failed Review after a target-branch move
/// re-enters the review lane instead of wedging behind stale-head
/// coverage that misclassifies the head as covered.
#[test]
fn moved_target_transient_review_failure_retries_fresh_review() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config(), &submit("tm860-tr"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    seal_review_for_target(&store, &config(), &work_id, &moved_target("h1", "r1"), &[]);
    force_state(&store, &e1, ExecutionState::Waiting);
    emit_branch_state(&store, &work_id, "r2", NOW + 2);
    let first = store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .next()
        .expect("the first Review request minted");
    apply_effects(
        &store,
        &[
            Effect::MarkRequestConsumed {
                request_id: first.request_id.clone(),
            },
            Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("review-860-tr1".into()),
                    request_id: first.request_id.clone(),
                    execution_id: e1.clone(),
                    role: InvocationRole::Review,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            },
        ],
    );
    bind_review_request_body_for_target(
        &store,
        &work_id,
        &e1,
        &first.request_id,
        "review-860-tr1",
        "h1",
        "r2",
    );
    force_state(&store, &e1, ExecutionState::Waiting);
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::WorkerReport {
                violated_ids: vec![],
                inconclusive_ids: vec![],
                invocation_id: InvocationId("review-860-tr1".into()),
                request_id: first.request_id.clone(),
                classification: ReportClassification::Failure {
                    code: "internal_error".into(),
                },
                reason_code: None,
                detail: None,
                report: None,
                log: None,
            },
            observed_unix_seconds: NOW + 3,
        },
        NOW + 3,
    )
    .unwrap();

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Ready, "{e:?}");
    assert_eq!(
        e.review_rounds_used, 2,
        "the transient retry charges a fresh review round"
    );
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(pending.len(), 1, "{pending:?}");
    assert_eq!(pending[0].role, InvocationRole::Review);
    assert_ne!(pending[0].request_id, first.request_id);
}

/// #893 w-192 sequence: a review runs on target revision `r1` while the
/// target branch moves to `r2`. The collected result binds nothing and
/// seals no round (stale seal rejected), and the waiting Execution is
/// automatically reassessed for `r2` instead of wedging in
/// `waiting|reconciliation`. The reassessment replaces the stale round's
/// charge, so a `max_review_rounds: 1` budget already spent on the stale
/// attempt does not terminally fail with `review_budget_exhausted`.
#[test]
fn review_target_move_during_review_reassesses_without_exhausting_round_budget() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = budget_config(10, 1);
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("w192-move"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 1, 1);

    let request_id = format!("{}:inv:0", e1.0);
    apply_effects(
        &store,
        &[
            Effect::InsertRequest {
                request: InvocationRequest {
                    request_id: request_id.clone(),
                    work_id: work_id.clone(),
                    execution_id: e1.clone(),
                    role: InvocationRole::Review,
                    spec_revision: 1,
                    payload: serde_json::json!({"required_artifacts": []}),
                    adapter_binding: None,
                    placement: None,
                    resume_note: None,
                },
            },
            Effect::MarkRequestConsumed {
                request_id: request_id.clone(),
            },
            Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("w192-review".into()),
                    request_id: request_id.clone(),
                    execution_id: e1.clone(),
                    role: InvocationRole::Review,
                    state: InvocationState::Done,
                    process_identity: None,
                    descendants: vec![],
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                },
            },
        ],
    );
    bind_review_request_body_for_target(
        &store,
        &work_id,
        &e1,
        &request_id,
        "w192-review",
        "h1",
        "r1",
    );

    // The review finished after the target branch advanced. Its result
    // cannot bind: bind_review rejects the superseded target and no
    // round seals.
    emit_branch_state(&store, &work_id, "r2", NOW + 2);

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Ready, "{e:?}");
    assert_eq!(e.terminal_code, None, "no budget exhaustion: {e:?}");
    assert_eq!(
        e.review_rounds_used, 1,
        "the reassessment replaced the stale review round rather than spending a second one"
    );
    assert!(
        store
            .transact(|tx| tx.rounds_for_work(&work_id))
            .unwrap()
            .is_empty(),
        "the stale review result sealed no round"
    );
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(pending.len(), 1, "{pending:?}");
    assert_eq!(pending[0].role, InvocationRole::Review);
    assert_eq!(pending[0].execution_id, e1);
    assert_eq!(pending[0].request_id, format!("{}:inv:1", e1.0));

    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    let reassessment = decisions
        .iter()
        .find(|d| d.classification == "review_target_moved_reassessment")
        .expect("the reassessment is durably recorded");
    assert!(
        reassessment.detail.contains("r1 moved to r2")
            && reassessment.detail.contains("w192-review")
            && reassessment.detail.contains("rejected as stale"),
        "the decision names the superseded target and discarded review: {}",
        reassessment.detail
    );
}

/// #893 w-202 gen3 -> gen6 sequence: target-branch movement after a
/// sealed pass and after a same-head round invalidates the stale seal
/// and forces a fresh review, but the reassessment replaces the stale
/// round's charge instead of consuming another review round. The run
/// stays under its review budget even at `max_review_rounds`, and the
/// recorded decisions separate protocol convergence (target-bound round
/// digest) from semantic convergence (target-independent finding
/// identity digest).
#[test]
fn review_target_move_gen3_to_gen6_reassesses_credited_and_records_finding_identity() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = budget_config(20, 5);
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("w202-gen3"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    set_review_execution_state(&store, &e1, ExecutionState::Queued, 4, 4);

    // gen3: complete clean pass on h1/r1, occupying the fourth charged
    // round (the pre-move budget state).
    let gen3_round =
        seal_judged_review_for_target(&store, &config, &work_id, &moved_target("h1", "r1"), &[]);
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 4, 4);

    // Base moves r1 -> r2 after the clean pass: the stale seal is
    // retained history and a fresh review for r2 is owed.
    emit_branch_state(&store, &work_id, "r2", NOW + 2);
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Ready, "{e:?}");
    assert_eq!(e.review_rounds_used, 4, "gen4 reassessment is credited");
    assert_eq!(e.terminal_code, None);
    consume_pending_review_request(&store, &e1);

    // gen4 completes on h1/r2 with one finding, judged accept/dismiss
    // so the moved-round disposition gate does not hold the lane.
    let gen4_round = seal_judged_review_for_target(
        &store,
        &config,
        &work_id,
        &moved_target("h1", "r2"),
        &["cli-493"],
    );

    // The gen4 fix moves the head h2 -> normal gen5 review on h2/r2
    // spends the fifth (max) round.
    seed_head(&store, &work_id, "h2", NOW + 3);
    set_review_execution_state(&store, &e1, ExecutionState::Queued, 6, 5);
    let gen5_round = seal_judged_review_for_target(
        &store,
        &config,
        &work_id,
        &moved_target("h2", "r2"),
        &["cli-482"],
    );
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 6, 5);

    // Base moves r2 -> r3 after gen5 (fix abandoned, no new head):
    // gen6 reassesses h2/r3 at the spent max-review budget without
    // terminal review_budget_exhausted because the stale round's charge
    // is replaced.
    emit_branch_state(&store, &work_id, "r3", NOW + 4);
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Ready, "{e:?}");
    assert_eq!(e.review_rounds_used, 5, "gen6 reassessment is credited");
    assert_eq!(e.terminal_code, None);
    consume_pending_review_request(&store, &e1);

    // gen6 seals on h2/r3 with the same finding identity; another base
    // move r3 -> r4 owes the ninth review and is still bounded/credited.
    let gen6_round = seal_judged_review_for_target(
        &store,
        &config,
        &work_id,
        &moved_target("h2", "r3"),
        &["cli-482"],
    );
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 7, 5);
    emit_branch_state(&store, &work_id, "r4", NOW + 5);
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Ready, "{e:?}");
    assert_eq!(e.review_rounds_used, 5);
    assert_eq!(
        e.terminal_code, None,
        "target movement alone never exhausts review budget"
    );
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(pending.len(), 1, "{pending:?}");
    assert_eq!(pending[0].role, InvocationRole::Review);
    assert_eq!(pending[0].execution_id, e1);

    // Stale seals are retained as history but none covers the current
    // target: protocol convergence is the exact current-target round.
    let rounds = store.transact(|tx| tx.rounds_for_work(&work_id)).unwrap();
    assert_eq!(rounds.len(), 4, "gen3..gen6 rounds remain append-only");
    assert!(
        rounds.iter().all(|r| r.target != moved_target("h2", "r4")),
        "no stale seal covers the current target"
    );
    assert!(
        rounds
            .iter()
            .any(|r| r.id == gen3_round && r.target == moved_target("h1", "r1"))
            && rounds
                .iter()
                .any(|r| r.id == gen4_round && r.target == moved_target("h1", "r2"))
            && rounds
                .iter()
                .any(|r| r.id == gen5_round && r.target == moved_target("h2", "r2"))
            && rounds
                .iter()
                .any(|r| r.id == gen6_round && r.target == moved_target("h2", "r3")),
        "every superseded round stays historical evidence"
    );

    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    let reassessments: Vec<_> = decisions
        .iter()
        .filter(|d| d.classification == "review_target_moved_reassessment")
        .collect();
    assert_eq!(reassessments.len(), 3, "three target-move reassessments");
    let digest_after = |d: &str, field: &str| -> String {
        let marker = format!("{field}=");
        let start = d
            .find(&marker)
            .unwrap_or_else(|| panic!("{field} in {d:?}"))
            + marker.len();
        d[start..].split([';', ' ']).next().unwrap().to_string()
    };
    let gen3_detail = reassessments
        .iter()
        .find(|d| d.detail.contains(&gen3_round))
        .expect("gen3 reassessment names the clean stale round");
    assert!(
        gen3_detail.detail.contains("protocol_set_digest=")
            && gen3_detail.detail.contains("finding_identity_digest="),
        "{}",
        gen3_detail.detail
    );
    let r3_detail = reassessments
        .iter()
        .find(|d| d.detail.contains(&gen5_round))
        .expect("r3 reassessment names the gen5 stale round");
    let r4_detail = reassessments
        .iter()
        .find(|d| d.detail.contains(&gen6_round))
        .expect("r4 reassessment names the gen6 stale round");
    let gen5_protocol = digest_after(&r3_detail.detail, "protocol_set_digest");
    let gen6_protocol = digest_after(&r4_detail.detail, "protocol_set_digest");
    let gen5_semantic = digest_after(&r3_detail.detail, "finding_identity_digest");
    let gen6_semantic = digest_after(&r4_detail.detail, "finding_identity_digest");
    assert_ne!(
        gen5_protocol, gen6_protocol,
        "protocol convergence identity is target-bound: stale rounds on r2 and r3 differ"
    );
    assert_eq!(
        gen5_semantic, gen6_semantic,
        "semantic finding identity is target-independent: the same finding set keeps one identity"
    );
}

/// #893 boundedness: after the per-change automatic reassessment bound is
/// spent, another target move pauses for an operator decision with a Review
/// continuation instead of wedging `waiting` or failing on budget exhaustion.
#[test]
fn repeated_target_move_reassessment_is_bounded_and_pauses_for_operator() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = WorkloopConfig {
        policy: WorkPolicy {
            max_review_arms_per_change: 1,
            ..WorkPolicy::default()
        },
        ..budget_config(20, 5)
    };
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("w893-bound"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    seal_review_for_target(&store, &config, &work_id, &moved_target("h1", "r1"), &[]);
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 3, 3);

    emit_branch_state(&store, &work_id, "r2", NOW + 2);
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Ready);
    consume_pending_review_request(&store, &e1);
    seal_review_for_target(&store, &config, &work_id, &moved_target("h1", "r2"), &[]);
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 4, 3);

    emit_branch_state(&store, &work_id, "r3", NOW + 3);
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
    assert_eq!(e.next_role, Some(InvocationRole::Review));
    assert_eq!(
        e.review_rounds_used, 3,
        "no extra round was minted at the bound"
    );
    assert_eq!(e.terminal_code, None);
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "no Review is minted past the reassessment bound"
    );
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    assert!(
        decisions.iter().any(|d| {
            d.classification == "review_target_moved_reassessment"
                && d.prerequisites == vec![RepairPrerequisite::OperatorDecision]
                && d.detail.contains("reassessment bound (1) is spent")
        }),
        "{decisions:?}"
    );
}

/// #893 finding (bug): recovery.max_review_arms_per_change bounds the
/// automatic target-move reassessments per `(repository, change_request)`
/// change, not per Work. A Work that already spent its automatic slot on
/// an earlier change still has a full automatic reassessment budget when
/// its current target is a different change; spending that change's slot
/// pauses only that change's next move.
#[test]
fn target_move_reassessment_bound_is_per_change_not_per_work() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = WorkloopConfig {
        policy: WorkPolicy {
            max_review_arms_per_change: 1,
            ..WorkPolicy::default()
        },
        ..budget_config(20, 5)
    };
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("w893-per-change"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    seal_review_for_target(&store, &config, &work_id, &moved_target("h1", "r1"), &[]);
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 1, 1);

    // The same native change_request id in another repository or on
    // another host instance is not this change pair: its automatic
    // reassessment decisions must not consume change A's bound.
    let other_repo_change = ChangeRequestRef {
        repository: RepositoryRef::new(host(), RepositoryId::trusted("other-repo")),
        change_request: ChangeRequestId::trusted("cr-1"),
        display_number: None,
    };
    let other_host_change = ChangeRequestRef {
        repository: RepositoryRef::new(HostInstanceId::trusted("other-host"), repo().repository),
        change_request: ChangeRequestId::trusted("cr-1"),
        display_number: None,
    };
    store
        .transact(|tx| {
            for (id, other) in [
                ("rd-other-repo-same-cr", &other_repo_change),
                ("rd-other-host-same-cr", &other_host_change),
            ] {
                let seq = tx.alloc_seq()?;
                tx.apply(&Effect::InsertRecoveryDecision {
                    decision: RecoveryDecision {
                        id: id.into(),
                        work_id: work_id.clone(),
                        execution_id: None,
                        classification: "review_target_moved_reassessment".into(),
                        signature: Some(reassessment_decision_signature(other)),
                        prerequisites: vec![],
                        detail: "prior automatic reassessment in another repository pair".into(),
                        usage_after: serde_json::json!({}),
                        seq,
                    },
                })?;
            }
            Ok::<_, StoreError>(())
        })
        .unwrap();

    // Change A (cr-1): one automatic reassessment spends A's bound.
    emit_branch_state(&store, &work_id, "r2", NOW + 2);
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Ready);
    consume_pending_review_request(&store, &e1);

    // The Work later opens a different change B (cr-2) with its own
    // applied open receipt; current_target follows the newest receipt.
    let change_b = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-2"),
        display_number: Some(2),
    };
    let source_branch = format!("work/{}", work_id.0);
    apply_effects(
        &store,
        &[
            Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-open-b".into(),
                    work_id: work_id.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: publisher(),
                    action: HostAction::OpenChangeRequest {
                        source_branch: source_branch.clone(),
                        target_branch: "main".into(),
                        title: "second change".into(),
                        body: String::new(),
                    },
                    payload_digest: "test-b".into(),
                    status: HostActionStatus::Applied,
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq: 0,
                },
            },
            Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(work_id.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::HostActionResult {
                        action_id: "act-open-b".into(),
                        authenticated_actor: Some(publisher()),
                        status: HostActionStatus::Applied,
                        effects: vec![NormalizedEffectFact::ChangeOpened {
                            change: change_b.clone(),
                            head: rev("h1"),
                            source_branch,
                            target_branch: "main".into(),
                        }],
                    },
                    observed_unix_seconds: NOW + 3,
                },
            },
            Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(work_id.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::ChangeHead {
                        change: change_b.clone(),
                        head: rev("h1"),
                    },
                    observed_unix_seconds: NOW + 3,
                },
            },
        ],
    );

    let target_b_r2 = DiffTarget {
        change: change_b.clone(),
        head: rev("h1"),
        base: None,
        target_revision: Some(rev("r2")),
    };
    seal_review_for_target(&store, &config, &work_id, &target_b_r2, &[]);
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 4, 1);

    // Change B's first target move uses B's own automatic budget even
    // though change A already spent the Work's only automatic slot.
    emit_branch_state(&store, &work_id, "r3", NOW + 4);
    let admitted = read_execution(&store, &e1);
    assert_eq!(admitted.state, ExecutionState::Ready, "{admitted:?}");
    assert_eq!(admitted.terminal_code, None);
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(pending.len(), 1, "{pending:?}");
    assert_eq!(pending[0].role, InvocationRole::Review);
    assert_eq!(pending[0].execution_id, e1);
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    let admitted_automatic: Vec<_> = decisions
        .iter()
        .filter(|d| {
            d.classification == "review_target_moved_reassessment"
                && d.prerequisites.is_empty()
                && d.execution_id.as_ref() == Some(&e1)
        })
        .collect();
    assert_eq!(
        admitted_automatic.len(),
        2,
        "change A and change B each spent their own automatic slot: {decisions:?}"
    );
    let latest = admitted_automatic
        .last()
        .expect("change B reassessment recorded");
    assert!(
        latest
            .detail
            .contains("review target revision r2 moved to r3"),
        "{}",
        latest.detail
    );
    let signature: serde_json::Value =
        serde_json::from_str(latest.signature.as_deref().expect("decision signature")).unwrap();
    assert_eq!(signature["change"]["repository"]["host"], "test-host");
    assert_eq!(
        signature["change"]["repository"]["repository"],
        "local-repo"
    );
    assert_eq!(signature["change"]["change_request"], "cr-2");

    // Change B's next move spends B's own bound and pauses for an
    // operator decision instead of minting another automatic review.
    consume_pending_review_request(&store, &e1);
    let target_b_r3 = DiffTarget {
        change: change_b,
        head: rev("h1"),
        base: None,
        target_revision: Some(rev("r3")),
    };
    seal_review_for_target(&store, &config, &work_id, &target_b_r3, &[]);
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 6, 1);
    emit_branch_state(&store, &work_id, "r4", NOW + 5);
    let held = read_execution(&store, &e1);
    assert_eq!(held.state, ExecutionState::Paused, "{held:?}");
    assert_eq!(
        held.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
    assert_eq!(held.next_role, Some(InvocationRole::Review));
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "no Review is minted past change B's spent reassessment bound"
    );
}

/// #893 finding (pi round-10): a reassessment decision whose signature is
/// absent, missing `change`, or malformed must not consume any change's
/// automatic reassessment budget; the current change can still admit its
/// own automatic reassessment and record its valid change identity.
#[test]
fn target_move_reassessment_bound_ignores_missing_or_malformed_change_identity() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = WorkloopConfig {
        policy: WorkPolicy {
            max_review_arms_per_change: 1,
            ..WorkPolicy::default()
        },
        ..budget_config(20, 5)
    };
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("w893-bad-identity"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    seal_review_for_target(&store, &config, &work_id, &moved_target("h1", "r1"), &[]);
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 1, 1);

    store
        .transact(|tx| {
            for (id, signature) in [
                ("rd-legacy-none", None),
                (
                    "rd-missing-change",
                    Some(
                        serde_json::json!({
                            "request_id": "legacy",
                            "review_credit": true,
                        })
                        .to_string(),
                    ),
                ),
                (
                    "rd-malformed-change",
                    Some(serde_json::json!({"change": "not-a-change-object"}).to_string()),
                ),
            ] {
                let seq = tx.alloc_seq()?;
                tx.apply(&Effect::InsertRecoveryDecision {
                    decision: RecoveryDecision {
                        id: id.into(),
                        work_id: work_id.clone(),
                        execution_id: None,
                        classification: "review_target_moved_reassessment".into(),
                        signature,
                        prerequisites: vec![],
                        detail: "decision without a usable change identity".into(),
                        usage_after: serde_json::json!({}),
                        seq,
                    },
                })?;
            }
            Ok::<_, StoreError>(())
        })
        .unwrap();

    emit_branch_state(&store, &work_id, "r2", NOW + 2);
    let admitted = read_execution(&store, &e1);
    assert_eq!(admitted.state, ExecutionState::Ready, "{admitted:?}");
    assert_eq!(admitted.terminal_code, None);
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(pending.len(), 1, "{pending:?}");
    assert_eq!(pending[0].role, InvocationRole::Review);
    assert_eq!(pending[0].execution_id, e1);
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    let recorded = decisions
        .iter()
        .rev()
        .find(|d| {
            d.classification == "review_target_moved_reassessment"
                && d.signature.as_deref().is_some_and(|signature| {
                    serde_json::from_str::<serde_json::Value>(signature)
                        .ok()
                        .is_some_and(|value| {
                            value.get("change").is_some_and(|change| {
                                change.get("change_request").and_then(|id| id.as_str())
                                    == Some("cr-1")
                            })
                        })
                })
        })
        .expect("the admitted reassessment records the current change identity");
    assert!(
        recorded
            .detail
            .contains("review target revision r1 moved to r2"),
        "{}",
        recorded.detail
    );
}

/// #893 finding (data): a pre-spawn refusal of a credited target-move
/// reassessment must not refund the stale round's charge the refused
/// admission never added. The reassessment keeps `review_rounds_used`
/// at the replaced charge, re-arms the Review continuation, and the
/// resumed attempt still admits on the credited seam instead of
/// terminally failing with `review_budget_exhausted`.
#[test]
fn dispatch_refused_after_credited_reassessment_keeps_the_stale_round_charge() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = budget_config(10, 1);
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("w893-refuse"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    seal_review_for_target(&store, &config, &work_id, &moved_target("h1", "r1"), &[]);
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 1, 1);

    // Target moves: the credited reassessment admits at max_review_rounds=1
    // without adding a round.
    emit_branch_state(&store, &work_id, "r2", NOW + 2);
    let adopted = read_execution(&store, &e1);
    assert_eq!(adopted.state, ExecutionState::Ready, "{adopted:?}");
    assert_eq!(adopted.review_rounds_used, 1);
    let refused_request = store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .next()
        .expect("the reassessment minted a Review request");
    assert_eq!(refused_request.role, InvocationRole::Review);

    workloop_core::work::handle_observation(
        &store,
        &config,
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::DispatchRefused {
                request_id: refused_request.request_id.clone(),
                code: "request.body_missing".into(),
                detail: "no durable v2 request body".into(),
            },
            observed_unix_seconds: NOW + 3,
        },
        NOW + 3,
    )
    .unwrap();

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused, "{e:?}");
    assert_eq!(
        e.review_rounds_used, 1,
        "the credited reassessment charged no new round, so its refusal refunds none: {e:?}"
    );
    assert_eq!(e.next_role, Some(InvocationRole::Review));
    assert_eq!(e.terminal_code, None);
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    assert!(
        decisions.iter().any(|d| {
            d.classification == "review_target_moved_reassessment"
                && d.signature.as_deref().is_some_and(|signature| {
                    let value: serde_json::Value = serde_json::from_str(signature).unwrap();
                    value.get("request_id").and_then(|v| v.as_str())
                        == Some(refused_request.request_id.as_str())
                        && value.get("review_credit").and_then(|v| v.as_bool()) == Some(true)
                })
        }),
        "the reassessment decision binds the minted request and its credit: {decisions:?}"
    );

    // Resume and admit again at the spent review-round bound: the same
    // target-move obligation still credits the replacement charge.
    let version = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .unwrap()
        .version;
    let resumed = handle_command(
        &store,
        &config,
        &req(
            "w893-refuse-resume",
            CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: work_id.clone(),
                expected_work_version: version,
                execution_id: e1.clone(),
            },
        ),
        NOW + 4,
    )
    .unwrap();
    accepted(&resumed);
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config, &e1, NOW + 5)?.is_some(),
                "the resumed credited reassessment admits"
            );
            Ok(())
        })
        .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Ready, "{e:?}");
    assert_eq!(e.terminal_code, None, "no review_budget_exhausted: {e:?}");
    assert_eq!(e.review_rounds_used, 1);
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(
        pending
            .iter()
            .filter(|r| r.role == InvocationRole::Review)
            .count(),
        2,
        "the refused request stays recorded and the resumed one is the fresh Review: {pending:?}"
    );
    assert!(
        pending.iter().any(|r| {
            r.request_id == format!("{}:inv:2", e1.0)
                && r.role == InvocationRole::Review
                && r.execution_id == e1
        }),
        "{pending:?}"
    );
}

/// #893 finding (bug): a Review request already proven `DispatchRefused`
/// but left unconsumed is not attached to the review obligation. A stale
/// moved-target round with undispositioned findings must still reach the
/// moved-target disposition pause instead of wedging the Waiting Execution
/// (the #893 reassessment context ignores refused requests while the
/// disposition gate and #860 fallback treated them as pending).
#[test]
fn refused_pending_review_request_does_not_skip_moved_target_disposition_gate() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = budget_config(10, 5);
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("w893-refused-gate"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    seal_review_marked_for_target(
        &store,
        &work_id,
        &moved_target("h1", "r1"),
        &[("stale-finding", None)],
    );

    let refused_request = "refused-review-request".to_string();
    apply_effects(
        &store,
        &[Effect::InsertRequest {
            request: InvocationRequest {
                request_id: refused_request.clone(),
                work_id: work_id.clone(),
                execution_id: e1.clone(),
                role: InvocationRole::Review,
                spec_revision: 1,
                payload: serde_json::json!({"required_artifacts": []}),
                adapter_binding: None,
                placement: None,
                resume_note: None,
            },
        }],
    );
    workloop_core::work::handle_observation(
        &store,
        &config,
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::DispatchRefused {
                request_id: refused_request.clone(),
                code: "request.body_missing".into(),
                detail: "no durable v2 request body".into(),
            },
            observed_unix_seconds: NOW + 2,
        },
        NOW + 2,
    )
    .unwrap();
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 1, 1);
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Waiting);

    // The target branch moves while the refused request row remains
    // unconsumed and the stale round still owes an undispositioned finding.
    emit_branch_state(&store, &work_id, "r2", NOW + 3);
    let held = read_execution(&store, &e1);
    assert_eq!(
        held.state,
        ExecutionState::Paused,
        "the moved-target disposition gate must pause instead of wedging Waiting: {held:?}"
    );
    assert_eq!(
        held.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
    assert_eq!(held.next_role, Some(InvocationRole::Review));
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(
        pending.len(),
        1,
        "no fresh Review is minted past undispositioned findings and the refused request stays recorded: {pending:?}"
    );
    assert_eq!(pending[0].request_id, refused_request);
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    assert!(
        decisions.iter().any(|d| {
            d.classification == "review_target_moved"
                && d.prerequisites == vec![RepairPrerequisite::OperatorDecision]
                && d.detail.contains("undispositioned findings")
        }),
        "the moved-target disposition pause is recorded: {decisions:?}"
    );
}

/// #893 finding sibling: an Abandoned (launch-refused) Review invocation
/// bound to the current target is not a fresh attempt owning the lane and
/// must not skip the moved-target disposition gate. The #893 context
/// already ignores Abandoned invocations; the gate and #860 bound-owner
/// checks now match, so the undispositioned stale round still pauses
/// instead of leaving the Waiting execution wedged.
#[test]
fn abandoned_review_invocation_does_not_skip_moved_target_disposition_gate() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = budget_config(10, 5);
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("w893-abandoned-gate"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    seal_review_marked_for_target(
        &store,
        &work_id,
        &moved_target("h1", "r1"),
        &[("stale-finding", None)],
    );
    let abandoned_request = "abandoned-review-request".to_string();
    apply_effects(
        &store,
        &[
            Effect::InsertRequest {
                request: InvocationRequest {
                    request_id: abandoned_request.clone(),
                    work_id: work_id.clone(),
                    execution_id: e1.clone(),
                    role: InvocationRole::Review,
                    spec_revision: 1,
                    payload: serde_json::json!({"required_artifacts": []}),
                    adapter_binding: None,
                    placement: None,
                    resume_note: None,
                },
            },
            Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("abandoned-review".into()),
                    request_id: abandoned_request.clone(),
                    execution_id: e1.clone(),
                    role: InvocationRole::Review,
                    state: InvocationState::Abandoned,
                    process_identity: None,
                    descendants: vec![],
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                },
            },
        ],
    );
    bind_review_request_body_for_target(
        &store,
        &work_id,
        &e1,
        &abandoned_request,
        "abandoned-review",
        "h1",
        "r2",
    );
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 1, 1);

    emit_branch_state(&store, &work_id, "r2", NOW + 2);
    let held = read_execution(&store, &e1);
    assert_eq!(
        held.state,
        ExecutionState::Paused,
        "an abandoned invocation bound to the current target must not skip the moved-target disposition gate: {held:?}"
    );
    assert_eq!(
        held.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
    assert_eq!(held.next_role, Some(InvocationRole::Review));
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(pending.len(), 1, "{pending:?}");
    assert_eq!(pending[0].request_id, abandoned_request);
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    assert!(
        decisions.iter().any(|d| {
            d.classification == "review_target_moved"
                && d.prerequisites == vec![RepairPrerequisite::OperatorDecision]
                && d.detail.contains("undispositioned findings")
        }),
        "the moved-target disposition pause is recorded: {decisions:?}"
    );
}

/// #893 finding (pi CONSIDER): an unconsumed `DispatchRefused` Review
/// request must not suppress the #893 fresh credited Review mint when the
/// moved-target round has no undispositioned findings. The refused row
/// stays recorded history alongside the newly minted Review request.
#[test]
fn refused_pending_review_request_does_not_suppress_fresh_reassessment_mint() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = budget_config(10, 5);
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("w893-refused-mint"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    seal_review_for_target(&store, &config, &work_id, &moved_target("h1", "r1"), &[]);
    let refused_request = "refused-disposition-clear-request".to_string();
    apply_effects(
        &store,
        &[Effect::InsertRequest {
            request: InvocationRequest {
                request_id: refused_request.clone(),
                work_id: work_id.clone(),
                execution_id: e1.clone(),
                role: InvocationRole::Review,
                spec_revision: 1,
                payload: serde_json::json!({"required_artifacts": []}),
                adapter_binding: None,
                placement: None,
                resume_note: None,
            },
        }],
    );
    workloop_core::work::handle_observation(
        &store,
        &config,
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::DispatchRefused {
                request_id: refused_request.clone(),
                code: "request.body_missing".into(),
                detail: "no durable v2 request body".into(),
            },
            observed_unix_seconds: NOW + 2,
        },
        NOW + 2,
    )
    .unwrap();
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 1, 1);

    emit_branch_state(&store, &work_id, "r2", NOW + 3);
    let admitted = read_execution(&store, &e1);
    assert_eq!(
        admitted.state,
        ExecutionState::Ready,
        "the refused pending row must not suppress the fresh credited Review mint: {admitted:?}"
    );
    assert_eq!(admitted.review_rounds_used, 1);
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(
        pending.len(),
        2,
        "the refused request stays recorded alongside the fresh Review request: {pending:?}"
    );
    assert!(pending.iter().any(|r| r.request_id == refused_request));
    let fresh = pending
        .iter()
        .find(|r| r.request_id != refused_request)
        .expect("fresh Review request minted");
    assert_eq!(fresh.role, InvocationRole::Review);
    assert_eq!(fresh.execution_id, e1);
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    assert!(
        decisions.iter().any(|d| {
            d.classification == "review_target_moved_reassessment"
                && d.signature.as_deref().is_some_and(|signature| {
                    let value: serde_json::Value = serde_json::from_str(signature).unwrap();
                    value.get("request_id").and_then(|id| id.as_str())
                        == Some(fresh.request_id.as_str())
                        && value.get("review_credit").and_then(|v| v.as_bool()) == Some(true)
                })
        }),
        "the fresh reassessment decision binds the new request with credit: {decisions:?}"
    );
}

/// #893 finding (pi CONSIDER): a refusal observation must not override a
/// non-Abandoned invocation for the same request id. Request ids are one
/// attempt each, so the live/completed pending request still owns the
/// obligation and suppresses a duplicate Review mint.
#[test]
fn live_review_invocation_keeps_pending_request_owned_despite_refusal_observation() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = budget_config(10, 5);
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("w893-live-wins"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    seal_review_for_target(&store, &config, &work_id, &moved_target("h1", "r1"), &[]);
    let request_id = "live-review-request".to_string();
    apply_effects(
        &store,
        &[
            Effect::InsertRequest {
                request: InvocationRequest {
                    request_id: request_id.clone(),
                    work_id: work_id.clone(),
                    execution_id: e1.clone(),
                    role: InvocationRole::Review,
                    spec_revision: 1,
                    payload: serde_json::json!({"required_artifacts": []}),
                    adapter_binding: None,
                    placement: None,
                    resume_note: None,
                },
            },
            Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("live-review".into()),
                    request_id: request_id.clone(),
                    execution_id: e1.clone(),
                    role: InvocationRole::Review,
                    state: InvocationState::Done,
                    process_identity: None,
                    descendants: vec![],
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                },
            },
        ],
    );
    bind_review_request_body_for_target(
        &store,
        &work_id,
        &e1,
        &request_id,
        "live-review",
        "h1",
        "r1",
    );
    workloop_core::work::handle_observation(
        &store,
        &config,
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::DispatchRefused {
                request_id: request_id.clone(),
                code: "request.body_missing".into(),
                detail: "stale refusal observation for the same request id".into(),
            },
            observed_unix_seconds: NOW + 2,
        },
        NOW + 2,
    )
    .unwrap();
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 1, 1);

    emit_branch_state(&store, &work_id, "r2", NOW + 3);
    let held = read_execution(&store, &e1);
    assert_eq!(
        held.state,
        ExecutionState::Waiting,
        "a live/completed invocation keeps the pending request owned despite refusal evidence: {held:?}"
    );
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(
        pending.len(),
        1,
        "no duplicate Review is minted: {pending:?}"
    );
    assert_eq!(pending[0].request_id, request_id);
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    assert!(
        !decisions
            .iter()
            .any(|d| d.classification == "review_target_moved_reassessment"),
        "no reassessment mint decision for the still-owned pending request: {decisions:?}"
    );
}

/// #893 finding (bug): when the per-change reassessment bound is spent
/// at `review_rounds_used == max_review_rounds`, the operator decision
/// releasing the Review continuation must admit a fresh Review for the
/// current target without terminally failing `review_budget_exhausted`.
/// The fresh round replaces the stale round's charge.
#[test]
fn operator_resume_after_reassessment_bound_grants_credited_review_at_max_budget() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = WorkloopConfig {
        policy: WorkPolicy {
            max_review_arms_per_change: 1,
            ..WorkPolicy::default()
        },
        ..budget_config(20, 1)
    };
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("w893-op-resume"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    seal_review_for_target(&store, &config, &work_id, &moved_target("h1", "r1"), &[]);
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 1, 1);

    // First move: automatic reassessment credits the stale round and
    // consumes the per-change automatic bound.
    emit_branch_state(&store, &work_id, "r2", NOW + 2);
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Ready);
    consume_pending_review_request(&store, &e1);
    seal_review_for_target(&store, &config, &work_id, &moved_target("h1", "r2"), &[]);
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 4, 1);

    // Second move with the bound spent pauses for an operator decision
    // with a Review continuation, at the full review-round budget.
    emit_branch_state(&store, &work_id, "r3", NOW + 3);
    let held = read_execution(&store, &e1);
    assert_eq!(held.state, ExecutionState::Paused, "{held:?}");
    assert_eq!(
        held.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
    assert_eq!(held.next_role, Some(InvocationRole::Review));
    assert_eq!(held.review_rounds_used, 1);
    assert_eq!(held.terminal_code, None);

    let version = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .unwrap()
        .version;
    let resumed = handle_command(
        &store,
        &config,
        &req(
            "w893-op-resume-command",
            CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: work_id.clone(),
                expected_work_version: version,
                execution_id: e1.clone(),
            },
        ),
        NOW + 4,
    )
    .unwrap();
    accepted(&resumed);
    let queued = read_execution(&store, &e1);
    assert_eq!(queued.state, ExecutionState::Queued, "{queued:?}");
    assert_eq!(queued.next_role, Some(InvocationRole::Review));

    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config, &e1, NOW + 5)?.is_some(),
                "the operator-approved reassessment admits at the spent review budget"
            );
            Ok(())
        })
        .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Ready, "{e:?}");
    assert_eq!(
        e.terminal_code, None,
        "operator-approved fresh review never terminally fails review_budget_exhausted: {e:?}"
    );
    assert_eq!(
        e.review_rounds_used, 1,
        "the fresh round replaces the stale round's charge"
    );
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(pending.len(), 1, "{pending:?}");
    assert_eq!(pending[0].role, InvocationRole::Review);
    assert_eq!(pending[0].execution_id, e1);
    assert_eq!(pending[0].request_id, format!("{}:inv:4", e1.0));
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    assert!(
        decisions.iter().any(|d| {
            d.classification == "review_target_moved_reassessment"
                && d.prerequisites == vec![RepairPrerequisite::OperatorDecision]
                && d.signature.as_deref().is_some_and(|signature| {
                    let value: serde_json::Value = serde_json::from_str(signature).unwrap();
                    value.get("request_id").and_then(|v| v.as_str())
                        == Some(pending[0].request_id.as_str())
                        && value.get("review_credit").and_then(|v| v.as_bool()) == Some(true)
                })
        }),
        "the operator-authorized reassessment records its credit, prerequisite, and request id: {decisions:?}"
    );
}

/// #893 finding (consider, audit evidence): when both an older sealed
/// round and a newer unsealed same-head Review result are superseded by
/// the current target move, the reassessment decision names the newest
/// superseded target revision as the old revision while retaining the
/// older stale round referenced as history.
#[test]
fn review_target_move_reassessment_names_newest_superseded_revision() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = WorkloopConfig {
        policy: WorkPolicy {
            max_review_arms_per_change: 2,
            ..WorkPolicy::default()
        },
        ..budget_config(20, 5)
    };
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("w893-newest"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    seal_review_for_target(&store, &config, &work_id, &moved_target("h1", "r1"), &[]);
    let r1_round = store
        .transact(|tx| tx.latest_round(&work_id))
        .unwrap()
        .expect("r1 round sealed")
        .id;
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 1, 1);

    // r1 -> r2: automatic reassessment admits; consume the request and
    // finish an unsealed Review bound to r2 (no Review fact seals a round).
    emit_branch_state(&store, &work_id, "r2", NOW + 2);
    let r2_request = store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .find(|r| r.execution_id == e1 && r.role == InvocationRole::Review)
        .expect("r2 reassessment request");
    apply_effects(
        &store,
        &[
            Effect::MarkRequestConsumed {
                request_id: r2_request.request_id.clone(),
            },
            Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("review-r2-unsealed".into()),
                    request_id: r2_request.request_id.clone(),
                    execution_id: e1.clone(),
                    role: InvocationRole::Review,
                    state: InvocationState::Done,
                    process_identity: None,
                    descendants: vec![],
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                },
            },
        ],
    );
    bind_review_request_body_for_target(
        &store,
        &work_id,
        &e1,
        &r2_request.request_id,
        "review-r2-unsealed",
        "h1",
        "r2",
    );
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 3, 1);

    // r2 -> r3 during the unsealed review: the decision must name r2 (the
    // newest superseded target) as old revision, with the r1 round kept
    // as historical stale-round evidence.
    emit_branch_state(&store, &work_id, "r3", NOW + 3);
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    let latest = decisions
        .iter()
        .rev()
        .find(|d| d.classification == "review_target_moved_reassessment")
        .expect("r3 reassessment decision");
    assert!(
        latest
            .detail
            .contains("review target revision r2 moved to r3"),
        "names the newest superseded target revision: {}",
        latest.detail
    );
    assert!(
        latest.detail.contains(&r1_round) && latest.detail.contains("review-r2-unsealed"),
        "keeps the stale round and the unsealed stale review as sources: {}",
        latest.detail
    );

    // Consume the r3 reassessment and move the target once more: the
    // per-change bound (2) is spent, so the bound-spent pause detail
    // must still name the newest superseded r2 revision, not the older
    // r1 round's target revision.
    consume_pending_review_request(&store, &e1);
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 6, 1);
    emit_branch_state(&store, &work_id, "r4", NOW + 4);
    let held = read_execution(&store, &e1);
    assert_eq!(held.state, ExecutionState::Paused, "{held:?}");
    assert_eq!(
        held.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
    assert_eq!(held.next_role, Some(InvocationRole::Review));
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    let pause = decisions
        .iter()
        .rev()
        .find(|d| {
            d.classification == "review_target_moved_reassessment"
                && d.prerequisites == vec![RepairPrerequisite::OperatorDecision]
        })
        .expect("r4 bound-spent pause decision");
    assert!(
        pause
            .detail
            .contains("review target revision r2 moved to r4")
            && pause.detail.contains("reassessment bound (2) is spent"),
        "bound-spent detail names the newest superseded revision: {}",
        pause.detail
    );
}

/// #893 finding (data): when a stale completed Review result and a newer
/// complete sealed round are both superseded by the current target move,
/// both the admitted reassessment decision and the bound-spent pause
/// detail name the newest superseded target revision (the later-observed
/// round revision), not unconditionally the stale Review's revision.
#[test]
fn review_target_move_reassessment_names_newest_sealed_round_revision() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = WorkloopConfig {
        policy: WorkPolicy {
            max_review_arms_per_change: 2,
            ..WorkPolicy::default()
        },
        ..budget_config(20, 5)
    };
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("w893-newest-sealed"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);

    // A completed Review bound to r1 stays unsealed (its result was
    // superseded before any round sealed).
    apply_effects(
        &store,
        &[
            Effect::InsertRequest {
                request: InvocationRequest {
                    request_id: "review-r1-request".into(),
                    work_id: work_id.clone(),
                    execution_id: e1.clone(),
                    role: InvocationRole::Review,
                    spec_revision: 1,
                    payload: serde_json::json!({}),
                    adapter_binding: None,
                    placement: None,
                    resume_note: None,
                },
            },
            Effect::MarkRequestConsumed {
                request_id: "review-r1-request".into(),
            },
            Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("review-r1-stale".into()),
                    request_id: "review-r1-request".into(),
                    execution_id: e1.clone(),
                    role: InvocationRole::Review,
                    state: InvocationState::Done,
                    process_identity: None,
                    descendants: vec![],
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                },
            },
        ],
    );
    bind_review_request_body_for_target(
        &store,
        &work_id,
        &e1,
        "review-r1-request",
        "review-r1-stale",
        "h1",
        "r1",
    );
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 1, 1);

    // r1 -> r2: automatic reassessment admits (slot 1/2); consume the
    // request and seal a complete round for r2, newer than the stale
    // Review result bound to r1.
    emit_branch_state(&store, &work_id, "r2", NOW + 2);
    consume_pending_review_request(&store, &e1);
    seal_review_for_target(&store, &config, &work_id, &moved_target("h1", "r2"), &[]);
    let r2_round = store
        .transact(|tx| tx.latest_round(&work_id))
        .unwrap()
        .expect("r2 round sealed")
        .id;
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 3, 1);

    // r2 -> r3: both the r2 sealed round and the stale r1 Review result
    // are superseded; the newest superseded target revision is r2.
    emit_branch_state(&store, &work_id, "r3", NOW + 3);
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    let latest = decisions
        .iter()
        .rev()
        .find(|d| d.classification == "review_target_moved_reassessment")
        .expect("r3 reassessment decision");
    assert!(
        latest
            .detail
            .contains("review target revision r2 moved to r3"),
        "names the newest superseded target revision: {}",
        latest.detail
    );
    assert!(
        latest.detail.contains(&r2_round) && latest.detail.contains("review-r1-stale"),
        "keeps the stale round and the stale review as sources: {}",
        latest.detail
    );

    // Consume the r3 reassessment (slot 2/2); the next move spends the
    // bound, and the bound-spent pause detail must still name r2.
    consume_pending_review_request(&store, &e1);
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 6, 1);
    emit_branch_state(&store, &work_id, "r4", NOW + 4);
    let held = read_execution(&store, &e1);
    assert_eq!(held.state, ExecutionState::Paused, "{held:?}");
    assert_eq!(
        held.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
    assert_eq!(held.next_role, Some(InvocationRole::Review));
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    let pause = decisions
        .iter()
        .rev()
        .find(|d| {
            d.classification == "review_target_moved_reassessment"
                && d.prerequisites == vec![RepairPrerequisite::OperatorDecision]
        })
        .expect("r4 bound-spent pause decision");
    assert!(
        pause
            .detail
            .contains("review target revision r2 moved to r4")
            && pause.detail.contains("reassessment bound (2) is spent"),
        "bound-spent detail names the newest superseded revision: {}",
        pause.detail
    );
}

/// #893 finding (pi round-6): a review-arm adopted Work stores the
/// change in the separate change_bindings row (the works.change_binding
/// column is NULL), so `applied_opened_change` cannot supply the target
/// branch. The reassessment old-revision ranking must resolve the
/// adopted binding like `current_target` instead of falling back to
/// stale_review-first.
#[test]
fn review_target_move_reassessment_ranks_adopted_work_target_timeline() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = WorkloopConfig {
        policy: WorkPolicy {
            max_review_arms_per_change: 2,
            ..WorkPolicy::default()
        },
        ..budget_config(20, 5)
    };
    let (template_id, _) = accepted_with_execution(
        &handle_command(&store, &config, &submit("w893-adopted-newest"), NOW).unwrap(),
    );
    let template_work = store
        .transact(|tx| tx.work(&template_id))
        .unwrap()
        .expect("template work");
    let template_spec = store
        .transact(|tx| tx.spec(&template_id, Some(template_work.approved_spec)))
        .unwrap()
        .expect("template spec");
    // Review-arm adopted shape: provenance Adopted, NULL embedded
    // binding column, durable change_bindings row carrying the branch.
    let (work_id, e1) = store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            let work_id = WorkId(tx.alloc_id("w")?);
            let execution_id = ExecutionId(tx.alloc_id("e")?);
            let work = Work {
                id: work_id.clone(),
                version: 1,
                binding: template_work.binding.clone(),
                spec: 1,
                approved_spec: 1,
                source_gate: SourceGate::NotApplicable,
                policy: config.policy.clone(),
                provenance: WorkProvenance::Adopted,
                created_seq: seq,
                change_binding: None,
            };
            let mut spec = template_spec.clone();
            spec.work_id = work_id.clone();
            spec.recorded_seq = seq;
            let execution = Execution {
                id: execution_id.clone(),
                work_id: work_id.clone(),
                ordinal: 0,
                state: ExecutionState::Queued,
                waiting_reason: None,
                desired_action: None,
                stop_cause: None,
                terminal_code: None,
                pause_reason: None,
                repair_prerequisites: vec![],
                outcome: None,
                enqueued_seq: seq,
                allowed_effects: config.allowed_effects.clone(),
                input: InvocationInput {
                    input: serde_json::json!({}),
                    resume: false,
                    next_execution_input: None,
                    previous_execution_outcome: None,
                },
                budget: config.budget.clone(),
                invocations_used: 0,
                review_rounds_used: 0,
                started_seq: None,
                started_unix_seconds: None,
                recovery_attempts_used: 0,
                recovery_deadline_unix_seconds: None,
                uncertain_since_unix_seconds: None,
                paused_since_unix_seconds: None,
                paused_seconds_total: 0,
                next_role: Some(InvocationRole::Review),
                resume_note: None,
                paused_waiting_reason: None,
            };
            tx.apply(&Effect::InsertWork {
                work,
                spec,
                issue_refs: vec![],
                claims: vec![],
                usage: WorkUsage::new(&work_id),
            })?;
            tx.apply(&Effect::InsertExecution { execution })?;
            tx.apply(&Effect::UpsertChangeBinding {
                binding: workloop_core::arm::ChangeBinding {
                    repository: repo(),
                    change_request: "cr-1".to_string(),
                    work_id: work_id.clone(),
                    target_branch: Some("main".to_string()),
                    base: None,
                    target_revision: Some(rev("r1")),
                    provenance: workloop_core::arm::BindingProvenance::Adopted,
                    recorded_seq: seq,
                },
                expected_seq: 0,
            })?;
            Ok::<_, StoreError>((work_id, execution_id))
        })
        .unwrap();
    apply_effects(
        &store,
        &[Effect::InsertObservation {
            observation: Observation {
                delivery: None,
                subject_work_id: None,
                subject_execution_id: None,
                fact: ObservationFact::ChangeHead {
                    change: change(),
                    head: rev("h1"),
                },
                observed_unix_seconds: NOW,
            },
        }],
    );
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    apply_effects(
        &store,
        &[
            Effect::InsertRequest {
                request: InvocationRequest {
                    request_id: "review-r1-request".into(),
                    work_id: work_id.clone(),
                    execution_id: e1.clone(),
                    role: InvocationRole::Review,
                    spec_revision: 1,
                    payload: serde_json::json!({}),
                    adapter_binding: None,
                    placement: None,
                    resume_note: None,
                },
            },
            Effect::MarkRequestConsumed {
                request_id: "review-r1-request".into(),
            },
            Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("review-r1-adopted-stale".into()),
                    request_id: "review-r1-request".into(),
                    execution_id: e1.clone(),
                    role: InvocationRole::Review,
                    state: InvocationState::Done,
                    process_identity: None,
                    descendants: vec![],
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                },
            },
        ],
    );
    bind_review_request_body_for_target(
        &store,
        &work_id,
        &e1,
        "review-r1-request",
        "review-r1-adopted-stale",
        "h1",
        "r1",
    );
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 1, 1);

    emit_branch_state(&store, &work_id, "r2", NOW + 2);
    consume_pending_review_request(&store, &e1);
    seal_review_for_target(&store, &config, &work_id, &moved_target("h1", "r2"), &[]);
    let r2_round = store
        .transact(|tx| tx.latest_round(&work_id))
        .unwrap()
        .expect("r2 round sealed")
        .id;
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 3, 1);

    emit_branch_state(&store, &work_id, "r3", NOW + 3);
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    let latest = decisions
        .iter()
        .rev()
        .find(|d| d.classification == "review_target_moved_reassessment")
        .expect("r3 reassessment decision");
    assert!(
        latest
            .detail
            .contains("review target revision r2 moved to r3"),
        "adopted Work ranks the observed target timeline: {}",
        latest.detail
    );
    assert!(
        latest.detail.contains(&r2_round) && latest.detail.contains("review-r1-adopted-stale"),
        "keeps the stale round id and stale review as history: {}",
        latest.detail
    );

    consume_pending_review_request(&store, &e1);
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 6, 1);
    emit_branch_state(&store, &work_id, "r4", NOW + 4);
    let held = read_execution(&store, &e1);
    assert_eq!(held.state, ExecutionState::Paused, "{held:?}");
    assert_eq!(
        held.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
    assert_eq!(held.next_role, Some(InvocationRole::Review));
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    let pause = decisions
        .iter()
        .rev()
        .find(|d| {
            d.classification == "review_target_moved_reassessment"
                && d.prerequisites == vec![RepairPrerequisite::OperatorDecision]
        })
        .expect("r4 bound-spent pause decision");
    assert!(
        pause
            .detail
            .contains("review target revision r2 moved to r4")
            && pause.detail.contains("reassessment bound (2) is spent"),
        "adopted Work pause names the observed newest revision: {}",
        pause.detail
    );
}

/// #893 finding (bug): an automatic requeue from the moved-target
/// disposition pause (`AutomaticRequeue` with Review continuation)
/// reaches admission directly, bypassing the assess_completion bound
/// check. The admission seam must enforce the per-change automatic
/// reassessment bound, pause for an operator decision when spent, and
/// only let an operator-authorized resume reopen the credited review.
#[test]
fn automatic_requeue_target_move_reassessment_respects_bound_at_admission() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = WorkloopConfig {
        policy: WorkPolicy {
            max_review_arms_per_change: 1,
            ..WorkPolicy::default()
        },
        ..budget_config(20, 5)
    };
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("w893-auto-bound"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    seal_review_for_target(&store, &config, &work_id, &moved_target("h1", "r1"), &[]);
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 1, 1);

    // First target move consumes the automatic reassessment bound.
    emit_branch_state(&store, &work_id, "r2", NOW + 2);
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Ready);
    consume_pending_review_request(&store, &e1);

    // A marked (producer-decidable) stale round on r2 takes the #860
    // disposition pause with AutomaticRequeue when the target moves r3.
    seal_review_marked_for_target(
        &store,
        &work_id,
        &moved_target("h1", "r2"),
        &[("f2", Some(FindingDecidability::Finding))],
    );
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 4, 1);
    emit_branch_state(&store, &work_id, "r3", NOW + 3);
    let paused = read_execution(&store, &e1);
    assert_eq!(paused.state, ExecutionState::Paused, "{paused:?}");
    assert_eq!(
        paused.repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue]
    );
    assert_eq!(paused.next_role, Some(InvocationRole::Review));
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "the automatic disposition pause holds before its intent fires"
    );

    // Fire the AutomaticRequeue continuation: it queues the Execution,
    // and the direct admission seam enforces the spent bound instead of
    // minting another credited automatic reassessment.
    fire_due_recovery(&store, NOW + 4);
    let queued = read_execution(&store, &e1);
    assert_eq!(queued.state, ExecutionState::Queued, "{queued:?}");
    assert_eq!(queued.next_role, Some(InvocationRole::Review));
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config, &e1, NOW + 5)?.is_none(),
                "the automatic requeue must not admit past the reassessment bound"
            );
            Ok(())
        })
        .unwrap();
    let held = read_execution(&store, &e1);
    assert_eq!(held.state, ExecutionState::Paused, "{held:?}");
    assert_eq!(
        held.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
    assert_eq!(held.next_role, Some(InvocationRole::Review));
    assert_eq!(held.review_rounds_used, 1);
    assert_eq!(held.terminal_code, None);
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "no Review is minted past the automatic reassessment bound"
    );
    let admitted_reassessment_count = |store: &SqliteStore| -> usize {
        store
            .transact(|tx| tx.recovery_decisions(&work_id))
            .unwrap()
            .into_iter()
            .filter(|d| {
                d.classification == "review_target_moved_reassessment"
                    && !d
                        .prerequisites
                        .iter()
                        .any(|p| matches!(p, RepairPrerequisite::OperatorDecision))
            })
            .count()
    };
    assert_eq!(
        admitted_reassessment_count(&store),
        1,
        "the bound-spent pause records no admitted reassessment decision"
    );
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    assert!(
        decisions.iter().any(|d| {
            d.classification == "review_target_moved_reassessment"
                && d.prerequisites == vec![RepairPrerequisite::OperatorDecision]
                && d.detail.contains("r2 moved to r3")
                && d.detail.contains("reassessment bound (1) is spent")
        }),
        "the bound-spent pause is recorded for the operator: {decisions:?}"
    );

    // The operator decision releasing that pause authorizes one fresh
    // credited Review at the spent bound.
    let version = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .unwrap()
        .version;
    let resumed = handle_command(
        &store,
        &config,
        &req(
            "w893-auto-bound-resume",
            CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: work_id.clone(),
                expected_work_version: version,
                execution_id: e1.clone(),
            },
        ),
        NOW + 6,
    )
    .unwrap();
    accepted(&resumed);
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config, &e1, NOW + 7)?.is_some(),
                "operator-authorized resume admits the fresh credited Review"
            );
            Ok(())
        })
        .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Ready, "{e:?}");
    assert_eq!(e.terminal_code, None);
    assert_eq!(e.review_rounds_used, 1);
    assert_eq!(
        admitted_reassessment_count(&store),
        1,
        "the operator-authorized admission records an OperatorDecision decision, not an automatic slot"
    );
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    assert_eq!(
        decisions
            .iter()
            .filter(|d| d.classification == "operator_review_reassessment_authorization")
            .count(),
        1,
        "the operator resume records one authorization marker: {decisions:?}"
    );
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(pending.len(), 1, "{pending:?}");
    assert_eq!(pending[0].role, InvocationRole::Review);
    assert_eq!(pending[0].execution_id, e1);

    // A later automatic queueing on the same Execution is a new queueing:
    // the earlier operator marker is scoped to the previous enqueued_seq
    // and must not let an AutomaticRequeue continuation bypass the bound
    // again.
    consume_pending_review_request(&store, &e1);
    seal_review_marked_for_target(
        &store,
        &work_id,
        &moved_target("h1", "r3"),
        &[("f3", Some(FindingDecidability::Finding))],
    );
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 9, 1);
    emit_branch_state(&store, &work_id, "r4", NOW + 8);
    let paused_again = read_execution(&store, &e1);
    assert_eq!(
        paused_again.state,
        ExecutionState::Paused,
        "{paused_again:?}"
    );
    assert_eq!(
        paused_again.repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue]
    );
    assert_eq!(paused_again.next_role, Some(InvocationRole::Review));
    fire_due_recovery(&store, NOW + 9);
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config, &e1, NOW + 10)?.is_none(),
                "the stale operator marker must not authorize a later automatic queueing"
            );
            Ok(())
        })
        .unwrap();
    let held_again = read_execution(&store, &e1);
    assert_eq!(held_again.state, ExecutionState::Paused, "{held_again:?}");
    assert_eq!(
        held_again.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
    assert_eq!(held_again.next_role, Some(InvocationRole::Review));
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "no Review is minted past the bound on the later automatic queueing"
    );
    assert_eq!(
        admitted_reassessment_count(&store),
        1,
        "the later bound-spent pause adds no admitted reassessment decision"
    );
}

/// #893 finding (bug): a fresh Execution (review_rounds_used == 0)
/// with Work-level stale rounds must still derive the reassessment
/// context: the first automatic reassessment records its decision with
/// review_credit=false and consumes the current change's automatic bound,
/// so the next target move pauses instead of minting past it.
#[test]
fn fresh_execution_target_move_reassessment_records_decision_and_respects_change_bound() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = WorkloopConfig {
        policy: WorkPolicy {
            max_review_arms_per_change: 1,
            ..WorkPolicy::default()
        },
        ..budget_config(20, 5)
    };
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("w893-fresh-zero"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    seal_review_for_target(&store, &config, &work_id, &moved_target("h1", "r1"), &[]);
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 1, 0);

    // First move on a fresh zero-review-round Execution: the replacement
    // has no prior charge to credit, so it charges one round but still
    // records the target-move reassessment and consumes the Work bound.
    emit_branch_state(&store, &work_id, "r2", NOW + 2);
    let admitted = read_execution(&store, &e1);
    assert_eq!(admitted.state, ExecutionState::Ready, "{admitted:?}");
    assert_eq!(admitted.review_rounds_used, 1);
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(pending.len(), 1, "{pending:?}");
    assert_eq!(pending[0].role, InvocationRole::Review);
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    assert!(
        decisions.iter().any(|d| {
            d.classification == "review_target_moved_reassessment"
                && d.prerequisites.is_empty()
                && d.signature.as_deref().is_some_and(|signature| {
                    let value: serde_json::Value = serde_json::from_str(signature).unwrap();
                    value.get("request_id").and_then(|v| v.as_str())
                        == Some(pending[0].request_id.as_str())
                        && value.get("review_credit").and_then(|v| v.as_bool()) == Some(false)
                })
        }),
        "the fresh-execution reassessment decision is recorded without credit: {decisions:?}"
    );

    consume_pending_review_request(&store, &e1);
    seal_review_for_target(&store, &config, &work_id, &moved_target("h1", "r2"), &[]);
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 3, 1);
    emit_branch_state(&store, &work_id, "r3", NOW + 3);
    let held = read_execution(&store, &e1);
    assert_eq!(held.state, ExecutionState::Paused, "{held:?}");
    assert_eq!(
        held.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "the change-level bound spent on the zero-round admission pauses the next move"
    );
}

/// #893 finding (bug): an AutomaticRequeue admission on a fresh
/// zero-review-round Execution must respect a spent automatic bound for
/// the current change instead of skipping the context derivation; it
/// pauses OperatorDecision and records no admitted reassessment decision.
#[test]
fn fresh_execution_automatic_requeue_reassessment_respects_change_bound() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = WorkloopConfig {
        policy: WorkPolicy {
            max_review_arms_per_change: 1,
            ..WorkPolicy::default()
        },
        ..budget_config(20, 5)
    };
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("w893-fresh-requeue"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    // Seed a prior automatic reassessment decision already spent for the
    // Work's current change.
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertRecoveryDecision {
                decision: RecoveryDecision {
                    id: "rd-work-bound".into(),
                    work_id: work_id.clone(),
                    execution_id: None,
                    classification: "review_target_moved_reassessment".into(),
                    signature: Some(reassessment_decision_signature(&change())),
                    prerequisites: vec![],
                    detail: "prior automatic reassessment on the change".into(),
                    usage_after: serde_json::json!({}),
                    seq,
                },
            })
        })
        .unwrap();
    seal_review_marked_for_target(
        &store,
        &work_id,
        &moved_target("h1", "r1"),
        &[("f1", Some(FindingDecidability::Finding))],
    );
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 1, 0);

    emit_branch_state(&store, &work_id, "r2", NOW + 2);
    let paused = read_execution(&store, &e1);
    assert_eq!(paused.state, ExecutionState::Paused, "{paused:?}");
    assert_eq!(
        paused.repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue]
    );
    assert_eq!(paused.next_role, Some(InvocationRole::Review));

    fire_due_recovery(&store, NOW + 3);
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Queued);
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config, &e1, NOW + 4)?.is_none(),
                "a zero-round AutomaticRequeue must still honor the current change's bound"
            );
            Ok(())
        })
        .unwrap();
    let held = read_execution(&store, &e1);
    assert_eq!(held.state, ExecutionState::Paused, "{held:?}");
    assert_eq!(
        held.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
    assert_eq!(held.next_role, Some(InvocationRole::Review));
    assert_eq!(held.review_rounds_used, 0);
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "no Review is minted on the fresh zero-round Execution past the change bound"
    );
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    assert_eq!(
        decisions
            .iter()
            .filter(|d| {
                d.classification == "review_target_moved_reassessment" && d.prerequisites.is_empty()
            })
            .count(),
        1,
        "the seed is the only automatic reassessment decision: {decisions:?}"
    );
    assert!(
        decisions.iter().any(|d| {
            d.classification == "review_target_moved_reassessment"
                && d.prerequisites == vec![RepairPrerequisite::OperatorDecision]
                && d.detail.contains("reassessment bound (1) is spent")
        }),
        "the bound-spent pause decision is recorded: {decisions:?}"
    );
}

/// #893 finding (bug): the target-move reassessment-bound pause must
/// not preempt a terminal invocation-budget failure; the terminal gate
/// runs first and settles `invocation_budget_exhausted` instead of
/// pausing for an operator decision.
#[test]
fn reassessment_bound_pause_does_not_preempt_terminal_invocation_budget() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = WorkloopConfig {
        policy: WorkPolicy {
            max_review_arms_per_change: 1,
            ..WorkPolicy::default()
        },
        ..budget_config(1, 5)
    };
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("w893-term-inv"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    seal_review_for_target(&store, &config, &work_id, &moved_target("h1", "r1"), &[]);
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertRecoveryDecision {
                decision: RecoveryDecision {
                    id: "rd-term-inv-bound".into(),
                    work_id: work_id.clone(),
                    execution_id: None,
                    classification: "review_target_moved_reassessment".into(),
                    signature: Some(reassessment_decision_signature(&change())),
                    prerequisites: vec![],
                    detail: "prior automatic reassessment".into(),
                    usage_after: serde_json::json!({}),
                    seq,
                },
            })
        })
        .unwrap();
    // invocations_used == max_invocations (1): the next admission is
    // terminally budget-exhausted.
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 1, 1);

    emit_branch_state(&store, &work_id, "r2", NOW + 2);
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Failed, "{e:?}");
    assert_eq!(
        e.terminal_code.as_deref(),
        Some("invocation_budget_exhausted")
    );
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "no Review is minted on the terminally exhausted Execution"
    );
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    assert!(
        !decisions.iter().any(|d| {
            d.classification == "review_target_moved_reassessment"
                && d.prerequisites == vec![RepairPrerequisite::OperatorDecision]
        }),
        "the bound-spent operator pause must not preempt terminal invocation exhaustion: {decisions:?}"
    );
}

/// #893 finding (bug): the target-move reassessment-bound pause must
/// not preempt the terminal runtime-budget gate on the Waiting
/// assess-completion reassessment path.
#[test]
fn reassessment_bound_pause_does_not_preempt_terminal_runtime_budget() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = WorkloopConfig {
        policy: WorkPolicy {
            max_review_arms_per_change: 1,
            automatic_time_limit_seconds: 24 * 3600,
            ..WorkPolicy::default()
        },
        ..budget_config(20, 5)
    };
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("w893-term-rt"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    seal_review_for_target(&store, &config, &work_id, &moved_target("h1", "r1"), &[]);
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertRecoveryDecision {
                decision: RecoveryDecision {
                    id: "rd-term-rt-bound".into(),
                    work_id: work_id.clone(),
                    execution_id: None,
                    classification: "review_target_moved_reassessment".into(),
                    signature: Some(reassessment_decision_signature(&change())),
                    prerequisites: vec![],
                    detail: "prior automatic reassessment".into(),
                    usage_after: serde_json::json!({}),
                    seq,
                },
            })
        })
        .unwrap();
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 1, 1);
    let mut over_runtime = read_execution(&store, &e1);
    over_runtime.started_unix_seconds = Some(NOW - config.budget.runtime_limit_seconds as i64 - 10);
    over_runtime.started_seq = Some(1);
    apply_effects(
        &store,
        &[Effect::UpdateExecution {
            execution: over_runtime,
            expected_state: ExecutionState::Waiting,
        }],
    );

    emit_branch_state(&store, &work_id, "r2", NOW + 2);
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Failed, "{e:?}");
    assert_eq!(e.terminal_code.as_deref(), Some("runtime_budget_exhausted"));
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "no Review is minted past the runtime bound"
    );
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    assert!(
        !decisions.iter().any(|d| {
            d.classification == "review_target_moved_reassessment"
                && d.prerequisites == vec![RepairPrerequisite::OperatorDecision]
        }),
        "the bound-spent operator pause must not preempt terminal runtime exhaustion: {decisions:?}"
    );
}

/// #893 finding (bug): the target-move reassessment-bound pause must
/// not preempt the Work-wide automatic-time terminal gate on the
/// Waiting assess-completion reassessment path.
#[test]
fn reassessment_bound_pause_does_not_preempt_terminal_automatic_time_budget() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = WorkloopConfig {
        policy: WorkPolicy {
            max_review_arms_per_change: 1,
            automatic_time_limit_seconds: 4 * 3600,
            ..WorkPolicy::default()
        },
        ..budget_config(20, 5)
    };
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("w893-term-auto"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    seal_review_for_target(&store, &config, &work_id, &moved_target("h1", "r1"), &[]);
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertRecoveryDecision {
                decision: RecoveryDecision {
                    id: "rd-term-auto-bound".into(),
                    work_id: work_id.clone(),
                    execution_id: None,
                    classification: "review_target_moved_reassessment".into(),
                    signature: Some(reassessment_decision_signature(&change())),
                    prerequisites: vec![],
                    detail: "prior automatic reassessment".into(),
                    usage_after: serde_json::json!({}),
                    seq,
                },
            })?;
            let mut usage = tx
                .work_usage(&work_id)?
                .unwrap_or_else(|| WorkUsage::new(&work_id));
            usage.first_dispatch_unix_seconds =
                Some(NOW - config.policy.automatic_time_limit_seconds as i64 - 10);
            tx.apply(&Effect::UpdateWorkUsage { usage })
        })
        .unwrap();
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 1, 1);

    emit_branch_state(&store, &work_id, "r2", NOW + 2);
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Failed, "{e:?}");
    assert_eq!(e.terminal_code.as_deref(), Some("automatic_time_exhausted"));
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .is_empty(),
        "no Review is minted past the automatic-time bound"
    );
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    assert!(
        !decisions.iter().any(|d| {
            d.classification == "review_target_moved_reassessment"
                && d.prerequisites == vec![RepairPrerequisite::OperatorDecision]
        }),
        "the bound-spent operator pause must not preempt terminal automatic-time exhaustion: {decisions:?}"
    );
}

/// #893 finding (bug): an operator-authorized target-move Review
/// admission before the automatic bound is spent records its decision
/// with the OperatorDecision prerequisite, so it never consumes an
/// automatic reassessment slot; the next automatic target move still
/// uses its own bounded slot.
#[test]
fn operator_authorized_reassessment_does_not_consume_automatic_bound() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = WorkloopConfig {
        policy: WorkPolicy {
            max_review_arms_per_change: 2,
            ..WorkPolicy::default()
        },
        ..budget_config(20, 5)
    };
    let (work_id, e1) = accepted_with_execution(
        &handle_command(&store, &config, &submit("w893-op-slot"), NOW).unwrap(),
    );
    seed_change(&store, &work_id, "h1", NOW);
    emit_branch_state(&store, &work_id, "r1", NOW + 1);
    seal_review_for_target(&store, &config, &work_id, &moved_target("h1", "r1"), &[]);
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 1, 1);

    // First automatic reassessment consumes automatic slot 1 of 2.
    emit_branch_state(&store, &work_id, "r2", NOW + 2);
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Ready);
    consume_pending_review_request(&store, &e1);

    // A moved-target stale round with an unmarked finding pauses at the
    // #860 human disposition gate (OperatorDecision + Review continuation).
    seal_review_for_target(
        &store,
        &config,
        &work_id,
        &moved_target("h1", "r2"),
        &["undecided"],
    );
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 4, 1);
    emit_branch_state(&store, &work_id, "r3", NOW + 3);
    let gated = read_execution(&store, &e1);
    assert_eq!(gated.state, ExecutionState::Paused, "{gated:?}");
    assert_eq!(
        gated.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
    assert_eq!(gated.next_role, Some(InvocationRole::Review));

    let version = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .unwrap()
        .version;
    let resumed = handle_command(
        &store,
        &config,
        &req(
            "w893-op-slot-resume",
            CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: work_id.clone(),
                expected_work_version: version,
                execution_id: e1.clone(),
            },
        ),
        NOW + 4,
    )
    .unwrap();
    accepted(&resumed);
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config, &e1, NOW + 5)?.is_some(),
                "the operator-authorized Review admits"
            );
            Ok(())
        })
        .unwrap();
    let admitted = read_execution(&store, &e1);
    assert_eq!(admitted.state, ExecutionState::Ready, "{admitted:?}");
    assert_eq!(admitted.review_rounds_used, 1);
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    assert_eq!(
        decisions
            .iter()
            .filter(|d| {
                d.classification == "review_target_moved_reassessment" && d.prerequisites.is_empty()
            })
            .count(),
        1,
        "operator-authorized admission consumes no automatic slot: {decisions:?}"
    );
    assert!(
        decisions.iter().any(|d| {
            d.classification == "review_target_moved_reassessment"
                && d.prerequisites == vec![RepairPrerequisite::OperatorDecision]
        }),
        "the operator-authorized admission records its prerequisite: {decisions:?}"
    );

    // Automatic slot 2 of 2 is still available for the next target move.
    // The operator marker is still newer than enqueued_seq, but this
    // assess_completion mint runs from Waiting: only the queued admission
    // it was recorded for may consult the marker, so this automatic move
    // must record an automatic decision and consume slot 2.
    consume_pending_review_request(&store, &e1);
    seal_review_for_target(&store, &config, &work_id, &moved_target("h1", "r3"), &[]);
    set_review_execution_state(&store, &e1, ExecutionState::Waiting, 6, 1);
    emit_branch_state(&store, &work_id, "r4", NOW + 6);
    let next = read_execution(&store, &e1);
    assert_eq!(
        next.state,
        ExecutionState::Ready,
        "the second automatic reassessment still has its slot: {next:?}"
    );
    assert_eq!(next.review_rounds_used, 1);
    assert_eq!(
        store
            .transact(|tx| tx.recovery_decisions(&work_id))
            .unwrap()
            .iter()
            .filter(|d| {
                d.classification == "review_target_moved_reassessment" && d.prerequisites.is_empty()
            })
            .count(),
        2,
        "the next automatic reassessment consumes slot 2"
    );
}

/// Regression (acceptance): a `ChangeOpened` receipt for a different
/// repository is never adopted as the Work's change — repository
/// identity, not receipt shape, binds a change to the Work.
#[test]
fn foreign_repository_receipt_is_not_the_works_target() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _) = accepted_with_execution(
        &handle_command(&store, &config(), &submit("k-foreign"), NOW).unwrap(),
    );
    let foreign_repo = RepositoryRef::new(host(), RepositoryId::trusted("other-repo"));
    let foreign_change = ChangeRequestRef {
        repository: foreign_repo.clone(),
        change_request: ChangeRequestId::trusted("cr-9"),
        display_number: Some(9),
    };
    let foreign_head = CommitRevision::new(foreign_repo, "f-head").expect("valid revision");
    apply_effects(
        &store,
        &[
            Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(work_id.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::HostActionResult {
                        action_id: "act-foreign".into(),
                        authenticated_actor: Some(publisher()),
                        status: HostActionStatus::Applied,
                        effects: vec![NormalizedEffectFact::ChangeOpened {
                            change: foreign_change.clone(),
                            head: foreign_head.clone(),
                            source_branch: "work/other".into(),
                            target_branch: "main".into(),
                        }],
                    },
                    observed_unix_seconds: NOW,
                },
            },
            Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(work_id.clone()),
                    subject_execution_id: None,
                    fact: ObservationFact::ChangeHead {
                        change: foreign_change,
                        head: foreign_head,
                    },
                    observed_unix_seconds: NOW,
                },
            },
        ],
    );
    let decision = handle_command(
        &store,
        &config(),
        &judge_request(&store, "j-f", &work_id, 1, "f-head", FindingChoice::Fix),
        NOW + 1,
    )
    .unwrap();
    assert_eq!(
        reject_reason(&decision),
        RejectionCode::SourceUnavailable,
        "a foreign-repository change is never the Work's target"
    );
}

/// Regression (acceptance): archive/new-store cutover — a pre-v1 file
/// that already carries user tables is refused, never upgraded in
/// place; the operator archives it and starts a new store.
#[test]
fn unversioned_store_file_is_archive_only() {
    let root = temp_root("cutover-legacy");
    let db = root.join("store.db");
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch("CREATE TABLE legacy_rows (id TEXT);")
            .unwrap();
    }
    match SqliteStore::open(&db, 1) {
        Err(StoreError::UnsupportedFormat { detail }) => {
            assert!(detail.contains("archive"), "detail: {detail}");
        }
        Err(e) => panic!("expected UnsupportedFormat, got {e:?}"),
        Ok(_) => panic!("expected UnsupportedFormat, got an open store"),
    }
    // The refusal must not mutate the archive: journal mode stays the
    // file's own and no WAL sidecars appear.
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        let mode: String = conn
            .query_row("PRAGMA journal_mode", [], |r| r.get(0))
            .unwrap();
        assert_eq!(mode, "delete", "a refused archive must not be re-journaled");
    }
    assert!(
        !db.with_extension("db-wal").exists() && !db.with_extension("db-shm").exists(),
        "a refused open must not leave WAL sidecars"
    );
}

/// Regression (acceptance): a store file stamped with a newer format
/// version is refused rather than read leniently.
#[test]
fn a_newer_store_format_is_refused() {
    let root = temp_root("cutover-newer");
    let db = root.join("store.db");
    {
        let _store = SqliteStore::open(&db, 1).unwrap();
    }
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.pragma_update(None, "user_version", 99i64).unwrap();
    }
    match SqliteStore::open(&db, 1) {
        Err(StoreError::UnsupportedFormat { detail }) => {
            assert!(detail.contains("99"), "detail: {detail}");
        }
        Err(e) => panic!("expected UnsupportedFormat, got {e:?}"),
        Ok(_) => panic!("expected UnsupportedFormat, got an open store"),
    }
}

/// Regression: a genuine v1 file upgrades to the current format in
/// place — the new tables, the added columns (invocations.descendants,
/// body_catalog.pin_state, invocation_requests.adapter_binding) appear
/// and stamped rows survive; a second open is a no-op because the
/// migration is idempotent.
#[test]
fn a_v1_store_upgrades_to_the_current_format_preserving_rows() {
    let root = temp_root("upgrade-v1");
    let db = root.join("store.db");
    let request = submit("k-upgrade");
    let (work_id, _) = {
        let store = SqliteStore::open(&db, 1).unwrap();
        accepted_with_execution(&handle_command(&store, &config(), &request, NOW).unwrap())
    };
    // Reshape the file into a real v1 store: drop the tables added
    // since v1 and the added columns (including the request adapter
    // binding), then stamp user_version=1.
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "DROP TABLE artifact_handoffs;
             DROP TABLE verification_results;
             DROP TABLE worker_request_exports;
             DROP TABLE reclaim_plan_entries;
             DROP TABLE reclaim_plans;
             ALTER TABLE invocations DROP COLUMN descendants;
             ALTER TABLE body_catalog DROP COLUMN pin_state;
             ALTER TABLE invocation_requests DROP COLUMN adapter_binding;",
        )
        .unwrap();
        conn.pragma_update(None, "user_version", 1i64).unwrap();
    }
    let store = SqliteStore::open(&db, 1).unwrap();
    store
        .transact(|tx| {
            let work = tx.work(&work_id)?.expect("work row survives the upgrade");
            assert_eq!(work.version, 1);
            Ok(())
        })
        .unwrap();
    // A second open must not re-migrate — the schema is already current.
    let _ = SqliteStore::open(&db, 1).unwrap();
}

/// Regression: a genuine v2 store upgrades to the current format in
/// place — the worker_request_exports table, the reclaim-plan tables,
/// and the pin_state/adapter_binding columns appear and stamped rows
/// survive; a second open is a no-op because the migration is
/// idempotent.
#[test]
fn a_v2_store_upgrades_to_the_current_format_preserving_rows() {
    let root = temp_root("upgrade-v2");
    let db = root.join("store.db");
    let request = submit("k-upgrade-v2");
    let (work_id, _) = {
        let store = SqliteStore::open(&db, 1).unwrap();
        accepted_with_execution(&handle_command(&store, &config(), &request, NOW).unwrap())
    };
    // Reshape the file into a real v2 store: drop the v3 table, the
    // v4 and v6 columns, and the v5 tables, then stamp user_version=2.
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "DROP TABLE worker_request_exports;
             DROP TABLE reclaim_plan_entries;
             DROP TABLE reclaim_plans;
             ALTER TABLE body_catalog DROP COLUMN pin_state;
             ALTER TABLE invocation_requests DROP COLUMN adapter_binding;
             PRAGMA user_version=2;",
        )
        .unwrap();
    }
    let store = SqliteStore::open(&db, 1).unwrap();
    store
        .transact(|tx| {
            let work = tx.work(&work_id)?.expect("work row survives the upgrade");
            assert_eq!(work.version, 1);
            // The v3 table is installed and usable again.
            assert!(tx.worker_request_export("worker:inv-nobody")?.is_none());
            Ok(())
        })
        .unwrap();
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(version, 43, "the upgrade lands on the current format");
    }
    // A second open must not re-migrate — the schema is already current.
    let _ = SqliteStore::open(&db, 1).unwrap();
}

/// Regression (#139): a v9 store's `recovery_intents` lacks the v10
/// `retirement_generation` column; opening it adds the column inside
/// the idempotent upgrade transaction and preserves existing rows.
#[test]
fn a_v9_store_gains_the_retirement_generation_column() {
    let root = temp_root("upgrade-v9");
    let db = root.join("store.db");
    let (work_id, execution_id) = {
        let store = SqliteStore::open(&db, 1).unwrap();
        let request = submit("k-upgrade-v9");
        accepted_with_execution(&handle_command(&store, &config(), &request, NOW).unwrap())
    };
    let intent_id = "ri-v9-preserved";
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute(
            "INSERT INTO recovery_intents (intent_id, work_id, execution_id, kind, \
             due_at_unix_seconds, generation, evidence_basis, state, retirement_reason, \
             scheduled_seq) VALUES (?1,?2,?3,'requeue',?4,1,'v9','pending',NULL,0)",
            rusqlite::params![intent_id, work_id.0, execution_id.0, NOW],
        )
        .unwrap();
        conn.execute_batch(
            "ALTER TABLE recovery_intents DROP COLUMN retirement_generation; \
             PRAGMA user_version=9;",
        )
        .unwrap();
        let has: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('recovery_intents') \
                 WHERE name='retirement_generation')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(!has, "the reshaped file is a real v9 table");
    }
    let store = SqliteStore::open(&db, 1).expect("a v9 store upgrades in place");
    let intent = store
        .transact(|tx| tx.recovery_intents())
        .unwrap()
        .into_iter()
        .find(|i| i.intent_id == intent_id)
        .expect("the v9 intent row survives the upgrade");
    assert_eq!(intent.retirement_generation, None);
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        let has: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('recovery_intents') \
                 WHERE name='retirement_generation')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(has, "the v9->v10 migration adds retirement_generation");
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(version, 43, "the upgrade lands on the current format");
    }
    drop(store);
    // Re-opening after the upgrade is a no-op, not a second migration.
    let _ = SqliteStore::open(&db, 1).unwrap();
}

/// Regression: a store stamped at the pre-index v12 format gains the
/// `observations_execution` lookup on open. The index is installed by
/// the version bump rather than only by a fresh bootstrap, so an
/// upgraded installation's per-pass deferred-report retry does not
/// scan the append-only observation history.
#[test]
fn a_v12_store_gains_the_observation_execution_index() {
    let root = temp_root("upgrade-v12-index");
    let db = root.join("store.db");
    {
        let _store = SqliteStore::open(&db, 1).unwrap();
    }
    // Reshape into a faithful v12 file: no evidence index, stamp 12.
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch("DROP INDEX observations_execution; PRAGMA user_version=12;")
            .unwrap();
        let present: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master \
                 WHERE type='index' AND name='observations_execution')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(!present, "the reshaped file is a real pre-index v12 store");
    }
    let store = SqliteStore::open(&db, 1).expect("a v12 store upgrades in place");
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        let present: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master \
                 WHERE type='index' AND name='observations_execution')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(
            present,
            "the v12->v13 migration installs the evidence index"
        );
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(version, 43, "the upgrade lands on the current format");
    }
    drop(store);
    // Re-opening after the upgrade is a no-op, not a second migration.
    let _ = SqliteStore::open(&db, 1).unwrap();
    let _ = std::fs::remove_dir_all(&root);
}

/// Regression (#664): a v27 store fences `verification_results` and
/// `verification_runs` behind `REFERENCES artifact_handoffs(artifact_id)`
/// — a clause an adopted-head subject can never satisfy — and
/// `adopted_artifacts` lacks the placement column. Opening it rebuilds
/// the fenced tables without the clause (recorded rows carry over) and
/// adds the adopted pin column, so a verification result keyed on an
/// `adopted/<work>/<head>` id naming a live Work admits.
#[test]
fn a_v27_store_admits_adopted_verification_subjects() {
    let root = temp_root("upgrade-v27-verify");
    let db = root.join("store.db");
    let work_id = {
        let store = SqliteStore::open(&db, 1).unwrap();
        let (work_id, _) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("k-upgrade-v27"), NOW).unwrap(),
        );
        work_id
    };
    // Reshape into a faithful v27 file: fenced verification tables,
    // a pin-less adopted provenance table, stamp 27. The raw
    // connection carries no FK enforcement, so the preserved rows
    // below can name a handoff id the fixture never minted — the
    // migration's own copy is what this contract checks.
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "PRAGMA foreign_keys=OFF; \
             ALTER TABLE verification_results RENAME TO verification_results_new; \
             CREATE TABLE verification_results ( \
                 id TEXT PRIMARY KEY, \
                 artifact_id TEXT NOT NULL REFERENCES artifact_handoffs(artifact_id), \
                 requirement TEXT NOT NULL, \
                 argv TEXT NOT NULL, \
                 produced TEXT NOT NULL, \
                 environment_digest TEXT NOT NULL, \
                 result TEXT NOT NULL, \
                 output TEXT NOT NULL, \
                 recorded_seq INTEGER NOT NULL, \
                 UNIQUE (artifact_id, requirement)); \
             INSERT INTO verification_results (id, artifact_id, requirement, \
                 argv, produced, environment_digest, result, output, recorded_seq) \
                 VALUES ('vr-v27', 'artifact-v27', 'verification_argv[0]', \
                 '[\"true\"]', 'aaaa', 'env-1', 'pass', 'ok', 7); \
             DROP TABLE verification_results_new; \
             ALTER TABLE verification_runs RENAME TO verification_runs_new; \
             CREATE TABLE verification_runs ( \
                 verification_id TEXT PRIMARY KEY, \
                 artifact_id TEXT NOT NULL REFERENCES artifact_handoffs(artifact_id), \
                 endpoint_id TEXT NOT NULL, \
                 bound_incarnation_id TEXT NOT NULL, \
                 endpoint_identity_digest TEXT NOT NULL, \
                 protocol_version TEXT NOT NULL, \
                 capabilities_digest TEXT NOT NULL, \
                 launch_config_digest TEXT NOT NULL, \
                 request_digest TEXT NOT NULL, \
                 deadline_unix_seconds INTEGER NOT NULL, \
                 phase TEXT NOT NULL CHECK (phase IN \
                     ('bound', 'prepared', 'started', 'stopping', 'collected', \
                      'acknowledged', 'refused', 'lost')), \
                 stop_intent INTEGER NOT NULL DEFAULT 0, \
                 collection_body BLOB, \
                 collection_digest TEXT, \
                 detail TEXT, \
                 updated_seq INTEGER NOT NULL); \
             INSERT INTO verification_runs (verification_id, artifact_id, \
                 endpoint_id, bound_incarnation_id, endpoint_identity_digest, \
                 protocol_version, capabilities_digest, launch_config_digest, \
                 request_digest, deadline_unix_seconds, phase, stop_intent, \
                 collection_body, collection_digest, detail, updated_seq) \
                 VALUES ('ver-v27', 'artifact-v27', 'ep-1', 'inc-1', 'd1', 'pv1', \
                 'd2', 'd3', 'd4', 1700000000, 'acknowledged', 0, NULL, NULL, \
                 NULL, 9); \
             DROP TABLE verification_runs_new; \
             DROP INDEX IF EXISTS verification_runs_artifact; \
             ALTER TABLE adopted_artifacts DROP COLUMN verification_placement; \
             PRAGMA user_version=27;",
        )
        .unwrap();
    }
    let store = SqliteStore::open(&db, 1).expect("a v27 store upgrades in place");
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(version, 43, "the upgrade lands on the current format");
        let fenced: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' \
                 AND name='verification_results' \
                 AND sql LIKE '%REFERENCES artifact_handoffs%')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(
            !fenced,
            "the rebuilt results table drops the handoffs fence"
        );
        let has_pin: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('adopted_artifacts') \
                 WHERE name='verification_placement')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(has_pin, "the v28 migration adds the adopted placement pin");
    }
    // The v27 rows carry over to the rebuilt tables.
    let results = store
        .transact(|tx| tx.verification_results("artifact-v27"))
        .unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].id, "vr-v27");
    let runs = store
        .transact(|tx| tx.verification_runs_for_artifact("artifact-v27"))
        .unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].verification_id, "ver-v27");
    // An adopted-id result naming a live Work is admitted — the whole
    // point of dropping the FK (#664).
    let artifact_id = format!("adopted/{}/{}", work_id.0, "f".repeat(40));
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id: "vr-adopted".into(),
                    artifact_id: artifact_id.clone(),
                    requirement: "verification_argv[0]".into(),
                    argv: vec!["true".into()],
                    produced: "f".repeat(40),
                    environment_digest: "env-1".into(),
                    result: VerificationOutcome::Pass,
                    output: "ok".into(),
                    recorded_seq: 0,
                },
            })
        })
        .unwrap();
    assert_eq!(
        store
            .transact(|tx| tx.verification_results(&artifact_id))
            .unwrap()
            .len(),
        1,
        "the adopted artifact id is a valid verification subject"
    );
    // Re-opening after the upgrade is a no-op, not a second migration.
    let _ = SqliteStore::open(&db, 1).unwrap();
    let _ = std::fs::remove_dir_all(&root);
}

/// Regression (#710): a store stamped at v28 predates the pause
/// accounting — opening it adds `executions.paused_seconds_total`
/// inside the idempotent upgrade transaction, defaulting every
/// existing row to zero (the conservative side: the bound then
/// measures the full wall clock for executions that predate the
/// field).
#[test]
fn a_v28_store_gains_the_paused_seconds_total_column() {
    let root = temp_root("upgrade-v28-paused");
    let db = root.join("store.db");
    {
        let _store = SqliteStore::open(&db, 1).unwrap();
    }
    // Reshape into a faithful v28 file: the pause column is absent.
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "ALTER TABLE executions DROP COLUMN paused_seconds_total; \
             PRAGMA user_version=28;",
        )
        .unwrap();
    }
    {
        let _store = SqliteStore::open(&db, 1).expect("a v28 store upgrades in place");
    }
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(version, 43, "the upgrade lands on the current format");
        let has_column: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('executions') \
                 WHERE name='paused_seconds_total')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(has_column, "the v30 migration adds the pause column");
    }
    // Re-opening after the upgrade is a no-op, not a second migration.
    let _ = SqliteStore::open(&db, 1).unwrap();
    let _ = std::fs::remove_dir_all(&root);
}

/// Regression (#379, #506): a v16 store lacks both the v17
/// `invocation_requests.placement_binding` and the v19
/// `artifact_handoffs.verification_placement` columns; opening it adds
/// both inside the idempotent upgrade transaction, request rows survive
/// and read back as pre-placement rows (`placement: None` — their
/// executor is the coordinator host's local one), and handoff rows read
/// back with no pin.
#[test]
fn a_v16_store_gains_the_placement_binding_column() {
    let root = temp_root("upgrade-v16");
    let db = root.join("store.db");
    let request_id = {
        let store = SqliteStore::open(&db, 1).unwrap();
        let request = submit("k-upgrade-v16");
        let (work_id, execution_id) =
            accepted_with_execution(&handle_command(&store, &config(), &request, NOW).unwrap());
        store
            .transact(|tx| {
                tx.apply(&Effect::InsertRequest {
                    request: InvocationRequest {
                        resume_note: None,
                        request_id: format!("{}:inv:0", execution_id.0),
                        work_id: work_id.clone(),
                        execution_id: execution_id.clone(),
                        role: InvocationRole::Coding,
                        spec_revision: 1,
                        payload: serde_json::json!({}),
                        adapter_binding: None,
                        placement: None,
                    },
                })?;
                Ok(())
            })
            .unwrap();
        format!("{}:inv:0", execution_id.0)
    };
    // Reshape into a faithful v16 file: both later columns absent, stamp 16.
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "ALTER TABLE invocation_requests DROP COLUMN placement_binding; \
             ALTER TABLE artifact_handoffs DROP COLUMN verification_placement; \
             PRAGMA user_version=16;",
        )
        .unwrap();
        let has_placement_binding: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('invocation_requests') \
                 WHERE name='placement_binding')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let has_verification_placement: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('artifact_handoffs') \
                 WHERE name='verification_placement')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(
            !has_placement_binding && !has_verification_placement,
            "the reshaped file is a real v16 table"
        );
    }
    let store = SqliteStore::open(&db, 1).expect("a v16 store upgrades in place");
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        let has: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('invocation_requests') \
                 WHERE name='placement_binding')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(has, "the v16->v17 migration adds placement_binding");
        let has_handoff_pin: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('artifact_handoffs') \
                 WHERE name='verification_placement')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(
            has_handoff_pin,
            "the v16->v19 path also adds handoff verification_placement"
        );
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(version, 43, "the upgrade lands on the current format");
    }
    // The pre-placement request row reads back unbound — its executor
    // is the coordinator host's local one, never a retarget.
    let request = store
        .transact(|tx| tx.request(&request_id))
        .unwrap()
        .expect("the v16 request row survives the upgrade");
    assert!(request.placement.is_none());
    drop(store);
    // Re-opening after the upgrade is a no-op, not a second migration.
    let _ = SqliteStore::open(&db, 1).unwrap();
    let _ = std::fs::remove_dir_all(&root);
}

/// Regression (#506): a v17 store's `artifact_handoffs` lacks the
/// v19 `verification_placement` column; opening it adds the column
/// inside the idempotent upgrade transaction. A pre-pin handoff row
/// reads back with no placement, ready for the first verification
/// pass to bind it.
#[test]
fn a_v17_store_gains_the_handoff_verification_placement_column() {
    let root = temp_root("upgrade-v17-handoff");
    let db = root.join("store.db");
    {
        let store = SqliteStore::open(&db, 1).unwrap();
        drop(store);
    }
    // Reshape into a faithful v17 file: the column absent, stamp 17.
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "ALTER TABLE artifact_handoffs DROP COLUMN verification_placement; \
             PRAGMA user_version=17;",
        )
        .unwrap();
        let has: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('artifact_handoffs') \
                 WHERE name='verification_placement')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(!has, "the reshaped file is a real v17 table");
    }
    let _store = SqliteStore::open(&db, 1).expect("a v17 store upgrades in place");
    let conn = rusqlite::Connection::open(&db).unwrap();
    let has: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('artifact_handoffs') \
             WHERE name='verification_placement')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(has, "the v17->v19 migration adds verification_placement");
    let version: i64 = conn
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(version, 43, "the upgrade lands on the current format");
    drop(conn);
    let _ = std::fs::remove_dir_all(&root);
}

/// #831: a v41 store lacks the `work_usage.human_wait_open_since_unix_seconds`
/// marker column; opening it adds the column and — forward-looking only —
/// anchors the marker at the upgrade instant for every Work that is
/// already mid-wait (no nonterminal Execution, no open arm able to mint
/// one). A dead Work still holding an open arm keeps waiting on the
/// machinery, not the operator: no marker. A live Work is untouched.
#[test]
fn a_v41_store_anchors_the_wait_marker_on_already_dead_works() {
    let root = temp_root("upgrade-v41-wait-marker");
    let db = root.join("store.db");
    let (dead_work, armed_dead_work, live_work) = {
        let store = SqliteStore::open(&db, 3).unwrap();
        // Two dead Works — only the executions differ at upgrade time;
        // the second keeps an open arm bound through its change.
        let (dead_work, e_dead) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("u-dead"), NOW).unwrap(),
        );
        accepted(
            &handle_command(
                &store,
                &config(),
                &req(
                    "u-dead-cancel",
                    CommandBody::Cancel {
                        work_id: dead_work.clone(),
                        expected_work_version: 1,
                        execution_id: None,
                    },
                ),
                NOW,
            )
            .unwrap(),
        );
        assert_eq!(
            read_execution(&store, &e_dead).state,
            ExecutionState::Cancelled
        );
        let (armed_dead_work, e_armed) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("u-armed"), NOW).unwrap(),
        );
        accepted(
            &handle_command(
                &store,
                &config(),
                &req(
                    "u-armed-cancel",
                    CommandBody::Cancel {
                        work_id: armed_dead_work.clone(),
                        expected_work_version: 1,
                        execution_id: None,
                    },
                ),
                NOW,
            )
            .unwrap(),
        );
        assert_eq!(
            read_execution(&store, &e_armed).state,
            ExecutionState::Cancelled
        );
        let (live_work, _e_live) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("u-live"), NOW).unwrap(),
        );
        drop(store);
        (dead_work, armed_dead_work, live_work)
    };
    // Reshape into a faithful v41 file: the marker column absent, the
    // open arm bound to the second dead Work's change.
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "ALTER TABLE work_usage DROP COLUMN human_wait_open_since_unix_seconds; \
             ALTER TABLE work_usage DROP COLUMN human_wait_seconds_at_first_dispatch; \
             PRAGMA user_version=41;",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"host\":\"test-host\",\"repository\":\"armed-repo\"}', \
                     'cr-armed', ?1, 'lane', 1)",
            [&armed_dead_work.0],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO review_arms \
             (arm_id, repository, change_request, event_head, source, state, \
              last_head_update_unix_seconds, recorded_seq) \
             VALUES ('arm-migrated', \
                     '{\"host\":\"test-host\",\"repository\":\"armed-repo\"}', \
                     'cr-armed', \
                     '{\"repository\":{\"host\":\"test-host\",\"repository\":\"armed-repo\"},\"object\":\"h-1\"}', \
                     'reconciler', 'pending', 1, 1)",
            [],
        )
        .unwrap();
    }
    // Reopen: the column lands and the backfill anchors only the Work
    // that has nothing left able to act.
    {
        let store = SqliteStore::open(&db, 3).expect("a v41 store upgrades in place");
        let usage = store
            .transact(|tx| tx.work_usage(&dead_work))
            .unwrap()
            .expect("usage row exists");
        assert!(
            usage.human_wait_open_since_unix_seconds.is_some(),
            "the already-dead Work's marker anchors at the upgrade instant"
        );
        let armed_usage = store
            .transact(|tx| tx.work_usage(&armed_dead_work))
            .unwrap()
            .expect("usage row exists");
        assert_eq!(
            armed_usage.human_wait_open_since_unix_seconds, None,
            "an open arm can still mint — the wait stays the machinery's"
        );
        let live_usage = store
            .transact(|tx| tx.work_usage(&live_work))
            .unwrap()
            .expect("usage row exists");
        assert_eq!(
            live_usage.human_wait_open_since_unix_seconds, None,
            "a live Work is untouched"
        );
        drop(store);
    }
    let conn = rusqlite::Connection::open(&db).unwrap();
    let version: i64 = conn
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(version, 43, "the upgrade lands on the current format");
    drop(conn);
    let _ = std::fs::remove_dir_all(&root);
}

/// #831 follow-up: the v42 backfill evaluates the runtime's own
/// `execution_less_wait_opens` — a `change_bindings` row shadowed by
/// the change's live write (a re-bind under another spelling, or a
/// superseding row) is stale linkage and cannot hold the marker shut.
/// The live row still holds its Work off.
#[test]
fn an_upgrade_backfill_ignores_stale_binding_linkage() {
    let root = temp_root("upgrade-v41-stale-linkage");
    let db = root.join("store.db");
    let (stale_bound, live_bound, plain_dead, orphan_record) = {
        let store = SqliteStore::open(&db, 3).unwrap();
        let (stale_bound, e_s) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("u-stale-bound"), NOW).unwrap(),
        );
        accepted(
            &handle_command(
                &store,
                &config(),
                &req(
                    "u-stale-bound-cancel",
                    CommandBody::Cancel {
                        work_id: stale_bound.clone(),
                        expected_work_version: 1,
                        execution_id: None,
                    },
                ),
                NOW,
            )
            .unwrap(),
        );
        assert_eq!(
            read_execution(&store, &e_s).state,
            ExecutionState::Cancelled
        );
        let (live_bound, e_l) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("u-live-bound"), NOW).unwrap(),
        );
        accepted(
            &handle_command(
                &store,
                &config(),
                &req(
                    "u-live-bound-cancel",
                    CommandBody::Cancel {
                        work_id: live_bound.clone(),
                        expected_work_version: 1,
                        execution_id: None,
                    },
                ),
                NOW,
            )
            .unwrap(),
        );
        assert_eq!(
            read_execution(&store, &e_l).state,
            ExecutionState::Cancelled
        );
        let (plain_dead, e_p) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("u-plain-dead"), NOW).unwrap(),
        );
        accepted(
            &handle_command(
                &store,
                &config(),
                &req(
                    "u-plain-dead-cancel",
                    CommandBody::Cancel {
                        work_id: plain_dead.clone(),
                        expected_work_version: 1,
                        execution_id: None,
                    },
                ),
                NOW,
            )
            .unwrap(),
        );
        assert_eq!(
            read_execution(&store, &e_p).state,
            ExecutionState::Cancelled
        );
        let (orphan_record, e_o) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("u-orphan-record"), NOW).unwrap(),
        );
        accepted(
            &handle_command(
                &store,
                &config(),
                &req(
                    "u-orphan-record-cancel",
                    CommandBody::Cancel {
                        work_id: orphan_record.clone(),
                        expected_work_version: 1,
                        execution_id: None,
                    },
                ),
                NOW,
            )
            .unwrap(),
        );
        assert_eq!(
            read_execution(&store, &e_o).state,
            ExecutionState::Cancelled
        );
        // The adoption record persisted without any change_bindings
        // row — the Work's only linkage to `cr-orphan`.
        let orphan_repo = RepositoryRef::new(
            HostInstanceId::trusted("test-host"),
            RepositoryId::trusted("orphan-repo"),
        );
        store
            .transact(|tx| {
                let mut w = tx.work(&orphan_record)?.expect("work exists");
                let expected = w.version;
                w.change_binding = Some(Box::new(ChangeBinding {
                    change: ChangeRequestRef {
                        repository: orphan_repo.clone(),
                        change_request: ChangeRequestId::trusted("cr-orphan"),
                        display_number: None,
                    },
                    source_branch: "pr-branch".into(),
                    target_branch: "main".into(),
                    head: CommitRevision::new(orphan_repo.clone(), "h-1").unwrap(),
                    base: CommitRevision::new(orphan_repo, "h-0").unwrap(),
                    adopted_by: Actor {
                        kind: ActorKind::Human,
                        external_id: "operator".into(),
                    },
                    adopted_seq: 1,
                }));
                tx.apply(&Effect::UpdateWork { work: w, expected })
            })
            .unwrap();
        drop(store);
        (stale_bound, live_bound, plain_dead, orphan_record)
    };
    // Reshape into a faithful v41 file, then stage the stale linkage:
    // an older raw-spelling row still names the first dead Work while
    // the change's live row (canonical spelling, newer seq) names the
    // second — plus an open arm on the change.
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "ALTER TABLE work_usage DROP COLUMN human_wait_open_since_unix_seconds; \
             ALTER TABLE work_usage DROP COLUMN human_wait_seconds_at_first_dispatch; \
             PRAGMA user_version=41;",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"host\":\"https://test-host\",\"repository\":\"armed-repo\"}', \
                     'cr-stale', ?1, 'lane', 3)",
            [&stale_bound.0],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"host\":\"test-host\",\"repository\":\"armed-repo\"}', \
                     'cr-stale', ?1, 'lane', 7)",
            [&live_bound.0],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO review_arms \
             (arm_id, repository, change_request, event_head, source, state, \
              last_head_update_unix_seconds, recorded_seq) \
             VALUES ('arm-stale-link', \
                     '{\"host\":\"test-host\",\"repository\":\"armed-repo\"}', \
                     'cr-stale', \
                     '{\"repository\":{\"host\":\"test-host\",\"repository\":\"armed-repo\"},\"object\":\"abc1\"}', \
                     'reconciler', 'pending', 1, 9)",
            [],
        )
        .unwrap();
        // The orphan adoption record above names a change with no
        // change_bindings row at all — the open arm on that change
        // still holds the wait off (no live row can stale the record).
        conn.execute(
            "INSERT INTO review_arms \
             (arm_id, repository, change_request, event_head, source, state, \
              last_head_update_unix_seconds, recorded_seq) \
             VALUES ('arm-orphan', \
                     '{\"host\":\"test-host\",\"repository\":\"orphan-repo\"}', \
                     'cr-orphan', \
                     '{\"repository\":{\"host\":\"test-host\",\"repository\":\"orphan-repo\"},\"object\":\"abc2\"}', \
                     'reconciler', 'pending', 1, 10)",
            [],
        )
        .unwrap();
    }
    {
        let store = SqliteStore::open(&db, 3).expect("a v41 store upgrades in place");
        let stale_usage = store
            .transact(|tx| tx.work_usage(&stale_bound))
            .unwrap()
            .expect("usage row exists");
        assert!(
            stale_usage.human_wait_open_since_unix_seconds.is_some(),
            "a stale binding row holds nothing — the marker opens at the upgrade instant"
        );
        let live_usage = store
            .transact(|tx| tx.work_usage(&live_bound))
            .unwrap()
            .expect("usage row exists");
        assert_eq!(
            live_usage.human_wait_open_since_unix_seconds, None,
            "the live binding's open arm still holds its Work off"
        );
        let plain_usage = store
            .transact(|tx| tx.work_usage(&plain_dead))
            .unwrap()
            .expect("usage row exists");
        assert!(
            plain_usage.human_wait_open_since_unix_seconds.is_some(),
            "an unlinked dead Work's marker still anchors"
        );
        let orphan_usage = store
            .transact(|tx| tx.work_usage(&orphan_record))
            .unwrap()
            .expect("usage row exists");
        assert_eq!(
            orphan_usage.human_wait_open_since_unix_seconds, None,
            "an orphan adoption record with no binding row is live linkage — the arm holds off"
        );
        drop(store);
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// #831: when the backfill's predicate cannot even read a Work's
/// linkage — here an arm whose repository is canonically reachable but
/// whose `event_head` fails to decode — the Work keeps its marker off
/// (the conservative direction for the spend bound) and the upgrade
/// still completes for every other Work.
#[test]
fn an_upgrade_backfill_holds_off_works_whose_linkage_fails_to_decode() {
    let root = temp_root("upgrade-v41-decode-hold");
    let db = root.join("store.db");
    let (corrupt_bound, plain_dead) = {
        let store = SqliteStore::open(&db, 3).unwrap();
        let (corrupt_bound, e_c) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("u-corrupt-bound"), NOW).unwrap(),
        );
        accepted(
            &handle_command(
                &store,
                &config(),
                &req(
                    "u-corrupt-bound-cancel",
                    CommandBody::Cancel {
                        work_id: corrupt_bound.clone(),
                        expected_work_version: 1,
                        execution_id: None,
                    },
                ),
                NOW,
            )
            .unwrap(),
        );
        assert_eq!(
            read_execution(&store, &e_c).state,
            ExecutionState::Cancelled
        );
        let (plain_dead, e_p) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("u-plain-dead"), NOW).unwrap(),
        );
        accepted(
            &handle_command(
                &store,
                &config(),
                &req(
                    "u-plain-dead-cancel",
                    CommandBody::Cancel {
                        work_id: plain_dead.clone(),
                        expected_work_version: 1,
                        execution_id: None,
                    },
                ),
                NOW,
            )
            .unwrap(),
        );
        assert_eq!(
            read_execution(&store, &e_p).state,
            ExecutionState::Cancelled
        );
        drop(store);
        (corrupt_bound, plain_dead)
    };
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "ALTER TABLE work_usage DROP COLUMN human_wait_open_since_unix_seconds; \
             ALTER TABLE work_usage DROP COLUMN human_wait_seconds_at_first_dispatch; \
             PRAGMA user_version=41;",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"host\":\"test-host\",\"repository\":\"corrupt-repo\"}', \
                     'cr-corrupt', ?1, 'lane', 3)",
            [&corrupt_bound.0],
        )
        .unwrap();
        // The repository is canonically reachable — the exact-key
        // `open_arm` read picks this row — but `event_head` fails to
        // decode, so the strict `arm_from_row` errors inside the
        // predicate.
        conn.execute(
            "INSERT INTO review_arms \
             (arm_id, repository, change_request, event_head, source, state, \
              last_head_update_unix_seconds, recorded_seq) \
             VALUES ('arm-corrupt-head', \
                     '{\"host\":\"test-host\",\"repository\":\"corrupt-repo\"}', \
                     'cr-corrupt', 'not-json', 'reconciler', 'pending', 1, 4)",
            [],
        )
        .unwrap();
    }
    {
        let store = SqliteStore::open(&db, 3).expect("a v41 store upgrades in place");
        let corrupt_usage = store
            .transact(|tx| tx.work_usage(&corrupt_bound))
            .unwrap()
            .expect("usage row exists");
        assert_eq!(
            corrupt_usage.human_wait_open_since_unix_seconds, None,
            "a Work whose linkage the predicate cannot read keeps the marker off"
        );
        let plain_usage = store
            .transact(|tx| tx.work_usage(&plain_dead))
            .unwrap()
            .expect("usage row exists");
        assert!(
            plain_usage.human_wait_open_since_unix_seconds.is_some(),
            "the per-work error does not block the upgrade for other Works"
        );
        drop(store);
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// #831: a v41 row already dispatched before the baseline column
/// existed may already carry a pre-dispatch pause span (#710) in
/// `human_wait_seconds_total`. The upgrade leaves
/// `human_wait_seconds_at_first_dispatch` NULL (read as 0) — the
/// pre-dispatch share cannot be reconstructed, and #831 forbids a
/// retroactive usage correction — so the pre-#831 derivation
/// (`elapsed - human_wait_seconds_total`) is preserved.
#[test]
fn a_v41_store_keeps_the_legacy_first_dispatch_baseline() {
    let root = temp_root("upgrade-v41-legacy-baseline");
    let db = root.join("store.db");
    let (work_id, e1, limit) = {
        let store = SqliteStore::open(&db, 3).unwrap();
        let (work_id, e1) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("u-legacy-base"), NOW).unwrap(),
        );
        let limit = store
            .transact(|tx| tx.work(&work_id))
            .unwrap()
            .expect("work exists")
            .policy
            .automatic_time_limit_seconds;
        // A dispatched Work with 500s of pre-dispatch pause waiting
        // already folded into the total, as #710 recorded it before the
        // baseline field existed.
        store
            .transact(|tx| {
                let mut usage = tx.work_usage(&work_id)?.expect("usage row exists");
                usage.first_dispatch_unix_seconds = Some(NOW - (limit as i64 + 1000));
                usage.human_wait_seconds_total = 500;
                usage.human_wait_seconds_at_first_dispatch = Some(500);
                tx.apply(&Effect::UpdateWorkUsage { usage })
            })
            .unwrap();
        drop(store);
        (work_id, e1, limit)
    };
    // Reshape into a faithful v41 file: the baseline and marker columns
    // absent. The queued Execution keeps the upgrade backfill from
    // anchoring the execution-less wait marker.
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "ALTER TABLE work_usage DROP COLUMN human_wait_open_since_unix_seconds; \
             ALTER TABLE work_usage DROP COLUMN human_wait_seconds_at_first_dispatch; \
             PRAGMA user_version=41;",
        )
        .unwrap();
    }
    let store = SqliteStore::open(&db, 3).expect("a v41 store upgrades in place");
    let usage = store
        .transact(|tx| tx.work_usage(&work_id))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_seconds_at_first_dispatch, None,
        "the legacy row keeps a NULL baseline rather than an invented one"
    );
    assert_eq!(
        usage.human_wait_seconds_total, 500,
        "the recorded pre-dispatch wait is preserved verbatim"
    );
    // The preserved legacy derivation still subtracts the whole
    // recorded total from elapsed: at elapsed = limit + 1000 the
    // refusal names limit + 500 used, not limit + 1000 (a retroactive
    // baseline of 500 would have charged the full elapsed figure).
    force_state(&store, &e1, ExecutionState::Failed);
    let d = handle_command(
        &store,
        &config(),
        &retry_cmd(
            "u-legacy-base-retry",
            &work_id,
            work_version(&store, &work_id),
            &e1,
        ),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::Ineligible);
    let evidence = rejection_evidence(&d).join(" ");
    let used = limit + 500;
    assert!(
        evidence.contains(&format!("{used} s used of {limit} s limit")),
        "the legacy derivation is preserved: {evidence}"
    );
    drop(store);
    let _ = std::fs::remove_dir_all(&root);
}

/// #831 follow-up: a store stamped before v23 genuinely lacks
/// `works.change_binding` — the v42 backfill reads that column for the
/// adoption-record arm path, so it must run only after the v23 ALTER
/// has landed. A faithful pre-v23 file (the column dropped, the stamp
/// re-set) upgrades in place without error.
#[test]
fn a_pre_v23_store_without_the_adoption_column_still_upgrades() {
    let root = temp_root("upgrade-v22-wait-marker");
    let db = root.join("store.db");
    {
        let store = SqliteStore::open(&db, 3).unwrap();
        let d = handle_command(&store, &config(), &submit("u-old"), NOW).unwrap();
        assert!(matches!(d, CommandDecision::Accepted { .. }));
        drop(store);
    }
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "ALTER TABLE works DROP COLUMN change_binding; \
             ALTER TABLE work_usage DROP COLUMN human_wait_open_since_unix_seconds; \
             ALTER TABLE work_usage DROP COLUMN human_wait_seconds_at_first_dispatch; \
             PRAGMA user_version=22;",
        )
        .unwrap();
    }
    {
        let store = SqliteStore::open(&db, 3).expect("a pre-v23 store upgrades in place");
        drop(store);
    }
    let conn = rusqlite::Connection::open(&db).unwrap();
    let version: i64 = conn
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(version, 43, "the upgrade lands on the current format");
    drop(conn);
    let _ = std::fs::remove_dir_all(&root);
}

/// #831 follow-up: on stores upgrading from pre-v25/pre-v33 formats the
/// `review_arms` and `change_bindings` rows ride the *_v21/*_v32 staging
/// tables and land only in the copy-backs near the end of the upgrade
/// transaction. The v42 backfill must run after them — before, its
/// open-arm predicates see empty tables and anchor the marker on a dead
/// Work whose open arm can still mint.
#[test]
fn a_staged_arm_and_binding_still_hold_the_marker_off() {
    let root = temp_root("upgrade-staged-arm-marker");
    let db = root.join("store.db");
    let (dead_work, armed_dead_work) = {
        let store = SqliteStore::open(&db, 3).unwrap();
        let (dead_work, e_dead) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("u-plain-dead"), NOW).unwrap(),
        );
        accepted(
            &handle_command(
                &store,
                &config(),
                &req(
                    "u-plain-dead-cancel",
                    CommandBody::Cancel {
                        work_id: dead_work.clone(),
                        expected_work_version: 1,
                        execution_id: None,
                    },
                ),
                NOW,
            )
            .unwrap(),
        );
        assert_eq!(
            read_execution(&store, &e_dead).state,
            ExecutionState::Cancelled
        );
        let (armed_dead_work, e_armed) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("u-staged-armed"), NOW).unwrap(),
        );
        accepted(
            &handle_command(
                &store,
                &config(),
                &req(
                    "u-staged-armed-cancel",
                    CommandBody::Cancel {
                        work_id: armed_dead_work.clone(),
                        expected_work_version: 1,
                        execution_id: None,
                    },
                ),
                NOW,
            )
            .unwrap(),
        );
        assert_eq!(
            read_execution(&store, &e_armed).state,
            ExecutionState::Cancelled
        );
        drop(store);
        (dead_work, armed_dead_work)
    };
    // Reshape: the binding rides the pre-v33 staging table and the open
    // arm the v21 legacy shape — both copied back inside the upgrade,
    // after the backfill's old position would have read them as absent.
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"host\":\"test-host\",\"repository\":\"staged-repo\"}', \
                     'cr-staged', ?1, 'lane', 1)",
            [&armed_dead_work.0],
        )
        .unwrap();
        conn.execute_batch(
            "ALTER TABLE change_bindings RENAME TO change_bindings_tmp; \
             CREATE TABLE change_bindings ( \
                 repository TEXT NOT NULL, \
                 change_request TEXT NOT NULL, \
                 work_id TEXT NOT NULL REFERENCES works(id), \
                 target_branch TEXT, \
                 base TEXT, \
                 target_revision TEXT, \
                 provenance TEXT NOT NULL CHECK (provenance IN ('lane','adopted')), \
                 recorded_seq INTEGER NOT NULL, \
                 PRIMARY KEY (repository, change_request)); \
             INSERT INTO change_bindings \
                 SELECT repository, change_request, work_id, target_branch, \
                        base, target_revision, provenance, recorded_seq \
                 FROM change_bindings_tmp; \
             DROP TABLE change_bindings_tmp; \
             CREATE TABLE review_arms_v21 ( \
                 arm_id TEXT, host TEXT, repository TEXT, change_request TEXT, \
                 event_head TEXT, resolved_head TEXT, source TEXT, author TEXT, \
                 delivery TEXT, state TEXT, hold_reason TEXT, state_reason TEXT, \
                 revisit_count INTEGER, revisit_due_unix_seconds INTEGER, \
                 emitted_at INTEGER, last_event_unix_seconds INTEGER, \
                 recorded_seq INTEGER, armed_seq INTEGER); \
             INSERT INTO review_arms_v21 \
             (arm_id, host, repository, change_request, event_head, \
              resolved_head, source, state, revisit_count, emitted_at, \
              last_event_unix_seconds, recorded_seq) \
             VALUES ('arm-staged', 'test-host', 'staged-repo', 'cr-staged', \
                     'h-1', 'h-1', 'reconciler', 'pending', 0, 1, 1, 1); \
             ALTER TABLE work_usage DROP COLUMN human_wait_open_since_unix_seconds; \
             ALTER TABLE work_usage DROP COLUMN human_wait_seconds_at_first_dispatch; \
             PRAGMA user_version=41;",
        )
        .unwrap();
    }
    {
        let store = SqliteStore::open(&db, 3)
            .expect("a store with staged arm/binding rows upgrades in place");
        let usage = store
            .transact(|tx| tx.work_usage(&dead_work))
            .unwrap()
            .expect("usage row exists");
        assert!(
            usage.human_wait_open_since_unix_seconds.is_some(),
            "the unlinked dead Work's marker anchors at the upgrade instant"
        );
        let armed_usage = store
            .transact(|tx| tx.work_usage(&armed_dead_work))
            .unwrap()
            .expect("usage row exists");
        assert_eq!(
            armed_usage.human_wait_open_since_unix_seconds, None,
            "the copied-back arm still holds the machinery's continuation"
        );
        drop(store);
    }
    let conn = rusqlite::Connection::open(&db).unwrap();
    let version: i64 = conn
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(version, 43, "the upgrade lands on the current format");
    drop(conn);
    let _ = std::fs::remove_dir_all(&root);
}

/// #831 follow-up: the backfill's change_bindings↔review_arms JOIN
/// compares repository ids, not the whole RepositoryRef JSON text — a
/// pre-unification change_bindings row carrying the raw endpoint
/// spelling (`api.github.com`) still matches an open arm stored with
/// the canonical `github.com` spelling, so the dead Work's marker stays
/// un-anchored.
#[test]
fn a_raw_spelling_binding_and_arm_still_hold_the_marker_off() {
    let root = temp_root("upgrade-raw-binding-arm-join");
    let db = root.join("store.db");
    let dead_work = {
        let store = SqliteStore::open(&db, 3).unwrap();
        let (dead_work, e_dead) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("u-raw-join"), NOW).unwrap(),
        );
        accepted(
            &handle_command(
                &store,
                &config(),
                &req(
                    "u-raw-join-cancel",
                    CommandBody::Cancel {
                        work_id: dead_work.clone(),
                        expected_work_version: 1,
                        execution_id: None,
                    },
                ),
                NOW,
            )
            .unwrap(),
        );
        assert_eq!(
            read_execution(&store, &e_dead).state,
            ExecutionState::Cancelled
        );
        drop(store);
        dead_work
    };
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "ALTER TABLE work_usage DROP COLUMN human_wait_open_since_unix_seconds; \
             ALTER TABLE work_usage DROP COLUMN human_wait_seconds_at_first_dispatch; \
             PRAGMA user_version=41;",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"host\":\"api.github.com\",\"repository\":\"raw-repo\"}', \
                     'cr-raw-join', ?1, 'lane', 1)",
            [&dead_work.0],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO review_arms \
             (arm_id, repository, change_request, event_head, source, state, \
              last_head_update_unix_seconds, recorded_seq) \
             VALUES ('arm-raw-join', \
                     '{\"host\":\"github.com\",\"repository\":\"raw-repo\"}', \
                     'cr-raw-join', \
                     '{\"repository\":{\"host\":\"github.com\",\"repository\":\"raw-repo\"},\"object\":\"h-1\"}', \
                     'reconciler', 'pending', 1, 1)",
            [],
        )
        .unwrap();
    }
    let store = SqliteStore::open(&db, 3).expect("a v41 store upgrades in place");
    let usage = store
        .transact(|tx| tx.work_usage(&dead_work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds, None,
        "the raw-spelling binding joins the canonical open arm — the marker stays off"
    );
    drop(store);
    let conn = rusqlite::Connection::open(&db).unwrap();
    let version: i64 = conn
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(version, 43, "the upgrade lands on the current format");
    drop(conn);
    let _ = std::fs::remove_dir_all(&root);
}

/// #831 follow-up: `repository` columns are TEXT without a JSON CHECK;
/// the repo-id JOIN and runtime fallbacks must not turn a malformed
/// legacy repository row into a v42 upgrade failure or a lookup error —
/// the guarded json_extract skips it.
#[test]
fn a_v41_store_tolerates_malformed_repository_json() {
    let root = temp_root("upgrade-malformed-repository-json");
    let db = root.join("store.db");
    let dead_work = {
        let store = SqliteStore::open(&db, 3).unwrap();
        let (dead_work, e_dead) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("u-malformed"), NOW).unwrap(),
        );
        accepted(
            &handle_command(
                &store,
                &config(),
                &req(
                    "u-malformed-cancel",
                    CommandBody::Cancel {
                        work_id: dead_work.clone(),
                        expected_work_version: 1,
                        execution_id: None,
                    },
                ),
                NOW,
            )
            .unwrap(),
        );
        assert_eq!(
            read_execution(&store, &e_dead).state,
            ExecutionState::Cancelled
        );
        drop(store);
        dead_work
    };
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "ALTER TABLE work_usage DROP COLUMN human_wait_open_since_unix_seconds; \
             ALTER TABLE work_usage DROP COLUMN human_wait_seconds_at_first_dispatch; \
             PRAGMA user_version=41;",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"host\":\"github.com\",\"repository\":\"malformed-repo\"}', \
                     'cr-malformed', ?1, 'lane', 1)",
            [&dead_work.0],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO review_arms \
             (arm_id, repository, change_request, event_head, source, state, \
              last_head_update_unix_seconds, recorded_seq) \
             VALUES ('arm-malformed', 'not-json', 'cr-malformed', \
                     '{\"repository\":{\"host\":\"github.com\",\"repository\":\"malformed-repo\"},\"object\":\"h-1\"}', \
                     'reconciler', 'pending', 1, 1)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('not-json', 'cr-malformed-binding', ?1, 'lane', 2)",
            [&dead_work.0],
        )
        .unwrap();
        conn.execute(
            "UPDATE works SET change_binding='not-json' WHERE id=?1",
            [&dead_work.0],
        )
        .unwrap();
    }
    let store =
        SqliteStore::open(&db, 3).expect("malformed repository JSON does not block upgrade");
    let usage = store
        .transact(|tx| tx.work_usage(&dead_work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds, None,
        "the malformed adoption record fails the work read — the backfill \
         holds the marker off, matching runtime settle which errors on the row"
    );
    assert!(
        store.transact(|tx| tx.work(&dead_work)).is_err(),
        "a malformed adoption record fails the strict work read — attribution \
         corruption surfaces rather than silently dropping the Work from \
         one-owner checks"
    );
    let repo = RepositoryRef::new(
        HostInstanceId::trusted("github.com"),
        RepositoryId::trusted("malformed-repo"),
    );
    let arm = store
        .transact(|tx| tx.open_arm(&repo, "cr-malformed"))
        .unwrap();
    assert!(
        arm.is_none(),
        "the malformed arm row is skipped by the open_arm fallback"
    );
    let binding = store
        .transact(|tx| tx.change_binding(&repo, "cr-malformed-binding"))
        .unwrap();
    assert!(
        binding.is_none(),
        "the malformed binding row is skipped by the change_binding fallback"
    );
    let bound = store
        .transact(|tx| tx.works_bound_to_change(&repo, "cr-malformed"))
        .unwrap();
    assert!(
        bound.is_empty(),
        "the malformed works.change_binding row is skipped by works_bound_to_change"
    );
    let bindings = store
        .transact(|tx| tx.change_bindings_for_work(&dead_work))
        .unwrap();
    assert_eq!(
        bindings.len(),
        1,
        "the malformed change_bindings row is skipped by change_bindings_for_work"
    );
    assert_eq!(bindings[0].change_request, "cr-malformed");
    let latest = store
        .transact(|tx| tx.change_binding_for_work(&dead_work))
        .unwrap()
        .expect("the valid binding row decodes");
    assert_eq!(
        latest.change_request, "cr-malformed",
        "the malformed newer row is skipped by change_binding_for_work"
    );
    drop(store);
    let conn = rusqlite::Connection::open(&db).unwrap();
    let version: i64 = conn
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(version, 43, "the upgrade lands on the current format");
    drop(conn);
    let _ = std::fs::remove_dir_all(&root);
}

/// #831 follow-up: a malformed bound review_arms row must not make
/// `arms_for_work` fail during a terminal settle — the wait predicate
/// skips it and still opens the execution-less marker.
#[test]
fn a_settle_skips_malformed_bound_arm_rows() {
    let root = temp_root("settle-malformed-bound-arm");
    let db = root.join("store.db");
    let work = {
        let store = SqliteStore::open(&db, 3).unwrap();
        let (work, _e1) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("u-bad-bound-arm"), NOW).unwrap(),
        );
        drop(store);
        work
    };
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute(
            "INSERT INTO review_arms \
             (arm_id, repository, change_request, event_head, source, state, \
              bound_work_id, last_head_update_unix_seconds, recorded_seq) \
             VALUES ('arm-bad-bound', '{\"repository\":\"local-repo\"}', \
                     'cr-bad-bound', \
                     '{\"repository\":{\"host\":\"github.com\",\"repository\":\"local-repo\"},\"object\":\"h-1\"}', \
                     'reconciler', 'pending', ?1, 1, 1)",
            [&work.0],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO review_arms \
             (arm_id, repository, change_request, event_head, source, state, \
              last_head_update_unix_seconds, recorded_seq) \
             VALUES ('arm-bad-exact', \
                     '{\"host\":\"github.com\",\"repository\":\"local-repo\"}', \
                     'cr-bad-exact', 'not-json', 'reconciler', 'pending', 1, 2)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO review_arms \
             (arm_id, repository, change_request, event_head, source, state, \
              last_head_update_unix_seconds, recorded_seq) \
             VALUES ('arm-bad-dropped', '{\"repository\":\"local-repo\"}', \
                     'cr-bad-dropped', \
                     '{\"repository\":{\"host\":\"github.com\",\"repository\":\"local-repo\"},\"object\":\"h-1\"}', \
                     'reconciler', 'dropped', 1, 3)",
            [],
        )
        .unwrap();
    }
    let store = SqliteStore::open(&db, 3).expect("reopen succeeds");
    let d = handle_command(
        &store,
        &config(),
        &req(
            "u-bad-bound-arm-cancel",
            CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        ),
        NOW,
    )
    .unwrap();
    assert!(
        matches!(d, CommandDecision::Accepted { .. }),
        "cancel settles despite the malformed bound arm row: {d:?}"
    );
    let usage = store
        .transact(|tx| tx.work_usage(&work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds,
        Some(NOW),
        "the malformed bound arm is skipped, so the wait marker opens"
    );
    let arms = store.transact(|tx| tx.arms_for_work(&work)).unwrap();
    assert!(arms.is_empty(), "malformed bound arm rows are skipped");
    let canonical_repo = RepositoryRef::new(
        HostInstanceId::trusted("github.com"),
        RepositoryId::trusted("local-repo"),
    );
    // An attributable row whose other columns are corrupt is store
    // corruption: it surfaces as an error, never a silent absence.
    assert!(
        store.transact(|tx| tx.open_arms()).is_err(),
        "the attributable corrupt open arm row errors instead of skipping"
    );
    assert!(
        store
            .transact(|tx| tx.open_arm(&canonical_repo, "cr-bad-exact"))
            .is_err(),
        "the exact-match corrupt arm row errors instead of skipping"
    );
    assert!(
        store
            .transact(|tx| tx.arms_for_change(&canonical_repo, "cr-bad-exact"))
            .is_err(),
        "the corrupt arms_for_change row errors instead of skipping"
    );
    let dropped = store.transact(|tx| tx.dropped_arms()).unwrap();
    assert!(
        dropped.is_empty(),
        "the malformed dropped arm row is skipped"
    );
    drop(store);
    let _ = std::fs::remove_dir_all(&root);
}

/// #831 shadow-review: `arms_for_change` must see the pre-unification
/// raw-host repository spelling — the same host-insensitive narrowing
/// `open_arm`/`change_binding`/`works_bound_to_change` carry — or a
/// legacy `armed` row is invisible to the D7 bound count and coverage.
#[test]
fn arms_for_change_matches_raw_host_repository_spelling() {
    let root = temp_root("arms-for-change-raw-host");
    let db = root.join("store.db");
    {
        let store = SqliteStore::open(&db, 3).unwrap();
        drop(store);
    }
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute(
            "INSERT INTO review_arms \
             (arm_id, repository, change_request, event_head, source, state, \
              last_head_update_unix_seconds, recorded_seq) \
             VALUES ('arm-raw-armed', \
                     '{\"host\":\"api.github.com\",\"repository\":\"local-repo\"}', \
                     'cr-raw-armed', \
                     '{\"repository\":{\"host\":\"github.com\",\"repository\":\"local-repo\"},\"object\":\"abc123\"}', \
                     'webhook', 'armed', 1, 1)",
            [],
        )
        .unwrap();
    }
    let store = SqliteStore::open(&db, 3).expect("reopen succeeds");
    let repo = RepositoryRef::new(
        HostInstanceId::trusted("github.com"),
        RepositoryId::trusted("local-repo"),
    );
    let arms = store
        .transact(|tx| tx.arms_for_change(&repo, "cr-raw-armed"))
        .unwrap();
    assert_eq!(
        arms.len(),
        1,
        "the raw-host arm row is visible to arms_for_change"
    );
    assert_eq!(
        arms[0].state,
        workloop_core::arm::ArmState::Armed,
        "the armed raw-host row counts toward the D7 bound"
    );
    drop(store);
    let _ = std::fs::remove_dir_all(&root);
}

/// #831 follow-up: `json_valid` only proves JSON syntax, not the
/// `RepositoryRef` shape. A structurally malformed legacy row (missing
/// host, or missing repository) must still be skipped by the tolerant
/// fallbacks instead of turning a lookup into a decode error.
#[test]
fn a_store_skips_structurally_invalid_repository_json_rows() {
    let root = temp_root("structurally-invalid-repository-json");
    let db = root.join("store.db");
    let work = {
        let store = SqliteStore::open(&db, 3).unwrap();
        let (work, _e1) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("u-missing-host"), NOW).unwrap(),
        );
        drop(store);
        work
    };
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"repository\":\"local-repo\"}', 'cr-missing-host', ?1, 'lane', 1)",
            [&work.0],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"host\":\"github.com\"}', 'cr-missing-repo', ?1, 'lane', 2)",
            [&work.0],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO review_arms \
             (arm_id, repository, change_request, event_head, source, state, \
              last_head_update_unix_seconds, recorded_seq) \
             VALUES ('arm-missing-host', '{\"repository\":\"local-repo\"}', \
                     'cr-missing-host', \
                     '{\"repository\":{\"host\":\"github.com\",\"repository\":\"local-repo\"},\"object\":\"h-1\"}', \
                     'reconciler', 'pending', 1, 1)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO review_arms \
             (arm_id, repository, change_request, event_head, source, state, \
              last_head_update_unix_seconds, recorded_seq) \
             VALUES ('arm-missing-repo', '{\"host\":\"github.com\"}', \
                     'cr-missing-repo', \
                     '{\"repository\":{\"host\":\"github.com\",\"repository\":\"local-repo\"},\"object\":\"h-1\"}', \
                     'reconciler', 'pending', 1, 2)",
            [],
        )
        .unwrap();
        conn.execute(
            "UPDATE works SET change_binding=?1 WHERE id=?2",
            rusqlite::params![
                "{\"change\":{\"repository\":{\"host\":\"github.com\",\"repository\":\"local-repo\"},\"change_request\":\"cr-missing-host\"}}",
                &work.0
            ],
        )
        .unwrap();
    }
    let store = SqliteStore::open(&db, 3).expect("reopen succeeds");
    let repo = RepositoryRef::new(
        HostInstanceId::trusted("github.com"),
        RepositoryId::trusted("local-repo"),
    );
    for change_request in ["cr-missing-host", "cr-missing-repo"] {
        let binding = store
            .transact(|tx| tx.change_binding(&repo, change_request))
            .unwrap();
        assert!(
            binding.is_none(),
            "the structurally invalid binding row is skipped: {change_request}"
        );
        let arm = store
            .transact(|tx| tx.open_arm(&repo, change_request))
            .unwrap();
        assert!(
            arm.is_none(),
            "the structurally invalid arm row is skipped: {change_request}"
        );
    }
    let bound = store
        .transact(|tx| tx.works_bound_to_change(&repo, "cr-missing-host"))
        .unwrap();
    assert!(
        bound.is_empty(),
        "the structurally invalid works.change_binding row is skipped"
    );
    drop(store);
    let _ = std::fs::remove_dir_all(&root);
}

/// #831 follow-up: a malformed legacy change_bindings row must not
/// make `change_bindings_for_work` fail during a terminal settle — the
/// wait predicate skips it and still opens the execution-less marker.
#[test]
fn a_settle_skips_malformed_change_binding_rows() {
    let root = temp_root("settle-malformed-change-binding");
    let db = root.join("store.db");
    let work = {
        let store = SqliteStore::open(&db, 3).unwrap();
        let (work, _e1) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("u-settle-bad"), NOW).unwrap(),
        );
        drop(store);
        work
    };
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('not-json', 'cr-bad-1', ?1, 'lane', 1)",
            [&work.0],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"repository\":\"local-repo\"}', 'cr-bad-2', ?1, 'lane', 2)",
            [&work.0],
        )
        .unwrap();
    }
    let store = SqliteStore::open(&db, 3).expect("reopen succeeds");
    let d = handle_command(
        &store,
        &config(),
        &req(
            "u-settle-bad-cancel",
            CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        ),
        NOW,
    )
    .unwrap();
    assert!(
        matches!(d, CommandDecision::Accepted { .. }),
        "cancel settles despite the malformed binding rows: {d:?}"
    );
    let usage = store
        .transact(|tx| tx.work_usage(&work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds,
        Some(NOW),
        "the malformed binding rows are skipped, so the wait marker opens"
    );
    let bindings = store
        .transact(|tx| tx.change_bindings_for_work(&work))
        .unwrap();
    assert!(bindings.is_empty(), "malformed rows are skipped");
    let latest = store
        .transact(|tx| tx.change_binding_for_work(&work))
        .unwrap();
    assert!(latest.is_none(), "malformed rows are skipped");
    drop(store);
    let _ = std::fs::remove_dir_all(&root);
}

/// #831 follow-up: the adoption-record direction of the backfill's
/// open-arm check must compare repository ids, not the stored
/// `RepositoryRef` JSON text — a `works.change_binding` persisted with
/// a pre-unification host spelling (`api.github.com`) canonicalizes to
/// the arm's repository on read, so the open arm still holds the
/// machinery's continuation and the marker stays off.
#[test]
fn a_raw_spelling_adoption_record_keeps_the_marker_off() {
    let root = temp_root("upgrade-raw-host-binding");
    let db = root.join("store.db");
    let (dead_work, adopted_work) = {
        let store = SqliteStore::open(&db, 3).unwrap();
        let (dead_work, e_dead) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("u-raw-dead"), NOW).unwrap(),
        );
        accepted(
            &handle_command(
                &store,
                &config(),
                &req(
                    "u-raw-dead-cancel",
                    CommandBody::Cancel {
                        work_id: dead_work.clone(),
                        expected_work_version: 1,
                        execution_id: None,
                    },
                ),
                NOW,
            )
            .unwrap(),
        );
        assert_eq!(
            read_execution(&store, &e_dead).state,
            ExecutionState::Cancelled
        );
        let (adopted_work, e_adopted) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("u-raw-adopted"), NOW).unwrap(),
        );
        accepted(
            &handle_command(
                &store,
                &config(),
                &req(
                    "u-raw-adopted-cancel",
                    CommandBody::Cancel {
                        work_id: adopted_work.clone(),
                        expected_work_version: 1,
                        execution_id: None,
                    },
                ),
                NOW,
            )
            .unwrap(),
        );
        assert_eq!(
            read_execution(&store, &e_adopted).state,
            ExecutionState::Cancelled
        );
        // The adoption record as persisted before host-instance
        // unification: the raw endpoint spelling serializes verbatim
        // and canonicalizes to `github.com` only on read.
        let raw_repo = RepositoryRef::new(
            HostInstanceId::trusted("api.github.com"),
            RepositoryId::trusted("adopted-repo"),
        );
        store
            .transact(|tx| {
                let mut w = tx.work(&adopted_work)?.expect("work exists");
                let expected = w.version;
                w.change_binding = Some(Box::new(ChangeBinding {
                    change: ChangeRequestRef {
                        repository: raw_repo.clone(),
                        change_request: ChangeRequestId::trusted("cr-adopted"),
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
        drop(store);
        (dead_work, adopted_work)
    };
    // Reshape into a faithful v41 file: the marker columns absent, the
    // open arm stored with the canonical repository spelling.
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "ALTER TABLE work_usage DROP COLUMN human_wait_open_since_unix_seconds; \
             ALTER TABLE work_usage DROP COLUMN human_wait_seconds_at_first_dispatch; \
             PRAGMA user_version=41;",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO review_arms \
             (arm_id, repository, change_request, event_head, source, state, \
              last_head_update_unix_seconds, recorded_seq) \
             VALUES ('arm-raw-spelling', \
                     '{\"host\":\"github.com\",\"repository\":\"adopted-repo\"}', \
                     'cr-adopted', \
                     '{\"repository\":{\"host\":\"github.com\",\"repository\":\"adopted-repo\"},\"object\":\"h-1\"}', \
                     'reconciler', 'pending', 1, 1)",
            [],
        )
        .unwrap();
    }
    {
        let store = SqliteStore::open(&db, 3).expect("a v41 store upgrades in place");
        let usage = store
            .transact(|tx| tx.work_usage(&dead_work))
            .unwrap()
            .expect("usage row exists");
        assert!(
            usage.human_wait_open_since_unix_seconds.is_some(),
            "the unlinked dead Work's marker anchors at the upgrade instant"
        );
        let adopted_usage = store
            .transact(|tx| tx.work_usage(&adopted_work))
            .unwrap()
            .expect("usage row exists");
        assert_eq!(
            adopted_usage.human_wait_open_since_unix_seconds, None,
            "the raw-spelling adoption record still links the open arm \
             — the wait stays the machinery's"
        );
        drop(store);
    }
    let conn = rusqlite::Connection::open(&db).unwrap();
    let version: i64 = conn
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(version, 43, "the upgrade lands on the current format");
    drop(conn);
    let _ = std::fs::remove_dir_all(&root);
}

/// c2bf772ab077 follow-up: the host-insensitive reads resolve a
/// pre-unification raw-host `change_bindings` row, but the upsert keyed
/// its UPDATE/EXISTS on the exact repository JSON text — a write over
/// the legacy row inserted a second canonical row and left the stale
/// row's Work linkage live. The upsert must repair the legacy row in
/// place, converging its stored repository to the canonical spelling
/// under the `recorded_seq` CAS.
#[test]
fn a_change_binding_upsert_repairs_a_raw_host_row() {
    let root = temp_root("binding-upsert-raw-host");
    let db = root.join("store.db");
    let work = {
        let store = SqliteStore::open(&db, 3).unwrap();
        let (work, _e1) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("u-upsert-raw"), NOW).unwrap(),
        );
        drop(store);
        work
    };
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"host\":\"api.github.com\",\"repository\":\"local-repo\"}', \
                     'cr-raw-bind', ?1, 'lane', 7)",
            [&work.0],
        )
        .unwrap();
        // A canonical-spelling row for another change: the exact-key
        // path resolves it and the legacy fallback never runs.
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"host\":\"github.com\",\"repository\":\"local-repo\"}', \
                     'cr-canon', ?1, 'lane', 3)",
            [&work.0],
        )
        .unwrap();
    }
    let store = SqliteStore::open(&db, 3).unwrap();
    let repo = RepositoryRef::new(
        HostInstanceId::trusted("github.com"),
        RepositoryId::trusted("local-repo"),
    );
    let binding = |seq: i64| workloop_core::arm::ChangeBinding {
        repository: repo.clone(),
        change_request: "cr-raw-bind".to_string(),
        work_id: work.clone(),
        target_branch: Some("main".to_string()),
        base: None,
        target_revision: None,
        provenance: workloop_core::arm::BindingProvenance::Lane,
        recorded_seq: seq,
    };
    // A stale expected_seq is the same typed conflict as the exact-key
    // path, and the row is untouched.
    let err = store
        .transact(|tx| {
            tx.apply(&Effect::UpsertChangeBinding {
                binding: binding(9),
                expected_seq: 8,
            })
        })
        .unwrap_err();
    assert!(
        matches!(err, StoreError::ConstraintConflict { .. }),
        "stale recorded_seq conflicts on the legacy row: {err:?}"
    );
    // The matching CAS repairs the row in place.
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertChangeBinding {
                binding: binding(9),
                expected_seq: 7,
            })
        })
        .unwrap();
    let bindings = store
        .transact(|tx| tx.change_bindings_for_work(&work))
        .unwrap();
    let repaired: Vec<_> = bindings
        .iter()
        .filter(|b| b.change_request == "cr-raw-bind")
        .collect();
    assert_eq!(
        repaired.len(),
        1,
        "the raw row was repaired, not shadowed by a canonical twin"
    );
    assert_eq!(repaired[0].recorded_seq, 9);
    assert_eq!(repaired[0].target_branch.as_deref(), Some("main"));
    // With a canonical row already present the exact-key path resolves
    // it: a stale expected_seq conflicts, a matching one updates.
    let canon_binding = |seq: i64| workloop_core::arm::ChangeBinding {
        repository: repo.clone(),
        change_request: "cr-canon".to_string(),
        ..binding(seq)
    };
    let err = store
        .transact(|tx| {
            tx.apply(&Effect::UpsertChangeBinding {
                binding: canon_binding(4),
                expected_seq: 7,
            })
        })
        .unwrap_err();
    assert!(
        matches!(err, StoreError::ConstraintConflict { .. }),
        "stale recorded_seq conflicts on the canonical row: {err:?}"
    );
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertChangeBinding {
                binding: canon_binding(4),
                expected_seq: 3,
            })
        })
        .unwrap();
    let canon = store
        .transact(|tx| tx.change_binding(&repo, "cr-canon"))
        .unwrap()
        .expect("canonical row present");
    assert_eq!(canon.recorded_seq, 4);
    drop(store);
    let conn = rusqlite::Connection::open(&db).unwrap();
    let rows: Vec<String> = conn
        .prepare("SELECT repository FROM change_bindings WHERE change_request='cr-raw-bind'")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(rows.len(), 1, "one logical binding row per change");
    assert!(
        rows[0].contains("\"host\":\"github.com\"") && !rows[0].contains("api.github.com"),
        "the PK text converged to the canonical spelling: {}",
        rows[0]
    );
    drop(conn);
    let _ = std::fs::remove_dir_all(&root);
}

/// 3c9619ab89b4 follow-up: a canonical+raw-host shadow pair the
/// pre-repair upsert left behind converges on the next successful
/// write — the exact-key UPDATE on the canonical row deletes the raw
/// sibling so the ledger keeps one logical row per change.
#[test]
fn a_change_binding_upsert_converges_a_shadow_pair() {
    let root = temp_root("binding-upsert-shadow-pair");
    let db = root.join("store.db");
    let work = {
        let store = SqliteStore::open(&db, 3).unwrap();
        let (work, _e1) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("u-shadow-pair"), NOW).unwrap(),
        );
        drop(store);
        work
    };
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        // The shadow pair: canonical spelling written post-unification,
        // raw spelling left over from before.
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"host\":\"github.com\",\"repository\":\"local-repo\"}', \
                     'cr-shadow', ?1, 'lane', 3)",
            [&work.0],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"host\":\"api.github.com\",\"repository\":\"local-repo\"}', \
                     'cr-shadow', ?1, 'lane', 7)",
            [&work.0],
        )
        .unwrap();
        // A different host's row for the same repo id is a different
        // change — the canonical post-filter must keep it.
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"host\":\"ghe.corp\",\"repository\":\"local-repo\"}', \
                     'cr-shadow', ?1, 'lane', 5)",
            [&work.0],
        )
        .unwrap();
        // A shadow newer than the incoming write is kept — residue
        // post-dating the write is not provably stale.
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"host\":\"github.com\",\"repository\":\"local-repo\"}', \
                     'cr-shadow2', ?1, 'lane', 4)",
            [&work.0],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"host\":\"api.github.com\",\"repository\":\"local-repo\"}', \
                     'cr-shadow2', ?1, 'lane', 99)",
            [&work.0],
        )
        .unwrap();
    }
    let store = SqliteStore::open(&db, 3).unwrap();
    let repo = RepositoryRef::new(
        HostInstanceId::trusted("github.com"),
        RepositoryId::trusted("local-repo"),
    );
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertChangeBinding {
                binding: workloop_core::arm::ChangeBinding {
                    repository: repo.clone(),
                    change_request: "cr-shadow".to_string(),
                    work_id: work.clone(),
                    target_branch: Some("main".to_string()),
                    base: None,
                    target_revision: None,
                    provenance: workloop_core::arm::BindingProvenance::Lane,
                    recorded_seq: 9,
                },
                expected_seq: 3,
            })
        })
        .unwrap();
    drop(store);
    let conn = rusqlite::Connection::open(&db).unwrap();
    let mut rows: Vec<(String, String)> = conn
        .prepare(
            "SELECT repository, change_request FROM change_bindings \
                  WHERE change_request='cr-shadow' ORDER BY recorded_seq",
        )
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    rows.sort();
    assert_eq!(
        rows.len(),
        2,
        "the raw shadow is deleted; the different-host row stays: {rows:?}"
    );
    assert!(
        rows.iter()
            .any(|(r, _)| r.contains("\"host\":\"github.com\"")),
        "the canonical row carries the write: {rows:?}"
    );
    assert!(
        rows.iter()
            .any(|(r, _)| r.contains("\"host\":\"ghe.corp\"")),
        "a different host's same-repo-id row is not the shadow: {rows:?}"
    );
    let bindings = SqliteStore::open(&db, 3)
        .unwrap()
        .transact(|tx| tx.change_binding(&repo, "cr-shadow"))
        .unwrap()
        .expect("the canonical row remains");
    assert_eq!(bindings.recorded_seq, 9);
    assert_eq!(bindings.target_branch.as_deref(), Some("main"));
    drop(conn);
    // The newer shadow: a canonical upsert at seq 10 updates its row
    // but keeps the seq-99 raw sibling.
    let store = SqliteStore::open(&db, 3).unwrap();
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertChangeBinding {
                binding: workloop_core::arm::ChangeBinding {
                    repository: repo.clone(),
                    change_request: "cr-shadow2".to_string(),
                    work_id: work.clone(),
                    target_branch: None,
                    base: None,
                    target_revision: None,
                    provenance: workloop_core::arm::BindingProvenance::Lane,
                    recorded_seq: 10,
                },
                expected_seq: 4,
            })
        })
        .unwrap();
    drop(store);
    let conn = rusqlite::Connection::open(&db).unwrap();
    let mut rows2: Vec<String> = conn
        .prepare("SELECT repository FROM change_bindings WHERE change_request='cr-shadow2'")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    rows2.sort();
    assert_eq!(
        rows2.len(),
        2,
        "a shadow newer than the write is kept, not discarded: {rows2:?}"
    );
    assert!(
        rows2.iter().any(|r| r.contains("\"host\":\"github.com\""))
            && rows2.iter().any(|r| r.contains("api.github.com")),
        "the canonical write lands and only the raw sibling survives: {rows2:?}"
    );
    let resolved = SqliteStore::open(&db, 3)
        .unwrap()
        .transact(|tx| tx.change_binding(&repo, "cr-shadow2"))
        .unwrap()
        .expect("the surviving pair resolves");
    assert_eq!(
        resolved.recorded_seq, 99,
        "the newer raw-host row is the live write, not the older canonical row"
    );
    // The write after that read takes the live row's recorded_seq as
    // its CAS and converges the pair: the older canonical residue is
    // superseded and the live raw row becomes the canonical row.
    let store = SqliteStore::open(&db, 3).unwrap();
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertChangeBinding {
                binding: workloop_core::arm::ChangeBinding {
                    repository: repo.clone(),
                    change_request: "cr-shadow2".to_string(),
                    work_id: work.clone(),
                    target_branch: Some("next".to_string()),
                    base: None,
                    target_revision: None,
                    provenance: workloop_core::arm::BindingProvenance::Lane,
                    recorded_seq: 100,
                },
                expected_seq: 99,
            })
        })
        .unwrap();
    let converged = store
        .transact(|tx| tx.change_binding(&repo, "cr-shadow2"))
        .unwrap()
        .expect("the converged row resolves");
    assert_eq!(
        (converged.recorded_seq, converged.target_branch.as_deref()),
        (100, Some("next")),
        "the live raw row repaired in place after the older canonical residue was superseded"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// 64c6745c1830: the host-insensitive fallbacks that resolve a single
/// row among canonically-equal candidates must pick the newest
/// recorded_seq — the latest write is the live state, matching
/// `change_binding_for_work`'s DESC read. Covers `change_binding`,
/// `open_arm`, and the `upsert_change_binding` legacy repair (the
/// write repairs the same row the read resolves).
#[test]
fn a_legacy_fallback_resolves_the_newest_matching_row() {
    let root = temp_root("legacy-fallback-newest");
    let db = root.join("store.db");
    let (old_work, new_work) = {
        let store = SqliteStore::open(&db, 3).unwrap();
        let (old_work, _e1) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("u-fallback-old"), NOW).unwrap(),
        );
        let (new_work, _e2) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("u-fallback-new"), NOW).unwrap(),
        );
        drop(store);
        (old_work, new_work)
    };
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        // Two pre-unification spellings canonicalizing to github.com:
        // the older write names the superseded Work, the newer the
        // live one.
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"host\":\"api.github.com\",\"repository\":\"local-repo\"}', \
                     'cr-multi', ?1, 'lane', 3)",
            [&old_work.0],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"host\":\"https://api.github.com\",\"repository\":\"local-repo\"}', \
                     'cr-multi', ?1, 'lane', 8)",
            [&new_work.0],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO review_arms \
             (arm_id, repository, change_request, event_head, source, state, \
              last_head_update_unix_seconds, recorded_seq) \
             VALUES ('arm-multi-old', \
                     '{\"host\":\"api.github.com\",\"repository\":\"local-repo\"}', \
                     'cr-multi', \
                     '{\"repository\":{\"host\":\"github.com\",\"repository\":\"local-repo\"},\"object\":\"abc1\"}', \
                     'reconciler', 'pending', 1, 3)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO review_arms \
             (arm_id, repository, change_request, event_head, source, state, \
              last_head_update_unix_seconds, recorded_seq) \
             VALUES ('arm-multi-new', \
                     '{\"host\":\"https://api.github.com\",\"repository\":\"local-repo\"}', \
                     'cr-multi', \
                     '{\"repository\":{\"host\":\"github.com\",\"repository\":\"local-repo\"},\"object\":\"abc2\"}', \
                     'reconciler', 'deferred', 1, 8)",
            [],
        )
        .unwrap();
        // A different host sharing the repository id sits above both
        // rows in DESC order: the canonical post-filter must skip it
        // rather than adopt the newest candidate blindly.
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"host\":\"github.example.com\",\"repository\":\"local-repo\"}', \
                     'cr-multi', ?1, 'lane', 12)",
            [&old_work.0],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO review_arms \
             (arm_id, repository, change_request, event_head, source, state, \
              last_head_update_unix_seconds, recorded_seq) \
             VALUES ('arm-multi-other', \
                     '{\"host\":\"github.example.com\",\"repository\":\"local-repo\"}', \
                     'cr-multi', \
                     '{\"repository\":{\"host\":\"github.com\",\"repository\":\"local-repo\"},\"object\":\"abc3\"}', \
                     'reconciler', 'pending', 1, 12)",
            [],
        )
        .unwrap();
    }
    let store = SqliteStore::open(&db, 3).unwrap();
    let repo = RepositoryRef::new(
        HostInstanceId::trusted("github.com"),
        RepositoryId::trusted("local-repo"),
    );
    let binding = store
        .transact(|tx| tx.change_binding(&repo, "cr-multi"))
        .unwrap()
        .expect("the legacy rows resolve");
    assert_eq!(
        (binding.work_id.clone(), binding.recorded_seq),
        (new_work.clone(), 8),
        "the newest write is the live binding, not the oldest spelling"
    );
    let arm = store
        .transact(|tx| tx.open_arm(&repo, "cr-multi"))
        .unwrap()
        .expect("an open arm resolves");
    assert_eq!(
        arm.arm_id.as_str(),
        "arm-multi-new",
        "the newest open arm is the live one"
    );
    // The repair CAS must target the newest *canonical* row — the
    // seq-12 github.example.com row is a different change under the
    // shared repository id and stays out of scope.
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertChangeBinding {
                binding: workloop_core::arm::ChangeBinding {
                    repository: repo.clone(),
                    change_request: "cr-multi".to_string(),
                    work_id: new_work.clone(),
                    target_branch: Some("main".to_string()),
                    base: None,
                    target_revision: None,
                    provenance: workloop_core::arm::BindingProvenance::Lane,
                    recorded_seq: 10,
                },
                expected_seq: 8,
            })
        })
        .unwrap();
    drop(store);
    let conn = rusqlite::Connection::open(&db).unwrap();
    let mut hosts: Vec<String> = conn
        .prepare(
            "SELECT json_extract(repository, '$.host') FROM change_bindings \
             WHERE change_request='cr-multi'",
        )
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    hosts.sort();
    assert_eq!(
        hosts,
        ["github.com", "github.example.com"],
        "the newest canonical row repaired in place and the older \
         shadow was swept; the different-host row is out of scope"
    );
    drop(conn);
    let repaired = SqliteStore::open(&db, 3)
        .unwrap()
        .transact(|tx| tx.change_binding(&repo, "cr-multi"))
        .unwrap()
        .expect("the repaired row re-resolves canonically");
    assert_eq!(
        (
            repaired.work_id.clone(),
            repaired.recorded_seq,
            repaired.target_branch.as_deref()
        ),
        (new_work.clone(), 10, Some("main")),
        "the repair landed on the resolved row, not the newest candidate"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// a378b6b39371: the host-insensitive resolution must consider every
/// canonical-equivalent row, not short-circuit on an exact canonical
/// match — a newer raw-host spelling coexisting beside an older
/// canonical row is the live write for both `change_binding` and
/// `open_arm`.
#[test]
fn an_older_canonical_row_does_not_shadow_a_newer_raw_host_row() {
    let root = temp_root("canonical-older-raw-newer");
    let db = root.join("store.db");
    let (old_work, new_work) = {
        let store = SqliteStore::open(&db, 3).unwrap();
        let (old_work, _e1) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("u-coexist-old"), NOW).unwrap(),
        );
        let (new_work, _e2) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("u-coexist-new"), NOW).unwrap(),
        );
        drop(store);
        (old_work, new_work)
    };
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"host\":\"github.com\",\"repository\":\"local-repo\"}', \
                     'cr-coexist', ?1, 'lane', 3)",
            [&old_work.0],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"host\":\"api.github.com\",\"repository\":\"local-repo\"}', \
                     'cr-coexist', ?1, 'lane', 8)",
            [&new_work.0],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO review_arms \
             (arm_id, repository, change_request, event_head, source, state, \
              last_head_update_unix_seconds, recorded_seq) \
             VALUES ('arm-coexist-canonical', \
                     '{\"host\":\"github.com\",\"repository\":\"local-repo\"}', \
                     'cr-coexist', \
                     '{\"repository\":{\"host\":\"github.com\",\"repository\":\"local-repo\"},\"object\":\"abc1\"}', \
                     'reconciler', 'pending', 1, 3)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO review_arms \
             (arm_id, repository, change_request, event_head, source, state, \
              last_head_update_unix_seconds, recorded_seq) \
             VALUES ('arm-coexist-raw', \
                     '{\"host\":\"api.github.com\",\"repository\":\"local-repo\"}', \
                     'cr-coexist', \
                     '{\"repository\":{\"host\":\"github.com\",\"repository\":\"local-repo\"},\"object\":\"abc2\"}', \
                     'reconciler', 'deferred', 1, 8)",
            [],
        )
        .unwrap();
    }
    let store = SqliteStore::open(&db, 3).unwrap();
    let repo = RepositoryRef::new(
        HostInstanceId::trusted("github.com"),
        RepositoryId::trusted("local-repo"),
    );
    let binding = store
        .transact(|tx| tx.change_binding(&repo, "cr-coexist"))
        .unwrap()
        .expect("the coexisting rows resolve");
    assert_eq!(
        (binding.work_id.clone(), binding.recorded_seq),
        (new_work.clone(), 8),
        "the newer raw-host binding write is the live row"
    );
    let arm = store
        .transact(|tx| tx.open_arm(&repo, "cr-coexist"))
        .unwrap()
        .expect("an open arm resolves");
    assert_eq!(
        arm.arm_id.as_str(),
        "arm-coexist-raw",
        "the newer raw-host open arm is the live arm"
    );
    drop(store);
    let _ = std::fs::remove_dir_all(&root);
}

/// c2bf772ab077 follow-up: a `change_bindings` row superseded by a
/// write under a different repository spelling (a shadow pair the
/// pre-repair upsert could leave, or a re-bind to another Work) is
/// stale history — its open-arm linkage cannot hold the superseded
/// Work's execution-less wait closed. The live row still holds the
/// bound Work's marker off.
#[test]
fn a_stale_binding_row_cannot_hold_the_wait() {
    let root = temp_root("stale-binding-wait");
    let db = root.join("store.db");
    let store = SqliteStore::open(&db, 3).unwrap();
    let (old_work, _e1) = accepted_with_execution(
        &handle_command(&store, &config(), &submit("u-stale-old"), NOW).unwrap(),
    );
    let (new_work, _e2) = accepted_with_execution(
        &handle_command(&store, &config(), &submit("u-stale-new"), NOW).unwrap(),
    );
    let (lonely_work, _e3) = accepted_with_execution(
        &handle_command(&store, &config(), &submit("u-stale-lonely"), NOW).unwrap(),
    );
    let (paired_work, _e4) = accepted_with_execution(
        &handle_command(&store, &config(), &submit("u-stale-paired"), NOW).unwrap(),
    );
    // The old Work still carries its embedded adoption record for the
    // change — stale the same way once the live binding names the new
    // Work.
    store
        .transact(|tx| {
            let mut w = tx.work(&old_work)?.expect("work exists");
            let expected = w.version;
            let change_repo = RepositoryRef::new(
                HostInstanceId::trusted("github.com"),
                RepositoryId::trusted("local-repo"),
            );
            w.change_binding = Some(Box::new(ChangeBinding {
                change: ChangeRequestRef {
                    repository: change_repo.clone(),
                    change_request: ChangeRequestId::trusted("cr-rebound"),
                    display_number: Some(3),
                },
                source_branch: "pr-branch".into(),
                target_branch: "main".into(),
                head: CommitRevision::new(change_repo.clone(), "h-1").unwrap(),
                base: CommitRevision::new(change_repo.clone(), "h-0").unwrap(),
                adopted_by: Actor {
                    kind: ActorKind::Human,
                    external_id: "operator".into(),
                },
                adopted_seq: 1,
            }));
            tx.apply(&Effect::UpdateWork { work: w, expected })
        })
        .unwrap();
    drop(store);
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        // The stale row: raw-host spelling, still naming the old Work.
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"host\":\"api.github.com\",\"repository\":\"local-repo\"}', \
                     'cr-rebound', ?1, 'lane', 7)",
            [&old_work.0],
        )
        .unwrap();
        // The live row: canonical spelling, re-bound to the new Work.
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"host\":\"github.com\",\"repository\":\"local-repo\"}', \
                     'cr-rebound', ?1, 'lane', 9)",
            [&new_work.0],
        )
        .unwrap();
        // An open arm on the change — the machinery's continuation for
        // the live binding, not for the superseded Work. Its
        // bound_work_id still names the old Work (the gate re-resolves
        // the column on the arm's next eval): stale linkage the same
        // way the superseded binding row is.
        conn.execute(
            "INSERT INTO review_arms \
             (arm_id, repository, change_request, event_head, source, state, \
              bound_work_id, last_head_update_unix_seconds, recorded_seq) \
             VALUES ('arm-rebound', \
                     '{\"host\":\"github.com\",\"repository\":\"local-repo\"}', \
                     'cr-rebound', \
                     '{\"repository\":{\"host\":\"github.com\",\"repository\":\"local-repo\"},\"object\":\"abc123\"}', \
                     'reconciler', 'pending', ?1, 1, 1)",
            [&old_work.0],
        )
        .unwrap();
        // An open arm bound to a Work whose change has no binding row
        // at all — the bound_work_id linkage alone holds its wait.
        conn.execute(
            "INSERT INTO review_arms \
             (arm_id, repository, change_request, event_head, source, state, \
              bound_work_id, last_head_update_unix_seconds, recorded_seq) \
             VALUES ('arm-lonely', \
                     '{\"host\":\"github.com\",\"repository\":\"local-repo\"}', \
                     'cr-lonely', \
                     '{\"repository\":{\"host\":\"github.com\",\"repository\":\"local-repo\"},\"object\":\"abc123\"}', \
                     'reconciler', 'pending', ?1, 1, 1)",
            [&lonely_work.0],
        )
        .unwrap();
        // paired_work: a stale cr-orphan row (shadowed by the canonical
        // row naming the new Work) alongside a live cr-paired row +
        // open arm — the live linkage alone holds its wait; the stale
        // one must not poison the hold.
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"host\":\"api.github.com\",\"repository\":\"local-repo\"}', \
                     'cr-orphan', ?1, 'lane', 8)",
            [&paired_work.0],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"host\":\"github.com\",\"repository\":\"local-repo\"}', \
                     'cr-orphan', ?1, 'lane', 11)",
            [&new_work.0],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO change_bindings \
             (repository, change_request, work_id, provenance, recorded_seq) \
             VALUES ('{\"host\":\"github.com\",\"repository\":\"local-repo\"}', \
                     'cr-paired', ?1, 'lane', 10)",
            [&paired_work.0],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO review_arms \
             (arm_id, repository, change_request, event_head, source, state, \
              bound_work_id, last_head_update_unix_seconds, recorded_seq) \
             VALUES ('arm-paired', \
                     '{\"host\":\"github.com\",\"repository\":\"local-repo\"}', \
                     'cr-paired', \
                     '{\"repository\":{\"host\":\"github.com\",\"repository\":\"local-repo\"},\"object\":\"abc123\"}', \
                     'reconciler', 'pending', ?1, 1, 1)",
            [&paired_work.0],
        )
        .unwrap();
    }
    let store = SqliteStore::open(&db, 3).unwrap();
    // The superseded Work's marker opens: its stale row cannot hold
    // the wait closed.
    let d = handle_command(
        &store,
        &config(),
        &req(
            "u-stale-old-cancel",
            CommandBody::Cancel {
                work_id: old_work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        ),
        NOW,
    )
    .unwrap();
    assert!(
        matches!(d, CommandDecision::Accepted { .. }),
        "cancel settles: {d:?}"
    );
    let usage = store
        .transact(|tx| tx.work_usage(&old_work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds,
        Some(NOW),
        "the stale binding row does not hold the superseded Work's wait"
    );
    // The live-bound Work's marker stays off while its open arm stands.
    let d = handle_command(
        &store,
        &config(),
        &req(
            "u-stale-new-cancel",
            CommandBody::Cancel {
                work_id: new_work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        ),
        NOW,
    )
    .unwrap();
    assert!(
        matches!(d, CommandDecision::Accepted { .. }),
        "cancel settles: {d:?}"
    );
    let usage = store
        .transact(|tx| tx.work_usage(&new_work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds, None,
        "the live binding still holds the bound Work's wait off"
    );
    // An arm whose bound_work_id names the Work on a change with no
    // binding row is current linkage — it holds the wait off.
    let d = handle_command(
        &store,
        &config(),
        &req(
            "u-stale-lonely-cancel",
            CommandBody::Cancel {
                work_id: lonely_work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        ),
        NOW,
    )
    .unwrap();
    assert!(
        matches!(d, CommandDecision::Accepted { .. }),
        "cancel settles: {d:?}"
    );
    let usage = store
        .transact(|tx| tx.work_usage(&lonely_work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds, None,
        "the bound_work_id arm with no binding row holds the Work's wait off"
    );
    // A Work carrying a stale row alongside a live binding + open arm
    // keeps its wait closed — the live linkage holds it.
    let d = handle_command(
        &store,
        &config(),
        &req(
            "u-stale-paired-cancel",
            CommandBody::Cancel {
                work_id: paired_work.clone(),
                expected_work_version: 1,
                execution_id: None,
            },
        ),
        NOW,
    )
    .unwrap();
    assert!(
        matches!(d, CommandDecision::Accepted { .. }),
        "cancel settles: {d:?}"
    );
    let usage = store
        .transact(|tx| tx.work_usage(&paired_work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds, None,
        "a live linkage on another change still holds the wait off"
    );
    drop(store);
    let _ = std::fs::remove_dir_all(&root);
}

/// Regression (#704): a v28 store lacks the v31 `executions.resume_note`
/// and `invocation_requests.resume_note` columns; opening it adds both
/// inside the idempotent upgrade transaction, stamped rows survive and
/// read back as pre-note rows (`resume_note: None`), and a second open
/// is a no-op because the migration is idempotent.
#[test]
fn a_v28_store_gains_the_resume_note_columns() {
    let root = temp_root("upgrade-v28-resume-note");
    let db = root.join("store.db");
    let (execution_id, request_id) = {
        let store = SqliteStore::open(&db, 1).unwrap();
        let (work_id, execution_id) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("k-upgrade-v28"), NOW).unwrap(),
        );
        let request_id = format!("{}:inv:0", execution_id.0);
        store
            .transact(|tx| {
                tx.apply(&Effect::InsertRequest {
                    request: InvocationRequest {
                        resume_note: None,
                        request_id: request_id.clone(),
                        work_id,
                        execution_id: execution_id.clone(),
                        role: InvocationRole::Coding,
                        spec_revision: 1,
                        payload: serde_json::json!({}),
                        adapter_binding: None,
                        placement: None,
                    },
                })?;
                Ok(())
            })
            .unwrap();
        (execution_id, request_id)
    };
    // Reshape into a faithful v28 file: both v31 columns absent, stamp 28.
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "ALTER TABLE executions DROP COLUMN resume_note; \
             ALTER TABLE invocation_requests DROP COLUMN resume_note; \
             PRAGMA user_version=28;",
        )
        .unwrap();
        for table in ["executions", "invocation_requests"] {
            let has: bool = conn
                .query_row(
                    &format!(
                        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('{table}') \
                         WHERE name='resume_note')"
                    ),
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert!(!has, "the reshaped file is a real v28 table");
        }
    }
    let store = SqliteStore::open(&db, 1).expect("a v28 store upgrades in place");
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        for table in ["executions", "invocation_requests"] {
            let has: bool = conn
                .query_row(
                    &format!(
                        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('{table}') \
                         WHERE name='resume_note')"
                    ),
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert!(has, "the v28->v31 migration adds {table}.resume_note");
        }
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(version, 43, "the upgrade lands on the current format");
    }
    // The pre-note rows read back unbound — the added columns are NULL on
    // rows written before they existed.
    assert!(read_execution(&store, &execution_id).resume_note.is_none());
    let request = store
        .transact(|tx| tx.request(&request_id))
        .unwrap()
        .expect("the v28 request row survives the upgrade");
    assert!(request.resume_note.is_none());
    drop(store);
    // Re-opening after the upgrade is a no-op, not a second migration.
    let _ = SqliteStore::open(&db, 1).unwrap();
    let _ = std::fs::remove_dir_all(&root);
}

/// Regression (acceptance): new-format records survive a reopen — the
/// durable Work row, the recorded decision, and the idempotent replay
/// are all intact on a fresh handle.
#[test]
fn reopened_store_round_trips_new_format_records() {
    let root = temp_root("reopen-integrity");
    let db = root.join("store.db");
    let request = submit("k-reopen");
    let (work_id, execution_id) = {
        let store = SqliteStore::open(&db, 1).unwrap();
        accepted_with_execution(&handle_command(&store, &config(), &request, NOW).unwrap())
    };
    let store = SqliteStore::open(&db, 1).unwrap();
    // The same submission replays the recorded decision — no new Work,
    // no new Execution, no version bump.
    let replayed = handle_command(&store, &config(), &request, NOW + 10).unwrap();
    let (replayed_work, replayed_execution) = accepted_with_execution(&replayed);
    assert_eq!(replayed_work, work_id);
    assert_eq!(replayed_execution, execution_id);
    store
        .transact(|tx| {
            let work = tx.work(&work_id)?.expect("work row survives reopen");
            assert_eq!(work.version, 1);
            assert_eq!(work.binding.repository, repo());
            assert!(tx.spec(&work_id, None)?.is_some());
            Ok(())
        })
        .unwrap();
}

fn issue(number: u64) -> IssueRef {
    IssueRef {
        repository: repo(),
        issue: IssueId::trusted(format!("issue-{number}")),
        display_number: Some(number),
    }
}

fn submit_with_sources(key: &str, sources: Vec<SourceSnapshot>) -> CommandRequest {
    req(
        key,
        CommandBody::Submit {
            intent: "do the thing".into(),
            sources,
            constraints: vec![],
            verification_argv: vec![],
            verification_writable_paths: vec![],
        },
    )
}

fn config_with_issue_read() -> WorkloopConfig {
    let mut c = config();
    c.declared_capabilities.insert(HostCapability::IssueRead);
    c
}

/// Regression: a `DeliveryScope::Local` delivery has no host column, and
/// a NULL key dedupes nothing under SQLite UNIQUE semantics — the
/// dedupe index must still collapse a repeated (scope, source,
/// event_id) delivery.
#[test]
fn repeated_local_delivery_is_deduplicated() {
    let store = SqliteStore::in_memory(1).unwrap();
    let obs = |event_id: &str| Observation {
        delivery: Some(DeliveryId {
            scope: DeliveryScope::Local,
            source: "test".into(),
            event_id: event_id.into(),
        }),
        subject_work_id: None,
        subject_execution_id: None,
        fact: ObservationFact::ChangeHead {
            change: change(),
            head: rev("h-1"),
        },
        observed_unix_seconds: NOW,
    };
    assert_eq!(
        workloop_core::work::handle_observation(&store, &config(), &obs("ev-1"), NOW).unwrap(),
        IngestReceipt::Recorded
    );
    assert_eq!(
        workloop_core::work::handle_observation(&store, &config(), &obs("ev-1"), NOW).unwrap(),
        IngestReceipt::Duplicate,
        "the identical local delivery must dedupe, not insert twice"
    );
    // A different event id under the same scope and source is new data.
    assert_eq!(
        workloop_core::work::handle_observation(&store, &config(), &obs("ev-2"), NOW).unwrap(),
        IngestReceipt::Recorded
    );
}

/// Regression: a delivery that reuses (scope, source, event_id) with a
/// different fact is a producer conflict — rejected and visible, never
/// folded into the recorded row the way a replay is.
#[test]
fn delivery_conflict_with_different_content_is_rejected() {
    let store = SqliteStore::in_memory(1).unwrap();
    let obs = |head: &str| Observation {
        delivery: Some(DeliveryId {
            scope: DeliveryScope::Local,
            source: "test".into(),
            event_id: "ev-conflict".into(),
        }),
        subject_work_id: None,
        subject_execution_id: None,
        fact: ObservationFact::ChangeHead {
            change: change(),
            head: rev(head),
        },
        observed_unix_seconds: NOW,
    };
    assert_eq!(
        workloop_core::work::handle_observation(&store, &config(), &obs("h-1"), NOW).unwrap(),
        IngestReceipt::Recorded
    );
    match workloop_core::work::handle_observation(&store, &config(), &obs("h-2"), NOW).unwrap() {
        IngestReceipt::Rejected(_) => {}
        other => panic!("expected Rejected for conflicting content, got {other:?}"),
    }
    // The recorded row is still the first fact — nothing was folded in.
    store
        .transact(|tx| {
            let obs = tx.all_observations()?;
            assert_eq!(obs.len(), 1);
            assert!(
                matches!(&obs[0].fact, ObservationFact::ChangeHead { head, .. }
                    if head == &rev("h-1")),
                "stored fact: {:?}",
                obs[0].fact
            );
            Ok(())
        })
        .unwrap();
}

/// Regression (source gate): an unverified source defers admission, a
/// matching authoritative read unblocks it, and a changed read pauses
/// the Execution for repair — dispatch never runs on `NeedsCheck` or
/// `Changed` sources.
#[test]
fn source_gate_defers_admits_and_pauses_on_change() {
    let store = SqliteStore::in_memory(1).unwrap();
    let source = SourceSnapshot {
        issue: issue(9),
        source_revision: "rev-1".into(),
        content_digest: "digest-1".into(),
    };
    let d = handle_command(
        &store,
        &config_with_issue_read(),
        &submit_with_sources("k-gate", vec![source]),
        NOW,
    )
    .unwrap();
    let (work_id, eid) = accepted_with_execution(&d);
    // NeedsCheck: dispatch owes a source read and defers admission.
    store
        .transact(|tx| dispatch_once(tx, &config_with_issue_read(), NOW).map(|_| ()))
        .unwrap();
    store
        .transact(|tx| {
            assert_eq!(
                tx.execution(&eid)?.unwrap().state,
                ExecutionState::Queued,
                "unverified source holds admission"
            );
            Ok(())
        })
        .unwrap();
    let read = |revision: &str, digest: &str, state: IssueState| Observation {
        delivery: None,
        subject_work_id: Some(work_id.clone()),
        subject_execution_id: None,
        fact: ObservationFact::Issue {
            issue: issue(9),
            source_revision: revision.into(),
            content_digest: digest.into(),
            state,
        },
        observed_unix_seconds: NOW,
    };
    // A matching read resolves the gate to Matches; dispatch admits.
    workloop_core::work::handle_observation(
        &store,
        &config_with_issue_read(),
        &read("rev-1", "digest-1", IssueState::Open),
        NOW,
    )
    .unwrap();
    store
        .transact(|tx| dispatch_once(tx, &config_with_issue_read(), NOW).map(|_| ()))
        .unwrap();
    store
        .transact(|tx| {
            assert_eq!(tx.execution(&eid)?.unwrap().state, ExecutionState::Ready);
            Ok(())
        })
        .unwrap();
    // A later read showing changed content stops the live writer for
    // repair — a live Execution never runs on a stale spec, and the pause
    // lands only after writer-stop proof (lifecycle.md).
    workloop_core::work::handle_observation(
        &store,
        &config_with_issue_read(),
        &read("rev-2", "digest-2", IssueState::Open),
        NOW,
    )
    .unwrap();
    store
        .transact(|tx| {
            let e = tx.execution(&eid)?.unwrap();
            assert_eq!(
                e.state,
                ExecutionState::Stopping,
                "an active Execution stops the writer before pausing"
            );
            assert_eq!(e.desired_action, Some(DesiredAction::Pause));
            assert_eq!(
                e.repair_prerequisites,
                vec![RepairPrerequisite::SpecReapproval]
            );
            Ok(())
        })
        .unwrap();
    // Writer-stop proof settles the Execution to paused, releasing the
    // slot while keeping the recorded continuation.
    workloop_core::work::handle_observation(
        &store,
        &config_with_issue_read(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(eid.clone()),
            fact: ObservationFact::ProcessState {
                invocation_id: InvocationId("inv-gate".into()),
                process_identity: "1@1".into(),
                state: ProcessStateFact::Exited,
                exit_code: Some(0),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    store
        .transact(|tx| {
            let e = tx.execution(&eid)?.unwrap();
            assert_eq!(e.state, ExecutionState::Paused);
            assert_eq!(
                e.repair_prerequisites,
                vec![RepairPrerequisite::SpecReapproval]
            );
            assert!(
                e.pause_reason
                    .as_deref()
                    .is_some_and(|r| r.contains("source changed")),
                "the recorded repair reason survives the settle"
            );
            assert!(e.paused_since_unix_seconds.is_some());
            assert!(e.desired_action.is_none());
            assert_eq!(
                tx.slot_holders()?.len(),
                0,
                "the slot is released once writer safety is proven"
            );
            Ok(())
        })
        .unwrap();
}

/// Regression (acceptance): a capability the installation never
/// declared can never be satisfied — submit rejects, never degrades
/// the requirement.
#[test]
fn missing_declared_capability_rejects_submit() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut c = config();
    c.declared_capabilities
        .remove(&HostCapability::ReviewFindingsRead);
    let d = handle_command(&store, &c, &submit("k-cap"), NOW).unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::UnsupportedCapability);
}

/// Regression (acceptance): one Work owns a scoped source issue — a
/// second submission overlapping a live claim is refused and names the
/// owning Work.
#[test]
fn claimed_source_issue_rejects_the_overlap() {
    let store = SqliteStore::in_memory(1).unwrap();
    let source = |n: u64| SourceSnapshot {
        issue: issue(n),
        source_revision: "rev-1".into(),
        content_digest: "digest-1".into(),
    };
    let first = handle_command(
        &store,
        &config_with_issue_read(),
        &submit_with_sources("k-own", vec![source(7)]),
        NOW,
    )
    .unwrap();
    let (owner, _) = accepted_with_execution(&first);
    let second = handle_command(
        &store,
        &config_with_issue_read(),
        &submit_with_sources("k-overlap", vec![source(7)]),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&second), RejectionCode::Ineligible);
    match &second {
        CommandDecision::Rejected {
            current_work_id,
            evidence,
            ..
        } => {
            assert_eq!(current_work_id.as_ref(), Some(&owner));
            assert!(evidence.iter().any(|e| e.contains(&owner.0)));
        }
        _ => unreachable!(),
    }
    // The display number never participates in identity: naming the
    // same repository/issue id with a different or absent display number
    // still hits the existing claim.
    for (key, display) in [
        ("k-overlap-renumbered", Some(99)),
        ("k-overlap-nodisplay", None),
    ] {
        let renamed = SourceSnapshot {
            issue: IssueRef {
                repository: repo(),
                issue: IssueId::trusted("issue-7"),
                display_number: display,
            },
            source_revision: "rev-1".into(),
            content_digest: "digest-1".into(),
        };
        let d = handle_command(
            &store,
            &config_with_issue_read(),
            &submit_with_sources(key, vec![renamed]),
            NOW,
        )
        .unwrap();
        assert_eq!(
            reject_reason(&d),
            RejectionCode::Ineligible,
            "display_number {display:?} must not bypass the claim"
        );
    }
    // A different issue on the same repository is a distinct identity —
    // it submits cleanly.
    accepted(
        &handle_command(
            &store,
            &config_with_issue_read(),
            &submit_with_sources("k-other", vec![source(8)]),
            NOW,
        )
        .unwrap(),
    );
}

/// Regression (#326): an `issue_claims` row is a re-checkable marker,
/// never a permanent veto — a row whose owner holds no non-terminal
/// Execution is the residue a lost release write left behind: the
/// gate releases it in-transaction and never trusts it to refuse.
#[test]
fn a_stale_claim_is_released_not_trusted() {
    let store = SqliteStore::in_memory(2).unwrap();
    let source = |n: u64| SourceSnapshot {
        issue: issue(n),
        source_revision: "rev-1".into(),
        content_digest: "digest-1".into(),
    };
    let first = handle_command(
        &store,
        &config_with_issue_read(),
        &submit_with_sources("k-stale-owner", vec![source(11)]),
        NOW,
    )
    .unwrap();
    let (owner, owner_exec) = accepted_with_execution(&first);
    // The stale shape: the Execution is terminal but the claim row
    // its settle path should have released still names it — the
    // residue a crash between those writes leaves behind.
    force_state(&store, &owner_exec, ExecutionState::Failed);
    assert_eq!(
        store.transact(|tx| tx.issue_claim(&issue(11))).unwrap(),
        Some(owner.clone()),
        "the residue row still names the dead owner"
    );
    let second = handle_command(
        &store,
        &config_with_issue_read(),
        &submit_with_sources("k-fresh", vec![source(11)]),
        NOW,
    )
    .unwrap();
    let (new_owner, _) = accepted_with_execution(&second);
    assert_ne!(new_owner, owner);
    // The gate released the residue and re-claimed under the live
    // Work — the row now names the new owner, not the dead one.
    assert_eq!(
        store.transact(|tx| tx.issue_claim(&issue(11))).unwrap(),
        Some(new_owner)
    );
}

/// Regression (#326): a live claim still excludes — and the refusal
/// names the holder's current Execution state, so a triage-parked
/// claimant is told apart from live contention.
#[test]
fn a_live_refusal_names_the_holders_execution_state() {
    let store = SqliteStore::in_memory(1).unwrap();
    let source = |n: u64| SourceSnapshot {
        issue: issue(n),
        source_revision: "rev-1".into(),
        content_digest: "digest-1".into(),
    };
    let first = handle_command(
        &store,
        &config_with_issue_read(),
        &submit_with_sources("k-holder", vec![source(21)]),
        NOW,
    )
    .unwrap();
    let (_, holder_exec) = accepted_with_execution(&first);
    // Parked the way triage leaves a Work — non-terminal, so its
    // marker stays live.
    force_state(&store, &holder_exec, ExecutionState::Paused);
    let second = handle_command(
        &store,
        &config_with_issue_read(),
        &submit_with_sources("k-parked-overlap", vec![source(21)]),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&second), RejectionCode::Ineligible);
    match &second {
        CommandDecision::Rejected { evidence, .. } => assert!(
            evidence.iter().any(|e| e.contains("(execution paused)")),
            "the refusal must name the holder's live state: {evidence:?}"
        ),
        _ => unreachable!(),
    }
}

/// Regression (#326): a claim-conflict refusal is a bounded
/// re-checkable condition — never persisted for replay — so the
/// identical resubmission after the marker freed is decided fresh,
/// not replayed as a stale rejection.
#[test]
fn a_claim_refusal_is_rechecked_never_replayed() {
    let store = SqliteStore::in_memory(2).unwrap();
    let source = |n: u64| SourceSnapshot {
        issue: issue(n),
        source_revision: "rev-1".into(),
        content_digest: "digest-1".into(),
    };
    let first = handle_command(
        &store,
        &config_with_issue_read(),
        &submit_with_sources("k-recheck-owner", vec![source(31)]),
        NOW,
    )
    .unwrap();
    let (owner, owner_exec) = accepted_with_execution(&first);
    let refused = handle_command(
        &store,
        &config_with_issue_read(),
        &submit_with_sources("k-recheck", vec![source(31)]),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&refused), RejectionCode::Ineligible);
    // No persisted decision under the refusal's key — a saved
    // rejection would freeze the marker's verdict past the marker's
    // own death.
    assert!(
        store
            .transact_deferred(|tx| tx.stored_decision(
                &Origin("cli".into()),
                &actor(),
                "k-recheck"
            ))
            .unwrap()
            .is_none(),
        "a claim-conflict refusal must never persist for replay"
    );
    // The marker frees the way residue does: the owner's Execution
    // went terminal and the release write never reached the row.
    force_state(&store, &owner_exec, ExecutionState::Failed);
    // The identical resubmission is re-decided — admitted, the stale
    // residue released in-transaction, never replayed as refused.
    let retried = handle_command(
        &store,
        &config_with_issue_read(),
        &submit_with_sources("k-recheck", vec![source(31)]),
        NOW,
    )
    .unwrap();
    let (new_owner, _) = accepted_with_execution(&retried);
    assert_ne!(new_owner, owner);
}

/// Regression (#326): a grouped submission resolves every member's
/// marker — one live claim refuses the whole group and the refusal
/// names each claimed member with its holder; a group whose claimed
/// members are all stale residue is admitted.
#[test]
fn a_grouped_submit_names_every_live_claim() {
    let store = SqliteStore::in_memory(4).unwrap();
    let source = |n: u64| SourceSnapshot {
        issue: issue(n),
        source_revision: "rev-1".into(),
        content_digest: "digest-1".into(),
    };
    let (owner_a, _) = accepted_with_execution(
        &handle_command(
            &store,
            &config_with_issue_read(),
            &submit_with_sources("k-grp-a", vec![source(41)]),
            NOW,
        )
        .unwrap(),
    );
    let (owner_b, _) = accepted_with_execution(
        &handle_command(
            &store,
            &config_with_issue_read(),
            &submit_with_sources("k-grp-b", vec![source(42)]),
            NOW,
        )
        .unwrap(),
    );
    let refused = handle_command(
        &store,
        &config_with_issue_read(),
        &submit_with_sources("k-group", vec![source(41), source(42), source(43)]),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&refused), RejectionCode::Ineligible);
    match &refused {
        CommandDecision::Rejected { evidence, .. } => {
            assert!(
                evidence
                    .iter()
                    .any(|e| e.contains("issue-41") && e.contains(&owner_a.0)),
                "each claimed member is named with its holder: {evidence:?}"
            );
            assert!(
                evidence
                    .iter()
                    .any(|e| e.contains("issue-42") && e.contains(&owner_b.0)),
                "each claimed member is named with its holder: {evidence:?}"
            );
        }
        _ => unreachable!(),
    }
}

/// Regression (#326): the grouped gate re-checks each member's marker
/// the same way — a group whose only claimed member is stale residue
/// is admitted and the residue released.
#[test]
fn a_group_with_only_stale_claims_is_admitted() {
    let store = SqliteStore::in_memory(2).unwrap();
    let source = |n: u64| SourceSnapshot {
        issue: issue(n),
        source_revision: "rev-1".into(),
        content_digest: "digest-1".into(),
    };
    let (_, owner_exec) = accepted_with_execution(
        &handle_command(
            &store,
            &config_with_issue_read(),
            &submit_with_sources("k-grp-stale", vec![source(51)]),
            NOW,
        )
        .unwrap(),
    );
    force_state(&store, &owner_exec, ExecutionState::Failed);
    let group = handle_command(
        &store,
        &config_with_issue_read(),
        &submit_with_sources("k-group-fresh", vec![source(51), source(52)]),
        NOW,
    )
    .unwrap();
    accepted(&group);
}

/// Regression (#326): retry re-checks the Work's claim rows too — a
/// failed Execution whose release write never reached its claim row
/// leaves residue that must be released in-transaction, never wedged
/// on by the successor's `InsertIssueClaims`.
#[test]
fn retry_rechecks_and_releases_stale_self_claims() {
    let store = SqliteStore::in_memory(1).unwrap();
    let source = |n: u64| SourceSnapshot {
        issue: issue(n),
        source_revision: "rev-1".into(),
        content_digest: "digest-1".into(),
    };
    let (work_id, e1) = accepted_with_execution(
        &handle_command(
            &store,
            &config_with_issue_read(),
            &submit_with_sources("k-retry-claim", vec![source(61)]),
            NOW,
        )
        .unwrap(),
    );
    force_state(&store, &e1, ExecutionState::Failed);
    // The stale shape: E1's claim release never reached the row —
    // `issue_key` is the primary key, so an un-released residue would
    // wedge the successor's re-claim on a constraint.
    assert_eq!(
        store.transact(|tx| tx.issue_claim(&issue(61))).unwrap(),
        Some(work_id.clone()),
        "the residue row still names this Work"
    );
    let d = handle_command(
        &store,
        &config_with_issue_read(),
        &req(
            "k-retry",
            CommandBody::Retry {
                work_id: work_id.clone(),
                expected_work_version: 1,
                expected_execution_id: e1.clone(),
            },
        ),
        NOW,
    )
    .unwrap();
    let (_, e2) = accepted_with_execution(&d);
    // The residue was released and re-claimed under the same Work —
    // the row is still held, by the still-live owner.
    assert_eq!(
        store.transact(|tx| tx.issue_claim(&issue(61))).unwrap(),
        Some(work_id)
    );
    assert_ne!(e2, e1);
}

/// Regression (upgrade): claims and immutable membership rows
/// persisted before host canonicalization carry the raw endpoint
/// spelling (`https://api.github.com`). An upgraded store must still
/// enforce one-Issue-one-claim — the reads match the canonical
/// identity, not the stored key bytes.
#[test]
fn legacy_endpoint_spelling_still_hits_the_claim() {
    let dir = temp_root("legacy-claim-spelling");
    let db = dir.join("store.db");
    let store = SqliteStore::open(&db, 1).unwrap();
    let source = |host: &str| SourceSnapshot {
        issue: IssueRef {
            repository: RepositoryRef::new(
                HostInstanceId::trusted(host),
                RepositoryId::trusted("owner/repo"),
            ),
            issue: IssueId::trusted("issue-1"),
            display_number: Some(1),
        },
        source_revision: "rev-1".into(),
        content_digest: "digest-1".into(),
    };
    let canonical_issue = || IssueRef {
        repository: RepositoryRef::new(
            HostInstanceId::trusted("github.com"),
            RepositoryId::trusted("owner/repo"),
        ),
        issue: IssueId::trusted("issue-1"),
        display_number: Some(1),
    };
    // Admission canonicalizes the endpoint spelling into the
    // `github.com` host instance; the claim lands under it.
    let first = handle_command(
        &store,
        &config_with_issue_read(),
        &submit_with_sources("k-legacy-first", vec![source("https://api.github.com")]),
        NOW,
    )
    .unwrap();
    let (owner, _) = accepted_with_execution(&first);

    // Rewrite the identity rows to the pre-canonicalization spelling,
    // exactly as a store written before this change persists them.
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        for table in ["issue_claims", "work_issue_refs"] {
            conn.execute(
                &format!(
                    "UPDATE {table} SET issue_key = REPLACE(issue_key, 'github.com', \
                     'https://api.github.com'), issue = REPLACE(issue, 'github.com', \
                     'https://api.github.com')"
                ),
                [],
            )
            .unwrap();
        }
    }

    // The tolerant claim read still finds the legacy row: a new
    // submission for the same Issue is refused, naming the owner.
    let second = handle_command(
        &store,
        &config_with_issue_read(),
        &submit_with_sources("k-legacy-second", vec![source("github.com")]),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&second), RejectionCode::Ineligible);
    match &second {
        CommandDecision::Rejected {
            current_work_id, ..
        } => assert_eq!(current_work_id.as_ref(), Some(&owner)),
        _ => unreachable!(),
    }

    // The intake owner reads see the same identity: membership matches
    // the canonical request issue and reports the canonical host.
    store
        .transact(|tx| {
            let owned = tx.intake_owned_issues()?;
            assert_eq!(owned.len(), 1);
            assert_eq!(owned[0].repository.host.as_str(), "github.com");
            let owners = tx.intake_source_owners(&[canonical_issue()])?;
            assert_eq!(owners.len(), 1);
            assert_eq!(owners[0].work_id, owner);
            assert_eq!(owners[0].issue.repository.host.as_str(), "github.com");
            let claim = tx.issue_claim(&canonical_issue())?;
            assert_eq!(claim.as_ref(), Some(&owner));
            Ok(())
        })
        .unwrap();
}

/// Regression: the publish chain advances on the receipt alone — an
/// applied `push_ref` receipt records the `open_change_request` intent
/// without the supervisor re-emitting artifact or process evidence.
#[test]
fn an_applied_push_receipt_records_the_next_stage_intent() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("pc1"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Waiting);
    let mut invocation = recorded_invocation(&e1, "pc1-coding");
    invocation.state = InvocationState::Done;
    invocation.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }];
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation {
                invocation: invocation.clone(),
            },
            Effect::InsertInvocation {
                invocation: recorded_check_invocation(&e1, "pc1-check"),
            },
            Effect::InsertObservation {
                observation: check_exit_observation(&e1, "pc1-check"),
            },
        ],
    );
    let emit = |fact: ObservationFact| {
        workloop_core::work::handle_observation(
            &store,
            &config(),
            &Observation {
                delivery: None,
                subject_work_id: Some(w.clone()),
                subject_execution_id: Some(e1.clone()),
                fact,
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    };
    emit(ObservationFact::CapabilityReport {
        host: host(),
        capabilities: vec![
            CapabilityEntry {
                capability: HostCapability::PushRef,
                support: CapabilityState::Supported,
                authorization: CapabilityState::Authorized,
            },
            CapabilityEntry {
                capability: HostCapability::ChangeRequestCreate,
                support: CapabilityState::Supported,
                authorization: CapabilityState::Authorized,
            },
        ],
    });
    // Evidence lands: the stage-1 push intent is recorded.
    emit(ObservationFact::Artifact {
        invocation_id: invocation.id.clone(),
        required_artifact: "artifact.json".into(),
        state: ArtifactFact::Present {
            digest: "artifact-digest".into(),
        },
    });
    let push_id = store
        .transact(|tx| {
            let intents = tx.action_intents()?;
            let push = intents
                .iter()
                .find(|i| matches!(i.action, HostAction::PushRef { .. }))
                .expect("stage-1 push intent recorded");
            assert_eq!(push.status, HostActionStatus::Pending);
            assert!(
                !intents
                    .iter()
                    .any(|i| matches!(i.action, HostAction::OpenChangeRequest { .. })),
                "no open intent before the push lands"
            );
            Ok(push.action_id.clone())
        })
        .unwrap();
    // The applied receipt alone advances the chain to stage 2.
    emit(ObservationFact::HostActionResult {
        action_id: push_id,
        authenticated_actor: Some(publisher()),
        status: HostActionStatus::Applied,
        effects: vec![NormalizedEffectFact::RefPublished {
            repository: repo(),
            branch: format!("work/{}", w.0),
            produced: rev("artifact-digest"),
            observed: rev("artifact-digest"),
            relation: RefRelation::Equal,
        }],
    });
    store
        .transact(|tx| {
            let intents = tx.action_intents()?;
            let open = intents
                .iter()
                .find(|i| matches!(i.action, HostAction::OpenChangeRequest { .. }))
                .expect("the receipt recorded the open intent");
            assert_eq!(open.status, HostActionStatus::Pending);
            let HostAction::OpenChangeRequest { title, body, .. } = &open.action else {
                unreachable!();
            };
            assert_eq!(title, "do the thing");
            assert_eq!(
                body,
                &format!(
                    "## Intent\n\ndo the thing\n\n## Required checks\n\n- ci\n\nwork: {}",
                    w.0
                )
            );
            Ok(())
        })
        .unwrap();
}

/// Regression (#576): a `retired` `open_change_request` intent left by
/// a dead lineage is a tombstone, never an outstanding attempt — the
/// stage gate counts only `pending`/`unknown` as outstanding, so the
/// publish lane mints a fresh open instead of waiting forever for a
/// receipt that can never arrive.
#[test]
fn a_retired_open_intent_does_not_wedge_the_publish_lane() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("pr1"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Waiting);
    let mut invocation = recorded_invocation(&e1, "pr1-coding");
    invocation.state = InvocationState::Done;
    invocation.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }];
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation {
                invocation: invocation.clone(),
            },
            Effect::InsertInvocation {
                invocation: recorded_check_invocation(&e1, "pr1-check"),
            },
            Effect::InsertObservation {
                observation: check_exit_observation(&e1, "pr1-check"),
            },
            // The dead lineage's stranded open intent — retired when
            // its owning Execution ended, unreconcilable ever after.
            Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-dead-open".into(),
                    work_id: w.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: publisher(),
                    action: HostAction::OpenChangeRequest {
                        source_branch: format!("work/{}", w.0),
                        target_branch: "main".into(),
                        title: "change".into(),
                        body: String::new(),
                    },
                    payload_digest: "test".into(),
                    status: HostActionStatus::Retired {
                        reason: "execution_terminal".into(),
                    },
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq: 0,
                },
            },
        ],
    );
    let emit = |fact: ObservationFact| {
        workloop_core::work::handle_observation(
            &store,
            &config(),
            &Observation {
                delivery: None,
                subject_work_id: Some(w.clone()),
                subject_execution_id: Some(e1.clone()),
                fact,
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    };
    emit(ObservationFact::CapabilityReport {
        host: host(),
        capabilities: vec![
            CapabilityEntry {
                capability: HostCapability::PushRef,
                support: CapabilityState::Supported,
                authorization: CapabilityState::Authorized,
            },
            CapabilityEntry {
                capability: HostCapability::ChangeRequestCreate,
                support: CapabilityState::Supported,
                authorization: CapabilityState::Authorized,
            },
        ],
    });
    emit(ObservationFact::Artifact {
        invocation_id: invocation.id.clone(),
        required_artifact: "artifact.json".into(),
        state: ArtifactFact::Present {
            digest: "artifact-digest".into(),
        },
    });
    let push_id = store
        .transact(|tx| {
            let intents = tx.action_intents()?;
            intents
                .iter()
                .find(|i| matches!(i.action, HostAction::PushRef { .. }))
                .map(|i| i.action_id.clone())
                .ok_or_else(|| StoreError::Internal {
                    detail: "stage-1 push intent recorded".into(),
                })
        })
        .unwrap();
    // The applied receipt advances the chain past the tombstone: a
    // fresh `pending` open intent mints beside it.
    emit(ObservationFact::HostActionResult {
        action_id: push_id,
        authenticated_actor: Some(publisher()),
        status: HostActionStatus::Applied,
        effects: vec![NormalizedEffectFact::RefPublished {
            repository: repo(),
            branch: format!("work/{}", w.0),
            produced: rev("artifact-digest"),
            observed: rev("artifact-digest"),
            relation: RefRelation::Equal,
        }],
    });
    store
        .transact(|tx| {
            let intents = tx.action_intents()?;
            let fresh = intents
                .iter()
                .find(|i| {
                    matches!(i.action, HostAction::OpenChangeRequest { .. })
                        && i.action_id != "act-dead-open"
                })
                .expect("the lane re-minted the open past the tombstone");
            assert_eq!(fresh.status, HostActionStatus::Pending);
            Ok(())
        })
        .unwrap();
}

/// Regression pin (#576): the same tombstone at stage 1 — a `retired`
/// `push_ref` intent is not outstanding evidence either. The stage's
/// per-status match falls `retired` through to the republish arm and
/// mints a fresh push, symmetric with the open stage's gate.
#[test]
fn a_retired_push_intent_does_not_wedge_the_publish_lane() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("pr2"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Waiting);
    let mut invocation = recorded_invocation(&e1, "pr2-coding");
    invocation.state = InvocationState::Done;
    invocation.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }];
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation {
                invocation: invocation.clone(),
            },
            Effect::InsertInvocation {
                invocation: recorded_check_invocation(&e1, "pr2-check"),
            },
            Effect::InsertObservation {
                observation: check_exit_observation(&e1, "pr2-check"),
            },
            // The dead lineage's stranded push intent — retired when
            // its owning Execution ended, for the same produced
            // revision this lane still owes.
            Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-dead-push".into(),
                    work_id: w.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: publisher(),
                    action: HostAction::PushRef {
                        branch: format!("work/{}", w.0),
                        produced: rev("artifact-digest"),
                        expected_prior: None,
                    },
                    payload_digest: "test".into(),
                    status: HostActionStatus::Retired {
                        reason: "execution_terminal".into(),
                    },
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq: 0,
                },
            },
        ],
    );
    let emit = |fact: ObservationFact| {
        workloop_core::work::handle_observation(
            &store,
            &config(),
            &Observation {
                delivery: None,
                subject_work_id: Some(w.clone()),
                subject_execution_id: Some(e1.clone()),
                fact,
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    };
    emit(ObservationFact::CapabilityReport {
        host: host(),
        capabilities: vec![
            CapabilityEntry {
                capability: HostCapability::PushRef,
                support: CapabilityState::Supported,
                authorization: CapabilityState::Authorized,
            },
            CapabilityEntry {
                capability: HostCapability::ChangeRequestCreate,
                support: CapabilityState::Supported,
                authorization: CapabilityState::Authorized,
            },
        ],
    });
    emit(ObservationFact::Artifact {
        invocation_id: invocation.id.clone(),
        required_artifact: "artifact.json".into(),
        state: ArtifactFact::Present {
            digest: "artifact-digest".into(),
        },
    });
    store
        .transact(|tx| {
            let intents = tx.action_intents()?;
            let fresh = intents
                .iter()
                .find(|i| {
                    matches!(i.action, HostAction::PushRef { .. }) && i.action_id != "act-dead-push"
                })
                .expect("the lane re-minted the push past the tombstone");
            assert_eq!(fresh.status, HostActionStatus::Pending);
            Ok(())
        })
        .unwrap();
}

/// The write drain's admission gate re-reads the intent inside its
/// commit transaction: a receipt settled since the drain's snapshot is
/// never clobbered by a tombstone or an attempt mark, `pending` under
/// a terminal Execution tombstones `retired`, and `unknown` is never
/// tombstoned — only refused the re-attempt (#576).
#[test]
fn the_write_gate_never_clobbers_a_settled_intent() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("gt1"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Waiting);
    let insert = |action_id: &str, status: HostActionStatus| {
        apply_effects(
            &store,
            &[Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: action_id.into(),
                    work_id: w.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: publisher(),
                    action: HostAction::PushRef {
                        branch: format!("work/{}", w.0),
                        produced: rev("artifact-digest"),
                        expected_prior: None,
                    },
                    payload_digest: "test".into(),
                    status,
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq: 0,
                },
            }],
        );
    };
    let status_of = |action_id: &str| {
        store
            .transact(|tx| {
                Ok(tx
                    .action_intents()?
                    .into_iter()
                    .find(|i| i.action_id == action_id)
                    .map(|i| i.status))
            })
            .unwrap()
            .expect("intent exists")
    };

    // Live Execution: an unmarked pending proceeds; marking records
    // `unknown{attempt_started}`; the marked intent still proceeds on
    // the re-check but is never re-marked.
    insert("act-pending", HostActionStatus::Pending);
    assert_eq!(
        gate_intent_write(&store, &w, "act-pending", false).unwrap(),
        IntentWriteGate::Proceed
    );
    assert_eq!(status_of("act-pending"), HostActionStatus::Pending);
    assert_eq!(
        gate_intent_write(&store, &w, "act-pending", true).unwrap(),
        IntentWriteGate::Proceed
    );
    assert_eq!(
        status_of("act-pending"),
        HostActionStatus::Unknown {
            reason: "attempt_started".into()
        }
    );
    assert_eq!(
        gate_intent_write(&store, &w, "act-pending", true).unwrap(),
        IntentWriteGate::Proceed
    );
    assert_eq!(
        status_of("act-pending"),
        HostActionStatus::Unknown {
            reason: "attempt_started".into()
        },
        "the re-check never rewrites a settled-or-marked status"
    );

    // Settled intents resolve without a write — a receipt that landed
    // since the drain's snapshot is never clobbered.
    for (action_id, status) in [
        ("act-applied", HostActionStatus::Applied),
        (
            "act-failed",
            HostActionStatus::Failed {
                reason: "denied".into(),
            },
        ),
        (
            "act-retired",
            HostActionStatus::Retired {
                reason: "execution_terminal".into(),
            },
        ),
    ] {
        insert(action_id, status.clone());
        for mark in [false, true] {
            assert_eq!(
                gate_intent_write(&store, &w, action_id, mark).unwrap(),
                IntentWriteGate::Resolve,
                "{action_id} mark={mark}"
            );
            assert_eq!(status_of(action_id), status, "{action_id} mark={mark}");
        }
    }

    // Under a terminal latest Execution a pending intent tombstones
    // `retired`; an unknown intent is refused but never tombstoned.
    insert("act-dead-pending", HostActionStatus::Pending);
    insert(
        "act-dead-unknown",
        HostActionStatus::Unknown {
            reason: "response lost".into(),
        },
    );
    force_state(&store, &e1, ExecutionState::Failed);
    assert_eq!(
        gate_intent_write(&store, &w, "act-dead-pending", false).unwrap(),
        IntentWriteGate::Resolve
    );
    assert_eq!(
        status_of("act-dead-pending"),
        HostActionStatus::Retired {
            reason: "execution_terminal".into()
        }
    );
    assert_eq!(
        gate_intent_write(&store, &w, "act-dead-unknown", false).unwrap(),
        IntentWriteGate::Resolve
    );
    assert_eq!(
        status_of("act-dead-unknown"),
        HostActionStatus::Unknown {
            reason: "response lost".into()
        },
        "a possibly-landed effect stays reconcilable — never retired"
    );
}
#[test]
fn the_push_intent_names_the_acknowledged_produced_commit() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ph1"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Waiting);
    let mut invocation = recorded_invocation(&e1, "ph1-coding");
    invocation.state = InvocationState::Done;
    invocation.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }];
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation {
                invocation: invocation.clone(),
            },
            Effect::InsertInvocation {
                invocation: recorded_check_invocation(&e1, "ph1-check"),
            },
            Effect::InsertObservation {
                observation: check_exit_observation(&e1, "ph1-check"),
            },
            // The durable handoff names the produced commit — the
            // object `push_ref` must target.
            Effect::UpsertHandoff {
                handoff: ArtifactHandoff {
                    artifact_id: "ph1-coding/artifact.json".into(),
                    invocation_id: invocation.id.clone(),
                    request_id: invocation.request_id.clone(),
                    work_id: w.clone(),
                    execution_id: e1.clone(),
                    base: "base-sha".into(),
                    produced: Some("produced-commit".into()),
                    manifest_digest: Some("manifest-digest".into()),
                    state: HandoffState::Acknowledged,
                    invalid_reason: None,
                    attempt: 0,
                    verification_placement: None,
                    recorded_seq: 0,
                },
                expected_seq: 0,
            },
        ],
    );
    let emit = |fact: ObservationFact| {
        handle_observation(
            &store,
            &config(),
            &Observation {
                delivery: None,
                subject_work_id: Some(w.clone()),
                subject_execution_id: Some(e1.clone()),
                fact,
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    };
    emit(ObservationFact::CapabilityReport {
        host: host(),
        capabilities: vec![
            CapabilityEntry {
                capability: HostCapability::PushRef,
                support: CapabilityState::Supported,
                authorization: CapabilityState::Authorized,
            },
            CapabilityEntry {
                capability: HostCapability::ChangeRequestCreate,
                support: CapabilityState::Supported,
                authorization: CapabilityState::Authorized,
            },
        ],
    });
    emit(ObservationFact::Artifact {
        invocation_id: invocation.id.clone(),
        required_artifact: "artifact.json".into(),
        state: ArtifactFact::Present {
            digest: "artifact-digest".into(),
        },
    });
    store
        .transact(|tx| {
            let intents = tx.action_intents()?;
            let produced = intents
                .iter()
                .find_map(|i| match &i.action {
                    HostAction::PushRef { produced, .. } => Some(produced.object.clone()),
                    _ => None,
                })
                .expect("stage-1 push intent recorded");
            assert_eq!(
                produced, "produced-commit",
                "the push targets the produced commit, not the artifact digest"
            );
            Ok(())
        })
        .unwrap();
}

/// Publication waits for the produced commit to be durable: an
/// artifact fact lands while the handoff is still unacknowledged, so
/// no push intent records; the acknowledgement's claim check is the
/// wake that re-drives the stage.
#[test]
fn publication_waits_for_the_acknowledged_produced_commit() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ph2"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Waiting);
    let mut invocation = recorded_invocation(&e1, "ph2-coding");
    invocation.state = InvocationState::Done;
    invocation.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }];
    let handoff = |state: HandoffState| Effect::UpsertHandoff {
        handoff: ArtifactHandoff {
            artifact_id: "ph2-coding/artifact.json".into(),
            invocation_id: invocation.id.clone(),
            request_id: invocation.request_id.clone(),
            work_id: w.clone(),
            execution_id: e1.clone(),
            base: "base-sha".into(),
            produced: Some("produced-commit".into()),
            manifest_digest: Some("manifest-digest".into()),
            state,
            invalid_reason: None,
            attempt: 0,
            verification_placement: None,
            recorded_seq: 0,
        },
        expected_seq: 0,
    };
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation {
                invocation: invocation.clone(),
            },
            Effect::InsertInvocation {
                invocation: recorded_check_invocation(&e1, "ph2-check"),
            },
            Effect::InsertObservation {
                observation: check_exit_observation(&e1, "ph2-check"),
            },
            // Imported but not yet acknowledged: the produced commit
            // is quarantined, not yet durable under its artifact ref.
            handoff(HandoffState::Imported),
        ],
    );
    let emit = |fact: ObservationFact| {
        handle_observation(
            &store,
            &config(),
            &Observation {
                delivery: None,
                subject_work_id: Some(w.clone()),
                subject_execution_id: Some(e1.clone()),
                fact,
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    };
    emit(ObservationFact::CapabilityReport {
        host: host(),
        capabilities: vec![CapabilityEntry {
            capability: HostCapability::PushRef,
            support: CapabilityState::Supported,
            authorization: CapabilityState::Authorized,
        }],
    });
    emit(ObservationFact::Artifact {
        invocation_id: invocation.id.clone(),
        required_artifact: "artifact.json".into(),
        state: ArtifactFact::Present {
            digest: "artifact-digest".into(),
        },
    });
    assert!(
        store
            .transact(|tx| Ok(tx
                .action_intents()?
                .iter()
                .all(|i| !matches!(i.action, HostAction::PushRef { .. }))))
            .unwrap(),
        "no push intent before the produced commit is durable"
    );
    // The handoff acknowledges; its claim check re-drives the stage.
    apply_effects(&store, &[handoff(HandoffState::Acknowledged)]);
    emit(ObservationFact::ClaimedHeadCheck {
        invocation_id: invocation.id.clone(),
        artifact_id: "ph2-coding/artifact.json".into(),
        claimed: "produced-commit".into(),
        produced: "produced-commit".into(),
        agrees: true,
    });
    store
        .transact(|tx| {
            let intents = tx.action_intents()?;
            let produced = intents
                .iter()
                .find_map(|i| match &i.action {
                    HostAction::PushRef { produced, .. } => Some(produced.object.clone()),
                    _ => None,
                })
                .expect("the claim check re-drove publication");
            assert_eq!(produced, "produced-commit");
            Ok(())
        })
        .unwrap();
}

/// `seal_review` carrying content digests — the review-origin fix path
/// binds only digest-carrying occurrences.
fn seal_review_digested(store: &SqliteStore, work_id: &WorkId, head: &str, source_keys: &[&str]) {
    workloop_core::work::handle_observation(
        store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::Review {
                target: target(head),
                source: "reviewer".into(),
                source_revision: None,
                completeness: Completeness::Complete,
                occurrences: source_keys
                    .iter()
                    .map(|key| OccurrenceInput {
                        source_key: key.to_string(),
                        content_digest: Some(format!("digest-{key}")),
                        severity: None,
                        position: None,
                        thread_id: None,
                        summary: None,
                        disposition: None,
                    })
                    .collect(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}

/// Record an acknowledged produced commit the publish chain never
/// carried — the judged fix's output an unpushed `push_ref` left
/// behind (#589).
fn acknowledge_unpublished_produced(
    store: &SqliteStore,
    work_id: &WorkId,
    eid: &ExecutionId,
    invocation_id: &str,
    produced_object: &str,
) {
    let mut invocation = recorded_invocation(eid, invocation_id);
    invocation.state = InvocationState::Done;
    invocation.role = InvocationRole::Fix;
    invocation.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }];
    apply_effects(
        store,
        &[
            Effect::InsertInvocation {
                invocation: invocation.clone(),
            },
            Effect::UpsertHandoff {
                handoff: ArtifactHandoff {
                    artifact_id: format!("{invocation_id}/artifact.json"),
                    invocation_id: invocation.id.clone(),
                    request_id: invocation.request_id.clone(),
                    work_id: work_id.clone(),
                    execution_id: eid.clone(),
                    base: "base-sha".into(),
                    produced: Some(produced_object.into()),
                    manifest_digest: Some("manifest-digest".into()),
                    state: HandoffState::Acknowledged,
                    invalid_reason: None,
                    attempt: 0,
                    verification_placement: None,
                    recorded_seq: 0,
                },
                expected_seq: 0,
            },
        ],
    );
}

fn authorize_push_ref(store: &SqliteStore, work_id: &WorkId, eid: &ExecutionId) {
    handle_observation(
        store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: Some(eid.clone()),
            fact: ObservationFact::CapabilityReport {
                host: host(),
                capabilities: vec![CapabilityEntry {
                    capability: HostCapability::PushRef,
                    support: CapabilityState::Supported,
                    authorization: CapabilityState::Authorized,
                }],
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}

/// Seed `next_role` like `admit_judged_role` but return the admission
/// result — the wedge mint is expected to hold, not admit.
fn try_admit_judged_role(
    store: &SqliteStore,
    config: &WorkloopConfig,
    eid: &ExecutionId,
    role: InvocationRole,
) -> Option<Execution> {
    let mut seeded = read_execution(store, eid);
    seeded.next_role = Some(role);
    apply_effects(
        store,
        &[Effect::UpdateExecution {
            execution: seeded.clone(),
            expected_state: seeded.state.clone(),
        }],
    );
    store
        .transact(|tx| workloop_core::work::admit_queued(tx, config, eid, NOW))
        .unwrap()
}

/// Issue #589: a judged fix invocation's produced commit stayed
/// unpublished — no `push_ref` was ever minted — so the follow-on fix
/// mint reached the `request.head_stale` refusal and every `resume`
/// re-minted it. The admission seam now detects the unpublished
/// produced head, binds the republish intent, and parks the mint on
/// the recorded effect's resolution.
#[test]
fn a_fix_mint_on_an_unpublished_produced_head_binds_the_republish_intent() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config, &submit("up1"), NOW).unwrap());
    // The accepted head h1 is published; the judged fix produced p2
    // which the publish chain never carried.
    seed_change(&store, &w, "h1", NOW);
    seal_review_digested(&store, &w, "h1", &["f1"]);
    accepted(
        &handle_command(
            &store,
            &config,
            &judge_request(&store, "up2", &w, 2, "h1", FindingChoice::Fix),
            NOW,
        )
        .unwrap(),
    );
    acknowledge_unpublished_produced(&store, &w, &e1, "up1-fix", "p2");
    authorize_push_ref(&store, &w, &e1);

    let admitted = try_admit_judged_role(&store, &config, &e1, InvocationRole::Fix);
    assert!(admitted.is_none(), "the mint holds on the unpublished head");

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    let pause = e.pause_reason.expect("the park records its reason");
    assert!(
        pause.contains("p2"),
        "the attention names the unpublished head: {pause}"
    );
    let (intents, requests) = store
        .transact(|tx| Ok((tx.action_intents()?, tx.pending_requests()?)))
        .unwrap();
    let push = intents
        .iter()
        .find(|i| {
            matches!(&i.action, HostAction::PushRef { produced, .. } if produced.object == "p2")
        })
        .expect("the republish intent is bound at mint time");
    match &push.action {
        HostAction::PushRef { branch, .. } => {
            assert_eq!(branch, &format!("work/{}", w.0));
        }
        _ => unreachable!(),
    }
    assert!(
        requests.is_empty(),
        "no fix request reaches dispatch while the head is unpublished"
    );
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::EffectResolution {
            action_id: push.action_id.clone(),
        }],
        "the lane holds on the recorded effect's resolution, so a \
         resume before it lands is refused instead of re-minting"
    );
    assert!(
        store
            .transact(|tx| Ok(tx.recovery_intents()?.iter().any(|i| {
                i.execution_id.as_ref() == Some(&e1)
                    && i.kind == "requeue"
                    && i.state == RecoveryIntentState::Pending
            })))
            .unwrap(),
        "the recorded requeue waits for the prerequisite"
    );
}

/// The unpublished-head hold is scoped to the mints that would refuse
/// `request.head_stale`: a fix without a live review origin — no
/// judged round selects a `fix` disposition — binds mechanical or
/// conflict evidence and mints without the produced-head check.
#[test]
fn a_fix_without_a_review_origin_still_mints_on_an_unpublished_head() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config, &submit("up3"), NOW).unwrap());
    seed_change(&store, &w, "h1", NOW);
    seal_review_digested(&store, &w, "h1", &["f1"]);
    accepted(
        &handle_command(
            &store,
            &config,
            &judge_request(&store, "up4", &w, 2, "h1", FindingChoice::Dismiss),
            NOW,
        )
        .unwrap(),
    );
    acknowledge_unpublished_produced(&store, &w, &e1, "up3-fix", "p2");
    authorize_push_ref(&store, &w, &e1);

    let admitted = try_admit_judged_role(&store, &config, &e1, InvocationRole::Fix);
    assert!(
        admitted.is_some(),
        "a fix with no `fix` disposition never reaches the produced-head check"
    );
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].role, InvocationRole::Fix);
}

/// Issue #589, Review arm: a lane/converge Review mint on an
/// unpublished produced head parks on the republish the same way —
/// the wire target check applies to every non-adopted Review.
#[test]
fn a_review_mint_on_an_unpublished_produced_head_binds_the_republish_intent() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config, &submit("up5"), NOW).unwrap());
    seed_change(&store, &w, "h1", NOW);
    acknowledge_unpublished_produced(&store, &w, &e1, "up5-fix", "p2");
    authorize_push_ref(&store, &w, &e1);

    let admitted = try_admit_judged_role(&store, &config, &e1, InvocationRole::Review);
    assert!(admitted.is_none(), "the mint holds on the unpublished head");

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert!(
        e.pause_reason.as_deref().is_some_and(|p| p.contains("p2")),
        "the attention names the unpublished head"
    );
    let intents = store.transact(|tx| tx.action_intents()).unwrap();
    assert!(
        intents.iter().any(|i| {
            matches!(&i.action, HostAction::PushRef { produced, .. } if produced.object == "p2")
        }),
        "the republish intent is bound at mint time"
    );
}

/// Record a `push_ref` intent for `produced` and deliver its definitive
/// failure receipt — the durable state the #589 republish hold
/// re-decides on. The receipt is the transport account's single
/// charger.
fn fail_push_ref(
    store: &SqliteStore,
    work_id: &WorkId,
    eid: &ExecutionId,
    action_id: &str,
    produced: &str,
) {
    store
        .transact(|tx| {
            let created_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: action_id.into(),
                    work_id: work_id.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: publisher(),
                    action: HostAction::PushRef {
                        branch: format!("work/{}", work_id.0),
                        produced: rev(produced),
                        expected_prior: None,
                    },
                    payload_digest: "test".into(),
                    status: HostActionStatus::Pending,
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq,
                },
            })
        })
        .unwrap();
    workloop_core::work::handle_observation(
        store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: Some(eid.clone()),
            fact: ObservationFact::HostActionResult {
                action_id: action_id.into(),
                authenticated_actor: Some(publisher()),
                status: HostActionStatus::Failed {
                    reason: "declined".into(),
                },
                effects: vec![],
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}

fn push_ref_intents(store: &SqliteStore) -> Vec<HostActionIntent> {
    store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .filter(|i| matches!(i.action, HostAction::PushRef { .. }))
                .collect::<Vec<_>>())
        })
        .unwrap()
}

fn transport_retries_used(store: &SqliteStore, work_id: &WorkId) -> u32 {
    store
        .transact(|tx| tx.work_usage(work_id))
        .unwrap()
        .map(|u| u.transport_retries_used)
        .unwrap_or(0)
}

/// Issue #589, transport account: one failed push is charged exactly
/// once — at its receipt — no matter which state the owning Execution
/// was in when the resolution landed. A re-issue the admission-side
/// hold performs must never charge the same failure again, or the
/// account exhausts at half the retries the policy granted.
#[test]
fn a_failed_push_is_charged_once_even_when_the_hold_reissues() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config, &submit("rc1"), NOW).unwrap());
    seed_change(&store, &w, "h1", NOW);
    seal_review_digested(&store, &w, "h1", &["f1"]);
    accepted(
        &handle_command(
            &store,
            &config,
            &judge_request(&store, "rc2", &w, 2, "h1", FindingChoice::Fix),
            NOW,
        )
        .unwrap(),
    );
    acknowledge_unpublished_produced(&store, &w, &e1, "rc1-fix", "p2");
    authorize_push_ref(&store, &w, &e1);

    // The lane's first push resolves Failed while the Execution is
    // queued: the receipt charges the account once; the `retry`
    // schedule is the waiting lane's, so none is persisted here.
    fail_push_ref(&store, &w, &e1, "act-f1", "p2");
    assert_eq!(
        transport_retries_used(&store, &w),
        1,
        "the receipt charges a failed effect resolved off the waiting lane"
    );

    let admitted = try_admit_judged_role(&store, &config, &e1, InvocationRole::Fix);
    assert!(admitted.is_none(), "the mint holds on the unpublished head");
    assert_eq!(
        transport_retries_used(&store, &w),
        1,
        "the hold re-issues on the receipt's charge, never a second one"
    );
    let pushes = push_ref_intents(&store);
    assert_eq!(pushes.len(), 2, "one republish intent is minted");
    let minted = pushes
        .iter()
        .find(|i| i.status == HostActionStatus::Pending)
        .expect("the republish intent is outstanding");

    // That republish also resolves Failed while the Execution is parked
    // on it: the receipt charges again — the second failed effect —
    // and the requeue the park scheduled re-drives the admission.
    let repush_id = minted.action_id.clone();
    workloop_core::work::handle_observation(
        &store,
        &config,
        &Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::HostActionResult {
                action_id: repush_id,
                authenticated_actor: Some(publisher()),
                status: HostActionStatus::Failed {
                    reason: "declined".into(),
                },
                effects: vec![],
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    assert_eq!(
        transport_retries_used(&store, &w),
        2,
        "each failed effect costs the account exactly once"
    );
    fire_due_recovery(&store, NOW);
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Queued,
        "the resolved effect releases the parked lane back to the queue"
    );
    let admitted = try_admit_judged_role(&store, &config, &e1, InvocationRole::Fix);
    assert!(admitted.is_none(), "the hold re-binds the republish");
    assert_eq!(push_ref_intents(&store).len(), 3);
    assert_eq!(
        transport_retries_used(&store, &w),
        2,
        "a re-driven admission must not charge the failure it re-issues"
    );
}

/// Issue #589, retry backoff: a persisted `retry` intent owns the next
/// republish — an admission re-driven while it backs off must neither
/// mint a second push nor charge the account again. A `queued`
/// Execution can never reach the `waiting`-only firing path, so once
/// the backoff elapses the hold itself consumes the due intent and
/// performs the re-issue it gated.
#[test]
fn a_resume_during_retry_backoff_defers_the_republish_to_the_scheduled_retry() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config, &submit("rb1"), NOW).unwrap());
    seed_change(&store, &w, "h1", NOW);
    seal_review_digested(&store, &w, "h1", &["f1"]);
    accepted(
        &handle_command(
            &store,
            &config,
            &judge_request(&store, "rb2", &w, 2, "h1", FindingChoice::Fix),
            NOW,
        )
        .unwrap(),
    );
    acknowledge_unpublished_produced(&store, &w, &e1, "rb1-fix", "p2");
    authorize_push_ref(&store, &w, &e1);

    // The push fails while `waiting`: the receipt charges the account
    // and persists the backoff `retry` intent in the same transaction.
    force_state(&store, &e1, ExecutionState::Waiting);
    fail_push_ref(&store, &w, &e1, "act-f1", "p2");
    let retry = store
        .transact(|tx| {
            Ok(tx
                .recovery_intents()?
                .into_iter()
                .find(|i| i.kind == "retry" && i.state == RecoveryIntentState::Pending))
        })
        .unwrap()
        .expect("the waiting receipt persists the scheduled retry");
    assert!(retry.due_at_unix_seconds > NOW);

    // Resume during the backoff: the queued admission sees the failed
    // push but the persisted retry still owns the re-issue.
    force_state(&store, &e1, ExecutionState::Queued);
    let admitted = try_admit_judged_role(&store, &config, &e1, InvocationRole::Fix);
    assert!(admitted.is_none());
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Queued,
        "the hold defers — no mint, no park"
    );
    assert_eq!(
        push_ref_intents(&store).len(),
        1,
        "no second push may queue behind the scheduled retry"
    );
    assert_eq!(
        transport_retries_used(&store, &w),
        1,
        "the receipt's charge stands alone"
    );
    assert!(
        store
            .transact(|tx| Ok(
                tx.recovery_intents()?
                    .iter()
                    .any(|i| i.intent_id == retry.intent_id
                        && i.state == RecoveryIntentState::Pending)
            ))
            .unwrap(),
        "the scheduled retry still owns the re-issue"
    );

    // Once the backoff elapses, the queued admission performs the gated
    // re-issue itself — `consumed` recorded before the minted effect.
    let admitted = store
        .transact(|tx| {
            workloop_core::work::admit_queued(tx, &config, &e1, retry.due_at_unix_seconds + 5)
        })
        .unwrap();
    assert!(admitted.is_none(), "the mint holds on the recorded effect");
    let pushes = push_ref_intents(&store);
    assert_eq!(pushes.len(), 2, "exactly one push owns the failure");
    let repush = pushes
        .iter()
        .find(|i| i.status == HostActionStatus::Pending)
        .expect("the republish intent is minted once the backoff elapsed");
    assert!(
        store
            .transact(|tx| Ok(tx.recovery_intents()?.iter().any(|i| i.intent_id
                == retry.intent_id
                && i.state == RecoveryIntentState::Consumed)))
            .unwrap(),
        "the gated intent is consumed by the re-issue it scheduled"
    );
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::EffectResolution {
            action_id: repush.action_id.clone(),
        }]
    );
    assert_eq!(
        transport_retries_used(&store, &w),
        1,
        "the failure was charged by its receipt — the re-issue adds none"
    );
}

/// #717 shadow review, transport-account parity with `maybe_publish`:
/// a `stale_head` verdict on the newest push skips the
/// `transport_retries_used > max` gate in `unpublished_produced_hold`
/// — the receipt never charged the account, so a counter exhausted by
/// earlier transport failures must not park the curable re-issue; the
/// mint binds the fresh position the refusal recorded.
#[test]
fn a_stale_head_verdict_reissues_past_a_charged_transport_account() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config, &submit("sc1"), NOW).unwrap());
    seed_change(&store, &w, "h1", NOW);
    seal_review_digested(&store, &w, "h1", &["f1"]);
    accepted(
        &handle_command(
            &store,
            &config,
            &judge_request(&store, "sc2", &w, 2, "h1", FindingChoice::Fix),
            NOW,
        )
        .unwrap(),
    );
    acknowledge_unpublished_produced(&store, &w, &e1, "sc1-fix", "p2");
    authorize_push_ref(&store, &w, &e1);

    // Charge the account past the policy bound before the hold ever
    // evaluates: four earlier pushes resolved `declined`, each receipt
    // charging once regardless of hold evaluation.
    for i in 1..=4 {
        fail_push_ref(&store, &w, &e1, &format!("act-f{i}"), "p2");
    }
    assert_eq!(transport_retries_used(&store, &w), 4);

    // The newest attempt resolves `stale_head` with its fresh position
    // recorded first — the receipt itself charges nothing.
    let stale_id = "act-stale";
    store
        .transact(|tx| {
            let created_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: stale_id.into(),
                    work_id: w.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: publisher(),
                    action: HostAction::PushRef {
                        branch: format!("work/{}", w.0),
                        produced: rev("p2"),
                        expected_prior: None,
                    },
                    payload_digest: "test".into(),
                    status: HostActionStatus::Pending,
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq,
                },
            })
        })
        .unwrap();
    handle_observation(
        &store,
        &config,
        &Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::BranchState {
                repository: repo(),
                branch: format!("work/{}", w.0),
                state: BranchState::At {
                    revision: rev("head-fresh"),
                },
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    handle_observation(
        &store,
        &config,
        &Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::HostActionResult {
                action_id: stale_id.into(),
                authenticated_actor: Some(publisher()),
                status: HostActionStatus::Failed {
                    reason: "stale_head".into(),
                },
                effects: vec![],
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    assert_eq!(
        transport_retries_used(&store, &w),
        4,
        "a stale_head receipt charges nothing"
    );

    // The charged counter cannot gate a verdict class that never
    // charges it: the curable re-issue mints, bound to the recorded
    // fresh position — the same free re-issue `maybe_publish` gives.
    let admitted = try_admit_judged_role(&store, &config, &e1, InvocationRole::Fix);
    assert!(admitted.is_none(), "the mint holds on the republish effect");
    let pushes = push_ref_intents(&store);
    assert_eq!(
        pushes.len(),
        6,
        "the curable verdict re-issues free of the charged account"
    );
    let minted = pushes
        .iter()
        .find(|i| i.status == HostActionStatus::Pending)
        .expect("the fresh-position-bound republish intent");
    match &minted.action {
        HostAction::PushRef { expected_prior, .. } => assert_eq!(
            expected_prior.as_ref().map(|p| p.object.as_str()),
            Some("head-fresh"),
            "the re-issue binds the recorded fresh position"
        ),
        other => panic!("expected push intent: {other:?}"),
    }
}

/// Issue #589, re-issue ordering: a failed `latest_push` may re-issue
/// only while no effect is outstanding — the same `outstanding` gate
/// `maybe_publish` applies on the `waiting` lane. An unrelated in-flight
/// write (or an older attempt still `pending`) must park the admission
/// on its resolution instead of queuing a republish behind it.
#[test]
fn the_republish_hold_holds_while_another_effect_is_outstanding() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config, &submit("os1"), NOW).unwrap());
    seed_change(&store, &w, "h1", NOW);
    seal_review_digested(&store, &w, "h1", &["f1"]);
    accepted(
        &handle_command(
            &store,
            &config,
            &judge_request(&store, "os2", &w, 2, "h1", FindingChoice::Fix),
            NOW,
        )
        .unwrap(),
    );
    acknowledge_unpublished_produced(&store, &w, &e1, "os1-fix", "p2");
    authorize_push_ref(&store, &w, &e1);
    fail_push_ref(&store, &w, &e1, "act-f1", "p2");

    // A second, unrelated effect is still in flight: the hold must not
    // queue a republish behind it.
    store
        .transact(|tx| {
            let created_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-pending".into(),
                    work_id: w.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: publisher(),
                    action: HostAction::OpenChangeRequest {
                        source_branch: format!("work/{}", w.0),
                        target_branch: "main".into(),
                        title: "seed".into(),
                        body: String::new(),
                    },
                    payload_digest: "test".into(),
                    status: HostActionStatus::Pending,
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq,
                },
            })
        })
        .unwrap();

    let admitted = try_admit_judged_role(&store, &config, &e1, InvocationRole::Fix);
    assert!(admitted.is_none());
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::EffectResolution {
            action_id: "act-pending".into(),
        }],
        "the lane holds on the outstanding effect's resolution"
    );
    assert_eq!(
        push_ref_intents(&store).len(),
        1,
        "no republish queues behind the outstanding effect"
    );
    assert_eq!(transport_retries_used(&store, &w), 1);
}

/// Issue #589, transport bound parity: the hold's exhaustion threshold
/// is the same `>` the publish lane's `maybe_publish` and the retry
/// firing apply — at `== max` the account still permits the re-issue;
/// past it the park names the unpublished head for an operator.
#[test]
fn the_republish_hold_parks_at_the_same_threshold_the_publish_lane_uses() {
    for (used, expects_mint) in [(3, true), (4, false)] {
        let store = SqliteStore::in_memory(1).unwrap();
        let config = config();
        let (w, e1) =
            accepted_with_execution(&handle_command(&store, &config, &submit("tb1"), NOW).unwrap());
        seed_change(&store, &w, "h1", NOW);
        seal_review_digested(&store, &w, "h1", &["f1"]);
        accepted(
            &handle_command(
                &store,
                &config,
                &judge_request(&store, "tb2", &w, 2, "h1", FindingChoice::Fix),
                NOW,
            )
            .unwrap(),
        );
        acknowledge_unpublished_produced(&store, &w, &e1, "tb1-fix", "p2");
        authorize_push_ref(&store, &w, &e1);
        // The durable counter as the receipts left it: `used` failed
        // pushes already charged. A consumed retry row records that the
        // latest failure's receipt already ran its backoff lane.
        store
            .transact(|tx| {
                let mut usage = tx.work_usage(&w)?.unwrap_or_else(|| WorkUsage::new(&w));
                usage.transport_retries_used = used;
                tx.apply(&Effect::UpdateWorkUsage { usage })?;
                let created_seq = tx.alloc_seq()?;
                tx.apply(&Effect::InsertHostActionIntent {
                    intent: HostActionIntent {
                        action_id: "act-f1".into(),
                        work_id: w.clone(),
                        host: host(),
                        repository: repo(),
                        role: ActorRole::Publication,
                        actor: publisher(),
                        action: HostAction::PushRef {
                            branch: format!("work/{}", w.0),
                            produced: rev("p2"),
                            expected_prior: None,
                        },
                        payload_digest: "test".into(),
                        status: HostActionStatus::Failed {
                            reason: "declined".into(),
                        },
                        authenticated_actor: None,
                        effects: vec![],
                        created_seq,
                    },
                })
            })
            .unwrap();

        let admitted = try_admit_judged_role(&store, &config, &e1, InvocationRole::Fix);
        assert!(admitted.is_none());
        let pushes = push_ref_intents(&store);
        let e = read_execution(&store, &e1);
        if expects_mint {
            assert_eq!(
                pushes.len(),
                2,
                "at `== max` the account still permits the re-issue"
            );
            assert!(
                e.repair_prerequisites
                    .iter()
                    .any(|p| matches!(p, RepairPrerequisite::EffectResolution { .. })),
                "the lane holds on the minted effect's resolution"
            );
        } else {
            assert_eq!(pushes.len(), 1, "past `max` no further push mints");
            assert_eq!(e.state, ExecutionState::Paused);
            assert_eq!(
                e.repair_prerequisites,
                vec![RepairPrerequisite::OperatorDecision],
                "exhaustion parks on the named operator attention"
            );
            assert!(
                e.pause_reason.as_deref().is_some_and(|p| p.contains("p2")),
                "the attention names the unpublished head"
            );
        }
    }
}

/// A v2 producing Invocation whose finish lands before the handoff
/// drive writes its row records no push intent: an empty row set at
/// that moment is the pending window between finish and the drive,
/// not the non-git fallback — the artifact payload digest identifies
/// bytes, never a git object a remote ref can target.
#[test]
fn a_v2_finish_before_the_handoff_row_records_no_push_intent() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ph3"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Waiting);
    let mut invocation = recorded_invocation(&e1, "ph3-coding");
    invocation.state = InvocationState::Done;
    invocation.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }];
    let body = {
        let value = serde_json::json!({
            "format_version": "taisan.worker.request/2",
            "request_id": invocation.request_id.clone(),
            "invocation_id": invocation.id.0.clone(),
            "store_id": "store-1",
            "work_id": w.0.clone(),
            "execution_id": e1.0.clone(),
            "role": "coding",
            "repository": {"host": "test-host", "repository": "local-repo"},
            "base": {
                "repository": {"host": "test-host", "repository": "local-repo"},
                "object": "0".repeat(40),
            },
            "spec": {"revision": 1, "digest": "a".repeat(64)},
            "workspace": {
                "workspace_id": "ws-1",
                "mount": "/workspace",
                "read_only": false,
            },
            "budget": {
                "deadline_unix_seconds": NOW + 3600,
                "max_runtime_seconds": 1800,
                "max_turns": 200,
                "max_report_bytes": 1_048_576,
                "max_log_bytes": 33_554_432,
                "max_verification_commands": 8,
                "max_continuation_refs": 4,
            },
            "required_capabilities": {
                "role": "coding",
                "protocol_versions": ["taisan.worker.request/2"],
                "capabilities": [],
                "resume": "unsupported",
                "verification_egress_hosts": [],
            },
            "continuation": [],
            "task": {
                "kind": "coding",
                "goal": {
                    "ref": "goal",
                    "media_type": "text/markdown",
                    "bytes": 4_u64,
                    "digest": "b".repeat(64),
                },
                "issues": [],
                "constraints": ["goal"],
                "verification_argv": [],
            },
        });
        let mut value = value;
        value.as_object_mut().unwrap().remove("request_digest");
        let digest = workloop_core::worker_v2::request_v2_digest(&canonical_json(&value));
        value.as_object_mut().unwrap().insert(
            "request_digest".into(),
            serde_json::Value::String(digest.clone()),
        );
        workloop_core::worker_v2::WorkerRequestBody {
            request_id: invocation.request_id.clone(),
            format_version: "taisan.worker.request/2".into(),
            canonical_body: canonical_json(&value),
            body_digest: digest,
        }
    };
    apply_effects(
        &store,
        &[
            Effect::InsertRequest {
                request: InvocationRequest {
                    resume_note: None,
                    placement: None,
                    request_id: invocation.request_id.clone(),
                    work_id: w.clone(),
                    execution_id: e1.clone(),
                    role: InvocationRole::Coding,
                    spec_revision: 1,
                    payload: serde_json::json!({}),
                    adapter_binding: None,
                },
            },
            Effect::InsertInvocation {
                invocation: invocation.clone(),
            },
            Effect::InsertWorkerRequestBody { body },
        ],
    );
    let emit = |fact: ObservationFact| {
        handle_observation(
            &store,
            &config(),
            &Observation {
                delivery: None,
                subject_work_id: Some(w.clone()),
                subject_execution_id: Some(e1.clone()),
                fact,
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    };
    emit(ObservationFact::CapabilityReport {
        host: host(),
        capabilities: vec![CapabilityEntry {
            capability: HostCapability::PushRef,
            support: CapabilityState::Supported,
            authorization: CapabilityState::Authorized,
        }],
    });
    emit(ObservationFact::Artifact {
        invocation_id: invocation.id.clone(),
        required_artifact: "artifact.json".into(),
        state: ArtifactFact::Present {
            digest: "artifact-digest".into(),
        },
    });
    assert!(
        store
            .transact(|tx| Ok(tx
                .action_intents()?
                .iter()
                .all(|i| !matches!(i.action, HostAction::PushRef { .. }))))
            .unwrap(),
        "a v2 finish publishes nothing until the handoff row is durable"
    );
}

/// Regression: a capability report persisted under a raw endpoint
/// spelling still authorizes the effect — capability lookup compares
/// canonical host-instance identity, so pre-unification reports keep
/// working after the installation host canonicalizes.
#[test]
fn an_endpoint_spelled_capability_report_still_authorizes() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) = accepted_with_execution(
        &handle_command(&store, &config(), &submit("pc-cap"), NOW).unwrap(),
    );
    force_state(&store, &e1, ExecutionState::Waiting);
    let mut invocation = recorded_invocation(&e1, "pc-cap-coding");
    invocation.state = InvocationState::Done;
    invocation.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }];
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation {
                invocation: invocation.clone(),
            },
            Effect::InsertInvocation {
                invocation: recorded_check_invocation(&e1, "pc-cap-check"),
            },
            Effect::InsertObservation {
                observation: check_exit_observation(&e1, "pc-cap-check"),
            },
        ],
    );
    workloop_core::work::handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::CapabilityReport {
                host: HostInstanceId::trusted("https://test-host"),
                capabilities: vec![
                    CapabilityEntry {
                        capability: HostCapability::PushRef,
                        support: CapabilityState::Supported,
                        authorization: CapabilityState::Authorized,
                    },
                    CapabilityEntry {
                        capability: HostCapability::ChangeRequestCreate,
                        support: CapabilityState::Supported,
                        authorization: CapabilityState::Authorized,
                    },
                ],
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    workloop_core::work::handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::Artifact {
                invocation_id: invocation.id.clone(),
                required_artifact: "artifact.json".into(),
                state: ArtifactFact::Present {
                    digest: "artifact-digest".into(),
                },
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let pushes = store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .filter(|i| matches!(i.action, HostAction::PushRef { .. }))
                .count())
        })
        .unwrap();
    assert_eq!(
        pushes, 1,
        "the endpoint-spelled report authorizes the stage-1 push intent"
    );
}

/// Regression: the newest capability report is the host's complete
/// declaration — a capability omitted from it is revoked, so an older
/// report's `Authorized` entry must not keep authorizing the effect.
#[test]
fn a_capability_omitted_from_the_latest_report_is_revoked() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) = accepted_with_execution(
        &handle_command(&store, &config(), &submit("pc-revoke"), NOW).unwrap(),
    );
    force_state(&store, &e1, ExecutionState::Waiting);
    let mut invocation = recorded_invocation(&e1, "pc-revoke-coding");
    invocation.state = InvocationState::Done;
    invocation.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }];
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation {
                invocation: invocation.clone(),
            },
            Effect::InsertInvocation {
                invocation: recorded_check_invocation(&e1, "pc-revoke-check"),
            },
            Effect::InsertObservation {
                observation: check_exit_observation(&e1, "pc-revoke-check"),
            },
        ],
    );
    let report = |capabilities: Vec<CapabilityEntry>, at: i64| Observation {
        delivery: None,
        subject_work_id: Some(w.clone()),
        subject_execution_id: Some(e1.clone()),
        fact: ObservationFact::CapabilityReport {
            host: HostInstanceId::trusted("https://test-host"),
            capabilities,
        },
        observed_unix_seconds: at,
    };
    let entry = |capability: HostCapability| CapabilityEntry {
        capability,
        support: CapabilityState::Supported,
        authorization: CapabilityState::Authorized,
    };
    // The older report authorized both capabilities; the newer one —
    // the operator removed `push_ref` from the declared set — omits
    // it. Omission is revocation: the stale grant must not hold.
    workloop_core::work::handle_observation(
        &store,
        &config(),
        &report(
            vec![
                entry(HostCapability::PushRef),
                entry(HostCapability::ChangeRequestCreate),
            ],
            NOW,
        ),
        NOW,
    )
    .unwrap();
    workloop_core::work::handle_observation(
        &store,
        &config(),
        &report(vec![entry(HostCapability::ChangeRequestCreate)], NOW + 10),
        NOW + 10,
    )
    .unwrap();
    workloop_core::work::handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: Some(e1.clone()),
            fact: ObservationFact::Artifact {
                invocation_id: invocation.id.clone(),
                required_artifact: "artifact.json".into(),
                state: ArtifactFact::Present {
                    digest: "artifact-digest".into(),
                },
            },
            observed_unix_seconds: NOW + 20,
        },
        NOW + 20,
    )
    .unwrap();
    let pushes = store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .filter(|i| matches!(i.action, HostAction::PushRef { .. }))
                .count())
        })
        .unwrap();
    assert_eq!(
        pushes, 0,
        "the revoked push_ref capability never authorizes an intent"
    );
}

/// Regression: an intent row persisted under a raw endpoint spelling
/// reads back with the canonical host-instance identity — rows written
/// before host unification keep matching the bound adapter.
#[test]
fn an_endpoint_spelled_intent_reads_back_canonical() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, _e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ih1"), NOW).unwrap());
    apply_effects(
        &store,
        &[Effect::InsertHostActionIntent {
            intent: HostActionIntent {
                action_id: "act-raw-host".into(),
                work_id: w.clone(),
                host: HostInstanceId::trusted("https://test-host"),
                repository: repo(),
                role: ActorRole::Publication,
                actor: publisher(),
                action: HostAction::PushRef {
                    branch: format!("work/{}", w.0),
                    produced: rev("head-1"),
                    expected_prior: None,
                },
                payload_digest: "test".into(),
                status: HostActionStatus::Pending,
                authenticated_actor: None,
                effects: vec![],
                created_seq: 0,
            },
        }],
    );
    let intents = store.transact(|tx| tx.action_intents()).unwrap();
    let intent = intents
        .iter()
        .find(|i| i.action_id == "act-raw-host")
        .expect("the inserted intent reads back");
    assert_eq!(
        intent.host.as_str(),
        "test-host",
        "the raw endpoint spelling reduces to the canonical host instance"
    );
}

/// Regression: the equivalent-failure streak signs the whole failing set.
/// Two failing required checks must still reach the limit — signing each
/// check separately would alternate the signature and never pause.
#[test]
fn equivalent_failures_pause_on_the_failing_set() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut c = config();
    c.required_checks = vec!["ci".into(), "lint".into()];
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &c, &submit("ef1"), NOW).unwrap());
    store
        .transact(|tx| {
            let mut work = tx.work(&w)?.unwrap();
            let expected = work.version;
            work.policy.equivalent_failure_limit = 2;
            tx.apply(&Effect::UpdateWork { work, expected })
        })
        .unwrap();
    force_state(&store, &e1, ExecutionState::Waiting);
    let mut invocation = recorded_invocation(&e1, "ef1-coding");
    invocation.state = InvocationState::Done;
    apply_effects(&store, &[Effect::InsertInvocation { invocation }]);
    seed_change(&store, &w, "sha-1", NOW);
    let check = |check_id: &str, producer: &str| ObservationFact::Check {
        change: change(),
        head: rev("sha-1"),
        check_id: check_id.into(),
        producer: HostActorRef {
            host: host(),
            actor: HostActorId::trusted(producer),
        },
        conclusion: CheckConclusion::Failure,
    };
    let emit = |fact: ObservationFact| {
        workloop_core::work::handle_observation(
            &store,
            &c,
            &Observation {
                delivery: None,
                subject_work_id: Some(w.clone()),
                subject_execution_id: Some(e1.clone()),
                fact,
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    };
    emit(check("ci", "ci-agent"));
    emit(check("lint", "ci-agent"));
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Waiting,
        "one pass under the limit only counts the streak"
    );
    emit(check("ci", "ci-agent-2"));
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Stopping,
        "the failing set recurring reaches the limit; the writer stops first"
    );
    assert_eq!(e.desired_action, Some(DesiredAction::Pause));
    // Writer-stop proof settles the pause and releases the slot.
    emit(ObservationFact::ProcessState {
        invocation_id: InvocationId("ef1-coding".into()),
        process_identity: "1@1".into(),
        state: ProcessStateFact::Exited,
        exit_code: Some(0),
    });
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
}

/// Regression: `display_number` is presentation metadata — a source read
/// that omits or renumbers it still identifies the same issue and
/// resolves the gate.
#[test]
fn source_read_matches_regardless_of_display_number() {
    let store = SqliteStore::in_memory(1).unwrap();
    let source = SourceSnapshot {
        issue: issue(9),
        source_revision: "rev-1".into(),
        content_digest: "digest-1".into(),
    };
    let d = handle_command(
        &store,
        &config_with_issue_read(),
        &submit_with_sources("k-disp", vec![source]),
        NOW,
    )
    .unwrap();
    let (work_id, eid) = accepted_with_execution(&d);
    let mut renumbered = issue(9);
    renumbered.display_number = None;
    workloop_core::work::handle_observation(
        &store,
        &config_with_issue_read(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::Issue {
                issue: renumbered,
                source_revision: "rev-1".into(),
                content_digest: "digest-1".into(),
                state: IssueState::Open,
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    store
        .transact(|tx| dispatch_once(tx, &config_with_issue_read(), NOW).map(|_| ()))
        .unwrap();
    store
        .transact(|tx| {
            assert_eq!(
                tx.execution(&eid)?.unwrap().state,
                ExecutionState::Ready,
                "an absent display_number still identifies the declared issue"
            );
            Ok(())
        })
        .unwrap();
}

/// Regression: a verified open is a receipt whose action_id names a
/// recorded intent reconciled to `applied`. A receipt carrying
/// `ChangeOpened` under an unrecorded or failed action is an attempt,
/// never a diff target.
#[test]
fn unverified_open_receipt_cannot_create_a_diff_target() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, _e) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("uv1"), NOW).unwrap());
    // A receipt naming no recorded intent — fabricated evidence.
    workloop_core::work::handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: None,
            fact: ObservationFact::HostActionResult {
                action_id: "act-fabricated".into(),
                authenticated_actor: Some(publisher()),
                status: HostActionStatus::Applied,
                effects: vec![NormalizedEffectFact::ChangeOpened {
                    change: change(),
                    head: rev("sha-fab"),
                    source_branch: format!("work/{}", w.0),
                    target_branch: "main".into(),
                }],
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    // A receipt naming an intent that reconciled to failed.
    store
        .transact(|tx| {
            let created_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-failed".into(),
                    work_id: w.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: publisher(),
                    action: HostAction::OpenChangeRequest {
                        source_branch: format!("work/{}", w.0),
                        target_branch: "main".into(),
                        title: "seed".into(),
                        body: String::new(),
                    },
                    payload_digest: "test".into(),
                    status: HostActionStatus::Failed {
                        reason: "declined".into(),
                    },
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq,
                },
            })
        })
        .unwrap();
    workloop_core::work::handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: None,
            fact: ObservationFact::HostActionResult {
                action_id: "act-failed".into(),
                authenticated_actor: Some(publisher()),
                status: HostActionStatus::Applied,
                effects: vec![NormalizedEffectFact::ChangeOpened {
                    change: change(),
                    head: rev("sha-fab2"),
                    source_branch: format!("work/{}", w.0),
                    target_branch: "main".into(),
                }],
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let value = store
        .transact(|tx| workloop_core::projection::work_detail(tx, &w, NOW))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value, .. } = value else {
        panic!("expected found")
    };
    assert!(
        value.current_change.is_none(),
        "unverified receipts never establish the diff target"
    );
    store
        .transact(|tx| {
            let failed = tx
                .action_intents()?
                .into_iter()
                .find(|i| i.action_id == "act-failed")
                .unwrap();
            assert!(
                matches!(failed.status, HostActionStatus::Failed { .. }),
                "a late applied claim cannot resurrect a failed intent"
            );
            Ok(())
        })
        .unwrap();
}

/// Regression: a failed push re-issues while retries remain, and the
/// applied retry — not the oldest intent — advances the chain to
/// `open_change_request` without recording a third push.
#[test]
fn an_applied_push_retry_advances_the_chain() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("pr1"), NOW).unwrap());
    store
        .transact(|tx| {
            let mut work = tx.work(&w)?.unwrap();
            let expected = work.version;
            work.policy.transport_max_retries = 3;
            tx.apply(&Effect::UpdateWork { work, expected })
        })
        .unwrap();
    force_state(&store, &e1, ExecutionState::Waiting);
    let mut invocation = recorded_invocation(&e1, "pr1-coding");
    invocation.state = InvocationState::Done;
    invocation.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }];
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation {
                invocation: invocation.clone(),
            },
            Effect::InsertInvocation {
                invocation: recorded_check_invocation(&e1, "pr1-check"),
            },
            Effect::InsertObservation {
                observation: check_exit_observation(&e1, "pr1-check"),
            },
        ],
    );
    let emit = |fact: ObservationFact| {
        workloop_core::work::handle_observation(
            &store,
            &config(),
            &Observation {
                delivery: None,
                subject_work_id: Some(w.clone()),
                subject_execution_id: Some(e1.clone()),
                fact,
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    };
    emit(ObservationFact::CapabilityReport {
        host: host(),
        capabilities: vec![
            CapabilityEntry {
                capability: HostCapability::PushRef,
                support: CapabilityState::Supported,
                authorization: CapabilityState::Authorized,
            },
            CapabilityEntry {
                capability: HostCapability::ChangeRequestCreate,
                support: CapabilityState::Supported,
                authorization: CapabilityState::Authorized,
            },
        ],
    });
    emit(ObservationFact::Artifact {
        invocation_id: invocation.id.clone(),
        required_artifact: "artifact.json".into(),
        state: ArtifactFact::Present {
            digest: "artifact-digest".into(),
        },
    });
    let pushes = |store: &SqliteStore| {
        store
            .transact(|tx| {
                Ok(tx
                    .action_intents()?
                    .into_iter()
                    .filter(|i| matches!(i.action, HostAction::PushRef { .. }))
                    .collect::<Vec<_>>())
            })
            .unwrap()
    };
    assert_eq!(pushes(&store).len(), 1);
    // First push fails definitively: the receipt schedules a persisted
    // retry intent on the transport backoff — never an immediate
    // re-issue — and the due intent performs it.
    emit(ObservationFact::HostActionResult {
        action_id: pushes(&store)[0].action_id.clone(),
        authenticated_actor: Some(publisher()),
        status: HostActionStatus::Failed {
            reason: "declined".into(),
        },
        effects: vec![],
    });
    assert_eq!(
        pushes(&store).len(),
        1,
        "no re-issue before the persisted backoff elapses"
    );
    fire_due_recovery(&store, NOW + 10);
    let retry = pushes(&store);
    assert_eq!(
        retry.len(),
        2,
        "the due retry intent re-issues the failed push"
    );
    // The retry's applied receipt advances the chain — the old failed
    // intent must not pin stage 1 open forever.
    emit(ObservationFact::HostActionResult {
        action_id: retry[1].action_id.clone(),
        authenticated_actor: Some(publisher()),
        status: HostActionStatus::Applied,
        effects: vec![NormalizedEffectFact::RefPublished {
            repository: repo(),
            branch: format!("work/{}", w.0),
            produced: rev("artifact-digest"),
            observed: rev("artifact-digest"),
            relation: RefRelation::Equal,
        }],
    });
    store
        .transact(|tx| {
            let intents = tx.action_intents()?;
            assert_eq!(
                intents
                    .iter()
                    .filter(|i| matches!(i.action, HostAction::PushRef { .. }))
                    .count(),
                2,
                "no third push once the retry landed"
            );
            let open = intents
                .iter()
                .find(|i| matches!(i.action, HostAction::OpenChangeRequest { .. }))
                .expect("the applied retry records the open intent");
            assert_eq!(open.status, HostActionStatus::Pending);
            Ok(())
        })
        .unwrap();
}

/// Regression: a delayed older `BranchState` delivered after a newer
/// read-back must not move the re-issue guard backward — the freshest
/// position is chosen by (observed_unix_seconds, index), never raw
/// insertion order.
#[test]
fn a_delayed_older_branch_read_never_degrades_the_reissue_guard() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("dg1"), NOW).unwrap());
    store
        .transact(|tx| {
            let mut work = tx.work(&w)?.unwrap();
            let expected = work.version;
            work.policy.transport_max_retries = 3;
            tx.apply(&Effect::UpdateWork { work, expected })
        })
        .unwrap();
    force_state(&store, &e1, ExecutionState::Waiting);
    let mut invocation = recorded_invocation(&e1, "dg1-coding");
    invocation.state = InvocationState::Done;
    invocation.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }];
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation {
                invocation: invocation.clone(),
            },
            Effect::InsertInvocation {
                invocation: recorded_check_invocation(&e1, "dg1-check"),
            },
            Effect::InsertObservation {
                observation: check_exit_observation(&e1, "dg1-check"),
            },
        ],
    );
    let branch = format!("work/{}", w.0);
    let emit_at = |fact: ObservationFact, ts: i64| {
        workloop_core::work::handle_observation(
            &store,
            &config(),
            &Observation {
                delivery: None,
                subject_work_id: Some(w.clone()),
                subject_execution_id: Some(e1.clone()),
                fact,
                observed_unix_seconds: ts,
            },
            NOW,
        )
        .unwrap();
    };
    emit_at(
        ObservationFact::CapabilityReport {
            host: host(),
            capabilities: vec![
                CapabilityEntry {
                    capability: HostCapability::PushRef,
                    support: CapabilityState::Supported,
                    authorization: CapabilityState::Authorized,
                },
                CapabilityEntry {
                    capability: HostCapability::ChangeRequestCreate,
                    support: CapabilityState::Supported,
                    authorization: CapabilityState::Authorized,
                },
            ],
        },
        NOW,
    );
    emit_at(
        ObservationFact::Artifact {
            invocation_id: invocation.id.clone(),
            required_artifact: "artifact.json".into(),
            state: ArtifactFact::Present {
                digest: "artifact-digest".into(),
            },
        },
        NOW,
    );
    let pushes = |store: &SqliteStore| {
        store
            .transact(|tx| {
                Ok(tx
                    .action_intents()?
                    .into_iter()
                    .filter(|i| matches!(i.action, HostAction::PushRef { .. }))
                    .collect::<Vec<_>>())
            })
            .unwrap()
    };
    assert_eq!(pushes(&store).len(), 1);
    // The remote's freshest read reports head-fresh at t=NOW+10.
    emit_at(
        ObservationFact::BranchState {
            repository: repo(),
            branch: branch.clone(),
            state: BranchState::At {
                revision: rev("head-fresh"),
            },
        },
        NOW + 10,
    );
    emit_at(
        ObservationFact::HostActionResult {
            action_id: pushes(&store)[0].action_id.clone(),
            authenticated_actor: Some(publisher()),
            status: HostActionStatus::Failed {
                reason: "declined".into(),
            },
            effects: vec![],
        },
        NOW,
    );
    fire_due_recovery(&store, NOW + 10);
    let retry = pushes(&store);
    assert_eq!(
        retry.len(),
        2,
        "the due retry intent re-issues the failed push"
    );
    match &retry[1].action {
        HostAction::PushRef { expected_prior, .. } => {
            assert_eq!(
                expected_prior.as_ref().map(|p| p.object.as_str()),
                Some("head-fresh"),
                "the re-issue guards on the freshest observed position"
            );
        }
        other => panic!("expected push intent: {other:?}"),
    }
    // A delayed read observed BEFORE the fresh one lands late: it must
    // not overwrite the fresher position.
    emit_at(
        ObservationFact::BranchState {
            repository: repo(),
            branch: branch.clone(),
            state: BranchState::At {
                revision: rev("head-stale"),
            },
        },
        NOW + 1,
    );
    emit_at(
        ObservationFact::HostActionResult {
            action_id: retry[1].action_id.clone(),
            authenticated_actor: Some(publisher()),
            status: HostActionStatus::Failed {
                reason: "declined".into(),
            },
            effects: vec![],
        },
        NOW,
    );
    fire_due_recovery(&store, NOW + 30);
    let retry2 = pushes(&store);
    assert_eq!(
        retry2.len(),
        3,
        "the second failure also re-issues on its due intent"
    );
    match &retry2[2].action {
        HostAction::PushRef { expected_prior, .. } => {
            assert_eq!(
                expected_prior.as_ref().map(|p| p.object.as_str()),
                Some("head-fresh"),
                "a delayed older read never degrades the guard"
            );
        }
        other => panic!("expected push intent: {other:?}"),
    }
}

/// Regression: an authorization/eligibility verdict (`denied`,
/// `ineligible`) is terminal for the intent — it never consumes the
/// transport retry account, never re-issues the push, and pauses with
/// the verdict's own classification rather than transport exhaustion.
#[test]
fn a_denied_stage_effect_is_terminal_not_a_transport_retry() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("az1"), NOW).unwrap());
    store
        .transact(|tx| {
            let mut work = tx.work(&w)?.unwrap();
            let expected = work.version;
            work.policy.transport_max_retries = 3;
            tx.apply(&Effect::UpdateWork { work, expected })
        })
        .unwrap();
    force_state(&store, &e1, ExecutionState::Waiting);
    let mut invocation = recorded_invocation(&e1, "az1-coding");
    invocation.state = InvocationState::Done;
    invocation.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }];
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation {
                invocation: invocation.clone(),
            },
            Effect::InsertInvocation {
                invocation: recorded_check_invocation(&e1, "az1-check"),
            },
            Effect::InsertObservation {
                observation: check_exit_observation(&e1, "az1-check"),
            },
        ],
    );
    let emit = |fact: ObservationFact| {
        workloop_core::work::handle_observation(
            &store,
            &config(),
            &Observation {
                delivery: None,
                subject_work_id: Some(w.clone()),
                subject_execution_id: Some(e1.clone()),
                fact,
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    };
    emit(ObservationFact::CapabilityReport {
        host: host(),
        capabilities: vec![
            CapabilityEntry {
                capability: HostCapability::PushRef,
                support: CapabilityState::Supported,
                authorization: CapabilityState::Authorized,
            },
            CapabilityEntry {
                capability: HostCapability::ChangeRequestCreate,
                support: CapabilityState::Supported,
                authorization: CapabilityState::Authorized,
            },
        ],
    });
    emit(ObservationFact::Artifact {
        invocation_id: invocation.id.clone(),
        required_artifact: "artifact.json".into(),
        state: ArtifactFact::Present {
            digest: "artifact-digest".into(),
        },
    });
    let pushes = |store: &SqliteStore| {
        store
            .transact(|tx| {
                Ok(tx
                    .action_intents()?
                    .into_iter()
                    .filter(|i| matches!(i.action, HostAction::PushRef { .. }))
                    .collect::<Vec<_>>())
            })
            .unwrap()
    };
    assert_eq!(pushes(&store).len(), 1);
    emit(ObservationFact::HostActionResult {
        action_id: pushes(&store)[0].action_id.clone(),
        authenticated_actor: Some(publisher()),
        status: HostActionStatus::Failed {
            reason: "denied".into(),
        },
        effects: vec![],
    });
    assert_eq!(
        pushes(&store).len(),
        1,
        "a denied verdict never re-issues the intent"
    );
    let usage = store
        .transact(|tx| tx.work_usage(&w))
        .unwrap()
        .unwrap_or_else(|| WorkUsage::new(&w));
    assert_eq!(
        usage.transport_retries_used, 0,
        "an authorization verdict is not a transport failure"
    );
    let e = store.transact(|tx| tx.execution(&e1)).unwrap().unwrap();
    assert_eq!(e.state, ExecutionState::Stopping);
    assert_eq!(e.desired_action, Some(DesiredAction::Pause));
    assert!(
        e.pause_reason
            .as_deref()
            .unwrap_or("")
            .contains("denied or the actor was ineligible"),
        "the verdict's own classification surfaces: {:?}",
        e.pause_reason
    );
}

/// Regression (#320): the advisory side-effect downgrade binds the
/// review lanes only. The same `post_comment` action recorded under
/// the publication role is a required write — `comment_create` covers
/// ordinary comments the accepted profile requires — so its denied
/// verdict pauses the lane under `effect_authorization_denied` rather
/// than degrading to a warning, while a review-lane `post_comment`
/// records `review_side_effect_warning` and never pauses.
#[test]
fn a_denied_comment_pauses_under_publication_and_warns_under_review() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("cm1"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Waiting);
    let comment = || HostAction::PostComment {
        change: ChangeRequestRef {
            repository: repo(),
            change_request: ChangeRequestId::trusted("cr-1"),
            display_number: Some(1),
        },
        expected_head: rev("head-1"),
        marker: "workloop".into(),
        body: "note".into(),
    };
    let intent = |action_id: &str, role: ActorRole| HostActionIntent {
        action_id: action_id.into(),
        work_id: w.clone(),
        host: host(),
        repository: repo(),
        role,
        actor: publisher(),
        action: comment(),
        payload_digest: format!("digest-{action_id}"),
        status: HostActionStatus::Pending,
        authenticated_actor: None,
        effects: vec![],
        created_seq: 0,
    };
    apply_effects(
        &store,
        &[
            Effect::InsertHostActionIntent {
                intent: intent("act-review-comment", ActorRole::Review),
            },
            Effect::InsertHostActionIntent {
                intent: intent("act-pub-comment", ActorRole::Publication),
            },
        ],
    );
    let emit = |fact: ObservationFact| {
        workloop_core::work::handle_observation(
            &store,
            &config(),
            &Observation {
                delivery: None,
                subject_work_id: Some(w.clone()),
                subject_execution_id: Some(e1.clone()),
                fact,
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    };
    let classifications = |store: &SqliteStore| {
        store
            .transact(|tx| {
                Ok(tx
                    .recovery_decisions(&w)?
                    .into_iter()
                    .map(|d| (d.classification, d.signature))
                    .collect::<Vec<_>>())
            })
            .unwrap()
    };

    // The review lane's failed comment is advisory: a durable warning,
    // no pause, no transport charge.
    emit(ObservationFact::HostActionResult {
        action_id: "act-review-comment".into(),
        authenticated_actor: Some(publisher()),
        status: HostActionStatus::Failed {
            reason: "denied".into(),
        },
        effects: vec![],
    });
    let decisions = classifications(&store);
    assert!(
        decisions
            .iter()
            .any(|(c, s)| c == "review_side_effect_warning"
                && s.as_deref() == Some("act-review-comment")),
        "the review-lane failure records a warning: {decisions:?}"
    );
    let e = store.transact(|tx| tx.execution(&e1)).unwrap().unwrap();
    assert_eq!(
        e.state,
        ExecutionState::Waiting,
        "an advisory failure never pauses the lane"
    );

    // The publication lane's identical action is a required write: the
    // denied verdict pauses with the stage-effect classification.
    emit(ObservationFact::HostActionResult {
        action_id: "act-pub-comment".into(),
        authenticated_actor: Some(publisher()),
        status: HostActionStatus::Failed {
            reason: "denied".into(),
        },
        effects: vec![],
    });
    let e = store.transact(|tx| tx.execution(&e1)).unwrap().unwrap();
    assert_eq!(e.state, ExecutionState::Stopping);
    assert_eq!(e.desired_action, Some(DesiredAction::Pause));
    let decisions = classifications(&store);
    assert!(
        !decisions
            .iter()
            .any(|(c, s)| c == "review_side_effect_warning"
                && s.as_deref() == Some("act-pub-comment")),
        "a required write never degrades to the advisory warning: {decisions:?}"
    );
}

/// A stale-position refusal is terminal for the *intent* but never a
/// transport failure (#455): the remote's fresh position is recorded
/// before the receipt, so the re-issue mints immediately — bound to the
/// observed head, charged to no account, owning no persisted backoff.
#[test]
fn a_stale_head_refusal_reissues_against_the_fresh_position() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("sh1"), NOW).unwrap());
    store
        .transact(|tx| {
            let mut work = tx.work(&w)?.unwrap();
            let expected = work.version;
            work.policy.transport_max_retries = 3;
            tx.apply(&Effect::UpdateWork { work, expected })
        })
        .unwrap();
    force_state(&store, &e1, ExecutionState::Waiting);
    let mut invocation = recorded_invocation(&e1, "sh1-coding");
    invocation.state = InvocationState::Done;
    invocation.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }];
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation {
                invocation: invocation.clone(),
            },
            Effect::InsertInvocation {
                invocation: recorded_check_invocation(&e1, "sh1-check"),
            },
            Effect::InsertObservation {
                observation: check_exit_observation(&e1, "sh1-check"),
            },
        ],
    );
    let branch = format!("work/{}", w.0);
    let emit = |fact: ObservationFact| {
        workloop_core::work::handle_observation(
            &store,
            &config(),
            &Observation {
                delivery: None,
                subject_work_id: Some(w.clone()),
                subject_execution_id: Some(e1.clone()),
                fact,
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    };
    emit(ObservationFact::CapabilityReport {
        host: host(),
        capabilities: vec![
            CapabilityEntry {
                capability: HostCapability::PushRef,
                support: CapabilityState::Supported,
                authorization: CapabilityState::Authorized,
            },
            CapabilityEntry {
                capability: HostCapability::ChangeRequestCreate,
                support: CapabilityState::Supported,
                authorization: CapabilityState::Authorized,
            },
        ],
    });
    emit(ObservationFact::Artifact {
        invocation_id: invocation.id.clone(),
        required_artifact: "artifact.json".into(),
        state: ArtifactFact::Present {
            digest: "artifact-digest".into(),
        },
    });
    let pushes = |store: &SqliteStore| {
        store
            .transact(|tx| {
                Ok(tx
                    .action_intents()?
                    .into_iter()
                    .filter(|i| matches!(i.action, HostAction::PushRef { .. }))
                    .collect::<Vec<_>>())
            })
            .unwrap()
    };
    assert_eq!(pushes(&store).len(), 1);
    // The leftover head the lease refused on is recorded before the
    // refusal receipt — the order the adapter reports it.
    emit(ObservationFact::BranchState {
        repository: repo(),
        branch: branch.clone(),
        state: BranchState::At {
            revision: rev("head-leftover"),
        },
    });
    emit(ObservationFact::HostActionResult {
        action_id: pushes(&store)[0].action_id.clone(),
        authenticated_actor: Some(publisher()),
        status: HostActionStatus::Failed {
            reason: "stale_head".into(),
        },
        effects: vec![],
    });
    let usage = store
        .transact(|tx| tx.work_usage(&w))
        .unwrap()
        .unwrap_or_else(|| WorkUsage::new(&w));
    assert_eq!(
        usage.transport_retries_used, 0,
        "a deterministic refusal never consumes the transport account"
    );
    let retry = pushes(&store);
    assert_eq!(
        retry.len(),
        2,
        "the stale-position verdict re-issues immediately — no backoff \
         owns a re-issue bound to fresh truth"
    );
    assert_eq!(retry[1].status, HostActionStatus::Pending);
    match &retry[1].action {
        HostAction::PushRef { expected_prior, .. } => {
            assert_eq!(
                expected_prior.as_ref().map(|p| p.object.as_str()),
                Some("head-leftover"),
                "the re-issue guards on the position the refusal recorded"
            );
        }
        other => panic!("expected push intent: {other:?}"),
    }
    let pending_retry = store
        .transact(|tx| {
            Ok(tx.recovery_intents()?.iter().any(|i| {
                i.execution_id.as_ref() == Some(&e1)
                    && i.state == RecoveryIntentState::Pending
                    && i.kind == "retry"
            }))
        })
        .unwrap();
    assert!(
        !pending_retry,
        "a deterministic refusal schedules no transport backoff"
    );
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Waiting,
        "the lane stays recoverable — no pause for a curable verdict"
    );
}

/// The deleted-remote-head case (#455): the refusal's fresh read
/// resolves to `Absent`, so the re-issued lease expects absence — never
/// a stale `At` the remote no longer holds.
#[test]
fn a_deleted_remote_head_re_mints_against_absent() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("dh1"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Waiting);
    let mut invocation = recorded_invocation(&e1, "dh1-coding");
    invocation.state = InvocationState::Done;
    invocation.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }];
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation {
                invocation: invocation.clone(),
            },
            Effect::InsertInvocation {
                invocation: recorded_check_invocation(&e1, "dh1-check"),
            },
            Effect::InsertObservation {
                observation: check_exit_observation(&e1, "dh1-check"),
            },
        ],
    );
    let branch = format!("work/{}", w.0);
    let emit = |fact: ObservationFact| {
        workloop_core::work::handle_observation(
            &store,
            &config(),
            &Observation {
                delivery: None,
                subject_work_id: Some(w.clone()),
                subject_execution_id: Some(e1.clone()),
                fact,
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    };
    // The remote once held a head the first mint binds as its guard —
    // only the later `Absent` record can explain the re-mint's `None`:
    // without it the re-mint would rebind the observed head.
    emit(ObservationFact::BranchState {
        repository: repo(),
        branch: branch.clone(),
        state: BranchState::At {
            revision: rev("head-leftover"),
        },
    });
    emit(ObservationFact::CapabilityReport {
        host: host(),
        capabilities: vec![CapabilityEntry {
            capability: HostCapability::PushRef,
            support: CapabilityState::Supported,
            authorization: CapabilityState::Authorized,
        }],
    });
    emit(ObservationFact::Artifact {
        invocation_id: invocation.id.clone(),
        required_artifact: "artifact.json".into(),
        state: ArtifactFact::Present {
            digest: "artifact-digest".into(),
        },
    });
    let pushes = |store: &SqliteStore| {
        store
            .transact(|tx| {
                Ok(tx
                    .action_intents()?
                    .into_iter()
                    .filter(|i| matches!(i.action, HostAction::PushRef { .. }))
                    .collect::<Vec<_>>())
            })
            .unwrap()
    };
    assert_eq!(pushes(&store).len(), 1);
    match &pushes(&store)[0].action {
        HostAction::PushRef { expected_prior, .. } => {
            assert_eq!(
                expected_prior.as_ref().map(|p| p.object.as_str()),
                Some("head-leftover"),
                "the first mint binds the observed head"
            );
        }
        other => panic!("expected push intent: {other:?}"),
    }
    // The branch the intent guarded on was deleted: the refusal's read
    // records `Absent` before the receipt, so the re-mint expects absence.
    emit(ObservationFact::BranchState {
        repository: repo(),
        branch: branch.clone(),
        state: BranchState::Absent,
    });
    emit(ObservationFact::HostActionResult {
        action_id: pushes(&store)[0].action_id.clone(),
        authenticated_actor: Some(publisher()),
        status: HostActionStatus::Failed {
            reason: "stale_head".into(),
        },
        effects: vec![],
    });
    let retry = pushes(&store);
    assert_eq!(retry.len(), 2, "the absent position re-issues immediately");
    match &retry[1].action {
        HostAction::PushRef { expected_prior, .. } => {
            assert_eq!(
                *expected_prior, None,
                "a deleted remote head resolves to Absent — the re-mint \
                 never binds a stale At"
            );
        }
        other => panic!("expected push intent: {other:?}"),
    }
}

/// Regression: a deterministic non-transport refusal (`git push:`-class
/// verdicts, transport configuration, contract violations) is terminal
/// under its own class (#455) — it never consumes `transport_retries_used`,
/// schedules no backoff, re-issues no intent, and pauses with the
/// refusal's own classification rather than transport exhaustion.
#[test]
fn a_deterministic_refusal_is_terminal_under_its_own_class() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("dr1"), NOW).unwrap());
    store
        .transact(|tx| {
            let mut work = tx.work(&w)?.unwrap();
            let expected = work.version;
            work.policy.transport_max_retries = 3;
            tx.apply(&Effect::UpdateWork { work, expected })
        })
        .unwrap();
    force_state(&store, &e1, ExecutionState::Waiting);
    let mut invocation = recorded_invocation(&e1, "dr1-coding");
    invocation.state = InvocationState::Done;
    invocation.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }];
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation {
                invocation: invocation.clone(),
            },
            Effect::InsertInvocation {
                invocation: recorded_check_invocation(&e1, "dr1-check"),
            },
            Effect::InsertObservation {
                observation: check_exit_observation(&e1, "dr1-check"),
            },
        ],
    );
    let emit = |fact: ObservationFact| {
        workloop_core::work::handle_observation(
            &store,
            &config(),
            &Observation {
                delivery: None,
                subject_work_id: Some(w.clone()),
                subject_execution_id: Some(e1.clone()),
                fact,
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    };
    emit(ObservationFact::CapabilityReport {
        host: host(),
        capabilities: vec![CapabilityEntry {
            capability: HostCapability::PushRef,
            support: CapabilityState::Supported,
            authorization: CapabilityState::Authorized,
        }],
    });
    emit(ObservationFact::Artifact {
        invocation_id: invocation.id.clone(),
        required_artifact: "artifact.json".into(),
        state: ArtifactFact::Present {
            digest: "artifact-digest".into(),
        },
    });
    let pushes = |store: &SqliteStore| {
        store
            .transact(|tx| {
                Ok(tx
                    .action_intents()?
                    .into_iter()
                    .filter(|i| matches!(i.action, HostAction::PushRef { .. }))
                    .collect::<Vec<_>>())
            })
            .unwrap()
    };
    assert_eq!(pushes(&store).len(), 1);
    emit(ObservationFact::HostActionResult {
        action_id: pushes(&store)[0].action_id.clone(),
        authenticated_actor: Some(publisher()),
        status: HostActionStatus::Failed {
            reason: "git push: ! [remote rejected] refs/heads/x (protected branch hook declined)"
                .into(),
        },
        effects: vec![],
    });
    let usage = store
        .transact(|tx| tx.work_usage(&w))
        .unwrap()
        .unwrap_or_else(|| WorkUsage::new(&w));
    assert_eq!(
        usage.transport_retries_used, 0,
        "a deterministic refusal records under its own class, never the \
         transport account"
    );
    assert_eq!(
        pushes(&store).len(),
        1,
        "a terminal verdict never re-issues the intent"
    );
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Stopping);
    assert_eq!(e.desired_action, Some(DesiredAction::Pause));
    assert!(
        e.pause_reason.as_deref().unwrap_or("").contains("refused"),
        "the refusal's own classification surfaces: {:?}",
        e.pause_reason
    );
}

/// A `git push:` `non-fast-forward` / `fetch first` verdict is a
/// server-side write-policy refusal, not a stale position: under
/// `--force-with-lease` the lease check precedes the update, so the
/// refusal already ran with the guard satisfied — the fresh read
/// records the position the intent bound, and an identical re-issue
/// buys the identical verdict forever, free of the transport account
/// and never paused. Terminal under the deterministic class (#455,
/// shadow review on #717).
#[test]
fn a_non_fast_forward_push_refusal_is_terminal() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("nf1"), NOW).unwrap());
    store
        .transact(|tx| {
            let mut work = tx.work(&w)?.unwrap();
            let expected = work.version;
            work.policy.transport_max_retries = 3;
            tx.apply(&Effect::UpdateWork { work, expected })
        })
        .unwrap();
    force_state(&store, &e1, ExecutionState::Waiting);
    let mut invocation = recorded_invocation(&e1, "nf1-coding");
    invocation.state = InvocationState::Done;
    invocation.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }];
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation {
                invocation: invocation.clone(),
            },
            Effect::InsertInvocation {
                invocation: recorded_check_invocation(&e1, "nf1-check"),
            },
            Effect::InsertObservation {
                observation: check_exit_observation(&e1, "nf1-check"),
            },
        ],
    );
    let branch = format!("work/{}", w.0);
    let emit = |fact: ObservationFact| {
        workloop_core::work::handle_observation(
            &store,
            &config(),
            &Observation {
                delivery: None,
                subject_work_id: Some(w.clone()),
                subject_execution_id: Some(e1.clone()),
                fact,
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    };
    // The remote head the first mint binds as its guard.
    emit(ObservationFact::BranchState {
        repository: repo(),
        branch: branch.clone(),
        state: BranchState::At {
            revision: rev("head-seen"),
        },
    });
    emit(ObservationFact::CapabilityReport {
        host: host(),
        capabilities: vec![CapabilityEntry {
            capability: HostCapability::PushRef,
            support: CapabilityState::Supported,
            authorization: CapabilityState::Authorized,
        }],
    });
    emit(ObservationFact::Artifact {
        invocation_id: invocation.id.clone(),
        required_artifact: "artifact.json".into(),
        state: ArtifactFact::Present {
            digest: "artifact-digest".into(),
        },
    });
    let pushes = |store: &SqliteStore| {
        store
            .transact(|tx| {
                Ok(tx
                    .action_intents()?
                    .into_iter()
                    .filter(|i| matches!(i.action, HostAction::PushRef { .. }))
                    .collect::<Vec<_>>())
            })
            .unwrap()
    };
    assert_eq!(pushes(&store).len(), 1);
    match &pushes(&store)[0].action {
        HostAction::PushRef { expected_prior, .. } => assert_eq!(
            expected_prior.as_ref().map(|p| p.object.as_str()),
            Some("head-seen"),
            "the mint bound the observed remote head"
        ),
        other => panic!("expected push intent: {other:?}"),
    }
    // The refusal's fresh read records the *unchanged* head: the lease
    // held; the server-side fast-forward policy refused the update.
    emit(ObservationFact::BranchState {
        repository: repo(),
        branch: branch.clone(),
        state: BranchState::At {
            revision: rev("head-seen"),
        },
    });
    emit(ObservationFact::HostActionResult {
        action_id: pushes(&store)[0].action_id.clone(),
        authenticated_actor: Some(publisher()),
        status: HostActionStatus::Failed {
            reason: "git push: ! [remote rejected] work/x (non-fast-forward)".into(),
        },
        effects: vec![],
    });
    let usage = store
        .transact(|tx| tx.work_usage(&w))
        .unwrap()
        .unwrap_or_else(|| WorkUsage::new(&w));
    assert_eq!(
        usage.transport_retries_used, 0,
        "a deterministic refusal records under its own class, never the \
         transport account"
    );
    assert_eq!(
        pushes(&store).len(),
        1,
        "an identical re-issue buys the identical verdict — never re-issue"
    );
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Stopping);
    assert_eq!(e.desired_action, Some(DesiredAction::Pause));
    assert!(
        e.pause_reason.as_deref().unwrap_or("").contains("refused"),
        "the refusal's own classification surfaces: {:?}",
        e.pause_reason
    );
}

/// #717 shadow review: the outbox drains pending intents in any
/// Execution state, so a terminal verdict's receipt can land while the
/// Execution is paused — the receipt-time park only fires `waiting`.
/// On resume the refusal's terminality must still park the lane for an
/// operator decision (level-triggered, like `unpublished_produced_hold`),
/// never leave it `waiting` on a Failed intent with no signal.
#[test]
fn a_terminal_refusal_resolved_off_the_waiting_lane_parks_on_resume() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("tp1"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Waiting);
    let mut invocation = recorded_invocation(&e1, "tp1-coding");
    invocation.state = InvocationState::Done;
    invocation.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }];
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation {
                invocation: invocation.clone(),
            },
            Effect::InsertInvocation {
                invocation: recorded_check_invocation(&e1, "tp1-check"),
            },
            Effect::InsertObservation {
                observation: check_exit_observation(&e1, "tp1-check"),
            },
        ],
    );
    let emit = |fact: ObservationFact| {
        workloop_core::work::handle_observation(
            &store,
            &config(),
            &Observation {
                delivery: None,
                subject_work_id: Some(w.clone()),
                subject_execution_id: Some(e1.clone()),
                fact,
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    };
    emit(ObservationFact::CapabilityReport {
        host: host(),
        capabilities: vec![CapabilityEntry {
            capability: HostCapability::PushRef,
            support: CapabilityState::Supported,
            authorization: CapabilityState::Authorized,
        }],
    });
    emit(ObservationFact::Artifact {
        invocation_id: invocation.id.clone(),
        required_artifact: "artifact.json".into(),
        state: ArtifactFact::Present {
            digest: "artifact-digest".into(),
        },
    });
    let pushes = |store: &SqliteStore| {
        store
            .transact(|tx| {
                Ok(tx
                    .action_intents()?
                    .into_iter()
                    .filter(|i| matches!(i.action, HostAction::PushRef { .. }))
                    .collect::<Vec<_>>())
            })
            .unwrap()
    };
    assert_eq!(pushes(&store).len(), 1);

    // The pending push drains while the Execution is parked: the
    // deterministic refusal records the intent Failed but applies no
    // park — the receipt-time gate only fires `waiting`.
    force_state(&store, &e1, ExecutionState::Paused);
    emit(ObservationFact::HostActionResult {
        action_id: pushes(&store)[0].action_id.clone(),
        authenticated_actor: Some(publisher()),
        status: HostActionStatus::Failed {
            reason: "git push: ! [remote rejected] work/x (protected branch hook declined)".into(),
        },
        effects: vec![],
    });
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Paused,
        "the receipt cannot move a parked Execution"
    );

    // On resume the verdict is still terminal — the pass parks for an
    // operator decision instead of wedging `waiting` on the Failed
    // intent.
    force_state(&store, &e1, ExecutionState::Waiting);
    emit(ObservationFact::Artifact {
        invocation_id: invocation.id.clone(),
        required_artifact: "artifact.json".into(),
        state: ArtifactFact::Present {
            digest: "artifact-digest".into(),
        },
    });
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Stopping);
    assert_eq!(e.desired_action, Some(DesiredAction::Pause));
    assert!(
        e.pause_reason.as_deref().unwrap_or("").contains("refused"),
        "the resume-side park carries the refusal classification: {:?}",
        e.pause_reason
    );
    assert_eq!(
        pushes(&store).len(),
        1,
        "a terminal verdict never re-issues the intent"
    );
}

/// Same level-triggered park for the `open_change_request` stage: a
/// deterministic `gh api` refusal whose receipt lands off the waiting
/// lane parks on resume instead of silently dropping the re-mint gate.
#[test]
fn a_terminal_open_refusal_resolved_off_the_waiting_lane_parks_on_resume() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("to1"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Waiting);
    let mut invocation = recorded_invocation(&e1, "to1-coding");
    invocation.state = InvocationState::Done;
    invocation.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }];
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation {
                invocation: invocation.clone(),
            },
            Effect::InsertInvocation {
                invocation: recorded_check_invocation(&e1, "to1-check"),
            },
            Effect::InsertObservation {
                observation: check_exit_observation(&e1, "to1-check"),
            },
        ],
    );
    let emit = |fact: ObservationFact| {
        workloop_core::work::handle_observation(
            &store,
            &config(),
            &Observation {
                delivery: None,
                subject_work_id: Some(w.clone()),
                subject_execution_id: Some(e1.clone()),
                fact,
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    };
    emit(ObservationFact::CapabilityReport {
        host: host(),
        capabilities: vec![
            CapabilityEntry {
                capability: HostCapability::PushRef,
                support: CapabilityState::Supported,
                authorization: CapabilityState::Authorized,
            },
            CapabilityEntry {
                capability: HostCapability::ChangeRequestCreate,
                support: CapabilityState::Supported,
                authorization: CapabilityState::Authorized,
            },
        ],
    });
    emit(ObservationFact::Artifact {
        invocation_id: invocation.id.clone(),
        required_artifact: "artifact.json".into(),
        state: ArtifactFact::Present {
            digest: "artifact-digest".into(),
        },
    });
    let intents = |store: &SqliteStore| store.transact(|tx| tx.action_intents()).unwrap();
    let push = intents(&store)
        .iter()
        .find(|i| matches!(i.action, HostAction::PushRef { .. }))
        .expect("the push intent minted")
        .clone();
    emit(ObservationFact::HostActionResult {
        action_id: push.action_id.clone(),
        authenticated_actor: Some(publisher()),
        status: HostActionStatus::Applied,
        effects: vec![NormalizedEffectFact::RefPublished {
            repository: repo(),
            branch: format!("work/{}", w.0),
            produced: rev("artifact-digest"),
            observed: rev("artifact-digest"),
            relation: RefRelation::Equal,
        }],
    });
    let open = intents(&store)
        .iter()
        .find(|i| matches!(i.action, HostAction::OpenChangeRequest { .. }))
        .expect("the open intent minted after the applied push")
        .clone();

    // The pending open drains while the Execution is parked — the
    // deterministic `gh api` refusal records Failed with no park.
    force_state(&store, &e1, ExecutionState::Paused);
    emit(ObservationFact::HostActionResult {
        action_id: open.action_id.clone(),
        authenticated_actor: Some(publisher()),
        status: HostActionStatus::Failed {
            reason: "gh api repos/x/pulls: 422 Validation Failed".into(),
        },
        effects: vec![],
    });
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Paused,
        "the receipt cannot move a parked Execution"
    );

    // On resume the open arm parks instead of returning early on the
    // terminal Failed intent.
    force_state(&store, &e1, ExecutionState::Waiting);
    emit(ObservationFact::Artifact {
        invocation_id: invocation.id.clone(),
        required_artifact: "artifact.json".into(),
        state: ArtifactFact::Present {
            digest: "artifact-digest".into(),
        },
    });
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Stopping);
    assert_eq!(e.desired_action, Some(DesiredAction::Pause));
    assert!(
        e.pause_reason.as_deref().unwrap_or("").contains("refused"),
        "the resume-side park carries the refusal classification: {:?}",
        e.pause_reason
    );
}

/// Regression: a `ChangeOpened` effect riding along on a NON-open
/// receipt (e.g. a verified push) cannot establish the diff target —
/// adoption requires an applied `open_change_request` intent whose
/// immutable payload the effect matches.
#[test]
fn a_smuggled_open_effect_in_a_push_receipt_creates_no_diff_target() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, _e) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("sm1"), NOW).unwrap());
    apply_effects(
        &store,
        &[Effect::InsertHostActionIntent {
            intent: HostActionIntent {
                action_id: "act-smuggle".into(),
                work_id: w.clone(),
                host: host(),
                repository: repo(),
                role: ActorRole::Publication,
                actor: publisher(),
                action: HostAction::PushRef {
                    branch: format!("work/{}", w.0),
                    produced: rev("artifact-digest"),
                    expected_prior: None,
                },
                payload_digest: "test".into(),
                status: HostActionStatus::Pending,
                authenticated_actor: None,
                effects: vec![],
                created_seq: 0,
            },
        }],
    );
    // The receipt legitimately verifies the push — and smuggles a
    // fully-formed ChangeOpened alongside it.
    workloop_core::work::handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: None,
            fact: ObservationFact::HostActionResult {
                action_id: "act-smuggle".into(),
                authenticated_actor: Some(publisher()),
                status: HostActionStatus::Applied,
                effects: vec![
                    NormalizedEffectFact::RefPublished {
                        repository: repo(),
                        branch: format!("work/{}", w.0),
                        produced: rev("artifact-digest"),
                        observed: rev("artifact-digest"),
                        relation: RefRelation::Equal,
                    },
                    NormalizedEffectFact::ChangeOpened {
                        change: change(),
                        head: rev("h-smuggled"),
                        source_branch: format!("work/{}", w.0),
                        target_branch: "main".into(),
                    },
                ],
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let value = store
        .transact(|tx| workloop_core::projection::work_detail(tx, &w, NOW))
        .unwrap();
    let workloop_core::projection::QueryResult::Found { value, .. } = value else {
        panic!("expected found")
    };
    assert!(
        value.current_change.is_none(),
        "a non-open receipt's ChangeOpened must not establish the diff target"
    );
    // The push itself still reconciled applied — only the smuggled
    // effect is inadmissible.
    store
        .transact(|tx| {
            let push = tx
                .action_intents()?
                .into_iter()
                .find(|i| i.action_id == "act-smuggle")
                .unwrap();
            assert_eq!(push.status, HostActionStatus::Applied);
            Ok(())
        })
        .unwrap();
}

/// Regression: a store file stamped with the CURRENT format version but
/// holding a foreign schema is refused before any mutating pragma — the
/// version stamp alone is not proof of the recognized schema.
#[test]
fn a_versioned_file_without_the_recognized_schema_is_refused() {
    let root = temp_root("cutover-foreign-v1");
    let db = root.join("store.db");
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch("CREATE TABLE foreign_rows (id TEXT);")
            .unwrap();
        conn.pragma_update(None, "user_version", 1i64).unwrap();
    }
    match SqliteStore::open(&db, 1) {
        Err(StoreError::UnsupportedFormat { detail }) => {
            assert!(detail.contains("schema"), "detail: {detail}");
        }
        Err(e) => panic!("expected UnsupportedFormat, got {e:?}"),
        Ok(_) => panic!("expected UnsupportedFormat, got an open store"),
    }
    // The refusal must not mutate the foreign file: journal mode stays
    // the file's own and no WAL sidecars appear.
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        let mode: String = conn
            .query_row("PRAGMA journal_mode", [], |r| r.get(0))
            .unwrap();
        assert_eq!(mode, "delete", "a refused v1 file must not be re-journaled");
    }
    assert!(
        !db.with_extension("db-wal").exists() && !db.with_extension("db-shm").exists(),
        "a refused open must not leave WAL sidecars"
    );
}

/// Regression: a file stamped v2 but missing v2-era tables is refused —
/// the additive migration may recreate only the post-v2 additions on an
/// honest v2 file, never a damaged one.
#[test]
fn a_versioned_file_missing_the_v2_schema_is_refused() {
    let root = temp_root("cutover-foreign-v2");
    let db = root.join("store.db");
    {
        let _store = SqliteStore::open(&db, 1).unwrap();
    }
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch("DROP TABLE artifact_handoffs; PRAGMA user_version=2;")
            .unwrap();
    }
    match SqliteStore::open(&db, 1) {
        Err(StoreError::UnsupportedFormat { detail }) => {
            assert!(detail.contains("v2"), "detail: {detail}");
        }
        Err(e) => panic!("expected UnsupportedFormat, got {e:?}"),
        Ok(_) => panic!("a stamped v2 file missing v2 tables must be refused"),
    }
    let conn = rusqlite::Connection::open(&db).unwrap();
    let exists: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='artifact_handoffs')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(!exists, "a refused open must not recreate dropped tables");
}

/// Regression: a store created by the previous release — stamped v1,
/// full base schema, none of this slice's additive tables — opens and
/// is upgraded in place. Refusing it as "not the recognized schema"
/// would lock every existing installation out of its own store.
#[test]
fn a_previous_release_v1_store_is_upgraded_in_place() {
    let root = temp_root("cutover-previous-v1");
    let db = root.join("store.db");
    let (work_id, execution_id) = {
        let store = SqliteStore::open(&db, 1).unwrap();
        let request = submit("k-prev");
        let (work_id, execution_id) =
            accepted_with_execution(&handle_command(&store, &config(), &request, NOW).unwrap());
        (work_id, execution_id)
    };
    // Roll the file back to the previous release's table set and its
    // v1 stamp: every base table intact, the additive tables this
    // slice added dropped.
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "DROP TABLE run_lease; DROP TABLE recovery_intents; DROP TABLE body_catalog; \
             PRAGMA user_version=1;",
        )
        .unwrap();
    }
    // Open upgrades in place instead of refusing the file.
    let store = SqliteStore::open(&db, 1).expect("a previous-release v1 store opens");
    // Base rows survived the upgrade.
    let work = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .expect("base rows survive the upgrade");
    assert_eq!(work.id, work_id);
    let execution = store
        .transact(|tx| tx.execution(&execution_id))
        .unwrap()
        .expect("execution row survives the upgrade");
    assert_eq!(execution.state, ExecutionState::Queued);
    // The additive tables are installed and usable again (`open` itself
    // re-verifies the full expected table set before returning).
    assert!(store.body_state("no-such-body").unwrap().is_none());
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(version, 43, "the upgrade lands on the current format");
    }
    // Re-opening after the upgrade is a no-op, not a second migration.
    drop(store);
    let again = SqliteStore::open(&db, 1).expect("reopen after upgrade");
    assert!(again.body_state("no-such-body").unwrap().is_none());
}

/// #326 upgrade path: a live-marker conflict `ineligible` refusal
/// persisted before `CommandDecision::Rejected.transient` existed is
/// a parked exclusion marker — it would replay verbatim forever even
/// after the claim or binding released. The v34 upgrade deletes that
/// ledger row (linked candidates repair to `capacity_deferred`) so
/// the same replay identity re-decides fresh, while a fact-based
/// `ineligible` keeps its durable record.
#[test]
fn a_pre_v34_store_releases_parked_claim_conflict_refusals() {
    let root = temp_root("cutover-v34-parked");
    let db = root.join("store.db");
    let request = submit("k-parked");
    {
        let _store = SqliteStore::open(&db, 1).unwrap();
    }
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch("PRAGMA foreign_keys=ON;").unwrap();
        // The row exactly as pre-change code persisted it: a rejected
        // `ineligible` decision with no `transient` member and the
        // claim-conflict evidence string, keyed to this request's
        // replay identity so a resubmission would replay it.
        conn.execute(
            "INSERT INTO commands (origin, actor_kind, actor_id, \
             idempotency_key, payload_digest, canonical_payload, \
             command_id, decision, seq) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
            rusqlite::params![
                request.origin.0,
                "human",
                "op",
                request.idempotency_key,
                payload_digest(
                    &request.origin,
                    &request.actor,
                    &request.idempotency_key,
                    &request.body
                ),
                canonical_payload(
                    &request.origin,
                    &request.actor,
                    &request.idempotency_key,
                    &request.body
                ),
                "cmd-parked",
                "{\"status\":\"rejected\",\"command_id\":\"cmd-parked\",\"reason\":\"ineligible\",\"current_work_id\":\"w_owner\",\"current_version\":null,\"evidence\":[\"issue i_7 already claimed by w_owner\"],\"committed_at\":4}",
                4,
            ],
        )
        .unwrap();
        // The same pre-change persistence shape for an adopt's live
        // change-binding conflict — a parked marker that must release
        // alongside the claim-conflict row.
        conn.execute(
            "INSERT INTO commands (origin, actor_kind, actor_id, \
             idempotency_key, payload_digest, canonical_payload, \
             command_id, decision, seq) VALUES ('cli','human','op', \
             'k-adopt-parked', 'd', X'00', 'cmd-adopt-parked', \
             '{\"status\":\"rejected\",\"command_id\":\"cmd-adopt-parked\",\"reason\":\"ineligible\",\"current_work_id\":\"w_bound\",\"current_version\":null,\"evidence\":[\"change request cr_9 already bound to w_bound\"],\"committed_at\":5}', 5)",
            [],
        )
        .unwrap();
        // A fact-based `ineligible` refusal is durable by contract and
        // must survive the cleanup.
        conn.execute(
            "INSERT INTO commands (origin, actor_kind, actor_id, \
             idempotency_key, payload_digest, canonical_payload, \
             command_id, decision, seq) VALUES ('cli','human','op', \
             'k-fact', 'd', X'00', 'cmd-fact', \
             '{\"status\":\"rejected\",\"command_id\":\"cmd-fact\",\"reason\":\"ineligible\",\"current_work_id\":\"w_x\",\"current_version\":null,\"evidence\":[\"retry requires a confirmed failed Execution\"],\"committed_at\":6}', 6)",
            [],
        )
        .unwrap();
        // A run row and the two link-bearing candidate statuses
        // pointing at the parked decision.
        conn.execute_batch(
            "INSERT INTO intake_runs (run_id, trigger, selector_id, \
             selector_version, policy_revision, state, request_payload, \
             request_digest, owner_pid, owner_started_at, owner_nonce, \
             created_unix_seconds, recorded_seq) \
             VALUES ('r-parked', 'manual', 'sel', 1, 0, 'interrupted', X'00', 'd', \
             1, 't', 'n', 0, 0); \
             INSERT INTO intake_candidates (run_id, ordinal, proposal_key, \
             replay_key, payload, payload_digest, status, status_reason, \
             command_id, work_id, committed_seq, recorded_seq) VALUES \
             ('r-parked', 0, 'pk-1', 'proposal/sel:pk-1', X'00', 'd', \
             'rejected', 'ineligible', 'cmd-parked', NULL, 4, 0), \
             ('r-parked', 1, 'pk-2', 'proposal/sel:pk-2', X'00', 'd', \
             'replayed', 'ineligible', 'cmd-parked', NULL, 4, 0); \
             PRAGMA user_version=33;",
        )
        .unwrap();
    }
    let store = SqliteStore::open(&db, 1).unwrap();
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(version, 43, "the upgrade lands on the current format");
        let parked: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM commands WHERE command_id='cmd-parked'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(parked, 0, "the parked claim-conflict refusal is released");
        let adopt_parked: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM commands WHERE command_id='cmd-adopt-parked'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            adopt_parked, 0,
            "the parked binding-conflict refusal is released"
        );
        let fact: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM commands WHERE command_id='cmd-fact'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(fact, 1, "a fact-based ineligible keeps its durable record");
        let mut stmt = conn
            .prepare(
                "SELECT status, command_id, work_id, committed_seq \
                 FROM intake_candidates ORDER BY ordinal",
            )
            .unwrap();
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, Option<i64>>(3)?,
                ))
            })
            .unwrap();
        let mut repaired = 0;
        for row in rows {
            let (status, command_id, work_id, committed_seq) = row.unwrap();
            assert_eq!(status, "capacity_deferred");
            assert!(
                command_id.is_none() && work_id.is_none() && committed_seq.is_none(),
                "a released decision's candidate carries no decision links"
            );
            repaired += 1;
        }
        assert_eq!(repaired, 2);
    }
    // The same replay identity re-decides fresh — the parked refusal
    // is gone — and the new decision replays durably from now on.
    let decision = handle_command(&store, &config(), &request, NOW).unwrap();
    accepted(&decision);
    let replayed = handle_command(&store, &config(), &request, NOW).unwrap();
    match (&decision, &replayed) {
        (
            CommandDecision::Accepted {
                command_id: first, ..
            },
            CommandDecision::Accepted {
                command_id: second, ..
            },
        ) => assert_eq!(
            first, second,
            "the fresh decision replays under the same key"
        ),
        _ => panic!("expected accepted decisions, got {decision:?} then {replayed:?}"),
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// #577: a produce that settles `invalid:nothing_produced` can never
/// name a revision — the durable verdict is complete and empty, so
/// the publish lane would hold `waiting` forever. The sweep
/// re-queues the same producing role through the ordinary admission
/// seam: budgets bound the re-drive and name the outcome when the
/// account is spent.
#[test]
fn a_nothing_produced_fix_requeues_the_producing_role() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("np1"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Waiting);
    let mut coding = recorded_invocation(&e1, "np1-coding");
    coding.state = InvocationState::Done;
    coding.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }];
    let mut fix = recorded_invocation(&e1, "np1-fix");
    fix.role = InvocationRole::Fix;
    fix.state = InvocationState::Done;
    fix.request_id = format!("{}:inv:1", e1.0);
    fix.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }];
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation { invocation: coding },
            Effect::InsertInvocation {
                invocation: fix.clone(),
            },
            // A no-op run still lands the manifest fact; the durable
            // produce record is the terminal `nothing_produced` verdict.
            Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: None,
                    subject_execution_id: Some(e1.clone()),
                    fact: ObservationFact::Artifact {
                        invocation_id: fix.id.clone(),
                        required_artifact: "artifact.json".into(),
                        state: ArtifactFact::Present {
                            digest: "artifact-digest".into(),
                        },
                    },
                    observed_unix_seconds: NOW,
                },
            },
            Effect::UpsertHandoff {
                handoff: ArtifactHandoff {
                    artifact_id: "np1-fix/artifact.json".into(),
                    invocation_id: fix.id.clone(),
                    request_id: fix.request_id.clone(),
                    work_id: w.clone(),
                    execution_id: e1.clone(),
                    base: "base-sha".into(),
                    produced: None,
                    manifest_digest: None,
                    state: HandoffState::Invalid,
                    invalid_reason: Some("nothing_produced".into()),
                    attempt: 0,
                    verification_placement: None,
                    recorded_seq: 0,
                },
                expected_seq: 0,
            },
        ],
    );

    let report = sweep(&store, &config(), NOW).unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Ready,
        "the empty produce re-queues the producing role: {report:?}"
    );
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert!(
        pending
            .iter()
            .any(|r| r.execution_id == e1 && r.role == InvocationRole::Fix),
        "a fresh Fix request is durable: {pending:?}"
    );
}

/// #577: the remote form of the same wedge — the bound request's
/// collection row settles `Invalid` on `nothing_produced`, emitting
/// no artifact facts at all. The lane re-queues exactly like the
/// local handoff verdict.
#[test]
fn an_invalid_nothing_produced_collection_requeues_the_producing_role() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("np2"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Waiting);
    let mut fix = recorded_invocation(&e1, "np2-fix");
    fix.role = InvocationRole::Fix;
    fix.state = InvocationState::Done;
    fix.request_id = format!("{}:inv:1", e1.0);
    fix.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }];
    let binding = workloop_core::executor::ExecutorBinding::new(
        workloop_core::executor::ExecutorBindingFields {
            installation_id: "install-a".into(),
            endpoint_id: "executor-a".into(),
            endpoint_identity_digest: "a".repeat(64),
            bound_incarnation_id: "boot-7f1c".into(),
            protocol_version: workloop_core::executor::EXECUTOR_PROTOCOL_V1.into(),
            capabilities_digest: "e".repeat(64),
            launch_config_digest: "c".repeat(64),
            request_id: fix.request_id.clone(),
            invocation_id: fix.id.0.clone(),
            request_digest: "b".repeat(64),
            deadline_unix_ms: 1_800_000_000_000,
            limits: workloop_core::executor::ExecutorLimits {
                max_input_bytes: 4 * 1024 * 1024,
                max_output_bytes: 4 * 1024 * 1024,
                max_item_count: 64,
                operation_timeout_ms: 3_600_000,
            },
        },
    )
    .unwrap();
    let entries = vec![];
    let collection = workloop_core::executor::ExecutorCollection::new(
        workloop_core::executor::ExecutorCollectionRecord {
            request_id: fix.request_id.clone(),
            invocation_id: fix.id.0.clone(),
            collection_id: "col-1".into(),
            collection_digest: workloop_core::executor::collection_digest(&entries).unwrap(),
            stop_proof: "stop-proof".into(),
            entries,
            artifact_ids: vec![],
            report_truncated: false,
            log_truncated: false,
        },
        workloop_core::executor::ExecutorCollectionState::Invalid,
        Some("nothing_produced".into()),
        0,
    )
    .unwrap();
    apply_effects(
        &store,
        &[
            Effect::InsertRequest {
                request: InvocationRequest {
                    resume_note: None,
                    placement: None,
                    request_id: fix.request_id.clone(),
                    work_id: _w.clone(),
                    execution_id: e1.clone(),
                    role: InvocationRole::Fix,
                    spec_revision: 1,
                    payload: serde_json::json!({}),
                    adapter_binding: None,
                },
            },
            Effect::InsertInvocation { invocation: fix },
            Effect::InsertExecutorBinding { binding },
            Effect::UpsertExecutorCollection {
                collection,
                expected_seq: 0,
            },
        ],
    );

    let report = sweep(&store, &config(), NOW).unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Ready,
        "the invalid collection re-queues the producing role: {report:?}"
    );
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert!(
        pending
            .iter()
            .any(|r| r.execution_id == e1 && r.role == InvocationRole::Fix),
        "a fresh Fix request is durable: {pending:?}"
    );
}

/// A produce still resolving is not the wedge: a handoff row that
/// has not reached its terminal `Invalid` verdict keeps the lane
/// waiting — the pending window, never a re-queue.
#[test]
fn an_unresolved_produce_stays_waiting() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("np3"), NOW).unwrap());
    force_state(&store, &e1, ExecutionState::Waiting);
    let mut fix = recorded_invocation(&e1, "np3-fix");
    fix.role = InvocationRole::Fix;
    fix.state = InvocationState::Done;
    fix.required_artifacts = vec![RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }];
    apply_effects(
        &store,
        &[
            Effect::InsertInvocation {
                invocation: fix.clone(),
            },
            Effect::UpsertHandoff {
                handoff: ArtifactHandoff {
                    artifact_id: "np3-fix/artifact.json".into(),
                    invocation_id: fix.id.clone(),
                    request_id: fix.request_id.clone(),
                    work_id: w.clone(),
                    execution_id: e1.clone(),
                    base: "base-sha".into(),
                    produced: None,
                    manifest_digest: None,
                    state: HandoffState::BundleWritten,
                    invalid_reason: None,
                    attempt: 0,
                    verification_placement: None,
                    recorded_seq: 0,
                },
                expected_seq: 0,
            },
        ],
    );

    let report = sweep(&store, &config(), NOW).unwrap();
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Waiting,
        "an in-flight produce keeps waiting: {report:?}"
    );
    let pending = store.transact(|tx| tx.pending_requests()).unwrap();
    assert!(
        pending.iter().all(|r| r.role != InvocationRole::Fix),
        "no re-queue while the produce is unsettled: {pending:?}"
    );
}

/// #578: a bound change request the operator closed out-of-band
/// retires the applied `open_change_request` stage — the receipt
/// stays durable history, but satisfaction re-derives from the
/// newest lifecycle evidence, so publication re-mints the open
/// instead of watching a dead change forever. A reopened change
/// reports a fresh `ChangeHead` and re-satisfies without a re-mint.
#[test]
fn a_closed_bound_change_retires_the_open_stage() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("cc1"), NOW).unwrap());
    seed_completion_evidence_minus_assessment(&store, &w, &e1, "cc1");
    let open_intents = |store: &SqliteStore| -> Vec<(String, HostActionStatus)> {
        store
            .transact(|tx| {
                Ok(tx
                    .action_intents()?
                    .iter()
                    .filter(|i| {
                        i.work_id == w && matches!(i.action, HostAction::OpenChangeRequest { .. })
                    })
                    .map(|i| (i.action_id.clone(), i.status.clone()))
                    .collect())
            })
            .unwrap()
    };
    // The publication effect the re-mint needs authorized.
    emit_work_fact(
        &store,
        &w,
        ObservationFact::CapabilityReport {
            host: host(),
            capabilities: vec![CapabilityEntry {
                capability: HostCapability::ChangeRequestCreate,
                support: CapabilityState::Supported,
                authorization: CapabilityState::Authorized,
            }],
        },
    );
    // A close naming a different change is not this lane's evidence.
    emit_work_fact(
        &store,
        &w,
        ObservationFact::ChangeClosed {
            change: ChangeRequestRef {
                repository: repo(),
                change_request: ChangeRequestId::trusted("cr-other"),
                display_number: Some(99),
            },
        },
    );
    assert_eq!(
        open_intents(&store).len(),
        1,
        "a foreign close never retires the stage"
    );
    // The bound change closes out-of-band; the refresh records it.
    emit_work_fact(
        &store,
        &w,
        ObservationFact::ChangeClosed { change: change() },
    );
    let opens = open_intents(&store);
    assert_eq!(
        opens.iter().map(|(_, status)| status).collect::<Vec<_>>(),
        vec![&HostActionStatus::Applied, &HostActionStatus::Pending],
        "the applied open stays history; a fresh open re-mints"
    );
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Waiting,
        "the lane waits on the re-minted open's receipt, not the dead change"
    );

    // The re-minted open applies, binding a fresh change request —
    // the old close is history for `cr-1`, never evidence against it.
    let reminted = opens[1].0.clone();
    let fresh = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-2"),
        display_number: Some(2),
    };
    emit_work_fact(
        &store,
        &w,
        ObservationFact::HostActionResult {
            action_id: reminted,
            authenticated_actor: Some(publisher()),
            status: HostActionStatus::Applied,
            effects: vec![NormalizedEffectFact::ChangeOpened {
                change: fresh.clone(),
                head: rev("sha-2"),
                source_branch: format!("work/{}", w.0),
                target_branch: "main".into(),
            }],
        },
    );
    emit_work_fact(
        &store,
        &w,
        ObservationFact::ChangeHead {
            change: fresh,
            head: rev("sha-2"),
        },
    );
    assert_eq!(
        open_intents(&store).len(),
        2,
        "the stage re-satisfies on the fresh change — no further re-mint"
    );
}

/// Pin every listed requirement to one environment key — the
/// single-environment shape a fully-run drive leaves.
fn env_pins(failing: &[String], env: &str) -> std::collections::HashMap<String, String> {
    failing
        .iter()
        .cloned()
        .map(|r| (r, env.to_string()))
        .collect()
}

/// #693: the base-revision baseline records one durable row per
/// (repository, base, environment key, command set) — a replay of
/// identical content is absorbed, differing content under the same
/// key is a `ConstraintConflict`, and `baseline_failure_split` names
/// `pre_existing` vs `introduced_by_change` against the row recorded
/// under the artifact's own pinned environment.
#[test]
fn a_recorded_baseline_classifies_work_failures() {
    let store = SqliteStore::in_memory(1).unwrap();
    let baseline = |env: &str, failures: &[&str], seq: i64| VerificationBaseline {
        id: format!("vb-{seq}"),
        repository: "test-host/local-repo".into(),
        base: "base-sha".into(),
        environment_key: env.into(),
        command_set_digest: "set-a".into(),
        known_base_failures: failures.iter().map(|s| s.to_string()).collect(),
        state: VerificationBaselineState::Recorded,
        detail: None,
        recorded_seq: seq,
    };

    let first = baseline(
        "env-a",
        &["verification_argv[0]", "verification_argv[2]"],
        1,
    );
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertVerificationBaseline {
                baseline: first.clone(),
            })
        })
        .unwrap();
    let rows = store
        .transact(|tx| tx.verification_baselines("test-host/local-repo", "base-sha"))
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].known_base_failures,
        vec!["verification_argv[0]", "verification_argv[2]"]
    );

    // Identical replay under a fresh id is absorbed; a different
    // failure set under the same key conflicts — the recorded
    // baseline never silently changes.
    let mut replay = baseline(
        "env-a",
        &["verification_argv[0]", "verification_argv[2]"],
        2,
    );
    replay.id = "vb-replay".into();
    store
        .transact(|tx| tx.apply(&Effect::InsertVerificationBaseline { baseline: replay }))
        .unwrap();
    assert_eq!(
        store
            .transact(|tx| tx.verification_baselines("test-host/local-repo", "base-sha"))
            .unwrap()
            .len(),
        1
    );
    let differing = baseline("env-a", &["verification_argv[1]"], 3);
    assert!(
        matches!(
            store.transact(|tx| {
                tx.apply(&Effect::InsertVerificationBaseline {
                    baseline: differing,
                })
            }),
            Err(StoreError::ConstraintConflict { .. })
        ),
        "differing content under one key is a conflict, never an overwrite"
    );

    // A second environment key re-keys rather than overwrites; the
    // row under the artifact's pinned environment classifies.
    let second = baseline("env-b", &["verification_argv[0]"], 4);
    store
        .transact(|tx| tx.apply(&Effect::InsertVerificationBaseline { baseline: second }))
        .unwrap();
    assert_eq!(
        store
            .transact(|tx| tx.verification_baselines("test-host/local-repo", "base-sha"))
            .unwrap()
            .len(),
        2
    );

    let failing = vec![
        "verification_argv[0]".to_string(),
        "verification_argv[1]".to_string(),
    ];
    // An artifact pinned to env-a splits against env-a's row —
    // `verification_argv[2]` is pre-existing there too.
    let split = store
        .transact(|tx| {
            workloop_core::work::baseline_failure_split(
                tx,
                "test-host/local-repo",
                "base-sha",
                "set-a",
                &env_pins(&failing, "env-a"),
                &failing,
            )
        })
        .unwrap()
        .expect("the artifact's own environment baseline classifies");
    assert_eq!(split.pre_existing, vec!["verification_argv[0]"]);
    assert_eq!(split.introduced, vec!["verification_argv[1]"]);
    assert_eq!(split.degraded, None);

    // env-b's row exists alongside; an artifact pinned to env-b
    // classifies against it and never against env-a's.
    let split = store
        .transact(|tx| {
            workloop_core::work::baseline_failure_split(
                tx,
                "test-host/local-repo",
                "base-sha",
                "set-a",
                &env_pins(&failing, "env-b"),
                &failing,
            )
        })
        .unwrap()
        .expect("env-b's baseline classifies env-b's artifact");
    assert_eq!(split.pre_existing, vec!["verification_argv[0]"]);
    assert_eq!(split.introduced, vec!["verification_argv[1]"]);

    // An environment no baseline row names never classifies — a
    // foreign environment's row can never stand in, whichever order
    // the rows were minted in.
    assert!(
        store
            .transact(|tx| workloop_core::work::baseline_failure_split(
                tx,
                "test-host/local-repo",
                "base-sha",
                "set-a",
                &env_pins(&failing, "env-c"),
                &failing,
            ))
            .unwrap()
            .is_none(),
        "a baseline measured under a different environment cannot classify"
    );

    // A different command set or a different base has no baseline —
    // failures stay unclassified, the status-quo read.
    assert!(
        store
            .transact(|tx| workloop_core::work::baseline_failure_split(
                tx,
                "test-host/local-repo",
                "base-sha",
                "set-b",
                &env_pins(&failing, "env-a"),
                &failing,
            ))
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .transact(|tx| workloop_core::work::baseline_failure_split(
                tx,
                "test-host/local-repo",
                "other-base",
                "set-a",
                &env_pins(&failing, "env-a"),
                &failing,
            ))
            .unwrap()
            .is_none()
    );
}

/// #693: a `Degraded` baseline is retryable — it records a
/// measurement that never ran, so a later attempt under the same
/// key replaces it rather than pinning the environment's baseline
/// on a transient failure. A `Recorded` row keeps the strict rule:
/// identical replay absorbed, differing content a
/// `ConstraintConflict`.
#[test]
fn a_degraded_baseline_is_replaced_by_a_later_attempt() {
    let store = SqliteStore::in_memory(1).unwrap();
    let degraded = VerificationBaseline {
        id: "vb-deg".into(),
        repository: "test-host/local-repo".into(),
        base: "base-sha".into(),
        environment_key: "env-a".into(),
        command_set_digest: "set-a".into(),
        known_base_failures: vec![],
        state: VerificationBaselineState::Degraded,
        detail: Some("verification.baseline_deadline: ...".into()),
        recorded_seq: 1,
    };
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertVerificationBaseline {
                baseline: degraded.clone(),
            })
        })
        .unwrap();

    // The retry that runs to a verdict supersedes the degraded row
    // under the same key.
    let recorded = VerificationBaseline {
        id: "vb-rec".into(),
        state: VerificationBaselineState::Recorded,
        detail: None,
        known_base_failures: vec!["verification_argv[0]".to_string()],
        recorded_seq: 2,
        ..degraded
    };
    store
        .transact(|tx| tx.apply(&Effect::InsertVerificationBaseline { baseline: recorded }))
        .unwrap();
    let rows = store
        .transact(|tx| tx.verification_baselines("test-host/local-repo", "base-sha"))
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].state, VerificationBaselineState::Recorded);
    assert_eq!(rows[0].known_base_failures, vec!["verification_argv[0]"]);

    // …and a `Recorded` row keeps the strict contract: a differing
    // write under its key still conflicts, never overwrites.
    let mut differing = rows[0].clone();
    differing.id = "vb-other".into();
    differing.known_base_failures = vec!["verification_argv[1]".to_string()];
    assert!(matches!(
        store.transact(|tx| {
            tx.apply(&Effect::InsertVerificationBaseline {
                baseline: differing,
            })
        }),
        Err(StoreError::ConstraintConflict { .. })
    ));
}

/// #693: a degraded baseline attributes nothing to the base — every
/// failure stays `unclassified` (the status-quo read, never
/// `introduced` on an unmeasured base) and the row's detail reports
/// why the baseline could not run.
#[test]
fn a_degraded_baseline_attributes_nothing() {
    let store = SqliteStore::in_memory(1).unwrap();
    let degraded = VerificationBaseline {
        id: "vb-deg".into(),
        repository: "test-host/local-repo".into(),
        base: "base-sha".into(),
        environment_key: "env-a".into(),
        command_set_digest: "set-a".into(),
        known_base_failures: vec![],
        state: VerificationBaselineState::Degraded,
        detail: Some("verification.base_unresolvable: ...".into()),
        recorded_seq: 1,
    };
    store
        .transact(|tx| tx.apply(&Effect::InsertVerificationBaseline { baseline: degraded }))
        .unwrap();

    let failing = vec!["verification_argv[0]".to_string()];
    let split = store
        .transact(|tx| {
            workloop_core::work::baseline_failure_split(
                tx,
                "test-host/local-repo",
                "base-sha",
                "set-a",
                &env_pins(&failing, "env-a"),
                &failing,
            )
        })
        .unwrap()
        .expect("a degraded baseline still answers");
    assert_eq!(split.unclassified, failing);
    assert!(split.introduced.is_empty());
    assert!(split.pre_existing.is_empty());
    assert_eq!(
        split.degraded.as_deref(),
        Some("verification.base_unresolvable: ...")
    );
}

// ---- #709: extend-budget — the recorded operator answer to automatic_time_exhausted ----

fn extend_budget(
    key: &str,
    work_id: &WorkId,
    expected_version: WorkVersion,
    seconds: u64,
    rationale: &str,
) -> CommandRequest {
    req(
        key,
        CommandBody::ExtendBudget {
            work_id: work_id.clone(),
            expected_work_version: expected_version,
            additional_seconds: seconds,
            rationale: rationale.into(),
        },
    )
}

fn retry_execution(
    key: &str,
    work_id: &WorkId,
    expected_version: WorkVersion,
    execution_id: &ExecutionId,
) -> CommandRequest {
    req(
        key,
        CommandBody::Retry {
            work_id: work_id.clone(),
            expected_work_version: expected_version,
            expected_execution_id: execution_id.clone(),
        },
    )
}

/// Seed usage so the work-wide ceiling reads as exceeded by `over`
/// seconds at NOW — the fixture equivalent of elapsed automatic time.
/// Returns the Work's recorded `automatic_time_limit_seconds`.
fn exhaust_automatic_time(store: &SqliteStore, work_id: &WorkId, over: i64) -> u64 {
    let limit = store
        .transact(|tx| {
            Ok(tx
                .work(work_id)?
                .expect("work exists")
                .policy
                .automatic_time_limit_seconds)
        })
        .unwrap();
    let mut usage = store
        .transact(|tx| tx.work_usage(work_id))
        .unwrap()
        .unwrap_or_else(|| WorkUsage::new(work_id));
    usage.first_dispatch_unix_seconds = Some(NOW - limit as i64 - over);
    apply_effects(store, &[Effect::UpdateWorkUsage { usage }]);
    limit
}

/// #709: the recorded extension is the operator answer that makes an
/// exhausted Work's retry runnable — the successor clears the same
/// work-wide gate the exhausted ceiling tripped.
#[test]
fn an_extended_automatic_time_limit_lets_the_retried_execution_dispatch() {
    let store = SqliteStore::in_memory(2).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("xb1"), NOW).unwrap());
    let limit = exhaust_automatic_time(&store, &work_id, 100);

    // The recorded ceiling settles the queued Execution terminal.
    sweep(&store, &config(), NOW).unwrap();
    let settled = read_execution(&store, &e1);
    assert_eq!(settled.state, ExecutionState::Failed);
    assert_eq!(
        settled.terminal_code.as_deref(),
        Some("automatic_time_exhausted")
    );

    let d = handle_command(
        &store,
        &config(),
        &extend_budget(
            "xb2",
            &work_id,
            work_version(&store, &work_id),
            3600,
            "operator reviewed the halt; the fix needs more lane time",
        ),
        NOW,
    )
    .unwrap();
    match &d {
        CommandDecision::Accepted {
            work_version,
            effect,
            ..
        } => {
            assert_eq!(
                serde_json::to_value(effect).unwrap(),
                serde_json::json!({
                    "kind": "automatic_time_limit_extended",
                    "previous_seconds": limit,
                    "new_seconds": limit + 3600,
                })
            );
            assert_eq!(*work_version, Some(2));
        }
        other => panic!("expected accepted, got {other:?}"),
    }

    let (_, e2) = accepted_with_execution(
        &handle_command(
            &store,
            &config(),
            &retry_execution("xb3", &work_id, work_version(&store, &work_id), &e1),
            NOW,
        )
        .unwrap(),
    );
    assert_eq!(read_execution(&store, &e2).state, ExecutionState::Queued);

    // The minted successor is not instantly re-failed: the sweep leaves
    // it queued under the widened bound and the admission seam admits it.
    sweep(&store, &config(), NOW).unwrap();
    assert_eq!(
        read_execution(&store, &e2).state,
        ExecutionState::Queued,
        "the extension must hold at the sweep's ceiling check"
    );
    let admitted = store
        .transact(|tx| dispatch_once(tx, &config(), NOW))
        .unwrap();
    assert!(
        admitted.contains(&e2),
        "the retried Execution is dispatchable: {admitted:?}"
    );
    assert_eq!(read_execution(&store, &e2).state, ExecutionState::Ready);
}

/// #709/#741: without a recorded extension the ceiling stays answerable —
/// `retry` on the exhausted Work is refused `ineligible` at decision
/// time rather than minting a successor that instantly re-fails.
#[test]
fn an_unextended_automatic_time_limit_refuses_the_retry() {
    let store = SqliteStore::in_memory(2).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("xu1"), NOW).unwrap());
    exhaust_automatic_time(&store, &work_id, 100);
    sweep(&store, &config(), NOW).unwrap();
    let settled = read_execution(&store, &e1);
    assert_eq!(settled.state, ExecutionState::Failed);
    assert_eq!(
        settled.terminal_code.as_deref(),
        Some("automatic_time_exhausted")
    );

    // The unchanged ceiling refuses the retry at decision time — no
    // dead-letter successor is minted and no version is burned.
    let d = handle_command(
        &store,
        &config(),
        &retry_execution("xu2", &work_id, work_version(&store, &work_id), &e1),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::Ineligible);
    let evidence = rejection_evidence(&d).join(" ");
    assert!(
        evidence.contains("automatic-time ceiling consumed"),
        "the refusal names the consumed ceiling: {evidence}"
    );
    assert_eq!(
        store
            .transact(|tx| tx.executions_for_work(&work_id))
            .unwrap()
            .len(),
        1,
        "the refusal mints no successor Execution"
    );
}

// ---- #831: the execution-less wait is human-decision waiting ----

/// #831: when a Work's last Execution settles terminal and nothing can
/// still mint a successor, the wait that follows is the operator's, not
/// automatic usage — the open marker at
/// `human_wait_open_since_unix_seconds` excludes it from the Work-wide
/// ceiling, so a retry answered long after the settle is not refused on
/// a ceiling the dead span consumed (production w-159: ~150,000s of
/// terminal-but-unpaused time drained most of the budget). The recorded
/// span folds into `human_wait_seconds_total` at the mint that ends it.
#[test]
fn the_execution_less_wait_after_settle_is_not_automatic_time() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("dw1"), NOW).unwrap());
    // 100 automatic seconds already spent when the last Execution
    // settles.
    spend_automatic_seconds(&store, &work_id, 100);
    // The spent invocation bound settles the queued Execution terminal
    // at the admission seam — no other Execution, no open arm.
    let mut e = read_execution(&store, &e1);
    e.invocations_used = e.budget.max_invocations;
    apply_effects(
        &store,
        &[Effect::UpdateExecution {
            execution: e,
            expected_state: ExecutionState::Queued,
        }],
    );
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 50)?.is_none());
            Ok(())
        })
        .unwrap();
    let settled = read_execution(&store, &e1);
    assert_eq!(settled.state, ExecutionState::Failed);
    assert_eq!(
        settled.terminal_code.as_deref(),
        Some("invocation_budget_exhausted")
    );
    let usage = store
        .transact(|tx| tx.work_usage(&work_id))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_open_since_unix_seconds,
        Some(NOW + 50),
        "the execution-less wait opens at the terminal settle"
    );

    // 50,000s of operator time later — far past the 14,400s ceiling —
    // the dead span charged nothing: the retry is admitted, not refused
    // on a consumed ceiling.
    let d = handle_command(
        &store,
        &config(),
        &retry_cmd("dw2", &work_id, work_version(&store, &work_id), &e1),
        NOW + 50_000,
    )
    .unwrap();
    let (_, e2) = accepted_with_execution(&d);
    assert_eq!(read_execution(&store, &e2).state, ExecutionState::Queued);

    // The recorded wait joins the durable total the instant the
    // successor mints, and the open marker clears.
    let usage = store
        .transact(|tx| tx.work_usage(&work_id))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(usage.human_wait_open_since_unix_seconds, None);
    assert_eq!(
        usage.human_wait_seconds_total,
        50_000 - 50,
        "the closed wait span folds into the human-wait ledger"
    );
}

/// #831: the wait folded before the first dispatch — a queued Work's
/// execution-less span recorded on the retry mint — is not subtracted
/// from the automatic window, which only starts at dispatch: the
/// ceiling refusal then sees the full post-dispatch elapsed figure.
#[test]
fn the_pre_dispatch_wait_is_not_subtracted_from_the_automatic_window() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("pw1"), NOW).unwrap());
    let limit = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .unwrap()
        .policy
        .automatic_time_limit_seconds;

    // The queued Execution settles terminal before any dispatch — the
    // spent invocation bound fails it at the admission seam, and the
    // execution-less wait opens at the settle.
    let mut e = read_execution(&store, &e1);
    e.invocations_used = e.budget.max_invocations;
    apply_effects(
        &store,
        &[Effect::UpdateExecution {
            execution: e,
            expected_state: ExecutionState::Queued,
        }],
    );
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 50)?.is_none());
            Ok(())
        })
        .unwrap();
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Failed);

    // The operator's retry lands `wait` seconds past the settle — far
    // past the ceiling's worth of elapsed time: the mint folds the
    // open span (`wait`) into human_wait_seconds_total.
    let wait = limit + 50_000;
    let retry_at = NOW + 50 + wait as i64;
    let d = handle_command(
        &store,
        &config(),
        &retry_cmd("pw3", &work_id, work_version(&store, &work_id), &e1),
        retry_at,
    )
    .unwrap();
    let (_, e2) = accepted_with_execution(&d);
    let usage = store
        .transact(|tx| tx.work_usage(&work_id))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(usage.human_wait_seconds_total, wait);

    // The successor dispatches — first_dispatch anchors here and the
    // folded pre-dispatch wait becomes the baseline.
    let dispatch_at = retry_at + 10;
    let admitted = store
        .transact(|tx| workloop_core::work::admit_queued(tx, &config(), &e2, dispatch_at))
        .unwrap();
    assert!(admitted.is_some(), "the queued successor admits");
    let usage = store
        .transact(|tx| tx.work_usage(&work_id))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_seconds_at_first_dispatch,
        Some(wait),
        "the pre-dispatch wait is recorded as the window's baseline"
    );
    force_state(&store, &e2, ExecutionState::Failed);

    // `elapsed` automatic seconds past the dispatch — the whole window
    // consumed: the pre-dispatch wait is not subtracted, so the
    // refusal names the full elapsed figure.
    let elapsed = limit + 100;
    let d = handle_command(
        &store,
        &config(),
        &retry_cmd("pw4", &work_id, work_version(&store, &work_id), &e2),
        dispatch_at + elapsed as i64,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::Ineligible);
    let evidence = rejection_evidence(&d).join(" ");
    assert!(
        evidence.contains(&format!("{elapsed} s used of {limit} s limit")),
        "only post-dispatch waiting is subtracted: {evidence}"
    );
}

/// #709: the extension decision names actor, old and new limits, and
/// rationale — recorded under the Work's recovery ledger — while the
/// consumed usage counters stay byte-identical.
#[test]
fn extend_budget_records_the_operator_decision_and_preserves_usage() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("xr1"), NOW).unwrap());
    let limit = exhaust_automatic_time(&store, &work_id, 100);
    let usage_before = serde_json::to_value(
        store
            .transact(|tx| tx.work_usage(&work_id))
            .unwrap()
            .expect("usage row exists"),
    )
    .unwrap();

    let d = handle_command(
        &store,
        &config(),
        &extend_budget("xr2", &work_id, 1, 3600, "fix needs more lane time"),
        NOW,
    )
    .unwrap();
    match &d {
        CommandDecision::Accepted {
            work_id: accepted_work,
            work_version,
            effect,
            ..
        } => {
            assert_eq!(accepted_work, &Some(work_id.clone()));
            assert_eq!(*work_version, Some(2));
            assert_eq!(
                serde_json::to_value(effect).unwrap(),
                serde_json::json!({
                    "kind": "automatic_time_limit_extended",
                    "previous_seconds": limit,
                    "new_seconds": limit + 3600,
                })
            );
        }
        other => panic!("expected accepted, got {other:?}"),
    }

    let work = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .expect("work exists");
    assert_eq!(work.version, 2);
    assert_eq!(work.policy.automatic_time_limit_seconds, limit + 3600);

    // Consumed automatic time is cumulative — the decision writes the
    // policy and the ledger, never the usage counters.
    let usage_after = serde_json::to_value(
        store
            .transact(|tx| tx.work_usage(&work_id))
            .unwrap()
            .expect("usage row exists"),
    )
    .unwrap();
    assert_eq!(usage_before, usage_after, "usage counters are untouched");

    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    let row = decisions
        .iter()
        .find(|d| d.classification == "budget_extension")
        .expect("the operator decision is recorded");
    assert!(row.execution_id.is_none());
    assert!(
        row.detail.contains(&format!("{limit} -> {}", limit + 3600)),
        "old and new limits named: {}",
        row.detail
    );
    assert!(
        row.detail.contains("by human op"),
        "the actor is named: {}",
        row.detail
    );
    assert!(
        row.detail.contains("fix needs more lane time"),
        "the rationale is recorded: {}",
        row.detail
    );
    assert_eq!(
        row.usage_after, usage_after,
        "the ledger row carries the preserved usage snapshot"
    );
}

/// The standard command contract holds for the new kind: identical
/// replay returns the recorded decision, a changed payload conflicts.
#[test]
fn extend_budget_replays_the_same_decision() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("xp1"), NOW).unwrap());
    let request = extend_budget("xp2", &work_id, 1, 3600, "recorded reason");
    let d = assert_replay_locked(&store, &request, NOW, NOW + 60);
    accepted(&d);
    let work = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .expect("work exists");
    assert_eq!(work.version, 2, "replay must not bump the version again");
    assert_eq!(
        store
            .transact(|tx| tx.recovery_decisions(&work_id))
            .unwrap()
            .len(),
        1,
        "replay records no second ledger row"
    );

    let mut other = extend_budget("xp2", &work_id, 1, 3600, "recorded reason");
    if let CommandBody::ExtendBudget {
        additional_seconds, ..
    } = &mut other.body
    {
        *additional_seconds = 7200;
    }
    let conflict = handle_command(&store, &config(), &other, NOW).unwrap();
    assert_eq!(reject_reason(&conflict), RejectionCode::IdempotencyConflict);
}

/// #709: the extension is bounded and validated — unknown Work, stale
/// version, non-positive or overflowing amounts, and a missing
/// rationale are recorded refusals, never silent writes.
#[test]
fn extend_budget_rejects_ineligible_requests() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("xe1"), NOW).unwrap());
    let limit = store
        .transact(|tx| {
            Ok(tx
                .work(&work_id)?
                .expect("work exists")
                .policy
                .automatic_time_limit_seconds)
        })
        .unwrap();

    let cases: Vec<(CommandRequest, RejectionCode)> = vec![
        (
            extend_budget("xe-unknown", &WorkId("w-missing".into()), 1, 3600, "reason"),
            RejectionCode::InvalidRequest,
        ),
        (
            extend_budget("xe-stale", &work_id, 99, 3600, "reason"),
            RejectionCode::StaleWorkVersion,
        ),
        (
            extend_budget("xe-zero", &work_id, 1, 0, "reason"),
            RejectionCode::InvalidRequest,
        ),
        (
            extend_budget("xe-over", &work_id, 1, u64::MAX - limit + 1, "reason"),
            RejectionCode::InvalidRequest,
        ),
        (
            extend_budget("xe-empty", &work_id, 1, 3600, ""),
            RejectionCode::InvalidRequest,
        ),
        (
            extend_budget("xe-blank", &work_id, 1, 3600, "   "),
            RejectionCode::InvalidRequest,
        ),
        (
            extend_budget(
                "xe-big",
                &work_id,
                1,
                3600,
                &"x".repeat(MAX_EXTEND_BUDGET_RATIONALE_BYTES + 1),
            ),
            RejectionCode::InvalidRequest,
        ),
    ];
    for (request, expected) in cases {
        let d = handle_command(&store, &config(), &request, NOW).unwrap();
        assert_eq!(reject_reason(&d), expected, "{}", request.idempotency_key);
    }
    let work = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .expect("work exists");
    assert_eq!(
        work.policy.automatic_time_limit_seconds, limit,
        "a refused extension writes nothing"
    );
    assert_eq!(work.version, 1);
}

/// #709: the command is not gated on exhaustion — an operator may widen
/// the bound proactively on a running Work.
#[test]
fn extend_budget_applies_to_a_work_that_is_not_exhausted() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("xf1"), NOW).unwrap());
    let limit = store
        .transact(|tx| {
            Ok(tx
                .work(&work_id)?
                .expect("work exists")
                .policy
                .automatic_time_limit_seconds)
        })
        .unwrap();
    let d = handle_command(
        &store,
        &config(),
        &extend_budget("xf2", &work_id, 1, 600, "proactive widening"),
        NOW,
    )
    .unwrap();
    accepted(&d);
    let work = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .expect("work exists");
    assert_eq!(work.policy.automatic_time_limit_seconds, limit + 600);
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Queued);
}

/// #709: an extension that does not lift the recorded ceiling above the
/// automatic seconds already consumed cannot deliver the command's
/// outcome — the retried successor would instantly re-fail the unchanged
/// gate — so it is a recorded `invalid_request` naming the consumed
/// figure the next delta must clear, and it writes nothing.
#[test]
fn an_insufficient_extension_is_rejected_naming_consumed_usage() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("xh1"), NOW).unwrap());
    let limit = exhaust_automatic_time(&store, &work_id, 100);
    sweep(&store, &config(), NOW).unwrap();
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Failed);
    // Elapsed since first dispatch minus zero recorded human waiting.
    let used = limit + 100;

    // Strictly below consumed: refused, and the refusal names the
    // consumed figure in-band.
    let d = handle_command(
        &store,
        &config(),
        &extend_budget(
            "xh2",
            &work_id,
            work_version(&store, &work_id),
            50,
            "not enough to clear the ceiling",
        ),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::InvalidRequest);
    assert!(
        rejection_evidence(&d)
            .iter()
            .any(|e| e.contains(&format!("automatic_seconds_used {used}"))),
        "the consumed figure is named: {:?}",
        rejection_evidence(&d)
    );

    // Exactly at consumed: the widened bound leaves the next retry with
    // no headroom — still insufficient.
    let d = handle_command(
        &store,
        &config(),
        &extend_budget(
            "xh3",
            &work_id,
            work_version(&store, &work_id),
            100,
            "brings the limit exactly to consumed",
        ),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::InvalidRequest);

    let work = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .expect("work exists");
    assert_eq!(
        work.policy.automatic_time_limit_seconds, limit,
        "a refused extension writes nothing"
    );
    assert_eq!(work.version, 1);
    assert!(
        store
            .transact(|tx| tx.recovery_decisions(&work_id))
            .unwrap()
            .iter()
            .all(|d| d.classification != "budget_extension"),
        "no ledger row is recorded for a refused extension"
    );

    // Strictly above consumed: accepted — the boundary is the consumed
    // figure, not the previous limit.
    let d = handle_command(
        &store,
        &config(),
        &extend_budget(
            "xh4",
            &work_id,
            work_version(&store, &work_id),
            200,
            "enough to clear the ceiling",
        ),
        NOW,
    )
    .unwrap();
    accepted(&d);
}

/// #709: the sufficiency check reads consumed automatic time the way
/// the ceiling gates will once the Work's still-open pause closes —
/// the unclosed span is human-decision waiting, never automatic usage.
/// While a Work is paused, an extension clearing the pause-excluding
/// figure is accepted, a still-insufficient one is refused naming that
/// same figure, and the recorded usage row is untouched.
#[test]
fn an_open_pause_does_not_inflate_extend_budget_consumed_usage() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) = admit_then_pause(&store, "xj1", Some(NOW - 2000));
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Paused);
    let limit = exhaust_automatic_time(&store, &work_id, 3600);
    // Elapsed since first dispatch is `limit + 3600`; the open pause
    // covers the last 2000s of it, so the figure the gates will read
    // once the pause folds is `limit + 1600`.
    let used = limit + 1600;

    // A widening that lands between the real consumed figure and the
    // pause-inflated one is refused — naming the real figure.
    let d = handle_command(
        &store,
        &config(),
        &extend_budget(
            "xj2",
            &work_id,
            work_version(&store, &work_id),
            1000,
            "does not clear the real consumed figure",
        ),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::InvalidRequest);
    assert!(
        rejection_evidence(&d)
            .iter()
            .any(|e| e.contains(&format!("automatic_seconds_used {used}"))),
        "the pause-excluding figure is named: {:?}",
        rejection_evidence(&d)
    );

    // Clearing the real figure is accepted — the open pause is not
    // automatic usage.
    let d = handle_command(
        &store,
        &config(),
        &extend_budget(
            "xj3",
            &work_id,
            work_version(&store, &work_id),
            2000,
            "clears the consumed ceiling",
        ),
        NOW,
    )
    .unwrap();
    accepted(&d);

    // The charge was read-side only: the recorded usage row — and the
    // snapshot riding the ledger — keeps the un-inflated stored values.
    let usage = store
        .transact(|tx| tx.work_usage(&work_id))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.human_wait_seconds_total, 0,
        "the open pause is not folded early"
    );
    let row = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap()
        .into_iter()
        .find(|d| d.classification == "budget_extension")
        .expect("the operator decision is recorded");
    assert_eq!(
        row.usage_after,
        serde_json::to_value(&usage).unwrap(),
        "the ledger snapshot carries the recorded row, not the derivation"
    );
}

// ---- #817: the retired work_usage.automatic_seconds_used column ----

/// #817 — the reported checkup discrepancy, reproduced: a bare read of
/// the `work_usage.automatic_seconds_used` column always sees the zero
/// default while the consumed figure every gate enforces — elapsed
/// since first dispatch minus recorded human-decision waiting — can
/// exceed the ceiling. The column is a retired slot, not a projection
/// of the consumed figure: it is never written and never read.
#[test]
fn the_stored_automatic_seconds_column_stays_at_its_zero_default() {
    let root = temp_root("auto-seconds-col-retired");
    let db = root.join("store.db");
    let store = SqliteStore::open(&db, 2).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("as1"), NOW).unwrap());
    let limit = exhaust_automatic_time(&store, &work_id, 50);

    // The checkup's read: the raw column.
    let stored: i64 = rusqlite::Connection::open(&db)
        .unwrap()
        .query_row(
            "SELECT automatic_seconds_used FROM work_usage WHERE work_id=?1",
            [&work_id.0],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        stored, 0,
        "the retired column is never written — its zero is not a consumed figure"
    );

    // The authoritative read: the derived figure, `limit + 50` here,
    // is what enforcement charges — the sweep settles the ceiling and
    // the retry refusal names the consumed seconds.
    sweep(&store, &config(), NOW).unwrap();
    assert_eq!(
        read_execution(&store, &e1).terminal_code.as_deref(),
        Some("automatic_time_exhausted")
    );
    let d = handle_command(
        &store,
        &config(),
        &retry_execution("as2", &work_id, work_version(&store, &work_id), &e1),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::Ineligible);
    let evidence = rejection_evidence(&d).join(" ");
    assert!(
        evidence.contains(&format!("{} s used of {} s limit", limit + 50, limit)),
        "enforcement names the derived figure, not the column: {evidence}"
    );
}

/// #817: a nonzero figure planted in the retired column — the shape a
/// legacy or externally-written row could carry — is never read into
/// accounting, and usage writes leave it untouched.
#[test]
fn a_nonzero_stored_automatic_seconds_column_is_never_read() {
    let root = temp_root("auto-seconds-col-ignored");
    let db = root.join("store.db");
    let store = SqliteStore::open(&db, 2).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("as3"), NOW).unwrap());
    let conn = rusqlite::Connection::open(&db).unwrap();
    conn.execute(
        "UPDATE work_usage SET automatic_seconds_used=99999999 WHERE work_id=?1",
        [&work_id.0],
    )
    .unwrap();

    // A usage-row write leaves the planted figure untouched — the
    // column is write-retired as well.
    store
        .transact(|tx| {
            let mut usage = tx.work_usage(&work_id)?.expect("usage row exists");
            usage.first_dispatch_unix_seconds = Some(NOW - 100);
            tx.apply(&Effect::UpdateWorkUsage { usage })
        })
        .unwrap();
    let stored: i64 = conn
        .query_row(
            "SELECT automatic_seconds_used FROM work_usage WHERE work_id=?1",
            [&work_id.0],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(stored, 99999999, "usage writes never touch the column");

    // The planted figure never reaches enforcement: the derived
    // 100 consumed seconds are far inside the ceiling, so the sweep
    // leaves the Execution queued.
    sweep(&store, &config(), NOW).unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Queued);
    assert!(e.terminal_code.is_none());
}

/// #817: the derivation — not the column — carries the consumed figure
/// across a store reopen: recorded human-decision waiting still
/// subtracts from elapsed, the ceiling still fires on the derived
/// figure, and the ledger `usage_after` snapshot no longer echoes the
/// retired column.
#[test]
fn the_derived_automatic_seconds_survive_a_store_reopen() {
    let root = temp_root("auto-seconds-reopen");
    let db = root.join("store.db");
    let work_id;
    let e1;
    {
        let store = SqliteStore::open(&db, 2).unwrap();
        let (w, e) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("as6"), NOW).unwrap(),
        );
        work_id = w;
        e1 = e;
        // 14,600 elapsed seconds, 100 recorded as human waiting →
        // derived consumption 14,500, over the 14,400 ceiling.
        store
            .transact(|tx| {
                let mut usage = tx.work_usage(&work_id)?.expect("usage row exists");
                usage.first_dispatch_unix_seconds = Some(NOW - 14_600);
                usage.human_wait_seconds_total = 100;
                tx.apply(&Effect::UpdateWorkUsage { usage })
            })
            .unwrap();
    }

    // The reopened store reads the same derivation: the sweep fires
    // the ceiling on the derived 14,500.
    let store = SqliteStore::open(&db, 2).unwrap();
    sweep(&store, &config(), NOW).unwrap();
    assert_eq!(
        read_execution(&store, &e1).terminal_code.as_deref(),
        Some("automatic_time_exhausted")
    );

    // An extension lifting the limit to exactly the derived figure is
    // refused naming it — the excluded 100 seconds of human waiting
    // are still charged out, across the reopen.
    let d = handle_command(
        &store,
        &config(),
        &extend_budget("as7", &work_id, 1, 100, "lands exactly on consumed"),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::InvalidRequest);
    assert!(
        rejection_evidence(&d)
            .iter()
            .any(|e| e.contains("automatic_seconds_used 14500")),
        "the refusal names the derived figure across the reopen: {:?}",
        rejection_evidence(&d)
    );

    // A clearing extension is accepted — and its ledger snapshot
    // carries no retired-column echo.
    let d = handle_command(
        &store,
        &config(),
        &extend_budget("as8", &work_id, 1, 200, "clears the derived figure"),
        NOW,
    )
    .unwrap();
    accepted(&d);
    let row = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap()
        .into_iter()
        .find(|d| d.classification == "budget_extension")
        .expect("the operator decision is recorded");
    assert!(
        row.usage_after.get("automatic_seconds_used").is_none(),
        "the retired column leaves no misleading zero in the ledger snapshot: {}",
        row.usage_after
    );
}

/// #709: the rationale lands verbatim on the durable ledger, so it is
/// byte-bounded like the resume note — an over-bound text is a typed
/// `invalid_request` refusal whose evidence names a length and a
/// digest, never the operator's text; nothing moves.
#[test]
fn an_over_bound_rationale_is_a_typed_refusal() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("xj4"), NOW).unwrap());
    let limit = store
        .transact(|tx| {
            Ok(tx
                .work(&work_id)?
                .expect("work exists")
                .policy
                .automatic_time_limit_seconds)
        })
        .unwrap();
    let rationale = "x".repeat(MAX_EXTEND_BUDGET_RATIONALE_BYTES + 1);
    let d = handle_command(
        &store,
        &config(),
        &extend_budget("xj5", &work_id, 1, 3600, &rationale),
        NOW,
    )
    .unwrap();
    match d {
        CommandDecision::Rejected {
            reason, evidence, ..
        } => {
            assert_eq!(reason, RejectionCode::InvalidRequest);
            let joined = evidence.join(" ");
            assert!(
                joined.contains(&(MAX_EXTEND_BUDGET_RATIONALE_BYTES + 1).to_string()),
                "the refusal names the offending length: {joined}"
            );
            assert!(joined.contains("sha256:"), "the refusal names a digest");
            assert!(
                !joined.contains(&rationale[..64]),
                "the refusal never echoes the rationale text"
            );
        }
        other => panic!("expected rejected, got {other:?}"),
    }
    let work = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .expect("work exists");
    assert_eq!(
        work.policy.automatic_time_limit_seconds, limit,
        "a refused extension writes nothing"
    );
    assert_eq!(work.version, 1);
}

/// #709: exactly `MAX_EXTEND_BUDGET_RATIONALE_BYTES` is inside the
/// bound — the byte boundary is inclusive on the UTF-8 length.
#[test]
fn a_rationale_at_the_byte_bound_is_accepted() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("xj6"), NOW).unwrap());
    let d = handle_command(
        &store,
        &config(),
        &extend_budget(
            "xj7",
            &work_id,
            1,
            3600,
            &"x".repeat(MAX_EXTEND_BUDGET_RATIONALE_BYTES),
        ),
        NOW,
    )
    .unwrap();
    accepted(&d);
}

/// #709: an extension that carries the recorded ceiling to or past the
/// i64 deadline domain saturates the derived supervision deadline — the
/// widened bound reads as "far future", never a wrapped instant or a
/// panicking add.
#[test]
fn an_extension_past_i64_saturates_the_supervision_deadline() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("xg1"), NOW).unwrap());
    let limit = exhaust_automatic_time(&store, &work_id, 100);
    sweep(&store, &config(), NOW).unwrap();
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Failed);

    // Exactly i64::MAX: `first + limit` overflows the i64 domain.
    let d = handle_command(
        &store,
        &config(),
        &extend_budget(
            "xg2",
            &work_id,
            work_version(&store, &work_id),
            i64::MAX as u64 - limit,
            "effectively unbounded",
        ),
        NOW,
    )
    .unwrap();
    accepted(&d);
    assert_eq!(
        store
            .transact(|tx| workloop_core::projection::supervision(tx, &e1, NOW))
            .unwrap()
            .expect("supervision record exists")
            .deadline_unix_seconds,
        Some(i64::MAX)
    );

    // Beyond i64::MAX: the cast itself would wrap negative.
    let d = handle_command(
        &store,
        &config(),
        &extend_budget(
            "xg3",
            &work_id,
            work_version(&store, &work_id),
            1,
            "still unbounded",
        ),
        NOW,
    )
    .unwrap();
    accepted(&d);
    assert_eq!(
        store
            .transact(|tx| workloop_core::projection::supervision(tx, &e1, NOW))
            .unwrap()
            .expect("supervision record exists")
            .deadline_unix_seconds,
        Some(i64::MAX)
    );
}

/// #831 follow-up: the supervision deadline mirrors
/// `automatic_seconds_used`'s exclusion — waiting recorded inside the
/// automatic window (the total minus the first-dispatch baseline, plus
/// the still-open execution-less wait span) widens it; the pre-dispatch
/// fold the baseline names never does.
#[test]
fn the_supervision_deadline_charges_only_in_window_waits() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("sd1"), NOW).unwrap());
    let limit = store
        .transact(|tx| {
            Ok(tx
                .work(&work_id)?
                .expect("work exists")
                .policy
                .automatic_time_limit_seconds)
        })
        .unwrap();
    store
        .transact(|tx| {
            let mut usage = tx.work_usage(&work_id)?.expect("usage row exists");
            usage.first_dispatch_unix_seconds = Some(NOW);
            usage.human_wait_seconds_total = 500;
            usage.human_wait_seconds_at_first_dispatch = Some(500);
            tx.apply(&Effect::UpdateWorkUsage { usage })
        })
        .unwrap();
    // The queued Execution never started — its runtime deadline is
    // unset, so the recorded deadline is exactly the Work-wide ceiling.
    assert_eq!(
        store
            .transact(|tx| workloop_core::projection::supervision(tx, &e1, NOW + 700))
            .unwrap()
            .expect("supervision record exists")
            .deadline_unix_seconds,
        Some(NOW + limit as i64),
        "the baseline wait never widens the deadline"
    );
    // A still-open execution-less marker extends by its elapsed span.
    store
        .transact(|tx| {
            let mut usage = tx.work_usage(&work_id)?.expect("usage row exists");
            usage.human_wait_open_since_unix_seconds = Some(NOW + 600);
            tx.apply(&Effect::UpdateWorkUsage { usage })
        })
        .unwrap();
    assert_eq!(
        store
            .transact(|tx| workloop_core::projection::supervision(tx, &e1, NOW + 700))
            .unwrap()
            .expect("supervision record exists")
            .deadline_unix_seconds,
        Some(NOW + limit as i64 + 100),
        "the open span extends the deadline by its elapsed wait"
    );
}

/// #831 follow-up: the supervision deadline charges the Execution's
/// still-open pause span as excluded waiting — the same derivation the
/// ceiling gates read (`usage_charging_open_pause`) — so a paused
/// Execution's reported deadline moves with the pause instead of
/// pointing into the past while the ceiling itself still excludes the
/// paused time.
#[test]
fn the_supervision_deadline_charges_the_open_pause_span() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("sp1"), NOW).unwrap());
    let limit = store
        .transact(|tx| {
            Ok(tx
                .work(&work_id)?
                .expect("work exists")
                .policy
                .automatic_time_limit_seconds)
        })
        .unwrap();
    store
        .transact(|tx| {
            let mut usage = tx.work_usage(&work_id)?.expect("usage row exists");
            usage.first_dispatch_unix_seconds = Some(NOW);
            tx.apply(&Effect::UpdateWorkUsage { usage })
        })
        .unwrap();
    // The queued Execution never started — the recorded deadline is
    // exactly the Work-wide ceiling.
    assert_eq!(
        store
            .transact(|tx| workloop_core::projection::supervision(tx, &e1, NOW + 300))
            .unwrap()
            .expect("supervision record exists")
            .deadline_unix_seconds,
        Some(NOW + limit as i64),
        "no pause span, no widening"
    );
    // Pause at NOW + 100: at NOW + 300 the open span is 200 seconds,
    // all human-decision waiting, none of it automatic usage.
    let from = read_execution(&store, &e1).state;
    store
        .transact(|tx| {
            let mut e = tx.execution(&e1)?.expect("execution exists");
            e.state = ExecutionState::Paused;
            e.paused_since_unix_seconds = Some(NOW + 100);
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: from,
            })
        })
        .unwrap();
    assert_eq!(
        store
            .transact(|tx| workloop_core::projection::supervision(tx, &e1, NOW + 300))
            .unwrap()
            .expect("supervision record exists")
            .deadline_unix_seconds,
        Some(NOW + limit as i64 + 200),
        "the open pause span widens the deadline by its elapsed wait"
    );
    // A later read at NOW + 500 charges the grown span (400 seconds).
    assert_eq!(
        store
            .transact(|tx| workloop_core::projection::supervision(tx, &e1, NOW + 500))
            .unwrap()
            .expect("supervision record exists")
            .deadline_unix_seconds,
        Some(NOW + limit as i64 + 400),
        "the deadline tracks the pause as it keeps running"
    );
}

/// #831 follow-up: a cancelled row deliberately retains `paused_since`
/// (#710 — the span folds only into `human_wait_seconds_total`, and a
/// dead row is never swept). The charge derivation therefore reads the
/// open pause only while the Execution is `paused`: on the terminal
/// row the recorded fold alone widens the deadline — the retained
/// marker is never charged a second time (#831).
#[test]
fn a_dead_row_lingering_pause_span_is_not_recharged() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("pd1"), NOW).unwrap());
    let limit = store
        .transact(|tx| {
            Ok(tx
                .work(&work_id)?
                .expect("work exists")
                .policy
                .automatic_time_limit_seconds)
        })
        .unwrap();
    store
        .transact(|tx| {
            let mut usage = tx.work_usage(&work_id)?.expect("usage row exists");
            usage.first_dispatch_unix_seconds = Some(NOW);
            usage.human_wait_seconds_total = 200;
            tx.apply(&Effect::UpdateWorkUsage { usage })
        })
        .unwrap();
    // The designed terminal shape: `cancelled` retains `paused_since`
    // for audit (#710) while the span sits folded in the usage total.
    let from = read_execution(&store, &e1).state;
    store
        .transact(|tx| {
            let mut e = tx.execution(&e1)?.expect("execution exists");
            e.state = ExecutionState::Cancelled;
            e.terminal_code = Some("cancelled".into());
            e.paused_since_unix_seconds = Some(NOW + 400);
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: from,
            })
        })
        .unwrap();
    assert_eq!(
        store
            .transact(|tx| workloop_core::projection::supervision(tx, &e1, NOW + 500))
            .unwrap()
            .expect("supervision record exists")
            .deadline_unix_seconds,
        Some(NOW + limit as i64 + 200),
        "the recorded fold alone widens the deadline — the lingering span is not recharged"
    );
    // The runtime leg obeys the same rule: a started-and-cancelled
    // row's retained span never slides the reported deadline — the
    // ceiling is widened past the runtime bound so the runtime leg
    // drives the min.
    store
        .transact(|tx| {
            let mut e = tx.execution(&e1)?.expect("execution exists");
            e.started_unix_seconds = Some(NOW);
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: ExecutionState::Cancelled,
            })
        })
        .unwrap();
    store
        .transact(|tx| {
            let mut work = tx.work(&work_id)?.expect("work exists");
            work.policy.automatic_time_limit_seconds = 100 * 3600;
            let expected = work.version;
            work.version += 1;
            tx.apply(&Effect::UpdateWork { work, expected })
        })
        .unwrap();
    let rlimit = config().budget.runtime_limit_seconds as i64;
    assert_eq!(
        store
            .transact(|tx| workloop_core::projection::supervision(tx, &e1, NOW + 500))
            .unwrap()
            .expect("supervision record exists")
            .deadline_unix_seconds,
        Some(NOW + rlimit),
        "the retained span never slides the runtime leg either"
    );
}

// ---- #769: extend-fix-budget — the recorded operator answer to fix_budget_exhausted ----

fn extend_fix_budget(
    key: &str,
    work_id: &WorkId,
    expected_version: WorkVersion,
    invocations: u32,
    rationale: &str,
) -> CommandRequest {
    req(
        key,
        CommandBody::ExtendFixBudget {
            work_id: work_id.clone(),
            expected_work_version: expected_version,
            additional_invocations: invocations,
            rationale: rationale.into(),
        },
    )
}

fn resume_execution(
    key: &str,
    work_id: &WorkId,
    expected_version: WorkVersion,
    execution_id: &ExecutionId,
) -> CommandRequest {
    req(
        key,
        CommandBody::Resume {
            override_invariant: None,
            rationale: None,
            note: None,
            work_id: work_id.clone(),
            expected_work_version: expected_version,
            execution_id: execution_id.clone(),
        },
    )
}

/// Drive a queued Execution into the `fix_budget_exhausted` pause the
/// dispatch gate records: the Work-wide fix account reads spent and the
/// resolved role is `Fix`.
fn pause_on_fix_budget(store: &SqliteStore, work_id: &WorkId, execution_id: &ExecutionId) {
    let bound = store
        .transact(|tx| {
            Ok(tx
                .work(work_id)?
                .expect("work exists")
                .policy
                .max_fix_invocations)
        })
        .unwrap();
    let mut usage = store
        .transact(|tx| tx.work_usage(work_id))
        .unwrap()
        .unwrap_or_else(|| WorkUsage::new(work_id));
    usage.fix_invocations_used = bound;
    apply_effects(store, &[Effect::UpdateWorkUsage { usage }]);
    let mut execution = read_execution(store, execution_id);
    let from = execution.state.clone();
    execution.next_role = Some(InvocationRole::Fix);
    apply_effects(
        store,
        &[Effect::UpdateExecution {
            execution,
            expected_state: from,
        }],
    );
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), execution_id, NOW)?.is_none(),
                "the spent fix bound pauses the dispatch"
            );
            Ok(())
        })
        .unwrap();
    let paused = read_execution(store, execution_id);
    assert_eq!(paused.state, ExecutionState::Paused);
    assert_eq!(
        paused.pause_reason.as_deref(),
        Some("Work-wide fix invocation bound reached; human action required")
    );
    assert_eq!(
        paused.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
    assert!(
        store
            .transact(|tx| tx.recovery_decisions(work_id))
            .unwrap()
            .iter()
            .any(|d| d.classification == "fix_budget_exhausted"),
        "the pause records its decision"
    );
}

/// #769: the pause was unanswerable — `resume` re-evaluates the
/// unchanged bound at the dispatch boundary and re-pauses.
#[test]
fn a_fix_budget_exhausted_pause_re_pauses_on_a_bare_resume() {
    let store = SqliteStore::in_memory(2).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("fb1"), NOW).unwrap());
    pause_on_fix_budget(&store, &work_id, &e1);

    let d = handle_command(
        &store,
        &config(),
        &resume_execution("fb2", &work_id, work_version(&store, &work_id), &e1),
        NOW,
    )
    .unwrap();
    accepted(&d);
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Queued);

    // The next dispatch pass re-reads the unchanged bound and re-pauses
    // — the resume alone cannot satisfy the OperatorDecision.
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_none());
            Ok(())
        })
        .unwrap();
    let paused = read_execution(&store, &e1);
    assert_eq!(paused.state, ExecutionState::Paused);
    assert_eq!(
        paused.pause_reason.as_deref(),
        Some("Work-wide fix invocation bound reached; human action required")
    );
}

/// #769 AC: pause → raise → resume → fix minted. The recorded
/// extension is the operator answer that lets the resumed Execution
/// clear the same gate the spent bound tripped.
#[test]
fn an_extended_fix_budget_lets_the_resumed_execution_mint_a_fix() {
    let store = SqliteStore::in_memory(2).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("fr1"), NOW).unwrap());
    pause_on_fix_budget(&store, &work_id, &e1);
    let bound = store
        .transact(|tx| {
            Ok(tx
                .work(&work_id)?
                .expect("work exists")
                .policy
                .max_fix_invocations)
        })
        .unwrap();

    let d = handle_command(
        &store,
        &config(),
        &extend_fix_budget(
            "fr2",
            &work_id,
            work_version(&store, &work_id),
            2,
            "reviewed the halt; the converge needs two more fixes",
        ),
        NOW,
    )
    .unwrap();
    match &d {
        CommandDecision::Accepted {
            work_version,
            effect,
            ..
        } => {
            assert_eq!(
                serde_json::to_value(effect).unwrap(),
                serde_json::json!({
                    "kind": "fix_invocation_limit_extended",
                    "previous_invocations": bound,
                    "new_invocations": bound + 2,
                })
            );
            assert_eq!(*work_version, Some(2));
        }
        other => panic!("expected accepted, got {other:?}"),
    }
    let ledger = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    let row = ledger
        .iter()
        .find(|d| d.classification == "fix_budget_extension")
        .expect("the bound raise is recorded on the recovery ledger");
    assert!(
        row.detail.contains(&format!("{bound} -> {}", bound + 2)),
        "old and new bounds named: {}",
        row.detail
    );
    assert!(
        row.detail.contains("by human op"),
        "actor named: {}",
        row.detail
    );
    assert!(
        row.detail.contains("reviewed the halt"),
        "rationale recorded: {}",
        row.detail
    );

    let d = handle_command(
        &store,
        &config(),
        &resume_execution("fr3", &work_id, work_version(&store, &work_id), &e1),
        NOW,
    )
    .unwrap();
    accepted(&d);
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Queued);

    // The raised bound clears the same dispatch gate: the resumed
    // Execution mints its Fix instead of re-pausing.
    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e1, NOW)?.is_some(),
                "the widened bound admits the fix dispatch"
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Ready);
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(requests.last().unwrap().role, InvocationRole::Fix);
    let usage = store
        .transact(|tx| tx.work_usage(&work_id))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.fix_invocations_used,
        bound + 1,
        "the minted fix charges the account under the widened bound"
    );
}

/// #769: the extension decision names actor, old and new bounds, and
/// rationale on the recovery ledger — while consumed
/// `fix_invocations_used` stays byte-identical.
#[test]
fn extend_fix_budget_records_the_operator_decision_and_preserves_usage() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("fd1"), NOW).unwrap());
    let bound = store
        .transact(|tx| {
            Ok(tx
                .work(&work_id)?
                .expect("work exists")
                .policy
                .max_fix_invocations)
        })
        .unwrap();
    let usage_before = serde_json::to_value(
        store
            .transact(|tx| tx.work_usage(&work_id))
            .unwrap()
            .unwrap_or_else(|| WorkUsage::new(&work_id)),
    )
    .unwrap();

    let d = handle_command(
        &store,
        &config(),
        &extend_fix_budget("fd2", &work_id, 1, 2, "converge needs more fixes"),
        NOW,
    )
    .unwrap();
    accepted(&d);

    let work = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .expect("work exists");
    assert_eq!(work.version, 2);
    assert_eq!(work.policy.max_fix_invocations, bound + 2);

    // Consumed fix invocations are cumulative — the decision writes the
    // policy and the ledger, never the usage counters.
    let usage_after = serde_json::to_value(
        store
            .transact(|tx| tx.work_usage(&work_id))
            .unwrap()
            .expect("usage row exists"),
    )
    .unwrap();
    assert_eq!(usage_before, usage_after, "usage counters are untouched");
    assert_eq!(
        store
            .transact(|tx| tx.recovery_decisions(&work_id))
            .unwrap()
            .iter()
            .find(|d| d.classification == "fix_budget_extension")
            .expect("the operator decision is recorded")
            .usage_after,
        usage_after,
        "the ledger row carries the preserved usage snapshot"
    );
}

/// The standard command contract holds for the new kind: identical
/// replay returns the recorded decision, a changed payload conflicts.
#[test]
fn extend_fix_budget_replays_the_same_decision() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("fp1"), NOW).unwrap());
    let request = extend_fix_budget("fp2", &work_id, 1, 2, "recorded reason");
    let d = assert_replay_locked(&store, &request, NOW, NOW + 60);
    accepted(&d);
    let work = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .expect("work exists");
    assert_eq!(work.version, 2, "replay must not bump the version again");
    assert_eq!(
        store
            .transact(|tx| tx.recovery_decisions(&work_id))
            .unwrap()
            .len(),
        1,
        "replay records no second ledger row"
    );

    let mut other = extend_fix_budget("fp2", &work_id, 1, 2, "recorded reason");
    if let CommandBody::ExtendFixBudget {
        additional_invocations,
        ..
    } = &mut other.body
    {
        *additional_invocations = 4;
    }
    let conflict = handle_command(&store, &config(), &other, NOW).unwrap();
    assert_eq!(reject_reason(&conflict), RejectionCode::IdempotencyConflict);
}

/// #769: the extension is bounded and validated — unknown Work, stale
/// version, non-positive or overflowing amounts, a missing rationale,
/// and a widening that cannot clear the consumed account are recorded
/// refusals, never silent writes.
#[test]
fn extend_fix_budget_rejects_ineligible_requests() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("fe1"), NOW).unwrap());
    let bound = store
        .transact(|tx| {
            Ok(tx
                .work(&work_id)?
                .expect("work exists")
                .policy
                .max_fix_invocations)
        })
        .unwrap();

    let cases: Vec<(CommandRequest, RejectionCode)> = vec![
        (
            extend_fix_budget("fe-unknown", &WorkId("w-missing".into()), 1, 2, "reason"),
            RejectionCode::InvalidRequest,
        ),
        (
            extend_fix_budget("fe-stale", &work_id, 99, 2, "reason"),
            RejectionCode::StaleWorkVersion,
        ),
        (
            extend_fix_budget("fe-zero", &work_id, 1, 0, "reason"),
            RejectionCode::InvalidRequest,
        ),
        (
            extend_fix_budget("fe-over", &work_id, 1, u32::MAX - bound + 1, "reason"),
            RejectionCode::InvalidRequest,
        ),
        (
            extend_fix_budget("fe-empty", &work_id, 1, 2, ""),
            RejectionCode::InvalidRequest,
        ),
        (
            extend_fix_budget("fe-blank", &work_id, 1, 2, "   "),
            RejectionCode::InvalidRequest,
        ),
        (
            extend_fix_budget(
                "fe-big",
                &work_id,
                1,
                2,
                &"x".repeat(MAX_EXTEND_BUDGET_RATIONALE_BYTES + 1),
            ),
            RejectionCode::InvalidRequest,
        ),
    ];
    for (request, expected) in cases {
        let d = handle_command(&store, &config(), &request, NOW).unwrap();
        assert_eq!(reject_reason(&d), expected, "{}", request.idempotency_key);
    }
    let work = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .expect("work exists");
    assert_eq!(
        work.policy.max_fix_invocations, bound,
        "a refused extension writes nothing"
    );
    assert_eq!(work.version, 1);
}

/// #769: an extension that does not lift the recorded bound above the
/// fix invocations already consumed cannot deliver the command's
/// outcome — the resumed Execution would instantly re-pause on the
/// unchanged gate — so it is a recorded `invalid_request` naming the
/// consumed figure the next delta must clear, and it writes nothing.
#[test]
fn an_insufficient_fix_extension_is_rejected_naming_consumed_usage() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("fs1"), NOW).unwrap());
    pause_on_fix_budget(&store, &work_id, &e1);
    let bound = store
        .transact(|tx| {
            Ok(tx
                .work(&work_id)?
                .expect("work exists")
                .policy
                .max_fix_invocations)
        })
        .unwrap();
    // The pause charges `used` to exactly `bound`, so any positive
    // delta clears it; the boundary only bites when the consumed
    // account already exceeds the recorded bound — the shape a
    // repaired store row (the w-145 surgery class) can leave. Seed it.
    let mut usage = store
        .transact(|tx| tx.work_usage(&work_id))
        .unwrap()
        .expect("usage row exists");
    usage.fix_invocations_used = bound + 1;
    apply_effects(&store, &[Effect::UpdateWorkUsage { usage }]);
    let used = bound + 1;

    // Exactly at consumed: the widened bound leaves the next dispatch
    // with no headroom — still insufficient.
    let d = handle_command(
        &store,
        &config(),
        &extend_fix_budget(
            "fs2",
            &work_id,
            work_version(&store, &work_id),
            1,
            "brings the bound exactly to consumed",
        ),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::InvalidRequest);
    assert!(
        rejection_evidence(&d)
            .iter()
            .any(|e| e.contains(&format!("fix_invocations_used {used}"))),
        "the consumed figure is named: {:?}",
        rejection_evidence(&d)
    );

    assert!(
        store
            .transact(|tx| tx.recovery_decisions(&work_id))
            .unwrap()
            .iter()
            .all(|d| d.classification != "fix_budget_extension"),
        "no ledger row is recorded for a refused extension"
    );

    // Strictly above consumed: accepted — the boundary is the consumed
    // figure, not the previous bound.
    let d = handle_command(
        &store,
        &config(),
        &extend_fix_budget(
            "fs4",
            &work_id,
            work_version(&store, &work_id),
            2,
            "enough to clear the bound",
        ),
        NOW,
    )
    .unwrap();
    accepted(&d);
}

/// #769: the command is not gated on the pause — an operator may widen
/// the bound proactively on a running Work.
#[test]
fn extend_fix_budget_applies_to_a_work_that_is_not_exhausted() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("fx1"), NOW).unwrap());
    let bound = store
        .transact(|tx| {
            Ok(tx
                .work(&work_id)?
                .expect("work exists")
                .policy
                .max_fix_invocations)
        })
        .unwrap();
    let d = handle_command(
        &store,
        &config(),
        &extend_fix_budget("fx2", &work_id, 1, 1, "proactive widening"),
        NOW,
    )
    .unwrap();
    accepted(&d);
    let work = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .expect("work exists");
    assert_eq!(work.policy.max_fix_invocations, bound + 1);
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Queued);
}

// ---------- #787: producer-decidable finding auto-disposition ----------

/// Seal a complete round whose occurrences carry the producer's
/// decidability claim — `Some(FindingDecidability::Finding)` marks the
/// occurrence producer-confirmed actionable; `None` and `Inconclusive`
/// keep it for human judgment.
fn seal_review_marked(
    store: &SqliteStore,
    work_id: &WorkId,
    head: &str,
    occurrences: &[(&str, Option<FindingDecidability>)],
) {
    handle_observation(
        store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::Review {
                target: target(head),
                source: "reviewer".into(),
                source_revision: None,
                completeness: Completeness::Complete,
                occurrences: occurrences
                    .iter()
                    .map(|(key, disposition)| OccurrenceInput {
                        source_key: key.to_string(),
                        content_digest: None,
                        severity: None,
                        position: None,
                        thread_id: None,
                        summary: None,
                        disposition: *disposition,
                    })
                    .collect(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}

fn latest_round_id(store: &SqliteStore, work_id: &WorkId) -> String {
    store
        .transact(|tx| Ok(tx.latest_round(work_id)?.expect("round sealed").id))
        .unwrap()
}

fn round_decisions(store: &SqliteStore, round_id: &str) -> Vec<FindingDecisionRecord> {
    store.transact(|tx| tx.finding_decisions(round_id)).unwrap()
}

/// The sealed occurrence carries the producer's decidability claim
/// verbatim — never invented for an unmarked member, never stripped
/// from a marked one.
#[test]
fn sealed_occurrence_carries_the_producer_disposition() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("sd1"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    seal_review_marked(
        &store,
        &work_id,
        "h1",
        &[
            ("f1", Some(FindingDecidability::Finding)),
            ("f2", Some(FindingDecidability::Inconclusive)),
            ("f3", None),
        ],
    );
    let claims = store
        .transact(|tx| {
            let round = tx.latest_round(&work_id)?.expect("round sealed");
            Ok(tx
                .occurrences(&round.id)?
                .into_iter()
                .map(|o| (o.source_key, o.disposition))
                .collect::<Vec<_>>())
        })
        .unwrap();
    assert_eq!(
        claims,
        vec![
            ("f1".to_string(), Some(FindingDecidability::Finding)),
            ("f2".to_string(), Some(FindingDecidability::Inconclusive)),
            ("f3".to_string(), None),
        ]
    );
}

/// A fully producer-decidable round needs no operator command: the
/// gate records one machine disposition per marked occurrence, the
/// pause carries `AutomaticRequeue`, the due intent fires on its own,
/// the materialized judgment routes `next_role = Fix`, and the fix
/// mints through the ordinary admission.
#[test]
fn all_actionable_findings_auto_disposition_into_a_fix_mint() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("aa1"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    seal_review_marked(
        &store,
        &work_id,
        "h1",
        &[
            ("f1", Some(FindingDecidability::Finding)),
            ("f2", Some(FindingDecidability::Finding)),
        ],
    );
    force_state(&store, &e1, ExecutionState::Waiting);
    sweep(&store, &config(), NOW).unwrap();

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue],
        "a fully decidable round is not a human hold"
    );
    let round_id = latest_round_id(&store, &work_id);
    let records = round_decisions(&store, &round_id);
    assert_eq!(records.len(), 2);
    assert!(
        records
            .iter()
            .all(|d| d.choice == FindingChoice::Fix && d.actor_id == "auto-disposition"),
        "every marked occurrence gets one machine-recorded fix: {records:?}"
    );
    assert!(
        store
            .transact(|tx| tx.judgment_for_round(&round_id))
            .unwrap()
            .is_none(),
        "the judgment materializes in the consuming transaction, not at pause time"
    );

    fire_due_recovery(&store, NOW + 1);

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Queued);
    assert_eq!(e.next_role, Some(InvocationRole::Fix));
    let judgment = store
        .transact(|tx| tx.judgment_for_round(&round_id))
        .unwrap()
        .expect("the consuming requeue materializes the judgment");
    assert_eq!(judgment.actor_id, "auto-disposition");
    assert_eq!(judgment.decisions.len(), 2);
    assert!(
        judgment
            .decisions
            .iter()
            .all(|d| d.choice == FindingChoice::Fix)
    );

    store
        .transact(|tx| {
            assert!(
                workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 1)?.is_some(),
                "the requeued execution admits"
            );
            Ok(())
        })
        .unwrap();
    let requests = store.transact(|tx| tx.pending_requests()).unwrap();
    assert_eq!(requests.last().unwrap().role, InvocationRole::Fix);
}

/// Strict fallback: an `inconclusive` mark and an absent claim alike
/// keep the OperatorDecision human gate and record no machine
/// disposition — the scheduled requeue intent can never fire past the
/// explicit hold.
#[test]
fn undecidable_findings_keep_the_human_gate() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ud1"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    seal_review_marked(
        &store,
        &work_id,
        "h1",
        &[
            ("f1", Some(FindingDecidability::Inconclusive)),
            ("f2", None),
        ],
    );
    force_state(&store, &e1, ExecutionState::Waiting);
    sweep(&store, &config(), NOW).unwrap();

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert_eq!(
        e.pause_reason.as_deref(),
        Some("review findings require human disposition")
    );
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
    let round_id = latest_round_id(&store, &work_id);
    assert!(
        round_decisions(&store, &round_id).is_empty(),
        "undecidable occurrences record no machine decision"
    );
    fire_due_recovery(&store, NOW + 1);
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Paused,
        "the operator hold survives the automatic pass"
    );
}

/// The recorded machine dispositions satisfy their share of the exact
/// set: a submission covering only the undecidable occurrences
/// completes the judgment, and every recorded row — machine and
/// operator — lands on the append-only log.
#[test]
fn mixed_auto_and_human_decisions_complete_the_judgment() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("mx1"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    seal_review_marked(
        &store,
        &work_id,
        "h1",
        &[("f1", Some(FindingDecidability::Finding)), ("f2", None)],
    );
    force_state(&store, &e1, ExecutionState::Waiting);
    sweep(&store, &config(), NOW).unwrap();

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision],
        "a mixed round still owes the human gate"
    );
    let round_id = latest_round_id(&store, &work_id);
    let records = round_decisions(&store, &round_id);
    assert_eq!(records.len(), 1, "only the marked occurrence auto-decides");
    assert_eq!(records[0].actor_id, "auto-disposition");

    let marked_id = records[0].occurrence_id.clone();
    // The submission names only the undecidable occurrence — the
    // recorded machine row covers the rest of the exact set.
    let undecidable: Vec<FindingDecision> = store
        .transact(|tx| {
            Ok(tx
                .occurrences(&round_id)?
                .into_iter()
                .filter(|o| o.id != marked_id)
                .map(|o| FindingDecision {
                    occurrence_id: o.id,
                    choice: FindingChoice::Dismiss,
                    rationale: Some("not a defect".into()),
                })
                .collect())
        })
        .unwrap();
    accepted(
        &handle_command(
            &store,
            &config(),
            &req(
                "mx2",
                CommandBody::JudgeFindings {
                    work_id: work_id.clone(),
                    expected_work_version: 2,
                    expected_head: rev("h1"),
                    decisions: undecidable,
                },
            ),
            NOW,
        )
        .unwrap(),
    );
    let judgment = store
        .transact(|tx| tx.judgment_for_round(&round_id))
        .unwrap()
        .expect("the merged submission materializes the judgment");
    let by_occurrence: std::collections::BTreeMap<String, FindingChoice> = judgment
        .decisions
        .iter()
        .map(|d| (d.occurrence_id.clone(), d.choice.clone()))
        .collect();
    assert_eq!(by_occurrence.len(), 2);
    assert_eq!(by_occurrence[&marked_id], FindingChoice::Fix);
    assert!(
        judgment
            .decisions
            .iter()
            .any(|d| d.choice == FindingChoice::Dismiss)
    );
    let records = round_decisions(&store, &round_id);
    assert_eq!(records.len(), 2, "one machine row + one operator row");
    assert_eq!(records[1].actor_id, "op");
    let _ = e;
}

/// Naming a machine-decided occurrence in the submission re-decides
/// it: the operator's row appends and the merged judgment binds the
/// operator's choice — an override, never a rewrite.
#[test]
fn a_submission_overrides_a_recorded_auto_decision() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ov1"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    seal_review_marked(
        &store,
        &work_id,
        "h1",
        &[("f1", Some(FindingDecidability::Finding)), ("f2", None)],
    );
    force_state(&store, &e1, ExecutionState::Waiting);
    sweep(&store, &config(), NOW).unwrap();
    assert_eq!(
        read_execution(&store, &e1).repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision]
    );
    let round_id = latest_round_id(&store, &work_id);
    let marked_id = round_decisions(&store, &round_id)[0].occurrence_id.clone();
    let undecidable_id = store
        .transact(|tx| {
            Ok(tx
                .occurrences(&round_id)?
                .into_iter()
                .find(|o| o.id != marked_id)
                .expect("the unmarked occurrence")
                .id)
        })
        .unwrap();
    accepted(
        &handle_command(
            &store,
            &config(),
            &req(
                "ov2",
                CommandBody::JudgeFindings {
                    work_id: work_id.clone(),
                    expected_work_version: 2,
                    expected_head: rev("h1"),
                    decisions: vec![
                        FindingDecision {
                            occurrence_id: marked_id.clone(),
                            choice: FindingChoice::Dismiss,
                            rationale: Some("not actionable".into()),
                        },
                        FindingDecision {
                            occurrence_id: undecidable_id,
                            choice: FindingChoice::Dismiss,
                            rationale: Some("not actionable".into()),
                        },
                    ],
                },
            ),
            NOW,
        )
        .unwrap(),
    );
    let judgment = store
        .transact(|tx| tx.judgment_for_round(&round_id))
        .unwrap()
        .expect("the overriding submission materializes the judgment");
    assert!(
        judgment
            .decisions
            .iter()
            .all(|d| d.choice == FindingChoice::Dismiss),
        "the override flips the machine fix to the operator's dismiss: {:?}",
        judgment.decisions
    );
    let records = round_decisions(&store, &round_id);
    let marked_rows: Vec<_> = records
        .iter()
        .filter(|d| d.occurrence_id == marked_id)
        .collect();
    assert_eq!(
        marked_rows.len(),
        2,
        "the machine row stays; the operator row appends"
    );
    assert_eq!(marked_rows[0].actor_id, "auto-disposition");
    assert_eq!(marked_rows[1].actor_id, "op");
}

/// A materialized judgment closes the round: a second `judge-findings`
/// is a typed ineligible refusal, never a store constraint error.
#[test]
fn a_judged_round_refuses_rejudgment() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("rj1"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    seal_review(&store, &work_id, "h1", &["f1"]);
    accepted(
        &handle_command(
            &store,
            &config(),
            &judge_request(&store, "rj2", &work_id, 2, "h1", FindingChoice::Fix),
            NOW,
        )
        .unwrap(),
    );
    let d = handle_command(
        &store,
        &config(),
        &judge_request(&store, "rj3", &work_id, 3, "h1", FindingChoice::Dismiss),
        NOW,
    )
    .unwrap();
    assert_eq!(reject_reason(&d), RejectionCode::Ineligible);
}

/// The machine disposition attributes itself: the recorded rows, the
/// materialized judgment, and the work-detail surface all name the
/// `auto-disposition` actor — never an operator's id.
#[test]
fn auto_dispositions_record_a_machine_actor() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("am1"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    seal_review_marked(
        &store,
        &work_id,
        "h1",
        &[("f1", Some(FindingDecidability::Finding))],
    );
    force_state(&store, &e1, ExecutionState::Waiting);
    sweep(&store, &config(), NOW).unwrap();
    fire_due_recovery(&store, NOW + 1);

    let round_id = latest_round_id(&store, &work_id);
    assert!(
        round_decisions(&store, &round_id)
            .iter()
            .all(|d| d.actor_id == "auto-disposition")
    );
    assert_eq!(
        store
            .transact(|tx| tx.judgment_for_round(&round_id))
            .unwrap()
            .expect("judgment materialized")
            .actor_id,
        "auto-disposition"
    );
    let judged = store
        .transact(|tx| {
            let workloop_core::projection::QueryResult::Found { value, .. } =
                workloop_core::projection::work_detail(tx, &work_id, NOW)?
            else {
                panic!("work must exist");
            };
            Ok(value.judged)
        })
        .unwrap();
    assert_eq!(judged.len(), 1);
    assert!(
        judged[0].ends_with("@auto-disposition"),
        "work-detail marks the machine decider: {judged:?}"
    );
}

/// The auto pause consumes the same guards a human judgment's release
/// does: an exhausted equivalent-failure account suppresses the
/// automatic requeue — the intent stays pending and the Execution
/// keeps its operator-facing hold.
#[test]
fn auto_disposition_respects_the_equivalent_failure_suppression() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ag1"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    seal_review_marked(
        &store,
        &work_id,
        "h1",
        &[("f1", Some(FindingDecidability::Finding))],
    );
    force_state(&store, &e1, ExecutionState::Waiting);
    sweep(&store, &config(), NOW).unwrap();
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Paused);

    store
        .transact(|tx| {
            let work = tx.work(&work_id)?.expect("work exists");
            let mut usage = tx
                .work_usage(&work_id)?
                .unwrap_or_else(|| WorkUsage::new(&work_id));
            usage.equivalent_failure_streak = work.policy.equivalent_failure_limit;
            tx.apply(&Effect::UpdateWorkUsage { usage })
        })
        .unwrap();

    fire_due_recovery(&store, NOW + 1);
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "a spent failure budget suppresses the automatic requeue"
    );
    let round_id = latest_round_id(&store, &work_id);
    assert!(
        store
            .transact(|tx| tx.judgment_for_round(&round_id))
            .unwrap()
            .is_none(),
        "a suppressed requeue never materializes the judgment"
    );
}

/// The fix bound binds the auto path the same as a released human
/// judgment: a spent `max_fix_invocations` account stops at
/// `fix_budget_exhausted`, not at a mint.
#[test]
fn auto_disposition_respects_the_fix_budget() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("ab1"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    seal_review_marked(
        &store,
        &work_id,
        "h1",
        &[("f1", Some(FindingDecidability::Finding))],
    );
    force_state(&store, &e1, ExecutionState::Waiting);
    sweep(&store, &config(), NOW).unwrap();
    fire_due_recovery(&store, NOW + 1);
    assert_eq!(
        read_execution(&store, &e1).state,
        ExecutionState::Queued,
        "the due intent requeued the pause"
    );

    store
        .transact(|tx| {
            let work = tx.work(&work_id)?.expect("work exists");
            let mut usage = tx
                .work_usage(&work_id)?
                .unwrap_or_else(|| WorkUsage::new(&work_id));
            usage.fix_invocations_used = work.policy.max_fix_invocations;
            tx.apply(&Effect::UpdateWorkUsage { usage })
        })
        .unwrap();

    store
        .transact(|tx| {
            workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 1)?;
            Ok(())
        })
        .unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(
        e.pause_reason.as_deref(),
        Some("Work-wide fix invocation bound reached; human action required"),
        "the spent fix account holds for an operator: {e:?}"
    );
    assert!(
        store
            .transact(|tx| tx.pending_requests())
            .unwrap()
            .iter()
            .all(|r| r.role != InvocationRole::Fix),
        "no fix mints past the spent account"
    );
}

/// Gate re-entry before the judgment materializes re-appends nothing:
/// the recorded set is durable and the pause re-derives from it.
#[test]
fn the_gate_never_re_appends_a_recorded_auto_decision() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("id1"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    seal_review_marked(
        &store,
        &work_id,
        "h1",
        &[("f1", Some(FindingDecidability::Finding))],
    );
    force_state(&store, &e1, ExecutionState::Waiting);
    sweep(&store, &config(), NOW).unwrap();
    let round_id = latest_round_id(&store, &work_id);
    assert_eq!(round_decisions(&store, &round_id).len(), 1);

    // Re-assess before the requeue fires: the gate re-derives the same
    // hold from the durable records instead of appending a second row.
    force_state(&store, &e1, ExecutionState::Waiting);
    sweep(&store, &config(), NOW + 1).unwrap();
    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Paused);
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue]
    );
    assert_eq!(
        round_decisions(&store, &round_id).len(),
        1,
        "gate re-entry never re-appends a recorded decision"
    );
}

/// Same-head growth while the auto-dispositioned pause waits for its
/// requeue intent: a new complete round with an undispositioned
/// occurrence seals before the intent fires. Firing must re-evaluate
/// the CURRENT round's coverage — reverting the hold to the operator
/// gate — never requeueing a default-role writer past the human gate.
#[test]
fn same_head_growth_during_the_pause_reverts_the_requeue_to_the_human_gate() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("sg1"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    seal_review_marked(
        &store,
        &work_id,
        "h1",
        &[("f1", Some(FindingDecidability::Finding))],
    );
    force_state(&store, &e1, ExecutionState::Waiting);
    sweep(&store, &config(), NOW).unwrap();
    assert_eq!(
        read_execution(&store, &e1).repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue]
    );

    // Growth: a second complete round seals on the same head carrying
    // an occurrence the producer did not mark decidable.
    seal_review_marked(
        &store,
        &work_id,
        "h1",
        &[("f1", Some(FindingDecidability::Finding)), ("f2", None)],
    );

    fire_due_recovery(&store, NOW + 1);

    let e = read_execution(&store, &e1);
    assert_eq!(
        e.state,
        ExecutionState::Paused,
        "the new round's undispositioned occurrence keeps the Execution held"
    );
    assert_eq!(
        e.repair_prerequisites,
        vec![RepairPrerequisite::OperatorDecision],
        "the hold reverts to the human gate"
    );
    let round_id = latest_round_id(&store, &work_id);
    assert!(
        store
            .transact(|tx| tx.judgment_for_round(&round_id))
            .unwrap()
            .is_none(),
        "no judgment materializes for an uncovered round"
    );
}

/// The same growth with a fully marked set still resolves
/// mechanically: the new round's marked occurrences earn machine
/// decisions at seal time and the fired intent materializes the
/// judgment and wires the Fix continuation.
#[test]
fn fully_decidable_same_head_growth_still_auto_dispositions_on_fire() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("sg2"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    seal_review_marked(
        &store,
        &work_id,
        "h1",
        &[("f1", Some(FindingDecidability::Finding))],
    );
    force_state(&store, &e1, ExecutionState::Waiting);
    sweep(&store, &config(), NOW).unwrap();

    seal_review_marked(
        &store,
        &work_id,
        "h1",
        &[
            ("f1", Some(FindingDecidability::Finding)),
            ("f2", Some(FindingDecidability::Finding)),
        ],
    );

    fire_due_recovery(&store, NOW + 1);

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Queued);
    assert_eq!(e.next_role, Some(InvocationRole::Fix));
    let round_id = latest_round_id(&store, &work_id);
    let judgment = store
        .transact(|tx| tx.judgment_for_round(&round_id))
        .unwrap()
        .expect("the fired requeue materializes the covering judgment");
    assert_eq!(judgment.actor_id, "auto-disposition");
    assert_eq!(judgment.decisions.len(), 2);
}

/// A clean (empty) replacement round sealed during the pause carries
/// no decision material: firing must not requeue a default-role writer
/// — the continuation admits `Review`, which the covering-round
/// suppression parks on the settle lane.
#[test]
fn an_empty_replacement_round_requeues_for_review_not_a_writer() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, e1) =
        accepted_with_execution(&handle_command(&store, &config(), &submit("sg3"), NOW).unwrap());
    seed_change(&store, &work_id, "h1", NOW);
    seal_review_marked(
        &store,
        &work_id,
        "h1",
        &[("f1", Some(FindingDecidability::Finding))],
    );
    force_state(&store, &e1, ExecutionState::Waiting);
    sweep(&store, &config(), NOW).unwrap();
    assert_eq!(
        read_execution(&store, &e1).repair_prerequisites,
        vec![RepairPrerequisite::AutomaticRequeue]
    );

    // A re-review on the same head seals a clean empty round.
    seal_review_marked(&store, &work_id, "h1", &[]);

    fire_due_recovery(&store, NOW + 1);

    let e = read_execution(&store, &e1);
    assert_eq!(e.state, ExecutionState::Queued);
    assert_eq!(
        e.next_role,
        Some(InvocationRole::Review),
        "a clean pass owes the settle pass — never a default writer mint"
    );

    store
        .transact(|tx| {
            // Admission suppresses the re-review against the covering
            // round and parks the Execution on the settle lane.
            assert!(workloop_core::work::admit_queued(tx, &config(), &e1, NOW + 1)?.is_none());
            Ok(())
        })
        .unwrap();
    assert_eq!(read_execution(&store, &e1).state, ExecutionState::Waiting);
}

/// #852: v40 → v41 adds the change-poll service cursor and poll-arrival
/// columns by guarded ALTER; an existing Work usage row survives and
/// decodes the new fields empty, sorting least-recently-serviced until
/// its first poll lands.
#[test]
fn a_v40_store_gains_the_fair_refresh_cursors_preserving_rows() {
    let root = temp_root("upgrade-v40");
    let db = root.join("store.db");
    let work_id = {
        let store = SqliteStore::open(&db, 1).unwrap();
        let (work_id, _e) = accepted_with_execution(
            &handle_command(&store, &config(), &submit("upgrade-v40"), NOW).unwrap(),
        );
        work_id
    };
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "ALTER TABLE work_usage DROP COLUMN change_poll_services;
             ALTER TABLE work_usage DROP COLUMN poll_enqueues;
             PRAGMA user_version=40;",
        )
        .unwrap();
    }
    let store = SqliteStore::open(&db, 1).unwrap();
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(version, 43, "the upgrade lands on the current format");
    }
    let usage = store
        .transact(|tx| tx.work_usage(&work_id))
        .unwrap()
        .expect("the existing usage row survives the additive upgrade");
    assert!(usage.change_poll_services.is_empty());
    assert!(usage.poll_enqueues.is_empty());
    assert!(
        store
            .transact(|tx| tx.work(&work_id))
            .unwrap()
            .is_some_and(|work| work.id == work_id),
        "the existing Work row is preserved"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// #852: a v40-stamped file missing its v40 review_signals tables is
/// incomplete/foreign, not a legitimate earlier release — open refuses
/// it instead of silently repairing the tables during migration.
#[test]
fn a_v40_store_missing_its_tables_is_refused() {
    let root = temp_root("v40-missing-tables");
    let db = root.join("store.db");
    drop(SqliteStore::open(&db, 1).unwrap());
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "DROP TABLE review_signal_decisions;
             DROP TABLE review_signals;
             PRAGMA user_version=40;",
        )
        .unwrap();
    }
    match SqliteStore::open(&db, 1) {
        Err(StoreError::UnsupportedFormat { detail }) => {
            assert!(
                detail.contains("recognized schema"),
                "the refusal names the incomplete schema: {detail}"
            );
        }
        Err(e) => panic!("expected UnsupportedFormat, got {e:?}"),
        Ok(_) => panic!("expected UnsupportedFormat, got an open store"),
    }
    let _ = std::fs::remove_dir_all(&root);
}
