//! #892 source-gate pause/requeue lifecycle contract: a source-gate
//! hold must preserve an interrupted Waiting lane's pending
//! verification/publication obligation instead of minting a default
//! Coding successor, while blocked Works are never force-requeued.

use std::collections::BTreeSet;

use workloop_core::command::*;
use workloop_core::domain::*;
use workloop_core::identity::*;
use workloop_core::observation::*;
use workloop_core::store::*;
use workloop_core::work::{
    HostTemplate, IngestReceipt, RecoveryScan, WorkloopConfig, admit_queued_role,
    consume_due_recovery_intents, dispatch_once, handle_command, handle_observation, sweep,
    work_resources,
};
use workloop_store::sqlite::SqliteStore;

const NOW: i64 = 1_700_000_000;

fn host() -> HostInstanceId {
    HostInstanceId::trusted("test-host")
}

fn repo() -> RepositoryRef {
    RepositoryRef::new(host(), RepositoryId::trusted("local-repo"))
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

fn actor() -> Actor {
    Actor {
        kind: ActorKind::Human,
        external_id: "op".into(),
    }
}

fn base_config() -> WorkloopConfig {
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
            HostCapability::IssueRead,
            HostCapability::RepositoryRead,
            HostCapability::PushRef,
            HostCapability::ChangeRequestCreate,
            HostCapability::ChangeRequestRead,
            HostCapability::ChecksRead,
            HostCapability::ReviewFindingsRead,
        ]),
        lanes: LanePolicy {
            invariant_check: false,
            code_review: false,
        },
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

fn issue() -> IssueRef {
    IssueRef {
        repository: repo(),
        issue: IssueId::trusted("issue-9"),
        display_number: Some(9),
    }
}

fn source() -> SourceSnapshot {
    SourceSnapshot {
        issue: issue(),
        source_revision: "rev-1".into(),
        content_digest: "digest-1".into(),
    }
}

fn artifact() -> RequiredArtifact {
    RequiredArtifact {
        kind: "artifact.json".into(),
        path: "artifact.json".into(),
        expected_digest: Some("artifact-digest".into()),
    }
}

fn issue_observation(
    work_id: &WorkId,
    digest: &str,
    state: IssueState,
    at: i64,
    event_id: Option<&str>,
) -> Observation {
    Observation {
        delivery: event_id.map(|id| DeliveryId {
            scope: DeliveryScope::Local,
            source: "test".into(),
            event_id: id.into(),
        }),
        subject_work_id: Some(work_id.clone()),
        subject_execution_id: None,
        fact: ObservationFact::Issue {
            issue: issue(),
            source_revision: "rev-1".into(),
            content_digest: digest.into(),
            state,
        },
        observed_unix_seconds: at,
    }
}

fn emit_issue(
    store: &SqliteStore,
    cfg: &WorkloopConfig,
    work_id: &WorkId,
    digest: &str,
    state: IssueState,
    at: i64,
    event_id: Option<&str>,
) -> IngestReceipt {
    handle_observation(
        store,
        cfg,
        &issue_observation(work_id, digest, state, at, event_id),
        at,
    )
    .unwrap()
}

fn submit_work(
    store: &SqliteStore,
    cfg: &WorkloopConfig,
    key: &str,
    verification_argv: Vec<Vec<String>>,
) -> (WorkId, ExecutionId) {
    let decision = handle_command(
        store,
        cfg,
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: key.into(),
            body: CommandBody::Submit {
                intent: "waiting lane continuation".into(),
                sources: vec![source()],
                constraints: vec![],
                verification_argv,
                verification_writable_paths: vec![],
            },
        },
        NOW,
    )
    .unwrap();
    let CommandDecision::Accepted {
        work_id: Some(work_id),
        effect: CommandEffect::WorkCreated { execution_id },
        ..
    } = decision
    else {
        panic!("submit {key}: {decision:?}")
    };
    (work_id, execution_id)
}

/// Matched-source Work in `ready`: setup the authoritative source read
/// and run one dispatch admission.
fn ready_work(
    store: &SqliteStore,
    cfg: &WorkloopConfig,
    key: &str,
    verification_argv: Vec<Vec<String>>,
) -> (WorkId, ExecutionId) {
    let (work_id, execution_id) = submit_work(store, cfg, key, verification_argv);
    assert_eq!(
        emit_issue(
            store,
            cfg,
            &work_id,
            "digest-1",
            IssueState::Open,
            NOW,
            None
        ),
        IngestReceipt::Recorded
    );
    store
        .transact(|tx| dispatch_once(tx, cfg, NOW).map(|_| ()))
        .unwrap();
    assert_eq!(
        read_execution(store, &execution_id).state,
        ExecutionState::Ready
    );
    (work_id, execution_id)
}

/// Consume the coding request and record a done producing Invocation
/// with a durable acknowledged handoff plus its `Present` artifact
/// fact, then drive the proven exit so the Execution enters `waiting`.
fn start_waiting(
    store: &SqliteStore,
    cfg: &WorkloopConfig,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    invocation_id: &str,
    produced: &str,
) -> InvocationId {
    let request = store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .find(|r| r.execution_id == *execution_id)
        .expect("admitted coding request");
    let invocation_id = InvocationId(invocation_id.into());
    let invocation = Invocation {
        id: invocation_id.clone(),
        request_id: request.request_id.clone(),
        execution_id: execution_id.clone(),
        role: InvocationRole::Coding,
        state: InvocationState::Running,
        process_identity: None,
        required_artifacts: vec![artifact()],
        evidence_refs: vec![],
        descendants: vec![],
    };
    let artifact_id = format!("{}/artifact.json", invocation_id.0);
    store
        .transact(|tx| {
            let handoff_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertInvocation {
                invocation: invocation.clone(),
            })?;
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: request.request_id,
            })?;
            tx.apply(&Effect::UpsertHandoff {
                handoff: ArtifactHandoff {
                    artifact_id: artifact_id.clone(),
                    invocation_id: invocation_id.clone(),
                    request_id: invocation.request_id.clone(),
                    work_id: work_id.clone(),
                    execution_id: execution_id.clone(),
                    base: "base-sha".into(),
                    produced: Some(produced.into()),
                    manifest_digest: Some("manifest-digest".into()),
                    state: HandoffState::Acknowledged,
                    invalid_reason: None,
                    attempt: 0,
                    verification_placement: None,
                    recorded_seq: handoff_seq,
                },
                expected_seq: 0,
            })?;
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(work_id.clone()),
                    subject_execution_id: Some(execution_id.clone()),
                    fact: ObservationFact::Artifact {
                        invocation_id: invocation_id.clone(),
                        required_artifact: "artifact.json".into(),
                        state: ArtifactFact::Present {
                            digest: "artifact-digest".into(),
                        },
                    },
                    observed_unix_seconds: NOW,
                },
            })
        })
        .unwrap();
    emit_process_exit(store, cfg, execution_id, &invocation_id, NOW);
    assert_eq!(
        read_execution(store, execution_id).state,
        ExecutionState::Waiting,
        "the proven coding exit enters the Waiting lane"
    );
    invocation_id
}

fn emit_process_exit(
    store: &SqliteStore,
    cfg: &WorkloopConfig,
    execution_id: &ExecutionId,
    invocation_id: &InvocationId,
    at: i64,
) {
    handle_observation(
        store,
        cfg,
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(execution_id.clone()),
            fact: ObservationFact::ProcessState {
                invocation_id: invocation_id.clone(),
                process_identity: "1@1".into(),
                state: ProcessStateFact::Exited,
                exit_code: Some(0),
            },
            observed_unix_seconds: at,
        },
        at,
    )
    .unwrap();
}

fn authorize_publication(store: &SqliteStore, cfg: &WorkloopConfig, work_id: &WorkId) {
    handle_observation(
        store,
        cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::CapabilityReport {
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
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}

fn read_execution(store: &SqliteStore, id: &ExecutionId) -> Execution {
    store
        .transact(|tx| tx.execution(id))
        .unwrap()
        .expect("execution exists")
}

fn read_work(store: &SqliteStore, id: &WorkId) -> Work {
    store
        .transact(|tx| tx.work(id))
        .unwrap()
        .expect("work exists")
}

fn apply_effects(store: &SqliteStore, effects: &[Effect]) {
    store
        .transact(|tx| {
            for effect in effects {
                tx.apply(effect)?;
            }
            Ok(())
        })
        .unwrap();
}

fn fire_due_recovery(store: &SqliteStore, cfg: &WorkloopConfig, at: i64) -> RecoveryScan {
    let mut clock = || at;
    consume_due_recovery_intents(store, cfg, &mut clock, None, None, 16).unwrap()
}

fn pending_requeues(store: &SqliteStore, execution_id: &ExecutionId) -> usize {
    store
        .transact(|tx| {
            Ok(tx
                .recovery_intents()?
                .iter()
                .filter(|i| {
                    i.execution_id.as_ref() == Some(execution_id)
                        && i.state == RecoveryIntentState::Pending
                        && i.kind == "requeue"
                })
                .count())
        })
        .unwrap()
}

fn execution_requests(store: &SqliteStore, execution_id: &ExecutionId) -> Vec<InvocationRequest> {
    store
        .transact(|tx| tx.requests_for_execution(execution_id))
        .unwrap()
}

fn coding_invocations(store: &SqliteStore, execution_id: &ExecutionId) -> Vec<Invocation> {
    store
        .transact(|tx| tx.invocations_for_execution(execution_id))
        .unwrap()
        .into_iter()
        .filter(|i| i.role == InvocationRole::Coding)
        .collect()
}

fn held_slots(store: &SqliteStore) -> Vec<(ExecutionId, EventSequence)> {
    store.transact(|tx| tx.slot_holders()).unwrap()
}

/// Pause a Waiting Execution through the authoritative unavailable
/// source observation, then settle the recorded Pause desired action on
/// proven writer exit.
fn source_pause_and_settle(
    store: &SqliteStore,
    cfg: &WorkloopConfig,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    invocation_id: &InvocationId,
) {
    assert_eq!(
        emit_issue(
            store,
            cfg,
            work_id,
            "digest-1",
            IssueState::Unavailable,
            NOW + 10,
            Some("ev-unavailable"),
        ),
        IngestReceipt::Recorded
    );
    let stopping = read_execution(store, execution_id);
    assert_eq!(stopping.state, ExecutionState::Stopping);
    assert_eq!(stopping.desired_action, Some(DesiredAction::Pause));
    assert_eq!(
        stopping.repair_prerequisites,
        vec![RepairPrerequisite::SourceRead]
    );
    assert!(
        stopping.paused_waiting_reason.is_some(),
        "the interrupted Waiting lane continuation is recorded on the pause"
    );
    emit_process_exit(store, cfg, execution_id, invocation_id, NOW + 20);
    let paused = read_execution(store, execution_id);
    assert_eq!(paused.state, ExecutionState::Paused);
    assert!(
        paused.paused_waiting_reason.is_some(),
        "the Waiting continuation survives writer-stop settlement"
    );
    assert!(held_slots(store).is_empty(), "paused holds no slot");
}

/// Recover the source read and drive the scheduled requeue plus the
/// dispatch admission: the Execution must return to `waiting`, never
/// mint a default Coding successor.
fn recover_source_requeue_and_admit(
    store: &SqliteStore,
    cfg: &WorkloopConfig,
    work_id: &WorkId,
    execution_id: &ExecutionId,
) {
    assert_eq!(
        emit_issue(
            store,
            cfg,
            work_id,
            "digest-1",
            IssueState::Open,
            NOW + 30,
            Some("ev-recovered"),
        ),
        IngestReceipt::Recorded
    );
    assert_eq!(read_work(store, work_id).source_gate, SourceGate::Matches);
    let scan = fire_due_recovery(store, cfg, NOW + 40);
    assert_eq!(scan.requeued, 1, "the source-recovered pause requeues");
    let queued = read_execution(store, execution_id);
    assert_eq!(queued.state, ExecutionState::Queued);
    assert!(queued.paused_waiting_reason.is_some());
    store
        .transact(|tx| dispatch_once(tx, cfg, NOW + 50).map(|_| ()))
        .unwrap();
    let waiting = read_execution(store, execution_id);
    assert_eq!(
        waiting.state,
        ExecutionState::Waiting,
        "admission restores the interrupted Waiting lane, not Coding"
    );
    assert!(waiting.paused_waiting_reason.is_none());
    assert!(waiting.waiting_reason.is_some());
    assert_eq!(
        waiting.invocations_used, 1,
        "restoring the lane charges no Invocation"
    );
}

#[test]
fn source_gate_pause_requeue_restores_waiting_and_publication_progresses() {
    let cfg = base_config();
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, execution_id) = ready_work(&store, &cfg, "sg-restore", vec![]);
    let invocation_id = start_waiting(
        &store,
        &cfg,
        &work_id,
        &execution_id,
        "inv-coding",
        "produced-head",
    );

    // Duplicate unavailable events collapse: the identical delivery is a
    // duplicate, a second distinct unavailable read changes nothing, and
    // only one requeue intent waits on the single pause.
    assert_eq!(
        emit_issue(
            &store,
            &cfg,
            &work_id,
            "digest-1",
            IssueState::Unavailable,
            NOW + 10,
            Some("ev-unavailable"),
        ),
        IngestReceipt::Recorded
    );
    assert_eq!(
        emit_issue(
            &store,
            &cfg,
            &work_id,
            "digest-1",
            IssueState::Unavailable,
            NOW + 10,
            Some("ev-unavailable"),
        ),
        IngestReceipt::Duplicate
    );
    assert_eq!(
        emit_issue(
            &store,
            &cfg,
            &work_id,
            "digest-1",
            IssueState::Unavailable,
            NOW + 11,
            Some("ev-unavailable-2"),
        ),
        IngestReceipt::Recorded
    );
    assert_eq!(pending_requeues(&store, &execution_id), 1);
    emit_process_exit(&store, &cfg, &execution_id, &invocation_id, NOW + 20);

    // A still-unavailable source legitimately blocks the automatic
    // requeue; nothing is force-requeued and no successor is minted.
    let blocked = fire_due_recovery(&store, &cfg, NOW + 21);
    assert_eq!(blocked.requeued, 0);
    assert!(
        blocked
            .held
            .iter()
            .any(|(_, reason)| reason == "prerequisites_unmet"),
        "an unavailable source holds the requeue: {blocked:?}"
    );
    assert_eq!(
        read_execution(&store, &execution_id).state,
        ExecutionState::Paused
    );
    assert_eq!(execution_requests(&store, &execution_id).len(), 1);

    // Recovery releases the hold; the requeue fires once even if the
    // same recovery event or scheduling pass repeats.
    assert_eq!(
        emit_issue(
            &store,
            &cfg,
            &work_id,
            "digest-1",
            IssueState::Open,
            NOW + 30,
            Some("ev-recovered"),
        ),
        IngestReceipt::Recorded
    );
    assert_eq!(
        emit_issue(
            &store,
            &cfg,
            &work_id,
            "digest-1",
            IssueState::Open,
            NOW + 30,
            Some("ev-recovered"),
        ),
        IngestReceipt::Duplicate
    );
    let first = fire_due_recovery(&store, &cfg, NOW + 40);
    assert_eq!(first.requeued, 1);
    let repeat = fire_due_recovery(&store, &cfg, NOW + 41);
    assert_eq!(repeat.requeued, 0);
    assert_eq!(repeat.consumed, 0, "no duplicate requeue successor");

    store
        .transact(|tx| dispatch_once(tx, &cfg, NOW + 50).map(|_| ()))
        .unwrap();
    let waiting = read_execution(&store, &execution_id);
    assert_eq!(waiting.state, ExecutionState::Waiting);
    assert_eq!(waiting.invocations_used, 1);
    assert_eq!(
        coding_invocations(&store, &execution_id).len(),
        1,
        "no second Coding writer is minted"
    );
    assert_eq!(
        execution_requests(&store, &execution_id).len(),
        1,
        "no new Invocation request is created"
    );
    assert_eq!(held_slots(&store).len(), 1, "waiting re-claims one slot");
    assert_eq!(held_slots(&store)[0].0, execution_id);

    // The preserved publication obligation now advances: the authorized
    // push_ref for the produced commit is minted from the Waiting lane.
    authorize_publication(&store, &cfg, &work_id);
    sweep(&store, &cfg, NOW + 60).unwrap();
    let pushes: Vec<HostAction> = store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .filter(|i| i.work_id == work_id)
                .map(|i| i.action)
                .collect())
        })
        .unwrap();
    assert_eq!(
        pushes
            .iter()
            .filter(|a| matches!(a, HostAction::PushRef { produced, .. } if produced.object == "produced-head"))
            .count(),
        1,
        "one publication intent for the preserved produced head: {pushes:?}"
    );
    assert_eq!(
        coding_invocations(&store, &execution_id).len(),
        1,
        "publication progress still runs under the original writer"
    );
    assert_eq!(pending_requeues(&store, &execution_id), 0);
}

#[test]
fn uncertain_waiting_source_gate_pause_requeue_restores_waiting() {
    let cfg = base_config();
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, execution_id) = ready_work(&store, &cfg, "sg-uncertain", vec![]);
    let invocation_id = start_waiting(
        &store,
        &cfg,
        &work_id,
        &execution_id,
        "inv-uncertain",
        "produced-head",
    );
    // A writer-liveness report can move the Waiting lane to Uncertain
    // while retaining its Waiting reason (a lost/late terminal fact).
    handle_observation(
        &store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(execution_id.clone()),
            fact: ObservationFact::ProcessState {
                invocation_id: invocation_id.clone(),
                process_identity: "1@1".into(),
                state: ProcessStateFact::Unknown,
                exit_code: None,
            },
            observed_unix_seconds: NOW + 5,
        },
        NOW + 5,
    )
    .unwrap();
    let uncertain = read_execution(&store, &execution_id);
    assert_eq!(uncertain.state, ExecutionState::Uncertain);
    assert!(
        uncertain.waiting_reason.is_some(),
        "the Waiting lane reason is retained while uncertain: {uncertain:?}"
    );
    assert!(uncertain.paused_waiting_reason.is_none());

    // A source-gate pause while Uncertain must preserve the interrupted
    // Waiting lane exactly as the direct Waiting pause does.
    assert_eq!(
        emit_issue(
            &store,
            &cfg,
            &work_id,
            "digest-1",
            IssueState::Unavailable,
            NOW + 10,
            Some("ev-uncertain-unavailable"),
        ),
        IngestReceipt::Recorded
    );
    let pausing = read_execution(&store, &execution_id);
    assert_eq!(pausing.state, ExecutionState::Uncertain);
    assert_eq!(pausing.desired_action, Some(DesiredAction::Pause));
    assert!(
        pausing.paused_waiting_reason.is_some(),
        "the pause preserves the interrupted Waiting lane from Uncertain: {pausing:?}"
    );
    emit_process_exit(&store, &cfg, &execution_id, &invocation_id, NOW + 20);
    let paused = read_execution(&store, &execution_id);
    assert_eq!(paused.state, ExecutionState::Paused);
    assert!(
        paused.paused_waiting_reason.is_some(),
        "writer-stop settlement keeps the Waiting continuation: {paused:?}"
    );

    assert_eq!(
        emit_issue(
            &store,
            &cfg,
            &work_id,
            "digest-1",
            IssueState::Open,
            NOW + 30,
            Some("ev-uncertain-recovered"),
        ),
        IngestReceipt::Recorded
    );
    let scan = fire_due_recovery(&store, &cfg, NOW + 40);
    assert_eq!(scan.requeued, 1);
    let queued = read_execution(&store, &execution_id);
    assert_eq!(queued.state, ExecutionState::Queued);
    assert!(queued.paused_waiting_reason.is_some());
    store
        .transact(|tx| dispatch_once(tx, &cfg, NOW + 50).map(|_| ()))
        .unwrap();
    let waiting = read_execution(&store, &execution_id);
    assert_eq!(
        waiting.state,
        ExecutionState::Waiting,
        "admission restores the interrupted Waiting lane, not Coding"
    );
    assert!(waiting.paused_waiting_reason.is_none());
    assert!(waiting.waiting_reason.is_some());
    assert_eq!(waiting.invocations_used, 1);
    assert_eq!(coding_invocations(&store, &execution_id).len(), 1);
    assert_eq!(execution_requests(&store, &execution_id).len(), 1);
    assert_eq!(held_slots(&store).len(), 1);
}

#[test]
fn admission_source_gate_pause_preserves_waiting() {
    let cfg = base_config();
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, execution_id) = ready_work(&store, &cfg, "sg-admit-pause", vec![]);
    let _invocation_id = start_waiting(
        &store,
        &cfg,
        &work_id,
        &execution_id,
        "inv-admit-pause",
        "produced-head",
    );
    let mut work = read_work(&store, &work_id);
    work.source_gate = SourceGate::Unavailable;
    let version = work.version;
    work.version += 1;
    apply_effects(
        &store,
        &[Effect::UpdateWork {
            work,
            expected: version,
        }],
    );
    let admitted = store
        .transact(|tx| admit_queued_role(tx, &cfg, &execution_id, InvocationRole::Review, NOW + 10))
        .unwrap();
    assert!(admitted.is_none());
    let pausing = read_execution(&store, &execution_id);
    assert_eq!(pausing.state, ExecutionState::Stopping);
    assert_eq!(pausing.desired_action, Some(DesiredAction::Pause));
    assert!(
        pausing.paused_waiting_reason.is_some(),
        "dispatch-time admission preserves the Waiting lane: {pausing:?}"
    );
}

#[test]
fn restore_capacity_exhausted_defers_without_losing_marker() {
    let cfg = base_config();
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, execution_id) = ready_work(&store, &cfg, "sg-capacity", vec![]);
    let invocation_id = start_waiting(
        &store,
        &cfg,
        &work_id,
        &execution_id,
        "inv-capacity",
        "produced-head",
    );
    source_pause_and_settle(&store, &cfg, &work_id, &execution_id, &invocation_id);
    assert_eq!(
        emit_issue(
            &store,
            &cfg,
            &work_id,
            "digest-1",
            IssueState::Open,
            NOW + 30,
            Some("ev-capacity-recovered"),
        ),
        IngestReceipt::Recorded
    );
    let scan = fire_due_recovery(&store, &cfg, NOW + 40);
    assert_eq!(scan.requeued, 1);
    let other = ExecutionId("other-slot".into());
    apply_effects(
        &store,
        &[Effect::ClaimSlot {
            execution_id: other.clone(),
        }],
    );
    store
        .transact(|tx| dispatch_once(tx, &cfg, NOW + 50).map(|_| ()))
        .unwrap();
    let queued = read_execution(&store, &execution_id);
    assert_eq!(queued.state, ExecutionState::Queued);
    assert!(queued.paused_waiting_reason.is_some());
    assert_eq!(execution_requests(&store, &execution_id).len(), 1);
    apply_effects(
        &store,
        &[Effect::ReleaseSlot {
            execution_id: other,
        }],
    );
    store
        .transact(|tx| dispatch_once(tx, &cfg, NOW + 60).map(|_| ()))
        .unwrap();
    assert_eq!(
        read_execution(&store, &execution_id).state,
        ExecutionState::Waiting
    );
    assert_eq!(held_slots(&store).len(), 1);
}

#[test]
fn restore_resource_conflict_defers_and_reacquires_missing_reservation() {
    let cfg = base_config();
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, execution_id) = ready_work(&store, &cfg, "sg-resource", vec![]);
    let invocation_id = start_waiting(
        &store,
        &cfg,
        &work_id,
        &execution_id,
        "inv-resource",
        "produced-head",
    );
    source_pause_and_settle(&store, &cfg, &work_id, &execution_id, &invocation_id);
    assert_eq!(
        emit_issue(
            &store,
            &cfg,
            &work_id,
            "digest-1",
            IssueState::Open,
            NOW + 30,
            Some("ev-resource-recovered"),
        ),
        IngestReceipt::Recorded
    );
    let scan = fire_due_recovery(&store, &cfg, NOW + 40);
    assert_eq!(scan.requeued, 1);
    let resources = store
        .transact(|tx| {
            let work = tx.work(&work_id)?.expect("work exists");
            work_resources(tx, &work)
        })
        .unwrap();
    let keys: Vec<String> = resources.iter().map(WriteResource::key).collect();
    apply_effects(
        &store,
        &[Effect::DeleteReservations {
            resource_keys: keys.clone(),
            holder: ReservationHolder::Execution {
                execution_id: execution_id.clone(),
            },
        }],
    );
    let blocker = ReservationHolder::External {
        actor_id: "external-writer".into(),
    };
    apply_effects(
        &store,
        &[Effect::InsertReservation {
            reservation: ResourceReservation {
                resource_key: keys[0].clone(),
                resource: resources[0].clone(),
                holder: blocker.clone(),
                expires_at_unix_seconds: Some(NOW + 1000),
            },
        }],
    );
    store
        .transact(|tx| dispatch_once(tx, &cfg, NOW + 50).map(|_| ()))
        .unwrap();
    let deferred = read_execution(&store, &execution_id);
    assert_eq!(deferred.state, ExecutionState::Queued);
    assert!(deferred.paused_waiting_reason.is_some());
    apply_effects(
        &store,
        &[Effect::DeleteReservations {
            resource_keys: keys.clone(),
            holder: blocker,
        }],
    );
    store
        .transact(|tx| dispatch_once(tx, &cfg, NOW + 60).map(|_| ()))
        .unwrap();
    let restored = read_execution(&store, &execution_id);
    assert_eq!(restored.state, ExecutionState::Waiting);
    let reservations = store.transact(|tx| tx.reservations()).unwrap();
    for key in keys {
        assert!(
            reservations.iter().any(|r| {
                r.resource_key == key
                    && matches!(
                        &r.holder,
                        ReservationHolder::Execution { execution_id: holder }
                            if holder == &execution_id
                    )
            }),
            "restoring Waiting re-acquires the write-resource reservation for {key}: {reservations:?}"
        );
    }
}

#[test]
fn restore_spec_unapproved_keeps_waiting_marker() {
    let cfg = base_config();
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, execution_id) = ready_work(&store, &cfg, "sg-spec", vec![]);
    let invocation_id = start_waiting(
        &store,
        &cfg,
        &work_id,
        &execution_id,
        "inv-spec",
        "produced-head",
    );
    source_pause_and_settle(&store, &cfg, &work_id, &execution_id, &invocation_id);
    assert_eq!(
        emit_issue(
            &store,
            &cfg,
            &work_id,
            "digest-1",
            IssueState::Open,
            NOW + 30,
            Some("ev-spec-recovered"),
        ),
        IngestReceipt::Recorded
    );
    let scan = fire_due_recovery(&store, &cfg, NOW + 40);
    assert_eq!(scan.requeued, 1);
    let mut work = read_work(&store, &work_id);
    work.spec += 1;
    let version = work.version;
    work.version += 1;
    apply_effects(
        &store,
        &[Effect::UpdateWork {
            work,
            expected: version,
        }],
    );
    store
        .transact(|tx| dispatch_once(tx, &cfg, NOW + 50).map(|_| ()))
        .unwrap();
    let paused = read_execution(&store, &execution_id);
    assert_eq!(paused.state, ExecutionState::Paused);
    assert!(paused.paused_waiting_reason.is_some());
    assert_eq!(
        paused.repair_prerequisites,
        vec![RepairPrerequisite::SpecReapproval]
    );
    assert_eq!(execution_requests(&store, &execution_id).len(), 1);
}

#[test]
fn concrete_role_requeue_clears_paused_waiting_reason() {
    let cfg = base_config();
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, execution_id) = ready_work(&store, &cfg, "sg-role", vec![]);
    let invocation_id = start_waiting(
        &store,
        &cfg,
        &work_id,
        &execution_id,
        "inv-role",
        "produced-head",
    );
    source_pause_and_settle(&store, &cfg, &work_id, &execution_id, &invocation_id);
    let mut paused = read_execution(&store, &execution_id);
    paused.next_role = Some(InvocationRole::Fix);
    apply_effects(
        &store,
        &[Effect::UpdateExecution {
            execution: paused,
            expected_state: ExecutionState::Paused,
        }],
    );
    assert_eq!(
        emit_issue(
            &store,
            &cfg,
            &work_id,
            "digest-1",
            IssueState::Open,
            NOW + 30,
            Some("ev-role-recovered"),
        ),
        IngestReceipt::Recorded
    );
    let scan = fire_due_recovery(&store, &cfg, NOW + 40);
    assert_eq!(scan.requeued, 1);
    let queued = read_execution(&store, &execution_id);
    assert_eq!(queued.state, ExecutionState::Queued);
    assert_eq!(queued.next_role, Some(InvocationRole::Fix));
    assert!(
        queued.paused_waiting_reason.is_none(),
        "a concrete role continuation supersedes the preserved Waiting lane: {queued:?}"
    );
}

#[test]
fn passing_verification_result_survives_pause_requeue_without_a_new_writer() {
    let mut cfg = base_config();
    cfg.lanes = LanePolicy {
        invariant_check: true,
        code_review: false,
    };
    cfg.invariant_set = Some(SpecInvariantSet {
        id: "invariants".into(),
        revision: 1,
        digest: "3".repeat(64),
        items: vec![InvariantItem::Bound(InvariantItemBody {
            id: "tests-pass".into(),
            proof: InvariantProof {
                mechanical: vec!["verification_argv[0]".into()],
            },
        })],
    });
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, execution_id) = ready_work(
        &store,
        &cfg,
        "sg-verification",
        vec![vec!["cargo".into(), "test".into()]],
    );
    let invocation_id = start_waiting(
        &store,
        &cfg,
        &work_id,
        &execution_id,
        "inv-962",
        "produced-head",
    );
    assert_eq!(
        read_execution(&store, &execution_id).state,
        ExecutionState::Waiting
    );

    source_pause_and_settle(&store, &cfg, &work_id, &execution_id, &invocation_id);
    recover_source_requeue_and_admit(&store, &cfg, &work_id, &execution_id);

    // The verification result lands after the pause/requeue and passes:
    // it is still bound to the original producing Invocation/artifact.
    let artifact_id = format!("{}/artifact.json", invocation_id.0);
    store
        .transact(|tx| {
            let recorded_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id: "verify-pass-1".into(),
                    artifact_id: artifact_id.clone(),
                    requirement: "verification_argv[0]".into(),
                    argv: vec!["cargo".into(), "test".into()],
                    produced: "produced-head".into(),
                    environment_digest: "0".repeat(64),
                    result: VerificationOutcome::Pass,
                    output: "ok".into(),
                    recorded_seq,
                },
            })
        })
        .unwrap();
    authorize_publication(&store, &cfg, &work_id);
    sweep(&store, &cfg, NOW + 60).unwrap();

    assert_eq!(
        coding_invocations(&store, &execution_id).len(),
        1,
        "the passing verification was not superseded by a new Coding writer"
    );
    assert_eq!(execution_requests(&store, &execution_id).len(), 1);
    let results = store
        .transact(|tx| tx.verification_results(&artifact_id))
        .unwrap();
    assert!(
        results
            .iter()
            .any(|r| r.id == "verify-pass-1" && r.result == VerificationOutcome::Pass)
    );
    let pending_push = store
        .transact(|tx| {
            Ok(tx.action_intents()?.into_iter().any(|i| {
                i.work_id == work_id
                    && matches!(&i.action, HostAction::PushRef { produced, .. } if produced.object == "produced-head")
            }))
        })
        .unwrap();
    assert!(
        pending_push,
        "the preserved publication obligation advances"
    );
    let execution = read_execution(&store, &execution_id);
    assert_ne!(execution.state, ExecutionState::Failed);
    assert!(
        execution.outcome.is_none(),
        "no stale/failed terminal outcome was recorded: {execution:?}"
    );
}

#[test]
fn source_gate_continuation_survives_restart_and_deferred_source_read() {
    let root = std::env::temp_dir().join(format!(
        "workloop-sg-waiting-restart-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&root).unwrap();
    let db = root.join("store.db");
    let cfg = base_config();
    let (work_id, execution_id, invocation_id) = {
        let store = SqliteStore::open(&db, 1).unwrap();
        let (work_id, execution_id) = ready_work(&store, &cfg, "sg-restart", vec![]);
        let invocation_id = start_waiting(
            &store,
            &cfg,
            &work_id,
            &execution_id,
            "inv-restart",
            "produced-head",
        );
        source_pause_and_settle(&store, &cfg, &work_id, &execution_id, &invocation_id);
        (work_id, execution_id, invocation_id)
    };
    // Restart while paused: the isolated continuation survives.
    let store = SqliteStore::open(&db, 1).unwrap();
    let paused = read_execution(&store, &execution_id);
    assert_eq!(paused.state, ExecutionState::Paused);
    assert!(
        paused.paused_waiting_reason.is_some(),
        "the Waiting continuation persisted across restart: {paused:?}"
    );
    // Deferred authoritative read arrives only after the restart.
    assert_eq!(
        emit_issue(
            &store,
            &cfg,
            &work_id,
            "digest-1",
            IssueState::Open,
            NOW + 30,
            Some("ev-deferred"),
        ),
        IngestReceipt::Recorded
    );
    let scan = fire_due_recovery(&store, &cfg, NOW + 40);
    assert_eq!(scan.requeued, 1);
    assert_eq!(
        read_execution(&store, &execution_id).state,
        ExecutionState::Queued
    );
    drop(store);

    // Restart again while queued, before admission: the queued
    // continuation still restores Waiting and creates no successor.
    let store = SqliteStore::open(&db, 1).unwrap();
    let queued = read_execution(&store, &execution_id);
    assert_eq!(queued.state, ExecutionState::Queued);
    assert!(queued.paused_waiting_reason.is_some());
    store
        .transact(|tx| dispatch_once(tx, &cfg, NOW + 50).map(|_| ()))
        .unwrap();
    let waiting = read_execution(&store, &execution_id);
    assert_eq!(waiting.state, ExecutionState::Waiting);
    assert_eq!(waiting.invocations_used, 1);
    assert_eq!(coding_invocations(&store, &execution_id).len(), 1);
    assert_eq!(execution_requests(&store, &execution_id).len(), 1);
    let _ = invocation_id;
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn target_movement_retires_the_requeue_instead_of_accepting_stale_head() {
    let cfg = base_config();
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, execution_id) = ready_work(&store, &cfg, "sg-move", vec![]);
    let invocation_id = start_waiting(
        &store,
        &cfg,
        &work_id,
        &execution_id,
        "inv-move",
        "produced-head",
    );
    seed_change(&store, &work_id, "produced-head");

    source_pause_and_settle(&store, &cfg, &work_id, &execution_id, &invocation_id);
    // The change head moves past the produced lineage while paused.
    handle_observation(
        &store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::ChangeHead {
                change: change(),
                head: CommitRevision::new(repo(), "moved-head").unwrap(),
            },
            observed_unix_seconds: NOW + 25,
        },
        NOW + 25,
    )
    .unwrap();
    assert_eq!(
        emit_issue(
            &store,
            &cfg,
            &work_id,
            "digest-1",
            IssueState::Open,
            NOW + 30,
            Some("ev-recovered-move"),
        ),
        IngestReceipt::Recorded
    );
    let scan = fire_due_recovery(&store, &cfg, NOW + 40);
    assert_eq!(scan.requeued, 0, "a moved target is not force-requeued");
    assert_eq!(scan.retired, 1, "the doomed intent retires: {scan:?}");
    let execution = read_execution(&store, &execution_id);
    assert_eq!(execution.state, ExecutionState::Paused);
    assert!(execution.outcome.is_none(), "no stale head acceptance");
    assert_eq!(pending_requeues(&store, &execution_id), 0);
    assert_eq!(execution_requests(&store, &execution_id).len(), 1);
    assert_eq!(coding_invocations(&store, &execution_id).len(), 1);
    assert!(held_slots(&store).is_empty(), "no writer/slot leak");
    let decisions = store
        .transact(|tx| tx.recovery_decisions(&work_id))
        .unwrap();
    assert!(
        decisions
            .iter()
            .any(|d| d.classification == "requeue_pin_moved")
    );
    let _ = invocation_id;
}

#[test]
fn cancel_clears_the_waiting_continuation_and_leaves_no_orphan_intent() {
    let cfg = base_config();
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, execution_id) = ready_work(&store, &cfg, "sg-cancel", vec![]);
    let invocation_id = start_waiting(
        &store,
        &cfg,
        &work_id,
        &execution_id,
        "inv-cancel",
        "produced-head",
    );
    source_pause_and_settle(&store, &cfg, &work_id, &execution_id, &invocation_id);
    let version = read_work(&store, &work_id).version;
    let decision = handle_command(
        &store,
        &cfg,
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "sg-cancel-command".into(),
            body: CommandBody::Cancel {
                work_id: work_id.clone(),
                expected_work_version: version,
                execution_id: None,
            },
        },
        NOW + 25,
    )
    .unwrap();
    assert!(
        matches!(decision, CommandDecision::Accepted { .. }),
        "{decision:?}"
    );
    let cancelled = read_execution(&store, &execution_id);
    assert_eq!(cancelled.state, ExecutionState::Cancelled);
    assert!(cancelled.paused_waiting_reason.is_none());
    assert!(held_slots(&store).is_empty());
    assert!(store.transact(|tx| tx.reservations()).unwrap().is_empty());
    // The next bounded recovery pass retires the dead intent; it never
    // fires a successor under a terminal Execution.
    let scan = fire_due_recovery(&store, &cfg, NOW + 30);
    assert_eq!(scan.requeued, 0);
    assert!(scan.retired >= 1, "{scan:?}");
    assert_eq!(pending_requeues(&store, &execution_id), 0);
    assert_eq!(execution_requests(&store, &execution_id).len(), 1);
    assert_eq!(coding_invocations(&store, &execution_id).len(), 1);
}

#[test]
fn budget_exhaustion_fails_instead_of_restoring_or_minting_a_successor() {
    let cfg = base_config();
    // Recovery firing sees the Work-wide automatic ceiling.
    {
        let store = SqliteStore::in_memory(1).unwrap();
        let (work_id, execution_id) = ready_work(&store, &cfg, "sg-budget-fire", vec![]);
        let invocation_id = start_waiting(
            &store,
            &cfg,
            &work_id,
            &execution_id,
            "inv-budget-a",
            "produced-head",
        );
        source_pause_and_settle(&store, &cfg, &work_id, &execution_id, &invocation_id);
        assert_eq!(
            emit_issue(
                &store,
                &cfg,
                &work_id,
                "digest-1",
                IssueState::Open,
                NOW + 30,
                Some("ev-recovered-a"),
            ),
            IngestReceipt::Recorded
        );
        store
            .transact(|tx| {
                let mut usage = tx
                    .work_usage(&work_id)?
                    .unwrap_or_else(|| WorkUsage::new(&work_id));
                usage.first_dispatch_unix_seconds = Some(NOW - 5 * 3600);
                usage.human_wait_seconds_total = 0;
                usage.human_wait_seconds_at_first_dispatch = Some(0);
                usage.human_wait_open_since_unix_seconds = None;
                tx.apply(&Effect::UpdateWorkUsage { usage })
            })
            .unwrap();
        let scan = fire_due_recovery(&store, &cfg, NOW + 40);
        assert_eq!(scan.requeued, 0);
        let execution = read_execution(&store, &execution_id);
        assert_eq!(execution.state, ExecutionState::Failed);
        assert_eq!(
            execution.terminal_code.as_deref(),
            Some("automatic_time_exhausted")
        );
        assert!(execution.paused_waiting_reason.is_none());
        assert_eq!(execution_requests(&store, &execution_id).len(), 1);
        assert_eq!(coding_invocations(&store, &execution_id).len(), 1);
        assert!(held_slots(&store).is_empty());
        assert_eq!(pending_requeues(&store, &execution_id), 0);
    }
    // Admission restore re-checks the bound: a Work that crossed the
    // ceiling while requeued settles terminal before entering Waiting.
    {
        let store = SqliteStore::in_memory(1).unwrap();
        let (work_id, execution_id) = ready_work(&store, &cfg, "sg-budget-admit", vec![]);
        let invocation_id = start_waiting(
            &store,
            &cfg,
            &work_id,
            &execution_id,
            "inv-budget-b",
            "produced-head",
        );
        source_pause_and_settle(&store, &cfg, &work_id, &execution_id, &invocation_id);
        assert_eq!(
            emit_issue(
                &store,
                &cfg,
                &work_id,
                "digest-1",
                IssueState::Open,
                NOW + 30,
                Some("ev-recovered-b"),
            ),
            IngestReceipt::Recorded
        );
        let scan = fire_due_recovery(&store, &cfg, NOW + 40);
        assert_eq!(scan.requeued, 1);
        assert_eq!(
            read_execution(&store, &execution_id).state,
            ExecutionState::Queued
        );
        store
            .transact(|tx| {
                let mut usage = tx
                    .work_usage(&work_id)?
                    .unwrap_or_else(|| WorkUsage::new(&work_id));
                usage.first_dispatch_unix_seconds = Some(NOW - 5 * 3600);
                usage.human_wait_seconds_total = 0;
                usage.human_wait_seconds_at_first_dispatch = Some(0);
                usage.human_wait_open_since_unix_seconds = None;
                tx.apply(&Effect::UpdateWorkUsage { usage })
            })
            .unwrap();
        store
            .transact(|tx| dispatch_once(tx, &cfg, NOW + 50).map(|_| ()))
            .unwrap();
        let execution = read_execution(&store, &execution_id);
        assert_eq!(execution.state, ExecutionState::Failed);
        assert_eq!(
            execution.terminal_code.as_deref(),
            Some("automatic_time_exhausted")
        );
        assert!(execution.paused_waiting_reason.is_none());
        assert_eq!(execution_requests(&store, &execution_id).len(), 1);
        assert_eq!(coding_invocations(&store, &execution_id).len(), 1);
        assert!(held_slots(&store).is_empty());
    }
}

#[test]
fn legitimately_blocked_work_is_never_force_requeued_by_source_recovery() {
    let mut cfg = base_config();
    cfg.lanes = LanePolicy {
        invariant_check: false,
        code_review: true,
    };
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, execution_id) = ready_work(&store, &cfg, "sg-blocked", vec![]);
    let invocation_id = start_waiting(
        &store,
        &cfg,
        &work_id,
        &execution_id,
        "inv-blocked",
        "produced-head",
    );
    seed_change(&store, &work_id, "produced-head");
    // A complete review round with an undispositioned finding triggers
    // the human judgment hold (OperatorDecision).
    handle_observation(
        &store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::Review {
                target: DiffTarget {
                    change: change(),
                    head: CommitRevision::new(repo(), "produced-head").unwrap(),
                    base: None,
                    target_revision: None,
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
            observed_unix_seconds: NOW + 5,
        },
        NOW + 5,
    )
    .unwrap();
    let held = read_execution(&store, &execution_id);
    assert_eq!(held.state, ExecutionState::Paused, "{held:?}");
    assert!(
        held.repair_prerequisites
            .contains(&RepairPrerequisite::OperatorDecision),
        "the finding hold is an explicit operator decision: {held:?}"
    );
    assert!(held.paused_waiting_reason.is_none());
    let pause_reason = held.pause_reason.clone();

    // Source unavailability must not overwrite the existing human hold,
    // and its later recovery must not release it.
    assert_eq!(
        emit_issue(
            &store,
            &cfg,
            &work_id,
            "digest-1",
            IssueState::Unavailable,
            NOW + 10,
            Some("ev-blocked-unavailable"),
        ),
        IngestReceipt::Recorded
    );
    let still_held = read_execution(&store, &execution_id);
    assert_eq!(still_held.state, ExecutionState::Paused);
    assert_eq!(still_held.pause_reason, pause_reason);
    assert_eq!(still_held.repair_prerequisites, held.repair_prerequisites);
    assert_eq!(
        emit_issue(
            &store,
            &cfg,
            &work_id,
            "digest-1",
            IssueState::Open,
            NOW + 30,
            Some("ev-blocked-recovered"),
        ),
        IngestReceipt::Recorded
    );
    assert_eq!(read_work(&store, &work_id).source_gate, SourceGate::Matches);
    let scan = fire_due_recovery(&store, &cfg, NOW + 40);
    assert_eq!(scan.requeued, 0, "a legitimate human hold is never forced");
    assert!(
        scan.held
            .iter()
            .any(|(_, reason)| reason == "operator_hold"),
        "{scan:?}"
    );
    let blocked = read_execution(&store, &execution_id);
    assert_eq!(blocked.state, ExecutionState::Paused);
    assert_eq!(blocked.pause_reason, pause_reason);
    assert_eq!(blocked.repair_prerequisites, held.repair_prerequisites);
    assert_eq!(execution_requests(&store, &execution_id).len(), 1);
    assert_eq!(coding_invocations(&store, &execution_id).len(), 1);
    assert!(held_slots(&store).is_empty());
    let _ = invocation_id;
}

/// Record the opened change receipt and current head (direct durable
/// observations, as the anchor helper in the other contract tests).
fn seed_change(store: &SqliteStore, work_id: &WorkId, head: &str) {
    let head = CommitRevision::new(repo(), head).unwrap();
    apply_effects(
        store,
        &[
            Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: format!("act-open-{}", work_id.0),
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
                    authenticated_actor: Some(publisher()),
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
                        action_id: format!("act-open-{}", work_id.0),
                        authenticated_actor: Some(publisher()),
                        status: HostActionStatus::Applied,
                        effects: vec![NormalizedEffectFact::ChangeOpened {
                            change: change(),
                            head: head.clone(),
                            source_branch: format!("work/{}", work_id.0),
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
                        change: change(),
                        head,
                    },
                    observed_unix_seconds: NOW,
                },
            },
        ],
    );
}
