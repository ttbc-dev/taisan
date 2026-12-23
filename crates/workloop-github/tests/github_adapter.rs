//! Real adapter contract (`docs/module-contracts.md` GitHub rows):
//! the same port the slice-0 fixture implements — `ingest(Observation)`
//! in, recorded `HostActionIntent`s out — plus the adapter-specific
//! rules: webhook dedup on `source_event_id`, a fresh head read behind
//! every delivery, exact-head check/review facts, head-guarded writes
//! with no automatic re-issue, unknown results reconciled by action ID
//! before any terminal settlement, and merge outside the adapter.

use workloop_core::command::*;
use workloop_core::domain::*;
use workloop_core::identity::*;
use workloop_core::observation::*;
use workloop_core::projection::{Availability, QueryResult, outstanding_actions};
use workloop_core::store::*;
use workloop_core::work::{
    HostTemplate, IngestReceipt, WorkloopConfig, admit_queued, handle_command,
};
use workloop_github::adapter::{GitHubAdapter, WebhookDelivery, WebhookFact};
use workloop_github::api::{ApiError, GitHubApi, PullState};
use workloop_github::fixture::FixtureGithub;
use workloop_github::port::IntegrationPort;
use workloop_store::sqlite::SqliteStore;

mod support;

use support::InMemoryGitHub;

const NOW: i64 = 1_700_000_000;

type Adapter = GitHubAdapter<InMemoryGitHub>;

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
        review_arm_revisit_seconds: 3600,
        review_arm_debounce_seconds: 300,
        host: HostTemplate {
            adapter: AdapterId::trusted("github"),
            repository: repo(),
            contract_version: 1,
            actors: vec![RoleBinding {
                role: ActorRole::Publication,
                actor: publisher(),
                credential_ref: CredentialRef::trusted("cred-publication"),
            }],
        },
        declared_capabilities: Adapter::declared_capabilities()
            .iter()
            .map(|name| HostCapability::from_name(name).expect("contract capability name"))
            .collect(),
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

fn artifact(kind: &str) -> RequiredArtifact {
    RequiredArtifact {
        kind: kind.into(),
        path: kind.into(),
        expected_digest: None,
    }
}

fn submit(store: &SqliteStore, key: &str) -> (WorkId, ExecutionId) {
    let d = handle_command(
        store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "op".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: key.into(),
            body: CommandBody::Submit {
                intent: "do the thing".into(),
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
        work_id,
        effect: CommandEffect::WorkCreated { execution_id },
        ..
    } = d
    else {
        panic!("submit: {d:?}")
    };
    (work_id.unwrap(), execution_id)
}

/// A 40-hex commit object spelling — the adopt binding pins exact
/// objects, so bound heads/bases are hex-shaped. `tag` is a hex digit;
/// distinct tags give distinct objects.
fn hex40(tag: char) -> String {
    tag.to_string().repeat(40)
}

/// An `adopt` command over the shared `change()`: the binding carries
/// the durable change id and exact 40-hex head/base, like the CLI
/// mints after its boundary resolution.
fn adopt(store: &SqliteStore, key: &str, head: char) -> (WorkId, ExecutionId) {
    let d = handle_command(
        store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "op".into(),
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
                    source_branch: "feat-adopted".into(),
                    target_branch: "main".into(),
                    head: rev(&hex40(head)),
                    base: rev(&hex40('b')),
                }),
            },
        },
        NOW,
    )
    .unwrap();
    let CommandDecision::Accepted {
        work_id,
        effect: CommandEffect::WorkCreated { execution_id },
        ..
    } = d
    else {
        panic!("adopt: {d:?}")
    };
    (work_id.unwrap(), execution_id)
}

/// Settle a Work's execution to a terminal state directly — the
/// attribution rule under test only cares about terminal vs live, not
/// how the execution settled.
fn finish_execution(store: &SqliteStore, eid: &ExecutionId) {
    store
        .transact(|tx| {
            let mut execution = tx.execution(eid)?.unwrap();
            let expected_state = execution.state;
            execution.state = ExecutionState::Cancelled;
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state,
            })
        })
        .unwrap();
}

fn insert_intent(store: &SqliteStore, work_id: &WorkId, action: HostAction) -> String {
    store
        .transact(|tx| {
            let action_id = tx.alloc_id("act")?;
            let created_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: action_id.clone(),
                    work_id: work_id.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: publisher(),
                    action,
                    payload_digest: "test".into(),
                    status: HostActionStatus::Pending,
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq,
                },
            })?;
            Ok(action_id)
        })
        .unwrap()
}

fn intent_status(store: &SqliteStore, action_id: &str) -> HostActionStatus {
    store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .find(|i| i.action_id == action_id)
                .map(|i| i.status))
        })
        .unwrap()
        .unwrap()
}

fn observations(store: &SqliteStore, work_id: &WorkId) -> Vec<Observation> {
    store
        .transact(|tx| tx.observations_for_work(work_id))
        .unwrap()
}

/// The Work's recorded current head — the same latest-by-(observed
/// time, insertion order) rule every head comparison uses.
fn current_head(store: &SqliteStore, work_id: &WorkId) -> Option<CommitRevision> {
    match store
        .transact(|tx| workloop_core::projection::work_detail(tx, work_id, NOW))
        .unwrap()
    {
        QueryResult::Found { value, .. } => value.current_change.and_then(|(_, head)| head),
        other => panic!("work_detail: {other:?}"),
    }
}

fn obs(
    work_id: &WorkId,
    eid: &ExecutionId,
    event: Option<&str>,
    at: i64,
    fact: ObservationFact,
) -> Observation {
    Observation {
        delivery: event.map(|event_id| DeliveryId {
            scope: DeliveryScope::Local,
            source: "test".into(),
            event_id: event_id.into(),
        }),
        subject_work_id: Some(work_id.clone()),
        subject_execution_id: Some(eid.clone()),
        fact,
        observed_unix_seconds: at,
    }
}

/// Push and open through the adapter's outbox, returning the Work, the
/// change the host issued, and its opened head.
fn push_and_open(
    adapter: &mut Adapter,
    store: &SqliteStore,
    config: &WorkloopConfig,
    key: &str,
) -> (WorkId, ChangeRequestRef, CommitRevision) {
    let (work_id, _eid) = submit(store, key);
    let branch = format!("work/{key}");
    insert_intent(
        store,
        &work_id,
        HostAction::PushRef {
            branch: branch.clone(),
            produced: rev("head-1"),
            expected_prior: None,
        },
    );
    let open_id = insert_intent(
        store,
        &work_id,
        HostAction::OpenChangeRequest {
            source_branch: branch,
            target_branch: "main".into(),
            title: "t".into(),
            body: "b".into(),
        },
    );
    adapter.apply_outbox(store, config, NOW).unwrap();
    assert_eq!(intent_status(store, &open_id), HostActionStatus::Applied);
    match &intent_status_effects(store, &open_id)[..] {
        [NormalizedEffectFact::ChangeOpened { change, head, .. }] => {
            (work_id, change.clone(), head.clone())
        }
        other => panic!("open receipt missing ChangeOpened: {other:?}"),
    }
}

/// The ambient credential's verified login binds the write: a token
/// acting as another identity never authors the bound actor's intent —
/// the receipt records the real login and the ingest settles
/// `unknown{actor_mismatch}`, leaving the intent outstanding.
#[test]
fn a_foreign_ambient_credential_blocks_the_guarded_write() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _eid) = submit(&store, "viewer-mismatch");
    let mut gh = InMemoryGitHub::new();
    gh.set_viewer("other-login");
    let mut adapter = Adapter::new(gh);
    let action_id = insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "work/w".into(),
            produced: rev("head-1"),
            expected_prior: None,
        },
    );
    adapter.apply_outbox(&store, &config(), NOW).unwrap();
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Unknown {
            reason: "actor_mismatch".into()
        },
        "a foreign credential never records an applied write"
    );
    let intent = store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .find(|i| i.action_id == action_id)
                .map(|i| i.authenticated_actor))
        })
        .unwrap()
        .unwrap();
    assert_eq!(
        intent,
        Some(HostActorRef {
            host: host(),
            actor: HostActorId::trusted("other-login"),
        }),
        "the receipt attests the verified login, not the claim"
    );
}

/// A credential whose identity cannot be attested never authors a
/// write either — an indeterminate actor is fail-closed, reported
/// `credential_blocked` and retried on the next pass once `gh api
/// user` answers again.
#[test]
fn an_unverifiable_ambient_credential_blocks_the_guarded_write() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut config = config();
    config.host.actors[0].credential_ref = CredentialRef::trusted("default");
    let d = handle_command(
        &store,
        &config,
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "op".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "viewer-unverifiable".into(),
            body: CommandBody::Submit {
                intent: "do the thing".into(),
                sources: vec![],
                constraints: vec![],
                verification_argv: vec![],
                verification_writable_paths: vec![],
            },
        },
        NOW,
    )
    .unwrap();
    let CommandDecision::Accepted { work_id, .. } = d else {
        panic!("submit: {d:?}")
    };
    let work_id = work_id.unwrap();
    let mut gh = InMemoryGitHub::new();
    gh.lose_response("viewer");
    let mut adapter = Adapter::new(gh)
        .with_credentials(Box::new(workloop_github::fixture::CredentialBook::new()));
    let action_id = insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "work/w".into(),
            produced: rev("head-1"),
            expected_prior: None,
        },
    );
    let report = adapter
        .apply_outbox_bounded(&store, &config, &mut || NOW, None, None, 10)
        .unwrap();
    assert!(
        report
            .credential_blocked
            .iter()
            .any(|b| b.action_id == action_id && b.code == "credential.unresolvable"),
        "{report:?}"
    );
    assert!(
        adapter.client().writes().is_empty(),
        "an unattested credential never writes"
    );
    assert!(
        matches!(intent_status(&store, &action_id), HostActionStatus::Pending),
        "a blocked intent stays pending for the next pass"
    );
}

fn intent_status_effects(store: &SqliteStore, action_id: &str) -> Vec<NormalizedEffectFact> {
    store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .find(|i| i.action_id == action_id)
                .map(|i| i.effects))
        })
        .unwrap()
        .unwrap()
}

/// The shared setup for completion tests: an admitted Execution parked
/// in `Waiting/Ci` with applied push_ref and open_change_request
/// intents, so completion turns solely on current-target evidence.
fn waiting_with_applied_publish(store: &SqliteStore, key: &str) -> (WorkId, ExecutionId) {
    let (work_id, eid) = submit(store, key);
    store
        .transact(|tx| admit_queued(tx, &config(), &eid, NOW).map(|_| ()))
        .unwrap();
    store
        .transact(|tx| {
            let request = tx
                .pending_requests()?
                .into_iter()
                .find(|request| request.execution_id == eid)
                .expect("admitted coding request");
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId(format!("{}-coding", eid.0)),
                    request_id: request.request_id,
                    execution_id: eid.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![artifact("artifact.json")],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: None,
                    subject_execution_id: Some(eid.clone()),
                    fact: ObservationFact::Artifact {
                        invocation_id: InvocationId(format!("{}-coding", eid.0)),
                        required_artifact: "artifact.json".into(),
                        state: ArtifactFact::Present {
                            digest: "artifact-digest".into(),
                        },
                    },
                    observed_unix_seconds: NOW,
                },
            })?;
            // The produced revision's durable record (Stage C, M01):
            // the acknowledged handoff commits the produced commit —
            // artifact facts alone leave the newest produce in flight.
            tx.apply(&Effect::UpsertHandoff {
                handoff: ArtifactHandoff {
                    artifact_id: format!("{}-coding/artifact.json", eid.0),
                    invocation_id: InvocationId(format!("{}-coding", eid.0)),
                    request_id: format!("{}:inv:0", eid.0),
                    work_id: work_id.clone(),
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
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId(format!("{}-invariant-check", eid.0)),
                    request_id: format!("{}:inv:check", eid.0),
                    execution_id: eid.clone(),
                    role: InvocationRole::InvariantCheck,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            tx.apply(&Effect::InsertObservation {
                observation: obs(
                    &work_id,
                    &eid,
                    None,
                    NOW,
                    ObservationFact::ProcessState {
                        invocation_id: InvocationId(format!("{}-invariant-check", eid.0)),
                        process_identity: String::new(),
                        state: ProcessStateFact::Exited,
                        exit_code: Some(0),
                    },
                ),
            })?;
            let mut execution = tx.execution(&eid)?.unwrap();
            execution.state = ExecutionState::Waiting;
            execution.waiting_reason = Some(WaitingReason::Ci);
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: ExecutionState::Ready,
            })?;
            for (action_id, action) in [
                (
                    "act-pub-push",
                    HostAction::PushRef {
                        branch: format!("work/{}", work_id.0),
                        produced: rev("artifact-digest"),
                        expected_prior: None,
                    },
                ),
                (
                    "act-pub-open",
                    HostAction::OpenChangeRequest {
                        source_branch: format!("work/{}", work_id.0),
                        target_branch: "main".into(),
                        title: "t".into(),
                        body: "b".into(),
                    },
                ),
            ] {
                let created_seq = tx.alloc_seq()?;
                tx.apply(&Effect::InsertHostActionIntent {
                    intent: HostActionIntent {
                        action_id: action_id.into(),
                        work_id: work_id.clone(),
                        host: host(),
                        repository: repo(),
                        role: ActorRole::Publication,
                        actor: publisher(),
                        action,
                        payload_digest: "test".into(),
                        status: HostActionStatus::Applied,
                        authenticated_actor: None,
                        effects: vec![],
                        created_seq,
                    },
                })?;
            }
            Ok(())
        })
        .unwrap();
    (work_id, eid)
}

/// The shared setup for #514's bounded re-drive tests: an admitted
/// Execution parked in `Waiting/HostWrite` whose `maybe_publish` gates
/// already pass — a Done producing Invocation with its artifact (no
/// handoff rows, so the digest token is the produced revision), the
/// invariant lane's own Done check on a proven exit 0, and the
/// capability grant the re-issue mint requires — so a failed stage-2
/// effect can take the transport-bounded retry path end to end.
fn waiting_for_publish(store: &SqliteStore, key: &str) -> (WorkId, ExecutionId) {
    let (work_id, eid) = submit(store, key);
    store
        .transact(|tx| admit_queued(tx, &config(), &eid, NOW).map(|_| ()))
        .unwrap();
    store
        .transact(|tx| {
            let request = tx
                .pending_requests()?
                .into_iter()
                .find(|request| request.execution_id == eid)
                .expect("admitted coding request");
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: request.request_id.clone(),
            })?;
            let coding = InvocationId(format!("{}-coding", eid.0));
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: coding.clone(),
                    request_id: request.request_id,
                    execution_id: eid.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![artifact("artifact.json")],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            let check = InvocationId(format!("{}-invariant-check", eid.0));
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: check.clone(),
                    request_id: format!("{}:inv:check", eid.0),
                    execution_id: eid.clone(),
                    role: InvocationRole::InvariantCheck,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            for fact in [
                ObservationFact::Artifact {
                    invocation_id: coding,
                    required_artifact: "artifact.json".into(),
                    state: ArtifactFact::Present {
                        digest: "artifact-digest".into(),
                    },
                },
                ObservationFact::ProcessState {
                    invocation_id: check,
                    process_identity: String::new(),
                    state: ProcessStateFact::Exited,
                    exit_code: Some(0),
                },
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
            ] {
                tx.apply(&Effect::InsertObservation {
                    observation: Observation {
                        delivery: None,
                        subject_work_id: Some(work_id.clone()),
                        subject_execution_id: Some(eid.clone()),
                        fact,
                        observed_unix_seconds: NOW,
                    },
                })?;
            }
            let mut execution = tx.execution(&eid)?.unwrap();
            execution.state = ExecutionState::Waiting;
            execution.waiting_reason = Some(WaitingReason::HostWrite);
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: ExecutionState::Ready,
            })
        })
        .unwrap();
    (work_id, eid)
}

/// One generic port test: the fixture and the real adapter answer the
/// same two calls — inbound `ingest`, outbound `apply_outbox` — with
/// the same receipts, so the contract tests exercise one port.
fn drives_the_port<P: IntegrationPort>(port: &mut P, key: &str) {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _eid) = submit(&store, key);
    // Inbound half: one Observation through the shared pipeline.
    let receipt = port
        .ingest(
            &store,
            &config(),
            Observation {
                delivery: None,
                subject_work_id: Some(work_id.clone()),
                subject_execution_id: None,
                fact: ObservationFact::BranchState {
                    repository: repo(),
                    branch: "port".into(),
                    state: BranchState::Absent,
                },
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    assert_eq!(receipt, IngestReceipt::Recorded);
    // Outbound half: a recorded intent drains into a result receipt.
    let action_id = insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "work/port".into(),
            produced: rev("head-port"),
            expected_prior: None,
        },
    );
    port.apply_outbox(&store, &config(), NOW).unwrap();
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Applied,
        "both adapters drain a recorded intent to an applied receipt"
    );
}

#[test]
fn the_fixture_and_the_real_adapter_run_the_same_integration_port() {
    drives_the_port(&mut FixtureGithub::new(), "port-fixture");
    drives_the_port(&mut Adapter::new(InMemoryGitHub::new()), "port-adapter");
}

#[test]
fn webhook_deliveries_deduplicate_on_source_event_id() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "wh-dedup");
    let delivery = WebhookDelivery {
        event_id: "delivery-guid-1".into(),
        emitted_at: NOW + 10,
        fact: WebhookFact::ChangeHead {
            change: change.clone(),
            head: rev("head-1"),
        },
    };
    let first = adapter
        .deliver_webhook(&store, &config, &delivery, NOW + 10)
        .unwrap();
    assert_eq!(first, IngestReceipt::Recorded);
    let recorded = observations(&store, &work_id).len();

    // The same delivery GUID redelivered: one recorded effect under
    // the same source-event identity, never a second one.
    let second = adapter
        .deliver_webhook(&store, &config, &delivery, NOW + 20)
        .unwrap();
    assert_eq!(second, IngestReceipt::Duplicate);
    assert_eq!(
        observations(&store, &work_id).len(),
        recorded,
        "a redelivered webhook records no new observation"
    );
}

/// A change bound by a *terminal* Work and then re-adopted by a live
/// one attributes inbound facts to the live owner — the surviving
/// dead binding must not shadow it (#382).
#[test]
fn webhook_facts_follow_the_live_re_adoption_binding() {
    let store = SqliteStore::in_memory(2).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (dead, dead_eid) = adopt(&store, "k-adopt-old", 'a');
    finish_execution(&store, &dead_eid);
    let (live, _live_eid) = adopt(&store, "k-adopt-new", 'c');
    // The adopted lane's pull exists on the host — the dead-lane
    // gate reads it open.
    adapter.client_mut().seed_pull(&repo(), "cr-1", &hex40('c'));

    let receipt = adapter
        .deliver_webhook(
            &store,
            &config,
            &WebhookDelivery {
                event_id: "delivery-readopt".into(),
                emitted_at: NOW + 10,
                fact: WebhookFact::ChangeHead {
                    change: change(),
                    head: rev("moved-head"),
                },
            },
            NOW + 10,
        )
        .unwrap();
    assert_eq!(receipt, IngestReceipt::Recorded);
    assert!(
        observations(&store, &live)
            .iter()
            .any(|o| matches!(&o.fact, ObservationFact::ChangeHead { .. })),
        "the webhook's head fact lands on the live re-adoption"
    );
    assert!(
        !observations(&store, &dead)
            .iter()
            .any(|o| matches!(&o.fact, ObservationFact::ChangeHead { .. })),
        "the terminal Work's binding never shadows the live owner"
    );
}

#[test]
fn redelivered_webhook_after_a_head_move_records_the_new_head() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "wh-move");
    let delivery = WebhookDelivery {
        event_id: "delivery-guid-move".into(),
        emitted_at: NOW + 10,
        fact: WebhookFact::Check {
            change: change.clone(),
            head: rev("head-1"),
            check_id: "ci".into(),
            producer: publisher(),
            conclusion: CheckConclusion::Success,
        },
    };
    let first = adapter
        .deliver_webhook(&store, &config, &delivery, NOW + 10)
        .unwrap();
    assert_eq!(first, IngestReceipt::Recorded);

    // The same delivery GUID arrives again after the host moved: the
    // event deduplicates, but its fresh read still records the head
    // the host reports now instead of reusing the old-read identity.
    adapter
        .client_mut()
        .set_pull_head(&repo(), change.change_request.as_str(), "moved-head");
    let second = adapter
        .deliver_webhook(&store, &config, &delivery, NOW + 20)
        .unwrap();
    assert_eq!(second, IngestReceipt::Duplicate);
    assert_eq!(
        current_head(&store, &work_id),
        Some(rev("moved-head")),
        "the redelivered webhook's fresh read records the new head"
    );
}

#[test]
fn delayed_webhook_for_an_old_head_fresh_reads_the_current_head() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, opened_head) = push_and_open(&mut adapter, &store, &config, "wh-late");
    // The remote moved on: the current head is sha-2 while this
    // installation has only ever recorded the opened head.
    adapter
        .client_mut()
        .set_pull_head(&repo(), change.change_request.as_str(), "sha-2");
    assert_eq!(current_head(&store, &work_id), Some(opened_head));

    // A delayed delivery for the old head arrives last — stamped
    // *after* the head was first recorded, so without the fresh read
    // its own head observation would outrank the current one.
    let receipt = adapter
        .deliver_webhook(
            &store,
            &config,
            &WebhookDelivery {
                event_id: "delivery-old-head".into(),
                emitted_at: NOW + 30,
                fact: WebhookFact::Check {
                    change: change.clone(),
                    head: rev("sha-1"),
                    check_id: "ci".into(),
                    producer: publisher(),
                    conclusion: CheckConclusion::Success,
                },
            },
            NOW + 60,
        )
        .unwrap();
    assert_eq!(receipt, IngestReceipt::Recorded);

    // The webhook remains evidence for its own revision…
    assert!(
        observations(&store, &work_id).iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Check { head, .. } if head.object == "sha-1"
        )),
        "the delayed check stays recorded against the head it examined"
    );
    // …while a fresh read of the current head is what the store
    // records as current: never a backward move.
    assert_eq!(
        current_head(&store, &work_id),
        Some(rev("sha-2")),
        "the delayed delivery never moves the recorded head backward"
    );
}

#[test]
fn check_and_review_facts_carry_the_examined_head_and_inherit_nothing() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, opened_head) = push_and_open(&mut adapter, &store, &config, "exact-head");
    assert_eq!(opened_head.object, "head-1");
    adapter.client_mut().seed_check(
        &repo(),
        "head-1",
        "ci",
        "run-1",
        CheckConclusion::Success,
        "ci-app",
    );
    adapter.client_mut().seed_review(
        &repo(),
        change.change_request.as_str(),
        "rev-1",
        "head-1",
        "reviewer",
    );

    // Phase A: the head the host reports is examined — both facts are
    // bound to that exact revision.
    adapter
        .refresh_change(&store, &config, &change, NOW + 10)
        .unwrap();
    let phase_a = observations(&store, &work_id);
    assert!(phase_a.iter().any(|o| matches!(
        &o.fact,
        ObservationFact::Check { head, check_id, .. }
            if head.object == "head-1" && check_id == "ci"
    )));
    assert!(phase_a.iter().any(|o| matches!(
        &o.fact,
        ObservationFact::Review { target, .. } if target.head.object == "head-1"
    )));

    // Phase B: a newer head arrives. The prior head's conclusions
    // stay in evidence; the new head inherits no check and no review.
    adapter
        .client_mut()
        .set_pull_head(&repo(), change.change_request.as_str(), "head-2");
    adapter
        .refresh_change(&store, &config, &change, NOW + 20)
        .unwrap();
    let phase_b = observations(&store, &work_id);
    assert!(
        !phase_b.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Check { head, .. } if head.object == "head-2"
        )),
        "a check for the superseded head never becomes a check for the new one"
    );
    assert!(
        !phase_b.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review { target, .. } if target.head.object == "head-2"
        )),
        "the prior review never marks the new head reviewed"
    );
    assert!(
        phase_b.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Check { head, .. } if head.object == "head-1"
        )),
        "the prior head's conclusion stays in evidence"
    );
    assert_eq!(current_head(&store, &work_id), Some(rev("head-2")));
}

/// Round-5 finding: a merged pull is dead history — the refresh mints
/// no head read for it. A head fact stamped post-merge would rank
/// newer than the recorded merge and defeat the arm's
/// terminal-subject retirement (`change_terminal`).
#[test]
fn a_merged_pulls_refresh_mints_no_live_head_read() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "merged-poll");
    adapter
        .refresh_change(&store, &config, &change, NOW + 10)
        .unwrap();
    let baseline = observations(&store, &work_id).len();

    // The remote merges, then the dead lane's head branch still moves
    // (a post-merge push). The next poll must mint no live evidence.
    adapter
        .client_mut()
        .set_pull_merged(&repo(), change.change_request.as_str());
    adapter
        .client_mut()
        .set_pull_head(&repo(), change.change_request.as_str(), "post-merge-head");
    adapter
        .refresh_change(&store, &config, &change, NOW + 20)
        .unwrap();

    let obs = observations(&store, &work_id);
    assert_eq!(
        obs.len(),
        baseline,
        "a merged pull's refresh mints no facts: {obs:?}"
    );
    assert!(
        !obs.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::ChangeHead { head, .. } if head.object == "post-merge-head"
        )),
        "no live head read for a dead lane"
    );
}

/// The symmetric delivery path: the fresh pull read that follows a
/// webhook keeps minting the current head for an open or
/// closed-unmerged lane (the reopen path) but never for a merged one.
#[test]
fn a_delivery_post_read_mints_no_head_for_a_merged_pull() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "merged-wh");
    adapter
        .client_mut()
        .set_pull_merged(&repo(), change.change_request.as_str());
    adapter
        .client_mut()
        .set_pull_head(&repo(), change.change_request.as_str(), "post-merge-head");

    let receipt = adapter
        .deliver_webhook(
            &store,
            &config,
            &WebhookDelivery {
                event_id: "delivery-post-merge".into(),
                emitted_at: NOW + 10,
                fact: WebhookFact::Check {
                    change: change.clone(),
                    head: rev("post-merge-head"),
                    check_id: "ci".into(),
                    producer: publisher(),
                    conclusion: CheckConclusion::Success,
                },
            },
            NOW + 10,
        )
        .unwrap();
    assert_eq!(receipt, IngestReceipt::Recorded);
    assert!(
        !observations(&store, &work_id).iter().any(|o| matches!(
            &o.fact,
            ObservationFact::ChangeHead { head, .. } if head.object == "post-merge-head"
        )),
        "the delivery's fresh read mints no head for a merged pull"
    );
}

/// Round-6 finding: the delivery's own `ChangeHead` fact is dead-lane
/// data for a merged pull — stamped at the event's emitted time it
/// can outrank the recorded merge and defeat `change_terminal`. The
/// delivery is refused, never recorded as live evidence.
#[test]
fn a_change_head_delivery_for_a_merged_pull_is_refused() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "merged-ev");
    adapter
        .client_mut()
        .set_pull_merged(&repo(), change.change_request.as_str());

    let receipt = adapter
        .deliver_webhook(
            &store,
            &config,
            &WebhookDelivery {
                event_id: "head-delivery-post-merge".into(),
                emitted_at: NOW + 10,
                fact: WebhookFact::ChangeHead {
                    change: change.clone(),
                    head: rev("post-merge-head"),
                },
            },
            NOW + 10,
        )
        .unwrap();
    assert!(
        matches!(receipt, IngestReceipt::Rejected(_)),
        "the delivered head is refused for a merged pull: {receipt:?}"
    );
    assert!(
        !observations(&store, &work_id).iter().any(|o| matches!(
            &o.fact,
            ObservationFact::ChangeHead { head, .. } if head.object == "post-merge-head"
        )),
        "no live head evidence for a merged lane"
    );
}

/// Round-6 finding: a closed-unmerged pull is dead history too — the
/// fresh read behind a delivery mints no live head for it, only the
/// close re-assertion the poll path records (#578), which keeps the
/// terminal record newest for `change_terminal`.
#[test]
fn a_delivery_post_read_records_the_close_for_a_closed_pull() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "closed-wh");
    adapter
        .client_mut()
        .set_pull_closed(&repo(), change.change_request.as_str());
    adapter
        .client_mut()
        .set_pull_head(&repo(), change.change_request.as_str(), "post-close-head");

    let receipt = adapter
        .deliver_webhook(
            &store,
            &config,
            &WebhookDelivery {
                event_id: "delivery-post-close".into(),
                emitted_at: NOW + 10,
                fact: WebhookFact::ChangeHead {
                    change: change.clone(),
                    head: rev("post-close-head"),
                },
            },
            NOW + 10,
        )
        .unwrap();
    assert_eq!(receipt, IngestReceipt::Recorded);
    let obs = observations(&store, &work_id);
    assert!(
        obs.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::ChangeClosed { change: c } if *c == change
        )),
        "the delivery's read re-asserts the close: {obs:?}"
    );
    // The fresh read mints no head read at all — the only recorded
    // `post-close-head` fact is the delivery's own, stamped at its
    // emitted time, never a `now`-stamped fresh read.
    assert!(
        !obs.iter().any(|o| matches!(
            &o.delivery,
            Some(d) if d.event_id.contains("delivery-post-close")
                && d.event_id.starts_with("read:")
        )),
        "no fresh head read minted for a closed lane: {obs:?}"
    );
}

/// Insert one raw observation for the Work at a chosen stamp — used to
/// reproduce out-of-order delayed deliveries (older stamp, later row).
fn insert_observation(store: &SqliteStore, work_id: &WorkId, at: i64, fact: ObservationFact) {
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertObservation {
                observation: Observation {
                    delivery: None,
                    subject_work_id: Some(work_id.clone()),
                    subject_execution_id: None,
                    fact,
                    observed_unix_seconds: at,
                },
            })
        })
        .unwrap();
}

fn close_stamps(store: &SqliteStore, work_id: &WorkId, change: &ChangeRequestRef) -> Vec<i64> {
    observations(store, work_id)
        .into_iter()
        .filter_map(|o| match &o.fact {
            ObservationFact::ChangeClosed { change: c } if c == change => {
                Some(o.observed_unix_seconds)
            }
            _ => None,
        })
        .collect()
}

/// Round-11 finding: `change_currently_closed` ranks lifecycle
/// evidence by `(observed_unix_seconds, index)` with max-accumulation,
/// never last-inserted assignment. Here the true newest live head
/// (+40) is recorded before a close (+30), then a delayed stale head
/// (+10) lands last at the highest index. Under last-inserted the
/// stale head makes the reopened change look closed and the next
/// `ChangeClosed` read is silently deduplicated away.
#[test]
fn a_delayed_stale_head_never_masks_the_next_close_read() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "stale-head-close");

    insert_observation(
        &store,
        &work_id,
        NOW + 40,
        ObservationFact::ChangeHead {
            change: change.clone(),
            head: rev("head-live-2"),
        },
    );
    insert_observation(
        &store,
        &work_id,
        NOW + 30,
        ObservationFact::ChangeClosed {
            change: change.clone(),
        },
    );
    insert_observation(
        &store,
        &work_id,
        NOW + 10,
        ObservationFact::ChangeHead {
            change: change.clone(),
            head: rev("head-stale"),
        },
    );

    adapter
        .client_mut()
        .set_pull_closed(&repo(), change.change_request.as_str());
    adapter
        .refresh_change(&store, &config, &change, NOW + 50)
        .unwrap();

    assert_eq!(
        close_stamps(&store, &work_id, &change),
        vec![NOW + 30, NOW + 50],
        "the fresh close read is new evidence — a stale head never masks it"
    );
}

/// The symmetric direction: a delayed duplicate close (+10) lands last
/// after the true newest close (+40) and a live-head read in between
/// (+30). Under last-inserted the change looks live and the steady
/// closed pull re-records a duplicate close on every refresh; under
/// the max rule the newest evidence is terminal and the refresh
/// deduplicates.
#[test]
fn a_delayed_stale_close_never_makes_a_closed_change_look_reopened() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "stale-close");

    insert_observation(
        &store,
        &work_id,
        NOW + 40,
        ObservationFact::ChangeClosed {
            change: change.clone(),
        },
    );
    insert_observation(
        &store,
        &work_id,
        NOW + 10,
        ObservationFact::ChangeClosed {
            change: change.clone(),
        },
    );
    insert_observation(
        &store,
        &work_id,
        NOW + 30,
        ObservationFact::ChangeHead {
            change: change.clone(),
            head: rev("head-between"),
        },
    );

    adapter
        .client_mut()
        .set_pull_closed(&repo(), change.change_request.as_str());
    adapter
        .refresh_change(&store, &config, &change, NOW + 50)
        .unwrap();

    assert_eq!(
        close_stamps(&store, &work_id, &change),
        vec![NOW + 40, NOW + 10],
        "the newest evidence is terminal — the steady close deduplicates"
    );
}

#[test]
fn head_mismatch_aborts_both_head_bound_writes_and_never_reissues() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, opened_head) = push_and_open(&mut adapter, &store, &config, "guard");
    // The remote head moved since the intents were recorded.
    adapter
        .client_mut()
        .set_pull_head(&repo(), change.change_request.as_str(), "moved-head");
    let writes_before = adapter.client().writes().len();
    let applied_before = adapter.applied().len();

    let update_id = insert_intent(
        &store,
        &work_id,
        HostAction::UpdateChangeRequest {
            change: change.clone(),
            expected_head: opened_head.clone(),
            title: Some("edited".into()),
            body: Some("edited body".into()),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &update_id),
        HostActionStatus::Failed {
            reason: "expected head moved".into()
        }
    );

    let comment_id = insert_intent(
        &store,
        &work_id,
        HostAction::PostComment {
            change: change.clone(),
            expected_head: opened_head.clone(),
            marker: "workloop".into(),
            body: "hello".into(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &comment_id),
        HostActionStatus::Failed {
            reason: "expected head moved".into()
        }
    );

    // No write landed at the stale target, and both aborts surfaced a
    // fresh `pr_head` Observation of what the host actually holds.
    assert_eq!(adapter.client().writes().len(), writes_before);
    assert_eq!(adapter.applied().len(), applied_before);
    assert!(
        observations(&store, &work_id).iter().any(|o| matches!(
            &o.fact,
            ObservationFact::ChangeHead { change: c, head }
                if c == &change && head.object == "moved-head"
        )),
        "the abort records a fresh head observation"
    );

    // v0.1 never re-issues automatically: later drains leave both
    // terminal receipts alone and reach for no write.
    adapter.apply_outbox(&store, &config, NOW + 10).unwrap();
    adapter
        .reconcile_outstanding(&store, &config, NOW + 10)
        .unwrap();
    assert_eq!(adapter.client().writes().len(), writes_before);
    assert_eq!(
        intent_status(&store, &update_id),
        HostActionStatus::Failed {
            reason: "expected head moved".into()
        }
    );
    assert_eq!(
        intent_status(&store, &comment_id),
        HostActionStatus::Failed {
            reason: "expected head moved".into()
        }
    );
}

#[test]
fn unknown_result_stays_outstanding_until_reconciled_by_action_id() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, _eid) = submit(&store, "unknown-open");
    insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "work/unknown".into(),
            produced: rev("head-u"),
            expected_prior: None,
        },
    );
    let open_id = insert_intent(
        &store,
        &work_id,
        HostAction::OpenChangeRequest {
            source_branch: "work/unknown".into(),
            target_branch: "main".into(),
            title: "t".into(),
            body: "b".into(),
        },
    );
    // The create's response is lost after the request landed.
    adapter.client_mut().lose_response("open_pull");
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &open_id),
        HostActionStatus::Unknown {
            reason: "response lost".into()
        }
    );
    assert_eq!(
        store
            .transact(|tx| outstanding_actions(tx, &work_id))
            .unwrap(),
        vec![open_id.clone()],
        "the unresolved effect is outstanding"
    );

    // A further drain never replays an `unknown` intent.
    let writes_before = adapter.client().writes().len();
    adapter.apply_outbox(&store, &config, NOW + 5).unwrap();
    assert_eq!(adapter.client().writes().len(), writes_before);
    assert!(matches!(
        intent_status(&store, &open_id),
        HostActionStatus::Unknown { .. }
    ));

    // Reconciliation by action ID resolves it against the host's
    // current state — the same identity, a fresh terminal result.
    let resolved = adapter
        .reconcile_outstanding(&store, &config, NOW + 10)
        .unwrap();
    assert_eq!(resolved, vec![open_id.clone()]);
    assert_eq!(intent_status(&store, &open_id), HostActionStatus::Applied);
    assert!(
        store
            .transact(|tx| outstanding_actions(tx, &work_id))
            .unwrap()
            .is_empty()
    );
}

/// The lease is the whole write policy (#570): the transport double
/// records no `produced → prior` edge for a guarded write, so a re-based
/// republish reconciles the displaced head as not-applied — the
/// adapter's ancestry read sees only declared parentage.
#[test]
fn a_rebased_republish_reconciles_the_displaced_push_not_applied() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, _eid) = submit(&store, "rebased-republish");

    // The original push landed head-old; its receipt was lost.
    let push_id = insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "work/w".into(),
            produced: rev("head-old"),
            expected_prior: None,
        },
    );
    adapter.client_mut().lose_response("write_ref");
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert!(matches!(
        intent_status(&store, &push_id),
        HostActionStatus::Unknown { .. }
    ));

    // The re-based republish moves the ref under the lease: head-new
    // is not a descendant of head-old — no ancestry was declared.
    insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "work/w".into(),
            produced: rev("head-new"),
            expected_prior: Some(rev("head-old")),
        },
    );
    adapter.apply_outbox(&store, &config, NOW + 5).unwrap();
    assert_eq!(
        adapter.client().branch_head(&repo(), "work/w").as_deref(),
        Some("head-new"),
        "the lease carried the re-based head"
    );

    // The displaced push does not reconcile: head-new does not
    // contain head-old — the write invented no ancestry for it.
    let resolved = adapter
        .reconcile_outstanding(&store, &config, NOW + 10)
        .unwrap();
    assert_eq!(resolved, vec![push_id.clone()]);
    assert_eq!(
        intent_status(&store, &push_id),
        HostActionStatus::Failed {
            reason: "reconciled: the branch does not contain the produced revision".into()
        }
    );
    // The reconcile's fresh read lands before the settle receipt.
    let observations = observations(&store, &work_id);
    let facts: Vec<&ObservationFact> = observations.iter().map(|o| &o.fact).collect();
    let position = facts.iter().rposition(|f| {
        matches!(
            f,
            ObservationFact::BranchState {
                branch,
                state: BranchState::At { revision },
                ..
            } if branch == "work/w" && revision.object == "head-new"
        )
    });
    let settle = facts.iter().rposition(|f| {
        matches!(
            f,
            ObservationFact::HostActionResult {
                action_id,
                status: HostActionStatus::Failed { .. },
                ..
            } if action_id == &push_id
        )
    });
    match (position, settle) {
        (Some(p), Some(s)) => assert!(
            p < s,
            "the fresh read precedes the settle receipt: {facts:?}"
        ),
        other => panic!("missing position or settle receipt: {other:?}"),
    }
}

/// #455: every refused push records the remote's fresh position before
/// the refusal receipt — a receipt-driven re-issue derives its
/// `expected_prior` guard from observed truth, never the position the
/// refused intent bound.
#[test]
fn a_refused_push_records_the_fresh_position_before_the_receipt() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, _eid) = submit(&store, "refused-push-fresh-read");

    // The remote holds a leftover head the intent's guard did not see.
    adapter
        .client_mut()
        .seed_branch(&repo(), "work/w", "head-leftover");
    let push_id = insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "work/w".into(),
            produced: rev("head-new"),
            expected_prior: None,
        },
    );
    adapter.client_mut().refuse_next(
        "write_ref",
        "git push: ! [remote rejected] work/w (protected branch hook declined)",
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert!(matches!(
        intent_status(&store, &push_id),
        HostActionStatus::Failed { .. }
    ));

    // The fresh read lands before the receipt in observation order.
    let observations = observations(&store, &work_id);
    let facts: Vec<&ObservationFact> = observations.iter().map(|o| &o.fact).collect();
    let position = facts.iter().rposition(|f| {
        matches!(
            f,
            ObservationFact::BranchState {
                branch,
                state: BranchState::At { revision },
                ..
            } if branch == "work/w" && revision.object == "head-leftover"
        )
    });
    let receipt = facts.iter().rposition(|f| {
        matches!(
            f,
            ObservationFact::HostActionResult {
                action_id,
                status: HostActionStatus::Failed { .. },
                ..
            } if action_id == &push_id
        )
    });
    match (position, receipt) {
        (Some(p), Some(r)) => assert!(
            p < r,
            "the fresh read precedes the refusal receipt: {facts:?}"
        ),
        other => panic!("missing position or receipt observation: {other:?}"),
    }
}

/// #455 (shadow review on #717): `Failed{stale_head}` claims the
/// curable verdict only when the fresh position it would rebind to was
/// recorded. When the post-refusal read is unobservable, minting the
/// bare receipt lets the receipt-driven re-issue bind the stale guard
/// it just failed — the identical refusal repeats for free, forever.
/// The adapter reports the read's own verdict instead: an `unknown`
/// read keeps the intent outstanding for reconcile (bounded re-reads,
/// no charge, no doomed re-issue).
#[test]
fn a_stale_head_with_an_unobservable_fresh_position_reports_the_reads_verdict() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, _eid) = submit(&store, "stale-head-unobservable-fresh");

    // The remote moved past the bound guard — the write refuses
    // `stale_head` — and the post-refusal fresh-position read dies:
    // `fail_after` stages the loss behind the reconcile-before-write
    // read the attempt performs first.
    adapter
        .client_mut()
        .seed_branch(&repo(), "work/w", "head-other");
    let push_id = insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "work/w".into(),
            produced: rev("head-new"),
            expected_prior: Some(rev("head-old")),
        },
    );
    adapter.client_mut().fail_after(
        "read_branch",
        1,
        ApiError::Unknown {
            reason: "response lost".into(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();

    match intent_status(&store, &push_id) {
        HostActionStatus::Unknown { .. } => {}
        other => panic!(
            "a stale_head without its fresh record must not mint the curable receipt: {other:?}"
        ),
    }
    assert!(
        observations(&store, &work_id)
            .iter()
            .all(|o| !matches!(o.fact, ObservationFact::BranchState { .. })),
        "an unobservable remote records no fresh position"
    );
}

/// Same failure with a definite read refusal: the receipt keeps the
/// read's deterministic reason — never the curable `stale_head` token
/// a free re-issue would loop on.
#[test]
fn a_stale_head_with_a_refused_fresh_read_reports_the_reads_refusal() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, _eid) = submit(&store, "stale-head-refused-fresh");

    adapter
        .client_mut()
        .seed_branch(&repo(), "work/w", "head-other");
    let push_id = insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "work/w".into(),
            produced: rev("head-new"),
            expected_prior: Some(rev("head-old")),
        },
    );
    adapter.client_mut().fail_after(
        "read_branch",
        1,
        ApiError::Refused {
            reason: "gh api repos/local-repo/branches/work/w: HTTP 403".into(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();

    match intent_status(&store, &push_id) {
        HostActionStatus::Failed { ref reason } => {
            assert_ne!(
                reason, "stale_head",
                "the curable token requires its fresh record: {reason}"
            );
            assert!(
                reason.starts_with("gh api "),
                "the read's own deterministic reason is reported: {reason}"
            );
        }
        other => {
            panic!("a refused fresh-position read is a definite no-effect failure: {other:?}")
        }
    }
    assert!(
        observations(&store, &work_id)
            .iter()
            .all(|o| !matches!(o.fact, ObservationFact::BranchState { .. })),
        "an unobservable remote records no fresh position"
    );
}

/// #455: an `unknown` push that reconciles to absent records the
/// `Absent` position before the settle receipt — the receipt-driven
/// re-issue binds `Absent` as its `expected_prior`, matching remote
/// truth.
#[test]
fn an_absent_reconcile_settle_records_the_position_before_the_receipt() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, _eid) = submit(&store, "absent-reconcile-position");

    // The write never landed — the response died before the effect —
    // and the remote never held the branch.
    let push_id = insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "work/w".into(),
            produced: rev("head-new"),
            expected_prior: None,
        },
    );
    adapter.client_mut().fail_next("write_ref");
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert!(matches!(
        intent_status(&store, &push_id),
        HostActionStatus::Unknown { .. }
    ));

    let resolved = adapter
        .reconcile_outstanding(&store, &config, NOW + 10)
        .unwrap();
    assert_eq!(resolved, vec![push_id.clone()]);
    assert_eq!(
        intent_status(&store, &push_id),
        HostActionStatus::Failed {
            reason: "reconciled: the branch is absent".into()
        }
    );
    let observations = observations(&store, &work_id);
    let facts: Vec<&ObservationFact> = observations.iter().map(|o| &o.fact).collect();
    let position = facts.iter().rposition(|f| {
        matches!(
            f,
            ObservationFact::BranchState {
                branch,
                state: BranchState::Absent,
                ..
            } if branch == "work/w"
        )
    });
    let settle = facts.iter().rposition(|f| {
        matches!(
            f,
            ObservationFact::HostActionResult {
                action_id,
                status: HostActionStatus::Failed { .. },
                ..
            } if action_id == &push_id
        )
    });
    match (position, settle) {
        (Some(p), Some(s)) => assert!(
            p < s,
            "the absent read precedes the settle receipt: {facts:?}"
        ),
        other => panic!("missing position or settle receipt: {other:?}"),
    }
}

/// #514: an `unknown` open reconciles on the intent's own payload, not
/// the recorded revision — a create that landed and then watched the
/// pull's head follow the source branch past the recorded push is
/// adopted with its current head, never left outstanding forever.
#[test]
fn unknown_open_reconciles_a_landed_create_whose_head_moved() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, _eid) = waiting_for_publish(&store, "redrive-adopt");
    let branch = format!("work/{}", work_id.0);
    insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: branch.clone(),
            produced: rev("artifact-digest"),
            expected_prior: None,
        },
    );
    let open_id = insert_intent(
        &store,
        &work_id,
        HostAction::OpenChangeRequest {
            source_branch: branch.clone(),
            target_branch: "main".into(),
            title: "t".into(),
            body: "b".into(),
        },
    );
    // The push lands; the create's response dies after it landed.
    adapter.client_mut().lose_response("open_pull");
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert!(matches!(
        intent_status(&store, &open_id),
        HostActionStatus::Unknown { .. }
    ));
    // The pull's head followed the source branch past the recorded
    // push: a revision-bound read never finds this effect again.
    adapter
        .client_mut()
        .set_pull_head(&repo(), "pr-1", "moved-head");

    let report = adapter
        .reconcile_outbox_bounded(&store, &config, &mut || NOW + 10, None, None, 10)
        .unwrap();
    assert_eq!(report.applied, 1, "{report:?}");
    assert_eq!(intent_status(&store, &open_id), HostActionStatus::Applied);
    // The adopted effect carries the pull's CURRENT head — the observed
    // position, never the recorded one.
    match &intent_status_effects(&store, &open_id)[..] {
        [NormalizedEffectFact::ChangeOpened { head, change, .. }] => {
            assert_eq!(head.object, "moved-head");
            assert_eq!(change.change_request.as_str(), "pr-1");
        }
        other => panic!("reconciled receipt missing ChangeOpened: {other:?}"),
    }
}

/// #514: an `unknown` open with genuinely no landed create settles
/// `failed` and takes the existing transport-bounded retry path — the
/// due recovery intent re-mints the stage-2 write through
/// `maybe_publish`, and the next drain lands it. The bound is the
/// Work's transport account, not the reconcile pass.
#[test]
fn unknown_open_with_no_landed_create_retries_through_the_transport_bound() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, _eid) = waiting_for_publish(&store, "redrive-retry");
    let branch = format!("work/{}", work_id.0);
    insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: branch.clone(),
            produced: rev("artifact-digest"),
            expected_prior: None,
        },
    );
    let open_id = insert_intent(
        &store,
        &work_id,
        HostAction::OpenChangeRequest {
            source_branch: branch.clone(),
            target_branch: "main".into(),
            title: "t".into(),
            body: "b".into(),
        },
    );
    // The request died before its effect: `unknown`, nothing landed.
    adapter.client_mut().fail_next("open_pull");
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert!(matches!(
        intent_status(&store, &open_id),
        HostActionStatus::Unknown { .. }
    ));
    assert!(adapter.client().pull(&repo(), "pr-1").is_none());

    // The unfiltered reconcile read finds no payload match anywhere on
    // the branch — a definite no-effect verdict, settled `failed`.
    adapter
        .reconcile_outbox_bounded(&store, &config, &mut || NOW + 5, None, None, 10)
        .unwrap();
    assert_eq!(
        intent_status(&store, &open_id),
        HostActionStatus::Failed {
            reason: "reconciled: no matching change request".into()
        }
    );
    // The failed receipt charged the transport account and persisted
    // its bounded retry in the same deciding transaction.
    let pending_retry = store
        .transact(|tx| tx.recovery_intents())
        .unwrap()
        .into_iter()
        .filter(|i| i.kind == "retry" && i.state == RecoveryIntentState::Pending)
        .count();
    assert_eq!(pending_retry, 1, "the bounded retry is scheduled");

    // The due retry consumes and `maybe_publish` re-mints the stage-2
    // write — the same path a first-pass publish takes.
    let scan = workloop_core::work::consume_due_recovery_intents(
        &store,
        &config,
        &mut || NOW + 20,
        None,
        None,
        10,
    )
    .unwrap();
    assert_eq!(scan.consumed, 1, "{scan:?}");
    let reissued = store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .find(|i| {
                    matches!(i.action, HostAction::OpenChangeRequest { .. })
                        && i.action_id != open_id
                        && i.status == HostActionStatus::Pending
                })
                .map(|i| i.action_id))
        })
        .unwrap()
        .expect("the retry re-minted the open intent");

    // The re-issued intent drains normally and lands.
    adapter.apply_outbox(&store, &config, NOW + 20).unwrap();
    assert_eq!(intent_status(&store, &reissued), HostActionStatus::Applied);
}

/// A landed create whose pull was then closed is a stale record for
/// the re-issue too: the `unknown` intent reconciles `failed` (the
/// open-only read never adopts it), the bounded retry re-mints the
/// write, and the pending intent's pre-write read must not adopt the
/// same closed pull at the recorded revision — only a fresh
/// `open_pull` settles the stage with a live change.
#[test]
fn unknown_open_whose_landed_pull_closed_reissues_a_real_create() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, _eid) = waiting_for_publish(&store, "redrive-closed");
    let branch = format!("work/{}", work_id.0);
    insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: branch.clone(),
            produced: rev("artifact-digest"),
            expected_prior: None,
        },
    );
    let open_id = insert_intent(
        &store,
        &work_id,
        HostAction::OpenChangeRequest {
            source_branch: branch.clone(),
            target_branch: "main".into(),
            title: "t".into(),
            body: "b".into(),
        },
    );
    // The create's response died after pr-1 landed; the remote then
    // closed it unmerged — a stale record, never a live change.
    adapter.client_mut().lose_response("open_pull");
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert!(matches!(
        intent_status(&store, &open_id),
        HostActionStatus::Unknown { .. }
    ));
    adapter.client_mut().set_pull_closed(&repo(), "pr-1");

    // The unfiltered reconcile read never adopts a closed pull — a
    // definite no-effect verdict, settled `failed`, retry armed.
    adapter
        .reconcile_outbox_bounded(&store, &config, &mut || NOW + 5, None, None, 10)
        .unwrap();
    assert_eq!(
        intent_status(&store, &open_id),
        HostActionStatus::Failed {
            reason: "reconciled: no matching change request".into()
        }
    );

    // The due retry re-mints the open intent; its pre-write read sees
    // the closed pr-1 at the recorded revision — still a stale
    // record, so the guarded create runs and lands pr-2.
    let scan = workloop_core::work::consume_due_recovery_intents(
        &store,
        &config,
        &mut || NOW + 20,
        None,
        None,
        10,
    )
    .unwrap();
    assert_eq!(scan.consumed, 1, "{scan:?}");
    let reissued = store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .find(|i| {
                    matches!(i.action, HostAction::OpenChangeRequest { .. })
                        && i.action_id != open_id
                        && i.status == HostActionStatus::Pending
                })
                .map(|i| i.action_id))
        })
        .unwrap()
        .expect("the retry re-minted the open intent");

    adapter.apply_outbox(&store, &config, NOW + 20).unwrap();
    assert_eq!(intent_status(&store, &reissued), HostActionStatus::Applied);
    // The receipt names the fresh pull — the closed pr-1 was never
    // adopted, and the re-create really ran.
    match &intent_status_effects(&store, &reissued)[..] {
        [NormalizedEffectFact::ChangeOpened { change, .. }] => {
            assert_eq!(change.change_request.as_str(), "pr-2");
        }
        other => panic!("re-issued receipt missing ChangeOpened: {other:?}"),
    }
    assert_eq!(
        adapter.client().pull(&repo(), "pr-2").map(|p| p.state),
        Some(PullState::Open),
        "the re-create landed a live pull"
    );
    assert_eq!(
        adapter.client().pull(&repo(), "pr-1").map(|p| p.state),
        Some(PullState::Closed),
        "the stale record was left untouched"
    );
}

/// #514's unfiltered reconcile read applies to `open_change_request`
/// only: an `unknown` `update_change_request` still binds its recorded
/// head — a moved head stays indeterminate, never adopted on payload
/// alone and never written past the guard.
#[test]
fn unknown_update_keeps_its_recorded_head_guard() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, _eid) = waiting_for_publish(&store, "redrive-guard");
    let branch = format!("work/{}", work_id.0);
    adapter.client_mut().seed_branch(&repo(), &branch, "head-1");
    let pull = adapter
        .client_mut()
        .open_pull(&repo(), &branch, "main", "t", "b")
        .unwrap();
    let change = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted(pull.id.clone()),
        display_number: Some(pull.display_number),
    };
    let update_id = insert_intent(
        &store,
        &work_id,
        HostAction::UpdateChangeRequest {
            change,
            expected_head: rev("head-1"),
            title: Some("edited".into()),
            body: None,
        },
    );
    adapter
        .ingest(
            &store,
            &config,
            Observation {
                delivery: None,
                subject_work_id: Some(work_id.clone()),
                subject_execution_id: None,
                fact: ObservationFact::HostActionResult {
                    action_id: update_id.clone(),
                    authenticated_actor: Some(publisher()),
                    status: HostActionStatus::Unknown {
                        reason: "response lost".into(),
                    },
                    effects: vec![],
                },
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    // The head moved since the intent was recorded — the guard's
    // contract is unchanged (#514 touched only the open lane).
    adapter
        .client_mut()
        .set_pull_head(&repo(), pull.id.as_str(), "moved-head");
    let resolved = adapter
        .reconcile_outstanding(&store, &config, NOW + 10)
        .unwrap();
    assert!(
        !resolved.contains(&update_id),
        "a moved head never confirms the guarded write"
    );
    assert!(
        matches!(
            intent_status(&store, &update_id),
            HostActionStatus::Unknown { .. }
        ),
        "the update stays outstanding, never failed and never adopted"
    );
    assert!(
        !adapter
            .client()
            .writes()
            .iter()
            .any(|w| w.starts_with("update_change")),
        "no write landed past the guard"
    );
}

/// The credential gate before any write compares the transport's
/// proven identity with the intent's bound actor: a credential acting
/// as another account never executes the effect — the branch stays
/// unpushed and `actor_mismatch` is recorded, never an `applied`
/// receipt under the wrong name. When the transport cannot prove an
/// identity the write still runs and the receipt is unauthenticated —
/// never a fabricated `intent.actor`.
#[test]
fn a_write_receipt_carries_the_proven_actor_not_the_configured_one() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, _eid) = submit(&store, "foreign-actor");
    let push_id = insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "work/foreign".into(),
            produced: rev("head-1"),
            expected_prior: None,
        },
    );

    // The ambient credential acts as an account that is not the bound
    // publisher: the write never executes, and the receipt
    // authenticates the foreign login — `actor_mismatch` records a
    // prevented effect, not a landed one.
    adapter.client_mut().set_viewer("foreign-account");
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert!(
        adapter.client().writes().is_empty(),
        "no write executed under the foreign credential: {:?}",
        adapter.client().writes()
    );
    assert_eq!(
        intent_status(&store, &push_id),
        HostActionStatus::Unknown {
            reason: "actor_mismatch".into()
        }
    );
    let authenticated = store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .find(|i| i.action_id == push_id)
                .map(|i| i.authenticated_actor))
        })
        .unwrap()
        .unwrap();
    assert_eq!(
        authenticated,
        Some(HostActorRef {
            host: host(),
            actor: HostActorId::new("foreign-account".to_string()).unwrap(),
        }),
        "the receipt records who the credential actually acted as"
    );

    // A transport that cannot prove an identity records an
    // unauthenticated receipt — never the configured actor by
    // fabrication.
    adapter.client_mut().clear_viewer();
    let (work_id2, _eid2) = submit(&store, "unproven-actor");
    let push_id2 = insert_intent(
        &store,
        &work_id2,
        HostAction::PushRef {
            branch: "work/unproven".into(),
            produced: rev("head-2"),
            expected_prior: None,
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(intent_status(&store, &push_id2), HostActionStatus::Applied);
    let authenticated = store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .find(|i| i.action_id == push_id2)
                .map(|i| i.authenticated_actor))
        })
        .unwrap()
        .unwrap();
    assert_eq!(authenticated, None, "an unproven identity is `None`");
}

#[test]
fn terminal_cancellation_defers_until_the_unknown_effect_reconciles() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, eid) = submit(&store, "cancel-unknown");
    store
        .transact(|tx| admit_queued(tx, &config, &eid, NOW).map(|_| ()))
        .unwrap();
    // The real publish chain pushes the publication branch before the
    // open, so reconciliation has the recorded source revision this
    // Work pushed.
    let push_id = insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "work/cancel".into(),
            produced: rev("head-1"),
            expected_prior: None,
        },
    );
    let open_id = insert_intent(
        &store,
        &work_id,
        HostAction::OpenChangeRequest {
            source_branch: "work/cancel".into(),
            target_branch: "main".into(),
            title: "t".into(),
            body: "b".into(),
        },
    );
    store
        .transact(|tx| {
            let request = tx
                .pending_requests()?
                .into_iter()
                .find(|request| request.execution_id == eid)
                .expect("admitted coding request");
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: request.request_id.clone(),
            })?;
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("inv-cancel".into()),
                    request_id: request.request_id,
                    execution_id: eid.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![artifact("artifact.json")],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            let mut execution = tx.execution(&eid)?.unwrap();
            execution.state = ExecutionState::Waiting;
            execution.waiting_reason = Some(WaitingReason::HostWrite);
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: ExecutionState::Ready,
            })
        })
        .unwrap();
    // The push creates the publication branch through the outbox; the
    // open's response is lost after it lands: the effect is
    // outstanding.
    adapter.client_mut().lose_response("open_pull");
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &push_id),
        HostActionStatus::Applied,
        "the push lands before the open in the publish chain"
    );
    assert!(matches!(
        intent_status(&store, &open_id),
        HostActionStatus::Unknown { .. }
    ));

    // Cancel while the effect is unresolved.
    let version = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .unwrap()
        .version;
    let d = handle_command(
        &store,
        &config,
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "op".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "cancel-unknown-1".into(),
            body: CommandBody::Cancel {
                work_id: work_id.clone(),
                expected_work_version: version,
                execution_id: None,
            },
        },
        NOW,
    )
    .unwrap();
    assert!(
        matches!(d, CommandDecision::Accepted { .. }),
        "cancel: {d:?}"
    );
    // Writer stop is proven; the exit fact reaches settle, which must
    // defer — the outstanding effect is not reconciled yet.
    adapter
        .ingest(
            &store,
            &config,
            Observation {
                delivery: None,
                subject_work_id: Some(work_id.clone()),
                subject_execution_id: Some(eid.clone()),
                fact: ObservationFact::ProcessState {
                    invocation_id: InvocationId("inv-cancel".into()),
                    process_identity: String::new(),
                    state: ProcessStateFact::Exited,
                    exit_code: None,
                },
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    let execution = store.transact(|tx| tx.execution(&eid)).unwrap().unwrap();
    assert_eq!(
        execution.state,
        ExecutionState::Stopping,
        "terminal cancellation defers while the effect is outstanding"
    );
    assert!(matches!(
        intent_status(&store, &open_id),
        HostActionStatus::Unknown { .. }
    ));

    // Only reconciliation by action ID lets the cancellation land.
    adapter
        .reconcile_outstanding(&store, &config, NOW + 5)
        .unwrap();
    let execution = store.transact(|tx| tx.execution(&eid)).unwrap().unwrap();
    assert_eq!(
        execution.state,
        ExecutionState::Cancelled,
        "the reconciled result re-drives the deferred terminal settle"
    );
    let (slots, reservations) = store
        .transact(|tx| Ok((tx.slot_holders()?.len(), tx.reservations()?.len())))
        .unwrap();
    assert_eq!((slots, reservations), (0, 0), "terminal release");
}

#[test]
fn merge_is_outside_the_adapter_and_never_part_of_succeeded() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, eid) = waiting_with_applied_publish(&store, "no-merge");
    let emit = |adapter: &Adapter, fact: ObservationFact| {
        adapter
            .ingest(&store, &config, obs(&work_id, &eid, None, NOW, fact), NOW)
            .unwrap();
    };
    let opened = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-1"),
        display_number: Some(1),
    };
    emit(
        &adapter,
        ObservationFact::HostActionResult {
            action_id: "act-pub-open".into(),
            authenticated_actor: Some(publisher()),
            status: HostActionStatus::Applied,
            effects: vec![NormalizedEffectFact::ChangeOpened {
                change: opened.clone(),
                head: rev("sha-1"),
                source_branch: format!("work/{}", work_id.0),
                target_branch: "main".into(),
            }],
        },
    );
    emit(
        &adapter,
        ObservationFact::ChangeHead {
            change: opened.clone(),
            head: rev("sha-1"),
        },
    );
    emit(
        &adapter,
        ObservationFact::Check {
            change: opened.clone(),
            head: rev("sha-1"),
            check_id: "ci".into(),
            producer: publisher(),
            conclusion: CheckConclusion::Success,
        },
    );
    emit(
        &adapter,
        ObservationFact::Review {
            target: DiffTarget {
                change: opened.clone(),
                head: rev("sha-1"),
                base: None,
                target_revision: None,
            },
            source: "reviewer".into(),
            source_revision: None,
            completeness: Completeness::Complete,
            occurrences: vec![],
        },
    );
    emit(
        &adapter,
        ObservationFact::Assessment {
            invocation_id: None,
            target: DiffTarget {
                change: opened.clone(),
                head: rev("sha-1"),
                base: None,
                target_revision: None,
            },
            set_digest: "invariants".into(),
            complete: true,
            items: vec![AssessmentItem {
                id: "inv-1".into(),
                verdict: AssessmentVerdict::Positive,
                refs: vec![],
            }],
        },
    );

    // `succeeded` lands on evidence alone — no merge was performed,
    // requested, or required.
    let execution = store.transact(|tx| tx.execution(&eid)).unwrap().unwrap();
    assert_eq!(execution.state, ExecutionState::Succeeded);
    assert!(
        adapter
            .applied()
            .iter()
            .all(|entry| !entry.contains("merge")),
        "the adapter never issued a merge write"
    );
    assert!(
        adapter
            .client()
            .writes()
            .iter()
            .all(|entry| !entry.contains("merge")),
        "the host never received a merge"
    );
    assert!(
        serde_json::from_value::<HostAction>(serde_json::json!({ "action": "merge" })).is_err(),
        "merge is not in the executable action vocabulary"
    );
}

/// The invariant lane binds the **latest** assessment on the current
/// target: an earlier all-positive assessment is evidence of a state
/// the lane already superseded — when a later assessment reports the
/// set incomplete, completion stays closed even though a positive one
/// exists in the log.
#[test]
fn a_superseded_positive_assessment_never_completes_the_invariant_lane() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, eid) = waiting_with_applied_publish(&store, "stale-assessment");
    let emit = |adapter: &Adapter, fact: ObservationFact| {
        adapter
            .ingest(&store, &config, obs(&work_id, &eid, None, NOW, fact), NOW)
            .unwrap();
    };
    let opened = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-1"),
        display_number: Some(1),
    };
    emit(
        &adapter,
        ObservationFact::HostActionResult {
            action_id: "act-pub-open".into(),
            authenticated_actor: Some(publisher()),
            status: HostActionStatus::Applied,
            effects: vec![NormalizedEffectFact::ChangeOpened {
                change: opened.clone(),
                head: rev("sha-1"),
                source_branch: format!("work/{}", work_id.0),
                target_branch: "main".into(),
            }],
        },
    );
    emit(
        &adapter,
        ObservationFact::ChangeHead {
            change: opened.clone(),
            head: rev("sha-1"),
        },
    );
    let target = |head: &str| DiffTarget {
        change: opened.clone(),
        head: rev(head),
        base: None,
        target_revision: None,
    };
    // The earlier all-positive assessment lands while CI is still
    // pending — then the lane's next assessment supersedes it with an
    // incomplete coverage report before the other evidence arrives.
    emit(
        &adapter,
        ObservationFact::Assessment {
            invocation_id: None,
            target: target("sha-1"),
            set_digest: "invariants".into(),
            complete: true,
            items: vec![AssessmentItem {
                id: "inv-1".into(),
                verdict: AssessmentVerdict::Positive,
                refs: vec![],
            }],
        },
    );
    emit(
        &adapter,
        ObservationFact::Assessment {
            invocation_id: None,
            target: target("sha-1"),
            set_digest: "invariants".into(),
            complete: false,
            items: vec![AssessmentItem {
                id: "inv-1".into(),
                verdict: AssessmentVerdict::Negative,
                refs: vec![],
            }],
        },
    );
    emit(
        &adapter,
        ObservationFact::Check {
            change: opened.clone(),
            head: rev("sha-1"),
            check_id: "ci".into(),
            producer: publisher(),
            conclusion: CheckConclusion::Success,
        },
    );
    emit(
        &adapter,
        ObservationFact::Review {
            target: target("sha-1"),
            source: "reviewer".into(),
            source_revision: None,
            completeness: Completeness::Complete,
            occurrences: vec![],
        },
    );

    let execution = store.transact(|tx| tx.execution(&eid)).unwrap().unwrap();
    // The newest assessment records a violation — the lane's honest
    // bounded disposition is the operator pause a sweep would reach,
    // never a `succeeded` the superseded positive would imply.
    assert_eq!(
        execution.state,
        ExecutionState::Paused,
        "the latest assessment is incomplete — a superseded positive \
         never seals the lane"
    );
    assert_eq!(
        execution.pause_reason.as_deref(),
        Some("invariant assessment recorded a violation"),
        "{:?}",
        execution.pause_reason
    );
}

/// The invariant lane binds the **latest** check invocation after the
/// producing one: an earlier `Done`/exit-0 check is evidence of a state
/// the lane already superseded — when the newest check exits non-zero,
/// completion stays closed even though a passed check exists in the
/// log.
#[test]
fn a_superseded_passed_invariant_check_never_completes_the_lane() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, eid) = waiting_with_applied_publish(&store, "stale-check");
    // A second, later check invocation exits non-zero: the earlier
    // pass is superseded and the lane must stay closed.
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId(format!("{}-invariant-check-2", eid.0)),
                    request_id: format!("{}:inv:check-2", eid.0),
                    execution_id: eid.clone(),
                    role: InvocationRole::InvariantCheck,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            tx.apply(&Effect::InsertObservation {
                observation: obs(
                    &work_id,
                    &eid,
                    None,
                    NOW,
                    ObservationFact::ProcessState {
                        invocation_id: InvocationId(format!("{}-invariant-check-2", eid.0)),
                        process_identity: String::new(),
                        state: ProcessStateFact::Exited,
                        exit_code: Some(1),
                    },
                ),
            })
        })
        .unwrap();
    let emit = |adapter: &Adapter, fact: ObservationFact| {
        adapter
            .ingest(&store, &config, obs(&work_id, &eid, None, NOW, fact), NOW)
            .unwrap();
    };
    let opened = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-1"),
        display_number: Some(1),
    };
    emit(
        &adapter,
        ObservationFact::HostActionResult {
            action_id: "act-pub-open".into(),
            authenticated_actor: Some(publisher()),
            status: HostActionStatus::Applied,
            effects: vec![NormalizedEffectFact::ChangeOpened {
                change: opened.clone(),
                head: rev("sha-1"),
                source_branch: format!("work/{}", work_id.0),
                target_branch: "main".into(),
            }],
        },
    );
    emit(
        &adapter,
        ObservationFact::ChangeHead {
            change: opened.clone(),
            head: rev("sha-1"),
        },
    );
    emit(
        &adapter,
        ObservationFact::Check {
            change: opened.clone(),
            head: rev("sha-1"),
            check_id: "ci".into(),
            producer: publisher(),
            conclusion: CheckConclusion::Success,
        },
    );
    emit(
        &adapter,
        ObservationFact::Review {
            target: DiffTarget {
                change: opened.clone(),
                head: rev("sha-1"),
                base: None,
                target_revision: None,
            },
            source: "reviewer".into(),
            source_revision: None,
            completeness: Completeness::Complete,
            occurrences: vec![],
        },
    );
    emit(
        &adapter,
        ObservationFact::Assessment {
            invocation_id: None,
            target: DiffTarget {
                change: opened.clone(),
                head: rev("sha-1"),
                base: None,
                target_revision: None,
            },
            set_digest: "invariants".into(),
            complete: true,
            items: vec![AssessmentItem {
                id: "inv-1".into(),
                verdict: AssessmentVerdict::Positive,
                refs: vec![],
            }],
        },
    );

    let execution = store.transact(|tx| tx.execution(&eid)).unwrap().unwrap();
    assert_ne!(
        execution.state,
        ExecutionState::Succeeded,
        "the newest check failed — a superseded pass never seals \
         the lane"
    );
}

#[test]
fn declared_capabilities_are_backed_by_the_transport_surface() {
    // Every declared capability has an executable operation behind it;
    // an operation outside the set is refused explicitly, never as a
    // permission verdict.
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, _eid) = submit(&store, "unsupported-ops");
    let ready_id = insert_intent(
        &store,
        &work_id,
        HostAction::MarkReady {
            change: change(),
            expected_head: rev("head-1"),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    match intent_status(&store, &ready_id) {
        HostActionStatus::Unsupported { reason } => {
            assert!(reason.contains("unsupported") && reason.contains("mark_ready"));
        }
        other => panic!("undeclared operation must stay explicit: {other:?}"),
    }
    assert!(adapter.applied().is_empty());
    assert!(adapter.client().writes().is_empty());
}

#[test]
fn fresh_read_records_a_head_that_was_observed_before() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, opened_head) = push_and_open(&mut adapter, &store, &config, "force-back");
    assert_eq!(opened_head.object, "head-1");

    // A poll while the change is at head-1 uses the content-derived
    // read identity `pr:<change>@head-1`.
    adapter
        .refresh_change(&store, &config, &change, NOW + 10)
        .unwrap();
    // The host moves to head-2, then force-pushes back to head-1.
    adapter
        .client_mut()
        .set_pull_head(&repo(), change.change_request.as_str(), "head-2");
    adapter
        .refresh_change(&store, &config, &change, NOW + 20)
        .unwrap();
    assert_eq!(current_head(&store, &work_id), Some(rev("head-2")));
    adapter
        .client_mut()
        .set_pull_head(&repo(), change.change_request.as_str(), "head-1");

    // A webhook arrives for another fact; its mandatory fresh read
    // reports the re-used head-1, which must become the recorded
    // current head even though head-1 was observed before.
    adapter
        .deliver_webhook(
            &store,
            &config,
            &WebhookDelivery {
                event_id: "delivery-force-back".into(),
                emitted_at: NOW + 30,
                fact: WebhookFact::Check {
                    change: change.clone(),
                    head: rev("head-1"),
                    check_id: "ci".into(),
                    producer: publisher(),
                    conclusion: CheckConclusion::Success,
                },
            },
            NOW + 40,
        )
        .unwrap();
    assert_eq!(
        current_head(&store, &work_id),
        Some(rev("head-1")),
        "the fresh read records a head the host reports again after a force push"
    );
}

/// A foreign change request on the same source branch is never
/// adopted: its payload is not this intent's, so the unfiltered
/// reconcile read (#514) reports a definite no-effect and the intent
/// settles `failed` for the bounded retry path — never `applied` on
/// somebody else's change.
#[test]
fn unknown_open_reconciliation_rejects_a_foreign_payload() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, _eid) = submit(&store, "foreign-open");
    let branch = "work/foreign";

    // A foreign change request already exists from the same source
    // branch into the same target.
    adapter
        .client_mut()
        .seed_branch(&repo(), branch, "foreign-head");
    let foreign = adapter
        .client_mut()
        .open_pull(&repo(), branch, "main", "foreign", "")
        .unwrap();
    assert_eq!(foreign.head_sha, "foreign-head");

    // Our publication moves the branch to the revision this Work
    // recorded; the foreign change stays on its own older head.
    insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: branch.into(),
            produced: rev("our-head"),
            expected_prior: Some(rev("foreign-head")),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();

    // GitHub keeps an open pull request on its source branch's head:
    // the foreign change follows our push onto the recorded revision.
    // A revision-only check would find it there — the intent's own
    // payload is what still marks it foreign.
    assert_eq!(
        adapter
            .client()
            .pull(&repo(), foreign.id.as_str())
            .map(|pull| pull.head_sha),
        Some("our-head".to_string()),
        "the foreign change's head follows the branch onto our revision"
    );

    // The open's result is unknown, so reconciliation must identify it
    // by the recorded source revision, not merely by the branch.
    let open_id = insert_intent(
        &store,
        &work_id,
        HostAction::OpenChangeRequest {
            source_branch: branch.into(),
            target_branch: "main".into(),
            title: "ours".into(),
            body: "b".into(),
        },
    );
    adapter
        .ingest(
            &store,
            &config,
            Observation {
                delivery: None,
                subject_work_id: Some(work_id.clone()),
                subject_execution_id: None,
                fact: ObservationFact::HostActionResult {
                    action_id: open_id.clone(),
                    authenticated_actor: Some(publisher()),
                    status: HostActionStatus::Unknown {
                        reason: "response lost".into(),
                    },
                    effects: vec![],
                },
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();

    // No pull on the branch matches the intent's own payload: the
    // foreign change at our recorded revision is not this Work's
    // effect, and its presence does not make the read indeterminate —
    // the definite no-effect verdict settles `failed`, whose receipt
    // arms the bounded retry path (#514).
    let resolved = adapter
        .reconcile_outstanding(&store, &config, NOW + 10)
        .unwrap();
    assert_eq!(
        resolved,
        vec![open_id.clone()],
        "the definite no-effect read settles the intent"
    );
    assert_eq!(
        intent_status(&store, &open_id),
        HostActionStatus::Failed {
            reason: "reconciled: no matching change request".into()
        },
        "a foreign payload is a definite absence, not an adoption"
    );
    assert!(
        !observations(&store, &work_id).iter().any(|o| matches!(
            &o.fact,
            ObservationFact::HostActionResult { action_id, effects, .. }
                if action_id == &open_id
                    && effects.iter().any(|effect| matches!(
                        effect,
                        NormalizedEffectFact::ChangeOpened { change, .. }
                            if change.change_request.as_str() == foreign.id
                    ))
        )),
        "the adapter never adopts a change request it did not open"
    );
}

#[test]
fn in_memory_transport_is_not_a_library_surface() {
    let api = include_str!("../src/api.rs");
    assert!(
        !api.contains("pub struct InMemoryGitHub"),
        "the in-memory transport double must stay out of the library surface"
    );
    let support = include_str!("support/mod.rs");
    assert!(
        support.contains("pub struct InMemoryGitHub"),
        "the test-only in-memory transport lives in the test tree"
    );
}

#[test]
fn review_findings_from_the_host_block_the_review_lane_until_dispositioned() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, eid) = waiting_with_applied_publish(&store, "review-lane");

    // The host holds this Work's change: one review that both carries
    // an inline finding and requests changes.
    let branch = format!("work/{}", work_id.0);
    adapter.client_mut().seed_branch(&repo(), &branch, "head-1");
    let pull = adapter
        .client_mut()
        .open_pull(&repo(), &branch, "main", "t", "b")
        .unwrap();
    let change = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted(pull.id.clone()),
        display_number: Some(pull.display_number),
    };
    assert_eq!(pull.head_sha, "head-1");
    adapter.client_mut().seed_changes_requested_review(
        &repo(),
        pull.id.as_str(),
        "rev-1",
        "head-1",
        "reviewer",
        "apply the rename",
    );
    adapter.client_mut().seed_review_finding(
        &repo(),
        pull.id.as_str(),
        "rev-1",
        "head-1",
        "nit: rename the helper",
    );

    let emit = |adapter: &Adapter, fact: ObservationFact| {
        adapter
            .ingest(&store, &config, obs(&work_id, &eid, None, NOW, fact), NOW)
            .unwrap();
    };
    emit(
        &adapter,
        ObservationFact::HostActionResult {
            action_id: "act-pub-open".into(),
            authenticated_actor: Some(publisher()),
            status: HostActionStatus::Applied,
            effects: vec![NormalizedEffectFact::ChangeOpened {
                change: change.clone(),
                head: rev("head-1"),
                source_branch: branch.clone(),
                target_branch: "main".into(),
            }],
        },
    );
    emit(
        &adapter,
        ObservationFact::ChangeHead {
            change: change.clone(),
            head: rev("head-1"),
        },
    );
    emit(
        &adapter,
        ObservationFact::Check {
            change: change.clone(),
            head: rev("head-1"),
            check_id: "ci".into(),
            producer: publisher(),
            conclusion: CheckConclusion::Success,
        },
    );
    emit(
        &adapter,
        ObservationFact::Assessment {
            invocation_id: None,
            target: DiffTarget {
                change: change.clone(),
                head: rev("head-1"),
                base: None,
                target_revision: None,
            },
            set_digest: "invariants".into(),
            complete: true,
            items: vec![AssessmentItem {
                id: "inv-1".into(),
                verdict: AssessmentVerdict::Positive,
                refs: vec![],
            }],
        },
    );
    assert_eq!(
        store
            .transact(|tx| tx.execution(&eid))
            .unwrap()
            .unwrap()
            .state,
        ExecutionState::Waiting,
        "every other lane is green; the review lane waits on a round"
    );

    // The poll reads the reviews plus the findings surface: the round
    // it seals carries both occurrences — never an empty clean round.
    adapter
        .refresh_change(&store, &config, &change, NOW + 10)
        .unwrap();
    let occurrences = observations(&store, &work_id)
        .iter()
        .find_map(|o| match &o.fact {
            ObservationFact::Review {
                completeness: Completeness::Complete,
                occurrences,
                ..
            } => Some(occurrences.clone()),
            _ => None,
        })
        .expect("the findings read seals a complete review fact");
    let keys: Vec<&str> = occurrences.iter().map(|o| o.source_key.as_str()).collect();
    assert_eq!(keys, ["changes-requested:rev-1", "rf-rev-1-1"]);

    let execution = store.transact(|tx| tx.execution(&eid)).unwrap().unwrap();
    assert_ne!(
        execution.state,
        ExecutionState::Succeeded,
        "a finding-bearing review is never recorded as clean"
    );
    // Every writer is already resolved, so the findings pause settles
    // straight to `paused` in the same pass (#574).
    assert_eq!(execution.state, ExecutionState::Paused);
    assert_eq!(
        execution.pause_reason.as_deref(),
        Some("review findings require human disposition"),
        "the findings demand a human disposition"
    );

    // JudgeFindings covers the sealed round exactly.
    let (occurrence_ids, version) = store
        .transact(|tx| {
            let round = tx.latest_round(&work_id)?.expect("sealed round");
            let ids: Vec<String> = tx
                .occurrences(&round.id)?
                .into_iter()
                .map(|o| o.id)
                .collect();
            let version = tx.work(&work_id)?.expect("work").version;
            Ok((ids, version))
        })
        .unwrap();
    let head = rev("head-1");
    let d = handle_command(
        &store,
        &config,
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "op".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "judge-review-lane-1".into(),
            body: CommandBody::JudgeFindings {
                work_id: work_id.clone(),
                expected_work_version: version,
                expected_head: head.clone(),
                decisions: occurrence_ids
                    .iter()
                    .map(|occurrence_id| FindingDecision {
                        occurrence_id: occurrence_id.clone(),
                        choice: FindingChoice::Accept,
                        rationale: Some("acknowledged".into()),
                    })
                    .collect(),
            },
        },
        NOW + 20,
    )
    .unwrap();
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");

    // The writer stop proves the pause, and the recorded judgment
    // releases the gate.
    emit(
        &adapter,
        ObservationFact::ProcessState {
            invocation_id: InvocationId(format!("{}-coding", eid.0)),
            process_identity: String::new(),
            state: ProcessStateFact::Exited,
            exit_code: None,
        },
    );
    let execution = store.transact(|tx| tx.execution(&eid)).unwrap().unwrap();
    assert_eq!(
        execution.state,
        ExecutionState::Paused,
        "the repair pause settles once the writer stop is proven"
    );
    let version = store
        .transact(|tx| Ok(tx.work(&work_id)?.expect("work").version))
        .unwrap();
    let d = handle_command(
        &store,
        &config,
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "op".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "release-review-lane-1".into(),
            body: CommandBody::ReleaseJudgment {
                work_id: work_id.clone(),
                expected_work_version: version,
                expected_head: head.clone(),
            },
        },
        NOW + 30,
    )
    .unwrap();
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");

    // Back in the ci wait, the dispositioned round passes the review
    // lane and the Work completes on evidence.
    store
        .transact(|tx| {
            let mut execution = tx.execution(&eid)?.expect("execution");
            assert_eq!(execution.state, ExecutionState::Queued);
            execution.state = ExecutionState::Waiting;
            execution.waiting_reason = Some(WaitingReason::Ci);
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: ExecutionState::Queued,
            })?;
            Ok(())
        })
        .unwrap();
    emit(
        &adapter,
        ObservationFact::ChangeHead {
            change: change.clone(),
            head: rev("head-1"),
        },
    );
    let execution = store.transact(|tx| tx.execution(&eid)).unwrap().unwrap();
    assert_eq!(
        execution.state,
        ExecutionState::Succeeded,
        "only a dispositioned round lets the review lane pass"
    );
}

#[test]
fn webhook_review_delivery_records_partial_evidence_and_reads_findings_fresh() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "wh-review");
    adapter.client_mut().seed_review(
        &repo(),
        change.change_request.as_str(),
        "rev-1",
        "head-1",
        "reviewer",
    );
    adapter.client_mut().seed_review_finding(
        &repo(),
        change.change_request.as_str(),
        "rev-1",
        "head-1",
        "nit: rename the helper",
    );

    let delivery = WebhookDelivery {
        event_id: "delivery-review-1".into(),
        emitted_at: NOW + 10,
        fact: WebhookFact::Review {
            change: change.clone(),
            head: rev("head-1"),
            review_id: "rev-1".into(),
            source: "reviewer".into(),
        },
    };
    let receipt = adapter
        .deliver_webhook(&store, &config, &delivery, NOW + 10)
        .unwrap();
    assert_eq!(receipt, IngestReceipt::Recorded);

    let recorded = observations(&store, &work_id);
    // The event carries no findings: it records partial evidence and
    // never a complete round that could pass the review lane alone.
    assert!(
        recorded
            .iter()
            .any(|o| o.delivery.as_ref().is_some_and(|d| {
                d.source == "github.webhook"
                    && matches!(
                        &o.fact,
                        ObservationFact::Review {
                            completeness: Completeness::Partial { .. },
                            ..
                        }
                    )
            })),
        "the delivery itself is partial evidence"
    );
    assert!(
        !recorded.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review {
                completeness: Completeness::Complete,
                occurrences,
                ..
            } if occurrences.is_empty()
        )),
        "no review is ever recorded as a clean empty round"
    );
    // The fresh review read behind the delivery records the findings
    // the host reports for the review's exact head.
    assert!(
        recorded.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review {
                completeness: Completeness::Complete,
                occurrences,
                ..
            } if occurrences.iter().any(|occ| occ.source_key == "rf-rev-1-1")
        )),
        "the fresh read carries the host's findings"
    );

    // A redelivered event deduplicates — the fact it asserts (partial
    // evidence) is deterministic — while its fresh reads stay
    // idempotent too: the whole delivery records nothing new.
    let before_redelivery = observations(&store, &work_id).len();
    let second = adapter
        .deliver_webhook(&store, &config, &delivery, NOW + 20)
        .unwrap();
    assert_eq!(second, IngestReceipt::Duplicate);
    let after = observations(&store, &work_id);
    assert_eq!(
        after.len(),
        before_redelivery,
        "a redelivered review event records no new observation"
    );
    assert_eq!(
        after
            .iter()
            .filter(|o| o
                .delivery
                .as_ref()
                .is_some_and(|d| d.source == "github.webhook"))
            .count(),
        1,
        "exactly one webhook-scoped observation per delivery GUID"
    );
}

#[test]
fn a_failed_findings_read_records_the_review_unavailable_not_clean() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "findings-down");
    adapter.client_mut().seed_review(
        &repo(),
        change.change_request.as_str(),
        "rev-1",
        "head-1",
        "reviewer",
    );

    // The reviews arrive but the findings surface does not: the
    // review is recorded `unavailable` — source availability is part
    // of the fact, so an empty clean round is never claimed.
    adapter.client_mut().lose_response("review_findings");
    adapter
        .refresh_change(&store, &config, &change, NOW + 10)
        .unwrap();
    let recorded = observations(&store, &work_id);
    assert!(
        recorded.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review {
                completeness: Completeness::Unavailable { .. },
                ..
            }
        )),
        "the review records its findings source as unavailable"
    );
    assert!(
        !recorded.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review {
                completeness: Completeness::Complete,
                ..
            }
        )),
        "an unread findings surface never produces a complete round"
    );

    // The next successful read records the now-available state under a
    // fresh content identity instead of colliding with the recorded
    // unavailable fact.
    adapter
        .refresh_change(&store, &config, &change, NOW + 20)
        .unwrap();
    let later = observations(&store, &work_id);
    assert!(
        later.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review {
                completeness: Completeness::Complete,
                occurrences,
                ..
            } if occurrences.is_empty()
        )),
        "an available source with zero findings is a meaningful clean round"
    );
}

#[test]
fn unknown_open_without_a_recorded_push_is_never_reconciled_from_the_branch_alone() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, _eid) = submit(&store, "no-push-open");
    let branch = "work/no-push";

    // A foreign change request already exists on the branch, at the
    // branch's current head — exactly where a branch-only check would
    // look — and a second change carries this Work's own payload
    // (same branch, same target, same title and body).
    adapter
        .client_mut()
        .seed_branch(&repo(), branch, "seed-head");
    let foreign = adapter
        .client_mut()
        .open_pull(&repo(), branch, "main", "foreign", "")
        .unwrap();
    let ours = adapter
        .client_mut()
        .open_pull(&repo(), branch, "main", "ours", "b")
        .unwrap();

    let open_id = insert_intent(
        &store,
        &work_id,
        HostAction::OpenChangeRequest {
            source_branch: branch.into(),
            target_branch: "main".into(),
            title: "ours".into(),
            body: "b".into(),
        },
    );
    adapter
        .ingest(
            &store,
            &config,
            Observation {
                delivery: None,
                subject_work_id: Some(work_id.clone()),
                subject_execution_id: None,
                fact: ObservationFact::HostActionResult {
                    action_id: open_id.clone(),
                    authenticated_actor: Some(publisher()),
                    status: HostActionStatus::Unknown {
                        reason: "response lost".into(),
                    },
                    effects: vec![],
                },
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();

    let resolved = adapter
        .reconcile_outstanding(&store, &config, NOW + 10)
        .unwrap();
    assert!(
        !resolved.contains(&open_id),
        "with no recorded source revision the intent stays unknown"
    );
    assert!(matches!(
        intent_status(&store, &open_id),
        HostActionStatus::Unknown { .. }
    ));
    assert!(
        !observations(&store, &work_id).iter().any(|o| matches!(
            &o.fact,
            ObservationFact::HostActionResult { action_id, effects, .. }
                if action_id == &open_id
                    && effects.iter().any(|effect| matches!(
                        effect,
                        NormalizedEffectFact::ChangeOpened { change, .. }
                            if change.change_request.as_str() == foreign.id
                                || change.change_request.as_str() == ours.id
                    ))
        )),
        "neither the foreign change nor the payload match is adopted without a recorded push"
    );
}

#[test]
fn a_new_heads_review_inherits_no_finding_from_a_previous_head() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "head-leak");
    adapter.client_mut().seed_review(
        &repo(),
        change.change_request.as_str(),
        "rev-1",
        "head-1",
        "reviewer",
    );
    adapter.client_mut().seed_review_finding(
        &repo(),
        change.change_request.as_str(),
        "rev-1",
        "head-1",
        "nit: rename the helper",
    );
    adapter
        .refresh_change(&store, &config, &change, NOW + 10)
        .unwrap();
    assert!(
        observations(&store, &work_id).iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review {
                target,
                completeness: Completeness::Complete,
                occurrences,
                ..
            } if target.head.object == "head-1"
                && occurrences.iter().any(|occ| occ.source_key == "rf-rev-1-1")
        )),
        "the finding is recorded against the head its review examined"
    );

    // A newer head with its own clean review: the old head's finding
    // never migrates onto it, while the old-head evidence stays.
    adapter
        .client_mut()
        .set_pull_head(&repo(), change.change_request.as_str(), "head-2");
    adapter.client_mut().seed_review(
        &repo(),
        change.change_request.as_str(),
        "rev-2",
        "head-2",
        "reviewer",
    );
    adapter
        .refresh_change(&store, &config, &change, NOW + 20)
        .unwrap();
    let recorded = observations(&store, &work_id);
    assert!(
        recorded.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review {
                target,
                completeness: Completeness::Complete,
                occurrences,
                ..
            } if target.head.object == "head-2" && occurrences.is_empty()
        )),
        "the new head's review carries no finding from the superseded head"
    );
    assert!(
        !recorded.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review { target, occurrences, .. }
                if target.head.object == "head-2"
                    && occurrences.iter().any(|occ| occ.source_key == "rf-rev-1-1")
        )),
        "an old-head finding is never re-labeled onto the new head"
    );
    assert!(
        recorded.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review { target, occurrences, .. }
                if target.head.object == "head-1"
                    && occurrences.iter().any(|occ| occ.source_key == "rf-rev-1-1")
        )),
        "the superseded head keeps its own finding evidence"
    );
}

#[test]
fn an_empty_review_stream_seals_a_complete_round_and_passes_the_review_lane() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, eid) = waiting_with_applied_publish(&store, "empty-stream");

    // The host holds this Work's change with zero submitted reviews:
    // the findings surface answers, the stream is empty.
    let branch = format!("work/{}", work_id.0);
    adapter.client_mut().seed_branch(&repo(), &branch, "head-1");
    let pull = adapter
        .client_mut()
        .open_pull(&repo(), &branch, "main", "t", "b")
        .unwrap();
    let change = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted(pull.id.clone()),
        display_number: Some(pull.display_number),
    };
    assert_eq!(pull.head_sha, "head-1");

    let emit = |adapter: &Adapter, fact: ObservationFact| {
        adapter
            .ingest(&store, &config, obs(&work_id, &eid, None, NOW, fact), NOW)
            .unwrap();
    };
    emit(
        &adapter,
        ObservationFact::HostActionResult {
            action_id: "act-pub-open".into(),
            authenticated_actor: Some(publisher()),
            status: HostActionStatus::Applied,
            effects: vec![NormalizedEffectFact::ChangeOpened {
                change: change.clone(),
                head: rev("head-1"),
                source_branch: branch.clone(),
                target_branch: "main".into(),
            }],
        },
    );
    emit(
        &adapter,
        ObservationFact::ChangeHead {
            change: change.clone(),
            head: rev("head-1"),
        },
    );
    emit(
        &adapter,
        ObservationFact::Check {
            change: change.clone(),
            head: rev("head-1"),
            check_id: "ci".into(),
            producer: publisher(),
            conclusion: CheckConclusion::Success,
        },
    );
    emit(
        &adapter,
        ObservationFact::Assessment {
            invocation_id: None,
            target: DiffTarget {
                change: change.clone(),
                head: rev("head-1"),
                base: None,
                target_revision: None,
            },
            set_digest: "invariants".into(),
            complete: true,
            items: vec![AssessmentItem {
                id: "inv-1".into(),
                verdict: AssessmentVerdict::Positive,
                refs: vec![],
            }],
        },
    );
    assert_eq!(
        store
            .transact(|tx| tx.execution(&eid))
            .unwrap()
            .unwrap()
            .state,
        ExecutionState::Waiting,
        "every other lane is green; the review lane waits on a round"
    );

    // The poll reads an empty stream with the findings surface
    // answering: the complete-empty round is recorded for the head
    // just observed, so the enabled review lane passes on it.
    adapter
        .refresh_change(&store, &config, &change, NOW + 10)
        .unwrap();
    assert!(
        observations(&store, &work_id).iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review {
                target,
                completeness: Completeness::Complete,
                occurrences,
                ..
            } if target.head.object == "head-1" && occurrences.is_empty()
        )),
        "an answered empty review stream is a complete-empty round"
    );
    let round = store
        .transact(|tx| tx.latest_round(&work_id))
        .unwrap()
        .expect("the empty stream seals a round");
    assert_eq!(round.completeness, "complete");
    assert!(
        store
            .transact(|tx| tx.occurrences(&round.id))
            .unwrap()
            .is_empty(),
        "the sealed round carries no occurrences"
    );
    let sources = match store
        .transact(|tx| workloop_core::projection::work_detail(tx, &work_id, NOW + 10))
        .unwrap()
    {
        QueryResult::Found { sources, .. } => sources,
        other => panic!("work_detail: {other:?}"),
    };
    assert!(
        sources
            .iter()
            .any(|s| s.source.starts_with("review") && s.availability == Availability::Known),
        "the review source answers as known, never unavailable: {sources:?}"
    );
    let execution = store.transact(|tx| tx.execution(&eid)).unwrap().unwrap();
    assert_eq!(
        execution.state,
        ExecutionState::Succeeded,
        "a complete-empty round passes the enabled review lane"
    );

    // A head move: the empty stream at the new head records under its
    // own identity instead of colliding with the recorded one, and the
    // superseded head's complete-empty evidence stays.
    adapter
        .client_mut()
        .set_pull_head(&repo(), change.change_request.as_str(), "head-2");
    adapter
        .refresh_change(&store, &config, &change, NOW + 20)
        .unwrap();
    let moved = observations(&store, &work_id);
    assert!(
        moved.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review {
                target,
                completeness: Completeness::Complete,
                occurrences,
                ..
            } if target.head.object == "head-2" && occurrences.is_empty()
        )),
        "the empty stream records again at the new head under its own identity"
    );
    assert!(
        moved.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review {
                target,
                completeness: Completeness::Complete,
                occurrences,
                ..
            } if target.head.object == "head-1" && occurrences.is_empty()
        )),
        "the superseded head's complete-empty evidence stays"
    );
}

#[test]
fn a_review_delivery_on_an_empty_stream_records_the_complete_empty_round() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "wh-empty");
    // No reviews are seeded: the fresh review-state read behind the
    // delivery finds an empty stream and must still answer with the
    // complete-empty round bound to the head GitHub reports now.
    let delivery = WebhookDelivery {
        event_id: "delivery-empty-1".into(),
        emitted_at: NOW + 10,
        fact: WebhookFact::Review {
            change: change.clone(),
            head: rev("head-1"),
            review_id: "rev-9".into(),
            source: "reviewer".into(),
        },
    };
    let receipt = adapter
        .deliver_webhook(&store, &config, &delivery, NOW + 10)
        .unwrap();
    assert_eq!(receipt, IngestReceipt::Recorded);

    let recorded = observations(&store, &work_id);
    assert!(
        recorded
            .iter()
            .any(|o| o.delivery.as_ref().is_some_and(|d| {
                d.source == "github.webhook"
                    && matches!(
                        &o.fact,
                        ObservationFact::Review {
                            completeness: Completeness::Partial { .. },
                            ..
                        }
                    )
            })),
        "the delivery itself is partial evidence"
    );
    assert!(
        recorded.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review {
                target,
                completeness: Completeness::Complete,
                occurrences,
                ..
            } if target.head.object == "head-1" && occurrences.is_empty()
        )),
        "the fresh read behind the delivery records the complete-empty round"
    );

    // A redelivery records nothing new: the empty-stream fact
    // deduplicates under its content-derived identity.
    let before_redelivery = recorded.len();
    let second = adapter
        .deliver_webhook(&store, &config, &delivery, NOW + 20)
        .unwrap();
    assert_eq!(second, IngestReceipt::Duplicate);
    assert_eq!(
        observations(&store, &work_id).len(),
        before_redelivery,
        "a redelivered delivery records no new observation"
    );
}

#[test]
fn an_empty_stream_with_an_unread_findings_source_records_no_complete_round() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "empty-down");
    // No reviews, and the findings surface does not answer: the empty
    // stream records `unavailable` — never an empty clean round.
    adapter.client_mut().lose_response("review_findings");
    adapter
        .refresh_change(&store, &config, &change, NOW + 10)
        .unwrap();
    let recorded = observations(&store, &work_id);
    assert!(
        recorded.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review {
                completeness: Completeness::Unavailable { .. },
                ..
            }
        )),
        "the empty stream records its findings source as unavailable"
    );
    assert!(
        !recorded.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review {
                completeness: Completeness::Complete,
                ..
            }
        )),
        "an unread findings surface never produces a complete round"
    );

    // The next successful read records the now-available empty state
    // under its own identity instead of colliding with the recorded
    // unavailable fact.
    adapter
        .refresh_change(&store, &config, &change, NOW + 20)
        .unwrap();
    assert!(
        observations(&store, &work_id).iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review {
                target,
                completeness: Completeness::Complete,
                occurrences,
                ..
            } if target.head.object == "head-1" && occurrences.is_empty()
        )),
        "an available source with an empty stream is a meaningful clean round"
    );
}

/// A comment that carries the intent's marker but a stored body that
/// differs from the recorded payload is foreign evidence: the guarded
/// write never posts a duplicate, and a lost-response reconcile never
/// settles the intent `applied` on somebody else's comment.
#[test]
fn a_marker_match_with_a_different_body_never_settles_a_comment_intent() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, opened_head) = push_and_open(&mut adapter, &store, &config, "cmtbody");
    adapter.client_mut().seed_comment(
        &repo(),
        change.change_request.as_str(),
        "workloop",
        "a foreign body under our marker",
    );

    // Pending intent: reconcile-before-write sees the marker but a
    // different stored body — the write must not post a duplicate.
    let pending_id = insert_intent(
        &store,
        &work_id,
        HostAction::PostComment {
            change: change.clone(),
            expected_head: opened_head.clone(),
            marker: "workloop".into(),
            body: "hello".into(),
        },
    );
    let writes_before = adapter.client().writes().len();
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        adapter.client().writes().len(),
        writes_before,
        "no duplicate post under a marker a foreign comment already carries"
    );
    assert!(
        !matches!(
            intent_status(&store, &pending_id),
            HostActionStatus::Applied
        ),
        "a body mismatch never settles the intent applied"
    );

    // Unknown intent: a lost-response reconcile meets the same foreign
    // marker and must stay outstanding rather than adopt the comment.
    let unknown_id = insert_intent(
        &store,
        &work_id,
        HostAction::PostComment {
            change: change.clone(),
            expected_head: opened_head.clone(),
            marker: "workloop".into(),
            body: "hello".into(),
        },
    );
    adapter
        .ingest(
            &store,
            &config,
            Observation {
                delivery: None,
                subject_work_id: Some(work_id.clone()),
                subject_execution_id: None,
                fact: ObservationFact::HostActionResult {
                    action_id: unknown_id.clone(),
                    authenticated_actor: Some(publisher()),
                    status: HostActionStatus::Unknown {
                        reason: "response lost".into(),
                    },
                    effects: vec![],
                },
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    let resolved = adapter
        .reconcile_outstanding(&store, &config, NOW + 10)
        .unwrap();
    assert!(
        !resolved.contains(&unknown_id),
        "a marker match with a different body is not this intent's effect"
    );
    assert!(
        matches!(
            intent_status(&store, &unknown_id),
            HostActionStatus::Unknown { .. }
        ),
        "the unreconciled comment stays outstanding"
    );
}

/// A comment this adapter already posted carries the marker envelope
/// (`{body}\n\n<!-- {marker} -->`) on live transports — reconcile
/// must recognize the stored body as this intent's effect and settle
/// it `applied` after a lost response, not hold it `unknown` forever.
#[test]
fn a_stored_comment_with_the_marker_envelope_settles_applied() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, opened_head) = push_and_open(&mut adapter, &store, &config, "cmtenv");
    adapter.client_mut().seed_comment(
        &repo(),
        change.change_request.as_str(),
        "workloop",
        "hello\n\n<!-- workloop -->",
    );

    let unknown_id = insert_intent(
        &store,
        &work_id,
        HostAction::PostComment {
            change: change.clone(),
            expected_head: opened_head.clone(),
            marker: "workloop".into(),
            body: "hello".into(),
        },
    );
    adapter
        .ingest(
            &store,
            &config,
            Observation {
                delivery: None,
                subject_work_id: Some(work_id.clone()),
                subject_execution_id: None,
                fact: ObservationFact::HostActionResult {
                    action_id: unknown_id.clone(),
                    authenticated_actor: Some(publisher()),
                    status: HostActionStatus::Unknown {
                        reason: "response lost".into(),
                    },
                    effects: vec![],
                },
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    let resolved = adapter
        .reconcile_outstanding(&store, &config, NOW + 10)
        .unwrap();
    assert!(
        resolved.contains(&unknown_id),
        "the stored envelope still proves this intent's effect"
    );
    assert!(
        matches!(
            intent_status(&store, &unknown_id),
            HostActionStatus::Applied
        ),
        "the lost-response comment settles applied"
    );
}

/// The adapter-boundary credential gate (parity with the fixture's
/// book): a pending write resolves the role binding's `credential_ref`
/// and the resolved value authenticates as the intent's authorized
/// actor before any write — never the ambient login. A credential the
/// provider cannot resolve, or one that authenticates as another
/// actor, blocks the intent without a write.
#[test]
fn a_pending_write_binds_the_declared_credential_before_writing() {
    let submit_with = |store: &SqliteStore, key: &str, config: &WorkloopConfig| {
        let d = handle_command(
            store,
            config,
            &CommandRequest {
                actor: Actor {
                    kind: ActorKind::Human,
                    external_id: "op".into(),
                },
                origin: Origin("cli".into()),
                idempotency_key: key.into(),
                body: CommandBody::Submit {
                    intent: "do the thing".into(),
                    sources: vec![],
                    constraints: vec![],
                    verification_argv: vec![],
                    verification_writable_paths: vec![],
                },
            },
            NOW,
        )
        .unwrap();
        let CommandDecision::Accepted { work_id, .. } = d else {
            panic!("submit: {d:?}")
        };
        work_id.unwrap()
    };
    let push = |branch: &str| HostAction::PushRef {
        branch: branch.into(),
        produced: rev("head-1"),
        expected_prior: None,
    };

    // Happy path: `env:` resolves, the host reports the bound actor,
    // and the write runs under the resolved credential.
    let store = SqliteStore::in_memory(1).unwrap();
    let mut config = config();
    config.host.actors[0].credential_ref = CredentialRef::trusted("env:TAISAN_TEST_TOKEN");
    let mut book = workloop_github::fixture::CredentialBook::new();
    book.seat_env("TAISAN_TEST_TOKEN", "tok-bound");
    let mut adapter = Adapter::new(InMemoryGitHub::new()).with_credentials(Box::new(book));
    adapter
        .client_mut()
        .seat_credential("tok-bound", publisher());
    let work_id = submit_with(&store, "cred-ok", &config);
    let push_id = insert_intent(&store, &work_id, push("work/cred-ok"));
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(intent_status(&store, &push_id), HostActionStatus::Applied);
    assert!(
        adapter
            .client()
            .writes()
            .iter()
            .any(|w| w.starts_with("push_ref")),
        "the bound credential's write landed"
    );

    // Mismatch: the resolved value authenticates as another actor —
    // `credential.actor_mismatch` blocks the intent with no write.
    let store = SqliteStore::in_memory(1).unwrap();
    let mut book = workloop_github::fixture::CredentialBook::new();
    book.seat_env("TAISAN_TEST_TOKEN", "tok-foreign");
    let mut adapter = Adapter::new(InMemoryGitHub::new()).with_credentials(Box::new(book));
    adapter.client_mut().seat_credential(
        "tok-foreign",
        HostActorRef {
            host: host(),
            actor: HostActorId::trusted("someone-else"),
        },
    );
    let work_id = submit_with(&store, "cred-mm", &config);
    let push_id = insert_intent(&store, &work_id, push("work/cred-mm"));
    let report = adapter
        .apply_outbox_bounded(&store, &config, &mut || NOW, None, None, 10)
        .unwrap();
    assert!(
        report
            .credential_blocked
            .iter()
            .any(|b| b.action_id == push_id && b.code == "credential.actor_mismatch"),
        "{report:?}"
    );
    assert_eq!(
        adapter.client().writes().len(),
        0,
        "a foreign credential never writes"
    );
    assert!(
        matches!(intent_status(&store, &push_id), HostActionStatus::Pending),
        "a blocked intent stays pending for repair"
    );

    // Unresolvable: the env slot holds no value — `credential.unresolvable`.
    let store = SqliteStore::in_memory(1).unwrap();
    let adapter_book = workloop_github::fixture::CredentialBook::new();
    let mut adapter = Adapter::new(InMemoryGitHub::new()).with_credentials(Box::new(adapter_book));
    let work_id = submit_with(&store, "cred-unres", &config);
    let push_id = insert_intent(&store, &work_id, push("work/cred-unres"));
    let report = adapter
        .apply_outbox_bounded(&store, &config, &mut || NOW, None, None, 10)
        .unwrap();
    assert!(
        report
            .credential_blocked
            .iter()
            .any(|b| b.action_id == push_id && b.code == "credential.unresolvable"),
        "{report:?}"
    );
    assert_eq!(adapter.client().writes().len(), 0);
    assert!(matches!(
        intent_status(&store, &push_id),
        HostActionStatus::Pending
    ));
}

/// #516: a held intent leaves a durable hold row — kind and reason —
/// instead of starving invisibly across passes. A real attempt
/// supersedes the hold; a continuous hold is one aged row, never a
/// log per pass.
#[test]
fn a_held_outbox_intent_leaves_a_durable_hold_record() {
    let push = |branch: &str| HostAction::PushRef {
        branch: branch.into(),
        produced: rev("head-1"),
        expected_prior: None,
    };
    let holds = |store: &SqliteStore| store.transact(|tx| tx.outbox_holds()).unwrap();

    // Installation-level `host_write` denied: every pending intent is
    // reported skipped and records a `skipped` hold.
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _e) = submit(&store, "hold-deny");
    let deny_id = insert_intent(&store, &work_id, push("work/deny"));
    let mut denied = config();
    denied.allowed_effects.host_write = false;
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let report = adapter
        .apply_outbox_bounded(&store, &denied, &mut || NOW, None, None, 10)
        .unwrap();
    assert!(report.skipped.iter().any(|s| s.action_id == deny_id));
    let recorded = holds(&store);
    let hold = recorded
        .iter()
        .find(|h| h.action_id == deny_id)
        .expect("a denied intent records its hold");
    assert_eq!(hold.kind, OutboxHoldKind::Skipped);
    assert_eq!(hold.reason, "host_write_denied");
    assert_eq!(hold.work_id, work_id);

    // The grant restored: the drain attempts the intent and the hold
    // is superseded.
    let report = adapter
        .apply_outbox_bounded(&store, &config(), &mut || NOW, None, None, 10)
        .unwrap();
    assert_eq!(report.attempted, 1, "{report:?}");
    assert!(
        holds(&store).iter().all(|h| h.action_id != deny_id),
        "an attempted intent supersedes its hold"
    );

    // The per-pass bound: the untouched remainder records a
    // `deferred` hold naming the bound that stopped the pass.
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _e) = submit(&store, "hold-bound");
    let first_id = insert_intent(&store, &work_id, push("work/b1"));
    let deferred_id = insert_intent(&store, &work_id, push("work/b2"));
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let report = adapter
        .apply_outbox_bounded(&store, &config(), &mut || NOW, None, None, 1)
        .unwrap();
    assert_eq!(report.deferred, vec![deferred_id.clone()]);
    let hold = holds(&store)
        .into_iter()
        .find(|h| h.action_id == deferred_id)
        .expect("a deferred intent records its hold");
    assert_eq!(hold.kind, OutboxHoldKind::Deferred);
    assert_eq!(hold.reason, "max_items");
    // The attempted intent records no hold.
    assert!(
        store
            .transact(|tx| tx.outbox_holds())
            .unwrap()
            .iter()
            .all(|h| h.action_id != first_id),
        "a drained intent holds no record"
    );

    // A credential-blocked intent stays pending and re-records its
    // hold each pass: `since_seq` is preserved across re-records while
    // `last_seen_seq` advances — one continuously aged row.
    let store = SqliteStore::in_memory(1).unwrap();
    let mut config = config();
    config.host.actors[0].credential_ref = CredentialRef::trusted("env:TAISAN_TEST_TOKEN");
    let mut adapter = Adapter::new(InMemoryGitHub::new())
        .with_credentials(Box::new(workloop_github::fixture::CredentialBook::new()));
    let d = handle_command(
        &store,
        &config,
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "op".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "hold-cred".into(),
            body: CommandBody::Submit {
                intent: "do the thing".into(),
                sources: vec![],
                constraints: vec![],
                verification_argv: vec![],
                verification_writable_paths: vec![],
            },
        },
        NOW,
    )
    .unwrap();
    let CommandDecision::Accepted { work_id, .. } = d else {
        panic!("submit: {d:?}")
    };
    let work_id = work_id.unwrap();
    let push_id = insert_intent(&store, &work_id, push("work/hold-cred"));
    let report = adapter
        .apply_outbox_bounded(&store, &config, &mut || NOW, None, None, 10)
        .unwrap();
    assert!(
        report
            .credential_blocked
            .iter()
            .any(|b| b.action_id == push_id),
        "{report:?}"
    );
    let first = holds(&store)
        .into_iter()
        .find(|h| h.action_id == push_id)
        .expect("a blocked intent records its hold");
    assert_eq!(first.kind, OutboxHoldKind::CredentialBlocked);
    assert_eq!(first.reason, "credential.unresolvable");
    let report = adapter
        .apply_outbox_bounded(&store, &config, &mut || NOW, None, None, 10)
        .unwrap();
    assert!(
        report
            .credential_blocked
            .iter()
            .any(|b| b.action_id == push_id),
        "{report:?}"
    );
    let second = holds(&store)
        .into_iter()
        .find(|h| h.action_id == push_id)
        .unwrap();
    assert_eq!(second.since_seq, first.since_seq);
    assert!(second.last_seen_seq > first.last_seen_seq);
}

/// Round-6 finding: at-least-once dedup outranks the dead-lane gate —
/// a redelivery of a `ChangeHead` webhook recorded before the merge
/// answers `Duplicate`, never `Rejected`: the recorded row is the
/// replay's proof. A first-time head delivery post-merge stays
/// refused dead-lane.
#[test]
fn a_prerecorded_head_delivery_deduplicates_after_the_merge() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (_work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "dedup-mrg");
    let delivery = WebhookDelivery {
        event_id: "head-delivery-pre-merge".into(),
        emitted_at: NOW,
        fact: WebhookFact::ChangeHead {
            change: change.clone(),
            head: rev("pre-merge-head"),
        },
    };
    assert_eq!(
        adapter
            .deliver_webhook(&store, &config, &delivery, NOW)
            .unwrap(),
        IngestReceipt::Recorded
    );

    adapter
        .client_mut()
        .set_pull_merged(&repo(), change.change_request.as_str());

    // The identical redelivery deduplicates — the merge must not
    // turn a replay of recorded evidence into a rejection.
    let receipt = adapter
        .deliver_webhook(&store, &config, &delivery, NOW + 10)
        .unwrap();
    assert_eq!(
        receipt,
        IngestReceipt::Duplicate,
        "a replay of the recorded delivery deduplicates"
    );

    // A first-time head delivery stays refused dead-lane.
    let fresh = adapter
        .deliver_webhook(
            &store,
            &config,
            &WebhookDelivery {
                event_id: "fresh-head-post-merge".into(),
                emitted_at: NOW + 10,
                fact: WebhookFact::ChangeHead {
                    change: change.clone(),
                    head: rev("post-merge-head"),
                },
            },
            NOW + 10,
        )
        .unwrap();
    assert!(
        matches!(fresh, IngestReceipt::Rejected(_)),
        "a first-time post-merge head stays refused: {fresh:?}"
    );
}

/// Round-9 finding: the dead-lane gate fails closed — a transient
/// pull read error aborts the delivery instead of swallowing the
/// read and ingesting a head it cannot prove live. Nothing is
/// recorded, so the retried delivery can prove the lane then.
#[test]
fn a_failed_pull_read_refuses_the_delivery_instead_of_failing_open() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (_work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "rd-fail");
    adapter.client_mut().lose_response("read_pull");

    let delivery = WebhookDelivery {
        event_id: "head-during-outage".into(),
        emitted_at: NOW,
        fact: WebhookFact::ChangeHead {
            change: change.clone(),
            head: rev("outage-head"),
        },
    };
    assert!(
        adapter
            .deliver_webhook(&store, &config, &delivery, NOW)
            .is_err(),
        "a read failure surfaces as an error, never a silent ingest"
    );
    let recorded = store
        .transact(|tx| {
            tx.observation_for_delivery(&DeliveryId {
                scope: DeliveryScope::Host {
                    host: change.repository.host.clone(),
                },
                source: "github.webhook".into(),
                event_id: delivery.event_id.clone(),
            })
        })
        .unwrap();
    assert!(
        recorded.is_none(),
        "the delivery recorded nothing: {recorded:?}"
    );

    // Once the host answers again, the same delivery records
    // normally — the error path minted no durable refusal.
    let receipt = adapter
        .deliver_webhook(&store, &config, &delivery, NOW + 10)
        .unwrap();
    assert!(
        matches!(receipt, IngestReceipt::Recorded),
        "the retry ingests: {receipt:?}"
    );

    // A definite refusal (pull not found) aborts the same way —
    // the gate fails closed on every read_pull error class, not
    // just transient loss. The adopted lane binds `change()` (cr-1)
    // but the host never carried that pull — read_pull refuses.
    let (_adopted, _adopted_eid) = adopt(&store, "k-adopt-nopull", 'a');
    let refused = WebhookDelivery {
        event_id: "head-while-refused".into(),
        emitted_at: NOW + 20,
        fact: WebhookFact::ChangeHead {
            change: ChangeRequestRef {
                repository: repo(),
                change_request: ChangeRequestId::trusted("cr-1"),
                display_number: Some(1),
            },
            head: rev("refused-head"),
        },
    };
    assert!(
        adapter
            .deliver_webhook(&store, &config, &refused, NOW + 20)
            .is_err(),
        "a refused pull read aborts too — never a silent ingest"
    );
    let recorded = store
        .transact(|tx| {
            tx.observation_for_delivery(&DeliveryId {
                scope: DeliveryScope::Host {
                    host: repo().host.clone(),
                },
                source: "github.webhook".into(),
                event_id: refused.event_id.clone(),
            })
        })
        .unwrap();
    assert!(
        recorded.is_none(),
        "the refused delivery recorded nothing: {recorded:?}"
    );
}
