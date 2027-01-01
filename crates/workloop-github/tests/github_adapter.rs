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

fn reviewer() -> HostActorRef {
    HostActorRef {
        host: host(),
        actor: HostActorId::trusted("review-agent"),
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
    submit_with(store, &config(), key)
}

fn submit_with(store: &SqliteStore, config: &WorkloopConfig, key: &str) -> (WorkId, ExecutionId) {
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

fn insert_intent_as(
    store: &SqliteStore,
    work_id: &WorkId,
    role: ActorRole,
    actor: &HostActorRef,
    action: HostAction,
) -> String {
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
                    role,
                    actor: actor.clone(),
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
    // Default test identity: the publication actor on the test host,
    // so host-reported write attribution matches the bound actor.
    adapter.client_mut().set_host_instance("test-host");
    adapter.client_mut().set_viewer("pub-agent");
    let (work_id, _eid) = submit_with(store, config, key);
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
    gh.set_host_instance("test-host");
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

/// `viewer()` answers for the transport's own configured host, never
/// the intent's pinned host: a login proven on `ghe.example.com` must
/// not stand in for the `test-host` bound actor even when the slug
/// matches. The ambient binding arm blocks `credential.actor_mismatch`
/// and — when no credential book is installed — the write gate refuses
/// and the receipt attests the proven host, never the pinned one.
#[test]
fn a_viewer_login_proven_on_a_foreign_host_never_stands_in_for_the_bound_actor() {
    let store = SqliteStore::in_memory(1).unwrap();

    // Ambient binding arm: the `default` slot's login is proven on
    // the transport's configured host, which is not the host the
    // intent binds — the gate refuses before any remote call.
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
            idempotency_key: "viewer-foreign-host".into(),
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
    gh.set_host_instance("ghe.example.com");
    gh.set_viewer("pub-agent");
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
            .any(|b| { b.action_id == action_id && b.code == "credential.actor_mismatch" }),
        "a login proven on another host never binds: {report:?}"
    );
    assert!(
        adapter.client().writes().is_empty(),
        "no write executed under a foreign-host identity: {:?}",
        adapter.client().writes()
    );

    // Write-gate arm: with no credential book, the same comparison
    // runs before the guarded write — the intent holds
    // `unknown{actor_mismatch}` and the receipt records the proven
    // actor, host included.
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("ghe.example.com");
    gh.set_viewer("pub-agent");
    let mut adapter = Adapter::new(gh);
    let action_id = insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "work/w2".into(),
            produced: rev("head-2"),
            expected_prior: None,
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert!(
        adapter.client().writes().is_empty(),
        "no write executed under a foreign-host identity: {:?}",
        adapter.client().writes()
    );
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Unknown {
            reason: "actor_mismatch".into()
        }
    );
    let authenticated = store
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
        authenticated,
        Some(HostActorRef {
            host: HostInstanceId::trusted("ghe.example.com"),
            actor: HostActorId::trusted("pub-agent"),
        }),
        "the receipt attests the host the transport proved"
    );
}

/// A named credential is provable only on the host it belongs to: a
/// seat pinned to `test-host` presented to a transport serving
/// `ghe.example.com` is not recognized — the same answer the real
/// host's `api user` gives a foreign token. The bind fails closed
/// (`credential.unresolvable`), no write runs, and the intent holds
/// pending for repair.
#[test]
fn a_named_credential_proven_on_a_foreign_host_never_binds() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut config = config();
    config.host.actors[0].credential_ref = CredentialRef::trusted("env:TAISAN_TEST_TOKEN");
    let mut book = workloop_github::fixture::CredentialBook::new();
    book.seat_env("TAISAN_TEST_TOKEN", "tok-bound");
    let mut adapter = Adapter::new(InMemoryGitHub::new()).with_credentials(Box::new(book));
    adapter.client_mut().set_host_instance("ghe.example.com");
    // The seat still names `test-host`: the token is a `test-host`
    // credential, so this transport cannot attest it.
    adapter
        .client_mut()
        .seat_credential("tok-bound", publisher());
    let work_id = {
        let d = handle_command(
            &store,
            &config,
            &CommandRequest {
                actor: Actor {
                    kind: ActorKind::Human,
                    external_id: "op".into(),
                },
                origin: Origin("cli".into()),
                idempotency_key: "cred-foreign-host".into(),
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
    let push_id = insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "work/foreign-host".into(),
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
            .any(|b| b.action_id == push_id && b.code == "credential.unresolvable"),
        "a credential the served host does not recognize never binds: {report:?}"
    );
    assert!(
        adapter.client().writes().is_empty(),
        "no write executed under a foreign-host credential: {:?}",
        adapter.client().writes()
    );
    assert!(
        matches!(intent_status(&store, &push_id), HostActionStatus::Pending),
        "a blocked intent stays pending for repair"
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

/// #831: a delayed webhook keeps the event's older timestamp as
/// evidence rank (`observed_unix_seconds`) but anchors human-wait
/// state at the processing/delivery time — a delayed check failure
/// pauses with `paused_since` = delivery time, never `emitted_at`.
#[test]
fn a_delayed_webhook_anchors_human_wait_at_processing_time() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "wh-late-wait");
    adapter
        .refresh_change(&store, &config, &change, NOW)
        .unwrap();

    for (index, delivered) in [(1, NOW + 100), (2, NOW + 101)] {
        let event_id = format!("late-check-{index}");
        let delivery = WebhookDelivery {
            event_id: event_id.clone(),
            emitted_at: NOW + 10,
            fact: WebhookFact::Check {
                change: change.clone(),
                head: head.clone(),
                check_id: "ci".into(),
                producer: publisher(),
                conclusion: CheckConclusion::Failure,
            },
        };
        let receipt = adapter
            .deliver_webhook(&store, &config, &delivery, delivered)
            .unwrap();
        assert_eq!(receipt, IngestReceipt::Recorded);
        let recorded = observations(&store, &work_id);
        let webhook = recorded
            .iter()
            .find(|o| {
                o.delivery
                    .as_ref()
                    .is_some_and(|d| d.source == "github.webhook" && d.event_id == event_id)
            })
            .expect("webhook observation recorded");
        assert_eq!(
            webhook.observed_unix_seconds,
            NOW + 10,
            "evidence still ranks by the clamped event time"
        );
    }
    let execution = store
        .transact(|tx| {
            let execution = tx
                .executions_for_work(&work_id)?
                .into_iter()
                .max_by_key(|e| e.ordinal)
                .expect("execution exists");
            Ok(execution)
        })
        .unwrap();
    assert_eq!(execution.state, ExecutionState::Paused);
    assert_eq!(
        execution.paused_since_unix_seconds,
        Some(NOW + 101),
        "human-wait accounting anchors at processing time, not emitted_at"
    );
}

/// #831: out-of-order webhook deliveries must not move an existing
/// pause anchor backwards either — after a later delivery pauses the
/// Execution, an older delivery leaves `paused_since` where it was.
#[test]
fn an_out_of_order_delivery_never_backdates_paused_since() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "wh-ooo-wait");
    adapter
        .refresh_change(&store, &config, &change, NOW)
        .unwrap();
    let delivery = |event_id: &str| WebhookDelivery {
        event_id: event_id.into(),
        emitted_at: NOW + 10,
        fact: WebhookFact::Check {
            change: change.clone(),
            head: head.clone(),
            check_id: "ci".into(),
            producer: publisher(),
            conclusion: CheckConclusion::Failure,
        },
    };
    for (event_id, delivered) in [
        ("ooo-check-1", NOW + 100),
        ("ooo-check-2", NOW + 101),
        ("ooo-check-3", NOW + 90),
    ] {
        let receipt = adapter
            .deliver_webhook(&store, &config, &delivery(event_id), delivered)
            .unwrap();
        assert_eq!(receipt, IngestReceipt::Recorded);
    }
    let execution = store
        .transact(|tx| {
            Ok(tx
                .executions_for_work(&work_id)?
                .into_iter()
                .max_by_key(|e| e.ordinal)
                .expect("execution exists"))
        })
        .unwrap();
    assert_eq!(execution.state, ExecutionState::Paused);
    assert_eq!(
        execution.paused_since_unix_seconds,
        Some(NOW + 101),
        "the older delivery does not move the pause anchor backwards"
    );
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
            deadline_cut: None,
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
    adapter.client_mut().set_host_instance("test-host");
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
    // Every declared capability resolves to a contract capability and
    // has an executable transport operation behind it — #835 backs
    // the review-lane vocabulary (`review_feedback`, `thread_reply`,
    // `thread_resolve`, `mark_ready`) that `reviewer_preflight`
    // requires, so no `HostAction` settles `unsupported`.
    let declared = Adapter::declared_capabilities();
    for name in [
        "review_feedback",
        "thread_reply",
        "thread_resolve",
        "mark_ready",
        "comment_read",
    ] {
        assert!(
            declared.contains(&name),
            "{name} is declared now that the transport implements it"
        );
    }
    for name in declared {
        assert!(
            HostCapability::from_name(name).is_some(),
            "{name} resolves to a contract capability"
        );
    }
    // A declared operation drives a real write end to end: marking a
    // draft change ready flips the remote's draft bit, never an
    // explicit-unsupported settle.
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "declared-ready");
    adapter
        .client_mut()
        .set_pull_draft(&repo(), change.change_request.as_str(), true);
    let ready_id = insert_intent(
        &store,
        &work_id,
        HostAction::MarkReady {
            change: change.clone(),
            expected_head: head,
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(intent_status(&store, &ready_id), HostActionStatus::Applied);
    assert!(
        adapter
            .client()
            .writes()
            .iter()
            .any(|write| write.starts_with("mark_ready:")),
        "the ready write reached the remote"
    );
    assert_eq!(
        adapter
            .client()
            .pull(&repo(), change.change_request.as_str())
            .map(|pull| pull.draft),
        Some(Some(false)),
        "the remote reports the change ready"
    );
    // `comment_read` is backed by a concrete typed read: the transport
    // returns the stored comment rows scoped to the change request.
    adapter.client_mut().seed_issue_comment(
        &repo(),
        change.change_request.as_str(),
        "c-read-1",
        "discussion body",
        "commenter",
    );
    let comments = adapter
        .client_mut()
        .issue_comments(&repo(), &change.change_request)
        .unwrap();
    assert_eq!(comments.len(), 1);
    assert_eq!(comments[0].comment_id, "c-read-1");
    assert_eq!(comments[0].body, "discussion body");
    assert_eq!(comments[0].author, "commenter");
}

/// A head-bound review feedback write applies: the remote binds the
/// review to the exact revision it examined, and the receipt cites
/// the remote-issued review identity with a digest of the stored
/// body.
#[test]
fn review_feedback_applies_bound_to_the_examined_head() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "review-ok");
    let action_id = insert_intent(
        &store,
        &work_id,
        HostAction::PublishReviewFeedback {
            change: change.clone(),
            head: head.clone(),
            body: "feedback".into(),
            inline_comments: Vec::new(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(intent_status(&store, &action_id), HostActionStatus::Applied);
    match &intent_status_effects(&store, &action_id)[..] {
        [
            NormalizedEffectFact::ReviewPublished {
                change: seen,
                review_id,
                head: bound,
                body_digest,
                ..
            },
        ] => {
            assert_eq!(*seen, change);
            assert!(
                !review_id.is_empty(),
                "the receipt cites a remote-issued id"
            );
            assert_eq!(*bound, head);
            assert!(!body_digest.is_empty());
        }
        other => panic!("review receipt missing ReviewPublished: {other:?}"),
    }
    let stored = adapter
        .client_mut()
        .reviews(&repo(), &change.change_request)
        .unwrap();
    assert_eq!(stored.len(), 1);
    assert_eq!(
        stored[0].commit_sha, head.object,
        "bound to the examined head"
    );
    assert_eq!(stored[0].body, "feedback");
}

/// A review posted while the head moved never lands on a revision the
/// receipt cannot attest: the guarded write aborts, records the
/// failure, and surfaces the fresh head — no write reaches the remote.
#[test]
fn review_feedback_aborts_when_the_head_moved() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "review-stale");
    adapter
        .client_mut()
        .set_pull_head(&repo(), change.change_request.as_str(), "head-2");
    let action_id = insert_intent(
        &store,
        &work_id,
        HostAction::PublishReviewFeedback {
            change: change.clone(),
            head,
            body: "feedback".into(),
            inline_comments: Vec::new(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Failed {
            reason: "expected head moved".into()
        }
    );
    assert!(
        adapter
            .client_mut()
            .reviews(&repo(), &change.change_request)
            .unwrap()
            .is_empty(),
        "no review lands on the moved head"
    );
    assert!(
        observations(&store, &work_id).iter().any(|o| matches!(
            &o.fact,
            ObservationFact::ChangeHead { change: seen, head }
                if seen == &change && head.object == "head-2"
        )),
        "the fresh head is recorded"
    );
}

/// #904 shadow-verdict round: a refused inline-anchor review POST
/// degrades once to a body-only review whose body folds the intended
/// inline finding entries; a degraded review observed from the listing
/// settles the receipt as degraded too.
#[test]
fn a_refused_inline_anchor_degrades_to_one_body_only_review_and_settles_delivered() {
    let store = SqliteStore::in_memory(1).unwrap();
    let cfg = config();
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    let mut adapter = Adapter::new(gh);
    let (work_id, change, head) =
        push_and_open(&mut adapter, &store, &cfg, "review-inline-degrade");
    adapter.client_mut().set_viewer("review-agent");
    let comment = workloop_core::publication::InlineReviewComment {
        path: "src/a.rs".into(),
        line: 12,
        body: "finding body".into(),
    };
    let action_id = insert_intent_as(
        &store,
        &work_id,
        ActorRole::Review,
        &reviewer(),
        HostAction::PublishReviewFeedback {
            change: change.clone(),
            head: head.clone(),
            body: "summary body".into(),
            inline_comments: vec![comment.clone()],
        },
    );
    adapter.client_mut().refuse_next(
        "publish_review",
        "Validation Failed: line must be part of the diff",
    );
    adapter.apply_outbox(&store, &cfg, NOW).unwrap();
    assert_eq!(intent_status(&store, &action_id), HostActionStatus::Applied);
    let reviews = adapter
        .client_mut()
        .reviews(&repo(), &change.change_request)
        .unwrap();
    assert_eq!(reviews.len(), 1, "one body-only degraded review posts");
    let degraded = workloop_core::publication::degraded_review_body(
        "summary body",
        std::slice::from_ref(&comment),
    );
    assert_eq!(reviews[0].body, degraded);
    assert!(
        reviews[0]
            .body
            .contains("Findings not posted inline (host rejected the inline anchors):")
    );
    assert!(reviews[0].body.contains("finding body"));
    assert_eq!(
        adapter
            .client()
            .stored_review_comments(&reviews[0].review_id),
        Some(&[][..]),
        "the degraded retry attaches no inline comments"
    );
    match &intent_status_effects(&store, &action_id)[..] {
        [
            NormalizedEffectFact::ReviewPublished {
                body_digest,
                comments_digest,
                comments_degraded,
                ..
            },
        ] => {
            assert!(*comments_degraded);
            assert_eq!(*comments_digest, None);
            let expected = sha256_hex(
                "review-v1",
                &canonical_json(&serde_json::json!({ "body": degraded })),
            );
            assert_eq!(*body_digest, expected);
        }
        other => panic!("degraded review receipt missing ReviewPublished: {other:?}"),
    }
    assert_eq!(
        adapter
            .client()
            .writes()
            .iter()
            .filter(|w| w.starts_with("publish_review_feedback:"))
            .count(),
        1,
        "the refused first call had no effect; only the degraded retry wrote"
    );

    // The degraded body is also identifiable from the listing: a lost
    // response reconciles applied with comments_degraded=true and no
    // second write.
    let (work2, change2, head2) = push_and_open(&mut adapter, &store, &cfg, "review-degraded-list");
    adapter.client_mut().set_viewer("review-agent");
    adapter.client_mut().seed_review_with_body(
        &repo(),
        change2.change_request.as_str(),
        "rv-degraded",
        &head2.object,
        "review-agent",
        &degraded,
    );
    let writes_before = adapter.client().writes().len();
    let reconcile_id = insert_intent_as(
        &store,
        &work2,
        ActorRole::Review,
        &reviewer(),
        HostAction::PublishReviewFeedback {
            change: change2,
            head: head2,
            body: "summary body".into(),
            inline_comments: vec![comment],
        },
    );
    adapter.apply_outbox(&store, &cfg, NOW + 10).unwrap();
    assert_eq!(
        intent_status(&store, &reconcile_id),
        HostActionStatus::Applied
    );
    assert_eq!(adapter.client().writes().len(), writes_before);
    assert!(matches!(
        &intent_status_effects(&store, &reconcile_id)[..],
        [NormalizedEffectFact::ReviewPublished {
            comments_degraded: true,
            ..
        }]
    ));
}

/// #904 shadow-verdict round: the receipt's comments digest is derived
/// from the inline comments actually observed on the remote review —
/// never recomputed from the intent payload. A body/head/author match
/// whose observed comments are missing or different never settles.
#[test]
fn review_receipt_comments_digest_observes_remote_inline_comments_and_rejects_mismatch() {
    let store = SqliteStore::in_memory(1).unwrap();
    let cfg = config();
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    let mut adapter = Adapter::new(gh);
    let comment = workloop_core::publication::InlineReviewComment {
        path: "src/a.rs".into(),
        line: 12,
        body: "finding body".into(),
    };
    let expected_digest =
        workloop_core::publication::review_comments_digest(std::slice::from_ref(&comment));

    // Post-write path: the adapter reads the posted review's findings back
    // and binds the observed digest.
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &cfg, "review-observed-post");
    adapter.client_mut().set_viewer("review-agent");
    let post_id = insert_intent_as(
        &store,
        &work_id,
        ActorRole::Review,
        &reviewer(),
        HostAction::PublishReviewFeedback {
            change: change.clone(),
            head: head.clone(),
            body: "summary body".into(),
            inline_comments: vec![comment.clone()],
        },
    );
    adapter.apply_outbox(&store, &cfg, NOW).unwrap();
    assert_eq!(intent_status(&store, &post_id), HostActionStatus::Applied);
    match &intent_status_effects(&store, &post_id)[..] {
        [
            NormalizedEffectFact::ReviewPublished {
                comments_digest,
                comments_degraded,
                ..
            },
        ] => {
            assert!(!*comments_degraded);
            assert_eq!(comments_digest.as_deref(), Some(expected_digest.as_str()));
        }
        other => panic!("observed review receipt missing ReviewPublished: {other:?}"),
    }

    // Lost-response reconcile path observes the same comments and binds
    // the same digest.
    let (work2, change2, head2) = push_and_open(&mut adapter, &store, &cfg, "review-observed-lost");
    adapter.client_mut().set_viewer("review-agent");
    let lost_id = insert_intent_as(
        &store,
        &work2,
        ActorRole::Review,
        &reviewer(),
        HostAction::PublishReviewFeedback {
            change: change2,
            head: head2,
            body: "summary body".into(),
            inline_comments: vec![comment.clone()],
        },
    );
    adapter.client_mut().lose_response("publish_review");
    adapter.apply_outbox(&store, &cfg, NOW + 10).unwrap();
    assert!(matches!(
        intent_status(&store, &lost_id),
        HostActionStatus::Unknown { .. }
    ));
    let resolved = adapter
        .reconcile_outstanding(&store, &cfg, NOW + 20)
        .unwrap();
    assert_eq!(resolved, vec![lost_id.clone()]);
    match &intent_status_effects(&store, &lost_id)[..] {
        [
            NormalizedEffectFact::ReviewPublished {
                comments_digest,
                comments_degraded,
                ..
            },
        ] => {
            assert!(!*comments_degraded);
            assert_eq!(comments_digest.as_deref(), Some(expected_digest.as_str()));
        }
        other => panic!("reconciled review receipt missing ReviewPublished: {other:?}"),
    }

    // A same-actor, same-body, bound-head review whose observed inline
    // comments are missing never settles the intent and authorizes no
    // second write.
    let (work3, change3, head3) = push_and_open(&mut adapter, &store, &cfg, "review-observed-miss");
    adapter.client_mut().set_viewer("review-agent");
    adapter.client_mut().seed_review_with_body(
        &repo(),
        change3.change_request.as_str(),
        "rv-no-comments",
        &head3.object,
        "review-agent",
        "summary body",
    );
    let mismatch_id = insert_intent_as(
        &store,
        &work3,
        ActorRole::Review,
        &reviewer(),
        HostAction::PublishReviewFeedback {
            change: change3,
            head: head3,
            body: "summary body".into(),
            inline_comments: vec![comment],
        },
    );
    let writes_before = adapter.client().writes().len();
    adapter.apply_outbox(&store, &cfg, NOW + 30).unwrap();
    assert_eq!(
        intent_status(&store, &mismatch_id),
        HostActionStatus::Pending,
        "a body-identical review with missing inline comments never settles"
    );
    assert_eq!(
        adapter.client().writes().len(),
        writes_before,
        "an indeterminate comment observation authorizes no blind second write"
    );
}

/// #904 shadow-verdict review round: when the degraded body-only retry
/// is also refused, the vehicle settles a definite `failed` receipt
/// with both refusal reasons — never `unknown`, never a second write.
#[test]
fn a_refused_degraded_retry_fails_with_combined_reason_and_never_settles() {
    let store = SqliteStore::in_memory(1).unwrap();
    let cfg = config();
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    let mut adapter = Adapter::new(gh);
    let (work_id, change, head) =
        push_and_open(&mut adapter, &store, &cfg, "review-degrade-refused");
    adapter.client_mut().set_viewer("review-agent");
    let comment = workloop_core::publication::InlineReviewComment {
        path: "src/a.rs".into(),
        line: 12,
        body: "finding body".into(),
    };
    let change_id = change.change_request.as_str().to_string();
    let action_id = insert_intent_as(
        &store,
        &work_id,
        ActorRole::Review,
        &reviewer(),
        HostAction::PublishReviewFeedback {
            change,
            head,
            body: "summary body".into(),
            inline_comments: vec![comment],
        },
    );
    adapter.client_mut().refuse_next(
        "publish_review",
        "Validation Failed: line must be part of the diff",
    );
    adapter.client_mut().fail_after(
        "publish_review",
        1,
        ApiError::Refused {
            reason: "second refusal".into(),
        },
    );
    let writes_before = adapter.client().writes().len();
    adapter.apply_outbox(&store, &cfg, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Failed {
            reason: "Validation Failed: line must be part of the diff; degraded body-only retry refused: second refusal".into()
        },
        "a second definite refusal is Failed, never Unknown"
    );
    assert_eq!(adapter.client().writes().len(), writes_before);
    assert!(
        adapter
            .client_mut()
            .reviews(&repo(), &ChangeRequestId::trusted(&change_id))
            .unwrap()
            .is_empty()
    );
}

/// #904 shadow-verdict review on af0d2e2cd3: post-write verification
/// observes the posted review's inline comments even when the intent's
/// payload is empty, so a review that actually carries inline comments
/// never settles `applied` with `comments_digest: None`.
#[test]
fn empty_payload_review_receipt_observes_extra_remote_inline_comments() {
    let store = SqliteStore::in_memory(1).unwrap();
    let cfg = config();
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    let mut adapter = Adapter::new(gh);
    let (work, change, head) = push_and_open(&mut adapter, &store, &cfg, "review-empty-extra");
    adapter.client_mut().set_viewer("review-agent");
    adapter
        .client_mut()
        .tamper_next_published_review_comments(vec![
            workloop_core::publication::InlineReviewComment {
                path: "src/a.rs".into(),
                line: 12,
                body: "unexpected inline comment".into(),
            },
        ]);
    let id = insert_intent_as(
        &store,
        &work,
        ActorRole::Review,
        &reviewer(),
        HostAction::PublishReviewFeedback {
            change,
            head,
            body: "summary body".into(),
            inline_comments: Vec::new(),
        },
    );
    adapter.apply_outbox(&store, &cfg, NOW).unwrap();
    assert!(
        matches!(intent_status(&store, &id), HostActionStatus::Unknown { .. }),
        "an empty-payload intent whose posted review carries inline comments stays Unknown"
    );
    assert_eq!(
        adapter
            .client()
            .writes()
            .iter()
            .filter(|w| w.starts_with("publish_review_feedback:"))
            .count(),
        1,
        "only the single review POST happened"
    );
}

/// #904 shadow-verdict review round: observed inline comments that are
/// mutated or carry an extra entry never settle either the reconcile or
/// post-write path.
#[test]
fn review_receipt_rejects_mutated_and_extra_observed_inline_comments() {
    let store = SqliteStore::in_memory(1).unwrap();
    let cfg = config();
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    let mut adapter = Adapter::new(gh);
    let comment = workloop_core::publication::InlineReviewComment {
        path: "src/a.rs".into(),
        line: 12,
        body: "finding body".into(),
    };

    // Reconcile: same review id carries a mutated body at the anchor.
    let (work, change, head) = push_and_open(&mut adapter, &store, &cfg, "review-observed-mutated");
    adapter.client_mut().set_viewer("review-agent");
    adapter.client_mut().seed_review_with_body(
        &repo(),
        change.change_request.as_str(),
        "rv-mutated",
        &head.object,
        "review-agent",
        "summary body",
    );
    adapter.client_mut().seed_review_finding_at(
        &repo(),
        change.change_request.as_str(),
        "rv-mutated",
        &head.object,
        "src/a.rs",
        12,
        "mutated body",
    );
    let mutated_id = insert_intent_as(
        &store,
        &work,
        ActorRole::Review,
        &reviewer(),
        HostAction::PublishReviewFeedback {
            change,
            head,
            body: "summary body".into(),
            inline_comments: vec![comment.clone()],
        },
    );
    let writes_before = adapter.client().writes().len();
    adapter.apply_outbox(&store, &cfg, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &mutated_id),
        HostActionStatus::Pending
    );
    assert_eq!(adapter.client().writes().len(), writes_before);

    // Reconcile: the review carries the expected comment plus an extra one.
    let (work, change, head) = push_and_open(&mut adapter, &store, &cfg, "review-observed-extra");
    adapter.client_mut().set_viewer("review-agent");
    adapter.client_mut().seed_review_with_body(
        &repo(),
        change.change_request.as_str(),
        "rv-extra",
        &head.object,
        "review-agent",
        "summary body",
    );
    adapter.client_mut().seed_review_finding_at(
        &repo(),
        change.change_request.as_str(),
        "rv-extra",
        &head.object,
        "src/a.rs",
        12,
        "finding body",
    );
    adapter.client_mut().seed_review_finding_at(
        &repo(),
        change.change_request.as_str(),
        "rv-extra",
        &head.object,
        "src/b.rs",
        20,
        "extra body",
    );
    let extra_id = insert_intent_as(
        &store,
        &work,
        ActorRole::Review,
        &reviewer(),
        HostAction::PublishReviewFeedback {
            change,
            head,
            body: "summary body".into(),
            inline_comments: vec![comment.clone()],
        },
    );
    let writes_before = adapter.client().writes().len();
    adapter.apply_outbox(&store, &cfg, NOW + 10).unwrap();
    assert_eq!(intent_status(&store, &extra_id), HostActionStatus::Pending);
    assert_eq!(adapter.client().writes().len(), writes_before);

    // Post-write: the review POST succeeds but the host stores a mutated
    // observed comment — the receipt stays Unknown, not Applied.
    let (work, change, head) = push_and_open(&mut adapter, &store, &cfg, "review-observed-tamper");
    adapter.client_mut().set_viewer("review-agent");
    adapter
        .client_mut()
        .tamper_next_published_review_comments(vec![
            workloop_core::publication::InlineReviewComment {
                path: "src/a.rs".into(),
                line: 12,
                body: "mutated body".into(),
            },
        ]);
    let tamper_id = insert_intent_as(
        &store,
        &work,
        ActorRole::Review,
        &reviewer(),
        HostAction::PublishReviewFeedback {
            change,
            head,
            body: "summary body".into(),
            inline_comments: vec![comment],
        },
    );
    adapter.apply_outbox(&store, &cfg, NOW + 20).unwrap();
    assert!(
        matches!(
            intent_status(&store, &tamper_id),
            HostActionStatus::Unknown { .. }
        ),
        "a post-write observed-comment mismatch stays Unknown"
    );
    assert_eq!(
        adapter
            .client()
            .writes()
            .iter()
            .filter(|w| w.starts_with("publish_review_feedback:"))
            .count(),
        1,
        "only the tamper path published one review POST"
    );
}

/// #904 shadow-verdict round 2: a head move between the refused inline
/// POST and the degraded body-only retry aborts the retry with the
/// fresh ChangeHead instead of posting on the superseded revision.
#[test]
fn a_degraded_retry_aborts_when_head_moves_after_inline_refusal() {
    let store = SqliteStore::in_memory(1).unwrap();
    let cfg = config();
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    let mut adapter = Adapter::new(gh);
    let (work_id, change, head) =
        push_and_open(&mut adapter, &store, &cfg, "review-degrade-headmove");
    adapter.client_mut().set_viewer("review-agent");
    let change_id = change.change_request.as_str().to_string();
    let comment = workloop_core::publication::InlineReviewComment {
        path: "src/a.rs".into(),
        line: 12,
        body: "finding body".into(),
    };
    let action_id = insert_intent_as(
        &store,
        &work_id,
        ActorRole::Review,
        &reviewer(),
        HostAction::PublishReviewFeedback {
            change,
            head,
            body: "summary body".into(),
            inline_comments: vec![comment],
        },
    );
    adapter.client_mut().refuse_next(
        "publish_review",
        "Validation Failed: line must be part of the diff",
    );
    adapter
        .client_mut()
        .move_head_after_next_publish_refusal("head-2");
    let writes_before = adapter.client().writes().len();
    adapter.apply_outbox(&store, &cfg, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Failed {
            reason: "expected head moved".into()
        },
        "the degraded retry re-reads the head and aborts when it moved"
    );
    assert_eq!(
        adapter.client().writes().len(),
        writes_before,
        "no degraded retry write lands on the moved head"
    );
    assert!(
        adapter
            .client_mut()
            .reviews(&repo(), &ChangeRequestId::trusted(&change_id))
            .unwrap()
            .is_empty()
    );
    assert!(observations(&store, &work_id).iter().any(|o| matches!(
        &o.fact,
        ObservationFact::ChangeHead { change: seen, head }
            if seen.change_request.as_str() == change_id && head.object == "head-2"
    )));
}

/// #904 shadow-verdict round 2: the observed-comment read itself is
/// fail-closed; replies on the review thread do not count as extra
/// observed comments; a degraded review carrying a stray inline comment
/// never settles.
#[test]
fn review_receipt_observed_read_failure_and_stray_degraded_comment_never_settle() {
    let store = SqliteStore::in_memory(1).unwrap();
    let cfg = config();
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    let mut adapter = Adapter::new(gh);
    let comment = workloop_core::publication::InlineReviewComment {
        path: "src/a.rs".into(),
        line: 12,
        body: "finding body".into(),
    };
    let inline_intent =
        |change: ChangeRequestRef, head: CommitRevision| HostAction::PublishReviewFeedback {
            change,
            head,
            body: "summary body".into(),
            inline_comments: vec![comment.clone()],
        };

    // Post-write findings read refused: the review POST landed, but the
    // receipt stays Unknown because the observed comments are unproven.
    let (work, change, head) = push_and_open(&mut adapter, &store, &cfg, "observed-read-refused");
    adapter.client_mut().set_viewer("review-agent");
    let refused_id = insert_intent_as(
        &store,
        &work,
        ActorRole::Review,
        &reviewer(),
        inline_intent(change, head),
    );
    adapter
        .client_mut()
        .refuse_next("review_findings", "FORBIDDEN");
    let writes_before = adapter.client().writes().len();
    adapter.apply_outbox(&store, &cfg, NOW).unwrap();
    assert!(
        matches!(
            intent_status(&store, &refused_id),
            HostActionStatus::Unknown { .. }
        ),
        "a refused observed-comments read keeps the receipt Unknown"
    );
    assert_eq!(adapter.client().writes().len(), writes_before + 1);

    // Post-write findings read lost/unknown: same fail-closed result.
    let (work, change, head) = push_and_open(&mut adapter, &store, &cfg, "observed-read-lost");
    adapter.client_mut().set_viewer("review-agent");
    let lost_id = insert_intent_as(
        &store,
        &work,
        ActorRole::Review,
        &reviewer(),
        inline_intent(change, head),
    );
    adapter.client_mut().lose_response("review_findings");
    adapter.apply_outbox(&store, &cfg, NOW + 10).unwrap();
    assert!(
        matches!(
            intent_status(&store, &lost_id),
            HostActionStatus::Unknown { .. }
        ),
        "an unknown observed-comments read keeps the receipt Unknown"
    );

    // A human reply on the review thread is not an extra observed
    // comment: reconcile still adopts the review with the expected one.
    let (work, change, head) = push_and_open(&mut adapter, &store, &cfg, "observed-thread-reply");
    adapter.client_mut().set_viewer("review-agent");
    adapter.client_mut().seed_review_with_body(
        &repo(),
        change.change_request.as_str(),
        "rv-reply",
        &head.object,
        "review-agent",
        "summary body",
    );
    adapter.client_mut().seed_review_finding_at(
        &repo(),
        change.change_request.as_str(),
        "rv-reply",
        &head.object,
        "src/a.rs",
        12,
        "finding body",
    );
    adapter.client_mut().seed_review_reply_at(
        &repo(),
        change.change_request.as_str(),
        "rv-reply",
        &head.object,
        "src/a.rs",
        12,
        "reply from reviewer",
    );
    let reply_id = insert_intent_as(
        &store,
        &work,
        ActorRole::Review,
        &reviewer(),
        inline_intent(change, head),
    );
    let writes_before = adapter.client().writes().len();
    adapter.apply_outbox(&store, &cfg, NOW + 20).unwrap();
    assert_eq!(intent_status(&store, &reply_id), HostActionStatus::Applied);
    assert_eq!(adapter.client().writes().len(), writes_before);

    // A degraded body carrying a stray inline comment is not a degraded
    // delivery: reconcile stays indeterminate and issues no second write.
    let (work, change, head) = push_and_open(&mut adapter, &store, &cfg, "degraded-stray");
    adapter.client_mut().set_viewer("review-agent");
    let degraded = workloop_core::publication::degraded_review_body(
        "summary body",
        std::slice::from_ref(&comment),
    );
    adapter.client_mut().seed_review_with_body(
        &repo(),
        change.change_request.as_str(),
        "rv-stray",
        &head.object,
        "review-agent",
        &degraded,
    );
    adapter.client_mut().seed_review_finding_at(
        &repo(),
        change.change_request.as_str(),
        "rv-stray",
        &head.object,
        "src/a.rs",
        12,
        "finding body",
    );
    let stray_id = insert_intent_as(
        &store,
        &work,
        ActorRole::Review,
        &reviewer(),
        inline_intent(change, head),
    );
    let writes_before = adapter.client().writes().len();
    adapter.apply_outbox(&store, &cfg, NOW + 30).unwrap();
    assert_eq!(intent_status(&store, &stray_id), HostActionStatus::Pending);
    assert_eq!(adapter.client().writes().len(), writes_before);
}

/// The lost-response reconcile for review feedback: `publish_review`
/// landed but its response died — the intent stays `unknown` until
/// the listing read finds the review bound to the recorded head and
/// settles `applied` with the read-back receipt.
#[test]
fn a_lost_review_response_reconciles_from_the_listing() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    gh.set_viewer("pub-agent");
    let mut adapter = Adapter::new(gh);
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "review-lost");
    let action_id = insert_intent(
        &store,
        &work_id,
        HostAction::PublishReviewFeedback {
            change: change.clone(),
            head: head.clone(),
            body: "feedback".into(),
            inline_comments: Vec::new(),
        },
    );
    adapter.client_mut().lose_response("publish_review");
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert!(
        matches!(
            intent_status(&store, &action_id),
            HostActionStatus::Unknown { .. }
        ),
        "the landed write with a lost response stays outstanding"
    );
    assert_eq!(
        adapter
            .client_mut()
            .reviews(&repo(), &change.change_request)
            .unwrap()
            .len(),
        1,
        "the write landed despite the lost response"
    );
    let resolved = adapter
        .reconcile_outstanding(&store, &config, NOW + 10)
        .unwrap();
    assert_eq!(resolved, vec![action_id.clone()]);
    assert_eq!(intent_status(&store, &action_id), HostActionStatus::Applied);
    match &intent_status_effects(&store, &action_id)[..] {
        [NormalizedEffectFact::ReviewPublished { head: bound, .. }] => {
            assert_eq!(*bound, head);
        }
        other => panic!("reconcile receipt missing ReviewPublished: {other:?}"),
    }
}

/// The reconcile listing identifies the effect by (body, bound head):
/// a body-identical review on another head is not this intent's write
/// — the pending intent proceeds to its own guarded write — and two
/// matching reviews on the bound head are undecidable, never adopted.
#[test]
fn review_feedback_reconcile_identifies_by_body_and_head() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "review-id");
    // Somebody else's body-identical review on a different head does
    // not settle the intent — the guarded write proceeds.
    adapter.client_mut().seed_changes_requested_review(
        &repo(),
        change.change_request.as_str(),
        "rv-foreign",
        "other-head",
        "other-actor",
        "feedback",
    );
    let action_id = insert_intent(
        &store,
        &work_id,
        HostAction::PublishReviewFeedback {
            change: change.clone(),
            head: head.clone(),
            body: "feedback".into(),
            inline_comments: Vec::new(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Applied,
        "a foreign-head twin never stands in for this intent's effect"
    );

    // Two matching reviews on the bound head are undecidable: the
    // intent stays pending rather than claim an effect it cannot
    // identify.
    let (work2, change2, head2) = push_and_open(&mut adapter, &store, &config, "review-dupe");
    for review_id in ["rv-a", "rv-b"] {
        adapter.client_mut().seed_changes_requested_review(
            &repo(),
            change2.change_request.as_str(),
            review_id,
            &head2.object,
            "other-actor",
            "feedback",
        );
    }
    let dupe_id = insert_intent(
        &store,
        &work2,
        HostAction::PublishReviewFeedback {
            change: change2.clone(),
            head: head2,
            body: "feedback".into(),
            inline_comments: Vec::new(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert!(
        matches!(intent_status(&store, &dupe_id), HostActionStatus::Pending),
        "an ambiguous listing never authorizes a second write"
    );
}

/// A marked reply lands on the exact thread: the stored body carries
/// the marker envelope and the receipt cites the remote-issued reply
/// identity.
#[test]
fn thread_reply_posts_a_marked_reply() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "reply-ok");
    adapter
        .client_mut()
        .add_thread(&repo(), change.change_request.as_str(), "th-1");
    let action_id = insert_intent(
        &store,
        &work_id,
        HostAction::ReplyToThread {
            change: change.clone(),
            thread_id: "th-1".into(),
            marker: "reply-marker".into(),
            body: "answered".into(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(intent_status(&store, &action_id), HostActionStatus::Applied);
    match &intent_status_effects(&store, &action_id)[..] {
        [
            NormalizedEffectFact::ReplyPosted {
                change: seen,
                thread_id,
                marker,
                reply_id,
                ..
            },
        ] => {
            assert_eq!(*seen, change);
            assert_eq!(thread_id, "th-1");
            assert_eq!(marker, "reply-marker");
            assert!(!reply_id.is_empty(), "the receipt cites a remote-issued id");
        }
        other => panic!("reply receipt missing ReplyPosted: {other:?}"),
    }
    let thread = adapter.client().thread("th-1").unwrap();
    assert_eq!(thread.comments.len(), 1);
    assert!(
        thread.comments[0].body.contains("<!-- reply-marker -->"),
        "the stored body carries the marker envelope: {:?}",
        thread.comments[0].body
    );
}

/// A reply bound to an absent or foreign thread is a definite
/// refusal — the write never reaches the remote.
#[test]
fn a_reply_on_an_unknown_thread_is_a_definite_refusal() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "reply-foreign");
    // The thread exists but belongs to another change.
    adapter
        .client_mut()
        .add_thread(&repo(), "other-change", "th-foreign");
    for thread_id in ["th-foreign", "th-absent"] {
        let action_id = insert_intent(
            &store,
            &work_id,
            HostAction::ReplyToThread {
                change: change.clone(),
                thread_id: thread_id.into(),
                marker: "m".into(),
                body: "answered".into(),
            },
        );
        adapter.apply_outbox(&store, &config, NOW).unwrap();
        assert_eq!(
            intent_status(&store, &action_id),
            HostActionStatus::Failed {
                reason: "unknown thread".into()
            },
            "{thread_id} is a definite refusal"
        );
    }
    assert!(
        !adapter
            .client()
            .writes()
            .iter()
            .any(|write| write.starts_with("thread_reply:")),
        "no reply lands on a thread the intent cannot own"
    );
}

/// The lost-response reconcile for a reply: the thread's marked
/// comment settles `applied` from the read; a thread carrying no
/// marked reply is a definite no-effect — `failed` for the bounded
/// re-drive, never a blind second post.
#[test]
fn reply_reconcile_settles_from_the_stored_thread() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    gh.set_viewer("pub-agent");
    let mut adapter = Adapter::new(gh);
    let (work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "reply-rec");
    adapter
        .client_mut()
        .add_thread(&repo(), change.change_request.as_str(), "th-1");
    adapter
        .client_mut()
        .add_thread(&repo(), change.change_request.as_str(), "th-2");

    // Landed write, lost response: the marker read settles applied.
    let landed_id = insert_intent(
        &store,
        &work_id,
        HostAction::ReplyToThread {
            change: change.clone(),
            thread_id: "th-1".into(),
            marker: "reply-marker".into(),
            body: "answered".into(),
        },
    );
    adapter.client_mut().lose_response("reply_on_thread");
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert!(matches!(
        intent_status(&store, &landed_id),
        HostActionStatus::Unknown { .. }
    ));

    // Lost before the effect: the empty thread is a definite absence.
    let absent_id = insert_intent(
        &store,
        &work_id,
        HostAction::ReplyToThread {
            change: change.clone(),
            thread_id: "th-2".into(),
            marker: "reply-marker".into(),
            body: "answered".into(),
        },
    );
    adapter.client_mut().fail_next("reply_on_thread");
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert!(matches!(
        intent_status(&store, &absent_id),
        HostActionStatus::Unknown { .. }
    ));

    let mut resolved = adapter
        .reconcile_outstanding(&store, &config, NOW + 10)
        .unwrap();
    resolved.sort();
    let mut expected = vec![landed_id.clone(), absent_id.clone()];
    expected.sort();
    assert_eq!(resolved, expected);
    assert_eq!(
        intent_status(&store, &landed_id),
        HostActionStatus::Applied,
        "the stored marked reply adopts the intent"
    );
    assert_eq!(
        intent_status(&store, &absent_id),
        HostActionStatus::Failed {
            reason: "reconciled: no reply carries the recorded marker".into()
        },
        "the empty thread is a definite no-effect"
    );
}

/// The review-lane read-back binds the host-reported author to the
/// intent: a body+head-matching review attributed to another actor
/// never settles the intent `applied` — the durable ingest records
/// `reviewer_actor_mismatch`, leaves it outstanding, and no write is
/// issued to adopt a foreign effect.
#[test]
fn foreign_authored_review_never_settles_a_review_intent() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    let mut adapter = Adapter::new(gh);
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "review-author");

    // A foreign actor posted a review with our body on our bound head.
    adapter.client_mut().seed_changes_requested_review(
        &repo(),
        change.change_request.as_str(),
        "rv-foreign",
        &head.object,
        "foreign-actor",
        "feedback",
    );
    let action_id = insert_intent_as(
        &store,
        &work_id,
        ActorRole::Review,
        &reviewer(),
        HostAction::PublishReviewFeedback {
            change: change.clone(),
            head: head.clone(),
            body: "feedback".into(),
            inline_comments: Vec::new(),
        },
    );
    let writes_before = adapter.client().writes().len();
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Unknown {
            reason: "reviewer_actor_mismatch".into()
        },
        "a foreign-attributed review never settles this intent applied"
    );
    assert_eq!(
        adapter.client().writes().len(),
        writes_before,
        "the pre-write reconcile never issues a write to adopt a foreign review"
    );

    // The unknown-reconcile pass records the same mismatch and does
    // not report the intent resolved.
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateHostActionIntent {
                action_id: action_id.clone(),
                status: HostActionStatus::Unknown {
                    reason: "response lost".into(),
                },
                authenticated_actor: None,
                effects: vec![],
            })
        })
        .unwrap();
    let resolved = adapter
        .reconcile_outstanding(&store, &config, NOW + 10)
        .unwrap();
    assert!(
        !resolved.contains(&action_id),
        "a foreign-attributed effect is not a resolved intent"
    );
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Unknown {
            reason: "reviewer_actor_mismatch".into()
        }
    );

    // The same login on the transport's configured host and the
    // intent's bound actor settles applied: attribution is the check,
    // not a blanket refusal.
    let (work2, change2, head2) = push_and_open(&mut adapter, &store, &config, "review-own");
    adapter.client_mut().seed_changes_requested_review(
        &repo(),
        change2.change_request.as_str(),
        "rv-own",
        &head2.object,
        "review-agent",
        "own feedback",
    );
    let own_id = insert_intent_as(
        &store,
        &work2,
        ActorRole::Review,
        &reviewer(),
        HostAction::PublishReviewFeedback {
            change: change2,
            head: head2,
            body: "own feedback".into(),
            inline_comments: Vec::new(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW + 20).unwrap();
    assert_eq!(
        intent_status(&store, &own_id),
        HostActionStatus::Applied,
        "the intent's own actor settles the intent from the read"
    );
}

/// The reply reconcile binds the host-reported reply author the same
/// way: a marked reply posted by another actor records
/// `reviewer_actor_mismatch` and never settles `applied`.
#[test]
fn foreign_authored_reply_never_settles_a_reply_intent() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    let mut adapter = Adapter::new(gh);
    let (work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "reply-author");
    adapter
        .client_mut()
        .add_thread(&repo(), change.change_request.as_str(), "th-1");
    // A foreign actor posted the marked reply (its own identity).
    adapter.client_mut().set_viewer("foreign-actor");
    adapter
        .client_mut()
        .reply_on_thread(&repo(), "th-1", "reply-marker", "answered")
        .unwrap();
    let action_id = insert_intent_as(
        &store,
        &work_id,
        ActorRole::Review,
        &reviewer(),
        HostAction::ReplyToThread {
            change,
            thread_id: "th-1".into(),
            marker: "reply-marker".into(),
            body: "answered".into(),
        },
    );
    let writes_before = adapter.client().writes().len();
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Unknown {
            reason: "reviewer_actor_mismatch".into()
        },
        "a foreign-attributed marked reply never settles this intent applied"
    );
    assert_eq!(
        adapter.client().writes().len(),
        writes_before,
        "no reply write is issued over the foreign-attributed one"
    );
}

/// An unattributable host-reported author (empty or invalid identity)
/// makes the effect Indeterminate: neither the pre-write reconcile nor
/// the bounded reconcile settles the intent applied or writes.
#[test]
fn unattributable_review_author_is_indeterminate_not_present() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    let mut adapter = Adapter::new(gh);
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "review-unattr");
    // The host reports an empty author for the matching review.
    adapter.client_mut().seed_changes_requested_review(
        &repo(),
        change.change_request.as_str(),
        "rv-unattr",
        &head.object,
        "",
        "feedback",
    );
    let action_id = insert_intent_as(
        &store,
        &work_id,
        ActorRole::Review,
        &reviewer(),
        HostAction::PublishReviewFeedback {
            change: change.clone(),
            head: head.clone(),
            body: "feedback".into(),
            inline_comments: Vec::new(),
        },
    );
    let writes_before = adapter.client().writes().len();
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Pending,
        "an unattributable review author never settles the pending intent"
    );
    assert_eq!(
        adapter.client().writes().len(),
        writes_before,
        "the indeterminate pre-write read never authorizes a write"
    );

    // The bounded reconcile (the driver's every-tick read) leaves an
    // unknown intent outstanding rather than applying it.
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateHostActionIntent {
                action_id: action_id.clone(),
                status: HostActionStatus::Unknown {
                    reason: "response lost".into(),
                },
                authenticated_actor: None,
                effects: vec![],
            })
        })
        .unwrap();
    adapter
        .reconcile_outbox_bounded(&store, &config, &mut || NOW + 10, None, None, usize::MAX)
        .unwrap();
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Unknown {
            reason: "the review's author is not attributable".into()
        },
        "an unattributable author stays unknown, never applied"
    );

    // The reply path applies the same rule to a control-character author.
    let (work2, change2, _head2) = push_and_open(&mut adapter, &store, &config, "reply-unattr");
    adapter
        .client_mut()
        .add_thread(&repo(), change2.change_request.as_str(), "th-u");
    adapter.client_mut().set_viewer("bad\nactor");
    adapter
        .client_mut()
        .reply_on_thread(&repo(), "th-u", "reply-marker", "answered")
        .unwrap();
    let reply_id = insert_intent_as(
        &store,
        &work2,
        ActorRole::Review,
        &reviewer(),
        HostAction::ReplyToThread {
            change: change2,
            thread_id: "th-u".into(),
            marker: "reply-marker".into(),
            body: "answered".into(),
        },
    );
    let writes_before = adapter.client().writes().len();
    adapter.apply_outbox(&store, &config, NOW + 20).unwrap();
    assert_eq!(
        intent_status(&store, &reply_id),
        HostActionStatus::Pending,
        "an invalid reply author never settles the pending intent"
    );
    assert_eq!(
        adapter.client().writes().len(),
        writes_before,
        "the indeterminate reply read never authorizes a write"
    );
}

/// A persistently foreign-attributed effect is recorded once: repeated
/// bounded/outstanding reconcile passes skip the identical mismatch
/// instead of appending a duplicate receipt every tick.
#[test]
fn foreign_attributed_effect_reconcile_appends_no_duplicate_receipt() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    let mut adapter = Adapter::new(gh);
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "review-dup-rec");
    adapter.client_mut().seed_changes_requested_review(
        &repo(),
        change.change_request.as_str(),
        "rv-foreign",
        &head.object,
        "foreign-actor",
        "feedback",
    );
    let action_id = insert_intent_as(
        &store,
        &work_id,
        ActorRole::Review,
        &reviewer(),
        HostAction::PublishReviewFeedback {
            change,
            head,
            body: "feedback".into(),
            inline_comments: Vec::new(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Unknown {
            reason: "reviewer_actor_mismatch".into()
        }
    );

    // Reset to the pre-reconcile unknown shape and let the bounded pass
    // record the mismatch once.
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateHostActionIntent {
                action_id: action_id.clone(),
                status: HostActionStatus::Unknown {
                    reason: "response lost".into(),
                },
                authenticated_actor: None,
                effects: vec![],
            })
        })
        .unwrap();
    let before = observations(&store, &work_id).len();
    adapter
        .reconcile_outbox_bounded(&store, &config, &mut || NOW + 10, None, None, usize::MAX)
        .unwrap();
    let after_first = observations(&store, &work_id).len();
    assert_eq!(
        after_first,
        before + 1,
        "the first bounded reconcile records the foreign attribution once"
    );
    adapter
        .reconcile_outbox_bounded(&store, &config, &mut || NOW + 20, None, None, usize::MAX)
        .unwrap();
    assert_eq!(
        observations(&store, &work_id).len(),
        after_first,
        "a repeated bounded reconcile appends no duplicate receipt"
    );
    let resolved = adapter
        .reconcile_outstanding(&store, &config, NOW + 30)
        .unwrap();
    assert!(!resolved.contains(&action_id));
    assert_eq!(
        observations(&store, &work_id).len(),
        after_first,
        "the outstanding reconcile appends no duplicate receipt either"
    );
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Unknown {
            reason: "reviewer_actor_mismatch".into()
        }
    );
}

/// A definite refusal of the review-lane precondition read (invalid
/// or unknown thread id, missing pull) records the promised `failed`
/// receipt — never an indeterminate skip that hides the refusal.
#[test]
fn definite_read_refusals_settle_pending_failed_and_unknown_outstanding() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "read-refusals");
    let writes_before = adapter.client().writes().len();

    // ReplyToThread: the thread read is refused as NOT_FOUND.
    let reply_id = insert_intent(
        &store,
        &work_id,
        HostAction::ReplyToThread {
            change: change.clone(),
            thread_id: "th-missing".into(),
            marker: "m".into(),
            body: "answered".into(),
        },
    );
    adapter
        .client_mut()
        .refuse_next("read_thread", "Could not resolve to a node");
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &reply_id),
        HostActionStatus::Failed {
            reason: "Could not resolve to a node".into()
        },
        "a refused thread read is a definite failed receipt"
    );

    // ResolveThread: the transport's own empty-id refusal.
    let resolve_id = insert_intent(
        &store,
        &work_id,
        HostAction::ResolveThread {
            change: change.clone(),
            thread_id: "".into(),
            head: head.clone(),
        },
    );
    adapter
        .client_mut()
        .refuse_next("read_thread", "empty thread id");
    adapter.apply_outbox(&store, &config, NOW + 1).unwrap();
    assert_eq!(
        intent_status(&store, &resolve_id),
        HostActionStatus::Failed {
            reason: "empty thread id".into()
        },
        "an empty thread id records the promised failed receipt"
    );

    // MarkReady: the pull precondition read is refused (the pull is
    // absent on the remote).
    let ready_id = insert_intent(
        &store,
        &work_id,
        HostAction::MarkReady {
            change: ChangeRequestRef {
                repository: repo(),
                change_request: ChangeRequestId::trusted("missing-change"),
                display_number: None,
            },
            expected_head: head.clone(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW + 2).unwrap();
    assert_eq!(
        intent_status(&store, &ready_id),
        HostActionStatus::Failed {
            reason: "pull request not found".into()
        },
        "a refused pull read records the promised failed receipt"
    );
    assert_eq!(
        adapter.client().writes().len(),
        writes_before,
        "no write reaches the remote after a refused precondition read"
    );

    // The unknown-intent reconcile path records the same refusal.
    let lost_id = insert_intent(
        &store,
        &work_id,
        HostAction::ReplyToThread {
            change: change.clone(),
            thread_id: "th-lost".into(),
            marker: "m".into(),
            body: "answered".into(),
        },
    );
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateHostActionIntent {
                action_id: lost_id.clone(),
                status: HostActionStatus::Unknown {
                    reason: "response lost".into(),
                },
                authenticated_actor: None,
                effects: vec![],
            })
        })
        .unwrap();
    adapter
        .client_mut()
        .refuse_next("read_thread", "Could not resolve to a node");
    let resolved = adapter
        .reconcile_outstanding(&store, &config, NOW + 3)
        .unwrap();
    assert!(
        !resolved.contains(&lost_id),
        "a refused read never settles an unknown intent terminal"
    );
    assert!(
        matches!(
            intent_status(&store, &lost_id),
            HostActionStatus::Unknown { .. }
        ),
        "a refused read does not prove the earlier write failed"
    );
}

/// A read outage (`ApiError::Unknown`) is never mistaken for a definite
/// refusal: pending intents stay pending and unknown intents stay
/// unknown across the attempt and bounded reconcile paths.
#[test]
fn unknown_read_errors_keep_intents_outstanding() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "read-outage");
    let writes_before = adapter.client().writes().len();

    // Pending attempt: an unreadable precondition read skips, never
    // fabricating a failed verdict.
    let pending_id = insert_intent(
        &store,
        &work_id,
        HostAction::ReplyToThread {
            change: change.clone(),
            thread_id: "th-1".into(),
            marker: "m".into(),
            body: "answered".into(),
        },
    );
    adapter.client_mut().fail_next("read_thread");
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &pending_id),
        HostActionStatus::Pending,
        "a read outage leaves the pending intent pending"
    );
    assert_eq!(
        adapter.client().writes().len(),
        writes_before,
        "an outage never authorizes a write"
    );

    // Unknown reconcile: the outage leaves it unknown, not failed.
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateHostActionIntent {
                action_id: pending_id.clone(),
                status: HostActionStatus::Unknown {
                    reason: "response lost".into(),
                },
                authenticated_actor: None,
                effects: vec![],
            })
        })
        .unwrap();
    adapter.client_mut().fail_next("read_thread");
    let report = adapter
        .reconcile_outbox_bounded(&store, &config, &mut || NOW + 1, None, None, usize::MAX)
        .unwrap();
    assert_eq!(report.failed, 0);
    assert!(matches!(
        intent_status(&store, &pending_id),
        HostActionStatus::Unknown { .. }
    ));
}

/// Definite refusals of every observe_effect read record the promised
/// failed receipt, including the bounded reconcile arm.
#[test]
fn definite_read_refusals_cover_all_actions_and_bounded_reconcile() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "read-refusals-all");
    let writes_before = adapter.client().writes().len();

    // PushRef: the branch read is refused.
    let push_id = insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "work/refused".into(),
            produced: rev("head-9"),
            expected_prior: None,
        },
    );
    adapter.client_mut().refuse_next("read_branch", "FORBIDDEN");
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &push_id),
        HostActionStatus::Failed {
            reason: "FORBIDDEN".into()
        }
    );

    // OpenChangeRequest: the pull listing is refused.
    let open_id = insert_intent(
        &store,
        &work_id,
        HostAction::OpenChangeRequest {
            source_branch: "work/read-refusals-all".into(),
            target_branch: "main".into(),
            title: "t".into(),
            body: "b".into(),
        },
    );
    adapter
        .client_mut()
        .refuse_next("list_pulls_on_branch", "FORBIDDEN");
    adapter.apply_outbox(&store, &config, NOW + 1).unwrap();
    assert_eq!(
        intent_status(&store, &open_id),
        HostActionStatus::Failed {
            reason: "FORBIDDEN".into()
        }
    );

    // UpdateChangeRequest: the pull read is refused (missing pull).
    let update_id = insert_intent(
        &store,
        &work_id,
        HostAction::UpdateChangeRequest {
            change: ChangeRequestRef {
                repository: repo(),
                change_request: ChangeRequestId::trusted("missing-change"),
                display_number: None,
            },
            expected_head: head.clone(),
            title: Some("t2".into()),
            body: None,
        },
    );
    adapter.apply_outbox(&store, &config, NOW + 2).unwrap();
    assert_eq!(
        intent_status(&store, &update_id),
        HostActionStatus::Failed {
            reason: "pull request not found".into()
        }
    );

    // PostComment and UpsertComment: the comment listing is refused.
    for (offset, action) in [
        (
            3,
            HostAction::PostComment {
                change: change.clone(),
                expected_head: head.clone(),
                marker: "m-post".into(),
                body: "b".into(),
            },
        ),
        (
            4,
            HostAction::UpsertComment {
                change: change.clone(),
                expected_head: head.clone(),
                marker: "m-upsert".into(),
                body: "b".into(),
            },
        ),
    ] {
        let id = insert_intent(&store, &work_id, action);
        adapter
            .client_mut()
            .refuse_next("find_comment", "FORBIDDEN");
        adapter.apply_outbox(&store, &config, NOW + offset).unwrap();
        assert_eq!(
            intent_status(&store, &id),
            HostActionStatus::Failed {
                reason: "FORBIDDEN".into()
            }
        );
    }

    // PublishReviewFeedback: the review listing is refused.
    let review_id = insert_intent(
        &store,
        &work_id,
        HostAction::PublishReviewFeedback {
            change: change.clone(),
            head: head.clone(),
            body: "feedback".into(),
            inline_comments: Vec::new(),
        },
    );
    adapter.client_mut().refuse_next("reviews", "FORBIDDEN");
    adapter.apply_outbox(&store, &config, NOW + 5).unwrap();
    assert_eq!(
        intent_status(&store, &review_id),
        HostActionStatus::Failed {
            reason: "FORBIDDEN".into()
        }
    );
    assert_eq!(
        adapter.client().writes().len(),
        writes_before,
        "no write reaches the remote after a refused reconcile read"
    );

    // Bounded reconcile: an unknown intent whose read is definitively
    // refused settles failed through the bounded pass too.
    let bounded_id = insert_intent(
        &store,
        &work_id,
        HostAction::ReplyToThread {
            change,
            thread_id: "th-bounded".into(),
            marker: "m".into(),
            body: "answered".into(),
        },
    );
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateHostActionIntent {
                action_id: bounded_id.clone(),
                status: HostActionStatus::Unknown {
                    reason: "response lost".into(),
                },
                authenticated_actor: None,
                effects: vec![],
            })
        })
        .unwrap();
    adapter
        .client_mut()
        .refuse_next("read_thread", "Could not resolve to a node");
    let report = adapter
        .reconcile_outbox_bounded(&store, &config, &mut || NOW + 6, None, None, usize::MAX)
        .unwrap();
    assert_eq!(report.failed, 0, "a refused read is not terminal");
    assert!(
        matches!(
            intent_status(&store, &bounded_id),
            HostActionStatus::Unknown { .. }
        ),
        "the bounded pass keeps a refused-read unknown intent outstanding"
    );
    assert_eq!(
        intent_status(&store, &bounded_id),
        HostActionStatus::Unknown {
            reason: "read refused: Could not resolve to a node".into()
        }
    );
}

/// The resolve read-back binds the host-reported `resolvedBy`: a
/// thread resolved by another actor records `reviewer_actor_mismatch`
/// instead of settling applied with no attribution; a missing resolver
/// is indeterminate, never a fabricated actor.
#[test]
fn foreign_resolved_by_records_reviewer_actor_mismatch() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    let mut adapter = Adapter::new(gh);
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "resolve-foreign");
    adapter
        .client_mut()
        .add_thread(&repo(), change.change_request.as_str(), "th-1");
    adapter.client_mut().set_viewer("foreign-actor");
    adapter
        .client_mut()
        .resolve_thread(&repo(), "th-1")
        .unwrap();
    let writes_before = adapter.client().writes().len();
    let action_id = insert_intent_as(
        &store,
        &work_id,
        ActorRole::Review,
        &reviewer(),
        HostAction::ResolveThread {
            change: change.clone(),
            thread_id: "th-1".into(),
            head: head.clone(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Unknown {
            reason: "reviewer_actor_mismatch".into()
        },
        "a foreign resolvedBy never settles the resolve intent applied"
    );
    assert_eq!(
        adapter.client().writes().len(),
        writes_before,
        "the pre-write reconcile never issues a write for a foreign resolve"
    );

    // An unattributable resolution (no resolvedBy) is indeterminate.
    adapter
        .client_mut()
        .add_thread(&repo(), change.change_request.as_str(), "th-unattr");
    adapter.client_mut().clear_viewer();
    adapter
        .client_mut()
        .resolve_thread(&repo(), "th-unattr")
        .unwrap();
    let writes_before = adapter.client().writes().len();
    let unattr_id = insert_intent_as(
        &store,
        &work_id,
        ActorRole::Review,
        &reviewer(),
        HostAction::ResolveThread {
            change: change.clone(),
            thread_id: "th-unattr".into(),
            head: head.clone(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW + 1).unwrap();
    assert_eq!(
        intent_status(&store, &unattr_id),
        HostActionStatus::Pending,
        "a thread with no attributable resolver stays pending"
    );
    assert_eq!(adapter.client().writes().len(), writes_before);

    // The intent's own actor settles the read-back applied.
    adapter.client_mut().set_viewer("pub-agent");
    let (work2, change2, head2) = push_and_open(&mut adapter, &store, &config, "resolve-own");
    adapter
        .client_mut()
        .add_thread(&repo(), change2.change_request.as_str(), "th-own");
    adapter.client_mut().set_viewer("review-agent");
    adapter
        .client_mut()
        .resolve_thread(&repo(), "th-own")
        .unwrap();
    let own_id = insert_intent_as(
        &store,
        &work2,
        ActorRole::Review,
        &reviewer(),
        HostAction::ResolveThread {
            change: change2,
            thread_id: "th-own".into(),
            head: head2,
        },
    );
    adapter.apply_outbox(&store, &config, NOW + 2).unwrap();
    assert_eq!(intent_status(&store, &own_id), HostActionStatus::Applied);
}

/// The ready read-back binds the host-reported ready actor: a change
/// marked ready by another actor records `reviewer_actor_mismatch`
/// instead of settling applied with no attribution.
#[test]
fn foreign_ready_actor_records_reviewer_actor_mismatch() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    let mut adapter = Adapter::new(gh);
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "ready-foreign");
    adapter
        .client_mut()
        .set_pull_draft(&repo(), change.change_request.as_str(), false);
    adapter.client_mut().set_ready_actor(
        &repo(),
        change.change_request.as_str(),
        Some("foreign-actor"),
    );
    let writes_before = adapter.client().writes().len();
    let action_id = insert_intent_as(
        &store,
        &work_id,
        ActorRole::Review,
        &reviewer(),
        HostAction::MarkReady {
            change: change.clone(),
            expected_head: head.clone(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Unknown {
            reason: "reviewer_actor_mismatch".into()
        },
        "a foreign ready actor never settles the ready intent applied"
    );
    assert_eq!(
        adapter.client().writes().len(),
        writes_before,
        "the pre-write reconcile never issues a ready write for a foreign actor"
    );

    // The intent's own actor settles the read-back applied.
    let (work2, change2, head2) = push_and_open(&mut adapter, &store, &config, "ready-own");
    adapter
        .client_mut()
        .set_pull_draft(&repo(), change2.change_request.as_str(), false);
    adapter.client_mut().set_ready_actor(
        &repo(),
        change2.change_request.as_str(),
        Some("review-agent"),
    );
    let own_id = insert_intent_as(
        &store,
        &work2,
        ActorRole::Review,
        &reviewer(),
        HostAction::MarkReady {
            change: change2,
            expected_head: head2,
        },
    );
    adapter.apply_outbox(&store, &config, NOW + 1).unwrap();
    assert_eq!(intent_status(&store, &own_id), HostActionStatus::Applied);
}

/// Repeated refused reads whose raw detail varies (request ids, reset
/// times) append one refusal receipt, not a new Observation per tick.
#[test]
fn repeated_refused_reconcile_with_varying_detail_appends_once() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "refused-detail");
    let action_id = insert_intent(
        &store,
        &work_id,
        HostAction::ReplyToThread {
            change,
            thread_id: "th-1".into(),
            marker: "m".into(),
            body: "answered".into(),
        },
    );
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateHostActionIntent {
                action_id: action_id.clone(),
                status: HostActionStatus::Unknown {
                    reason: "response lost".into(),
                },
                authenticated_actor: None,
                effects: vec![],
            })
        })
        .unwrap();
    let before = observations(&store, &work_id).len();
    adapter
        .client_mut()
        .refuse_next("read_thread", "FORBIDDEN request-id=111");
    adapter
        .reconcile_outbox_bounded(&store, &config, &mut || NOW + 1, None, None, usize::MAX)
        .unwrap();
    let after_first = observations(&store, &work_id).len();
    assert_eq!(after_first, before + 1);
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Unknown {
            reason: "read refused: FORBIDDEN request-id=111".into()
        }
    );
    adapter
        .client_mut()
        .refuse_next("read_thread", "FORBIDDEN request-id=222");
    adapter
        .reconcile_outbox_bounded(&store, &config, &mut || NOW + 2, None, None, usize::MAX)
        .unwrap();
    assert_eq!(
        observations(&store, &work_id).len(),
        after_first,
        "varying refusal detail appends no duplicate receipt"
    );

    // A recorded attribution verdict is never overwritten by a refused
    // read, and no new Observation is appended.
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateHostActionIntent {
                action_id: action_id.clone(),
                status: HostActionStatus::Unknown {
                    reason: "actor_mismatch".into(),
                },
                authenticated_actor: None,
                effects: vec![],
            })
        })
        .unwrap();
    let before_mismatch = observations(&store, &work_id).len();
    adapter
        .client_mut()
        .refuse_next("read_thread", "FORBIDDEN request-id=333");
    adapter
        .reconcile_outbox_bounded(&store, &config, &mut || NOW + 3, None, None, usize::MAX)
        .unwrap();
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Unknown {
            reason: "actor_mismatch".into()
        },
        "a refused read never overwrites a durable attribution class"
    );
    assert_eq!(observations(&store, &work_id).len(), before_mismatch);
}

/// A refused ready-attribution read keeps an unknown ready intent
/// unknown, and a lost attribution read keeps a pending ready intent
/// pending — neither is falsely failed.
#[test]
fn ready_attribution_refusal_keeps_the_ready_intent_unknown() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "ready-attr");
    adapter
        .client_mut()
        .set_pull_draft(&repo(), change.change_request.as_str(), false);
    let action_id = insert_intent(
        &store,
        &work_id,
        HostAction::MarkReady {
            change: change.clone(),
            expected_head: head.clone(),
        },
    );
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateHostActionIntent {
                action_id: action_id.clone(),
                status: HostActionStatus::Unknown {
                    reason: "response lost".into(),
                },
                authenticated_actor: None,
                effects: vec![],
            })
        })
        .unwrap();
    adapter
        .client_mut()
        .refuse_next("pull_ready_actor", "FORBIDDEN");
    let report = adapter
        .reconcile_outbox_bounded(&store, &config, &mut || NOW + 1, None, None, usize::MAX)
        .unwrap();
    assert_eq!(report.failed, 0);
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Unknown {
            reason: "read refused: FORBIDDEN".into()
        },
        "a refused attribution read never settles the ready intent failed"
    );

    // A lost attribution read keeps a pending ready intent pending.
    let (work2, change2, head2) = push_and_open(&mut adapter, &store, &config, "ready-attr-lost");
    adapter
        .client_mut()
        .set_pull_draft(&repo(), change2.change_request.as_str(), false);
    let pending_id = insert_intent(
        &store,
        &work2,
        HostAction::MarkReady {
            change: change2,
            expected_head: head2,
        },
    );
    adapter.client_mut().lose_response("pull_ready_actor");
    let writes_before = adapter.client().writes().len();
    adapter.apply_outbox(&store, &config, NOW + 2).unwrap();
    assert_eq!(
        intent_status(&store, &pending_id),
        HostActionStatus::Pending
    );
    assert_eq!(adapter.client().writes().len(), writes_before);
}

/// An unattributable ready actor (host reports a ready transition with
/// no actor) is Indeterminate: the ready read-back never settles
/// applied with authenticated_actor None.
#[test]
fn unattributable_ready_actor_is_indeterminate_not_present() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    let mut adapter = Adapter::new(gh);
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "ready-unattr");
    adapter
        .client_mut()
        .set_pull_draft(&repo(), change.change_request.as_str(), false);
    adapter
        .client_mut()
        .set_ready_unattributable(&repo(), change.change_request.as_str());
    let writes_before = adapter.client().writes().len();
    let action_id = insert_intent_as(
        &store,
        &work_id,
        ActorRole::Review,
        &reviewer(),
        HostAction::MarkReady {
            change: change.clone(),
            expected_head: head.clone(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Pending,
        "an unattributable ready actor never settles the intent applied"
    );
    assert_eq!(
        adapter.client().writes().len(),
        writes_before,
        "the indeterminate read authorizes no ready write"
    );
}

/// A thread with more than one page of comments still accepts a reply
/// and a resolve: the pre-write ownership check carries no comment
/// page, and truncation never blocks the guarded write.
#[test]
fn reply_and_resolve_apply_on_a_thread_with_truncated_comments() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "truncated-thread");
    adapter
        .client_mut()
        .add_thread(&repo(), change.change_request.as_str(), "th-1");
    adapter.client_mut().set_thread_comments_truncated("th-1");
    let reply_id = insert_intent(
        &store,
        &work_id,
        HostAction::ReplyToThread {
            change: change.clone(),
            thread_id: "th-1".into(),
            marker: "long-thread".into(),
            body: "answered".into(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(intent_status(&store, &reply_id), HostActionStatus::Applied);
    assert!(
        adapter
            .client()
            .thread("th-1")
            .unwrap()
            .comments
            .iter()
            .any(|comment| comment.body.contains("<!-- long-thread -->")),
        "the reply landed on the long thread"
    );

    let resolve_id = insert_intent(
        &store,
        &work_id,
        HostAction::ResolveThread {
            change,
            thread_id: "th-1".into(),
            head,
        },
    );
    adapter.apply_outbox(&store, &config, NOW + 1).unwrap();
    assert_eq!(
        intent_status(&store, &resolve_id),
        HostActionStatus::Applied
    );
    assert!(adapter.client().thread("th-1").unwrap().resolved);
}

/// An unknown reply intent on a truncated thread is never settled on
/// the partial comment prefix: the marker may lie beyond the page.
#[test]
fn unknown_reply_reconcile_with_truncated_comments_stays_unknown() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, _head) =
        push_and_open(&mut adapter, &store, &config, "truncated-unknown");
    adapter
        .client_mut()
        .add_thread(&repo(), change.change_request.as_str(), "th-1");
    adapter.client_mut().set_thread_comments_truncated("th-1");
    let action_id = insert_intent(
        &store,
        &work_id,
        HostAction::ReplyToThread {
            change: change.clone(),
            thread_id: "th-1".into(),
            marker: "hidden".into(),
            body: "answered".into(),
        },
    );
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateHostActionIntent {
                action_id: action_id.clone(),
                status: HostActionStatus::Unknown {
                    reason: "response lost".into(),
                },
                authenticated_actor: None,
                effects: vec![],
            })
        })
        .unwrap();
    let resolved = adapter
        .reconcile_outstanding(&store, &config, NOW + 1)
        .unwrap();
    assert!(
        !resolved.contains(&action_id),
        "a truncated listing never settles the unknown reply"
    );
    assert!(
        matches!(
            intent_status(&store, &action_id),
            HostActionStatus::Unknown { .. }
        ),
        "the truncated listing keeps the reply intent outstanding"
    );
}

/// Alternating foreign-attribution and indeterminate reads never
/// overwrite the recorded attribution verdict or append duplicate
/// Observation rows.
#[test]
fn indeterminate_reconcile_never_overwrites_attribution_verdict() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    let mut adapter = Adapter::new(gh);
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "alt-mismatch");
    adapter.client_mut().seed_changes_requested_review(
        &repo(),
        change.change_request.as_str(),
        "rv-foreign",
        &head.object,
        "foreign-actor",
        "feedback",
    );
    let action_id = insert_intent_as(
        &store,
        &work_id,
        ActorRole::Review,
        &reviewer(),
        HostAction::PublishReviewFeedback {
            change,
            head,
            body: "feedback".into(),
            inline_comments: Vec::new(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Unknown {
            reason: "reviewer_actor_mismatch".into()
        }
    );
    let after_mismatch = observations(&store, &work_id).len();

    // An indeterminate read (listing outage) must not clobber the
    // attribution class or append a receipt.
    adapter.client_mut().fail_next("reviews");
    adapter
        .reconcile_outbox_bounded(&store, &config, &mut || NOW + 1, None, None, usize::MAX)
        .unwrap();
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Unknown {
            reason: "reviewer_actor_mismatch".into()
        },
        "an indeterminate read never overwrites the attribution verdict"
    );
    assert_eq!(observations(&store, &work_id).len(), after_mismatch);

    // Re-observing the foreign effect is still the same recorded
    // mismatch: no duplicate receipt.
    adapter
        .reconcile_outbox_bounded(&store, &config, &mut || NOW + 2, None, None, usize::MAX)
        .unwrap();
    assert_eq!(observations(&store, &work_id).len(), after_mismatch);
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Unknown {
            reason: "reviewer_actor_mismatch".into()
        }
    );
}

/// Immediate post-write read-backs bind host-reported attribution:
/// a foreign-attributed review/reply/resolution/ready response records
/// `reviewer_actor_mismatch`, never `applied` from the local viewer.
#[test]
fn post_write_readbacks_bind_host_reported_attribution() {
    let config = config();

    // PublishReviewFeedback response author is foreign.
    let store = SqliteStore::in_memory(1).unwrap();
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    let mut adapter = Adapter::new(gh);
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "post-review");
    adapter.client_mut().set_viewer("review-agent");
    adapter
        .client_mut()
        .set_write_author_override(Some("foreign-actor"));
    let action_id = insert_intent_as(
        &store,
        &work_id,
        ActorRole::Review,
        &reviewer(),
        HostAction::PublishReviewFeedback {
            change,
            head,
            body: "feedback".into(),
            inline_comments: Vec::new(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Unknown {
            reason: "reviewer_actor_mismatch".into()
        },
        "a foreign-authored review response never settles applied"
    );

    // ReplyToThread response author is foreign.
    let store = SqliteStore::in_memory(1).unwrap();
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    let mut adapter = Adapter::new(gh);
    let (work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "post-reply");
    adapter
        .client_mut()
        .add_thread(&repo(), change.change_request.as_str(), "th-1");
    adapter.client_mut().set_viewer("review-agent");
    adapter
        .client_mut()
        .set_write_author_override(Some("foreign-actor"));
    let action_id = insert_intent_as(
        &store,
        &work_id,
        ActorRole::Review,
        &reviewer(),
        HostAction::ReplyToThread {
            change,
            thread_id: "th-1".into(),
            marker: "m".into(),
            body: "answered".into(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Unknown {
            reason: "reviewer_actor_mismatch".into()
        },
        "a foreign-authored reply response never settles applied"
    );

    // ResolveThread read-back resolver is foreign.
    let store = SqliteStore::in_memory(1).unwrap();
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    let mut adapter = Adapter::new(gh);
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "post-resolve");
    adapter
        .client_mut()
        .add_thread(&repo(), change.change_request.as_str(), "th-1");
    adapter.client_mut().set_viewer("review-agent");
    adapter
        .client_mut()
        .set_write_author_override(Some("foreign-actor"));
    let action_id = insert_intent_as(
        &store,
        &work_id,
        ActorRole::Review,
        &reviewer(),
        HostAction::ResolveThread {
            change,
            thread_id: "th-1".into(),
            head,
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Unknown {
            reason: "reviewer_actor_mismatch".into()
        },
        "a foreign-resolved read-back never settles applied"
    );

    // MarkReady read-back ready actor is foreign.
    let store = SqliteStore::in_memory(1).unwrap();
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    let mut adapter = Adapter::new(gh);
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "post-ready");
    adapter
        .client_mut()
        .set_pull_draft(&repo(), change.change_request.as_str(), true);
    adapter.client_mut().set_viewer("review-agent");
    adapter
        .client_mut()
        .set_write_author_override(Some("foreign-actor"));
    let action_id = insert_intent_as(
        &store,
        &work_id,
        ActorRole::Review,
        &reviewer(),
        HostAction::MarkReady {
            change,
            expected_head: head,
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Unknown {
            reason: "reviewer_actor_mismatch".into()
        },
        "a foreign ready read-back never settles applied"
    );
}

/// A malformed or mutated write response body (or missing author)
/// records Unknown instead of settling `applied` from the transport's
/// returned digest.
#[test]
fn malformed_write_responses_record_unknown() {
    let config = config();

    // Review response body differs from the recorded payload.
    let store = SqliteStore::in_memory(1).unwrap();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "bad-review-body");
    adapter
        .client_mut()
        .set_write_body_override(Some("normalized feedback"));
    let review_id = insert_intent(
        &store,
        &work_id,
        HostAction::PublishReviewFeedback {
            change,
            head,
            body: "feedback".into(),
            inline_comments: Vec::new(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &review_id),
        HostActionStatus::Unknown {
            reason: "the review response body does not match the recorded payload".into()
        }
    );

    // Reply response body lacks the marker envelope / differs from payload.
    let store = SqliteStore::in_memory(1).unwrap();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "bad-reply-body");
    adapter
        .client_mut()
        .add_thread(&repo(), change.change_request.as_str(), "th-1");
    adapter
        .client_mut()
        .set_write_body_override(Some("answered"));
    let reply_id = insert_intent(
        &store,
        &work_id,
        HostAction::ReplyToThread {
            change,
            thread_id: "th-1".into(),
            marker: "reply-marker".into(),
            body: "answered".into(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &reply_id),
        HostActionStatus::Unknown {
            reason: "the reply response body does not match the recorded payload".into()
        }
    );

    // Missing host-reported author fails closed as Unknown.
    let store = SqliteStore::in_memory(1).unwrap();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "no-reply-author");
    adapter
        .client_mut()
        .add_thread(&repo(), change.change_request.as_str(), "th-1");
    adapter.client_mut().set_write_author_override(Some(""));
    let reply_id = insert_intent(
        &store,
        &work_id,
        HostAction::ReplyToThread {
            change,
            thread_id: "th-1".into(),
            marker: "m".into(),
            body: "answered".into(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &reply_id),
        HostActionStatus::Unknown {
            reason: "the reply author is not attributable".into()
        }
    );
}

/// In-memory open_pull mirrors production: `POST /pulls` omits draft,
/// so a newly opened pull is non-draft rather than implicitly a draft.
#[test]
fn opened_pull_is_non_draft_like_production() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (_work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "open-non-draft");
    assert_eq!(
        adapter
            .client()
            .pull(&repo(), change.change_request.as_str())
            .map(|pull| pull.draft),
        Some(Some(false)),
        "newly opened pulls match production's non-draft POST /pulls"
    );
}

/// Resolving a thread is head-bound: the receipt reports the resolved
/// state and observed head a fresh read shows; a moved head aborts
/// the write and leaves the thread unresolved.
#[test]
fn thread_resolve_applies_and_aborts_on_a_moved_head() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "resolve-ok");
    adapter
        .client_mut()
        .add_thread(&repo(), change.change_request.as_str(), "th-1");
    let action_id = insert_intent(
        &store,
        &work_id,
        HostAction::ResolveThread {
            change: change.clone(),
            thread_id: "th-1".into(),
            head: head.clone(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(intent_status(&store, &action_id), HostActionStatus::Applied);
    match &intent_status_effects(&store, &action_id)[..] {
        [
            NormalizedEffectFact::ThreadResolved {
                change: seen,
                thread_id,
                observed,
                relation,
                ..
            },
        ] => {
            assert_eq!(*seen, change);
            assert_eq!(thread_id, "th-1");
            assert_eq!(*observed, head);
            assert_eq!(*relation, RefRelation::Equal);
        }
        other => panic!("resolve receipt missing ThreadResolved: {other:?}"),
    }
    assert!(adapter.client().thread("th-1").unwrap().resolved);

    // A moved head aborts before the write: the thread stays open.
    adapter
        .client_mut()
        .set_pull_head(&repo(), change.change_request.as_str(), "head-2");
    adapter
        .client_mut()
        .add_thread(&repo(), change.change_request.as_str(), "th-2");
    let stale_id = insert_intent(
        &store,
        &work_id,
        HostAction::ResolveThread {
            change: change.clone(),
            thread_id: "th-2".into(),
            head: head.clone(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &stale_id),
        HostActionStatus::Failed {
            reason: "expected head moved".into()
        }
    );
    assert!(
        !adapter.client().thread("th-2").unwrap().resolved,
        "the aborted resolve leaves the thread open"
    );
}

/// The lost-response reconcile for a resolve: the write landed but
/// its response died — the thread read settles `applied` with the
/// observed head, no second mutation.
#[test]
fn a_lost_resolve_response_reconciles_from_the_thread_state() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    gh.set_viewer("pub-agent");
    let mut adapter = Adapter::new(gh);
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "resolve-lost");
    adapter
        .client_mut()
        .add_thread(&repo(), change.change_request.as_str(), "th-1");
    let action_id = insert_intent(
        &store,
        &work_id,
        HostAction::ResolveThread {
            change: change.clone(),
            thread_id: "th-1".into(),
            head: head.clone(),
        },
    );
    adapter.client_mut().lose_response("resolve_thread");
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert!(matches!(
        intent_status(&store, &action_id),
        HostActionStatus::Unknown { .. }
    ));
    let resolved = adapter
        .reconcile_outstanding(&store, &config, NOW + 10)
        .unwrap();
    assert_eq!(resolved, vec![action_id.clone()]);
    assert_eq!(intent_status(&store, &action_id), HostActionStatus::Applied);
    match &intent_status_effects(&store, &action_id)[..] {
        [
            NormalizedEffectFact::ThreadResolved {
                observed, relation, ..
            },
        ] => {
            assert_eq!(*observed, head);
            assert_eq!(*relation, RefRelation::Equal);
        }
        other => panic!("reconcile receipt missing ThreadResolved: {other:?}"),
    }
}

/// Marking ready on an already-ready change settles from the
/// reconcile-before-write read — no mutation reaches the remote, and
/// the receipt reports the observed state.
#[test]
fn an_already_ready_change_settles_without_a_write() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "ready-twice");
    adapter
        .client_mut()
        .set_pull_draft(&repo(), change.change_request.as_str(), false);
    let action_id = insert_intent(
        &store,
        &work_id,
        HostAction::MarkReady {
            change: change.clone(),
            expected_head: head.clone(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(intent_status(&store, &action_id), HostActionStatus::Applied);
    match &intent_status_effects(&store, &action_id)[..] {
        [
            NormalizedEffectFact::ReadyObserved {
                change: seen,
                head: bound,
                observed,
                relation,
            },
        ] => {
            assert_eq!(*seen, change);
            assert_eq!(*bound, head);
            assert_eq!(*observed, head);
            assert_eq!(*relation, RefRelation::Equal);
        }
        other => panic!("ready receipt missing ReadyObserved: {other:?}"),
    }
    assert!(
        !adapter
            .client()
            .writes()
            .iter()
            .any(|write| write.starts_with("mark_ready:")),
        "the observed-ready settle never writes"
    );
}

/// The lost-response reconcile for ready: `mark_pull_ready` landed
/// but its response died — the draft bit settles `applied` from a
/// fresh read; a still-draft change is a definite no-effect —
/// `failed` for re-issue, never a blind second mark.
#[test]
fn mark_ready_reconcile_settles_from_the_draft_bit() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    gh.set_viewer("pub-agent");
    let mut adapter = Adapter::new(gh);
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "ready-lost");
    adapter
        .client_mut()
        .set_pull_draft(&repo(), change.change_request.as_str(), true);
    let action_id = insert_intent(
        &store,
        &work_id,
        HostAction::MarkReady {
            change: change.clone(),
            expected_head: head.clone(),
        },
    );
    adapter.client_mut().lose_response("mark_pull_ready");
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert!(matches!(
        intent_status(&store, &action_id),
        HostActionStatus::Unknown { .. }
    ));
    assert_eq!(
        adapter
            .client()
            .pull(&repo(), change.change_request.as_str())
            .map(|pull| pull.draft),
        Some(Some(false)),
        "the write landed despite the lost response"
    );
    let resolved = adapter
        .reconcile_outstanding(&store, &config, NOW + 10)
        .unwrap();
    assert_eq!(resolved, vec![action_id.clone()]);
    assert_eq!(intent_status(&store, &action_id), HostActionStatus::Applied);
}

/// The reconcile head relation is conservative: a resolved thread or
/// a non-draft pull whose observed head does not descend from the
/// bound head is `Indeterminate` — the intent stays outstanding
/// rather than claim `applied` on a diverged position or authorize a
/// blind second write.
#[test]
fn ready_and_resolve_on_a_diverged_head_stay_outstanding() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, _head) = push_and_open(&mut adapter, &store, &config, "diverged");
    adapter
        .client_mut()
        .add_thread(&repo(), change.change_request.as_str(), "th-1");
    adapter
        .client_mut()
        .resolve_thread(&repo(), "th-1")
        .unwrap();
    adapter
        .client_mut()
        .set_pull_draft(&repo(), change.change_request.as_str(), false);
    // The remote shows the effects at head-1 while the intents bound
    // a head that is not on its ancestry — the receipts cannot attest
    // the observed state is this intent's write.
    let diverged = rev("other-head");
    let resolve_id = insert_intent(
        &store,
        &work_id,
        HostAction::ResolveThread {
            change: change.clone(),
            thread_id: "th-1".into(),
            head: diverged.clone(),
        },
    );
    let ready_id = insert_intent(
        &store,
        &work_id,
        HostAction::MarkReady {
            change: change.clone(),
            expected_head: diverged,
        },
    );
    let writes_before = adapter.client().writes().len();
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    for action_id in [&resolve_id, &ready_id] {
        assert!(
            matches!(intent_status(&store, action_id), HostActionStatus::Pending),
            "a diverged observed head is indeterminate — {action_id} stays outstanding"
        );
    }
    assert_eq!(
        adapter.client().writes().len(),
        writes_before,
        "no blind write follows an indeterminate read"
    );
}

/// A ready write bound to a head the change moved past aborts: the
/// draft stays set and the fresh head is surfaced.
#[test]
fn mark_ready_aborts_when_the_head_moved() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "ready-stale");
    adapter
        .client_mut()
        .set_pull_draft(&repo(), change.change_request.as_str(), true);
    adapter
        .client_mut()
        .set_pull_head(&repo(), change.change_request.as_str(), "head-2");
    let action_id = insert_intent(
        &store,
        &work_id,
        HostAction::MarkReady {
            change: change.clone(),
            expected_head: head,
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Failed {
            reason: "expected head moved".into()
        }
    );
    assert_eq!(
        adapter
            .client()
            .pull(&repo(), change.change_request.as_str())
            .map(|pull| pull.draft),
        Some(Some(true)),
        "the aborted ready write leaves the draft set"
    );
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

/// #903 shadow-review round 2: when the remote stream holds only
/// taisan's own verdict-publication reviews from a prior head and the
/// current head has no independent review, the poll still records the
/// complete-empty stream round for the current head (the exclusion of
/// own reviews must not suppress the empty-stream branch).
#[test]
fn own_verdict_review_on_a_prior_head_records_the_empty_stream_round_for_the_new_head() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.host.actors.push(RoleBinding {
        role: ActorRole::Review,
        actor: reviewer(),
        credential_ref: CredentialRef::trusted("cred-review"),
    });
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &cfg, "prior-own-review");
    let eid = store
        .transact(|tx| {
            Ok(tx
                .executions_for_work(&work_id)?
                .into_iter()
                .max_by_key(|e| e.ordinal)
                .map(|e| e.id))
        })
        .unwrap()
        .unwrap();
    adapter
        .ingest(
            &store,
            &cfg,
            obs(
                &work_id,
                &eid,
                None,
                NOW + 1,
                ObservationFact::Review {
                    target: DiffTarget {
                        change: change.clone(),
                        head: head.clone(),
                        base: None,
                        target_revision: None,
                    },
                    source: "review-agent".into(),
                    source_revision: Some("rv-genuine".into()),
                    completeness: Completeness::Complete,
                    occurrences: vec![OccurrenceInput {
                        source_key: "f-1".into(),
                        content_digest: None,
                        severity: None,
                        position: None,
                        thread_id: None,
                        summary: Some("prior finding".into()),
                        disposition: None,
                    }],
                },
            ),
            NOW + 1,
        )
        .unwrap();
    let publication = store
        .transact(|tx| tx.publications_for_work(&work_id))
        .unwrap()
        .remove(0);
    adapter.client_mut().seed_review_with_body(
        &repo(),
        change.change_request.as_str(),
        "rv-publication",
        &head.object,
        "review-agent",
        &publication.body,
    );

    // A new head arrives with no independent review on it: the remote
    // stream contains only the prior head's own verdict-publication
    // review.
    adapter
        .client_mut()
        .set_pull_head(&repo(), change.change_request.as_str(), "head-2");
    adapter
        .refresh_change(&store, &cfg, &change, NOW + 10)
        .unwrap();

    let recorded = observations(&store, &work_id);
    assert!(
        recorded.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review {
                target,
                completeness: Completeness::Complete,
                occurrences,
                source,
                ..
            } if target.head.object == "head-2"
                && occurrences.is_empty()
                && source == "github.reviews"
        )),
        "the current head records its complete-empty stream round"
    );
    let rounds = store.transact(|tx| tx.rounds_for_work(&work_id)).unwrap();
    let current = rounds
        .iter()
        .find(|round| round.target.head.object == "head-2")
        .expect("the empty stream seals a round for the new head");
    assert_eq!(current.completeness, "complete");
    assert!(
        store
            .transact(|tx| tx.occurrences(&current.id))
            .unwrap()
            .is_empty(),
        "the current-head round is the complete-empty round"
    );
}

/// #903 shadow-review finding: own-verdict suppression is scoped to
/// the Work in the implementation, not global to the change. A terminal
/// Work's recorded publication on the same head is still taisan's own
/// artifact and never becomes independent review evidence, but when a
/// new Work is re-adopted on that head it must still record and seal the
/// complete-empty stream round for its current target instead of
/// returning early on the prior Work's own review.
#[test]
fn a_readopted_work_records_the_empty_stream_round_past_a_prior_works_own_verdict_review() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.host.actors.push(RoleBinding {
        role: ActorRole::Review,
        actor: reviewer(),
        credential_ref: CredentialRef::trusted("cred-review"),
    });
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    adapter.client_mut().set_host_instance("test-host");
    adapter.client_mut().set_viewer("pub-agent");
    let head = rev(&hex40('a'));
    adapter
        .client_mut()
        .seed_branch(&repo(), "feat-adopted", &head.object);
    adapter
        .client_mut()
        .seed_branch(&repo(), "main", &hex40('b'));
    let pull = adapter
        .client_mut()
        .open_pull(&repo(), "feat-adopted", "main", "t", "b")
        .unwrap();
    let change = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted(pull.id.clone()),
        display_number: Some(pull.display_number),
    };
    let adopt = |key: &str| -> (WorkId, ExecutionId) {
        let d = handle_command(
            &store,
            &cfg,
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
                        change: change.clone(),
                        source_branch: "feat-adopted".into(),
                        target_branch: "main".into(),
                        head: head.clone(),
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
            panic!("adopt {key}: {d:?}")
        };
        (work_id.unwrap(), execution_id)
    };
    // The terminal Work's findings verdict committed a publication on
    // this head.
    let (old_work, old_eid) = adopt("k-adopt-old-own-verdict");
    adapter
        .ingest(
            &store,
            &cfg,
            obs(
                &old_work,
                &old_eid,
                None,
                NOW + 1,
                ObservationFact::Review {
                    target: DiffTarget {
                        change: change.clone(),
                        head: head.clone(),
                        base: None,
                        target_revision: None,
                    },
                    source: "review-agent".into(),
                    source_revision: Some("rv-old".into()),
                    completeness: Completeness::Complete,
                    occurrences: vec![OccurrenceInput {
                        source_key: "f-old".into(),
                        content_digest: None,
                        severity: Some("bug".into()),
                        position: Some("src/a.rs:1".into()),
                        thread_id: None,
                        summary: Some("old finding".into()),
                        disposition: None,
                    }],
                },
            ),
            NOW + 1,
        )
        .unwrap();
    let publication = store
        .transact(|tx| tx.publications_for_work(&old_work))
        .unwrap()
        .remove(0);
    finish_execution(&store, &old_eid);
    // The new Work is re-adopted on the same head, beside the terminal
    // Work's surviving binding.
    let (new_work, _new_eid) = adopt("k-adopt-new-own-verdict");
    adapter.client_mut().seed_review_with_body(
        &repo(),
        change.change_request.as_str(),
        "rv-publication",
        &head.object,
        "review-agent",
        &publication.body,
    );

    adapter
        .refresh_change(&store, &cfg, &change, NOW + 10)
        .unwrap();

    let recorded = observations(&store, &new_work);
    assert!(
        recorded.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review {
                target,
                completeness: Completeness::Complete,
                occurrences,
                source,
                ..
            } if target.head.object == head.object
                && occurrences.is_empty()
                && source == "github.reviews"
        )),
        "the re-adopted Work records its complete-empty stream round"
    );
    assert!(
        !recorded.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review {
                source_revision: Some(id),
                ..
            } if id == "rv-publication"
        )),
        "the prior Work's own verdict review stays excluded as review evidence"
    );
    let rounds = store.transact(|tx| tx.rounds_for_work(&new_work)).unwrap();
    let current = rounds
        .iter()
        .find(|round| round.target.head.object == head.object)
        .expect("the empty stream seals a round for the re-adopted Work");
    assert_eq!(current.completeness, "complete");
    assert!(
        store
            .transact(|tx| tx.occurrences(&current.id))
            .unwrap()
            .is_empty(),
        "the re-adopted Work's current-head round is the complete-empty round"
    );
}

/// #903 shadow-review finding: a recorded publication is matched to
/// its posting actor through the owning Work's frozen review binding,
/// not the current Work's actor. After a documented review-actor
/// replacement, a Work re-adopted on the same head as a terminal Work
/// still excludes the old Work's own verdict review as an artifact and
/// records/seals its complete-empty stream round under the new actor.
#[test]
fn a_readopted_work_records_the_empty_stream_round_after_a_review_actor_replacement() {
    let old_actor = HostActorRef {
        host: host(),
        actor: HostActorId::trusted("old-reviewer[bot]"),
    };
    let new_actor = HostActorRef {
        host: host(),
        actor: HostActorId::trusted("new-reviewer[bot]"),
    };
    let mut cfg_old = config();
    cfg_old.host.actors.push(RoleBinding {
        role: ActorRole::Review,
        actor: old_actor.clone(),
        credential_ref: CredentialRef::trusted("cred-old-review"),
    });
    let mut cfg_new = config();
    cfg_new.host.actors.push(RoleBinding {
        role: ActorRole::Review,
        actor: new_actor,
        credential_ref: CredentialRef::trusted("cred-new-review"),
    });
    let store = SqliteStore::in_memory(1).unwrap();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    adapter.client_mut().set_host_instance("test-host");
    adapter.client_mut().set_viewer("pub-agent");
    let head = rev(&hex40('a'));
    adapter
        .client_mut()
        .seed_branch(&repo(), "feat-adopted", &head.object);
    adapter
        .client_mut()
        .seed_branch(&repo(), "main", &hex40('b'));
    let pull = adapter
        .client_mut()
        .open_pull(&repo(), "feat-adopted", "main", "t", "b")
        .unwrap();
    let change = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted(pull.id.clone()),
        display_number: Some(pull.display_number),
    };
    let adopt = |cfg: &WorkloopConfig, key: &str| -> (WorkId, ExecutionId) {
        let d = handle_command(
            &store,
            cfg,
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
                        change: change.clone(),
                        source_branch: "feat-adopted".into(),
                        target_branch: "main".into(),
                        head: head.clone(),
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
            panic!("adopt {key}: {d:?}")
        };
        (work_id.unwrap(), execution_id)
    };
    let (old_work, old_eid) = adopt(&cfg_old, "k-adopt-old-actor");
    adapter
        .ingest(
            &store,
            &cfg_old,
            obs(
                &old_work,
                &old_eid,
                None,
                NOW + 1,
                ObservationFact::Review {
                    target: DiffTarget {
                        change: change.clone(),
                        head: head.clone(),
                        base: None,
                        target_revision: None,
                    },
                    source: old_actor.actor.as_str().into(),
                    source_revision: Some("rv-old".into()),
                    completeness: Completeness::Complete,
                    occurrences: vec![OccurrenceInput {
                        source_key: "f-old".into(),
                        content_digest: None,
                        severity: Some("bug".into()),
                        position: Some("src/a.rs:1".into()),
                        thread_id: None,
                        summary: Some("old finding".into()),
                        disposition: None,
                    }],
                },
            ),
            NOW + 1,
        )
        .unwrap();
    let publication = store
        .transact(|tx| tx.publications_for_work(&old_work))
        .unwrap()
        .remove(0);
    finish_execution(&store, &old_eid);
    let (new_work, _new_eid) = adopt(&cfg_new, "k-adopt-new-actor");
    adapter.client_mut().seed_review_with_body(
        &repo(),
        change.change_request.as_str(),
        "rv-publication",
        &head.object,
        old_actor.actor.as_str(),
        &publication.body,
    );

    adapter
        .refresh_change(&store, &cfg_new, &change, NOW + 10)
        .unwrap();

    let recorded = observations(&store, &new_work);
    assert!(
        recorded.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review {
                target,
                completeness: Completeness::Complete,
                occurrences,
                source,
                ..
            } if target.head.object == head.object
                && occurrences.is_empty()
                && source == "github.reviews"
        )),
        "the re-adopted Work records its complete-empty stream round"
    );
    assert!(
        !recorded.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review {
                source_revision: Some(id),
                ..
            } if id == "rv-publication"
        )),
        "the old Work's verdict review is excluded despite the actor replacement"
    );
    let rounds = store.transact(|tx| tx.rounds_for_work(&new_work)).unwrap();
    let current = rounds
        .iter()
        .find(|round| round.target.head.object == head.object)
        .expect("the empty stream seals a round for the re-adopted Work");
    assert_eq!(current.completeness, "complete");
    assert!(
        store
            .transact(|tx| tx.occurrences(&current.id))
            .unwrap()
            .is_empty(),
        "the re-adopted Work's current-head round is the complete-empty round"
    );
}

/// #903 shadow-review FIND-003: taisan's own posted verdict review is
/// never ingested as review evidence. The production review poll reads
/// every remote review; a review authored by the bound review actor
/// whose exact body and commit match a recorded publication obligation
/// is taisan's own artifact, not an independent review — letting it
/// through would seal a clean empty round from the findings-free review
/// body and could supersede an inconclusive/findings verdict.
#[test]
fn own_verdict_publication_review_is_never_ingested_as_review_evidence() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.host.actors.push(RoleBinding {
        role: ActorRole::Review,
        actor: reviewer(),
        credential_ref: CredentialRef::trusted("cred-review"),
    });
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &cfg, "self-ingest");
    let eid = store
        .transact(|tx| {
            Ok(tx
                .executions_for_work(&work_id)?
                .into_iter()
                .max_by_key(|e| e.ordinal)
                .map(|e| e.id))
        })
        .unwrap()
        .unwrap();
    let target = DiffTarget {
        change: change.clone(),
        head: head.clone(),
        base: None,
        target_revision: None,
    };
    // A genuine review fact seals a findings round and commits a
    // publication obligation for this exact head.
    adapter
        .ingest(
            &store,
            &cfg,
            obs(
                &work_id,
                &eid,
                None,
                NOW + 1,
                ObservationFact::Review {
                    target: target.clone(),
                    source: "review-agent".into(),
                    source_revision: Some("rv-genuine".into()),
                    completeness: Completeness::Complete,
                    occurrences: vec![OccurrenceInput {
                        source_key: "f-1".into(),
                        content_digest: None,
                        severity: Some("bug".into()),
                        position: Some("src/a.rs:1".into()),
                        thread_id: None,
                        summary: Some("real finding".into()),
                        disposition: None,
                    }],
                },
            ),
            NOW + 1,
        )
        .unwrap();
    let publication = store
        .transact(|tx| tx.publications_for_work(&work_id))
        .unwrap()
        .remove(0);
    assert_eq!(
        publication.verdict,
        workloop_core::publication::PublicationVerdict::Findings
    );
    let round_before = store
        .transact(|tx| tx.latest_round(&work_id))
        .unwrap()
        .expect("findings round sealed")
        .set_digest;
    // The remote now carries taisan's own posted verdict review: exact
    // recorded body, bound head, bound review actor.
    adapter.client_mut().seed_review_with_body(
        &repo(),
        change.change_request.as_str(),
        "rv-publication",
        &head.object,
        "review-agent",
        &publication.body,
    );
    let publications_before = store
        .transact(|tx| tx.publications_for_work(&work_id))
        .unwrap()
        .len();

    adapter
        .refresh_change(&store, &cfg, &change, NOW + 10)
        .unwrap();

    let recorded = observations(&store, &work_id);
    assert!(
        !recorded.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review {
                source,
                source_revision: Some(id),
                ..
            } if source == "review-agent" && id == "rv-publication"
        )),
        "taisan's own posted verdict review must not become review evidence"
    );
    assert_eq!(
        store
            .transact(|tx| tx.latest_round(&work_id))
            .unwrap()
            .expect("round remains")
            .set_digest,
        round_before,
        "the own verdict review cannot seal a new clean pass round"
    );
    assert_eq!(
        store
            .transact(|tx| tx.publications_for_work(&work_id))
            .unwrap()
            .len(),
        publications_before,
        "no pass publication supersedes the findings obligation"
    );

    // A genuine review by the same actor with a different body is still
    // ingested: the exclusion keys on the recorded publication body.
    adapter.client_mut().seed_changes_requested_review(
        &repo(),
        change.change_request.as_str(),
        "rv-real",
        &head.object,
        "review-agent",
        "real reviewer findings",
    );
    adapter
        .refresh_change(&store, &cfg, &change, NOW + 20)
        .unwrap();
    let recorded = observations(&store, &work_id);
    assert!(
        recorded.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review {
                source_revision: Some(id),
                ..
            } if id == "rv-real"
        )),
        "a genuine review by the same actor remains review evidence"
    );
}

/// #904 — inline comments attached to taisan's own verdict-publication
/// review are part of that artifact, never independent review
/// findings: a poll that also sees an independent review must filter
/// the own review's inline comments out of the ingested occurrence set.
#[test]
fn own_verdict_publication_inline_comments_are_not_ingested_as_review_findings() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.host.actors.push(RoleBinding {
        role: ActorRole::Review,
        actor: reviewer(),
        credential_ref: CredentialRef::trusted("cred-review"),
    });
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &cfg, "self-inline-ingest");
    let eid = store
        .transact(|tx| {
            Ok(tx
                .executions_for_work(&work_id)?
                .into_iter()
                .max_by_key(|e| e.ordinal)
                .map(|e| e.id))
        })
        .unwrap()
        .unwrap();
    let target = DiffTarget {
        change: change.clone(),
        head: head.clone(),
        base: None,
        target_revision: None,
    };
    adapter
        .ingest(
            &store,
            &cfg,
            obs(
                &work_id,
                &eid,
                None,
                NOW + 1,
                ObservationFact::Review {
                    target: target.clone(),
                    source: "review-agent".into(),
                    source_revision: Some("rv-genuine".into()),
                    completeness: Completeness::Complete,
                    occurrences: vec![OccurrenceInput {
                        source_key: "f-1".into(),
                        content_digest: None,
                        severity: Some("bug".into()),
                        position: Some("src/a.rs:1".into()),
                        thread_id: None,
                        summary: Some("real finding".into()),
                        disposition: None,
                    }],
                },
            ),
            NOW + 1,
        )
        .unwrap();
    let publication = store
        .transact(|tx| tx.publications_for_work(&work_id))
        .unwrap()
        .remove(0);
    assert_eq!(publication.inline_comments.len(), 1);
    let own_comment_body = publication.inline_comments[0].body.clone();

    // The remote holds taisan's own verdict review (summary body and
    // its attached inline comment) plus a genuine independent review on
    // the same head.
    adapter.client_mut().seed_review_with_body(
        &repo(),
        change.change_request.as_str(),
        "rv-publication",
        &head.object,
        "review-agent",
        &publication.body,
    );
    adapter.client_mut().seed_review_finding(
        &repo(),
        change.change_request.as_str(),
        "rv-publication",
        &head.object,
        &own_comment_body,
    );
    adapter.client_mut().seed_review_reply_at(
        &repo(),
        change.change_request.as_str(),
        "rv-publication",
        &head.object,
        "src/a.rs",
        1,
        "human reply on own artifact",
    );
    adapter.client_mut().seed_review_with_body(
        &repo(),
        change.change_request.as_str(),
        "rv-real",
        &head.object,
        "review-agent",
        "independent review",
    );
    adapter.client_mut().seed_review_finding(
        &repo(),
        change.change_request.as_str(),
        "rv-real",
        &head.object,
        "real independent finding",
    );

    adapter
        .refresh_change(&store, &cfg, &change, NOW + 10)
        .unwrap();
    let recorded = observations(&store, &work_id);
    assert!(
        !recorded.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review {
                source_revision: Some(id),
                ..
            } if id == "rv-publication"
        )),
        "taisan's own verdict review is never a review fact"
    );
    let real = recorded
        .iter()
        .find_map(|o| match &o.fact {
            ObservationFact::Review {
                source_revision: Some(id),
                occurrences,
                ..
            } if id == "rv-real" => Some(occurrences),
            _ => None,
        })
        .expect("independent review fact");
    assert!(
        !real
            .iter()
            .any(|occurrence| occurrence.summary.as_deref() == Some(own_comment_body.as_str())),
        "own verdict inline comments must not enter the occurrence set"
    );
    assert!(
        real.iter()
            .any(|occurrence| occurrence.summary.as_deref() == Some("real independent finding")),
        "an independent review's findings are still ingested"
    );
    assert!(
        real.iter()
            .any(|occurrence| occurrence.summary.as_deref() == Some("human reply on own artifact")),
        "replies attached to taisan's own review remain independent review evidence"
    );
}

/// #904 shadow-review round on `d874a66c99ff`: a reply on taisan's own
/// verdict-publication review thread is independent review evidence even
/// when that own review is the only review on the current head — the poll
/// records it instead of taking the own-artifact early return.
#[test]
fn own_verdict_publication_reply_alone_is_ingested_as_review_evidence() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.host.actors.push(RoleBinding {
        role: ActorRole::Review,
        actor: reviewer(),
        credential_ref: CredentialRef::trusted("cred-review"),
    });
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &cfg, "self-reply-ingest");
    let eid = store
        .transact(|tx| {
            Ok(tx
                .executions_for_work(&work_id)?
                .into_iter()
                .max_by_key(|e| e.ordinal)
                .map(|e| e.id))
        })
        .unwrap()
        .unwrap();
    let target = DiffTarget {
        change: change.clone(),
        head: head.clone(),
        base: None,
        target_revision: None,
    };
    adapter
        .ingest(
            &store,
            &cfg,
            obs(
                &work_id,
                &eid,
                None,
                NOW + 1,
                ObservationFact::Review {
                    target: target.clone(),
                    source: "review-agent".into(),
                    source_revision: Some("rv-genuine".into()),
                    completeness: Completeness::Complete,
                    occurrences: vec![OccurrenceInput {
                        source_key: "f-1".into(),
                        content_digest: None,
                        severity: Some("bug".into()),
                        position: Some("src/a.rs:1".into()),
                        thread_id: None,
                        summary: Some("real finding".into()),
                        disposition: None,
                    }],
                },
            ),
            NOW + 1,
        )
        .unwrap();
    let publication = store
        .transact(|tx| tx.publications_for_work(&work_id))
        .unwrap()
        .remove(0);
    let own_comment_body = publication.inline_comments[0].body.clone();

    // The only review on the head is taisan's own publication review,
    // carrying its top-level inline comment and a human reply on that
    // thread.
    adapter.client_mut().seed_review_with_body(
        &repo(),
        change.change_request.as_str(),
        "rv-publication",
        &head.object,
        "review-agent",
        &publication.body,
    );
    adapter.client_mut().seed_review_finding_at(
        &repo(),
        change.change_request.as_str(),
        "rv-publication",
        &head.object,
        "src/a.rs",
        1,
        &own_comment_body,
    );
    adapter.client_mut().seed_review_reply_at(
        &repo(),
        change.change_request.as_str(),
        "rv-publication",
        &head.object,
        "src/a.rs",
        1,
        "human reply on own artifact",
    );

    adapter
        .refresh_change(&store, &cfg, &change, NOW + 10)
        .unwrap();
    let recorded = observations(&store, &work_id);
    assert!(
        !recorded.iter().any(|o| matches!(
            &o.fact,
            ObservationFact::Review {
                source_revision: Some(id),
                ..
            } if id == "rv-publication"
        )),
        "taisan's own verdict review is never a review fact"
    );
    let stream = recorded
        .iter()
        .find_map(|o| match &o.fact {
            ObservationFact::Review {
                target,
                completeness: Completeness::Complete,
                occurrences,
                source,
                ..
            } if target.head.object == head.object && source == "github.reviews" => {
                Some(occurrences)
            }
            _ => None,
        })
        .expect("reply-only review fact on the current head");
    assert!(
        stream
            .iter()
            .any(|occurrence| occurrence.summary.as_deref() == Some("human reply on own artifact")),
        "a reply on an own verdict review thread is ingested as review evidence"
    );
    assert!(
        !stream
            .iter()
            .any(|occurrence| occurrence.summary.as_deref() == Some(own_comment_body.as_str())),
        "the own verdict inline comment stays excluded"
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
        "foreign-commenter",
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
        "pub-agent",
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
    adapter.client_mut().set_host_instance("test-host");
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
    adapter.client_mut().set_host_instance("test-host");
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

/// #334 — the upsert's already-current step writes nothing: the
/// remote stores the intent's body under our own authorship, so the
/// guarded write settles `applied` on the listing alone — `applied`
/// records host writes, and a no-op is not one.
#[test]
fn an_upsert_comment_already_current_writes_nothing_and_records_no_write() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, opened_head) = push_and_open(&mut adapter, &store, &config, "upcur");
    let marker = "wl-review-status-x";
    adapter.client_mut().seed_comment(
        &repo(),
        change.change_request.as_str(),
        marker,
        "review status: armed\n\n<!-- wl-review-status-x -->",
        "pub-agent",
    );

    let upsert = insert_intent(
        &store,
        &work_id,
        HostAction::UpsertComment {
            change: change.clone(),
            expected_head: opened_head,
            marker: marker.into(),
            body: "review status: armed".into(),
        },
    );
    let writes_before = adapter.client().writes().len();
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(intent_status(&store, &upsert), HostActionStatus::Applied);
    assert_eq!(
        adapter.client().writes().len(),
        writes_before,
        "the current stored body needs no write: {:?}",
        adapter.client().writes()
    );
    assert!(
        !adapter
            .applied()
            .iter()
            .any(|a| a.starts_with("upsert_comment:")),
        "a no-op upsert records no host write: {:?}",
        adapter.applied()
    );
}

/// #902 — an identical leading-marker shadow-status body is a no-op
/// even when the stored comment carries the transport's trailing copy
/// of the same marker: `logical_comment_body` strips only the tail.
#[test]
fn a_shadow_status_upsert_with_identical_leading_marker_body_writes_nothing() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, opened_head) = push_and_open(&mut adapter, &store, &config, "shadowcur");
    let body = "<!-- shadow-status -->\n<!-- shadow-status {\"current_head\":\"h1\"} -->\n🤖 **Shadow review status** — head `h1` · updated 2023-11-14T22:13:20Z\n\n**✅ No open findings**\nNo open findings are recorded at this head.\n\nNext: nothing to chase — any later finding appears in a fresh verdict.\n\n| Severity | Finding | Thread |\n|---|---|---|\n| — | (none open at last verdict) | — |\n\n<sub>verdict `—` · snapshot `—` · latest evidence head `h1`</sub>";
    adapter.client_mut().seed_comment(
        &repo(),
        change.change_request.as_str(),
        "shadow-status",
        &format!("{body}\n\n<!-- shadow-status -->"),
        "pub-agent",
    );

    let upsert = insert_intent(
        &store,
        &work_id,
        HostAction::UpsertComment {
            change: change.clone(),
            expected_head: opened_head,
            marker: "shadow-status".into(),
            body: body.into(),
        },
    );
    let writes_before = adapter.client().writes().len();
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(intent_status(&store, &upsert), HostActionStatus::Applied);
    assert_eq!(
        adapter.client().writes().len(),
        writes_before,
        "the current stored body needs no write: {:?}",
        adapter.client().writes()
    );
    assert!(
        !adapter
            .applied()
            .iter()
            .any(|a| a.starts_with("upsert_comment:")),
        "a no-op upsert records no host write: {:?}",
        adapter.applied()
    );
    let comments = adapter
        .client_mut()
        .issue_comments(&repo(), &change.change_request)
        .unwrap();
    assert_eq!(comments.len(), 1);
}

/// #902 — the hermes shadow-status marker locates and patches the one
/// status comment in place even though the logical body itself starts
/// with `<!-- shadow-status -->` and the transport appends its own
/// trailing copy of the same marker.
#[test]
fn a_shadow_status_upsert_keeps_one_marked_comment_across_states() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, opened_head) = push_and_open(&mut adapter, &store, &config, "shadowst");

    let first_body = "<!-- shadow-status -->\n<!-- shadow-status {\"current_head\":\"h1\"} -->\n🤖 **Shadow review status** — head `h1` · updated 2023-11-14T22:13:20Z\n\n**⏳ Review in progress on this head**\nA review of `h1` is dispatched and has not concluded.\n\nNext: wait for the in-flight review — its verdict replaces this state.\n\n| Severity | Finding | Thread |\n|---|---|---|\n| — | (none open at last verdict) | — |\n\n<sub>verdict `—` · snapshot `—` · latest evidence head `h1`</sub>";
    let second_body =
        first_body.replace("⏳ Review in progress on this head", "✅ No open findings");

    let first = insert_intent(
        &store,
        &work_id,
        HostAction::UpsertComment {
            change: change.clone(),
            expected_head: opened_head.clone(),
            marker: "shadow-status".into(),
            body: first_body.into(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(intent_status(&store, &first), HostActionStatus::Applied);

    let second = insert_intent(
        &store,
        &work_id,
        HostAction::UpsertComment {
            change: change.clone(),
            expected_head: opened_head,
            marker: "shadow-status".into(),
            body: second_body.clone(),
        },
    );
    adapter.apply_outbox(&store, &config, NOW).unwrap();
    assert_eq!(intent_status(&store, &second), HostActionStatus::Applied);

    let comments = adapter
        .client_mut()
        .issue_comments(&repo(), &change.change_request)
        .unwrap();
    assert_eq!(
        comments.len(),
        1,
        "one status comment, patched in place: {comments:?}"
    );
    assert!(comments[0].body.starts_with("<!-- shadow-status -->"));
    assert!(comments[0].body.contains("**✅ No open findings**"));
    assert!(comments[0].author == "pub-agent");
    let status_writes: Vec<_> = adapter
        .client()
        .writes()
        .iter()
        .filter(|w| w.starts_with("upsert_comment:") || w.starts_with("post_comment:"))
        .collect();
    assert_eq!(
        status_writes.len(),
        2,
        "one create + one patch, no duplicate create: {:?}",
        adapter.client().writes()
    );
}

fn verified_fixed_marker_body(finding_key: &str, head_sha: &str) -> String {
    let marker = serde_json::json!({
        "category": "bug",
        "claim": "the finding",
        "content_sha256": "c".repeat(64),
        "finding_key": finding_key,
        "head_sha": head_sha,
        "line": 10,
        "path": "src/lib.rs",
    });
    format!(
        "🤖 **Shadow review** — machine-generated candidate findings (advisory; not a merge gate).\n\n\
         🔴 **bug** — the finding\n\nevidence: src/lib.rs:10\n\n\
         <!-- shadow-review {} -->",
        serde_json::to_string(&marker).unwrap()
    )
}

fn outdate_action(
    change: &ChangeRequestRef,
    head: &CommitRevision,
    finding_key: &str,
    marker: &str,
) -> (HostAction, String, String) {
    let (resolved, unresolved) = workloop_core::publication::verified_fixed_reply_bodies(
        finding_key,
        &head.object,
        workloop_core::publication::FixEvidence::CodeChange,
    );
    (
        HostAction::OutdateReviewFinding {
            change: change.clone(),
            publication_id: "pub-1".into(),
            head: head.clone(),
            prior_head: "head-0".into(),
            finding_key: finding_key.into(),
            path: Some("src/lib.rs".into()),
            line: Some(10),
            evidence: workloop_core::publication::FixEvidence::CodeChange,
            reply_marker: marker.into(),
            resolved_body: resolved.clone(),
            unresolved_body: unresolved.clone(),
        },
        resolved,
        unresolved,
    )
}

/// #936 — a definite resolution refusal degrades boundedly to the
/// hermes unresolved reply (never claiming a resolution), on the proven
/// own-authored finding thread only.
#[test]
fn verified_fixed_resolution_refusal_degrades_to_the_unresolved_reply() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "vf-degrade");
    let key = workloop_core::publication::finding_key_for_source_key("src/lib.rs:10:bug");
    let marker = "wl-review-verified-fixed-degrade";
    adapter
        .client_mut()
        .add_thread(&repo(), change.change_request.as_str(), "th-1");
    adapter.client_mut().add_thread_comment(
        "th-1",
        "root-1",
        "pub-agent",
        &verified_fixed_marker_body(&key, "head-0"),
    );
    adapter
        .client_mut()
        .refuse_next("resolve_thread", "thread resolution refused");
    let (action, _resolved, unresolved) = outdate_action(&change, &head, &key, marker);
    let action_id = insert_intent(&store, &work_id, action);
    adapter.apply_outbox(&store, &config, NOW).unwrap();

    assert_eq!(intent_status(&store, &action_id), HostActionStatus::Applied);
    assert!(
        intent_status_effects(&store, &action_id)
            .iter()
            .any(|effect| {
                matches!(effect, NormalizedEffectFact::ReplyPosted { marker: m, .. } if m == marker)
            })
    );
    let thread = adapter.client_mut().thread("th-1").expect("thread");
    assert!(!thread.resolved, "refused resolution never claims resolved");
    assert_eq!(thread.comments.len(), 2);
    let reply = &thread.comments[1];
    assert!(reply.body.ends_with(&format!("\n\n<!-- {marker} -->")));
    assert_eq!(
        reply
            .body
            .strip_suffix(&format!("\n\n<!-- {marker} -->"))
            .unwrap(),
        unresolved
    );
    assert!(reply.body.contains("\"thread_resolved\":false"));
    assert!(
        !adapter
            .client()
            .writes()
            .iter()
            .any(|write| write.starts_with("resolve_thread:"))
    );
    assert!(
        adapter
            .client()
            .writes()
            .iter()
            .any(|write| write.starts_with("thread_reply:"))
    );
}

/// #936 — a lost reply response reconciles against the observed own
/// reply marker without blind-retrying the reply or resolving twice.
#[test]
fn verified_fixed_lost_reply_response_reconciles_without_a_duplicate() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "vf-lost");
    let key = workloop_core::publication::finding_key_for_source_key("src/lib.rs:10:bug");
    let marker = "wl-review-verified-fixed-lost";
    adapter
        .client_mut()
        .add_thread(&repo(), change.change_request.as_str(), "th-1");
    adapter.client_mut().add_thread_comment(
        "th-1",
        "root-1",
        "pub-agent",
        &verified_fixed_marker_body(&key, "head-0"),
    );
    adapter.client_mut().lose_response("reply_on_thread");
    let (action, resolved, _unresolved) = outdate_action(&change, &head, &key, marker);
    let action_id = insert_intent(&store, &work_id, action);
    adapter.apply_outbox(&store, &config, NOW).unwrap();

    assert!(matches!(
        intent_status(&store, &action_id),
        HostActionStatus::Unknown { .. }
    ));
    let reconciled = adapter.reconcile_outstanding(&store, &config, NOW).unwrap();
    assert_eq!(reconciled, vec![action_id.clone()]);
    assert_eq!(intent_status(&store, &action_id), HostActionStatus::Applied);
    let thread = adapter.client_mut().thread("th-1").expect("thread");
    assert!(thread.resolved);
    assert_eq!(
        thread.comments.len(),
        2,
        "one original comment plus exactly one reply: {:?}",
        thread.comments
    );
    let reply = &thread.comments[1];
    assert_eq!(
        reply
            .body
            .strip_suffix(&format!("\n\n<!-- {marker} -->"))
            .unwrap(),
        resolved.as_str()
    );
}

/// #936 — a human-authored comment carrying a forged own marker (or an
/// own comment whose marker names another finding/head) is never
/// replied to or resolved.
#[test]
fn verified_fixed_never_touches_foreign_or_forged_marker_threads() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "vf-forged-gh");
    let key = workloop_core::publication::finding_key_for_source_key("src/lib.rs:10:bug");
    let marker = "wl-review-verified-fixed-forged-gh";
    adapter
        .client_mut()
        .add_thread(&repo(), change.change_request.as_str(), "th-human");
    adapter.client_mut().add_thread_comment(
        "th-human",
        "root-1",
        "human-reviewer",
        &verified_fixed_marker_body(&key, "head-0"),
    );
    let (action, _, _) = outdate_action(&change, &head, &key, marker);
    let action_id = insert_intent(&store, &work_id, action);
    adapter.apply_outbox(&store, &config, NOW).unwrap();

    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Failed {
            reason: "no proven own-authored finding thread".into()
        }
    );
    let thread = adapter.client_mut().thread("th-human").expect("thread");
    assert!(!thread.resolved);
    assert_eq!(thread.comments.len(), 1);
    assert!(!adapter.client().writes().iter().any(|write| {
        write.starts_with("thread_reply:") || write.starts_with("resolve_thread:")
    }));
}

/// #936 — resolution alone never settles the lifecycle applied: the
/// verified-fixed reply is required, so a resolved thread without the
/// tracking reply reconciles absent (failed), never applied.
#[test]
fn verified_fixed_resolution_without_reply_never_settles_applied() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "vf-no-reply");
    let key = workloop_core::publication::finding_key_for_source_key("src/lib.rs:10:bug");
    let marker = "wl-review-verified-fixed-no-reply";
    adapter
        .client_mut()
        .add_thread(&repo(), change.change_request.as_str(), "th-1");
    adapter.client_mut().add_thread_comment(
        "th-1",
        "root-1",
        "pub-agent",
        &verified_fixed_marker_body(&key, "head-0"),
    );
    // The thread was resolved by our own actor, but the reply never landed.
    adapter
        .client_mut()
        .resolve_thread(&repo(), "th-1")
        .unwrap();
    let (action, _, _) = outdate_action(&change, &head, &key, marker);
    let action_id = insert_intent(&store, &work_id, action);
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateHostActionIntent {
                action_id: action_id.clone(),
                status: HostActionStatus::Unknown {
                    reason: "response lost".into(),
                },
                authenticated_actor: None,
                effects: vec![],
            })
        })
        .unwrap();
    adapter.reconcile_outstanding(&store, &config, NOW).unwrap();
    assert!(matches!(
        intent_status(&store, &action_id),
        HostActionStatus::Failed { .. }
    ));
    let thread = adapter.client_mut().thread("th-1").expect("thread");
    assert_eq!(thread.comments.len(), 1, "no reply was fabricated");
    assert!(
        !adapter
            .client()
            .writes()
            .iter()
            .any(|write| write.starts_with("thread_reply:"))
    );
}

/// #936 — an incomplete comment page or multiple tracking-marker
/// replies are indeterminate, never definitive absence or an arbitrary
/// pick that would authorize a duplicate reply.
#[test]
fn verified_fixed_truncated_or_ambiguous_reply_listing_stays_indeterminate() {
    for (tag, truncated, duplicate_reply) in
        [("report-trunc", true, false), ("report-multi", false, true)]
    {
        let store = SqliteStore::in_memory(1).unwrap();
        let config = config();
        let mut adapter = Adapter::new(InMemoryGitHub::new());
        let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, tag);
        let key = workloop_core::publication::finding_key_for_source_key("src/lib.rs:10:bug");
        let marker = "wl-review-verified-fixed-indeterminate";
        adapter
            .client_mut()
            .add_thread(&repo(), change.change_request.as_str(), "th-1");
        adapter.client_mut().add_thread_comment(
            "th-1",
            "root-1",
            "pub-agent",
            &verified_fixed_marker_body(&key, "head-0"),
        );
        if truncated {
            adapter.client_mut().set_thread_comments_truncated("th-1");
        }
        if duplicate_reply {
            let envelope = format!("\n\n<!-- {marker} -->");
            adapter.client_mut().add_thread_comment(
                "th-1",
                "reply-1",
                "pub-agent",
                &format!("first reply{envelope}"),
            );
            adapter.client_mut().add_thread_comment(
                "th-1",
                "reply-2",
                "pub-agent",
                &format!("second reply{envelope}"),
            );
        }
        let (action, _, _) = outdate_action(&change, &head, &key, marker);
        let action_id = insert_intent(&store, &work_id, action);
        adapter.apply_outbox(&store, &config, NOW).unwrap();
        assert_eq!(
            intent_status(&store, &action_id),
            HostActionStatus::Pending,
            "{tag}: indeterminate read leaves the intent pending"
        );
        assert!(!adapter.client().writes().iter().any(|write| {
            write.starts_with("thread_reply:") || write.starts_with("resolve_thread:")
        }));
    }
}

/// #936 — when thread resolution succeeds and the reply is definitively
/// refused, the failed receipt still records the already-applied
/// ThreadResolved effect instead of misstating the remote as untouched.
#[test]
fn verified_fixed_reply_refusal_after_resolution_records_the_resolution_effect() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, head) = push_and_open(&mut adapter, &store, &config, "vf-partial");
    let key = workloop_core::publication::finding_key_for_source_key("src/lib.rs:10:bug");
    let marker = "wl-review-verified-fixed-partial";
    adapter
        .client_mut()
        .add_thread(&repo(), change.change_request.as_str(), "th-1");
    adapter.client_mut().add_thread_comment(
        "th-1",
        "root-1",
        "pub-agent",
        &verified_fixed_marker_body(&key, "head-0"),
    );
    adapter
        .client_mut()
        .refuse_next("reply_on_thread", "reply refused");
    let (action, _, _) = outdate_action(&change, &head, &key, marker);
    let action_id = insert_intent(&store, &work_id, action);
    adapter.apply_outbox(&store, &config, NOW).unwrap();

    assert!(matches!(
        intent_status(&store, &action_id),
        HostActionStatus::Failed { .. }
    ));
    assert!(
        intent_status_effects(&store, &action_id)
            .iter()
            .any(|effect| { matches!(effect, NormalizedEffectFact::ThreadResolved { .. }) })
    );
    let thread = adapter.client_mut().thread("th-1").expect("thread");
    assert!(thread.resolved, "the resolution really landed");
    assert_eq!(thread.comments.len(), 1, "no reply landed");
}

/// #936 — the webhook-triggered review-state read (no poll head) still
/// records bounded prior→current diff evidence before the review facts
/// seal, so verified-fixed reconciliation is not starved on that path.
#[test]
fn review_webhook_diff_evidence_is_recorded_against_the_fresh_pull_head() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    let (work_id, change, opened_head) = push_and_open(&mut adapter, &store, &config, "vf-webhook");
    let prior_body = "prior review body";
    let publication = workloop_core::publication::ReviewPublication {
        publication_id: "pub-prior-webhook".into(),
        work_id: work_id.clone(),
        repository: change.repository.clone(),
        change_request: change.change_request.as_str().to_string(),
        change: change.clone(),
        head: rev("head-0"),
        verdict: workloop_core::publication::PublicationVerdict::Findings,
        findings_count: 1,
        verdict_sha256: "a".repeat(64),
        snapshot_id: "live-test-pr-1".into(),
        snapshot_sha256: "b".repeat(64),
        category_counts: Vec::new(),
        reconciled_counts: workloop_core::publication::ReconciledCounts::default(),
        run_id: "run-0".into(),
        round_id: None,
        marker: "wl-review-verdict-pub-prior-webhook".into(),
        body: prior_body.into(),
        inline_comments: Vec::new(),
        lifecycle: workloop_core::publication::FindingLifecycle::default(),
        action_id: None,
        state: workloop_core::publication::PublicationState::Delivered,
        attempts: 1,
        last_failure: None,
        recorded_seq: 0,
        delivered_seq: None,
    };
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertReviewPublication {
                publication: workloop_core::publication::ReviewPublication {
                    recorded_seq: seq,
                    ..publication
                },
                expected_seq: 0,
            })
        })
        .unwrap();
    adapter.client_mut().set_compare_files(
        &repo(),
        "head-0",
        &opened_head.object,
        vec![workloop_core::publication::ReviewDiffFile {
            path: "src/lib.rs".into(),
            patch: "@@ -8,5 +8,4 @@\n line8\n line9\n-line10 old\n line11\n line12\n".into(),
        }],
    );
    let delivery = WebhookDelivery {
        event_id: "wh-review-vf".into(),
        emitted_at: NOW,
        fact: WebhookFact::Review {
            change: change.clone(),
            head: opened_head.clone(),
            review_id: "rv-webhook".into(),
            source: "pub-agent".into(),
        },
    };
    adapter
        .deliver_webhook(&store, &config, &delivery, NOW)
        .unwrap();
    let observations = store
        .transact(|tx| tx.observations_for_change(&change))
        .unwrap();
    assert!(
        observations.iter().any(|observation| matches!(
            &observation.fact,
            ObservationFact::ReviewDiff {
                from_head,
                to_head,
                files,
                ..
            } if from_head.object == "head-0"
                && to_head.object == opened_head.object
                && files.iter().any(|file| file.path == "src/lib.rs")
        )),
        "webhook review-state read records prior→current diff evidence"
    );
}
