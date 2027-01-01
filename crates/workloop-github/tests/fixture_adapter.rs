//! Fixture host adapter contract: `apply_outbox` drains only recorded
//! `HostActionIntent` rows, re-checks the synthetic remote head
//! immediately before each write, and reports every result as a
//! `host_action_result` Observation reconciled by action ID.

use std::collections::BTreeSet;

use workloop_core::command::*;
use workloop_core::domain::*;
use workloop_core::identity::*;
use workloop_core::observation::*;
use workloop_core::store::*;
use workloop_core::work::{
    HostTemplate, IngestReceipt, WorkloopConfig, admit_queued, handle_command, handle_observation,
};
use workloop_github::fixture::{CredentialBook, FixtureGithub};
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

fn target(object: &str) -> DiffTarget {
    DiffTarget {
        change: change(),
        head: rev(object),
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

fn reviewer() -> HostActorRef {
    HostActorRef {
        host: host(),
        actor: HostActorId::trusted("coding-worker-shadow-review[bot]"),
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
            actors: vec![
                RoleBinding {
                    role: ActorRole::Publication,
                    actor: publisher(),
                    credential_ref: CredentialRef::trusted("cred-publication"),
                },
                RoleBinding {
                    role: ActorRole::Review,
                    actor: reviewer(),
                    credential_ref: CredentialRef::trusted("cred-review"),
                },
            ],
        },
        declared_capabilities: BTreeSet::from([
            HostCapability::RepositoryRead,
            HostCapability::PushRef,
            HostCapability::ChangeRequestCreate,
            HostCapability::ChangeRequestRead,
            HostCapability::ChecksRead,
            HostCapability::ReviewFindingsRead,
            HostCapability::ReviewFeedback,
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

/// Authorize the capabilities a recorded stage effect needs.
fn authorize(store: &SqliteStore, capabilities: &[HostCapability]) {
    handle_observation(
        store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: None,
            fact: ObservationFact::CapabilityReport {
                host: host(),
                capabilities: capabilities
                    .iter()
                    .map(|capability| CapabilityEntry {
                        capability: *capability,
                        support: CapabilityState::Supported,
                        authorization: CapabilityState::Authorized,
                    })
                    .collect(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}

/// Seal one complete, finding-free review verdict for `head` under the
/// given config — the commit path that mints the publication obligation.
fn seal_pass_verdict(store: &SqliteStore, config: &WorkloopConfig, work_id: &WorkId, head: &str) {
    handle_observation(
        store,
        config,
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::Review {
                target: target(head),
                source: reviewer().actor.as_str().into(),
                source_revision: None,
                completeness: Completeness::Complete,
                occurrences: vec![],
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}

/// Mirror the hermes watcher's `VERDICT_RE` extraction over a review
/// body: `verdict \`<1-12+ lowercase hex>\` on \`<1-12+ lowercase hex>\``.
fn hermes_watcher_verdict(body: &str) -> Option<(String, String)> {
    let needle = "verdict `";
    let start = body.find(needle)?;
    let rest = &body[start + needle.len()..];
    let (verdict, rest) = rest.split_once("` on `")?;
    let head = rest.split('`').next()?;
    let hex_len = |value: &str| {
        (6..=64).contains(&value.len()) && value.chars().all(|c| matches!(c, '0'..='9' | 'a'..='f'))
    };
    if hex_len(verdict) && hex_len(head) {
        // Mirror Python's `[:12]` slice: a valid 6..=11 hex token has
        // no panic and yields the whole token.
        Some((
            verdict[..verdict.len().min(12)].to_string(),
            head[..head.len().min(12)].to_string(),
        ))
    } else {
        None
    }
}

fn insert_intent(store: &SqliteStore, work_id: &WorkId, action: HostAction) -> String {
    insert_intent_with(store, work_id, action, HostActionStatus::Pending)
}

fn insert_intent_with(
    store: &SqliteStore,
    work_id: &WorkId,
    action: HostAction,
    status: HostActionStatus,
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
                    role: ActorRole::Publication,
                    actor: publisher(),
                    action,
                    payload_digest: "test".into(),
                    status,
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

fn record_finished_coding(tx: &mut dyn TxView, eid: &ExecutionId) -> Result<(), StoreError> {
    let request = tx
        .pending_requests()?
        .into_iter()
        .find(|request| request.execution_id == *eid)
        .expect("admitted coding request");
    let coding_invocation = InvocationId(format!("{}-coding", eid.0));
    tx.apply(&Effect::InsertInvocation {
        invocation: Invocation {
            id: coding_invocation.clone(),
            request_id: request.request_id.clone(),
            execution_id: eid.clone(),
            role: InvocationRole::Coding,
            state: InvocationState::Done,
            process_identity: None,
            required_artifacts: vec![artifact("artifact.json")],
            evidence_refs: vec![],
            descendants: vec![],
        },
    })?;
    // The produced revision's durable record (Stage C, M01): the
    // acknowledged handoff is what makes the writer's produced commit
    // the completion/publication basis — `Artifact::Present` facts
    // alone leave the newest produced revision in flight.
    let seq = tx.alloc_seq()?;
    tx.apply(&Effect::UpsertHandoff {
        handoff: ArtifactHandoff {
            artifact_id: format!("{}/artifact.json", coding_invocation.0),
            invocation_id: coding_invocation,
            request_id: request.request_id,
            work_id: request.work_id,
            execution_id: eid.clone(),
            base: String::new(),
            produced: Some("artifact-digest".into()),
            manifest_digest: Some("manifest-digest".into()),
            state: HandoffState::Acknowledged,
            invalid_reason: None,
            attempt: 0,
            verification_placement: None,
            recorded_seq: seq,
        },
        expected_seq: 0,
    })?;
    // The invariant lane's own durable record: a completed read-only
    // check Invocation after the producing one. Completion and
    // publication gate on it — an assessment fact alone never
    // substitutes — and on its proven `Exited{0}` process evidence,
    // since `Done` alone only records that the process resolved.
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
        observation: Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: Some(eid.clone()),
            fact: ObservationFact::ProcessState {
                invocation_id: InvocationId(format!("{}-invariant-check", eid.0)),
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
                invocation_id: InvocationId(format!("{}-coding", eid.0)),
                required_artifact: "artifact.json".into(),
                state: ArtifactFact::Present {
                    digest: "artifact-digest".into(),
                },
            },
            observed_unix_seconds: NOW,
        },
    })
}

/// A repeated artifact report for the finished coding Invocation — the
/// observation that re-drives `maybe_publish` on the next pass.
fn artifact_report(work_id: &WorkId, eid: &ExecutionId, event: &str) -> Observation {
    Observation {
        delivery: Some(DeliveryId {
            scope: DeliveryScope::Local,
            source: "test".into(),
            event_id: event.into(),
        }),
        subject_work_id: Some(work_id.clone()),
        subject_execution_id: Some(eid.clone()),
        fact: ObservationFact::Artifact {
            invocation_id: InvocationId(format!("{}-coding", eid.0)),
            required_artifact: "artifact.json".into(),
            state: ArtifactFact::Present {
                digest: "artifact-digest".into(),
            },
        },
        observed_unix_seconds: NOW,
    }
}

/// Shared setup for completion-vs-evidence contract tests: an admitted
/// Execution parked in `Waiting/Ci` with applied push_ref and
/// open_change_request intents, so completion turns solely on the
/// current-target evidence lanes.
fn waiting_with_applied_publish(store: &SqliteStore, key: &str) -> (WorkId, ExecutionId) {
    let (work_id, eid) = submit(store, key);
    store
        .transact(|tx| admit_queued(tx, &config(), &eid, NOW).map(|_| ()))
        .unwrap();
    store
        .transact(|tx| {
            let mut e = tx.execution(&eid)?.unwrap();
            e.state = ExecutionState::Waiting;
            e.waiting_reason = Some(WaitingReason::Ci);
            record_finished_coding(tx, &eid)?;
            tx.apply(&Effect::UpdateExecution {
                execution: e,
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

#[test]
fn publish_writes_only_from_a_recorded_intent_and_reports_applied() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "k-g1");
    store
        .transact(|tx| admit_queued(tx, &config(), &eid, NOW).map(|_| ()))
        .unwrap();
    let action_id = insert_intent(
        &store,
        &work_id,
        HostAction::OpenChangeRequest {
            source_branch: "work/w-1".into(),
            target_branch: "main".into(),
            title: "t".into(),
            body: "b".into(),
        },
    );
    // The intent row exists before the simulated write happens.
    assert_eq!(intent_status(&store, &action_id), HostActionStatus::Pending);

    let mut gh = FixtureGithub::new();
    gh.apply_outbox(&store, &config(), NOW).unwrap();

    assert_eq!(intent_status(&store, &action_id), HostActionStatus::Applied);
    assert_eq!(gh.applied(), &["open_change:test-host/local-repo:cr-1"]);
    // The write surfaced the fresh head as an Observation.
    let heads = store
        .transact(|tx| {
            Ok(tx
                .observations_for_work(&work_id)?
                .iter()
                .filter(|o| matches!(o.fact, ObservationFact::ChangeHead { .. }))
                .count())
        })
        .unwrap();
    assert_eq!(heads, 1);
}

#[test]
fn head_mismatch_aborts_the_write_and_surfaces_the_fresh_head() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "k-g2");
    store
        .transact(|tx| admit_queued(tx, &config(), &eid, NOW).map(|_| ()))
        .unwrap();
    // The realistic drain context: the execution is waiting on its
    // outstanding host write, so the guarded-write refusal pauses for
    // repair under its own class.
    store
        .transact(|tx| {
            let mut w = tx.work(&work_id)?.unwrap();
            let expected = w.version;
            w.policy.transport_max_retries = 0;
            tx.apply(&Effect::UpdateWork { work: w, expected })?;
            let mut e = tx.execution(&eid)?.unwrap();
            e.state = ExecutionState::Waiting;
            e.waiting_reason = Some(WaitingReason::HostWrite);
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: ExecutionState::Ready,
            })
        })
        .unwrap();
    let mut gh = FixtureGithub::new();
    // The remote moved since the intent was recorded.
    gh.set_head("cr-1", "sha-new");
    let action_id = insert_intent(
        &store,
        &work_id,
        HostAction::UpdateChangeRequest {
            change: change(),
            expected_head: rev("sha-old"),
            title: Some("edited".into()),
            body: Some("edited body".into()),
        },
    );
    gh.apply_outbox(&store, &config(), NOW).unwrap();

    assert!(gh.applied().is_empty(), "no write on head mismatch");
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Failed {
            reason: "expected head moved".into()
        }
    );
    // A fresh change_head Observation records the actual remote head,
    // and no automatic re-issue is attempted.
    let observations = store
        .transact(|tx| tx.observations_for_work(&work_id))
        .unwrap();
    assert!(observations.iter().any(|o| matches!(
        &o.fact,
        ObservationFact::ChangeHead { change: c, head }
            if c.change_request.as_str() == "cr-1" && head.object == "sha-new"
    )));
    // A guarded-write verdict is terminal under its own class — never
    // a transport charge: the Execution parks in `stopping` with a
    // recorded `pause` desire until writer-stop proof settles it.
    let e = store.transact(|tx| tx.execution(&eid)).unwrap().unwrap();
    assert_eq!(e.state, ExecutionState::Stopping);
    assert_eq!(e.desired_action, Some(DesiredAction::Pause));
    assert!(e.pause_reason.as_deref().unwrap_or("").contains("refused"));
    gh.emit(
        &store,
        &config(),
        Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: Some(eid.clone()),
            fact: ObservationFact::ProcessState {
                invocation_id: InvocationId("inv-head".into()),
                process_identity: "1@1".into(),
                state: ProcessStateFact::Exited,
                exit_code: Some(0),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let e = store.transact(|tx| tx.execution(&eid)).unwrap().unwrap();
    assert_eq!(e.state, ExecutionState::Paused);
}

/// #455: a refused fixture push surfaces the remote's position before
/// the receipt — the same order the real adapter reports it, so a
/// receipt-driven re-issue derives its guard from observed truth.
#[test]
fn a_refused_fixture_push_surfaces_the_fresh_position() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "k-g-push-refused");
    store
        .transact(|tx| admit_queued(tx, &config(), &eid, NOW).map(|_| ()))
        .unwrap();
    let mut gh = FixtureGithub::new();
    // The remote holds a leftover head the intent's guard did not see.
    gh.set_branch(&repo(), "work/w-1", "sha-leftover", &publisher());
    let push_id = insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "work/w-1".into(),
            produced: rev("sha-produced"),
            expected_prior: None,
        },
    );
    gh.force_failure("push_ref", "git push: ! [remote rejected] work/w-1");
    gh.apply_outbox(&store, &config(), NOW).unwrap();

    assert_eq!(
        intent_status(&store, &push_id),
        HostActionStatus::Failed {
            reason: "git push: ! [remote rejected] work/w-1".into()
        }
    );
    let observations = store
        .transact(|tx| tx.observations_for_work(&work_id))
        .unwrap();
    let facts: Vec<&ObservationFact> = observations.iter().map(|o| &o.fact).collect();
    let position = facts.iter().rposition(|f| {
        matches!(
            f,
            ObservationFact::BranchState {
                branch,
                state: BranchState::At { revision },
                ..
            } if branch == "work/w-1" && revision.object == "sha-leftover"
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

/// #455: an `unknown` push that reconciles to absent records the
/// `Absent` position before the settle receipt — the receipt-driven
/// re-issue binds `Absent` as its `expected_prior`, matching remote
/// truth.
#[test]
fn an_absent_fixture_reconcile_settle_surfaces_the_position() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "k-g-push-absent");
    store
        .transact(|tx| admit_queued(tx, &config(), &eid, NOW).map(|_| ()))
        .unwrap();
    let gh = FixtureGithub::new();
    // The write never landed — the intent carries `unknown` — and the
    // remote never held the branch.
    let push_id = insert_intent_with(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "work/w-1".into(),
            produced: rev("sha-produced"),
            expected_prior: None,
        },
        HostActionStatus::Unknown {
            reason: "response lost".into(),
        },
    );
    gh.reconcile_outbox(&store, &config(), NOW).unwrap();
    assert_eq!(
        intent_status(&store, &push_id),
        HostActionStatus::Failed {
            reason: "reconcile: effect not observed".into()
        }
    );
    let observations = store
        .transact(|tx| tx.observations_for_work(&work_id))
        .unwrap();
    let facts: Vec<&ObservationFact> = observations.iter().map(|o| &o.fact).collect();
    let position = facts.iter().rposition(|f| {
        matches!(
            f,
            ObservationFact::BranchState {
                branch,
                state: BranchState::Absent,
                ..
            } if branch == "work/w-1"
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

#[test]
fn head_match_applies_the_write() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _eid) = submit(&store, "k-g3");
    let mut gh = FixtureGithub::new();
    gh.set_head("cr-1", "sha-x");
    let action_id = insert_intent(
        &store,
        &work_id,
        HostAction::PostComment {
            change: change(),
            expected_head: rev("sha-x"),
            marker: "workloop".into(),
            body: "hello".into(),
        },
    );
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    assert_eq!(gh.applied(), &["post_comment:test-host/local-repo:cr-1"]);
    assert_eq!(intent_status(&store, &action_id), HostActionStatus::Applied);
}

#[test]
fn unknown_result_stays_outstanding_until_reconciled_by_action_id() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "k-g4");
    let action_id = insert_intent_with(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "b".into(),
            produced: rev("head-x"),
            expected_prior: None,
        },
        HostActionStatus::Pending,
    );
    // Simulate a lost write: the transport reports the result unknown.
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateHostActionIntent {
                action_id: action_id.clone(),
                status: HostActionStatus::Unknown {
                    reason: "transport dropped".into(),
                },
                authenticated_actor: None,
                effects: vec![],
            })
        })
        .unwrap();
    let mut gh = FixtureGithub::new();
    // The outbox drain does not retry an `unknown` intent — it is
    // outstanding until reconciled by action ID.
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    assert!(gh.applied().is_empty());
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Unknown {
            reason: "transport dropped".into()
        }
    );
    let outstanding = store
        .transact(|tx| workloop_core::projection::outstanding_actions(tx, &work_id))
        .unwrap();
    assert_eq!(outstanding, vec![action_id.clone()]);

    // Reconciliation arrives keyed by the same action ID with the
    // normalized effect the intent authorized.
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: Some(eid),
            fact: ObservationFact::HostActionResult {
                action_id: action_id.clone(),
                authenticated_actor: None,
                status: HostActionStatus::Applied,
                effects: vec![NormalizedEffectFact::RefPublished {
                    repository: repo(),
                    branch: "b".into(),
                    produced: rev("head-x"),
                    observed: rev("head-x"),
                    relation: RefRelation::Equal,
                }],
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    assert_eq!(intent_status(&store, &action_id), HostActionStatus::Applied);
}

/// An `applied` intent whose remote fact later diverges re-arms — but
/// only on an `unknown` receipt authenticated by the intent's bound
/// actor. Unauthenticated and unbound receipts are invalid evidence and
/// never re-open a reconciled intent.
#[test]
fn applied_intent_rearms_only_on_bound_actor_unknown_receipt() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "k-drift");
    let action_id = insert_intent_with(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "b".into(),
            produced: rev("head-x"),
            expected_prior: None,
        },
        HostActionStatus::Applied,
    );
    let drift = |authenticated_actor: Option<HostActorRef>, event: &str| {
        handle_observation(
            &store,
            &config(),
            &obs(
                &work_id,
                &eid,
                Some(event),
                NOW,
                ObservationFact::HostActionResult {
                    action_id: action_id.clone(),
                    authenticated_actor,
                    status: HostActionStatus::Unknown {
                        reason: "remote no longer contains the pushed revision".into(),
                    },
                    effects: vec![NormalizedEffectFact::RefPublished {
                        repository: repo(),
                        branch: "b".into(),
                        produced: rev("head-x"),
                        observed: rev("head-y"),
                        relation: RefRelation::Diverged,
                    }],
                },
            ),
            NOW,
        )
        .unwrap();
    };

    // An unauthenticated drift receipt cannot resurrect the intent.
    drift(None, "drift-unauthenticated");
    assert_eq!(intent_status(&store, &action_id), HostActionStatus::Applied);

    // A receipt authenticated as a different actor cannot either.
    drift(
        Some(HostActorRef {
            host: host(),
            actor: HostActorId::trusted("other-agent"),
        }),
        "drift-wrong-actor",
    );
    assert_eq!(intent_status(&store, &action_id), HostActionStatus::Applied);

    // The bound actor's drift receipt re-opens reconciliation: the
    // intent is outstanding again, not stuck behind the applied
    // terminal.
    drift(Some(publisher()), "drift-bound-actor");
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Unknown {
            reason: "remote no longer contains the pushed revision".into()
        }
    );
    let outstanding = store
        .transact(|tx| workloop_core::projection::outstanding_actions(tx, &work_id))
        .unwrap();
    assert_eq!(outstanding, vec![action_id.clone()]);

    // Re-armed means reconcilable again: a later receipt authenticated
    // by the bound actor settles it.
    handle_observation(
        &store,
        &config(),
        &obs(
            &work_id,
            &eid,
            Some("resettle"),
            NOW,
            ObservationFact::HostActionResult {
                action_id: action_id.clone(),
                authenticated_actor: Some(publisher()),
                status: HostActionStatus::Applied,
                effects: vec![NormalizedEffectFact::RefPublished {
                    repository: repo(),
                    branch: "b".into(),
                    produced: rev("head-x"),
                    observed: rev("head-z"),
                    relation: RefRelation::Ancestor,
                }],
            },
        ),
        NOW,
    )
    .unwrap();
    assert_eq!(intent_status(&store, &action_id), HostActionStatus::Applied);
}

#[test]
fn failed_intent_stays_terminal_under_unknown_receipts() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "k-drift-failed");
    let action_id = insert_intent_with(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "b".into(),
            produced: rev("head-x"),
            expected_prior: None,
        },
        HostActionStatus::Failed {
            reason: "push rejected".into(),
        },
    );
    handle_observation(
        &store,
        &config(),
        &obs(
            &work_id,
            &eid,
            Some("drift-on-failed"),
            NOW,
            ObservationFact::HostActionResult {
                action_id: action_id.clone(),
                authenticated_actor: Some(publisher()),
                status: HostActionStatus::Unknown {
                    reason: "remote fact moved".into(),
                },
                effects: vec![],
            },
        ),
        NOW,
    )
    .unwrap();
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Failed {
            reason: "push rejected".into()
        }
    );
}

#[test]
fn head_bound_evidence_drives_success_only_for_the_current_head() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = waiting_with_applied_publish(&store, "k-g5");
    let gh = FixtureGithub::new();
    let emit = |fact: ObservationFact| {
        gh.emit(&store, &config(), obs(&work_id, &eid, None, NOW, fact), NOW)
            .unwrap();
    };
    // The opened change and its current head.
    emit(ObservationFact::ChangeHead {
        change: change(),
        head: rev("new"),
    });
    emit(ObservationFact::HostActionResult {
        action_id: "act-pub-open".into(),
        authenticated_actor: Some(publisher()),
        status: HostActionStatus::Applied,
        effects: vec![NormalizedEffectFact::ChangeOpened {
            change: change(),
            head: rev("new"),
            source_branch: format!("work/{}", work_id.0),
            target_branch: "main".into(),
        }],
    });
    // Evidence bound to a superseded target must not authorize the
    // current one.
    let stale_evidence = |emit: &dyn Fn(ObservationFact)| {
        emit(ObservationFact::Check {
            change: change(),
            head: rev("old"),
            check_id: "ci".into(),
            producer: publisher(),
            conclusion: CheckConclusion::Success,
        });
        emit(ObservationFact::Review {
            target: target("old"),
            source: reviewer().actor.as_str().into(),
            source_revision: None,
            completeness: Completeness::Complete,
            occurrences: vec![],
        });
        emit(ObservationFact::Assessment {
            invocation_id: None,
            target: target("old"),
            set_digest: "invariants".into(),
            complete: true,
            items: vec![AssessmentItem {
                id: "inv-1".into(),
                verdict: AssessmentVerdict::Positive,
                refs: vec![],
            }],
        });
    };
    stale_evidence(&emit);
    let e = store.transact(|tx| tx.execution(&eid)).unwrap().unwrap();
    assert_eq!(e.state, ExecutionState::Waiting);

    // Evidence covering the current head completes it.
    emit(ObservationFact::Check {
        change: change(),
        head: rev("new"),
        check_id: "ci".into(),
        producer: publisher(),
        conclusion: CheckConclusion::Success,
    });
    emit(ObservationFact::Review {
        target: target("new"),
        source: reviewer().actor.as_str().into(),
        source_revision: None,
        completeness: Completeness::Complete,
        occurrences: vec![],
    });
    emit(ObservationFact::Assessment {
        invocation_id: None,
        target: target("new"),
        set_digest: "invariants".into(),
        complete: true,
        items: vec![AssessmentItem {
            id: "inv-1".into(),
            verdict: AssessmentVerdict::Positive,
            refs: vec![],
        }],
    });
    let e = store.transact(|tx| tx.execution(&eid)).unwrap().unwrap();
    assert_eq!(e.state, ExecutionState::Succeeded);
}

#[test]
fn repeated_artifact_evidence_does_not_queue_a_second_publish() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "k-g6");
    authorize(
        &store,
        &[HostCapability::PushRef, HostCapability::ChangeRequestCreate],
    );
    store
        .transact(|tx| admit_queued(tx, &config(), &eid, NOW).map(|_| ()))
        .unwrap();
    let request_id = store
        .transact(|tx| tx.pending_requests())
        .unwrap()
        .into_iter()
        .next()
        .expect("one durable request")
        .request_id;
    // A finished writer whose required artifact is now reported, and the
    // execution waiting on reconciliation.
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("inv-1".into()),
                    request_id,
                    execution_id: eid.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![artifact("artifact.json")],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            // The invariant lane's completed check Invocation: the
            // publish gate requires its own durable record after the
            // producing Invocation, plus its proven `Exited{0}`
            // process evidence.
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("inv-1-check".into()),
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
                observation: Observation {
                    delivery: None,
                    subject_work_id: None,
                    subject_execution_id: Some(eid.clone()),
                    fact: ObservationFact::ProcessState {
                        invocation_id: InvocationId("inv-1-check".into()),
                        process_identity: String::new(),
                        state: ProcessStateFact::Exited,
                        exit_code: Some(0),
                    },
                    observed_unix_seconds: NOW,
                },
            })?;
            let mut e = tx.execution(&eid)?.unwrap();
            e.state = ExecutionState::Waiting;
            e.waiting_reason = Some(WaitingReason::Reconciliation);
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: ExecutionState::Ready,
            })
        })
        .unwrap();
    let mut gh = FixtureGithub::new();
    let artifact_obs = |id: &str| Observation {
        delivery: Some(DeliveryId {
            scope: DeliveryScope::Local,
            source: "test".into(),
            event_id: id.into(),
        }),
        subject_work_id: Some(work_id.clone()),
        subject_execution_id: Some(eid.clone()),
        fact: ObservationFact::Artifact {
            invocation_id: InvocationId("inv-1".into()),
            required_artifact: "artifact.json".into(),
            state: ArtifactFact::Present {
                digest: "artifact-digest".into(),
            },
        },
        observed_unix_seconds: NOW,
    };
    // First report queues the push intent; the outbox applies it and its
    // applied receipt records the open intent, which the same drain
    // applies — the receipt alone advances the chain.
    gh.emit(&store, &config(), artifact_obs("art-1"), NOW)
        .unwrap();
    assert_eq!(store.transact(|tx| tx.action_intents()).unwrap().len(), 1);
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    assert_eq!(
        gh.applied().len(),
        2,
        "the applied push receipt recorded and drained the open intent"
    );
    // A repeat of the same fact under a new delivery id is inert: no
    // second push and no second open.
    gh.emit(&store, &config(), artifact_obs("art-2"), NOW)
        .unwrap();
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    let pushes = gh
        .applied()
        .iter()
        .filter(|a| a.starts_with("push_ref:"))
        .count();
    assert_eq!(pushes, 1, "no second publish intent");
    let opens = gh
        .applied()
        .iter()
        .filter(|a| a.starts_with("open_change:"))
        .count();
    assert_eq!(opens, 1);
    assert_eq!(store.transact(|tx| tx.action_intents()).unwrap().len(), 2);
}

/// Regression (#576): a terminal Execution authorizes nothing a drain
/// could still *write* — its `pending` intents are dead letters the
/// drain tombstones — while an `unknown` intent's possibly-landed
/// effect stays reconcilable forever (lifecycle.md rule 6).
#[test]
fn terminal_execution_still_authorizes_outstanding_effect_reconciliation() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "terminal-outbox");
    let pending_id = insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "work/terminal".into(),
            produced: rev("head-t"),
            expected_prior: None,
        },
    );
    let unknown_id = insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "work/terminal-2".into(),
            produced: rev("head-u"),
            expected_prior: None,
        },
    );
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateHostActionIntent {
                action_id: unknown_id.clone(),
                status: HostActionStatus::Unknown {
                    reason: "transport lost".into(),
                },
                authenticated_actor: None,
                effects: vec![],
            })?;
            let mut execution = tx.execution(&eid)?.unwrap();
            execution.state = ExecutionState::Cancelled;
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: ExecutionState::Queued,
            })
        })
        .unwrap();
    let mut gh = FixtureGithub::new();
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    assert!(
        gh.applied().iter().all(|a| !a.starts_with("push_ref:")),
        "the dead Execution's write never fires: {:?}",
        gh.applied()
    );
    assert_eq!(
        intent_status(&store, &pending_id),
        HostActionStatus::Retired {
            reason: "execution_terminal".into()
        },
        "the drain tombstones the dead letter"
    );
    // The `unknown` intent stays outstanding for reconciliation —
    // the remote has no matching write, so the read settles `failed`.
    assert!(matches!(
        intent_status(&store, &unknown_id),
        HostActionStatus::Unknown { .. }
    ));
    gh.reconcile_outbox(&store, &config(), NOW).unwrap();
    assert!(
        matches!(
            intent_status(&store, &unknown_id),
            HostActionStatus::Failed { .. }
        ),
        "reconciliation still resolves the in-flight effect: {:?}",
        intent_status(&store, &unknown_id)
    );
    assert_eq!(
        store
            .transact(|tx| tx.execution(&eid))
            .unwrap()
            .unwrap()
            .state,
        ExecutionState::Cancelled
    );
}

#[test]
fn execution_denial_is_not_overridden_by_installation_permissions() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "execution-denial");
    let actions = [
        HostAction::PushRef {
            branch: "work/restricted".into(),
            produced: rev("head-r"),
            expected_prior: None,
        },
        HostAction::UpdateChangeRequest {
            change: change(),
            expected_head: rev("head"),
            title: Some("edited".into()),
            body: None,
        },
        HostAction::PostComment {
            change: change(),
            expected_head: rev("head"),
            marker: "workloop".into(),
            body: "comment".into(),
        },
    ];
    let ids: Vec<_> = actions
        .into_iter()
        .map(|action| insert_intent(&store, &work_id, action))
        .collect();
    store
        .transact(|tx| {
            let mut execution = tx.execution(&eid)?.unwrap();
            execution.allowed_effects.host_write = false;
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: ExecutionState::Queued,
            })
        })
        .unwrap();
    let mut gh = FixtureGithub::new();
    gh.set_head("cr-1", "head");
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    assert!(gh.applied().is_empty());
    for id in &ids {
        assert_eq!(intent_status(&store, id), HostActionStatus::Pending);
    }

    let (allowed_work, _) = submit(&store, "execution-allowed");
    let allowed_id = insert_intent(
        &store,
        &allowed_work,
        HostAction::PushRef {
            branch: "work/allowed".into(),
            produced: rev("head-a"),
            expected_prior: None,
        },
    );
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    assert_eq!(gh.applied(), &["push_ref:test-host/local-repo:head-a"]);
    assert_eq!(
        intent_status(&store, &allowed_id),
        HostActionStatus::Applied
    );
}

#[test]
fn host_write_denied_leaves_the_outbox_pending() {
    let store = SqliteStore::in_memory(1).unwrap();
    // The Work was admitted under a permissive installation, so the
    // recorded execution grant allows the write — but the
    // installation-level grant is the outermost control: a revoked
    // `host_write` stops the drain even for a granted execution.
    let (work_id, _eid) = submit(&store, "k-g8");
    let action_id = insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "work/w-1".into(),
            produced: rev("head-1"),
            expected_prior: None,
        },
    );
    let mut read_only = config();
    read_only.allowed_effects.host_write = false;
    let mut gh = FixtureGithub::new();
    gh.apply_outbox(&store, &read_only, NOW).unwrap();
    assert!(
        gh.applied().is_empty(),
        "no host mutation while host_write is denied"
    );
    assert_eq!(intent_status(&store, &action_id), HostActionStatus::Pending);
    // The same recorded intent applies once the installation grants the
    // write — denial defers, it never reclassifies.
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    assert_eq!(gh.applied(), &["push_ref:test-host/local-repo:head-1"]);
    assert_eq!(intent_status(&store, &action_id), HostActionStatus::Applied);
}

/// #516: the fixture drain records the same durable holds the real
/// adapter does — a denied or skipped intent and a bound-tripped
/// remainder each leave a kind + reason row, and a real attempt
/// supersedes the record.
#[test]
fn a_held_intent_records_a_durable_hold() {
    let holds = |store: &SqliteStore| store.transact(|tx| tx.outbox_holds()).unwrap();
    let push = |branch: &str| HostAction::PushRef {
        branch: branch.into(),
        produced: rev("head-1"),
        expected_prior: None,
    };

    // Installation-level `host_write` denied: a `skipped` hold per
    // pending intent.
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _eid) = submit(&store, "k-hold-deny");
    let denied_id = insert_intent(&store, &work_id, push("work/denied"));
    let mut denied = config();
    denied.allowed_effects.host_write = false;
    let mut gh = FixtureGithub::new();
    let report = gh
        .apply_outbox_bounded(&store, &denied, &mut || NOW, None, None, 10)
        .unwrap();
    assert!(
        report.skipped.iter().any(|s| s.action_id == denied_id),
        "{report:?}"
    );
    let hold = holds(&store)
        .into_iter()
        .find(|h| h.action_id == denied_id)
        .expect("a denied intent records its hold");
    assert_eq!(hold.kind, OutboxHoldKind::Skipped);
    assert_eq!(hold.reason, "host_write_denied");
    // The grant restored: the attempt supersedes the hold.
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    assert_eq!(intent_status(&store, &denied_id), HostActionStatus::Applied);
    assert!(
        holds(&store).iter().all(|h| h.action_id != denied_id),
        "an attempted intent supersedes its hold"
    );

    // Per-execution `host_write` denied: the intent is skipped without
    // charging the budget and records its `skipped` hold.
    let (denied_work, denied_e) = submit(&store, "k-hold-exec");
    let exec_denied_id = insert_intent(&store, &denied_work, push("work/exec-denied"));
    store
        .transact(|tx| {
            let mut execution = tx.execution(&denied_e)?.unwrap();
            execution.allowed_effects.host_write = false;
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: ExecutionState::Queued,
            })
        })
        .unwrap();
    let report = gh
        .apply_outbox_bounded(&store, &config(), &mut || NOW, None, None, 10)
        .unwrap();
    assert!(
        report
            .skipped
            .iter()
            .any(|s| s.action_id == exec_denied_id && s.reason == "host_write_denied"),
        "{report:?}"
    );
    let hold = holds(&store)
        .into_iter()
        .find(|h| h.action_id == exec_denied_id)
        .expect("a skipped intent records its hold");
    assert_eq!(hold.kind, OutboxHoldKind::Skipped);
    assert_eq!(hold.reason, "host_write_denied");

    // The per-pass bound: the untouched remainder records `deferred`
    // holds naming the bound that stopped the pass.
    let (bound_work, _e2) = submit(&store, "k-hold-bound");
    insert_intent(&store, &bound_work, push("work/head"));
    let tail_id = insert_intent(&store, &bound_work, push("work/tail"));
    let report = gh
        .apply_outbox_bounded(&store, &config(), &mut || NOW, None, Some(&bound_work), 1)
        .unwrap();
    assert_eq!(report.deferred, vec![tail_id.clone()], "{report:?}");
    let hold = holds(&store)
        .into_iter()
        .find(|h| h.action_id == tail_id)
        .expect("a deferred intent records its hold");
    assert_eq!(hold.kind, OutboxHoldKind::Deferred);
    assert_eq!(hold.reason, "max_items");
}

/// A receipt that claims the change opened into a different target
/// branch than the immutable intent authorized does not satisfy the
/// effect match — applied evidence binds the whole payload.
#[test]
fn open_receipt_for_a_different_target_branch_is_unknown() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "k-wrong-target");
    let action_id = insert_intent(
        &store,
        &work_id,
        HostAction::OpenChangeRequest {
            source_branch: "work/w-1".into(),
            target_branch: "main".into(),
            title: "t".into(),
            body: "b".into(),
        },
    );
    let receipt = handle_observation(
        &store,
        &config(),
        &obs(
            &work_id,
            &eid,
            Some("open-target-mismatch"),
            NOW,
            ObservationFact::HostActionResult {
                action_id: action_id.clone(),
                authenticated_actor: None,
                status: HostActionStatus::Applied,
                effects: vec![NormalizedEffectFact::ChangeOpened {
                    change: change(),
                    head: rev("head-1"),
                    source_branch: "work/w-1".into(),
                    target_branch: "develop".into(),
                }],
            },
        ),
        NOW,
    )
    .unwrap();
    assert_eq!(receipt, IngestReceipt::Recorded);
    assert!(
        matches!(
            intent_status(&store, &action_id),
            HostActionStatus::Unknown { .. }
        ),
        "a different target branch is not the recorded effect"
    );
}

#[test]
fn superseded_check_evidence_does_not_complete_the_work() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = waiting_with_applied_publish(&store, "k-g7");
    let gh = FixtureGithub::new();
    let emit = |fact: ObservationFact| {
        gh.emit(&store, &config(), obs(&work_id, &eid, None, NOW, fact), NOW)
            .unwrap();
    };
    emit(ObservationFact::HostActionResult {
        action_id: "act-pub-open".into(),
        authenticated_actor: Some(publisher()),
        status: HostActionStatus::Applied,
        effects: vec![NormalizedEffectFact::ChangeOpened {
            change: change(),
            head: rev("sha-1"),
            source_branch: format!("work/{}", work_id.0),
            target_branch: "main".into(),
        }],
    });
    emit(ObservationFact::ChangeHead {
        change: change(),
        head: rev("sha-1"),
    });
    // A superseded success must not complete the work: only the latest
    // check recorded for the current head decides.
    emit(ObservationFact::Check {
        change: change(),
        head: rev("sha-1"),
        check_id: "ci".into(),
        producer: publisher(),
        conclusion: CheckConclusion::Success,
    });
    emit(ObservationFact::Check {
        change: change(),
        head: rev("sha-1"),
        check_id: "ci".into(),
        producer: publisher(),
        conclusion: CheckConclusion::Failure,
    });
    emit(ObservationFact::Review {
        target: target("sha-1"),
        source: reviewer().actor.as_str().into(),
        source_revision: None,
        completeness: Completeness::Complete,
        occurrences: vec![],
    });
    emit(ObservationFact::Assessment {
        invocation_id: None,
        target: target("sha-1"),
        set_digest: "invariants".into(),
        complete: true,
        items: vec![AssessmentItem {
            id: "inv-1".into(),
            verdict: AssessmentVerdict::Positive,
            refs: vec![],
        }],
    });
    let e = store.transact(|tx| tx.execution(&eid)).unwrap().unwrap();
    assert_eq!(
        e.state,
        ExecutionState::Waiting,
        "the latest check is a failure; superseded success cannot complete"
    );
    // A fresh pass over the same head completes once the latest check is
    // green again.
    emit(ObservationFact::Check {
        change: change(),
        head: rev("sha-1"),
        check_id: "ci".into(),
        producer: publisher(),
        conclusion: CheckConclusion::Success,
    });
    let e = store.transact(|tx| tx.execution(&eid)).unwrap().unwrap();
    assert_eq!(e.state, ExecutionState::Succeeded);
}

#[test]
fn delayed_check_success_cannot_complete_the_work() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = waiting_with_applied_publish(&store, "k-g11");
    let gh = FixtureGithub::new();
    let emit = |event: &str, at: i64, fact: ObservationFact| {
        gh.emit(
            &store,
            &config(),
            obs(&work_id, &eid, Some(event), at, fact),
            at,
        )
        .unwrap()
    };
    emit(
        "opened",
        NOW,
        ObservationFact::HostActionResult {
            action_id: "act-pub-open".into(),
            authenticated_actor: Some(publisher()),
            status: HostActionStatus::Applied,
            effects: vec![NormalizedEffectFact::ChangeOpened {
                change: change(),
                head: rev("sha-1"),
                source_branch: format!("work/{}", work_id.0),
                target_branch: "main".into(),
            }],
        },
    );
    emit(
        "head-1",
        NOW,
        ObservationFact::ChangeHead {
            change: change(),
            head: rev("sha-1"),
        },
    );
    // The current verdict for the head: a failing check observed at t+20.
    emit(
        "checks-fail",
        NOW + 20,
        ObservationFact::Check {
            change: change(),
            head: rev("sha-1"),
            check_id: "ci".into(),
            producer: publisher(),
            conclusion: CheckConclusion::Failure,
        },
    );
    emit(
        "review-ok",
        NOW + 20,
        ObservationFact::Review {
            target: target("sha-1"),
            source: reviewer().actor.as_str().into(),
            source_revision: None,
            completeness: Completeness::Complete,
            occurrences: vec![],
        },
    );
    emit(
        "assess-ok",
        NOW + 20,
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
    // A delayed delivery of an older green arrives after it and is still
    // recorded, but its earlier observation time must not outrank the
    // newer failure (docs/module-contracts.md: delayed webhooks stay
    // evidence for their own revision).
    emit(
        "checks-late-ok",
        NOW + 10,
        ObservationFact::Check {
            change: change(),
            head: rev("sha-1"),
            check_id: "ci".into(),
            producer: publisher(),
            conclusion: CheckConclusion::Success,
        },
    );
    let e = store.transact(|tx| tx.execution(&eid)).unwrap().unwrap();
    assert_eq!(
        e.state,
        ExecutionState::Waiting,
        "a delayed green observed earlier cannot complete over the newer failure"
    );
    // The delayed delivery is still on record — its rank in the
    // completion decision changes, never its persistence as evidence.
    let recorded = store
        .transact(|tx| tx.observations_for_work(&work_id))
        .unwrap();
    assert!(
        recorded.iter().any(|o| {
            o.observed_unix_seconds == NOW + 10
                && matches!(
                    &o.fact,
                    ObservationFact::Check {
                        conclusion: CheckConclusion::Success,
                        ..
                    }
                )
        }),
        "the delayed green remains recorded as evidence"
    );
    // A genuinely newer green check still completes the work.
    emit(
        "checks-ok-new",
        NOW + 30,
        ObservationFact::Check {
            change: change(),
            head: rev("sha-1"),
            check_id: "ci".into(),
            producer: publisher(),
            conclusion: CheckConclusion::Success,
        },
    );
    let e = store.transact(|tx| tx.execution(&eid)).unwrap().unwrap();
    assert_eq!(e.state, ExecutionState::Succeeded);
}

#[test]
fn delayed_review_on_a_superseded_target_does_not_complete_the_work() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = waiting_with_applied_publish(&store, "k-g12");
    let gh = FixtureGithub::new();
    let emit = |event: &str, at: i64, fact: ObservationFact| {
        gh.emit(
            &store,
            &config(),
            obs(&work_id, &eid, Some(event), at, fact),
            at,
        )
        .unwrap()
    };
    emit(
        "opened",
        NOW,
        ObservationFact::HostActionResult {
            action_id: "act-pub-open".into(),
            authenticated_actor: Some(publisher()),
            status: HostActionStatus::Applied,
            effects: vec![NormalizedEffectFact::ChangeOpened {
                change: change(),
                head: rev("sha-1"),
                source_branch: format!("work/{}", work_id.0),
                target_branch: "main".into(),
            }],
        },
    );
    emit(
        "head-1",
        NOW,
        ObservationFact::ChangeHead {
            change: change(),
            head: rev("sha-1"),
        },
    );
    emit(
        "checks-ok",
        NOW + 20,
        ObservationFact::Check {
            change: change(),
            head: rev("sha-1"),
            check_id: "ci".into(),
            producer: publisher(),
            conclusion: CheckConclusion::Success,
        },
    );
    emit(
        "assess-ok",
        NOW + 20,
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
    // A delayed review over a superseded head arrives last: recorded as
    // evidence and sealed as its own round, but a round bound to a stale
    // target never satisfies the current-target review lane.
    emit(
        "review-late",
        NOW + 10,
        ObservationFact::Review {
            target: target("sha-0"),
            source: reviewer().actor.as_str().into(),
            source_revision: None,
            completeness: Completeness::Complete,
            occurrences: vec![],
        },
    );
    let e = store.transact(|tx| tx.execution(&eid)).unwrap().unwrap();
    assert_eq!(
        e.state,
        ExecutionState::Waiting,
        "a round sealed over a superseded target cannot complete the current one"
    );
    // A review over the current head seals a matching round and completes.
    emit(
        "review-current",
        NOW + 30,
        ObservationFact::Review {
            target: target("sha-1"),
            source: reviewer().actor.as_str().into(),
            source_revision: None,
            completeness: Completeness::Complete,
            occurrences: vec![],
        },
    );
    let e = store.transact(|tx| tx.execution(&eid)).unwrap().unwrap();
    assert_eq!(e.state, ExecutionState::Succeeded);
}

/// Regression (#576): a cancel retires the Work's `pending` intents
/// with the decision — the unattempted write is a dead letter the
/// drain must never fire — while an `unknown` intent's possibly-landed
/// effect still defers the terminal settle until it reconciles
/// (lifecycle.md rule 6).
#[test]
fn cancel_retires_pending_and_defers_terminal_settlement_until_the_outbox_reconciles() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "k-g9");
    store
        .transact(|tx| admit_queued(tx, &config(), &eid, NOW).map(|_| ()))
        .unwrap();
    let action_id = insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "work/w-1".into(),
            produced: rev("head-9"),
            expected_prior: None,
        },
    );
    // A second write already attempted — its receipt never persisted.
    // `unknown` is the outstanding effect the settle still waits on.
    let unknown_id = insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "work/w-2".into(),
            produced: rev("head-9b"),
            expected_prior: None,
        },
    );
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateHostActionIntent {
                action_id: unknown_id.clone(),
                status: HostActionStatus::Unknown {
                    reason: "transport lost".into(),
                },
                authenticated_actor: None,
                effects: vec![],
            })
        })
        .unwrap();
    store
        .transact(|tx| {
            let request_id = tx
                .pending_requests()?
                .into_iter()
                .next()
                .expect("one durable request")
                .request_id;
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: request_id.clone(),
            })?;
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("inv-g9".into()),
                    request_id,
                    execution_id: eid.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![artifact("artifact.json")],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            let mut e = tx.execution(&eid)?.unwrap();
            e.state = ExecutionState::Waiting;
            e.waiting_reason = Some(WaitingReason::HostWrite);
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: ExecutionState::Ready,
            })
        })
        .unwrap();
    // Cancel while the publish intent is still an outstanding effect.
    let version = store
        .transact(|tx| tx.work(&work_id))
        .unwrap()
        .unwrap()
        .version;
    let d = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "op".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "k-g9-cancel".into(),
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
    assert_eq!(
        store
            .transact(|tx| tx.execution(&eid))
            .unwrap()
            .unwrap()
            .state,
        ExecutionState::Stopping
    );
    // The cancel decision tombstones the unattempted write with the
    // transition — the drain can never fire it under a later
    // Execution's identity (#576).
    assert_eq!(
        intent_status(&store, &action_id),
        HostActionStatus::Retired {
            reason: "execution_terminal".into()
        },
        "the cancel retires the pending publish intent"
    );
    // Writer stop is proven (the Invocation is Done): the exit fact
    // reaches settle, which defers — the `unknown` intent's effect may
    // already have landed at the host and must reconcile first.
    let gh = FixtureGithub::new();
    gh.emit(
        &store,
        &config(),
        Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: Some(eid.clone()),
            fact: ObservationFact::ProcessState {
                invocation_id: InvocationId("inv-g9".into()),
                process_identity: String::new(),
                state: ProcessStateFact::Exited,
                exit_code: Some(0),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    assert_eq!(
        store
            .transact(|tx| tx.execution(&eid))
            .unwrap()
            .unwrap()
            .state,
        ExecutionState::Stopping,
        "terminal settlement defers while the in-flight effect is outstanding"
    );
    // The drain never fires the retired write; reconciliation resolves
    // the `unknown` intent — no matching remote write settles `failed`
    // — and the deferred cancellation lands only after that.
    let mut gh = gh;
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    assert!(
        gh.applied().iter().all(|a| !a.starts_with("push_ref:")),
        "the retired write never reached the remote: {:?}",
        gh.applied()
    );
    gh.reconcile_outbox(&store, &config(), NOW).unwrap();
    assert!(
        matches!(
            intent_status(&store, &unknown_id),
            HostActionStatus::Failed { .. }
        ),
        "the remote has no matching write: {:?}",
        intent_status(&store, &unknown_id)
    );
    let e = store.transact(|tx| tx.execution(&eid)).unwrap().unwrap();
    assert_eq!(
        e.state,
        ExecutionState::Cancelled,
        "reconciled outbox result re-drives the deferred terminal settle"
    );
    let (slots, reservations) = store
        .transact(|tx| Ok((tx.slot_holders()?.len(), tx.reservations()?.len())))
        .unwrap();
    assert_eq!((slots, reservations), (0, 0), "terminal release");
}

#[test]
fn budget_failure_waits_for_the_outstanding_outbox_effect() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "k-g10");
    let action_id = insert_intent(
        &store,
        &work_id,
        HostAction::PushRef {
            branch: "work/w-1".into(),
            produced: rev("head-10"),
            expected_prior: None,
        },
    );
    store
        .transact(|tx| {
            let mut e = tx.execution(&eid)?.unwrap();
            e.invocations_used = e.budget.max_invocations;
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: ExecutionState::Queued,
            })
        })
        .unwrap();
    // The budget is exhausted, but the work still has an outstanding
    // outbox effect: the terminal failure defers to reconciliation
    // (lifecycle.md) instead of recording failure under a pending write
    // the drain would still execute.
    store
        .transact(|tx| admit_queued(tx, &config(), &eid, NOW).map(|_| ()))
        .unwrap();
    let e = store.transact(|tx| tx.execution(&eid)).unwrap().unwrap();
    assert_eq!(
        e.state,
        ExecutionState::Queued,
        "terminal failure defers while the publish intent is outstanding"
    );
    assert_eq!(intent_status(&store, &action_id), HostActionStatus::Pending);
    // Once the outbox reconciles the intent, the next admission pass
    // records the exhausted budget.
    let mut gh = FixtureGithub::new();
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    assert_eq!(intent_status(&store, &action_id), HostActionStatus::Applied);
    store
        .transact(|tx| admit_queued(tx, &config(), &eid, NOW).map(|_| ()))
        .unwrap();
    let e = store.transact(|tx| tx.execution(&eid)).unwrap().unwrap();
    assert_eq!(
        e.state,
        ExecutionState::Failed,
        "reconciled effect lets the deferred budget failure land"
    );
    assert_eq!(
        e.terminal_code.as_deref(),
        Some("invocation_budget_exhausted")
    );
}

/// U5.4 partial-effect durability: the publication lane records the push
/// receipt durably before the change-request effect exists. A crash
/// between the two effects is a process restart, not a rollback — the
/// push receipt survives and the missing create is never inferred; the
/// next publish pass after reopen records it from the durable receipt.
#[test]
fn crash_after_publication_keeps_the_push_receipt_durable() {
    let root =
        std::env::temp_dir().join(format!("workloop-u54-push-receipt-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join("store.sqlite");
    let mut gh = FixtureGithub::new();
    let (work_id, eid, push_id) = {
        let store = SqliteStore::open(&path, 1).unwrap();
        let (work_id, eid) = submit(&store, "k-u54-crash");
        // Only the push capability is confirmed: the publish chain can
        // record `push_ref`, but the `open_change_request` capability is
        // still unreported, so the create intent cannot exist yet — the
        // crash boundary this test exercises.
        authorize(&store, &[HostCapability::PushRef]);
        store
            .transact(|tx| admit_queued(tx, &config(), &eid, NOW).map(|_| ()))
            .unwrap();
        store
            .transact(|tx| {
                let mut e = tx.execution(&eid)?.unwrap();
                e.state = ExecutionState::Waiting;
                e.waiting_reason = Some(WaitingReason::Reconciliation);
                record_finished_coding(tx, &eid)?;
                tx.apply(&Effect::UpdateExecution {
                    execution: e,
                    expected_state: ExecutionState::Ready,
                })
            })
            .unwrap();
        // The artifact report drives `maybe_publish`: the push intent is
        // recorded, and the outbox commits its receipt — all inside the
        // admitted execution's publication window.
        gh.emit(
            &store,
            &config(),
            artifact_report(&work_id, &eid, "art-u54-1"),
            NOW,
        )
        .unwrap();
        let intents = store.transact(|tx| tx.action_intents()).unwrap();
        assert_eq!(intents.len(), 1, "the publish chain queued the push");
        assert!(matches!(intents[0].action, HostAction::PushRef { .. }));
        let push_id = intents[0].action_id.clone();
        gh.apply_outbox(&store, &config(), NOW).unwrap();
        assert_eq!(intent_status(&store, &push_id), HostActionStatus::Applied);
        let intents = store.transact(|tx| tx.action_intents()).unwrap();
        assert_eq!(
            intents.len(),
            1,
            "the unconfirmed create capability left no second intent"
        );
        // Crash before the change-request effect exists: dropping the
        // store is the process boundary, and no create was ever recorded.
        (work_id, eid, push_id)
    };

    let store = SqliteStore::open(&path, 1).unwrap();
    let intents = store.transact(|tx| tx.action_intents()).unwrap();
    let push = intents
        .iter()
        .find(|intent| intent.action_id == push_id)
        .expect("the applied push intent survives the crash");
    assert_eq!(push.work_id, work_id);
    assert_eq!(push.status, HostActionStatus::Applied);
    assert!(
        matches!(
            push.effects.first(),
            Some(NormalizedEffectFact::RefPublished {
                produced,
                relation: RefRelation::Equal,
                ..
            }) if produced.object == "artifact-digest"
        ),
        "the push receipt retains its normalized effect fact: {:?}",
        push.effects
    );
    assert!(
        !intents
            .iter()
            .any(|intent| matches!(intent.action, HostAction::OpenChangeRequest { .. })),
        "the missing create is absent evidence, never an inferred success"
    );

    // The restart is not a rollback: once the change-request capability
    // is confirmed, the next publish pass records the create intent from
    // the durable push receipt and the outbox applies it.
    authorize(
        &store,
        &[HostCapability::PushRef, HostCapability::ChangeRequestCreate],
    );
    gh.emit(
        &store,
        &config(),
        artifact_report(&work_id, &eid, "art-u54-2"),
        NOW,
    )
    .unwrap();
    let open = store
        .transact(|tx| tx.action_intents())
        .unwrap()
        .into_iter()
        .find(|intent| matches!(intent.action, HostAction::OpenChangeRequest { .. }))
        .expect("the publish chain records the create once its capability is confirmed");
    assert_eq!(open.status, HostActionStatus::Pending);
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    assert_eq!(
        intent_status(&store, &open.action_id),
        HostActionStatus::Applied
    );
    assert!(
        gh.applied().iter().any(|a| a.starts_with("open_change:")),
        "the resumed chain applied the recorded create: {:?}",
        gh.applied()
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// #312 + #334 + #903 — a sealed verdict's committed obligations
/// deliver through the real outbox path: the verdict's
/// `PublishReviewFeedback` PR review vehicle applies under the review
/// actor against the guarded head alongside the settled signal's
/// `PostComment` + the status artifact's `UpsertComment`, and every
/// receipt marks its ledger row `delivered`.
#[test]
fn a_sealed_verdicts_obligation_delivers_as_a_pr_review_through_the_fixture_outbox() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _eid) = submit(&store, "pub-e2e");
    authorize(
        &store,
        &[HostCapability::CommentWrite, HostCapability::ReviewFeedback],
    );
    let mut gh = FixtureGithub::new();
    gh.set_head("cr-1", "head-1");

    // The terminal pass verdict commits its publication obligation and
    // mints the vehicle in the same transaction (#312).
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::Review {
                target: target("head-1"),
                source: reviewer().actor.as_str().into(),
                source_revision: None,
                completeness: Completeness::Complete,
                occurrences: vec![],
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();

    gh.apply_outbox(&store, &config(), NOW).unwrap();

    assert_eq!(
        gh.applied(),
        &[
            // The settled lifecycle artifact, then the upserted status
            // and shadow-review-head comments — the signal obligations
            // mint inside the verdict commit (#334/#928) — then the
            // verdict publication's own PR review vehicle (#312/#903).
            "post_comment:test-host/local-repo:cr-1",
            "upsert_comment:test-host/local-repo:cr-1",
            "upsert_comment:test-host/local-repo:cr-1",
            "publish_review_feedback:test-host/local-repo:cr-1",
        ]
    );
    let rows = store
        .transact(|tx| tx.publications_for_work(&work_id))
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].state,
        workloop_core::publication::PublicationState::Delivered,
        "the applied review receipt settled the obligation"
    );
    let reviews = gh.review_records(&change());
    assert_eq!(reviews.len(), 1, "one PR review posted for the verdict");
    assert_eq!(
        reviews[0].actor,
        reviewer(),
        "the review App identity authors it"
    );
    assert_eq!(
        reviews[0].body, rows[0].body,
        "the artifact body posts verbatim"
    );
    assert_eq!(
        reviews[0].head, "head-1",
        "the review binds the examined head"
    );
    // #926: the upserted shadow-status comment posts under the review
    // App identity with the hermes-aligned body; the lifecycle signal
    // comment keeps the publication actor.
    let comments = gh.comment_read(&change());
    let status = comments
        .iter()
        .find(|c| c.body.starts_with("<!-- shadow-status -->"))
        .expect("the shadow-status comment was posted");
    assert_eq!(
        status.author,
        reviewer().actor.as_str(),
        "the review App identity authors the shadow-status comment"
    );
    assert!(
        status
            .body
            .contains("**✅ No open findings — merge-ready candidate**"),
        "{}",
        status.body
    );
    assert!(
        status
            .body
            .contains("Reconciled: 0 posted · 0 still-open · 0 verified-fixed · 0 kept-open · 0 already-reported"),
        "{}",
        status.body
    );
    assert!(
        !status.body.contains("inconclusive withheld"),
        "{}",
        status.body
    );
    let lifecycle = comments
        .iter()
        .find(|c| c.body.starts_with("review settled on head"))
        .expect("the settled lifecycle comment was posted");
    assert_eq!(
        lifecycle.author,
        publisher().actor.as_str(),
        "lifecycle signal comments stay on the publication actor"
    );
    let signals = store.transact(|tx| tx.signals_for_work(&work_id)).unwrap();
    assert_eq!(signals.len(), 3);
    for signal in &signals {
        assert_eq!(
            signal.state,
            workloop_core::signal::SignalStatus::Delivered,
            "the signal obligation delivered: {signal:?}"
        );
    }
}

/// #926 — switching the shadow-status actor from publication to
/// review never adopts or patches a pre-existing publication-actor
/// `<!-- shadow-status -->` comment: the posted comment stays
/// untouched and the review-actor upsert creates its own marker
/// comment.
#[test]
fn publication_actor_shadow_status_comment_is_not_adopted_by_review_actor_upsert() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _eid) = submit(&store, "pub-e2e-status-actor");
    authorize(
        &store,
        &[HostCapability::CommentWrite, HostCapability::ReviewFeedback],
    );
    let mut gh = FixtureGithub::new();
    gh.set_head("cr-1", "head-1");
    let old_body = "<!-- shadow-status -->\nold publication-actor status";
    gh.seed_comment(
        &change(),
        "c-old-status",
        &publisher(),
        "shadow-status",
        old_body,
    );

    seal_pass_verdict(&store, &config(), &work_id, "head-1");
    gh.apply_outbox(&store, &config(), NOW).unwrap();

    let comments = gh.comment_read(&change());
    let old = comments
        .iter()
        .find(|c| c.comment_id == "c-old-status")
        .expect("old publication-actor comment remains");
    assert_eq!(
        old.body, old_body,
        "foreign-actor marker comment is untouched"
    );
    assert_eq!(old.author, publisher().actor.as_str());
    let status: Vec<_> = comments
        .iter()
        .filter(|c| c.body.starts_with("<!-- shadow-status -->"))
        .collect();
    assert_eq!(
        status.len(),
        2,
        "the review-actor upsert creates its own comment beside the old one: {comments:?}"
    );
    let fresh = status
        .iter()
        .find(|c| c.comment_id != "c-old-status")
        .expect("review-actor status comment");
    assert_eq!(fresh.author, reviewer().actor.as_str());
    assert!(
        fresh
            .body
            .contains("**✅ No open findings — merge-ready candidate**"),
        "{}",
        fresh.body
    );
}

/// #904 — a findings verdict posts anchored findings as inline PR
/// review comments on the same head-bound review as the summary body;
/// unanchored findings fold into the summary body's documented section
/// and the review body never duplicates an inline finding.
#[test]
fn a_findings_verdict_posts_anchored_findings_as_inline_review_comments() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _eid) = submit(&store, "pub-e2e-inline");
    authorize(
        &store,
        &[HostCapability::CommentWrite, HostCapability::ReviewFeedback],
    );
    let mut gh = FixtureGithub::new();
    gh.set_head("cr-1", "head-1");

    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::Review {
                target: target("head-1"),
                source: reviewer().actor.as_str().into(),
                source_revision: None,
                completeness: Completeness::Complete,
                occurrences: vec![
                    OccurrenceInput {
                        source_key: "f-1".into(),
                        content_digest: None,
                        severity: Some("bug".into()),
                        position: Some("src/a.rs:12".into()),
                        thread_id: None,
                        summary: Some("anchored finding".into()),
                        disposition: None,
                    },
                    OccurrenceInput {
                        source_key: "f-2".into(),
                        content_digest: None,
                        severity: Some("style".into()),
                        position: None,
                        thread_id: None,
                        summary: Some("folded finding".into()),
                        disposition: None,
                    },
                ],
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();

    gh.apply_outbox(&store, &config(), NOW).unwrap();

    let row = store
        .transact(|tx| tx.publications_for_work(&work_id))
        .unwrap()
        .remove(0);
    assert_eq!(
        row.state,
        workloop_core::publication::PublicationState::Delivered,
        "the inline-comment review receipt settled the obligation"
    );
    assert_eq!(row.inline_comments.len(), 1);
    assert_eq!(row.inline_comments[0].path, "src/a.rs");
    assert_eq!(row.inline_comments[0].line, 12);
    assert!(
        row.inline_comments[0]
            .body
            .contains("🔴 **bug** — anchored finding")
    );
    assert!(
        row.inline_comments[0]
            .body
            .contains("\"path\":\"src/a.rs\"")
    );
    assert!(!row.body.contains("anchored finding"));
    assert!(
        row.body
            .contains("Findings without a resolvable inline anchor:")
    );
    assert!(row.body.contains("folded finding"));

    let reviews = gh.review_records(&change());
    assert_eq!(reviews.len(), 1, "one PR review carries body + comments");
    assert_eq!(reviews[0].body, row.body, "summary body posts verbatim");
    assert_eq!(reviews[0].inline_comments, row.inline_comments);
    assert_eq!(reviews[0].head, "head-1");
    assert_eq!(reviews[0].actor, reviewer());
}

/// #904 — the fixture host's forced review failure produces a definite
/// failed receipt and keeps the obligation pending for bounded reissue
/// (the real adapter's inline-anchor refusal degrades once instead;
/// covered by `github_adapter`).
#[test]
fn a_fixture_forced_review_failure_keeps_the_publication_pending_for_reissue() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _eid) = submit(&store, "pub-e2e-inline-refused");
    authorize(
        &store,
        &[HostCapability::CommentWrite, HostCapability::ReviewFeedback],
    );
    let mut gh = FixtureGithub::new();
    gh.set_head("cr-1", "head-1");
    gh.force_failure(
        "publish_review_feedback",
        "Validation Failed: line must be part of the diff",
    );

    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::Review {
                target: target("head-1"),
                source: reviewer().actor.as_str().into(),
                source_revision: None,
                completeness: Completeness::Complete,
                occurrences: vec![OccurrenceInput {
                    source_key: "f-1".into(),
                    content_digest: None,
                    severity: Some("bug".into()),
                    position: Some("src/a.rs:12".into()),
                    thread_id: None,
                    summary: Some("anchored finding".into()),
                    disposition: None,
                }],
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let row = store
        .transact(|tx| tx.publications_for_work(&work_id))
        .unwrap()
        .remove(0);
    assert_eq!(row.inline_comments.len(), 1);

    gh.apply_outbox(&store, &config(), NOW).unwrap();

    let action_id = row.action_id.clone().expect("commit-time vehicle");
    let intent = store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .find(|i| i.action_id == action_id))
        })
        .unwrap()
        .expect("vehicle intent");
    assert_eq!(
        intent.status,
        HostActionStatus::Failed {
            reason: "Validation Failed: line must be part of the diff".into()
        },
        "a refused inline-anchor review POST is a definite failed receipt"
    );
    let row = store
        .transact(|tx| tx.publications_for_work(&work_id))
        .unwrap()
        .remove(0);
    assert_eq!(
        row.state,
        workloop_core::publication::PublicationState::Pending,
        "a refused anchor never settles the obligation delivered"
    );
    assert_eq!(row.delivered_seq, None);
    assert!(
        row.action_id.is_none(),
        "the failed vehicle frees the row for bounded reissue"
    );
    assert_eq!(
        row.last_failure.as_deref(),
        Some("Validation Failed: line must be part of the diff")
    );
    assert!(gh.review_records(&change()).is_empty());
}

/// #903 — an own-authored review already on the remote (the landed
/// write whose receipt was lost) is adopted by the pre-write reconcile
/// and settles the obligation without a duplicate post.
#[test]
fn a_seeded_own_review_is_adopted_without_a_duplicate_post() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _eid) = submit(&store, "pub-e2e-own");
    authorize(
        &store,
        &[HostCapability::CommentWrite, HostCapability::ReviewFeedback],
    );
    let mut gh = FixtureGithub::new();
    gh.set_head("cr-1", "head-1");
    seal_pass_verdict(&store, &config(), &work_id, "head-1");
    let row = store
        .transact(|tx| tx.publications_for_work(&work_id))
        .unwrap()
        .remove(0);
    gh.seed_review(&change(), "rv-own", &reviewer(), &row.body, "head-1");

    gh.apply_outbox(&store, &config(), NOW).unwrap();

    let row = store
        .transact(|tx| tx.publications_for_work(&work_id))
        .unwrap()
        .remove(0);
    assert_eq!(
        row.state,
        workloop_core::publication::PublicationState::Delivered,
        "the own review settles the obligation"
    );
    assert_eq!(
        gh.review_records(&change()).len(),
        1,
        "the own review is adopted, never posted twice"
    );
    assert!(
        !gh.applied()
            .iter()
            .any(|a| a.starts_with("publish_review_feedback:")),
        "the adoption performed no write: {:?}",
        gh.applied()
    );
}

/// #903 — a foreign-authored review carrying the exact verdict body on
/// the bound head is never adopted as the obligation's own review: it
/// records `reviewer_actor_mismatch`, stays outstanding, and posts no
/// second review.
#[test]
fn a_foreign_review_with_the_verdict_body_is_never_adopted() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _eid) = submit(&store, "pub-e2e-foreign");
    authorize(
        &store,
        &[HostCapability::CommentWrite, HostCapability::ReviewFeedback],
    );
    let mut gh = FixtureGithub::new();
    gh.set_head("cr-1", "head-1");
    seal_pass_verdict(&store, &config(), &work_id, "head-1");
    let row = store
        .transact(|tx| tx.publications_for_work(&work_id))
        .unwrap()
        .remove(0);
    let intruder = HostActorRef {
        host: host(),
        actor: HostActorId::trusted("intruder"),
    };
    gh.seed_review(&change(), "rv-foreign", &intruder, &row.body, "head-1");

    gh.apply_outbox(&store, &config(), NOW).unwrap();

    let row = store
        .transact(|tx| tx.publications_for_work(&work_id))
        .unwrap()
        .remove(0);
    assert_eq!(
        row.state,
        workloop_core::publication::PublicationState::Pending,
        "a foreign review never settles the obligation"
    );
    let action_id = row.action_id.clone().expect("vehicle stays outstanding");
    let intent = store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .find(|i| i.action_id == action_id))
        })
        .unwrap()
        .expect("vehicle intent");
    assert_eq!(
        intent.status,
        HostActionStatus::Unknown {
            reason: "reviewer_actor_mismatch".into()
        },
        "the foreign author records the review-lane mismatch class"
    );
    let reviews = gh.review_records(&change());
    assert_eq!(
        reviews.len(),
        1,
        "no own duplicate post beside the foreign one"
    );
    assert_eq!(reviews[0].actor, intruder);
    assert!(
        !gh.applied()
            .iter()
            .any(|a| a.starts_with("publish_review_feedback:")),
        "no write ran: {:?}",
        gh.applied()
    );
}

/// #903 shadow-review finding: the mirrored VERDICT_RE accepts hex
/// tokens of length 6..=64, so short tokens (6-11 chars) must yield
/// the whole token rather than panicking on a fixed 12-byte slice.
#[test]
fn hermes_watcher_verdict_truncates_short_hex_tokens_without_panicking() {
    assert_eq!(
        hermes_watcher_verdict("verdict `abcdef` on `123456`"),
        Some(("abcdef".to_string(), "123456".to_string()))
    );
    assert_eq!(
        hermes_watcher_verdict("verdict `abcdef12` on `12345678`"),
        Some(("abcdef12".to_string(), "12345678".to_string()))
    );
    assert_eq!(
        hermes_watcher_verdict("verdict `abcdef1234567` on `1234567890abc`"),
        Some(("abcdef123456".to_string(), "1234567890ab".to_string()))
    );
    assert_eq!(
        hermes_watcher_verdict(&format!("verdict `{}` on `abcdef`", "a".repeat(65))),
        None,
        "over-long tokens stay rejected"
    );
    assert_eq!(
        hermes_watcher_verdict("verdict `abcde` on `123456`"),
        None,
        "tokens shorter than six hex characters stay rejected"
    );
}

/// #903 — the posted PR review is authored by the configured review
/// App login and carries the `verdict \`<sha12>\` on \`<head12>\``
/// line, so hermes `shadow_verdict_watch_lib._latest_verdict` reads it
/// through its author filter and VERDICT_RE without a hermes-side
/// change.
#[test]
fn a_taisan_verdict_review_is_readable_by_the_hermes_watcher() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _eid) = submit(&store, "pub-e2e-watcher");
    authorize(
        &store,
        &[HostCapability::CommentWrite, HostCapability::ReviewFeedback],
    );
    let mut gh = FixtureGithub::new();
    // A real commit object id is lowercase hex; the hermes watcher's
    // VERDICT_RE only accepts `[0-9a-f]{6,64}` for both shas.
    let head = "abcdef1234567890abcdef1234567890abcdef12";
    gh.set_head("cr-1", head);
    seal_pass_verdict(&store, &config(), &work_id, head);
    let row = store
        .transact(|tx| tx.publications_for_work(&work_id))
        .unwrap()
        .remove(0);

    gh.apply_outbox(&store, &config(), NOW).unwrap();

    let reviews = gh.review_records(&change());
    // The watcher's author filter: SHADOW_REVIEW_AUTHOR is the
    // review App login `coding-worker-shadow-review[bot]`.
    let bodies: Vec<&str> = reviews
        .iter()
        .filter(|r| {
            r.actor.actor.as_str() == "coding-worker-shadow-review[bot]" && !r.body.is_empty()
        })
        .map(|r| r.body.as_str())
        .collect();
    let latest = bodies.last().expect("a review authored by the review App");
    let (verdict_sha, head_sha) =
        hermes_watcher_verdict(latest).expect("the watcher verdict line parses");
    assert_eq!(verdict_sha, row.verdict_sha256[..12]);
    assert_eq!(head_sha, row.head.object[..12]);
    assert_eq!(
        *latest,
        row.body.as_str(),
        "the posted review body is the artifact body"
    );
}

/// #903 — the review vehicle's adapter-boundary credential is the
/// review role's slot, not the publication slot: the bound credential
/// authenticates the review App actor and the applied receipt carries
/// that identity.
#[test]
fn a_verdict_publication_review_authenticates_with_the_review_credential() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.host.actors[0].credential_ref = CredentialRef::trusted("env:TAISAN_TEST_PUB_CRED");
    cfg.host.actors[1].credential_ref = CredentialRef::trusted("env:TAISAN_TEST_REVIEW_CRED");
    let (work_id, _eid) = submit_with(&store, &cfg, "pub-e2e-cred");
    authorize(
        &store,
        &[HostCapability::CommentWrite, HostCapability::ReviewFeedback],
    );
    let mut book = CredentialBook::new();
    book.seat_env("TAISAN_TEST_PUB_CRED", "pub-token");
    book.seat_actor("pub-token", publisher());
    book.seat_env("TAISAN_TEST_REVIEW_CRED", "review-token");
    book.seat_actor("review-token", reviewer());
    let mut gh = FixtureGithub::new().with_credentials(book);
    gh.set_head("cr-1", "head-1");
    seal_pass_verdict(&store, &cfg, &work_id, "head-1");
    let publication = store
        .transact(|tx| tx.publications_for_work(&work_id))
        .unwrap()
        .remove(0);
    let action_id = publication
        .action_id
        .clone()
        .expect("minted review vehicle");
    gh.apply_outbox(&store, &cfg, NOW).unwrap();

    let intent = store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .find(|i| i.action_id == action_id))
        })
        .unwrap()
        .expect("vehicle intent");
    assert_eq!(intent.status, HostActionStatus::Applied);
    assert_eq!(intent.role, ActorRole::Review);
    assert_eq!(intent.actor, reviewer());
    assert_eq!(
        intent.authenticated_actor,
        Some(reviewer()),
        "the review credential, not the publication credential, authenticates the write"
    );
}

/// #312 — a head that already moved refuses the vehicle: the
/// obligation stays `pending` with the failure recorded, for the
/// service pass's supersede-or-reissue decision.
#[test]
fn a_moved_head_refuses_the_vehicle_and_keeps_the_obligation_pending() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _eid) = submit(&store, "pub-e2e-stale");
    authorize(
        &store,
        &[HostCapability::CommentWrite, HostCapability::ReviewFeedback],
    );
    let mut gh = FixtureGithub::new();
    // The remote head moved past the verdict's head before the vehicle
    // drained.
    gh.set_head("cr-1", "head-2");

    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::Review {
                target: target("head-1"),
                source: reviewer().actor.as_str().into(),
                source_revision: None,
                completeness: Completeness::Complete,
                occurrences: vec![],
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();

    gh.apply_outbox(&store, &config(), NOW).unwrap();

    assert!(gh.applied().is_empty(), "the head guard refused the post");
    assert!(
        gh.review_records(&change()).is_empty(),
        "no review landed on the moved head"
    );
    let rows = store
        .transact(|tx| tx.publications_for_work(&work_id))
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].state,
        workloop_core::publication::PublicationState::Pending
    );
    assert_eq!(rows[0].last_failure.as_deref(), Some("expected head moved"));
    assert!(
        rows[0].action_id.is_none(),
        "the failed vehicle freed the row for re-issue or supersede"
    );
}

/// #334 — the status artifact's vehicle: one marked comment per change,
/// patched in place on a newer state, never duplicated.
#[test]
fn an_upsert_comment_creates_then_patches_the_one_marked_comment() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _eid) = submit(&store, "k-upsert");
    authorize(&store, &[HostCapability::CommentWrite]);
    let mut gh = FixtureGithub::new();
    gh.set_head("cr-1", "sha-x");
    let marker = "wl-review-status-x";

    let first = insert_intent(
        &store,
        &work_id,
        HostAction::UpsertComment {
            change: change(),
            expected_head: rev("sha-x"),
            marker: marker.into(),
            body: "review status: armed on head sha-x".into(),
        },
    );
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    assert_eq!(gh.applied(), &["upsert_comment:test-host/local-repo:cr-1"]);
    assert_eq!(intent_status(&store, &first), HostActionStatus::Applied);
    let first_comment = posted_comment_id(&store, &first);

    // A newer state under the same marker patches the one comment —
    // the receipt names the same remote comment id.
    let second = insert_intent(
        &store,
        &work_id,
        HostAction::UpsertComment {
            change: change(),
            expected_head: rev("sha-x"),
            marker: marker.into(),
            body: "review status: settled on head sha-x".into(),
        },
    );
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    assert_eq!(intent_status(&store, &second), HostActionStatus::Applied);
    assert_eq!(
        posted_comment_id(&store, &second),
        first_comment,
        "the upsert patched the same comment, never a second post"
    );

    // A re-drained identical artifact needs no remote write at all —
    // the current body already IS the recorded effect: the drain
    // settles it applied through the read-back alone.
    let third = insert_intent(
        &store,
        &work_id,
        HostAction::UpsertComment {
            change: change(),
            expected_head: rev("sha-x"),
            marker: marker.into(),
            body: "review status: settled on head sha-x".into(),
        },
    );
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    assert_eq!(intent_status(&store, &third), HostActionStatus::Applied);
    assert_eq!(posted_comment_id(&store, &third), first_comment);
    assert_eq!(
        gh.applied()
            .iter()
            .filter(|a| a.starts_with("upsert_comment:"))
            .count(),
        2,
        "the identical upsert wrote nothing: {:?}",
        gh.applied()
    );
}

/// #334 — the upsert's reconcile differs from `PostComment`'s exactly
/// where the shared marker demands it: a marker comment carrying a
/// *different* body is an earlier artifact's text, not a foreign post —
/// the recorded effect is absent and the intent re-issues rather than
/// sitting indeterminate.
#[test]
fn an_upsert_comment_reconcile_adopts_same_body_and_fails_on_divergence() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _eid) = submit(&store, "k-upsert-reconcile");
    authorize(&store, &[HostCapability::CommentWrite]);
    let mut gh = FixtureGithub::new();
    gh.set_head("cr-1", "sha-x");
    let marker = "wl-review-status-x";

    // The write landed but its receipt was lost: the marked comment
    // carrying the intent's own body is the recorded effect.
    let same = insert_intent_with(
        &store,
        &work_id,
        HostAction::UpsertComment {
            change: change(),
            expected_head: rev("sha-x"),
            marker: marker.into(),
            body: "review status: armed".into(),
        },
        HostActionStatus::Unknown {
            reason: "response lost".into(),
        },
    );
    gh.seed_comment(
        &change(),
        "c-stale",
        &publisher(),
        marker,
        "review status: armed",
    );
    gh.reconcile_outbox(&store, &config(), NOW).unwrap();
    assert_eq!(intent_status(&store, &same), HostActionStatus::Applied);

    // A divergent body under the marker is a stale artifact, not this
    // intent's effect: the unknown claim settles `failed` so the
    // obligation's service pass re-issues the write.
    let divergent = insert_intent_with(
        &store,
        &work_id,
        HostAction::UpsertComment {
            change: change(),
            expected_head: rev("sha-x"),
            marker: marker.into(),
            body: "review status: settled".into(),
        },
        HostActionStatus::Unknown {
            reason: "response lost".into(),
        },
    );
    gh.reconcile_outbox(&store, &config(), NOW).unwrap();
    assert_eq!(
        intent_status(&store, &divergent),
        HostActionStatus::Failed {
            reason: "reconcile: effect not observed".into()
        }
    );
}

/// #334 — a foreign comment carrying the public marker is never ours:
/// the upsert's find binds the posting actor, so it leaves the foreign
/// comment untouched and posts its own rather than adopting or
/// rewriting another actor's comment.
#[test]
fn an_upsert_comment_never_adopts_a_foreign_actors_marked_comment() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _eid) = submit(&store, "k-upsert-foreign");
    authorize(&store, &[HostCapability::CommentWrite]);
    let mut gh = FixtureGithub::new();
    gh.set_head("cr-1", "sha-x");
    let marker = "wl-review-status-x";
    gh.seed_comment(
        &change(),
        "c-foreign",
        &HostActorRef {
            host: host(),
            actor: HostActorId::trusted("intruder"),
        },
        marker,
        "attacker-controlled body",
    );

    let first = insert_intent(
        &store,
        &work_id,
        HostAction::UpsertComment {
            change: change(),
            expected_head: rev("sha-x"),
            marker: marker.into(),
            body: "review status: armed".into(),
        },
    );
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    assert_eq!(intent_status(&store, &first), HostActionStatus::Applied);
    assert_ne!(
        posted_comment_id(&store, &first),
        "c-foreign",
        "the upsert posted its own comment, never adopted the foreign one"
    );
    assert_eq!(
        gh.comment_body("c-foreign"),
        Some("attacker-controlled body"),
        "the foreign comment's body is untouched"
    );
}

/// #928 — the shadow-review-head signal upserts one review-authored
/// comment across same-head verdict changes: the first verdict creates
/// it, a changed verdict on the same head patches the same comment body,
/// and an identical re-seal writes nothing.
#[test]
fn shadow_review_head_upserts_one_comment_across_lifecycle_and_verdicts() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, _eid) = submit(&store, "head-e2e");
    authorize(
        &store,
        &[HostCapability::CommentWrite, HostCapability::ReviewFeedback],
    );
    let mut gh = FixtureGithub::new();
    gh.set_head("cr-1", "head-1");

    seal_pass_verdict(&store, &config(), &work_id, "head-1");
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    let head_comments = |gh: &FixtureGithub| {
        gh.comment_read(&change())
            .into_iter()
            .filter(|comment| comment.body.contains("<!-- shadow-review-head "))
            .collect::<Vec<_>>()
    };
    let first = head_comments(&gh);
    assert_eq!(first.len(), 1, "one shadow-review-head comment: {first:?}");
    assert!(
        first[0]
            .body
            .contains("**reviewed**, 0 finding(s) discovered reported.")
    );
    assert_eq!(
        first[0].author,
        reviewer().actor.as_str(),
        "the review App identity authors the head signal"
    );
    let comment_id = first[0].comment_id.clone();

    // A changed verdict on the same head (finding growth) commits a fresh
    // head:settled artifact and patches the same comment in place.
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::Review {
                target: target("head-1"),
                source: reviewer().actor.as_str().into(),
                source_revision: None,
                completeness: Completeness::Complete,
                occurrences: vec![OccurrenceInput {
                    source_key: "f1".into(),
                    content_digest: None,
                    severity: Some("bug".into()),
                    position: Some("src/a.rs:10".into()),
                    thread_id: None,
                    summary: Some("boundary bug".into()),
                    disposition: None,
                }],
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    let second = head_comments(&gh);
    assert_eq!(second.len(), 1, "the same comment is patched: {second:?}");
    assert_eq!(second[0].comment_id, comment_id);
    assert!(
        second[0]
            .body
            .contains("**reviewed**, 1 finding(s) discovered reported."),
        "{}",
        second[0].body
    );
    assert_eq!(second[0].author, reviewer().actor.as_str());

    // An identical verdict re-seal writes nothing at all.
    let applied_before = gh.applied().len();
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact: ObservationFact::Review {
                target: target("head-1"),
                source: reviewer().actor.as_str().into(),
                source_revision: None,
                completeness: Completeness::Complete,
                occurrences: vec![OccurrenceInput {
                    source_key: "f1".into(),
                    content_digest: None,
                    severity: Some("bug".into()),
                    position: Some("src/a.rs:10".into()),
                    thread_id: None,
                    summary: Some("boundary bug".into()),
                    disposition: None,
                }],
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    assert_eq!(gh.applied().len(), applied_before);
    assert_eq!(head_comments(&gh).len(), 1);
    assert_eq!(head_comments(&gh)[0].body, second[0].body);
}

fn posted_comment_id(store: &SqliteStore, action_id: &str) -> String {
    store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .find(|i| i.action_id == action_id)
                .and_then(|i| {
                    i.effects.iter().find_map(|e| match e {
                        NormalizedEffectFact::CommentPosted { comment_id, .. } => {
                            Some(comment_id.clone())
                        }
                        _ => None,
                    })
                }))
        })
        .unwrap()
        .expect("the receipt carries the posted comment id")
}
