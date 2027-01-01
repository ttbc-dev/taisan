//! The review head-signal ledger contract (`docs/review-signals.md`,
//! #334):
//!
//! - each head-bound review lifecycle transition — the arm's `armed`,
//!   the review Invocation's `running`, the terminal verdict's
//!   `settled` — commits its durable signal obligation in the same
//!   transaction as the transition, plus the paired upserted
//!   `status:<state>` artifact;
//! - the obligation is idempotent per `(change, head, artifact)`: a
//!   recommitted state addresses the existing row and mints nothing;
//!   a pending `status:` sibling under a different `(head, state)`
//!   retires `state_moved`, a pending row under a moved head
//!   `head_moved`;
//! - accepted halt/judgment resolution Commands commit a
//!   `resolution:<kind>:<command_id>` artifact carrying the decision
//!   and its evidence ref;
//! - delivery rides the same vehicle contract `review_publications`
//!   (#312) carries — `PostComment` for append-only artifacts,
//!   `UpsertComment` under the shared per-change marker for the
//!   status comment — `applied` marks `delivered`, a dead vehicle is
//!   re-minted by the bounded service pass until
//!   `policy.max_review_publication_attempts` records `exhausted`.

use std::collections::BTreeSet;

use workloop_core::arm::*;
use workloop_core::command::*;
use workloop_core::domain::*;
use workloop_core::identity::*;
use workloop_core::observation::*;
use workloop_core::signal::{SignalDecision, SignalStatus, service_review_signals};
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

fn reviewer() -> HostActorRef {
    HostActorRef {
        host: host(),
        actor: HostActorId::trusted("review-bot[bot]"),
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
            HostCapability::CommentWrite,
            HostCapability::ReviewFeedback,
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

/// A lane Work whose bound Execution starts `queued` — live and
/// `host_write`-granted, so the commit-time mint finds a vehicle owner.
fn submit(store: &SqliteStore, key: &str) -> (WorkId, ExecutionId) {
    submit_with(store, &config(), key)
}

/// `submit` under an explicit config — the Work records `cfg.policy`,
/// which the service pass's re-issue bound reads back.
fn submit_with(store: &SqliteStore, cfg: &WorkloopConfig, key: &str) -> (WorkId, ExecutionId) {
    let decision = handle_command(
        store,
        cfg,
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

fn emit(store: &SqliteStore, work_id: &WorkId, fact: ObservationFact) {
    handle_observation(
        store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: None,
            fact,
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}

fn emit_scoped(
    store: &SqliteStore,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    fact: ObservationFact,
) {
    emit_scoped_at(store, work_id, execution_id, fact, NOW);
}

fn emit_scoped_at(
    store: &SqliteStore,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    fact: ObservationFact,
    observed_at: i64,
) {
    handle_observation(
        store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: Some(execution_id.clone()),
            fact,
            observed_unix_seconds: observed_at,
        },
        observed_at,
    )
    .unwrap();
}

/// The capability report the mint gates read: `comment_write` covers
/// the comment/Upsert signal vehicles, and `review_feedback` covers
/// the publication vehicle a verdict seal mints alongside them.
fn grant_comment_write(store: &SqliteStore) {
    handle_observation(
        store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: None,
            fact: ObservationFact::CapabilityReport {
                host: host(),
                capabilities: vec![
                    CapabilityEntry {
                        capability: HostCapability::CommentWrite,
                        support: CapabilityState::Supported,
                        authorization: CapabilityState::Authorized,
                    },
                    CapabilityEntry {
                        capability: HostCapability::ReviewFeedback,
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
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertChangeBinding {
                binding: workloop_core::arm::ChangeBinding {
                    repository: repo(),
                    change_request: change().change_request.as_str().to_string(),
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

/// The applied `open_change_request` intent + receipt + live head a
/// Work owes before `current_target` can name the change.
fn bind_open(store: &SqliteStore, work_id: &WorkId, head: &str) {
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-open".into(),
                    work_id: work_id.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: publisher(),
                    action: HostAction::OpenChangeRequest {
                        source_branch: "work/x".into(),
                        target_branch: "main".into(),
                        title: "t".into(),
                        body: "b".into(),
                    },
                    payload_digest: "digest-act-open".into(),
                    status: HostActionStatus::Applied,
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq: 0,
                },
            })
        })
        .unwrap();
    emit(
        store,
        work_id,
        ObservationFact::HostActionResult {
            action_id: "act-open".into(),
            authenticated_actor: Some(publisher()),
            status: HostActionStatus::Applied,
            effects: vec![NormalizedEffectFact::ChangeOpened {
                change: change(),
                head: rev(head),
                source_branch: "work/x".into(),
                target_branch: "main".into(),
            }],
        },
    );
    emit(
        store,
        work_id,
        ObservationFact::ChangeHead {
            change: change(),
            head: rev(head),
        },
    );
}

fn request(head: &str) -> ArmRequest {
    ArmRequest {
        change: change(),
        event_head: rev(head),
        source: ArmSource::Webhook,
        author: Some("human-author".into()),
        delivery: None,
        emitted_at_unix_seconds: Some(NOW),
        source_branch: Some("work/x".into()),
        target_branch: Some("main".into()),
        base: None,
        target_revision: None,
    }
}

/// Arm the review against `head`: a bound waiting lane carries no live
/// producer, so the arm releases as soon as the quiet window passes.
fn arm(store: &SqliteStore, work_id: &WorkId, head: &str) -> ReviewArm {
    set_execution_state(
        store,
        &store
            .transact(|tx| Ok(tx.active_execution(work_id)?.unwrap().id))
            .unwrap(),
        ExecutionState::Queued,
        ExecutionState::Waiting,
    );
    bind_change(store, work_id);
    arm_review(store, &config(), &request(head), NOW).unwrap();
    service_review_arms(
        store,
        &config(),
        NOW + DEBOUNCE as i64,
        &mut || NOW,
        None,
        None,
    )
    .unwrap();
    store
        .transact(|tx| {
            Ok(tx
                .arms_for_change(&repo(), change().change_request.as_str())?
                .into_iter()
                .next()
                .unwrap())
        })
        .unwrap()
}

fn insert_invocation(
    store: &SqliteStore,
    execution_id: &ExecutionId,
    id: &str,
    request_id: &str,
    role: InvocationRole,
    state: InvocationState,
) {
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId(id.into()),
                    request_id: request_id.into(),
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

/// Seal a complete round for `head` — empty `source_keys` is the
/// no-findings pass, non-empty is `findings: N`.
fn seal_review(store: &SqliteStore, work_id: &WorkId, head: &str, source_keys: &[&str]) {
    emit(
        store,
        work_id,
        ObservationFact::Review {
            target: target(head),
            source: reviewer().actor.as_str().into(),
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
    );
}

/// Record a `ChangeHead` observation — the recorded-head evidence the
/// supersede predicates key on. Staleness is evidenced, never inferred
/// from inequality: a head is moved-past only once an earlier
/// `ChangeHead` named it and a later one named a different head.
fn observe_head(store: &SqliteStore, work_id: &WorkId, head: &str) {
    emit(
        store,
        work_id,
        ObservationFact::ChangeHead {
            change: change(),
            head: rev(head),
        },
    );
}

/// The adapter's applied receipt for an obligation's vehicle — the
/// `CommentPosted` effect echoes the intent's change, marker, and body
/// digest.
fn deliver(
    store: &SqliteStore,
    work_id: &WorkId,
    action_id: &str,
    change: &ChangeRequestRef,
    marker: &str,
    body: &str,
) {
    let actor = intent(store, action_id).actor;
    let body_digest = sha256_hex(
        "comment-v1",
        &canonical_json(&serde_json::json!({ "body": body })),
    );
    emit(
        store,
        work_id,
        ObservationFact::HostActionResult {
            action_id: action_id.into(),
            authenticated_actor: Some(actor.clone()),
            status: HostActionStatus::Applied,
            effects: vec![NormalizedEffectFact::CommentPosted {
                change: change.clone(),
                comment_id: "c-1".into(),
                actor,
                marker: marker.into(),
                body_digest,
                target: None,
            }],
        },
    );
}

/// The adapter's applied receipt for a review-role head-signal upsert.
fn deliver_head(
    store: &SqliteStore,
    work_id: &WorkId,
    action_id: &str,
    change: &ChangeRequestRef,
    marker: &str,
    body: &str,
) {
    let body_digest = sha256_hex(
        "comment-v1",
        &canonical_json(&serde_json::json!({ "body": body })),
    );
    emit(
        store,
        work_id,
        ObservationFact::HostActionResult {
            action_id: action_id.into(),
            authenticated_actor: Some(reviewer()),
            status: HostActionStatus::Applied,
            effects: vec![NormalizedEffectFact::CommentPosted {
                change: change.clone(),
                comment_id: "c-1".into(),
                actor: reviewer(),
                marker: marker.into(),
                body_digest,
                target: None,
            }],
        },
    );
}

/// The adapter's applied receipt for a publication vehicle — the
/// `ReviewPublished` effect echoes the intent's change and bound head.
fn deliver_review(
    store: &SqliteStore,
    work_id: &WorkId,
    action_id: &str,
    change: &ChangeRequestRef,
    head: &CommitRevision,
    body: &str,
) {
    let body_digest = sha256_hex(
        "review-v1",
        &canonical_json(&serde_json::json!({ "body": body })),
    );
    emit(
        store,
        work_id,
        ObservationFact::HostActionResult {
            action_id: action_id.into(),
            authenticated_actor: Some(reviewer()),
            status: HostActionStatus::Applied,
            effects: vec![NormalizedEffectFact::ReviewPublished {
                change: change.clone(),
                review_id: "rv-1".into(),
                head: head.clone(),
                body_digest,
                comments_digest: None,
                comments_degraded: false,
            }],
        },
    );
}

/// The adapter's failed receipt for an obligation's vehicle.
fn fail_delivery(store: &SqliteStore, work_id: &WorkId, action_id: &str, reason: &str) {
    let actor = intent(store, action_id).actor;
    fail_delivery_as(store, work_id, action_id, actor, reason);
}

fn fail_delivery_as(
    store: &SqliteStore,
    work_id: &WorkId,
    action_id: &str,
    actor: HostActorRef,
    reason: &str,
) {
    emit(
        store,
        work_id,
        ObservationFact::HostActionResult {
            action_id: action_id.into(),
            authenticated_actor: Some(actor),
            status: HostActionStatus::Failed {
                reason: reason.into(),
            },
            effects: vec![],
        },
    );
}

/// Fail a signal row's vehicle under the actor the recorded intent binds.
fn fail_signal_delivery(
    store: &SqliteStore,
    work_id: &WorkId,
    row: &workloop_core::signal::ReviewSignal,
    reason: &str,
) {
    let action_id = row.action_id.as_deref().unwrap();
    let actor = intent(store, action_id).actor;
    fail_delivery_as(store, work_id, action_id, actor, reason);
}

fn signals(store: &SqliteStore, work_id: &WorkId) -> Vec<workloop_core::signal::ReviewSignal> {
    store.transact(|tx| tx.signals_for_work(work_id)).unwrap()
}

fn signal_for<'a>(
    rows: &'a [workloop_core::signal::ReviewSignal],
    artifact: &str,
) -> &'a workloop_core::signal::ReviewSignal {
    rows.iter()
        .rev()
        .find(|s| s.artifact == artifact)
        .or_else(|| {
            let prefix = format!("{artifact}:");
            rows.iter().rev().find(|s| s.artifact.starts_with(&prefix))
        })
        .unwrap_or_else(|| panic!("a `{artifact}` obligation exists: {rows:?}"))
}

/// The settled status artifact for a verdict: #902 keys it by the
/// verdict publication id (`status:settled:<publication_id>`) so a
/// same-head changed verdict commits a fresh status obligation.
fn settled_status_for<'a>(
    rows: &'a [workloop_core::signal::ReviewSignal],
    head: &CommitRevision,
) -> &'a workloop_core::signal::ReviewSignal {
    rows.iter()
        .rev()
        .find(|s| s.head == *head && s.artifact.starts_with("status:settled:"))
        .unwrap_or_else(|| panic!("a settled status obligation exists: {rows:?}"))
}

/// The settled head artifact for a verdict (#928).
fn settled_head_for<'a>(
    rows: &'a [workloop_core::signal::ReviewSignal],
    head: &CommitRevision,
) -> &'a workloop_core::signal::ReviewSignal {
    rows.iter()
        .rev()
        .find(|s| s.head == *head && s.artifact.starts_with("head:settled:"))
        .unwrap_or_else(|| panic!("a settled head obligation exists: {rows:?}"))
}

/// Assert the hermes shadow-review-head body shape (#928): advisory
/// header, visible line for the state, and one hidden marker carrying
/// sha/state/(findings|reason)/at.
fn assert_head_signal_body(
    row: &workloop_core::signal::ReviewSignal,
    state: &str,
    findings: Option<u32>,
    reason_substr: Option<&str>,
) {
    assert_eq!(row.marker, "shadow-review-head", "{row:?}");
    assert!(
        row.body.starts_with(
            "🤖 **Shadow review** — machine-generated candidate findings (advisory; not a merge gate)."
        ),
        "{}",
        row.body
    );
    let short: String = row.head.object.chars().take(12).collect();
    let line = row
        .body
        .lines()
        .find(|line| line.starts_with(&format!("`{short}`")))
        .unwrap_or_else(|| panic!("visible head line: {}", row.body));
    match state {
        "in_progress" => assert!(
            line.contains("**in progress**: a shadow review is running on this head."),
            "{line}"
        ),
        "reviewed" => assert!(
            line.contains(&format!(
                "**reviewed**, {} finding(s) discovered reported.",
                findings.unwrap_or(0)
            )),
            "{line}"
        ),
        "error" => assert!(line.contains("**error**:"), "{line}"),
        other => panic!("unexpected state {other}"),
    }
    if let Some(reason) = reason_substr {
        assert!(line.contains(reason), "{line}");
    }
    let marker_line = row.body.lines().next_back().expect("marker line");
    let payload = marker_line
        .strip_prefix("<!-- shadow-review-head ")
        .and_then(|rest| rest.strip_suffix(" -->"))
        .unwrap_or_else(|| panic!("head marker shape: {marker_line}"));
    let parsed: serde_json::Value = serde_json::from_str(payload).unwrap();
    assert_eq!(parsed["sha"], row.head.object.as_str());
    assert_eq!(parsed["state"], state);
    match findings {
        Some(count) if state == "reviewed" => assert_eq!(parsed["findings"], count),
        _ if state == "reviewed" => assert_eq!(parsed["findings"], 0),
        _ => assert!(parsed.get("findings").is_none(), "{parsed}"),
    }
    if let Some(reason) = reason_substr {
        assert!(
            parsed["reason"]
                .as_str()
                .is_some_and(|r| r.contains(reason)),
            "{parsed}"
        );
    } else if state == "error" {
        assert!(parsed["reason"].as_str().is_some(), "{parsed}");
    }
    assert!(parsed["at"].as_str().is_some(), "{parsed}");
}

fn decisions(store: &SqliteStore, signal_id: &str) -> Vec<String> {
    store
        .transact(|tx| {
            Ok(tx
                .signal_decisions(signal_id)?
                .iter()
                .map(|d| d.decision.clone())
                .collect::<Vec<_>>())
        })
        .unwrap()
}

fn intent(store: &SqliteStore, action_id: &str) -> HostActionIntent {
    store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .find(|i| i.action_id == action_id))
        })
        .unwrap()
        .expect("vehicle intent recorded")
}

fn service(
    store: &SqliteStore,
    scope: Option<&WorkId>,
) -> workloop_core::signal::SignalServiceReport {
    let mut clock = || NOW;
    service_review_signals(store, &config(), NOW, &mut clock, None, scope).unwrap()
}

/// The field presence every non-status artifact body owes (#334 §3):
/// the `head:`/`run:`/`work:` identity lines.
fn assert_identity_fields(
    row: &workloop_core::signal::ReviewSignal,
    head: &CommitRevision,
    run: &str,
    work: &WorkId,
) {
    assert!(row.body.contains(&format!("head: {head}")), "{}", row.body);
    assert!(row.body.contains(&format!("run: {run}")), "{}", row.body);
    assert!(
        row.body.contains(&format!("work: {}", work.0)),
        "{}",
        row.body
    );
}

/// The hermes shadow-status body shape (#902): the public marker, the
/// hidden heads marker, the status header, a headline/explanation/Next,
/// the open-findings table and the verdict/snapshot/evidence footer.
fn assert_shadow_status_body(
    row: &workloop_core::signal::ReviewSignal,
    head: &CommitRevision,
    verdict_head: Option<&CommitRevision>,
) {
    assert_eq!(row.marker, "shadow-status", "{row:?}");
    let mut lines = row.body.lines();
    assert_eq!(lines.next(), Some("<!-- shadow-status -->"), "{}", row.body);
    let heads_line = lines.next().expect("heads marker line");
    let payload = heads_line
        .strip_prefix("<!-- shadow-status ")
        .and_then(|rest| rest.strip_suffix(" -->"))
        .unwrap_or_else(|| panic!("heads marker shape: {heads_line}"));
    let parsed: serde_json::Value = serde_json::from_str(payload).unwrap();
    assert_eq!(parsed["current_head"], head.object.as_str());
    match verdict_head {
        Some(verdict_head) => assert_eq!(parsed["verdict_head"], verdict_head.object.as_str()),
        None => assert!(parsed.get("verdict_head").is_none(), "{parsed}"),
    }
    let short = |value: &str| value.chars().take(12).collect::<String>();
    assert!(
        row.body.contains(&format!(
            "🤖 **Shadow review status** — head `{}` · updated ",
            short(&head.object)
        )),
        "{}",
        row.body
    );
    assert!(row.body.contains("\n**"), "{}", row.body);
    assert!(row.body.contains("\nNext: "), "{}", row.body);
    assert!(
        row.body.contains("| Severity | Finding | Thread |"),
        "{}",
        row.body
    );
    assert!(row.body.contains("|---|---|---|"), "{}", row.body);
    assert!(
        row.body.contains(&format!(
            "latest evidence head `{}`</sub>",
            short(&head.object)
        )),
        "{}",
        row.body
    );
}

fn command(key: &str, body: CommandBody) -> CommandRequest {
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

fn work_version(store: &SqliteStore, work_id: &WorkId) -> WorkVersion {
    store
        .transact(|tx| Ok(tx.work(work_id)?.unwrap().version))
        .unwrap()
}

/// The occurrence ids of the Work's latest sealed round — the exact
/// set a `JudgeFindings` decision list must cover.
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

// --- lifecycle emissions -------------------------------------------------

#[test]
fn an_armed_review_commits_the_armed_and_status_obligations() {
    let store = store();
    let (work, _execution) = submit(&store, "sig-arm");
    grant_comment_write(&store);

    let arm = arm(&store, &work, "head-1");

    let rows = signals(&store, &work);
    assert_eq!(rows.len(), 3, "armed + status:armed + head:armed: {rows:?}");
    let armed = signal_for(&rows, "armed");
    assert_eq!(armed.head, rev("head-1"));
    assert_eq!(armed.state, SignalStatus::Pending);
    assert_eq!(
        armed.run_id,
        arm.armed_request_id.clone().expect("armed request id")
    );
    assert_identity_fields(armed, &rev("head-1"), &armed.run_id.clone(), &work);
    let status = signal_for(&rows, "status:armed");
    assert_eq!(status.artifact, format!("status:armed:{}", arm.arm_id));
    assert_eq!(status.state, SignalStatus::Pending);
    assert_shadow_status_body(status, &rev("head-1"), None);
    assert!(
        status
            .body
            .contains("**⏳ Review in progress on this head**"),
        "{}",
        status.body
    );

    // The append-only artifact posts a fresh comment; the status
    // artifact upserts under the shared per-change marker.
    let armed_intent = intent(&store, armed.action_id.as_deref().unwrap());
    assert!(matches!(
        armed_intent.action,
        HostAction::PostComment { .. }
    ));
    let status_intent = intent(&store, status.action_id.as_deref().unwrap());
    let HostAction::UpsertComment {
        marker,
        expected_head,
        ..
    } = &status_intent.action
    else {
        panic!("the status vehicle is an UpsertComment: {status_intent:?}")
    };
    assert_eq!(*marker, status.marker);
    assert_eq!(marker, "shadow-status");
    assert_eq!(*expected_head, rev("head-1"));

    let head_row = signal_for(&rows, "head:armed");
    assert_eq!(head_row.artifact, format!("head:armed:{}", arm.arm_id));
    assert_eq!(head_row.state, SignalStatus::Pending);
    assert_eq!(head_row.marker, "shadow-review-head");
    assert_head_signal_body(head_row, "in_progress", Some(0), None);
    let head_intent = intent(&store, head_row.action_id.as_deref().unwrap());
    let HostAction::UpsertComment {
        marker: head_marker,
        expected_head: head_expected,
        ..
    } = &head_intent.action
    else {
        panic!("the head vehicle is an UpsertComment: {head_intent:?}")
    };
    assert_eq!(head_marker, "shadow-review-head");
    assert_eq!(*head_expected, rev("head-1"));
    assert_eq!(
        head_intent.role,
        ActorRole::Review,
        "posts as the review bot identity"
    );
    assert_eq!(head_intent.actor, reviewer());
}

#[test]
fn a_running_review_invocation_commits_the_running_obligations() {
    let store = store();
    let (work, execution) = submit(&store, "sig-run");
    grant_comment_write(&store);
    let arm = arm(&store, &work, "head-1");
    let request_id = arm.armed_request_id.clone().unwrap();

    // The armed review's request launches: the mint moved the bound
    // Execution `waiting`→`ready`, and a Review-role Invocation going
    // `running` is the launch signal (#334 §2).
    let state = store
        .transact(|tx| Ok(tx.execution(&execution)?.unwrap().state))
        .unwrap();
    assert_eq!(state, ExecutionState::Ready);
    insert_invocation(
        &store,
        &execution,
        "inv-1",
        &request_id,
        InvocationRole::Review,
        InvocationState::Prepared,
    );
    emit_scoped(
        &store,
        &work,
        &execution,
        ObservationFact::ProcessState {
            invocation_id: InvocationId("inv-1".into()),
            process_identity: "pid:7".into(),
            state: ProcessStateFact::Running,
            exit_code: None,
        },
    );

    let rows = signals(&store, &work);
    let running = signal_for(&rows, "running");
    assert_eq!(running.head, rev("head-1"));
    assert_eq!(running.run_id, request_id);
    assert_identity_fields(running, &rev("head-1"), &request_id, &work);
    let status = signal_for(&rows, "status:running");
    assert_eq!(status.state, SignalStatus::Pending);
    assert_shadow_status_body(status, &rev("head-1"), None);
    assert_eq!(status.marker, "shadow-status");
    // The one upserted comment may only ever show the latest state —
    // the pending `status:armed` row retired `state_moved`.
    let armed_status = signal_for(&rows, "status:armed");
    assert_eq!(armed_status.state, SignalStatus::Superseded);
    assert!(decisions(&store, &armed_status.signal_id).contains(&"superseded".to_string()));
}

/// An arm dispatched while the bound Execution is paused records the
/// continuation (`armed_execution_id`, `next_role = Review`) with no
/// request id — the resume mints the Invocation under the arm's own
/// correlation, so its `running` still resolves the minted request's
/// run identity through the arm rather than falling back to the
/// Execution id (#334, paused-arm launch correlation).
#[test]
fn a_paused_arm_launch_commits_the_running_obligations_on_resume() {
    let store = store();
    let cfg = config();
    let (work, execution) = submit(&store, "sig-paused-arm");
    grant_comment_write(&store);

    // Arm while paused: dispatch records the continuation without a
    // request id.
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Queued,
        ExecutionState::Paused,
    );
    bind_change(&store, &work);
    arm_review(&store, &cfg, &request("head-1"), NOW).unwrap();
    service_review_arms(&store, &cfg, NOW + DEBOUNCE as i64, &mut || NOW, None, None).unwrap();
    let arm = store
        .transact(|tx| {
            Ok(tx
                .arms_for_work(&work)?
                .into_iter()
                .next()
                .expect("the armed review"))
        })
        .unwrap();
    assert_eq!(arm.armed_request_id, None);
    assert_eq!(arm.armed_execution_id.as_ref(), Some(&execution));

    // Resume requeues the paused Execution; the recorded
    // `next_role = Review` mints the Invocation at admission.
    let version = work_version(&store, &work);
    let decision = handle_command(
        &store,
        &cfg,
        &command(
            "sig-paused-arm-resume",
            CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: work.clone(),
                expected_work_version: version,
                execution_id: execution.clone(),
            },
        ),
        NOW,
    )
    .unwrap();
    assert!(matches!(decision, CommandDecision::Accepted { .. }));
    // Admission minted the continuation request — `<eid>:inv:<n>` —
    // under the arm-recorded `next_role = Review`.
    let request_id = store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &cfg, &execution, NOW)?.is_some());
            let exec = tx.execution(&execution)?.unwrap();
            Ok(format!("{}:inv:{}", exec.id.0, exec.invocations_used))
        })
        .unwrap();
    insert_invocation(
        &store,
        &execution,
        "inv-paused",
        &request_id,
        InvocationRole::Review,
        InvocationState::Prepared,
    );
    emit_scoped(
        &store,
        &work,
        &execution,
        ObservationFact::ProcessState {
            invocation_id: InvocationId("inv-paused".into()),
            process_identity: "pid:9".into(),
            state: ProcessStateFact::Running,
            exit_code: None,
        },
    );

    // The launch signal correlates through the arm's bound Execution —
    // its run identity is the minted request id, not the Execution id.
    let rows = signals(&store, &work);
    let running = signal_for(&rows, "running");
    assert_eq!(running.head, rev("head-1"));
    assert_eq!(running.run_id, request_id);
    assert_identity_fields(running, &rev("head-1"), &request_id, &work);
    let status = signal_for(&rows, "status:running");
    assert_eq!(status.state, SignalStatus::Pending);
    assert_shadow_status_body(status, &rev("head-1"), None);
    assert_eq!(status.run_id, request_id);
}

#[test]
fn a_sealed_verdict_commits_the_settled_and_status_obligations() {
    let store = store();
    let (work, execution) = submit(&store, "sig-settle");
    grant_comment_write(&store);

    seal_review(&store, &work, "head-1", &[]);

    let rows = signals(&store, &work);
    assert_eq!(
        rows.len(),
        3,
        "settled + status:settled + head:settled: {rows:?}"
    );
    let settled = signal_for(&rows, "settled");
    assert_eq!(settled.head, rev("head-1"));
    assert_eq!(settled.state, SignalStatus::Pending);
    // No arm bound this review — the run identity falls back to the
    // verdict's Execution.
    assert_eq!(settled.run_id, execution.0);
    assert!(settled.body.contains("head-1"));
    assert!(
        settled
            .detail
            .as_deref()
            .is_some_and(|d| d.starts_with("round:"))
    );
    assert_identity_fields(settled, &rev("head-1"), &execution.0, &work);
    let status = settled_status_for(&rows, &rev("head-1"));
    assert_shadow_status_body(status, &rev("head-1"), Some(&rev("head-1")));
    assert!(
        status
            .body
            .contains("**✅ No open findings — merge-ready candidate**"),
        "{}",
        status.body
    );
    let status_intent = intent(&store, status.action_id.as_deref().unwrap());
    let HostAction::UpsertComment { marker, .. } = &status_intent.action else {
        panic!("the status vehicle is an UpsertComment: {status_intent:?}");
    };
    assert_eq!(marker, "shadow-status");
    let head_row = settled_head_for(&rows, &rev("head-1"));
    assert_eq!(head_row.marker, "shadow-review-head");
    assert_head_signal_body(head_row, "reviewed", Some(0), None);
}

#[test]
fn status_vehicle_uses_review_role_actor_and_lifecycle_keeps_publication() {
    let store = store();
    let (work, _) = submit(&store, "sig-review-actor");
    grant_comment_write(&store);
    seal_review(&store, &work, "head-1", &[]);

    let rows = signals(&store, &work);
    let settled = signal_for(&rows, "settled");
    let status = settled_status_for(&rows, &rev("head-1"));
    let settled_intent = intent(&store, settled.action_id.as_deref().unwrap());
    let status_intent = intent(&store, status.action_id.as_deref().unwrap());
    assert_eq!(settled_intent.role, ActorRole::Publication);
    assert_eq!(settled_intent.actor, publisher());
    assert_eq!(
        status_intent.role,
        ActorRole::Review,
        "the shadow-status upsert posts under the review role binding"
    );
    assert_eq!(status_intent.actor, reviewer());
    assert!(matches!(
        status_intent.action,
        HostAction::UpsertComment { .. }
    ));

    // The rendered status carries the hermes-aligned wording, a
    // reconciled line for the recorded verdict with no zero withheld
    // count, and the 12-char snapshot digest in its footer.
    let publication = store
        .transact(|tx| tx.publications_for_work(&work))
        .unwrap()
        .remove(0);
    assert!(
        status
            .body
            .contains("**✅ No open findings — merge-ready candidate**"),
        "{}",
        status.body
    );
    assert!(
        status.body.contains(
            "Reconciled: 0 posted · 0 still-open · 0 verified-fixed · 0 kept-open · 0 already-reported"
        ),
        "{}",
        status.body
    );
    assert!(
        !status.body.contains("inconclusive withheld"),
        "{}",
        status.body
    );
    assert!(
        status.body.contains(&format!(
            "snapshot `{}`",
            &publication.snapshot_sha256[..12]
        )),
        "{}",
        status.body
    );
    assert!(
        status.body.contains(
            "Next: nothing to chase — land the PR or keep working; any later finding appears as a fresh thread."
        ),
        "{}",
        status.body
    );
}

#[test]
fn a_status_vehicle_without_a_review_actor_is_not_minted_or_reissued() {
    let store = store();
    let mut cfg = config();
    cfg.host.actors.retain(|b| b.role != ActorRole::Review);
    let (work, _) = submit_with(&store, &cfg, "sig-no-review-actor");
    grant_comment_write(&store);
    seal_review(&store, &work, "head-1", &[]);

    let rows = signals(&store, &work);
    let status = settled_status_for(&rows, &rev("head-1")).clone();
    assert_eq!(status.state, SignalStatus::Pending);
    assert!(
        status.action_id.is_none(),
        "no review actor means no status vehicle, never a publication-actor fallback"
    );
    assert_eq!(
        decisions(&store, &status.signal_id),
        vec!["committed", "vehicle_unavailable"]
    );
    let intents = store.transact(|tx| tx.action_intents()).unwrap();
    assert!(
        !intents.iter().any(|i| matches!(
            &i.action,
            HostAction::UpsertComment { marker, .. } if marker == "shadow-status"
        )),
        "no shadow-status UpsertComment intent is recorded without a review actor"
    );
    assert!(
        intents.iter().any(|i| {
            i.role == ActorRole::Publication
                && matches!(
                    &i.action,
                    HostAction::UpsertComment { marker, .. }
                        if marker == "shadow-review-head"
                )
        }),
        "the legacy Publication fallback still delivers the head signal"
    );

    let report = service(&store, Some(&work));
    assert_eq!(report.reissued, 0, "{report:?}");
    let rows = signals(&store, &work);
    let status = settled_status_for(&rows, &rev("head-1"));
    assert_eq!(status.state, SignalStatus::Pending);
    assert!(status.action_id.is_none());
    assert_eq!(
        decisions(&store, &status.signal_id),
        vec!["committed", "vehicle_unavailable"]
    );
}

#[test]
fn a_legacy_status_obligation_without_a_review_actor_reissues_through_publication_upsert() {
    let store = store();
    let mut cfg = config();
    cfg.host.actors.retain(|b| b.role != ActorRole::Review);
    let (work, _) = submit_with(&store, &cfg, "sig-legacy-status-no-review");
    grant_comment_write(&store);
    seal_review(&store, &work, "head-1", &[]);

    let rows = signals(&store, &work);
    let status = settled_status_for(&rows, &rev("head-1")).clone();
    assert_eq!(status.state, SignalStatus::Pending);
    assert!(status.action_id.is_none());
    let legacy_action = format!("act-legacy-status-{}", status.signal_id);
    store
        .transact(|tx| {
            let created_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: legacy_action.clone(),
                    work_id: work.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: publisher(),
                    action: HostAction::UpsertComment {
                        change: status.change.clone(),
                        expected_head: status.head.clone(),
                        marker: status.marker.clone(),
                        body: status.body.clone(),
                    },
                    payload_digest: "legacy-status".into(),
                    status: HostActionStatus::Failed {
                        reason: "legacy status transport failure".into(),
                    },
                    authenticated_actor: Some(publisher()),
                    effects: vec![],
                    created_seq,
                },
            })?;
            let decision_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertSignalDecision {
                decision: SignalDecision {
                    signal_id: status.signal_id.clone(),
                    seq: decision_seq,
                    decision: "vehicle_minted".into(),
                    reason: Some(legacy_action.clone()),
                },
            })?;
            let mut row = status.clone();
            row.action_id = Some(legacy_action.clone());
            row.attempts = 1;
            tx.apply(&Effect::UpsertReviewSignal {
                signal: row,
                expected_seq: status.recorded_seq,
            })
        })
        .unwrap();

    let report = service(&store, Some(&work));
    assert_eq!(report.reissued, 1, "{report:?}");

    let rows = signals(&store, &work);
    let reissued = settled_status_for(&rows, &rev("head-1"));
    let vehicle = reissued
        .action_id
        .clone()
        .expect("legacy status obligation reissued");
    assert_ne!(vehicle, legacy_action);
    assert_eq!(reissued.attempts, 2);
    assert_eq!(reissued.body, status.body, "stored status body unchanged");
    let intent = intent(&store, &vehicle);
    assert_eq!(intent.role, ActorRole::Publication);
    assert_eq!(intent.actor, publisher());
    assert!(matches!(
        &intent.action,
        HostAction::UpsertComment { marker, .. } if marker == "shadow-status"
    ));

    // A fresh post-#926 status obligation on the same legacy Work never
    // reuses the old publication-role intent: it has no linked legacy
    // action or pre-#926 decision, so it stays vehicle-less.
    seal_review(&store, &work, "head-2", &[]);
    let head2_status = settled_status_for(&signals(&store, &work), &rev("head-2")).clone();
    assert_eq!(head2_status.state, SignalStatus::Pending);
    assert!(
        head2_status.action_id.is_none(),
        "a new obligation on a legacy Work must not fall back to the old publication actor"
    );
    let report = service(&store, Some(&work));
    assert_eq!(report.reissued, 0, "{report:?}");
    let rows = signals(&store, &work);
    let head2_status = settled_status_for(&rows, &rev("head-2"));
    assert!(head2_status.action_id.is_none());
}

#[test]
fn an_accepted_cancel_commits_the_resolution_obligation() {
    let store = store();
    let (work, execution) = submit(&store, "sig-res");
    grant_comment_write(&store);
    bind_open(&store, &work, "head-1");
    let version = store
        .transact(|tx| Ok(tx.work(&work)?.unwrap().version))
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
            idempotency_key: "cancel-1".into(),
            body: CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: version,
                execution_id: Some(execution.clone()),
            },
        },
        NOW,
    )
    .unwrap();
    let CommandDecision::Accepted { command_id, .. } = decision else {
        panic!("cancel must be accepted: {decision:?}")
    };

    let rows = signals(&store, &work);
    let [row] = &rows[..] else {
        panic!("one resolution obligation: {rows:?}")
    };
    assert_eq!(row.artifact, format!("resolution:cancel:{}", command_id.0));
    assert_eq!(row.head, rev("head-1"));
    assert_eq!(row.run_id, work.0);
    assert!(row.body.contains("decision: cancelled"));
    assert!(
        row.body
            .contains(&format!("evidence: execution {}", execution.0))
    );
    assert!(row.body.contains(&format!("command: {}", command_id.0)));
    assert!(row.marker.starts_with("wl-review-resolution-"));
    // The cancel already retired the Work's live Execution — the
    // obligation is durable and queryable but no vehicle can mint
    // under a cancelled lane.
    assert!(row.action_id.is_none());
    assert_eq!(
        decisions(&store, &row.signal_id),
        vec!["committed", "vehicle_unavailable"]
    );
}

/// Shadow review of #806: a Work-scoped accepted `AcknowledgeMany`
/// resolves the same Work surface as the single-item Acknowledge, so
/// it owes the same head-bound `resolution:<kind>:<command_id>`
/// obligation naming the acknowledged Attention class.
#[test]
fn a_work_scoped_bulk_acknowledge_commits_the_resolution_obligation() {
    let store = store();
    let (work, execution) = submit(&store, "sig-bulk-ack");
    grant_comment_write(&store);
    bind_open(&store, &work, "head-1");
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertRecoveryDecision {
                decision: RecoveryDecision {
                    id: "rd-bulk-ack".into(),
                    work_id: work.clone(),
                    execution_id: Some(execution.clone()),
                    classification: "review_arm_dropped:arm_bound".into(),
                    signature: None,
                    prerequisites: vec![],
                    detail: "review arm a-1 dropped: arm_bound".into(),
                    usage_after: serde_json::to_value(WorkUsage::new(&work)).unwrap_or_default(),
                    seq,
                },
            })
        })
        .unwrap();
    let version = work_version(&store, &work);
    let decision = handle_command(
        &store,
        &config(),
        &command(
            "bulk-ack-1",
            CommandBody::AcknowledgeMany {
                work_id: Some(work.clone()),
                expected_work_version: Some(version),
                reason: Some("review_arm_dropped".into()),
            },
        ),
        NOW,
    )
    .unwrap();
    let CommandDecision::Accepted {
        command_id,
        effect:
            CommandEffect::BulkAttentionAcknowledged {
                acknowledged: 1,
                remaining: 0,
            },
        ..
    } = decision
    else {
        panic!("the Work-scoped bulk acknowledge must be accepted: {decision:?}")
    };

    let rows = signals(&store, &work);
    let row = signal_for(
        &rows,
        &format!("resolution:acknowledge_many:{}", command_id.0),
    );
    assert_eq!(row.head, rev("head-1"));
    assert_eq!(row.run_id, work.0);
    assert!(row.body.contains("decision: attention acknowledged"));
    assert!(
        row.body.contains(&format!(
            "evidence: attention class review_arm_dropped under work {}",
            work.0
        )),
        "{}",
        row.body
    );
    assert!(row.body.contains(&format!("command: {}", command_id.0)));
    assert!(row.marker.starts_with("wl-review-resolution-"));

    // A rejected bulk acknowledgement (the class is already drained)
    // mints nothing — rejection records no obligation.
    let before = signals(&store, &work).len();
    let rejected = handle_command(
        &store,
        &config(),
        &command(
            "bulk-ack-2",
            CommandBody::AcknowledgeMany {
                work_id: Some(work.clone()),
                expected_work_version: Some(version),
                reason: Some("review_arm_dropped".into()),
            },
        ),
        NOW,
    )
    .unwrap();
    assert!(
        matches!(
            rejected,
            CommandDecision::Rejected {
                reason: RejectionCode::Ineligible,
                ..
            }
        ),
        "the drained class is ineligible: {rejected:?}"
    );
    assert_eq!(
        signals(&store, &work).len(),
        before,
        "a rejected bulk acknowledge mints no signal"
    );

    // A work-less accepted bulk acknowledgement sweeps an unbound
    // `att:arm:` drop under its own scope: there is no Work to bind a
    // resolution obligation to, so no signal row is minted.
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertReviewArm {
                arm: ReviewArm {
                    arm_id: "arm-unbound-bulk".into(),
                    change: change(),
                    event_head: rev("head-1"),
                    resolved_head: None,
                    source: ArmSource::Reconciler,
                    author: None,
                    delivery: None,
                    emitted_at_unix_seconds: Some(NOW),
                    source_branch: None,
                    target_branch: None,
                    base: None,
                    target_revision: None,
                    state: ArmState::Dropped,
                    hold_reason: None,
                    bound_work_id: None,
                    bound_execution_id: None,
                    deferred_since_unix_seconds: None,
                    revisit_count: 0,
                    next_revisit_unix_seconds: None,
                    last_head_update_unix_seconds: NOW,
                    recorded_seq: 0,
                    armed_seq: None,
                    armed_execution_id: None,
                    armed_request_id: None,
                    closed_reason: Some("producer_unknown".into()),
                },
                expected_seq: 0,
            })
        })
        .unwrap();
    let change_signals = |store: &SqliteStore| {
        store
            .transact(|tx| {
                tx.signals_for_change(&change().repository, change().change_request.as_str())
            })
            .unwrap()
            .len()
    };
    let before = change_signals(&store);
    let accepted = handle_command(
        &store,
        &config(),
        &command(
            "bulk-ack-unbound-1",
            CommandBody::AcknowledgeMany {
                work_id: None,
                expected_work_version: None,
                reason: Some("review_arm_dropped".into()),
            },
        ),
        NOW,
    )
    .unwrap();
    assert!(
        matches!(
            accepted,
            CommandDecision::Accepted {
                effect: CommandEffect::BulkAttentionAcknowledged {
                    acknowledged: 1,
                    remaining: 0,
                },
                work_id: None,
                ..
            }
        ),
        "the unbound sweep is accepted: {accepted:?}"
    );
    assert_eq!(
        change_signals(&store),
        before,
        "the work-less scope mints no resolution signal"
    );
}

// --- obligation lifecycle ------------------------------------------------

#[test]
fn a_recommitted_transition_mints_nothing() {
    let store = store();
    let (work, _) = submit(&store, "sig-dedup");
    grant_comment_write(&store);

    seal_review(&store, &work, "head-1", &[]);
    seal_review(&store, &work, "head-1", &[]);

    let rows = signals(&store, &work);
    assert_eq!(rows.len(), 3, "(change, head, artifact) dedups");
    for row in &rows {
        assert_eq!(row.attempts, 1, "the recommit mints no new vehicle");
    }
}

#[test]
fn an_applied_receipt_marks_the_obligation_delivered() {
    let store = store();
    let (work, _) = submit(&store, "sig-deliver");
    grant_comment_write(&store);
    seal_review(&store, &work, "head-1", &[]);
    let rows = signals(&store, &work);
    let settled = signal_for(&rows, "settled").clone();

    deliver(
        &store,
        &work,
        settled.action_id.as_deref().unwrap(),
        &change(),
        &settled.marker,
        &settled.body,
    );

    let rows = signals(&store, &work);
    let settled = signal_for(&rows, "settled");
    assert_eq!(settled.state, SignalStatus::Delivered);
    assert!(settled.delivered_seq.is_some());
    assert!(
        store
            .transact(|tx| Ok(!tx
                .pending_signals()?
                .iter()
                .any(|s| s.artifact == "settled")))
            .unwrap()
    );
    assert_eq!(
        decisions(&store, &settled.signal_id),
        vec!["committed", "vehicle_minted", "delivered"]
    );
}

#[test]
fn a_dead_vehicle_is_reissued_by_the_bounded_service_pass() {
    let store = store();
    let (work, _) = submit(&store, "sig-reissue");
    grant_comment_write(&store);
    seal_review(&store, &work, "head-1", &[]);
    let rows = signals(&store, &work);
    let settled = signal_for(&rows, "settled").clone();
    let vehicle = settled.action_id.clone().unwrap();

    fail_delivery(&store, &work, &vehicle, "rate limited");

    // The settled row's dead vehicle frees it for re-issue; the
    // status row's still-outstanding vehicle is the receipt's
    // business, not the pass's.
    let report = service(&store, None);
    assert_eq!(report.reissued, 1, "the freed row re-mints");
    let rows = signals(&store, &work);
    let settled = signal_for(&rows, "settled");
    assert_eq!(settled.state, SignalStatus::Pending);
    let new_vehicle = settled.action_id.clone().expect("re-issued vehicle");
    assert_ne!(new_vehicle, vehicle);
    assert_eq!(settled.attempts, 2);
    assert_eq!(
        decisions(&store, &settled.signal_id),
        vec!["committed", "vehicle_minted", "delivery_failed", "reissued"]
    );
}

#[test]
fn a_newer_head_artifact_supersedes_the_stale_pending_obligations() {
    let store = store();
    let (work, _) = submit(&store, "sig-moved");
    grant_comment_write(&store);
    observe_head(&store, &work, "head-1");
    seal_review(&store, &work, "head-1", &[]);
    let rows = signals(&store, &work);
    let settled = signal_for(&rows, "settled").clone();
    let vehicle = settled.action_id.clone().unwrap();

    // The evidence shows the change moved head-1 → head-2; a newer
    // head's artifacts commit: the pending `head-1` obligations retire
    // `head_moved` — their head-guarded vehicles could never land —
    // and the vehicles retire with them.
    observe_head(&store, &work, "head-2");
    seal_review(&store, &work, "head-2", &[]);

    let rows = signals(&store, &work);
    assert_eq!(rows.len(), 7, "{rows:?}");
    for row in rows.iter().filter(|r| r.head == rev("head-1")) {
        assert_eq!(row.state, SignalStatus::Superseded, "{row:?}");
    }
    for row in rows
        .iter()
        .filter(|r| r.head == rev("head-2") && r.artifact.starts_with("status:"))
    {
        if row.artifact == "status:head" {
            // The head-move refresh is superseded by the head-2 verdict
            // status that commits after it.
            assert_eq!(row.state, SignalStatus::Superseded, "{row:?}");
        } else {
            assert_eq!(row.state, SignalStatus::Pending, "{row:?}");
        }
    }
    for row in rows.iter().filter(|r| {
        r.head == rev("head-2")
            && (r.artifact == "settled" || r.artifact.starts_with("head:settled:"))
    }) {
        assert_eq!(row.state, SignalStatus::Pending, "{row:?}");
    }
    let stale_intent = intent(&store, &vehicle);
    assert!(
        matches!(stale_intent.status, HostActionStatus::Retired { .. }),
        "{:?}",
        stale_intent.status
    );
}

#[test]
fn a_non_review_invocation_running_mints_no_signal() {
    let store = store();
    let (work, execution) = submit(&store, "sig-nonrev");
    grant_comment_write(&store);
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Queued,
        ExecutionState::Ready,
    );
    insert_invocation(
        &store,
        &execution,
        "inv-coding",
        &format!("{}:inv:0", execution.0),
        InvocationRole::Coding,
        InvocationState::Prepared,
    );

    emit_scoped(
        &store,
        &work,
        &execution,
        ObservationFact::ProcessState {
            invocation_id: InvocationId("inv-coding".into()),
            process_identity: "pid:9".into(),
            state: ProcessStateFact::Running,
            exit_code: None,
        },
    );

    assert!(
        signals(&store, &work).is_empty(),
        "a Coding Invocation's launch is not a review signal"
    );
}

#[test]
fn a_re_reported_running_dedupes_on_the_same_obligation() {
    let store = store();
    let (work, execution) = submit(&store, "sig-rerun");
    grant_comment_write(&store);
    let arm = arm(&store, &work, "head-1");
    let request_id = arm.armed_request_id.clone().unwrap();
    insert_invocation(
        &store,
        &execution,
        "inv-1",
        &request_id,
        InvocationRole::Review,
        InvocationState::Prepared,
    );

    let running_fact = || ObservationFact::ProcessState {
        invocation_id: InvocationId("inv-1".into()),
        process_identity: "pid:7".into(),
        state: ProcessStateFact::Running,
        exit_code: None,
    };
    emit_scoped(&store, &work, &execution, running_fact());
    // The uncertain-recovery re-report lands on an already-running
    // Execution — even replayed through the emit path the committed
    // row's own idempotency mints nothing.
    emit_scoped(&store, &work, &execution, running_fact());

    let rows = signals(&store, &work);
    assert_eq!(
        rows.len(),
        6,
        "armed + status:armed + head:armed + running + status:running + head:running: {rows:?}"
    );
    let running = signal_for(&rows, "running");
    assert_eq!(running.attempts, 1, "the re-report mints no new vehicle");
}

#[test]
fn accepted_judgments_commit_their_resolution_obligations() {
    let store = store();
    let (work, execution) = submit(&store, "sig-judge");
    grant_comment_write(&store);
    bind_open(&store, &work, "head-1");
    seal_review(&store, &work, "head-1", &["f1"]);

    let decisions = occurrence_ids(&store, &work)
        .into_iter()
        .map(|occurrence_id| FindingDecision {
            occurrence_id,
            choice: FindingChoice::Dismiss,
            rationale: Some("accepted".into()),
        })
        .collect();
    let judge = handle_command(
        &store,
        &config(),
        &command(
            "judge-1",
            CommandBody::JudgeFindings {
                work_id: work.clone(),
                expected_work_version: work_version(&store, &work),
                expected_head: rev("head-1"),
                decisions,
            },
        ),
        NOW,
    )
    .unwrap();
    let CommandDecision::Accepted {
        command_id: judge_id,
        ..
    } = judge
    else {
        panic!("judge must be accepted: {judge:?}")
    };

    let rows = signals(&store, &work);
    let judge_row = signal_for(&rows, &format!("resolution:judge_findings:{}", judge_id.0));
    assert_eq!(judge_row.head, rev("head-1"));
    assert!(
        judge_row.body.contains("decision: 1 occurrence decisions"),
        "{}",
        judge_row.body
    );
    assert!(
        judge_row.body.contains("evidence: round "),
        "{}",
        judge_row.body
    );
    assert!(
        judge_row.body.contains(&format!("command: {}", judge_id.0)),
        "{}",
        judge_row.body
    );
    // Judgment resolutions name no Execution — the run identity is
    // the Work id (docs/review-signals.md §2).
    assert_eq!(judge_row.run_id, work.0);
    assert_identity_fields(judge_row, &rev("head-1"), &work.0, &work);

    // `release_judgment` binds only a paused or waiting Execution.
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Queued,
        ExecutionState::Waiting,
    );
    let release = handle_command(
        &store,
        &config(),
        &command(
            "release-1",
            CommandBody::ReleaseJudgment {
                work_id: work.clone(),
                expected_work_version: work_version(&store, &work),
                expected_head: rev("head-1"),
            },
        ),
        NOW,
    )
    .unwrap();
    let CommandDecision::Accepted {
        command_id: release_id,
        ..
    } = release
    else {
        panic!("release must be accepted: {release:?}")
    };

    let rows = signals(&store, &work);
    let release_row = signal_for(
        &rows,
        &format!("resolution:release_judgment:{}", release_id.0),
    );
    assert_eq!(release_row.head, rev("head-1"));
    assert_eq!(release_row.run_id, work.0);
    assert!(
        release_row.body.contains("decision: gate released"),
        "{}",
        release_row.body
    );
    assert!(
        release_row.body.contains("evidence: round "),
        "{}",
        release_row.body
    );
}

// --- obligation lifecycle ------------------------------------------------

#[test]
fn the_attempt_bound_records_exhausted_not_a_silent_drop() {
    let store = store();
    let mut cfg = config();
    // One attempt covers the commit-time mint, so a dead vehicle hits
    // the bound on the first service pass.
    cfg.policy.max_review_publication_attempts = 1;
    let (work, _) = submit_with(&store, &cfg, "sig-exhaust");
    grant_comment_write(&store);
    seal_review(&store, &work, "head-1", &[]);
    let rows = signals(&store, &work);
    let settled = signal_for(&rows, "settled").clone();
    let vehicle = settled.action_id.clone().unwrap();

    fail_delivery(&store, &work, &vehicle, "rate limited");

    let report = service(&store, None);
    assert_eq!(report.exhausted, 1, "{report:?}");
    let rows = signals(&store, &work);
    let settled = signal_for(&rows, "settled");
    // The row stays pending and queryable — the decision log carries
    // the spent bound, never a silent drop.
    assert_eq!(settled.state, SignalStatus::Pending);
    assert!(decisions(&store, &settled.signal_id).contains(&"exhausted".to_string()));
}

#[test]
fn the_service_pass_supersedes_a_pending_row_past_a_moved_head() {
    let store = store();
    let (work, execution) = submit(&store, "sig-svc-moved");
    grant_comment_write(&store);
    bind_open(&store, &work, "head-1");
    let version = work_version(&store, &work);
    let decision = handle_command(
        &store,
        &config(),
        &command(
            "cancel-1",
            CommandBody::Cancel {
                work_id: work.clone(),
                expected_work_version: version,
                execution_id: Some(execution.clone()),
            },
        ),
        NOW,
    )
    .unwrap();
    let CommandDecision::Accepted { command_id, .. } = decision else {
        panic!("cancel must be accepted: {decision:?}")
    };
    // The cancel retired the live Execution — the resolution row is
    // durable but carries no vehicle.
    let rows = signals(&store, &work);
    let row = signal_for(&rows, &format!("resolution:cancel:{}", command_id.0)).clone();
    assert!(row.action_id.is_none());

    // The head moves past the artifact's head — a vehicle minted now
    // could never land, so the pass closes the row superseded.
    emit(
        &store,
        &work,
        ObservationFact::ChangeHead {
            change: change(),
            head: rev("head-2"),
        },
    );

    let report = service(&store, None);
    assert_eq!(report.superseded, 1, "{report:?}");
    let rows = signals(&store, &work);
    let row = signal_for(&rows, &row.artifact);
    assert_eq!(row.state, SignalStatus::Superseded);
    assert!(decisions(&store, &row.signal_id).contains(&"superseded".to_string()));
}

#[test]
fn a_retryable_pending_signal_holds_the_terminal_settle() {
    let store = store();
    let mut cfg = config();
    cfg.budget.max_invocations = 1;
    let (work, execution) = submit_with(&store, &cfg, "sig-settle");
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &cfg, &execution, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    grant_comment_write(&store);
    seal_review(&store, &work, "head-1", &[]);

    // The seal commits the publication plus the `settled` and
    // `status:settled` signal obligations. Deliver the publication
    // and status vehicles so the freed `settled` row is the only
    // outstanding write — the terminal settle must defer on it
    // exactly as if the vehicle were still in flight
    // (`settle_blocking_signals`).
    let publication = store
        .transact(|tx| tx.publications_for_work(&work))
        .unwrap()
        .remove(0);
    deliver_review(
        &store,
        &work,
        publication.action_id.as_deref().unwrap(),
        &publication.change,
        &publication.head,
        &publication.body,
    );
    let status_row = settled_status_for(&signals(&store, &work), &rev("head-1")).clone();
    deliver(
        &store,
        &work,
        status_row.action_id.as_deref().unwrap(),
        &status_row.change,
        &status_row.marker,
        &status_row.body,
    );
    let head_row = settled_head_for(&signals(&store, &work), &rev("head-1")).clone();
    deliver_head(
        &store,
        &work,
        head_row.action_id.as_deref().unwrap(),
        &head_row.change,
        &head_row.marker,
        &head_row.body,
    );
    let settled = signal_for(&signals(&store, &work), "settled").clone();
    fail_delivery(&store, &work, settled.action_id.as_deref().unwrap(), "boom");

    let from = store
        .transact(|tx| Ok(tx.execution(&execution)?.unwrap().state))
        .unwrap();
    set_execution_state(&store, &execution, from, ExecutionState::Paused);
    store
        .transact(|tx| {
            tx.apply(&Effect::ReleaseSlot {
                execution_id: execution.clone(),
            })
        })
        .unwrap();
    let version = work_version(&store, &work);
    let decision = handle_command(
        &store,
        &cfg,
        &command(
            "sig-settle-resume-1",
            CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: work.clone(),
                expected_work_version: version,
                execution_id: execution.clone(),
            },
        ),
        NOW,
    )
    .unwrap();
    assert!(
        matches!(
            decision,
            CommandDecision::Rejected {
                reason: RejectionCode::Ineligible,
                ..
            }
        ),
        "the retryable signal obligation defers the terminal settle: {decision:?}"
    );
    assert!(
        store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .any(|d| d.execution_id == execution && d.reason == "outbox_reconciliation")
    );

    // The service pass re-mints under the still-live Execution; once
    // the artifact is delivered the obligation no longer defers.
    let report = service(&store, None);
    assert_eq!(report.reissued, 1, "{report:?}");
    let settled = signal_for(&signals(&store, &work), "settled").clone();
    deliver(
        &store,
        &work,
        settled.action_id.as_deref().expect("re-issued vehicle"),
        &settled.change,
        &settled.marker,
        &settled.body,
    );
    let version = work_version(&store, &work);
    let decision = handle_command(
        &store,
        &cfg,
        &command(
            "sig-settle-resume-2",
            CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: work.clone(),
                expected_work_version: version,
                execution_id: execution.clone(),
            },
        ),
        NOW,
    )
    .unwrap();
    assert!(
        matches!(decision, CommandDecision::Accepted { .. }),
        "a delivered signal obligation releases the settle: {decision:?}"
    );
    let execution_state = store
        .transact(|tx| Ok(tx.execution(&execution)?.unwrap().state))
        .unwrap();
    assert_eq!(execution_state, ExecutionState::Failed);
}

#[test]
fn unbound_role_pending_signal_does_not_hold_the_terminal_settle() {
    let store = store();
    let mut cfg = config();
    cfg.budget.max_invocations = 1;
    // Review actor bound, Publication actor absent: the head and status
    // signals have a deliverable Review role, the publication-role
    // lifecycle artifacts do not.
    cfg.host.actors = vec![RoleBinding {
        role: ActorRole::Review,
        actor: reviewer(),
        credential_ref: CredentialRef::trusted("cred-review"),
    }];
    let (work, execution) = submit_with(&store, &cfg, "sig-unbound-role");
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &cfg, &execution, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    grant_comment_write(&store);
    seal_review(&store, &work, "head-1", &[]);

    // Deliver the publication review and the review-authored head signal;
    // the publication-role lifecycle/status rows stay pending and
    // vehicle-less because no Publication actor is bound.
    let publication = store
        .transact(|tx| tx.publications_for_work(&work))
        .unwrap()
        .remove(0);
    deliver_review(
        &store,
        &work,
        publication.action_id.as_deref().unwrap(),
        &publication.change,
        &publication.head,
        &publication.body,
    );
    let head = settled_head_for(&signals(&store, &work), &rev("head-1")).clone();
    deliver_head(
        &store,
        &work,
        head.action_id.as_deref().expect("head vehicle"),
        &head.change,
        &head.marker,
        &head.body,
    );
    let status = settled_status_for(&signals(&store, &work), &rev("head-1")).clone();
    deliver(
        &store,
        &work,
        status
            .action_id
            .as_deref()
            .expect("review actor binds the status vehicle after #926"),
        &status.change,
        &status.marker,
        &status.body,
    );
    let rows = signals(&store, &work);
    assert_eq!(signal_for(&rows, "settled").state, SignalStatus::Pending);
    assert!(signal_for(&rows, "settled").action_id.is_none());
    assert_eq!(
        settled_status_for(&rows, &rev("head-1")).state,
        SignalStatus::Delivered
    );

    let from = store
        .transact(|tx| Ok(tx.execution(&execution)?.unwrap().state))
        .unwrap();
    set_execution_state(&store, &execution, from, ExecutionState::Paused);
    store
        .transact(|tx| {
            tx.apply(&Effect::ReleaseSlot {
                execution_id: execution.clone(),
            })
        })
        .unwrap();
    let decision = handle_command(
        &store,
        &cfg,
        &command(
            "sig-unbound-role-resume",
            CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: work.clone(),
                expected_work_version: work_version(&store, &work),
                execution_id: execution.clone(),
            },
        ),
        NOW,
    )
    .unwrap();
    assert!(
        matches!(decision, CommandDecision::Accepted { .. }),
        "unbound-role pending rows never block the terminal settle: {decision:?}"
    );
    assert!(
        !store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .any(|d| d.execution_id == execution && d.reason == "outbox_reconciliation"),
        "no outbox reconciliation deferral for undeliverable rows"
    );
    let execution_state = store
        .transact(|tx| Ok(tx.execution(&execution)?.unwrap().state))
        .unwrap();
    assert_eq!(execution_state, ExecutionState::Failed);
}

#[test]
fn status_pending_signal_holds_terminal_settle_only_when_its_role_actor_is_bound() {
    // Seal a clean review under a config with or without the review
    // binding, deliver the publication and lifecycle comments, leave
    // only the (mintable or vehicle-less) status row pending, then
    // attempt the terminal settle via Resume.
    fn settle_decision(remove_review_actor: bool) -> CommandDecision {
        let store = store();
        let mut cfg = config();
        cfg.budget.max_invocations = 1;
        if remove_review_actor {
            cfg.host.actors.retain(|b| b.role != ActorRole::Review);
        }
        let (work, execution) = submit_with(
            &store,
            &cfg,
            if remove_review_actor {
                "sig-settle-status-no-review"
            } else {
                "sig-settle-status-review"
            },
        );
        store
            .transact(|tx| {
                assert!(workloop_core::work::admit_queued(tx, &cfg, &execution, NOW)?.is_some());
                Ok(())
            })
            .unwrap();
        grant_comment_write(&store);
        seal_review(&store, &work, "head-1", &[]);

        for publication in store
            .transact(|tx| tx.publications_for_work(&work))
            .unwrap()
        {
            if let Some(action_id) = publication.action_id.as_deref() {
                deliver_review(
                    &store,
                    &work,
                    action_id,
                    &publication.change,
                    &publication.head,
                    &publication.body,
                );
            }
        }
        let settled = signal_for(&signals(&store, &work), "settled").clone();
        deliver(
            &store,
            &work,
            settled.action_id.as_deref().expect("settled vehicle"),
            &settled.change,
            &settled.marker,
            &settled.body,
        );
        let rows = signals(&store, &work);
        let status = settled_status_for(&rows, &rev("head-1"));
        assert_eq!(status.state, SignalStatus::Pending);
        if remove_review_actor {
            assert!(
                status.action_id.is_none(),
                "no review actor leaves the status row vehicle-less"
            );
        } else {
            assert!(
                status.action_id.is_some(),
                "review actor binds the status vehicle"
            );
        }

        let from = store
            .transact(|tx| Ok(tx.execution(&execution)?.unwrap().state))
            .unwrap();
        set_execution_state(&store, &execution, from, ExecutionState::Paused);
        store
            .transact(|tx| {
                tx.apply(&Effect::ReleaseSlot {
                    execution_id: execution.clone(),
                })
            })
            .unwrap();
        let version = work_version(&store, &work);
        handle_command(
            &store,
            &cfg,
            &command(
                if remove_review_actor {
                    "sig-settle-status-resume-no-review"
                } else {
                    "sig-settle-status-resume-review"
                },
                CommandBody::Resume {
                    override_invariant: None,
                    rationale: None,
                    note: None,
                    work_id: work.clone(),
                    expected_work_version: version,
                    execution_id: execution.clone(),
                },
            ),
            NOW,
        )
        .unwrap()
    }

    let bound = settle_decision(false);
    assert!(
        matches!(
            bound,
            CommandDecision::Rejected {
                reason: RejectionCode::Ineligible,
                ..
            }
        ),
        "a deliverable pending status vehicle holds the terminal settle: {bound:?}"
    );
    let unbound = settle_decision(true);
    assert!(
        matches!(unbound, CommandDecision::Accepted { .. }),
        "a vehicle-less status row without a review actor must not hold the terminal settle: {unbound:?}"
    );
}

#[test]
fn an_artifact_ahead_of_the_recorded_head_commits_live_and_waits_for_evidence() {
    let store = store();
    let (work, _) = submit(&store, "sig-ahead");
    grant_comment_write(&store);

    // A signal for a head newer than anything yet recorded — the
    // newest recorded head is still head-1 when head-2's artifacts
    // commit — is the freshest head claim, not a stale one: mere
    // inequality must not mark it stale, and its vehicle's
    // `expected_head` guard arbitrates at post time (#312's evidenced
    // staleness, mirrored for signals).
    observe_head(&store, &work, "head-1");
    seal_review(&store, &work, "head-1", &[]);

    seal_review(&store, &work, "head-2", &[]);

    let rows = signals(&store, &work);
    assert_eq!(rows.len(), 6);
    for row in &rows {
        assert_eq!(row.state, SignalStatus::Pending, "{row:?}");
        assert!(
            row.action_id.is_some(),
            "an artifact ahead of the evidence keeps its vehicle"
        );
    }

    // The vehicles' head guard refusing is what an actual move looks
    // like; once the pull read lands the head-2 `ChangeHead` the
    // evidence proves head-1 moved-past and the pass closes the rows.
    for row in rows.iter().filter(|r| r.head == rev("head-1")) {
        fail_signal_delivery(&store, &work, row, "head moved");
    }
    observe_head(&store, &work, "head-2");
    // A status artifact already tracks head-2 (the ahead settled
    // verdict), so the head observation mints no duplicate status:head
    // refresh and the settled head-2 row stays pending (not superseded).
    let before_service = signals(&store, &work);
    assert!(
        !before_service
            .iter()
            .any(|row| row.artifact == "status:head" && row.head == rev("head-2")),
        "a tracked head must not mint a duplicate status:head refresh: {before_service:?}"
    );
    for row in before_service
        .iter()
        .filter(|r| r.head == rev("head-2") && r.artifact.starts_with("status:"))
    {
        assert_eq!(row.state, SignalStatus::Pending, "{row:?}");
    }
    // The service pass still retires the pending head-1 rows
    // (settled + status + head).
    let report = service(&store, Some(&work));
    assert_eq!(report.superseded, 3, "{report:?}");

    let rows = signals(&store, &work);
    for row in rows.iter().filter(|r| r.head == rev("head-1")) {
        assert_eq!(row.state, SignalStatus::Superseded, "{row:?}");
    }
    for row in rows.iter().filter(|r| r.head == rev("head-2")) {
        assert_eq!(row.state, SignalStatus::Pending, "{row:?}");
    }
}

#[test]
fn accepted_budget_extensions_commit_resolution_obligations_naming_the_work() {
    let store = store();
    let (work, _) = submit(&store, "sig-extend");
    grant_comment_write(&store);
    bind_open(&store, &work, "head-1");

    let version = work_version(&store, &work);
    let decision = handle_command(
        &store,
        &config(),
        &command(
            "extend-1",
            CommandBody::ExtendBudget {
                work_id: work.clone(),
                expected_work_version: version,
                additional_seconds: 600,
                rationale: "keep going".into(),
            },
        ),
        NOW,
    )
    .unwrap();
    let CommandDecision::Accepted { command_id, .. } = decision else {
        panic!("extend-budget must be accepted: {decision:?}")
    };
    let rows = signals(&store, &work);
    let row = signal_for(&rows, &format!("resolution:extend_budget:{}", command_id.0));
    // The extension names no Execution — the run identity falls back
    // to the Work and the evidence names the updated Work policy,
    // never a formatted budget string in either slot.
    assert!(
        row.body.contains(&format!("run: {}", work.0)),
        "{}",
        row.body
    );
    assert!(
        row.body.contains(&format!("evidence: work {}", work.0)),
        "{}",
        row.body
    );
    assert!(
        row.body.contains("decision: +600 automatic seconds"),
        "{}",
        row.body
    );

    let version = work_version(&store, &work);
    let decision = handle_command(
        &store,
        &config(),
        &command(
            "extend-2",
            CommandBody::ExtendFixBudget {
                work_id: work.clone(),
                expected_work_version: version,
                additional_invocations: 2,
                rationale: "more fixes".into(),
            },
        ),
        NOW,
    )
    .unwrap();
    let CommandDecision::Accepted { command_id, .. } = decision else {
        panic!("extend-fix-budget must be accepted: {decision:?}")
    };
    let rows = signals(&store, &work);
    let row = signal_for(
        &rows,
        &format!("resolution:extend_fix_budget:{}", command_id.0),
    );
    assert!(
        row.body.contains(&format!("run: {}", work.0)),
        "{}",
        row.body
    );
    assert!(
        row.body.contains("decision: +2 fix invocations"),
        "{}",
        row.body
    );
}

// --- shadow status comment (#902) ---------------------------------------

#[test]
fn shadow_status_upsert_uses_the_shadow_status_marker_and_one_comment() {
    let store = store();
    let (work, execution) = submit(&store, "sig-shadow-status-key");
    grant_comment_write(&store);
    let arm = arm(&store, &work, "head-1");
    let request_id = arm.armed_request_id.clone().unwrap();

    let armed_status = signal_for(&signals(&store, &work), "status:armed").clone();
    assert_eq!(armed_status.marker, "shadow-status");
    let HostAction::UpsertComment {
        marker: armed_marker,
        expected_head: armed_head,
        ..
    } = &intent(&store, armed_status.action_id.as_deref().unwrap()).action
    else {
        panic!("status vehicle must be UpsertComment");
    };
    assert_eq!(armed_marker, "shadow-status");
    assert_eq!(*armed_head, rev("head-1"));

    insert_invocation(
        &store,
        &execution,
        "inv-shadow-status",
        &request_id,
        InvocationRole::Review,
        InvocationState::Prepared,
    );
    emit_scoped(
        &store,
        &work,
        &execution,
        ObservationFact::ProcessState {
            invocation_id: InvocationId("inv-shadow-status".into()),
            process_identity: "pid:7".into(),
            state: ProcessStateFact::Running,
            exit_code: None,
        },
    );

    let rows = signals(&store, &work);
    let armed_status = signal_for(&rows, "status:armed");
    assert_eq!(armed_status.state, SignalStatus::Superseded);
    let running_status = signal_for(&rows, "status:running");
    assert_eq!(running_status.marker, "shadow-status");
    let HostAction::UpsertComment { marker, .. } =
        &intent(&store, running_status.action_id.as_deref().unwrap()).action
    else {
        panic!("status vehicle must be UpsertComment");
    };
    assert_eq!(
        marker, armed_marker,
        "every status state upserts through the same one marker/comment key"
    );
    assert_eq!(
        rows.iter()
            .filter(|row| row.artifact.starts_with("status:") && row.state == SignalStatus::Pending)
            .count(),
        1,
        "only one status artifact may remain pending for the change: {rows:?}"
    );
}

#[test]
fn lifecycle_and_resolution_signal_comments_stay_unchanged() {
    let store = store();
    let (work, _) = submit(&store, "sig-shadow-lifecycle");
    grant_comment_write(&store);
    let arm = arm(&store, &work, "head-1");

    let rows = signals(&store, &work);
    let armed = signal_for(&rows, "armed");
    assert!(
        armed
            .body
            .starts_with(&format!("review armed on head {}", rev("head-1"))),
        "{}",
        armed.body
    );
    assert_identity_fields(
        armed,
        &rev("head-1"),
        arm.armed_request_id.as_deref().unwrap(),
        &work,
    );
    let status = signal_for(&rows, "status:armed");
    assert_eq!(status.marker, "shadow-status");
    assert!(status.body.starts_with("<!-- shadow-status -->"));

    seal_review(&store, &work, "head-1", &[]);
    let rows = signals(&store, &work);
    let settled = signal_for(&rows, "settled");
    assert!(
        settled
            .body
            .starts_with(&format!("review settled on head {}", rev("head-1"))),
        "{}",
        settled.body
    );
    assert_identity_fields(settled, &rev("head-1"), &settled.run_id.clone(), &work);
    let settled_status = settled_status_for(&rows, &rev("head-1"));
    assert_eq!(settled_status.marker, "shadow-status");
    assert!(settled_status.body.starts_with("<!-- shadow-status -->"));
    let HostAction::PostComment { marker, .. } =
        &intent(&store, settled.action_id.as_deref().unwrap()).action
    else {
        panic!("lifecycle signals stay PostComment");
    };
    assert!(marker.starts_with("wl-review-signal-"));
}

#[test]
fn status_body_is_stored_once_and_reused_across_retries() {
    let store = store();
    let (work, _) = submit(&store, "sig-shadow-retry");
    grant_comment_write(&store);
    seal_review(&store, &work, "head-1", &[]);

    let rows = signals(&store, &work);
    let original = settled_status_for(&rows, &rev("head-1")).clone();
    assert_eq!(
        rows.iter()
            .filter(|row| row.artifact.starts_with("status:settled:"))
            .count(),
        1
    );

    // Recommitting the identical transition addresses the existing row
    // with the stored body and mints no new vehicle.
    seal_review(&store, &work, "head-1", &[]);
    let rows = signals(&store, &work);
    let recommitted = settled_status_for(&rows, &rev("head-1"));
    assert_eq!(recommitted.signal_id, original.signal_id);
    assert_eq!(recommitted.body, original.body);
    assert_eq!(recommitted.attempts, original.attempts);

    // A dead status vehicle is reissued by the bounded service pass with
    // the stored body unchanged — timestamps and ordering never churn on
    // retry.
    let vehicle = original.action_id.clone().unwrap();
    fail_delivery(&store, &work, &vehicle, "rate limited");
    let rows = signals(&store, &work);
    let failed = settled_status_for(&rows, &rev("head-1"));
    assert_eq!(failed.state, SignalStatus::Pending);
    assert_eq!(failed.body, original.body);
    assert!(failed.action_id.is_none());

    let report = service(&store, Some(&work));
    assert_eq!(report.reissued, 1, "{report:?}");
    let rows = signals(&store, &work);
    let reissued = settled_status_for(&rows, &rev("head-1"));
    assert_eq!(reissued.body, original.body);
    assert!(reissued.action_id.is_some());
    assert_ne!(reissued.action_id, original.action_id);
    assert_eq!(reissued.attempts, 2);
    assert_eq!(
        rows.iter()
            .filter(|row| row.artifact.starts_with("status:settled:"))
            .count(),
        1
    );
}

#[test]
fn shadow_status_lists_open_findings_and_omits_accept_dismiss_decisions() {
    let store = store();
    let (work, _execution) = submit(&store, "sig-shadow-open");
    grant_comment_write(&store);
    bind_open(&store, &work, "head-1");

    emit(
        &store,
        &work,
        ObservationFact::Review {
            target: target("head-1"),
            source: reviewer().actor.as_str().into(),
            source_revision: None,
            completeness: Completeness::Complete,
            occurrences: vec![
                OccurrenceInput {
                    source_key: "f1".into(),
                    content_digest: None,
                    severity: Some("high".into()),
                    position: Some("src/a.rs:10".into()),
                    thread_id: Some("thr-42".into()),
                    summary: Some("first bug".into()),
                    disposition: None,
                },
                OccurrenceInput {
                    source_key: "f2".into(),
                    content_digest: None,
                    severity: Some("low".into()),
                    position: Some("src/b.rs:3".into()),
                    thread_id: None,
                    summary: Some("second bug".into()),
                    disposition: None,
                },
            ],
        },
    );

    let rows = signals(&store, &work);
    let settled_status = settled_status_for(&rows, &rev("head-1"));
    assert!(
        settled_status
            .body
            .contains("**🔴 2 finding(s) open at this head**"),
        "{}",
        settled_status.body
    );
    assert!(
        settled_status
            .body
            .contains("| 🔴 high | src/a.rs:10 — first bug | thr-42 |"),
        "{}",
        settled_status.body
    );
    assert!(
        settled_status
            .body
            .contains("| 🔵 low | src/b.rs:3 — second bug | — |"),
        "{}",
        settled_status.body
    );

    let ids = occurrence_ids(&store, &work);
    assert_eq!(ids.len(), 2);
    let decisions = vec![
        FindingDecision {
            occurrence_id: ids[0].clone(),
            choice: FindingChoice::Dismiss,
            rationale: Some("not actionable".into()),
        },
        FindingDecision {
            occurrence_id: ids[1].clone(),
            choice: FindingChoice::Fix,
            rationale: Some("repair selected".into()),
        },
    ];
    let judge = handle_command(
        &store,
        &config(),
        &command(
            "judge-shadow-1",
            CommandBody::JudgeFindings {
                work_id: work.clone(),
                expected_work_version: work_version(&store, &work),
                expected_head: rev("head-1"),
                decisions,
            },
        ),
        NOW,
    )
    .unwrap();
    assert!(
        matches!(judge, CommandDecision::Accepted { .. }),
        "judgment accepted: {judge:?}"
    );

    // A new head arms a fresh review: the status comment is rewritten in
    // place for head-2 and lists only the still-open (Fix) finding from
    // the head-1 verdict; the Dismissed occurrence is closed.
    arm(&store, &work, "head-2");
    let rows = signals(&store, &work);
    let running_status = signal_for(&rows, "status:armed");
    assert_eq!(running_status.head, rev("head-2"));
    assert!(
        running_status
            .body
            .contains("**⏳ Review in progress on this head**"),
        "{}",
        running_status.body
    );
    assert!(
        running_status.body.contains("second bug"),
        "{}",
        running_status.body
    );
    assert!(
        !running_status.body.contains("first bug"),
        "{}",
        running_status.body
    );
    let parsed: serde_json::Value = serde_json::from_str(
        running_status
            .body
            .lines()
            .nth(1)
            .unwrap()
            .strip_prefix("<!-- shadow-status ")
            .unwrap()
            .strip_suffix(" -->")
            .unwrap(),
    )
    .unwrap();
    assert_eq!(parsed["current_head"], "head-2");
    assert_eq!(parsed["verdict_head"], "head-1");
    assert!(
        running_status
            .body
            .contains("_Open findings below belong to the verdict on `head-1`"),
        "{}",
        running_status.body
    );
}

#[test]
fn same_head_reverdict_refreshes_the_shadow_status_comment() {
    let store = store();
    let (work, _execution) = submit(&store, "sig-shadow-same-head");
    grant_comment_write(&store);

    // Head-1 starts clean: the status comment records no open findings.
    seal_review(&store, &work, "head-1", &[]);
    let rows = signals(&store, &work);
    let clean = settled_status_for(&rows, &rev("head-1")).clone();
    assert!(
        clean
            .body
            .contains("**✅ No open findings — merge-ready candidate**"),
        "{}",
        clean.body
    );
    assert_eq!(clean.marker, "shadow-status");
    assert!(clean.artifact.starts_with("status:settled:"));

    // A same-head finding-growth re-seal commits a newer verdict
    // publication on the same head. The status artifact is keyed by
    // that publication, so a fresh pending UpsertComment obligation
    // carries the new verdict's open finding and supersedes the older
    // pending status row rather than returning its stale stored body.
    seal_review(&store, &work, "head-1", &["f1"]);
    let rows = signals(&store, &work);
    let findings = settled_status_for(&rows, &rev("head-1")).clone();
    assert_ne!(findings.signal_id, clean.signal_id);
    assert_ne!(findings.artifact, clean.artifact);
    assert!(
        findings
            .body
            .contains("**🔴 1 finding(s) open at this head**"),
        "{}",
        findings.body
    );
    assert_eq!(findings.marker, "shadow-status");
    assert_shadow_status_body(&findings, &rev("head-1"), Some(&rev("head-1")));
    let old = signal_for(&rows, &clean.artifact);
    assert_eq!(old.state, SignalStatus::Superseded);
    let HostAction::UpsertComment { marker, .. } =
        &intent(&store, findings.action_id.as_deref().unwrap()).action
    else {
        panic!("the refreshed status vehicle is an UpsertComment");
    };
    assert_eq!(marker, "shadow-status");

    // A second identical re-seal dedupes on the same publication-keyed
    // status artifact and mints nothing.
    seal_review(&store, &work, "head-1", &["f1"]);
    let rows = signals(&store, &work);
    let again = settled_status_for(&rows, &rev("head-1"));
    assert_eq!(again.signal_id, findings.signal_id);
    assert_eq!(again.body, findings.body);
    assert_eq!(again.attempts, findings.attempts);
}

#[test]
fn shadow_status_uses_newest_recorded_finding_decision_per_occurrence() {
    let store = store();
    let (work, _execution) = submit(&store, "sig-shadow-redecision");
    grant_comment_write(&store);
    bind_open(&store, &work, "head-1");

    emit(
        &store,
        &work,
        ObservationFact::Review {
            target: target("head-1"),
            source: reviewer().actor.as_str().into(),
            source_revision: None,
            completeness: Completeness::Complete,
            occurrences: vec![
                OccurrenceInput {
                    source_key: "f1".into(),
                    content_digest: None,
                    severity: Some("high".into()),
                    position: Some("src/a.rs:10".into()),
                    thread_id: None,
                    summary: Some("first bug".into()),
                    disposition: None,
                },
                OccurrenceInput {
                    source_key: "f2".into(),
                    content_digest: None,
                    severity: Some("low".into()),
                    position: Some("src/b.rs:3".into()),
                    thread_id: None,
                    summary: Some("second bug".into()),
                    disposition: None,
                },
            ],
        },
    );

    let (round_id, ids) = store
        .transact(|tx| {
            let round = tx.latest_round(&work)?.expect("sealed round");
            let ids: Vec<(String, String)> = tx
                .occurrences(&round.id)?
                .into_iter()
                .map(|o| (o.source_key, o.id))
                .collect();
            Ok((round.id, ids))
        })
        .unwrap();
    let id_for = |key: &str| {
        ids.iter()
            .find(|(source_key, _)| source_key == key)
            .map(|(_, id)| id.clone())
            .unwrap()
    };
    let f1 = id_for("f1");
    let f2 = id_for("f2");
    store
        .transact(|tx| {
            // f1: Fix then Dismiss -> newest decision closes it.
            // f2: Dismiss then Fix -> newest decision keeps it open.
            let rows = [
                (f1.clone(), FindingChoice::Fix, None, "operator"),
                (
                    f1.clone(),
                    FindingChoice::Dismiss,
                    Some("not actionable"),
                    "operator",
                ),
                (
                    f2.clone(),
                    FindingChoice::Dismiss,
                    Some("initially dismissed"),
                    "operator",
                ),
                (
                    f2.clone(),
                    FindingChoice::Fix,
                    Some("reopened for repair"),
                    "operator",
                ),
            ];
            for (occurrence_id, choice, rationale, actor_id) in rows {
                let seq = tx.alloc_seq()?;
                let id = tx.alloc_id("fd")?;
                tx.apply(&Effect::InsertFindingDecision {
                    decision: FindingDecisionRecord {
                        id,
                        round_id: round_id.clone(),
                        occurrence_id,
                        choice,
                        actor_id: actor_id.into(),
                        rationale: rationale.map(str::to_string),
                        seq,
                    },
                })?;
            }
            Ok(())
        })
        .unwrap();

    arm(&store, &work, "head-2");
    let rows = signals(&store, &work);
    let status = signal_for(&rows, "status:armed");
    assert!(status.body.contains("second bug"), "{}", status.body);
    assert!(
        !status.body.contains("first bug"),
        "the newer Dismiss decision must close f1: {}",
        status.body
    );
}

#[test]
fn accepted_judgment_refreshes_the_shadow_status_comment() {
    let store = store();
    let (work, _execution) = submit(&store, "sig-shadow-judgment-refresh");
    grant_comment_write(&store);
    bind_open(&store, &work, "head-1");
    emit(
        &store,
        &work,
        ObservationFact::Review {
            target: target("head-1"),
            source: reviewer().actor.as_str().into(),
            source_revision: None,
            completeness: Completeness::Complete,
            occurrences: vec![OccurrenceInput {
                source_key: "f1".into(),
                content_digest: None,
                severity: Some("high".into()),
                position: Some("src/a.rs:10".into()),
                thread_id: None,
                summary: Some("first bug".into()),
                disposition: None,
            }],
        },
    );
    let rows = signals(&store, &work);
    let settled = settled_status_for(&rows, &rev("head-1")).clone();
    assert!(settled.body.contains("first bug"), "{}", settled.body);
    assert!(
        settled
            .body
            .contains("**🔴 1 finding(s) open at this head**"),
        "{}",
        settled.body
    );

    let occurrence = occurrence_ids(&store, &work).remove(0);
    let judge = handle_command(
        &store,
        &config(),
        &command(
            "judge-shadow-refresh",
            CommandBody::JudgeFindings {
                work_id: work.clone(),
                expected_work_version: work_version(&store, &work),
                expected_head: rev("head-1"),
                decisions: vec![FindingDecision {
                    occurrence_id: occurrence,
                    choice: FindingChoice::Dismiss,
                    rationale: Some("not actionable".into()),
                }],
            },
        ),
        NOW,
    )
    .unwrap();
    assert!(
        matches!(judge, CommandDecision::Accepted { .. }),
        "judgment accepted: {judge:?}"
    );

    let rows = signals(&store, &work);
    let refreshed = rows
        .iter()
        .rev()
        .find(|s| s.artifact.starts_with("status:judgment:"))
        .expect("accepted judgment commits a status refresh obligation");
    assert_eq!(refreshed.marker, "shadow-status");
    assert!(
        refreshed
            .body
            .contains("**✅ No open findings — merge-ready candidate**"),
        "{}",
        refreshed.body
    );
    assert!(!refreshed.body.contains("first bug"), "{}", refreshed.body);
    let HostAction::UpsertComment { marker, .. } =
        &intent(&store, refreshed.action_id.as_deref().unwrap()).action
    else {
        panic!("the refreshed status vehicle is an UpsertComment");
    };
    assert_eq!(marker, "shadow-status");
    assert_eq!(
        signal_for(&rows, &settled.artifact).state,
        SignalStatus::Superseded,
        "the pending pre-judgment status row is superseded by the refresh"
    );
    assert_eq!(refreshed.state, SignalStatus::Pending);
}

#[test]
fn head_move_status_refresh_reaches_the_stale_state() {
    let store = store();
    let (work, _execution) = submit(&store, "sig-shadow-head-stale");
    grant_comment_write(&store);
    seal_review(&store, &work, "head-1", &[]);
    assert!(
        settled_status_for(&signals(&store, &work), &rev("head-1"))
            .body
            .contains("**✅ No open findings — merge-ready candidate**")
    );

    observe_head(&store, &work, "head-2");
    let rows = signals(&store, &work);
    let moved = rows
        .iter()
        .find(|s| s.artifact == "status:head" && s.head == rev("head-2"))
        .expect("an observed head move commits a status refresh");
    assert_eq!(moved.marker, "shadow-status");
    assert!(
        moved
            .body
            .contains("**⚪ New head — review not yet dispatched**"),
        "{}",
        moved.body
    );
    let HostAction::UpsertComment { marker, .. } =
        &intent(&store, moved.action_id.as_deref().unwrap()).action
    else {
        panic!("the head-move status vehicle is an UpsertComment");
    };
    assert_eq!(marker, "shadow-status");
}

#[test]
fn head_move_status_refresh_reaches_the_fix_pending_state() {
    let store = store();
    let (work, _execution) = submit(&store, "sig-shadow-head-fix-pending");
    grant_comment_write(&store);
    bind_open(&store, &work, "head-1");
    emit(
        &store,
        &work,
        ObservationFact::Review {
            target: target("head-1"),
            source: reviewer().actor.as_str().into(),
            source_revision: None,
            completeness: Completeness::Complete,
            occurrences: vec![OccurrenceInput {
                source_key: "f1".into(),
                content_digest: None,
                severity: Some("high".into()),
                position: Some("src/a.rs:10".into()),
                thread_id: None,
                summary: Some("first bug".into()),
                disposition: None,
            }],
        },
    );
    let occurrence = occurrence_ids(&store, &work).remove(0);
    let judge = handle_command(
        &store,
        &config(),
        &command(
            "judge-shadow-fix-pending",
            CommandBody::JudgeFindings {
                work_id: work.clone(),
                expected_work_version: work_version(&store, &work),
                expected_head: rev("head-1"),
                decisions: vec![FindingDecision {
                    occurrence_id: occurrence,
                    choice: FindingChoice::Dismiss,
                    rationale: Some("not actionable".into()),
                }],
            },
        ),
        NOW,
    )
    .unwrap();
    assert!(
        matches!(judge, CommandDecision::Accepted { .. }),
        "judgment accepted: {judge:?}"
    );

    observe_head(&store, &work, "head-2");
    let rows = signals(&store, &work);
    let moved = rows
        .iter()
        .find(|s| s.artifact == "status:head" && s.head == rev("head-2"))
        .expect("an observed head move commits a status refresh");
    assert!(
        moved
            .body
            .contains("**🟡 Findings addressed — re-review pending**"),
        "{}",
        moved.body
    );
    assert!(!moved.body.contains("first bug"), "{}", moved.body);
}

#[test]
fn status_body_is_stored_once_when_the_clock_advances() {
    let store = store();
    let (work, execution) = submit(&store, "sig-shadow-clock-advance");
    grant_comment_write(&store);
    let arm = arm(&store, &work, "head-1");
    let request_id = arm.armed_request_id.clone().unwrap();
    insert_invocation(
        &store,
        &execution,
        "inv-clock",
        &request_id,
        InvocationRole::Review,
        InvocationState::Prepared,
    );
    let running_fact = |state: ProcessStateFact| ObservationFact::ProcessState {
        invocation_id: InvocationId("inv-clock".into()),
        process_identity: "pid:7".into(),
        state,
        exit_code: None,
    };
    emit_scoped(
        &store,
        &work,
        &execution,
        running_fact(ProcessStateFact::Running),
    );
    let rows = signals(&store, &work);
    let before = signal_for(&rows, "status:running").body.clone();
    assert!(before.contains("updated 2023-11-14T22:13:20Z"), "{before}");

    // Advance the clock, drop through uncertain, and re-confirm Running:
    // the re-entered commit_lifecycle/commit_signal path dedups on the
    // existing (change, head, artifact) rows before re-rendering, so the
    // stored body (including `updated`) stays byte-identical.
    emit_scoped_at(
        &store,
        &work,
        &execution,
        running_fact(ProcessStateFact::Unknown),
        NOW + 100,
    );
    emit_scoped_at(
        &store,
        &work,
        &execution,
        running_fact(ProcessStateFact::Running),
        NOW + 200,
    );
    let rows = signals(&store, &work);
    let after = signal_for(&rows, "status:running").body.clone();
    assert_eq!(after, before);
    assert!(!after.contains("updated 2023-11-14T22:16:40Z"), "{after}");
}

#[test]
fn terminal_work_does_not_refresh_status_on_head_move() {
    let store = store();
    let (work, execution) = submit(&store, "sig-shadow-terminal-head");
    grant_comment_write(&store);
    seal_review(&store, &work, "head-1", &[]);
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Queued,
        ExecutionState::Failed,
    );
    observe_head(&store, &work, "head-2");
    let rows = signals(&store, &work);
    assert!(
        !rows.iter().any(|row| row.artifact == "status:head"),
        "a terminal Work's later head observation must not open a new-head status: {rows:?}"
    );
}

#[test]
fn publications_for_change_preserves_commit_order_after_delivery_bump() {
    let store = store();
    let (work, _execution) = submit(&store, "sig-shadow-pub-order");
    grant_comment_write(&store);
    observe_head(&store, &work, "head-1");
    seal_review(&store, &work, "head-1", &[]);
    let pub1 = store
        .transact(|tx| tx.publications_for_work(&work))
        .unwrap()
        .into_iter()
        .next()
        .expect("head-1 publication");
    // A head-2 verdict commits while the head-1 verdict is pending and
    // head-2 is not yet observed, so head-1 is left pending rather than
    // superseded.
    seal_review(&store, &work, "head-2", &[]);
    let pubs = store
        .transact(|tx| tx.publications_for_work(&work))
        .unwrap()
        .len();
    assert_eq!(pubs, 2);

    // Deliver head-1 late: its recorded_seq (optimistic version) bumps
    // above head-2's commit seq, while the ReadView contract keeps
    // oldest-first commit (insertion) order.
    deliver_review(
        &store,
        &work,
        pub1.action_id.as_deref().unwrap(),
        &pub1.change,
        &pub1.head,
        &pub1.body,
    );
    let ordered: Vec<String> = store
        .transact(|tx| {
            Ok(tx
                .publications_for_change(&repo(), change().change_request.as_str())?
                .into_iter()
                .map(|p| p.publication_id)
                .collect())
        })
        .unwrap();
    assert_eq!(ordered.len(), 2);
    let pub2 = store
        .transact(|tx| tx.publications_for_work(&work))
        .unwrap()
        .into_iter()
        .find(|p| p.publication_id != pub1.publication_id)
        .expect("head-2 publication");
    assert_eq!(
        ordered,
        vec![pub1.publication_id.clone(), pub2.publication_id.clone()],
        "publications_for_change is oldest-first by insertion/commit order"
    );
    let bumped_pub1 = store
        .transact(|tx| {
            Ok(tx
                .publications_for_work(&work)?
                .into_iter()
                .find(|p| p.publication_id == pub1.publication_id)
                .unwrap())
        })
        .unwrap();
    assert!(
        bumped_pub1.recorded_seq > pub1.recorded_seq,
        "delivery/receipt updates the optimistic version"
    );
    assert!(
        bumped_pub1.recorded_seq > pub2.recorded_seq,
        "the bumped version now exceeds the newer publication's commit seq, so an ORDER BY recorded_seq query would reorder"
    );
}

#[test]
fn head_revert_after_tracked_move_refreshes_status_head() {
    let store = store();
    let (work, _execution) = submit(&store, "sig-shadow-head-revert");
    grant_comment_write(&store);
    observe_head(&store, &work, "head-1");
    seal_review(&store, &work, "head-1", &[]);
    let settled = settled_status_for(&signals(&store, &work), &rev("head-1")).clone();
    deliver(
        &store,
        &work,
        settled.action_id.as_deref().unwrap(),
        &settled.change,
        &settled.marker,
        &settled.body,
    );
    assert_eq!(
        signal_for(&signals(&store, &work), &settled.artifact).state,
        SignalStatus::Delivered
    );

    observe_head(&store, &work, "head-2");
    assert!(
        signals(&store, &work)
            .iter()
            .any(|row| row.artifact == "status:head" && row.head == rev("head-2")),
        "head-2 move refreshes status"
    );

    // Revert to head-1: the old Delivered status row on head-1 is
    // historical, not a live tracking row, so the reverted head still
    // gets its own status:head refresh.
    observe_head(&store, &work, "head-1");
    let rows = signals(&store, &work);
    let reverted = rows
        .iter()
        .rev()
        .find(|row| row.artifact == "status:head" && row.head == rev("head-1"))
        .expect("reverting to a previously observed head refreshes status:head");
    assert_eq!(reverted.state, SignalStatus::Pending);
    assert_eq!(reverted.marker, "shadow-status");
    assert!(reverted.body.contains("head `head-1`"), "{}", reverted.body);
    assert!(!reverted.body.contains("`head-2`"), "{}", reverted.body);
}

#[test]
fn head_revert_revisit_mints_distinct_status_head_artifacts() {
    let store = store();
    let (work, _execution) = submit(&store, "sig-shadow-head-revisit");
    grant_comment_write(&store);
    observe_head(&store, &work, "head-1");
    seal_review(&store, &work, "head-1", &[]);
    let settled = settled_status_for(&signals(&store, &work), &rev("head-1")).clone();
    deliver(
        &store,
        &work,
        settled.action_id.as_deref().unwrap(),
        &settled.change,
        &settled.marker,
        &settled.body,
    );

    observe_head(&store, &work, "head-2");
    observe_head(&store, &work, "head-1");
    observe_head(&store, &work, "head-2");
    observe_head(&store, &work, "head-1");

    let rows = signals(&store, &work);
    let head_with = |head: &CommitRevision| -> Vec<String> {
        rows.iter()
            .filter(|row| {
                row.head == *head
                    && (row.artifact == "status:head" || row.artifact.starts_with("status:head:"))
            })
            .map(|row| row.artifact.clone())
            .collect()
    };
    // Each visit (including revisits) names a distinct artifact, so no
    // revisit replays an earlier visit's stored body via dedup.
    assert_eq!(
        head_with(&rev("head-1")),
        vec!["status:head".to_string(), "status:head:2".to_string()]
    );
    assert_eq!(
        head_with(&rev("head-2")),
        vec!["status:head".to_string(), "status:head:2".to_string()]
    );
    let latest = rows
        .iter()
        .rev()
        .find(|row| row.artifact.starts_with("status:head"))
        .expect("latest status head refresh");
    assert_eq!(latest.head, rev("head-1"));
    assert_eq!(latest.artifact, "status:head:2");
    assert_eq!(latest.state, SignalStatus::Pending);
    assert!(latest.body.contains("head `head-1`"), "{}", latest.body);
}

#[test]
fn same_head_second_review_attempt_refreshes_in_progress_status() {
    let store = store();
    let (work, execution) = submit(&store, "sig-shadow-same-head-retry");
    grant_comment_write(&store);
    let first_arm = arm(&store, &work, "head-1");
    let first_request = first_arm.armed_request_id.clone().unwrap();
    let first_armed_status = signal_for(&signals(&store, &work), "status:armed").clone();
    assert_eq!(
        first_armed_status.artifact,
        format!("status:armed:{}", first_arm.arm_id)
    );

    insert_invocation(
        &store,
        &execution,
        "inv-retry-1",
        &first_request,
        InvocationRole::Review,
        InvocationState::Prepared,
    );
    emit_scoped(
        &store,
        &work,
        &execution,
        ObservationFact::ProcessState {
            invocation_id: InvocationId("inv-retry-1".into()),
            process_identity: "pid:7".into(),
            state: ProcessStateFact::Running,
            exit_code: None,
        },
    );
    let first_running = signal_for(&signals(&store, &work), "status:running").clone();
    assert_eq!(
        first_running.artifact,
        format!("status:running:{first_request}")
    );
    // A verdict lands and its settled status becomes the current comment.
    seal_review(&store, &work, "head-1", &[]);
    // Complete the first review Invocation so the Execution can accept
    // a second same-head review launch (one unresolved writer per
    // Execution).
    store
        .transact(|tx| {
            let mut invocation = tx
                .invocations_for_execution(&execution)?
                .into_iter()
                .find(|inv| inv.id.0 == "inv-retry-1")
                .expect("first review invocation");
            let expected = invocation.state.clone();
            invocation.state = InvocationState::Done;
            tx.apply(&Effect::UpdateInvocation {
                invocation,
                expected_state: expected,
            })
        })
        .unwrap();

    // A later review attempt on the same head (coverage re-arm or
    // same-head re-review after target-branch movement): a fresh arm +
    // Review Invocation launch on the same head must mint fresh
    // in-progress status keys and supersede the pending settled status
    // so the comment no longer shows the prior verdict.
    let second_request = format!("{}:inv:2", execution.0);
    let first_arm_row = store
        .transact(|tx| Ok(tx.arms_for_work(&work)?.into_iter().next().unwrap()))
        .unwrap();
    let mut second_arm = first_arm_row;
    second_arm.arm_id = "arm-second-attempt".into();
    second_arm.armed_request_id = Some(second_request.clone());
    second_arm.recorded_seq = 0;
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertReviewArm {
                arm: second_arm,
                expected_seq: 0,
            })
        })
        .unwrap();
    insert_invocation(
        &store,
        &execution,
        "inv-retry-2",
        &second_request,
        InvocationRole::Review,
        InvocationState::Prepared,
    );
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Running,
        ExecutionState::Ready,
    );
    emit_scoped(
        &store,
        &work,
        &execution,
        ObservationFact::ProcessState {
            invocation_id: InvocationId("inv-retry-2".into()),
            process_identity: "pid:8".into(),
            state: ProcessStateFact::Running,
            exit_code: None,
        },
    );

    let rows = signals(&store, &work);
    let second_running = rows
        .iter()
        .rev()
        .find(|row| row.artifact == format!("status:running:{second_request}"))
        .expect("second attempt mints its own request-keyed running status");
    assert_eq!(second_running.state, SignalStatus::Pending);
    assert_eq!(second_running.marker, "shadow-status");
    assert!(
        second_running
            .body
            .contains("**⏳ Review in progress on this head**"),
        "{}",
        second_running.body
    );
    assert!(
        rows.iter()
            .filter(|row| row.head == rev("head-1"))
            .filter(|row| row.artifact.starts_with("status:"))
            .filter(|row| row.state == SignalStatus::Pending)
            .count()
            == 1,
        "only the second attempt's status remains pending: {rows:?}"
    );
    let settled = rows
        .iter()
        .find(|row| row.artifact.starts_with("status:settled:"))
        .expect("first verdict settled status");
    assert_eq!(settled.state, SignalStatus::Superseded);
}

#[test]
fn head_revert_prefers_the_reverted_heads_own_verdict() {
    let store = store();
    let (work, _execution) = submit(&store, "sig-shadow-revert-verdict");
    grant_comment_write(&store);
    observe_head(&store, &work, "head-1");
    seal_review(&store, &work, "head-1", &[]);
    // Deliver head-1's pass verdict and settled status so they remain
    // non-superseded history after head-2's verdict arrives.
    let head1_pub = store
        .transact(|tx| tx.publications_for_work(&work))
        .unwrap()
        .into_iter()
        .next()
        .expect("head-1 publication");
    deliver_review(
        &store,
        &work,
        head1_pub.action_id.as_deref().unwrap(),
        &head1_pub.change,
        &head1_pub.head,
        &head1_pub.body,
    );
    let head1_status = settled_status_for(&signals(&store, &work), &rev("head-1")).clone();
    deliver(
        &store,
        &work,
        head1_status.action_id.as_deref().unwrap(),
        &head1_status.change,
        &head1_status.marker,
        &head1_status.body,
    );

    observe_head(&store, &work, "head-2");
    seal_review(&store, &work, "head-2", &["f1"]);
    observe_head(&store, &work, "head-1");

    let rows = signals(&store, &work);
    let reverted = rows
        .iter()
        .rev()
        .find(|row| row.artifact == "status:head" && row.head == rev("head-1"))
        .expect("reverting refreshes status:head for head-1");
    assert!(
        reverted
            .body
            .contains("**✅ No open findings — merge-ready candidate**"),
        "head-1's own pass verdict must render, not head-2's findings: {}",
        reverted.body
    );
    assert!(
        !reverted.body.contains("🔴 1 finding(s) open at this head"),
        "{}",
        reverted.body
    );
    let parsed: serde_json::Value = serde_json::from_str(
        reverted
            .body
            .lines()
            .nth(1)
            .unwrap()
            .strip_prefix("<!-- shadow-status ")
            .unwrap()
            .strip_suffix(" -->")
            .unwrap(),
    )
    .unwrap();
    assert_eq!(parsed["current_head"], "head-1");
    assert_eq!(parsed["verdict_head"], "head-1");
}

#[test]
fn late_superseded_status_does_not_hide_live_head_tracking() {
    let store = store();
    let (work, _execution) = submit(&store, "sig-shadow-late-superseded");
    grant_comment_write(&store);
    observe_head(&store, &work, "head-1");
    let _arm = arm(&store, &work, "head-2");
    assert_eq!(
        signal_for(&signals(&store, &work), "status:armed").state,
        SignalStatus::Pending
    );

    // A late stale-head verdict on head-1 inserts a newest signal row
    // that is committed Superseded (evidenced head move to head-2).
    seal_review(&store, &work, "head-1", &[]);
    let rows = signals(&store, &work);
    let stale = rows
        .iter()
        .rev()
        .find(|row| row.artifact.starts_with("status:settled:"))
        .expect("late stale status artifact");
    assert_eq!(stale.head, rev("head-1"));
    assert_eq!(stale.state, SignalStatus::Superseded);

    // Re-observing the live head must not treat that superseded row as
    // the tracked head: no duplicate status:head, and the live pending
    // status:armed on head-2 stays pending.
    observe_head(&store, &work, "head-2");
    let rows = signals(&store, &work);
    assert!(
        !rows
            .iter()
            .any(|row| row.artifact == "status:head" && row.head == rev("head-2")),
        "a superseded stale status row must not hide live head tracking: {rows:?}"
    );
    assert_eq!(
        signal_for(&rows, "status:armed").state,
        SignalStatus::Pending
    );
}

#[test]
fn arm_direct_head_claim_refreshes_shadow_status_head() {
    let store = store();
    let (work, _execution) = submit(&store, "sig-shadow-arm-head-claim");
    grant_comment_write(&store);
    bind_change(&store, &work);
    seal_review(&store, &work, "head-1", &[]);
    assert!(settled_status_for(&signals(&store, &work), &rev("head-1")).head == rev("head-1"));

    // arm_review writes its ChangeHead claim directly (bypassing
    // work::assess). Even though the quiet window keeps this arm pending
    // (not armed), the head-claim observation must refresh status:head.
    let outcome = arm_review(&store, &config(), &request("head-2"), NOW).unwrap();
    assert!(
        matches!(outcome, ArmOutcome::Recorded { .. }),
        "quiet-window arm stays pending: {outcome:?}"
    );
    let rows = signals(&store, &work);
    let moved = rows
        .iter()
        .find(|row| row.artifact == "status:head" && row.head == rev("head-2"))
        .expect("arm's direct ChangeHead claim refreshes status:head");
    assert_eq!(moved.state, SignalStatus::Pending);
    assert_eq!(moved.marker, "shadow-status");
    assert!(
        moved
            .body
            .contains("**⚪ New head — review not yet dispatched**"),
        "{}",
        moved.body
    );
    assert!(moved.body.contains("head `head-2`"), "{}", moved.body);
}

#[test]
fn duplicate_same_head_verdict_after_in_progress_resettles_status() {
    let store = store();
    let (work, execution) = submit(&store, "sig-shadow-duplicate-verdict-resettle");
    grant_comment_write(&store);
    seal_review(&store, &work, "head-1", &["f1"]);
    let first_publication = store
        .transact(|tx| tx.publications_for_work(&work))
        .unwrap()
        .into_iter()
        .next()
        .expect("first publication");
    assert_eq!(first_publication.findings_count, 1);

    // A later same-head review attempt moves the shadow-status comment to
    // InProgress through a fresh request-keyed status artifact.
    let second_request = format!("{}:inv:2", execution.0);
    let retry_arm = ReviewArm {
        arm_id: "arm-duplicate-resettle".into(),
        change: change(),
        event_head: rev("head-1"),
        resolved_head: Some(rev("head-1")),
        source: ArmSource::Webhook,
        author: Some("human-author".into()),
        delivery: None,
        emitted_at_unix_seconds: Some(NOW),
        source_branch: Some("work/x".into()),
        target_branch: Some("main".into()),
        base: None,
        target_revision: None,
        state: ArmState::Armed,
        hold_reason: None,
        bound_work_id: Some(work.clone()),
        bound_execution_id: Some(execution.clone()),
        deferred_since_unix_seconds: None,
        revisit_count: 0,
        next_revisit_unix_seconds: None,
        last_head_update_unix_seconds: NOW,
        recorded_seq: 0,
        armed_seq: None,
        armed_execution_id: Some(execution.clone()),
        armed_request_id: Some(second_request.clone()),
        closed_reason: None,
    };
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertReviewArm {
                arm: retry_arm,
                expected_seq: 0,
            })
        })
        .unwrap();
    insert_invocation(
        &store,
        &execution,
        "inv-duplicate-resettle",
        &second_request,
        InvocationRole::Review,
        InvocationState::Prepared,
    );
    set_execution_state(
        &store,
        &execution,
        ExecutionState::Queued,
        ExecutionState::Ready,
    );
    emit_scoped(
        &store,
        &work,
        &execution,
        ObservationFact::ProcessState {
            invocation_id: InvocationId("inv-duplicate-resettle".into()),
            process_identity: "pid:8".into(),
            state: ProcessStateFact::Running,
            exit_code: None,
        },
    );
    let in_progress = signals(&store, &work)
        .into_iter()
        .rev()
        .find(|row| row.artifact == format!("status:running:{second_request}"))
        .expect("second attempt running status");
    assert_eq!(in_progress.state, SignalStatus::Pending);
    assert!(
        in_progress
            .body
            .contains("**⏳ Review in progress on this head**"),
        "{}",
        in_progress.body
    );

    // A duplicate same-head verdict (same verdict + count, different
    // finding source) returns the existing publication row; because the
    // comment is currently in-progress, it must settle a fresh status
    // episode rather than leaving InProgress behind.
    // The identical finding set hits seal_round's idempotent early
    // return (before publication commit); it must still re-settle the
    // in-progress status comment.
    seal_review(&store, &work, "head-1", &["f1"]);
    let rows = signals(&store, &work);
    let resettled = rows
        .iter()
        .rev()
        .find(|row| {
            row.artifact.starts_with(&format!(
                "status:settled:{}:",
                first_publication.publication_id
            ))
        })
        .expect("duplicate publication re-settles the status comment");
    assert_eq!(
        resettled.artifact,
        format!("status:settled:{}:2", first_publication.publication_id)
    );
    assert_eq!(resettled.state, SignalStatus::Pending);
    assert!(
        resettled
            .body
            .contains("**🔴 1 finding(s) open at this head**"),
        "{}",
        resettled.body
    );
    assert!(
        !resettled
            .body
            .contains("**⏳ Review in progress on this head**"),
        "{}",
        resettled.body
    );
    assert_eq!(
        signal_for(&rows, &format!("status:running:{second_request}")).state,
        SignalStatus::Superseded
    );
    assert_eq!(
        store
            .transact(|tx| tx.publications_for_work(&work))
            .unwrap()
            .len(),
        1,
        "the duplicate verdict still mints no second publication row"
    );
}

fn start_same_head_review_attempt(
    store: &SqliteStore,
    work: &WorkId,
    execution: &ExecutionId,
    arm_id: &str,
    invocation_suffix: &str,
) -> String {
    let request = format!("{}:inv:{}", execution.0, invocation_suffix);
    let retry_arm = ReviewArm {
        arm_id: arm_id.into(),
        change: change(),
        event_head: rev("head-1"),
        resolved_head: Some(rev("head-1")),
        source: ArmSource::Webhook,
        author: Some("human-author".into()),
        delivery: None,
        emitted_at_unix_seconds: Some(NOW),
        source_branch: Some("work/x".into()),
        target_branch: Some("main".into()),
        base: None,
        target_revision: None,
        state: ArmState::Armed,
        hold_reason: None,
        bound_work_id: Some(work.clone()),
        bound_execution_id: Some(execution.clone()),
        deferred_since_unix_seconds: None,
        revisit_count: 0,
        next_revisit_unix_seconds: None,
        last_head_update_unix_seconds: NOW,
        recorded_seq: 0,
        armed_seq: None,
        armed_execution_id: Some(execution.clone()),
        armed_request_id: Some(request.clone()),
        closed_reason: None,
    };
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertReviewArm {
                arm: retry_arm,
                expected_seq: 0,
            })
        })
        .unwrap();
    let invocation_id = format!("inv-{arm_id}");
    insert_invocation(
        store,
        execution,
        &invocation_id,
        &request,
        InvocationRole::Review,
        InvocationState::Prepared,
    );
    let from = store
        .transact(|tx| Ok(tx.execution(execution)?.unwrap().state))
        .unwrap();
    if from != ExecutionState::Ready {
        set_execution_state(store, execution, from, ExecutionState::Ready);
    }
    emit_scoped(
        store,
        work,
        execution,
        ObservationFact::ProcessState {
            invocation_id: InvocationId(invocation_id),
            process_identity: "pid:8".into(),
            state: ProcessStateFact::Running,
            exit_code: None,
        },
    );
    request
}

#[test]
fn identical_clean_pass_re_review_after_in_progress_resettles_status() {
    let store = store();
    let (work, execution) = submit(&store, "sig-shadow-clean-pass-resettle");
    grant_comment_write(&store);
    seal_review(&store, &work, "head-1", &[]);
    let publication = store
        .transact(|tx| tx.publications_for_work(&work))
        .unwrap()
        .into_iter()
        .next()
        .expect("clean pass publication");

    let request =
        start_same_head_review_attempt(&store, &work, &execution, "arm-clean-resettle", "2");
    let running = signal_for(
        &signals(&store, &work),
        &format!("status:running:{request}"),
    )
    .clone();
    assert!(
        running
            .body
            .contains("**⏳ Review in progress on this head**")
    );

    // Identical empty pass set: seal_round takes the idempotent early
    // return, yet the status comment must re-settle to Clean.
    seal_review(&store, &work, "head-1", &[]);
    let rows = signals(&store, &work);
    let resettled = rows
        .iter()
        .rev()
        .find(|row| {
            row.artifact
                .starts_with(&format!("status:settled:{}:", publication.publication_id))
        })
        .expect("identical clean pass re-settles status");
    assert_eq!(resettled.state, SignalStatus::Pending);
    assert!(
        resettled
            .body
            .contains("**✅ No open findings — merge-ready candidate**"),
        "{}",
        resettled.body
    );
    assert!(
        !resettled
            .body
            .contains("**⏳ Review in progress on this head**"),
        "{}",
        resettled.body
    );
}

#[test]
fn accepted_judgment_while_same_head_review_running_stays_in_progress() {
    let store = store();
    let (work, execution) = submit(&store, "sig-shadow-judgment-running");
    grant_comment_write(&store);
    bind_open(&store, &work, "head-1");
    emit(
        &store,
        &work,
        ObservationFact::Review {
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
                summary: Some("first bug".into()),
                disposition: None,
            }],
        },
    );
    let request =
        start_same_head_review_attempt(&store, &work, &execution, "arm-judgment-running", "2");
    let running = signal_for(
        &signals(&store, &work),
        &format!("status:running:{request}"),
    )
    .clone();
    assert_eq!(running.state, SignalStatus::Pending);

    let occurrence = occurrence_ids(&store, &work).remove(0);
    let judge = handle_command(
        &store,
        &config(),
        &command(
            "judge-while-running",
            CommandBody::JudgeFindings {
                work_id: work.clone(),
                expected_work_version: work_version(&store, &work),
                expected_head: rev("head-1"),
                decisions: vec![FindingDecision {
                    occurrence_id: occurrence,
                    choice: FindingChoice::Dismiss,
                    rationale: Some("not actionable".into()),
                }],
            },
        ),
        NOW,
    )
    .unwrap();
    assert!(
        matches!(judge, CommandDecision::Accepted { .. }),
        "judgment accepted: {judge:?}"
    );
    let rows = signals(&store, &work);
    let judgment_status = rows
        .iter()
        .rev()
        .find(|row| row.artifact.starts_with("status:judgment:"))
        .expect("accepted judgment status refresh");
    assert_eq!(judgment_status.state, SignalStatus::Pending);
    assert!(
        judgment_status
            .body
            .contains("**⏳ Review in progress on this head**"),
        "judgment while a same-head review is running keeps InProgress: {}",
        judgment_status.body
    );
    assert!(
        !judgment_status
            .body
            .contains("**✅ No open findings — merge-ready candidate**"),
        "{}",
        judgment_status.body
    );
    assert_eq!(
        signal_for(&rows, &format!("status:running:{request}")).state,
        SignalStatus::Superseded
    );

    // The review then completes with the identical finding set: the
    // duplicate verdict re-settles the judgment-rendered InProgress
    // row so the comment no longer stays stuck InProgress.
    seal_review(&store, &work, "head-1", &["f1"]);
    let rows = signals(&store, &work);
    let settled = rows
        .iter()
        .rev()
        .find(|row| row.artifact.starts_with("status:settled:"))
        .expect("duplicate verdict settles after judgment-in-progress");
    assert_eq!(settled.state, SignalStatus::Pending);
    assert!(
        settled
            .body
            .contains("**✅ No open findings — merge-ready candidate**"),
        "{}",
        settled.body
    );
    assert!(
        !settled
            .body
            .contains("**⏳ Review in progress on this head**"),
        "{}",
        settled.body
    );
    assert_eq!(
        rows.iter()
            .find(|row| row.artifact == judgment_status.artifact)
            .expect("judgment status row")
            .state,
        SignalStatus::Superseded
    );
}

/// #911 regression: real review-delivery vehicles (PostComment and
/// UpsertComment minted under the publication role by the signal /
/// publication ledgers) charge only the advisory transport account.
/// Their failures stay visible on the receipts and obligation rows and
/// never consume the publication-gating account.
#[test]
fn review_delivery_failures_charge_only_the_advisory_transport_account() {
    let store = store();
    let (work, _) = submit(&store, "adv-signals");
    grant_comment_write(&store);
    seal_review(&store, &work, "head-1", &[]);
    let rows = signals(&store, &work);
    let settled = signal_for(&rows, "settled").clone();
    let mut vehicle = settled.action_id.clone().expect("commit-time vehicle");
    let first_vehicle = vehicle.clone();

    for i in 0..5 {
        fail_delivery(
            &store,
            &work,
            &vehicle,
            "reconciled: no comment with the marker (gh api POST timed out)",
        );
        let rows = signals(&store, &work);
        let settled = signal_for(&rows, "settled");
        assert_eq!(settled.state, SignalStatus::Pending);
        assert_eq!(
            settled.last_failure.as_deref(),
            Some("reconciled: no comment with the marker (gh api POST timed out)"),
            "the failure stays visible on the obligation row"
        );
        assert!(settled.action_id.is_none());
        if i < 4 {
            let report = service(&store, None);
            assert_eq!(report.reissued, 1, "the freed row re-mints");
            vehicle = signal_for(&signals(&store, &work), "settled")
                .action_id
                .clone()
                .expect("reissued vehicle");
        }
    }
    // A duplicate/late Failed receipt for the original vehicle arrives
    // after the first failure cleared the obligation's live `action_id`
    // and the service pass reissued. The durable decision log still
    // identifies the vehicle as review delivery, so it never falls into
    // the publication account (#911 shadow round 2).
    fail_delivery(
        &store,
        &work,
        &first_vehicle,
        "reconciled: duplicate receipt after reissue (gh api POST timed out)",
    );
    let usage = store
        .transact(|tx| tx.work_usage(&work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(
        usage.transport_retries_used, 0,
        "review-delivery failures and duplicate receipts never consume the publication account"
    );
    assert_eq!(
        usage.advisory_transport_retries_used, 6,
        "every failure, including a duplicate receipt, is charged to the advisory account"
    );
    let warnings = store
        .transact(|tx| tx.recovery_decisions(&work))
        .unwrap()
        .iter()
        .filter(|d| d.classification == "review_delivery_warning")
        .count();
    assert_eq!(
        warnings, 6,
        "each failure, including a duplicate receipt, leaves a durable warning decision"
    );
    // The Work's Execution was never parked on transport_exhausted.
    let execution = store
        .transact(|tx| tx.active_execution(&work))
        .unwrap()
        .expect("execution exists");
    assert_ne!(execution.state, ExecutionState::Paused);
    assert!(
        execution
            .pause_reason
            .as_deref()
            .is_none_or(|r| !r.contains("transport retry bound reached")),
        "advisory failures never pause the lane on transport_exhausted"
    );
}

/// #926: the status vehicle now rides the review role, so a failed
/// status delivery is an advisory review side effect — it records the
/// failure and its warning without pausing the publication lane and
/// charges only the advisory transport account.
#[test]
fn failed_status_delivery_under_review_role_is_advisory_and_does_not_pause() {
    let store = store();
    let (work, execution) = submit(&store, "adv-status");
    grant_comment_write(&store);
    seal_review(&store, &work, "head-1", &[]);
    let rows = signals(&store, &work);
    let status = settled_status_for(&rows, &rev("head-1")).clone();
    let vehicle = status.action_id.clone().expect("status vehicle");
    let intent = intent(&store, &vehicle);
    assert_eq!(intent.role, ActorRole::Review);

    fail_delivery(
        &store,
        &work,
        &vehicle,
        "reconciled: no comment with the marker",
    );

    let rows = signals(&store, &work);
    let status = settled_status_for(&rows, &rev("head-1"));
    assert_eq!(status.state, SignalStatus::Pending);
    assert_eq!(
        status.last_failure.as_deref(),
        Some("reconciled: no comment with the marker")
    );
    assert!(status.action_id.is_none());
    let usage = store
        .transact(|tx| tx.work_usage(&work))
        .unwrap()
        .expect("usage row exists");
    assert_eq!(usage.transport_retries_used, 0);
    assert_eq!(usage.advisory_transport_retries_used, 1);
    let warnings = store
        .transact(|tx| tx.recovery_decisions(&work))
        .unwrap()
        .iter()
        .filter(|d| d.classification == "review_side_effect_warning")
        .count();
    assert_eq!(warnings, 1);
    let execution = store
        .transact(|tx| tx.execution(&execution))
        .unwrap()
        .expect("execution exists");
    assert_ne!(execution.state, ExecutionState::Paused);
    assert!(
        execution
            .pause_reason
            .as_deref()
            .is_none_or(|r| !r.contains("transport retry bound reached")),
        "a failed advisory status update never pauses the lane: {execution:?}"
    );
}

/// The judgment status refresh reads the same shared covered-head
/// predicate: a pending `kind: review_arm` successor arm whose
/// resolved head is still the arming-time head covers the moved head
/// its pending Review request will bind, so an accepted judgment on
/// that head keeps the comment InProgress instead of dropping it.
#[test]
fn pending_successor_covering_moved_head_keeps_judgment_status_in_progress() {
    let store = store();
    let (work, execution) = submit(&store, "sig-shadow-judgment-pending-successor");
    grant_comment_write(&store);
    bind_open(&store, &work, "head-1");
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work.clone()),
            subject_execution_id: None,
            fact: ObservationFact::ChangeHead {
                change: change(),
                head: rev("head-2"),
            },
            observed_unix_seconds: NOW + 10,
        },
        NOW + 10,
    )
    .unwrap();
    emit(
        &store,
        &work,
        ObservationFact::Review {
            target: target("head-2"),
            source: reviewer().actor.as_str().into(),
            source_revision: None,
            completeness: Completeness::Complete,
            occurrences: vec![OccurrenceInput {
                source_key: "f2".into(),
                content_digest: None,
                severity: Some("bug".into()),
                position: Some("src/a.rs:20".into()),
                thread_id: None,
                summary: Some("moved-head bug".into()),
                disposition: None,
            }],
        },
    );
    let request_id = format!("{}:inv:9", execution.0);
    let arm = ReviewArm {
        arm_id: "arm-pending-successor".into(),
        change: change(),
        event_head: rev("head-1"),
        resolved_head: Some(rev("head-1")),
        source: ArmSource::Webhook,
        author: Some("human-author".into()),
        delivery: None,
        emitted_at_unix_seconds: Some(NOW),
        source_branch: Some("work/x".into()),
        target_branch: Some("main".into()),
        base: None,
        target_revision: None,
        state: ArmState::Armed,
        hold_reason: None,
        bound_work_id: Some(work.clone()),
        bound_execution_id: Some(execution.clone()),
        deferred_since_unix_seconds: None,
        revisit_count: 0,
        next_revisit_unix_seconds: None,
        last_head_update_unix_seconds: NOW,
        recorded_seq: 0,
        armed_seq: Some(1),
        armed_execution_id: Some(execution.clone()),
        armed_request_id: Some(request_id.clone()),
        closed_reason: None,
    };
    store
        .transact(|tx| {
            tx.apply(&Effect::UpsertReviewArm {
                arm,
                expected_seq: 0,
            })?;
            let mut exec = tx.execution(&execution)?.expect("execution");
            let expected_state = exec.state.clone();
            exec.input.input = serde_json::json!({
                "kind": "review_arm",
                "arm_id": "arm-pending-successor",
                "source": "webhook",
            });
            tx.apply(&Effect::UpdateExecution {
                execution: exec,
                expected_state,
            })?;
            tx.apply(&Effect::InsertRequest {
                request: InvocationRequest {
                    request_id: request_id.clone(),
                    work_id: work.clone(),
                    execution_id: execution.clone(),
                    role: InvocationRole::Review,
                    spec_revision: 1,
                    payload: serde_json::json!({"required_artifacts": []}),
                    adapter_binding: None,
                    placement: None,
                    resume_note: None,
                },
            })
        })
        .unwrap();

    let occurrence = occurrence_ids(&store, &work).remove(0);
    let judge = handle_command(
        &store,
        &config(),
        &command(
            "judge-pending-successor",
            CommandBody::JudgeFindings {
                work_id: work.clone(),
                expected_work_version: work_version(&store, &work),
                expected_head: rev("head-2"),
                decisions: vec![FindingDecision {
                    occurrence_id: occurrence,
                    choice: FindingChoice::Dismiss,
                    rationale: Some("not actionable".into()),
                }],
            },
        ),
        NOW,
    )
    .unwrap();
    assert!(
        matches!(judge, CommandDecision::Accepted { .. }),
        "judgment accepted: {judge:?}"
    );
    let rows = signals(&store, &work);
    let judgment_status = rows
        .iter()
        .rev()
        .find(|row| row.artifact.starts_with("status:judgment:"))
        .expect("accepted judgment status refresh");
    assert_eq!(judgment_status.state, SignalStatus::Pending);
    assert!(
        judgment_status
            .body
            .contains("**⏳ Review in progress on this head**"),
        "pending successor coverage keeps the judgment status InProgress: {}",
        judgment_status.body
    );
}

// --- hermes shadow-review-head signal (#928) -----------------------------

#[test]
fn shadow_review_head_findings_verdict_carries_the_recorded_count() {
    let store = store();
    let (work, _) = submit(&store, "sig-head-findings");
    grant_comment_write(&store);

    seal_review(&store, &work, "head-1", &["f1", "f2"]);

    let rows = signals(&store, &work);
    let head = settled_head_for(&rows, &rev("head-1"));
    assert_head_signal_body(head, "reviewed", Some(2), None);
    assert!(
        head.body
            .contains("**reviewed**, 2 finding(s) discovered reported."),
        "{}",
        head.body
    );
    let marker_line = head.body.lines().next_back().unwrap();
    let parsed: serde_json::Value = serde_json::from_str(
        marker_line
            .strip_prefix("<!-- shadow-review-head ")
            .and_then(|rest| rest.strip_suffix(" -->"))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(parsed["sha"], rev("head-1").object.as_str());
    assert_eq!(parsed["findings"], 2);
    assert_eq!(parsed["state"], "reviewed");
    assert_eq!(parsed["at"], "2023-11-14T22:13:20Z");
}

#[test]
fn shadow_review_head_vehicle_mints_under_the_review_actor() {
    let store = store();
    let (work, _) = submit(&store, "sig-head-identity");
    grant_comment_write(&store);
    let arm = arm(&store, &work, "head-1");

    let rows = signals(&store, &work);
    let head = signal_for(&rows, &format!("head:armed:{}", arm.arm_id));
    let head_intent = intent(&store, head.action_id.as_deref().unwrap());
    assert_eq!(head_intent.role, ActorRole::Review);
    assert_eq!(head_intent.actor, reviewer());
    assert!(matches!(
        head_intent.action,
        HostAction::UpsertComment { .. }
    ));

    // Legacy binding with no Review actor falls back to the Publication
    // actor so the obligation still delivers instead of stranding.
    let mut legacy = config();
    legacy.host.actors = vec![RoleBinding {
        role: ActorRole::Publication,
        actor: publisher(),
        credential_ref: CredentialRef::trusted("cred-publication"),
    }];
    let legacy_store = SqliteStore::in_memory(1).unwrap();
    let (legacy_work, _) = submit_with(&legacy_store, &legacy, "sig-head-legacy");
    grant_comment_write(&legacy_store);
    seal_review(&legacy_store, &legacy_work, "head-1", &[]);
    let legacy_rows = signals(&legacy_store, &legacy_work);
    let legacy_head = settled_head_for(&legacy_rows, &rev("head-1"));
    let legacy_intent = intent(&legacy_store, legacy_head.action_id.as_deref().unwrap());
    assert_eq!(legacy_intent.role, ActorRole::Publication);
    assert_eq!(legacy_intent.actor, publisher());
}

#[test]
fn duplicate_same_head_verdict_resettles_shadow_review_head() {
    let store = store();
    let (work, execution) = submit(&store, "sig-head-resettle");
    grant_comment_write(&store);
    seal_review(&store, &work, "head-1", &["f1"]);
    let publication = store
        .transact(|tx| tx.publications_for_work(&work))
        .unwrap()
        .into_iter()
        .next()
        .expect("first publication");

    let request =
        start_same_head_review_attempt(&store, &work, &execution, "arm-head-resettle", "2");
    let running = signal_for(&signals(&store, &work), &format!("head:running:{request}")).clone();
    assert_eq!(running.state, SignalStatus::Pending);
    assert_head_signal_body(&running, "in_progress", None, None);

    // The same verdict re-seals through seal_round's idempotent early
    // return; the resettle path commits a fresh head:settled episode so
    // the comment leaves in_progress and reports the verdict again.
    seal_review(&store, &work, "head-1", &["f1"]);
    let rows = signals(&store, &work);
    let resettled = rows
        .iter()
        .rev()
        .find(|row| {
            row.artifact
                .starts_with(&format!("head:settled:{}:", publication.publication_id))
        })
        .expect("duplicate verdict re-settles the head comment");
    assert_eq!(
        resettled.artifact,
        format!("head:settled:{}:2", publication.publication_id)
    );
    assert_eq!(resettled.state, SignalStatus::Pending);
    assert_head_signal_body(resettled, "reviewed", Some(1), None);
    assert_eq!(
        signal_for(&rows, &format!("head:running:{request}")).state,
        SignalStatus::Superseded
    );
    assert_eq!(
        rows.iter()
            .filter(|row| row.head == rev("head-1"))
            .filter(|row| row.artifact.starts_with("head:"))
            .filter(|row| row.state == SignalStatus::Pending)
            .count(),
        1,
        "only the settled head episode remains pending: {rows:?}"
    );
}

#[test]
fn moved_past_head_review_head_artifact_is_superseded_without_vehicle() {
    let store = store();
    let (work, _) = submit(&store, "sig-head-moved");
    grant_comment_write(&store);
    observe_head(&store, &work, "head-1");
    observe_head(&store, &work, "head-2");

    // A verdict against the moved-past head commits its signal rows
    // superseded directly — no doomed head vehicle is minted.
    seal_review(&store, &work, "head-1", &[]);
    let rows = signals(&store, &work);
    let head = settled_head_for(&rows, &rev("head-1"));
    assert_eq!(head.state, SignalStatus::Superseded);
    assert!(head.action_id.is_none());
    let head_decisions = decisions(&store, &head.signal_id);
    assert!(
        head_decisions.contains(&"superseded".to_string()),
        "{head_decisions:?}"
    );
    assert!(
        !head_decisions.contains(&"vehicle_minted".to_string()),
        "{head_decisions:?}"
    );
}

#[test]
fn resettle_head_signal_when_status_already_left_in_progress() {
    let store = store();
    let (work, execution) = submit(&store, "sig-head-resettle-independent");
    grant_comment_write(&store);
    seal_review(&store, &work, "head-1", &[]);
    let publication = store
        .transact(|tx| tx.publications_for_work(&work))
        .unwrap()
        .into_iter()
        .next()
        .expect("pass publication");

    let request = start_same_head_review_attempt(&store, &work, &execution, "arm-head-stuck", "2");
    let rows = signals(&store, &work);
    let head_running = signal_for(&rows, &format!("head:running:{request}")).clone();
    let status_running = signal_for(&rows, &format!("status:running:{request}")).clone();
    deliver_head(
        &store,
        &work,
        head_running.action_id.as_deref().unwrap(),
        &head_running.change,
        &head_running.marker,
        &head_running.body,
    );
    deliver(
        &store,
        &work,
        status_running.action_id.as_deref().unwrap(),
        &status_running.change,
        &status_running.marker,
        &status_running.body,
    );

    // A head move/revert refreshes only the shadow-status class, so the
    // status comment leaves InProgress while the delivered head signal
    // still renders in-progress.
    observe_head(&store, &work, "head-2");
    observe_head(&store, &work, "head-1");
    let rows = signals(&store, &work);
    let latest_status = rows
        .iter()
        .rev()
        .find(|row| {
            row.head == rev("head-1")
                && row.artifact.starts_with("status:")
                && row.state != SignalStatus::Superseded
        })
        .expect("latest status row");
    assert!(
        !latest_status
            .body
            .contains("**⏳ Review in progress on this head**"),
        "{}",
        latest_status.body
    );

    // The identical verdict re-seal takes seal_round's early return; the
    // head class must still re-settle independently.
    seal_review(&store, &work, "head-1", &[]);
    let rows = signals(&store, &work);
    let resettled = rows
        .iter()
        .rev()
        .find(|row| {
            row.artifact
                .starts_with(&format!("head:settled:{}:", publication.publication_id))
        })
        .expect("head signal re-settles even when status already left in-progress");
    assert_eq!(resettled.state, SignalStatus::Pending);
    assert_head_signal_body(resettled, "reviewed", Some(0), None);
    assert_eq!(
        rows.iter()
            .filter(|row| row
                .artifact
                .starts_with(&format!("status:settled:{}:", publication.publication_id)))
            .count(),
        0,
        "status class was not in-progress, so no status episode is minted: {rows:?}"
    );
}

#[test]
fn duplicate_verdict_resettles_head_comment_left_in_progress_by_another_head() {
    let store = store();
    let (work, _execution) = submit(&store, "sig-head-resettle-cross-head");
    grant_comment_write(&store);
    observe_head(&store, &work, "head-1");
    seal_review(&store, &work, "head-1", &[]);
    let publication = store
        .transact(|tx| tx.publications_for_work(&work))
        .unwrap()
        .into_iter()
        .next()
        .expect("head-1 publication");
    let settled = settled_head_for(&signals(&store, &work), &rev("head-1")).clone();
    deliver_head(
        &store,
        &work,
        settled.action_id.as_deref().unwrap(),
        &settled.change,
        &settled.marker,
        &settled.body,
    );

    // A different head's review attempt delivers its in-progress head
    // signal to the one shared shadow-review-head comment.
    observe_head(&store, &work, "head-2");
    let arm_two = arm(&store, &work, "head-2");
    let rows = signals(&store, &work);
    let head_armed = signal_for(&rows, &format!("head:armed:{}", arm_two.arm_id)).clone();
    assert_head_signal_body(&head_armed, "in_progress", None, None);
    deliver_head(
        &store,
        &work,
        head_armed.action_id.as_deref().unwrap(),
        &head_armed.change,
        &head_armed.marker,
        &head_armed.body,
    );

    // Reverting to head-1 refreshes the status class only; the shared head
    // comment still renders head-2 in-progress from its delivered row.
    observe_head(&store, &work, "head-1");
    let rows = signals(&store, &work);
    let latest_head = rows
        .iter()
        .rev()
        .find(|row| row.artifact.starts_with("head:") && row.state != SignalStatus::Superseded)
        .expect("latest head-class row");
    assert_eq!(latest_head.head, rev("head-2"));
    assert_head_signal_body(latest_head, "in_progress", None, None);

    // The duplicate head-1 verdict re-seal must resettle the shared head
    // comment even though head-1's own head rows are not in-progress.
    seal_review(&store, &work, "head-1", &[]);
    let rows = signals(&store, &work);
    let resettled = rows
        .iter()
        .rev()
        .find(|row| {
            row.artifact
                .starts_with(&format!("head:settled:{}:", publication.publication_id))
        })
        .expect("cross-head in-progress head comment re-settles for head-1");
    assert_eq!(
        resettled.artifact,
        format!("head:settled:{}:2", publication.publication_id)
    );
    assert_eq!(resettled.head, rev("head-1"));
    assert_eq!(resettled.state, SignalStatus::Pending);
    assert_head_signal_body(resettled, "reviewed", Some(0), None);
}

#[test]
fn advisory_head_intents_are_not_settlement_blocking_actions() {
    let store = store();
    let (work, _execution) = submit(&store, "sig-head-advisory-blocking");
    grant_comment_write(&store);
    let arm = arm(&store, &work, "head-1");

    let rows = signals(&store, &work);
    let head = signal_for(&rows, &format!("head:armed:{}", arm.arm_id));
    let head_action = head.action_id.clone().expect("head vehicle minted");
    let lifecycle_action = signal_for(&rows, "armed")
        .action_id
        .clone()
        .expect("required lifecycle vehicle minted");

    // While the head intent is Pending under a live writable Execution,
    // it must not enter the settlement-blocking action set; the
    // publication-role lifecycle action still does.
    let blocking = store
        .transact(|tx| workloop_core::projection::settlement_blocking_actions(tx, &work))
        .unwrap();
    assert!(
        !blocking.contains(&head_action),
        "pending advisory head intent must not block settlement: {blocking:?}"
    );
    assert!(
        blocking.contains(&lifecycle_action),
        "required publication-role intent still blocks settlement: {blocking:?}"
    );

    // An unknown advisory head write may have landed at the host and
    // stays reconcilable, but it never defers the terminal settle.
    emit(
        &store,
        &work,
        ObservationFact::HostActionResult {
            action_id: head_action.clone(),
            authenticated_actor: Some(reviewer()),
            status: HostActionStatus::Unknown {
                reason: "transport lost".into(),
            },
            effects: vec![],
        },
    );
    let blocking = store
        .transact(|tx| workloop_core::projection::settlement_blocking_actions(tx, &work))
        .unwrap();
    assert!(
        !blocking.contains(&head_action),
        "unknown advisory head intent must not block settlement: {blocking:?}"
    );
    assert!(
        blocking.contains(&lifecycle_action),
        "required publication-role intent still blocks settlement: {blocking:?}"
    );
}

#[test]
fn legacy_publication_head_intent_is_not_settlement_blocking() {
    let store = store();
    let mut legacy = config();
    legacy.host.actors = vec![RoleBinding {
        role: ActorRole::Publication,
        actor: publisher(),
        credential_ref: CredentialRef::trusted("cred-publication"),
    }];
    let (work, _execution) = submit_with(&store, &legacy, "sig-head-legacy-blocking");
    grant_comment_write(&store);
    let arm = arm(&store, &work, "head-1");

    let rows = signals(&store, &work);
    let head = signal_for(&rows, &format!("head:armed:{}", arm.arm_id));
    let head_intent = intent(&store, head.action_id.as_deref().unwrap());
    assert_eq!(
        head_intent.role,
        ActorRole::Publication,
        "legacy binding mints the head signal under Publication fallback"
    );
    let head_action = head.action_id.clone().expect("head vehicle minted");
    let lifecycle_action = signal_for(&rows, "armed")
        .action_id
        .clone()
        .expect("required lifecycle vehicle minted");

    let blocking = store
        .transact(|tx| workloop_core::projection::settlement_blocking_actions(tx, &work))
        .unwrap();
    assert!(
        !blocking.contains(&head_action),
        "legacy pending head intent must not block settlement: {blocking:?}"
    );
    assert!(blocking.contains(&lifecycle_action), "{blocking:?}");

    emit(
        &store,
        &work,
        ObservationFact::HostActionResult {
            action_id: head_action.clone(),
            authenticated_actor: Some(publisher()),
            status: HostActionStatus::Unknown {
                reason: "transport lost".into(),
            },
            effects: vec![],
        },
    );
    let blocking = store
        .transact(|tx| workloop_core::projection::settlement_blocking_actions(tx, &work))
        .unwrap();
    assert!(
        !blocking.contains(&head_action),
        "legacy unknown head intent must not block settlement: {blocking:?}"
    );
    assert!(blocking.contains(&lifecycle_action), "{blocking:?}");
}

#[test]
fn legacy_failed_head_signal_records_advisory_warning_without_pause() {
    let store = store();
    let mut legacy = config();
    legacy.host.actors = vec![RoleBinding {
        role: ActorRole::Publication,
        actor: publisher(),
        credential_ref: CredentialRef::trusted("cred-publication"),
    }];
    let (work, execution) = submit_with(&store, &legacy, "sig-head-legacy-warning");
    grant_comment_write(&store);
    let arm = arm(&store, &work, "head-1");
    let rows = signals(&store, &work);
    let head = signal_for(&rows, &format!("head:armed:{}", arm.arm_id));
    let head_action = head.action_id.clone().expect("head vehicle minted");

    let from = store
        .transact(|tx| Ok(tx.execution(&execution)?.unwrap().state))
        .unwrap();
    if from != ExecutionState::Waiting {
        set_execution_state(&store, &execution, from, ExecutionState::Waiting);
    }
    fail_delivery_as(
        &store,
        &work,
        &head_action,
        publisher(),
        "the stage effect was denied or the actor was ineligible",
    );
    let decisions = store.transact(|tx| tx.recovery_decisions(&work)).unwrap();
    assert!(
        decisions
            .iter()
            .any(|d| d.classification == "review_side_effect_warning"),
        "legacy head failure takes the advisory warning path: {decisions:?}"
    );
    assert!(
        !decisions
            .iter()
            .any(|d| d.classification.contains("denied")),
        "legacy head failure never pauses with an authorization verdict: {decisions:?}"
    );
    let state = store
        .transact(|tx| Ok(tx.execution(&execution)?.unwrap().state))
        .unwrap();
    assert_ne!(
        state,
        ExecutionState::Paused,
        "advisory failure never pauses the lane"
    );
}

#[test]
fn legacy_failed_head_signal_stale_refusal_does_not_pause() {
    let store = store();
    let mut legacy = config();
    legacy.host.actors = vec![RoleBinding {
        role: ActorRole::Publication,
        actor: publisher(),
        credential_ref: CredentialRef::trusted("cred-publication"),
    }];
    let (work, execution) = submit_with(&store, &legacy, "sig-head-legacy-stale");
    grant_comment_write(&store);
    let arm = arm(&store, &work, "head-1");
    let rows = signals(&store, &work);
    let head = signal_for(&rows, &format!("head:armed:{}", arm.arm_id));
    let head_action = head.action_id.clone().expect("head vehicle minted");
    assert_eq!(
        intent(&store, &head_action).role,
        ActorRole::Publication,
        "legacy binding mints the head signal under Publication fallback"
    );

    let from = store
        .transact(|tx| Ok(tx.execution(&execution)?.unwrap().state))
        .unwrap();
    if from != ExecutionState::Waiting {
        set_execution_state(&store, &execution, from, ExecutionState::Waiting);
    }
    fail_delivery_as(
        &store,
        &work,
        &head_action,
        publisher(),
        "expected head moved",
    );
    let decisions = store.transact(|tx| tx.recovery_decisions(&work)).unwrap();
    assert!(
        decisions
            .iter()
            .any(|d| d.classification == "review_side_effect_warning"),
        "legacy head refusal takes the advisory warning path: {decisions:?}"
    );
    assert!(
        !decisions
            .iter()
            .any(|d| d.classification.contains("refused")),
        "legacy head refusal never pauses as a required lane effect: {decisions:?}"
    );
    let state = store
        .transact(|tx| Ok(tx.execution(&execution)?.unwrap().state))
        .unwrap();
    assert_ne!(
        state,
        ExecutionState::Paused,
        "advisory head refusal never pauses the lane"
    );
}

#[test]
fn failed_advisory_head_signal_does_not_hold_the_terminal_settle() {
    let store = store();
    let mut cfg = config();
    cfg.budget.max_invocations = 1;
    let (work, execution) = submit_with(&store, &cfg, "sig-head-advisory-settle");
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &cfg, &execution, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    grant_comment_write(&store);
    seal_review(&store, &work, "head-1", &[]);

    // Deliver every non-advisory obligation (publication + status +
    // append-only lifecycle), leaving only the failed review-authored
    // head signal pending.
    let publication = store
        .transact(|tx| tx.publications_for_work(&work))
        .unwrap()
        .remove(0);
    deliver_review(
        &store,
        &work,
        publication.action_id.as_deref().unwrap(),
        &publication.change,
        &publication.head,
        &publication.body,
    );
    let status_row = settled_status_for(&signals(&store, &work), &rev("head-1")).clone();
    deliver(
        &store,
        &work,
        status_row.action_id.as_deref().unwrap(),
        &status_row.change,
        &status_row.marker,
        &status_row.body,
    );
    let settled = signal_for(&signals(&store, &work), "settled").clone();
    deliver(
        &store,
        &work,
        settled.action_id.as_deref().unwrap(),
        &settled.change,
        &settled.marker,
        &settled.body,
    );
    let head = settled_head_for(&signals(&store, &work), &rev("head-1")).clone();
    fail_signal_delivery(&store, &work, &head, "rate limited");
    let failed_head = settled_head_for(&signals(&store, &work), &rev("head-1")).clone();
    assert_eq!(failed_head.state, SignalStatus::Pending);
    assert!(failed_head.action_id.is_none());

    let from = store
        .transact(|tx| Ok(tx.execution(&execution)?.unwrap().state))
        .unwrap();
    set_execution_state(&store, &execution, from, ExecutionState::Paused);
    store
        .transact(|tx| {
            tx.apply(&Effect::ReleaseSlot {
                execution_id: execution.clone(),
            })
        })
        .unwrap();
    let decision = handle_command(
        &store,
        &cfg,
        &command(
            "sig-head-advisory-resume",
            CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: work.clone(),
                expected_work_version: work_version(&store, &work),
                execution_id: execution.clone(),
            },
        ),
        NOW,
    )
    .unwrap();
    assert!(
        matches!(decision, CommandDecision::Accepted { .. }),
        "a failed advisory head signal never defers the terminal settle: {decision:?}"
    );
    assert!(
        !store
            .transact(|tx| tx.deferrals())
            .unwrap()
            .iter()
            .any(|d| d.execution_id == execution && d.reason == "outbox_reconciliation")
    );
    let execution_state = store
        .transact(|tx| Ok(tx.execution(&execution)?.unwrap().state))
        .unwrap();
    assert_eq!(execution_state, ExecutionState::Failed);
    assert_eq!(
        settled_head_for(&signals(&store, &work), &rev("head-1")).state,
        SignalStatus::Pending,
        "the advisory head row stays pending and queryable"
    );
}

#[test]
fn failed_shadow_review_head_vehicle_reissues_with_stored_body() {
    let store = store();
    let (work, _) = submit(&store, "sig-head-retry");
    grant_comment_write(&store);
    seal_review(&store, &work, "head-1", &[]);

    let original = settled_head_for(&signals(&store, &work), &rev("head-1")).clone();
    let original_vehicle = original.action_id.clone().expect("initial head vehicle");
    fail_signal_delivery(&store, &work, &original, "rate limited");

    let failed = settled_head_for(&signals(&store, &work), &rev("head-1")).clone();
    assert_eq!(failed.state, SignalStatus::Pending);
    assert_eq!(failed.body, original.body);
    assert!(failed.action_id.is_none());

    let report = service(&store, Some(&work));
    assert_eq!(report.reissued, 1, "{report:?}");
    let reissued = settled_head_for(&signals(&store, &work), &rev("head-1")).clone();
    assert_eq!(reissued.body, original.body, "retry reuses stored bytes");
    assert_eq!(reissued.attempts, 2);
    let new_vehicle = reissued.action_id.clone().expect("reissued head vehicle");
    assert_ne!(new_vehicle, original_vehicle);
    let reissued_intent = intent(&store, &new_vehicle);
    assert_eq!(reissued_intent.role, ActorRole::Review);
    assert_eq!(reissued_intent.actor, reviewer());
}

#[test]
fn status_and_head_upsert_classes_supersede_only_within_class() {
    let store = store();
    let (work, execution) = submit(&store, "sig-head-classes");
    grant_comment_write(&store);
    let arm = arm(&store, &work, "head-1");
    let request_id = arm.armed_request_id.clone().unwrap();
    insert_invocation(
        &store,
        &execution,
        "inv-classes",
        &request_id,
        InvocationRole::Review,
        InvocationState::Prepared,
    );
    emit_scoped(
        &store,
        &work,
        &execution,
        ObservationFact::ProcessState {
            invocation_id: InvocationId("inv-classes".into()),
            process_identity: "pid:7".into(),
            state: ProcessStateFact::Running,
            exit_code: None,
        },
    );

    let rows = signals(&store, &work);
    // The armed status/head rows supersede within their own class; the
    // append-only armed lifecycle row stays pending.
    assert_eq!(signal_for(&rows, "armed").state, SignalStatus::Pending);
    assert_eq!(signal_for(&rows, "running").state, SignalStatus::Pending);
    assert_eq!(
        signal_for(&rows, "status:armed").state,
        SignalStatus::Superseded
    );
    assert_eq!(
        signal_for(&rows, "head:armed").state,
        SignalStatus::Superseded
    );
    assert_eq!(
        signal_for(&rows, "status:running").state,
        SignalStatus::Pending
    );
    assert_eq!(
        signal_for(&rows, "head:running").state,
        SignalStatus::Pending
    );
    assert_eq!(
        rows.iter()
            .filter(|row| row.artifact.starts_with("status:") && row.state == SignalStatus::Pending)
            .count(),
        1,
        "{rows:?}"
    );
    assert_eq!(
        rows.iter()
            .filter(|row| row.artifact.starts_with("head:") && row.state == SignalStatus::Pending)
            .count(),
        1,
        "{rows:?}"
    );
}
