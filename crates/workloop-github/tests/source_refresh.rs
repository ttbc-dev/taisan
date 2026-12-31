//! Source-refresh and bounded-outbox contract for the loop's phase 1
//! and phase 4 drivers: heads are read (never invented), a movement is
//! ingested once, an unchanged head is a no-op, and the outbox stops at
//! the per-tick bound reporting the untouched remainder.

use std::collections::BTreeSet;

use workloop_core::command::*;
use workloop_core::domain::*;
use workloop_core::identity::*;
use workloop_core::observation::*;
use workloop_core::store::*;
use workloop_core::work::{
    HostTemplate, WorkloopConfig, admit_queued, dispatch_once, handle_command,
};
use workloop_github::adapter::GitHubAdapter;
use workloop_github::api::DeadlineCut;
use workloop_github::fixture::FixtureGithub;
use workloop_store::sqlite::SqliteStore;

mod support;

use support::InMemoryGitHub;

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

fn rev(object: &str) -> CommitRevision {
    CommitRevision::new(repo(), object).unwrap()
}

fn change_ref(id: &str) -> ChangeRequestRef {
    ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted(id),
        display_number: None,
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
                intent: format!("intent-{key}"),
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
        panic!("submit {key}: {d:?}")
    };
    (work_id.unwrap(), execution_id)
}

fn admit(store: &SqliteStore, execution_id: &ExecutionId) {
    store
        .transact(|tx| admit_queued(tx, &config(), execution_id, NOW).map(|_| ()))
        .unwrap();
}

fn issue(number: u64) -> IssueRef {
    IssueRef {
        repository: repo(),
        issue: IssueId::trusted(format!("issue-{number}")),
        display_number: Some(number),
    }
}

fn source(number: u64, revision: &str, digest: &str) -> SourceSnapshot {
    SourceSnapshot {
        issue: issue(number),
        source_revision: revision.into(),
        content_digest: digest.into(),
    }
}

fn config_with_issue_read() -> WorkloopConfig {
    let mut c = config();
    c.declared_capabilities.insert(HostCapability::IssueRead);
    c
}

fn submit_with_sources(
    store: &SqliteStore,
    key: &str,
    sources: Vec<SourceSnapshot>,
) -> (WorkId, ExecutionId) {
    let d = handle_command(
        store,
        &config_with_issue_read(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "op".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: key.into(),
            body: CommandBody::Submit {
                intent: format!("intent-{key}"),
                sources,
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
        panic!("submit {key}: {d:?}")
    };
    (work_id.unwrap(), execution_id)
}

fn gate_of(store: &SqliteStore, work_id: &WorkId) -> SourceGate {
    store
        .transact(|tx| Ok(tx.work(work_id)?.unwrap().source_gate))
        .unwrap()
}

fn execution_of(store: &SqliteStore, execution_id: &ExecutionId) -> Execution {
    store
        .transact(|tx| tx.execution(execution_id))
        .unwrap()
        .unwrap()
}

fn issue_observations(store: &SqliteStore, work_id: &WorkId) -> Vec<(String, String, IssueState)> {
    store
        .transact(|tx| tx.observations_for_work(work_id))
        .unwrap()
        .into_iter()
        .filter_map(|o| match o.fact {
            ObservationFact::Issue {
                source_revision,
                content_digest,
                state,
                ..
            } => Some((source_revision, content_digest, state)),
            _ => None,
        })
        .collect()
}

fn queue_intent(store: &SqliteStore, work_id: &WorkId, action: HostAction) {
    store
        .transact(|tx| {
            let action_id = tx.alloc_id("act")?;
            let created_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id,
                    work_id: work_id.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: publisher(),
                    action,
                    payload_digest: "digest".into(),
                    status: HostActionStatus::Pending,
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq,
                },
            })?;
            Ok(())
        })
        .unwrap();
}

fn queue_open_change(store: &SqliteStore, work_id: &WorkId) {
    queue_intent(
        store,
        work_id,
        HostAction::OpenChangeRequest {
            source_branch: format!("work/{}", work_id.0),
            target_branch: "main".into(),
            title: "t".into(),
            body: String::new(),
        },
    );
}

fn change_head_observations(store: &SqliteStore, work_id: &WorkId) -> Vec<String> {
    store
        .transact(|tx| tx.observations_for_work(work_id))
        .unwrap()
        .into_iter()
        .filter_map(|o| match o.fact {
            ObservationFact::ChangeHead { head, .. } => Some(head.object),
            _ => None,
        })
        .collect()
}

/// Two admitted Works, each with one applied change request.
fn two_changes() -> (SqliteStore, FixtureGithub, WorkId, WorkId) {
    let store = SqliteStore::in_memory(4).unwrap();
    let (w1, e1) = submit(&store, "k-1");
    let (w2, e2) = submit(&store, "k-2");
    admit(&store, &e1);
    admit(&store, &e2);
    queue_open_change(&store, &w1);
    queue_open_change(&store, &w2);
    let mut gh = FixtureGithub::new();
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    (store, gh, w1, w2)
}

#[test]
fn refresh_ingests_a_moved_head_once_and_a_matching_head_is_a_noop() {
    let (store, mut gh, w1, _) = two_changes();
    let before = change_head_observations(&store, &w1);
    assert_eq!(before.len(), 1, "the outbox recorded the opening head");

    // The synthetic remote moves; the read-back records the moved head
    // under the Work that owns the change plus each pair's first
    // target-branch observation.
    gh.set_head("cr-1", "sha-moved");
    let report = gh
        .refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert_eq!(
        report.ingested, 2,
        "the moved head and the first BranchState observations are poll facts"
    );
    assert_eq!(report.deferred, Vec::<String>::new());
    let after = change_head_observations(&store, &w1);
    assert_eq!(after.len(), 2);
    assert_eq!(after.last().unwrap(), "sha-moved");

    // A re-read with no movement ingests nothing — a restart re-entering
    // phase order observes the same facts.
    let again = gh
        .refresh_sources(&store, &config(), &mut || NOW + 1, None, None)
        .unwrap();
    assert_eq!(again.ingested, 0);
    assert_eq!(again.unchanged, 2, "both known changes match their records");
    assert_eq!(change_head_observations(&store, &w1).len(), 2);
}

/// A declared source with no authoritative read yet defers admission;
/// the first matching read flips the gate and dispatch proceeds — the
/// whole "submit → refresh → admit" wiring in one pass.
#[test]
fn a_matching_source_read_unblocks_dispatch() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = submit_with_sources(&store, "k-src", vec![source(9, "rev-1", "d-1")]);
    assert_eq!(gate_of(&store, &w), SourceGate::NeedsCheck);
    // NeedsCheck: dispatch owes a source read and records the deferral.
    store
        .transact(|tx| dispatch_once(tx, &config_with_issue_read(), NOW).map(|_| ()))
        .unwrap();
    assert_eq!(execution_of(&store, &e).state, ExecutionState::Queued);

    let mut gh = FixtureGithub::new();
    gh.set_issue(&issue(9), "rev-1", "d-1", IssueState::Open);
    let report = gh
        .refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert_eq!(report.ingested, 1);
    assert_eq!(gate_of(&store, &w), SourceGate::Matches);
    store
        .transact(|tx| dispatch_once(tx, &config_with_issue_read(), NOW).map(|_| ()))
        .unwrap();
    assert_eq!(
        execution_of(&store, &e).state,
        ExecutionState::Ready,
        "the matched source read unblocks admission"
    );
}

/// A Work admitted through the selector proposal path — its
/// `SourceSnapshot` bound by `submit_command` — crosses the source gate
/// when the authoritative re-read recomputes the same canonical digest
/// at the same revision, and still holds when the read differs. Both
/// sides of the gate share `issue_content_digest`, and admission
/// canonicalizes the host instance, so a selector-bound identity and an
/// installation-bound identity for the same Issue coincide.
#[test]
fn a_selector_admitted_work_crosses_the_gate_on_a_matching_read() {
    let store = SqliteStore::in_memory(1).unwrap();
    let issue = IssueRef {
        repository: RepositoryRef::new(
            HostInstanceId::trusted("github.com"),
            RepositoryId::trusted("owner/repo"),
        ),
        issue: IssueId::trusted("45"),
        display_number: Some(45),
    };
    let digest = workloop_selector::issue_content_digest("a title", "a body");
    let proposal = workloop_selector::Proposal {
        key: "prop-1".into(),
        selector: AdapterId::trusted("public-issue-selector"),
        selector_version: 1,
        policy_revision: 1,
        sources: vec![workloop_selector::SourceBinding {
            issue: issue.clone(),
            revision: "rev-1".into(),
            content_digest: digest.clone(),
        }],
        task: workloop_selector::TaskInput {
            intent: "selector task".into(),
            constraints: vec![],
            verification_argv: vec![],
            additional_verification_argv: vec![],
            verification_writable_paths: vec![],
        },
        required_permissions: vec![],
        provenance: workloop_selector::Provenance::default(),
    };
    let request = workloop_selector::admission::submit_command(
        &proposal,
        Actor {
            kind: ActorKind::Human,
            external_id: "op".into(),
        },
    );
    let d = handle_command(&store, &config_with_issue_read(), &request, NOW).unwrap();
    let CommandDecision::Accepted {
        work_id: Some(w),
        effect: CommandEffect::WorkCreated { execution_id: e },
        ..
    } = d
    else {
        panic!("selector submit: {d:?}")
    };

    // The bridge-side re-read computes the same canonical digest for an
    // unchanged Issue: the gate matches and dispatch proceeds.
    let mut gh = FixtureGithub::new();
    gh.set_issue(&issue, "rev-1", &digest, IssueState::Open);
    gh.refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert_eq!(gate_of(&store, &w), SourceGate::Matches);
    store
        .transact(|tx| dispatch_once(tx, &config_with_issue_read(), NOW).map(|_| ()))
        .unwrap();
    assert_eq!(execution_of(&store, &e).state, ExecutionState::Ready);

    // A genuinely changed read still fails closed.
    gh.set_issue(&issue, "rev-2", "changed-digest", IssueState::Open);
    gh.refresh_sources(&store, &config(), &mut || NOW + 1, None, None)
        .unwrap();
    assert_eq!(gate_of(&store, &w), SourceGate::Changed);
}

/// Endpoint and bare-host spellings of one host instance share a single
/// source claim: admission canonicalizes the host, so a selector-style
/// `https://api.github.com` source and an installation-style
/// `github.com` source for the same Issue collide instead of producing
/// two Works.
#[test]
fn endpoint_and_bare_host_spellings_share_one_source_claim() {
    let store = SqliteStore::in_memory(4).unwrap();
    let make = |host: &str| SourceSnapshot {
        issue: IssueRef {
            repository: RepositoryRef::new(
                HostInstanceId::trusted(host),
                RepositoryId::trusted("owner/repo"),
            ),
            issue: IssueId::trusted("45"),
            display_number: Some(45),
        },
        source_revision: "rev-1".into(),
        content_digest: "d".into(),
    };
    submit_with_sources(&store, "k-ep", vec![make("https://api.github.com")]);

    let d = handle_command(
        &store,
        &config_with_issue_read(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "op".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "k-bare".into(),
            body: CommandBody::Submit {
                intent: "bare-host submit".into(),
                sources: vec![make("github.com")],
                constraints: vec![],
                verification_argv: vec![],
                verification_writable_paths: vec![],
            },
        },
        NOW,
    )
    .unwrap();
    match d {
        CommandDecision::Rejected { reason, .. } => {
            assert_eq!(reason, RejectionCode::Ineligible);
        }
        other => panic!("expected Ineligible rejection, got {other:?}"),
    }
}

/// A changed read holds dispatch: the queued Execution pauses for
/// reapproval instead of being admitted on a stale spec.
#[test]
fn a_changed_source_read_holds_dispatch() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = submit_with_sources(&store, "k-changed", vec![source(9, "rev-1", "d-1")]);
    let mut gh = FixtureGithub::new();
    gh.set_issue(&issue(9), "rev-2", "d-2", IssueState::Open);
    let report = gh
        .refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert_eq!(report.ingested, 1);
    assert_eq!(gate_of(&store, &w), SourceGate::Changed);
    store
        .transact(|tx| dispatch_once(tx, &config_with_issue_read(), NOW).map(|_| ()))
        .unwrap();
    let execution = execution_of(&store, &e);
    assert_eq!(
        execution.state,
        ExecutionState::Paused,
        "a changed source holds the queued Execution for repair, never admits it"
    );
    assert_eq!(
        execution.repair_prerequisites,
        vec![RepairPrerequisite::SpecReapproval]
    );
}

/// A read the host cannot complete is `unavailable`, never "unchanged":
/// the queued Execution holds for a fresh matching read.
#[test]
fn an_unavailable_source_read_holds_dispatch() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = submit_with_sources(&store, "k-unavail", vec![source(9, "rev-1", "d-1")]);
    // No fixture row for the declared issue: the remote cannot answer.
    let gh = FixtureGithub::new();
    let report = gh
        .refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert_eq!(report.ingested, 1, "the failed read is recorded");
    assert_eq!(
        issue_observations(&store, &w).last(),
        Some(&("".to_string(), "".to_string(), IssueState::Unavailable)),
        "unavailable is a recorded read, not an absence"
    );
    assert_eq!(gate_of(&store, &w), SourceGate::Unavailable);
    store
        .transact(|tx| dispatch_once(tx, &config_with_issue_read(), NOW).map(|_| ()))
        .unwrap();
    let execution = execution_of(&store, &e);
    assert_eq!(execution.state, ExecutionState::Paused);
    assert_eq!(
        execution.repair_prerequisites,
        vec![RepairPrerequisite::SourceRead]
    );
}

/// A closed source is a changed source: the snapshot it was approved
/// under no longer describes the remote.
#[test]
fn a_closed_source_counts_as_changed() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = submit_with_sources(&store, "k-closed", vec![source(9, "rev-1", "d-1")]);
    let mut gh = FixtureGithub::new();
    gh.set_issue(&issue(9), "rev-1", "d-1", IssueState::Closed);
    gh.refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert_eq!(gate_of(&store, &w), SourceGate::Changed);
    assert_eq!(execution_of(&store, &e).state, ExecutionState::Paused);
}

/// #703: `source_revision` is the host's read token — it moves on any
/// remote activity, including activity nothing in the spec covers. The
/// gate matches on spec-relevant content (the canonical digest), so a
/// token move with an identical digest is recorded evidence of a
/// re-read, never spec invalidation.
#[test]
fn a_same_digest_read_with_moved_revision_stays_matching() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = submit_with_sources(&store, "k-drift", vec![source(9, "rev-1", "d-1")]);
    let mut gh = FixtureGithub::new();
    gh.set_issue(&issue(9), "rev-1", "d-1", IssueState::Open);
    gh.refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert_eq!(gate_of(&store, &w), SourceGate::Matches);
    store
        .transact(|tx| dispatch_once(tx, &config_with_issue_read(), NOW).map(|_| ()))
        .unwrap();
    assert_eq!(execution_of(&store, &e).state, ExecutionState::Ready);

    // The remote's token moves — a label, a cross-reference, a comment —
    // while the spec's content recomputes to the recorded digest.
    gh.set_issue(&issue(9), "rev-2", "d-1", IssueState::Open);
    let report = gh
        .refresh_sources(&store, &config(), &mut || NOW + 1, None, None)
        .unwrap();
    assert_eq!(
        report.ingested, 1,
        "the drift read is still recorded evidence"
    );
    assert_eq!(gate_of(&store, &w), SourceGate::Matches);
    assert_eq!(
        execution_of(&store, &e).state,
        ExecutionState::Ready,
        "content-identical token drift must not pause the admitted work"
    );
    assert_eq!(
        issue_observations(&store, &w).last(),
        Some(&("rev-2".to_string(), "d-1".to_string(), IssueState::Open)),
        "the moved token lands in the log — the gate ignores it, the log does not"
    );
}

/// #703: the same drift cannot pause work the lane already admitted —
/// a Waiting execution whose source token moved under the lane's own
/// open change request (the cross-reference bump the issue reports)
/// stays waiting.
#[test]
fn a_waiting_execution_survives_same_digest_revision_drift() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = submit_with_sources(&store, "k-wait", vec![source(9, "rev-1", "d-1")]);
    let mut gh = FixtureGithub::new();
    gh.set_issue(&issue(9), "rev-1", "d-1", IssueState::Open);
    gh.refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    // The lane opened its change request — the remote activity #703
    // reports is the cross-reference moving the source's token.
    queue_open_change(&store, &w);
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    store
        .transact(|tx| {
            let mut execution = tx.execution(&e)?.unwrap();
            execution.state = ExecutionState::Waiting;
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: ExecutionState::Queued,
            })
        })
        .unwrap();

    gh.set_issue(&issue(9), "rev-2", "d-1", IssueState::Open);
    gh.refresh_sources(&store, &config(), &mut || NOW + 1, None, None)
        .unwrap();
    assert_eq!(gate_of(&store, &w), SourceGate::Matches);
    let execution = execution_of(&store, &e);
    assert_eq!(
        execution.state,
        ExecutionState::Waiting,
        "token drift on the lane's own activity must not pause the work"
    );
    assert!(execution.repair_prerequisites.is_empty());
}

/// #703: a Work paused under the revision-compare rule — its recorded
/// `Changed` predating the digest-based gate — re-derives on the next
/// refresh pass even though the fresh read is byte-identical to the
/// recorded fact: an unchanged reread ingests nothing but still
/// re-evaluates the gate. Once the gate holds `Matches` again the
/// recorded `SpecReapproval` prerequisite no longer blocks `resume` —
/// the paused work is rescuable, not a dead end (the VPS w-126 shape).
#[test]
fn an_unchanged_reread_reaffirms_the_gate_and_rescues_the_pause() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = submit_with_sources(&store, "k-rescue", vec![source(9, "rev-1", "d-1")]);
    let mut gh = FixtureGithub::new();
    gh.set_issue(&issue(9), "rev-2", "d-1", IssueState::Open);
    gh.refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert_eq!(gate_of(&store, &w), SourceGate::Matches);

    // Record the pre-upgrade state: gate Changed, Execution paused for
    // SpecReapproval — while `(rev-2, d-1, Open)` is already the latest
    // recorded read, so the next refresh dedupes it.
    store
        .transact(|tx| {
            let mut work = tx.work(&w)?.unwrap();
            let expected = work.version;
            work.source_gate = SourceGate::Changed;
            tx.apply(&Effect::UpdateWork { work, expected })?;
            let mut execution = tx.execution(&e)?.unwrap();
            execution.state = ExecutionState::Paused;
            execution.repair_prerequisites = vec![RepairPrerequisite::SpecReapproval];
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: ExecutionState::Queued,
            })
        })
        .unwrap();

    // While the recorded gate still says Changed the pause holds.
    let version = store
        .transact(|tx| Ok(tx.work(&w)?.unwrap().version))
        .unwrap();
    let held = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "op".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "k-rescue-held".into(),
            body: CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: w.clone(),
                expected_work_version: version,
                execution_id: e.clone(),
            },
        },
        NOW,
    )
    .unwrap();
    match held {
        CommandDecision::Rejected { reason, .. } => {
            assert_eq!(reason, RejectionCode::Ineligible);
        }
        other => panic!("resume while the gate is Changed: {other:?}"),
    }

    // The identical reread records nothing, but the read still
    // re-evaluates the recorded gate: the pre-upgrade `Changed`
    // re-derives to `Matches` instead of sticking until the remote
    // happens to move again.
    let report = gh
        .refresh_sources(&store, &config(), &mut || NOW + 1, None, None)
        .unwrap();
    assert_eq!(report.ingested, 0, "the identical reread records nothing");
    assert_eq!(report.unchanged, 1);
    assert_eq!(
        gate_of(&store, &w),
        SourceGate::Matches,
        "the reaffirmed gate releases the stale Changed"
    );

    let version = store
        .transact(|tx| Ok(tx.work(&w)?.unwrap().version))
        .unwrap();
    let d = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "op".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "k-rescue-go".into(),
            body: CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: w.clone(),
                expected_work_version: version,
                execution_id: e.clone(),
            },
        },
        NOW,
    )
    .unwrap();
    match d {
        CommandDecision::Accepted { .. } => {}
        other => panic!("resume after the gate recovered: {other:?}"),
    }
    let execution = execution_of(&store, &e);
    assert_eq!(execution.state, ExecutionState::Queued);
    assert!(execution.repair_prerequisites.is_empty());
}

/// #703 companion: a paused SpecReapproval work whose gate is still
/// `Changed` — the recorded read's digest genuinely differs from the
/// spec's — stays held: the reaffirm path never rewrites a real
/// content move into a match.
#[test]
fn a_real_content_move_keeps_the_pause_held() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = submit_with_sources(&store, "k-held", vec![source(9, "rev-1", "d-1")]);
    let mut gh = FixtureGithub::new();
    gh.set_issue(&issue(9), "rev-2", "d-2", IssueState::Open);
    gh.refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert_eq!(gate_of(&store, &w), SourceGate::Changed);
    assert_eq!(
        execution_of(&store, &e).repair_prerequisites,
        vec![RepairPrerequisite::SpecReapproval]
    );

    // A deduped identical reread reaffirms Changed, and resume refuses.
    let report = gh
        .refresh_sources(&store, &config(), &mut || NOW + 1, None, None)
        .unwrap();
    assert_eq!(report.ingested, 0);
    assert_eq!(report.unchanged, 1);
    assert_eq!(gate_of(&store, &w), SourceGate::Changed);

    let version = store
        .transact(|tx| Ok(tx.work(&w)?.unwrap().version))
        .unwrap();
    let d = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "op".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "k-held-resume".into(),
            body: CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: w,
                expected_work_version: version,
                execution_id: e.clone(),
            },
        },
        NOW,
    )
    .unwrap();
    match d {
        CommandDecision::Rejected { reason, .. } => {
            assert_eq!(reason, RejectionCode::Ineligible);
        }
        other => panic!("resume under a real content move: {other:?}"),
    }
    assert_eq!(execution_of(&store, &e).state, ExecutionState::Paused);
}

/// #703 review finding: with two declared sources a benign token drift
/// on one neither rescues nor masks a real content move on the other —
/// the gate fold keeps the strictest contributor and the queued work
/// pauses for `SpecReapproval`.
#[test]
fn a_digest_move_in_one_source_still_pauses_with_a_drifted_sibling() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = submit_with_sources(
        &store,
        "k-mixed",
        vec![source(9, "rev-1", "d-1"), source(10, "rev-a", "d-a")],
    );
    let mut gh = FixtureGithub::new();
    // Issue 9: bare token drift — same digest, moved revision.
    gh.set_issue(&issue(9), "rev-2", "d-1", IssueState::Open);
    // Issue 10: a real content move.
    gh.set_issue(&issue(10), "rev-b", "d-b", IssueState::Open);
    gh.refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert_eq!(
        gate_of(&store, &w),
        SourceGate::Changed,
        "the moved digest holds the gate even while the sibling merely drifted"
    );
    store
        .transact(|tx| dispatch_once(tx, &config_with_issue_read(), NOW).map(|_| ()))
        .unwrap();
    let execution = execution_of(&store, &e);
    assert_eq!(execution.state, ExecutionState::Paused);
    assert_eq!(
        execution.repair_prerequisites,
        vec![RepairPrerequisite::SpecReapproval]
    );
}

/// #703 review finding: `SpecReapproval` releases on a non-blocking
/// gate — `Matches` or `NotApplicable` alike, the same pair admission
/// treats as unblocked. A source-less Work pauses for SpecReapproval
/// only via the spec-unapproved path; once the spec is approved its
/// `NotApplicable` gate must not hold the pause forever.
#[test]
fn a_source_less_spec_reapproval_pause_releases_on_resume() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = submit(&store, "k-nosrc");
    assert_eq!(
        gate_of(&store, &w),
        SourceGate::NotApplicable,
        "a source-less work's gate is never Matches"
    );
    store
        .transact(|tx| {
            let mut execution = tx.execution(&e)?.unwrap();
            execution.state = ExecutionState::Paused;
            execution.repair_prerequisites = vec![RepairPrerequisite::SpecReapproval];
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: ExecutionState::Queued,
            })
        })
        .unwrap();

    let version = store
        .transact(|tx| Ok(tx.work(&w)?.unwrap().version))
        .unwrap();
    let d = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "op".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "k-nosrc-resume".into(),
            body: CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: w.clone(),
                expected_work_version: version,
                execution_id: e.clone(),
            },
        },
        NOW,
    )
    .unwrap();
    match d {
        CommandDecision::Accepted { .. } => {}
        other => panic!("resume with a non-blocking gate: {other:?}"),
    }
    let execution = execution_of(&store, &e);
    assert_eq!(execution.state, ExecutionState::Queued);
    assert!(execution.repair_prerequisites.is_empty());
}

/// #703 review finding: the `spec != approved_spec` arm of the
/// SpecReapproval release is scaffolding — no production path mutates
/// `work.spec` after admission today — but the hold it mirrors must
/// still block resume while the current spec is not the approved
/// revision, even with a clean gate.
#[test]
fn an_unapproved_spec_holds_resume_even_with_a_matching_gate() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = submit_with_sources(&store, "k-specdrift", vec![source(9, "rev-1", "d-1")]);
    let mut gh = FixtureGithub::new();
    gh.set_issue(&issue(9), "rev-1", "d-1", IssueState::Open);
    gh.refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert_eq!(gate_of(&store, &w), SourceGate::Matches);

    // spec 2 is recorded but never approved: approved_spec stays 1
    // while work.spec moves on — the condition pause_for_repair's
    // spec_unapproved arm would hold under.
    store
        .transact(|tx| {
            let mut work = tx.work(&w)?.unwrap();
            let expected = work.version;
            work.spec = 2;
            tx.apply(&Effect::UpdateWork { work, expected })?;
            let mut execution = tx.execution(&e)?.unwrap();
            execution.state = ExecutionState::Paused;
            execution.repair_prerequisites = vec![RepairPrerequisite::SpecReapproval];
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: ExecutionState::Queued,
            })
        })
        .unwrap();

    let version = store
        .transact(|tx| Ok(tx.work(&w)?.unwrap().version))
        .unwrap();
    let d = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: Actor {
                kind: ActorKind::Human,
                external_id: "op".into(),
            },
            origin: Origin("cli".into()),
            idempotency_key: "k-specdrift-resume".into(),
            body: CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: w.clone(),
                expected_work_version: version,
                execution_id: e.clone(),
            },
        },
        NOW,
    )
    .unwrap();
    match d {
        CommandDecision::Rejected { reason, .. } => {
            assert_eq!(reason, RejectionCode::Ineligible);
        }
        other => panic!("resume with an unapproved spec: {other:?}"),
    }
    assert_eq!(execution_of(&store, &e).state, ExecutionState::Paused);
}

/// The read-compare makes refresh idempotent: a re-read that matches the
/// recorded fact ingests nothing, so a restart re-entering phase order
/// is a no-op.
#[test]
fn an_identical_source_reread_is_a_noop() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, _e) = submit_with_sources(&store, "k-idem", vec![source(9, "rev-1", "d-1")]);
    let mut gh = FixtureGithub::new();
    gh.set_issue(&issue(9), "rev-1", "d-1", IssueState::Open);
    gh.refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    let again = gh
        .refresh_sources(&store, &config(), &mut || NOW + 1, None, None)
        .unwrap();
    assert_eq!(again.ingested, 0);
    assert_eq!(again.unchanged, 1);
    assert_eq!(
        issue_observations(&store, &w).len(),
        1,
        "one recorded read, not one per pass"
    );
}

/// Reads are scoped and deadline-bounded exactly like head reads.
#[test]
fn source_reads_are_scoped_and_deadline_bounded() {
    let store = SqliteStore::in_memory(4).unwrap();
    let (w1, _e1) = submit_with_sources(&store, "k-s1", vec![source(9, "rev-1", "d-1")]);
    let (w2, _e2) = submit_with_sources(&store, "k-s2", vec![source(10, "rev-a", "d-a")]);
    let mut gh = FixtureGithub::new();
    gh.set_issue(&issue(9), "rev-1", "d-1", IssueState::Open);
    gh.set_issue(&issue(10), "rev-a", "d-a", IssueState::Open);

    let scoped = gh
        .refresh_sources(&store, &config(), &mut || NOW, None, Some(&w1))
        .unwrap();
    assert_eq!(scoped.ingested, 1);
    assert_eq!(gate_of(&store, &w1), SourceGate::Matches);
    assert_eq!(
        gate_of(&store, &w2),
        SourceGate::NeedsCheck,
        "the out-of-scope Work's source was never read"
    );

    let late = gh
        .refresh_sources(&store, &config(), &mut || NOW, Some(NOW), None)
        .unwrap();
    assert_eq!(late.ingested, 0);
    // The remainder is named in service order — least-recently-
    // serviced first: the scoped pass's read stamps issue-9's cursor,
    // so the never-serviced issue-10 leads the next window.
    assert_eq!(
        late.deferred,
        vec![issue(10).to_string(), issue(9).to_string()],
        "both sources wait for the next pass in service order: the \
         never-serviced source leads the one the scoped pass just read (#809)"
    );
}

/// Only declared sources are read — remote activity nothing declared
/// is never ingested (R234).
#[test]
fn undeclared_remote_activity_is_never_ingested() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, _e) = submit_with_sources(&store, "k-decl", vec![source(9, "rev-1", "d-1")]);
    let mut gh = FixtureGithub::new();
    gh.set_issue(&issue(9), "rev-1", "d-1", IssueState::Open);
    // A source no Work declares: it must not be read into this
    // installation's facts.
    gh.set_issue(&issue(99), "rev-x", "d-x", IssueState::Open);
    let report = gh
        .refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert_eq!(report.ingested, 1, "only the declared source was read");
    assert_eq!(issue_observations(&store, &w).len(), 1);
}

#[test]
fn refresh_is_scoped_to_one_work() {
    let (store, mut gh, w1, w2) = two_changes();
    gh.set_head("cr-1", "sha-1");
    gh.set_head("cr-2", "sha-2");

    let report = gh
        .refresh_sources(&store, &config(), &mut || NOW, None, Some(&w1))
        .unwrap();
    assert_eq!(report.ingested, 1, "only the scoped Work's head moved here");
    assert_eq!(change_head_observations(&store, &w1).len(), 2);
    assert_eq!(
        change_head_observations(&store, &w2).len(),
        1,
        "the other Work's head was not read in this pass"
    );
}

/// Every change-bearing link attributes the change to its Work —
/// a recorded `ReviewPublished`/`ReplyPosted`/`ThreadResolved`/
/// `ReadyObserved` receipt or a pending intent carrying the change
/// counts, so a scoped refresh re-reads the head of a change the Work
/// touched through discussion/review effects alone.
#[test]
fn discussion_and_ready_links_attribute_their_change_to_the_work() {
    let store = SqliteStore::in_memory(4).unwrap();
    let (w, e) = submit(&store, "k-attr");
    admit(&store, &e);

    let mut gh = FixtureGithub::new();
    gh.set_change_head(&change_ref("cr-1"), "head-1", &publisher());
    gh.add_thread(&change_ref("cr-1"), "th-1");

    // The Work's only recorded links to cr-1 are the discussion/review
    // intents and their receipts — no UpdateChangeRequest intent and no
    // ChangeOpened/MetadataUpdated/CommentPosted effect anywhere.
    for action in [
        HostAction::PublishReviewFeedback {
            change: change_ref("cr-1"),
            head: rev("head-1"),
            body: "feedback".into(),
            inline_comments: Vec::new(),
        },
        HostAction::ReplyToThread {
            change: change_ref("cr-1"),
            thread_id: "th-1".into(),
            marker: "m".into(),
            body: "reply".into(),
        },
        HostAction::ResolveThread {
            change: change_ref("cr-1"),
            thread_id: "th-1".into(),
            head: rev("head-1"),
        },
        HostAction::MarkReady {
            change: change_ref("cr-1"),
            expected_head: rev("head-1"),
        },
    ] {
        queue_intent(&store, &w, action);
    }
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    assert!(
        store
            .transact(|tx| tx.action_intents())
            .unwrap()
            .iter()
            .all(|i| i.status == HostActionStatus::Applied),
        "every discussion/review effect applied"
    );

    // The remote moves; a Work-scoped refresh must re-read the head of
    // the change the Work's receipts recorded.
    gh.set_head("cr-1", "head-2");
    let report = gh
        .refresh_sources(&store, &config(), &mut || NOW, None, Some(&w))
        .unwrap();
    assert_eq!(
        report.ingested, 1,
        "the receipt-owned change's head moved: one read ingested"
    );
    assert_eq!(
        change_head_observations(&store, &w).last().unwrap(),
        "head-2"
    );
}

#[test]
fn refresh_defers_remaining_sources_at_the_deadline() {
    let (store, mut gh, w1, w2) = two_changes();
    gh.set_head("cr-1", "sha-moved");
    // Deadline already reached: the source is reported, never read.
    let report = gh
        .refresh_sources(&store, &config(), &mut || NOW, Some(NOW), None)
        .unwrap();
    assert_eq!(report.ingested, 0);
    // Deferred entries name the same per-(Work, change) pairs the
    // production adapter reports.
    assert_eq!(
        report.deferred,
        vec![
            format!("{}:{}", w1.0, change_ref("cr-1")),
            format!("{}:{}", w2.0, change_ref("cr-2")),
            "merge-check:cr-1".to_string(),
            "merge-check:cr-2".to_string()
        ]
    );
    assert_eq!(
        change_head_observations(&store, &w1).len(),
        1,
        "a deferred source is handled next pass, never half-read"
    );
}

#[test]
fn the_outbox_stops_at_the_tick_bound_and_reports_the_remainder() {
    let store = SqliteStore::in_memory(4).unwrap();
    let mut gh = FixtureGithub::new();
    let mut works = Vec::new();
    for i in 0..3 {
        let (w, e) = submit(&store, &format!("k-{i}"));
        admit(&store, &e);
        queue_open_change(&store, &w);
        works.push(w);
    }

    let first = gh
        .apply_outbox_bounded(&store, &config(), &mut || NOW, None, None, 2)
        .unwrap();
    assert_eq!(first.attempted, 2);
    assert_eq!(first.applied, 2);
    assert_eq!(first.deferred.len(), 1, "the third intent waits");
    assert_eq!(gh.applied().len(), 2);

    let second = gh
        .apply_outbox_bounded(&store, &config(), &mut || NOW, None, None, 2)
        .unwrap();
    assert_eq!(second.attempted, 1);
    assert!(second.deferred.is_empty());
    assert_eq!(gh.applied().len(), 3, "every intent eventually applied");

    // All three heads are recorded now.
    for w in &works {
        assert_eq!(change_head_observations(&store, w).len(), 1);
    }
}

#[test]
fn permanently_pending_intents_do_not_starve_later_ready_intents() {
    let store = SqliteStore::in_memory(2).unwrap();
    let mut gh = FixtureGithub::new();
    let (w, e) = submit(&store, "k-stuck");
    admit(&store, &e);
    // These Works have no Execution, so their intents can never leave
    // Pending. Eight of them are exactly one tick's worth of attempts:
    // they must not consume the budget and starve the ready intent.
    for i in 0..8 {
        queue_open_change(&store, &WorkId(format!("missing-{i}")));
    }
    queue_open_change(&store, &w);

    let report = gh
        .apply_outbox_bounded(&store, &config(), &mut || NOW, None, None, 8)
        .unwrap();
    assert_eq!(
        report.attempted, 1,
        "only the intent that can run is a host attempt"
    );
    assert_eq!(report.applied, 1);
    assert_eq!(
        gh.applied().len(),
        1,
        "the later ready intent is reached within the same tick"
    );
}

#[test]
fn a_tick_deadline_stops_the_outbox_drain_and_defers_the_remainder() {
    let store = SqliteStore::in_memory(4).unwrap();
    let mut gh = FixtureGithub::new();
    for i in 0..3 {
        let (w, e) = submit(&store, &format!("k-{i}"));
        admit(&store, &e);
        queue_open_change(&store, &w);
    }

    // Deadline already reached when the drain starts: the phase-entry
    // style gate — no write is attempted, every pending intent is
    // reported for the next pass.
    let early = gh
        .apply_outbox_bounded(&store, &config(), &mut || NOW, Some(NOW), None, 8)
        .unwrap();
    assert_eq!(early.attempted, 0, "a late drain starts nothing");
    assert_eq!(
        early.deferred.len(),
        3,
        "every intent is reported, none dropped"
    );
    assert!(gh.applied().is_empty(), "no host write happened");

    // Deadline passes mid-drain: the item that started runs, the rest
    // of the loop checks the deadline before starting anything new.
    let mut calls = 0u32;
    let mid = gh
        .apply_outbox_bounded(
            &store,
            &config(),
            &mut || {
                calls += 1;
                if calls <= 2 { NOW } else { NOW + 60 }
            },
            Some(NOW + 30),
            None,
            8,
        )
        .unwrap();
    assert_eq!(mid.attempted, 1, "the item started before the deadline");
    assert_eq!(
        mid.deferred.len(),
        2,
        "the remainder waits for the next pass"
    );
    assert_eq!(gh.applied().len(), 1);
}

#[test]
fn a_scoped_outbox_never_touches_another_works_intent() {
    let (store, mut gh, w1, w2) = two_changes();
    // Fresh intents on both Works; drain only w1's scope.
    queue_open_change(&store, &w1);
    queue_open_change(&store, &w2);
    let report = gh
        .apply_outbox_bounded(&store, &config(), &mut || NOW, None, Some(&w1), 8)
        .unwrap();
    assert_eq!(report.attempted, 1, "only the scoped Work's intent ran");
    assert_eq!(report.applied, 1);
    let pending: Vec<String> = store
        .transact(|tx| tx.action_intents())
        .unwrap()
        .into_iter()
        .filter(|i| i.status == HostActionStatus::Pending)
        .map(|i| i.work_id.0)
        .collect();
    assert_eq!(
        pending,
        vec![w2.0.clone()],
        "the out-of-scope intent stayed pending for an unscoped pass"
    );
}

/// #578: a bound change the remote closed without merge is recorded
/// as `ChangeClosed` on the bound-change refresh — one durable close
/// fact per open→closed transition, never one per pass — and no
/// live-head read lands for the dead change.
#[test]
fn a_closed_bound_change_records_the_close_once() {
    let (store, mut gh, w1, _) = two_changes();
    gh.set_closed(&change_ref("cr-1"));

    let report = gh
        .refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert_eq!(
        report.ingested, 2,
        "the close and the other pair's first BranchState observation are poll facts"
    );
    let closed = |store: &SqliteStore| -> usize {
        store
            .transact(|tx| {
                Ok(tx
                    .observations_for_work(&w1)?
                    .iter()
                    .filter(|o| matches!(o.fact, ObservationFact::ChangeClosed { .. }))
                    .count())
            })
            .unwrap()
    };
    assert_eq!(closed(&store), 1);
    // The close retires the lane's watch in place of another head
    // read — the opening head stays the only recorded one.
    assert_eq!(change_head_observations(&store, &w1).len(), 1);

    // A steady close re-reads as unchanged: the lifecycle dedupe
    // records the close once, on the open→closed transition.
    let again = gh
        .refresh_sources(&store, &config(), &mut || NOW + 1, None, None)
        .unwrap();
    assert_eq!(again.ingested, 0);
    assert_eq!(closed(&store), 1);
}

/// #329 review: the fixture's refresh worklist mirrors the production
/// adapter's per-(Work, change) granularity — every member Work bound
/// to the change with an active Execution gets its own head poll, its
/// own `ChangeHead` observation, and its own `chg:` service cursor,
/// not just the first serviceable member.
#[test]
fn a_shared_change_is_serviced_for_every_bound_member() {
    let store = SqliteStore::in_memory(4).unwrap();
    let (w1, e1) = submit(&store, "k-m1");
    let (w2, e2) = submit(&store, "k-m2");
    admit(&store, &e1);
    admit(&store, &e2);
    queue_open_change(&store, &w1);
    let mut gh = FixtureGithub::new();
    gh.apply_outbox(&store, &config(), NOW).unwrap();

    // w2's only link to cr-1 is a pending intent carrying the change —
    // attribution does not require an applied effect.
    queue_intent(
        &store,
        &w2,
        HostAction::PostComment {
            change: change_ref("cr-1"),
            expected_head: rev("head-0"),
            marker: "m".into(),
            body: "note".into(),
        },
    );

    gh.set_head("cr-1", "head-moved");
    let report = gh
        .refresh_sources(&store, &config(), &mut || NOW, None, None)
        .unwrap();
    assert_eq!(
        report.ingested, 2,
        "each bound member owes the change its own head poll"
    );
    assert_eq!(
        change_head_observations(&store, &w1).last().unwrap(),
        "head-moved"
    );
    assert_eq!(
        change_head_observations(&store, &w2).last().unwrap(),
        "head-moved",
        "the second bound member records the same head under its own Work"
    );
    // Each member's service stamps its own durable change-poll cursor
    // on its own usage row — the per-Work position the next pass's
    // ordering reads (#852).
    for w in [&w1, &w2] {
        let stamped = store
            .transact(|tx| tx.work_usage(w))
            .unwrap()
            .is_some_and(|usage| usage.change_poll_position(&change_ref("cr-1")).is_some());
        assert!(stamped, "{} carries the service stamp", w.0);
    }
}

/// #852: a deterministic clock window that admits one poll slot per pass
/// must rotate the change-pair queue least-recently-serviced rather than
/// starving the Work whose key sorts last — and the merge-check queue in
/// the same pass must advance too instead of being starved behind the
/// change pairs.
#[test]
fn fair_refresh_rotates_change_pairs_and_merge_checks_across_ticks() {
    let store = SqliteStore::in_memory(8).unwrap();
    let mut gh = FixtureGithub::new();
    let mut works = Vec::new();
    for i in 0..3 {
        let (w, e) = submit(&store, &format!("k-fair-{i}"));
        admit(&store, &e);
        queue_open_change(&store, &w);
        works.push(w);
    }
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    // The applied opening intents attributed each change to its Work;
    // recover the change identities to move their heads.
    let changes: Vec<ChangeRequestRef> = store
        .transact(|tx| {
            let mut out = Vec::new();
            for intent in tx.action_intents()? {
                for effect in &intent.effects {
                    if let NormalizedEffectFact::ChangeOpened { change, .. } = effect {
                        out.push(change.clone());
                    }
                }
            }
            Ok(out)
        })
        .unwrap();
    assert_eq!(changes.len(), 3);
    for (i, change) in changes.iter().enumerate() {
        gh.set_head(change.change_request.as_str(), &format!("moved-head-{i}"));
    }

    // Each pass's opening clock read is NOW+1 and each per-task check
    // advances the clock by one more second; deadline NOW+3 admits
    // exactly one consumed slot before the rest of the queue defers.
    for pass in 0..6 {
        let mut calls = 0i64;
        let report = gh
            .refresh_sources(
                &store,
                &config(),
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
            "pass {pass} admitted one slot and deferred the remainder: {report:?}"
        );
    }
    for (i, work) in works.iter().enumerate() {
        let heads = change_head_observations(&store, work);
        assert_eq!(
            heads.last().map(String::as_str),
            Some(format!("moved-head-{i}").as_str()),
            "change pair {i} was polled within the rotation: {heads:?}"
        );
        let usage = store.transact(|tx| tx.work_usage(work)).unwrap().unwrap();
        assert_eq!(
            usage.change_poll_services.len(),
            1,
            "work {i} holds one bounded change-poll cursor"
        );
        assert!(
            !usage.merge_check_services.is_empty(),
            "merge-check target {i} was serviced within the same rotation"
        );
    }
}

/// #852: a deduped (unchanged) change poll still consumes its slot and
/// stamps the durable service cursor, so a stable head cannot pin the
/// queue and starve the deferred tail.
#[test]
fn a_unchanged_change_poll_stamps_its_cursor_and_rotates() {
    let store = SqliteStore::in_memory(4).unwrap();
    let (w1, e1) = submit(&store, "k-same-1");
    let (w2, e2) = submit(&store, "k-same-2");
    admit(&store, &e1);
    admit(&store, &e2);
    queue_open_change(&store, &w1);
    queue_open_change(&store, &w2);
    let mut gh = FixtureGithub::new();
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    // Seed each pair's first target-branch observation so every change
    // poll in the loop below is a genuinely deduped no-op.
    for (work, execution) in [(&w1, &e1), (&w2, &e2)] {
        gh.emit(
            &store,
            &config(),
            Observation {
                delivery: None,
                subject_work_id: Some(work.clone()),
                subject_execution_id: Some(execution.clone()),
                fact: ObservationFact::BranchState {
                    repository: repo(),
                    branch: "main".into(),
                    state: BranchState::Absent,
                },
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    }

    // Neither head moves: both change polls are deduped no-ops. A
    // one-slot window still services one pair and stamps its cursor,
    // so the next pass reaches the other pair.
    for pass in 0..4 {
        let mut calls = 0i64;
        let report = gh
            .refresh_sources(
                &store,
                &config(),
                &mut || {
                    calls += 1;
                    NOW + calls
                },
                Some(NOW + 3),
                None,
            )
            .unwrap();
        if pass < 2 {
            assert_eq!(
                report.unchanged, 1,
                "pass {pass} consumed one deduped change poll: {report:?}"
            );
            assert_eq!(report.ingested, 0);
        } else {
            assert_eq!(
                report.merge_detections, 1,
                "pass {pass} reached one merge-check target: {report:?}"
            );
        }
    }
    for (index, work) in [&w1, &w2].iter().enumerate() {
        let usage = store.transact(|tx| tx.work_usage(work)).unwrap().unwrap();
        assert_eq!(
            usage.change_poll_services.len(),
            1,
            "deduped poll {index} stamped one durable cursor"
        );
        assert!(
            !usage.merge_check_services.is_empty(),
            "merge-check targets were reached in the same rotation"
        );
    }
}

/// #852: continuously added targets must not permanently block existing
/// targets. A newly sighted target receives a durable arrival position
/// in the shared poll-service sequence instead of jumping ahead of the
/// serviced set forever, so existing targets keep rotating while new
/// sources keep arriving.
#[test]
fn continuously_added_targets_do_not_block_existing_targets() {
    let store = SqliteStore::in_memory(8).unwrap();
    let mut gh = FixtureGithub::new();
    let (w1, _e1) = submit_with_sources(&store, "k-cont-1", vec![source(1, "r1", "d1")]);
    let (w2, _e2) = submit_with_sources(&store, "k-cont-2", vec![source(2, "r2", "d2")]);
    for n in 1..=8u64 {
        gh.set_issue(
            &issue(n),
            &format!("r{n}"),
            &format!("d{n}"),
            IssueState::Open,
        );
    }
    let service_seq = |work: &WorkId| -> Option<i64> {
        store
            .transact(|tx| tx.work_usage(work))
            .unwrap()
            .and_then(|usage| {
                usage
                    .source_refresh_services
                    .first()
                    .map(|service| service.serviced_seq)
            })
    };
    let one_slot = |gh: &FixtureGithub| {
        let mut calls = 0i64;
        gh.refresh_sources(
            &store,
            &config(),
            &mut || {
                calls += 1;
                NOW + calls
            },
            Some(NOW + 3),
            None,
        )
        .unwrap()
    };

    // Pass 1 services w1's source; pass 2 services w2's source. Then a
    // new target arrives on every pass from here on.
    one_slot(&gh);
    let w1_first = service_seq(&w1).expect("w1 source serviced first pass");
    one_slot(&gh);
    let w2_first = service_seq(&w2).expect("w2 source serviced second pass");
    for (key, number) in [("k-cont-3", 3), ("k-cont-4", 4), ("k-cont-5", 5)] {
        submit_with_sources(
            &store,
            key,
            vec![source(number, &format!("r{number}"), &format!("d{number}"))],
        );
        one_slot(&gh);
    }
    let w1_now = service_seq(&w1).expect("w1 still holds a service cursor");
    let w2_now = service_seq(&w2).expect("w2 still holds a service cursor");
    assert!(
        w1_now > w1_first,
        "continuous additions did not block w1's rotation: {w1_first} -> {w1_now}"
    );
    assert!(
        w2_now > w2_first,
        "continuous additions did not block w2's rotation: {w2_first} -> {w2_now}"
    );
}

/// #852: issue sources, change pairs and merge-check targets share one
/// fair queue: a one-slot deadline window reaches all three kinds in
/// rotation instead of letting any kind occupy the window forever.
#[test]
fn fair_refresh_rotates_mixed_issue_change_and_merge_targets() {
    let store = SqliteStore::in_memory(8).unwrap();
    let mut gh = FixtureGithub::new();
    let (work, execution) = submit_with_sources(&store, "k-mixed", vec![source(7, "rev-1", "d-1")]);
    admit(&store, &execution);
    queue_open_change(&store, &work);
    gh.set_issue(&issue(7), "rev-1", "d-1", IssueState::Open);
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    gh.set_head("cr-1", "mixed-moved-head");

    for _ in 0..3 {
        let mut calls = 0i64;
        gh.refresh_sources(
            &store,
            &config(),
            &mut || {
                calls += 1;
                NOW + calls
            },
            Some(NOW + 3),
            None,
        )
        .unwrap();
    }
    let usage = store.transact(|tx| tx.work_usage(&work)).unwrap().unwrap();
    assert!(
        !usage.source_refresh_services.is_empty(),
        "the issue source was serviced in the rotation"
    );
    assert_eq!(
        usage.change_poll_services.len(),
        1,
        "the change pair was serviced in the rotation"
    );
    assert!(
        !usage.merge_check_services.is_empty(),
        "the merge-check target was serviced in the rotation"
    );
    assert_eq!(
        change_head_observations(&store, &work)
            .last()
            .map(String::as_str),
        Some("mixed-moved-head"),
        "the change poll ingested the moved head"
    );
}

/// #852: the ChangePoll service envelope carries a change reference and
/// exposes it through the same `change()` slot mapping as its
/// `change_poll` kind tag.
#[test]
fn a_change_poll_fact_exposes_its_change_reference() {
    let change = change_ref("cr-change-poll");
    let fact = ObservationFact::ChangePoll {
        change: change.clone(),
    };
    assert_eq!(fact.kind_tag(), "change_poll");
    assert_eq!(fact.change(), Some(&change));
}

/// #329 review: the production GitHubAdapter retains a completed
/// issue read's snapshot through the callback before emitting that
/// read's observation, and charges the retention time to the same
/// class-window item loop: when retention consumes the window the next
/// source defers and no unretained observation is ingested.
#[test]
fn github_adapter_retains_before_ingesting_and_charges_retention_to_the_deadline() {
    let store = SqliteStore::in_memory(4).unwrap();
    let (w, _e) = submit_with_sources(
        &store,
        "k-prod-retain-window",
        vec![source(9, "rev-1", "d-1"), source(10, "rev-1", "d-1")],
    );
    let mut remote = InMemoryGitHub::new();
    remote.set_viewer("pub-agent");
    remote.set_host_instance("test-host");
    remote.set_issue(&issue(9), "rev-1", "d-1", IssueState::Open);
    remote.set_issue(&issue(10), "rev-1", "d-1", IssueState::Open);
    let mut adapter = GitHubAdapter::new(remote);
    let now = std::cell::Cell::new(NOW);
    let deadline = NOW + 4;
    let mut retained = Vec::new();
    let mut observed_during_retention = Vec::new();
    let report = adapter
        .refresh_sources_retaining(
            &store,
            &config(),
            &mut || now.get(),
            Some(deadline),
            None,
            &mut |read, _timestamp| {
                observed_during_retention.push(issue_observations(&store, &w).len());
                retained.push(read.issue.issue.as_str().to_string());
                now.set(deadline);
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(retained, vec!["issue-9".to_string()]);
    assert_eq!(
        observed_during_retention,
        vec![0usize],
        "retention runs before the read's observation is ingested"
    );
    assert_eq!(report.ingested, 1, "{report:?}");
    assert_eq!(report.deferred.len(), 1, "{report:?}");
    assert!(report.deadline_cut, "{report:?}");
    assert_eq!(
        issue_observations(&store, &w).len(),
        1,
        "the deferred source ingested no observation"
    );
}

/// #881: a read cut by the shared read deadline is deferred to the
/// next pass and records no `IssueState::Unavailable` observation.
/// The spent shared deadline also defers the remaining issue sources
/// in the pass.
#[test]
fn github_adapter_defers_reads_cut_by_the_shared_read_deadline() {
    let reason = "gh api repos/local-repo/issues/9 --method GET: read deadline elapsed";
    let store = SqliteStore::in_memory(4).unwrap();
    let (w, _e) = submit_with_sources(
        &store,
        "k-prod-shared-deadline",
        vec![source(9, "rev-1", "d-1"), source(10, "rev-a", "d-a")],
    );
    let mut remote = InMemoryGitHub::new();
    remote.set_viewer("pub-agent");
    remote.set_host_instance("test-host");
    remote.set_issue(&issue(9), "rev-1", "d-1", IssueState::Open);
    remote.set_issue(&issue(10), "rev-a", "d-a", IssueState::Open);
    remote.lose_response_with_deadline_cut("read_issue", reason, DeadlineCut::SharedReadDeadline);
    let mut adapter = GitHubAdapter::new(remote);
    let report = adapter
        .refresh_sources(&store, &config(), &mut || NOW, Some(NOW + 90), None)
        .unwrap();
    assert_eq!(
        report.deferred,
        vec![issue(9).to_string(), issue(10).to_string()],
        "{reason}: {report:?}"
    );
    assert!(report.deadline_cut, "{reason}: {report:?}");
    assert_eq!(report.ingested, 0, "{reason}: {report:?}");
    assert!(
        issue_observations(&store, &w).is_empty(),
        "{reason}: a deadline-cut read records no unavailable observation: {:?}",
        issue_observations(&store, &w)
    );
    assert_eq!(gate_of(&store, &w), SourceGate::NeedsCheck, "{reason}");

    // The next pass retries the deferred sources and records the
    // authoritative read instead of an unavailable phantom.
    let next = adapter
        .refresh_sources(&store, &config(), &mut || NOW + 1, Some(NOW + 91), None)
        .unwrap();
    assert_eq!(next.ingested, 2, "{reason}: {next:?}");
    assert!(next.deferred.is_empty(), "{reason}: {next:?}");
    assert_eq!(gate_of(&store, &w), SourceGate::Matches, "{reason}");
    assert!(
        issue_observations(&store, &w)
            .iter()
            .all(|(_, _, state)| *state != IssueState::Unavailable),
        "{reason}"
    );
}

/// #881 shadow finding: a read cut by the transport's per-call
/// timeout ceiling is a deadline cut for that read — it defers
/// without recording `unavailable` — but the shared read deadline is
/// still open, so the remaining issue sources are read rather than
/// deferred as if the shared window were spent.
#[test]
fn github_adapter_per_call_timeout_defers_only_the_cut_read() {
    let reason = "gh api repos/local-repo/issues/9 --method GET timed out";
    let store = SqliteStore::in_memory(4).unwrap();
    let (w, _e) = submit_with_sources(
        &store,
        "k-prod-per-call-timeout",
        vec![source(9, "rev-1", "d-1"), source(10, "rev-a", "d-a")],
    );
    let mut remote = InMemoryGitHub::new();
    remote.set_viewer("pub-agent");
    remote.set_host_instance("test-host");
    remote.set_issue(&issue(9), "rev-1", "d-1", IssueState::Open);
    remote.set_issue(&issue(10), "rev-a", "d-a", IssueState::Open);
    remote.lose_response_with_deadline_cut("read_issue", reason, DeadlineCut::PerCallTimeout);
    let mut adapter = GitHubAdapter::new(remote);
    let report = adapter
        .refresh_sources(&store, &config(), &mut || NOW, Some(NOW + 90), None)
        .unwrap();
    assert_eq!(
        report.deferred,
        vec![issue(9).to_string()],
        "only the cut read defers while the shared window is open: {report:?}"
    );
    assert!(report.deadline_cut, "{report:?}");
    assert_eq!(
        report.ingested, 1,
        "the remaining source is still read: {report:?}"
    );
    let observations = issue_observations(&store, &w);
    assert!(
        observations
            .iter()
            .any(|(_, _, state)| *state == IssueState::Open),
        "the second source was served: {observations:?}"
    );
    assert!(
        observations
            .iter()
            .all(|(_, _, state)| *state != IssueState::Unavailable),
        "the cut read records no unavailable observation: {observations:?}"
    );

    let next = adapter
        .refresh_sources(&store, &config(), &mut || NOW + 1, Some(NOW + 91), None)
        .unwrap();
    assert_eq!(next.ingested, 1, "the deferred source is retried: {next:?}");
    assert!(next.deferred.is_empty(), "{next:?}");
    assert!(
        issue_observations(&store, &w)
            .iter()
            .all(|(_, _, state)| *state != IssueState::Unavailable),
        "the retried read records the authoritative state"
    );
}

/// #881 shadow finding: host failures whose detail merely looks like a
/// timeout — an HTTP 504/408 diagnostic or output-capture overflow
/// inside the call deadline — are host-unavailable reads, never a
/// transport deadline cut, so they record `unavailable` instead of
/// deferring forever.
#[test]
fn github_adapter_records_host_timeout_and_overflow_errors_as_unavailable() {
    for (index, reason) in [
        "gh api repos/local-repo/issues/9 --method GET: HTTP 504: Gateway Timeout",
        "gh api repos/local-repo/issues/9 --method GET: request timed out",
        "gh api repos/local-repo/issues/9 --method GET: output exceeded the capture cap inside the call deadline",
    ]
    .into_iter()
    .enumerate()
    {
        let store = SqliteStore::in_memory(4).unwrap();
        let (w, _e) = submit_with_sources(
            &store,
            &format!("k-prod-host-error-{index}"),
            vec![source(9, "rev-1", "d-1")],
        );
        let mut remote = InMemoryGitHub::new();
        remote.set_viewer("pub-agent");
        remote.set_host_instance("test-host");
        remote.set_issue(&issue(9), "rev-1", "d-1", IssueState::Open);
        remote.lose_response_with("read_issue", reason);
        let mut adapter = GitHubAdapter::new(remote);
        let report = adapter
            .refresh_sources(&store, &config(), &mut || NOW, Some(NOW + 90), None)
            .unwrap();
        assert_eq!(report.ingested, 1, "{reason}: {report:?}");
        assert!(
            report.deferred.is_empty(),
            "{reason}: a host error is not deferred: {report:?}"
        );
        assert!(
            !report.deadline_cut,
            "{reason}: a host error is not a deadline cut: {report:?}"
        );
        assert_eq!(
            issue_observations(&store, &w).last(),
            Some(&("".to_string(), "".to_string(), IssueState::Unavailable)),
            "{reason}"
        );
        assert_eq!(gate_of(&store, &w), SourceGate::Unavailable, "{reason}");
    }
}

/// #881: a source the host genuinely cannot serve — an unserved host
/// instance or a read the host refuses — still records `unavailable`
/// as before.
#[test]
fn github_adapter_keeps_genuinely_unavailable_reads_recorded_as_unavailable() {
    // An unserved host instance can never be read through this
    // transport and holds the source gate as unavailable.
    let foreign = SourceSnapshot {
        issue: IssueRef {
            repository: RepositoryRef::new(
                HostInstanceId::trusted("other-host"),
                RepositoryId::trusted("local-repo"),
            ),
            issue: IssueId::trusted("issue-9"),
            display_number: Some(9),
        },
        source_revision: "rev-1".into(),
        content_digest: "d-1".into(),
    };
    let store = SqliteStore::in_memory(4).unwrap();
    let (w, _e) = submit_with_sources(&store, "k-prod-unserved", vec![foreign]);
    let mut remote = InMemoryGitHub::new();
    remote.set_viewer("pub-agent");
    remote.set_host_instance("test-host");
    let mut adapter = GitHubAdapter::new(remote);
    let report = adapter
        .refresh_sources(&store, &config(), &mut || NOW, Some(NOW + 90), None)
        .unwrap();
    assert_eq!(report.ingested, 1, "{report:?}");
    assert!(report.deferred.is_empty(), "{report:?}");
    assert!(!report.deadline_cut, "{report:?}");
    assert_eq!(
        issue_observations(&store, &w).last(),
        Some(&("".to_string(), "".to_string(), IssueState::Unavailable))
    );
    assert_eq!(gate_of(&store, &w), SourceGate::Unavailable);

    // The served host refuses the read (no such issue).
    let store = SqliteStore::in_memory(4).unwrap();
    let (w, _e) = submit_with_sources(&store, "k-prod-missing", vec![source(9, "rev-1", "d-1")]);
    let mut remote = InMemoryGitHub::new();
    remote.set_viewer("pub-agent");
    remote.set_host_instance("test-host");
    let mut adapter = GitHubAdapter::new(remote);
    let report = adapter
        .refresh_sources(&store, &config(), &mut || NOW, Some(NOW + 90), None)
        .unwrap();
    assert_eq!(report.ingested, 1, "{report:?}");
    assert!(report.deferred.is_empty(), "{report:?}");
    assert!(!report.deadline_cut, "{report:?}");
    assert_eq!(
        issue_observations(&store, &w).last(),
        Some(&("".to_string(), "".to_string(), IssueState::Unavailable))
    );
    assert_eq!(gate_of(&store, &w), SourceGate::Unavailable);
}

/// #329 review: a retention fault on the production adapter aborts
/// the refresh before that read's observation is ingested — the
/// faulted read never becomes dispatchable material.
#[test]
fn github_adapter_retention_fault_aborts_before_ingesting_observation() {
    let store = SqliteStore::in_memory(4).unwrap();
    let (w, _e) = submit_with_sources(
        &store,
        "k-prod-retain-fault",
        vec![source(11, "rev-1", "d-1"), source(12, "rev-1", "d-1")],
    );
    let mut remote = InMemoryGitHub::new();
    remote.set_viewer("pub-agent");
    remote.set_host_instance("test-host");
    remote.set_issue(&issue(11), "rev-1", "d-1", IssueState::Open);
    remote.set_issue(&issue(12), "rev-1", "d-1", IssueState::Open);
    let mut adapter = GitHubAdapter::new(remote);
    let mut calls = 0usize;
    let error = adapter
        .refresh_sources_retaining(
            &store,
            &config(),
            &mut || NOW,
            None,
            None,
            &mut |_read, _timestamp| {
                calls += 1;
                if calls == 2 {
                    return Err(StoreError::Internal {
                        detail: "retention fault".into(),
                    });
                }
                Ok(())
            },
        )
        .unwrap_err();
    assert!(
        error.to_string().contains("retention fault"),
        "the retention fault surfaces: {error}"
    );
    assert_eq!(calls, 2);
    let observed = issue_observations(&store, &w);
    assert_eq!(
        observed.len(),
        1,
        "only the retained read's observation was ingested: {observed:?}"
    );
}
