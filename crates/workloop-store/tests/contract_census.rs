//! Anomaly-census contract tests (issue #150): the bounded read-only
//! inventory of stuck lane states. All fixtures are synthetic — no real
//! installation state, no live host.

use std::collections::BTreeSet;

use workloop_core::arm::{ArmSource, ArmState, ReviewArm};
use workloop_core::census::{
    AnomalyCensus, CensusBounds, FindingOwnership, JudgmentWaitItem, OrphanedFinding,
    SourceGateItem, anomaly_census,
};
use workloop_core::command::*;
use workloop_core::domain::*;
use workloop_core::identity::*;
use workloop_core::observation::*;
use workloop_core::store::*;
use workloop_core::work::{HostTemplate, WorkloopConfig, handle_command, handle_observation};
use workloop_store::sqlite::SqliteStore;

const NOW: i64 = 1_700_000_000;

fn host() -> HostInstanceId {
    HostInstanceId::trusted("test-host")
}

fn other_host() -> HostInstanceId {
    HostInstanceId::trusted("other-host")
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
            HostCapability::IssueRead,
        ]),
        lanes: LanePolicy::default(),
        required_checks: vec![],
        invariant_set: None,
        invariant_sets: vec![],
        invariant_set_error: None,
        allowed_effects: AllowedEffects {
            workspace_write: true,
            host_write: false,
            network: false,
        },
        budget: ExecutionBudget::default(),
        policy: WorkPolicy::default(),
    }
}

fn actor() -> Actor {
    Actor {
        kind: ActorKind::Human,
        external_id: "op".into(),
    }
}

fn submit(store: &SqliteStore, key: &str) -> (WorkId, ExecutionId) {
    submit_with_sources(store, key, vec![])
}

fn submit_with_sources(
    store: &SqliteStore,
    key: &str,
    sources: Vec<SourceSnapshot>,
) -> (WorkId, ExecutionId) {
    let d = handle_command(
        store,
        &config(),
        &CommandRequest {
            actor: actor(),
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

fn census(store: &SqliteStore) -> AnomalyCensus {
    census_with(store, &CensusBounds::default())
}

fn census_with(store: &SqliteStore, bounds: &CensusBounds) -> AnomalyCensus {
    store
        .transact_deferred(|tx| anomaly_census(tx, bounds, &host(), NOW))
        .unwrap()
}

/// The change the Work opened plus its observed head — the two facts
/// `current_target` derives the diff target from.
fn open_intent(store: &SqliteStore, work_id: &WorkId, action_id: &str) {
    store
        .transact(|tx| {
            if tx
                .action_intents()?
                .iter()
                .any(|i| i.action_id == action_id)
            {
                return Ok(());
            }
            let created_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: action_id.into(),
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
                    created_seq,
                },
            })
        })
        .unwrap();
}

fn open_change(store: &SqliteStore, work_id: &WorkId, object: &str, at: i64) {
    open_intent(store, work_id, "act-open");
    for fact in [
        ObservationFact::HostActionResult {
            action_id: "act-open".into(),
            authenticated_actor: None,
            status: HostActionStatus::Applied,
            effects: vec![NormalizedEffectFact::ChangeOpened {
                change: change(),
                head: rev(object),
                source_branch: format!("work/{}", work_id.0),
                target_branch: "main".into(),
            }],
        },
        ObservationFact::ChangeHead {
            change: change(),
            head: rev(object),
        },
    ] {
        handle_observation(
            store,
            &config(),
            &Observation {
                delivery: None,
                subject_work_id: Some(work_id.clone()),
                subject_execution_id: None,
                fact,
                observed_unix_seconds: at,
            },
            at,
        )
        .unwrap();
    }
}

/// A complete review over `source_keys` on `object`'s target, through
/// the same ingest path a real delivery uses — seals an immutable
/// round.
fn seal_review(
    store: &SqliteStore,
    work_id: &WorkId,
    object: &str,
    source_keys: &[&str],
    execution_id: Option<&ExecutionId>,
    at: i64,
) {
    handle_observation(
        store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: execution_id.cloned(),
            fact: ObservationFact::Review {
                target: target(object),
                source: "reviewer".into(),
                source_revision: None,
                completeness: Completeness::Complete,
                occurrences: source_keys
                    .iter()
                    .map(|key| OccurrenceInput {
                        source_key: (*key).into(),
                        content_digest: None,
                        severity: None,
                        position: None,
                        thread_id: None,
                        summary: None,
                        disposition: None,
                    })
                    .collect(),
            },
            observed_unix_seconds: at,
        },
        at,
    )
    .unwrap();
}

/// Seal a round directly — for completeness states the observation
/// path never seals (`partial:`/`unavailable:`).
fn seal_round_raw(
    store: &SqliteStore,
    work_id: &WorkId,
    object: &str,
    completeness: &str,
    source_keys: &[&str],
) {
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            let round_id = format!("round-{}-{}", work_id.0, seq);
            tx.apply(&Effect::InsertReviewRound {
                round: ReviewRound {
                    id: round_id.clone(),
                    work_id: work_id.clone(),
                    target: target(object),
                    source: "reviewer".into(),
                    source_revision: None,
                    completeness: completeness.into(),
                    set_digest: format!("digest-{round_id}"),
                    generation: 1,
                    seq,
                },
                occurrences: source_keys
                    .iter()
                    .enumerate()
                    .map(|(i, key)| FindingOccurrence {
                        id: format!("{round_id}-occ-{i}"),
                        round_id: round_id.clone(),
                        source_key: (*key).into(),
                        content_digest: None,
                        severity: None,
                        position: None,
                        thread_id: None,
                        summary: None,
                        disposition: None,
                    })
                    .collect(),
            })
        })
        .unwrap();
}

/// Record a judgment covering `round`'s exact `set_digest`.
fn judge_round(store: &SqliteStore, work_id: &WorkId, round_id: &str) {
    store
        .transact(|tx| {
            let round = tx
                .rounds_for_work(work_id)?
                .into_iter()
                .find(|r| r.id == round_id)
                .unwrap();
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertRoundJudgment {
                judgment: RoundJudgment {
                    id: format!("judg-{round_id}"),
                    work_id: work_id.clone(),
                    round_id: round_id.into(),
                    set_digest: round.set_digest,
                    decisions: vec![],
                    actor_id: "op".into(),
                    seq,
                },
            })
        })
        .unwrap();
}

fn pause_execution(store: &SqliteStore, execution_id: &ExecutionId, reason: &str) {
    store
        .transact(|tx| {
            let mut e = tx.execution(execution_id)?.unwrap();
            e.state = ExecutionState::Paused;
            e.pause_reason = Some(reason.into());
            e.paused_since_unix_seconds = Some(NOW);
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: ExecutionState::Queued,
            })
        })
        .unwrap();
}

fn apply_effects_for_test(store: &SqliteStore, effects: &[Effect]) {
    store
        .transact(|tx| {
            for effect in effects {
                tx.apply(effect)?;
            }
            Ok(())
        })
        .unwrap();
}

fn set_waiting(store: &SqliteStore, execution_id: &ExecutionId, reason: WaitingReason) {
    store
        .transact(|tx| {
            let mut e = tx.execution(execution_id)?.unwrap();
            e.state = ExecutionState::Waiting;
            e.waiting_reason = Some(reason);
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: ExecutionState::Queued,
            })
        })
        .unwrap();
}

/// A finished (non-writer) Invocation on the Execution — the durable
/// proof this installation ran the Work.
fn record_done_invocation(store: &SqliteStore, execution_id: &ExecutionId) {
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId(format!("inv-{}", execution_id.0)),
                    request_id: format!("{}:inv:0", execution_id.0),
                    execution_id: execution_id.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: None,
                    descendants: vec![],
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                },
            })
        })
        .unwrap();
}

fn record_unresolved_invocation(store: &SqliteStore, execution_id: &ExecutionId) {
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId(format!("inv-{}", execution_id.0)),
                    request_id: format!("{}:inv:0", execution_id.0),
                    execution_id: execution_id.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Running,
                    process_identity: None,
                    descendants: vec![],
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                },
            })
        })
        .unwrap();
}

fn ack_attention(store: &SqliteStore, work_id: &WorkId, attention_id: &str) {
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertAttentionAck {
                work_id: work_id.clone(),
                attention_id: attention_id.into(),
                actor_id: "op".into(),
            })
        })
        .unwrap();
}

fn attention_id_for(
    store: &SqliteStore,
    work_id: &WorkId,
    reason: &str,
    anchor: &str,
    execution_id: &ExecutionId,
) -> String {
    // The real projection embeds the Execution's current enqueued_seq
    // in the occurrence suffix; the census scopes acknowledgements to
    // that wait generation.
    let enqueued_seq = store
        .transact(|tx| Ok(tx.execution(execution_id)?.unwrap().enqueued_seq))
        .unwrap();
    format!(
        "att:{}:{}:{}:{}:{}:0",
        work_id.0, reason, anchor, execution_id.0, enqueued_seq
    )
}

fn unjudged_rounds(c: &AnomalyCensus) -> Vec<&JudgmentWaitItem> {
    c.judgment_waits
        .items
        .iter()
        .filter(|i| matches!(i, JudgmentWaitItem::UnjudgedRound { .. }))
        .collect()
}

fn orphans(c: &AnomalyCensus) -> &[OrphanedFinding] {
    &c.orphaned_findings.items
}

#[test]
fn empty_store_reports_every_detector() {
    let store = SqliteStore::in_memory(1).unwrap();
    let c = census(&store);
    for (name, section) in [
        ("judgment_waits", &c.judgment_waits.applicable),
        ("released_wait_blocked", &c.released_wait_blocked.applicable),
        ("orphaned_findings", &c.orphaned_findings.applicable),
        (
            "parked_selector_starvation",
            &c.parked_selector_starvation.applicable,
        ),
        ("source_gate_holds", &c.source_gate_holds.applicable),
        ("outbox_holds", &c.outbox_holds.applicable),
    ] {
        assert!(*section, "{name} must be applicable");
    }
    assert!(!c.stale_spec_halts.applicable);
    assert!(
        c.stale_spec_halts
            .note
            .as_deref()
            .is_some_and(|n| n.contains("not_applicable_v0.1")),
        "stale spec-halts are reported explicitly, never dropped"
    );
    assert_eq!(c.judgment_waits.total, 0);
    assert_eq!(c.orphaned_findings.total, 0);
}

#[test]
fn unjudged_round_and_unacked_pause_surface_in_judgment_waits() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "c1");
    open_change(&store, &work_id, "sha-a", NOW);
    seal_review(&store, &work_id, "sha-a", &["f-1"], Some(&eid), NOW);
    pause_execution(&store, &eid, "repair: needs human");

    let c = census(&store);
    // The sealed round has no judgment coverage.
    let rounds = unjudged_rounds(&c);
    assert_eq!(rounds.len(), 1, "{c:?}");
    let JudgmentWaitItem::UnjudgedRound {
        occurrence_count,
        superseded,
        ..
    } = rounds[0]
    else {
        panic!()
    };
    assert_eq!(*occurrence_count, Some(1));
    assert!(!superseded);
    // The paused execution's paused_judgment attention is unacknowledged.
    assert!(
        c.judgment_waits.items.iter().any(|i| matches!(
            i,
            JudgmentWaitItem::UnackedPausedJudgment { execution_id, .. }
                if *execution_id == eid
        )),
        "unacked paused wait must surface: {c:?}"
    );
    // Same records feed the orphan detector: no judgment covers the
    // round, no writer is unresolved — but no invocation is recorded
    // either, so ownership is uncertain.
    let orphans = orphans(&c);
    assert_eq!(orphans.len(), 1, "{c:?}");
    assert_eq!(orphans[0].ownership, FindingOwnership::Uncertain);
}

#[test]
fn judged_round_leaves_no_wait_or_orphan() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "c2");
    open_change(&store, &work_id, "sha-a", NOW);
    seal_review(&store, &work_id, "sha-a", &["f-1"], Some(&eid), NOW);
    let round_id = store
        .transact(|tx| Ok(tx.rounds_for_work(&work_id)?.pop().unwrap().id))
        .unwrap();
    judge_round(&store, &work_id, &round_id);
    let c = census(&store);
    assert!(unjudged_rounds(&c).is_empty(), "{c:?}");
    assert!(orphans(&c).is_empty(), "{c:?}");
}

/// #517: a sealed round with zero occurrences can never receive a
/// judgment — both runtime gates treat the empty set as satisfied —
/// so it is not a judgment wait: it leaves `items` and `total`, and
/// is honestly accounted in the section context. A round with
/// occurrences but no judgment stays a real wait.
#[test]
fn empty_sealed_round_is_not_a_judgment_wait() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w_empty, e_empty) = submit(&store, "e0");
    open_change(&store, &w_empty, "sha-e", NOW);
    seal_review(&store, &w_empty, "sha-e", &[], Some(&e_empty), NOW);
    let (w_real, e_real) = submit(&store, "e1");
    open_change(&store, &w_real, "sha-r", NOW);
    seal_review(&store, &w_real, "sha-r", &["f-1"], Some(&e_real), NOW);

    let c = census(&store);
    let rounds = unjudged_rounds(&c);
    assert_eq!(rounds.len(), 1, "{c:?}");
    let JudgmentWaitItem::UnjudgedRound {
        work_id,
        occurrence_count,
        ..
    } = rounds[0]
    else {
        panic!()
    };
    assert_eq!(*work_id, w_real);
    assert_eq!(*occurrence_count, Some(1));
    // Reported, never silently dropped — but as context, not a wait.
    assert_eq!(
        c.judgment_waits.context.as_ref().unwrap()["excluded_empty_rounds"],
        1
    );
    assert_eq!(c.judgment_waits.total, 1);
}

/// #517: a round whose occurrence read FAILS cannot prove the set is
/// empty — it stays a reported wait with `occurrence_count: null`
/// (unreadable evidence is never silently dropped), and it is not an
/// excluded empty round.
#[test]
fn unreadable_occurrence_read_still_reports_unjudged_round_with_null_count() {
    // File-backed store so a second connection can plant a row the
    // typed API can never write.
    let unique = format!(
        "taisan-census-unreadable-occ-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    );
    let root = std::env::temp_dir().join(unique);
    std::fs::create_dir_all(&root).unwrap();
    let db = root.join("store.db");
    let store = SqliteStore::open(&db, 1).unwrap();
    let (work_id, eid) = submit(&store, "uo");
    open_change(&store, &work_id, "sha-uo", NOW);
    seal_review(&store, &work_id, "sha-uo", &["f-1"], Some(&eid), NOW);
    let round_id = store
        .transact(|tx| Ok(tx.rounds_for_work(&work_id)?.pop().unwrap().id))
        .unwrap();
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        // A blob in a TEXT column fails the String decode: the
        // occurrence read errors, so the set cannot prove emptiness.
        conn.execute(
            "UPDATE finding_occurrences SET source_key = X'FFFE' WHERE round_id = ?1",
            rusqlite::params![round_id],
        )
        .unwrap();
    }
    let c = census(&store);
    // The unreadable read surfaces...
    assert!(
        c.judgment_waits.items.iter().any(|i| matches!(
            i,
            JudgmentWaitItem::UnreadableRecord { record, .. } if record == "finding_occurrences"
        )),
        "{c:?}"
    );
    // ...and the round stays a reported wait with a null count — the
    // set may still hold undecided occurrences.
    let rounds = unjudged_rounds(&c);
    assert_eq!(rounds.len(), 1, "{c:?}");
    let JudgmentWaitItem::UnjudgedRound {
        round_id: rid,
        occurrence_count,
        ..
    } = rounds[0]
    else {
        panic!()
    };
    assert_eq!(*rid, round_id);
    assert_eq!(*occurrence_count, None);
    // Not counted among the excluded: exclusion requires a
    // proven-empty set.
    assert_eq!(
        c.judgment_waits.context.as_ref().unwrap()["excluded_empty_rounds"],
        0
    );
    drop(store);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn released_wait_blocked_needs_ack_and_no_accepted_release() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "c3");
    pause_execution(&store, &eid, "repair: needs human");

    // Unacknowledged: detector 1 owns it, detector 2 does not.
    let c = census(&store);
    assert!(c.released_wait_blocked.items.is_empty(), "{c:?}");
    assert!(
        c.judgment_waits
            .items
            .iter()
            .any(|i| matches!(i, JudgmentWaitItem::UnackedPausedJudgment { .. })),
        "{c:?}"
    );

    // Acknowledged but no resume/retry: the released-wait parent is
    // blocked.
    let att = attention_id_for(
        &store,
        &work_id,
        "paused_judgment",
        "repair: needs human",
        &eid,
    );
    ack_attention(&store, &work_id, &att);
    let c = census(&store);
    assert_eq!(c.released_wait_blocked.items.len(), 1, "{c:?}");
    let item = &c.released_wait_blocked.items[0];
    assert_eq!(item.execution_id, eid);
    assert_eq!(item.acked_attention_ids, vec![att.clone()]);
    // The ack also clears detector 1's unacked wait.
    assert!(
        !c.judgment_waits
            .items
            .iter()
            .any(|i| matches!(i, JudgmentWaitItem::UnackedPausedJudgment { .. })),
        "{c:?}"
    );

    // An accepted resume records the release: the block clears.
    let d = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "c3-resume".into(),
            body: CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: work_id.clone(),
                expected_work_version: 1,
                execution_id: eid.clone(),
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");
    let c = census(&store);
    assert!(c.released_wait_blocked.items.is_empty(), "{c:?}");
}

/// Shadow review of #806: the reconciler's automatic retirement ack
/// for a superseded `review_arm_dropped` item is not an operator wait
/// acknowledgement — the released-wait detector only counts acks for
/// the Execution's own wait-condition reasons, so an unacknowledged
/// `paused_judgment` wait still surfaces and a waiting Execution with
/// only a lifecycle ack is not reported as released-wait blocked.
#[test]
fn a_non_wait_attention_ack_does_not_release_a_wait() {
    // Paused: an auto-retired review_arm_dropped ack must not hide the
    // unacknowledged paused_judgment wait or report it as released.
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "c3-auto-paused");
    pause_execution(&store, &eid, "repair: needs human");
    let arm_ack = attention_id_for(
        &store,
        &work_id,
        "review_arm_dropped",
        "arm_bound:rd-1",
        &eid,
    );
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertAttentionAck {
                work_id: work_id.clone(),
                attention_id: arm_ack.clone(),
                actor_id: "attention-reconciler".into(),
            })
        })
        .unwrap();
    let c = census(&store);
    assert!(
        c.released_wait_blocked.items.is_empty(),
        "a lifecycle ack must not read as wait acknowledgement: {c:?}"
    );
    assert!(
        c.judgment_waits
            .items
            .iter()
            .any(|i| matches!(i, JudgmentWaitItem::UnackedPausedJudgment { .. })),
        "the paused_judgment wait remains unacknowledged: {c:?}"
    );

    // Waiting: a lifecycle ack alone does not mark the wait acknowledged.
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "c3-auto-waiting");
    set_waiting(&store, &eid, WaitingReason::Ci);
    let arm_ack = attention_id_for(
        &store,
        &work_id,
        "review_arm_dropped",
        "arm_bound:rd-2",
        &eid,
    );
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertAttentionAck {
                work_id: work_id.clone(),
                attention_id: arm_ack.clone(),
                actor_id: "attention-reconciler".into(),
            })
        })
        .unwrap();
    let c = census(&store);
    assert!(
        c.released_wait_blocked.items.is_empty(),
        "a waiting Execution's lifecycle ack is not a wait acknowledgement: {c:?}"
    );
}

#[test]
fn rejected_resume_does_not_count_as_a_release() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "c3b");
    pause_execution(&store, &eid, "repair: needs human");
    let att = attention_id_for(
        &store,
        &work_id,
        "paused_judgment",
        "repair: needs human",
        &eid,
    );
    ack_attention(&store, &work_id, &att);
    // A resume against a stale work version is recorded but rejected —
    // the wait is still blocked, and the rejection stays visible.
    let d = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "c3b-resume".into(),
            body: CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: work_id.clone(),
                expected_work_version: 99,
                execution_id: eid.clone(),
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(d, CommandDecision::Rejected { .. }), "{d:?}");
    let c = census(&store);
    assert_eq!(c.released_wait_blocked.items.len(), 1, "{c:?}");
    let item = &c.released_wait_blocked.items[0];
    assert!(
        item.release_commands
            .iter()
            .any(|r| r.kind == "resume" && !r.accepted),
        "the rejected attempt is evidence: {item:?}"
    );
}

#[test]
fn repause_is_a_new_wait_generation() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "c3c");
    pause_execution(&store, &eid, "repair: needs human");

    // First generation: acknowledged, then an accepted resume requeues
    // the Execution under a new enqueued_seq.
    let att1 = attention_id_for(
        &store,
        &work_id,
        "paused_judgment",
        "repair: needs human",
        &eid,
    );
    ack_attention(&store, &work_id, &att1);
    let d = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "c3c-resume".into(),
            body: CommandBody::Resume {
                override_invariant: None,
                rationale: None,
                note: None,
                work_id: work_id.clone(),
                expected_work_version: 1,
                execution_id: eid.clone(),
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");

    // The Execution pauses again — a NEW wait generation. The old
    // acknowledgement must not clear it.
    pause_execution(&store, &eid, "repair: launch refused before spawn");
    let c = census(&store);
    assert!(
        c.judgment_waits.items.iter().any(|i| matches!(
            i,
            JudgmentWaitItem::UnackedPausedJudgment { execution_id, .. } if *execution_id == eid
        )),
        "the second pause is unacknowledged: {c:?}"
    );
    assert!(c.released_wait_blocked.items.is_empty(), "{c:?}");

    // Acknowledging the new wait clears detector 1 — but the accepted
    // resume released the FIRST pause (its committed_at is the old
    // generation's enqueued_seq), not this one, so detector 2 still
    // reports the blocked wait.
    let att2 = attention_id_for(
        &store,
        &work_id,
        "paused_judgment",
        "repair: launch refused before spawn",
        &eid,
    );
    ack_attention(&store, &work_id, &att2);
    let c = census(&store);
    assert_eq!(c.released_wait_blocked.items.len(), 1, "{c:?}");
    let item = &c.released_wait_blocked.items[0];
    assert_eq!(item.execution_id, eid);
    assert!(item.acked_attention_ids.contains(&att2), "{item:?}");
    assert!(
        !c.judgment_waits.items.iter().any(|i| matches!(
            i,
            JudgmentWaitItem::UnackedPausedJudgment { execution_id, .. } if *execution_id == eid
        )),
        "{c:?}"
    );
}

#[test]
fn orphaned_findings_classify_proven_foreign_uncertain() {
    let store = SqliteStore::in_memory(1).unwrap();

    // proven: this installation's host, a recorded finished
    // invocation, a complete uncovered round.
    let (w_proven, e_proven) = submit(&store, "own");
    open_change(&store, &w_proven, "sha-p", NOW);
    seal_review(&store, &w_proven, "sha-p", &["pf-1"], Some(&e_proven), NOW);
    record_done_invocation(&store, &e_proven);

    // foreign: same records, but the Work's binding host differs.
    let (w_foreign, e_foreign) = submit(&store, "foreign");
    open_change(&store, &w_foreign, "sha-f", NOW);
    seal_review(
        &store,
        &w_foreign,
        "sha-f",
        &["ff-1"],
        Some(&e_foreign),
        NOW,
    );
    record_done_invocation(&store, &e_foreign);
    store
        .transact(|tx| {
            let mut w = tx.work(&w_foreign)?.unwrap();
            let version = w.version;
            w.binding.repository =
                RepositoryRef::new(other_host(), RepositoryId::trusted("local-repo"));
            w.version += 1;
            tx.apply(&Effect::UpdateWork {
                work: w,
                expected: version,
            })
        })
        .unwrap();

    // uncertain (no invocations): own host but nothing proves this
    // installation ran the Work.
    let (w_noinv, e_noinv) = submit(&store, "noinv");
    open_change(&store, &w_noinv, "sha-n", NOW);
    seal_review(&store, &w_noinv, "sha-n", &["nf-1"], Some(&e_noinv), NOW);

    // uncertain (unreadable source): completeness is not `complete`.
    let (w_unread, _e_unread) = submit(&store, "unread");
    seal_round_raw(&store, &w_unread, "sha-u", "unavailable:timeout", &["uf-1"]);

    // not orphaned: an unresolved writer may still disposition them.
    let (w_live, e_live) = submit(&store, "live");
    open_change(&store, &w_live, "sha-l", NOW);
    seal_review(&store, &w_live, "sha-l", &["lf-1"], Some(&e_live), NOW);
    record_unresolved_invocation(&store, &e_live);

    let c = census(&store);
    let by_work: std::collections::HashMap<&str, FindingOwnership> = orphans(&c)
        .iter()
        .map(|o| (o.work_id.0.as_str(), o.ownership))
        .collect();
    assert_eq!(
        by_work.get(w_proven.0.as_str()),
        Some(&FindingOwnership::Proven)
    );
    assert_eq!(
        by_work.get(w_foreign.0.as_str()),
        Some(&FindingOwnership::Foreign)
    );
    assert_eq!(
        by_work.get(w_noinv.0.as_str()),
        Some(&FindingOwnership::Uncertain)
    );
    assert_eq!(
        by_work.get(w_unread.0.as_str()),
        Some(&FindingOwnership::Uncertain)
    );
    assert!(!by_work.contains_key(w_live.0.as_str()), "{c:?}");
}

#[test]
fn parked_selector_starvation_reports_only_aged_deferrals() {
    let store = SqliteStore::in_memory(2).unwrap();
    let (_w1, e1) = submit(&store, "d1");
    let (_w2, e2) = submit(&store, "d2");
    store
        .transact(|tx| {
            tx.apply(&Effect::RecordDeferral {
                execution_id: e1.clone(),
                reason: "capacity_exhausted".into(),
                diagnostic: "no free capacity slot".into(),
            })?;
            // Age only e1's deferral past the threshold; e2's is fresh.
            for _ in 0..4 {
                tx.alloc_seq()?;
            }
            tx.apply(&Effect::RecordDeferral {
                execution_id: e2.clone(),
                reason: "resource_conflict".into(),
                diagnostic: "held".into(),
            })?;
            Ok(())
        })
        .unwrap();
    let bounds = CensusBounds {
        item_limit: 100,
        deferral_age_events: 2,
    };
    let c = census_with(&store, &bounds);
    let section = &c.parked_selector_starvation;
    assert_eq!(section.items.len(), 1, "{section:?}");
    assert_eq!(section.items[0].execution_id, e1);
    assert!(section.items[0].stale);
    assert!(section.items[0].age_events > bounds.deferral_age_events);
    assert_eq!(section.context.as_ref().unwrap()["deferrals_total"], 2);
    assert_eq!(section.context.as_ref().unwrap()["slot_limit"], 2);
}

/// #516: every recorded outbox hold surfaces — the hold row is the
/// anomaly — with kind, reason, and queue-order age; `stale` marks
/// holds aged past the event-sequence threshold.
#[test]
fn outbox_holds_reports_held_intents_with_kind_and_age() {
    let store = SqliteStore::in_memory(2).unwrap();
    let (w1, _e1) = submit(&store, "h1");
    let (w2, _e2) = submit(&store, "h2");
    store
        .transact(|tx| {
            tx.apply(&Effect::RecordOutboxHold {
                action_id: "act-held".into(),
                work_id: w1.clone(),
                hold_kind: OutboxHoldKind::Skipped,
                reason: "host_mismatch".into(),
            })?;
            // Age act-held's row past the threshold; act-blocked's is
            // fresh. Re-recording preserves since_seq and advances
            // last_seen_seq — one continuously aged row.
            for _ in 0..4 {
                tx.alloc_seq()?;
            }
            tx.apply(&Effect::RecordOutboxHold {
                action_id: "act-held".into(),
                work_id: w1.clone(),
                hold_kind: OutboxHoldKind::Skipped,
                reason: "host_mismatch".into(),
            })?;
            tx.apply(&Effect::RecordOutboxHold {
                action_id: "act-blocked".into(),
                work_id: w2.clone(),
                hold_kind: OutboxHoldKind::CredentialBlocked,
                reason: "credential.unresolvable".into(),
            })?;
            Ok(())
        })
        .unwrap();
    let bounds = CensusBounds {
        item_limit: 100,
        deferral_age_events: 2,
    };
    let c = census_with(&store, &bounds);
    let section = &c.outbox_holds;
    assert_eq!(section.items.len(), 2, "{section:?}");
    let held = section
        .items
        .iter()
        .find(|i| i.action_id == "act-held")
        .unwrap();
    assert_eq!(held.work_id, w1);
    assert_eq!(held.kind, OutboxHoldKind::Skipped);
    assert_eq!(held.reason, "host_mismatch");
    assert!(held.stale);
    assert!(held.last_seen_seq > held.since_seq);
    let blocked = section
        .items
        .iter()
        .find(|i| i.action_id == "act-blocked")
        .unwrap();
    assert_eq!(blocked.kind, OutboxHoldKind::CredentialBlocked);
    assert_eq!(blocked.reason, "credential.unresolvable");
    assert!(!blocked.stale);
    assert_eq!(section.context.as_ref().unwrap()["holds_total"], 2);
}

/// Insert a review-arm ledger row for census fixtures.
fn insert_review_arm(
    store: &SqliteStore,
    work_id: &WorkId,
    state: ArmState,
    armed_request_id: Option<&str>,
    armed_execution_id: Option<&ExecutionId>,
    armed_seq: Option<EventSequence>,
) {
    let arm = ReviewArm {
        arm_id: "arm-860".into(),
        change: change(),
        event_head: rev("sha-a"),
        resolved_head: (state == ArmState::Armed).then(|| rev("sha-a")),
        source: ArmSource::Reconciler,
        author: None,
        delivery: None,
        emitted_at_unix_seconds: Some(NOW),
        source_branch: None,
        target_branch: None,
        base: None,
        target_revision: None,
        state,
        hold_reason: None,
        bound_work_id: Some(work_id.clone()),
        bound_execution_id: None,
        deferred_since_unix_seconds: None,
        revisit_count: 0,
        next_revisit_unix_seconds: None,
        last_head_update_unix_seconds: NOW,
        recorded_seq: 0,
        armed_seq,
        armed_execution_id: armed_execution_id.cloned(),
        armed_request_id: armed_request_id.map(str::to_string),
        closed_reason: None,
    };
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

/// Seed the #860 wedge state: a complete clean round on the old target
/// revision with a waiting Execution and no live arm.
fn seed_review_lane_wedge(store: &SqliteStore, key: &str) -> (WorkId, ExecutionId) {
    let (work_id, eid) = submit(store, key);
    open_change(store, &work_id, "sha-a", NOW);
    seal_review(store, &work_id, "sha-a", &[], Some(&eid), NOW);
    handle_observation(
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
                    revision: rev("main-2"),
                },
            },
            observed_unix_seconds: NOW + 1,
        },
        NOW + 1,
    )
    .unwrap();
    set_waiting(store, &eid, WaitingReason::Ci);
    (work_id, eid)
}

/// #860: a waiting Execution whose enabled review lane has no round for
/// the current target after a target-branch-only move, with no live
/// arm, surfaces as a review-lane wedge in the read-only census.
#[test]
fn waiting_review_lane_wedge_surfaces_in_judgment_waits() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "w860");
    open_change(&store, &work_id, "sha-a", NOW);
    seal_review(&store, &work_id, "sha-a", &[], Some(&eid), NOW);
    let round_id = store
        .transact(|tx| Ok(tx.latest_round(&work_id)?.expect("round").id))
        .unwrap();
    // The target branch advances under an unchanged head: the sealed
    // round now binds the stale target revision.
    handle_observation(
        &store,
        &config(),
        &Observation {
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
        NOW + 1,
    )
    .unwrap();
    record_done_invocation(&store, &eid);
    set_waiting(&store, &eid, WaitingReason::Ci);
    let before = store.transact(|tx| tx.last_seq()).unwrap();

    let c = census(&store);
    assert!(
        c.judgment_waits.items.iter().any(|i| matches!(
            i,
            JudgmentWaitItem::ReviewLaneWedge {
                work_id: w,
                execution_id,
                head,
                sealed_round_id,
                ..
            } if *w == work_id
                && *execution_id == eid
                && head.object == "sha-a"
                && sealed_round_id.as_deref() == Some(round_id.as_str())
        )),
        "the waiting review-lane wedge must surface: {c:?}"
    );
    assert_eq!(
        before,
        store.transact(|tx| tx.last_seq()).unwrap(),
        "the wedge detector is read-only"
    );
}

/// A bounded target-observation wait is not a review-lane wedge: the
/// census suppresses it for that waiting reason while a waiting
/// Execution with any other reason still surfaces as the wedge.
#[test]
fn census_excludes_target_observation_wait_from_review_lane_wedge() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_work_id, eid) = seed_review_lane_wedge(&store, "wtow");
    record_done_invocation(&store, &eid);
    let control = census(&store);
    assert!(
        control.judgment_waits.items.iter().any(|i| matches!(
            i,
            JudgmentWaitItem::ReviewLaneWedge { execution_id, .. } if *execution_id == eid
        )),
        "the control waiting reason still surfaces as a wedge: {control:?}"
    );
    store
        .transact(|tx| {
            let mut e = tx.execution(&eid)?.unwrap();
            assert_eq!(e.state, ExecutionState::Waiting);
            e.waiting_reason = Some(WaitingReason::TargetObservation);
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: ExecutionState::Waiting,
            })
        })
        .unwrap();
    let c = census(&store);
    assert!(
        !c.judgment_waits.items.iter().any(|i| matches!(
            i,
            JudgmentWaitItem::ReviewLaneWedge { execution_id, .. } if *execution_id == eid
        )),
        "the target-observation wait is bounded and tracked separately, not a wedge: {c:?}"
    );
}

/// #860 review: an old armed review arm whose request resolved and
/// whose Execution carries no `next_role = Review` continuation is not
/// a live arm — it must not suppress the target-move wedge.
#[test]
fn waiting_review_lane_wedge_surfaces_despite_resolved_old_arm() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = seed_review_lane_wedge(&store, "wso");
    record_done_invocation(&store, &eid);
    apply_effects_for_test(
        &store,
        &[
            Effect::InsertRequest {
                request: InvocationRequest {
                    request_id: "review-860-old".into(),
                    work_id: work_id.clone(),
                    execution_id: eid.clone(),
                    role: InvocationRole::Review,
                    spec_revision: 1,
                    payload: serde_json::json!({}),
                    adapter_binding: None,
                    placement: None,
                    resume_note: None,
                },
            },
            Effect::MarkRequestConsumed {
                request_id: "review-860-old".into(),
            },
            Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("review-860-old-inv".into()),
                    request_id: "review-860-old".into(),
                    execution_id: eid.clone(),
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
    // Arm after every sealed round (`armed_seq` newer than the round)
    // so the round-supersedes check cannot mask the missing
    // continuation — this test hinges on the vehicle predicate alone.
    insert_review_arm(
        &store,
        &work_id,
        ArmState::Armed,
        Some("review-860-old"),
        Some(&eid),
        Some(i64::MAX),
    );
    let c = census(&store);
    assert!(
        c.judgment_waits.items.iter().any(|i| matches!(
            i,
            JudgmentWaitItem::ReviewLaneWedge { execution_id, .. } if *execution_id == eid
        )),
        "a resolved old arm without a Review continuation must not hide the wedge: {c:?}"
    );
}

/// Insert a terminal vehicle Execution cloned from `eid` — a dead
/// vehicle an armed arm must not be treated as live on.
fn insert_terminal_vehicle(store: &SqliteStore, eid: &ExecutionId, key: &str) -> ExecutionId {
    let dead_id = ExecutionId(format!("dead-{key}"));
    store
        .transact(|tx| {
            let mut dead = tx.execution(eid)?.unwrap();
            dead.id = dead_id.clone();
            dead.ordinal += 1;
            dead.state = ExecutionState::Succeeded;
            dead.waiting_reason = None;
            dead.next_role = None;
            tx.apply(&Effect::InsertExecution { execution: dead })
        })
        .unwrap();
    dead_id
}

fn review_request(request_id: &str, work_id: &WorkId, eid: &ExecutionId) -> InvocationRequest {
    InvocationRequest {
        request_id: request_id.into(),
        work_id: work_id.clone(),
        execution_id: eid.clone(),
        role: InvocationRole::Review,
        spec_revision: 1,
        payload: serde_json::json!({}),
        adapter_binding: None,
        placement: None,
        resume_note: None,
    }
}

/// #860 review: `live_arm_present` must use the same liveness predicate
/// as `armed_review_outstanding`. An armed arm whose recorded vehicle
/// Execution is terminal or missing is not live even while its request
/// is pending or its Invocation is unresolved; a consumed request with
/// no Invocation row is not live even when the vehicle carries a live
/// `next_role = Review` continuation.
#[test]
fn waiting_review_lane_wedge_surfaces_despite_dead_or_orphaned_arm() {
    let wedge_surfaces = |store: &SqliteStore, eid: &ExecutionId| {
        let c = census(store);
        assert!(
            c.judgment_waits.items.iter().any(|i| matches!(
                i,
                JudgmentWaitItem::ReviewLaneWedge { execution_id, .. } if execution_id == eid
            )),
            "a dead or orphaned armed arm must not hide the wedge: {c:?}"
        );
    };

    // Pending request + terminal vehicle execution.
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = seed_review_lane_wedge(&store, "wd1");
    record_done_invocation(&store, &eid);
    let dead = insert_terminal_vehicle(&store, &eid, "wd1");
    insert_review_arm(
        &store,
        &work_id,
        ArmState::Armed,
        Some("review-860-dead-pending"),
        Some(&dead),
        Some(i64::MAX),
    );
    apply_effects_for_test(
        &store,
        &[Effect::InsertRequest {
            request: review_request("review-860-dead-pending", &work_id, &eid),
        }],
    );
    wedge_surfaces(&store, &eid);

    // Pending request + missing vehicle execution.
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = seed_review_lane_wedge(&store, "wd2");
    record_done_invocation(&store, &eid);
    let missing = ExecutionId("missing-860".into());
    insert_review_arm(
        &store,
        &work_id,
        ArmState::Armed,
        Some("review-860-missing-pending"),
        Some(&missing),
        Some(i64::MAX),
    );
    apply_effects_for_test(
        &store,
        &[Effect::InsertRequest {
            request: review_request("review-860-missing-pending", &work_id, &eid),
        }],
    );
    wedge_surfaces(&store, &eid);

    // Unresolved Invocation + terminal vehicle execution.
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = seed_review_lane_wedge(&store, "wd3");
    record_done_invocation(&store, &eid);
    let dead = insert_terminal_vehicle(&store, &eid, "wd3");
    insert_review_arm(
        &store,
        &work_id,
        ArmState::Armed,
        Some("review-860-dead-running"),
        Some(&dead),
        Some(i64::MAX),
    );
    apply_effects_for_test(
        &store,
        &[
            Effect::InsertRequest {
                request: review_request("review-860-dead-running", &work_id, &eid),
            },
            Effect::MarkRequestConsumed {
                request_id: "review-860-dead-running".into(),
            },
            Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("review-860-dead-running-inv".into()),
                    request_id: "review-860-dead-running".into(),
                    execution_id: dead.clone(),
                    role: InvocationRole::Review,
                    state: InvocationState::Running,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            },
        ],
    );
    wedge_surfaces(&store, &eid);

    // Consumed request with no Invocation row + live Review continuation.
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = seed_review_lane_wedge(&store, "wd4");
    record_done_invocation(&store, &eid);
    store
        .transact(|tx| {
            let mut e = tx.execution(&eid)?.unwrap();
            e.next_role = Some(InvocationRole::Review);
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: ExecutionState::Waiting,
            })
        })
        .unwrap();
    insert_review_arm(
        &store,
        &work_id,
        ArmState::Armed,
        Some("review-860-orphan"),
        Some(&eid),
        Some(i64::MAX),
    );
    apply_effects_for_test(
        &store,
        &[
            Effect::InsertRequest {
                request: review_request("review-860-orphan", &work_id, &eid),
            },
            Effect::MarkRequestConsumed {
                request_id: "review-860-orphan".into(),
            },
        ],
    );
    wedge_surfaces(&store, &eid);
}

/// #860: a corrupt occurrence or invocation row must surface as an
/// UnreadableRecord and skip the wedge item — never abort the census.
#[test]
fn waiting_review_lane_wedge_survives_corrupt_records() {
    for kind in ["finding_occurrences", "invocations"] {
        let unique = format!(
            "taisan-census-wedge-corrupt-{kind}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        );
        let root = std::env::temp_dir().join(unique);
        std::fs::create_dir_all(&root).unwrap();
        let db = root.join("store.db");
        let store = SqliteStore::open(&db, 1).unwrap();
        let (work_id, eid) = submit(&store, "wc");
        open_change(&store, &work_id, "sha-a", NOW);
        seal_review(&store, &work_id, "sha-a", &["f-1"], Some(&eid), NOW);
        let round_id = store
            .transact(|tx| Ok(tx.rounds_for_work(&work_id)?.pop().unwrap().id))
            .unwrap();
        record_done_invocation(&store, &eid);
        set_waiting(&store, &eid, WaitingReason::Ci);
        {
            let conn = rusqlite::Connection::open(&db).unwrap();
            if kind == "finding_occurrences" {
                conn.execute(
                    "UPDATE finding_occurrences SET source_key = X'FFFE' WHERE round_id = ?1",
                    rusqlite::params![round_id],
                )
                .unwrap();
            } else {
                conn.execute(
                    "UPDATE invocations SET role = X'FFFE' WHERE execution_id = ?1",
                    rusqlite::params![eid.0],
                )
                .unwrap();
            }
        }
        let c = census(&store);
        assert!(
            c.judgment_waits.items.iter().any(|i| matches!(
                i,
                JudgmentWaitItem::UnreadableRecord { record, .. } if record == kind
            )),
            "the corrupt {kind} read must be reported: {c:?}"
        );
        assert!(
            !c.judgment_waits.items.iter().any(|i| matches!(
                i,
                JudgmentWaitItem::ReviewLaneWedge { execution_id, .. } if *execution_id == eid
            )),
            "an unreadable work must skip the wedge item, not abort the census: {c:?}"
        );
        drop(store);
        let _ = std::fs::remove_dir_all(&root);
    }
}

/// #860 review: a corrupt record read by the review-lane wedge check
/// (occurrences, judgment, invocations) is reported once — the initial
/// Work scan already collected it, so the wedge check must reuse the
/// scanned state rather than re-reading the family and duplicating the
/// `UnreadableRecord`.
#[test]
fn waiting_review_lane_wedge_corrupt_record_reported_once() {
    for kind in ["finding_occurrences", "round_judgments", "invocations"] {
        let unique = format!(
            "taisan-census-wedge-once-{kind}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        );
        let root = std::env::temp_dir().join(unique);
        std::fs::create_dir_all(&root).unwrap();
        let db = root.join("store.db");
        let store = SqliteStore::open(&db, 1).unwrap();
        let (work_id, eid) = submit(&store, "once");
        open_change(&store, &work_id, "sha-a", NOW);
        seal_review(&store, &work_id, "sha-a", &["f-1"], Some(&eid), NOW);
        let round_id = store
            .transact(|tx| Ok(tx.rounds_for_work(&work_id)?.pop().unwrap().id))
            .unwrap();
        record_done_invocation(&store, &eid);
        set_waiting(&store, &eid, WaitingReason::Ci);
        {
            let conn = rusqlite::Connection::open(&db).unwrap();
            match kind {
                "finding_occurrences" => {
                    conn.execute(
                        "UPDATE finding_occurrences SET source_key = X'FFFE' WHERE round_id = ?1",
                        rusqlite::params![round_id],
                    )
                    .unwrap();
                }
                "round_judgments" => {
                    conn.execute(
                        "INSERT INTO round_judgments (id, work_id, round_id, set_digest, \
                         decisions, actor_id, seq) VALUES ('judg-bad', ?1, ?2, 'd', \
                         'not-json', 'op', 999999)",
                        rusqlite::params![work_id.0, round_id],
                    )
                    .unwrap();
                }
                _ => {
                    conn.execute(
                        "UPDATE invocations SET role = X'FFFE' WHERE execution_id = ?1",
                        rusqlite::params![eid.0],
                    )
                    .unwrap();
                }
            }
        }
        let c = census(&store);
        let unreadable: Vec<&JudgmentWaitItem> = c
            .judgment_waits
            .items
            .iter()
            .filter(|i| {
                matches!(
                    i,
                    JudgmentWaitItem::UnreadableRecord { .. }
                        | JudgmentWaitItem::UnreadableCommand { .. }
                )
            })
            .collect();
        assert_eq!(
            unreadable.len(),
            1,
            "{kind}: the corrupt record must be reported exactly once: {c:?}"
        );
        assert!(
            matches!(
                unreadable[0],
                JudgmentWaitItem::UnreadableRecord { record, .. } if record == kind
            ),
            "{kind}: wrong unreadable record: {c:?}"
        );
        assert!(
            !c.judgment_waits.items.iter().any(|i| matches!(
                i,
                JudgmentWaitItem::ReviewLaneWedge { execution_id, .. } if *execution_id == eid
            )),
            "{kind}: an unreadable target round must skip the wedge item: {c:?}"
        );
        drop(store);
        let _ = std::fs::remove_dir_all(&root);
    }
}

/// #860 review: an `UnreadableRecord` discovered by the review-lane
/// wedge check must lead `judgment_waits` ahead of ordinary detector
/// items so `item_limit` cannot truncate it away.
#[test]
fn waiting_review_lane_wedge_unreadable_leads_under_item_cap() {
    for kind in ["specs", "observations", "review_arms", "invocations"] {
        let unique = format!(
            "taisan-census-wedge-cap-{kind}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        );
        let root = std::env::temp_dir().join(unique);
        std::fs::create_dir_all(&root).unwrap();
        let db = root.join("store.db");
        let store = SqliteStore::open(&db, 1).unwrap();
        // An earlier Work contributes an ordinary detector item that
        // would fill a one-item cap if unreadable records trailed it.
        let (filler_work, _filler_eid) = submit(&store, "fill");
        seal_round_raw(&store, &filler_work, "sha-fill", "complete", &["f-1"]);
        // The wedge Work: waiting Execution, review enabled, clean stale
        // target round, no live arm.
        let (work_id, eid) = seed_review_lane_wedge(&store, "wcap");
        match kind {
            "review_arms" => {
                insert_review_arm(
                    &store,
                    &work_id,
                    ArmState::Armed,
                    None,
                    Some(&eid),
                    Some(i64::MAX),
                );
            }
            "invocations" => record_done_invocation(&store, &eid),
            _ => {}
        }
        {
            let conn = rusqlite::Connection::open(&db).unwrap();
            match kind {
                "specs" => {
                    conn.execute(
                        "UPDATE specs SET payload = X'FFFE' WHERE work_id = ?1",
                        rusqlite::params![work_id.0],
                    )
                    .unwrap();
                }
                "observations" => {
                    // Valid JSON keeps the `$.kind` index writable; an
                    // unknown fact kind still fails typed decoding.
                    conn.execute(
                        "UPDATE observations SET fact = '{\"kind\":\"corrupt\"}' \
                         WHERE subject_work_id = ?1",
                        rusqlite::params![work_id.0],
                    )
                    .unwrap();
                }
                "review_arms" => {
                    conn.execute(
                        "UPDATE review_arms SET repository = X'FFFE' WHERE bound_work_id = ?1",
                        rusqlite::params![work_id.0],
                    )
                    .unwrap();
                }
                _ => {
                    conn.execute(
                        "UPDATE invocations SET role = X'FFFE' WHERE execution_id = ?1",
                        rusqlite::params![eid.0],
                    )
                    .unwrap();
                }
            }
        }
        let bounds = CensusBounds {
            item_limit: 1,
            deferral_age_events: 256,
        };
        let c = census_with(&store, &bounds);
        assert_eq!(
            c.judgment_waits.items.len(),
            1,
            "{kind}: cap must keep the unreadable record: {c:?}"
        );
        assert!(
            matches!(
                &c.judgment_waits.items[0],
                JudgmentWaitItem::UnreadableRecord { record, .. } if record == kind
            ),
            "{kind}: unreadable record must lead the section under the cap: {c:?}"
        );
        assert!(
            c.judgment_waits.truncated,
            "{kind}: the cap bit reports the tail honestly: {c:?}"
        );
        drop(store);
        let _ = std::fs::remove_dir_all(&root);
    }
}

/// #860: an unresolved writer or a live arm suppresses the wedge item.
/// #860 review: a request-less armed arm (`paused` dispatch, whose
/// arming records `next_role = Review`) follows coverage's shared
/// predicate — it suppresses the wedge while its recorded vehicle is
/// non-terminal and no newer round supersedes it, and stops suppressing
/// once that vehicle is terminal.
#[test]
fn waiting_review_lane_wedge_requestless_arm_follows_shared_vehicle_predicate() {
    // Live vehicle, no request id: coverage treats the arm as
    // outstanding, so the census does not call the lane wedged.
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = seed_review_lane_wedge(&store, "wr1");
    record_done_invocation(&store, &eid);
    let vehicle = store
        .transact(|tx| Ok(tx.execution(&eid)?.unwrap()))
        .unwrap();
    assert_eq!(
        vehicle.next_role, None,
        "the seed vehicle carries no Review continuation, so suppression pins the shared predicate"
    );
    insert_review_arm(
        &store,
        &work_id,
        ArmState::Armed,
        None,
        Some(&eid),
        Some(i64::MAX),
    );
    let c = census(&store);
    assert!(
        !c.judgment_waits.items.iter().any(|i| matches!(
            i,
            JudgmentWaitItem::ReviewLaneWedge { execution_id, .. } if *execution_id == eid
        )),
        "a request-less armed arm on a live vehicle suppresses the wedge: {c:?}"
    );

    // Same arm, terminal vehicle: the top-level vehicle check in
    // `armed_review_outstanding` makes it not live.
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = seed_review_lane_wedge(&store, "wr2");
    record_done_invocation(&store, &eid);
    let dead = insert_terminal_vehicle(&store, &eid, "wr2");
    insert_review_arm(
        &store,
        &work_id,
        ArmState::Armed,
        None,
        Some(&dead),
        Some(i64::MAX),
    );
    let c = census(&store);
    assert!(
        c.judgment_waits.items.iter().any(|i| matches!(
            i,
            JudgmentWaitItem::ReviewLaneWedge { execution_id, .. } if *execution_id == eid
        )),
        "a request-less armed arm on a terminal vehicle must not hide the wedge: {c:?}"
    );
}

/// #860 review: a request-less armed arm on a live vehicle stops being
/// live once a newer round for the same head supersedes it, so the
/// wedge surfaces.
#[test]
fn waiting_review_lane_wedge_surfaces_despite_superseded_requestless_arm() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = seed_review_lane_wedge(&store, "wsup");
    record_done_invocation(&store, &eid);
    // `armed_seq = 1` is older than the sealed round, so the round
    // supersedes the arm.
    insert_review_arm(&store, &work_id, ArmState::Armed, None, Some(&eid), Some(1));
    let c = census(&store);
    assert!(
        c.judgment_waits.items.iter().any(|i| matches!(
            i,
            JudgmentWaitItem::ReviewLaneWedge { execution_id, .. } if *execution_id == eid
        )),
        "a superseded request-less armed arm must not hide the wedge: {c:?}"
    );
}

#[test]
fn waiting_review_lane_wedge_suppressed_by_live_writer_or_arm() {
    // An unresolved writer owns the lane's next evidence.
    let store = SqliteStore::in_memory(1).unwrap();
    let (_work_id, eid) = seed_review_lane_wedge(&store, "ws1");
    record_unresolved_invocation(&store, &eid);
    let c = census(&store);
    assert!(
        !c.judgment_waits.items.iter().any(|i| matches!(
            i,
            JudgmentWaitItem::ReviewLaneWedge { execution_id, .. } if *execution_id == eid
        )),
        "an unresolved writer suppresses the wedge item: {c:?}"
    );

    // An armed arm with a pending dispatched request also owns it.
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = seed_review_lane_wedge(&store, "ws2");
    record_done_invocation(&store, &eid);
    insert_review_arm(
        &store,
        &work_id,
        ArmState::Armed,
        Some("review-860-pending"),
        None,
        Some(1),
    );
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertRequest {
                request: InvocationRequest {
                    request_id: "review-860-pending".into(),
                    work_id: work_id.clone(),
                    execution_id: eid.clone(),
                    role: InvocationRole::Review,
                    spec_revision: 1,
                    payload: serde_json::json!({}),
                    adapter_binding: None,
                    placement: None,
                    resume_note: None,
                },
            })
        })
        .unwrap();
    let c = census(&store);
    assert!(
        !c.judgment_waits.items.iter().any(|i| matches!(
            i,
            JudgmentWaitItem::ReviewLaneWedge { execution_id, .. } if *execution_id == eid
        )),
        "a live armed arm with a pending request suppresses the wedge item: {c:?}"
    );
}

#[test]
fn source_gate_holds_and_human_judgment_waits_surface() {
    let store = SqliteStore::in_memory(2).unwrap();
    // A Work with declared sources starts at needs_check.
    let issue = IssueRef {
        repository: repo(),
        issue: IssueId::trusted("42"),
        display_number: Some(42),
    };
    let (w_gated, _e_gated) = submit_with_sources(
        &store,
        "gate",
        vec![SourceSnapshot {
            issue,
            source_revision: "rev-1".into(),
            content_digest: "digest-1".into(),
        }],
    );
    let (w_hj, e_hj) = submit(&store, "hj");
    set_waiting(&store, &e_hj, WaitingReason::HumanJudgment);

    let c = census(&store);
    let items = &c.source_gate_holds.items;
    assert!(
        items.iter().any(|i| matches!(
            i,
            SourceGateItem::SourceGateHold {
                work_id,
                source_gate: SourceGate::NeedsCheck,
                ..
            } if *work_id == w_gated
        )),
        "{c:?}"
    );
    assert!(
        items.iter().any(|i| matches!(
            i,
            SourceGateItem::HumanJudgmentWait {
                work_id,
                execution_id,
                ..
            } if *work_id == w_hj && *execution_id == e_hj
        )),
        "{c:?}"
    );
}

#[test]
fn every_detector_is_individually_bounded() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "cap");
    record_done_invocation(&store, &eid);
    // Three uncovered rounds on three targets → three unjudged rounds
    // and three orphans.
    for object in ["sha-1", "sha-2", "sha-3"] {
        open_change(&store, &work_id, object, NOW);
        seal_review(&store, &work_id, object, &["f"], Some(&eid), NOW);
    }
    store
        .transact(|tx| {
            for i in 0..3 {
                tx.apply(&Effect::RecordOutboxHold {
                    action_id: format!("hold-{i}"),
                    work_id: work_id.clone(),
                    hold_kind: OutboxHoldKind::Skipped,
                    reason: "host_mismatch".into(),
                })?;
            }
            Ok(())
        })
        .unwrap();
    let bounds = CensusBounds {
        item_limit: 2,
        deferral_age_events: 256,
    };
    let c = census_with(&store, &bounds);
    assert_eq!(c.judgment_waits.limit, 2);
    assert_eq!(c.released_wait_blocked.limit, 2);
    assert_eq!(c.orphaned_findings.limit, 2);
    assert_eq!(c.parked_selector_starvation.limit, 2);
    assert_eq!(c.source_gate_holds.limit, 2);
    assert_eq!(c.outbox_holds.limit, 2);
    // judgment_waits carries 3 unjudged rounds (cap 2).
    assert_eq!(c.judgment_waits.items.len(), 2);
    assert_eq!(c.judgment_waits.total, 3);
    assert!(c.judgment_waits.truncated);
    // orphaned_findings carries 3 occurrences (cap 2).
    assert_eq!(c.orphaned_findings.items.len(), 2);
    assert_eq!(c.orphaned_findings.total, 3);
    assert!(c.orphaned_findings.truncated);
    // outbox_holds carries 3 recorded holds (cap 2).
    assert_eq!(c.outbox_holds.items.len(), 2);
    assert_eq!(c.outbox_holds.total, 3);
    assert!(c.outbox_holds.truncated);
}

#[test]
fn superseded_rounds_are_flagged_not_hidden() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "sup");
    record_done_invocation(&store, &eid);
    open_change(&store, &work_id, "sha-same", NOW);
    // Two rounds on the SAME target: a changed occurrence set seals a
    // new round and supersedes the first — both stay reported, the
    // older flagged `superseded`.
    seal_review(&store, &work_id, "sha-same", &["old-f"], Some(&eid), NOW);
    seal_review(&store, &work_id, "sha-same", &["new-f"], Some(&eid), NOW);
    let c = census(&store);
    let rounds = unjudged_rounds(&c);
    assert_eq!(rounds.len(), 2, "{c:?}");
    let superseded: Vec<bool> = rounds
        .iter()
        .map(|i| match i {
            JudgmentWaitItem::UnjudgedRound { superseded, .. } => *superseded,
            _ => unreachable!(),
        })
        .collect();
    assert_eq!(
        superseded,
        vec![true, false],
        "the older same-target round is superseded"
    );
}

#[test]
fn unreadable_records_are_reported_never_dropped() {
    // File-backed store so a second connection can plant undecodable
    // rows the typed API can never write.
    let unique = format!(
        "taisan-census-unreadable-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    );
    let root = std::env::temp_dir().join(unique);
    std::fs::create_dir_all(&root).unwrap();
    let db = root.join("store.db");
    let store = SqliteStore::open(&db, 1).unwrap();
    let (work_id, eid) = submit(&store, "u1");
    open_change(&store, &work_id, "sha-u", NOW);
    seal_review(&store, &work_id, "sha-u", &["f-1"], Some(&eid), NOW);
    let round_id = store
        .transact(|tx| Ok(tx.rounds_for_work(&work_id)?.pop().unwrap().id))
        .unwrap();
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        // A judgment row whose decisions payload is not JSON: the
        // round's coverage becomes unreadable, reported — never
        // silently treated as covered or clean.
        conn.execute(
            "INSERT INTO round_judgments (id, work_id, round_id, set_digest, \
             decisions, actor_id, seq) VALUES ('judg-bad', ?1, ?2, 'd', \
             'not-json', 'op', 999999)",
            rusqlite::params![work_id.0, round_id],
        )
        .unwrap();
        // A commands row whose canonical payload is undecodable.
        conn.execute(
            "INSERT INTO commands (origin, actor_kind, actor_id, \
             idempotency_key, payload_digest, canonical_payload, \
             command_id, decision, seq) VALUES ('cli', 'human', 'op', \
             'bad-key', 'd', X'FFFE', 'cmd-bad', \
             '{\"status\":\"accepted\"}', 999998)",
            [],
        )
        .unwrap();
    }
    let c = census(&store);
    let unreadable: Vec<&JudgmentWaitItem> = c
        .judgment_waits
        .items
        .iter()
        .filter(|i| {
            matches!(
                i,
                JudgmentWaitItem::UnreadableRecord { .. }
                    | JudgmentWaitItem::UnreadableCommand { .. }
            )
        })
        .collect();
    assert!(
        unreadable.iter().any(|i| matches!(
            i,
            JudgmentWaitItem::UnreadableRecord { record, .. } if record == "round_judgments"
        )),
        "corrupt judgment row must surface: {c:?}"
    );
    assert!(
        unreadable.iter().any(|i| matches!(
            i,
            JudgmentWaitItem::UnreadableCommand { command_id, .. } if command_id == "cmd-bad"
        )),
        "corrupt command payload must surface: {c:?}"
    );
    // The round's coverage is unprovable → still reported as an open
    // wait, not silently dropped.
    assert!(!unjudged_rounds(&c).is_empty(), "{c:?}");
    drop(store);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn census_is_read_only() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "ro");
    open_change(&store, &work_id, "sha-ro", NOW);
    seal_review(&store, &work_id, "sha-ro", &["f"], Some(&eid), NOW);
    pause_execution(&store, &eid, "repair: needs human");
    let before = store.transact(|tx| tx.last_seq()).unwrap();
    let commands_before = store
        .transact(|tx| Ok(tx.commands().unwrap().len()))
        .unwrap();
    let _ = census(&store);
    let after = store.transact(|tx| tx.last_seq()).unwrap();
    let commands_after = store
        .transact(|tx| Ok(tx.commands().unwrap().len()))
        .unwrap();
    assert_eq!(before, after, "census must not allocate sequence");
    assert_eq!(commands_before, commands_after, "census records nothing");
}

/// #806: the census lists attention as a covered class — a derivable
/// Attention version the current state supersedes (a decided Work's
/// recorded arm drop) is the attention reconciler's outstanding set,
/// reported by item and counted in context, bounded like every other
/// section.
#[test]
fn the_attention_detector_lists_unretired_superseded_versions() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "att-1");
    // A bound arm drop's durable record on the Work's ledger.
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertRecoveryDecision {
                decision: RecoveryDecision {
                    id: "rd-1".into(),
                    work_id: work_id.clone(),
                    execution_id: Some(eid.clone()),
                    classification: "review_arm_dropped:arm_bound".into(),
                    signature: None,
                    prerequisites: vec![],
                    detail: "review arm a-1 dropped: arm_bound".into(),
                    usage_after: serde_json::to_value(WorkUsage::new(&work_id)).unwrap_or_default(),
                    seq,
                },
            })
        })
        .unwrap();

    // Live: the item is open — actionable, not an anomaly.
    let c = census(&store);
    assert!(
        c.attention.items.is_empty() && c.attention.total == 0,
        "an open item is not a reconciler anomaly: {:?}",
        c.attention
    );
    assert_eq!(
        c.attention.context.as_ref().and_then(|v| v.get("open")),
        Some(&serde_json::json!(1)),
        "the open count is reported: {:?}",
        c.attention
    );

    // The outcome is decided — the drop is now the reconciler's
    // outstanding retirement.
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            let mut e = tx.execution(&eid)?.unwrap();
            e.state = ExecutionState::Succeeded;
            e.terminal_code = Some("succeeded".into());
            e.outcome = Some(Outcome {
                state: ExecutionState::Succeeded,
                code: Some("succeeded".into()),
                detail: None,
                evidence_refs: vec![],
                recorded_seq: seq,
            });
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: ExecutionState::Queued,
            })
        })
        .unwrap();
    let c = census(&store);
    assert_eq!(c.attention.total, 1, "{:?}", c.attention);
    let item = &c.attention.items[0];
    assert_eq!(item.scope, work_id);
    assert_eq!(item.superseded, "work_terminal");
    assert!(item.bound);

    // The reconciler's ordinary ack effect retires it — the anomaly
    // drains without any census mutation.
    let attention_id = item.attention_id.clone();
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertAttentionAck {
                work_id,
                attention_id,
                actor_id: "attention-reconciler".into(),
            })
        })
        .unwrap();
    let c = census(&store);
    assert!(
        c.attention.items.is_empty() && c.attention.total == 0,
        "a retired version leaves the outstanding set: {:?}",
        c.attention
    );
}

/// Shadow review of #806: a corrupt Attention-derivation record
/// (`recovery_decisions` is read only by the attention scan, not the
/// earlier census WorkScan) must surface as an unreadable record
/// leading `judgment_waits` — never be swallowed into an applicable
/// empty detector section that reads as a clean bill.
#[test]
fn an_unreadable_attention_derivation_record_is_reported_not_swallowed() {
    let unique = format!(
        "taisan-census-attention-corrupt-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    );
    let root = std::env::temp_dir().join(unique);
    std::fs::create_dir_all(&root).unwrap();
    let db = root.join("store.db");
    let store = SqliteStore::open(&db, 1).unwrap();
    let (work_id, eid) = submit(&store, "att-corrupt");
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertRecoveryDecision {
                decision: RecoveryDecision {
                    id: "rd-corrupt".into(),
                    work_id: work_id.clone(),
                    execution_id: Some(eid.clone()),
                    classification: "review_arm_dropped:arm_bound".into(),
                    signature: None,
                    prerequisites: vec![],
                    detail: "review arm a-1 dropped: arm_bound".into(),
                    usage_after: serde_json::to_value(WorkUsage::new(&work_id)).unwrap_or_default(),
                    seq,
                },
            })
        })
        .unwrap();
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute(
            "UPDATE recovery_decisions SET usage_after = 'not-json' WHERE work_id = ?1",
            rusqlite::params![work_id.0],
        )
        .unwrap();
    }
    let bounds = CensusBounds {
        item_limit: 1,
        deferral_age_events: 256,
    };
    let c = census_with(&store, &bounds);
    assert_eq!(
        c.judgment_waits.items.len(),
        1,
        "the unreadable record leads under the item cap: {:?}",
        c.judgment_waits
    );
    assert!(
        matches!(
            &c.judgment_waits.items[0],
            JudgmentWaitItem::UnreadableRecord { record, .. }
                if record == "attention_derivation"
        ),
        "the corrupt Attention derivation read must surface: {:?}",
        c.judgment_waits
    );
    assert!(
        !c.attention.applicable,
        "an unavailable scan must not carry the applicable:true clean-bill shape: {:?}",
        c.attention
    );
    assert!(
        c.attention
            .note
            .as_deref()
            .is_some_and(|note| note.contains("unavailable")),
        "an unavailable scan must not read as a clean bill: {:?}",
        c.attention
    );
    assert_eq!(
        c.attention
            .context
            .as_ref()
            .and_then(|v| v.get("scan"))
            .and_then(|v| v.as_str()),
        Some("unavailable"),
        "the detector context names the unavailable scan: {:?}",
        c.attention
    );
    drop(store);
    let _ = std::fs::remove_dir_all(&root);
}
