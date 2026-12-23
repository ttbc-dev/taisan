//! Anomaly-census contract tests (issue #150): the bounded read-only
//! inventory of stuck lane states. All fixtures are synthetic — no real
//! installation state, no live host.

use std::collections::BTreeSet;

use workloop_core::arm::{ArmRequest, ArmSource, BindingProvenance, ChangeBinding, arm_review};
use workloop_core::census::{
    AnomalyCensus, CensusBounds, FindingOwnership, JudgmentWaitItem, OrphanedFinding,
    SourceGateItem, anomaly_census,
};
use workloop_core::command::*;
use workloop_core::coverage::{CoverageClass, ReviewCoverage};
use workloop_core::domain::*;
use workloop_core::executor::{
    CollectionEntry, EXECUTOR_PROTOCOL_V1, ExecutorBinding, ExecutorBindingFields,
    ExecutorCollection, ExecutorCollectionRecord, ExecutorCollectionState, ExecutorCommandV1,
    ExecutorIdentity, ExecutorLimits, ExecutorOperation, ExecutorReconcile, OperationKind,
    VerificationRunRecord, collection_digest, item_content_digest,
};
use workloop_core::identity::*;
use workloop_core::observation::*;
use workloop_core::ports::ProcessEvidence;
use workloop_core::store::*;
use workloop_core::work::{HostTemplate, WorkloopConfig, handle_command, handle_observation};
use workloop_core::worker::{WorkerRequestExport, WorkerRequestExportState};
use workloop_store::retention::{
    CategoryLimits, CategorySettings, PinState, PlanBounds, RetainedBody,
};
use workloop_store::sqlite::{RunLeaseOwner, SqliteStore};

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
        .transact_deferred(|tx| anomaly_census(tx, bounds, &host()))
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

// --- #330: the reconciler census counts every record store ----------

fn class_count<'a>(c: &'a AnomalyCensus, name: &str) -> &'a workloop_core::census::RecordClassItem {
    c.record_classes
        .items
        .iter()
        .find(|i| i.class == name)
        .unwrap_or_else(|| panic!("record_classes lacks {name}: {:?}", c.record_classes))
}

fn executor_identity(request_id: &str) -> ExecutorIdentity {
    ExecutorIdentity {
        installation_id: "install-a".into(),
        endpoint_id: "executor-a".into(),
        endpoint_identity_digest: "a".repeat(64),
        bound_incarnation_id: "boot-7f1c".into(),
        request_id: request_id.into(),
        invocation_id: format!("inv-{request_id}"),
        request_digest: "b".repeat(64),
    }
}

fn executor_binding(request_id: &str) -> ExecutorBinding {
    ExecutorBinding::new(ExecutorBindingFields {
        installation_id: "install-a".into(),
        endpoint_id: "executor-a".into(),
        endpoint_identity_digest: "a".repeat(64),
        bound_incarnation_id: "boot-7f1c".into(),
        protocol_version: EXECUTOR_PROTOCOL_V1.into(),
        capabilities_digest: "e".repeat(64),
        launch_config_digest: "c".repeat(64),
        request_id: request_id.into(),
        invocation_id: format!("inv-{request_id}"),
        request_digest: "b".repeat(64),
        deadline_unix_ms: 1_800_000_000_000,
        limits: ExecutorLimits {
            max_input_bytes: 4 * 1024 * 1024,
            max_output_bytes: 4 * 1024 * 1024,
            max_item_count: 64,
            operation_timeout_ms: 3_600_000,
        },
    })
    .expect("binding seals")
}

/// INV-002: the reconciler census counts non-terminal records across
/// every record store — the executor ledger, intake, retention, the
/// run lease, exports, review arms — not only records attached to a
/// Work. Every inventory class appears in the section, each seeded
/// class reports its live count, and an unseeded class reports `0`.
#[test]
fn the_reconciler_census_counts_every_record_store() {
    let store = SqliteStore::in_memory(2).unwrap();
    let dir = std::env::temp_dir().join(format!("workloop-census-classes-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // A gated Work (needs_check) plus a live execution, an unresolved
    // invocation, and a pending dispatch request.
    let (_w_gated, _e_gated) = submit_with_sources(
        &store,
        "gate",
        vec![SourceSnapshot {
            issue: IssueRef {
                repository: repo(),
                issue: IssueId::trusted("42"),
                display_number: Some(42),
            },
            source_revision: "rev-1".into(),
            content_digest: "digest-1".into(),
        }],
    );
    let (w, eid) = submit(&store, "w");
    // A settled Execution carries the discharged stop-intent row
    // below: a resolved invocation under it re-proves nothing once
    // the Execution is terminal — the intent is bookkeeping only.
    let (_w_settled, e_settled) = submit(&store, "w-settled");
    store
        .transact(|tx| {
            let mut e = tx.execution(&e_settled)?.unwrap();
            e.state = ExecutionState::Cancelled;
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: ExecutionState::Queued,
            })
        })
        .unwrap();
    let request_id = format!("{}:inv:0", eid.0);
    let invocation_id = InvocationId("inv-pending".into());
    store
        .transact(|tx| {
            // Sequence stamps for the durable rows below, allocated up
            // front so no `alloc_seq` call nests inside `apply`.
            let mut seqs = (0..11)
                .map(|_| tx.alloc_seq().unwrap())
                .collect::<Vec<_>>()
                .into_iter();
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: invocation_id.clone(),
                    request_id: format!("{}:inv:9", eid.0),
                    execution_id: eid.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Running,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            tx.apply(&Effect::InsertRequest {
                request: InvocationRequest {
                    resume_note: None,
                    placement: None,
                    request_id: request_id.clone(),
                    work_id: w.clone(),
                    execution_id: eid.clone(),
                    role: InvocationRole::Coding,
                    spec_revision: 1,
                    payload: serde_json::json!({}),
                    adapter_binding: None,
                },
            })?;
            tx.apply(&Effect::InsertStopIntent {
                intent: StopIntent {
                    invocation_id: invocation_id.clone(),
                    identities: vec![],
                    recorded_seq: seqs.next().unwrap(),
                },
            })?;
            // A resolved invocation's stop intent under a settled
            // Execution: its proof obligation ended with the settle —
            // discharged bookkeeping the class count skips.
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("inv-done".into()),
                    request_id: format!("{}:inv:8", eid.0),
                    execution_id: e_settled.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            tx.apply(&Effect::InsertStopIntent {
                intent: StopIntent {
                    invocation_id: InvocationId("inv-done".into()),
                    identities: vec![],
                    recorded_seq: seqs.next().unwrap(),
                },
            })?;
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: "act-pending".into(),
                    work_id: w.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: publisher(),
                    action: HostAction::PostComment {
                        change: change(),
                        expected_head: rev("head-1"),
                        marker: "marker".into(),
                        body: "held".into(),
                    },
                    payload_digest: "d".into(),
                    status: HostActionStatus::Pending,
                    authenticated_actor: None,
                    effects: vec![],
                    created_seq: seqs.next().unwrap(),
                },
            })?;
            tx.apply(&Effect::RecordOutboxHold {
                action_id: "act-pending".into(),
                work_id: w.clone(),
                hold_kind: OutboxHoldKind::Deferred,
                reason: "tick_deadline".into(),
            })?;
            tx.apply(&Effect::RecordDeferral {
                execution_id: eid.clone(),
                reason: "capacity".into(),
                diagnostic: "no free slot".into(),
            })?;
            tx.apply(&Effect::InsertReservation {
                reservation: ResourceReservation {
                    resource_key: "res-1".into(),
                    resource: WriteResource::Workspace {
                        workspace_id: "ws-1".into(),
                    },
                    holder: ReservationHolder::External {
                        actor_id: "op".into(),
                    },
                    expires_at_unix_seconds: Some(NOW + 100),
                },
            })?;
            tx.apply(&Effect::ClaimSlot {
                execution_id: eid.clone(),
            })?;
            tx.apply(&Effect::InsertIssueClaims {
                work_id: w.clone(),
                issues: vec![IssueRef {
                    repository: repo(),
                    issue: IssueId::trusted("7"),
                    display_number: Some(7),
                }],
            })?;
            tx.apply(&Effect::InsertRecoveryIntent {
                intent: RecoveryIntent {
                    intent_id: "ri-1".into(),
                    work_id: w.clone(),
                    execution_id: Some(eid.clone()),
                    kind: "resume".into(),
                    due_at_unix_seconds: NOW + 60,
                    generation: 1,
                    evidence_basis: "seq:1".into(),
                    state: RecoveryIntentState::Pending,
                    retirement_reason: None,
                    retirement_generation: None,
                    scheduled_seq: seqs.next().unwrap(),
                },
            })?;
            tx.apply(&Effect::UpsertHandoff {
                handoff: ArtifactHandoff {
                    artifact_id: "art-1".into(),
                    invocation_id: invocation_id.clone(),
                    request_id: request_id.clone(),
                    work_id: w.clone(),
                    execution_id: eid.clone(),
                    base: "base-1".into(),
                    produced: None,
                    manifest_digest: None,
                    state: HandoffState::ExportStarted,
                    invalid_reason: None,
                    attempt: 0,
                    verification_placement: None,
                    recorded_seq: seqs.next().unwrap(),
                },
                expected_seq: 0,
            })?;
            tx.apply(&Effect::InsertAdoptedArtifact {
                artifact: AdoptedArtifact {
                    artifact_id: "adopt-1".into(),
                    work_id: w.clone(),
                    produced: "prod-1".into(),
                    base: "base-1".into(),
                    verification_placement: None,
                    manifest_digest: "m".repeat(64),
                    recorded_seq: seqs.next().unwrap(),
                },
            })?;
            tx.apply(&Effect::UpsertChangeBinding {
                binding: ChangeBinding {
                    repository: repo(),
                    change_request: "cr-1".into(),
                    work_id: w.clone(),
                    target_branch: Some("main".into()),
                    base: None,
                    target_revision: None,
                    provenance: BindingProvenance::Lane,
                    recorded_seq: seqs.next().unwrap(),
                },
                expected_seq: 0,
            })?;
            tx.write_review_coverage(&ReviewCoverage {
                repository: repo(),
                change: change(),
                head: rev("cov-head"),
                class: CoverageClass::NeverRun,
                decision: "arm:arm-1".into(),
                work_id: Some(w.clone()),
                arm_id: Some("arm-1".into()),
                observed_unix_seconds: NOW,
                recorded_seq: seqs.next().unwrap(),
            })?;
            // The executor ledger: a bound request whose start
            // operation carries no receipt yet, a collecting
            // collection, a fenced reconcile cursor, a live
            // verification run.
            tx.apply(&Effect::InsertExecutorBinding {
                binding: executor_binding(&request_id),
            })?;
            let command = ExecutorCommandV1::new(
                executor_identity(&request_id),
                "op-start",
                OperationKind::Start,
                serde_json::json!({"prepared_id": "prep-1"}),
            )
            .expect("command seals");
            tx.apply(&Effect::RecordExecutorCommand {
                operation: ExecutorOperation::new(&command).expect("operation seals"),
            })?;
            let entries = vec![CollectionEntry {
                item_id: "report.json".into(),
                bytes: 6,
                content_digest: item_content_digest(b"report"),
                source: "worker".into(),
            }];
            let collection = ExecutorCollection::new(
                ExecutorCollectionRecord {
                    request_id: request_id.clone(),
                    invocation_id: format!("inv-{request_id}"),
                    collection_id: "col-1".into(),
                    collection_digest: collection_digest(&entries).expect("digest seals"),
                    stop_proof: "d".repeat(64),
                    entries,
                    artifact_ids: vec![],
                    report_truncated: false,
                    log_truncated: false,
                },
                ExecutorCollectionState::Collecting,
                None,
                seqs.next().unwrap(),
            )
            .expect("collection seals");
            tx.apply(&Effect::UpsertExecutorCollection {
                collection,
                expected_seq: 0,
            })?;
            // A settled reconcile cursor is terminal bookkeeping —
            // retained in the table, never counted among the
            // retrying-or-fenced rows. Its request row is consumed so
            // the pending-request count is undisturbed.
            tx.apply(&Effect::InsertRequest {
                request: InvocationRequest {
                    resume_note: None,
                    placement: None,
                    request_id: "req-settled".into(),
                    work_id: w.clone(),
                    execution_id: eid.clone(),
                    role: InvocationRole::Coding,
                    spec_revision: 1,
                    payload: serde_json::json!({}),
                    adapter_binding: None,
                },
            })?;
            tx.apply(&Effect::MarkRequestConsumed {
                request_id: "req-settled".into(),
            })?;
            tx.apply(&Effect::InsertExecutorBinding {
                binding: executor_binding("req-settled"),
            })?;
            tx.apply(&Effect::UpsertExecutorReconcile {
                cursor: ExecutorReconcile {
                    request_id: "req-settled".into(),
                    consecutive_faults: 2,
                    fenced_class: None,
                    next_attempt_unix_ms: NOW * 1000,
                    updated_seq: 0,
                    settled: true,
                },
                expected_seq: 0,
            })?;
            tx.apply(&Effect::UpsertExecutorReconcile {
                cursor: ExecutorReconcile {
                    request_id: request_id.clone(),
                    consecutive_faults: 0,
                    fenced_class: None,
                    next_attempt_unix_ms: NOW * 1000 + 10_000,
                    updated_seq: 0,
                    settled: false,
                },
                expected_seq: 0,
            })?;
            tx.apply(&Effect::UpsertVerificationRun {
                run: VerificationRunRecord {
                    verification_id: "verify/art-1".into(),
                    artifact_id: "art-1".into(),
                    endpoint_id: "executor-a".into(),
                    bound_incarnation_id: "boot-7f1c".into(),
                    endpoint_identity_digest: "a".repeat(64),
                    protocol_version: EXECUTOR_PROTOCOL_V1.into(),
                    capabilities_digest: "e".repeat(64),
                    launch_config_digest: "c".repeat(64),
                    request_digest: "b".repeat(64),
                    deadline_unix_seconds: NOW + 600,
                    phase: "bound".into(),
                    stop_intent: false,
                    collection_body: None,
                    collection_digest: None,
                    detail: None,
                    updated_seq: 0,
                },
                expected_seq: 0,
            })?;
            // The worker-request export that never bound — tolerated
            // residue the census must still count.
            tx.apply(&Effect::InsertWorkerRequestExport {
                export: WorkerRequestExport {
                    invocation_id: invocation_id.clone(),
                    request_id: request_id.clone(),
                    profile_id: "fixture-worker-v0.1".into(),
                    workspace_root: dir.to_string_lossy().into_owned(),
                    digest: "f".repeat(64),
                    state: WorkerRequestExportState::Exported,
                    process_identity: None,
                },
            })?;
            // The intake store: an open run holding a pending
            // candidate — neither attached to a lane Work.
            tx.apply(&Effect::InsertIntakeRun {
                run: IntakeRun {
                    run_id: "run-1".into(),
                    trigger: IntakeTrigger::ScheduledInterval,
                    selector_id: AdapterId::trusted("ref-selector"),
                    selector_version: 1,
                    policy_revision: 7,
                    settings_revision: Some("set-3".into()),
                    state: IntakeRunState::Open,
                    detail_code: None,
                    request_payload: br#"{"schema_version":1}"#.to_vec(),
                    request_digest: "req-1".into(),
                    owner_pid: 4242,
                    owner_started_at: "Mon Jan  1 00:00:00 2024".into(),
                    owner_nonce: format!("nonce-{}", eid.0),
                    created_unix_seconds: NOW,
                    finished_unix_seconds: None,
                    recorded_seq: seqs.next().unwrap(),
                },
            })?;
            tx.apply(&Effect::AdmitIntakeBatch {
                run_id: "run-1".into(),
                candidates: vec![IntakeCandidate {
                    run_id: "run-1".into(),
                    ordinal: 0,
                    proposal_key: "pk-1".into(),
                    replay_key: "proposal/ref-selector:pk-1".into(),
                    payload: br#"{"schema_version":1}"#.to_vec(),
                    payload_digest: "p-1".into(),
                    status: IntakeCandidateStatus::Pending,
                    status_reason: None,
                    command_id: None,
                    work_id: None,
                    committed_seq: None,
                    recorded_seq: seqs.next().unwrap(),
                }],
            })?;
            Ok(())
        })
        .unwrap();

    // A pending review arm, recorded through the same entry point a
    // webhook event takes.
    arm_review(
        &store,
        &config(),
        &ArmRequest {
            change: change(),
            event_head: rev("arm-head"),
            source: ArmSource::Webhook,
            author: Some("human-author".into()),
            delivery: None,
            emitted_at_unix_seconds: Some(NOW),
            source_branch: None,
            target_branch: Some("main".into()),
            base: None,
            target_revision: None,
            asserts_live: false,
        },
        NOW,
    )
    .unwrap();

    // The retention store: a live catalog body plus an open reclaim
    // plan with a pending entry.
    let body_path = dir.join("body-1");
    std::fs::write(&body_path, vec![0u8; 8]).unwrap();
    store
        .register_retained_body(&RetainedBody {
            body_id: "body-1".into(),
            category: "cas".into(),
            size_bytes: 8,
            created_at: NOW - 10_000,
            pin_state: PinState::None,
            path: "body-1".into(),
        })
        .unwrap();
    let mut settings = CategorySettings::new();
    settings.insert("cas".into(), CategoryLimits::new(Some(100), None));
    let plan = store
        .reclaim_plan_create(
            &settings,
            &PlanBounds {
                max_bodies: 256,
                max_bytes: 1 << 30,
            },
            &dir,
            &[],
            NOW,
        )
        .unwrap();
    assert_eq!(plan.status, "open");

    // The run lease: a live holder.
    let lease_owner = RunLeaseOwner {
        pid: 4242,
        started_at: "Mon Jan  1 00:00:00 2024".into(),
        nonce: format!("nonce-{}", plan.plan_id),
    };
    store
        .acquire_run_lease(
            &lease_owner,
            |id| ProcessEvidence::Alive {
                identity: id.clone(),
            },
            NOW,
        )
        .expect("the lease acquires");

    // An unjudged sealed round.
    seal_review(&store, &w, "sha-classes", &["f-1"], Some(&eid), NOW);

    let c = census(&store);
    assert!(c.record_classes.applicable);
    for item in &c.record_classes.items {
        assert!(
            item.error.is_none(),
            "{} read failed: {:?}",
            item.class,
            item.error
        );
        assert!(item.count.is_some());
    }
    let counts: std::collections::BTreeMap<&str, usize> = c
        .record_classes
        .items
        .iter()
        .map(|i| (i.class.as_str(), i.count.unwrap()))
        .collect();
    for class in workloop_core::ownership::RECORD_CLASSES {
        assert!(
            counts.contains_key(class.name),
            "inventory class {} missing from the census",
            class.name
        );
    }
    assert_eq!(counts["works_source_gate"], 1);
    assert_eq!(counts["executions_nonterminal"], 2);
    assert_eq!(counts["invocations_unresolved"], 1);
    assert_eq!(counts["invocation_requests_pending"], 1);
    assert_eq!(counts["resource_reservations_held"], 1);
    assert_eq!(counts["capacity_slots_held"], 1);
    assert_eq!(counts["outbox_holds"], 1);
    assert_eq!(counts["host_action_intents"], 1);
    assert_eq!(counts["stop_intents"], 1);
    assert_eq!(counts["artifact_handoffs"], 1);
    assert_eq!(counts["adopted_artifacts"], 1);
    assert_eq!(counts["deferrals"], 1);
    assert_eq!(counts["run_lease"], 1);
    assert_eq!(counts["recovery_intents"], 1);
    assert_eq!(counts["body_catalog"], 1);
    assert_eq!(counts["worker_request_exports"], 1);
    assert_eq!(counts["bound_requests"], 1);
    assert_eq!(counts["executor_collections"], 1);
    assert_eq!(counts["executor_reconcile_cursors"], 1);
    assert_eq!(counts["verification_runs"], 1);
    assert_eq!(
        counts["reclaim_plans"], 2,
        "one open plan plus its pending entry"
    );
    assert_eq!(counts["intake_runs"], 1);
    assert_eq!(counts["intake_candidates"], 1);
    assert_eq!(counts["review_arms"], 1);
    assert_eq!(counts["review_coverage"], 1);
    assert_eq!(
        counts["issue_claims"], 2,
        "the gated submit's declared-source claim plus the manual claim"
    );
    assert_eq!(counts["unjudged_rounds"], 1);

    store.release_run_lease(&lease_owner).unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// Round-12 finding: `capacity_deferred` is terminal as a stored status
/// (never retried by mutating the row, not recovery work) — the
/// intake_candidates census must not report it as unrevisited
/// non-terminal work forever.
#[test]
fn a_capacity_deferred_intake_candidate_is_not_counted_as_unrevisited() {
    let store = SqliteStore::in_memory(1).unwrap();
    store
        .transact(|tx| {
            let seq = tx.alloc_seq().unwrap();
            tx.apply(&Effect::InsertIntakeRun {
                run: IntakeRun {
                    run_id: "run-defer".into(),
                    trigger: IntakeTrigger::ScheduledInterval,
                    selector_id: AdapterId::trusted("ref-selector"),
                    selector_version: 1,
                    policy_revision: 7,
                    settings_revision: None,
                    state: IntakeRunState::Open,
                    detail_code: None,
                    request_payload: br#"{"schema_version":1}"#.to_vec(),
                    request_digest: "req-defer".into(),
                    owner_pid: 4242,
                    owner_started_at: "Mon Jan  1 00:00:00 2024".into(),
                    owner_nonce: "nonce-defer".into(),
                    created_unix_seconds: NOW,
                    finished_unix_seconds: None,
                    recorded_seq: seq,
                },
            })?;
            let seq = tx.alloc_seq().unwrap();
            tx.apply(&Effect::AdmitIntakeBatch {
                run_id: "run-defer".into(),
                candidates: vec![IntakeCandidate {
                    run_id: "run-defer".into(),
                    ordinal: 0,
                    proposal_key: "pk-defer".into(),
                    replay_key: "proposal/ref-selector:pk-defer".into(),
                    payload: br#"{"schema_version":1}"#.to_vec(),
                    payload_digest: "p-defer".into(),
                    status: IntakeCandidateStatus::Pending,
                    status_reason: None,
                    command_id: None,
                    work_id: None,
                    committed_seq: None,
                    recorded_seq: seq,
                }],
            })?;
            let seq = tx.alloc_seq().unwrap();
            tx.apply(&Effect::UpdateIntakeCandidate {
                candidate: IntakeCandidate {
                    run_id: "run-defer".into(),
                    ordinal: 0,
                    proposal_key: "pk-defer".into(),
                    replay_key: "proposal/ref-selector:pk-defer".into(),
                    payload: br#"{"schema_version":1}"#.to_vec(),
                    payload_digest: "p-defer".into(),
                    status: IntakeCandidateStatus::CapacityDeferred,
                    status_reason: Some("capacity_exhausted".into()),
                    command_id: None,
                    work_id: None,
                    committed_seq: None,
                    recorded_seq: seq,
                },
                expected_status: IntakeCandidateStatus::Pending,
            })?;
            Ok(())
        })
        .unwrap();

    let c = census(&store);
    let item = class_count(&c, "intake_candidates");
    assert!(item.error.is_none(), "{item:?}");
    assert_eq!(
        item.count,
        Some(0),
        "a deferred candidate is terminal, not unrevisited work: {item:?}"
    );
}

/// INV-005: a dispatch-pending request and a fenced reconcile cursor
/// both count in the census — the pending request class and the
/// fenced/retrying cursor class are visible, never silently parked.
#[test]
fn fenced_and_pending_requests_are_counted() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_w, eid) = submit(&store, "pending");
    let request_id = format!("{}:inv:0", eid.0);
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertRequest {
                request: InvocationRequest {
                    resume_note: None,
                    placement: None,
                    request_id: request_id.clone(),
                    work_id: _w.clone(),
                    execution_id: eid.clone(),
                    role: InvocationRole::Coding,
                    spec_revision: 1,
                    payload: serde_json::json!({}),
                    adapter_binding: None,
                },
            })?;
            tx.apply(&Effect::InsertExecutorBinding {
                binding: executor_binding(&request_id),
            })?;
            tx.apply(&Effect::UpsertExecutorReconcile {
                cursor: ExecutorReconcile {
                    request_id: request_id.clone(),
                    consecutive_faults: 5,
                    fenced_class: Some("unreachable".into()),
                    next_attempt_unix_ms: NOW * 1000 + 10_000,
                    updated_seq: 0,
                    settled: false,
                },
                expected_seq: 0,
            })?;
            Ok(())
        })
        .unwrap();

    let c = census(&store);
    assert_eq!(
        class_count(&c, "invocation_requests_pending").count,
        Some(1)
    );
    let cursor = class_count(&c, "executor_reconcile_cursors");
    assert_eq!(cursor.count, Some(1));
    // The fenced cursor is a retrying row with its attention path —
    // never silently parked outside every revisitor.
    assert!(
        cursor
            .revisit
            .contains(&workloop_core::ownership::Revisit::Attention)
    );
}

/// A binding committed before any operation row — the insert lands
/// separately ahead of dispatch — is stranded bound state the
/// `bound_requests` class counts. A consumed request's binding is
/// discharged bookkeeping and never counted.
#[test]
fn a_binding_without_operations_on_a_pending_request_is_counted() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, eid) = submit(&store, "bind");
    let stranded = format!("{}:inv:0", eid.0);
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertRequest {
                request: InvocationRequest {
                    resume_note: None,
                    placement: None,
                    request_id: stranded.clone(),
                    work_id: w.clone(),
                    execution_id: eid.clone(),
                    role: InvocationRole::Coding,
                    spec_revision: 1,
                    payload: serde_json::json!({}),
                    adapter_binding: None,
                },
            })?;
            tx.apply(&Effect::InsertExecutorBinding {
                binding: executor_binding(&stranded),
            })?;
            Ok(())
        })
        .unwrap();

    let c = census(&store);
    assert_eq!(
        class_count(&c, "bound_requests").count,
        Some(1),
        "a pending request's unoperated binding is a non-terminal bound request"
    );
}

/// INV-010: an `exported`-never-`bound` worker_request_export is
/// tolerated residue — never a stop proof, never deleted — but the
/// census counts it so the stranded record is visible.
#[test]
fn unbound_exports_are_counted() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_w, eid) = submit(&store, "exp");
    let (_w2, eid2) = submit(&store, "exp2");
    store
        .transact(|tx| {
            for (n, eid, state) in [
                ("exp-stranded", &eid, WorkerRequestExportState::Exported),
                ("exp-bound", &eid2, WorkerRequestExportState::Bound),
            ] {
                tx.apply(&Effect::InsertInvocation {
                    invocation: Invocation {
                        id: InvocationId(format!("inv-{n}")),
                        request_id: format!("{}:{n}", eid.0),
                        execution_id: eid.clone(),
                        role: InvocationRole::Coding,
                        state: InvocationState::Running,
                        process_identity: None,
                        required_artifacts: vec![],
                        evidence_refs: vec![],
                        descendants: vec![],
                    },
                })?;
                tx.apply(&Effect::InsertWorkerRequestExport {
                    export: WorkerRequestExport {
                        invocation_id: InvocationId(format!("inv-{n}")),
                        request_id: format!("{}:{n}", eid.0),
                        profile_id: "fixture-worker-v0.1".into(),
                        workspace_root: "/tmp/x".into(),
                        digest: "f".repeat(64),
                        state,
                        process_identity: (state == WorkerRequestExportState::Bound)
                            .then(|| "4242@boot".to_string()),
                    },
                })?;
            }
            Ok(())
        })
        .unwrap();
    let c = census(&store);
    assert_eq!(
        class_count(&c, "worker_request_exports").count,
        Some(1),
        "only the stranded exported row counts"
    );
    // It is still there — counted, never reclaimed.
    assert_eq!(
        store
            .transact(|tx| tx.worker_request_exports())
            .unwrap()
            .len(),
        2
    );
}

/// INV-004 (round-2 finding): a Work whose review_rounds row is
/// undecodable fails the whole `rounds_for_work` read, so the
/// unjudged count cannot be proven — the class reports `error`
/// instead of a numeric count that silently omits the unreadable
/// Work. Other classes still count; per-class failure isolation is
/// the census's contract.
#[test]
fn an_unreadable_round_table_surfaces_as_a_class_error() {
    let unique = format!(
        "taisan-census-unjudged-{}-{}",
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
    let (work_id, _eid) = submit(&store, "ur");
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        // A round row whose `target` payload is not JSON: the typed
        // read of the whole round table for this work fails.
        conn.execute(
            "INSERT INTO review_rounds (id, work_id, target, source, \
             completeness, set_digest, generation, seq) VALUES \
             ('round-bad', ?1, 'not-json', 'reviewer', 'complete', 'd', 1, 999997)",
            rusqlite::params![work_id.0],
        )
        .unwrap();
    }

    let c = census(&store);
    assert!(
        c.judgment_waits.items.iter().any(|i| matches!(
            i,
            JudgmentWaitItem::UnreadableRecord { record, .. } if record == "review_rounds"
        )),
        "the unreadable round table is reported: {c:?}"
    );
    let class = class_count(&c, "unjudged_rounds");
    assert!(class.count.is_none(), "{class:?}");
    assert!(
        class.error.is_some(),
        "the failed read reports as a class error, never a count: {class:?}"
    );
    // Other classes still report their counts — one class's read
    // failure never masks the rest of the inventory.
    assert!(class_count(&c, "works_source_gate").count.is_some());
    assert!(class_count(&c, "review_arms").count.is_some());

    drop(store);
    let _ = std::fs::remove_dir_all(&root);
}

/// Round-9 finding: the unjudged_rounds class counts over three
/// tables — a failed read of `finding_occurrences` or
/// `round_judgments` for a scanned round makes the count unprovable
/// the same way an unreadable `review_rounds` table does, so the
/// class reports error, never a numeric count.
#[test]
fn an_unreadable_occurrence_or_judgment_surfaces_as_a_class_error() {
    let unique = format!(
        "taisan-census-perround-{}-{}",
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
    let (work_id, _eid) = submit(&store, "pr-occ");
    let (work_id2, _eid2) = submit(&store, "pr-judg");
    seal_round_raw(&store, &work_id, "obj-occ", "complete", &["k1"]);
    seal_round_raw(&store, &work_id2, "obj-judg", "complete", &["k1"]);
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        // A BLOB in a TEXT-typed column defeats the typed read of the
        // occurrence row — `occurrences` for this round fails.
        conn.execute(
            "UPDATE finding_occurrences SET source_key = x'00ff' \
             WHERE round_id IN (SELECT id FROM review_rounds WHERE work_id = ?1)",
            rusqlite::params![work_id.0],
        )
        .unwrap();
        // A non-JSON `decisions` payload defeats the typed judgment
        // read for this round.
        let round_id2: String = conn
            .query_row(
                "SELECT id FROM review_rounds WHERE work_id = ?1",
                rusqlite::params![work_id2.0],
                |r| r.get(0),
            )
            .unwrap();
        conn.execute(
            "INSERT INTO round_judgments (id, work_id, round_id, \
             set_digest, decisions, actor_id, seq) VALUES \
             ('judg-bad', ?1, ?2, 'd', 'not-json', 'actor', 999997)",
            rusqlite::params![work_id2.0, round_id2],
        )
        .unwrap();
    }

    let c = census(&store);
    assert!(
        c.judgment_waits.items.iter().any(|i| matches!(
            i,
            JudgmentWaitItem::UnreadableRecord { record, .. } if record == "finding_occurrences"
        )),
        "the unreadable occurrence read is reported: {c:?}"
    );
    assert!(
        c.judgment_waits.items.iter().any(|i| matches!(
            i,
            JudgmentWaitItem::UnreadableRecord { record, .. } if record == "round_judgments"
        )),
        "the unreadable judgment read is reported: {c:?}"
    );
    let class = class_count(&c, "unjudged_rounds");
    assert!(class.count.is_none(), "{class:?}");
    assert!(
        class.error.is_some(),
        "a per-round read failure reports as a class error, never a count: {class:?}"
    );

    drop(store);
    let _ = std::fs::remove_dir_all(&root);
}

/// INV-002 (round-3 finding): `source_gate = unavailable` is a hold
/// state — "a hold, not proof of unchanged content" per the
/// SourceGate docs — so the works_source_gate record class counts it
/// and the inventory shape names it (changed|needs_check|unavailable).
#[test]
fn an_unavailable_source_gate_counts() {
    let unique = format!(
        "taisan-census-gate-{}-{}",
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
    let (work_id, _eid) = submit_with_sources(
        &store,
        "gate-unavailable",
        vec![SourceSnapshot {
            issue: IssueRef {
                repository: repo(),
                issue: IssueId::trusted("7"),
                display_number: Some(7),
            },
            source_revision: "rev-1".into(),
            content_digest: "digest-1".into(),
        }],
    );
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute(
            "UPDATE works SET source_gate='unavailable' WHERE id=?1",
            rusqlite::params![work_id.0],
        )
        .unwrap();
    }

    let c = census(&store);
    assert_eq!(
        class_count(&c, "works_source_gate").count,
        Some(1),
        "the unavailable gate is a hold the class counts: {c:?}"
    );

    drop(store);
    let _ = std::fs::remove_dir_all(&root);
}

/// INV-002 (round-3 finding): every coverage class but `covered`
/// names an uncovered head the §6 scan re-arms, retargets, or
/// re-evaluates — failed/incomplete/declined rows are live position
/// records, never terminal bookkeeping. The review_coverage record
/// class counts all five non-covered classes.
#[test]
fn uncovered_coverage_rows_count() {
    let store = SqliteStore::in_memory(1).unwrap();
    store
        .transact(|tx| {
            for (i, class) in [
                CoverageClass::Covered,
                CoverageClass::NeverRun,
                CoverageClass::InFlight,
                CoverageClass::Failed,
                CoverageClass::Incomplete,
                CoverageClass::Declined,
            ]
            .iter()
            .enumerate()
            {
                let recorded_seq = tx.alloc_seq().unwrap();
                tx.write_review_coverage(&ReviewCoverage {
                    repository: repo(),
                    change: change(),
                    head: rev(&format!("head-{i}")),
                    class: *class,
                    decision: "arm:arm-1".into(),
                    work_id: None,
                    arm_id: None,
                    observed_unix_seconds: NOW,
                    recorded_seq,
                })?;
            }
            Ok(())
        })
        .unwrap();

    let c = census(&store);
    assert_eq!(
        class_count(&c, "review_coverage").count,
        Some(5),
        "every non-covered coverage row counts: {c:?}"
    );
}

/// Round-6 finding: a resolved invocation's stop intent is still
/// awaiting its proof while the bound Execution is non-terminal —
/// the settle pass re-proves the recorded identities on resolved
/// invocations, and an unproven one blocks that settle. Only a
/// resolved invocation under a terminal Execution is discharged.
#[test]
fn a_resolved_invocations_intent_counts_until_the_execution_settles() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (_w, eid) = submit(&store, "si-live");
    let (_w2, e_dead) = submit(&store, "si-dead");
    store
        .transact(|tx| {
            let mut e = tx.execution(&e_dead)?.unwrap();
            e.state = ExecutionState::Cancelled;
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: ExecutionState::Queued,
            })
        })
        .unwrap();
    store
        .transact(|tx| {
            let live_seq = tx.alloc_seq()?;
            let dead_seq = tx.alloc_seq()?;
            // A resolved invocation under the still-settling
            // Execution — its intent is still awaiting proof.
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("inv-live".into()),
                    request_id: format!("{}:inv:0", eid.0),
                    execution_id: eid.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            tx.apply(&Effect::InsertStopIntent {
                intent: StopIntent {
                    invocation_id: InvocationId("inv-live".into()),
                    identities: vec![],
                    recorded_seq: live_seq,
                },
            })?;
            // A resolved invocation under a terminal Execution —
            // discharged bookkeeping, never counted.
            tx.apply(&Effect::InsertInvocation {
                invocation: Invocation {
                    id: InvocationId("inv-settled".into()),
                    request_id: format!("{}:inv:0", e_dead.0),
                    execution_id: e_dead.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: None,
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            })?;
            tx.apply(&Effect::InsertStopIntent {
                intent: StopIntent {
                    invocation_id: InvocationId("inv-settled".into()),
                    identities: vec![],
                    recorded_seq: dead_seq,
                },
            })?;
            Ok(())
        })
        .unwrap();

    let c = census(&store);
    assert_eq!(
        class_count(&c, "stop_intents").count,
        Some(1),
        "only the still-settling execution's intent counts: {c:?}"
    );
}
