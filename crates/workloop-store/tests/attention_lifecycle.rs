//! The Attention lifecycle contract (#806). Attention items are
//! derived on read, never stored; their lifecycle is the position they
//! hold in the derivation — `open` while the decision is still owed,
//! `resolved` when the condition no longer derives, `acknowledged`
//! when an `attention_acks` row names the version, and `superseded`
//! when durable state proves the decision is no longer owed.
//!
//! Pinned here:
//!
//! - a decided Work (`Succeeded`/`Cancelled`) owes no re-arm decision for
//!   arm drops recorded at or before its terminal transition — those
//!   versions leave the actionable enumeration as `work_terminal`
//!   supersessions, while a fresh drop recorded after the terminal
//!   outcome is a new obligation that surfaces unless the change's own
//!   proof supersedes it, and a `Failed` Execution's stay actionable;
//! - per-(Execution, drop-reason) fan-out aggregates to one open item —
//!   the newest decision anchors the version so a fresh drop resurfaces
//!   it instead of multiplying it;
//! - unbound `att:arm:` drops supersede on a dead bound subject, a
//!   newer arm for the same change, or a landed binding for a
//!   `binding_unresolvable` drop;
//! - the reconciler retires superseded versions through the ordinary
//!   `InsertAttentionAck` effect, and the bounded `AcknowledgeMany`
//!   Command retires a whole scope/class in one recorded decision.

use workloop_core::arm::*;
use workloop_core::command::*;
use workloop_core::domain::*;
use workloop_core::identity::*;
use workloop_core::observation::Outcome;
use workloop_core::projection::*;
use workloop_core::store::*;
use workloop_core::work::{HostTemplate, WorkloopConfig, handle_command};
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

fn change(id: &str, display: u64) -> ChangeRequestRef {
    ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted(id),
        display_number: Some(display),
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
        declared_capabilities: std::collections::BTreeSet::from([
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

fn found<T>(r: QueryResult<T>) -> T {
    match r {
        QueryResult::Found { value, .. } => value,
        _ => panic!("query must resolve"),
    }
}

fn submit(store: &SqliteStore, key: &str) -> (WorkId, ExecutionId) {
    let d = handle_command(
        store,
        &config(),
        &CommandRequest {
            actor: actor(),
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
        work_id: Some(w),
        effect: CommandEffect::WorkCreated { execution_id },
        ..
    } = d
    else {
        panic!("submit must succeed: {d:?}")
    };
    (w, execution_id)
}

/// The durable lane binding a committed `open_change_request` receipt
/// writes: `(repository, change) -> work`.
fn bind_change(store: &SqliteStore, work_id: &WorkId, change: &ChangeRequestRef) {
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertChangeBinding {
                binding: workloop_core::arm::ChangeBinding {
                    repository: change.repository.clone(),
                    change_request: change.change_request.as_str().to_string(),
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

fn set_state(
    store: &SqliteStore,
    execution: &ExecutionId,
    from: ExecutionState,
    to: ExecutionState,
) {
    store
        .transact(|tx| {
            let terminal_seq = if to.is_terminal() {
                Some(tx.alloc_seq()?)
            } else {
                None
            };
            let mut e = tx.execution(execution)?.unwrap();
            if let Some(seq) = terminal_seq {
                let code = match to {
                    ExecutionState::Succeeded => "succeeded",
                    ExecutionState::Cancelled => "cancelled",
                    ExecutionState::Failed => "failed",
                    _ => "terminal",
                };
                e.terminal_code = Some(code.into());
                e.outcome = Some(Outcome {
                    state: to.clone(),
                    code: Some(code.into()),
                    detail: None,
                    evidence_refs: vec![],
                    recorded_seq: seq,
                });
            }
            e.state = to;
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: from,
            })
        })
        .unwrap();
}

/// A bound dropped arm row — the durable arm record `drop_arm` leaves
/// alongside the recovery decision, carrying the Work/Execution
/// binding and the recorded drop reason.
fn bound_dropped_arm(
    store: &SqliteStore,
    arm_id: &str,
    change: &ChangeRequestRef,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    reason: &str,
) {
    let mut arm = arm_row(arm_id, change, ArmState::Dropped, reason);
    arm.bound_work_id = Some(work_id.clone());
    arm.bound_execution_id = Some(execution_id.clone());
    insert_arm(store, arm);
}

/// A bound arm drop's durable record — the row `drop_arm` writes on
/// the bound Work's recovery ledger (`review_arm_dropped:<reason>`).
fn drop_decision(
    store: &SqliteStore,
    key: &str,
    work_id: &WorkId,
    execution_id: &ExecutionId,
    reason: &str,
) {
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertRecoveryDecision {
                decision: RecoveryDecision {
                    id: format!("rd-{key}"),
                    work_id: work_id.clone(),
                    execution_id: Some(execution_id.clone()),
                    classification: format!("review_arm_dropped:{reason}"),
                    signature: None,
                    prerequisites: vec![],
                    detail: format!("review arm {key} dropped: {reason}"),
                    usage_after: serde_json::to_value(WorkUsage::new(work_id)).unwrap_or_default(),
                    seq,
                },
            })
        })
        .unwrap();
}

/// A durable arm row for test setup — the shape the gate's own writes
/// leave.
fn arm_row(arm_id: &str, change: &ChangeRequestRef, state: ArmState, closed: &str) -> ReviewArm {
    ReviewArm {
        arm_id: arm_id.into(),
        change: change.clone(),
        event_head: rev("h-1"),
        resolved_head: (state == ArmState::Armed).then(|| rev("h-1")),
        source: ArmSource::Reconciler,
        author: None,
        delivery: None,
        emitted_at_unix_seconds: Some(NOW),
        source_branch: None,
        target_branch: None,
        base: None,
        target_revision: None,
        state,
        hold_reason: (state == ArmState::Deferred).then_some(ArmHold::ProducerLive),
        bound_work_id: None,
        bound_execution_id: None,
        deferred_since_unix_seconds: (state == ArmState::Deferred).then_some(NOW),
        revisit_count: 0,
        next_revisit_unix_seconds: None,
        last_head_update_unix_seconds: NOW,
        recorded_seq: 0,
        armed_seq: (state == ArmState::Armed).then_some(1),
        armed_execution_id: None,
        armed_request_id: None,
        closed_reason: (state == ArmState::Dropped).then(|| closed.to_string()),
    }
}

fn insert_arm(store: &SqliteStore, arm: ReviewArm) {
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

fn open_attention(store: &SqliteStore) -> Vec<AttentionView> {
    found(store.transact(|tx| attention(tx, None, NOW)).unwrap())
}

fn scan(store: &SqliteStore) -> AttentionScan {
    found(
        store
            .transact(|tx| attention_bounded(tx, None, NOW, usize::MAX, 0, &mut || NOW, None))
            .unwrap(),
    )
}

/// The reconciler's write: one ordinary ack effect per superseded
/// version under the machine actor.
fn retire(store: &SqliteStore, s: &SupersededAttention) {
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertAttentionAck {
                work_id: s.scope.clone(),
                attention_id: s.attention_id.clone(),
                actor_id: "attention-reconciler".into(),
            })
        })
        .unwrap();
}

/// A decided Work owes no re-arm decision: its recorded arm drops are
/// `work_terminal` supersessions — out of the actionable set, into the
/// reconciler's retire set, gone for good once the ack row lands.
#[test]
fn a_terminal_works_arm_drops_leave_the_actionable_set() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, eid) = submit(&store, "t-term");
    drop_decision(&store, "a-1", &work, &eid, "arm_bound");

    // While the Execution is live the drop is genuinely actionable.
    assert!(
        open_attention(&store)
            .iter()
            .any(|v| v.reason == "review_arm_dropped"),
        "a live Work's arm drop is actionable"
    );

    set_state(
        &store,
        &eid,
        ExecutionState::Queued,
        ExecutionState::Succeeded,
    );

    assert!(
        open_attention(&store)
            .iter()
            .all(|v| v.reason != "review_arm_dropped"),
        "a terminal Work's arm drop leaves the actionable set"
    );
    let superseded = scan(&store).superseded;
    assert_eq!(superseded.len(), 1);
    assert_eq!(
        superseded[0].superseded,
        AttentionSupersession::WorkTerminal
    );
    assert!(superseded[0].bound);
    assert_eq!(superseded[0].scope, work);

    // The reconciler retires the version through the ordinary ack
    // effect; after it lands nothing is left for it to revisit.
    retire(&store, &superseded[0]);
    assert!(scan(&store).superseded.is_empty());
    assert!(
        open_attention(&store)
            .iter()
            .all(|v| v.reason != "review_arm_dropped"),
        "retirement is durable"
    );
}

/// Shadow review of #806: a reconciler retirement ack carries the
/// effect's own fresh committed sequence and event-log entry — the
/// store's `apply` appends the `effect` event before the effect SQL
/// runs, so `InsertAttentionAck`'s `last_seq()` stamp names that new
/// position rather than the previous commit.
#[test]
fn a_retirement_ack_carries_its_own_committed_sequence() {
    let unique = format!(
        "taisan-attention-ack-seq-{}-{}",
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
    let (work, _eid) = submit(&store, "t-ack-seq");
    let before = store.transact(|tx| tx.last_seq()).unwrap();
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertAttentionAck {
                work_id: work.clone(),
                attention_id: "att:retired-version".into(),
                actor_id: "attention-reconciler".into(),
            })
        })
        .unwrap();
    let conn = rusqlite::Connection::open(&db).unwrap();
    let ack_seq: i64 = conn
        .query_row(
            "SELECT seq FROM attention_acks WHERE work_id=?1 AND attention_id=?2",
            rusqlite::params![work.0, "att:retired-version"],
            |r| r.get(0),
        )
        .unwrap();
    assert!(
        ack_seq > before,
        "the ack row carries a fresh sequence past the prior commit: {ack_seq} <= {before}"
    );
    let (event_seq, payload): (i64, String) = conn
        .query_row(
            "SELECT seq, payload FROM event_log \
             WHERE kind='effect' AND payload LIKE '%insert_attention_ack%'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(
        ack_seq, event_seq,
        "the ack seq is the effect's committed event-log position: {payload}"
    );
    assert!(
        payload.contains("att:retired-version") && payload.contains("attention-reconciler"),
        "the effect event logs the retirement identity: {payload}"
    );
    drop(store);
    let _ = std::fs::remove_dir_all(&root);
}

/// Shadow review of #806: terminal-Work supersession is bounded by the
/// terminal outcome's commit sequence. A fresh `review_arm_dropped`
/// decision recorded after the Work already succeeded or was cancelled
/// is a new obligation — it must surface in Attention and never be
/// classified `work_terminal` or auto-retired by the reconciler.
#[test]
fn a_fresh_arm_drop_after_a_terminal_work_surfaces() {
    for terminal in [ExecutionState::Succeeded, ExecutionState::Cancelled] {
        let store = SqliteStore::in_memory(1).unwrap();
        let (work, eid) = submit(&store, &format!("t-fresh-{terminal:?}"));
        set_state(&store, &eid, ExecutionState::Queued, terminal.clone());
        // The fresh drop is recorded after the terminal outcome's
        // committed sequence.
        drop_decision(&store, "fresh-after-terminal", &work, &eid, "arm_bound");

        let views = open_attention(&store);
        assert!(
            views.iter().any(|v| v.reason == "review_arm_dropped"),
            "{terminal:?}: a fresh post-terminal arm drop must surface: {views:?}"
        );
        let scan = scan(&store);
        assert!(
            scan.superseded.iter().all(|s| s.scope != work),
            "{terminal:?}: terminal state must not auto-supersede a fresh drop: {:?}",
            scan.superseded
        );
        assert!(
            store
                .transact(|tx| tx.attention_acks(&work))
                .unwrap()
                .is_empty(),
            "{terminal:?}: nothing durable was auto-acknowledged"
        );
    }
}

/// Fail-closed: a `Failed` Execution's arm drops stay actionable — the
/// retry/repair decision is still open and a post-retry arm
/// re-evaluation may still want them.
#[test]
fn a_failed_execution_keeps_its_arm_drops_actionable() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, eid) = submit(&store, "t-fail");
    drop_decision(&store, "a-1", &work, &eid, "arm_bound");
    set_state(&store, &eid, ExecutionState::Queued, ExecutionState::Failed);

    let views = open_attention(&store);
    assert!(
        views.iter().any(|v| v.reason == "review_arm_dropped"),
        "a Failed Execution's arm drop stays actionable: {views:?}"
    );
    assert!(
        scan(&store).superseded.iter().all(|s| s.scope != work),
        "nothing on a live-decision Work is superseded"
    );
}

/// Shadow review of #806: a bound `review_arm_dropped` item on a live
/// or Failed Work supersedes when the same change re-arms — a newer
/// arm row for the change proves the old re-arm decision is no longer
/// owed (`arm_superseded`), without needing the Execution to be
/// terminal.
#[test]
fn a_bound_drop_supersedes_when_the_change_re_arms() {
    for to in [ExecutionState::Queued, ExecutionState::Failed] {
        let store = SqliteStore::in_memory(1).unwrap();
        let (work, eid) = submit(&store, &format!("t-bound-rearm-{to:?}"));
        let c = change("cr-bound-rearm", 1);
        bound_dropped_arm(&store, "arm-bound-old", &c, &work, &eid, "producer_unknown");
        drop_decision(&store, "arm-bound-old", &work, &eid, "producer_unknown");
        if to == ExecutionState::Failed {
            set_state(&store, &eid, ExecutionState::Queued, ExecutionState::Failed);
        }
        assert!(
            open_attention(&store)
                .iter()
                .any(|v| v.reason == "review_arm_dropped"),
            "{to:?}: the bound drop is actionable until the change re-arms"
        );

        insert_arm(&store, arm_row("arm-bound-new", &c, ArmState::Armed, ""));
        let views = open_attention(&store);
        assert!(
            views.iter().all(|v| v.reason != "review_arm_dropped"),
            "{to:?}: the re-armed change leaves the bound drop's surface: {views:?}"
        );
        let superseded = scan(&store).superseded;
        assert!(
            superseded.iter().any(|s| {
                s.scope == work && s.bound && s.superseded == AttentionSupersession::ArmSuperseded
            }),
            "{to:?}: the bound drop is arm_superseded: {superseded:?}"
        );
    }
}

/// Shadow review of #806: a bound `binding_unresolvable` drop on a
/// live or Failed Work supersedes once a durable change→Work binding
/// lands (`binding_resolved`) — the recorded cause resolved elsewhere.
#[test]
fn a_bound_drop_supersedes_on_a_landed_binding() {
    for to in [ExecutionState::Queued, ExecutionState::Failed] {
        let store = SqliteStore::in_memory(1).unwrap();
        let (work, eid) = submit(&store, &format!("t-bound-bind-{to:?}"));
        let c = change("cr-bound-bind", 1);
        bound_dropped_arm(
            &store,
            "arm-bound-unresolvable",
            &c,
            &work,
            &eid,
            "binding_unresolvable",
        );
        drop_decision(
            &store,
            "arm-bound-unresolvable",
            &work,
            &eid,
            "binding_unresolvable",
        );
        if to == ExecutionState::Failed {
            set_state(&store, &eid, ExecutionState::Queued, ExecutionState::Failed);
        }
        assert!(
            open_attention(&store)
                .iter()
                .any(|v| v.reason == "review_arm_dropped"),
            "{to:?}: no binding yet leaves the unresolvable drop open"
        );

        bind_change(&store, &work, &c);
        let views = open_attention(&store);
        assert!(
            views.iter().all(|v| v.reason != "review_arm_dropped"),
            "{to:?}: the landed binding resolves the drop's recorded cause: {views:?}"
        );
        let superseded = scan(&store).superseded;
        assert!(
            superseded.iter().any(|s| {
                s.scope == work && s.bound && s.superseded == AttentionSupersession::BindingResolved
            }),
            "{to:?}: the bound drop is binding_resolved: {superseded:?}"
        );
    }
}

/// The append-only ledger records one `review_arm_dropped` decision
/// per arm event; the actionable surface aggregates to one open item
/// per (Execution, drop reason), anchored on the newest decision so a
/// fresh drop re-mints the version instead of multiplying it.
#[test]
fn arm_drop_fan_out_aggregates_per_execution_and_reason() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, eid) = submit(&store, "t-fanout");
    for n in 0..3 {
        drop_decision(&store, &format!("a-{n}"), &work, &eid, "arm_bound");
    }
    let views: Vec<_> = open_attention(&store)
        .into_iter()
        .filter(|v| v.reason == "review_arm_dropped")
        .collect();
    assert_eq!(
        views.len(),
        1,
        "three records under one cause are one open item: {views:?}"
    );
    let first_version = views[0].attention_id.clone();

    // A different drop reason on the same Execution is a different
    // cause — a separate item, not another copy.
    drop_decision(&store, "a-x", &work, &eid, "producer_unknown");
    let views: Vec<_> = open_attention(&store)
        .into_iter()
        .filter(|v| v.reason == "review_arm_dropped")
        .collect();
    assert_eq!(views.len(), 2, "one item per cause: {views:?}");

    // Acknowledge the first group, then let a fourth record land under
    // the same cause: the group resurfaces under a new version
    // anchored on the newest decision — the cause reopened, not a
    // fourth item.
    let d = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "t-fanout-ack".into(),
            body: CommandBody::Acknowledge {
                work_id: Some(work.clone()),
                expected_work_version: Some(1),
                attention_id: first_version.clone(),
            },
        },
        NOW,
    )
    .unwrap();
    assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");

    drop_decision(&store, "a-3", &work, &eid, "arm_bound");
    let views: Vec<_> = open_attention(&store)
        .into_iter()
        .filter(|v| v.reason == "review_arm_dropped")
        .collect();
    assert_eq!(views.len(), 2, "the reopened cause is one item: {views:?}");
    let reopened = views
        .iter()
        .find(|v| v.attention_id.contains("rd-a-3"))
        .expect("the new version anchors on the newest decision");
    assert_ne!(reopened.attention_id, first_version);
}

/// Shadow review of #806: the `review_arm_dropped` anchor changed from
/// `<decision.id>` to `<reason>:<decision.id>` when per-cause fan-out
/// was aggregated. Acks persisted under the legacy anchor still retire
/// the grouped version once they cover every decision it aggregates, so
/// an already-acknowledged drop does not resurface on upgrade.
#[test]
fn a_legacy_review_arm_drop_ack_retires_the_aggregated_version() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, eid) = submit(&store, "t-legacy-ack");
    drop_decision(&store, "a-0", &work, &eid, "arm_bound");
    drop_decision(&store, "a-1", &work, &eid, "arm_bound");
    let views = open_attention(&store);
    let view = views
        .iter()
        .find(|v| v.reason == "review_arm_dropped")
        .expect("the aggregated arm drop is open");
    assert!(
        view.attention_id
            .contains(":review_arm_dropped:arm_bound:rd-a-1:"),
        "the new anchor is <reason>:<decision.id>: {}",
        view.attention_id
    );
    let segments: Vec<&str> = view.attention_id.split(':').collect();
    let occurrence = segments[segments.len() - 3..].join(":");
    let legacy_id = |decision: &str| {
        format!(
            "att:{}:review_arm_dropped:{}:{}",
            work.0, decision, occurrence
        )
    };
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertAttentionAck {
                work_id: work.clone(),
                attention_id: legacy_id("rd-a-0"),
                actor_id: "op".into(),
            })
        })
        .unwrap();
    assert!(
        open_attention(&store)
            .iter()
            .any(|v| v.reason == "review_arm_dropped"),
        "one legacy ack must not hide the still-unacknowledged decision"
    );
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertAttentionAck {
                work_id: work.clone(),
                attention_id: legacy_id("rd-a-1"),
                actor_id: "op".into(),
            })
        })
        .unwrap();
    assert!(
        open_attention(&store)
            .iter()
            .all(|v| v.reason != "review_arm_dropped"),
        "legacy acks covering every decision retire the group"
    );

    set_state(
        &store,
        &eid,
        ExecutionState::Queued,
        ExecutionState::Succeeded,
    );
    assert!(
        scan(&store).superseded.iter().all(|s| s.scope != work),
        "an already legacy-acked version is not re-queued for retirement"
    );
}

/// A re-armed change's older dropped arms are debris: the newest arm's
/// own lifecycle owns the surface and the earlier drop is
/// `arm_superseded`.
#[test]
fn an_unbound_drop_supersedes_when_the_change_re_arms() {
    let store = SqliteStore::in_memory(1).unwrap();
    let c = change("cr-1", 1);
    insert_arm(
        &store,
        arm_row("arm-old", &c, ArmState::Dropped, "binding_unresolvable"),
    );
    assert!(
        open_attention(&store)
            .iter()
            .any(|v| v.attention_id.contains("arm-old")),
        "the standing unbound drop is actionable while it is the newest"
    );

    insert_arm(&store, arm_row("arm-new", &c, ArmState::Armed, ""));
    let views = open_attention(&store);
    assert!(
        views.iter().all(|v| !v.attention_id.contains("arm-old")),
        "the re-armed change's older drop leaves the actionable set: {views:?}"
    );
    let superseded = scan(&store).superseded;
    assert!(
        superseded.iter().any(|s| {
            s.attention_id.contains("arm-old")
                && s.superseded == AttentionSupersession::ArmSuperseded
                && !s.bound
        }),
        "the older drop is arm_superseded: {superseded:?}"
    );
}

/// Shadow review of #806: a newer arm row that was merely skipped
/// (`reviewer_axis` or missing capability) never re-armed a review
/// obligation, so it is not proof the older drop's question resolved —
/// the standing arm-drop Attention stays actionable instead of being
/// classified `arm_superseded` and auto-acknowledged.
#[test]
fn a_skipped_newer_arm_does_not_supersede_a_drop() {
    let store = SqliteStore::in_memory(1).unwrap();
    let c = change("cr-skipped-rearm", 1);
    insert_arm(
        &store,
        arm_row("arm-drop-old", &c, ArmState::Dropped, "producer_unknown"),
    );
    let mut skipped = arm_row("arm-skipped-new", &c, ArmState::Skipped, "");
    skipped.closed_reason = Some("reviewer_axis".into());
    insert_arm(&store, skipped);

    let views = open_attention(&store);
    assert!(
        views
            .iter()
            .any(|v| v.attention_id.contains("arm-drop-old")),
        "a skipped newer arm is not a re-arm: the drop stays actionable: {views:?}"
    );
    let superseded = scan(&store).superseded;
    assert!(
        !superseded
            .iter()
            .any(|s| s.attention_id.contains("arm-drop-old")),
        "the skipped arm must not classify the drop arm_superseded: {superseded:?}"
    );
}

/// A `binding_unresolvable` drop whose change now carries a durable
/// change→Work binding resolved elsewhere — the bound Work's own
/// lifecycle owns the surface.
#[test]
fn an_unbound_binding_unresolvable_drop_supersedes_on_a_landed_binding() {
    let store = SqliteStore::in_memory(1).unwrap();
    let c = change("cr-1", 1);
    insert_arm(
        &store,
        arm_row("arm-unbound", &c, ArmState::Dropped, "binding_unresolvable"),
    );
    assert_eq!(
        open_attention(&store)
            .iter()
            .filter(|v| v.attention_id.contains("arm-unbound"))
            .count(),
        1,
        "an unresolvable binding with no binding is still an open question"
    );

    let (work, _e) = submit(&store, "t-binding");
    bind_change(&store, &work, &c);
    assert!(
        open_attention(&store)
            .iter()
            .all(|v| !v.attention_id.contains("arm-unbound")),
        "the landed binding resolves the drop's recorded cause"
    );
    let superseded = scan(&store).superseded;
    assert!(
        superseded.iter().any(|s| {
            s.attention_id.contains("arm-unbound")
                && s.superseded == AttentionSupersession::BindingResolved
        }),
        "the drop is binding_resolved: {superseded:?}"
    );
}

/// A bound drop whose subject carries no current Execution owes no
/// re-arm decision — that is exactly why the arm surfaces unbound, so
/// it is `subject_terminal` without ever sitting open.
#[test]
fn a_bound_drop_on_a_dead_subject_supersedes() {
    let store = SqliteStore::in_memory(1).unwrap();
    // A Work row with no Execution at all — the subject the unbound
    // derivation cannot anchor to.
    let dead = WorkId("w-dead".into());
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertWork {
                work: Work {
                    id: dead.clone(),
                    version: 1,
                    binding: HostBinding::new(
                        AdapterId::trusted("fixture"),
                        repo(),
                        1,
                        [],
                        vec![RoleBinding {
                            role: ActorRole::Publication,
                            actor: publisher(),
                            credential_ref: CredentialRef::trusted("cred"),
                        }],
                    )
                    .unwrap(),
                    spec: 1,
                    approved_spec: 1,
                    source_gate: SourceGate::NotApplicable,
                    policy: WorkPolicy::default(),
                    provenance: WorkProvenance::Lane,
                    created_seq: 0,
                    change_binding: None,
                    terminal_intent: None,
                    terminal_intent_seq: None,
                },
                spec: SpecSnapshot {
                    work_id: dead.clone(),
                    revision: 1,
                    payload: SpecPayload {
                        intent: "synthetic intent".into(),
                        sources: vec![],
                        constraints: vec![],
                        verification_argv: vec![],
                        verification_writable_paths: None,
                        required_checks: vec![],
                        lanes: LanePolicy::default(),
                        invariant_set: None,
                    },
                    digest: "d".repeat(64),
                    approved_by: actor(),
                    recorded_seq: 0,
                },
                issue_refs: vec![],
                claims: vec![],
                usage: WorkUsage::new(&dead),
            })
        })
        .unwrap();

    let c = change("cr-1", 1);
    let mut arm = arm_row("arm-dead", &c, ArmState::Dropped, "producer_unknown");
    arm.bound_work_id = Some(dead);
    insert_arm(&store, arm);

    assert!(
        open_attention(&store)
            .iter()
            .all(|v| !v.attention_id.contains("arm-dead")),
        "a dead subject's drop never sits open"
    );
    let superseded = scan(&store).superseded;
    assert!(
        superseded.iter().any(|s| {
            s.attention_id.contains("arm-dead")
                && s.superseded == AttentionSupersession::SubjectTerminal
        }),
        "the drop is subject_terminal: {superseded:?}"
    );
}

/// A superseded version still names a currently derivable id, so an
/// operator acknowledgement of one retires it directly — the same
/// derivable-only rule the open path applies.
#[test]
fn an_operator_ack_retires_a_superseded_version() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, eid) = submit(&store, "t-opack");
    drop_decision(&store, "a-1", &work, &eid, "arm_bound");
    set_state(
        &store,
        &eid,
        ExecutionState::Queued,
        ExecutionState::Cancelled,
    );

    let superseded = scan(&store).superseded;
    assert_eq!(superseded.len(), 1);
    let d = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "t-opack-ack".into(),
            body: CommandBody::Acknowledge {
                work_id: Some(work.clone()),
                expected_work_version: Some(1),
                attention_id: superseded[0].attention_id.clone(),
            },
        },
        NOW,
    )
    .unwrap();
    assert!(
        matches!(d, CommandDecision::Accepted { .. }),
        "a superseded version is still derivable: {d:?}"
    );
    assert!(scan(&store).superseded.is_empty());
}

/// The bounded bulk-acknowledge retires every open version of a class
/// under a scope in one recorded decision — the remediation sweep for
/// standing `att:arm:` debris is one command, not one command per
/// record.
#[test]
fn a_bulk_acknowledge_retires_a_scope_class_in_one_decision() {
    let store = SqliteStore::in_memory(1).unwrap();
    let c = change("cr-1", 1);
    for n in 0..3 {
        insert_arm(
            &store,
            arm_row(
                &format!("arm-{n}"),
                &change(&format!("cr-{n}"), n as u64 + 1),
                ArmState::Dropped,
                "binding_unresolvable",
            ),
        );
    }
    let _ = c;
    assert_eq!(open_attention(&store).len(), 3);

    let d = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "t-bulk-1".into(),
            body: CommandBody::AcknowledgeMany {
                work_id: None,
                expected_work_version: None,
                reason: Some("review_arm_dropped".into()),
            },
        },
        NOW,
    )
    .unwrap();
    let CommandDecision::Accepted {
        effect:
            CommandEffect::BulkAttentionAcknowledged {
                acknowledged: 3,
                remaining: 0,
            },
        work_id: None,
        ..
    } = d
    else {
        panic!("the sweep retires all three records in one decision: {d:?}")
    };
    assert!(
        open_attention(&store).is_empty(),
        "the scope drains in one command"
    );

    // A replayed key returns the recorded decision, and a fresh sweep
    // of a drained scope is a legible refusal — never a phantom write.
    let replay = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "t-bulk-1".into(),
            body: CommandBody::AcknowledgeMany {
                work_id: None,
                expected_work_version: None,
                reason: Some("review_arm_dropped".into()),
            },
        },
        NOW,
    )
    .unwrap();
    assert_eq!(
        serde_json::to_value(&replay).unwrap(),
        serde_json::to_value(&d).unwrap(),
        "a replay returns the recorded decision byte-for-byte"
    );
    let drained = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "t-bulk-2".into(),
            body: CommandBody::AcknowledgeMany {
                work_id: None,
                expected_work_version: None,
                reason: Some("review_arm_dropped".into()),
            },
        },
        NOW,
    )
    .unwrap();
    assert!(
        matches!(
            drained,
            CommandDecision::Rejected {
                reason: RejectionCode::Ineligible,
                ..
            }
        ),
        "an empty candidate set is a legible refusal: {drained:?}"
    );
}

/// Shadow review of #806: an oversized `reason` class string is refused
/// as `invalid_request` naming only the exceeded length, never echoing
/// the operator text into durable rejection evidence, and writes no
/// acknowledgement.
#[test]
fn a_bulk_acknowledge_refuses_an_oversized_reason_without_echoing_it() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, eid) = submit(&store, "t-oversized-reason");
    drop_decision(&store, "a-1", &work, &eid, "arm_bound");
    let oversized = "x".repeat(MAX_ACKNOWLEDGE_REASON_BYTES + 1);
    let decision = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "t-oversized-reason-ack".into(),
            body: CommandBody::AcknowledgeMany {
                work_id: Some(work.clone()),
                expected_work_version: Some(1),
                reason: Some(oversized.clone()),
            },
        },
        NOW,
    )
    .unwrap();
    let CommandDecision::Rejected {
        reason: RejectionCode::InvalidRequest,
        evidence,
        ..
    } = decision
    else {
        panic!("an oversized reason must be refused: {decision:?}")
    };
    assert!(
        evidence
            .iter()
            .any(|e| e.contains(&MAX_ACKNOWLEDGE_REASON_BYTES.to_string())),
        "the refusal names the exceeded bound: {evidence:?}"
    );
    assert!(
        evidence.iter().all(|e| !e.contains(&oversized)),
        "the refusal never echoes the operator text: {evidence:?}"
    );
    assert!(
        store
            .transact(|tx| tx.attention_acks(&work))
            .unwrap()
            .is_empty(),
        "the refused command writes no acknowledgement"
    );
}

/// Shadow review of #806 (pi FIND-002): the bulk sweep's candidate set
/// is every currently derivable, unacknowledged version — superseded
/// versions the reconciler has not yet retired are candidates too, so
/// the reported acknowledged/remaining counts cover both. Pin the
/// WorkTerminal (work-scoped) and ArmSuperseded (work-less) cases.
#[test]
fn a_bulk_acknowledge_retires_superseded_but_unretired_versions() {
    let store = SqliteStore::in_memory(1).unwrap();
    // A decided Work's recorded arm drop is superseded (work_terminal)
    // and still unretired.
    let (work, eid) = submit(&store, "t-bulk-superseded-work");
    drop_decision(&store, "arm-work", &work, &eid, "arm_bound");
    set_state(
        &store,
        &eid,
        ExecutionState::Queued,
        ExecutionState::Succeeded,
    );
    let superseded = scan(&store).superseded;
    assert!(
        superseded
            .iter()
            .any(|s| s.scope == work && s.superseded == AttentionSupersession::WorkTerminal),
        "the decided Work's drop is the outstanding superseded version: {superseded:?}"
    );
    let d = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "t-bulk-superseded-work-ack".into(),
            body: CommandBody::AcknowledgeMany {
                work_id: Some(work.clone()),
                expected_work_version: Some(1),
                reason: Some("review_arm_dropped".into()),
            },
        },
        NOW,
    )
    .unwrap();
    let CommandDecision::Accepted {
        effect:
            CommandEffect::BulkAttentionAcknowledged {
                acknowledged: 1,
                remaining: 0,
            },
        ..
    } = d
    else {
        panic!("the work-scoped sweep retires the superseded version: {d:?}")
    };
    assert!(
        scan(&store).superseded.iter().all(|s| s.scope != work),
        "the work-scoped superseded version is durably retired"
    );

    // An unbound dropped arm superseded by a newer arm for the same
    // change is also an outstanding version the work-less sweep retires.
    let c = change("cr-bulk-superseded", 1);
    insert_arm(
        &store,
        arm_row("arm-bulk-old", &c, ArmState::Dropped, "producer_unknown"),
    );
    insert_arm(&store, arm_row("arm-bulk-new", &c, ArmState::Armed, ""));
    let superseded = scan(&store).superseded;
    assert!(
        superseded.iter().any(|s| {
            s.attention_id.contains("arm-bulk-old")
                && s.superseded == AttentionSupersession::ArmSuperseded
        }),
        "the re-armed change's old drop is superseded and unretired: {superseded:?}"
    );
    let d = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "t-bulk-superseded-arm-ack".into(),
            body: CommandBody::AcknowledgeMany {
                work_id: None,
                expected_work_version: None,
                reason: Some("review_arm_dropped".into()),
            },
        },
        NOW,
    )
    .unwrap();
    let CommandDecision::Accepted {
        effect:
            CommandEffect::BulkAttentionAcknowledged {
                acknowledged: 1,
                remaining: 0,
            },
        work_id: None,
        ..
    } = d
    else {
        panic!("the work-less sweep retires the superseded version: {d:?}")
    };
    assert!(
        scan(&store)
            .superseded
            .iter()
            .all(|s| !s.attention_id.contains("arm-bulk-old")),
        "the work-less superseded version is durably retired"
    );
}

/// The per-command bound keeps one accepted command's ledger growth to
/// `MAX_BULK_ATTENTION_ACKS`; re-issuing drains the remainder.
#[test]
fn a_bulk_acknowledge_bounds_one_command_and_drains_on_reissue() {
    let store = SqliteStore::in_memory(1).unwrap();
    let total = MAX_BULK_ATTENTION_ACKS + 2;
    for n in 0..total {
        insert_arm(
            &store,
            arm_row(
                &format!("arm-{n}"),
                &change(&format!("cr-{n}"), n as u64 + 1),
                ArmState::Dropped,
                "binding_unresolvable",
            ),
        );
    }

    let sweep = |key: &str| {
        handle_command(
            &store,
            &config(),
            &CommandRequest {
                actor: actor(),
                origin: Origin("cli".into()),
                idempotency_key: key.into(),
                body: CommandBody::AcknowledgeMany {
                    work_id: None,
                    expected_work_version: None,
                    reason: None,
                },
            },
            NOW,
        )
        .unwrap()
    };
    let first = sweep("t-bound-1");
    let CommandDecision::Accepted {
        effect:
            CommandEffect::BulkAttentionAcknowledged {
                acknowledged,
                remaining,
            },
        ..
    } = first
    else {
        panic!("the first sweep is accepted: {first:?}")
    };
    assert_eq!(acknowledged as usize, MAX_BULK_ATTENTION_ACKS);
    assert_eq!(remaining, 2);

    let second = sweep("t-bound-2");
    let CommandDecision::Accepted {
        effect:
            CommandEffect::BulkAttentionAcknowledged {
                acknowledged: 2,
                remaining: 0,
            },
        ..
    } = second
    else {
        panic!("the re-issue drains the remainder: {second:?}")
    };
    assert!(open_attention(&store).is_empty());
}

/// The Work scope honors the class filter: a bulk acknowledge naming
/// `review_arm_dropped` retires only that class, leaving a
/// `paused_judgment` wait actionable.
#[test]
fn a_work_scoped_bulk_acknowledge_filters_by_class() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work, eid) = submit(&store, "t-wbulk");
    drop_decision(&store, "a-1", &work, &eid, "arm_bound");
    drop_decision(&store, "a-2", &work, &eid, "producer_unknown");
    set_state(&store, &eid, ExecutionState::Queued, ExecutionState::Paused);
    store
        .transact(|tx| {
            let mut e = tx.execution(&eid)?.unwrap();
            e.pause_reason = Some("repair: needs human".into());
            tx.apply(&Effect::UpdateExecution {
                execution: e,
                expected_state: ExecutionState::Paused,
            })
        })
        .unwrap();

    let before = open_attention(&store);
    assert_eq!(
        before
            .iter()
            .filter(|v| v.reason == "review_arm_dropped")
            .count(),
        2,
        "two causes derive two open items: {before:?}"
    );

    let d = handle_command(
        &store,
        &config(),
        &CommandRequest {
            actor: actor(),
            origin: Origin("cli".into()),
            idempotency_key: "t-wbulk-ack".into(),
            body: CommandBody::AcknowledgeMany {
                work_id: Some(work.clone()),
                expected_work_version: Some(1),
                reason: Some("review_arm_dropped".into()),
            },
        },
        NOW,
    )
    .unwrap();
    let CommandDecision::Accepted {
        effect:
            CommandEffect::BulkAttentionAcknowledged {
                acknowledged: 2,
                remaining: 0,
            },
        ..
    } = d
    else {
        panic!("both arm-drop items retire in one decision: {d:?}")
    };

    let after = open_attention(&store);
    assert!(
        after.iter().all(|v| v.reason != "review_arm_dropped")
            && after.iter().any(|v| v.reason == "paused_judgment"),
        "only the named class retires: {after:?}"
    );
}
