//! Pin-release storage contract (#789): the append-only
//! `intake_pin_releases` record, the apply-time family invariants,
//! replay durability under a superseded key, the `--work`
//! decision-key resolution, and the additive v34→v35 upgrade.
//! Spec: docs/intake-identity-storage.md, "Pin releases".

use rusqlite::Connection;
use workloop_core::command::*;
use workloop_core::domain::*;
use workloop_core::identity::*;
use workloop_core::observation::Outcome;
use workloop_core::store::*;
use workloop_core::work::{HostTemplate, WorkloopConfig, handle_command};
use workloop_store::sqlite::SqliteStore;

const NOW: i64 = 1_700_000_000;

fn actor() -> Actor {
    Actor {
        kind: ActorKind::Human,
        external_id: "op".into(),
    }
}

fn origin() -> Origin {
    Origin("selector".into())
}

fn repo() -> RepositoryRef {
    RepositoryRef::new(
        HostInstanceId::trusted("test-host"),
        RepositoryId::trusted("repo-a"),
    )
}

fn publisher() -> HostActorRef {
    HostActorRef {
        host: HostInstanceId::trusted("test-host"),
        actor: HostActorId::trusted("pub-agent"),
    }
}

fn config() -> WorkloopConfig {
    use std::collections::BTreeSet;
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

fn submit_request(key: &str, intent: &str) -> CommandRequest {
    CommandRequest {
        actor: actor(),
        origin: origin(),
        idempotency_key: key.into(),
        body: CommandBody::Submit {
            intent: intent.into(),
            sources: vec![],
            constraints: vec![],
            verification_argv: vec![],
            verification_writable_paths: vec![],
        },
    }
}

fn submit(store: &SqliteStore, key: &str) -> (CommandId, WorkId, EventSequence) {
    let d = handle_command(
        store,
        &config(),
        &submit_request(key, &format!("intent-{key}")),
        NOW,
    )
    .unwrap();
    let CommandDecision::Accepted {
        command_id,
        work_id,
        committed_at,
        ..
    } = d
    else {
        panic!("submit {key}: {d:?}")
    };
    (command_id, work_id.unwrap(), committed_at)
}

fn release_record(
    base_key: &str,
    released_key: &str,
    generation: u64,
    released_command_id: CommandId,
    released_work_id: Option<WorkId>,
) -> IntakePinRelease {
    IntakePinRelease {
        release_id: format!("rel:{released_key}"),
        origin: origin(),
        actor: actor(),
        base_key: base_key.into(),
        released_key: released_key.into(),
        generation,
        released_command_id,
        released_work_id,
        recorded_seq: 0,
        recorded_unix_seconds: NOW,
    }
}

fn apply_release(store: &SqliteStore, release: IntakePinRelease) -> Result<(), StoreError> {
    store.transact(|tx| {
        let seq = tx.alloc_seq()?;
        let mut release = release;
        release.recorded_seq = seq;
        tx.apply(&Effect::ReleaseProposalPin { release })
    })
}

/// A submitted Work holds a queued Execution; a release only lands
/// once the pinned Work is settled, so the tests force every
/// Execution terminal the way the supervisor's own transitions would.
fn settle_work(store: &SqliteStore, work_id: &WorkId) {
    let executions = store
        .transact_deferred(|tx| tx.executions_for_work(work_id))
        .unwrap();
    for e in executions {
        if e.state.is_terminal() {
            continue;
        }
        let mut done = e.clone();
        done.state = ExecutionState::Succeeded;
        done.terminal_code = Some("setup".into());
        done.outcome = Some(Outcome {
            state: ExecutionState::Succeeded,
            code: Some("setup".into()),
            detail: None,
            evidence_refs: vec![],
            recorded_seq: 0,
        });
        store
            .transact(|tx| {
                tx.apply(&Effect::UpdateExecution {
                    execution: done.clone(),
                    expected_state: e.state.clone(),
                })
            })
            .unwrap();
    }
}

// --- replay-key derivation ------------------------------------------------

#[test]
fn replay_key_derivation_is_exact() {
    assert_eq!(released_replay_key("proposal/sel:pk", 0), "proposal/sel:pk");
    assert_eq!(
        released_replay_key("proposal/sel:pk", 3),
        "proposal/sel:pk#r3"
    );
    // The base of a released-generation key, and of a base itself.
    assert_eq!(release_base_key("proposal/sel:pk"), "proposal/sel:pk");
    assert_eq!(release_base_key("proposal/sel:pk#r2"), "proposal/sel:pk");
    // A `#<digest>` idempotency-conflict key is its own base: a hex
    // digest never carries the `r<digits>` release shape.
    assert_eq!(
        release_base_key("proposal/sel:pk#9f8c7b"),
        "proposal/sel:pk#9f8c7b"
    );
    // Even a bare numeric suffix stays its own key — only `#r<digits>`
    // is the release form.
    assert_eq!(release_base_key("proposal/sel:pk#42"), "proposal/sel:pk#42");
    assert_eq!(release_base_key("proposal/sel:pk#r"), "proposal/sel:pk#r");
}

// --- apply-time family invariants ------------------------------------------

#[test]
fn releases_sequence_by_generation() {
    let store = SqliteStore::in_memory(2).unwrap();
    let base = "proposal/ref-selector:prop-seq";
    let (command_id, work_id, _) = submit(&store, base);
    settle_work(&store, &work_id);
    apply_release(
        &store,
        release_record(base, base, 1, command_id.clone(), Some(work_id.clone())),
    )
    .unwrap();

    // Generation 2's released key is `base#r1`; it must name a saved
    // decision there, so one is submitted under that key first.
    let r1 = format!("{base}#r1");
    let (command2, work2, _) = submit(&store, &r1);
    settle_work(&store, &work2);
    apply_release(&store, release_record(base, &r1, 2, command2, Some(work2))).unwrap();

    let rows = store
        .transact_deferred(|tx| tx.pin_releases(&origin(), &actor(), base))
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].generation, 1);
    assert_eq!(rows[0].released_key, base);
    assert_eq!(rows[0].released_command_id, command_id);
    assert_eq!(rows[0].released_work_id, Some(work_id));
    assert_eq!(rows[1].generation, 2);
    assert_eq!(rows[1].released_key, r1);
}

#[test]
fn a_release_must_name_the_family_live_pin() {
    let store = SqliteStore::in_memory(2).unwrap();
    let base = "proposal/ref-selector:prop-live";
    let (command_id, work_id, _) = submit(&store, base);

    // A released key that is not the family's current effective key.
    let bad_key = release_record(base, &format!("{base}#r7"), 1, command_id.clone(), None);
    assert!(matches!(
        apply_release(&store, bad_key),
        Err(StoreError::ConstraintConflict { .. })
    ));

    // A generation skip: released_key right, generation wrong.
    let bad_gen = release_record(base, base, 2, command_id.clone(), None);
    assert!(matches!(
        apply_release(&store, bad_gen),
        Err(StoreError::ConstraintConflict { .. })
    ));

    // A base key carrying `#` is never a family.
    let bad_base = release_record(
        "proposal/ref-selector:prop-live#r1",
        "proposal/ref-selector:prop-live#r1",
        1,
        command_id.clone(),
        None,
    );
    assert!(matches!(
        apply_release(&store, bad_base),
        Err(StoreError::ConstraintConflict { .. })
    ));

    // The named command must be the decision stored under released_key:
    // another family's command refuses.
    let (other_command, _, _) = submit(&store, "proposal/ref-selector:prop-other");
    let wrong_command = release_record(base, base, 1, other_command, None);
    assert!(matches!(
        apply_release(&store, wrong_command),
        Err(StoreError::ConstraintConflict { .. })
    ));

    // The real release lands, and a stale re-play of it conflicts —
    // the family moved on.
    settle_work(&store, &work_id);
    apply_release(
        &store,
        release_record(base, base, 1, command_id.clone(), Some(work_id)),
    )
    .unwrap();
    let stale = release_record(base, base, 1, command_id, None);
    assert!(matches!(
        apply_release(&store, stale),
        Err(StoreError::ConstraintConflict { .. })
    ));
}

#[test]
fn a_release_must_carry_the_pinned_decisions_work() {
    let store = SqliteStore::in_memory(2).unwrap();
    let base = "proposal/ref-selector:prop-minted";
    let (command_id, work_id, _) = submit(&store, base);
    let (_, other_work, _) = submit(&store, "proposal/ref-selector:prop-unrelated");
    settle_work(&store, &work_id);
    settle_work(&store, &other_work);

    // A release naming a different Work misattributes the pin: the
    // row would claim the unrelated Work was what the release freed.
    let foreign = release_record(base, base, 1, command_id.clone(), Some(other_work));
    assert!(matches!(
        apply_release(&store, foreign),
        Err(StoreError::ConstraintConflict { .. })
    ));

    // Dropping the minted Work misattributes it just the same — an
    // accepted decision's `work_id` is the truth the row must carry.
    let workless = release_record(base, base, 1, command_id.clone(), None);
    assert!(matches!(
        apply_release(&store, workless),
        Err(StoreError::ConstraintConflict { .. })
    ));

    apply_release(
        &store,
        release_record(base, base, 1, command_id, Some(work_id)),
    )
    .unwrap();
}

#[test]
fn a_release_refuses_a_work_still_live_at_apply() {
    let store = SqliteStore::in_memory(2).unwrap();
    let base = "proposal/ref-selector:prop-still-live";
    let (command_id, work_id, _) = submit(&store, base);

    // The queued Execution the submit minted is nonterminal: the
    // apply-time check refuses the release inside the transaction
    // the row would land in — a caller-side check read earlier can
    // never be raced past it.
    assert!(matches!(
        apply_release(
            &store,
            release_record(base, base, 1, command_id.clone(), Some(work_id.clone()),),
        ),
        Err(StoreError::ConstraintConflict { .. })
    ));
    assert!(
        store
            .transact_deferred(|tx| tx.pin_releases(&origin(), &actor(), base))
            .unwrap()
            .is_empty()
    );

    // Settled, the same release lands.
    settle_work(&store, &work_id);
    apply_release(
        &store,
        release_record(base, base, 1, command_id, Some(work_id)),
    )
    .unwrap();
}

#[test]
fn a_released_pin_still_replays_verbatim() {
    let store = SqliteStore::in_memory(2).unwrap();
    let base = "proposal/ref-selector:prop-verbatim";
    let (command_id, work_id, _) = submit(&store, base);
    settle_work(&store, &work_id);
    apply_release(
        &store,
        release_record(base, base, 1, command_id.clone(), Some(work_id.clone())),
    )
    .unwrap();

    // The released key's saved decision is untouched — replay under it
    // stays the original outcome forever.
    let (stored, decision) = store
        .transact_deferred(|tx| tx.stored_decision(&origin(), &actor(), base))
        .unwrap()
        .expect("the released pin still holds its decision");
    let CommandDecision::Accepted {
        command_id: d_command,
        work_id: d_work,
        ..
    } = decision
    else {
        panic!("released pin replays its accepted decision: {decision:?}")
    };
    assert_eq!(d_command, command_id);
    assert_eq!(d_work, Some(work_id));
    assert!(!stored.is_empty());

    // The next generation key holds nothing until a submit lands there.
    assert!(
        store
            .transact_deferred(|tx| tx.stored_decision(&origin(), &actor(), &format!("{base}#r1")))
            .unwrap()
            .is_none()
    );
}

// --- --work resolution ------------------------------------------------------

#[test]
fn decision_key_for_work_resolves_selector_pins_only() {
    let store = SqliteStore::in_memory(2).unwrap();
    let base = "proposal/ref-selector:prop-work";
    let (_, pinned_work, _) = submit(&store, base);
    let (_, manual_work, _) = submit(&store, "manual-key");

    let resolved = store
        .transact_deferred(|tx| tx.decision_key_for_work(&origin(), &actor(), &pinned_work))
        .unwrap();
    assert_eq!(resolved.map(|(k, _)| k).as_deref(), Some(base));

    // A Work minted under a non-`proposal/` key resolves to nothing —
    // manual-submit identities are never release targets.
    assert!(
        store
            .transact_deferred(|tx| tx.decision_key_for_work(&origin(), &actor(), &manual_work))
            .unwrap()
            .is_none()
    );

    // Actor scoping: a different actor resolves nothing.
    let other = Actor {
        kind: ActorKind::Human,
        external_id: "someone-else".into(),
    };
    assert!(
        store
            .transact_deferred(|tx| tx.decision_key_for_work(&origin(), &other, &pinned_work))
            .unwrap()
            .is_none()
    );
}

// --- additive upgrade -------------------------------------------------------

fn db_root(tag: &str) -> std::path::PathBuf {
    let root =
        std::env::temp_dir().join(format!("workloop-pin-release-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    root
}

#[test]
fn v34_store_upgrades_additively() {
    let root = db_root("upgrade");
    let db = root.join("store.db");
    let base = "proposal/ref-selector:prop-v34";
    let (command_id, work_id, _) = {
        let store = SqliteStore::open(&db, 1).unwrap();
        let ids = submit(&store, base);
        drop(store);
        ids
    };

    // Downgrade the fixture to a faithful v34 file: drop the table a
    // v34 store could not have, stamp 34.
    {
        let conn = Connection::open(&db).unwrap();
        conn.execute_batch(
            "DROP TABLE intake_pin_releases; \
             PRAGMA user_version=34;",
        )
        .unwrap();
    }

    let store = SqliteStore::open(&db, 1).unwrap();
    // The pre-upgrade decision survives untouched.
    let (_, decision) = store
        .transact_deferred(|tx| tx.stored_decision(&origin(), &actor(), base))
        .unwrap()
        .expect("the pre-upgrade pin survives");
    assert!(matches!(decision, CommandDecision::Accepted { .. }));

    // The release ledger arrived empty and is immediately usable.
    assert!(
        store
            .transact_deferred(|tx| tx.pin_releases(&origin(), &actor(), base))
            .unwrap()
            .is_empty()
    );
    settle_work(&store, &work_id);
    apply_release(
        &store,
        release_record(base, base, 1, command_id, Some(work_id)),
    )
    .unwrap();
    assert_eq!(
        store
            .transact_deferred(|tx| tx.pin_releases(&origin(), &actor(), base))
            .unwrap()
            .len(),
        1
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn v35_stamp_without_pin_releases_is_refused() {
    let root = db_root("foreign");
    let db = root.join("store.db");
    {
        let store = SqliteStore::open(&db, 1).unwrap();
        drop(store);
    }
    {
        let conn = Connection::open(&db).unwrap();
        conn.execute_batch(
            "DROP TABLE intake_pin_releases; \
             PRAGMA user_version=35;",
        )
        .unwrap();
    }
    match SqliteStore::open(&db, 1) {
        Err(StoreError::UnsupportedFormat { .. }) => {}
        Err(e) => panic!("expected UnsupportedFormat, got {e:?}"),
        Ok(_) => panic!("expected UnsupportedFormat, got Ok"),
    }
    let _ = std::fs::remove_dir_all(&root);
}
