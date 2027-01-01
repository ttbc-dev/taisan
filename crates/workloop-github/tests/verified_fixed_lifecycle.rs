//! Cross-round verified-fixed lifecycle action contract (#936):
//! the adapter replies/resolves only proven own-authored finding
//! markers, emits hermes-compatible resolved/degraded bodies, and a
//! crashed/lost-response replay reconciles against the observed thread
//! without posting a duplicate reply or resolving twice.

use std::collections::BTreeSet;

use workloop_core::command::*;
use workloop_core::domain::*;
use workloop_core::identity::*;
use workloop_core::observation::*;
use workloop_core::publication::{
    FixEvidence, body_carries_own_finding_marker, finding_key_for_source_key,
    verified_fixed_reply_bodies,
};
use workloop_core::store::*;
use workloop_core::work::{HostTemplate, WorkloopConfig, admit_queued, handle_command};
use workloop_github::fixture::FixtureGithub;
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

fn reviewer() -> HostActorRef {
    HostActorRef {
        host: host(),
        actor: HostActorId::trusted("review-bot[bot]"),
    }
}

fn other_actor() -> HostActorRef {
    HostActorRef {
        host: host(),
        actor: HostActorId::trusted("human-reviewer"),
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
                role: ActorRole::Discussion,
                actor: reviewer(),
                credential_ref: CredentialRef::trusted("cred-discussion"),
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
                intent: "discuss the change".into(),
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
                    role: ActorRole::Discussion,
                    actor: reviewer(),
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

fn intent(store: &SqliteStore, action_id: &str) -> HostActionIntent {
    store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .find(|i| i.action_id == action_id))
        })
        .unwrap()
        .unwrap()
}

fn admit(store: &SqliteStore, eid: &ExecutionId) {
    store
        .transact(|tx| admit_queued(tx, &config(), eid, NOW).map(|_| ()))
        .unwrap()
}

fn finding_marker_body(finding_key: &str, head_sha: &str) -> String {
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

fn action(finding_key: &str, reply_marker: &str) -> (HostAction, String, String) {
    let (resolved, unresolved) =
        verified_fixed_reply_bodies(finding_key, "head-2", FixEvidence::CodeChange);
    (
        HostAction::OutdateReviewFinding {
            change: change(),
            publication_id: "pub-1".into(),
            head: rev("head-2"),
            prior_head: "head-1".into(),
            finding_key: finding_key.into(),
            path: Some("src/lib.rs".into()),
            line: Some(10),
            evidence: FixEvidence::CodeChange,
            reply_marker: reply_marker.into(),
            resolved_body: resolved.clone(),
            unresolved_body: unresolved.clone(),
        },
        resolved,
        unresolved,
    )
}

#[test]
fn own_marker_thread_is_resolved_and_replied_once_even_after_a_lost_receipt() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "vf-own");
    admit(&store, &eid);
    let key = finding_key_for_source_key("src/lib.rs:10:bug");
    let body = finding_marker_body(&key, "head-1");
    assert!(body_carries_own_finding_marker(
        &body,
        &key,
        "head-1",
        Some("src/lib.rs"),
        Some(10)
    ));
    let marker = "wl-review-verified-fixed-own-marker";
    let (host_action, resolved, unresolved) = action(&key, marker);
    let action_id = insert_intent(&store, &work_id, host_action);

    let mut gh = FixtureGithub::new();
    gh.set_change_head(&change(), "head-2", &reviewer());
    gh.seed_finding_thread(&change(), "th-1", &reviewer(), &body);

    // The write lands but the receipt is lost: the intent stays pending
    // while the remote already shows the closure.
    gh.set_crash_after_apply();
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    assert!(matches!(
        intent(&store, &action_id).status,
        HostActionStatus::Unknown { .. }
    ));
    assert!(gh.thread("th-1").unwrap().resolved);
    assert_eq!(gh.thread("th-1").unwrap().replies.len(), 1);
    assert_eq!(gh.thread("th-1").unwrap().replies[0].2, marker);
    assert_eq!(gh.thread("th-1").unwrap().replies[0].3, resolved);

    // Reconcile settles from the observed own reply — Applied with no
    // second resolve or duplicate reply.
    let report = gh.reconcile_outbox(&store, &config(), NOW).unwrap();
    assert_eq!(report.applied, 1);
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    let recorded = intent(&store, &action_id);
    assert_eq!(recorded.status, HostActionStatus::Applied);
    assert!(recorded.effects.iter().any(|effect| matches!(
        effect,
        NormalizedEffectFact::ReplyPosted {
            marker: effect_marker,
            ..
        } if effect_marker == marker
    )));
    assert!(gh.thread("th-1").unwrap().resolved);
    assert!(gh.thread("th-1").unwrap().resolved);
    assert_eq!(gh.thread("th-1").unwrap().replies.len(), 1);
    assert_eq!(gh.thread("th-1").unwrap().replies[0].3, resolved);
    assert_ne!(unresolved, resolved);
}

#[test]
fn human_authored_or_forged_marker_threads_are_never_replied_or_resolved() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "vf-forged");
    admit(&store, &eid);
    let key = finding_key_for_source_key("src/lib.rs:10:bug");
    let body = finding_marker_body(&key, "head-1");
    let marker = "wl-review-verified-fixed-forged";
    let (host_action, _, _) = action(&key, marker);
    let action_id = insert_intent(&store, &work_id, host_action);

    let mut gh = FixtureGithub::new();
    gh.set_change_head(&change(), "head-2", &reviewer());
    // A human copies our exact marker into their own comment: the
    // marker text is forgeable, authorship is not.
    gh.seed_finding_thread(&change(), "th-human", &other_actor(), &body);
    gh.apply_outbox(&store, &config(), NOW).unwrap();

    let recorded = intent(&store, &action_id);
    assert_eq!(
        recorded.status,
        HostActionStatus::Failed {
            reason: "no proven own-authored finding thread".into()
        }
    );
    assert!(!gh.thread("th-human").unwrap().resolved);
    assert!(gh.thread("th-human").unwrap().replies.is_empty());

    // An own-authored thread whose marker does not match the action's
    // finding identity/head is left untouched too.
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "vf-mismatch");
    admit(&store, &eid);
    let (host_action, _, _) = action(&key, marker);
    let action_id = insert_intent(&store, &work_id, host_action);
    let mut gh = FixtureGithub::new();
    gh.set_change_head(&change(), "head-2", &reviewer());
    let mismatched = finding_marker_body(&finding_key_for_source_key("other"), "head-1");
    gh.seed_finding_thread(&change(), "th-mismatch", &reviewer(), &mismatched);
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    assert_eq!(
        intent(&store, &action_id).status,
        HostActionStatus::Failed {
            reason: "no proven own-authored finding thread".into()
        }
    );
    assert!(!gh.thread("th-mismatch").unwrap().resolved);
    assert!(gh.thread("th-mismatch").unwrap().replies.is_empty());
}

#[test]
fn a_moved_head_aborts_the_lifecycle_write_before_any_effect() {
    let store = SqliteStore::in_memory(1).unwrap();
    let (work_id, eid) = submit(&store, "vf-stale");
    admit(&store, &eid);
    let key = finding_key_for_source_key("src/lib.rs:10:bug");
    let body = finding_marker_body(&key, "head-1");
    let (host_action, _, _) = action(&key, "wl-review-verified-fixed-stale");
    let action_id = insert_intent(&store, &work_id, host_action);
    let mut gh = FixtureGithub::new();
    gh.set_change_head(&change(), "head-3", &reviewer());
    gh.seed_finding_thread(&change(), "th-1", &reviewer(), &body);
    gh.apply_outbox(&store, &config(), NOW).unwrap();
    assert_eq!(
        intent(&store, &action_id).status,
        HostActionStatus::Failed {
            reason: "expected head moved".into()
        }
    );
    assert!(!gh.thread("th-1").unwrap().resolved);
    assert!(gh.thread("th-1").unwrap().replies.is_empty());
}
