//! Cross-round `verified_fixed` finding/thread lifecycle contract
//! (`docs/review-publication.md` §3/§6, #936):
//!
//! - a finding omitted by a complete later verdict is `verified_fixed`
//!   only with positive prior→current diff evidence; omission alone
//!   stays `kept_open` and leaves the advisory open;
//! - a current finding matching an open prior own finding is
//!   `still_open`; one matching a prior closure is `regressed`;
//! - positive evidence records the truthful `reconciled_counts` in the
//!   summary body and mints the deterministic verified-fixed lifecycle
//!   action (or the body-only `outdated: true` marker for an unanchored
//!   prior), and recommitting/delivering the same verdict is idempotent.

use std::collections::BTreeSet;

use workloop_core::command::*;
use workloop_core::domain::*;
use workloop_core::identity::*;
use workloop_core::observation::*;
use workloop_core::publication::{
    FindingLifecycle, FixEvidence, PublicationState, PublicationVerdict, ReviewDiffFile,
};
use workloop_core::store::*;
use workloop_core::work::{HostTemplate, WorkloopConfig, handle_command, handle_observation};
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

fn target(head: &str) -> DiffTarget {
    DiffTarget {
        change: change(),
        head: rev(head),
        base: None,
        target_revision: None,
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
        review_arm_debounce_seconds: 300,
        host: HostTemplate {
            adapter: AdapterId::trusted("fixture"),
            repository: repo(),
            contract_version: 1,
            actors: vec![RoleBinding {
                role: ActorRole::Review,
                actor: reviewer(),
                credential_ref: CredentialRef::trusted("cred-review"),
            }],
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
            HostCapability::ThreadReply,
            HostCapability::ThreadResolve,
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

fn submit(store: &SqliteStore, key: &str) -> (WorkId, ExecutionId) {
    let decision = handle_command(
        store,
        &config(),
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

fn grant_capabilities(store: &SqliteStore) {
    handle_observation(
        store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: None,
            fact: ObservationFact::CapabilityReport {
                host: host(),
                capabilities: [
                    HostCapability::ReviewFeedback,
                    HostCapability::CommentWrite,
                    HostCapability::ThreadReply,
                    HostCapability::ThreadResolve,
                ]
                .into_iter()
                .map(|capability| CapabilityEntry {
                    capability,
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

fn occurrence(key: &str, position: Option<&str>) -> OccurrenceInput {
    OccurrenceInput {
        source_key: key.to_string(),
        content_digest: None,
        severity: Some("bug".into()),
        position: position.map(str::to_string),
        thread_id: None,
        summary: Some(format!("finding {key}")),
        disposition: None,
    }
}

fn seal(store: &SqliteStore, work: &WorkId, head: &str, occurrences: Vec<OccurrenceInput>) {
    emit(
        store,
        work,
        ObservationFact::Review {
            target: target(head),
            source: reviewer().actor.as_str().into(),
            source_revision: None,
            completeness: Completeness::Complete,
            occurrences,
        },
    );
}

fn emit_diff(store: &SqliteStore, work: &WorkId, from: &str, to: &str, path: &str, patch: &str) {
    emit(
        store,
        work,
        ObservationFact::ReviewDiff {
            change: change(),
            from_head: rev(from),
            to_head: rev(to),
            files: vec![ReviewDiffFile {
                path: path.into(),
                patch: patch.into(),
            }],
        },
    );
}

fn publications(
    store: &SqliteStore,
    work: &WorkId,
) -> Vec<workloop_core::publication::ReviewPublication> {
    store.transact(|tx| tx.publications_for_work(work)).unwrap()
}

fn deliver(
    store: &SqliteStore,
    work: &WorkId,
    row: &workloop_core::publication::ReviewPublication,
) {
    let action_id = row.action_id.clone().expect("publication vehicle minted");
    let body_digest = sha256_hex(
        "review-v1",
        &canonical_json(&serde_json::json!({ "body": row.body })),
    );
    let comments_digest = if row.inline_comments.is_empty() {
        None
    } else {
        Some(workloop_core::publication::review_comments_digest(
            &row.inline_comments,
        ))
    };
    emit(
        store,
        work,
        ObservationFact::HostActionResult {
            action_id,
            authenticated_actor: Some(reviewer()),
            status: HostActionStatus::Applied,
            effects: vec![NormalizedEffectFact::ReviewPublished {
                change: change(),
                review_id: format!("rv-{}", row.publication_id),
                head: row.head.clone(),
                body_digest,
                comments_digest,
                comments_degraded: false,
            }],
        },
    );
}

fn deliver_degraded(
    store: &SqliteStore,
    work: &WorkId,
    row: &workloop_core::publication::ReviewPublication,
) {
    let action_id = row.action_id.clone().expect("publication vehicle minted");
    let degraded_body =
        workloop_core::publication::degraded_review_body(&row.body, &row.inline_comments);
    let body_digest = sha256_hex(
        "review-v1",
        &canonical_json(&serde_json::json!({ "body": degraded_body })),
    );
    emit(
        store,
        work,
        ObservationFact::HostActionResult {
            action_id,
            authenticated_actor: Some(reviewer()),
            status: HostActionStatus::Applied,
            effects: vec![NormalizedEffectFact::ReviewPublished {
                change: change(),
                review_id: format!("rv-degraded-{}", row.publication_id),
                head: row.head.clone(),
                body_digest,
                comments_digest: None,
                comments_degraded: true,
            }],
        },
    );
}

fn lifecycle_actions(store: &SqliteStore) -> Vec<HostActionIntent> {
    store
        .transact(|tx| tx.action_intents())
        .unwrap()
        .into_iter()
        .filter(|intent| matches!(intent.action, HostAction::OutdateReviewFinding { .. }))
        .collect()
}

#[test]
fn omission_without_diff_evidence_keeps_the_advisory_open() {
    let store = store();
    let (work, _) = submit(&store, "vf-omit");
    grant_capabilities(&store);
    seal(
        &store,
        &work,
        "head-1",
        vec![occurrence("f-1", Some("src/lib.rs:10"))],
    );
    let prior = publications(&store, &work).remove(0);
    deliver(&store, &work, &prior);

    seal(&store, &work, "head-2", vec![]);

    let rows = publications(&store, &work);
    let next = rows
        .iter()
        .find(|row| row.head == rev("head-2"))
        .expect("head-2 obligation");
    assert_eq!(next.reconciled_counts.kept_open, 1);
    assert_eq!(next.reconciled_counts.verified_fixed, 0);
    assert_eq!(next.reconciled_counts.still_open, 0);
    assert!(next.lifecycle.verified_fixed.is_empty());
    assert!(next.body.contains("0 verified-fixed · 1 kept-open"));
    assert!(
        lifecycle_actions(&store).is_empty(),
        "omission alone mints no verified-fixed action"
    );
}

#[test]
fn positive_code_change_evidence_marks_verified_fixed_and_mints_the_action() {
    let store = store();
    let (work, _) = submit(&store, "vf-fixed");
    grant_capabilities(&store);
    seal(
        &store,
        &work,
        "head-1",
        vec![occurrence("f-1", Some("src/lib.rs:10"))],
    );
    let prior = publications(&store, &work).remove(0);
    deliver(&store, &work, &prior);
    emit_diff(
        &store,
        &work,
        "head-1",
        "head-2",
        "src/lib.rs",
        "@@ -8,5 +8,5 @@\n line8\n line9\n-line10 old\n+line10 fixed\n line11\n line12\n",
    );

    seal(&store, &work, "head-2", vec![]);

    let rows = publications(&store, &work);
    let next = rows
        .iter()
        .find(|row| row.head == rev("head-2"))
        .expect("head-2 obligation");
    assert_eq!(next.reconciled_counts.verified_fixed, 1);
    assert_eq!(next.reconciled_counts.kept_open, 0);
    assert!(
        next.body
            .contains("0 still-open · 0 regressed · 1 verified-fixed")
    );
    let [target] = &next.lifecycle.verified_fixed[..] else {
        panic!("one verified-fixed target: {:?}", next.lifecycle);
    };
    assert_eq!(target.evidence, FixEvidence::CodeChange);
    assert!(target.inline);
    assert_eq!(target.prior_head, "head-1");
    assert!(target.resolved_body.contains("Verified fixed on `head-2`"));
    assert!(target.resolved_body.contains("\"outdated\":true"));
    assert!(
        target
            .resolved_body
            .contains("\"status\":\"verified_fixed\"")
    );
    assert!(
        target
            .resolved_body
            .contains("\"evidence\":\"code_change\"")
    );
    assert!(target.unresolved_body.contains("\"thread_resolved\":false"));
    assert!(!target.resolved_body.contains("\"thread_resolved\""));
    assert!(target.reply_marker.starts_with("wl-review-verified-fixed-"));

    let actions = lifecycle_actions(&store);
    let [action] = &actions[..] else {
        panic!("one lifecycle action: {actions:?}");
    };
    match &action.action {
        HostAction::OutdateReviewFinding {
            head,
            prior_head,
            finding_key,
            path,
            line,
            evidence,
            reply_marker,
            resolved_body,
            unresolved_body,
            ..
        } => {
            assert_eq!(*head, rev("head-2"));
            assert_eq!(prior_head, "head-1");
            assert_eq!(
                finding_key,
                &workloop_core::publication::finding_key_for_source_key("f-1")
            );
            assert_eq!(path.as_deref(), Some("src/lib.rs"));
            assert_eq!(*line, Some(10));
            assert_eq!(*evidence, FixEvidence::CodeChange);
            assert_eq!(reply_marker, &target.reply_marker);
            assert_eq!(resolved_body, &target.resolved_body);
            assert_eq!(unresolved_body, &target.unresolved_body);
        }
        other => panic!("wrong lifecycle action: {other:?}"),
    }
    assert_eq!(action.role, ActorRole::Review);
    assert_eq!(action.actor, reviewer());

    // Recommitting the identical verdict mints nothing new.
    seal(&store, &work, "head-2", vec![]);
    assert_eq!(publications(&store, &work).len(), rows.len());
    assert_eq!(
        lifecycle_actions(&store).len(),
        1,
        "idempotent lifecycle mint"
    );

    // A duplicate applied receipt for the delivered prior row does not
    // duplicate the lifecycle action either.
    deliver(&store, &work, &prior);
    assert_eq!(lifecycle_actions(&store).len(), 1);
}

#[test]
fn surviving_anchor_context_is_region_change_evidence() {
    let store = store();
    let (work, _) = submit(&store, "vf-region");
    grant_capabilities(&store);
    seal(
        &store,
        &work,
        "head-1",
        vec![occurrence("f-1", Some("src/lib.rs:10"))],
    );
    let prior = publications(&store, &work).remove(0);
    deliver(&store, &work, &prior);
    emit_diff(
        &store,
        &work,
        "head-1",
        "head-2",
        "src/lib.rs",
        "@@ -8,5 +8,5 @@\n line8\n-line9 gone\n+line9 added\n line10 survives\n line11\n line12\n",
    );

    seal(&store, &work, "head-2", vec![]);

    let rows = publications(&store, &work);
    let next = rows
        .iter()
        .find(|row| row.head == rev("head-2"))
        .expect("head-2 obligation");
    assert_eq!(next.reconciled_counts.verified_fixed, 1);
    assert_eq!(
        next.lifecycle.verified_fixed[0].evidence,
        FixEvidence::RegionChange
    );
}

#[test]
fn a_matching_current_finding_stays_open_and_a_reclosed_finding_regresses() {
    let store = store();
    let (work, _) = submit(&store, "vf-regress");
    grant_capabilities(&store);
    seal(
        &store,
        &work,
        "head-1",
        vec![occurrence("f-1", Some("src/lib.rs:10"))],
    );
    let first = publications(&store, &work).remove(0);
    deliver(&store, &work, &first);

    // Still reported on head-2: still-open, never verified fixed.
    seal(
        &store,
        &work,
        "head-2",
        vec![occurrence("f-1", Some("src/lib.rs:10"))],
    );
    let second = publications(&store, &work)
        .into_iter()
        .find(|row| row.head == rev("head-2"))
        .expect("head-2 row");
    assert_eq!(second.reconciled_counts.still_open, 1);
    assert_eq!(second.reconciled_counts.verified_fixed, 0);
    assert!(second.lifecycle.verified_fixed.is_empty());
    deliver(&store, &work, &second);

    // Omitted with positive evidence on head-3: closed.
    emit_diff(
        &store,
        &work,
        "head-2",
        "head-3",
        "src/lib.rs",
        "@@ -8,5 +8,4 @@\n line8\n line9\n-line10 old\n line11\n line12\n",
    );
    seal(&store, &work, "head-3", vec![]);
    let third = publications(&store, &work)
        .into_iter()
        .find(|row| row.head == rev("head-3"))
        .expect("head-3 row");
    assert_eq!(third.reconciled_counts.verified_fixed, 1);
    deliver(&store, &work, &third);

    // Re-detected on head-4: regression, not a fresh finding.
    seal(
        &store,
        &work,
        "head-4",
        vec![occurrence("f-1", Some("src/lib.rs:10"))],
    );
    let fourth = publications(&store, &work)
        .into_iter()
        .find(|row| row.head == rev("head-4"))
        .expect("head-4 row");
    assert_eq!(fourth.reconciled_counts.regressed, 1);
    assert_eq!(fourth.reconciled_counts.still_open, 0);
    assert_eq!(fourth.reconciled_counts.verified_fixed, 0);
}

#[test]
fn summary_and_status_render_the_truthful_verified_fixed_count() {
    let store = store();
    let (work, _) = submit(&store, "vf-status");
    grant_capabilities(&store);
    seal(
        &store,
        &work,
        "head-1",
        vec![occurrence("f-1", Some("src/lib.rs:10"))],
    );
    let first = publications(&store, &work).remove(0);
    deliver(&store, &work, &first);
    emit_diff(
        &store,
        &work,
        "head-1",
        "head-2",
        "src/lib.rs",
        "@@ -8,5 +8,4 @@\n line8\n line9\n-line10 old\n line11\n line12\n",
    );
    seal(&store, &work, "head-2", vec![]);

    let rows = publications(&store, &work);
    let next = rows
        .iter()
        .find(|row| row.head == rev("head-2"))
        .expect("head-2 obligation");
    assert_eq!(next.reconciled_counts.verified_fixed, 1);
    // The pass state line stays hermes-shaped; the reconciled line
    // carries the truthful nonzero count.
    assert!(next.body.contains(
        "reconciled: 0 still-open · 0 regressed · 1 verified-fixed · 0 kept-open · 0 already-reported."
    ));

    let signal = store
        .transact(|tx| tx.signals_for_change(&repo(), "cr-1"))
        .unwrap()
        .into_iter()
        .rev()
        .find(|signal| signal.head == rev("head-2") && signal.artifact.starts_with("status:"))
        .expect("status signal rendered");
    assert!(signal.body.contains(
        "Reconciled: 0 posted · 0 still-open · 1 verified-fixed · 0 kept-open · 0 already-reported"
    ));
}

#[test]
fn legacy_publication_rows_decode_with_an_empty_lifecycle() {
    assert_eq!(
        serde_json::from_str::<FindingLifecycle>("{}").unwrap(),
        FindingLifecycle::default()
    );
    // A default lifecycle publishes no body-only closure section.
    assert_eq!(PublicationState::Delivered.as_str(), "delivered");
    assert_eq!(PublicationVerdict::Pass.as_str(), "pass");
}

#[test]
fn superseding_a_pending_verdict_retires_its_verified_fixed_actions() {
    let store = store();
    let (work, _) = submit(&store, "vf-supersede");
    grant_capabilities(&store);
    seal(
        &store,
        &work,
        "head-1",
        vec![occurrence("f-1", Some("src/lib.rs:10"))],
    );
    let prior = publications(&store, &work).remove(0);
    deliver(&store, &work, &prior);
    emit_diff(
        &store,
        &work,
        "head-1",
        "head-2",
        "src/lib.rs",
        "@@ -8,5 +8,4 @@\n line8\n line9\n-line10 old\n line11\n line12\n",
    );
    seal(&store, &work, "head-2", vec![]);
    let actions = lifecycle_actions(&store);
    assert_eq!(actions.len(), 1);
    assert_eq!(actions[0].status, HostActionStatus::Pending);

    // A changed verdict on the same head supersedes the earlier pending
    // publication and retires its lifecycle action before it can close a
    // prior thread from a stale verdict.
    seal(
        &store,
        &work,
        "head-2",
        vec![occurrence("f-new", Some("src/other.rs:1"))],
    );
    let actions = lifecycle_actions(&store);
    assert_eq!(actions.len(), 2);
    assert_eq!(
        actions[0].status,
        HostActionStatus::Retired {
            reason: "superseded".into()
        },
        "the superseded verdict's lifecycle action is retired"
    );
    assert_eq!(
        actions[1].status,
        HostActionStatus::Pending,
        "the newer same-head verdict's own action stays live"
    );
    let superseded = publications(&store, &work)
        .into_iter()
        .find(|row| row.head == rev("head-2") && row.verdict == PublicationVerdict::Pass)
        .expect("pass row");
    assert_eq!(superseded.state, PublicationState::Superseded);
}

#[test]
fn verified_fixed_action_is_not_minted_without_the_thread_reply_capability() {
    let store = store();
    let (work, _) = submit(&store, "vf-no-reply-cap");
    // Grant ThreadResolve but withhold ThreadReply: the combined action
    // requires both, so no lifecycle intent may be recorded.
    handle_observation(
        &store,
        &config(),
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: None,
            fact: ObservationFact::CapabilityReport {
                host: host(),
                capabilities: [
                    HostCapability::ReviewFeedback,
                    HostCapability::CommentWrite,
                    HostCapability::ThreadResolve,
                ]
                .into_iter()
                .map(|capability| CapabilityEntry {
                    capability,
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
    seal(
        &store,
        &work,
        "head-1",
        vec![occurrence("f-1", Some("src/lib.rs:10"))],
    );
    let prior = publications(&store, &work).remove(0);
    deliver(&store, &work, &prior);
    emit_diff(
        &store,
        &work,
        "head-1",
        "head-2",
        "src/lib.rs",
        "@@ -8,5 +8,4 @@\n line8\n line9\n-line10 old\n line11\n line12\n",
    );
    seal(&store, &work, "head-2", vec![]);
    let rows = publications(&store, &work);
    let next = rows
        .iter()
        .find(|row| row.head == rev("head-2"))
        .expect("head-2 row");
    assert_eq!(next.reconciled_counts.verified_fixed, 1);
    assert!(lifecycle_actions(&store).is_empty());
}

#[test]
fn a_degraded_body_only_delivery_closes_as_body_only_not_as_a_thread_action() {
    let store = store();
    let (work, _) = submit(&store, "vf-degraded");
    grant_capabilities(&store);
    seal(
        &store,
        &work,
        "head-1",
        vec![occurrence("f-1", Some("src/lib.rs:10"))],
    );
    let prior = publications(&store, &work).remove(0);
    assert_eq!(prior.inline_comments.len(), 1);
    deliver_degraded(&store, &work, &prior);
    assert_eq!(
        publications(&store, &work)[0].state,
        PublicationState::Delivered
    );
    emit_diff(
        &store,
        &work,
        "head-1",
        "head-2",
        "src/lib.rs",
        "@@ -8,5 +8,4 @@\n line8\n line9\n-line10 old\n line11\n line12\n",
    );
    seal(&store, &work, "head-2", vec![]);
    let rows = publications(&store, &work);
    let next = rows
        .iter()
        .find(|row| row.head == rev("head-2"))
        .expect("head-2 row");
    assert_eq!(next.reconciled_counts.verified_fixed, 1);
    let [target] = &next.lifecycle.verified_fixed[..] else {
        panic!("one verified-fixed target");
    };
    assert!(!target.inline, "a degraded delivery has no inline thread");
    assert!(
        lifecycle_actions(&store).is_empty(),
        "no thread lifecycle action is minted for a body-only prior"
    );
    assert!(next.body.contains("verified_fixed_body_only"));
}
