//! The review-verdict publication ledger contract
//! (`docs/review-publication.md`, #312):
//!
//! - every terminal review verdict commits a durable obligation in the
//!   same transaction — a sealed round's `pass`/`findings` here, the
//!   failure-path `inconclusive` through the same `commit_publication`
//!   seam;
//! - the obligation is idempotent per `(change, head, verdict,
//!   findings_count)`: a recommitted identical verdict mints nothing,
//!   and a newer verdict supersedes the change's other still-pending
//!   artifacts — a moved head's (`head_moved`) or a changed rendering's
//!   on the same head (`verdict_changed`);
//! - delivery is a bounded `PublishReviewFeedback` PR review vehicle: `applied` marks
//!   `delivered`, a failed or dead vehicle leaves the row `pending`
//!   and queryable (`attempts`, `last_failure`), and the bounded
//!   service pass re-mints under the next live Execution until
//!   `policy.max_review_publication_attempts` records `exhausted`.

use std::collections::BTreeSet;

use workloop_core::command::*;
use workloop_core::domain::*;
use workloop_core::identity::*;
use workloop_core::observation::*;
use workloop_core::projection::{QueryResult, work_detail};
use workloop_core::publication::{PublicationState, PublicationVerdict};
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

fn submit_with(store: &SqliteStore, config: &WorkloopConfig, key: &str) -> (WorkId, ExecutionId) {
    let decision = handle_command(
        store,
        config,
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

/// The capability report the mint gates read: `review_feedback` is
/// the capability a `PublishReviewFeedback` publication vehicle
/// requires, while `comment_write` covers the signal vehicles the same
/// seal commits.
fn grant_publication_capabilities(store: &SqliteStore) {
    grant_capabilities(
        store,
        &[HostCapability::ReviewFeedback, HostCapability::CommentWrite],
    );
}

fn grant_capabilities(store: &SqliteStore, capabilities: &[HostCapability]) {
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

/// Seal a complete round for `head`: empty `source_keys` is the
/// no-findings pass, non-empty seals a findings verdict with that many
/// occurrences.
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
/// supersede predicates key on. Staleness is evidenced, never
/// inferred from inequality: a head is moved-past only once an earlier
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

/// The adapter's applied receipt for a publication vehicle: the
/// `ReviewPublished` effect must echo the intent's change and bound
/// head, and the review author authenticates as the review actor.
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

/// The adapter's applied receipt for a signal vehicle: the
/// `CommentPosted` effect must echo the intent's change, marker, and
/// body digest or the claim reconciles `unknown`, never `applied`.
fn deliver_comment(
    store: &SqliteStore,
    work_id: &WorkId,
    action_id: &str,
    change: &ChangeRequestRef,
    head: &CommitRevision,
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
            authenticated_actor: Some(publisher()),
            status: HostActionStatus::Applied,
            effects: vec![NormalizedEffectFact::CommentPosted {
                change: change.clone(),
                comment_id: "c-1".into(),
                actor: publisher(),
                marker: marker.into(),
                body_digest,
                target: Some(DiffTarget {
                    change: change.clone(),
                    head: head.clone(),
                    base: None,
                    target_revision: None,
                }),
            }],
        },
    );
}

/// The adapter's failed receipt for the publication vehicle (bound to
/// the review actor).
fn fail_delivery(store: &SqliteStore, work_id: &WorkId, action_id: &str, reason: &str) {
    emit(
        store,
        work_id,
        ObservationFact::HostActionResult {
            action_id: action_id.into(),
            authenticated_actor: Some(reviewer()),
            status: HostActionStatus::Failed {
                reason: reason.into(),
            },
            effects: vec![],
        },
    );
}

fn publications(
    store: &SqliteStore,
    work_id: &WorkId,
) -> Vec<workloop_core::publication::ReviewPublication> {
    store
        .transact(|tx| tx.publications_for_work(work_id))
        .unwrap()
}

fn visible_body(body: &str) -> String {
    body.lines()
        .filter(|line| !line.starts_with("<!-- shadow-review "))
        .collect::<Vec<_>>()
        .join("\n")
}

fn shadow_markers(body: &str) -> Vec<serde_json::Value> {
    body.lines()
        .filter_map(|line| {
            line.strip_prefix("<!-- shadow-review ")
                .and_then(|rest| rest.strip_suffix(" -->"))
        })
        .map(|json| serde_json::from_str(json).unwrap_or_else(|e| panic!("{json}: {e}")))
        .collect()
}

fn decisions(store: &SqliteStore, publication_id: &str) -> Vec<String> {
    store
        .transact(|tx| {
            Ok(tx
                .publication_decisions(publication_id)?
                .iter()
                .map(|d| d.decision.clone())
                .collect::<Vec<_>>())
        })
        .unwrap()
}

fn service(store: &SqliteStore, scope: Option<&WorkId>) -> usize {
    let mut clock = || NOW;
    workloop_core::publication::service_review_publications(
        store,
        &config(),
        NOW,
        &mut clock,
        None,
        scope,
    )
    .unwrap()
    .reissued
}

fn force_state(store: &SqliteStore, execution_id: &ExecutionId, to: ExecutionState) {
    store
        .transact(|tx| {
            let mut execution = tx.execution(execution_id)?.unwrap();
            let from = execution.state.clone();
            execution.state = to;
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: from,
            })
        })
        .unwrap();
}

fn force_terminal(store: &SqliteStore, execution_id: &ExecutionId) {
    store
        .transact(|tx| {
            let mut execution = tx.execution(execution_id)?.unwrap();
            let from = execution.state.clone();
            execution.state = ExecutionState::Failed;
            execution.terminal_code = Some("setup".into());
            execution.outcome = Some(Outcome {
                state: ExecutionState::Failed,
                code: Some("setup".into()),
                detail: None,
                evidence_refs: vec![],
                recorded_seq: 0,
            });
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: from,
            })
        })
        .unwrap();
}

#[test]
fn a_sealed_pass_verdict_commits_the_obligation_and_mints_its_vehicle() {
    let store = store();
    let (work, execution) = submit(&store, "pub-1");
    grant_publication_capabilities(&store);

    seal_review(&store, &work, "head-1", &[]);

    let [row] = &publications(&store, &work)[..] else {
        panic!("one obligation per verdict")
    };
    assert_eq!(row.verdict, PublicationVerdict::Pass);
    assert_eq!(row.state, PublicationState::Pending);
    assert_eq!(row.head, rev("head-1"));
    assert_eq!(row.run_id, execution.0);
    let visible = visible_body(&row.body);
    assert!(
        visible
            .contains("✅ clean — reviewed `head-1`, no findings, all threads resolved\nverdict `"),
        "{}",
        row.body
    );
    assert!(
        visible.contains("verdict `")
            && visible.contains("on `head-1` — no findings.")
            && visible.contains("reconciled: 0 still-open · 0 regressed · 0 verified-fixed · 0 kept-open · 0 already-reported.")
            && visible.contains("snapshot `live-local-repo-pr-1` · snapshot_sha256 `")
            && !visible.contains("inconclusive withheld")
            && !visible.contains("withheld from inline output"),
        "{}",
        row.body
    );
    for old_line in [
        "review verdict:",
        "\nhead: ",
        "\nrun: ",
        "\nwork: ",
        "\nround: ",
    ] {
        assert!(
            !visible.contains(old_line),
            "old metadata line {old_line:?} stayed visible: {}",
            row.body
        );
    }
    assert_eq!(row.verdict_sha256.len(), 64);
    assert_eq!(row.snapshot_sha256.len(), 64);
    assert_eq!(row.snapshot_id, "live-local-repo-pr-1");
    assert!(row.category_counts.is_empty());
    assert_eq!(
        row.reconciled_counts,
        workloop_core::publication::ReconciledCounts::default()
    );
    let markers = shadow_markers(&row.body);
    assert_eq!(markers.len(), 1);
    assert_eq!(markers[0]["verdict_sha256"], row.verdict_sha256);
    assert_eq!(markers[0]["snapshot_sha256"], row.snapshot_sha256);
    assert!(
        !row.body.contains("wl-review-verdict-"),
        "the dedup envelope stays transport-appended: {}",
        row.body
    );
    let action_id = row
        .action_id
        .clone()
        .expect("the live execution owns the commit-time vehicle");
    assert_eq!(row.attempts, 1);
    let intent = store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .find(|i| i.action_id == action_id))
        })
        .unwrap()
        .expect("vehicle intent recorded");
    assert_eq!(intent.role, ActorRole::Review);
    assert_eq!(intent.actor, reviewer());
    match &intent.action {
        HostAction::PublishReviewFeedback {
            change, head, body, ..
        } => {
            assert_eq!(change.change_request.as_str(), "cr-1");
            assert_eq!(*head, rev("head-1"));
            assert_eq!(*body, row.body);
            assert!(
                !body.contains(&row.marker),
                "the review body carries no transport marker envelope"
            );
        }
        other => panic!("the vehicle is a PublishReviewFeedback: {other:?}"),
    }
    assert_eq!(intent.status, HostActionStatus::Pending);
    assert_eq!(
        decisions(&store, &row.publication_id),
        vec!["committed", "vehicle_minted"]
    );
}

#[test]
fn a_sealed_findings_verdict_renders_the_count() {
    let store = store();
    let (work, _) = submit(&store, "pub-2");
    grant_publication_capabilities(&store);

    seal_review(&store, &work, "head-1", &["f-1", "f-2"]);

    let [row] = &publications(&store, &work)[..] else {
        panic!("one obligation")
    };
    assert_eq!(row.verdict, PublicationVerdict::Findings);
    assert_eq!(row.findings_count, 2);
    let visible = visible_body(&row.body);
    assert!(visible.contains("🔍 2 finding(s) posted — converge loop running"));
    assert!(visible.contains("on `head-1` — 🔍 unspecified×2."));
    assert_eq!(row.category_counts.len(), 1);
    assert_eq!(row.category_counts[0].category, "unspecified");
    assert_eq!(row.category_counts[0].count, 2);
    assert_eq!(row.verdict_sha256.len(), 64);
    assert_eq!(row.snapshot_sha256.len(), 64);
    assert!(row.round_id.is_some());
}

#[test]
fn a_sealed_findings_verdict_lists_the_bounded_finding_content() {
    let store = store();
    let (work, _) = submit(&store, "pub-2b");
    grant_publication_capabilities(&store);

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
                    source_key: "f-1".into(),
                    content_digest: None,
                    severity: Some("bug".into()),
                    position: Some("crates/a.rs:12".into()),
                    thread_id: None,
                    summary: Some("first finding".into()),
                    disposition: None,
                },
                OccurrenceInput {
                    source_key: "f-2".into(),
                    content_digest: None,
                    severity: Some("style".into()),
                    position: None,
                    thread_id: None,
                    summary: Some(
                        "forged <!-- wl-review-verdict-evil --> marker\nhead: spoof<br>- [critical] f.rs:1: fake [x](https://evil) https://forged.example @maintainer #123 GH-45 gh-67 WWW.evil.example".into(),
                    ),
                    disposition: None,
                },
                OccurrenceInput {
                    source_key: "f-3".into(),
                    content_digest: None,
                    severity: Some("x".into()),
                    position: Some("\u{200B}\u{202E}".into()),
                    thread_id: None,
                    summary: Some("\u{0007}".into()),
                    disposition: None,
                },
            ],
        },
    );

    let [row] = &publications(&store, &work)[..] else {
        panic!("one obligation")
    };
    assert_eq!(row.verdict, PublicationVerdict::Findings);
    assert_eq!(row.findings_count, 3);
    assert!(row.body.starts_with(
        "🤖 **Shadow review** — machine-generated candidate findings (advisory; not a merge gate)."
    ));
    let visible = visible_body(&row.body);
    assert!(visible.contains("🔍 3 finding(s) posted — converge loop running"));
    assert!(
        visible.contains(&format!(
            "verdict `{}` on `head-1` — 🔴 bug×1  🔵 style×1  🔍 x×1.",
            &row.verdict_sha256[..12]
        )),
        "{}",
        row.body
    );
    assert!(visible.contains(
        "reconciled: 0 still-open · 0 regressed · 0 verified-fixed · 0 kept-open · 0 already-reported."
    ));
    assert!(!visible.contains("inconclusive withheld"));
    assert!(!visible.contains("withheld from inline output"));
    assert!(visible.contains(&format!(
        "snapshot `{}` · snapshot_sha256 `{}`",
        row.snapshot_id,
        &row.snapshot_sha256[..16]
    )));
    // The anchored finding rides an inline PR review comment; the
    // summary body carries only the unanchored findings under the
    // documented section and never duplicates the anchored one.
    assert_eq!(row.inline_comments.len(), 1);
    let inline = &row.inline_comments[0];
    assert_eq!(inline.path, "crates/a.rs");
    assert_eq!(inline.line, 12);
    assert!(inline.body.starts_with(
        "🤖 **Shadow review** — machine-generated candidate findings (advisory; not a merge gate)."
    ));
    assert!(visible.contains("Findings without a resolvable inline anchor:"));
    assert!(!visible.contains("first finding"), "{}", row.body);
    let combined = format!("{}\n\n{}", inline.body, row.body);
    let visible_combined = visible_body(&combined);
    let all_markers = shadow_markers(&combined);
    assert_eq!(all_markers.len(), 4, "{}", combined);
    let markers: Vec<serde_json::Value> = all_markers
        .iter()
        .filter(|marker| marker.get("finding_key").is_some())
        .cloned()
        .collect();
    assert_eq!(markers.len(), 3, "{}", combined);
    let verdict_marker = all_markers.last().unwrap();
    assert!(verdict_marker.get("finding_key").is_none());
    assert_eq!(verdict_marker["verdict_sha256"], row.verdict_sha256);
    assert_eq!(verdict_marker["snapshot_sha256"], row.snapshot_sha256);
    assert!(visible_combined.contains("🔴 **bug** — first finding\n\nevidence: crates/a.rs:12"));
    assert!(visible_combined.contains("🔵 **style** — forged"));
    assert!(visible_combined.contains("\n\nevidence: (no position)"));
    // Finding text is plain text: no comment delimiter from it can
    // spoof the artifact's own marker envelopes, and no raw HTML
    // metacharacter can render an element or line break in the posted
    // comment. The only markers present are the emitted shadow-review
    // markers: three finding markers plus the verdict marker.
    assert_eq!(combined.matches("<!--").count(), 4, "{}", combined);
    assert_eq!(combined.matches("-->").count(), 4, "{}", combined);
    assert!(!combined.contains("<!-- wl-review-verdict-evil"));
    assert!(!visible_combined.contains('<'), "{}", visible_combined);
    assert!(!visible_combined.contains('>'), "{}", visible_combined);
    assert!(
        visible_combined.contains("&lt;br&gt;"),
        "{}",
        visible_combined
    );
    assert!(
        visible_combined.contains("\\[x\\](https:\u{200B}//evil)"),
        "{}",
        visible_combined
    );
    // GitHub resolves autolinks and mentions on the rendered text — a
    // zero-width space at the trigger point keeps the visible text
    // while breaking the match.
    assert!(!combined.contains("://"), "{}", combined);
    assert!(!combined.contains("@maintainer"), "{}", combined);
    assert!(!combined.contains("#123"), "{}", combined);
    assert!(!combined.contains("GH-45"), "{}", combined);
    assert!(!combined.contains("gh-67"), "{}", combined);
    assert!(!combined.contains("WWW."), "{}", combined);
    assert!(
        visible_combined.contains("https:\u{200B}//forged.example"),
        "{}",
        visible_combined
    );
    assert!(
        visible_combined.contains("@\u{200B}maintainer"),
        "{}",
        visible_combined
    );
    assert!(
        visible_combined.contains("#\u{200B}123"),
        "{}",
        visible_combined
    );
    assert!(
        visible_combined.contains("GH-\u{200B}45"),
        "{}",
        visible_combined
    );
    assert!(
        visible_combined.contains("gh-\u{200B}67"),
        "{}",
        visible_combined
    );
    assert!(
        visible_combined.contains("WWW\u{200B}.evil.example"),
        "{}",
        visible_combined
    );
    // The shadow-review shape uses bold text, never a `- [ ]` wrapper,
    // so no severity shape can compose a GFM task-list marker. Fields
    // that sanitize to nothing fall back to the documented placeholders
    // instead of rendering blank.
    assert!(!visible_combined.contains("[x]"), "{}", visible_combined);
    assert!(!visible_combined.contains("[X]"), "{}", visible_combined);
    assert!(!visible_combined.contains("[ ]"), "{}", visible_combined);
    assert!(
        visible_combined.contains("🔍 **x** — (no summary)\n\nevidence: (no position)"),
        "{}",
        visible_combined
    );
    assert!(
        !visible_combined
            .match_indices("]:")
            .any(|(i, _)| !visible_combined[..i].ends_with('\\')),
        "{}",
        visible_combined
    );
    assert!(
        !visible_combined
            .match_indices("] :")
            .any(|(i, _)| !visible_combined[..i].ends_with('\\')),
        "{}",
        visible_combined
    );
    // The finding marker carries the hermes shadow-review finding
    // payload: finding_key, category, head_sha, path/line when
    // anchored, claim, and content_sha256.
    assert_eq!(markers[0]["category"], "bug");
    assert_eq!(markers[0]["claim"], "first finding");
    assert_eq!(markers[0]["head_sha"], "head-1");
    assert_eq!(markers[0]["path"], "crates/a.rs");
    assert_eq!(markers[0]["line"], 12);
    assert_eq!(markers[0]["finding_key"].as_str().unwrap().len(), 64);
    assert_eq!(markers[0]["content_sha256"].as_str().unwrap().len(), 64);
    for old in [
        "severity",
        "evidence",
        "head",
        "run",
        "work",
        "round",
        "publication_id",
    ] {
        assert!(markers[0].get(old).is_none(), "old marker field {old}");
    }
    assert!(markers[1].get("path").is_none());
    assert!(markers[1].get("line").is_none());
    assert!(markers[2].get("path").is_none());
    assert!(markers[2].get("line").is_none());
    assert_eq!(
        markers[2]["content_sha256"],
        "5fd0520d0fcb88b58276618710f187730a1a26e34a25bbd9fde339349066770f"
    );
    assert!(verdict_marker.get("category").is_none());
    let verdict_keys: Vec<&str> = verdict_marker
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(verdict_keys, vec!["snapshot_sha256", "verdict_sha256"]);
    assert_eq!(combined.matches("<!-- shadow-review ").count(), 4);
    assert_eq!(row.body.matches("<!-- shadow-review ").count(), 3);
    assert_eq!(inline.body.matches("<!-- shadow-review ").count(), 1);
    assert!(row.marker.starts_with("wl-review-verdict-"));
    assert!(
        !combined.contains("<!-- wl-review-verdict-"),
        "the review transport never embeds the durable obligation marker"
    );
}

#[test]
fn sealed_round_keeps_round_seq_before_publication_seq() {
    let store = store();
    let (work, _) = submit(&store, "pub-2c");
    grant_publication_capabilities(&store);

    seal_review(&store, &work, "head-1", &["f-1"]);

    let round = store
        .transact(|tx| tx.latest_round(&work))
        .unwrap()
        .expect("round sealed");
    let [row] = &publications(&store, &work)[..] else {
        panic!("one obligation")
    };
    assert!(
        round.seq < row.recorded_seq,
        "round seq {} must stay before publication recorded_seq {}",
        round.seq,
        row.recorded_seq
    );
}

/// #903 shadow-review FIND-004: a `ReviewPublished` receipt carrying
/// the right change and bound head but a different body digest never
/// matches the review intent — the recorded body is the publication's
/// identity, so a forged/mutated receipt cannot mark the obligation
/// delivered.
#[test]
fn an_applied_review_receipt_with_a_different_body_digest_is_not_delivery() {
    let store = store();
    let (work, _) = submit(&store, "pub-903-digest");
    grant_publication_capabilities(&store);
    seal_review(&store, &work, "head-1", &[]);
    let row = publications(&store, &work).remove(0);
    let action_id = row.action_id.clone().unwrap();
    let wrong_digest = sha256_hex(
        "review-v1",
        &canonical_json(&serde_json::json!({ "body": "a different review body" })),
    );
    emit(
        &store,
        &work,
        ObservationFact::HostActionResult {
            action_id: action_id.clone(),
            authenticated_actor: Some(reviewer()),
            status: HostActionStatus::Applied,
            effects: vec![NormalizedEffectFact::ReviewPublished {
                change: row.change.clone(),
                review_id: "rv-forged".into(),
                head: row.head.clone(),
                body_digest: wrong_digest,
                comments_digest: None,
                comments_degraded: false,
            }],
        },
    );

    let row = publications(&store, &work).remove(0);
    assert_eq!(
        row.state,
        PublicationState::Pending,
        "a mismatched body digest never settles the obligation delivered"
    );
    assert_eq!(row.action_id.as_deref(), Some(action_id.as_str()));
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
            reason: "applied claim carried no matching effect fact".into()
        }
    );

    // The matching receipt for the recorded body still settles it.
    deliver_review(&store, &work, &action_id, &row.change, &row.head, &row.body);
    let row = publications(&store, &work).remove(0);
    assert_eq!(row.state, PublicationState::Delivered);
}

#[test]
fn an_applied_receipt_marks_the_obligation_delivered() {
    let store = store();
    let (work, _) = submit(&store, "pub-3");
    grant_publication_capabilities(&store);
    seal_review(&store, &work, "head-1", &[]);
    let row = publications(&store, &work).remove(0);
    let action_id = row.action_id.clone().unwrap();

    deliver_review(
        &store,
        &work,
        &action_id,
        &change(),
        &rev("head-1"),
        &row.body,
    );

    let row = publications(&store, &work).remove(0);
    assert_eq!(row.state, PublicationState::Delivered);
    assert!(row.delivered_seq.is_some());
    assert!(
        store
            .transact(|tx| Ok(tx.pending_publications()?.is_empty()))
            .unwrap()
    );
    assert_eq!(
        decisions(&store, &row.publication_id),
        vec!["committed", "vehicle_minted", "delivered"]
    );
}

#[test]
fn an_applied_claim_without_the_matching_review_effect_is_not_delivery() {
    let store = store();
    let (work, _) = submit(&store, "pub-4");
    grant_publication_capabilities(&store);
    seal_review(&store, &work, "head-1", &[]);
    let row = publications(&store, &work).remove(0);
    let action_id = row.action_id.clone().unwrap();

    // A bare `applied` claim carries no `ReviewPublished` effect: the
    // reconcile records `unknown`, the obligation stays open.
    emit(
        &store,
        &work,
        ObservationFact::HostActionResult {
            action_id: action_id.clone(),
            authenticated_actor: Some(reviewer()),
            status: HostActionStatus::Applied,
            effects: vec![],
        },
    );

    let row = publications(&store, &work).remove(0);
    assert_eq!(row.state, PublicationState::Pending);
    assert_eq!(row.action_id.as_deref(), Some(action_id.as_str()));
}

#[test]
fn a_same_count_reseal_keeps_the_first_findings_body() {
    let store = store();
    let (work, _) = submit(&store, "pub-5b");
    grant_publication_capabilities(&store);

    let seal_with_summary = |key: &str, summary: &str| {
        emit(
            &store,
            &work,
            ObservationFact::Review {
                target: target("head-1"),
                source: reviewer().actor.as_str().into(),
                source_revision: None,
                completeness: Completeness::Complete,
                occurrences: vec![OccurrenceInput {
                    source_key: key.into(),
                    content_digest: None,
                    severity: Some("high".into()),
                    position: Some("file.rs:1".into()),
                    thread_id: None,
                    summary: Some(summary.into()),
                    disposition: None,
                }],
            },
        );
    };
    seal_with_summary("f-1", "first finding");
    seal_with_summary("f-2", "second finding");

    // The publication key is (change, head, verdict, findings_count) —
    // unchanged by #845. A same-count re-seal with different content
    // therefore keeps the first committed body rather than rewriting
    // the row or minting a second vehicle.
    let rows = publications(&store, &work);
    assert_eq!(rows.len(), 1, "same tuple dedups on findings_count");
    assert_eq!(rows[0].inline_comments.len(), 1);
    assert!(
        rows[0].inline_comments[0].body.contains("first finding"),
        "{}",
        rows[0].inline_comments[0].body
    );
    assert!(!rows[0].inline_comments[0].body.contains("second finding"));
    assert!(!rows[0].body.contains("first finding"));
    assert_eq!(rows[0].attempts, 1);
}

#[test]
fn an_identical_verdict_recommit_mints_nothing() {
    let store = store();
    let (work, _) = submit(&store, "pub-5");
    grant_publication_capabilities(&store);

    seal_review(&store, &work, "head-1", &["f-1"]);
    seal_review(&store, &work, "head-1", &["f-2"]);

    let rows = publications(&store, &work);
    assert_eq!(rows.len(), 1, "(change, head, verdict) dedups");
    assert_eq!(rows[0].attempts, 1, "the recommit mints no new vehicle");
    assert_eq!(
        decisions(&store, &rows[0].publication_id)
            .iter()
            .filter(|d| *d == "committed")
            .count(),
        1
    );
}

#[test]
fn a_new_head_supersedes_the_stale_pending_artifact() {
    let store = store();
    let (work, _) = submit(&store, "pub-6");
    grant_publication_capabilities(&store);

    observe_head(&store, &work, "head-1");
    seal_review(&store, &work, "head-1", &[]);
    let stale = publications(&store, &work).remove(0);
    let stale_vehicle = stale.action_id.clone().unwrap();

    observe_head(&store, &work, "head-2");
    seal_review(&store, &work, "head-2", &[]);

    let rows = publications(&store, &work);
    assert_eq!(rows.len(), 2);
    let stale = rows
        .iter()
        .find(|r| r.publication_id == stale.publication_id)
        .unwrap();
    assert_eq!(stale.state, PublicationState::Superseded);
    let fresh = rows
        .iter()
        .find(|r| r.publication_id != stale.publication_id)
        .unwrap();
    assert_eq!(fresh.head, rev("head-2"));
    assert_eq!(fresh.state, PublicationState::Pending);
    // The stale artifact's vehicle retired with its obligation — an
    // undelivered `head-1` verdict must never post over `head-2`.
    let stale_intent = store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .find(|i| i.action_id == stale_vehicle))
        })
        .unwrap()
        .unwrap();
    assert!(
        matches!(stale_intent.status, HostActionStatus::Retired { .. }),
        "{:?}",
        stale_intent.status
    );
}

#[test]
fn a_failed_vehicle_is_reissued_by_the_bounded_service_pass() {
    let store = store();
    let (work, _) = submit(&store, "pub-7");
    grant_publication_capabilities(&store);
    seal_review(&store, &work, "head-1", &[]);
    let row = publications(&store, &work).remove(0);
    let vehicle = row.action_id.clone().unwrap();

    fail_delivery(&store, &work, &vehicle, "rate limited");

    let row = publications(&store, &work).remove(0);
    assert_eq!(row.state, PublicationState::Pending);
    assert_eq!(row.action_id, None, "the dead vehicle frees the row");
    assert_eq!(row.last_failure.as_deref(), Some("rate limited"));

    assert_eq!(service(&store, None), 1);
    let row = publications(&store, &work).remove(0);
    assert_eq!(row.state, PublicationState::Pending);
    let new_vehicle = row.action_id.clone().expect("re-issued vehicle");
    assert_ne!(new_vehicle, vehicle);
    assert_eq!(row.attempts, 2);
    assert_eq!(
        decisions(&store, &row.publication_id),
        vec!["committed", "vehicle_minted", "delivery_failed", "reissued"]
    );
}

#[test]
fn the_reissue_bound_leaves_the_obligation_pending_and_queryable() {
    let store = store();
    let (work, _) = submit(&store, "pub-8");
    grant_publication_capabilities(&store);
    // The bound counts the commit-time mint: with 1 configured the
    // first failure already exhausts re-issue.
    store
        .transact(|tx| {
            let mut w = tx.work(&work)?.unwrap();
            let expected = w.version;
            w.policy.max_review_publication_attempts = 1;
            tx.apply(&Effect::UpdateWork { work: w, expected })
        })
        .unwrap();
    seal_review(&store, &work, "head-1", &[]);
    let row = publications(&store, &work).remove(0);
    fail_delivery(&store, &work, &row.action_id.clone().unwrap(), "boom");

    assert_eq!(service(&store, None), 0);
    let row = publications(&store, &work).remove(0);
    assert_eq!(row.state, PublicationState::Pending);
    assert_eq!(row.attempts, 1);
    assert!(row.action_id.is_none(), "the spent bound mints nothing");
    assert_eq!(
        decisions(&store, &row.publication_id),
        vec![
            "committed",
            "vehicle_minted",
            "delivery_failed",
            "exhausted"
        ]
    );
    // The gap is inspectable from lane state: the Work detail projects
    // the pending obligation with its failure.
    let detail = store.transact(|tx| work_detail(tx, &work, NOW)).unwrap();
    let QueryResult::Found { value, .. } = detail else {
        panic!("work detail resolves")
    };
    let [view] = &value.publications[..] else {
        panic!("one projected obligation")
    };
    assert_eq!(view.state, PublicationState::Pending);
    assert_eq!(view.last_failure.as_deref(), Some("boom"));
}

#[test]
fn a_same_head_verdict_change_supersedes_the_older_pending_rendering() {
    let store = store();
    let (work, _) = submit(&store, "pub-10");
    grant_publication_capabilities(&store);

    // Same-head growth the other way: a sealed pass that a later seal
    // overturns must never post beside the newer verdict (#312 review).
    seal_review(&store, &work, "head-1", &[]);
    let pass = publications(&store, &work).remove(0);
    let pass_vehicle = pass.action_id.clone().unwrap();

    seal_review(&store, &work, "head-1", &["f-1"]);

    let rows = publications(&store, &work);
    assert_eq!(rows.len(), 2, "the changed verdict is its own obligation");
    let pass = rows
        .iter()
        .find(|r| r.publication_id == pass.publication_id)
        .unwrap();
    assert_eq!(pass.state, PublicationState::Superseded);
    assert_eq!(
        decisions(&store, &pass.publication_id),
        vec!["committed", "vehicle_minted", "superseded"]
    );
    let fresh = rows
        .iter()
        .find(|r| r.publication_id != pass.publication_id)
        .unwrap();
    assert_eq!(fresh.verdict, PublicationVerdict::Findings);
    assert_eq!(fresh.state, PublicationState::Pending);
    let stale_intent = store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .find(|i| i.action_id == pass_vehicle))
        })
        .unwrap()
        .unwrap();
    assert!(matches!(
        stale_intent.status,
        HostActionStatus::Retired { .. }
    ));
}

#[test]
fn a_same_head_findings_growth_posts_the_new_count() {
    let store = store();
    let (work, _) = submit(&store, "pub-11");
    grant_publication_capabilities(&store);

    seal_review(&store, &work, "head-1", &["f-1"]);
    let first = publications(&store, &work).remove(0);

    // 1-finding and 3-finding verdicts are different artifacts — the
    // count rides the dedup key, never an in-place rewrite.
    seal_review(&store, &work, "head-1", &["f-1", "f-2", "f-3"]);

    let rows = publications(&store, &work);
    assert_eq!(rows.len(), 2);
    let first = rows
        .iter()
        .find(|r| r.publication_id == first.publication_id)
        .unwrap();
    assert_eq!(first.state, PublicationState::Superseded);
    let fresh = rows
        .iter()
        .find(|r| r.publication_id != first.publication_id)
        .unwrap();
    assert_eq!(fresh.state, PublicationState::Pending);
    assert_eq!(fresh.findings_count, 3);
    let visible = visible_body(&fresh.body);
    assert!(visible.contains("🔍 3 finding(s) posted — converge loop running"));
    assert!(visible.contains("on `head-1` — 🔍 unspecified×3."));
}

#[test]
fn a_delivered_artifact_stays_delivered_when_the_verdict_changes() {
    let store = store();
    let (work, _) = submit(&store, "pub-12");
    grant_publication_capabilities(&store);

    seal_review(&store, &work, "head-1", &[]);
    let pass = publications(&store, &work).remove(0);
    deliver_review(
        &store,
        &work,
        pass.action_id.as_deref().unwrap(),
        &change(),
        &rev("head-1"),
        &pass.body,
    );
    assert_eq!(
        publications(&store, &work)[0].state,
        PublicationState::Delivered
    );

    seal_review(&store, &work, "head-1", &["f-1"]);

    let rows = publications(&store, &work);
    assert_eq!(rows.len(), 2);
    let pass = rows
        .iter()
        .find(|r| r.publication_id == pass.publication_id)
        .unwrap();
    assert_eq!(
        pass.state,
        PublicationState::Delivered,
        "the posted review is history — never rewritten"
    );
    let fresh = rows
        .iter()
        .find(|r| r.publication_id != pass.publication_id)
        .unwrap();
    assert_eq!(fresh.state, PublicationState::Pending);
}

#[test]
fn a_stale_head_verdict_commits_superseded_and_keeps_the_current_pending() {
    let store = store();
    let (work, _) = submit(&store, "pub-13");
    grant_publication_capabilities(&store);

    // Head-2's verdict is on the ledger and the evidence already
    // shows the change moved head-1 → head-2; a verdict for head-1
    // committing late must not retire it nor mint a doomed vehicle.
    observe_head(&store, &work, "head-1");
    seal_review(&store, &work, "head-2", &[]);
    let current = publications(&store, &work).remove(0);
    let current_vehicle = current.action_id.clone().unwrap();
    observe_head(&store, &work, "head-2");

    seal_review(&store, &work, "head-1", &["f-1"]);

    let rows = publications(&store, &work);
    assert_eq!(rows.len(), 2);
    let stale = rows
        .iter()
        .find(|r| r.publication_id != current.publication_id)
        .unwrap();
    assert_eq!(stale.head, rev("head-1"));
    assert_eq!(stale.state, PublicationState::Superseded);
    assert!(stale.action_id.is_none(), "no doomed vehicle minted");
    assert_eq!(
        decisions(&store, &stale.publication_id),
        vec!["committed", "superseded"]
    );
    let current = rows
        .iter()
        .find(|r| r.publication_id == current.publication_id)
        .unwrap();
    assert_eq!(current.state, PublicationState::Pending);
    assert_eq!(current.action_id.as_deref(), Some(current_vehicle.as_str()));
}

#[test]
fn a_late_applied_receipt_on_the_retired_vehicle_resolves_delivered() {
    let store = store();
    let (work, _) = submit(&store, "pub-14");
    grant_publication_capabilities(&store);

    // The head-1 verdict's vehicle retires with its obligation when
    // head-2's verdict commits — but the comment may already have
    // posted before the retire. A late `applied` receipt on that
    // retired vehicle is evidence the artifact landed: the row's
    // truth is the posted comment, not the supersede race.
    observe_head(&store, &work, "head-1");
    seal_review(&store, &work, "head-1", &[]);
    let stale = publications(&store, &work).remove(0);
    let vehicle = stale.action_id.clone().unwrap();
    observe_head(&store, &work, "head-2");
    seal_review(&store, &work, "head-2", &[]);
    assert_eq!(
        publications(&store, &work)
            .iter()
            .find(|r| r.publication_id == stale.publication_id)
            .unwrap()
            .state,
        PublicationState::Superseded
    );

    deliver_review(
        &store,
        &work,
        &vehicle,
        &change(),
        &rev("head-1"),
        &stale.body,
    );

    let rows = publications(&store, &work);
    let stale = rows
        .iter()
        .find(|r| r.publication_id == stale.publication_id)
        .unwrap();
    assert_eq!(stale.state, PublicationState::Delivered);
    assert!(stale.delivered_seq.is_some());
    // The intent record itself stays terminal — terminal
    // reconciliation sticks even while the ledger records the post.
    let intent = store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .find(|i| i.action_id == vehicle))
        })
        .unwrap()
        .unwrap();
    assert!(
        matches!(intent.status, HostActionStatus::Retired { .. }),
        "{:?}",
        intent.status
    );
}

#[test]
fn a_terminal_execution_still_commits_the_obligation_the_pass_waits_on() {
    let store = store();
    let (work, execution) = submit(&store, "pub-9");
    grant_publication_capabilities(&store);
    force_terminal(&store, &execution);

    seal_review(&store, &work, "head-1", &[]);

    let [row] = &publications(&store, &work)[..] else {
        panic!("the verdict's obligation survives its execution")
    };
    assert_eq!(row.state, PublicationState::Pending);
    assert!(row.action_id.is_none(), "no live execution owns a mint");
    assert_eq!(
        decisions(&store, &row.publication_id),
        vec!["committed", "vehicle_unavailable"]
    );
    // With no live Execution the pass can only keep waiting — the row
    // stays the queryable record of the undelivered artifact.
    assert_eq!(service(&store, None), 0);
    let [row] = &publications(&store, &work)[..] else {
        panic!("still pending")
    };
    assert_eq!(row.state, PublicationState::Pending);
}

#[test]
fn a_duplicate_applied_receipt_on_the_delivered_row_is_idempotent() {
    let store = store();
    let (work, _) = submit(&store, "pub-18");
    grant_publication_capabilities(&store);

    // The retired-vehicle repair resolves the row `delivered`; the
    // intent stays `Retired`, so a second identical `applied` receipt
    // re-enters the ledger hook — it must not re-sequence the row or
    // append a second `delivered` decision.
    observe_head(&store, &work, "head-1");
    seal_review(&store, &work, "head-1", &[]);
    let stale = publications(&store, &work).remove(0);
    let vehicle = stale.action_id.clone().unwrap();
    observe_head(&store, &work, "head-2");
    seal_review(&store, &work, "head-2", &[]);
    deliver_review(
        &store,
        &work,
        &vehicle,
        &change(),
        &rev("head-1"),
        &stale.body,
    );
    let delivered = publications(&store, &work)
        .into_iter()
        .find(|r| r.publication_id == stale.publication_id)
        .unwrap();
    assert_eq!(delivered.state, PublicationState::Delivered);
    let delivered_seq = delivered.delivered_seq.unwrap();
    let decisions_before = decisions(&store, &delivered.publication_id);

    deliver_review(
        &store,
        &work,
        &vehicle,
        &change(),
        &rev("head-1"),
        &stale.body,
    );

    let row = publications(&store, &work)
        .into_iter()
        .find(|r| r.publication_id == stale.publication_id)
        .unwrap();
    assert_eq!(row.state, PublicationState::Delivered);
    assert_eq!(row.delivered_seq, Some(delivered_seq));
    assert_eq!(decisions(&store, &row.publication_id), decisions_before);
}

#[test]
fn a_still_unavailable_vehicle_appends_the_decision_once_per_unbroken_run() {
    let store = store();
    let (work, _) = submit(&store, "pub-19");
    // No capability report: `review_feedback` is unconfirmed, so every
    // mint attempt refuses — the pass would otherwise grow the
    // append-only decision ledger with the tick rate.
    seal_review(&store, &work, "head-1", &[]);
    let row = publications(&store, &work).remove(0);
    assert_eq!(row.state, PublicationState::Pending);
    assert!(row.action_id.is_none());
    assert_eq!(
        decisions(&store, &row.publication_id),
        vec!["committed", "vehicle_unavailable"]
    );

    assert_eq!(service(&store, None), 0);
    assert_eq!(service(&store, None), 0);

    assert_eq!(
        decisions(&store, &row.publication_id),
        vec!["committed", "vehicle_unavailable"]
    );
}

#[test]
fn a_retryable_pending_obligation_holds_the_terminal_settle() {
    let store = store();
    let mut cfg = config();
    cfg.budget.max_invocations = 1;
    let (work, execution) = submit_with(&store, &cfg, "pub-20");
    store
        .transact(|tx| {
            assert!(workloop_core::work::admit_queued(tx, &cfg, &execution, NOW)?.is_some());
            Ok(())
        })
        .unwrap();
    grant_publication_capabilities(&store);
    seal_review(&store, &work, "head-1", &[]);
    let row = publications(&store, &work).remove(0);
    let vehicle = row.action_id.clone().unwrap();
    fail_delivery(&store, &work, &vehicle, "boom");

    // The freed row leaves no live intent to count, but the obligation
    // itself still owes a write the Work's live Execution can carry:
    // the terminal settle must defer until it resolves, exactly as if
    // the vehicle were still outstanding.
    force_state(&store, &execution, ExecutionState::Paused);
    store
        .transact(|tx| {
            tx.apply(&Effect::ReleaseSlot {
                execution_id: execution.clone(),
            })
        })
        .unwrap();
    let work_version = store
        .transact(|tx| Ok(tx.work(&work)?.unwrap().version))
        .unwrap();
    let resume = CommandRequest {
        actor: Actor {
            kind: ActorKind::Human,
            external_id: "operator".into(),
        },
        origin: Origin("cli".into()),
        idempotency_key: "pub-20-resume-1".into(),
        body: CommandBody::Resume {
            override_invariant: None,
            rationale: None,
            note: None,
            work_id: work.clone(),
            expected_work_version: work_version,
            execution_id: execution.clone(),
        },
    };
    let decision = handle_command(&store, &cfg, &resume, NOW).unwrap();
    assert!(
        matches!(
            decision,
            CommandDecision::Rejected {
                reason: RejectionCode::Ineligible,
                ..
            }
        ),
        "the retryable obligation defers the terminal settle: {decision:?}"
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
    assert_eq!(service(&store, None), 1);
    let row = publications(&store, &work).remove(0);
    let new_vehicle = row.action_id.clone().expect("re-issued vehicle");
    deliver_review(
        &store,
        &work,
        &new_vehicle,
        &change(),
        &rev("head-1"),
        &row.body,
    );
    // The same seal minted the #334 signal obligations — their
    // outstanding vehicles hold the settle the same way the
    // publication's did, so deliver them too before the settle can
    // proceed.
    for signal in store
        .transact(|tx| tx.signals_for_work(&work))
        .unwrap()
        .into_iter()
        .filter(|s| s.state == workloop_core::signal::SignalStatus::Pending)
    {
        deliver_comment(
            &store,
            &work,
            signal.action_id.as_deref().expect("signal vehicle"),
            &signal.change,
            &signal.head,
            &signal.marker,
            &signal.body,
        );
    }
    let work_version = store
        .transact(|tx| Ok(tx.work(&work)?.unwrap().version))
        .unwrap();
    let resume = CommandRequest {
        actor: Actor {
            kind: ActorKind::Human,
            external_id: "operator".into(),
        },
        origin: Origin("cli".into()),
        idempotency_key: "pub-20-resume-2".into(),
        body: CommandBody::Resume {
            override_invariant: None,
            rationale: None,
            note: None,
            work_id: work.clone(),
            expected_work_version: work_version,
            execution_id: execution.clone(),
        },
    };
    let decision = handle_command(&store, &cfg, &resume, NOW).unwrap();
    assert!(
        matches!(decision, CommandDecision::Accepted { .. }),
        "a delivered obligation releases the settle: {decision:?}"
    );
    let execution_state = store
        .transact(|tx| Ok(tx.execution(&execution)?.unwrap().state))
        .unwrap();
    assert_eq!(execution_state, ExecutionState::Failed);
}

#[test]
fn supersede_keeps_an_unknown_vehicle_reconcilable() {
    let store = store();
    let (work, _) = submit(&store, "pub-21");
    grant_publication_capabilities(&store);
    observe_head(&store, &work, "head-1");
    seal_review(&store, &work, "head-1", &[]);
    let stale = publications(&store, &work).remove(0);
    let vehicle = stale.action_id.clone().unwrap();

    // `unknown` is a write that may already have landed: supersede
    // closes the obligation but must not tombstone the intent —
    // lifecycle.md rule 6 keeps it reconcilable, same as
    // `retire_pending_intent_effects` on terminal settle.
    emit(
        &store,
        &work,
        ObservationFact::HostActionResult {
            action_id: vehicle.clone(),
            authenticated_actor: Some(reviewer()),
            status: HostActionStatus::Unknown {
                reason: "transport lost".into(),
            },
            effects: vec![],
        },
    );
    observe_head(&store, &work, "head-2");
    seal_review(&store, &work, "head-2", &[]);

    let row = publications(&store, &work)
        .into_iter()
        .find(|r| r.publication_id == stale.publication_id)
        .unwrap();
    assert_eq!(row.state, PublicationState::Superseded);
    let intent = store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .find(|i| i.action_id == vehicle))
        })
        .unwrap()
        .unwrap();
    assert!(
        matches!(intent.status, HostActionStatus::Unknown { .. }),
        "an unknown write stays reconcilable, never retired: {:?}",
        intent.status
    );

    // The review may indeed have landed — its reconciled `applied`
    // receipt resolves the superseded row `delivered`.
    deliver_review(
        &store,
        &work,
        &vehicle,
        &change(),
        &rev("head-1"),
        &stale.body,
    );
    let row = publications(&store, &work)
        .into_iter()
        .find(|r| r.publication_id == stale.publication_id)
        .unwrap();
    assert_eq!(row.state, PublicationState::Delivered);
}

#[test]
fn a_verdict_ahead_of_the_recorded_head_commits_live_and_waits_for_evidence() {
    let store = store();
    let (work, _) = submit(&store, "pub-22");
    grant_publication_capabilities(&store);

    // The webhook path seals the new commit's round before the pull
    // read lands its `ChangeHead` — the newest recorded head is still
    // head-1 when head-2's verdict commits. Mere inequality must not
    // mark the verdict stale: it is the freshest head claim, and its
    // vehicle's `expected_head` guard arbitrates at post time (#312
    // shadow review).
    observe_head(&store, &work, "head-1");
    seal_review(&store, &work, "head-1", &[]);
    let older = publications(&store, &work).remove(0);

    seal_review(&store, &work, "head-2", &[]);

    let rows = publications(&store, &work);
    let ahead = rows.iter().find(|r| r.head == rev("head-2")).unwrap();
    assert_eq!(ahead.state, PublicationState::Pending);
    assert!(
        ahead.action_id.is_some(),
        "a verdict ahead of the evidence keeps its vehicle"
    );
    // head-1's obligation is unproven too — nothing yet says the head
    // moved past it — so the commit retires neither row.
    assert_eq!(
        rows.iter()
            .find(|r| r.publication_id == older.publication_id)
            .unwrap()
            .state,
        PublicationState::Pending
    );

    // The vehicle's head guard refusing is what an actual move looks
    // like; once the pull read lands the head-2 `ChangeHead` the
    // evidence proves head-1 moved-past and the pass closes the row.
    fail_delivery(
        &store,
        &work,
        older.action_id.as_deref().unwrap(),
        "head moved",
    );
    observe_head(&store, &work, "head-2");
    let mut clock = || NOW;
    let report = workloop_core::publication::service_review_publications(
        &store,
        &config(),
        NOW,
        &mut clock,
        None,
        Some(&work),
    )
    .unwrap();
    assert_eq!(report.superseded, 1);

    let rows = publications(&store, &work);
    assert_eq!(
        rows.iter()
            .find(|r| r.publication_id == older.publication_id)
            .unwrap()
            .state,
        PublicationState::Superseded
    );
    let ahead = rows.iter().find(|r| r.head == rev("head-2")).unwrap();
    assert_eq!(ahead.state, PublicationState::Pending);
    assert!(ahead.action_id.is_some());
}

#[test]
fn inline_comments_persist_round_trip_and_reissue_verbatim() {
    let store = store();
    let (work, _) = submit(&store, "pub-904-inline");
    grant_publication_capabilities(&store);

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
                    source_key: "f-1".into(),
                    content_digest: None,
                    severity: Some("bug".into()),
                    position: Some("crates/a.rs:12".into()),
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
    );
    let row = publications(&store, &work).remove(0);
    assert_eq!(row.inline_comments.len(), 1);
    assert_eq!(row.inline_comments[0].path, "crates/a.rs");
    assert_eq!(row.inline_comments[0].line, 12);
    assert!(
        row.inline_comments[0].body.contains("anchored finding"),
        "{}",
        row.inline_comments[0].body
    );
    assert!(!row.body.contains("anchored finding"));
    assert!(row.body.contains("folded finding"));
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
    match &intent.action {
        HostAction::PublishReviewFeedback {
            body,
            inline_comments,
            ..
        } => {
            assert_eq!(*body, row.body);
            assert_eq!(*inline_comments, row.inline_comments);
        }
        other => panic!("unexpected vehicle: {other:?}"),
    }

    // A reissue carries the same persisted inline comments verbatim.
    fail_delivery(&store, &work, &action_id, "rate limited");
    assert_eq!(service(&store, None), 1);
    let reissued = publications(&store, &work).remove(0);
    assert_eq!(reissued.body, row.body);
    assert_eq!(reissued.inline_comments, row.inline_comments);
    let reissued_action = reissued.action_id.clone().expect("reissued vehicle");
    let intent = store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .find(|i| i.action_id == reissued_action))
        })
        .unwrap()
        .expect("reissued intent");
    match &intent.action {
        HostAction::PublishReviewFeedback {
            inline_comments, ..
        } => {
            assert_eq!(*inline_comments, reissued.inline_comments);
        }
        other => panic!("unexpected reissued vehicle: {other:?}"),
    }

    // The receipt must bind the inline comments digest: a mismatched
    // digest never delivers the obligation.
    let body_digest = sha256_hex(
        "review-v1",
        &canonical_json(&serde_json::json!({ "body": reissued.body })),
    );
    let wrong_comments = workloop_core::publication::review_comments_digest(&[]);
    emit(
        &store,
        &work,
        ObservationFact::HostActionResult {
            action_id: reissued_action.clone(),
            authenticated_actor: Some(reviewer()),
            status: HostActionStatus::Applied,
            effects: vec![NormalizedEffectFact::ReviewPublished {
                change: reissued.change.clone(),
                review_id: "rv-forged".into(),
                head: reissued.head.clone(),
                body_digest: body_digest.clone(),
                comments_digest: Some(wrong_comments),
                comments_degraded: false,
            }],
        },
    );
    let still_pending = publications(&store, &work).remove(0);
    assert_eq!(still_pending.state, PublicationState::Pending);
    assert_eq!(
        still_pending.action_id.as_deref(),
        Some(reissued_action.as_str())
    );

    // The matching digest settles delivered.
    let right_comments =
        workloop_core::publication::review_comments_digest(&reissued.inline_comments);
    emit(
        &store,
        &work,
        ObservationFact::HostActionResult {
            action_id: reissued_action,
            authenticated_actor: Some(reviewer()),
            status: HostActionStatus::Applied,
            effects: vec![NormalizedEffectFact::ReviewPublished {
                change: reissued.change.clone(),
                review_id: "rv-1".into(),
                head: reissued.head.clone(),
                body_digest,
                comments_digest: Some(right_comments),
                comments_degraded: false,
            }],
        },
    );
    let delivered = publications(&store, &work).remove(0);
    assert_eq!(delivered.state, PublicationState::Delivered);
}

#[test]
fn a_degraded_body_only_review_receipt_settles_the_obligation() {
    let store = store();
    let (work, _) = submit(&store, "pub-904-degraded");
    grant_publication_capabilities(&store);
    emit(
        &store,
        &work,
        ObservationFact::Review {
            target: target("head-1"),
            source: reviewer().actor.as_str().into(),
            source_revision: None,
            completeness: Completeness::Complete,
            occurrences: vec![OccurrenceInput {
                source_key: "f-1".into(),
                content_digest: None,
                severity: Some("bug".into()),
                position: Some("crates/a.rs:12".into()),
                thread_id: None,
                summary: Some("anchored finding".into()),
                disposition: None,
            }],
        },
    );
    let row = publications(&store, &work).remove(0);
    assert_eq!(row.inline_comments.len(), 1);
    let action_id = row.action_id.clone().expect("commit-time vehicle");
    let degraded =
        workloop_core::publication::degraded_review_body(&row.body, &row.inline_comments);
    let body_digest = sha256_hex(
        "review-v1",
        &canonical_json(&serde_json::json!({ "body": degraded })),
    );
    emit(
        &store,
        &work,
        ObservationFact::HostActionResult {
            action_id,
            authenticated_actor: Some(reviewer()),
            status: HostActionStatus::Applied,
            effects: vec![NormalizedEffectFact::ReviewPublished {
                change: row.change.clone(),
                review_id: "rv-degraded".into(),
                head: row.head.clone(),
                body_digest,
                comments_digest: None,
                comments_degraded: true,
            }],
        },
    );
    let delivered = publications(&store, &work).remove(0);
    assert_eq!(delivered.state, PublicationState::Delivered);
}

#[test]
fn publication_metadata_is_recorded_and_survives_reissue_unchanged() {
    let store = store();
    let (work, _) = submit(&store, "pub-23");
    grant_publication_capabilities(&store);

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
                    source_key: "f-1".into(),
                    content_digest: None,
                    severity: Some("bug".into()),
                    position: Some("src/a.rs:10".into()),
                    thread_id: None,
                    summary: Some("first bug".into()),
                    disposition: Some(FindingDecidability::Finding),
                },
                OccurrenceInput {
                    source_key: "f-2".into(),
                    content_digest: None,
                    severity: Some("bug".into()),
                    position: Some("src/b.rs:20".into()),
                    thread_id: None,
                    summary: Some("withheld candidate".into()),
                    disposition: Some(FindingDecidability::Inconclusive),
                },
                OccurrenceInput {
                    source_key: "f-3".into(),
                    content_digest: None,
                    severity: Some("docs".into()),
                    position: Some("docs/x.md:1".into()),
                    thread_id: None,
                    summary: Some("docs gap".into()),
                    disposition: None,
                },
            ],
        },
    );

    let row = publications(&store, &work).remove(0);
    assert_eq!(row.verdict, PublicationVerdict::Findings);
    assert_eq!(row.findings_count, 3);
    assert_eq!(row.verdict_sha256.len(), 64);
    assert_eq!(row.snapshot_sha256.len(), 64);
    assert!(row.verdict_sha256.chars().all(|c| c.is_ascii_hexdigit()));
    assert!(row.snapshot_sha256.chars().all(|c| c.is_ascii_hexdigit()));
    assert_eq!(row.snapshot_id, "live-local-repo-pr-1");
    assert_eq!(
        row.category_counts,
        vec![
            workloop_core::publication::CategoryCount {
                category: "bug".into(),
                count: 2
            },
            workloop_core::publication::CategoryCount {
                category: "docs".into(),
                count: 1
            },
        ]
    );
    assert_eq!(
        row.reconciled_counts,
        workloop_core::publication::ReconciledCounts {
            inconclusive_withheld: 1,
            ..workloop_core::publication::ReconciledCounts::default()
        }
    );
    let visible = visible_body(&row.body);
    assert!(visible.contains("🔍 3 finding(s) posted — converge loop running"));
    assert!(visible.contains(&format!(
        "verdict `{}` on `head-1` — 🔴 bug×2  🔵 docs×1.",
        &row.verdict_sha256[..12]
    )));
    assert!(visible.contains("reconciled: 0 still-open · 0 regressed · 0 verified-fixed · 0 kept-open · 0 already-reported."));
    assert!(visible.contains("1 inconclusive candidate(s) withheld from inline output."));
    assert!(!visible.contains("· 1 inconclusive withheld"));
    assert!(
        visible.find("reconciled: 0 still-open").unwrap()
            < visible
                .find("1 inconclusive candidate(s) withheld from inline output.")
                .unwrap()
    );
    assert!(visible.contains(&format!(
        "snapshot `{}` · snapshot_sha256 `{}`",
        row.snapshot_id,
        &row.snapshot_sha256[..16]
    )));

    let vehicle = row.action_id.clone().expect("commit-time vehicle");
    fail_delivery(&store, &work, &vehicle, "rate limited");
    assert_eq!(service(&store, None), 1);
    let reissued = publications(&store, &work).remove(0);
    assert_eq!(reissued.body, row.body, "reissue keeps the body verbatim");
    assert_eq!(reissued.verdict_sha256, row.verdict_sha256);
    assert_eq!(reissued.snapshot_id, row.snapshot_id);
    assert_eq!(reissued.snapshot_sha256, row.snapshot_sha256);
    assert_eq!(reissued.category_counts, row.category_counts);
    assert_eq!(reissued.reconciled_counts, row.reconciled_counts);
    assert!(reissued.action_id.is_some());
}

/// #927 shadow review: the publication seam resolves the live snapshot
/// identity's display number from the change's durable record when the
/// target only names the change identity. An adopted-binding or
/// poll-observed target can omit the presentation number; every verdict
/// for the change must still render the hermes live PR identity with
/// the recorded number instead of the opaque change-request id.
#[test]
fn publication_snapshot_identity_resolves_display_number_from_recorded_evidence() {
    let store = store();
    let (work, _execution) = submit(&store, "pub-display-number");
    grant_publication_capabilities(&store);

    let numbered = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-1"),
        display_number: Some(7),
    };
    emit(
        &store,
        &work,
        ObservationFact::ChangeHead {
            change: numbered,
            head: rev("head-1"),
        },
    );
    emit(
        &store,
        &work,
        ObservationFact::Review {
            target: DiffTarget {
                change: ChangeRequestRef {
                    repository: repo(),
                    change_request: ChangeRequestId::trusted("cr-1"),
                    display_number: None,
                },
                head: rev("head-1"),
                base: None,
                target_revision: None,
            },
            source: reviewer().actor.as_str().into(),
            source_revision: None,
            completeness: Completeness::Complete,
            occurrences: vec![],
        },
    );

    let [row] = &publications(&store, &work)[..] else {
        panic!("one obligation per verdict")
    };
    assert_eq!(row.verdict, PublicationVerdict::Pass);
    assert_eq!(row.snapshot_id, "live-local-repo-pr-7");
    assert_eq!(row.change.display_number, Some(7));
    let visible = visible_body(&row.body);
    assert!(
        visible.contains("snapshot `live-local-repo-pr-7` · snapshot_sha256 `"),
        "{}",
        row.body
    );

    // A non-pass verdict path resolves the same identity from the same
    // durable evidence: the findings obligation's target also omits
    // the display number and must still render the PR number.
    emit(
        &store,
        &work,
        ObservationFact::Review {
            target: DiffTarget {
                change: ChangeRequestRef {
                    repository: repo(),
                    change_request: ChangeRequestId::trusted("cr-1"),
                    display_number: None,
                },
                head: rev("head-2"),
                base: None,
                target_revision: None,
            },
            source: reviewer().actor.as_str().into(),
            source_revision: None,
            completeness: Completeness::Complete,
            occurrences: vec![OccurrenceInput {
                source_key: "f-1".into(),
                content_digest: None,
                severity: Some("bug".into()),
                position: None,
                thread_id: None,
                summary: Some("bug".into()),
                disposition: None,
            }],
        },
    );
    let rows = publications(&store, &work);
    let findings_row = rows
        .iter()
        .find(|row| row.verdict == PublicationVerdict::Findings)
        .expect("findings obligation committed");
    assert_eq!(findings_row.snapshot_id, "live-local-repo-pr-7");
    assert_eq!(findings_row.change.display_number, Some(7));
    assert!(
        visible_body(&findings_row.body)
            .contains("snapshot `live-local-repo-pr-7` · snapshot_sha256 `"),
        "{}",
        findings_row.body
    );
}

/// #927 shadow review follow-up: an applied open-change receipt records
/// the PR display number inside its `ChangeOpened` effect, not a
/// top-level change slot. The publication seam must resolve that
/// receipt evidence too — otherwise a target that omits the display
/// number renders the opaque change-request id even though the durable
/// opened-change receipt names the PR.
#[test]
fn publication_snapshot_identity_resolves_display_number_from_applied_open_receipt() {
    let store = store();
    let (work, _execution) = submit(&store, "pub-display-number-open-receipt");
    grant_publication_capabilities(&store);

    let numbered = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-1"),
        display_number: Some(9),
    };
    emit(
        &store,
        &work,
        ObservationFact::HostActionResult {
            action_id: "act-open".into(),
            authenticated_actor: Some(publisher()),
            status: HostActionStatus::Applied,
            effects: vec![NormalizedEffectFact::ChangeOpened {
                change: numbered,
                head: rev("head-1"),
                source_branch: "work/pub-display-number-open-receipt".into(),
                target_branch: "main".into(),
            }],
        },
    );
    // A non-applied receipt naming a different number is attempt
    // evidence only and must never win display-number resolution.
    emit(
        &store,
        &work,
        ObservationFact::HostActionResult {
            action_id: "act-open-failed".into(),
            authenticated_actor: Some(publisher()),
            status: HostActionStatus::Failed {
                reason: "host refused the open".into(),
            },
            effects: vec![NormalizedEffectFact::ChangeOpened {
                change: ChangeRequestRef {
                    display_number: Some(99),
                    ..ChangeRequestRef {
                        repository: repo(),
                        change_request: ChangeRequestId::trusted("cr-1"),
                        display_number: None,
                    }
                },
                head: rev("head-1"),
                source_branch: "work/pub-display-number-open-receipt".into(),
                target_branch: "main".into(),
            }],
        },
    );
    emit(
        &store,
        &work,
        ObservationFact::Review {
            target: DiffTarget {
                change: ChangeRequestRef {
                    repository: repo(),
                    change_request: ChangeRequestId::trusted("cr-1"),
                    display_number: None,
                },
                head: rev("head-1"),
                base: None,
                target_revision: None,
            },
            source: reviewer().actor.as_str().into(),
            source_revision: None,
            completeness: Completeness::Complete,
            occurrences: vec![],
        },
    );

    let [row] = &publications(&store, &work)[..] else {
        panic!("one obligation per verdict")
    };
    assert_eq!(row.verdict, PublicationVerdict::Pass);
    assert_eq!(row.snapshot_id, "live-local-repo-pr-9");
    assert_eq!(row.change.display_number, Some(9));
    let visible = visible_body(&row.body);
    assert!(
        visible.contains("snapshot `live-local-repo-pr-9` · snapshot_sha256 `"),
        "{}",
        row.body
    );
}

/// #927 shadow review follow-up: a review-arm-adopted Work binds its
/// change through a `change_bindings` row that stores no display
/// number, while the change's change-scoped observations record the
/// arm's head claim with the PR number. `current_target` must resolve
/// that presentation identity so every DiffTarget consumer — including
/// the review snapshot's hermes live id — sees `live-...-pr-<n>`
/// instead of the opaque change-request id.
#[test]
fn current_target_resolves_display_number_for_adopted_review_binding() {
    use workloop_core::arm::{ArmOutcome, ArmRequest, ArmSource, arm_review};
    let store = store();
    let numbered = ChangeRequestRef {
        repository: repo(),
        change_request: ChangeRequestId::trusted("cr-1"),
        display_number: Some(7),
    };
    let outcome = arm_review(
        &store,
        &config(),
        &ArmRequest {
            change: numbered,
            event_head: rev("head-1"),
            source: ArmSource::Webhook,
            author: None,
            delivery: None,
            emitted_at_unix_seconds: Some(NOW - 400),
            source_branch: Some("contributor/feature".into()),
            target_branch: Some("main".into()),
            base: Some(rev("base-0")),
            target_revision: Some(rev("main-tip")),
        },
        NOW,
    )
    .unwrap();
    assert!(
        matches!(outcome, ArmOutcome::Armed { .. }),
        "the unowned change must adopt and arm: {outcome:?}"
    );
    let arm = store
        .transact(|tx| {
            Ok(tx
                .arms_for_change(&repo(), "cr-1")?
                .into_iter()
                .last()
                .expect("arm row exists"))
        })
        .unwrap();
    let bound = arm
        .bound_work_id
        .expect("the adopted binding records a work");
    let work = store.transact(|tx| tx.work(&bound)).unwrap().unwrap();
    assert_eq!(work.provenance, WorkProvenance::Adopted);
    let target = store
        .transact(|tx| workloop_core::work::current_target(tx, &bound))
        .unwrap()
        .expect("the adopted work has a diff target");
    assert_eq!(target.change.display_number, Some(7));
    assert_eq!(target.change.change_request.as_str(), "cr-1");
    assert_eq!(target.head, rev("head-1"));
}

#[test]
fn a_v43_publication_row_upgrades_with_default_metadata() {
    let unique = format!(
        "taisan-publication-upgrade-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    );
    let root = std::env::temp_dir().join(unique);
    std::fs::create_dir_all(&root).unwrap();
    let db = root.join("store.db");
    let (work, old_body) = {
        let store = SqliteStore::open(&db, 1).unwrap();
        let (work, _) = submit(&store, "pub-24");
        grant_publication_capabilities(&store);
        seal_review(&store, &work, "head-1", &["f-1"]);
        let row = publications(&store, &work).remove(0);
        (work, row)
    };
    assert!(!old_body.body.contains("review verdict:"));
    assert_eq!(old_body.verdict_sha256.len(), 64);
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch(
            "ALTER TABLE review_publications DROP COLUMN verdict_sha256; \
             ALTER TABLE review_publications DROP COLUMN snapshot_id; \
             ALTER TABLE review_publications DROP COLUMN snapshot_sha256; \
             ALTER TABLE review_publications DROP COLUMN category_counts; \
             ALTER TABLE review_publications DROP COLUMN reconciled_counts; \
             PRAGMA user_version=43;",
        )
        .unwrap();
    }
    let store = SqliteStore::open(&db, 1).expect("a v43 store upgrades in place");
    let conn = rusqlite::Connection::open(&db).unwrap();
    let version: i64 = conn
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(version, 47, "the v43 upgrade lands on the current format");
    drop(conn);
    let rows = publications(&store, &work);
    let [row] = &rows[..] else {
        panic!("the old obligation row survived the upgrade")
    };
    assert_eq!(row.body, old_body.body, "old body stays untouched");
    assert!(
        row.inline_comments.is_empty(),
        "old rows have no inline comments"
    );
    assert_eq!(row.verdict_sha256, "");
    assert_eq!(row.snapshot_id, "");
    assert_eq!(row.snapshot_sha256, "");
    assert!(row.category_counts.is_empty());
    assert_eq!(
        row.reconciled_counts,
        workloop_core::publication::ReconciledCounts::default()
    );
    drop(store);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn review_verdict_publication_mints_a_review_vehicle_under_the_review_actor() {
    let store = store();
    let (work, _) = submit(&store, "pub-903-review-vehicle");
    grant_publication_capabilities(&store);
    seal_review(&store, &work, "head-1", &[]);

    let [row] = &publications(&store, &work)[..] else {
        panic!("one obligation per verdict")
    };
    let action_id = row
        .action_id
        .clone()
        .expect("live execution owns the vehicle");
    let intent = store
        .transact(|tx| {
            Ok(tx
                .action_intents()?
                .into_iter()
                .find(|i| i.action_id == action_id))
        })
        .unwrap()
        .expect("vehicle intent recorded");
    assert_eq!(intent.role, ActorRole::Review);
    assert_eq!(intent.actor, reviewer());
    assert_ne!(
        intent.actor,
        publisher(),
        "the publication actor never authors the verdict review"
    );
    match &intent.action {
        HostAction::PublishReviewFeedback {
            change, head, body, ..
        } => {
            assert_eq!(*change, row.change);
            assert_eq!(*head, row.head);
            assert_eq!(*body, row.body);
            assert!(!body.contains(&row.marker));
        }
        other => panic!("the publication vehicle must be a PR review: {other:?}"),
    }
    assert_eq!(
        row.marker,
        format!("wl-review-verdict-{}", row.publication_id)
    );
}

#[test]
fn a_publication_only_binding_or_missing_review_feedback_never_mints_a_comment_vehicle() {
    // No review role bound, even with review_feedback granted: the
    // publication role's comment channel is never a fallback.
    let mut no_review = config();
    no_review
        .host
        .actors
        .retain(|binding| binding.role != ActorRole::Review);
    let store = store();
    let (work, _) = submit_with(&store, &no_review, "pub-903-no-review");
    grant_publication_capabilities(&store);
    seal_review(&store, &work, "head-1", &[]);
    let [row] = &publications(&store, &work)[..] else {
        panic!("one obligation")
    };
    assert!(row.action_id.is_none(), "no review actor means no vehicle");
    assert_eq!(
        decisions(&store, &row.publication_id),
        vec!["committed", "vehicle_unavailable"]
    );
    assert!(
        !store
            .transact(|tx| tx.action_intents())
            .unwrap()
            .iter()
            .any(|i| matches!(i.action, HostAction::PublishReviewFeedback { .. })),
        "no review vehicle is recorded under an unbound review role"
    );

    // Review actor bound but only comment_write granted: the review
    // publication needs review_feedback and mints no comment vehicle.
    let store2 = SqliteStore::in_memory(1).unwrap();
    let (work, _) = submit(&store2, "pub-903-comment-only");
    grant_capabilities(&store2, &[HostCapability::CommentWrite]);
    seal_review(&store2, &work, "head-1", &[]);
    let [row] = &publications(&store2, &work)[..] else {
        panic!("one obligation")
    };
    assert!(
        row.action_id.is_none(),
        "comment_write cannot authorize a review"
    );
    assert_eq!(
        decisions(&store2, &row.publication_id),
        vec!["committed", "vehicle_unavailable"]
    );
    assert!(
        !store2
            .transact(|tx| tx.action_intents())
            .unwrap()
            .iter()
            .any(|i| matches!(i.action, HostAction::PublishReviewFeedback { .. })),
        "no review vehicle is recorded without review_feedback"
    );
}

#[test]
fn a_legacy_obligation_without_review_actor_reissues_through_the_publication_comment_channel() {
    let mut no_review = config();
    no_review
        .host
        .actors
        .retain(|binding| binding.role != ActorRole::Review);
    let store = store();
    let (legacy_work, _) = submit_with(&store, &no_review, "pub-903-legacy");
    let (new_work, _) = submit_with(&store, &no_review, "pub-903-new");
    grant_publication_capabilities(&store);
    seal_review(&store, &legacy_work, "head-1", &[]);
    seal_review(&store, &new_work, "head-2", &[]);
    let legacy = publications(&store, &legacy_work).remove(0);
    let new = publications(&store, &new_work).remove(0);
    assert!(legacy.action_id.is_none() && new.action_id.is_none());

    // Model a pre-#903 pending obligation whose legacy PostComment
    // vehicle already failed and whose frozen binding has no review
    // actor to reissue through the #903 review channel.
    let legacy_action = format!("act-legacy-{}", legacy.publication_id);
    store
        .transact(|tx| {
            let created_seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertHostActionIntent {
                intent: HostActionIntent {
                    action_id: legacy_action.clone(),
                    work_id: legacy_work.clone(),
                    host: host(),
                    repository: repo(),
                    role: ActorRole::Publication,
                    actor: publisher(),
                    action: HostAction::PostComment {
                        change: legacy.change.clone(),
                        expected_head: legacy.head.clone(),
                        marker: legacy.marker.clone(),
                        body: legacy.body.clone(),
                    },
                    payload_digest: "legacy".into(),
                    status: HostActionStatus::Failed {
                        reason: "legacy transport failure".into(),
                    },
                    authenticated_actor: Some(publisher()),
                    effects: vec![],
                    created_seq,
                },
            })?;
            let mut row = legacy.clone();
            row.action_id = Some(legacy_action.clone());
            row.attempts = 1;
            tx.apply(&Effect::UpsertReviewPublication {
                publication: row,
                expected_seq: legacy.recorded_seq,
            })
        })
        .unwrap();

    assert_eq!(service(&store, None), 1);

    // The new #903 obligation on a no-review binding still never falls
    // back to a comment vehicle.
    let new_after = publications(&store, &new_work).remove(0);
    assert!(new_after.action_id.is_none());
    assert_eq!(new_after.state, PublicationState::Pending);

    // The legacy obligation reissues under its original publication
    // comment channel.
    let legacy_after = publications(&store, &legacy_work).remove(0);
    let vehicle = legacy_after
        .action_id
        .clone()
        .expect("legacy obligation reissued");
    assert_ne!(vehicle, legacy_action);
    assert_eq!(legacy_after.attempts, 2);
    assert!(
        decisions(&store, &legacy_after.publication_id)
            .iter()
            .any(|decision| decision == "reissued")
    );
    let intents = store.transact(|tx| tx.action_intents()).unwrap();
    let intent = intents
        .iter()
        .find(|intent| intent.action_id == vehicle)
        .expect("reissued intent exists");
    assert_eq!(intent.role, ActorRole::Publication);
    assert!(
        matches!(
            &intent.action,
            HostAction::PostComment { marker, .. } if marker == &legacy.marker
        ),
        "the legacy publication comment vehicle keeps its marker: {:?}",
        intent.action
    );
}
