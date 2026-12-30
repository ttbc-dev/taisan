//! The production adapter's capability-report evidence (#355): every
//! source refresh re-reads the credential's real permission bits and
//! records a `CapabilityReport` whose `support` axis mirrors the
//! adapter's declared operation surface and whose `authorization` axis
//! mirrors the permission read — `unknown` when the read cannot
//! confirm, never a guessed grant. An unchanged report costs no
//! durable rows; a changed one becomes the latest evidence Core's
//! publish gate reads.

use workloop_core::command::*;
use workloop_core::domain::*;
use workloop_core::identity::*;
use workloop_core::observation::*;
use workloop_core::store::*;
use workloop_core::work::{
    HostTemplate, WorkloopConfig, admit_queued, handle_command, handle_observation,
};
use workloop_github::adapter::GitHubAdapter;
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

fn publisher_bot() -> HostActorRef {
    HostActorRef {
        host: host(),
        actor: HostActorId::trusted("pub-agent[bot]"),
    }
}

fn reviewer_bot() -> HostActorRef {
    HostActorRef {
        host: host(),
        actor: HostActorId::trusted("review-agent[bot]"),
    }
}

fn installation_envelope(token: &str, actor: &str, permissions: &str) -> String {
    format!(
        r#"{{"kind":"github_app_installation","token":"{token}","actor":"{actor}","permissions":{permissions}}}"#
    )
}

fn discussion_bot() -> HostActorRef {
    HostActorRef {
        host: host(),
        actor: HostActorId::trusted("disc-agent[bot]"),
    }
}

fn config_with_review_role() -> WorkloopConfig {
    let mut config = config();
    config.host.actors[0].actor = publisher_bot();
    config.host.actors[0].credential_ref = CredentialRef::trusted("env:PUB_TOKEN");
    config.host.actors.push(RoleBinding {
        role: ActorRole::Review,
        actor: reviewer_bot(),
        credential_ref: CredentialRef::trusted("env:REVIEW_TOKEN"),
    });
    config
}

fn config_with_discussion_role() -> WorkloopConfig {
    let mut config = config_with_review_role();
    config.host.actors.push(RoleBinding {
        role: ActorRole::Discussion,
        actor: discussion_bot(),
        credential_ref: CredentialRef::trusted("env:DISCUSSION_TOKEN"),
    });
    config
}

type Adapter = GitHubAdapter<InMemoryGitHub>;

/// A configuration whose declared capability set omits every implicit
/// capability (comment/review/thread writes) while still binding a
/// discussion role whose credential is unresolvable. An undeclared
/// implicit capability must not let that unrelated unproven role gate
/// the scoped publication probe.
fn config_with_undeclared_implicit_and_unproven_discussion() -> WorkloopConfig {
    let mut cfg = config();
    cfg.host.actors[0].actor = publisher_bot();
    cfg.host.actors[0].credential_ref = CredentialRef::trusted("env:PUB_TOKEN");
    cfg.host.actors.push(RoleBinding {
        role: ActorRole::Discussion,
        actor: discussion_bot(),
        credential_ref: CredentialRef::trusted("env:DISCUSSION_TOKEN"),
    });
    for capability in [
        HostCapability::CommentWrite,
        HostCapability::ReviewFeedback,
        HostCapability::ThreadReply,
        HostCapability::ThreadResolve,
    ] {
        cfg.declared_capabilities.remove(&capability);
    }
    cfg
}

fn config() -> WorkloopConfig {
    WorkloopConfig {
        placement: Ok(workloop_core::placement::PlacementPolicy::default()),
        reviewer: workloop_core::stage::Reviewer::Both,
        review_arm_revisit_seconds: 3600,
        review_arm_debounce_seconds: 300,
        host: HostTemplate {
            adapter: AdapterId::trusted("github"),
            repository: repo(),
            contract_version: 1,
            actors: vec![RoleBinding {
                role: ActorRole::Publication,
                actor: publisher(),
                credential_ref: CredentialRef::trusted("cred-publication"),
            }],
        },
        declared_capabilities: Adapter::declared_capabilities()
            .iter()
            .map(|name| HostCapability::from_name(name).expect("contract capability name"))
            .collect(),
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

/// Every capability report recorded for `host`, oldest first.
fn capability_reports(store: &SqliteStore) -> Vec<Vec<CapabilityEntry>> {
    store
        .transact(|tx| tx.all_observations())
        .unwrap()
        .iter()
        .filter_map(|o| match &o.fact {
            ObservationFact::CapabilityReport {
                host: h,
                capabilities,
            } if canonical_host_instance(h.as_str())
                == canonical_host_instance(host().as_str()) =>
            {
                Some(capabilities.clone())
            }
            _ => None,
        })
        .collect()
}

fn entry(entries: &[CapabilityEntry], capability: HostCapability) -> &CapabilityEntry {
    entries
        .iter()
        .find(|e| e.capability == capability)
        .expect("report covers the declared capability")
}

#[test]
fn refresh_reports_supported_authorized_capabilities_once() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut remote = InMemoryGitHub::new();
    remote.set_viewer("pub-agent");
    remote.set_host_instance("test-host");
    let mut adapter = Adapter::new(remote);
    adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    let reports = capability_reports(&store);
    assert_eq!(reports.len(), 1, "the first refresh records one report");
    let entries = &reports[0];
    assert_eq!(entries.len(), config.declared_capabilities.len());
    for e in entries {
        assert_eq!(
            e.support,
            CapabilityState::Supported,
            "every declared name is adapter-implemented: {:?}",
            e.capability
        );
    }
    // Write-class capabilities ride the `push` bit, read-class the
    // `pull` bit — the fake credential holds both.
    assert_eq!(
        entry(entries, HostCapability::PushRef).authorization,
        CapabilityState::Authorized
    );
    assert_eq!(
        entry(entries, HostCapability::ChangeRequestCreate).authorization,
        CapabilityState::Authorized
    );
    assert_eq!(
        entry(entries, HostCapability::IssueRead).authorization,
        CapabilityState::Authorized
    );
    // An unchanged credential costs no durable rows on the next pass.
    adapter
        .refresh_sources(&store, &config, &mut || NOW + 1, None, None)
        .unwrap();
    assert_eq!(
        capability_reports(&store).len(),
        1,
        "an identical report is not re-recorded"
    );
}

#[test]
fn a_declared_but_unimplemented_capability_reports_denied_support() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut config = config();
    // `inline_comment` stays in the capability vocabulary but has no
    // `HostAction` — the one declared name the adapter cannot back.
    config
        .declared_capabilities
        .insert(HostCapability::InlineComment);
    let mut remote = InMemoryGitHub::new();
    remote.set_viewer("pub-agent");
    remote.set_host_instance("test-host");
    let mut adapter = Adapter::new(remote);
    adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    let reports = capability_reports(&store);
    assert_eq!(reports.len(), 1);
    let inline_comment = entry(&reports[0], HostCapability::InlineComment);
    assert_eq!(inline_comment.support, CapabilityState::Denied);
    assert_eq!(inline_comment.authorization, CapabilityState::Authorized);
    assert!(!inline_comment.usable());
}

#[test]
fn permission_drift_replaces_the_latest_report() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut remote = InMemoryGitHub::new();
    remote.set_viewer("pub-agent");
    remote.set_host_instance("test-host");
    let mut adapter = Adapter::new(remote);
    adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    // The credential loses write access: the next refresh records a
    // new report — support unchanged, write authorization denied.
    adapter.client_mut().set_permissions(false, true);
    adapter
        .refresh_sources(&store, &config, &mut || NOW + 1, None, None)
        .unwrap();
    let reports = capability_reports(&store);
    assert_eq!(reports.len(), 2, "changed authorization is new evidence");
    let latest = reports.last().unwrap();
    assert_eq!(
        entry(latest, HostCapability::PushRef).authorization,
        CapabilityState::Denied
    );
    assert_eq!(
        entry(latest, HostCapability::PushRef).support,
        CapabilityState::Supported,
        "support is the adapter's surface, never the credential's"
    );
    assert_eq!(
        entry(latest, HostCapability::IssueRead).authorization,
        CapabilityState::Authorized,
        "read authorization is unaffected by the push bit"
    );
    // Restoring access records a third report — each transition is
    // durable evidence, never folded into the old row.
    adapter.client_mut().set_permissions(true, true);
    adapter
        .refresh_sources(&store, &config, &mut || NOW + 2, None, None)
        .unwrap();
    assert_eq!(capability_reports(&store).len(), 3);
}

#[test]
fn an_unanswered_permission_read_records_unknown_authorization() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut remote = InMemoryGitHub::new();
    // The ambient login must attest the bound actor before the probe
    // reaches the permission read — the lost response below is what
    // this test exercises, not the attestation gate.
    remote.set_viewer("pub-agent");
    remote.set_host_instance("test-host");
    // The permission endpoint's response is lost: authorization is
    // unconfirmed — recorded `unknown`, never `authorized`.
    remote.lose_response("read_permissions");
    let mut adapter = Adapter::new(remote);
    adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    let reports = capability_reports(&store);
    assert_eq!(reports.len(), 1);
    for e in &reports[0] {
        assert_eq!(
            e.authorization,
            CapabilityState::Unknown,
            "{:?} authorization is unconfirmed, not granted",
            e.capability
        );
        assert!(
            !e.usable(),
            "unknown authorization never satisfies the publish gate"
        );
    }
}

#[test]
fn reports_for_other_hosts_do_not_mask_this_hosts_latest() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    // A foreign-host report already on record must not satisfy this
    // host's comparison — canonical host identity decides.
    workloop_core::work::handle_observation(
        &store,
        &config,
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: None,
            fact: ObservationFact::CapabilityReport {
                host: HostInstanceId::trusted("other-host"),
                capabilities: vec![CapabilityEntry {
                    capability: HostCapability::PushRef,
                    support: CapabilityState::Supported,
                    authorization: CapabilityState::Authorized,
                }],
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    adapter
        .refresh_sources(&store, &config, &mut || NOW + 1, None, None)
        .unwrap();
    let reports = capability_reports(&store);
    assert_eq!(reports.len(), 1, "only this host's report is recorded");
    assert_eq!(reports[0].len(), config.declared_capabilities.len());
}

/// A resolved publication credential probes under its own proven
/// actor: the seat authenticates as the bound publisher, the
/// permission read runs under the bound credential, and the report's
/// authorization axis is the real bit — pull-only denies the write
/// capabilities while reads stay authorized.
#[test]
fn a_resolved_probe_reports_the_bound_actor_permissions() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut config = config();
    config.host.actors[0].credential_ref = CredentialRef::trusted("env:PUB_TOKEN");
    let mut book = workloop_github::fixture::CredentialBook::new();
    book.seat_env("PUB_TOKEN", "pub-secret");
    let mut gh = InMemoryGitHub::new();
    // The seat names `test-host`, so the transport must serve it —
    // a credential is only provable on the host it belongs to.
    gh.set_host_instance("test-host");
    gh.seat_credential("pub-secret", publisher());
    gh.set_permissions(false, true);
    let mut adapter = Adapter::new(gh).with_credentials(Box::new(book));
    adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    let reports = capability_reports(&store);
    assert_eq!(reports.len(), 1);
    let entries = &reports[0];
    assert_eq!(
        entry(entries, HostCapability::PushRef).authorization,
        CapabilityState::Denied,
        "the bound credential's pull-only grant denies writes"
    );
    assert_eq!(
        entry(entries, HostCapability::IssueRead).authorization,
        CapabilityState::Authorized
    );
}

/// #903/FIND-006: review-lane capabilities (ReviewFeedback,
/// ThreadReply, ThreadResolve) are probed under the review role's
/// credential and actor, not the publication role's. A pull-only
/// publication token does not deny a valid review App grant, and a
/// write-capable publication token does not authorize an unverified
/// review credential.
#[test]
fn review_lane_capabilities_are_probed_with_the_review_role_credential() {
    let pub_permissions =
        r#"{"contents":"read","pull_requests":"read","issues":"read","checks":"read"}"#;
    let review_permissions =
        r#"{"contents":"write","pull_requests":"write","issues":"write","checks":"write"}"#;
    let config = {
        let mut config = config();
        config.host.actors[0].actor = publisher_bot();
        config.host.actors[0].credential_ref = CredentialRef::trusted("env:PUB_TOKEN");
        config.host.actors.push(RoleBinding {
            role: ActorRole::Review,
            actor: reviewer_bot(),
            credential_ref: CredentialRef::trusted("env:REVIEW_TOKEN"),
        });
        config
    };
    let store = SqliteStore::in_memory(1).unwrap();
    let mut book = workloop_github::fixture::CredentialBook::new();
    book.seat_env(
        "PUB_TOKEN",
        &installation_envelope("ghs_pub", "pub-agent[bot]", pub_permissions),
    );
    book.seat_env(
        "REVIEW_TOKEN",
        &installation_envelope("ghs_review", "review-agent[bot]", review_permissions),
    );
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    gh.seed_branch(&repo(), "main", "head-1");
    gh.seat_credential("ghs_pub", publisher_bot());
    gh.seat_credential("ghs_review", reviewer_bot());
    let mut adapter = Adapter::new(gh).with_credentials(Box::new(book));
    adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    let reports = capability_reports(&store);
    assert_eq!(reports.len(), 1);
    let entries = &reports[0];
    assert_eq!(
        entry(entries, HostCapability::PushRef).authorization,
        CapabilityState::Denied,
        "publication token's pull-only grant denies publication writes"
    );
    for capability in [
        HostCapability::ReviewFeedback,
        HostCapability::ThreadReply,
        HostCapability::ThreadResolve,
    ] {
        assert_eq!(
            entry(entries, capability).authorization,
            CapabilityState::Authorized,
            "review App credential grants {capability:?} despite pull-only publication token"
        );
    }

    // Reverse the grants: a write-capable publication token must not
    // authorize review-lane capabilities when the review credential
    // itself lacks write.
    let store = SqliteStore::in_memory(1).unwrap();
    let review_read_only =
        r#"{"contents":"read","pull_requests":"read","issues":"read","checks":"read"}"#;
    let publication_write =
        r#"{"contents":"write","pull_requests":"write","issues":"write","checks":"write"}"#;
    let mut book = workloop_github::fixture::CredentialBook::new();
    book.seat_env(
        "PUB_TOKEN",
        &installation_envelope("ghs_pub2", "pub-agent[bot]", publication_write),
    );
    book.seat_env(
        "REVIEW_TOKEN",
        &installation_envelope("ghs_review2", "review-agent[bot]", review_read_only),
    );
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    gh.seed_branch(&repo(), "main", "head-1");
    gh.seat_credential("ghs_pub2", publisher_bot());
    gh.seat_credential("ghs_review2", reviewer_bot());
    let mut adapter = Adapter::new(gh).with_credentials(Box::new(book));
    adapter
        .refresh_sources(&store, &config, &mut || NOW + 1, None, None)
        .unwrap();
    let reports = capability_reports(&store);
    assert_eq!(reports.len(), 1);
    let entries = &reports[0];
    assert_eq!(
        entry(entries, HostCapability::PushRef).authorization,
        CapabilityState::Authorized,
        "publication token's write grant authorizes publication writes"
    );
    for capability in [
        HostCapability::ReviewFeedback,
        HostCapability::ThreadReply,
        HostCapability::ThreadResolve,
    ] {
        assert_eq!(
            entry(entries, capability).authorization,
            CapabilityState::Denied,
            "review credential's read-only grant denies {capability:?} despite write-capable publication token"
        );
    }
}

/// #903 shadow-review finding: thread writes (`thread_reply`,
/// `thread_resolve`) are executable under both the `review` and
/// `discussion` bindings, while `review_feedback` mints under the
/// `review` binding. A thread capability must therefore be authorized
/// on every bound reviewer credential that can perform it — never
/// borrowed from the review credential when the discussion credential
/// denies, or the reverse — and only the review credential decides
/// `review_feedback`.
#[test]
fn discussion_role_thread_capabilities_are_probed_with_the_discussion_role_credential() {
    let write = r#"{"contents":"write","pull_requests":"write","issues":"write","checks":"write"}"#;
    let read_only = r#"{"contents":"read","pull_requests":"read","issues":"read","checks":"read"}"#;
    // (label, publication, review, discussion, expected thread state,
    //  expected review_feedback state)
    let cases = [
        (
            "discussion-denies",
            write,
            write,
            read_only,
            CapabilityState::Denied,
            CapabilityState::Authorized,
        ),
        (
            "review-and-discussion-grant",
            read_only,
            write,
            write,
            CapabilityState::Authorized,
            CapabilityState::Authorized,
        ),
        (
            "review-denies",
            write,
            read_only,
            write,
            CapabilityState::Denied,
            CapabilityState::Denied,
        ),
    ];
    for (index, (label, publication, review, discussion, want_thread, want_review_feedback)) in
        cases.iter().enumerate()
    {
        let store = SqliteStore::in_memory(index as u32 + 1).unwrap();
        let cfg = config_with_discussion_role();
        let mut book = workloop_github::fixture::CredentialBook::new();
        let pub_token = format!("ghs_pub_discussion_{index}");
        let review_token = format!("ghs_review_discussion_{index}");
        let discussion_token = format!("ghs_discussion_{index}");
        book.seat_env(
            "PUB_TOKEN",
            &installation_envelope(&pub_token, "pub-agent[bot]", publication),
        );
        book.seat_env(
            "REVIEW_TOKEN",
            &installation_envelope(&review_token, "review-agent[bot]", review),
        );
        book.seat_env(
            "DISCUSSION_TOKEN",
            &installation_envelope(&discussion_token, "disc-agent[bot]", discussion),
        );
        let mut gh = InMemoryGitHub::new();
        gh.set_host_instance("test-host");
        gh.seed_branch(&repo(), "main", "head-1");
        gh.seat_credential(&pub_token, publisher_bot());
        gh.seat_credential(&review_token, reviewer_bot());
        gh.seat_credential(&discussion_token, discussion_bot());
        let mut adapter = Adapter::new(gh).with_credentials(Box::new(book));
        adapter
            .refresh_sources(&store, &cfg, &mut || NOW + index as i64, None, None)
            .unwrap();
        let reports = capability_reports(&store);
        assert_eq!(reports.len(), 1, "{label}: one unscoped report");
        let entries = &reports[0];
        for capability in [HostCapability::ThreadReply, HostCapability::ThreadResolve] {
            assert_eq!(
                entry(entries, capability).authorization,
                *want_thread,
                "{label}: {capability:?} must reflect every bound role that performs it"
            );
        }
        assert_eq!(
            entry(entries, HostCapability::ReviewFeedback).authorization,
            *want_review_feedback,
            "{label}: ReviewFeedback follows the review-role probe"
        );
    }
}

/// #903 shadow-review finding: `CommentWrite` covers publication-role
/// signal/status comments and advisory Review/Discussion-role
/// `PostComment` writes, so it is authorized only when the publication
/// credential and every bound reviewer credential that can perform the
/// write grant it. A read-only reviewer credential denies it even
/// under a write-capable publication token (and the reverse), while a
/// reviewer binding with no discussion/review does not widen or narrow
/// the publication-only legacy probe.
#[test]
fn comment_write_is_probed_under_publication_and_every_bound_reviewer_role() {
    let write = r#"{"contents":"write","pull_requests":"write","issues":"write","checks":"write"}"#;
    let read_only = r#"{"contents":"read","pull_requests":"read","issues":"read","checks":"read"}"#;
    // (label, publication: Option, review: Option, discussion: Option, expected)
    type Case = (
        &'static str,
        Option<&'static str>,
        Option<&'static str>,
        Option<&'static str>,
        CapabilityState,
    );
    let cases: [Case; 8] = [
        (
            "publication-and-review-grant",
            Some(write),
            Some(write),
            None,
            CapabilityState::Authorized,
        ),
        (
            "review-read-only-denies",
            Some(write),
            Some(read_only),
            None,
            CapabilityState::Denied,
        ),
        (
            "discussion-read-only-denies",
            Some(write),
            Some(write),
            Some(read_only),
            CapabilityState::Denied,
        ),
        (
            "publication-read-only-denies",
            Some(read_only),
            Some(write),
            Some(write),
            CapabilityState::Denied,
        ),
        (
            "discussion-only-grants",
            Some(write),
            None,
            Some(write),
            CapabilityState::Authorized,
        ),
        (
            "discussion-only-without-publication-grants",
            None,
            None,
            Some(write),
            CapabilityState::Authorized,
        ),
        (
            "review-only-without-publication-grants",
            None,
            Some(write),
            None,
            CapabilityState::Authorized,
        ),
        (
            "review-only-without-publication-read-only-denies",
            None,
            Some(read_only),
            None,
            CapabilityState::Denied,
        ),
    ];
    for (index, (label, publication, review, discussion, expected)) in cases.iter().enumerate() {
        let store = SqliteStore::in_memory(index as u32 + 1).unwrap();
        let mut cfg = config();
        cfg.host.actors.clear();
        if publication.is_some() {
            cfg.host.actors.push(RoleBinding {
                role: ActorRole::Publication,
                actor: publisher_bot(),
                credential_ref: CredentialRef::trusted("env:PUB_TOKEN"),
            });
        }
        if review.is_some() {
            cfg.host.actors.push(RoleBinding {
                role: ActorRole::Review,
                actor: reviewer_bot(),
                credential_ref: CredentialRef::trusted("env:REVIEW_TOKEN"),
            });
        }
        if discussion.is_some() {
            cfg.host.actors.push(RoleBinding {
                role: ActorRole::Discussion,
                actor: discussion_bot(),
                credential_ref: CredentialRef::trusted("env:DISCUSSION_TOKEN"),
            });
        }
        let mut book = workloop_github::fixture::CredentialBook::new();
        let mut gh = InMemoryGitHub::new();
        gh.set_host_instance("test-host");
        gh.seed_branch(&repo(), "main", "head-1");
        if let Some(publication) = publication {
            let pub_token = format!("ghs_pub_comment_{index}");
            book.seat_env(
                "PUB_TOKEN",
                &installation_envelope(&pub_token, "pub-agent[bot]", publication),
            );
            gh.seat_credential(&pub_token, publisher_bot());
        }
        if let Some(permissions) = review {
            let token = format!("ghs_review_comment_{index}");
            book.seat_env(
                "REVIEW_TOKEN",
                &installation_envelope(&token, "review-agent[bot]", permissions),
            );
            gh.seat_credential(&token, reviewer_bot());
        }
        if let Some(permissions) = discussion {
            let token = format!("ghs_discussion_comment_{index}");
            book.seat_env(
                "DISCUSSION_TOKEN",
                &installation_envelope(&token, "disc-agent[bot]", permissions),
            );
            gh.seat_credential(&token, discussion_bot());
        }
        let mut adapter = Adapter::new(gh).with_credentials(Box::new(book));
        adapter
            .refresh_sources(&store, &cfg, &mut || NOW + index as i64, None, None)
            .unwrap();
        let reports = capability_reports(&store);
        assert_eq!(reports.len(), 1, "{label}: one unscoped report");
        assert_eq!(
            entry(&reports[0], HostCapability::CommentWrite).authorization,
            *expected,
            "{label}: CommentWrite must reflect publication and every bound reviewer role"
        );
    }
}

/// #903 shadow-review finding: a publication+discussion configuration
/// with no `review` binding still refreshes and ingests its scoped
/// report. `ReviewFeedback` has no applicable role, records `unknown`
/// rather than carrying a stale Authorized row, and does not gate the
/// fresh publication result or its `capability_held` re-drive.
#[test]
fn scoped_capability_refresh_without_review_binding_ingests_fresh_publication_rows() {
    let write = r#"{"contents":"write","pull_requests":"write","issues":"write","checks":"write"}"#;
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.host.actors[0].actor = publisher_bot();
    cfg.host.actors[0].credential_ref = CredentialRef::trusted("env:PUB_TOKEN");
    cfg.host.actors.push(RoleBinding {
        role: ActorRole::Discussion,
        actor: discussion_bot(),
        credential_ref: CredentialRef::trusted("env:DISCUSSION_TOKEN"),
    });
    let (work, execution) = submit(&store, &cfg, "scoped-no-review-binding");
    handle_observation(
        &store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: None,
            fact: ObservationFact::CapabilityReport {
                host: host(),
                capabilities: cfg
                    .declared_capabilities
                    .iter()
                    .map(|capability| CapabilityEntry {
                        capability: *capability,
                        support: CapabilityState::Supported,
                        authorization: if *capability == HostCapability::PushRef {
                            CapabilityState::Denied
                        } else {
                            CapabilityState::Authorized
                        },
                    })
                    .collect(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    park_on_capability_gate(&store, &cfg, &work, &execution);
    assert!(
        intents(&store).is_empty(),
        "the denied ledger holds the mint"
    );
    let mut book = workloop_github::fixture::CredentialBook::new();
    book.seat_env(
        "PUB_TOKEN",
        &installation_envelope("ghs_pub_no_review_scoped", "pub-agent[bot]", write),
    );
    book.seat_env(
        "DISCUSSION_TOKEN",
        &installation_envelope("ghs_discussion_no_review_scoped", "disc-agent[bot]", write),
    );
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    gh.seed_branch(&repo(), "main", "head-1");
    gh.seat_credential("ghs_pub_no_review_scoped", publisher_bot());
    gh.seat_credential("ghs_discussion_no_review_scoped", discussion_bot());
    let mut adapter = Adapter::new(gh).with_credentials(Box::new(book));
    adapter
        .refresh_sources(&store, &cfg, &mut || NOW + 1, None, Some(&work))
        .unwrap();
    let reports = capability_reports(&store);
    assert_eq!(
        reports.len(),
        2,
        "the scoped pass is not permanently gated by the unbound review role"
    );
    let latest = reports.last().unwrap();
    assert_eq!(
        entry(latest, HostCapability::PushRef).authorization,
        CapabilityState::Authorized,
        "the fresh publication Authorization replaces the stale Denied row"
    );
    assert_eq!(
        entry(latest, HostCapability::ReviewFeedback).authorization,
        CapabilityState::Unknown,
        "ReviewFeedback has no applicable review role and records unknown"
    );
    assert!(
        intents(&store)
            .iter()
            .any(|intent| intent.work_id == work
                && matches!(intent.action, HostAction::PushRef { .. })),
        "the freshly confirmed scoped report re-drives the parked publish waiter"
    );
}

/// #903 shadow-review finding: the legacy single-token publication
/// fallback applies only when no dedicated reviewer binding exists at
/// all. With only a `discussion` binding present (no `review` role),
/// `ReviewFeedback` follows its own role and stays `unknown` instead
/// of borrowing the publication credential's grant or denial, while
/// thread writes follow the discussion credential and publication
/// writes follow the publication credential.
#[test]
fn review_feedback_without_review_binding_does_not_borrow_the_publication_probe() {
    let write = r#"{"contents":"write","pull_requests":"write","issues":"write","checks":"write"}"#;
    let read_only = r#"{"contents":"read","pull_requests":"read","issues":"read","checks":"read"}"#;
    for (index, (label, publication, expected_push)) in [
        ("publication-write", write, CapabilityState::Authorized),
        ("publication-read-only", read_only, CapabilityState::Denied),
    ]
    .into_iter()
    .enumerate()
    {
        let store = SqliteStore::in_memory(index as u32 + 1).unwrap();
        let mut cfg = config();
        cfg.host.actors[0].actor = publisher_bot();
        cfg.host.actors[0].credential_ref = CredentialRef::trusted("env:PUB_TOKEN");
        cfg.host.actors.push(RoleBinding {
            role: ActorRole::Discussion,
            actor: discussion_bot(),
            credential_ref: CredentialRef::trusted("env:DISCUSSION_TOKEN"),
        });
        let mut book = workloop_github::fixture::CredentialBook::new();
        let pub_token = format!("ghs_pub_no_review_{index}");
        let discussion_token = format!("ghs_discussion_no_review_{index}");
        book.seat_env(
            "PUB_TOKEN",
            &installation_envelope(&pub_token, "pub-agent[bot]", publication),
        );
        book.seat_env(
            "DISCUSSION_TOKEN",
            &installation_envelope(&discussion_token, "disc-agent[bot]", write),
        );
        let mut gh = InMemoryGitHub::new();
        gh.set_host_instance("test-host");
        gh.seed_branch(&repo(), "main", "head-1");
        gh.seat_credential(&pub_token, publisher_bot());
        gh.seat_credential(&discussion_token, discussion_bot());
        let mut adapter = Adapter::new(gh).with_credentials(Box::new(book));
        adapter
            .refresh_sources(&store, &cfg, &mut || NOW + index as i64, None, None)
            .unwrap();
        let reports = capability_reports(&store);
        assert_eq!(reports.len(), 1, "{label}: one unscoped report");
        let entries = &reports[0];
        assert_eq!(
            entry(entries, HostCapability::PushRef).authorization,
            expected_push,
            "{label}: publication-class capability follows the publication probe"
        );
        assert_eq!(
            entry(entries, HostCapability::ReviewFeedback).authorization,
            CapabilityState::Unknown,
            "{label}: ReviewFeedback has no review binding and must not borrow the publication probe"
        );
        for capability in [HostCapability::ThreadReply, HostCapability::ThreadResolve] {
            assert_eq!(
                entry(entries, capability).authorization,
                CapabilityState::Authorized,
                "{label}: {capability:?} follows the bound discussion credential"
            );
        }
    }
}

/// #903 shadow-review finding: a scoped pass refreshes the thread
/// capabilities under the discussion role too, even though accepted
/// Work bindings never list `ThreadReply`/`ThreadResolve` in their
/// frozen `required_capabilities`. A stale Authorized row is replaced
/// by a discussion-role Denial, and a stale Denied row by a fresh
/// discussion-role Authorization where both bound reviewers grant it.
#[test]
fn scoped_capability_refresh_refreshes_thread_grants_under_the_discussion_role() {
    let write = r#"{"contents":"write","pull_requests":"write","issues":"write","checks":"write"}"#;
    let read_only = r#"{"contents":"read","pull_requests":"read","issues":"read","checks":"read"}"#;

    // Phase 1: stale Authorized thread rows, review grants writes,
    // discussion is read-only — the scoped report must record Denied.
    let store = SqliteStore::in_memory(1).unwrap();
    let cfg = config_with_discussion_role();
    let (work, _execution) = submit(&store, &cfg, "scoped-discussion-deny");
    handle_observation(
        &store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: None,
            fact: ObservationFact::CapabilityReport {
                host: host(),
                capabilities: cfg
                    .declared_capabilities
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
    let mut book = workloop_github::fixture::CredentialBook::new();
    book.seat_env(
        "PUB_TOKEN",
        &installation_envelope("ghs_pub_sd", "pub-agent[bot]", write),
    );
    book.seat_env(
        "REVIEW_TOKEN",
        &installation_envelope("ghs_review_sd", "review-agent[bot]", write),
    );
    book.seat_env(
        "DISCUSSION_TOKEN",
        &installation_envelope("ghs_discussion_sd", "disc-agent[bot]", read_only),
    );
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    gh.seed_branch(&repo(), "main", "head-1");
    gh.seat_credential("ghs_pub_sd", publisher_bot());
    gh.seat_credential("ghs_review_sd", reviewer_bot());
    gh.seat_credential("ghs_discussion_sd", discussion_bot());
    let mut adapter = Adapter::new(gh).with_credentials(Box::new(book));
    adapter
        .refresh_sources(&store, &cfg, &mut || NOW + 1, None, Some(&work))
        .unwrap();
    let reports = capability_reports(&store);
    assert_eq!(reports.len(), 2, "the scoped pass records fresh results");
    let latest = reports.last().unwrap();
    for capability in [HostCapability::ThreadReply, HostCapability::ThreadResolve] {
        assert_eq!(
            entry(latest, capability).authorization,
            CapabilityState::Denied,
            "discussion-role Denial replaces stale Authorized {capability:?}"
        );
    }
    assert_eq!(
        entry(latest, HostCapability::ReviewFeedback).authorization,
        CapabilityState::Authorized,
        "ReviewFeedback still follows the review-role grant"
    );

    // Phase 2: stale Denied thread rows, publication read-only, both
    // reviewer bindings grant writes — the fresh Authorization lands.
    let store = SqliteStore::in_memory(2).unwrap();
    let (work2, _execution2) = submit(&store, &cfg, "scoped-discussion-allow");
    handle_observation(
        &store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: None,
            fact: ObservationFact::CapabilityReport {
                host: host(),
                capabilities: cfg
                    .declared_capabilities
                    .iter()
                    .map(|capability| CapabilityEntry {
                        capability: *capability,
                        support: CapabilityState::Supported,
                        authorization: CapabilityState::Denied,
                    })
                    .collect(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let mut book = workloop_github::fixture::CredentialBook::new();
    book.seat_env(
        "PUB_TOKEN",
        &installation_envelope("ghs_pub_sd2", "pub-agent[bot]", read_only),
    );
    book.seat_env(
        "REVIEW_TOKEN",
        &installation_envelope("ghs_review_sd2", "review-agent[bot]", write),
    );
    book.seat_env(
        "DISCUSSION_TOKEN",
        &installation_envelope("ghs_discussion_sd2", "disc-agent[bot]", write),
    );
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    gh.seed_branch(&repo(), "main", "head-1");
    gh.seat_credential("ghs_pub_sd2", publisher_bot());
    gh.seat_credential("ghs_review_sd2", reviewer_bot());
    gh.seat_credential("ghs_discussion_sd2", discussion_bot());
    let mut adapter = Adapter::new(gh).with_credentials(Box::new(book));
    adapter
        .refresh_sources(&store, &cfg, &mut || NOW + 1, None, Some(&work2))
        .unwrap();
    let reports = capability_reports(&store);
    assert_eq!(reports.len(), 2, "the scoped pass records fresh results");
    let latest = reports.last().unwrap();
    for capability in [HostCapability::ThreadReply, HostCapability::ThreadResolve] {
        assert_eq!(
            entry(latest, capability).authorization,
            CapabilityState::Authorized,
            "review and discussion grants authorize fresh {capability:?}"
        );
    }
    assert_eq!(
        entry(latest, HostCapability::PushRef).authorization,
        CapabilityState::Denied,
        "publication read-only still denies publication writes"
    );
}

/// #903 shadow-review finding: scoped capability refresh gates on the
/// implicit capabilities the installation actually declares, not on
/// undeclared review-lane rows. With the implicit capabilities absent
/// from `declared_capabilities` and an unrelated discussion binding
/// whose credential cannot be proven, a scoped pass still ingests the
/// fresh publication probe result (Denial over stale Authorized) and
/// re-drives a parked publish waiter (Authorization over stale Denied).
#[test]
fn scoped_capability_refresh_ignores_undeclared_implicit_capabilities_of_unproven_roles() {
    let read_only = r#"{"contents":"read","pull_requests":"read","issues":"read","checks":"read"}"#;
    let write = r#"{"contents":"write","pull_requests":"write","issues":"write","checks":"write"}"#;

    // Phase 1: stale Authorized report, fresh publication probe read-only.
    let store = SqliteStore::in_memory(1).unwrap();
    let cfg = config_with_undeclared_implicit_and_unproven_discussion();
    let (work, _execution) = submit(&store, &cfg, "undeclared-implicit-deny");
    handle_observation(
        &store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: None,
            fact: ObservationFact::CapabilityReport {
                host: host(),
                capabilities: cfg
                    .declared_capabilities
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
    let mut book = workloop_github::fixture::CredentialBook::new();
    book.seat_env(
        "PUB_TOKEN",
        &installation_envelope("ghs_pub_undeclared", "pub-agent[bot]", read_only),
    );
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    gh.seed_branch(&repo(), "main", "head-1");
    gh.seat_credential("ghs_pub_undeclared", publisher_bot());
    let mut adapter = Adapter::new(gh).with_credentials(Box::new(book));
    adapter
        .refresh_sources(&store, &cfg, &mut || NOW + 1, None, Some(&work))
        .unwrap();
    let reports = capability_reports(&store);
    assert_eq!(
        reports.len(),
        2,
        "the undeclared unproven discussion role never gates the fresh publication result"
    );
    assert_eq!(
        entry(reports.last().unwrap(), HostCapability::PushRef).authorization,
        CapabilityState::Denied,
        "the fresh publication Denial replaces the stale Authorized row"
    );

    // Phase 2: stale Denied report with a parked publish waiter, fresh
    // publication probe write-capable — the scoped pass ingests and
    // re-drives the waiter.
    let store = SqliteStore::in_memory(2).unwrap();
    let cfg = config_with_undeclared_implicit_and_unproven_discussion();
    let (work2, execution2) = submit(&store, &cfg, "undeclared-implicit-allow");
    handle_observation(
        &store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: None,
            fact: ObservationFact::CapabilityReport {
                host: host(),
                capabilities: cfg
                    .declared_capabilities
                    .iter()
                    .map(|capability| CapabilityEntry {
                        capability: *capability,
                        support: CapabilityState::Supported,
                        authorization: CapabilityState::Denied,
                    })
                    .collect(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    park_on_capability_gate(&store, &cfg, &work2, &execution2);
    assert!(
        intents(&store).is_empty(),
        "the denied ledger holds the mint"
    );
    let mut book = workloop_github::fixture::CredentialBook::new();
    book.seat_env(
        "PUB_TOKEN",
        &installation_envelope("ghs_pub_undeclared2", "pub-agent[bot]", write),
    );
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    gh.seed_branch(&repo(), "main", "head-1");
    gh.seat_credential("ghs_pub_undeclared2", publisher_bot());
    let mut adapter = Adapter::new(gh).with_credentials(Box::new(book));
    adapter
        .refresh_sources(&store, &cfg, &mut || NOW + 1, None, Some(&work2))
        .unwrap();
    let reports = capability_reports(&store);
    assert_eq!(
        reports.len(),
        2,
        "the undeclared unproven discussion role never gates the fresh publication result"
    );
    assert_eq!(
        entry(reports.last().unwrap(), HostCapability::PushRef).authorization,
        CapabilityState::Authorized,
        "the fresh publication Authorization replaces the stale Denied row"
    );
    let minted = intents(&store);
    assert!(
        minted
            .iter()
            .any(|intent| intent.work_id == work2
                && matches!(intent.action, HostAction::PushRef { .. })),
        "the freshly confirmed scoped report re-drives the parked publish waiter: {minted:?}"
    );
}

/// #903 shadow-review finding: a scoped pass refreshes `CommentWrite`
/// under the publication role too, even though accepted Work bindings
/// never list it in their frozen `required_capabilities` yet
/// signal/status comment vehicles depend on it. A stale Authorized row
/// is replaced by a read-only publication probe's Denial, and a stale
/// Denied row by a write-capable probe's Authorization.
#[test]
fn scoped_capability_refresh_refreshes_comment_write_under_the_publication_role() {
    let read_only = r#"{"contents":"read","pull_requests":"read","issues":"read","checks":"read"}"#;
    let write = r#"{"contents":"write","pull_requests":"write","issues":"write","checks":"write"}"#;
    let cases = [
        (
            "comment-write-deny",
            read_only,
            CapabilityState::Authorized,
            CapabilityState::Denied,
        ),
        (
            "comment-write-allow",
            write,
            CapabilityState::Denied,
            CapabilityState::Authorized,
        ),
    ];
    for (index, (label, publication, stale, want)) in cases.iter().enumerate() {
        let store = SqliteStore::in_memory(index as u32 + 1).unwrap();
        let mut cfg = config();
        cfg.host.actors[0].actor = publisher_bot();
        cfg.host.actors[0].credential_ref = CredentialRef::trusted("env:PUB_TOKEN");
        let (work, _execution) = submit(&store, &cfg, label);
        handle_observation(
            &store,
            &cfg,
            &Observation {
                delivery: None,
                subject_work_id: None,
                subject_execution_id: None,
                fact: ObservationFact::CapabilityReport {
                    host: host(),
                    capabilities: cfg
                        .declared_capabilities
                        .iter()
                        .map(|capability| CapabilityEntry {
                            capability: *capability,
                            support: CapabilityState::Supported,
                            authorization: *stale,
                        })
                        .collect(),
                },
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
        let token = format!("ghs_pub_cw_{index}");
        let mut book = workloop_github::fixture::CredentialBook::new();
        book.seat_env(
            "PUB_TOKEN",
            &installation_envelope(&token, "pub-agent[bot]", publication),
        );
        let mut gh = InMemoryGitHub::new();
        gh.set_host_instance("test-host");
        gh.seed_branch(&repo(), "main", "head-1");
        gh.seat_credential(&token, publisher_bot());
        let mut adapter = Adapter::new(gh).with_credentials(Box::new(book));
        adapter
            .refresh_sources(&store, &cfg, &mut || NOW + 1, None, Some(&work))
            .unwrap();
        let reports = capability_reports(&store);
        assert_eq!(
            reports.len(),
            2,
            "{label}: the scoped pass records the fresh publication result"
        );
        let latest = reports.last().unwrap();
        assert_eq!(
            entry(latest, HostCapability::CommentWrite).authorization,
            *want,
            "{label}: CommentWrite must take the publication probe's fresh state"
        );
        assert_eq!(
            entry(latest, HostCapability::PushRef).authorization,
            *want,
            "{label}: PushRef shares the publication role's probe"
        );
    }
}

/// #903/FIND-006/FIND-008/FIND-010: a scoped refresh probes each role
/// under its own credential and refreshes `ReviewFeedback` under the
/// review role even when the frozen required set predates the verdict
/// publication dependency. A review-role Denial replaces a stale
/// Authorized row, and a review-role Authorization replaces a stale
/// Denial, each without borrowing the other role's proof.
#[test]
fn scoped_capability_refresh_gates_proof_per_role() {
    let pub_read_only =
        r#"{"contents":"read","pull_requests":"read","issues":"read","checks":"read"}"#;
    let pub_write =
        r#"{"contents":"write","pull_requests":"write","issues":"write","checks":"write"}"#;
    let review_read_only =
        r#"{"contents":"read","pull_requests":"read","issues":"read","checks":"read"}"#;
    let review_write =
        r#"{"contents":"write","pull_requests":"write","issues":"write","checks":"write"}"#;

    // Phase 1: publication proves Authorization while the review
    // credential proves Denial. The stale Authorized ReviewFeedback
    // row must be replaced by the fresh review-role Denial.
    let store = SqliteStore::in_memory(1).unwrap();
    let cfg = config_with_review_role();
    let (work, _execution) = submit(&store, &cfg, "scoped-per-role-deny");
    handle_observation(
        &store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: None,
            fact: ObservationFact::CapabilityReport {
                host: host(),
                capabilities: cfg
                    .declared_capabilities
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
    let mut book = workloop_github::fixture::CredentialBook::new();
    book.seat_env(
        "PUB_TOKEN",
        &installation_envelope("ghs_pub_scoped", "pub-agent[bot]", pub_write),
    );
    book.seat_env(
        "REVIEW_TOKEN",
        &installation_envelope("ghs_review_scoped", "review-agent[bot]", review_read_only),
    );
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    gh.seed_branch(&repo(), "main", "head-1");
    gh.seat_credential("ghs_pub_scoped", publisher_bot());
    gh.seat_credential("ghs_review_scoped", reviewer_bot());
    let mut adapter = Adapter::new(gh).with_credentials(Box::new(book));
    adapter
        .refresh_sources(&store, &cfg, &mut || NOW + 1, None, Some(&work))
        .unwrap();
    let reports = capability_reports(&store);
    assert_eq!(
        reports.len(),
        2,
        "the scoped pass records both roles' fresh results"
    );
    let latest = reports.last().unwrap();
    assert_eq!(
        entry(latest, HostCapability::PushRef).authorization,
        CapabilityState::Authorized,
        "publication Authorization rides the publication role's proof"
    );
    for capability in [
        HostCapability::ReviewFeedback,
        HostCapability::ThreadReply,
        HostCapability::ThreadResolve,
    ] {
        assert_eq!(
            entry(latest, capability).authorization,
            CapabilityState::Denied,
            "the review-role Denial replaces the stale Authorized {capability:?} grant"
        );
    }

    // Phase 2: publication proves Denial while the review credential
    // proves Authorization. The stale Denied ReviewFeedback row must
    // take the review role's fresh Authorization.
    let store = SqliteStore::in_memory(2).unwrap();
    let (work2, _execution2) = submit(&store, &cfg, "scoped-per-role-allow");
    handle_observation(
        &store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: None,
            fact: ObservationFact::CapabilityReport {
                host: host(),
                capabilities: cfg
                    .declared_capabilities
                    .iter()
                    .map(|capability| CapabilityEntry {
                        capability: *capability,
                        support: CapabilityState::Supported,
                        authorization: CapabilityState::Denied,
                    })
                    .collect(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let mut book = workloop_github::fixture::CredentialBook::new();
    book.seat_env(
        "PUB_TOKEN",
        &installation_envelope("ghs_pub_scoped2", "pub-agent[bot]", pub_read_only),
    );
    book.seat_env(
        "REVIEW_TOKEN",
        &installation_envelope("ghs_review_scoped2", "review-agent[bot]", review_write),
    );
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    gh.seed_branch(&repo(), "main", "head-1");
    gh.seat_credential("ghs_pub_scoped2", publisher_bot());
    gh.seat_credential("ghs_review_scoped2", reviewer_bot());
    let mut adapter = Adapter::new(gh).with_credentials(Box::new(book));
    adapter
        .refresh_sources(&store, &cfg, &mut || NOW + 1, None, Some(&work2))
        .unwrap();
    let reports = capability_reports(&store);
    assert_eq!(
        reports.len(),
        2,
        "the scoped pass records both roles' fresh results"
    );
    let latest = reports.last().unwrap();
    assert_eq!(
        entry(latest, HostCapability::PushRef).authorization,
        CapabilityState::Denied,
        "publication Denial rides the publication role's proof"
    );
    for capability in [
        HostCapability::ReviewFeedback,
        HostCapability::ThreadReply,
        HostCapability::ThreadResolve,
    ] {
        assert_eq!(
            entry(latest, capability).authorization,
            CapabilityState::Authorized,
            "the review-role Authorization replaces the stale Denial for {capability:?}"
        );
    }
}

/// #903/FIND-010: verdict publication depends on `ReviewFeedback`, so
/// a scoped pass whose review-role probe is unproven never ingests a
/// merged report carrying the previous Authorized review grant — even
/// when the publication probe succeeds and proves a fresh Denial for
/// other rows. The stale grant must not be freshly stamped into
/// host-global evidence Core's redrive could trust.
#[test]
fn an_unproven_review_role_probe_never_ingests_the_stale_review_grant() {
    let pub_read_only =
        r#"{"contents":"read","pull_requests":"read","issues":"read","checks":"read"}"#;
    let cases: &[(&str, bool)] = &[
        ("unresolvable-review-slot", false),
        ("foreign-review-credential", true),
    ];
    for (index, (label, seat_foreign_review)) in cases.iter().enumerate() {
        let store = SqliteStore::in_memory(index as u32 + 1).unwrap();
        let cfg = config_with_review_role();
        let (work, _execution) = submit(&store, &cfg, label);
        handle_observation(
            &store,
            &cfg,
            &Observation {
                delivery: None,
                subject_work_id: None,
                subject_execution_id: None,
                fact: ObservationFact::CapabilityReport {
                    host: host(),
                    capabilities: cfg
                        .declared_capabilities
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
        // Publication resolves and proves a fresh Denial; the review
        // credential is either unresolvable or authenticates as a
        // foreign actor, so the review role stays unproven.
        let mut book = workloop_github::fixture::CredentialBook::new();
        book.seat_env(
            "PUB_TOKEN",
            &installation_envelope("ghs_pub", "pub-agent[bot]", pub_read_only),
        );
        if *seat_foreign_review {
            book.seat_env(
                "REVIEW_TOKEN",
                &installation_envelope("ghs_review", "foreign-reviewer[bot]", pub_read_only),
            );
        }
        let mut gh = InMemoryGitHub::new();
        gh.set_host_instance("test-host");
        gh.seed_branch(&repo(), "main", "head-1");
        gh.seat_credential("ghs_pub", publisher_bot());
        if *seat_foreign_review {
            gh.seat_credential(
                "ghs_review",
                HostActorRef {
                    host: host(),
                    actor: HostActorId::trusted("foreign-reviewer[bot]"),
                },
            );
        } else {
            gh.seat_credential("ghs_review", reviewer_bot());
        }
        let mut adapter = Adapter::new(gh).with_credentials(Box::new(book));
        adapter
            .refresh_sources(&store, &cfg, &mut || NOW + 1, None, Some(&work))
            .unwrap();
        let reports = capability_reports(&store);
        assert_eq!(
            reports.len(),
            1,
            "{label}: an unproven required review role ingests no merged report"
        );
        let observations = store.transact(|tx| tx.all_observations()).unwrap();
        assert!(
            observations.iter().all(|o| !matches!(
                &o.fact,
                ObservationFact::CapabilityReport { .. }
            ) || o.observed_unix_seconds <= NOW),
            "{label}: no newly stamped report carries the stale review grant"
        );
    }
}

/// #903/FIND-009: a scoped pass whose required publication role probe
/// fails never ingests a merged report that carries the previous
/// publication authorization into newer evidence — even when another
/// entry would change (e.g. a partial ledger missing a newly declared
/// capability) — so Core's report redrive cannot release parked writes
/// on an unproven carried grant.
#[test]
fn a_scoped_failed_required_role_probe_never_ingests_carried_authorization() {
    let store = SqliteStore::in_memory(1).unwrap();
    let cfg = config_with_review_role();
    let (work, _execution) = submit(&store, &cfg, "scoped-carried-auth");
    // Partial prior ledger: only PushRef exists, authorized. The
    // config declares many more capabilities, so any merged report
    // would change (synthesizing missing rows) and be ingested.
    handle_observation(
        &store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: None,
            fact: ObservationFact::CapabilityReport {
                host: host(),
                capabilities: vec![CapabilityEntry {
                    capability: HostCapability::PushRef,
                    support: CapabilityState::Supported,
                    authorization: CapabilityState::Authorized,
                }],
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    // Publication credential unresolvable; review credential resolves
    // with full grants. The scope's required set is publication-class.
    let mut book = workloop_github::fixture::CredentialBook::new();
    book.seat_env(
        "REVIEW_TOKEN",
        &installation_envelope(
            "ghs_review_only",
            "review-agent[bot]",
            r#"{"contents":"write","pull_requests":"write","issues":"write","checks":"write"}"#,
        ),
    );
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    gh.seed_branch(&repo(), "main", "head-1");
    gh.seat_credential("ghs_review_only", reviewer_bot());
    let mut adapter = Adapter::new(gh).with_credentials(Box::new(book));
    adapter
        .refresh_sources(&store, &cfg, &mut || NOW + 1, None, Some(&work))
        .unwrap();
    let reports = capability_reports(&store);
    assert_eq!(
        reports.len(),
        1,
        "a failed required-role probe ingests no merged report"
    );
    assert_eq!(
        entry(&reports[0], HostCapability::PushRef).authorization,
        CapabilityState::Authorized
    );
}

/// A publication credential that authenticates as a foreign account
/// never lends its permissions to the report: the authorization axis
/// is `unknown` for every entry, and the probe installs nothing on
/// the transport afterwards.
#[test]
fn a_foreign_probe_credential_reports_unknown_authorization() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut config = config();
    config.host.actors[0].credential_ref = CredentialRef::trusted("env:PUB_TOKEN");
    let mut book = workloop_github::fixture::CredentialBook::new();
    book.seat_env("PUB_TOKEN", "foreign-secret");
    let mut gh = InMemoryGitHub::new();
    gh.set_host_instance("test-host");
    gh.seat_credential(
        "foreign-secret",
        HostActorRef {
            host: host(),
            actor: HostActorId::trusted("other-account"),
        },
    );
    gh.set_permissions(true, true);
    let mut adapter = Adapter::new(gh).with_credentials(Box::new(book));
    adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    let reports = capability_reports(&store);
    assert_eq!(reports.len(), 1);
    for e in &reports[0] {
        assert_eq!(
            e.authorization,
            CapabilityState::Unknown,
            "a foreign credential's permissions are never granted: {e:?}"
        );
    }
}

fn submit(store: &SqliteStore, config: &WorkloopConfig, key: &str) -> (WorkId, ExecutionId) {
    let decision = handle_command(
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
        work_id: Some(work),
        effect: CommandEffect::WorkCreated { execution_id },
        ..
    } = decision
    else {
        panic!("submit {key}: {decision:?}")
    };
    (work, execution_id)
}

/// Drive the Execution to `waiting` with every publish precondition
/// satisfied — the producing Invocation `Done` with its required
/// artifact `Present`, the invariant lane's check `Done` with a proven
/// `Exited{0}` — so the capability gate alone still holds the mint.
fn park_on_capability_gate(
    store: &SqliteStore,
    config: &WorkloopConfig,
    work: &WorkId,
    execution_id: &ExecutionId,
) {
    let coding = InvocationId(format!("{}:coding", execution_id.0));
    let check = InvocationId(format!("{}:check", execution_id.0));
    store
        .transact(|tx| {
            admit_queued(tx, config, execution_id, NOW)?;
            for invocation in [
                Invocation {
                    request_id: format!("{}:inv:coding", execution_id.0),
                    id: coding.clone(),
                    execution_id: execution_id.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: Some(ProcessIdentity {
                        pid: 1,
                        started_at: "test-start".into(),
                        pgid: Some(1),
                    }),
                    required_artifacts: vec![RequiredArtifact {
                        kind: "commit.json".into(),
                        path: "commit.json".into(),
                        expected_digest: None,
                    }],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
                Invocation {
                    request_id: format!("{}:inv:check", execution_id.0),
                    id: check.clone(),
                    execution_id: execution_id.clone(),
                    role: InvocationRole::InvariantCheck,
                    state: InvocationState::Done,
                    process_identity: Some(ProcessIdentity {
                        pid: 2,
                        started_at: "test-start".into(),
                        pgid: Some(2),
                    }),
                    required_artifacts: vec![],
                    evidence_refs: vec![],
                    descendants: vec![],
                },
            ] {
                tx.apply(&Effect::InsertInvocation { invocation })?;
            }
            for fact in [
                ObservationFact::Artifact {
                    invocation_id: coding.clone(),
                    required_artifact: "commit.json".into(),
                    state: ArtifactFact::Present {
                        digest: "produced-digest".into(),
                    },
                },
                ObservationFact::ProcessState {
                    invocation_id: check,
                    process_identity: "checker".into(),
                    state: ProcessStateFact::Exited,
                    exit_code: Some(0),
                },
            ] {
                tx.apply(&Effect::InsertObservation {
                    observation: Observation {
                        delivery: None,
                        subject_work_id: Some(work.clone()),
                        subject_execution_id: Some(execution_id.clone()),
                        fact,
                        observed_unix_seconds: NOW,
                    },
                })?;
            }
            let mut execution = tx.execution(execution_id)?.unwrap();
            execution.state = ExecutionState::Running;
            tx.apply(&Effect::UpdateExecution {
                execution,
                expected_state: ExecutionState::Ready,
            })
        })
        .unwrap();
    // The writer's proven exit settles the Execution `waiting`; the
    // publish gate evaluates at once and — while the ledger holds no
    // authorized capability — mints nothing.
    handle_observation(
        store,
        config,
        &Observation {
            delivery: None,
            subject_work_id: Some(work.clone()),
            subject_execution_id: Some(execution_id.clone()),
            fact: ObservationFact::ProcessState {
                invocation_id: coding,
                process_identity: "writer".into(),
                state: ProcessStateFact::Exited,
                exit_code: Some(0),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}

/// The poisoned ledger run-5 recorded: a report whose every entry is
/// `unknown` — evidence a weaker-credential pass deposited over the
/// previously authorized rows.
fn poison_ledger(store: &SqliteStore, config: &WorkloopConfig) {
    handle_observation(
        store,
        config,
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: None,
            fact: ObservationFact::CapabilityReport {
                host: host(),
                capabilities: config
                    .declared_capabilities
                    .iter()
                    .map(|capability| CapabilityEntry {
                        capability: *capability,
                        support: CapabilityState::Supported,
                        authorization: CapabilityState::Unknown,
                    })
                    .collect(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
}

fn intents(store: &SqliteStore) -> Vec<HostActionIntent> {
    store.transact(|tx| tx.action_intents()).unwrap()
}

/// #454: a scoped (`run --work`) pass issues a bounded
/// `CapabilityReport` — the poisoned-ledger → `push_ref` never minted
/// chain now recovers without an unscoped pass. The report refreshes
/// the scoped Work's required set plus the implicit Work capabilities
/// (`CommentWrite` and the review lane) — other entries outside it
/// carry the previous values — and its subject bounds the
/// `capability_held` re-drive, so an equally-parked Work outside the
/// scope stays parked.
#[test]
fn a_scoped_pass_issues_a_bounded_report_and_releases_its_waiter() {
    let store = SqliteStore::in_memory(2).unwrap();
    let config = config();
    let (w1, e1) = submit(&store, &config, "k-1");
    let (w2, e2) = submit(&store, &config, "k-2");
    park_on_capability_gate(&store, &config, &w1, &e1);
    park_on_capability_gate(&store, &config, &w2, &e2);
    // The weaker-credential report (run-5's obs 41) poisons the
    // ledger: every entry `unknown`, so both waiters are held.
    poison_ledger(&store, &config);
    assert!(intents(&store).is_empty(), "no capability is authorized");

    let mut remote = InMemoryGitHub::new();
    remote.set_viewer("pub-agent");
    remote.set_host_instance("test-host");
    let mut adapter = Adapter::new(remote);
    adapter
        .refresh_sources(&store, &config, &mut || NOW + 1, None, Some(&w1))
        .unwrap();

    // The scoped pass issued a second report bounded to w1's scope.
    let reports = capability_reports(&store);
    assert_eq!(reports.len(), 2, "the scoped pass records a report");
    let latest = reports.last().unwrap();
    for capability in [
        HostCapability::PushRef,
        HostCapability::ChangeRequestCreate,
        HostCapability::RepositoryRead,
        HostCapability::CommentWrite,
    ] {
        assert_eq!(
            entry(latest, capability).authorization,
            CapabilityState::Authorized,
            "the scoped Work's required/implicit capability takes the probed grant: {capability:?}"
        );
    }
    for capability in [HostCapability::IssueRead, HostCapability::BranchRead] {
        assert_eq!(
            entry(latest, capability).authorization,
            CapabilityState::Unknown,
            "outside the scope's granted set the report cannot widen: {capability:?}"
        );
    }
    // The bounded re-drive released the scoped Work's publish chain
    // only: w1's `push_ref` intent is minted, w2 stays parked.
    let minted = intents(&store);
    assert_eq!(minted.len(), 1, "only the scoped Work's intent mints");
    assert_eq!(minted[0].work_id, w1);
    assert!(matches!(minted[0].action, HostAction::PushRef { .. }));

    // w2's own scoped pass merges to a report byte-identical to the
    // latest (same required set, same carried entries): dedupe
    // suppresses the durable row but must still re-drive the scoped
    // lane — the sweep is the only event that releases a parked
    // publish chain, so without it w2 stays parked behind an
    // authorized ledger forever.
    adapter
        .refresh_sources(&store, &config, &mut || NOW + 2, None, Some(&w2))
        .unwrap();
    assert_eq!(
        capability_reports(&store).len(),
        2,
        "an identical merged report records no durable row"
    );
    let after = intents(&store);
    assert_eq!(
        after.len(),
        2,
        "the deduped scoped pass still releases its own waiter"
    );
    assert!(
        after
            .iter()
            .any(|i| i.work_id == w2 && matches!(i.action, HostAction::PushRef { .. })),
        "w2's publish chain unblocks on its own scoped pass: {after:?}"
    );
}

/// A deduped unscoped pass still runs the host-wide `capability_held`
/// re-drive: the sweep is the only event that releases a parked
/// publish chain, so suppressing it for an unchanged report would
/// leave a Work parked behind an authorized ledger forever — e.g.
/// when a scoped pass for another Work authorized the capability
/// while its bounded re-drive skipped this lane.
#[test]
fn a_deduped_unscoped_pass_still_redrives_host_wide_waiters() {
    let store = SqliteStore::in_memory(2).unwrap();
    let config = config();
    let (w1, e1) = submit(&store, &config, "k-1");
    let (w2, e2) = submit(&store, &config, "k-2");
    park_on_capability_gate(&store, &config, &w1, &e1);
    park_on_capability_gate(&store, &config, &w2, &e2);
    // The recorded report denies the required write capability while
    // every other row stands authorized — both waiters are held, and a
    // scoped pass's merged report will differ from it only on the
    // in-scope rows.
    handle_observation(
        &store,
        &config,
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: None,
            fact: ObservationFact::CapabilityReport {
                host: host(),
                capabilities: config
                    .declared_capabilities
                    .iter()
                    .map(|capability| CapabilityEntry {
                        capability: *capability,
                        support: CapabilityState::Supported,
                        authorization: if *capability == HostCapability::PushRef {
                            CapabilityState::Denied
                        } else {
                            CapabilityState::Authorized
                        },
                    })
                    .collect(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    assert!(intents(&store).is_empty(), "the denied row holds the gate");

    let mut remote = InMemoryGitHub::new();
    remote.set_viewer("pub-agent");
    remote.set_host_instance("test-host");
    let mut adapter = Adapter::new(remote);
    // w2's scoped pass authorizes its required set; the re-drive is
    // bounded to w2's lane, so w1 stays parked.
    adapter
        .refresh_sources(&store, &config, &mut || NOW + 1, None, Some(&w2))
        .unwrap();
    assert_eq!(
        intents(&store).len(),
        1,
        "the bounded sweep released w2 only"
    );

    // The unscoped pass's merged report is byte-identical to the
    // bounded one: dedupe suppresses the durable row, but the
    // host-wide re-drive the suppressed observation would have run is
    // still owed — it is the only event that releases w1's parked
    // publish chain.
    adapter
        .refresh_sources(&store, &config, &mut || NOW + 2, None, None)
        .unwrap();
    assert_eq!(
        capability_reports(&store).len(),
        2,
        "an identical merged report records no durable row"
    );
    let after = intents(&store);
    assert!(
        after
            .iter()
            .any(|i| i.work_id == w1 && matches!(i.action, HostAction::PushRef { .. })),
        "the deduped unscoped pass still releases the parked waiter: {after:?}"
    );
}

/// A scoped pass whose probe cannot prove the bound credential is a
/// no-op over an existing report: it records nothing and triggers no
/// re-drive, so a parked publish is never released on a carried grant
/// the pass could not confirm. A later pass that does prove the
/// credential still re-drives on the dedupe.
#[test]
fn a_failed_scoped_probe_releases_no_parked_waiter() {
    let store = SqliteStore::in_memory(2).unwrap();
    let config = config();
    let (w1, e1) = submit(&store, &config, "k-1");
    let (w2, e2) = submit(&store, &config, "k-2");
    park_on_capability_gate(&store, &config, &w1, &e1);
    park_on_capability_gate(&store, &config, &w2, &e2);
    // The recorded report denies the required write capability while
    // every other row stands authorized — both waiters are held.
    handle_observation(
        &store,
        &config,
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: None,
            fact: ObservationFact::CapabilityReport {
                host: host(),
                capabilities: config
                    .declared_capabilities
                    .iter()
                    .map(|capability| CapabilityEntry {
                        capability: *capability,
                        support: CapabilityState::Supported,
                        authorization: if *capability == HostCapability::PushRef {
                            CapabilityState::Denied
                        } else {
                            CapabilityState::Authorized
                        },
                    })
                    .collect(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();

    let mut remote = InMemoryGitHub::new();
    remote.set_viewer("pub-agent");
    remote.set_host_instance("test-host");
    let mut adapter = Adapter::new(remote);
    // w2's scoped pass confirms the grant and releases w2's lane;
    // w1 stays parked behind the now-authorized ledger.
    adapter
        .refresh_sources(&store, &config, &mut || NOW + 1, None, Some(&w2))
        .unwrap();
    assert_eq!(
        intents(&store).len(),
        1,
        "the bounded sweep released w2 only"
    );

    // w1's own pass proves nothing — the ambient identity cannot
    // attest the bound actor (a rotated or revoked credential is the
    // natural cause). The pass is a no-op: recording the carried rows
    // or re-driving on them would release w1 on a grant this pass
    // could not confirm.
    adapter.client_mut().clear_viewer();
    adapter
        .refresh_sources(&store, &config, &mut || NOW + 2, None, Some(&w1))
        .unwrap();
    assert_eq!(
        capability_reports(&store).len(),
        2,
        "an unproven pass records no report"
    );
    assert_eq!(
        intents(&store).len(),
        1,
        "an unproven pass releases nothing: {:?}",
        intents(&store)
    );

    // Once the probe can attest again, the deduped pass still owes w1
    // the re-drive — the grant is freshly confirmed.
    adapter.client_mut().set_viewer("pub-agent");
    adapter
        .refresh_sources(&store, &config, &mut || NOW + 3, None, Some(&w1))
        .unwrap();
    assert_eq!(capability_reports(&store).len(), 2);
    assert!(
        intents(&store)
            .iter()
            .any(|i| i.work_id == w1 && matches!(i.action, HostAction::PushRef { .. })),
        "a proving pass releases the parked waiter: {:?}",
        intents(&store)
    );
}

/// A scoped pass whose probe cannot prove the bound credential
/// refreshes nothing: every entry carries the previous report's value,
/// so the merged report is byte-identical to it and costs no durable
/// row — a weaker-credential pass can neither widen authorization nor
/// poison entries a stronger report recorded.
#[test]
fn a_weaker_scoped_probe_neither_widens_nor_poisons_the_ledger() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let (work, _execution) = submit(&store, &config, "k-1");
    let mut remote = InMemoryGitHub::new();
    remote.set_viewer("pub-agent");
    remote.set_host_instance("test-host");
    let mut adapter = Adapter::new(remote);
    adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    assert_eq!(capability_reports(&store).len(), 1);

    // The ambient identity can no longer attest the bound actor: the
    // scoped probe proves nothing and every entry carries forward.
    adapter.client_mut().clear_viewer();
    adapter
        .refresh_sources(&store, &config, &mut || NOW + 1, None, Some(&work))
        .unwrap();
    let reports = capability_reports(&store);
    assert_eq!(
        reports.len(),
        1,
        "the bounded report repeats the latest — no durable row"
    );
    assert_eq!(
        entry(&reports[0], HostCapability::PushRef).authorization,
        CapabilityState::Authorized
    );
}

/// A scoped pass whose probe cannot prove the bound credential
/// writes back exactly what it read — `support` included, for the
/// in-scope rows too: a row a previous generation recorded as
/// `denied` support under an `authorized` grant (a mixed-producer
/// ledger) stays verbatim, so the failed probe can neither promote
/// the carried grant to `usable` nor mint the parked publish intent.
#[test]
fn a_failed_scoped_probe_carries_in_scope_rows_verbatim() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let (work, execution) = submit(&store, &config, "k-1");
    park_on_capability_gate(&store, &config, &work, &execution);
    // A previous-generation report denied support for the Work's
    // required capability while the grant stood authorized — the
    // mixed-producer row a stronger report may leave behind.
    handle_observation(
        &store,
        &config,
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: None,
            fact: ObservationFact::CapabilityReport {
                host: host(),
                capabilities: config
                    .declared_capabilities
                    .iter()
                    .map(|capability| CapabilityEntry {
                        capability: *capability,
                        support: if *capability == HostCapability::PushRef {
                            CapabilityState::Denied
                        } else {
                            CapabilityState::Supported
                        },
                        authorization: CapabilityState::Authorized,
                    })
                    .collect(),
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    assert!(intents(&store).is_empty(), "the denied row holds the gate");

    // The ambient identity cannot attest the bound actor: the scoped
    // probe proves nothing.
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    adapter
        .refresh_sources(&store, &config, &mut || NOW + 1, None, Some(&work))
        .unwrap();

    let reports = capability_reports(&store);
    assert_eq!(reports.len(), 1, "a verbatim carry records no durable row");
    let push_ref = entry(&reports[0], HostCapability::PushRef);
    assert_eq!(
        (push_ref.support, push_ref.authorization),
        (CapabilityState::Denied, CapabilityState::Authorized),
        "the in-scope row repeats verbatim — support included"
    );
    assert!(
        intents(&store).is_empty(),
        "a failed probe mints no intents: {:?}",
        intents(&store)
    );
}

/// A scoped pass on an empty ledger whose probe cannot prove the
/// bound credential has no previous rows to carry: the synthesized
/// entries record the adapter's declared support with `unknown`
/// authorization — unconfirmed is never a guessed grant, and nothing
/// becomes usable off a failed probe.
#[test]
fn a_failed_scoped_probe_with_no_previous_report_records_unknown() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let (work, execution) = submit(&store, &config, "k-1");
    park_on_capability_gate(&store, &config, &work, &execution);

    // The ambient identity cannot attest the bound actor: the scoped
    // probe proves nothing.
    let mut adapter = Adapter::new(InMemoryGitHub::new());
    adapter
        .refresh_sources(&store, &config, &mut || NOW + 1, None, Some(&work))
        .unwrap();

    let reports = capability_reports(&store);
    assert_eq!(reports.len(), 1, "the first bounded report is recorded");
    for e in &reports[0] {
        assert_eq!(
            e.authorization,
            CapabilityState::Unknown,
            "a failed probe grants nothing: {e:?}"
        );
        assert!(!e.usable());
    }
    assert!(intents(&store).is_empty());
}

/// A scope naming no Work this transport serves emits no report at
/// all — the bounded report has nothing to bind its probe to.
#[test]
fn a_scope_naming_no_servable_work_emits_no_report() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut remote = InMemoryGitHub::new();
    remote.set_viewer("pub-agent");
    remote.set_host_instance("test-host");
    let mut adapter = Adapter::new(remote);
    adapter
        .refresh_sources(
            &store,
            &config,
            &mut || NOW,
            None,
            Some(&WorkId("w-missing".into())),
        )
        .unwrap();
    assert!(capability_reports(&store).is_empty());
}

/// A scope whose frozen publication binding no longer matches the
/// configured one emits no report: the bounded report is host-global
/// evidence about this installation's publish path, and a Work
/// accepted before a credential rotation must not flip host-wide
/// state for Works on the current binding.
#[test]
fn a_rotated_publication_binding_emits_no_report() {
    let store = SqliteStore::in_memory(1).unwrap();
    let mut config = config();
    let (work, _execution) = submit(&store, &config, "k-1");
    // Credential rotation after acceptance: the config's publication
    // slot moved, while the Work's binding froze the old one.
    config.host.actors[0].credential_ref = CredentialRef::trusted("env:ROTATED");
    let mut remote = InMemoryGitHub::new();
    remote.set_viewer("pub-agent");
    remote.set_host_instance("test-host");
    let mut adapter = Adapter::new(remote);
    adapter
        .refresh_sources(&store, &config, &mut || NOW, None, Some(&work))
        .unwrap();
    assert!(
        capability_reports(&store).is_empty(),
        "a stale-generation binding speaks for no report"
    );
    // The current binding still reports on an unscoped pass — only
    // the mismatched scope is refused.
    adapter
        .refresh_sources(&store, &config, &mut || NOW + 1, None, None)
        .unwrap();
    assert_eq!(capability_reports(&store).len(), 1);
}

/// A scoped report repeats out-of-scope rows verbatim — `support`
/// included: a carried `authorized` can never become usable through
/// a support bit a bounded pass recomputed without owning or probing
/// the capability.
#[test]
fn a_scoped_report_repeats_out_of_scope_rows_verbatim() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    // A previous declaration recorded `denied` support under an
    // authorized grant — e.g. a declared capability the adapter had
    // not yet shipped an operation for.
    handle_observation(
        &store,
        &config,
        &Observation {
            delivery: None,
            subject_work_id: None,
            subject_execution_id: None,
            fact: ObservationFact::CapabilityReport {
                host: host(),
                capabilities: vec![CapabilityEntry {
                    capability: HostCapability::BranchRead,
                    support: CapabilityState::Denied,
                    authorization: CapabilityState::Authorized,
                }],
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    let (work, _execution) = submit(&store, &config, "k-1");
    let mut remote = InMemoryGitHub::new();
    remote.set_viewer("pub-agent");
    remote.set_host_instance("test-host");
    let mut adapter = Adapter::new(remote);
    adapter
        .refresh_sources(&store, &config, &mut || NOW + 1, None, Some(&work))
        .unwrap();
    let reports = capability_reports(&store);
    assert_eq!(reports.len(), 2, "the scoped pass records its report");
    let branch_read = entry(reports.last().unwrap(), HostCapability::BranchRead);
    assert_eq!(
        (branch_read.support, branch_read.authorization),
        (CapabilityState::Denied, CapabilityState::Authorized),
        "the bounded report repeats the row verbatim — the adapter's \
         support bit cannot promote a carried grant"
    );
    assert!(!branch_read.usable());
}

/// The `default` slot is the shared ambient login: its permission
/// bits count toward the report only when the ambient identity
/// proves to be the bound publication actor — the same attestation a
/// default-slot write requires. A foreign or unprovable ambient
/// login records `unknown`, never a guessed grant.
#[test]
fn an_ambient_probe_requires_the_bound_actor() {
    for viewer in [Some("other-account"), None] {
        let store = SqliteStore::in_memory(1).unwrap();
        let config = config();
        let mut remote = InMemoryGitHub::new();
        remote.set_host_instance("test-host");
        if let Some(login) = viewer {
            remote.set_viewer(login);
        }
        let mut adapter = Adapter::new(remote);
        adapter
            .refresh_sources(&store, &config, &mut || NOW, None, None)
            .unwrap();
        let reports = capability_reports(&store);
        assert_eq!(reports.len(), 1);
        for e in &reports[0] {
            assert_eq!(
                e.authorization,
                CapabilityState::Unknown,
                "ambient viewer {viewer:?} proves no bound actor: {e:?}"
            );
        }
    }
}

/// `viewer()` answers for the transport's configured host, never the
/// repository's pinned host: a transport serving `ghe.example.com`
/// attests nothing for this installation — even the bound actor's own
/// login proven there records `unknown`, never a guessed grant.
#[test]
fn an_ambient_probe_on_a_foreign_host_proves_no_bound_actor() {
    let store = SqliteStore::in_memory(1).unwrap();
    let config = config();
    let mut remote = InMemoryGitHub::new();
    remote.set_host_instance("ghe.example.com");
    remote.set_viewer("pub-agent");
    let mut adapter = Adapter::new(remote);
    adapter
        .refresh_sources(&store, &config, &mut || NOW, None, None)
        .unwrap();
    let reports = capability_reports(&store);
    assert_eq!(reports.len(), 1);
    for e in &reports[0] {
        assert_eq!(
            e.authorization,
            CapabilityState::Unknown,
            "a login proven on another host is a foreign actor: {e:?}"
        );
    }
}
