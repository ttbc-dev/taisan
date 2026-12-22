//! `GithubProbe` contract (#321): the reviewer preflight's evidence.
//! Every read is proven under the role binding's own credential slot —
//! a named slot resolves and authenticates as the bound actor or the
//! read reports `unknown`; a slot that cannot resolve never falls back
//! to the ambient login's grants; the ambient slot is the honest
//! `default`-slot answer. Support follows the adapter's implemented
//! surface — a capability the host could perform but the adapter does
//! not implement is `unsupported`; grant follows the permission bits
//! read under the proven credential only.

use std::collections::BTreeMap;
use std::path::Path;

use workloop_core::identity::{
    HostActorId, HostActorRef, HostInstanceId, RepositoryId, RepositoryRef,
};
use workloop_core::ports::{
    CapabilityGrant, CapabilityRead, CapabilitySupport, IdentityRead, ProbePort,
};
use workloop_github::credential::{CredentialError, CredentialProviders};
use workloop_github::probe::{GithubProbe, HostRoutingProbe};

use support::InMemoryGitHub;

mod support;

const REVIEW_CAPABILITIES: [&str; 6] = [
    "repository_read",
    "branch_read",
    "review_feedback",
    "inline_comment",
    "thread_reply",
    "thread_resolve",
];

/// The declared adapter surface the probe tests stand in for — the
/// same role `attempt`'s declared set plays: names outside it are
/// `unsupported` even though the host vocabulary knows them.
const DECLARED: &[&str] = &[
    "repository_read",
    "branch_read",
    "push_ref",
    "review_feedback",
    "inline_comment",
    "thread_reply",
    "thread_resolve",
];

/// An env-only provider book: `env:NAME` resolves to the seated value,
/// `file:`/`command:` refs are unsupported in the probe tests. The
/// interior cell lets a test rotate a slot's value — the minted-token
/// refresh path re-reads providers per resolution.
#[derive(Default, Clone)]
struct EnvProviders(std::sync::Arc<std::sync::Mutex<BTreeMap<String, String>>>);

impl EnvProviders {
    fn with(name: &str, value: &str) -> Self {
        Self(std::sync::Arc::new(std::sync::Mutex::new(BTreeMap::from(
            [(name.to_string(), value.to_string())],
        ))))
    }

    /// Rotate a slot's value — a refreshed mint output.
    fn rotate(&self, name: &str, value: &str) {
        self.0
            .lock()
            .unwrap()
            .insert(name.to_string(), value.to_string());
    }
}

impl CredentialProviders for EnvProviders {
    fn env(&self, name: &str) -> Result<String, CredentialError> {
        self.0
            .lock()
            .unwrap()
            .get(name)
            .cloned()
            .ok_or_else(|| CredentialError::unresolvable(format!("env: variable {name} is unset")))
    }

    fn file(&self, _path: &Path) -> Result<Vec<u8>, CredentialError> {
        Err(CredentialError::unresolvable("file: unsupported"))
    }

    fn command(&self, _argv: &[String]) -> Result<String, CredentialError> {
        Err(CredentialError::unresolvable("command: unsupported"))
    }
}

fn host() -> HostInstanceId {
    HostInstanceId::trusted("github.com")
}

fn reviewer() -> HostActorRef {
    HostActorRef {
        host: host(),
        actor: HostActorId::trusted("review-agent"),
    }
}

/// The same reviewer identity on a GitHub Enterprise instance — the
/// actor the GHE host reports for the seated credential.
fn ghe_reviewer() -> HostActorRef {
    HostActorRef {
        host: HostInstanceId::trusted("ghe.example.com"),
        actor: HostActorId::trusted("review-agent"),
    }
}

fn reviewer_read(credential_ref: Option<&str>) -> CapabilityRead {
    CapabilityRead {
        role: "review".into(),
        actor: "review-agent".into(),
        host_instance: "github.com".into(),
        repository: "acme/widget".into(),
        credential_ref: credential_ref.map(|r| r.to_string()),
        capabilities: REVIEW_CAPABILITIES.iter().map(|c| c.to_string()).collect(),
    }
}

/// A named slot the providers cannot resolve must never fall back to
/// the ambient identity: even with the ambient login proving the bound
/// actor and holding full permissions, the unresolvable slot reads
/// `unknown` across the whole set — unproven never authorizes.
#[test]
fn an_unresolvable_named_slot_never_reads_the_ambient_grants() {
    let mut remote = InMemoryGitHub::new();
    // The ambient login IS the bound reviewer actor with full
    // permissions — the exact configuration a collapsed fallback
    // would report `Allowed` under.
    remote.set_viewer("review-agent");
    let mut probe = GithubProbe::new(remote, Box::new(EnvProviders::default()), DECLARED);

    let read = reviewer_read(Some("env:TAISAN_REVIEW_CRED"));
    let observation = probe.read_capabilities(&read).unwrap();
    assert!(
        observation
            .statuses
            .iter()
            .all(|s| s.grant == CapabilityGrant::Unknown),
        "an unresolvable slot proves nothing: {observation:?}"
    );
}

/// A named slot resolves its credential, `authenticate` proves the
/// bound actor, and the permission bits read under that credential
/// grant the whole review set — `push` for the write-class
/// capabilities, `pull` for the read-class ones.
#[test]
fn a_resolved_slot_reports_the_proven_grant_set() {
    let mut remote = InMemoryGitHub::new();
    remote.seat_credential("review-token", reviewer());
    let mut probe = GithubProbe::new(
        remote,
        Box::new(EnvProviders::with("TAISAN_REVIEW_CRED", "review-token")),
        DECLARED,
    );

    let observation = probe.read_capabilities(&reviewer_read(Some("env:TAISAN_REVIEW_CRED")));
    let statuses = observation.unwrap().statuses;
    assert_eq!(statuses.len(), REVIEW_CAPABILITIES.len());
    for status in &statuses {
        assert_eq!(
            status.support,
            CapabilitySupport::Supported,
            "{} is a host capability the transport carries",
            status.capability
        );
        assert_eq!(
            status.grant,
            CapabilityGrant::Allowed,
            "{} is granted under the proven credential",
            status.capability
        );
    }
}

/// A resolved credential that authenticates as a different account
/// proves the bound actor nothing — every grant reads `unknown`.
#[test]
fn a_foreign_identity_slot_reports_unknown_grants() {
    let mut remote = InMemoryGitHub::new();
    remote.seat_credential(
        "foreign-token",
        HostActorRef {
            host: host(),
            actor: HostActorId::trusted("someone-else"),
        },
    );
    let mut probe = GithubProbe::new(
        remote,
        Box::new(EnvProviders::with("TAISAN_REVIEW_CRED", "foreign-token")),
        DECLARED,
    );

    let observation = probe
        .read_capabilities(&reviewer_read(Some("env:TAISAN_REVIEW_CRED")))
        .unwrap();
    assert!(
        observation
            .statuses
            .iter()
            .all(|s| s.grant == CapabilityGrant::Unknown),
        "a foreign credential's grants never stand in for the bound actor"
    );
}

/// A denied write bit fails closed per capability class: with `pull`
/// but no `push`, the read-class capabilities grant and the
/// write-class ones deny.
#[test]
fn permission_bits_split_by_capability_class() {
    let mut remote = InMemoryGitHub::new();
    remote.seat_credential("review-token", reviewer());
    remote.set_permissions(false, true);
    let mut probe = GithubProbe::new(
        remote,
        Box::new(EnvProviders::with("TAISAN_REVIEW_CRED", "review-token")),
        DECLARED,
    );

    let observation = probe
        .read_capabilities(&reviewer_read(Some("env:TAISAN_REVIEW_CRED")))
        .unwrap();
    for status in &observation.statuses {
        let want = match status.capability.as_str() {
            "repository_read" | "branch_read" => CapabilityGrant::Allowed,
            _ => CapabilityGrant::Denied,
        };
        assert_eq!(status.grant, want, "{}", status.capability);
    }
}

/// The ambient slot (`None` or `default`) probes under the transport's
/// own login: the grants stand only when the ambient identity proves
/// the bound actor.
#[test]
fn the_ambient_slot_probes_under_the_transport_login() {
    let mut remote = InMemoryGitHub::new();
    remote.set_viewer("review-agent");
    let mut probe = GithubProbe::new(remote, Box::new(EnvProviders::default()), DECLARED);

    for credential_ref in [None, Some("default")] {
        let observation = probe
            .read_capabilities(&reviewer_read(credential_ref))
            .unwrap();
        assert!(
            observation
                .statuses
                .iter()
                .all(|s| s.grant == CapabilityGrant::Allowed),
            "ambient slot {credential_ref:?} proves the bound actor's grants"
        );
    }
}

/// An ambient login that is not the bound actor proves nothing — the
/// shared ambient identity is never the reviewer slot's identity.
#[test]
fn a_foreign_ambient_login_reports_unknown_grants() {
    let mut remote = InMemoryGitHub::new();
    remote.set_viewer("someone-else");
    let mut probe = GithubProbe::new(remote, Box::new(EnvProviders::default()), DECLARED);

    let observation = probe.read_capabilities(&reviewer_read(None)).unwrap();
    assert!(
        observation
            .statuses
            .iter()
            .all(|s| s.grant == CapabilityGrant::Unknown)
    );
}

/// A capability outside the host vocabulary stays `unknown` on the
/// support axis — a misconfigured requirement never masquerades as
/// supported or denied.
#[test]
fn an_unrecognized_capability_reports_unknown_support() {
    let mut remote = InMemoryGitHub::new();
    remote.seat_credential("review-token", reviewer());
    let mut probe = GithubProbe::new(
        remote,
        Box::new(EnvProviders::with("TAISAN_REVIEW_CRED", "review-token")),
        DECLARED,
    );
    let mut read = reviewer_read(Some("env:TAISAN_REVIEW_CRED"));
    read.capabilities = vec!["not_a_capability".into()];

    let observation = probe.read_capabilities(&read).unwrap();
    assert_eq!(observation.statuses[0].support, CapabilitySupport::Unknown);
}

/// Callers pin `host_instance` in whatever spelling they hold — the
/// config's raw endpoint, or the durable canonical id — while the
/// transport's `authenticate` always reports the canonical host. The
/// comparison reduces both sides before equality, so an endpoint
/// spelling never demotes a correct credential to a foreign identity.
#[test]
fn an_endpoint_spelled_host_instance_still_proves_the_bound_actor() {
    let mut remote = InMemoryGitHub::new();
    remote.seat_credential("review-token", reviewer());
    let mut probe = GithubProbe::new(
        remote,
        Box::new(EnvProviders::with("TAISAN_REVIEW_CRED", "review-token")),
        DECLARED,
    );
    let mut read = reviewer_read(Some("env:TAISAN_REVIEW_CRED"));
    read.host_instance = "https://api.github.com".into();

    let observation = probe.read_capabilities(&read).unwrap();
    assert!(
        observation
            .statuses
            .iter()
            .all(|s| s.grant == CapabilityGrant::Allowed),
        "the endpoint spelling reduces to the canonical host: {observation:?}"
    );
}

fn repository() -> RepositoryRef {
    RepositoryRef::new(host(), RepositoryId::trusted("acme/widget"))
}

/// The identity read under a resolved named slot is the credential's
/// proven actor — and the same unresolvable slot fails the identity
/// read rather than answering ambient.
#[test]
fn the_identity_read_follows_the_same_slot_rules() {
    let mut remote = InMemoryGitHub::new();
    remote.seat_credential("review-token", reviewer());
    remote.seed_branch(&repository(), "main", "head-1");
    let mut probe = GithubProbe::new(
        remote,
        Box::new(EnvProviders::with("TAISAN_REVIEW_CRED", "review-token")),
        DECLARED,
    );
    let read = IdentityRead {
        role: "review".into(),
        actor: "review-agent".into(),
        host_instance: "github.com".into(),
        repository: "acme/widget".into(),
        credential_ref: Some("env:TAISAN_REVIEW_CRED".into()),
    };
    let observed = probe.read_actor_identity(&read).unwrap();
    assert_eq!(observed.login, "review-agent");

    let mut probe = GithubProbe::new(
        InMemoryGitHub::new(),
        Box::new(EnvProviders::default()),
        DECLARED,
    );
    assert!(
        probe.read_actor_identity(&read).is_err(),
        "an unresolvable slot fails the read instead of answering ambient"
    );
}

/// The reported context is proven, not echoed: the observed host
/// instance is the transport's canonical answer even when the read
/// pins an endpoint spelling, and the pinned repository is reported
/// only after the proven credential's own read reaches it — an
/// unreachable repository fails the read rather than echoing an
/// unproven context.
#[test]
fn the_identity_read_reports_the_proven_context() {
    let mut remote = InMemoryGitHub::new();
    remote.seat_credential("review-token", reviewer());
    remote.seed_branch(&repository(), "main", "head-1");
    let mut probe = GithubProbe::new(
        remote,
        Box::new(EnvProviders::with("TAISAN_REVIEW_CRED", "review-token")),
        DECLARED,
    );
    let mut read = IdentityRead {
        role: "review".into(),
        actor: "review-agent".into(),
        host_instance: "https://api.github.com".into(),
        repository: "acme/widget".into(),
        credential_ref: Some("env:TAISAN_REVIEW_CRED".into()),
    };
    let observed = probe.read_actor_identity(&read).unwrap();
    assert_eq!(observed.host_instance, "github.com");
    assert_eq!(observed.repository, "acme/widget");

    read.repository = "acme/never-seeded".into();
    assert!(
        probe.read_actor_identity(&read).is_err(),
        "an unpinned repository the credential cannot reach fails the read"
    );
}

/// The production `declared` surface is the github adapter's
/// implemented surface — the same set `GitHubAdapter::supports` /
/// `implements` gate on: both production wirings (`check --probe` and
/// the launch gate) pass `GitHubAdapter::declared_capabilities()`, so
/// the support axis answers implementation support, not what the host
/// could perform. Every entry must resolve into the closed
/// `HostCapability` vocabulary — a stale or misspelled entry is a
/// defect, never a tolerated drift (the adapter's spellings include
/// accepted input aliases such as `comment_create`; the probe matches
/// on the resolved capability).
#[test]
fn the_production_declared_surface_is_the_adapter_implementation() {
    let declared =
        workloop_github::adapter::GitHubAdapter::<support::InMemoryGitHub>::declared_capabilities();
    let unique: std::collections::BTreeSet<&str> = declared.iter().copied().collect();
    assert_eq!(unique.len(), declared.len(), "no duplicate names");
    for name in declared {
        assert!(
            workloop_core::identity::HostCapability::from_name(name).is_some(),
            "{name} must resolve into the closed vocabulary"
        );
    }
    assert!(
        declared.contains(&"comment_read"),
        "the documented discussion floor requires comment_read"
    );
    let mut remote = InMemoryGitHub::new();
    remote.set_viewer("review-agent");
    let mut probe = GithubProbe::new(remote, Box::new(EnvProviders::default()), declared);
    let observation = probe
        .read_capabilities(&CapabilityRead {
            role: "discussion".into(),
            actor: "review-agent".into(),
            host_instance: "github.com".into(),
            repository: "acme/widget".into(),
            credential_ref: None,
            capabilities: vec!["comment_read".into()],
        })
        .unwrap();
    assert_eq!(
        observation.statuses[0].support,
        CapabilitySupport::Supported,
        "the production declared surface answers comment_read as supported"
    );
    assert_eq!(
        observation.statuses[0].grant,
        CapabilityGrant::Allowed,
        "the proven credential's read bit grants comment_read"
    );

    // comment_read is read-class: pull alone must grant it. A write-class
    // misclassification would pass the full-permission check above and
    // still deny a read-only discussion credential.
    let mut remote = InMemoryGitHub::new();
    remote.set_viewer("review-agent");
    remote.set_permissions(false, true);
    let mut probe = GithubProbe::new(remote, Box::new(EnvProviders::default()), declared);
    let observation = probe
        .read_capabilities(&CapabilityRead {
            role: "discussion".into(),
            actor: "review-agent".into(),
            host_instance: "github.com".into(),
            repository: "acme/widget".into(),
            credential_ref: None,
            capabilities: vec!["comment_read".into()],
        })
        .unwrap();
    assert_eq!(
        observation.statuses[0].grant,
        CapabilityGrant::Allowed,
        "comment_read is read-class: pull alone grants it"
    );
}

/// A name the host vocabulary knows but the adapter does not declare
/// is `unsupported` — the definitive adapter answer, never a silent
/// pass the launch gate would read as proven.
#[test]
fn a_known_but_undeclared_capability_reports_unsupported() {
    let mut remote = InMemoryGitHub::new();
    remote.seat_credential("review-token", reviewer());
    let mut probe = GithubProbe::new(
        remote,
        Box::new(EnvProviders::with("TAISAN_REVIEW_CRED", "review-token")),
        DECLARED,
    );
    let mut read = reviewer_read(Some("env:TAISAN_REVIEW_CRED"));
    read.capabilities = vec!["approve".into()];

    let observation = probe.read_capabilities(&read).unwrap();
    assert_eq!(
        observation.statuses[0].support,
        CapabilitySupport::Unsupported
    );
    // The grant axis stays the honest permission read: `approve` is a
    // write-class capability and the proven credential holds `push`.
    // The gate still refuses — `supported` and `allowed` must both
    // hold — but nothing fabricates a weaker answer than the truth.
    assert_eq!(observation.statuses[0].grant, CapabilityGrant::Allowed);
}

/// The routing probe answers only for its bound hosts: a read pinned
/// to an unserved host instance gets `unknown`, never the served
/// host's answer.
#[test]
fn a_read_pinned_to_an_unserved_host_reports_unknown() {
    let mut remote = InMemoryGitHub::new();
    remote.seat_credential("review-token", reviewer());
    let probe = GithubProbe::new(
        remote,
        Box::new(EnvProviders::with("TAISAN_REVIEW_CRED", "review-token")),
        DECLARED,
    );
    let mut probes = BTreeMap::new();
    probes.insert(
        "github.com".to_string(),
        Box::new(probe) as Box<dyn ProbePort + Send>,
    );
    let mut routing = HostRoutingProbe::new(probes);

    let mut read = reviewer_read(Some("env:TAISAN_REVIEW_CRED"));
    read.host_instance = "ghe.example.com".into();
    let observation = routing.read_capabilities(&read).unwrap();
    assert!(
        observation
            .statuses
            .iter()
            .all(|s| s.support == CapabilitySupport::Unknown
                && s.grant == CapabilityGrant::Unknown)
    );

    let identity = IdentityRead {
        role: "review".into(),
        actor: "review-agent".into(),
        host_instance: "ghe.example.com".into(),
        repository: "acme/widget".into(),
        credential_ref: None,
    };
    assert!(routing.read_actor_identity(&identity).is_err());

    // The served host answers normally through the same router.
    let observed = routing
        .read_capabilities(&reviewer_read(Some("env:TAISAN_REVIEW_CRED")))
        .unwrap();
    assert!(
        observed
            .statuses
            .iter()
            .all(|s| s.grant == CapabilityGrant::Allowed)
    );
}

/// A GitHub Enterprise endpoint is a served host like any other
/// (#321): routed under its canonical instance, a read pinned to it
/// answers the same support/grant questions `github.com` does —
/// the launch gate's routing is host-name keyed, not github.com-only.
#[test]
fn a_read_pinned_to_a_served_ghe_host_answers_normally() {
    let mut remote = InMemoryGitHub::new();
    remote.set_host_instance("ghe.example.com");
    remote.seat_credential("review-token", ghe_reviewer());
    let probe = GithubProbe::new(
        remote,
        Box::new(EnvProviders::with("TAISAN_REVIEW_CRED", "review-token")),
        DECLARED,
    );
    let mut probes = BTreeMap::new();
    probes.insert(
        "ghe.example.com".to_string(),
        Box::new(probe) as Box<dyn ProbePort + Send>,
    );
    let mut routing = HostRoutingProbe::new(probes);

    let mut read = reviewer_read(Some("env:TAISAN_REVIEW_CRED"));
    read.host_instance = "ghe.example.com".into();
    let observation = routing.read_capabilities(&read).unwrap();
    assert!(
        observation
            .statuses
            .iter()
            .all(|s| s.support == CapabilitySupport::Supported
                && s.grant == CapabilityGrant::Allowed),
        "the GHE-routed read answers like github.com's: {:?}",
        observation.statuses
    );

    // A read pinned to a host the router does not serve stays
    // all-unknown — the gate refuses rather than borrowing the GHE
    // host's answer for github.com's question.
    let mut read = reviewer_read(Some("env:TAISAN_REVIEW_CRED"));
    read.host_instance = "github.com".into();
    let observation = routing.read_capabilities(&read).unwrap();
    assert!(
        observation
            .statuses
            .iter()
            .all(|s| s.support == CapabilitySupport::Unknown
                && s.grant == CapabilityGrant::Unknown)
    );
}

// -------------------------------------------------------------------
// App-installation credentials (#836): a slot minting a `ghs_`
// installation token carries the mint's assertion in the envelope
// form; the probe's grant axis answers that map instead of the
// collaborator bits the token cannot produce.
// -------------------------------------------------------------------

/// The bound reviewer identity an App installation token proves:
/// the `<app-slug>[bot]` actor GitHub reports as the token's login.
fn reviewer_bot() -> HostActorRef {
    HostActorRef {
        host: host(),
        actor: HostActorId::trusted("taisan-review[bot]"),
    }
}

/// The capability read against the bot binding — same repository and
/// capability set, the `[bot]` actor spelling.
fn reviewer_bot_read(credential_ref: Option<&str>) -> CapabilityRead {
    CapabilityRead {
        role: "review".into(),
        actor: "taisan-review[bot]".into(),
        host_instance: "github.com".into(),
        repository: "acme/widget".into(),
        credential_ref: credential_ref.map(|r| r.to_string()),
        capabilities: REVIEW_CAPABILITIES.iter().map(|c| c.to_string()).collect(),
    }
}

/// The minted-envelope value a `command:`/`env:` provider answers for
/// an installation-token slot (#836).
fn installation_envelope(token: &str, actor: &str, permissions: &str) -> String {
    format!(
        r#"{{"kind":"github_app_installation","token":"{token}","actor":"{actor}","permissions":{permissions}}}"#
    )
}

/// A minted installation envelope proves the bot actor and answers
/// its asserted domains: every review capability the App holds a
/// domain for grants `allowed`.
#[test]
fn an_installation_envelope_reports_the_asserted_grant_set() {
    let mut remote = InMemoryGitHub::new();
    remote.seat_credential("ghs_review", reviewer_bot());
    remote.seed_branch(&repository(), "main", "head-1");
    let mut probe = GithubProbe::new(
        remote,
        Box::new(EnvProviders::with(
            "TAISAN_REVIEW_CRED",
            &installation_envelope(
                "ghs_review",
                "taisan-review[bot]",
                r#"{"contents":"read","pull_requests":"write","issues":"read","metadata":"read"}"#,
            ),
        )),
        DECLARED,
    );

    let observation = probe
        .read_capabilities(&reviewer_bot_read(Some("env:TAISAN_REVIEW_CRED")))
        .unwrap();
    for status in &observation.statuses {
        assert_eq!(
            status.grant,
            CapabilityGrant::Allowed,
            "{} is granted under the installation's asserted domains",
            status.capability
        );
    }
}

/// A restricted mint map splits the grants: read-held domains answer
/// `allowed`, capabilities needing a write level the App lacks answer
/// `denied` — a definitive absence, never unknown.
#[test]
fn a_restricted_installation_denies_unheld_write_domains() {
    let mut remote = InMemoryGitHub::new();
    remote.seat_credential("ghs_review", reviewer_bot());
    remote.seed_branch(&repository(), "main", "head-1");
    let mut probe = GithubProbe::new(
        remote,
        Box::new(EnvProviders::with(
            "TAISAN_REVIEW_CRED",
            &installation_envelope(
                "ghs_review",
                "taisan-review[bot]",
                r#"{"contents":"read","pull_requests":"read","issues":"read","metadata":"read"}"#,
            ),
        )),
        DECLARED,
    );

    let observation = probe
        .read_capabilities(&reviewer_bot_read(Some("env:TAISAN_REVIEW_CRED")))
        .unwrap();
    for status in &observation.statuses {
        let want = match status.capability.as_str() {
            "repository_read" | "branch_read" => CapabilityGrant::Allowed,
            _ => CapabilityGrant::Denied,
        };
        assert_eq!(
            status.grant, want,
            "pull_requests:read covers no write-class review capability: {}",
            status.capability
        );
    }
}

/// A bare `ghs_` token — no mint assertion — still proves the bot
/// identity but can answer no grant question: every capability reads
/// `unknown`, never a guessed allow or deny.
#[test]
fn a_bare_installation_token_reports_unknown_grants() {
    let mut remote = InMemoryGitHub::new();
    remote.seat_credential("ghs_bare", reviewer_bot());
    remote.seed_branch(&repository(), "main", "head-1");
    let mut probe = GithubProbe::new(
        remote,
        Box::new(EnvProviders::with("TAISAN_REVIEW_CRED", "ghs_bare")),
        DECLARED,
    );

    let observation = probe
        .read_capabilities(&reviewer_bot_read(Some("env:TAISAN_REVIEW_CRED")))
        .unwrap();
    for status in &observation.statuses {
        assert_eq!(
            status.support,
            CapabilitySupport::Supported,
            "the support axis is unaffected by the grant evidence"
        );
        assert_eq!(
            status.grant,
            CapabilityGrant::Unknown,
            "an unproven grant set is never a guessed permission: {}",
            status.capability
        );
    }
}

/// An installation whose repository selection excludes the pinned
/// repository refuses the scope read — the whole grant axis reports
/// `unknown` rather than borrowing the mint's claims across scope.
#[test]
fn an_installation_outside_repo_scope_reports_unknown() {
    let mut remote = InMemoryGitHub::new();
    remote.seat_credential("ghs_review", reviewer_bot());
    // No seeded `main`: the pinned repository is outside the
    // installation's scope and the scope read refuses.
    let mut probe = GithubProbe::new(
        remote,
        Box::new(EnvProviders::with(
            "TAISAN_REVIEW_CRED",
            &installation_envelope(
                "ghs_review",
                "taisan-review[bot]",
                r#"{"contents":"write","pull_requests":"write","issues":"write"}"#,
            ),
        )),
        DECLARED,
    );

    let observation = probe
        .read_capabilities(&reviewer_bot_read(Some("env:TAISAN_REVIEW_CRED")))
        .unwrap();
    assert!(
        observation
            .statuses
            .iter()
            .all(|s| s.grant == CapabilityGrant::Unknown),
        "an out-of-scope repository never authorizes on asserted domains"
    );
}

/// An asserted expiry already past is `credential.expired` at
/// authentication — the grants stay unproven.
#[test]
fn an_expired_installation_assertion_reports_unknown() {
    let mut remote = InMemoryGitHub::new();
    remote.seat_credential("ghs_review", reviewer_bot());
    remote.seed_branch(&repository(), "main", "head-1");
    // `expires_at` rides the same envelope; a past timestamp is the
    // mint's own expiry report.
    let envelope = r#"{"kind":"github_app_installation","token":"ghs_review","actor":"taisan-review[bot]","permissions":{"contents":"write"},"expires_at":1}"#;
    let mut probe = GithubProbe::new(
        remote,
        Box::new(EnvProviders::with("TAISAN_REVIEW_CRED", envelope)),
        DECLARED,
    );

    let observation = probe
        .read_capabilities(&reviewer_bot_read(Some("env:TAISAN_REVIEW_CRED")))
        .unwrap();
    assert!(
        observation
            .statuses
            .iter()
            .all(|s| s.grant == CapabilityGrant::Unknown),
        "an expired installation credential proves no grants"
    );
}

/// A refreshed mint — a re-minted token carrying a wider assertion —
/// changes the probe's answer at the next read: the slot's value is
/// re-resolved per use, so rotation to a broader installation grant
/// widens the reported grants without any probe state surviving.
#[test]
fn a_refreshed_installation_token_refreshes_the_reported_grants() {
    let mut remote = InMemoryGitHub::new();
    remote.seed_branch(&repository(), "main", "head-1");
    remote.seat_credential("ghs_first", reviewer_bot());
    remote.seat_credential("ghs_second", reviewer_bot());
    let providers = EnvProviders::with(
        "TAISAN_REVIEW_CRED",
        &installation_envelope(
            "ghs_first",
            "taisan-review[bot]",
            r#"{"contents":"read","pull_requests":"read","issues":"read","metadata":"read"}"#,
        ),
    );
    let mut probe = GithubProbe::new(remote, Box::new(providers.clone()), DECLARED);
    let read = reviewer_bot_read(Some("env:TAISAN_REVIEW_CRED"));

    let first = probe.read_capabilities(&read).unwrap();
    assert!(
        first
            .statuses
            .iter()
            .any(|s| s.grant == CapabilityGrant::Denied),
        "the read-only mint denies the write-class capabilities"
    );

    providers.rotate(
        "TAISAN_REVIEW_CRED",
        &installation_envelope(
            "ghs_second",
            "taisan-review[bot]",
            r#"{"contents":"write","pull_requests":"write","issues":"write","metadata":"read"}"#,
        ),
    );
    let second = probe.read_capabilities(&read).unwrap();
    assert!(
        second
            .statuses
            .iter()
            .all(|s| s.grant == CapabilityGrant::Allowed),
        "the refreshed mint's wider assertion is the next read's answer"
    );
}

/// A mint claiming a different app than the token's proven identity
/// is a malformed credential — the grants stay unproven.
#[test]
fn a_mint_actor_disagreeing_with_the_seat_reports_unknown() {
    let mut remote = InMemoryGitHub::new();
    remote.seat_credential("ghs_review", reviewer_bot());
    remote.seed_branch(&repository(), "main", "head-1");
    let mut probe = GithubProbe::new(
        remote,
        Box::new(EnvProviders::with(
            "TAISAN_REVIEW_CRED",
            &installation_envelope(
                "ghs_review",
                "some-other-app[bot]",
                r#"{"contents":"write","pull_requests":"write"}"#,
            ),
        )),
        DECLARED,
    );

    let observation = probe
        .read_capabilities(&reviewer_bot_read(Some("env:TAISAN_REVIEW_CRED")))
        .unwrap();
    assert!(
        observation
            .statuses
            .iter()
            .all(|s| s.grant == CapabilityGrant::Unknown),
        "a mint claim disagreeing with the proven actor proves nothing"
    );
}
