//! The `ProbePort` implementation over the GitHub transport (#321):
//! the honest identity and permission reads `report_capabilities`
//! performs, exposed per bound role so the reviewer preflight and
//! `check --probe` can ask the same questions before any effect.
//!
//! Every answer is proven, never configured: the identity read is the
//! transport's own `user` answer under the role's credential slot —
//! `default` (or an absent slot) means the ambient login — and the
//! grant axis reads repository permission bits under that same
//! credential only when it provably authenticates as the bound actor.
//! A slot that cannot resolve, a credential acting as a foreign
//! identity, or a permission read the host fails all report
//! `unknown`: unconfirmed is never granted.
//!
//! The proven context is the transport's, not the caller's: the
//! reported host instance is the transport's configured host (never
//! the request's spelling), and a pinned repository is reported only
//! after the credential's own repository read proves it reachable.

use std::collections::BTreeMap;

use workloop_core::identity::{
    CredentialRef, HostActorId, HostActorRef, HostCapability, HostInstanceId, RepositoryId,
    RepositoryRef, canonical_host_instance,
};
use workloop_core::ports::{
    CapabilityGrant, CapabilityObservation, CapabilityRead, CapabilityStatus, CapabilitySupport,
    IdentityRead, ObservedIdentity, ProbePort,
};

use crate::adapter::capability_needs_write;
use crate::api::{GitHubApi, RepositoryPermissions};
use crate::credential::{CredentialProviders, ResolvedCredential, resolve_credential};

/// Which credential a read runs under: the named slot resolved through
/// the providers, the `default`/absent slot's ambient identity, or a
/// named slot that failed to resolve. `Unresolvable` is its own case —
/// a slot that cannot resolve proves nothing, and collapsing it into
/// ambient would read the ambient login's grants as the bound slot's:
/// unproven never authorizes.
enum SlotResolution {
    Ambient,
    Resolved(ResolvedCredential),
    Unresolvable,
}

/// The operation vocabulary a GitHub host answers for: every
/// canonical [`HostCapability`] name maps to a real GitHub platform
/// operation (the vocabulary is GitHub-shaped), so the bound host
/// supports them all. This is the `declared` surface the production
/// wirings pass — the host-level support axis the reviewer preflight
/// and `check --probe` ask about, deliberately not
/// `GitHubAdapter::declared_capabilities()`: that set is the adapter's
/// `attempt` intent-admission surface, a narrower implementation
/// detail — intents outside it settle `unsupported` on their own
/// recorded path, independent of what the host can do. Keep in sync
/// with [`HostCapability`].
pub const GITHUB_HOST_CAPABILITIES: &[&str] = &[
    "repository_read",
    "repository_read_metadata",
    "pull_read",
    "push_ref",
    "branch_read",
    "change_request_create",
    "change_request_update",
    "change_request_read",
    "change_request_list",
    "review_read",
    "review_findings_read",
    "comment_write",
    "comment_read",
    "thread_resolve",
    "thread_reply",
    "issue_read",
    "issue_list",
    "checks_read",
    "checks_write",
    "inline_comment",
    "review_feedback",
    "approve",
    "request_changes",
    "mark_ready",
];

/// A `ProbePort` over a [`GitHubApi`] transport plus the credential
/// providers the role bindings' `credential_ref` slots resolve
/// through. The probe holds no configuration: each read pins role,
/// actor, host, repository, and credential slot itself, so a probe
/// answer can never drift off the binding it was asked about. The
/// `declared` set is the bound host's operation vocabulary — the
/// capabilities the host can perform — so `supported` answers the
/// host-level question while the grant axis answers the credential's.
pub struct GithubProbe<C: GitHubApi> {
    client: C,
    providers: Box<dyn CredentialProviders + Send>,
    declared: &'static [&'static str],
}

impl<C: GitHubApi> GithubProbe<C> {
    pub fn new(
        client: C,
        providers: Box<dyn CredentialProviders + Send>,
        declared: &'static [&'static str],
    ) -> Self {
        Self {
            client,
            providers,
            declared,
        }
    }

    /// Resolve the role's credential slot. `None` and the `default`
    /// slot mean the transport's ambient identity; a named slot either
    /// resolves or the read refuses to proceed — a failed named
    /// resolution is never an ambient fallback.
    fn resolve_slot(&self, credential_ref: Option<&str>) -> SlotResolution {
        match credential_ref {
            None | Some("default") => SlotResolution::Ambient,
            Some(reference) => match CredentialRef::new(reference)
                .ok()
                .and_then(|reference| resolve_credential(Some(&reference), &*self.providers).ok())
            {
                Some(credential) => SlotResolution::Resolved(credential),
                None => SlotResolution::Unresolvable,
            },
        }
    }

    /// The actor the role's credential slot provably acts as, and the
    /// credential the pinned-context reads run under. A named slot
    /// authenticates its resolved value — `gh api user` under that
    /// token, never the bound credential; the ambient slot pairs the
    /// transport's own login with the transport's configured host —
    /// the request's host spelling is never evidence.
    fn proven_actor(
        &mut self,
        credential_ref: Option<&str>,
    ) -> Result<(HostActorRef, Option<ResolvedCredential>), String> {
        match self.resolve_slot(credential_ref) {
            SlotResolution::Resolved(credential) => {
                let actor = self
                    .client
                    .authenticate(&credential)
                    .map_err(|error| error.code().to_string())?;
                Ok((actor, Some(credential)))
            }
            SlotResolution::Ambient => {
                self.client.set_credential(None);
                match self.client.viewer() {
                    Ok(Some(login)) => {
                        let actor = HostActorId::new(login)
                            .map_err(|_| "the host reports an unparseable identity".to_string())?;
                        Ok((
                            HostActorRef {
                                host: self.client.configured_host_instance(),
                                actor,
                            },
                            None,
                        ))
                    }
                    Ok(None) => Err("the transport cannot prove an ambient identity".to_string()),
                    Err(error) => Err(format!("{error:?}")),
                }
            }
            SlotResolution::Unresolvable => {
                Err("the bound credential slot does not resolve".to_string())
            }
        }
    }

    /// The bound actor's repository permission bits, read under the
    /// role's credential — `None` when any link in the proof chain
    /// fails: the slot does not resolve, the credential authenticates
    /// as a foreign identity, or the host cannot answer the read.
    /// `None` maps to `unknown` grants, never a guessed permission.
    fn proven_permissions(
        &mut self,
        read: &CapabilityRead,
        repository: &RepositoryRef,
    ) -> Option<RepositoryPermissions> {
        // `read.host_instance` arrives in whatever spelling the caller
        // holds — a raw endpoint such as `https://api.github.com`, or
        // an already-canonical id — while the transport reports the
        // canonical host. Compare on the canonical side so a correct
        // credential is never read as a foreign identity.
        let bound = HostActorRef {
            host: HostInstanceId::new(canonical_host_instance(&read.host_instance)).ok()?,
            actor: HostActorId::new(read.actor.clone()).ok()?,
        };
        match self.resolve_slot(read.credential_ref.as_deref()) {
            SlotResolution::Resolved(credential) => {
                let proven = self.client.authenticate(&credential).ok()?;
                if proven != bound {
                    return None;
                }
                self.client.set_credential(Some(credential));
                self.client.read_permissions(repository).ok()
            }
            SlotResolution::Ambient => {
                self.client.set_credential(None);
                let login = self.client.viewer().ok().flatten()?;
                let proven = HostActorRef {
                    host: self.client.configured_host_instance(),
                    actor: HostActorId::new(login).ok()?,
                };
                if proven != bound {
                    return None;
                }
                self.client.read_permissions(repository).ok()
            }
            SlotResolution::Unresolvable => None,
        }
    }
}

/// A `ProbePort` that routes each read to the probe answering for the
/// read's canonical host instance — one entry per bound host the
/// installation declares. A read pinned to a host no probe serves
/// answers `unknown` (identity read) or all-`unknown` statuses
/// (capability read): the request's pinned host is never evidence, and
/// an unproven context never authorizes.
pub struct HostRoutingProbe {
    probes: BTreeMap<String, Box<dyn ProbePort + Send>>,
}

impl HostRoutingProbe {
    /// One probe per canonical host instance id.
    pub fn new(probes: BTreeMap<String, Box<dyn ProbePort + Send>>) -> Self {
        Self { probes }
    }

    /// An empty routing probe answers everything `unknown` — the
    /// fail-closed composition root for a host set with no backends.
    pub fn empty() -> Self {
        Self {
            probes: BTreeMap::new(),
        }
    }

    fn for_read(&mut self, host_instance: &str) -> Option<&mut Box<dyn ProbePort + Send>> {
        self.probes.get_mut(&canonical_host_instance(host_instance))
    }
}

impl ProbePort for HostRoutingProbe {
    fn read_actor_identity(&mut self, read: &IdentityRead) -> Result<ObservedIdentity, String> {
        match self.for_read(&read.host_instance) {
            Some(probe) => probe.read_actor_identity(read),
            None => Err(format!(
                "no probe serves host instance '{}'",
                canonical_host_instance(&read.host_instance)
            )),
        }
    }

    fn read_capabilities(
        &mut self,
        read: &CapabilityRead,
    ) -> Result<CapabilityObservation, String> {
        match self.for_read(&read.host_instance) {
            Some(probe) => probe.read_capabilities(read),
            None => Ok(CapabilityObservation {
                statuses: read
                    .capabilities
                    .iter()
                    .map(|name| CapabilityStatus {
                        capability: name.clone(),
                        support: CapabilitySupport::Unknown,
                        grant: CapabilityGrant::Unknown,
                    })
                    .collect(),
            }),
        }
    }
}

impl<C: GitHubApi> ProbePort for GithubProbe<C> {
    fn read_actor_identity(&mut self, read: &IdentityRead) -> Result<ObservedIdentity, String> {
        let result = (|| {
            let (actor, credential) = self.proven_actor(read.credential_ref.as_deref())?;
            // The pinned repository is reported only after the proven
            // credential's own read confirms it — the request's
            // spelling is a question, never the answer.
            self.client.set_credential(credential);
            if !read.repository.is_empty() {
                let repository = RepositoryRef::new(
                    HostInstanceId::new(canonical_host_instance(&read.host_instance))?,
                    RepositoryId::new(read.repository.clone())?,
                );
                match self.client.read_repository(&repository) {
                    Ok(Some(_)) => {}
                    _ => {
                        return Err(
                            "the pinned repository cannot be read under the proven credential"
                                .to_string(),
                        );
                    }
                }
            }
            Ok(ObservedIdentity {
                login: actor.actor.as_str().to_string(),
                host_instance: actor.host.as_str().to_string(),
                repository: read.repository.clone(),
            })
        })();
        // The probe's credential must not leak into whatever uses this
        // transport next: reads after this one run under the ambient
        // identity, exactly as before the probe.
        self.client.set_credential(None);
        result
    }

    fn read_capabilities(
        &mut self,
        read: &CapabilityRead,
    ) -> Result<CapabilityObservation, String> {
        let repository = RepositoryRef::new(
            HostInstanceId::new(canonical_host_instance(&read.host_instance))?,
            RepositoryId::new(read.repository.clone())?,
        );
        let permissions = self.proven_permissions(read, &repository);
        // The probe's credential must not leak into whatever uses this
        // transport next: reads after this one run under the ambient
        // identity, exactly as before the probe.
        self.client.set_credential(None);
        let statuses = read
            .capabilities
            .iter()
            .map(|name| {
                let capability = HostCapability::from_name(name);
                CapabilityStatus {
                    capability: name.clone(),
                    // The support axis is the bound host's operation
                    // vocabulary: a recognized name the host does not
                    // serve is `unsupported` (a definitive no, never
                    // a silent pass), and a name outside the closed
                    // capability vocabulary stays `unknown`.
                    support: match capability {
                        Some(capability)
                            if self
                                .declared
                                .iter()
                                .any(|d| HostCapability::from_name(d) == Some(capability)) =>
                        {
                            CapabilitySupport::Supported
                        }
                        Some(_) => CapabilitySupport::Unsupported,
                        None => CapabilitySupport::Unknown,
                    },
                    grant: match (capability, permissions) {
                        (Some(capability), Some(permissions)) => {
                            let granted = if capability_needs_write(&capability) {
                                permissions.push
                            } else {
                                permissions.pull
                            };
                            if granted {
                                CapabilityGrant::Allowed
                            } else {
                                CapabilityGrant::Denied
                            }
                        }
                        _ => CapabilityGrant::Unknown,
                    },
                }
            })
            .collect();
        Ok(CapabilityObservation { statuses })
    }
}
