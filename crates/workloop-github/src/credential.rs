//! Credential resolution at the adapter boundary
//! (`docs/installation-config.md`): a `credential_ref` names a slot,
//! never a secret; the adapter resolves it to a live value at use time
//! and authenticates it against the actor the binding authorized.
//!
//! The failure classes are typed: `credential.missing` (the role
//! binding defines no slot), `credential.unresolvable` (the provider
//! failed — an unset variable, an unreadable or wrongly-permissioned
//! file, a nonzero command, a malformed reference, or a credential the
//! host does not recognize), `credential.expired` (the provider or the
//! host reports expiry), and `credential.actor_mismatch` (the resolved
//! value authenticates as a different actor than the binding
//! authorized). A secret value can never appear in a failure message.
//!
//! Secret hygiene is structural: the resolved value is held only in
//! [`ResolvedCredential`], whose `Debug`/`Display` redact. It never
//! enters argv, logs, exported environment variables, persisted
//! intents, or evidence.

use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;

use workloop_core::credential::CredentialProvider;
use workloop_core::identity::{ActorRole, CredentialRef, HostActorId, HostActorRef};

/// A bounded tail of provider output kept in a failure reason — a noisy
/// provider cannot flood diagnostics.
const STDERR_BOUND: usize = 160;

/// The largest resolved value an app-installation envelope may occupy —
/// the assertion carries a token plus a small permission map; anything
/// past this bound is not the mint's shape.
const MAX_ENVELOPE_BYTES: usize = 16 * 1024;

/// The permission-domain count a minted assertion may carry — GitHub's
/// repository permission vocabulary is a closed set of a few dozen
/// names, so a runaway map is a malformed claim, not a credential.
const MAX_ASSERTION_DOMAINS: usize = 128;

/// A GitHub repository-permission level as the App permission
/// vocabulary names it. Ordered: `read < write < admin` — a grant
/// satisfies any requirement at or below its level.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum AccessLevel {
    Read,
    Write,
    Admin,
}

impl AccessLevel {
    fn parse(value: &str) -> Option<Self> {
        match value {
            "read" => Some(Self::Read),
            "write" => Some(Self::Write),
            "admin" => Some(Self::Admin),
            _ => None,
        }
    }
}

/// The mint's claim about the installation token it emitted — carried
/// beside the secret inside [`ResolvedCredential`], never onto the wire
/// or into logs (#836). An installation access token cannot
/// introspect itself on REST (`/user` refuses it, the repository
/// `permissions` object reports only collaborator bits), so the only
/// no-side-effect grant evidence is what the mint observed when it
/// exchanged the App JWT for the token — `access_tokens`'s own
/// `permissions` answer is the token's effective grant set as the host
/// minted it.
///
/// The trust relationship is stated plainly: the provider's stdout is
/// already trusted secret material — a provider that could forge the
/// assertion could mint an arbitrary token, so the claim adds no new
/// trusted surface. What the claim is *not* trusted for is identity
/// and scope: the probe proves the actor live (the GraphQL `viewer`
/// login, which answers `<app-slug>[bot]` for installation tokens)
/// and proves repository scope by reading the pinned repository under
/// the token, and a claim that disagrees with the proven actor is a
/// malformed credential, never a believed one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstallationAssertion {
    /// The actor the mint claims the token authenticates as —
    /// `<app-slug>[bot]` by GitHub's convention. Cross-checked against
    /// the proven identity at authentication; disagreement is
    /// `credential.unresolvable`.
    pub actor: String,
    /// The token's effective permission domains as the mint observed
    /// them, `domain → level`.
    pub permissions: BTreeMap<String, AccessLevel>,
    /// The mint-reported token expiry, unix seconds — a floor the
    /// transport checks before spending an API call; the live read
    /// remains authoritative past it.
    pub expires_at_unix: Option<i64>,
}

/// The typed credential failure classes. `code()` is the stable
/// `credential.*` token diagnostics and reports carry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CredentialError {
    /// `credential.missing` — the credential slot is undefined: the
    /// role binding carries no reference to resolve.
    Missing { detail: String },
    /// `credential.unresolvable` — the provider or the host denied or
    /// failed the resolution: unset variable, unreadable file, nonzero
    /// command, malformed reference, unrecognized credential.
    Unresolvable { detail: String },
    /// `credential.expired` — the provider or host reports the resolved
    /// credential as expired.
    Expired { detail: String },
    /// `credential.actor_mismatch` — the resolved credential
    /// authenticates as a different actor than the binding authorized.
    ActorMismatch {
        bound: HostActorRef,
        authenticated: HostActorRef,
    },
}

impl CredentialError {
    /// The stable failure-class token.
    pub fn code(&self) -> &'static str {
        match self {
            Self::Missing { .. } => "credential.missing",
            Self::Unresolvable { .. } => "credential.unresolvable",
            Self::Expired { .. } => "credential.expired",
            Self::ActorMismatch { .. } => "credential.actor_mismatch",
        }
    }

    /// The outbox hold code a refused attempt records (#321): an
    /// `ActorMismatch` against a review-lane binding (`review` or
    /// `discussion` — the dedicated reviewer identities) names
    /// `reviewer_actor_mismatch`, since review effects publish only
    /// under that identity; every other lane keeps the generic
    /// `credential.*` class.
    pub fn blocked_code(&self, role: ActorRole) -> &'static str {
        match self {
            Self::ActorMismatch { .. }
                if matches!(role, ActorRole::Review | ActorRole::Discussion) =>
            {
                "reviewer_actor_mismatch"
            }
            _ => self.code(),
        }
    }

    pub fn missing(detail: impl Into<String>) -> Self {
        Self::Missing {
            detail: detail.into(),
        }
    }

    pub fn unresolvable(detail: impl Into<String>) -> Self {
        Self::Unresolvable {
            detail: detail.into(),
        }
    }

    pub fn expired(detail: impl Into<String>) -> Self {
        Self::Expired {
            detail: detail.into(),
        }
    }
}

impl fmt::Display for CredentialError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing { detail } | Self::Unresolvable { detail } | Self::Expired { detail } => {
                write!(f, "{}: {detail}", self.code())
            }
            Self::ActorMismatch {
                bound,
                authenticated,
            } => write!(
                f,
                "{}: resolved credential authenticates as {}/{}, \
                 not the bound actor {}/{}",
                self.code(),
                authenticated.host,
                authenticated.actor,
                bound.host,
                bound.actor
            ),
        }
    }
}

impl std::error::Error for CredentialError {}

/// A resolved secret value plus, for GitHub App installation tokens,
/// the mint's grant assertion. `Debug` and `Display` redact; the value
/// leaves this type only through [`ResolvedCredential::expose`], which
/// adapter-internal authentication machinery uses — the value is never
/// persisted, logged, placed on argv, embedded in intents or receipts,
/// or exported in evidence. `expose` answers the bare token even for
/// an envelope resolution: the assertion never rides an
/// `Authorization` header.
#[derive(Clone)]
pub struct ResolvedCredential {
    secret: String,
    installation: Option<InstallationAssertion>,
}

impl ResolvedCredential {
    /// A bare-token resolution — every credential class that is not a
    /// minted app installation.
    fn token(secret: String) -> Self {
        Self {
            secret,
            installation: None,
        }
    }

    /// An installation-token resolution carrying the mint's assertion.
    fn installation_token(secret: String, assertion: InstallationAssertion) -> Self {
        Self {
            secret,
            installation: Some(assertion),
        }
    }

    /// The live secret, for the adapter's own authentication calls.
    /// Callers must not persist, log, or display the returned value.
    pub fn expose(&self) -> &str {
        &self.secret
    }

    /// The mint's assertion when the resolved value is a minted
    /// app-installation envelope; `None` for bare tokens.
    pub fn installation_assertion(&self) -> Option<&InstallationAssertion> {
        self.installation.as_ref()
    }

    /// Whether the resolved value is an App installation credential —
    /// the mint's assertion says so, or the bare token carries the
    /// `ghs_` installation-token prefix. The prefix is a routing hint
    /// only: the API still has to prove the credential before it
    /// authorizes anything.
    pub fn is_installation_credential(&self) -> bool {
        self.installation.is_some() || self.secret.starts_with("ghs_")
    }
}

impl fmt::Debug for ResolvedCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

impl fmt::Display for ResolvedCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

/// The provider reads resolution dispatches on. `file` and `command`
/// have real implementations in [`read_credential_file`] and
/// [`run_credential_command`]; `env` reads whichever environment view
/// the adapter holds, which lets a fixture seat values in memory
/// without mutating the process environment.
pub trait CredentialProviders {
    /// Read one environment variable's value.
    fn env(&self, name: &str) -> Result<String, CredentialError>;
    /// Read a `file:` credential's exact bytes after the ownership and
    /// mode checks the provider demands.
    fn file(&self, path: &Path) -> Result<Vec<u8>, CredentialError>;
    /// Run a `command:` credential read and capture stdout.
    fn command(&self, argv: &[String]) -> Result<String, CredentialError>;
}

/// The adapter process's real providers: the process environment,
/// the filesystem, and child processes.
pub struct OsProviders;

impl CredentialProviders for OsProviders {
    fn env(&self, name: &str) -> Result<String, CredentialError> {
        std::env::var(name)
            .map_err(|_| CredentialError::unresolvable(format!("env: variable {name} is unset")))
    }

    fn file(&self, path: &Path) -> Result<Vec<u8>, CredentialError> {
        read_credential_file(path)
    }

    fn command(&self, argv: &[String]) -> Result<String, CredentialError> {
        run_credential_command(argv)
    }
}

/// Read a `file:` credential's exact bytes. The file must be a regular
/// file owned by the current user with owner-only permissions — `0600`
/// or stricter (e.g. `0400`), never group- or world-readable. Symlinks
/// are resolved and the target rechecked: `std::fs::metadata` follows
/// links, so ownership and mode below are the target's, checked before
/// any byte is read. A permission failure is `credential.unresolvable`,
/// never a weaker read.
#[cfg(unix)]
pub fn read_credential_file(path: &Path) -> Result<Vec<u8>, CredentialError> {
    use std::os::unix::fs::MetadataExt;
    let metadata = std::fs::metadata(path).map_err(|e| {
        CredentialError::unresolvable(format!("file: {} cannot be stat'ed: {e}", path.display()))
    })?;
    if !metadata.is_file() {
        return Err(CredentialError::unresolvable(format!(
            "file: {} is not a regular file",
            path.display()
        )));
    }
    if metadata.uid() != unsafe { libc::geteuid() } {
        return Err(CredentialError::unresolvable(format!(
            "file: {} must be owned by the current user",
            path.display()
        )));
    }
    let mode = metadata.mode() & 0o777;
    if mode & 0o077 != 0 {
        return Err(CredentialError::unresolvable(format!(
            "file: {} mode {mode:03o} grants group/other access — \
             owner-only permissions (0600 or stricter) are required",
            path.display()
        )));
    }
    std::fs::read(path).map_err(|e| {
        CredentialError::unresolvable(format!("file: {} cannot be read: {e}", path.display()))
    })
}

/// `file:` providers require the POSIX ownership/mode checks this
/// platform lacks; the ref fails closed rather than degrading to an
/// unchecked read.
#[cfg(not(unix))]
pub fn read_credential_file(path: &Path) -> Result<Vec<u8>, CredentialError> {
    let _ = path;
    Err(CredentialError::unresolvable(
        "file: provider is unsupported on this platform — \
         the ownership and mode checks it requires are POSIX",
    ))
}

/// Run a `command:` credential read: argv executes directly with no
/// shell, stdout is captured, and the exit code plus bounded stderr
/// bound the failure reason. The resolved value travels on stdout —
/// it is never an argv entry or an exported environment variable.
pub fn run_credential_command(argv: &[String]) -> Result<String, CredentialError> {
    let Some((program, args)) = argv.split_first() else {
        return Err(CredentialError::unresolvable(
            "command: requires a non-empty argv",
        ));
    };
    let output = std::process::Command::new(program)
        .args(args)
        .output()
        .map_err(|e| {
            CredentialError::unresolvable(format!("command: cannot spawn {program}: {e}"))
        })?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stderr: String = stderr.chars().take(STDERR_BOUND).collect();
        return Err(CredentialError::unresolvable(format!(
            "command: {program} exited with {}: {}",
            output.status,
            stderr.trim_end()
        )));
    }
    let text = String::from_utf8(output.stdout)
        .map_err(|_| CredentialError::unresolvable("command: stdout is not UTF-8"))?;
    Ok(text.trim_end_matches(['\r', '\n']).to_string())
}

/// Resolve one role's credential slot to a live secret. `None` models
/// the undefined slot — `credential.missing`; every provider-level
/// failure is `credential.unresolvable`. An empty resolved value is
/// unresolvable: an empty credential cannot authenticate anything.
pub fn resolve_credential(
    reference: Option<&CredentialRef>,
    providers: &dyn CredentialProviders,
) -> Result<ResolvedCredential, CredentialError> {
    let Some(reference) = reference else {
        return Err(CredentialError::missing(
            "the role binding defines no credential slot",
        ));
    };
    let provider = CredentialProvider::parse(reference)
        .map_err(|rule| CredentialError::unresolvable(format!("malformed reference: {rule}")))?;
    let kind = provider.kind();
    let raw = match provider {
        CredentialProvider::Env { name } => providers.env(&name)?,
        CredentialProvider::File { path } => {
            let bytes = providers.file(&path)?;
            String::from_utf8(bytes).map_err(|_| {
                CredentialError::unresolvable("file: credential content is not UTF-8")
            })?
        }
        CredentialProvider::Command { argv } => providers.command(&argv)?,
    };
    // Whitespace is never part of a credential value: providers
    // conventionally terminate their output — an editor-written token
    // file, `echo`-style command output — so a trailing run is
    // trimmed at the boundary. Whitespace surviving the trim is not
    // repaired into shape: the value rides `Authorization` headers
    // where an embedded space or newline corrupts the request, so the
    // resolution fails honestly as unresolvable.
    let value = raw.trim_end();
    if value.is_empty() {
        return Err(CredentialError::unresolvable(format!(
            "{kind}: resolved to an empty value"
        )));
    }
    if value.trim_start().starts_with('{') {
        return parse_installation_envelope(value.trim(), kind);
    }
    if value.chars().any(char::is_whitespace) {
        return Err(CredentialError::unresolvable(format!(
            "{kind}: resolved value contains whitespace"
        )));
    }
    Ok(ResolvedCredential::token(value.to_string()))
}

/// The minted-envelope credential form (#836): a `command:`/`env:`/
/// `file:` provider may answer a single JSON object instead of a bare
/// token when the slot mints a GitHub App installation access token —
/// the token alone cannot answer the probe's identity or grant
/// questions (REST `/user` refuses it and its permission set is not
/// introspectable), so the mint ships the grant set it observed along
/// with the secret:
///
/// ```json
/// {"kind":"github_app_installation","token":"ghs_…",
///  "actor":"<app-slug>[bot]","permissions":{"pull_requests":"write",…},
///  "expires_at":<unix-seconds>}
/// ```
///
/// `kind` must name the installation class exactly — any other object
/// is an unrecognized credential form, `credential.unresolvable`.
/// `token` obeys the bare-token rules; `actor` must be a
/// `[bot]`-suffixed actor (the form installation identities take);
/// `permissions` maps a bounded set of domain names to
/// `read`/`write`/`admin`; `expires_at` is an optional unix-seconds
/// floor. An envelope that fails any of this is not repaired into a
/// bare token — it claims the envelope form and fails honestly.
fn parse_installation_envelope(
    value: &str,
    kind: &str,
) -> Result<ResolvedCredential, CredentialError> {
    if value.len() > MAX_ENVELOPE_BYTES {
        return Err(CredentialError::unresolvable(format!(
            "{kind}: resolved value exceeds the credential envelope bound"
        )));
    }
    let malformed = || {
        CredentialError::unresolvable(format!(
            "{kind}: resolved value is not a recognized credential form"
        ))
    };
    let parsed: serde_json::Value = serde_json::from_str(value).map_err(|_| malformed())?;
    if parsed.get("kind").and_then(|v| v.as_str()) != Some("github_app_installation") {
        return Err(malformed());
    }
    let token = parsed
        .get("token")
        .and_then(|v| v.as_str())
        .ok_or_else(malformed)?;
    if token.is_empty() || token.chars().any(char::is_whitespace) {
        return Err(malformed());
    }
    let actor = parsed
        .get("actor")
        .and_then(|v| v.as_str())
        .ok_or_else(malformed)?;
    // The claimed actor is checked for shape only — the proven actor
    // the transport reads is what binds; a claim that fails to parse
    // or lacks the `[bot]` suffix is not an installation identity.
    if !actor.ends_with("[bot]") || HostActorId::new(actor).is_err() {
        return Err(malformed());
    }
    let permissions = parsed
        .get("permissions")
        .and_then(|v| v.as_object())
        .ok_or_else(malformed)?;
    if permissions.len() > MAX_ASSERTION_DOMAINS {
        return Err(malformed());
    }
    let mut granted = BTreeMap::new();
    for (domain, level) in permissions {
        let valid_domain = !domain.is_empty()
            && domain.len() <= 64
            && domain
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
        if !valid_domain {
            return Err(malformed());
        }
        let level = level
            .as_str()
            .and_then(AccessLevel::parse)
            .ok_or_else(malformed)?;
        granted.insert(domain.clone(), level);
    }
    let expires_at_unix = match parsed.get("expires_at") {
        None | Some(serde_json::Value::Null) => None,
        Some(v) => Some(v.as_i64().ok_or_else(malformed)?),
    };
    Ok(ResolvedCredential::installation_token(
        token.to_string(),
        InstallationAssertion {
            actor: actor.to_string(),
            permissions: granted,
            expires_at_unix,
        },
    ))
}

/// Resolve a role's credential slot and bind it to the authorized
/// actor: the adapter's `authenticate` answers which host actor the
/// live value acts as, and a different identity is
/// `credential.actor_mismatch` — the renewed-or-replaced credential
/// never re-binds work authorized under the original actor.
pub fn bind_credential(
    reference: Option<&CredentialRef>,
    bound_actor: &HostActorRef,
    providers: &dyn CredentialProviders,
    authenticate: &dyn Fn(&ResolvedCredential) -> Result<HostActorRef, CredentialError>,
) -> Result<HostActorRef, CredentialError> {
    let resolved = resolve_credential(reference, providers)?;
    let authenticated = authenticate(&resolved)?;
    if authenticated != *bound_actor {
        return Err(CredentialError::ActorMismatch {
            bound: bound_actor.clone(),
            authenticated,
        });
    }
    Ok(authenticated)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Seats {
        env: std::collections::BTreeMap<String, String>,
    }

    impl CredentialProviders for Seats {
        fn env(&self, name: &str) -> Result<String, CredentialError> {
            self.env
                .get(name)
                .cloned()
                .ok_or_else(|| CredentialError::unresolvable("env: variable is unset"))
        }
        fn file(&self, path: &Path) -> Result<Vec<u8>, CredentialError> {
            read_credential_file(path)
        }
        fn command(&self, argv: &[String]) -> Result<String, CredentialError> {
            run_credential_command(argv)
        }
    }

    /// The redacted forms are the only display a resolved value has:
    /// `Debug`/`Display` never carry the secret.
    #[test]
    fn resolved_credentials_redact_every_display() {
        let providers = Seats {
            env: [("TAISAN_TOK".into(), "s3ntinel-value".into())]
                .into_iter()
                .collect(),
        };
        let reference = CredentialRef::trusted("env:TAISAN_TOK");
        let resolved = resolve_credential(Some(&reference), &providers).unwrap();
        assert_eq!(resolved.expose(), "s3ntinel-value");
        assert_eq!(format!("{resolved}"), "<redacted>");
        assert_eq!(format!("{resolved:?}"), "<redacted>");
        assert!(!resolved.is_installation_credential());
    }

    fn resolve_env(value: &str) -> Result<ResolvedCredential, CredentialError> {
        let providers = Seats {
            env: [("TAISAN_TOK".into(), value.to_string())]
                .into_iter()
                .collect(),
        };
        let reference = CredentialRef::trusted("env:TAISAN_TOK");
        resolve_credential(Some(&reference), &providers)
    }

    /// A minted envelope resolves to the token as the secret plus the
    /// mint's assertion — `expose` answers the bare token, never the
    /// JSON.
    #[test]
    fn an_installation_envelope_resolves_to_token_plus_assertion() {
        let resolved = resolve_env(
            r#"{"kind":"github_app_installation","token":"ghs_live-token",
               "actor":"taisan-review[bot]",
               "permissions":{"contents":"write","pull_requests":"write","metadata":"read"},
               "expires_at":1893456000}"#,
        )
        .unwrap();
        assert_eq!(resolved.expose(), "ghs_live-token");
        assert!(resolved.is_installation_credential());
        let assertion = resolved.installation_assertion().unwrap();
        assert_eq!(assertion.actor, "taisan-review[bot]");
        assert_eq!(
            assertion.permissions.get("pull_requests"),
            Some(&AccessLevel::Write)
        );
        assert_eq!(assertion.expires_at_unix, Some(1893456000));
    }

    /// A bare `ghs_` token carries no assertion but still routes as an
    /// installation credential — the prefix is the class hint the
    /// transport then proves.
    #[test]
    fn a_bare_installation_token_carries_no_assertion() {
        let resolved = resolve_env("ghs_bare-token").unwrap();
        assert_eq!(resolved.expose(), "ghs_bare-token");
        assert!(resolved.is_installation_credential());
        assert!(resolved.installation_assertion().is_none());
    }

    /// A `{`-led value claims the envelope form: unknown kinds, broken
    /// JSON, missing members, and invalid fields are all
    /// `credential.unresolvable` — never repaired into a bare token.
    #[test]
    fn a_malformed_envelope_fails_closed() {
        for value in [
            r#"{"kind":"oauth","token":"gho_x","actor":"a[bot]","permissions":{}}"#,
            r#"{"kind":"github_app_installation"}"#,
            r#"{"kind":"github_app_installation","token":"ghs_x"}"#,
            r#"{"kind":"github_app_installation","token":"ghs has space","actor":"a[bot]","permissions":{}}"#,
            r#"{"kind":"github_app_installation","token":"ghs_x","actor":"plain-user","permissions":{}}"#,
            r#"{"kind":"github_app_installation","token":"ghs_x","actor":"a[bot]","permissions":{"pull_requests":"execute"}}"#,
            r#"{"kind":"github_app_installation","token":"ghs_x","actor":"a[bot]","permissions":{"Bad Domain":"read"}}"#,
            r#"{"kind":"github_app_installation","token":"ghs_x","actor":"a[bot]","permissions":{},"expires_at":"soon"}"#,
            "{not json",
        ] {
            let outcome = resolve_env(value);
            assert!(
                matches!(outcome, Err(CredentialError::Unresolvable { .. })),
                "{value} must resolve unresolvable, got {outcome:?}"
            );
        }
    }
}
