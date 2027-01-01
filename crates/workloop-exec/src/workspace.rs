use std::collections::BTreeMap;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use workloop_core::domain::*;
use workloop_core::identity::RepositoryRef;
use workloop_core::ports::WorkerEnv;
use workloop_core::store::{Store, StoreError, TxView};
use workloop_core::worker_v2::{FixOrigin, TaskBody, WorkerRequestV2};

use crate::bounded::{self, ExchangeBounds, ExchangeError};
use crate::handoff::{self, HandoffLayout};
use crate::isolation;
use crate::self_effect::{self, SELF_EFFECT_DIR};

#[derive(Debug, Clone)]
pub struct RepositorySource {
    pub repository: RepositoryRef,
    pub path: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedWorkspace {
    pub path: PathBuf,
    pub branch: String,
    pub base: String,
    pub head: String,
    pub request_digest: String,
}

#[derive(Debug)]
pub enum PreparationError {
    Store(StoreError),
    InvalidRequest { detail: String },
    RepositoryMismatch { detail: String },
    MissingBase { detail: String },
    InvalidPredecessor { detail: String },
    ReservationConflict { detail: String },
    ActiveWriter { detail: String },
    WorkspaceConflict { detail: String },
    Io(std::io::Error),
    Git { detail: String },
}

impl std::fmt::Display for PreparationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Store(e) => write!(f, "{e}"),
            Self::InvalidRequest { detail } => write!(f, "invalid request: {detail}"),
            Self::RepositoryMismatch { detail } => {
                write!(f, "repository mismatch: {detail}")
            }
            Self::MissingBase { detail } => write!(f, "missing base: {detail}"),
            Self::InvalidPredecessor { detail } => {
                write!(f, "invalid predecessor: {detail}")
            }
            Self::ReservationConflict { detail } => {
                write!(f, "reservation conflict: {detail}")
            }
            Self::ActiveWriter { detail } => write!(f, "active writer: {detail}"),
            Self::WorkspaceConflict { detail } => {
                write!(f, "workspace conflict: {detail}")
            }
            Self::Io(e) => write!(f, "{e}"),
            Self::Git { detail } => write!(f, "git failure: {detail}"),
        }
    }
}

impl std::error::Error for PreparationError {}

impl From<StoreError> for PreparationError {
    fn from(e: StoreError) -> Self {
        Self::Store(e)
    }
}

impl From<std::io::Error> for PreparationError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

const GIT_TIMEOUT: Duration = Duration::from_secs(120);

/// Wall-clock ceiling for one preparation's source-mirror refresh
/// (#848). Shared across every refresh fetch that preparation runs so
/// an unreachable or slow origin cannot consume more than this bound;
/// `bounded::exchange` terminates the whole process group on expiry.
const SOURCE_REFRESH_TIMEOUT: Duration = Duration::from_secs(30);

/// Ceiling for the local git checks a refresh runs under its mirror
/// lock (`cat-file`, `config --get`, ref probes, `check-ref-format`,
/// `update-ref`): they touch only the local mirror, so a hung git must
/// not hold the lock for the general 120 s git ceiling.
const SOURCE_LOCAL_CHECK_TIMEOUT: Duration = Duration::from_secs(5);

/// Maximum number of local git invocations the Coding base resolution
/// path can run while holding the per-mirror refresh lock (origin
/// probe including the fallback `remote.origin.url` check when
/// `get-url` returns the literal remote name `origin`, target-branch
/// probes, ref-format validation, commit resolution, HEAD alignment
/// and readback). Together with the fetch ceiling it bounds the
/// holder; the unit test pins the wait above it.
#[cfg(test)]
const SOURCE_RESOLVE_LOCAL_CHECKS: u32 = 13;

/// Bounded wait for one mirror's refresh lock. It exceeds the lock
/// holder's worst-case hold time — one 30 s fetch ceiling plus at most
/// `SOURCE_RESOLVE_LOCAL_CHECKS` bounded 5 s local git checks on the
/// resolution path, each invocation also bounded by `bounded::exchange`'s
/// two sequential `DRAIN_GRACE` teardown waits after its deadline
/// ((30 + 2×2) + 13×(5 + 2×2) = 151 s; the missing-object refresh path
/// runs fewer) — so a waiter never times out before a healthy holder
/// finishes and re-checks the fetched object.
const SOURCE_REFRESH_LOCK_WAIT: Duration = Duration::from_secs(160);

/// Rendered byte ceiling for a refresh/import diagnostic's git stderr
/// excerpt (#867), matching the 200-byte probe-detail convention.
const REFRESH_DIAGNOSTIC_EXCERPT_BYTES: usize = 200;

const GIT_BOUNDS: ExchangeBounds = ExchangeBounds {
    max_stdin: 0,
    max_stdout: 4 * 1024 * 1024,
    max_stderr: 16 * 1024,
};

fn git_env() -> WorkerEnv {
    WorkerEnv {
        vars: vec![
            ("PATH".into(), "/usr/bin:/bin".into()),
            ("GIT_CONFIG_NOSYSTEM".into(), "1".into()),
            ("GIT_CONFIG_GLOBAL".into(), "/dev/null".into()),
            ("GIT_TERMINAL_PROMPT".into(), "0".into()),
            ("GIT_ALLOW_PROTOCOL".into(), "file".into()),
            ("GIT_NO_REPLACE_OBJECTS".into(), "1".into()),
            ("GIT_CONFIG_COUNT".into(), "2".into()),
            ("GIT_CONFIG_KEY_0".into(), "credential.helper".into()),
            ("GIT_CONFIG_VALUE_0".into(), String::new()),
            (
                "GIT_CONFIG_KEY_1".into(),
                "uploadpack.allowAnySHA1InWant".into(),
            ),
            ("GIT_CONFIG_VALUE_1".into(), "true".into()),
        ],
    }
}

const GIT_CONFIG_ARGS: &[&str] = &[
    "core.hooksPath=/dev/null",
    "core.fsmonitor=false",
    "credential.helper=",
    "protocol.allow=never",
    "protocol.file.allow=always",
    "core.alternateRefsCommand=/bin/false",
];

/// Client config for a source-mirror refresh fetch (#848): the source
/// mirror is trusted operator configuration, but the refresh still
/// disables hooks/fsmonitor, clears lower-scope credential helpers and
/// pins the operator's `gh auth git-credential` helper, and admits
/// only the local and https transports. Never reused for Worker-side
/// git invocations.
const SOURCE_REFRESH_GIT_CONFIG_ARGS: &[&str] = &[
    "core.hooksPath=/dev/null",
    "core.fsmonitor=false",
    "credential.helper=",
    "credential.helper=!gh auth git-credential",
    "protocol.allow=never",
    "protocol.file.allow=always",
    "protocol.https.allow=always",
    "core.alternateRefsCommand=/bin/false",
    "uploadpack.allowAnySHA1InWant=true",
];

/// Ambient variables a source-mirror refresh may inherit: tool lookup,
/// the operator's gh configuration home, locale, and network/TLS
/// environment. Credential and guard variables (`GH_TOKEN`,
/// `GITHUB_TOKEN`, `TAISAN_*`, role providers) are deliberately absent;
/// `gh auth git-credential` reads the operator's own gh session.
const SOURCE_REFRESH_ENV_PASSTHROUGH: &[&str] = &[
    "PATH",
    "HOME",
    "GH_CONFIG_DIR",
    "XDG_CONFIG_HOME",
    "TMPDIR",
    "LANG",
    "LC_ALL",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "no_proxy",
];

fn source_refresh_env() -> WorkerEnv {
    let mut vars: Vec<(String, String)> = SOURCE_REFRESH_ENV_PASSTHROUGH
        .iter()
        .filter_map(|name| std::env::var(name).ok().map(|v| ((*name).to_string(), v)))
        .collect();
    if !vars.iter().any(|(name, _)| name == "PATH") {
        vars.push(("PATH".into(), "/usr/local/bin:/usr/bin:/bin".to_string()));
    }
    for (key, value) in [
        ("GIT_CONFIG_NOSYSTEM", "1"),
        ("GIT_CONFIG_GLOBAL", "/dev/null"),
        ("GIT_TERMINAL_PROMPT", "0"),
        ("GIT_ALLOW_PROTOCOL", "https:file"),
        ("GIT_NO_REPLACE_OBJECTS", "1"),
    ] {
        vars.push((key.into(), value.into()));
    }
    WorkerEnv { vars }
}

fn bounded_run_with_env(
    argv: &[String],
    cwd: &Path,
    env: &WorkerEnv,
    timeout: Duration,
) -> Result<(String, Option<i32>), PreparationError> {
    let detail = |reason: &str| PreparationError::Git {
        detail: format!("git invocation: {reason}"),
    };
    match bounded::exchange(argv, cwd, env, &[], &GIT_BOUNDS, timeout) {
        Ok(out) => Ok((
            String::from_utf8_lossy(&out.stdout).trim().to_string(),
            out.exit_code,
        )),
        Err(ExchangeError::Exit { exit_code }) => Ok((String::new(), exit_code)),
        Err(ExchangeError::Launch { .. }) => Err(detail("could not launch")),
        Err(ExchangeError::Deadline { .. }) => Err(detail("timed out")),
        Err(ExchangeError::OutputOverflow) => Err(detail("output overflow")),
        Err(ExchangeError::StderrOverflow) => Err(detail("stderr overflow")),
        Err(ExchangeError::Unknown { .. }) => Err(detail("uncertain outcome")),
    }
}

fn bounded_run(
    argv: &[String],
    cwd: &Path,
    timeout: Duration,
) -> Result<(String, Option<i32>), PreparationError> {
    bounded_run_with_env(argv, cwd, &git_env(), timeout)
}

fn git_argv(dir: &Path, config: &[&str], args: &[&str]) -> Vec<String> {
    let mut argv: Vec<String> = vec![
        "git".into(),
        "-C".into(),
        dir.to_string_lossy().into_owned(),
    ];
    for kv in config {
        argv.push("-c".into());
        argv.push((*kv).into());
    }
    argv.extend(args.iter().map(|a| (*a).to_string()));
    argv
}

fn git_run(dir: &Path, args: &[&str]) -> Result<(String, Option<i32>), PreparationError> {
    let argv = git_argv(dir, GIT_CONFIG_ARGS, args);
    bounded_run(&argv, dir, GIT_TIMEOUT)
}

pub(crate) fn git(dir: &Path, args: &[&str]) -> Result<String, PreparationError> {
    let (stdout, code) = git_run(dir, args)?;
    if code != Some(0) {
        return Err(PreparationError::Git {
            detail: format!("git {} failed", args.first().copied().unwrap_or("")),
        });
    }
    Ok(stdout)
}

fn is_ancestor(dir: &Path, base: &str, produced: &str) -> Result<bool, PreparationError> {
    let (_, code) = git_run(dir, &["merge-base", "--is-ancestor", base, produced])?;
    match code {
        Some(0) => Ok(true),
        Some(1) => Ok(false),
        _ => Err(PreparationError::Git {
            detail: "merge-base --is-ancestor failed".into(),
        }),
    }
}

fn is_hex_sha1(s: &str) -> bool {
    s.len() == 40
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn valid_component(s: &str) -> bool {
    !s.is_empty()
        && !s.starts_with('-')
        && !s.starts_with('.')
        && !s.ends_with(".lock")
        && !s.contains("..")
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
}

fn valid_ref_components(s: &str) -> bool {
    !s.is_empty() && !s.starts_with('-') && s.split('/').all(valid_component)
}

/// A target branch name this resolver will interpolate after the
/// literal `refs/heads/` or `refs/remotes/origin/` prefix. It accepts
/// the full git branch grammar a remote branch or adopted binding may
/// carry (`+`, `@`, a `refs/…`-looking component, leading `-`, and
/// other git-valid characters), unlike the stricter wire-identifier
/// predicate, while still refusing shapes git rejects or that cannot
/// name a branch (`HEAD`, empty, leading/trailing `/`, trailing `.`,
/// double slash, `..`, `@{`, control/space/`~^:?*[`, backslash, empty
/// or dot-leading or `.lock` components). Every caller prefixes the
/// branch before passing it to git, so a full-ref-looking or
/// dash-leading component never reaches argv bare.
fn valid_source_branch_name(s: &str) -> bool {
    !s.is_empty()
        && s != "HEAD"
        && !s.starts_with('/')
        && !s.ends_with('/')
        && !s.ends_with('.')
        && !s.contains("//")
        && !s.contains("..")
        && !s.contains("@{")
        && !s
            .chars()
            .any(|c| c.is_control() || matches!(c, ' ' | '~' | '^' | ':' | '?' | '*' | '[' | '\\'))
        && s.split('/').all(|component| {
            !component.is_empty() && !component.starts_with('.') && !component.ends_with(".lock")
        })
}

fn check_ref(dir: &Path, reference: &str) -> Result<(), PreparationError> {
    let (_, code) = source_local_run(dir, &["check-ref-format", reference]).map_err(|_| {
        PreparationError::Git {
            detail: "git check-ref-format failed".into(),
        }
    })?;
    match code {
        Some(0) => Ok(()),
        // `git check-ref-format` exits 1 for an invalid ref name; any
        // other status or missing status is a probe failure.
        Some(1) => Err(PreparationError::InvalidRequest {
            detail: "identifier does not form a valid git ref".into(),
        }),
        _ => Err(PreparationError::Git {
            detail: "git check-ref-format failed".into(),
        }),
    }
}

fn control_area(workspace_root: &Path) -> PathBuf {
    workspace_root.join(".prepare")
}

fn lock_path(control: &Path, work_id: &str) -> PathBuf {
    control.join(format!("{}.lock", isolation::sanitize_key(work_id)))
}

fn receipt_path(control: &Path, work_id: &str) -> PathBuf {
    control.join(format!("{}.receipt.json", isolation::sanitize_key(work_id)))
}

#[derive(Clone)]
struct Receipt {
    request_digest: String,
    work_id: String,
    host: String,
    repository: String,
    branch: String,
    base: String,
    head: String,
}

impl Receipt {
    fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "version": 1,
            "request_digest": self.request_digest,
            "work_id": self.work_id,
            "repository": {"host": self.host, "repository": self.repository},
            "branch": self.branch,
            "base": self.base,
            "head": self.head,
        })
    }

    fn parse(raw: &str) -> Option<Self> {
        let v: serde_json::Value = serde_json::from_str(raw).ok()?;
        let get = |k: &str| v.get(k).and_then(|x| x.as_str()).map(str::to_string);
        let repo = |k: &str| {
            v.get("repository")
                .and_then(|r| r.get(k))
                .and_then(|x| x.as_str())
                .map(str::to_string)
        };
        Some(Self {
            request_digest: get("request_digest")?,
            work_id: get("work_id")?,
            host: repo("host")?,
            repository: repo("repository")?,
            branch: get("branch")?,
            base: get("base")?,
            head: get("head")?,
        })
    }
}

#[derive(Clone, Copy)]
struct ReceiptStamp<'a> {
    authority: &'a workloop_core::provenance::SelfEffectAuthority,
    execution_id: &'a ExecutionId,
    invocation_id: &'a InvocationId,
}

fn write_receipt(
    control: &Path,
    work_id: &str,
    receipt: &Receipt,
    stamp: Option<ReceiptStamp<'_>>,
) -> Result<(), PreparationError> {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let tmp = control.join(format!(
        ".receipt-{}-{}.tmp",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    let bytes = receipt.to_json().to_string().into_bytes();
    {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&tmp)
            .map_err(PreparationError::Io)?;
        f.write_all(&bytes).map_err(PreparationError::Io)?;
        f.sync_all().map_err(PreparationError::Io)?;
    }
    // A stamp only ever binds the receipt bytes durable at the receipt
    // path: drop any stamp naming earlier bytes before the new receipt
    // lands, commit the receipt, then stamp what is on disk. A crash
    // anywhere in this sequence leaves an honest unverifiable hold —
    // never a stamp asserting bytes the disk does not hold.
    let stamp_dir = control.join(SELF_EFFECT_DIR);
    let subject = format!("workspace:ws-{work_id}/receipt");
    self_effect::remove_stamp(&stamp_dir, &subject);
    if let Err(error) = std::fs::rename(&tmp, receipt_path(control, work_id)) {
        let _ = std::fs::remove_file(&tmp);
        return Err(PreparationError::Io(error));
    }
    fsync_dir(control)?;
    if let Some(stamp) = stamp {
        let digest = sha256_hex("self-effect-workspace-receipt-v1", &bytes);
        self_effect::stamp_effect(
            &stamp_dir,
            stamp.authority,
            stamp.execution_id,
            stamp.invocation_id,
            &subject,
            &digest,
        )
        .map_err(|error| PreparationError::Io(std::io::Error::other(error.to_string())))?;
    }
    Ok(())
}

/// Re-stamp a reused receipt whose self-effect marker never landed,
/// does not verify, or binds different bytes — the convergence the
/// commit-then-stamp order cannot reach on a no-write path. A stamp
/// already *verifiably* binding the durable receipt bytes stays — the
/// reuse path only serves this request's own pin, so re-minting what
/// already binds would just churn the same attribution. A stamp that
/// fails verification — wrong key, bad MAC, or an embedded
/// subject/digest that does not name this receipt — is never kept on
/// the strength of a coincidental field match; it is re-stamped under
/// the lane authority.
fn ensure_receipt_stamp(
    control: &Path,
    work_id: &str,
    receipt_bytes: &[u8],
    stamp: Option<ReceiptStamp<'_>>,
) -> Result<(), PreparationError> {
    let Some(stamp) = stamp else { return Ok(()) };
    let stamp_dir = control.join(SELF_EFFECT_DIR);
    let subject = format!("workspace:ws-{work_id}/receipt");
    let digest = sha256_hex("self-effect-workspace-receipt-v1", receipt_bytes);
    let io = |error: self_effect::SelfEffectError| {
        PreparationError::Io(std::io::Error::other(error.to_string()))
    };
    match self_effect::read_stamp(&stamp_dir, &subject).map_err(io)? {
        Some(existing)
            if existing.subject == subject
                && existing.effect_digest == digest
                && stamp.authority.verify_mac(&existing).is_ok() =>
        {
            Ok(())
        }
        _ => self_effect::stamp_effect(
            &stamp_dir,
            stamp.authority,
            stamp.execution_id,
            stamp.invocation_id,
            &subject,
            &digest,
        )
        .map(|_| ())
        .map_err(io),
    }
}

fn rename_noreplace(from: &Path, to: &Path) -> Result<(), PreparationError> {
    #[cfg(target_os = "macos")]
    {
        use std::os::unix::ffi::OsStrExt;
        let src = std::ffi::CString::new(from.as_os_str().as_bytes())
            .map_err(|_| PreparationError::Io(std::io::Error::other("invalid path")))?;
        let dst = std::ffi::CString::new(to.as_os_str().as_bytes())
            .map_err(|_| PreparationError::Io(std::io::Error::other("invalid path")))?;
        let rc = unsafe { libc::renamex_np(src.as_ptr(), dst.as_ptr(), libc::RENAME_EXCL) };
        if rc != 0 {
            let e = std::io::Error::last_os_error();
            return Err(
                if e.kind() == std::io::ErrorKind::AlreadyExists
                    || e.raw_os_error() == Some(libc::EEXIST)
                {
                    PreparationError::WorkspaceConflict {
                        detail: "workspace path appeared during preparation".into(),
                    }
                } else {
                    PreparationError::Io(e)
                },
            );
        }
        Ok(())
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::ffi::OsStrExt;
        let src = std::ffi::CString::new(from.as_os_str().as_bytes())
            .map_err(|_| PreparationError::Io(std::io::Error::other("invalid path")))?;
        let dst = std::ffi::CString::new(to.as_os_str().as_bytes())
            .map_err(|_| PreparationError::Io(std::io::Error::other("invalid path")))?;
        let rc = unsafe {
            libc::renameat2(
                libc::AT_FDCWD,
                src.as_ptr(),
                libc::AT_FDCWD,
                dst.as_ptr(),
                libc::RENAME_NOREPLACE,
            )
        };
        if rc != 0 {
            let e = std::io::Error::last_os_error();
            return Err(if e.raw_os_error() == Some(libc::EEXIST) {
                PreparationError::WorkspaceConflict {
                    detail: "workspace path appeared during preparation".into(),
                }
            } else {
                PreparationError::Io(e)
            });
        }
        Ok(())
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        if to.symlink_metadata().is_ok() {
            return Err(PreparationError::WorkspaceConflict {
                detail: "workspace path appeared during preparation".into(),
            });
        }
        std::fs::rename(from, to).map_err(PreparationError::Io)
    }
}

fn fsync_dir(path: &Path) -> Result<(), PreparationError> {
    std::fs::File::open(path)
        .and_then(|f| f.sync_all())
        .map_err(PreparationError::Io)
}

/// Preserved-workspace bound: each Work keeps at most this many
/// archived trees — enough history to inspect the last few failures,
/// bounded so repeated dirty retries cannot grow `.archive` without
/// limit. The newest entries always win; eviction removes the oldest.
const MAX_PRESERVED_WORKSPACES: usize = 4;

/// The bounded preserved-tree archive for one managed workspace:
/// `<workspace_root>/.archive/ws-<work_id>`. The single derivation
/// the writer (`archive_preserved_tree`), the handoff export reader,
/// and `release_archive` share — a naming change must not strand one
/// side of the contract.
pub fn work_archive_dir(workspace_root: &Path, work_id: &str) -> PathBuf {
    workspace_root
        .join(".archive")
        .join(format!("ws-{work_id}"))
}

/// Move the preserved tree at `<workspace_root>/<workspace_id>` aside
/// as evidence under `.archive/<workspace_id>/`, retaining at most the
/// newest `MAX_PRESERVED_WORKSPACES` entries per Work. A successor
/// request calls this when the live tree no longer matches its pins —
/// the expected state `artifact_recovery` leaves behind — so the retry
/// lane rebuilds at a clean pin instead of refusing. The rename is
/// atomic and same-filesystem (the archive lives under the same
/// workspace root); `rename_noreplace` never clobbers an earlier
/// archive, so a name collision retries a fresh name rather than
/// overwriting evidence. Eviction runs before the rename so the new
/// entry always fits the bound; an eviction failure is a typed fault,
/// never a silent cap violation.
fn archive_preserved_tree(
    workspace_root: &Path,
    work_id: &str,
    request_digest: &str,
) -> Result<(), PreparationError> {
    let archive_root = workspace_root.join(".archive");
    match std::fs::symlink_metadata(&archive_root) {
        Ok(m) => {
            if m.file_type().is_symlink() || !m.is_dir() {
                return Err(PreparationError::WorkspaceConflict {
                    detail: "archive area is not a plain directory".into(),
                });
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(PreparationError::Io(e)),
    }
    let work_archive = work_archive_dir(workspace_root, work_id);
    match std::fs::symlink_metadata(&work_archive) {
        Ok(m) => {
            if m.file_type().is_symlink() || !m.is_dir() {
                return Err(PreparationError::WorkspaceConflict {
                    detail: "work archive area is not a plain directory".into(),
                });
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            std::fs::create_dir_all(&work_archive).map_err(PreparationError::Io)?;
        }
        Err(e) => return Err(PreparationError::Io(e)),
    }
    // The bound governs our own preserved trees only: a foreign
    // occupier — an unknown writer's file or a planted symlink — is
    // evidence, never something eviction may remove or trip on.
    let mut entries: Vec<String> = Vec::new();
    for entry in std::fs::read_dir(&work_archive).map_err(PreparationError::Io)? {
        let entry = entry.map_err(PreparationError::Io)?;
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("preserved-") && file_type.is_dir() {
            entries.push(name);
        }
    }
    // `preserved-<nanos>-*` names sort chronologically, so eviction
    // always removes the oldest retained evidence first.
    entries.sort();
    while entries.len() >= MAX_PRESERVED_WORKSPACES {
        let oldest = entries.remove(0);
        std::fs::remove_dir_all(work_archive.join(&oldest)).map_err(PreparationError::Io)?;
    }
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let short_digest: String = request_digest.chars().take(16).collect();
    let final_path = workspace_root.join(format!("ws-{work_id}"));
    for _ in 0..MAX_PRESERVED_WORKSPACES {
        let name = format!(
            "preserved-{nanos:020}-{:06}-{short_digest}",
            COUNTER.fetch_add(1, Ordering::Relaxed)
        );
        match rename_noreplace(&final_path, &work_archive.join(&name)) {
            Ok(()) => return fsync_dir(&work_archive),
            Err(PreparationError::WorkspaceConflict { .. }) => continue,
            Err(e) => return Err(e),
        }
    }
    Err(PreparationError::WorkspaceConflict {
        detail: "archive name collision".into(),
    })
}

/// The generated-residue set preparation owns in `.git/info/exclude`:
/// interpreter caches a worker runtime drops into the tree it ran in
/// (`python3 -m unittest` leaves `__pycache__/` and `*.pyc`/`*.pyo` at
/// every tested package). They are by-products of the toolchain, never
/// declared worker output and never real WIP, so the cleanliness gate
/// excludes them by name — the bytes stay on disk, nothing is deleted.
const RESIDUE_EXCLUDE_PATTERNS: &[&str] = &["__pycache__/", "*.pyc", "*.pyo"];

/// Append any missing residue patterns to `.git/info/exclude`.
/// Idempotent, non-destructive, and committed the same way a receipt
/// is: O_NOFOLLOW read of the existing list, O_NOFOLLOW create of a
/// tmp file, rename, dir fsync. Callers run it only where the `.git`
/// tree is known safe — after `verify_git_dir_safe` on a reused tree,
/// or on a staging tree `git init` just produced.
pub fn seed_residue_excludes(git_dir: &Path) -> std::io::Result<()> {
    use std::io::{Read, Write};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let info = git_dir.join("info");
    std::fs::create_dir_all(&info)?;
    let exclude = info.join("exclude");
    // Bytes, not text: an existing exclude with non-UTF-8 content stays
    // byte-preserved — refusing a reusable tree over its encoding would
    // be a new failure mode preparation never had before.
    let mut content = Vec::new();
    match std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&exclude)
    {
        Ok(mut f) => {
            f.read_to_end(&mut content)?;
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    let missing: Vec<&str> = RESIDUE_EXCLUDE_PATTERNS
        .iter()
        .copied()
        .filter(|pattern| {
            !content
                .split(|byte| *byte == b'\n')
                .any(|line| line == pattern.as_bytes())
        })
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    if !content.is_empty() && !content.ends_with(b"\n") {
        content.push(b'\n');
    }
    for pattern in missing {
        content.extend_from_slice(pattern.as_bytes());
        content.push(b'\n');
    }
    let tmp = info.join(format!(
        ".exclude-{}-{}.tmp",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    {
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&tmp)?;
        f.write_all(&content)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, &exclude)?;
    std::fs::File::open(&info).and_then(|f| f.sync_all())
}

fn read_receipt(control: &Path, work_id: &str) -> Result<Option<Receipt>, PreparationError> {
    let path = receipt_path(control, work_id);
    let meta = match std::fs::symlink_metadata(&path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(PreparationError::Io(e)),
    };
    if meta.file_type().is_symlink() {
        return Err(PreparationError::WorkspaceConflict {
            detail: "receipt path is a symlink".into(),
        });
    }
    if !meta.is_file() || meta.len() > 64 * 1024 {
        return Err(PreparationError::WorkspaceConflict {
            detail: "receipt is not a bounded regular file".into(),
        });
    }
    let raw = std::fs::read_to_string(&path).map_err(PreparationError::Io)?;
    Receipt::parse(&raw)
        .map(Some)
        .ok_or_else(|| PreparationError::WorkspaceConflict {
            detail: "receipt is unreadable".into(),
        })
}

fn acquire_flock(path: &Path) -> Result<std::fs::File, PreparationError> {
    match std::fs::symlink_metadata(path) {
        Ok(m) if m.file_type().is_symlink() => {
            return Err(PreparationError::WorkspaceConflict {
                detail: "lock path is a symlink".into(),
            });
        }
        _ => {}
    }
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
        .map_err(|e| {
            if e.raw_os_error() == Some(libc::ELOOP) {
                PreparationError::WorkspaceConflict {
                    detail: "lock path is a symlink".into(),
                }
            } else {
                PreparationError::Io(e)
            }
        })?;
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc != 0 {
        let e = std::io::Error::last_os_error();
        return Err(if e.raw_os_error() == Some(libc::EWOULDBLOCK) {
            PreparationError::WorkspaceConflict {
                detail: "another preparer holds the workspace lock".into(),
            }
        } else {
            PreparationError::Io(e)
        });
    }
    Ok(file)
}

const GIT_CONFIG_ALLOWLIST: &[&str] = &[
    "core.repositoryformatversion",
    "core.filemode",
    "core.bare",
    "core.logallrefupdates",
    "core.ignorecase",
    "core.precomposeunicode",
    "user.name",
    "user.email",
];

fn no_symlink_tree(dir: &Path, depth: u32) -> Result<bool, PreparationError> {
    if depth > 32 {
        return Ok(false);
    }
    for entry in std::fs::read_dir(dir).map_err(PreparationError::Io)? {
        let entry = entry.map_err(PreparationError::Io)?;
        let ft = std::fs::symlink_metadata(entry.path())
            .map_err(PreparationError::Io)?
            .file_type();
        if ft.is_symlink() || !(ft.is_dir() || ft.is_file()) {
            return Ok(false);
        }
        if ft.is_dir() && !no_symlink_tree(&entry.path(), depth + 1)? {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(crate) fn verify_git_dir_safe(git_dir: &Path) -> Result<(), PreparationError> {
    let conflict = |detail: &str| PreparationError::WorkspaceConflict {
        detail: detail.to_string(),
    };
    if !no_symlink_tree(git_dir, 0)? {
        return Err(conflict(".git contains a symlink"));
    }
    for name in ["commondir", "gitdir"] {
        if git_dir.join(name).exists() {
            return Err(conflict(".git carries control redirection"));
        }
    }
    if git_dir.join("objects/info/alternates").exists() {
        return Err(conflict("object alternates present"));
    }
    let config = git_dir.join("config");
    match std::fs::symlink_metadata(&config) {
        Ok(m) => {
            if !m.is_file() || m.len() > 64 * 1024 {
                return Err(conflict(".git config is not a bounded regular file"));
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(PreparationError::Io(e)),
    }
    let listed = git(
        git_dir.parent().unwrap_or(git_dir),
        &[
            "config",
            "--file",
            &config.to_string_lossy(),
            "--no-includes",
            "--null",
            "--list",
        ],
    )
    .map_err(|_| conflict(".git config could not be parsed safely"))?;
    for entry in listed.split('\0') {
        if entry.is_empty() {
            continue;
        }
        let key = entry.split('\n').next().unwrap_or("").to_lowercase();
        if !GIT_CONFIG_ALLOWLIST.contains(&key.as_str()) {
            return Err(conflict(
                ".git config carries keys outside the inert allowlist",
            ));
        }
    }
    Ok(())
}

/// A declared artifact path rendered in `status --porcelain` form —
/// plain `/`-joined components. `.` segments normalize away (git
/// reports the same canonical name), while an absolute or
/// parent-traversing declaration produces `None`: a path porcelain can
/// never report inside the repo is never tolerated.
pub(crate) fn declared_porcelain_path(path: &str) -> Option<String> {
    let mut parts = Vec::new();
    for component in Path::new(path).components() {
        match component {
            std::path::Component::Normal(part) => parts.push(part.to_str()?.to_owned()),
            // A leading `./` survives component normalization; it still
            // names the same in-tree path `workspace.join` resolves.
            std::path::Component::CurDir => {}
            _ => return None,
        }
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("/"))
    }
}

/// The reused-tree invariant: branch, HEAD pin, base anchor, and a
/// porcelain-clean tree — with two exceptions. A writer's durable
/// Invocation declares the artifacts it must produce (`artifact.json`
/// at the workspace root by default); an untracked file at exactly a
/// declared workspace-relative path is expected output the previous
/// round left behind, not WIP, and is tolerated. And interpreter
/// caches the toolchain dropped (`__pycache__/`, `*.pyc`, `*.pyo`)
/// are normalized into `.git/info/exclude` — preserved, never deleted —
/// so residue alone never presents as dirt. Anything else — a
/// modified, staged, or deleted tracked file, or an untracked path the
/// Invocation never declared — refuses exactly as before.
fn verify_existing(
    final_path: &Path,
    branch: &str,
    base: &str,
    head: &str,
    declared: &[RequiredArtifact],
) -> Result<(), PreparationError> {
    let conflict = |detail: &str| PreparationError::WorkspaceConflict {
        detail: detail.to_string(),
    };
    let meta = std::fs::symlink_metadata(final_path).map_err(PreparationError::Io)?;
    if meta.file_type().is_symlink() {
        return Err(conflict("workspace path is a symlink"));
    }
    if !meta.is_dir() {
        return Err(conflict("workspace path is not a directory"));
    }
    let git_dir = final_path.join(".git");
    let gmeta = std::fs::symlink_metadata(&git_dir).map_err(PreparationError::Io)?;
    if gmeta.file_type().is_symlink() {
        return Err(conflict(".git is a symlink"));
    }
    if !gmeta.is_dir() {
        return Err(conflict(".git is not a standalone directory"));
    }
    verify_git_dir_safe(&git_dir)?;
    if git(final_path, &["symbolic-ref", "--short", "HEAD"])? != branch {
        return Err(conflict("checked-out branch differs"));
    }
    if git(final_path, &["rev-parse", "--verify", "HEAD"])? != head {
        return Err(conflict("HEAD differs from the recorded pin"));
    }
    if git(
        final_path,
        &["rev-parse", "--verify", "refs/heads/taisan-base"],
    )? != base
    {
        return Err(conflict("base anchor differs"));
    }
    // Normalize generated toolchain residue into the exclude file only
    // after the pin checks proved this is this request's workspace —
    // a wrong tree refuses before it is ever written to.
    seed_residue_excludes(&git_dir).map_err(PreparationError::Io)?;
    // `-z` gives unquoted NUL-terminated v1 records and
    // `--untracked-files=all` lists every untracked file rather than a
    // collapsed `dir/` entry, so a declared artifact nested in a
    // fresh directory is checked on its own name.
    let status = git(
        final_path,
        &["status", "--porcelain=v1", "-z", "--untracked-files=all"],
    )?;
    for record in status.split_terminator('\0') {
        let Some(path) = record.strip_prefix("?? ") else {
            return Err(conflict("workspace is not clean"));
        };
        if !declared
            .iter()
            .any(|a| declared_porcelain_path(&a.path).as_deref() == Some(path))
        {
            return Err(conflict("workspace is not clean"));
        }
    }
    Ok(())
}

/// How the request's produced-artifact pin resolves its objects: an
/// acknowledged handoff ref in the installation's artifact
/// repository, or — for an adopted Work (#382) — the raw head commit
/// already in the configured source mirror.
#[derive(Debug, Clone, PartialEq, Eq)]
enum PredecessorGate {
    Handoff {
        artifact_id: String,
        repo: PathBuf,
    },
    /// The `adopted/` provenance row's produced commit is fetched by
    /// object id from `source`, never by artifact ref.
    SourceObject,
}

struct Gate {
    request: WorkerRequestV2,
    work: Work,
    branch: String,
    workspace_id: String,
    base: String,
    head: String,
    predecessor: Option<PredecessorGate>,
    /// A conflict-repair Fix binds the post-merge target revision the
    /// worker must merge; it exists only in the configured source
    /// repo, never in the handoff bare.
    conflict_target: Option<String>,
    /// The required-artifact set the durable Invocation declared at
    /// consume time — the same record the artifact-evidence path
    /// digests, so the names `verify_existing` tolerates have exactly
    /// one source of truth. A request with no Invocation row declares
    /// nothing and the tree must be strictly clean.
    declared_artifacts: Vec<RequiredArtifact>,
}

fn gates(
    tx: &mut dyn TxView,
    request_id: &str,
    source: &RepositorySource,
    handoff: Option<&HandoffLayout>,
    now_unix_seconds: i64,
) -> Result<Gate, PreparationError> {
    let invalid = |detail: String| PreparationError::InvalidRequest { detail };
    let row = tx
        .request(request_id)?
        .ok_or_else(|| invalid("no durable request row".into()))?;
    let body = tx
        .worker_request_body(request_id)?
        .ok_or_else(|| invalid("no durable v2 request body".into()))?;
    if !body.verifies() {
        return Err(invalid("durable request body fails verification".into()));
    }
    let request =
        WorkerRequestV2::parse(&body.canonical_body).map_err(|e| invalid(e.to_string()))?;
    if request.request_id != request_id {
        return Err(invalid("body request_id disagrees with the row key".into()));
    }
    let store_id = tx.store_id()?;
    if request.store_id != store_id.as_str() {
        return Err(PreparationError::RepositoryMismatch {
            detail: "request store_id names another installation".into(),
        });
    }
    if request.work_id != row.work_id.0 || request.execution_id != row.execution_id.0 {
        return Err(invalid(
            "wire identity disagrees with the durable request".into(),
        ));
    }
    if request.role != row.role {
        return Err(invalid(
            "wire role disagrees with the durable request".into(),
        ));
    }
    if request.spec.revision != row.spec_revision {
        return Err(invalid(
            "wire spec revision disagrees with the durable request".into(),
        ));
    }
    let work = tx
        .work(&row.work_id)?
        .ok_or_else(|| invalid("request names no work".into()))?;
    let execution = tx
        .execution(&row.execution_id)?
        .ok_or_else(|| invalid("request names no execution".into()))?;
    if execution.work_id != work.id {
        return Err(invalid("execution belongs to another work".into()));
    }
    if execution.state != ExecutionState::Ready {
        return Err(invalid("execution is not ready".into()));
    }
    if request.budget.deadline_unix_seconds <= now_unix_seconds {
        return Err(invalid("request deadline has elapsed".into()));
    }
    let spec = tx
        .spec(&work.id, Some(row.spec_revision))?
        .ok_or_else(|| invalid("request spec revision is not recorded".into()))?;
    if request.spec.digest != spec.digest {
        return Err(invalid(
            "wire spec digest disagrees with the recorded revision".into(),
        ));
    }
    let wire_repo = RepositoryRef {
        host: workloop_core::identity::HostInstanceId::trusted(request.repository.host.clone()),
        repository: workloop_core::identity::RepositoryId::trusted(
            request.repository.repository.clone(),
        ),
    };
    if wire_repo != work.binding.repository {
        return Err(PreparationError::RepositoryMismatch {
            detail: "wire repository names a repository the work is not bound to".into(),
        });
    }
    if source.repository != work.binding.repository {
        return Err(PreparationError::RepositoryMismatch {
            detail: "source identity disagrees with the work binding".into(),
        });
    }
    if request.base.repository != request.repository {
        return Err(PreparationError::RepositoryMismatch {
            detail: "base names a foreign repository".into(),
        });
    }
    if !is_hex_sha1(&request.base.object) {
        return Err(invalid("base object is not a 40-lowerhex object id".into()));
    }
    let workspace_id = format!("ws-{}", work.id.0);
    if request.workspace.workspace_id != workspace_id {
        return Err(invalid(
            "wire workspace_id disagrees with the managed id".into(),
        ));
    }
    let branch = format!("work/{}", work.id.0);
    if !valid_component(&work.id.0) {
        return Err(invalid("work id is not a safe path/ref component".into()));
    }
    for res in workloop_core::work::work_resources(&*tx, &work)? {
        let held = match tx.reservation(&res.key())? {
            Some(r) => {
                matches!(
                    &r.holder,
                    ReservationHolder::Execution { execution_id } if *execution_id == execution.id
                ) && !r
                    .expires_at_unix_seconds
                    .is_some_and(|e| e <= now_unix_seconds)
            }
            None => false,
        };
        // The #470 migration shape: the mint moved off the legacy
        // claim this Execution still holds (a dead push burned the
        // legacy ref), and the publish chain retargets the claim in
        // the transaction that records the republish intent — the
        // still-held legacy claim covers the launch, because the ref
        // actually written is covered at write time (#470).
        let covered = held
            || workloop_core::work::legacy_hold_covers(
                &*tx,
                &work,
                &execution.id,
                &res,
                now_unix_seconds,
            )?;
        if !covered {
            return Err(PreparationError::ReservationConflict {
                detail: format!("{} is not held by this execution", res.key()),
            });
        }
    }
    for inv in tx.unresolved_invocations()? {
        // The Invocation this preparation exists to launch was recorded
        // by the same consume commit that stored the durable request
        // body these gates validate — it is the expected writer, not a
        // competing one. Any OTHER unresolved writer for the work
        // still refuses.
        if inv.request_id == request_id {
            continue;
        }
        if let Some(owner) = tx.execution(&inv.execution_id)?
            && owner.work_id == work.id
        {
            return Err(PreparationError::ActiveWriter {
                detail: "an unresolved writer exists for this work".into(),
            });
        }
    }
    let (head, predecessor, conflict_target) = match &request.task {
        TaskBody::Coding { .. } => (request.base.object.clone(), None, None),
        TaskBody::Fix {
            predecessor,
            origin,
            ..
        } => {
            if !is_hex_sha1(&predecessor.produced) {
                return Err(invalid(
                    "predecessor produced is not a 40-lowerhex object id".into(),
                ));
            }
            let conflict_target = match origin.as_ref() {
                FixOrigin::Conflict {
                    target_revision, ..
                } => {
                    if !is_hex_sha1(target_revision) {
                        return Err(invalid(
                            "conflict target is not a 40-lowerhex object id".into(),
                        ));
                    }
                    Some(target_revision.clone())
                }
                _ => None,
            };
            let gate = if predecessor.artifact_id.starts_with(ADOPTED_ARTIFACT_PREFIX) {
                // Adopted provenance (#382): the same four bindings a
                // handoff row proves — work, produced, manifest, and
                // base — read from the coordinator-recorded row; the
                // objects come from the source mirror, so no handoff
                // layout is required.
                let row = tx
                    .adopted_artifact(&predecessor.artifact_id)?
                    .ok_or_else(|| PreparationError::InvalidPredecessor {
                        detail: "no adopted artifact row".into(),
                    })?;
                if row.work_id != work.id {
                    return Err(PreparationError::InvalidPredecessor {
                        detail: "adopted artifact belongs to another work".into(),
                    });
                }
                if row.produced != predecessor.produced {
                    return Err(PreparationError::InvalidPredecessor {
                        detail: "adopted artifact produced disagrees".into(),
                    });
                }
                if row.manifest_digest != predecessor.manifest_digest {
                    return Err(PreparationError::InvalidPredecessor {
                        detail: "adopted artifact manifest digest disagrees".into(),
                    });
                }
                if row.base != request.base.object {
                    return Err(PreparationError::InvalidPredecessor {
                        detail: "adopted artifact base disagrees".into(),
                    });
                }
                Some(PredecessorGate::SourceObject)
            } else {
                let layout = handoff.ok_or_else(|| PreparationError::InvalidPredecessor {
                    detail: "no handoff layout is configured".into(),
                })?;
                if !valid_ref_components(&predecessor.artifact_id) {
                    return Err(invalid("artifact id is not a safe ref name".into()));
                }
                let row = tx
                    .artifact_handoff(&predecessor.artifact_id)?
                    .ok_or_else(|| PreparationError::InvalidPredecessor {
                        detail: "no artifact handoff row".into(),
                    })?;
                if row.state != HandoffState::Acknowledged {
                    return Err(PreparationError::InvalidPredecessor {
                        detail: "handoff is not acknowledged".into(),
                    });
                }
                if row.work_id != work.id {
                    return Err(PreparationError::InvalidPredecessor {
                        detail: "handoff belongs to another work".into(),
                    });
                }
                if row.produced.as_deref() != Some(predecessor.produced.as_str()) {
                    return Err(PreparationError::InvalidPredecessor {
                        detail: "handoff produced disagrees".into(),
                    });
                }
                if row.manifest_digest.as_deref() != Some(predecessor.manifest_digest.as_str()) {
                    return Err(PreparationError::InvalidPredecessor {
                        detail: "handoff manifest digest disagrees".into(),
                    });
                }
                if row.base != request.base.object {
                    return Err(PreparationError::InvalidPredecessor {
                        detail: "handoff base disagrees".into(),
                    });
                }
                Some(PredecessorGate::Handoff {
                    artifact_id: predecessor.artifact_id.clone(),
                    repo: layout.repository.clone(),
                })
            };
            (predecessor.produced.clone(), gate, conflict_target)
        }
        _ => {
            return Err(invalid(
                "task kind is not a preparable workspace write role".into(),
            ));
        }
    };
    // The Invocation row carries the declared set verbatim — the
    // durable body and the Invocation land in one consume commit, so a
    // preparable request always has the row; the empty fallback keeps
    // any other caller on the strict contract.
    let declared_artifacts = tx
        .invocation_for_request(request_id)?
        .map(|inv| inv.required_artifacts)
        .unwrap_or_default();
    Ok(Gate {
        base: request.base.object.clone(),
        request,
        work,
        branch,
        workspace_id,
        head,
        predecessor,
        conflict_target,
        declared_artifacts,
    })
}

/// Per-mirror serialization of source-mirror refreshes: two concurrent
/// preparations on one mirror (in this process or another coordinator
/// process) must not race `origin` ref/object updates or mirror `HEAD`
/// alignment, while an unrelated mirror never waits on a slow one.
/// The process-local mutex avoids same-process file-lock contention;
/// the cross-process side is an exclusive `flock` on a lock file in
/// the mirror's git dir, bounded by the same wait deadline.
fn source_refresh_lock(path: &Path) -> Arc<Mutex<()>> {
    static LOCKS: OnceLock<Mutex<BTreeMap<PathBuf, Arc<Mutex<()>>>>> = OnceLock::new();
    let locks = LOCKS.get_or_init(|| Mutex::new(BTreeMap::new()));
    let key = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    let mut guard = locks
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    Arc::clone(guard.entry(key).or_insert_with(|| Arc::new(Mutex::new(()))))
}

fn source_git_dir(dir: &Path) -> PathBuf {
    let dot_git = dir.join(".git");
    if dot_git.is_dir() {
        return dot_git;
    }
    if dot_git.is_file()
        && let Ok(contents) = std::fs::read_to_string(&dot_git)
        && let Some(rest) = contents.trim().strip_prefix("gitdir:")
    {
        let raw = rest.trim();
        if !raw.is_empty() {
            let path = PathBuf::from(raw);
            return if path.is_absolute() {
                path
            } else {
                dir.join(path)
            };
        }
    }
    if dir.join("HEAD").is_file() && dir.join("objects").is_dir() {
        return dir.to_path_buf();
    }
    dot_git
}

/// The git dir whose shared refs the mirror lock must cover. A linked
/// worktree's per-worktree gitdir carries a `commondir` pointer to the
/// shared git dir; locking there serializes every worktree checkout of
/// the same mirror, not just one worktree directory.
fn source_common_git_dir(dir: &Path) -> PathBuf {
    let git_dir = source_git_dir(dir);
    let common = git_dir.join("commondir");
    if common.is_file()
        && let Ok(contents) = std::fs::read_to_string(&common)
    {
        let raw = contents.trim();
        if !raw.is_empty() {
            let path = PathBuf::from(raw);
            return if path.is_absolute() {
                path
            } else {
                git_dir.join(path)
            };
        }
    }
    git_dir
}

fn source_refresh_lock_path(dir: &Path) -> PathBuf {
    source_common_git_dir(dir).join("taisan-source-refresh.lock")
}

/// Hold the cross-process mirror lock on one open file description.
/// The descriptor is opened `O_NOFOLLOW` (a symlink at the lock path is
/// refused) and the exclusive `flock` is polled until `deadline`, so a
/// waiter fails closed without spending its fetch budget on the wait.
fn acquire_refresh_file_lock(
    dir: &Path,
    deadline: Instant,
) -> Result<Option<std::fs::File>, PreparationError> {
    let path = source_refresh_lock_path(dir);
    match std::fs::symlink_metadata(&path) {
        Ok(m) if m.file_type().is_symlink() => {
            return Err(PreparationError::WorkspaceConflict {
                detail: "source refresh lock path is a symlink".into(),
            });
        }
        _ => {}
    }
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&path)
        .map_err(|e| {
            if e.raw_os_error() == Some(libc::ELOOP) {
                PreparationError::WorkspaceConflict {
                    detail: "source refresh lock path is a symlink".into(),
                }
            } else {
                PreparationError::Io(e)
            }
        })?;
    loop {
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc == 0 {
            return Ok(Some(file));
        }
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::WouldBlock {
            return Err(PreparationError::Io(error));
        }
        if Instant::now() >= deadline {
            return Ok(None);
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

struct SourceRefreshLock<'a> {
    _local: std::sync::MutexGuard<'a, ()>,
    _file: std::fs::File,
}

/// Acquire one mirror's refresh lock within a bounded wait — a holder
/// is itself bounded by the local-check and fetch ceilings, and a
/// waiter that cannot acquire in time fails closed without spending
/// its fetch budget on the wait. The process-local mutex and the
/// cross-process `flock` share one deadline, so a same-host contender
/// never waits twice the declared bound.
fn acquire_refresh_lock<'a>(
    dir: &Path,
    lock: &'a Mutex<()>,
    wait: Duration,
) -> Result<Option<SourceRefreshLock<'a>>, PreparationError> {
    let deadline = Instant::now() + wait;
    let local = loop {
        match lock.try_lock() {
            Ok(guard) => break guard,
            Err(std::sync::TryLockError::Poisoned(poisoned)) => break poisoned.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => {
                if Instant::now() >= deadline {
                    return Ok(None);
                }
                std::thread::sleep(Duration::from_millis(25));
            }
        }
    };
    let Some(file) = acquire_refresh_file_lock(dir, deadline)? else {
        return Ok(None);
    };
    Ok(Some(SourceRefreshLock {
        _local: local,
        _file: file,
    }))
}

fn source_commit_present(dir: &Path, object: &str) -> bool {
    let argv = git_argv(dir, GIT_CONFIG_ARGS, &["cat-file", "-t", object]);
    matches!(
        bounded_run(&argv, dir, SOURCE_LOCAL_CHECK_TIMEOUT),
        Ok((kind, Some(0))) if kind == "commit"
    )
}

#[cfg(test)]
thread_local! {
    static SOURCE_LOCAL_RUN_CALLS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

fn source_local_run(dir: &Path, args: &[&str]) -> Result<(String, Option<i32>), PreparationError> {
    #[cfg(test)]
    SOURCE_LOCAL_RUN_CALLS.with(|calls| calls.set(calls.get() + 1));
    let argv = git_argv(dir, GIT_CONFIG_ARGS, args);
    bounded_run(&argv, dir, SOURCE_LOCAL_CHECK_TIMEOUT)
}

fn source_ref_commit(dir: &Path, reference: &str) -> Result<Option<String>, PreparationError> {
    let target = format!("{reference}^{{commit}}");
    let (out, code) = source_local_run(dir, &["rev-parse", "--verify", "--quiet", &target])
        .map_err(|_| PreparationError::MissingBase {
            detail: "source target ref probe failed".into(),
        })?;
    match code {
        Some(0) => {
            let sha = out.trim();
            if !is_hex_sha1(sha) {
                return Err(PreparationError::MissingBase {
                    detail: "source target ref does not resolve to a commit".into(),
                });
            }
            Ok(Some(sha.to_string()))
        }
        // `rev-parse --verify --quiet` exits 1 for an absent or non-commit
        // target; any other status is a failed probe, not an answer.
        Some(1) => Ok(None),
        _ => Err(PreparationError::MissingBase {
            detail: "source target ref probe failed".into(),
        }),
    }
}

fn source_symbolic_branch(
    dir: &Path,
    reference: &str,
    prefix: &str,
) -> Result<Option<String>, PreparationError> {
    let (out, code) =
        source_local_run(dir, &["symbolic-ref", "--quiet", reference]).map_err(|_| {
            PreparationError::MissingBase {
                detail: "source branch probe failed".into(),
            }
        })?;
    match code {
        Some(0) => {
            let Some(branch) = out.trim().strip_prefix(prefix) else {
                return Ok(None);
            };
            Ok(valid_source_branch_name(branch).then(|| branch.to_string()))
        }
        // `symbolic-ref --quiet` exits 1 when the ref is not symbolic.
        Some(1) => Ok(None),
        _ => Err(PreparationError::MissingBase {
            detail: "source branch probe failed".into(),
        }),
    }
}

fn source_branch_candidates(dir: &Path, remote: bool) -> Result<Vec<String>, PreparationError> {
    let prefix = if remote {
        "refs/remotes/origin/"
    } else {
        "refs/heads/"
    };
    let format = "--format=%(refname)";
    let (out, code) = source_local_run(dir, &["for-each-ref", format, prefix]).map_err(|_| {
        PreparationError::MissingBase {
            detail: "source branch candidates probe failed".into(),
        }
    })?;
    if code != Some(0) {
        return Err(PreparationError::MissingBase {
            detail: "source branch candidates probe failed".into(),
        });
    }
    Ok(out
        .lines()
        .filter_map(|line| line.strip_prefix(prefix))
        .filter(|branch| valid_source_branch_name(branch))
        .map(str::to_string)
        .collect())
}

/// Resolve the target branch name for a Coding base read. The caller
/// supplies the Work's recorded target branch when it has one (adopted
/// change bindings); otherwise the mirror's `origin/HEAD`, checked-out
/// branch, or unambiguous declared branch names the target. A detached
/// mirror with neither `origin/HEAD` nor a single remote branch fails
/// closed rather than guessing from mutable `HEAD`.
fn source_target_branch(
    dir: &Path,
    hint: Option<&str>,
    remote: bool,
) -> Result<Option<String>, PreparationError> {
    if let Some(hint) = hint {
        let hint = hint.trim();
        if valid_source_branch_name(hint) {
            return Ok(Some(hint.to_string()));
        }
        // A supplied hint that cannot name a branch is a refusal — never
        // silently fall back to origin/HEAD, HEAD, or the main heuristic
        // and pin a different branch.
        return Ok(None);
    }
    if remote
        && let Some(branch) =
            source_symbolic_branch(dir, "refs/remotes/origin/HEAD", "refs/remotes/origin/")?
        && source_ref_commit(dir, &format!("refs/remotes/origin/{branch}"))?.is_some()
    {
        return Ok(Some(branch));
    }
    if let Some(branch) = source_symbolic_branch(dir, "HEAD", "refs/heads/")? {
        let reference = if remote {
            format!("refs/remotes/origin/{branch}")
        } else {
            format!("refs/heads/{branch}")
        };
        if source_ref_commit(dir, &reference)?.is_some() {
            return Ok(Some(branch));
        }
    }
    let candidates = source_branch_candidates(dir, remote)?;
    if candidates.iter().any(|branch| branch == "main") {
        return Ok(Some("main".into()));
    }
    if candidates.len() == 1 {
        return Ok(Some(candidates[0].clone()));
    }
    Ok(None)
}

const SOURCE_TARGET_REFSPEC: &str = "+refs/heads/*:refs/remotes/origin/*";

/// One bounded fetch of the mirror's origin heads under the hardened
/// refresh configuration. Unlike the missing-object refresh, this path
/// requires a definitive answer: a failed or timed-out fetch refuses
/// instead of falling back to an older cached ref or mirror `HEAD`.
/// `--prune` drops remote-tracking refs whose branch left origin so a
/// deleted target branch cannot keep resolving to a stale commit.
fn source_fetch_checked(
    dir: &Path,
    refspec: &str,
    origin_url: Option<&str>,
) -> Result<(), PreparationError> {
    match source_fetch(
        dir,
        &[
            "fetch",
            "--quiet",
            "--prune",
            "--no-tags",
            "--no-write-fetch-head",
            "origin",
            refspec,
        ],
        SOURCE_REFRESH_TIMEOUT,
        origin_url,
    ) {
        Ok(()) => Ok(()),
        Err(failure) => Err(PreparationError::MissingBase {
            detail: format!(
                "source target ref refresh failed: fetch_refs: {}",
                failure.render()
            ),
        }),
    }
}

/// Build the `update-ref` arguments for one alignment. A non-attached
/// update with no observed old object has no compare-and-swap guard
/// (git rejects an all-zero old object on a dangling symbolic HEAD), so
/// such a call is refused by returning `None` rather than issuing an
/// unguarded update.
fn source_align_head_update_args(
    attached_target: bool,
    reference: &str,
    sha: &str,
    expected: Option<&str>,
) -> Option<Vec<String>> {
    let mut args = if attached_target {
        vec![
            "update-ref".to_string(),
            reference.to_string(),
            sha.to_string(),
        ]
    } else {
        vec![
            "update-ref".to_string(),
            "--no-deref".to_string(),
            "HEAD".to_string(),
            sha.to_string(),
        ]
    };
    match expected {
        Some(expected) => args.push(expected.to_string()),
        // An attached unborn branch can be created only if it is still
        // absent: the all-zero old object is git's compare-and-swap
        // sentinel for "must not exist".
        None if attached_target => args.push("0000000000000000000000000000000000000000".into()),
        None => return None,
    }
    Some(args)
}

fn source_observed_head(dir: &Path) -> Result<Option<String>, PreparationError> {
    let (out, code) = source_local_run(dir, &["rev-parse", "--verify", "--quiet", "HEAD"])
        .map_err(|_| PreparationError::MissingBase {
            detail: "source mirror HEAD is unreadable".into(),
        })?;
    match code {
        Some(0) => {
            let sha = out.trim();
            if !is_hex_sha1(sha) {
                return Err(PreparationError::MissingBase {
                    detail: "source mirror HEAD is unreadable".into(),
                });
            }
            Ok(Some(sha.to_string()))
        }
        // `rev-parse --verify --quiet HEAD` exits 1 only for an unborn /
        // absent HEAD; any other status or execution error is a probe
        // failure, never an absent HEAD.
        Some(1) => Ok(None),
        _ => Err(PreparationError::MissingBase {
            detail: "source mirror HEAD is unreadable".into(),
        }),
    }
}

/// Advance the mirror's local `HEAD` to the resolved immutable target
/// SHA and read it back. When `HEAD` is attached to the resolved
/// target branch, advance that branch ref so `HEAD` stays symbolic and
/// the checked-out-branch hint survives for later resolutions;
/// otherwise move `HEAD` with a no-deref ref update. Neither path
/// rewrites the recorded request base or workspace of any existing
/// Work.
fn source_align_head(
    dir: &Path,
    sha: &str,
    target_branch: &str,
    observed_head: Option<&str>,
) -> Result<(), PreparationError> {
    let fail = |detail: &str| PreparationError::MissingBase {
        detail: detail.to_string(),
    };
    // Align even when the observed HEAD commit already equals `sha`:
    // an attached foreign branch at the same commit must be detached
    // with `--no-deref` so it cannot survive as a stale checked-out
    // branch hint for a later no-hint resolution.
    let attached_target = source_symbolic_branch(dir, "HEAD", "refs/heads/")
        .map_err(|_| fail("source mirror HEAD branch is unreadable"))?
        .is_some_and(|branch| branch == target_branch);
    let reference = format!("refs/heads/{target_branch}");
    // Compare-and-swap against the HEAD observed before the fetch /
    // resolution window began: if an external writer advanced
    // HEAD/branch during that window (outside the refresh lock), git
    // refuses this update with the stale expected old value and the
    // resolver fails closed instead of regressing HEAD to the older
    // resolved commit. An unborn detached HEAD has no comparable old
    // object, so the unguarded update is refused instead.
    let args = source_align_head_update_args(attached_target, &reference, sha, observed_head)
        .ok_or_else(|| fail("source mirror HEAD could not be advanced"))?;
    let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
    let (_, code) = source_local_run(dir, &arg_refs)
        .map_err(|_| fail("source mirror HEAD could not be advanced"))?;
    if code != Some(0) {
        return Err(fail("source mirror HEAD could not be advanced"));
    }
    let (out, code) = source_local_run(dir, &["rev-parse", "--verify", "HEAD"])
        .map_err(|_| fail("source mirror HEAD is unreadable"))?;
    if code != Some(0) || out.trim() != sha {
        return Err(fail(
            "source mirror HEAD does not match the resolved target",
        ));
    }
    Ok(())
}

/// Resolve a fresh Coding Work's immutable base from the configured
/// source mirror's target ref (#869). With an `origin` remote, the
/// mirror's remote-tracking refs are refreshed under the mirror lock
/// first and any fetch/resolution failure refuses with a bounded
/// diagnostic; the resolved commit is then advanced into the mirror
/// `HEAD` and verified. Without an `origin` remote the target branch's
/// local ref is resolved explicitly — never mutable detached `HEAD` —
/// and the mirror `HEAD` is aligned to the same immutable commit. The
/// returned object id is frozen by the durable request body; a later
/// target movement never rewrites it.
pub fn resolve_coding_base(
    dir: &Path,
    target_branch_hint: Option<&str>,
) -> Result<String, PreparationError> {
    let unavailable = |detail: &str| PreparationError::MissingBase {
        detail: detail.to_string(),
    };
    if !dir.is_dir() {
        return Err(unavailable("repository source path is unavailable"));
    }
    if !matches!(
        source_local_run(dir, &["rev-parse", "--git-dir"]),
        Ok((_, Some(0)))
    ) {
        return Err(unavailable("repository source is not a git repository"));
    }
    let lock = source_refresh_lock(dir);
    let Some(_guard) = acquire_refresh_lock(dir, &lock, SOURCE_REFRESH_LOCK_WAIT)
        .map_err(|_| unavailable("source refresh lock is unavailable"))?
    else {
        return Err(unavailable("source refresh lock wait timed out"));
    };
    let observed_head = source_observed_head(dir)?;
    let origin_url = match source_origin(dir) {
        OriginCheck::Configured(url) => Some(url),
        OriginCheck::Absent => None,
        OriginCheck::Failed(_) => return Err(unavailable("source origin probe failed")),
    };
    let remote = origin_url.is_some();
    if remote {
        source_fetch_checked(dir, SOURCE_TARGET_REFSPEC, origin_url.as_deref())?;
    }
    let branch = source_target_branch(dir, target_branch_hint, remote)?
        .ok_or_else(|| unavailable("source target branch is not resolvable"))?;
    let reference = if remote {
        format!("refs/remotes/origin/{branch}")
    } else {
        format!("refs/heads/{branch}")
    };
    match check_ref(dir, &reference) {
        Ok(()) => {}
        Err(PreparationError::InvalidRequest { .. }) => {
            return Err(unavailable("source target ref is not a valid git ref"));
        }
        Err(_) => return Err(unavailable("source target ref probe failed")),
    }
    let sha = source_ref_commit(dir, &reference)?
        .ok_or_else(|| unavailable("source target ref does not resolve to a commit"))?;
    source_align_head(dir, &sha, &branch, observed_head.as_deref())?;
    Ok(sha)
}
/// The mirror's configured `origin` URL as a bounded local git read:
/// `Absent` is a genuinely unconfigured remote, `Failed` a bounded
/// local-check failure (timeout, overflow, non-git repo) that must not
/// be misreported as a missing object (#867).
enum OriginCheck {
    Configured(String),
    Absent,
    Failed(String),
}

fn source_origin_configured(dir: &Path) -> Result<bool, ()> {
    // Status only: the entries may carry raw URL values and are never
    // echoed or formatted into a diagnostic. Exit 1 is "no
    // remote.origin.* key"; any other status is a probe failure.
    match source_local_run(dir, &["config", "--get-regexp", "^remote\\.origin\\."]) {
        Ok((_, Some(0))) => Ok(true),
        Ok((_, Some(1))) => Ok(false),
        _ => Err(()),
    }
}

fn source_origin_url_config(dir: &Path) -> Result<Option<String>, ()> {
    // Exact `remote.origin.url` presence check for the `get-url`
    // fallback case; the value is only tested for emptiness and never
    // enters an error or diagnostic.
    match source_local_run(dir, &["config", "--get", "remote.origin.url"]) {
        Ok((url, Some(0))) => Ok(Some(url)),
        Ok((_, Some(1))) => Ok(None),
        _ => Err(()),
    }
}

fn classify_origin_exit2(configured: Result<bool, ()>) -> OriginCheck {
    match configured {
        Ok(true) => {
            OriginCheck::Failed("origin check failed for a configured-but-unusable remote".into())
        }
        Ok(false) => OriginCheck::Absent,
        Err(()) => OriginCheck::Failed("origin configuration probe failed".into()),
    }
}

fn source_origin(dir: &Path) -> OriginCheck {
    // `remote get-url` returns the expanded fetch URL after `url.*.insteadOf`
    // rewriting — the same URL `git fetch origin` resolves and may echo on
    // failure — so the diagnostic redactor knows the real secret-bearing
    // path/URL, not just an unexpanded alias.
    match source_local_run(dir, &["remote", "get-url", "origin"]) {
        Ok((url, Some(0))) => {
            let url = url.trim();
            if url.is_empty() {
                return OriginCheck::Failed("origin check returned an empty URL".into());
            }
            // `git remote get-url` falls back to the remote name when the
            // remote has no configured URL (or its URL is empty); verify
            // the configured URL before trusting that literal name so a
            // configured-but-unusable remote never reads as configured.
            if url == "origin" {
                return match source_origin_url_config(dir) {
                    Ok(Some(configured)) if !configured.trim().is_empty() => {
                        OriginCheck::Configured(url.to_string())
                    }
                    Ok(Some(_)) => {
                        OriginCheck::Failed("origin check returned an empty configured URL".into())
                    }
                    Ok(None) => OriginCheck::Failed("configured origin has no URL".into()),
                    Err(()) => OriginCheck::Failed("origin configuration probe failed".into()),
                };
            }
            OriginCheck::Configured(url.to_string())
        }
        // `git remote get-url` exits 2 for an unknown remote, but a
        // configured remote can also be unusable (for example a broken
        // remote definition). Check whether remote.origin.* keys exist:
        // only a truly unconfigured remote is Absent; a configured one
        // refuses as a failed probe so the required fetch is never
        // skipped in favor of stale local refs.
        Ok((_, Some(2))) => classify_origin_exit2(source_origin_configured(dir)),
        Ok((_, Some(_))) => OriginCheck::Failed("origin check exited non-zero".into()),
        Ok((_, None)) => OriginCheck::Failed("origin check terminated by signal".into()),
        Err(PreparationError::Git { detail }) => {
            OriginCheck::Failed(format!("origin check failed: {detail}"))
        }
        Err(e) => OriginCheck::Failed(format!("origin check unavailable: {e}")),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RefreshOutcome {
    /// The refresh fetches completed successfully but the object is
    /// genuinely absent from origin.
    Absent,
    Skipped,
    Failed,
}

/// A bounded, credential-free diagnostic for one refresh attempt
/// (#867): the stage reached and either the git error excerpt or why
/// the refresh could not run. Rendered into both the preparation
/// refusal and the durable `LaunchRefused` observation.
#[derive(Debug, Clone, PartialEq, Eq)]
struct RefreshDiagnostic {
    outcome: RefreshOutcome,
    stage: &'static str,
    detail: String,
}

impl RefreshDiagnostic {
    fn absent() -> Self {
        Self {
            outcome: RefreshOutcome::Absent,
            stage: "object",
            detail: "object not on origin".into(),
        }
    }

    fn skipped(stage: &'static str, detail: impl Into<String>) -> Self {
        Self {
            outcome: RefreshOutcome::Skipped,
            stage,
            detail: detail.into(),
        }
    }

    fn failed(stage: &'static str, detail: impl Into<String>) -> Self {
        Self {
            outcome: RefreshOutcome::Failed,
            stage,
            detail: detail.into(),
        }
    }
}

impl std::fmt::Display for RefreshDiagnostic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.outcome {
            RefreshOutcome::Absent => write!(f, "object not on origin"),
            RefreshOutcome::Skipped => {
                write!(f, "refresh skipped at {}: {}", self.stage, self.detail)
            }
            RefreshOutcome::Failed => {
                write!(f, "refresh failed at {}: {}", self.stage, self.detail)
            }
        }
    }
}

/// A bounded git failure classification for refresh fetches and
/// workspace-import fetches (#867). Every variant renders a short
/// credential-free detail; partial output from an untrusted stream is
/// never carried beyond the bounded, sanitized excerpt.
#[derive(Debug, Clone, PartialEq, Eq)]
enum RefreshFetchFailure {
    Exit {
        exit_code: Option<i32>,
        excerpt: String,
    },
    TimedOut,
    OutputOverflow,
    StderrOverflow,
    Launch,
    Uncertain,
}

impl RefreshFetchFailure {
    fn from_exchange(error: ExchangeError) -> Self {
        match error {
            ExchangeError::Exit { exit_code } => Self::Exit {
                exit_code,
                excerpt: String::new(),
            },
            ExchangeError::Deadline { .. } => Self::TimedOut,
            ExchangeError::OutputOverflow => Self::OutputOverflow,
            ExchangeError::StderrOverflow => Self::StderrOverflow,
            ExchangeError::Launch { .. } => Self::Launch,
            ExchangeError::Unknown { .. } => Self::Uncertain,
        }
    }

    fn render(&self) -> String {
        match self {
            Self::Exit {
                exit_code: Some(code),
                excerpt,
            } if !excerpt.is_empty() => format!("exit {code}: {excerpt}"),
            Self::Exit {
                exit_code: Some(code),
                ..
            } => format!("exit {code}"),
            Self::Exit {
                exit_code: None,
                excerpt,
            } if !excerpt.is_empty() => format!("terminated by signal: {excerpt}"),
            Self::Exit {
                exit_code: None, ..
            } => "terminated by signal".into(),
            Self::TimedOut => "timed out".into(),
            Self::OutputOverflow => "stdout overflow".into(),
            Self::StderrOverflow => "stderr overflow".into(),
            Self::Launch => "could not launch git".into(),
            Self::Uncertain => "uncertain outcome".into(),
        }
    }
}

/// Characters that continue a filesystem path/URL token when matching a
/// known origin path for redaction.
fn is_path_char(c: char) -> bool {
    c.is_alphanumeric() || matches!(c, '/' | '.' | '_' | '-' | '~' | '+' | '@' | '%')
}

/// Replace boundary-matched occurrences of a known path/URL (which may
/// contain whitespace) and any `/`-continuation with `<origin>`, without
/// touching substrings inside unrelated words or longer path components.
fn redact_known(text: &str, needle: &str) -> String {
    if needle.len() <= 1 || !needle.contains('/') {
        return text.to_string();
    }
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(pos) = rest.find(needle) {
        let before = rest[..pos].chars().next_back();
        let after = &rest[pos + needle.len()..];
        let after_first = after.chars().next();
        let left_ok = before.is_none_or(|c| !is_path_char(c));
        // A path prefix of a longer component (`/app` in `/application`)
        // is a different path; only a `/` continuation is ours.
        let prefix_of_longer = after_first.is_some_and(|c| is_path_char(c) && c != '/');
        if !left_ok || prefix_of_longer {
            let cut = pos + needle.len();
            out.push_str(&rest[..cut]);
            rest = &rest[cut..];
            continue;
        }
        out.push_str(&rest[..pos]);
        out.push_str("<origin>");
        let consumed = if after_first == Some('/') {
            after
                .chars()
                .take_while(|c| is_path_char(*c))
                .map(char::len_utf8)
                .sum()
        } else {
            0
        };
        rest = &after[consumed..];
    }
    out.push_str(rest);
    out
}

/// Redact URL-shaped tokens and the mirror's own origin URL/path from
/// git's diagnostic text before bounding it (#867). Git errors often
/// echo a remote URL verbatim — including embedded credentials — or the
/// file URL's bare path; neither may reach a durable refusal record.
/// Known paths are matched at path boundaries (not as arbitrary
/// substrings), so a short single-component path such as `/app` or
/// `/git` cannot corrupt ordinary diagnostic words like "appear" or
/// "git", while paths containing whitespace or trailing subpaths are
/// still fully redacted.
fn redact_git_diagnostic(raw: &[u8], origin_url: Option<&str>) -> String {
    let text = String::from_utf8_lossy(raw);
    let origin = origin_url.map(str::trim).filter(|u| !u.is_empty());
    let origin_path: Option<String> = origin.and_then(|url| {
        let path = if let Some((_, rest)) = url.split_once("://") {
            rest.find('/').map(|i| rest[i..].to_string())
        } else if let Some((_, path)) = url.rsplit_once(':').filter(|(host, _)| !host.contains('/'))
        {
            Some(path.to_string())
        } else {
            // A plain local filesystem path (e.g. a source mirror or
            // handoff repository) is its own redaction path.
            Some(url.to_string())
        };
        path.map(|p| {
            if p.len() > 1 {
                p.trim_end_matches('/').to_string()
            } else {
                p
            }
        })
        .filter(|p| p.len() > 1)
    });
    let origin_bare_path: Option<String> = origin_path
        .as_deref()
        .map(|path| path.trim_start_matches('/').to_string())
        .filter(|path| path.contains('/'));
    let mut cleaned = text.into_owned();
    if let Some(url) = origin {
        cleaned = redact_known(&cleaned, url);
    }
    if let Some(path) = origin_path.as_deref() {
        cleaned = redact_known(&cleaned, path);
    }
    if let Some(path) = origin_bare_path.as_deref() {
        cleaned = redact_known(&cleaned, path);
    }
    let path_matches = |core: &str, path: &str| {
        if path.len() <= 1 {
            return false;
        }
        core == path || ((path.starts_with('/') || path.contains('/')) && core.ends_with(path))
    };
    cleaned
        .split_whitespace()
        .map(|token| {
            let core = token.trim_matches(|c: char| {
                matches!(
                    c,
                    '\'' | '"' | '(' | ')' | '[' | ']' | '{' | '}' | ',' | ';' | ':' | '.'
                )
            });
            let looks_like_url = token.contains("://")
                || (core.contains('@') && core.contains(':'))
                || core.starts_with("git@");
            let is_origin_url = origin.is_some_and(|url| core == url);
            let is_origin_path = origin_path
                .as_deref()
                .is_some_and(|path| path_matches(core, path));
            let is_origin_bare_path = origin_bare_path
                .as_deref()
                .is_some_and(|path| path_matches(core, path));
            if looks_like_url || is_origin_url || is_origin_path || is_origin_bare_path {
                "<origin>".to_string()
            } else {
                token.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn bounded_git_excerpt(raw: &[u8], origin_url: Option<&str>) -> String {
    let redacted = redact_git_diagnostic(raw, origin_url);
    let trimmed = redacted.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let (excerpt, clipped) =
        crate::adapter::single_line_bounded(trimmed, REFRESH_DIAGNOSTIC_EXCERPT_BYTES);
    if clipped {
        let marker = " [stderr truncated]";
        let head_budget = REFRESH_DIAGNOSTIC_EXCERPT_BYTES.saturating_sub(marker.len());
        let (head, _) = crate::adapter::single_line_bounded(&excerpt, head_budget);
        format!("{head}{marker}")
    } else {
        excerpt
    }
}

fn source_fetch(
    dir: &Path,
    args: &[&str],
    timeout: Duration,
    origin_url: Option<&str>,
) -> Result<(), RefreshFetchFailure> {
    if timeout.is_zero() {
        return Err(RefreshFetchFailure::TimedOut);
    }
    let argv = git_argv(dir, SOURCE_REFRESH_GIT_CONFIG_ARGS, args);
    match bounded::exchange_capturing_stderr(
        &argv,
        dir,
        &source_refresh_env(),
        &[],
        &GIT_BOUNDS,
        timeout,
    ) {
        Ok(out) => match out.exit_code {
            Some(0) => Ok(()),
            exit_code => Err(RefreshFetchFailure::Exit {
                exit_code,
                excerpt: bounded_git_excerpt(&out.stderr, origin_url),
            }),
        },
        Err(error) => Err(RefreshFetchFailure::from_exchange(error)),
    }
}

/// Run one trusted local git invocation while retaining a bounded
/// stderr excerpt on failure (#867). Used by the staging import fetches
/// so a failure is reported with git's own error rather than only the
/// generic import detail.
fn git_import(dir: &Path, args: &[&str], source_path: &str) -> Result<(), String> {
    let argv = git_argv(dir, GIT_CONFIG_ARGS, args);
    match bounded::exchange_capturing_stderr(&argv, dir, &git_env(), &[], &GIT_BOUNDS, GIT_TIMEOUT)
    {
        Ok(out) => match out.exit_code {
            Some(0) => Ok(()),
            exit_code => Err(RefreshFetchFailure::Exit {
                exit_code,
                excerpt: bounded_git_excerpt(&out.stderr, Some(source_path)),
            }
            .render()),
        },
        Err(error) => Err(RefreshFetchFailure::from_exchange(error).render()),
    }
}

/// Bounded fetch-on-missing-object for the configured source mirror
/// (#848). One preparation shares a single refresh ceiling across
/// every absent object it checks: an advertised-ref refresh from
/// `origin` first, then one raw-object fetch for the specific commit
/// (a PR head not on a branch), then the caller re-checks presence
/// once. Any failure falls back to the caller's original fail-closed
/// `MissingBase` refusal — never a retry loop — carrying the bounded
/// stage diagnostic into the refusal (#867).
struct SourceRefresh<'a> {
    source: &'a RepositorySource,
    deadline: Option<Instant>,
    fetched_refs: bool,
    lock_wait: Duration,
    diagnostic: Option<RefreshDiagnostic>,
}

impl<'a> SourceRefresh<'a> {
    fn new(source: &'a RepositorySource) -> Self {
        Self {
            source,
            deadline: None,
            fetched_refs: false,
            lock_wait: SOURCE_REFRESH_LOCK_WAIT,
            diagnostic: None,
        }
    }

    fn ensure_commit(&mut self, object: &str) -> bool {
        self.diagnostic = None;
        if source_commit_present(&self.source.path, object) {
            return true;
        }
        self.refresh(object);
        source_commit_present(&self.source.path, object)
    }

    fn failure_detail(&self, base: &str) -> String {
        match &self.diagnostic {
            Some(diagnostic) => format!("{base}; {diagnostic}"),
            None => base.to_string(),
        }
    }

    fn refresh(&mut self, object: &str) {
        // Only a validated object id may reach the fetch argument list;
        // the object comes from the durable request, never a remote URL
        // or refspec.
        if !is_hex_sha1(object) {
            self.diagnostic = Some(RefreshDiagnostic::skipped("object", "invalid object id"));
            return;
        }
        let lock = source_refresh_lock(&self.source.path);
        let _guard = match acquire_refresh_lock(&self.source.path, &lock, self.lock_wait) {
            Ok(Some(guard)) => guard,
            Ok(None) => {
                self.diagnostic = Some(RefreshDiagnostic::skipped(
                    "lock",
                    format!(
                        "refresh lock not acquired within {}s",
                        self.lock_wait.as_secs()
                    ),
                ));
                return;
            }
            Err(_) => {
                self.diagnostic = Some(RefreshDiagnostic::skipped(
                    "lock",
                    "refresh lock is unavailable",
                ));
                return;
            }
        };
        // Re-check under the lock: a concurrent preparation may already
        // have fetched the object.
        if source_commit_present(&self.source.path, object) {
            return;
        }
        let origin_url = match source_origin(&self.source.path) {
            OriginCheck::Configured(url) => url,
            OriginCheck::Absent => {
                // A mirror with no configured `origin` cannot refresh;
                // keep the caller's refusal without spawning a doomed
                // fetch, but say why the refresh was skipped (#867).
                self.diagnostic = Some(RefreshDiagnostic::skipped(
                    "origin",
                    "origin remote is not configured",
                ));
                return;
            }
            OriginCheck::Failed(detail) => {
                self.diagnostic = Some(RefreshDiagnostic::failed("origin", detail));
                return;
            }
        };
        // The fetch ceiling starts after the lock is held, so waiting
        // for a same-mirror preparation never consumes this fetch's
        // budget.
        let deadline = *self
            .deadline
            .get_or_insert_with(|| Instant::now() + SOURCE_REFRESH_TIMEOUT);
        let mut first_failure: Option<RefreshDiagnostic> = None;
        if !self.fetched_refs {
            self.fetched_refs = true;
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                first_failure = Some(RefreshDiagnostic::failed(
                    "fetch_refs",
                    "refresh deadline expired",
                ));
            } else if let Err(failure) = source_fetch(
                &self.source.path,
                &[
                    "fetch",
                    "--quiet",
                    "--no-tags",
                    "--no-write-fetch-head",
                    "origin",
                ],
                remaining,
                Some(&origin_url),
            ) {
                first_failure = Some(RefreshDiagnostic::failed("fetch_refs", failure.render()));
            }
        }
        if source_commit_present(&self.source.path, object) {
            return;
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            self.diagnostic = first_failure.or_else(|| {
                Some(RefreshDiagnostic::failed(
                    "fetch_object",
                    "refresh deadline expired",
                ))
            });
            return;
        }
        let failure = match source_fetch(
            &self.source.path,
            &[
                "fetch",
                "--quiet",
                "--no-tags",
                "--no-write-fetch-head",
                "origin",
                object,
            ],
            remaining,
            Some(&origin_url),
        ) {
            Ok(()) => None,
            Err(failure) => Some(RefreshDiagnostic::failed("fetch_object", failure.render())),
        };
        if failure.is_none() && source_commit_present(&self.source.path, object) {
            return;
        }
        self.diagnostic = match (first_failure, failure) {
            (Some(first), _) => Some(first),
            (None, Some(object_failure)) => Some(object_failure),
            (None, None) => Some(RefreshDiagnostic::absent()),
        };
    }
}

fn validate_git_gate(gate: &Gate, source: &RepositorySource) -> Result<(), PreparationError> {
    if !source.path.is_dir() {
        return Err(PreparationError::MissingBase {
            detail: "repository source path is unavailable".into(),
        });
    }
    if git(&source.path, &["rev-parse", "--git-dir"]).is_err() {
        return Err(PreparationError::MissingBase {
            detail: "repository source is not a git repository".into(),
        });
    }
    check_ref(&source.path, &gate.branch)?;
    let mut refresh = SourceRefresh::new(source);
    match &gate.predecessor {
        None => {
            if !refresh.ensure_commit(&gate.base) {
                return Err(PreparationError::MissingBase {
                    detail: refresh.failure_detail("base object is not present in the source"),
                });
            }
        }
        Some(PredecessorGate::Handoff {
            artifact_id,
            repo: handoff_repo,
        }) => {
            let reference = handoff::artifact_ref(artifact_id);
            check_ref(&source.path, &reference)?;
            let resolved =
                git(handoff_repo, &["rev-parse", "--verify", &reference]).map_err(|_| {
                    PreparationError::InvalidPredecessor {
                        detail: "artifact ref does not resolve".into(),
                    }
                })?;
            if resolved != gate.head {
                return Err(PreparationError::InvalidPredecessor {
                    detail: "artifact ref does not resolve to produced".into(),
                });
            }
            if !is_ancestor(handoff_repo, &gate.base, &gate.head)? {
                return Err(PreparationError::InvalidPredecessor {
                    detail: "produced does not descend from the request base".into(),
                });
            }
            if let Some(target) = &gate.conflict_target {
                // The bound target is a raw source revision the worker
                // must merge; a bound-but-absent revision would stage a
                // workspace that can never resolve it, so refuse before
                // any tree exists. A stale operator mirror refreshes
                // from its configured origin once before refusing.
                if !refresh.ensure_commit(target) {
                    return Err(PreparationError::MissingBase {
                        detail: refresh
                            .failure_detail("conflict target is not present in the source"),
                    });
                }
            }
        }
        Some(PredecessorGate::SourceObject) => {
            // The adopted head is a commit in the source mirror (#382)
            // — the same presence and ancestry checks the handoff arm
            // applies, read against the mirror instead of the bare.
            if !refresh.ensure_commit(&gate.head) {
                return Err(PreparationError::MissingBase {
                    detail: refresh.failure_detail("produced object is not present in the source"),
                });
            }
            if !refresh.ensure_commit(&gate.base) {
                return Err(PreparationError::MissingBase {
                    detail: refresh.failure_detail("base object is not present in the source"),
                });
            }
            if !is_ancestor(&source.path, &gate.base, &gate.head)? {
                return Err(PreparationError::InvalidPredecessor {
                    detail: "produced does not descend from the request base".into(),
                });
            }
            if let Some(target) = &gate.conflict_target
                && !refresh.ensure_commit(target)
            {
                return Err(PreparationError::MissingBase {
                    detail: refresh.failure_detail("conflict target is not present in the source"),
                });
            }
        }
    }
    Ok(())
}

fn same_gate(a: &Gate, b: &Gate) -> bool {
    a.request.request_digest == b.request.request_digest
        && a.work.id.0 == b.work.id.0
        && a.branch == b.branch
        && a.workspace_id == b.workspace_id
        && a.base == b.base
        && a.head == b.head
        && a.predecessor == b.predecessor
        && a.conflict_target == b.conflict_target
        && a.declared_artifacts == b.declared_artifacts
}

fn revalidate(
    store: &impl Store,
    request_id: &str,
    source: &RepositorySource,
    handoff: Option<&HandoffLayout>,
    now_unix_seconds: i64,
    snapshot: &Gate,
    finalize: impl FnOnce() -> Result<(), PreparationError>,
) -> Result<(), PreparationError> {
    let inner: Result<Result<(), PreparationError>, StoreError> = store.transact(|tx| {
        Ok(
            gates(tx, request_id, source, handoff, now_unix_seconds).and_then(|fresh| {
                if !same_gate(&fresh, snapshot) {
                    return Err(PreparationError::InvalidRequest {
                        detail: "the durable request changed during preparation".into(),
                    });
                }
                finalize()
            }),
        )
    });
    match inner {
        Ok(result) => result,
        Err(e) => Err(PreparationError::Store(e)),
    }
}

fn unique_staging(control: &Path, work_id: &str) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    control.join(format!(
        "staging-{}-{}-{}-{}",
        isolation::sanitize_key(work_id),
        std::process::id(),
        nanos,
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ))
}

/// Import the bound conflict target into `repo_dir` from the
/// configured source — the object exists only there, never in the
/// handoff bare, and a remote-less workspace must resolve it to merge.
/// The fresh-build and the workspace-reuse paths run the same import.
fn import_conflict_target(
    repo_dir: &Path,
    source: &RepositorySource,
    target: &str,
) -> Result<(), PreparationError> {
    let src = source.path.to_string_lossy().into_owned();
    git_import(
        repo_dir,
        &[
            "fetch",
            "--no-tags",
            "--no-write-fetch-head",
            "--",
            &src,
            &format!("+{target}"),
        ],
        &src,
    )
    .map_err(|failure| PreparationError::MissingBase {
        detail: format!("conflict target could not be imported: {failure}"),
    })?;
    if git(repo_dir, &["cat-file", "-t", target])? != "commit" {
        return Err(PreparationError::MissingBase {
            detail: "conflict target is not present in the source".into(),
        });
    }
    Ok(())
}

fn build_staging(
    staging: &Path,
    base: &str,
    head: &str,
    branch: &str,
    predecessor: &Option<PredecessorGate>,
    conflict_target: Option<&str>,
    source: &RepositorySource,
) -> Result<(), PreparationError> {
    git(staging, &["init"])?;
    // A workspace is born with the residue excludes in place so
    // interpreter caches the first writer drops never dirty it.
    seed_residue_excludes(&staging.join(".git")).map_err(PreparationError::Io)?;
    match predecessor {
        None => {
            // Trust boundary: `source.path` is the operator-configured
            // local mirror (the dispatch profile's `source_path`), never
            // a worker workspace, so fetching from it is inside the
            // trust boundary. `git fetch <path>` spawns `git-upload-pack`
            // in that source; git strips `GIT_CONFIG_PARAMETERS` (the
            // `-c` scope) and `GIT_CONFIG_COUNT` (the environment scope)
            // from the spawned server's environment, so
            // `GIT_CONFIG_ARGS`/`git_env` cannot unset its repo-local
            // config. What the server does read is the trusted source's
            // own configuration, exec-capable keys included; that is
            // trusted input because the mirror is installation-owned,
            // and the untrusted worker workspace is never a fetch
            // source.
            let src = source.path.to_string_lossy().into_owned();
            git_import(
                staging,
                &[
                    "fetch",
                    "--no-tags",
                    "--no-write-fetch-head",
                    "--",
                    &src,
                    base,
                ],
                &src,
            )
            .map_err(|failure| PreparationError::MissingBase {
                detail: format!("base object could not be imported: {failure}"),
            })?;
            if git(staging, &["cat-file", "-t", base])? != "commit" {
                return Err(PreparationError::MissingBase {
                    detail: "base object is not present in the source".into(),
                });
            }
        }
        Some(PredecessorGate::Handoff {
            artifact_id,
            repo: handoff_repo,
        }) => {
            // Trust boundary: the handoff repository is
            // installation-owned and holds only verified imported
            // objects, so it is inside the trust boundary just like the
            // operator-configured source mirror. `git fetch <path>`
            // still spawns `git-upload-pack` in it and that server keeps
            // its own repo-local config, because git strips the client
            // `-c`/environment config from the spawned server; that
            // config is installation-owned, and the untrusted workspace
            // is never a fetch source.
            let src = handoff_repo.to_string_lossy().into_owned();
            let reference = handoff::artifact_ref(artifact_id);
            git_import(
                staging,
                &[
                    "fetch",
                    "--no-tags",
                    "--no-write-fetch-head",
                    "--",
                    &src,
                    &format!("+{reference}"),
                ],
                &src,
            )
            .map_err(|failure| PreparationError::InvalidPredecessor {
                detail: format!("predecessor objects could not be imported: {failure}"),
            })?;
            if git(staging, &["cat-file", "-t", head])? != "commit" {
                return Err(PreparationError::InvalidPredecessor {
                    detail: "produced object is not present after import".into(),
                });
            }
            if git(staging, &["cat-file", "-t", base])? != "commit" {
                return Err(PreparationError::InvalidPredecessor {
                    detail: "request base is not reachable from the predecessor".into(),
                });
            }
            if let Some(target) = conflict_target {
                // A conflict-repair Fix binds a post-merge target
                // revision the worker must merge into the produced
                // head; the handoff bare does not carry it, so import
                // the raw object from the configured source repo the
                // same way the Coding arm imports the base.
                import_conflict_target(staging, source, target)?;
            }
        }
        Some(PredecessorGate::SourceObject) => {
            // The adopted head is a commit in the operator-configured
            // source mirror (#382) — fetched by object id under the
            // same upload-pack allowance the Coding arm's base fetch
            // relies on.
            let src = source.path.to_string_lossy().into_owned();
            git_import(
                staging,
                &[
                    "fetch",
                    "--no-tags",
                    "--no-write-fetch-head",
                    "--",
                    &src,
                    &format!("+{head}"),
                ],
                &src,
            )
            .map_err(|failure| PreparationError::InvalidPredecessor {
                detail: format!("predecessor objects could not be imported: {failure}"),
            })?;
            if git(staging, &["cat-file", "-t", head])? != "commit" {
                return Err(PreparationError::InvalidPredecessor {
                    detail: "produced object is not present after import".into(),
                });
            }
            if git(staging, &["cat-file", "-t", base])? != "commit" {
                return Err(PreparationError::InvalidPredecessor {
                    detail: "request base is not reachable from the predecessor".into(),
                });
            }
            if let Some(target) = conflict_target {
                import_conflict_target(staging, source, target)?;
            }
        }
    }
    git(staging, &["branch", "taisan-base", base])?;
    git(staging, &["checkout", "-b", branch, head])?;
    if git(staging, &["rev-parse", "--verify", "HEAD"])? != head {
        return Err(PreparationError::Git {
            detail: "checkout did not land on the pinned head".into(),
        });
    }
    if git(
        staging,
        &["rev-parse", "--verify", "refs/heads/taisan-base"],
    )? != base
    {
        return Err(PreparationError::Git {
            detail: "staged workspace base differs from the pinned base".into(),
        });
    }
    if !git(staging, &["status", "--porcelain"])?.is_empty() {
        return Err(PreparationError::Git {
            detail: "staging is not clean after checkout".into(),
        });
    }
    if staging.join(".git/objects/info/alternates").exists() {
        return Err(PreparationError::Git {
            detail: "staging carries object alternates".into(),
        });
    }
    if !git(staging, &["remote"])?.is_empty() {
        return Err(PreparationError::Git {
            detail: "staging carries remotes".into(),
        });
    }
    Ok(())
}

fn prepare_locked(
    store: &impl Store,
    workspace_root: &Path,
    handoff: Option<&HandoffLayout>,
    request_id: &str,
    source: &RepositorySource,
    now_unix_seconds: i64,
    gate: Gate,
) -> Result<PreparedWorkspace, PreparationError> {
    match std::fs::symlink_metadata(workspace_root) {
        Ok(m) if m.file_type().is_symlink() => {
            return Err(PreparationError::WorkspaceConflict {
                detail: "workspace root is a symlink".into(),
            });
        }
        Ok(m) if !m.is_dir() => {
            return Err(PreparationError::WorkspaceConflict {
                detail: "workspace root is not a directory".into(),
            });
        }
        Ok(_) => {}
        Err(e) => return Err(PreparationError::Io(e)),
    }
    let workspace_root = workspace_root
        .canonicalize()
        .map_err(PreparationError::Io)?;
    let final_path = workspace_root.join(&gate.workspace_id);
    let control = control_area(&workspace_root);
    match std::fs::symlink_metadata(&control) {
        Ok(m) => {
            if m.file_type().is_symlink() || !m.is_dir() {
                return Err(PreparationError::WorkspaceConflict {
                    detail: "control area is a symlink".into(),
                });
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            // A racing prepare may create the control area between the
            // check and the create — AlreadyExists is not a conflict,
            // but the winner's entry still has to be a real directory.
            if let Err(e) = std::fs::create_dir(&control) {
                if e.kind() == std::io::ErrorKind::AlreadyExists {
                    let m = std::fs::symlink_metadata(&control).map_err(PreparationError::Io)?;
                    if m.file_type().is_symlink() || !m.is_dir() {
                        return Err(PreparationError::WorkspaceConflict {
                            detail: "control area is a symlink".into(),
                        });
                    }
                } else {
                    return Err(PreparationError::Io(e));
                }
            }
        }
        Err(e) => return Err(PreparationError::Io(e)),
    }
    let stamp_authority = self_effect::load_or_create_authority(&control)
        .map_err(|error| PreparationError::Io(std::io::Error::other(error.to_string())))?;
    let stamp_execution = ExecutionId(gate.request.execution_id.clone());
    let stamp_invocation = InvocationId(gate.request.invocation_id.clone());
    let receipt_stamp = ReceiptStamp {
        authority: &stamp_authority,
        execution_id: &stamp_execution,
        invocation_id: &stamp_invocation,
    };
    let _flock = acquire_flock(&lock_path(&control, &gate.work.id.0))?;
    let receipt = read_receipt(&control, &gate.work.id.0)?;
    let same_pin = |r: &Receipt| {
        r.work_id == gate.work.id.0
            && r.host == gate.request.repository.host
            && r.repository == gate.request.repository.repository
            && r.branch == gate.branch
            && r.base == gate.base
    };
    match std::fs::symlink_metadata(&final_path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(PreparationError::WorkspaceConflict {
                    detail: "workspace path is a symlink".into(),
                });
            }
            // A still-empty `ws-<work>` is residue a launch created
            // but never populated — the pre-#764 review launch ran
            // `create_dir_all` on the shared checkout and left exactly
            // that; no receipt could ever bind it, and an empty
            // directory carries no foreign content the receipt gate
            // exists to refuse. Reclaim it and take the fresh-build
            // path: `remove_dir` is itself the race check — a
            // directory that gained entries since the read fails the
            // call and stays evidence for the verdicts below.
            let reclaimed_residue = meta.is_dir()
                && std::fs::read_dir(&final_path)
                    .map(|mut entries| entries.next().is_none())
                    .unwrap_or(false)
                && std::fs::remove_dir(&final_path).is_ok();
            if !reclaimed_residue {
                let receipt =
                    receipt
                        .as_ref()
                        .ok_or_else(|| PreparationError::WorkspaceConflict {
                            detail: "workspace exists without a receipt".into(),
                        })?;
                if !same_pin(receipt) {
                    return Err(PreparationError::WorkspaceConflict {
                        detail: "workspace exists under a different pin".into(),
                    });
                }
                let reused = if receipt.request_digest == gate.request.request_digest {
                    if receipt.head != gate.head {
                        return Err(PreparationError::WorkspaceConflict {
                            detail: "receipt head disagrees with the request pin".into(),
                        });
                    }
                    verify_existing(
                        &final_path,
                        &gate.branch,
                        &gate.base,
                        &gate.head,
                        &gate.declared_artifacts,
                    )?;
                    // The reused receipt may carry no stamp — or a stale
                    // one — after a crash in a previous commit-then-stamp
                    // window; converge it under the same flock.
                    let control = control.clone();
                    let work_id = gate.work.id.0.clone();
                    // The stamp binds the receipt bytes durable at the
                    // receipt path — read them back rather than trusting a
                    // re-serialization to reproduce the same encoding.
                    let receipt_bytes = std::fs::read(receipt_path(&control, &gate.work.id.0))
                        .map_err(PreparationError::Io)?;
                    revalidate(
                        store,
                        request_id,
                        source,
                        handoff,
                        now_unix_seconds,
                        &gate,
                        move || {
                            ensure_receipt_stamp(
                                &control,
                                &work_id,
                                &receipt_bytes,
                                Some(receipt_stamp),
                            )
                        },
                    )?;
                    true
                } else {
                    match verify_existing(
                        &final_path,
                        &gate.branch,
                        &gate.base,
                        &gate.head,
                        &gate.declared_artifacts,
                    ) {
                        Ok(()) => {
                            // A different durable request of the same Work may
                            // take over the managed workspace — a retried
                            // Execution's fresh Coding request or a Fix
                            // continuing from an acknowledged predecessor —
                            // only after the live tree proves it still matches
                            // this request's pins; the receipt is then
                            // re-bound to the new digest. A tree whose only
                            // delta is untracked files at this request's
                            // declared artifact paths verifies too: that is
                            // the previous round's expected output, not dirt.
                            let control = control.clone();
                            let work_id = gate.work.id.0.clone();
                            let request_digest = gate.request.request_digest.clone();
                            let head = gate.head.clone();
                            revalidate(
                                store,
                                request_id,
                                source,
                                handoff,
                                now_unix_seconds,
                                &gate,
                                move || {
                                    write_receipt(
                                        &control,
                                        &work_id,
                                        &Receipt {
                                            request_digest,
                                            head,
                                            ..receipt.clone()
                                        },
                                        Some(receipt_stamp),
                                    )
                                },
                            )?;
                            true
                        }
                        // A tree that does not verify under this request's
                        // pins — dirty, advanced, or otherwise off-pin — is
                        // the preserved evidence a failed run left behind
                        // (the expected post-`artifact_recovery` state), not
                        // a refusal. Move it aside under the bounded archive
                        // and fall through to the fresh-build path below:
                        // the retried lane gets a clean tree at its own
                        // pins and the WIP is kept as evidence instead of
                        // blocking the retry on operator cleanup. Only a
                        // conflict verdict archives: an I/O failure still
                        // refuses so a transient error never moves the
                        // preserved tree.
                        Err(PreparationError::WorkspaceConflict { .. }) => {
                            archive_preserved_tree(
                                &workspace_root,
                                &gate.work.id.0,
                                &receipt.request_digest,
                            )?;
                            false
                        }
                        Err(e) => return Err(e),
                    }
                };
                if reused {
                    if let Some(target) = &gate.conflict_target {
                        // The reused tree pins the produced head but was built
                        // before this request bound the conflict target — the
                        // object the remote-less worker must merge. Import it
                        // from the configured source exactly as a fresh build
                        // does; the pin checks above already proved the tree.
                        import_conflict_target(&final_path, source, target)?;
                    }
                    return Ok(PreparedWorkspace {
                        path: final_path,
                        branch: gate.branch,
                        base: gate.base,
                        head: gate.head,
                        request_digest: gate.request.request_digest,
                    });
                }
                // Otherwise the preserved tree was just archived and
                // `final_path` is free; the shared build below lands a
                // clean tree at this request's pins and re-binds the
                // receipt.
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(PreparationError::Io(e)),
    }
    if let Some(receipt) = &receipt {
        if !same_pin(receipt) {
            return Err(PreparationError::WorkspaceConflict {
                detail: "receipt belongs to a different pin".into(),
            });
        }
        if receipt.request_digest == gate.request.request_digest && receipt.head != gate.head {
            return Err(PreparationError::WorkspaceConflict {
                detail: "receipt head disagrees with the request pin".into(),
            });
        }
        // A different digest under the same pin rebuilds at this
        // request's pins: the tree is gone — missing, or moved aside
        // under the bounded archive above as preserved evidence — so
        // `build_staging` lands exactly on the gate.
    }
    let staging = unique_staging(&control, &gate.work.id.0);
    std::fs::create_dir(&staging).map_err(PreparationError::Io)?;
    let staged: Result<(), PreparationError> = (|| {
        build_staging(
            &staging,
            &gate.base,
            &gate.head,
            &gate.branch,
            &gate.predecessor,
            gate.conflict_target.as_deref(),
            source,
        )?;
        verify_git_dir_safe(&staging.join(".git"))?;
        revalidate(
            store,
            request_id,
            source,
            handoff,
            now_unix_seconds,
            &gate,
            || {
                write_receipt(
                    &control,
                    &gate.work.id.0,
                    &Receipt {
                        request_digest: gate.request.request_digest.clone(),
                        work_id: gate.work.id.0.clone(),
                        host: gate.request.repository.host.clone(),
                        repository: gate.request.repository.repository.clone(),
                        branch: gate.branch.clone(),
                        base: gate.base.clone(),
                        head: gate.head.clone(),
                    },
                    Some(receipt_stamp),
                )?;
                rename_noreplace(&staging, &final_path)?;
                fsync_dir(&workspace_root)
            },
        )
    })();
    if staged.is_err() {
        let _ = std::fs::remove_dir_all(&staging);
    }
    staged?;
    Ok(PreparedWorkspace {
        path: final_path,
        branch: gate.branch,
        base: gate.base,
        head: gate.head,
        request_digest: gate.request.request_digest,
    })
}

/// Remove the prepare receipt one Work holds — the
/// launch-abandonment counterpart of reclaiming the workspace tree:
/// the receipt lives in the sibling `.prepare` control area, not
/// inside `ws-<work>`, so a deleted workspace still leaves the
/// receipt a retry would refuse on ("receipt belongs to another
/// request"). A missing receipt is a no-op; a symlink at the path is
/// removed as a link, never followed.
pub fn release_receipt(workspace_root: &Path, work_id: &str) {
    let control = control_area(workspace_root);
    let _ = std::fs::remove_file(receipt_path(&control, work_id));
    self_effect::remove_stamp(
        &control.join(SELF_EFFECT_DIR),
        &format!("workspace:ws-{work_id}/receipt"),
    );
}

/// The request digest the live `ws-<work>` receipt binds — the
/// durable proof of which request owns the managed tree. The handoff
/// export reader uses it to tell "the tree still belongs to the
/// producing request" (the live tree is the export source) from "a
/// successor re-bound the tree" (the row's source must be its
/// archived copy). A missing, unreadable, or corrupt receipt proves
/// no ownership — the caller treats that as absent evidence, never
/// as "the live tree is safe to read".
pub fn live_request_digest(workspace_root: &Path, work_id: &str) -> Option<String> {
    let control = control_area(workspace_root);
    read_receipt(&control, work_id)
        .ok()
        .flatten()
        .map(|r| r.request_digest)
}

/// The base commit pinned by the live `ws-<work>` prepare receipt, if
/// one exists and names this Work. Used when a v2 Coding request
/// retries a Work whose only prior Coding invocations are bodyless
/// legacy v1 rows: the existing workspace receipt's base is reused
/// instead of resolving a moved target fresh and provoking a
/// `same_pin` WorkspaceConflict.
pub(crate) fn live_receipt_base(
    workspace_root: &Path,
    work_id: &str,
) -> Result<Option<String>, PreparationError> {
    let control = control_area(workspace_root);
    match read_receipt(&control, work_id)? {
        Some(receipt) if receipt.work_id == work_id && is_hex_sha1(&receipt.base) => {
            Ok(Some(receipt.base))
        }
        _ => Ok(None),
    }
}

/// Whether a live `ws-<work>` path exists and is not an empty residue
/// directory. Used to fail closed when a bodyless legacy Coding history
/// has an existing workspace but neither its receipt nor a handoff
/// records the pinned base.
pub(crate) fn live_workspace_has_content(
    workspace_root: &Path,
    work_id: &str,
) -> Result<bool, PreparationError> {
    let path = workspace_root.join(format!("ws-{work_id}"));
    match std::fs::symlink_metadata(&path) {
        Ok(meta) if meta.file_type().is_symlink() || !meta.is_dir() => Ok(true),
        Ok(_) => Ok(std::fs::read_dir(&path)
            .map(|mut entries| entries.next().is_some())
            .unwrap_or(true)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(PreparationError::Io(error)),
    }
}

/// Reclaim archived preserved trees no incomplete handoff row still
/// names — `keep` holds the 16-char request-digest suffixes of
/// entries `drive_handoffs` may still read as export sources, so a
/// refused launch's release never destroys a producing tree whose
/// row has not exported. Entries no row names travel with `ws-<work>`
/// instead of accumulating for the installation's lifetime, and the
/// directory itself is removed only once nothing it held survives.
/// `release_receipt`'s discipline: a missing archive is a no-op, a
/// symlinked entry is unlinked, never followed, and a foreign
/// non-directory occupier stays as evidence of an unknown writer.
pub fn release_archive(
    workspace_root: &Path,
    work_id: &str,
    keep: &std::collections::BTreeSet<String>,
) {
    let dir = work_archive_dir(workspace_root, work_id);
    match std::fs::symlink_metadata(&dir) {
        Ok(m) if m.file_type().is_symlink() => {
            let _ = std::fs::remove_file(&dir);
        }
        Ok(m) if m.is_dir() => {
            if let Ok(entries) = std::fs::read_dir(&dir) {
                for entry in entries.flatten() {
                    let Ok(file_type) = entry.file_type() else {
                        continue;
                    };
                    let name = entry.file_name();
                    let Some(name) = name.to_str() else {
                        continue;
                    };
                    if !file_type.is_dir() || !name.starts_with("preserved-") {
                        continue;
                    }
                    let suffix = name.rsplit('-').next().unwrap_or_default();
                    if !suffix.is_empty() && keep.contains(suffix) {
                        continue;
                    }
                    let _ = std::fs::remove_dir_all(entry.path());
                }
            }
            let empty = std::fs::read_dir(&dir)
                .map(|mut d| d.next().is_none())
                .unwrap_or(false);
            if empty {
                let _ = std::fs::remove_dir(&dir);
            }
        }
        _ => {}
    }
}

pub fn prepare(
    store: &impl Store,
    workspace_root: &Path,
    handoff: Option<&HandoffLayout>,
    request_id: &str,
    source: &RepositorySource,
    now_unix_seconds: i64,
) -> Result<PreparedWorkspace, PreparationError> {
    let gated: Result<Result<Gate, PreparationError>, StoreError> =
        store.transact_deferred(|tx| Ok(gates(tx, request_id, source, handoff, now_unix_seconds)));
    let gate = match gated {
        Ok(result) => result?,
        Err(e) => return Err(PreparationError::Store(e)),
    };
    validate_git_gate(&gate, source)?;
    prepare_locked(
        store,
        workspace_root,
        handoff,
        request_id,
        source,
        now_unix_seconds,
        gate,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn argv(command: &str) -> Vec<String> {
        vec!["/bin/sh".into(), "-c".into(), command.into()]
    }

    #[test]
    fn oversized_output_is_a_bounded_typed_error_not_a_deadlock() {
        let dir = std::env::temp_dir();
        let err = bounded_run(
            &argv("head -c 6000000 /dev/zero"),
            &dir,
            Duration::from_secs(10),
        )
        .unwrap_err();
        assert!(matches!(err, PreparationError::Git { .. }), "{err:?}");
    }

    #[test]
    fn rename_noreplace_refuses_an_existing_destination() {
        let dir = std::env::temp_dir().join(format!("rename-noreplace-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("stage")).unwrap();
        std::fs::create_dir_all(dir.join("final")).unwrap();
        std::fs::write(dir.join("stage/x"), "s").unwrap();
        let err = rename_noreplace(&dir.join("stage"), &dir.join("final")).unwrap_err();
        assert!(
            matches!(err, PreparationError::WorkspaceConflict { .. }),
            "{err:?}"
        );
        assert!(dir.join("stage/x").exists());
        assert!(dir.join("final").is_dir());
        assert!(!dir.join("final/x").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_overrun_deadline_is_a_typed_error() {
        let dir = std::env::temp_dir();
        let err = bounded_run(&argv("sleep 30"), &dir, Duration::from_millis(200)).unwrap_err();
        assert!(matches!(err, PreparationError::Git { .. }), "{err:?}");
    }

    fn temp_repo(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "workloop-ws-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let status = std::process::Command::new("git")
            .arg("-C")
            .arg(&dir)
            .args(["init", "-q", "-b", "main"])
            .status()
            .unwrap();
        assert!(status.success(), "git init for unit fixture");
        dir
    }

    fn fixture_source(path: &Path) -> RepositorySource {
        use workloop_core::identity::{HostInstanceId, RepositoryId};
        RepositorySource {
            repository: RepositoryRef {
                host: HostInstanceId::trusted("fixture"),
                repository: RepositoryId::trusted("repo"),
            },
            path: path.to_path_buf(),
        }
    }

    /// #867: a waiter that cannot acquire the mirror refresh lock
    /// inside the bound reports the skip with its stage instead of
    /// falling through to the generic missing-base detail.
    #[test]
    fn issue_867_lock_contention_is_reported_as_a_skipped_refresh_stage() {
        let dir = temp_repo("lock-contention");
        let source = fixture_source(&dir);
        let lock = source_refresh_lock(&source.path);
        let held = Arc::clone(&lock);
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            let _guard = held.lock().unwrap();
            let _ = ready_tx.send(());
            // Hold the lock until the waiter has observed contention;
            // a fixed sleep races a descheduled test thread under load
            // and turns the lock refusal into an origin-absent refusal.
            let _ = release_rx.recv();
        });
        ready_rx.recv().unwrap();
        let mut refresh = SourceRefresh::new(&source);
        refresh.lock_wait = Duration::from_millis(5);
        let object = "1".repeat(40);
        assert!(!refresh.ensure_commit(&object));
        let detail = refresh.failure_detail("conflict target is not present in the source");
        assert!(
            detail.contains("refresh skipped at lock:"),
            "lock contention names the skipped stage: {detail}"
        );
        assert_ne!(detail, "conflict target is not present in the source");
        release_tx.send(()).unwrap();
        holder.join().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #867: an expired refresh deadline is reported at the fetch
    /// stage (not swallowed into the generic missing-base detail).
    #[test]
    fn issue_867_expired_refresh_deadline_is_reported_at_the_fetch_stage() {
        let dir = temp_repo("deadline");
        let status = std::process::Command::new("git")
            .arg("-C")
            .arg(&dir)
            .args([
                "remote",
                "add",
                "origin",
                "file:///nonexistent/workloop-origin-deadline",
            ])
            .status()
            .unwrap();
        assert!(status.success());
        let source = fixture_source(&dir);
        let mut refresh = SourceRefresh::new(&source);
        refresh.deadline = Some(Instant::now());
        let object = "1".repeat(40);
        assert!(!refresh.ensure_commit(&object));
        let detail = refresh.failure_detail("base object is not present in the source");
        assert!(
            detail.contains("refresh failed at fetch_refs: refresh deadline expired"),
            "deadline expiry names the fetch stage: {detail}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #867: timeout rendering and bounded credential-free excerpts
    /// hold for URL-shaped tokens, userinfo, and the mirror's own URL
    /// path — with every secret inside the first 200 bytes so each
    /// redaction branch is non-vacuously exercised, and control-heavy
    /// output flattened and bounded.
    #[test]
    fn issue_867_timeout_renders_and_excerpts_are_bounded_and_redacted() {
        assert_eq!(
            RefreshFetchFailure::from_exchange(ExchangeError::Deadline {
                reason: "elapsed".into()
            })
            .render(),
            "timed out"
        );
        assert_eq!(
            RefreshDiagnostic::absent().to_string(),
            "object not on origin"
        );
        let origin = "https://user:secret-pass@example.invalid/secret-org/secret-repo.git";
        let raw = format!(
            "fatal: unable to access '{origin}': user:secret-pass@example.invalid:secret-org {}",
            "control\u{1}\u{2028}text ".repeat(80)
        );
        let excerpt = bounded_git_excerpt(raw.as_bytes(), Some(origin));
        assert!(
            excerpt.len() <= REFRESH_DIAGNOSTIC_EXCERPT_BYTES,
            "excerpt bounded to {REFRESH_DIAGNOSTIC_EXCERPT_BYTES}: {} bytes",
            excerpt.len()
        );
        assert!(
            excerpt.starts_with("fatal: unable to access"),
            "the excerpt still carries git's error: {excerpt}"
        );
        assert!(
            excerpt.contains("[stderr truncated]"),
            "long output is clipped and flagged: {excerpt}"
        );
        assert!(!excerpt.contains("secret-pass"), "{excerpt}");
        assert!(!excerpt.contains("secret-org"), "{excerpt}");
        assert!(!excerpt.contains("secret-repo"), "{excerpt}");
        assert!(!excerpt.contains("\u{1}") && !excerpt.contains('\u{2028}'));

        let slashless = bounded_git_excerpt(
            b"fatal: unable to access 'secret-org/secret-repo.git': failed",
            Some(origin),
        );
        assert!(!slashless.contains("secret-org"), "{slashless}");
        assert!(!slashless.contains("secret-repo"), "{slashless}");
        assert!(slashless.contains("<origin>"), "{slashless}");

        // Short single-component paths must not rewrite unrelated
        // diagnostic words as substrings.
        assert_eq!(
            redact_git_diagnostic(b"does not appear: git failed", Some("file:///app")),
            "does not appear: git failed"
        );
        assert_eq!(
            redact_git_diagnostic(b"fatal: git upload-pack: not our ref", Some("file:///git")),
            "fatal: git upload-pack: not our ref"
        );
        assert_eq!(
            redact_git_diagnostic(b"fatal: '/app' missing", Some("file:///app")),
            "fatal: '<origin>' missing"
        );

        // Paths containing whitespace and path continuations still
        // redact, while a longer unrelated component is untouched.
        let spaced = redact_git_diagnostic(
            b"fatal: '/tmp/my mirror/secret repo' missing",
            Some("/tmp/my mirror/secret repo"),
        );
        assert!(!spaced.contains("my mirror"), "{spaced}");
        assert!(!spaced.contains("secret repo"), "{spaced}");
        assert!(spaced.contains("<origin>"), "{spaced}");
        let subpath = redact_git_diagnostic(
            b"fatal: '/tmp/source/sub/file' missing",
            Some("/tmp/source"),
        );
        assert!(!subpath.contains("/tmp/source"), "{subpath}");
        assert!(subpath.contains("<origin>"), "{subpath}");
        let trailing = redact_git_diagnostic(b"fatal: '/tmp/source/' missing", Some("/tmp/source"));
        assert!(!trailing.contains("/tmp/source"), "{trailing}");
        assert_eq!(
            redact_git_diagnostic(b"fatal: '/tmp/source2' unrelated", Some("/tmp/source")),
            "fatal: '/tmp/source2' unrelated"
        );
    }

    /// #867: the diagnostic capture path keeps the bounded-exchange
    /// overflow classification and renders it as a refresh failure.
    #[test]
    fn issue_867_stderr_overflow_is_a_bounded_fetch_failure() {
        let argv = vec![
            "/bin/sh".into(),
            "-c".into(),
            "head -c 20000 /dev/zero >&2".into(),
        ];
        let env = WorkerEnv {
            vars: vec![("PATH".into(), "/usr/bin:/bin".into())],
        };
        let error = bounded::exchange_capturing_stderr(
            &argv,
            Path::new("/tmp"),
            &env,
            &[],
            &GIT_BOUNDS,
            Duration::from_secs(10),
        )
        .unwrap_err();
        assert!(
            matches!(error, ExchangeError::StderrOverflow),
            "stderr over the drain bound is a typed overflow: {error:?}"
        );
        assert_eq!(
            RefreshFetchFailure::from_exchange(error).render(),
            "stderr overflow"
        );
    }

    /// #867: a staging import fetch failure carries the bounded git
    /// exit/excerpt detail instead of only the generic import message.
    #[test]
    fn issue_867_staging_import_fetch_failure_carries_bounded_git_excerpt() {
        let dir = temp_repo("import-failure");
        let source = fixture_source(&dir.join("missing-source"));
        let target = "1".repeat(40);
        let err = import_conflict_target(&dir, &source, &target).unwrap_err();
        let detail = err.to_string();
        assert!(
            detail.starts_with("missing base: conflict target could not be imported: exit "),
            "staging import failure names git exit: {detail}"
        );
        assert!(
            detail.contains("does not appear to be a git repository")
                || detail.contains("No such file or directory"),
            "staging import failure carries a git excerpt: {detail}"
        );
        assert!(
            !detail.contains("missing-source"),
            "the staging import detail redacts the source repository path: {detail}"
        );
        assert!(detail.len() < 700, "detail stays bounded: {}", detail.len());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn declared_paths_render_in_porcelain_form_or_nothing() {
        assert_eq!(
            declared_porcelain_path("artifact.json").as_deref(),
            Some("artifact.json")
        );
        assert_eq!(
            declared_porcelain_path("./artifact.json").as_deref(),
            Some("artifact.json")
        );
        assert_eq!(
            declared_porcelain_path("store//out.json").as_deref(),
            Some("store/out.json")
        );
        assert_eq!(
            declared_porcelain_path("a/./b/c.json").as_deref(),
            Some("a/b/c.json")
        );
        assert_eq!(declared_porcelain_path(""), None);
        assert_eq!(declared_porcelain_path("/abs.json"), None);
        assert_eq!(declared_porcelain_path("../escape.json"), None);
        assert_eq!(declared_porcelain_path("a/../../escape"), None);
    }

    #[test]
    fn live_workspace_content_probe_propagates_non_notfound_errors() {
        let root = std::env::temp_dir().join(format!(
            "workloop-ws-content-probe-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        assert!(
            !live_workspace_has_content(&root, "w-none").unwrap(),
            "a missing ws-<work> is the only absent answer"
        );
        let not_a_dir = root.join("not-a-dir");
        std::fs::write(&not_a_dir, "x").unwrap();
        let err = live_workspace_has_content(&not_a_dir, "w-1")
            .expect_err("non-NotFound metadata errors must propagate, never read as no content");
        assert!(matches!(err, PreparationError::Io(_)), "{err:?}");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn source_origin_probe_failure_refuses_and_absent_origin_is_distinct() {
        let root = std::env::temp_dir().join(format!(
            "workloop-origin-probe-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        test_git(&root, &["init", "-b", "main"]);
        assert!(
            matches!(source_origin(&root), OriginCheck::Absent),
            "a repo with no origin remote is the only absent-origin answer"
        );
        test_git(&root, &["remote", "add", "origin", "/tmp/example-origin"]);
        assert!(
            matches!(source_origin(&root), OriginCheck::Configured(_)),
            "a configured origin is reported with its URL"
        );
        test_git(
            &root,
            &["config", "url.https://expanded.invalid/.insteadOf", "gh:"],
        );
        test_git(&root, &["remote", "set-url", "origin", "gh:owner/repo.git"]);
        match source_origin(&root) {
            OriginCheck::Configured(url) => assert_eq!(
                url, "https://expanded.invalid/owner/repo.git",
                "source_origin reports the expanded URL fetch will use"
            ),
            _ => panic!("expected configured expanded origin"),
        }
        // An empty configured URL is a configured-but-unusable remote,
        // never "no origin remote".
        test_git(&root, &["config", "remote.origin.url", ""]);
        assert!(
            matches!(source_origin(&root), OriginCheck::Failed(_)),
            "an empty configured origin URL must fail closed"
        );
        // A fetch-only remote with no URL is likewise configured but
        // unusable (get-url falls back to the remote name).
        test_git(&root, &["config", "--unset", "remote.origin.url"]);
        test_git(
            &root,
            &[
                "config",
                "remote.origin.fetch",
                "+refs/heads/*:refs/remotes/origin/*",
            ],
        );
        assert!(
            matches!(source_origin(&root), OriginCheck::Failed(_)),
            "a remote with no configured URL must fail closed"
        );
        // Exit 2 is Absent only when no remote.origin.* key exists; a
        // configured-but-unusable remote refuses as Failed.
        assert!(matches!(
            classify_origin_exit2(Ok(false)),
            OriginCheck::Absent
        ));
        assert!(matches!(
            classify_origin_exit2(Ok(true)),
            OriginCheck::Failed(_)
        ));
        assert!(matches!(
            classify_origin_exit2(Err(())),
            OriginCheck::Failed(_)
        ));
        let config = root.join(".git/config");
        let mut bytes = std::fs::read(&config).unwrap();
        bytes.extend_from_slice(b"\n[bad]\ninvalid config line\n");
        std::fs::write(&config, bytes).unwrap();
        assert!(
            matches!(source_origin(&root), OriginCheck::Failed(_)),
            "a failed origin probe must refuse, never read as no remote"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn source_probe_failures_propagate_instead_of_falling_back() {
        let root = std::env::temp_dir().join(format!(
            "workloop-branch-probe-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        test_git(&root, &["init", "-b", "main"]);
        test_git(&root, &["config", "user.email", "t@t"]);
        test_git(&root, &["config", "user.name", "t"]);
        std::fs::write(root.join("seed.txt"), "base").unwrap();
        test_git(&root, &["add", "."]);
        test_git(&root, &["commit", "-m", "base"]);

        assert!(check_ref(&root, "refs/heads/main").is_ok());
        assert!(matches!(
            check_ref(&root, "refs/heads/bad ref"),
            Err(PreparationError::InvalidRequest { .. })
        ));
        let origin_head = root.join(".git/refs/remotes/origin/HEAD");
        std::fs::create_dir_all(origin_head.parent().unwrap()).unwrap();
        std::fs::write(&origin_head, "garbage\n").unwrap();
        let err = source_symbolic_branch(&root, "refs/remotes/origin/HEAD", "refs/remotes/origin/")
            .expect_err("a corrupt symref probe is an error, not an absent branch");
        assert!(
            matches!(err, PreparationError::MissingBase { .. }),
            "{err:?}"
        );
        let err = source_target_branch(&root, None, true)
            .expect_err("a failed branch probe refuses instead of falling back to main");
        assert!(
            matches!(err, PreparationError::MissingBase { .. }),
            "{err:?}"
        );

        let config = root.join(".git/config");
        let mut bytes = std::fs::read(&config).unwrap();
        bytes.extend_from_slice(b"\n[bad]\ninvalid config line\n");
        std::fs::write(&config, bytes).unwrap();
        assert!(matches!(
            source_ref_commit(&root, "refs/heads/main"),
            Err(PreparationError::MissingBase { .. })
        ));
        assert!(matches!(
            source_branch_candidates(&root, false),
            Err(PreparationError::MissingBase { .. })
        ));
        assert!(matches!(
            check_ref(&root.join("missing-dir"), "refs/heads/main"),
            Err(PreparationError::Git { .. })
        ));
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn source_align_head_update_args_carry_the_expected_old_value() {
        let attached = source_align_head_update_args(true, "refs/heads/main", "aa", Some("bb"))
            .expect("an observed old object builds the guarded update");
        assert_eq!(attached, ["update-ref", "refs/heads/main", "aa", "bb"]);
        let detached = source_align_head_update_args(false, "refs/heads/main", "aa", Some("bb"))
            .expect("an observed old object builds the guarded update");
        assert_eq!(detached, ["update-ref", "--no-deref", "HEAD", "aa", "bb"]);
        let unborn = source_align_head_update_args(true, "refs/heads/main", "aa", None)
            .expect("an attached unborn branch creates only if absent");
        assert_eq!(
            unborn,
            [
                "update-ref",
                "refs/heads/main",
                "aa",
                "0000000000000000000000000000000000000000"
            ]
        );
        assert_eq!(
            source_align_head_update_args(false, "refs/heads/main", "aa", None),
            None,
            "an unguarded detached unborn update is refused rather than emitted"
        );
    }

    #[test]
    fn source_refresh_lock_child_holder() {
        let Ok(lock_path) = std::env::var("WORKLOOP_TEST_REFRESH_LOCK_PATH") else {
            return;
        };
        let ready = std::env::var("WORKLOOP_TEST_REFRESH_LOCK_READY").unwrap();
        let release = std::env::var("WORKLOOP_TEST_REFRESH_LOCK_RELEASE").unwrap();
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)
            .unwrap();
        assert_eq!(unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) }, 0);
        std::fs::write(&ready, "ready").unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while !Path::new(&release).exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn cross_process_refresh_lock_contention_fails_closed_within_the_wait() {
        let root = std::env::temp_dir().join(format!(
            "workloop-refresh-flock-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        test_git(&root, &["init", "-b", "main"]);
        let lock_path = source_refresh_lock_path(&root);
        assert_eq!(
            lock_path,
            root.join(".git/taisan-source-refresh.lock"),
            "the cross-process lock lives in the mirror's git dir"
        );
        let ready = root.join("ready");
        let release = root.join("release");
        let exe = std::env::current_exe().unwrap();
        let mut child = std::process::Command::new(exe)
            .args([
                "workspace::tests::source_refresh_lock_child_holder",
                "--exact",
                "--nocapture",
            ])
            .env("WORKLOOP_TEST_REFRESH_LOCK_PATH", &lock_path)
            .env("WORKLOOP_TEST_REFRESH_LOCK_READY", &ready)
            .env("WORKLOOP_TEST_REFRESH_LOCK_RELEASE", &release)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        for _ in 0..500 {
            if ready.exists() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            ready.exists(),
            "child holder acquired the cross-process lock"
        );
        let contended =
            acquire_refresh_file_lock(&root, Instant::now() + Duration::from_millis(200)).unwrap();
        assert!(
            contended.is_none(),
            "a second process fails closed within the bounded wait while the child holds the flock"
        );
        std::fs::write(&release, "go").unwrap();
        assert!(child.wait().unwrap().success());
        let reacquired =
            acquire_refresh_file_lock(&root, Instant::now() + Duration::from_secs(2)).unwrap();
        assert!(
            reacquired.is_some(),
            "the lock is acquirable once the holding process releases it"
        );
        drop(reacquired);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn source_align_head_moves_a_foreign_branch_at_the_target_commit() {
        let root = std::env::temp_dir().join(format!(
            "workloop-align-foreign-branch-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let origin = root.join("origin");
        let mirror = root.join("mirror");
        std::fs::create_dir_all(&origin).unwrap();
        test_git(&origin, &["init", "-b", "main"]);
        test_git(&origin, &["config", "user.email", "t@t"]);
        test_git(&origin, &["config", "user.name", "t"]);
        std::fs::write(origin.join("seed.txt"), "base").unwrap();
        test_git(&origin, &["add", "."]);
        test_git(&origin, &["commit", "-m", "base"]);
        let base = {
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(&origin)
                .args(["rev-parse", "HEAD"])
                .output()
                .unwrap();
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };
        test_git(
            &root,
            &[
                "clone",
                "--no-hardlinks",
                origin.to_str().unwrap(),
                mirror.to_str().unwrap(),
            ],
        );
        // A foreign local branch at the same commit as the resolved target.
        test_git(&mirror, &["checkout", "-b", "other"]);
        let resolved = resolve_coding_base(&mirror, None).expect("resolution succeeds");
        assert_eq!(resolved, base);
        let symbolic = std::process::Command::new("git")
            .arg("-C")
            .arg(&mirror)
            .args(["symbolic-ref", "--quiet", "HEAD"])
            .output()
            .unwrap();
        assert!(
            !symbolic.status.success(),
            "HEAD must detach from a foreign branch at the target commit"
        );
        let head = {
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(&mirror)
                .args(["rev-parse", "HEAD"])
                .output()
                .unwrap();
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };
        assert_eq!(head, base, "HEAD resolves the target commit");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn source_refresh_lock_path_resolves_a_gitfile_checkout() {
        let root = std::env::temp_dir().join(format!(
            "workloop-gitfile-lock-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let repo = root.join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        test_git(&repo, &["init", "-b", "main"]);
        test_git(&repo, &["config", "user.email", "t@t"]);
        test_git(&repo, &["config", "user.name", "t"]);
        std::fs::write(repo.join("seed.txt"), "base").unwrap();
        test_git(&repo, &["add", "."]);
        test_git(&repo, &["commit", "-m", "base"]);
        let wt = root.join("worktree");
        let wt_arg = wt.to_string_lossy().into_owned();
        test_git(&repo, &["worktree", "add", "-b", "wt", &wt_arg]);
        assert!(
            wt.join(".git").is_file(),
            "fixture: linked worktree has a gitfile, not a .git directory"
        );
        let lock_path = source_refresh_lock_path(&wt);
        assert!(
            lock_path.parent().is_some_and(|parent| parent.is_dir()),
            "the lock file resolves into the shared git dir: {lock_path:?}"
        );
        assert_eq!(
            lock_path.parent().unwrap().canonicalize().unwrap(),
            repo.join(".git").canonicalize().unwrap(),
            "linked worktrees lock the common git dir, not their per-worktree gitdir"
        );
        assert_ne!(lock_path, wt.join(".git/taisan-source-refresh.lock"));
        let acquired =
            acquire_refresh_file_lock(&wt, Instant::now() + Duration::from_secs(2)).unwrap();
        assert!(
            acquired.is_some(),
            "the gitfile checkout's lock file opens and locks without ENOTDIR"
        );
        drop(acquired);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn source_align_head_refuses_a_stale_observed_head_compare_and_swap() {
        let root = std::env::temp_dir().join(format!(
            "workloop-align-cas-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        test_git(&root, &["init", "-b", "main"]);
        test_git(&root, &["config", "user.email", "t@t"]);
        test_git(&root, &["config", "user.name", "t"]);
        let mut shas = Vec::new();
        for name in ["a", "b", "c"] {
            std::fs::write(root.join(format!("{name}.txt")), name).unwrap();
            test_git(&root, &["add", "."]);
            test_git(&root, &["commit", "-m", name]);
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(&root)
                .args(["rev-parse", "HEAD"])
                .output()
                .unwrap();
            shas.push(String::from_utf8_lossy(&out.stdout).trim().to_string());
        }
        let (target, observed, current) = (&shas[0], &shas[1], &shas[2]);
        let err = source_align_head(&root, target, "main", Some(observed))
            .expect_err("a stale observed HEAD must fail the update-ref compare-and-swap");
        assert!(
            matches!(err, PreparationError::MissingBase { .. }),
            "{err:?}"
        );
        let now = std::process::Command::new("git")
            .arg("-C")
            .arg(&root)
            .args(["rev-parse", "HEAD"])
            .output()
            .unwrap();
        assert_eq!(String::from_utf8_lossy(&now.stdout).trim(), current);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn source_observed_head_distinguishes_unborn_from_probe_failure() {
        let root = std::env::temp_dir().join(format!(
            "workloop-observe-head-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        test_git(&root, &["init", "-b", "main"]);
        test_git(&root, &["config", "user.email", "t@t"]);
        test_git(&root, &["config", "user.name", "t"]);
        std::fs::write(root.join("seed.txt"), "base").unwrap();
        test_git(&root, &["add", "."]);
        test_git(&root, &["commit", "-m", "base"]);
        let sha = source_observed_head(&root)
            .unwrap()
            .expect("a committed HEAD resolves");
        test_git(&root, &["update-ref", "-d", "refs/heads/main"]);
        assert_eq!(
            source_observed_head(&root).unwrap(),
            None,
            "a genuinely unborn HEAD is the only absent answer"
        );
        test_git(&root, &["update-ref", "refs/heads/main", &sha]);
        let config = root.join(".git/config");
        let mut bytes = std::fs::read(&config).unwrap();
        bytes.extend_from_slice(b"\n[bad]\ninvalid config line\n");
        std::fs::write(&config, bytes).unwrap();
        let err = source_observed_head(&root)
            .expect_err("a probe failure must refuse, never read as an absent HEAD");
        assert!(
            matches!(err, PreparationError::MissingBase { .. }),
            "{err:?}"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn source_align_head_refuses_an_unguarded_unborn_symbolic_head() {
        let root = std::env::temp_dir().join(format!(
            "workloop-unborn-detach-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        test_git(&root, &["init", "-b", "main"]);
        test_git(&root, &["config", "user.email", "t@t"]);
        test_git(&root, &["config", "user.name", "t"]);
        std::fs::write(root.join("seed.txt"), "base").unwrap();
        test_git(&root, &["add", "."]);
        test_git(&root, &["commit", "-m", "base"]);
        let sha = source_observed_head(&root)
            .unwrap()
            .expect("the target commit exists");
        test_git(&root, &["checkout", "--orphan", "other"]);
        assert_eq!(
            source_observed_head(&root).unwrap(),
            None,
            "HEAD is symbolic to the unborn other branch"
        );
        let err = source_align_head(&root, &sha, "main", None)
            .expect_err("a detached update without an observed old object must refuse");
        assert!(
            matches!(err, PreparationError::MissingBase { .. }),
            "{err:?}"
        );
        let symbolic = std::process::Command::new("git")
            .arg("-C")
            .arg(&root)
            .args(["symbolic-ref", "--quiet", "HEAD"])
            .output()
            .unwrap();
        assert_eq!(
            String::from_utf8_lossy(&symbolic.stdout).trim(),
            "refs/heads/other",
            "the refused update leaves the unborn symbolic HEAD untouched"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn resolve_coding_base_maps_a_symlinked_refresh_lock_to_unavailable() {
        let root = std::env::temp_dir().join(format!(
            "workloop-symlink-lock-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        test_git(&root, &["init", "-b", "main"]);
        test_git(&root, &["config", "user.email", "t@t"]);
        test_git(&root, &["config", "user.name", "t"]);
        std::fs::write(root.join("seed.txt"), "base").unwrap();
        test_git(&root, &["add", "."]);
        test_git(&root, &["commit", "-m", "base"]);
        let lock_path = source_refresh_lock_path(&root);
        let target = root.join("not-a-lock");
        std::fs::write(&target, "x").unwrap();
        std::os::unix::fs::symlink(&target, &lock_path).unwrap();
        let err = resolve_coding_base(&root, None)
            .expect_err("a symlinked refresh lock refuses as unavailable");
        assert!(
            matches!(err, PreparationError::MissingBase { .. }),
            "the lock error maps to a typed base unavailable refusal: {err:?}"
        );
        assert!(
            err.to_string()
                .contains("source refresh lock is unavailable")
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn source_refresh_lock_wait_exceeds_resolution_holder_bound() {
        let teardown = bounded::DRAIN_GRACE * 2;
        let bound = (SOURCE_REFRESH_TIMEOUT + teardown)
            + (SOURCE_LOCAL_CHECK_TIMEOUT + teardown) * SOURCE_RESOLVE_LOCAL_CHECKS;
        assert!(
            SOURCE_REFRESH_LOCK_WAIT > bound,
            "lock wait {SOURCE_REFRESH_LOCK_WAIT:?} must exceed the resolution holder bound {bound:?}"
        );
    }

    fn test_git(dir: &Path, args: &[&str]) {
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(args)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_TERMINAL_PROMPT", "0")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {}: {}",
            args.join(" "),
            String::from_utf8_lossy(&out.stderr)
        );
    }

    #[test]
    fn resolve_coding_base_local_check_count_within_declared_bound() {
        let root = std::env::temp_dir().join(format!(
            "workloop-resolve-count-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let origin = root.join("origin");
        let mirror = root.join("mirror");
        std::fs::create_dir_all(&origin).unwrap();
        test_git(&origin, &["init", "-b", "main"]);
        test_git(&origin, &["config", "user.email", "t@t"]);
        test_git(&origin, &["config", "user.name", "t"]);
        std::fs::write(origin.join("seed.txt"), "base").unwrap();
        test_git(&origin, &["add", "."]);
        test_git(&origin, &["commit", "-m", "base"]);
        test_git(&origin, &["checkout", "-b", "release"]);
        std::fs::write(origin.join("release.txt"), "release").unwrap();
        test_git(&origin, &["add", "."]);
        test_git(&origin, &["commit", "-m", "release"]);
        test_git(&origin, &["checkout", "main"]);
        test_git(
            &root,
            &[
                "clone",
                "--no-hardlinks",
                origin.to_str().unwrap(),
                mirror.to_str().unwrap(),
            ],
        );
        // Force the resolver's longest branch path: a broken origin/HEAD
        // symref plus a checked-out branch with no matching remote ref,
        // so both probes run and fall through to candidate selection.
        test_git(&mirror, &["symbolic-ref", "-d", "refs/remotes/origin/HEAD"]);
        test_git(
            &mirror,
            &[
                "symbolic-ref",
                "refs/remotes/origin/HEAD",
                "refs/remotes/origin/missing",
            ],
        );
        // Exercise the longest origin probe too: `remote get-url origin`
        // returns the literal remote name when the configured URL is the
        // relative path `origin`, which triggers the second
        // `remote.origin.url` confirmation probe before normal resolution.
        std::os::unix::fs::symlink(&origin, mirror.join("origin")).unwrap();
        test_git(&mirror, &["remote", "set-url", "origin", "origin"]);
        test_git(&mirror, &["checkout", "-b", "local"]);
        std::fs::write(origin.join("fresh.txt"), "fresh").unwrap();
        test_git(&origin, &["add", "."]);
        test_git(&origin, &["commit", "-m", "fresh"]);
        let expected = {
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(&origin)
                .args(["rev-parse", "HEAD"])
                .output()
                .unwrap();
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };

        SOURCE_LOCAL_RUN_CALLS.with(|calls| calls.set(0));
        let resolved = resolve_coding_base(&mirror, None).expect("resolution succeeds");
        let calls = SOURCE_LOCAL_RUN_CALLS.with(|calls| calls.get());
        assert_eq!(resolved, expected);
        assert_eq!(
            calls,
            SOURCE_RESOLVE_LOCAL_CHECKS + 1,
            "resolution must run exactly the pre-lock git-dir probe plus all {SOURCE_RESOLVE_LOCAL_CHECKS} declared under-lock local git calls, including source_origin's literal `origin` second URL probe"
        );
        let _ = std::fs::remove_dir_all(&root);
    }
}
