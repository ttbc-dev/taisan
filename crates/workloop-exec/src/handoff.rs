//! Durable artifact handoff and verification (docs/worker-protocol.md):
//! `export_started → bundle → quarantine import → ref → acknowledged`.
//! Every stage boundary is a store commit, so a crash resumes from the
//! last committed row — the bundle file and quarantine objects are
//! transient transport, never the durable body. Workspace and out
//! directory stay retained until `acknowledged` (row *and* ref).

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use workloop_core::domain::*;
use workloop_core::placement::PlacementTarget;
use workloop_core::ports::{ProcessControlPort, WorkerEnv};
use workloop_core::store::{Effect, Store, StoreError};
use workloop_core::verification_output::{
    failure_identities, merge_failure_identities, retained_excerpt,
};
use workloop_core::worker::IsolationProfile;
use workloop_core::worker_v2::WorkerRequestV2;

use crate::containment::{self, Gate, MountPlan};
use crate::egress::ConnectProxy;
use crate::isolation;
use crate::verify_cmd::{
    VerificationRun, read_log_failure_identities, read_log_tail, run_verification_command,
    settle_outcome, verification_path_digest,
};
use crate::verify_mounts::{self, DependencyMountDecl};

/// The contained verification boundary (`docs/v0.3.md` §14.5). When
/// present, every declared verification command runs inside the same
/// enforced profile Worker launches use: the produced tree and the
/// handoff repository are read-only, toolchain and dependency caches
/// are supervisor-mounted read-only, per-command scratch is separate,
/// and egress is a CONNECT proxy limited to the installation
/// allowlist plus the request's declared hosts. Verification carries
/// no runtime credential and no Worker model-API proxy; `None` keeps
/// the recorded v1 hygiene-only runner.
#[derive(Clone)]
pub struct VerificationSandbox {
    /// The process-control port the containment gate's negative
    /// probes run through — the same port Worker launches use.
    pub port: Arc<dyn ProcessControlPort + Send + Sync>,
    /// The approved isolation profile verification binds.
    pub profile: IsolationProfile,
    /// Pinned toolchain → `/taisan/toolchain` read-only, plus an
    /// own-path bind so declared argv naming it absolutely resolves.
    pub toolchain: Option<PathBuf>,
    /// Read-only dependency caches, bound at their own paths.
    pub caches: Vec<PathBuf>,
    /// Installation-default verification egress hosts (bare names).
    pub egress_allowlist: Vec<String>,
    /// Worker model-API hosts — an effective verification host that
    /// names one is refused, never granted (§14.5 disjointness).
    pub model_api_hosts: Vec<String>,
    /// Supervisor-owned directory holding bounded egress evidence —
    /// never inside a worktree. Proxy sockets land here when the path
    /// fits `sun_path`, else in the digest-derived owner-only
    /// fallback `egress::socket_dir` picks.
    pub egress_dir: PathBuf,
    /// The binary the in-sandbox relay runs as.
    pub relay_exe: PathBuf,
    /// Installation-owned dependency mount declarations (#672):
    /// provisioned subtrees keyed by a workspace key file's content
    /// digest, bound read-only at their declared in-tree destinations.
    pub dependency_mounts: Vec<DependencyMountDecl>,
}

impl std::fmt::Debug for VerificationSandbox {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VerificationSandbox")
            .field("profile", &self.profile.id)
            .field("toolchain", &self.toolchain)
            .field("caches", &self.caches)
            .field("egress_allowlist", &self.egress_allowlist)
            .field("model_api_hosts", &self.model_api_hosts)
            .field("egress_dir", &self.egress_dir)
            .field("relay_exe", &self.relay_exe)
            .field("dependency_mounts", &self.dependency_mounts.len())
            .finish_non_exhaustive()
    }
}

/// On-disk anchors for handoff transport.
#[derive(Debug, Clone)]
pub struct HandoffLayout {
    /// Installation-owned bare repository holding `refs/taisan/*`.
    pub repository: PathBuf,
    /// Root containing per-Work workspaces (`ws-<work_id>`).
    pub workspace_root: PathBuf,
    /// Root containing per-Invocation out directories.
    pub out_root: PathBuf,
    /// The installation state root holding the store — masked inside
    /// a contained verification sandbox beside `workspace_root` when
    /// a fixed system bind covers it. `None` names no separate root.
    pub state_root: Option<PathBuf>,
    /// The §14.5 verification sandbox; `None` is the recorded
    /// hygiene-only runner.
    pub verification: Option<VerificationSandbox>,
    /// The separate verification placement (#379,
    /// `docs/remote-executor.md` §2.2). `Local` is the recorded v0.3
    /// runner; `Remote` never runs the local runner. For a row pinned
    /// remote, each declared requirement without terminal evidence
    /// records one bounded `Inconclusive` naming the bound executor and
    /// stays unproven until remote verification machinery (#383)
    /// dispatches it. The sole exception is a pre-pin row bound remote
    /// on upgrade: a local `Pass`/`Fail` already recorded for the same
    /// argv and produced commit is retained as valid evidence rather
    /// than rewritten as a remote-pending marker.
    pub verification_placement: PlacementTarget,
    /// The bound remote executor identity deferred verification
    /// evidence names — `Some` exactly when
    /// `verification_placement == Remote`.
    pub remote_verification_executor: Option<String>,
    /// The wired remote-verification drive (#383): `Some` when a
    /// remote dispatch port and verification endpoint are configured.
    /// `None` under a remote pin keeps the recorded deferral —
    /// remote-pending markers stand with no drive behind them.
    pub remote_verify: Option<crate::remote_verify::RemoteVerifyDrive>,
}

impl HandoffLayout {
    fn workspace_of(&self, work_id: &WorkId) -> PathBuf {
        self.workspace_root.join(format!("ws-{}", work_id.0))
    }

    /// The installation-owned roots a contained verification sandbox
    /// masks when a fixed system bind would otherwise expose them.
    pub(crate) fn mask_roots(&self) -> Vec<PathBuf> {
        let mut roots = Vec::with_capacity(2);
        if let Some(state) = &self.state_root {
            roots.push(state.clone());
        }
        if !roots.contains(&self.workspace_root) {
            roots.push(self.workspace_root.clone());
        }
        roots
    }

    fn out_dir_of(&self, handoff: &ArtifactHandoff) -> PathBuf {
        self.out_root
            .join(&handoff.execution_id.0)
            .join(&handoff.invocation_id.0)
    }

    /// The verify-worktree scratch root a subject's commands stage
    /// under (#664): the producing Execution's out dir for a handoff,
    /// a dedicated adopted-head area for an adopted subject — which
    /// names no Invocation and must never share another's.
    fn out_dir_for(&self, subject: &VerifySubject) -> PathBuf {
        match subject {
            VerifySubject::Handoff(handoff) => self.out_dir_of(handoff),
            VerifySubject::Adopted(artifact) => self
                .out_root
                .join("adopted-verification")
                .join(crate::isolation::sanitize_key(&artifact.artifact_id)),
        }
    }

    /// The verification placement this layout currently resolves. It is
    /// copied onto a new handoff row and never consulted again for that
    /// artifact — the durable pin decides every later run (#506).
    fn pin_verification_placement(&self) -> Result<VerificationPlacement, HandoffError> {
        pinned_verification_placement(
            self.verification_placement,
            self.remote_verification_executor.as_deref(),
        )
        .ok_or_else(|| {
            HandoffError::PlacementConflict(
                "remote verification placement requires a bound executor".to_string(),
            )
        })
    }
}

/// Resolve the placement + bound executor a new handoff row pins. The
/// same rule serves every collection path: a remote placement names the
/// configured executor, a local one is the recorded local runner.
///
/// A remote placement with no executor yields `None`: callers fail
/// closed rather than fabricate an identity whose marker could never
/// match a real endpoint.
pub(crate) fn pinned_verification_placement(
    target: PlacementTarget,
    remote_executor: Option<&str>,
) -> Option<VerificationPlacement> {
    match target {
        PlacementTarget::Remote => remote_executor.map(|executor| VerificationPlacement {
            target: PlacementTarget::Remote,
            executor: executor.to_string(),
        }),
        PlacementTarget::Local => Some(VerificationPlacement {
            target: PlacementTarget::Local,
            executor: "local".to_string(),
        }),
    }
}

/// The durable ref one acknowledged artifact occupies.
pub use workloop_core::domain::artifact_ref;

/// The quarantine ref an in-flight import occupies.
pub fn quarantine_ref(artifact_id: &str) -> String {
    format!("refs/taisan/quarantine/{artifact_id}")
}

#[derive(Debug)]
pub enum HandoffError {
    Store(StoreError),
    /// A transport step could not be completed; the row is unchanged
    /// and the sweep retries within the recovery bound.
    Transport(String),
    /// A permanent placement conflict: the row's pinned placement and
    /// its recorded remote-pending markers disagree, or a remote
    /// placement names no bound executor. Retrying cannot heal it, so
    /// it must surface instead of being swallowed as a retryable
    /// transport hiccup.
    PlacementConflict(String),
    Io(std::io::Error),
}

impl std::fmt::Display for HandoffError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Store(e) => write!(f, "{e}"),
            Self::Transport(d) => write!(f, "handoff transport: {d}"),
            Self::PlacementConflict(d) => write!(f, "handoff placement conflict: {d}"),
            Self::Io(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for HandoffError {}

impl From<StoreError> for HandoffError {
    fn from(e: StoreError) -> Self {
        Self::Store(e)
    }
}

impl From<std::io::Error> for HandoffError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

/// The export-side git profile (docs/worker-protocol.md): hooks and
/// fsmonitor disabled, no credential helpers, file protocol only — the
/// workspace's own config, hooks, and attributes never run trusted code.
/// `uploadpack.allowAnySHA1InWant` is the declared fetch-by-raw-sha
/// capability every by-sha site carries — the workspace `SourceObject`
/// gate's `git_env` and the export profile alike — because
/// `ensure_adopted_custody` wants the adopted head and fork point by
/// object id. Every git invocation in this module goes through here.
const GIT_CONFIG: &[&str] = &[
    "core.hooksPath=/dev/null",
    "core.fsmonitor=false",
    "credential.helper=",
    "protocol.allow=never",
    "protocol.file.allow=always",
    "uploadpack.allowAnySHA1InWant=true",
];

pub(crate) fn git_output(dir: &Path, args: &[&str]) -> Result<std::process::Output, HandoffError> {
    let mut command = Command::new("git");
    command.arg("-C").arg(dir);
    for config in GIT_CONFIG {
        command.arg("-c").arg(config);
    }
    Ok(command.args(args).output()?)
}

pub(crate) fn git(dir: &Path, args: &[&str]) -> Result<String, HandoffError> {
    let output = git_output(dir, args)?;
    if !output.status.success() {
        return Err(HandoffError::Transport(format!(
            "git {}: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

/// `git merge-base --is-ancestor` distinguishes a real descendant (0)
/// from a non-descendant (1); any other exit is a transport failure,
/// never a quiet "no".
pub(crate) fn is_ancestor(dir: &Path, base: &str, produced: &str) -> Result<bool, HandoffError> {
    let out = git_output(dir, &["merge-base", "--is-ancestor", base, produced])?;
    match out.status.code() {
        Some(0) => Ok(true),
        Some(1) => Ok(false),
        _ => Err(HandoffError::Transport(format!(
            "merge-base --is-ancestor: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ))),
    }
}

/// Recover the handoff `base`: the fork point of the managed `branch`
/// against the workspace's non-work local branch (the checkout the
/// writer started from). A spec's `source_revision` is a host
/// issue-version token — never a commit — so it cannot bound git
/// ancestry; the durable record lives in `artifact_handoffs.base`.
/// Empty means the workspace records no base branch to bound against —
/// a git failure is an error, never a silent empty (an empty base
/// skips both the stale-base and nothing-produced checks). When
/// `branch` shares no history with the base branch, the base ref
/// itself is returned — it can never be an ancestor of `branch`, so
/// the export's stale check classifies the foreign history
/// `stale_base`.
pub fn derive_base(workspace: &Path, branch: &str) -> Result<String, HandoffError> {
    let refs = git(
        workspace,
        &["for-each-ref", "--format=%(refname:short)", "refs/heads/"],
    )?;
    let Some(base_ref) = refs
        .lines()
        .find(|r| !r.is_empty() && *r != branch && !r.starts_with("work/"))
    else {
        return Ok(String::new());
    };
    match git_output(workspace, &["merge-base", base_ref, branch]) {
        Ok(out) if out.status.success() => {
            Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
        }
        Ok(out) if out.status.code() == Some(1) => Ok(base_ref.to_string()),
        Ok(out) => Err(HandoffError::Transport(format!(
            "merge-base {base_ref} {branch}: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ))),
        Err(e) => Err(e),
    }
}

/// `git bundle verify` must pass *and* list the produced commit — a
/// verified bundle for the wrong tip is corrupt for this artifact.
/// Runs inside the installation-owned repository with the same
/// hardened profile as every other git call.
fn verify_bundle(repo: &Path, bundle: &Path, produced: &str) -> bool {
    let Ok(out) = git_output(
        repo,
        &["bundle", "verify", bundle.to_str().unwrap_or_default()],
    ) else {
        return false;
    };
    out.status.success()
        && (String::from_utf8_lossy(&out.stderr).contains(produced)
            || String::from_utf8_lossy(&out.stdout).contains(produced))
}

/// Start or resume the handoff for one finished Invocation's required
/// artifact. `seed.base` is the workspace-derived fork point `produced`
/// must descend from; `artifact_id` is the required-artifact identity.
/// `max_attempts` bounds export/import transport attempts — counting
/// here is separate from `max_invocations`. `credential_source` is the
/// runtime boundary's mask answer (see [`CredentialMaskSource`]): the
/// contained verification mount plans shadow a resolved `file:`
/// source, and a boundary refusal fails the verification closed —
/// it never touches the transport stages.
pub fn drive(
    store: &impl Store,
    layout: &HandoffLayout,
    artifact_id: &str,
    seed: &HandoffSeed,
    max_attempts: u32,
    credential_source: &CredentialMaskSource,
    clock: &mut dyn FnMut() -> i64,
) -> Result<ArtifactHandoff, HandoffError> {
    let existing = store.transact(|tx| tx.artifact_handoff(artifact_id))?;
    let mut handoff = match existing {
        Some(h) => h,
        None => {
            let mut h = ArtifactHandoff {
                artifact_id: artifact_id.to_string(),
                invocation_id: seed.invocation.id.clone(),
                request_id: seed.invocation.request_id.clone(),
                work_id: seed.work_id.clone(),
                execution_id: seed.invocation.execution_id.clone(),
                base: seed.base.clone(),
                produced: None,
                manifest_digest: None,
                state: HandoffState::ExportStarted,
                invalid_reason: None,
                attempt: 0,
                verification_placement: Some(layout.pin_verification_placement()?),
                recorded_seq: 0,
            };
            match store.transact(|tx| {
                h.recorded_seq = tx.alloc_seq()?;
                tx.apply(&Effect::UpsertHandoff {
                    handoff: h.clone(),
                    expected_seq: 0,
                })
            }) {
                Ok(()) => h,
                // A concurrent supervisor created the row first —
                // continue from their committed row, never overwrite.
                Err(StoreError::ConstraintConflict { .. }) => store
                    .transact(|tx| tx.artifact_handoff(artifact_id))?
                    .unwrap_or(h),
                Err(e) => return Err(e.into()),
            }
        }
    };
    if let Err(e) = advance(store, layout, &mut handoff, seed, max_attempts) {
        // A compare-and-set conflict means another supervisor
        // advanced the row — the sweep re-reads it next pass instead
        // of aborting this one.
        if matches!(
            e,
            HandoffError::Store(StoreError::ConstraintConflict { .. })
        ) {
            return Ok(handoff);
        }
        return Err(e);
    }
    if handoff.state == HandoffState::Acknowledged {
        let mut subject = VerifySubject::Handoff(handoff.clone());
        let spec = VerifySpec::from(seed);
        if let Err(e) =
            run_verifications(store, layout, &mut subject, &spec, credential_source, clock)
        {
            // Binding a pre-pin row and recording a verification
            // result both write with the same compare-and-set as
            // `advance`. A concurrent supervisor winning that write
            // is retryable: the sweep re-reads the row next pass
            // instead of aborting this one.
            if matches!(
                e,
                HandoffError::Store(StoreError::ConstraintConflict { .. })
            ) {
                // A lost pin compare-and-set still carries the
                // would-be pin on the returned copy: the next pass
                // re-reads the winner's row and binds it then.
                if let VerifySubject::Handoff(driven) = subject {
                    handoff.verification_placement = driven.verification_placement;
                }
                return Ok(handoff);
            }
            return Err(e);
        }
        // A pre-pin row bound inside the pass lands on the subject's
        // copy — reflect it so the caller's row reads what persisted.
        if let VerifySubject::Handoff(driven) = subject {
            handoff.verification_placement = driven.verification_placement;
        }
    }
    Ok(handoff)
}

/// Resolve the subject row's pinned verification placement, binding a
/// pre-pin row exactly once. A row that already carries remote-pending
/// markers must resolve to the same remote placement and executor — a
/// changed config is refused rather than reinterpret the recorded
/// marker under a new placement (and never silently run local).
fn resolve_verification_placement(
    store: &impl Store,
    subject: &mut VerifySubject,
    layout: &HandoffLayout,
    recorded: &std::collections::HashMap<String, VerificationResult>,
) -> Result<VerificationPlacement, HandoffError> {
    let resolved = match subject.placement() {
        Some(pinned) => pinned.clone(),
        None => layout.pin_verification_placement()?,
    };
    // Remote-pending evidence is every bound marker a remote drive
    // recorded while owing the run: placement markers and typed
    // deferral markers (#602 Stage C, M05) alike — both bind the
    // executor they name.
    let pending: Vec<&VerificationResult> = recorded
        .values()
        .filter(|r| {
            is_placement_bound_marker(&r.environment_digest)
                || workloop_core::domain::deferred_marker_class(&r.environment_digest).is_some()
        })
        .collect();
    if !pending.is_empty() {
        let remote = resolved.target == PlacementTarget::Remote;
        let matches_pin = |r: &&VerificationResult| {
            remote
                && (r.environment_digest == placement_bound_marker(&resolved.executor)
                    || workloop_core::domain::deferred_marker_class(&r.environment_digest)
                        .is_some_and(|class| {
                            r.environment_digest
                                == workloop_core::domain::deferred_bound_marker(
                                    class,
                                    &resolved.executor,
                                )
                        }))
        };
        if pending.iter().any(|r| !matches_pin(r)) {
            return Err(HandoffError::PlacementConflict(format!(
                "verification placement changed for artifact {}: recorded remote-pending markers do not match the {:?} placement (executor '{}')",
                subject.artifact_id(),
                resolved.target,
                resolved.executor
            )));
        }
    }
    if subject.placement().is_none() {
        subject.set_placement(resolved.clone());
        persist_subject_pin(store, subject)?;
    }
    Ok(resolved)
}

/// Backfill the verification pin without advancing the row's recency.
/// `recorded_seq` orders a Work's acknowledged handoffs — the newest
/// produced commit a follow-on role binds — so re-writing a legacy row
/// must not promote its older produced commit above a newer artifact.
///
/// Because the seq is deliberately not bumped, the compare-and-set alone
/// cannot stop two supervisors from both backfilling the same legacy
/// row. The write is therefore also guarded on `verification_placement`
/// still being absent: the read and the conditional write share one
/// transaction, so whichever supervisor pins first wins and the loser
/// gets a retryable conflict (re-reading the winner's pin next pass)
/// instead of overwriting it with a stale placement. Without that
/// second guard a stale `Local` resolution could erase a concurrent
/// remote pin and silently run local verification.
fn persist_pin(store: &impl Store, handoff: &mut ArtifactHandoff) -> Result<(), StoreError> {
    let expected_seq = handoff.recorded_seq;
    store.transact(|tx| {
        let still_unpinned = tx
            .artifact_handoff(&handoff.artifact_id)?
            .is_some_and(|row| row.verification_placement.is_none());
        if !still_unpinned {
            return Err(StoreError::ConstraintConflict {
                detail: format!(
                    "artifact_handoffs {} was pinned or advanced concurrently",
                    handoff.artifact_id
                ),
            });
        }
        tx.apply(&Effect::UpsertHandoff {
            handoff: handoff.clone(),
            expected_seq,
        })
    })
}

/// The pin's write path for the subject kind (#664): a handoff row
/// CASes through `UpsertHandoff` as always; an adopted provenance row
/// CASes through `UpdateAdoptedArtifactPlacement`, whose apply gate
/// holds both halves of `persist_pin`'s contract — still-unpinned and
/// the read seq — inside one write.
fn persist_subject_pin(store: &impl Store, subject: &mut VerifySubject) -> Result<(), StoreError> {
    match subject {
        VerifySubject::Handoff(handoff) => persist_pin(store, handoff),
        VerifySubject::Adopted(artifact) => {
            let expected_seq = artifact.recorded_seq;
            store.transact(|tx| {
                tx.apply(&Effect::UpdateAdoptedArtifactPlacement {
                    artifact: artifact.clone(),
                    expected_seq,
                })
            })
        }
    }
}

/// The run loop's settled test: a recorded terminal (or contested)
/// row under this exact argv and produced commit — anything else
/// owes a run.
fn requirement_settled(r: &VerificationResult, argv: &[String], produced: Option<&str>) -> bool {
    (r.result.is_terminal()
        || workloop_core::domain::is_conflict_bound_marker(&r.environment_digest))
        && r.argv == argv
        && produced == Some(r.produced.as_str())
}

/// Record one requirement slot's verify-environment pin (#693):
/// the environment key the settle-side split joins that slot's
/// failure on. `INSERT OR REPLACE` makes a same-key replay a no-op.
fn pin_verify_env(
    store: &impl Store,
    artifact_id: &str,
    requirement: &str,
    environment_key: &str,
) -> Result<(), StoreError> {
    store.transact(|tx| {
        let recorded_seq = tx.alloc_seq()?;
        tx.apply(&Effect::InsertArtifactVerifyEnv {
            env: ArtifactVerifyEnv {
                artifact_id: artifact_id.to_string(),
                requirement: requirement.to_string(),
                environment_key: environment_key.to_string(),
                recorded_seq,
            },
        })
    })
}

/// Each declared verification argv runs once per subject on the exact
/// produced commit. Recorded terminal results are final, so a crash
/// between runs resumes without duplicating evidence; an inconclusive
/// run is retried; an empty argv has nothing to spawn. The subject is
/// an acknowledged handoff or an adopted-head provenance row (#664) —
/// the loop, markers, and bounds read identically over either.
pub(crate) fn run_verifications(
    store: &impl Store,
    layout: &HandoffLayout,
    subject: &mut VerifySubject,
    spec: &VerifySpec,
    credential_source: &CredentialMaskSource,
    clock: &mut dyn FnMut() -> i64,
) -> Result<(), HandoffError> {
    if spec.verification_argv.is_empty() {
        return Ok(());
    }
    // Recorded terminal results are final *for the same argv and
    // produced commit* — the requirement slot is an index, and a new
    // spec revision can change the argv behind it, so argv (and
    // produced) must match before a Pass/Fail covers the requirement.
    // `Inconclusive` is retried — an inconclusive run (spawn, worktree,
    // or timeout failure) never satisfies or exhausts a requirement.
    let recorded: std::collections::HashMap<String, VerificationResult> = store
        .transact(|tx| tx.verification_results(subject.artifact_id()))?
        .into_iter()
        .map(|r| (r.requirement.clone(), r))
        .collect();
    // The placement is the one pinned on the subject row, never the live
    // layout (#506): a config reload after the row exists cannot flip a
    // pending run or retarget its executor. A pre-pin row is bound once
    // here — and refused outright when it already carries remote-pending
    // markers under a different placement.
    let placement = resolve_verification_placement(store, subject, layout, &recorded)?;
    // The separate verification placement (#379): remote-placed
    // verification never runs the local runner — the one remote
    // executor is owed the run, and local verification under a remote
    // placement would read as proof it never was. Each requirement
    // without terminal evidence records one bounded `Inconclusive`
    // whose marker names the bound executor — written exactly once per
    // (artifact, requirement, produced, executor), retried by
    // nothing, unproven until #383 dispatches the remote run. A
    // pre-pin row bound remote on upgrade keeps any local `Pass`/`Fail`
    // already recorded for the same argv and produced commit (below).
    if placement.target == PlacementTarget::Remote {
        let executor = placement.executor.as_str();
        let marker = placement_bound_marker(executor);
        let produced = subject.produced().unwrap_or_default().to_string();
        for (i, argv) in spec.verification_argv.iter().enumerate() {
            if argv.is_empty() {
                continue;
            }
            let requirement = format!("verification_argv[{i}]");
            // A pre-pin row may already carry a *local* terminal result
            // from before this artifact was bound to remote placement.
            // That Pass/Fail is valid evidence for the same argv and
            // produced commit, so it is preserved instead of being
            // overwritten by a remote-pending marker — and a deferred
            // marker bound to this pin already records the pending
            // reason (#602 Stage C, M05), so it is not downgraded to
            // the generic placement marker either.
            let already_settled = recorded.get(&requirement).is_some_and(|r| {
                r.argv == *argv
                    && r.produced == produced
                    && (r.environment_digest == marker
                        || workloop_core::domain::deferred_marker_class(&r.environment_digest)
                            .is_some_and(|class| {
                                r.environment_digest
                                    == workloop_core::domain::deferred_bound_marker(class, executor)
                            })
                        || r.result.is_terminal())
            });
            if already_settled {
                continue;
            }
            let result = VerificationResult {
                id: String::new(),
                artifact_id: subject.artifact_id().to_string(),
                requirement,
                argv: argv.clone(),
                produced: produced.clone(),
                environment_digest: marker.clone(),
                result: VerificationOutcome::Inconclusive,
                output: format!(
                    "verification is remote-placed on executor '{executor}' — \
                     the run is deferred to remote verification machinery, \
                     never silently local"
                ),
                recorded_seq: 0,
            };
            // The single guarded write path (#602 Stage B, D-5): a
            // terminal row standing for this argv and produced is
            // preserved inside the same transaction.
            workloop_core::work::record_verification_result(store, result)?;
        }
        // The wired drive (#383): markers stand for whatever is still
        // unsettled; the drive resumes or mints the bounded remote run
        // and lands real evidence over them as it completes. The map
        // is re-read so the drive's dedup sees the markers this pass
        // just wrote, not the pre-marker snapshot.
        if let Some(remote) = &layout.remote_verify {
            let recorded: std::collections::HashMap<String, VerificationResult> = store
                .transact(|tx| tx.verification_results(subject.artifact_id()))?
                .into_iter()
                .map(|r| (r.requirement.clone(), r))
                .collect();
            crate::remote_verify::drive(store, layout, remote, subject, spec, &recorded, clock())?;
        } else {
            // Remote placement without a wired drive is a typed
            // deferral, not a silent wait (#602 Stage C, M05): the
            // gate reads configuration repair, not pending-forever.
            let recorded: std::collections::HashMap<String, VerificationResult> = store
                .transact(|tx| tx.verification_results(subject.artifact_id()))?
                .into_iter()
                .map(|r| (r.requirement.clone(), r))
                .collect();
            crate::remote_verify::record_deferral(
                store,
                subject,
                spec,
                subject.produced().unwrap_or_default(),
                &recorded,
                crate::remote_verify::DeferralReuseContext::Unbound,
                "drive_unwired",
                "verification is remote-placed but no remote \
                 verification drive is configured",
            )?;
        }
        return Ok(());
    }
    let scratch = layout.out_dir_for(subject);
    // #693: the environment each slot's newest result ran under is
    // pinned per requirement — the settle-side split joins on it, so
    // only a baseline measured under the same environment key may
    // classify that requirement's failure. The pin is written
    // *before* the run: it declares the environment the next result
    // will land under, so a crash can never leave a fresh result
    // beside a stale pin — a pinned slot with no terminal result is
    // unsettled and simply re-runs (and re-pins) on the next drive.
    // A settled slot whose pin is absent is backfilled up front
    // (covering artifacts whose terminal results predate the pin,
    // e.g. an upgraded store — the retroactive baseline can then
    // classify them). A partial re-drive therefore leaves each
    // result joined to its own environment: the re-run slot re-pins
    // while the settled sibling keeps the key its result ran under.
    let enforcement =
        prepare_enforcement(layout, &spec.verification_egress_hosts, credential_source);
    // The pin keys on the environment the results actually ran under
    // — the mounts resolved on the *produced* tree, the same tree
    // `verify` resolves them against. A mount declaration the
    // produced tree cannot satisfy resolves nothing: no honest key
    // exists and the slot records no pin (its verify evidence is an
    // inconclusive refusal, so a later drive retries).
    let pin_env_material: Option<(Vec<PathBuf>, Vec<verify_mounts::ResolvedDependencyMount>)> =
        match &enforcement {
            Ok(Enforcement::Contained(ctx)) => verify_mounts::check_writable_paths(
                &layout.repository,
                subject.produced().unwrap_or_default(),
                &spec.verification_writable_paths,
            )
            .and_then(|rels| {
                verify_mounts::resolve_dependency_mounts(
                    &layout.repository,
                    subject.produced().unwrap_or_default(),
                    &ctx.dependency_mounts,
                    &rels,
                )
                .map(|mounts| (rels, mounts))
            })
            .ok(),
            _ => Some((Vec::new(), Vec::new())),
        };
    let pin_environment_key = pin_env_material.as_ref().map(|(_, dep_mounts)| {
        baseline_environment_key(&enforcement, &spec.verification_writable_paths, dep_mounts)
    });
    let pinned: std::collections::BTreeSet<String> = store
        .transact(|tx| tx.artifact_verify_envs(subject.artifact_id()))?
        .into_iter()
        .map(|p| p.requirement)
        .collect();
    for (i, argv) in spec.verification_argv.iter().enumerate() {
        if argv.is_empty() {
            continue;
        }
        let requirement = format!("verification_argv[{i}]");
        if pinned.contains(&requirement) {
            continue;
        }
        let (Some(key), Some((writable_rels, dep_mounts)), Ok(env)) = (
            pin_environment_key.as_deref(),
            pin_env_material.as_ref(),
            &enforcement,
        ) else {
            continue;
        };
        let Some(result) = recorded.get(&requirement) else {
            continue;
        };
        if !requirement_settled(result, argv, subject.produced()) {
            continue;
        }
        // Pin only a result whose recorded digest proves it ran
        // under this drive's environment — a settled row left over
        // from a drifted environment (or one bound to a marker
        // rather than a digest) stays unpinned, so the settle-side
        // split reads it unclassified instead of crediting a
        // baseline measured under a foreign environment.
        let proven = match env {
            Enforcement::Hygiene => workloop_core::domain::hygiene_verification_env_digest(
                argv,
                subject.produced().unwrap_or_default(),
                &artifact_ref(subject.artifact_id()),
            ),
            Enforcement::Contained(ctx) => {
                workloop_core::domain::contained_verification_env_digest(
                    argv,
                    subject.produced().unwrap_or_default(),
                    &artifact_ref(subject.artifact_id()),
                    &ctx.identity,
                    writable_rels,
                    &dep_mounts_json(dep_mounts),
                )
            }
        };
        if result.environment_digest == proven {
            pin_verify_env(store, subject.artifact_id(), &requirement, key)?;
        }
    }
    for (i, argv) in spec.verification_argv.iter().enumerate() {
        if argv.is_empty() {
            continue;
        }
        let requirement = format!("verification_argv[{i}]");
        // A contested slot is settled too — nothing under the same
        // binding may rewrite it, so the drive does not re-run it
        // into an overwrite loop (#602 Stage C, M11).
        if recorded
            .get(&requirement)
            .is_some_and(|r| requirement_settled(r, argv, subject.produced()))
        {
            continue;
        }
        // Pin first: the key is deterministic from the resolved
        // mounts, so declaring it before the run closes the
        // crash-between-result-and-pin window — a slot left pinned
        // but unresulted is unsettled and re-runs next drive.
        if let Some(key) = pin_environment_key.as_deref() {
            pin_verify_env(store, subject.artifact_id(), &requirement, key)?;
        }
        verify(
            store,
            layout,
            subject.artifact_id(),
            &requirement,
            argv,
            &scratch,
            &spec.verification_egress_hosts,
            &spec.verification_writable_paths,
            credential_source,
            clock,
        )?;
    }
    // #693: the base-revision baseline runs after the work's own
    // slots — the declared argv once on the unmodified base tree so a
    // later failure settles classified as `introduced_by_change` vs
    // `pre_existing`. Ordering matters: the baseline shares the same
    // Execution deadline and must never starve the work's own
    // terminal results — a tight remaining budget degrades the
    // baseline, never the verify.
    ensure_verification_baseline(store, layout, subject, spec, &scratch, &enforcement, clock)?;
    Ok(())
}

/// The environment identity a baseline row keys on (#693): the
/// enforcement identity plus the declared writable-path set plus
/// each resolved dependency mount's key material and measured
/// subtree — the pieces that can change what a command sees on the
/// *same* commit. Unlike the §14.5 `environment_digest` it binds no
/// produced commit or ref — a base tree has neither — and an
/// unresolved enforcement keys on its refusal reason so the same
/// refusal replays idempotently under the same key. Resolved mounts
/// go in so a provisioned dependency subtree that changed between
/// trees re-keys rather than letting a foreign baseline classify.
fn baseline_environment_key(
    enforcement: &Result<Enforcement, String>,
    writable_paths: &[String],
    dep_mounts: &[crate::verify_mounts::ResolvedDependencyMount],
) -> String {
    let enforcement = match enforcement {
        Ok(Enforcement::Hygiene) => serde_json::json!({"kind": "hygiene-only"}),
        Ok(Enforcement::Contained(ctx)) => ctx.identity.clone(),
        Err(reason) => serde_json::json!({"kind": "unresolved", "refusal": reason}),
    };
    sha256_hex(
        "verification-baseline-env-v1",
        &canonical_json(&serde_json::json!({
            "enforcement": enforcement,
            "writable_paths": writable_paths,
            "dependency_mounts": dep_mounts_json(dep_mounts),
        })),
    )
}

/// The resolved-mount descriptor both the §14.5 `environment_digest`
/// and the #693 baseline environment key bind: destination, key
/// material, and the measured subtree digest.
fn dep_mounts_json(
    dep_mounts: &[crate::verify_mounts::ResolvedDependencyMount],
) -> Vec<serde_json::Value> {
    dep_mounts
        .iter()
        .map(|mount| {
            serde_json::json!({
                "tree_path": mount.tree_path,
                "key_file": mount.key_file,
                "key_sha256": mount.key_sha256,
                "content_digest": mount.content_digest,
            })
        })
        .collect()
}

/// The #693 base-revision baseline, run lazily after the work's own
/// verification slots: the first artifact needing `(repository, base,
/// environment, command set)` runs every declared argv once on the
/// unmodified base tree and records `known_base_failures` — the
/// requirement slots a work-verify failure classifies `pre_existing`
/// against. Idempotent: a `Recorded` row durable under the exact key
/// — repository, base, environment key, command set — is a no-op,
/// and an environment drift (enforcement, writable set, or resolved
/// mount content) re-keys rather than reuses a baseline measured
/// elsewhere. A `Degraded` row is *not*
/// terminal — it records a measurement that never ran (declaration
/// refused, base commit unresolvable, deadline exhausted, every
/// command inconclusive), so a later drive re-attempts it; only a
/// `Recorded` row makes the key idempotent. A baseline minted
/// retroactively still classifies the artifacts that verified under
/// its environment: the settle join is the artifact's pinned
/// `environment_key`, never the row's mint order — the base commit
/// is immutable, so the measurement is order-independent.
#[allow(clippy::too_many_arguments)]
fn ensure_verification_baseline(
    store: &impl Store,
    layout: &HandoffLayout,
    subject: &VerifySubject,
    spec: &VerifySpec,
    scratch: &Path,
    enforcement: &Result<Enforcement, String>,
    clock: &mut dyn FnMut() -> i64,
) -> Result<(), HandoffError> {
    // Baselines key on the recorded fork point; a subject with none,
    // or a spec declaring nothing runnable, owes none.
    if subject.base().is_empty() || spec.verification_argv.iter().all(|argv| argv.is_empty()) {
        return Ok(());
    }
    let command_set_digest =
        match workloop_core::executor::verify_command_set_digest(&spec.verification_argv) {
            Ok(digest) => digest,
            Err(e) => {
                return Err(HandoffError::Transport(format!("command-set digest: {e}")));
            }
        };
    // Degradation classes mirror the work-verify refusals: an
    // unresolved enforcement boundary, a writable-path declaration
    // the hygiene runner cannot honor, or a mount declaration the
    // base tree cannot satisfy means the baseline cannot run — the
    // row records `degraded` with the typed reason rather than
    // silently absent.
    let mut degraded: Option<String> = None;
    let mut writable_rels: Vec<PathBuf> = Vec::new();
    let mut dep_mounts = Vec::new();
    match enforcement {
        Err(reason) => degraded = Some(reason.clone()),
        Ok(Enforcement::Hygiene) if !spec.verification_writable_paths.is_empty() => {
            degraded = Some(
                "verification.writable_paths_uncontained: the spec declares writable \
                 output areas but the installation configures no verification containment — \
                 the read-only tracked-input guarantee cannot be honored"
                    .to_string(),
            );
        }
        Ok(Enforcement::Contained(ctx)) => {
            match verify_mounts::check_writable_paths(
                &layout.repository,
                subject.base(),
                &spec.verification_writable_paths,
            )
            .and_then(|rels| {
                verify_mounts::resolve_dependency_mounts(
                    &layout.repository,
                    subject.base(),
                    &ctx.dependency_mounts,
                    &rels,
                )
                .map(|mounts| (rels, mounts))
            }) {
                Ok((rels, mounts)) => {
                    writable_rels = rels;
                    dep_mounts = mounts;
                }
                Err(reason) => {
                    degraded = Some(format!("verification.declaration_refused: {reason}"));
                }
            }
        }
        _ => {}
    }
    // The environment key binds the mounts resolved on the *base*
    // tree — the tree the measurement ran on. A produced tree whose
    // provisioned mounts differ keys differently, so a baseline
    // measured under a changed dependency subtree can never classify
    // the artifact's failures.
    let environment_key =
        baseline_environment_key(enforcement, &spec.verification_writable_paths, &dep_mounts);
    // The baseline keys on the repository the work's binding names —
    // the same `HostInstanceId/RepositoryId` display the settle-side
    // classifier reads. An adopted-head subject resolves the Work
    // directly: it carries no producing execution to hop through.
    let (repository, matching) = store.transact(|tx| {
        let work = tx
            .work(subject.work_id())?
            .ok_or_else(|| StoreError::Internal {
                detail: format!("subject {} names a missing work", subject.artifact_id()),
            })?;
        let repository = work.binding.repository.to_string();
        let matching: Vec<VerificationBaseline> = tx
            .verification_baselines(&repository, subject.base())?
            .into_iter()
            .filter(|b| b.command_set_digest == command_set_digest)
            .collect();
        Ok((repository, matching))
    })?;
    // A `Recorded` baseline under this exact environment key is
    // already durable — idempotent re-drive. Rows minted under a
    // different environment do not satisfy it: the settle-side split
    // joins on the artifact's pinned key, so a drive under a drifted
    // environment must mint that environment's own row. A `Degraded`
    // row falls through either way — it recorded a measurement that
    // never ran, so this drive re-attempts it.
    if matching.iter().any(|b| {
        b.environment_key == environment_key && b.state == VerificationBaselineState::Recorded
    }) {
        return Ok(());
    }
    // The baseline's subject is the recorded base commit — a base the
    // repository cannot resolve is a custody refusal, degraded rather
    // than absent so the classification read stays explicit.
    if degraded.is_none()
        && git(
            &layout.repository,
            &["rev-parse", "--verify", subject.base()],
        )
        .is_err()
    {
        degraded = Some(
            "verification.base_unresolvable: the recorded base commit is not in \
             the handoff repository"
                .to_string(),
        );
    }
    let runnable = spec
        .verification_argv
        .iter()
        .filter(|argv| !argv.is_empty())
        .count();
    let mut known_base_failures = Vec::new();
    let mut ran = 0usize;
    let mut inconclusive = 0usize;
    if degraded.is_none() {
        // The work's own unsettled slots have priority on the
        // remaining Execution budget: the baseline shares that
        // deadline, so running argv while a slot still owes a
        // terminal result could leave that slot's re-drive nothing
        // but a deadline marker. Degraded rows above mint without
        // spending, so the measurement alone defers to the drive
        // that settles the last declared slot — an already-spent
        // deadline degrades honestly rather than silently absent.
        let (timeout, _) = verification_bounds(store, subject.artifact_id(), clock())?;
        if timeout.is_zero() {
            degraded = Some(format!(
                "verification.baseline_deadline: the Execution deadline was \
                 exhausted after 0 of {runnable} declared commands"
            ));
        } else {
            let recorded: std::collections::HashMap<String, VerificationResult> = store
                .transact(|tx| tx.verification_results(subject.artifact_id()))?
                .into_iter()
                .map(|r| (r.requirement.clone(), r))
                .collect();
            let all_settled = spec.verification_argv.iter().enumerate().all(|(i, argv)| {
                argv.is_empty()
                    || recorded
                        .get(&format!("verification_argv[{i}]"))
                        .is_some_and(|r| requirement_settled(r, argv, subject.produced()))
            });
            if !all_settled {
                return Ok(());
            }
        }
    }
    if degraded.is_none() {
        let enforcement = enforcement
            .as_ref()
            .expect("baseline runs only under resolved enforcement");
        for (i, argv) in spec.verification_argv.iter().enumerate() {
            if argv.is_empty() {
                continue;
            }
            // The deadline clamp is per command, recomputed like the
            // work-verify path: N declared commands may never consume
            // N times the remaining Execution deadline. A deadline
            // spent mid-set degrades the row — a partial failure list
            // recorded as conclusive would classify base failures the
            // unrun slots might carry as `introduced_by_change`.
            let (timeout, output_cap) = verification_bounds(store, subject.artifact_id(), clock())?;
            if timeout.is_zero() {
                degraded = Some(format!(
                    "verification.baseline_deadline: the Execution deadline was \
                     exhausted after {ran} of {runnable} declared commands"
                ));
                break;
            }
            let tag = format!("baseline-{}-{i}", subject.artifact_id().replace('/', "-"));
            let (outcome, _output, operational) = execute_verification_command(
                layout,
                enforcement,
                argv,
                subject.base(),
                scratch,
                &tag,
                &writable_rels,
                &dep_mounts,
                timeout,
                output_cap,
            );
            ran += 1;
            // Machinery failure on base is not a known failure — an
            // inconclusive command says nothing about what the work
            // inherited.
            if operational
                || !matches!(
                    outcome,
                    VerificationOutcome::Pass | VerificationOutcome::Fail
                )
            {
                inconclusive += 1;
                continue;
            }
            if outcome == VerificationOutcome::Fail {
                known_base_failures.push(format!("verification_argv[{i}]"));
            }
        }
        // A `Recorded` row must be complete: every runnable slot ran
        // to a conclusive verdict. An inconclusive slot leaves its
        // base behavior unknown — persisting it as a non-failure
        // would misclassify a work's inherited failure as introduced.
        if degraded.is_none() && inconclusive > 0 {
            degraded = Some(format!(
                "verification.baseline_inconclusive: {inconclusive} of {runnable} \
                 declared commands failed to run to a verdict on the base tree"
            ));
        }
    }
    store
        .transact(|tx| {
            let baseline = VerificationBaseline {
                id: tx.alloc_id("verify-baseline")?,
                repository,
                base: subject.base().to_string(),
                environment_key: environment_key.to_string(),
                command_set_digest,
                known_base_failures,
                state: if degraded.is_some() {
                    VerificationBaselineState::Degraded
                } else {
                    VerificationBaselineState::Recorded
                },
                detail: degraded,
                recorded_seq: tx.alloc_seq()?,
            };
            tx.apply(&Effect::InsertVerificationBaseline { baseline })
        })
        .or_else(|e| match e {
            // A recorded baseline under this key stands — two writers
            // racing the same base keep the first committed failure
            // set; the constraint is structural, never a fault that
            // stalls the work's own verification.
            StoreError::ConstraintConflict { .. } => Ok(()),
            other => Err(other),
        })?;
    Ok(())
}
#[derive(Debug, Clone)]
pub struct HandoffSeed {
    pub invocation: Invocation,
    /// Fork point of the managed branch in the workspace repo (see
    /// [`derive_base`]) — the revision `produced` must descend from.
    /// Empty when the workspace records no base branch.
    pub base: String,
    /// The revision the managed branch was started at — `base` for a
    /// fresh Coding workspace, the predecessor's produced commit for
    /// a Fix (the workspace branches at produced, not the fork
    /// point). Empty for a v1 dispatch, where `base` is the only
    /// recorded start. `produced == branch_start` means the writer
    /// committed nothing.
    pub branch_start: String,
    /// Work branch the worker committed on (`work/<work_id>`).
    pub branch: String,
    pub work_id: WorkId,
    /// The producing request's durable digest. A retried request's
    /// preparation can displace this Invocation's tree into the
    /// bounded `.archive/ws-<work>/preserved-*-<digest16>` area; the
    /// digest names that request's own receipt binding, so the export
    /// source can still be resolved after the rebuild. Empty for a v1
    /// dispatch — its workspace never passes through v2 preparation.
    pub request_digest: String,
    /// `verification_argv` entries declared for the artifact.
    pub verification_argv: Vec<Vec<String>>,
    /// The request's immutable `required_capabilities
    /// .verification_egress_hosts` — the Work-declared half of the
    /// §14.5 effective egress set. Empty for v1 dispatches, which
    /// carry no declared hosts.
    pub verification_egress_hosts: Vec<String>,
    /// The approved spec's declared writable output areas for
    /// verification (#672) — v2 dispatches carry it through the
    /// durable request's `required_capabilities`, a v1 dispatch reads
    /// the spec directly. Empty means the recorded read-only plan.
    pub verification_writable_paths: Vec<String>,
}

/// The spec-declared verification inputs one subject's drive binds:
/// the producing request's immutable declaration for a handed-off
/// artifact, or the adopted Work's approved-spec payload for an
/// adopted-head subject (#664). `verification_egress_hosts` is empty
/// for an adopted subject — it carries no request body's
/// `required_capabilities`, so the honest declaration is none.
#[derive(Debug, Clone, Default)]
pub struct VerifySpec {
    /// `verification_argv` entries declared for the artifact.
    pub verification_argv: Vec<Vec<String>>,
    /// The Work-declared half of the §14.5 effective egress set.
    pub verification_egress_hosts: Vec<String>,
    /// The spec's declared writable output areas (#672) — empty means
    /// the recorded read-only plan.
    pub verification_writable_paths: Vec<String>,
}

impl From<&HandoffSeed> for VerifySpec {
    fn from(seed: &HandoffSeed) -> Self {
        Self {
            verification_argv: seed.verification_argv.clone(),
            verification_egress_hosts: seed.verification_egress_hosts.clone(),
            verification_writable_paths: seed.verification_writable_paths.clone(),
        }
    }
}

/// The durable subject a verification pass drives (#664): an
/// acknowledged artifact handoff, or an adopted-head provenance row.
/// Both name the artifact identity, the produced commit, the owning
/// Work, and the recorded fork point; they differ in the pin's write
/// path (`UpsertHandoff` vs `UpdateAdoptedArtifactPlacement`) and in
/// the ambient anchors — a handoff carries a request id whose durable
/// body binds the §14.5 profile, deadline, and repository, while an
/// adopted subject carries none and takes the recorded defaults and
/// the Work's bound repository.
#[derive(Debug, Clone)]
pub enum VerifySubject {
    Handoff(ArtifactHandoff),
    Adopted(AdoptedArtifact),
}

impl VerifySubject {
    pub fn artifact_id(&self) -> &str {
        match self {
            Self::Handoff(h) => &h.artifact_id,
            Self::Adopted(a) => &a.artifact_id,
        }
    }

    /// The produced commit verification runs against. `None` only on
    /// a handoff row that never acknowledged a produced commit — an
    /// adopted row always names its head.
    pub fn produced(&self) -> Option<&str> {
        match self {
            Self::Handoff(h) => h.produced.as_deref(),
            Self::Adopted(a) => Some(&a.produced),
        }
    }

    /// The recorded fork point the #693 baseline measures — empty
    /// means the subject records none and owes no baseline.
    pub fn base(&self) -> &str {
        match self {
            Self::Handoff(h) => &h.base,
            Self::Adopted(a) => &a.base,
        }
    }

    pub fn work_id(&self) -> &WorkId {
        match self {
            Self::Handoff(h) => &h.work_id,
            Self::Adopted(a) => &a.work_id,
        }
    }

    /// The producing request's durable id. `None` on an adopted
    /// subject: `request_anchor` then takes the recorded defaults and
    /// the Work's bound repository, and `verification_bounds` selects
    /// the v2 class off the adopted row itself (#760).
    pub fn request_id(&self) -> Option<&str> {
        match self {
            Self::Handoff(h) => Some(&h.request_id),
            Self::Adopted(_) => None,
        }
    }

    /// The recorded verification-placement pin — `None` pre-pin.
    pub fn placement(&self) -> Option<&VerificationPlacement> {
        match self {
            Self::Handoff(h) => h.verification_placement.as_ref(),
            Self::Adopted(a) => a.verification_placement.as_ref(),
        }
    }

    /// The durable enqueue sequence of the verification subject —
    /// the handoff/adopted row's recording sequence, stable across
    /// every verification drive pass. The slot queue's FIFO key.
    pub(crate) fn enqueued_seq(&self) -> i64 {
        match self {
            Self::Handoff(h) => h.recorded_seq,
            Self::Adopted(a) => a.recorded_seq,
        }
    }

    fn set_placement(&mut self, placement: VerificationPlacement) {
        match self {
            Self::Handoff(h) => h.verification_placement = Some(placement),
            Self::Adopted(a) => a.verification_placement = Some(placement),
        }
    }
}

/// Advance `handoff` by at least one stage, recovering whatever partial
/// transport state the last crash left. Idempotent: calling `advance`
/// on a terminal row is a no-op.
fn advance(
    store: &impl Store,
    layout: &HandoffLayout,
    handoff: &mut ArtifactHandoff,
    seed: &HandoffSeed,
    max_attempts: u32,
) -> Result<(), HandoffError> {
    loop {
        // `attempt` counts *failed* transport attempts, so a bound of N
        // performs exactly N: the entry check refuses attempt N+1 and
        // settles the row instead of silently consuming it.
        if !matches!(
            handoff.state,
            HandoffState::Acknowledged | HandoffState::Invalid
        ) && handoff.attempt >= max_attempts
        {
            return mark_invalid(store, handoff, "recovery_exhausted");
        }
        let step = match handoff.state {
            HandoffState::ExportStarted => export_stage(store, layout, handoff, seed, max_attempts),
            HandoffState::BundleWritten => import_stage(store, layout, handoff, seed),
            HandoffState::Imported => acknowledge_stage(store, layout, handoff),
            HandoffState::Acknowledged | HandoffState::Invalid => return Ok(()),
        };
        match step {
            // A transport failure is charged against the recovery bound:
            // the row either retries on the next sweep or settles
            // invalid — it never wedges non-terminal forever while the
            // workspace stays retained.
            Err(HandoffError::Transport(_)) => {
                handoff.attempt += 1;
                persist(store, handoff)?;
                return Ok(());
            }
            Err(e) => return Err(e),
            Ok(()) => {}
        }
        if matches!(
            handoff.state,
            HandoffState::Invalid | HandoffState::Acknowledged
        ) {
            return Ok(());
        }
        // The loop re-reads the match arms each pass; each arm commits
        // exactly one transition, so progress is guaranteed per pass.
        if handoff.state == HandoffState::ExportStarted {
            // export_stage either transitions or returns; reaching here
            // with the same state means a transport refusal — stop and
            // let the next sweep retry.
            return Ok(());
        }
    }
}

fn persist(store: &impl Store, handoff: &mut ArtifactHandoff) -> Result<(), StoreError> {
    store.transact(|tx| {
        // The write is a compare-and-set on the seq this row was read
        // at — a concurrent supervisor's write lands first, and this
        // becomes a conflict instead of regressing the row.
        let expected_seq = handoff.recorded_seq;
        handoff.recorded_seq = tx.alloc_seq()?;
        tx.apply(&Effect::UpsertHandoff {
            handoff: handoff.clone(),
            expected_seq,
        })
    })
}

fn mark_invalid(
    store: &impl Store,
    handoff: &mut ArtifactHandoff,
    reason: &str,
) -> Result<(), HandoffError> {
    handoff.state = HandoffState::Invalid;
    handoff.invalid_reason = Some(reason.to_string());
    persist(store, handoff)?;
    Ok(())
}

/// The tree this row's Invocation produced into. While the managed
/// `ws-<work>` still belongs to the producing request it is the
/// export source; once a retried request's preparation displaces it,
/// the source is the archived copy — a rebuilt `ws-<work>` carries a
/// different attempt's commits, so it is never this row's source
/// even when it satisfies the surface checks. `Ok(None)` is the
/// honest "the evidence is gone" answer: the digest-matched archive
/// entry is absent and the live receipt no longer names this
/// request, so bundling `ws-<work>` would record another attempt's
/// branch tip as this row's produced commit.
fn export_source(
    layout: &HandoffLayout,
    handoff: &ArtifactHandoff,
    seed: &HandoffSeed,
) -> Result<Option<PathBuf>, HandoffError> {
    if let Some(archived) = archived_source(
        &layout.workspace_root,
        &handoff.work_id,
        &seed.request_digest,
    )? {
        return Ok(Some(archived));
    }
    // A v1 dispatch declares no request digest and its workspace
    // never passed through v2 preparation — `ws-<work>` is the only
    // source it can have.
    if seed.request_digest.is_empty() {
        return Ok(Some(layout.workspace_of(&handoff.work_id)));
    }
    // The live tree is this row's source only while the workspace
    // receipt still names the producing request — the same durable
    // digest the archive entry carries. A receipt bound to a
    // successor's digest means the tree was displaced or re-bound,
    // and no receipt means the tree was released; either way the
    // producing tree is gone when no archived copy names the row.
    if crate::workspace::live_request_digest(&layout.workspace_root, &handoff.work_id.0)
        .is_some_and(|d| d == seed.request_digest)
    {
        Ok(Some(layout.workspace_of(&handoff.work_id)))
    } else {
        Ok(None)
    }
}

/// The newest `.archive/ws-<work>/preserved-*-<digest16>` entry the
/// producing request's receipt-bound digest names — `None` when the
/// tree was never archived (or the row predates the archive
/// machinery). The archive area is untrusted-shaped input like every
/// managed path: a symlink at either level is never followed. An
/// area that *exists* but is not a plain directory is corrupt
/// managed state — the writer side refuses the same shape outright —
/// so it is a transport failure the bound charges, never a silent
/// fallback to a different attempt's tree.
fn archived_source(
    workspace_root: &Path,
    work_id: &WorkId,
    request_digest: &str,
) -> Result<Option<PathBuf>, HandoffError> {
    if request_digest.is_empty() {
        return Ok(None);
    }
    let short: String = request_digest.chars().take(16).collect();
    let archive_root = workspace_root.join(".archive");
    let work_archive = crate::workspace::work_archive_dir(workspace_root, &work_id.0);
    for dir in [&archive_root, &work_archive] {
        match std::fs::symlink_metadata(dir) {
            Ok(m) if m.is_dir() && !m.file_type().is_symlink() => {}
            Ok(_) => {
                return Err(HandoffError::Transport(format!(
                    "archive area is not a plain directory: {}",
                    dir.display()
                )));
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(HandoffError::Transport(e.to_string())),
        }
    }
    let suffix = format!("-{short}");
    let mut newest: Option<PathBuf> = None;
    for entry in std::fs::read_dir(&work_archive)
        .map_err(|e| HandoffError::Transport(e.to_string()))?
        .flatten()
    {
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if !file_type.is_dir() {
            continue;
        }
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        // `preserved-<nanos>-*` names sort chronologically, so the
        // greatest match is the newest retained copy.
        if name.starts_with("preserved-")
            && name.ends_with(&suffix)
            && newest.as_ref().is_none_or(|p| entry.path() > *p)
        {
            newest = Some(entry.path());
        }
    }
    Ok(newest)
}

/// `export_started`: produce (or re-validate) the bundle. A crashed
/// export leaves an absent or truncated bundle — both re-export, never
/// trusted. A bundle that verifies is reused. Transport failures
/// propagate to the driver, which charges them against the bound.
fn export_stage(
    store: &impl Store,
    layout: &HandoffLayout,
    handoff: &mut ArtifactHandoff,
    seed: &HandoffSeed,
    max_attempts: u32,
) -> Result<(), HandoffError> {
    let out_dir = layout.out_dir_of(handoff);
    let bundle = out_dir.join("export.bundle");
    let Some(workspace) = export_source(layout, handoff, seed)? else {
        // The producing tree was displaced and its archived copy is
        // gone — evicted past the bound or released. Bundling the
        // rebuilt `ws-<work>` would record a different attempt's
        // branch tip as this row's produced commit, so the row
        // converges on absent evidence instead.
        return mark_invalid(store, handoff, "missing_source");
    };

    let produced = git(&workspace, &["rev-parse", "--verify", &seed.branch])?;

    // The durable base is derived here, inside the bounded stage —
    // never from a host token, and never silently empty: a derivation
    // failure is a transport failure charged to the bound, so a lost
    // or unreadable workspace converges on `recovery_exhausted` like
    // every other transport loss. An empty result is the honest
    // "no base branch" case only.
    if handoff.base.is_empty() {
        handoff.base = derive_base(&workspace, &seed.branch)?;
    }

    // Stale check: produced must descend from the recorded base. A spec
    // without source pins records no base — the export covers the whole
    // produced history and the stale check does not apply.
    if !handoff.base.is_empty() && !is_ancestor(&workspace, &handoff.base, &produced)? {
        return mark_invalid(store, handoff, "stale_base");
    }

    // A branch that never moved past the revision it was started at
    // produced nothing — for a Coding/Fix writer that is an absent
    // artifact, not a handoff. A Fix branch starts at its
    // predecessor's produced commit, not the fork point, so the
    // no-op check reads `branch_start` whenever the launch recorded
    // one.
    let branch_start = if seed.branch_start.is_empty() {
        handoff.base.as_str()
    } else {
        seed.branch_start.as_str()
    };
    if matches!(
        seed.invocation.role,
        InvocationRole::Coding | InvocationRole::Fix
    ) && !branch_start.is_empty()
        && produced == branch_start
    {
        return mark_invalid(store, handoff, "nothing_produced");
    }

    if !(bundle.exists() && verify_bundle(&layout.repository, &bundle, &produced)) {
        if bundle.exists() {
            // Truncated/corrupt partial: not evidence — remove and
            // re-export within the bound.
            std::fs::remove_file(&bundle)?;
        }
        std::fs::create_dir_all(&out_dir)?;
        // The bundle carries the work branch's full object closure so it
        // verifies and imports into a handoff repository without
        // prerequisites; `base..produced` remains the manifest's object
        // list, not the transport.
        git(
            &workspace,
            &[
                "bundle",
                "create",
                bundle.to_str().unwrap_or_default(),
                &seed.branch,
            ],
        )
        .inspect_err(|_| {
            let _ = std::fs::remove_file(&bundle);
        })?;
        if !verify_bundle(&layout.repository, &bundle, &produced) {
            let _ = std::fs::remove_file(&bundle);
            // A created bundle that does not verify is corrupt evidence,
            // not transport: exhaust under its own reason.
            handoff.attempt += 1;
            if handoff.attempt >= max_attempts {
                return mark_invalid(store, handoff, "corrupt_bundle");
            }
            persist(store, handoff)?;
            return Ok(());
        }
    }

    handoff.produced = Some(produced);
    handoff.state = HandoffState::BundleWritten;
    persist(store, handoff)?;
    Ok(())
}

/// `bundle_written`: import the verified bundle into quarantine and
/// commit the `imported` row with the manifest digest. A crashed import
/// may leave quarantine objects; the sweep discards and re-imports.
fn import_stage(
    store: &impl Store,
    layout: &HandoffLayout,
    handoff: &mut ArtifactHandoff,
    seed: &HandoffSeed,
) -> Result<(), HandoffError> {
    let Some(produced) = handoff.produced.clone() else {
        return mark_invalid(store, handoff, "missing_produced");
    };
    let bundle = layout.out_dir_of(handoff).join("export.bundle");
    if !bundle.exists() || !verify_bundle(&layout.repository, &bundle, &produced) {
        // The transport body is gone/corrupt after commit — re-export
        // from the still-retained workspace rather than trusting
        // anything else.
        handoff.state = HandoffState::ExportStarted;
        persist(store, handoff)?;
        return Ok(());
    }

    // Discard any quarantine a crashed import left, then re-import the
    // bundle's work-branch ref under the artifact's quarantine name.
    let quarantine = quarantine_ref(&handoff.artifact_id);
    let _ = git(&layout.repository, &["update-ref", "-d", &quarantine]);
    git(
        &layout.repository,
        &[
            "fetch",
            bundle.to_str().unwrap_or_default(),
            &format!("+refs/heads/{}:{quarantine}", seed.branch),
        ],
    )?;
    git(&layout.repository, &["fsck", "--connectivity-only"])
        .map_err(|_| HandoffError::Transport("fsck connectivity failed".into()))?;

    let manifest = canonical_manifest(store, handoff, &produced, layout)?;
    handoff.manifest_digest = Some(sha256_hex(
        "artifact-manifest-v1",
        &canonical_json(&manifest),
    ));
    handoff.state = HandoffState::Imported;
    persist(store, handoff)?;
    Ok(())
}

/// `imported`: establish `refs/taisan/artifacts/<id>` under the
/// expected-absent guard, then commit `acknowledged` only after the ref
/// reads back as `produced`. Crash windows: ref present + row imported
/// → verify ref == produced and acknowledge; row without ref →
/// re-derive from quarantine after re-verifying the manifest.
fn acknowledge_stage(
    store: &impl Store,
    layout: &HandoffLayout,
    handoff: &mut ArtifactHandoff,
) -> Result<(), HandoffError> {
    let Some(produced) = handoff.produced.clone() else {
        return mark_invalid(store, handoff, "missing_produced");
    };
    let reference = artifact_ref(&handoff.artifact_id);

    // Ref present from a crashed earlier pass: commit `acknowledged`
    // only when ref *and* manifest digest match — a stale digest under
    // the right ref is retained as invalid, never acknowledged.
    match git(&layout.repository, &["rev-parse", "--verify", &reference]) {
        Ok(current) if current == produced => {
            let manifest = canonical_manifest(store, handoff, &produced, layout)?;
            let digest = sha256_hex("artifact-manifest-v1", &canonical_json(&manifest));
            if handoff.manifest_digest.as_deref() != Some(digest.as_str()) {
                return mark_invalid(store, handoff, "digest_mismatch");
            }
            handoff.state = HandoffState::Acknowledged;
            persist(store, handoff)?;
            return Ok(());
        }
        Ok(_) => {
            // A ref we did not write occupying the name is a conflict —
            // never overwrite another artifact's acknowledgement.
            return mark_invalid(store, handoff, "ref_conflict");
        }
        Err(_) => {}
    }

    // Recreate the ref only after the stored manifest still verifies
    // against the imported objects.
    let manifest = canonical_manifest(store, handoff, &produced, layout)?;
    let digest = sha256_hex("artifact-manifest-v1", &canonical_json(&manifest));
    if handoff.manifest_digest.as_deref() != Some(digest.as_str()) {
        return mark_invalid(store, handoff, "digest_mismatch");
    }
    if git(
        &layout.repository,
        &[
            "update-ref",
            &reference,
            &produced,
            "", // expected absent
        ],
    )
    .is_err()
    {
        // Lost a create race: re-read rather than overwrite.
        match git(&layout.repository, &["rev-parse", "--verify", &reference]) {
            Ok(current) if current == produced => {}
            _ => return mark_invalid(store, handoff, "ref_conflict"),
        }
    }
    handoff.state = HandoffState::Acknowledged;
    persist(store, handoff)?;
    Ok(())
}

/// Canonical manifest (docs/worker-protocol.md): `{format_version,
/// repository, base, produced, tree, sorted object ids of base..
/// produced}` — computed over the objects in `repo`.
fn canonical_manifest_at(
    repo: &Path,
    repository: &str,
    base: &str,
    produced: &str,
) -> Result<serde_json::Value, HandoffError> {
    let tree = git(repo, &["rev-parse", &format!("{produced}^{{tree}}")])?;
    let range = if base.is_empty() {
        produced.to_string()
    } else {
        format!("{base}..{produced}")
    };
    let objects_out = git(repo, &["rev-list", "--objects", &range])?;
    let mut objects: Vec<String> = objects_out
        .lines()
        .filter_map(|l| l.split_whitespace().next().map(String::from))
        .collect();
    objects.sort();
    objects.dedup();
    Ok(serde_json::json!({
        "format_version": 1,
        "repository": repository,
        "base": base,
        "produced": produced,
        "tree": tree,
        "objects": objects,
    }))
}

/// The `manifest_digest` recorded for a `(base, produced)` pair whose
/// objects live in `repo` — the coordinator-derived value handoff
/// rows and adopted-head provenance rows (#382) both carry.
pub(crate) fn canonical_manifest_digest(
    repo: &Path,
    repository: &str,
    base: &str,
    produced: &str,
) -> Result<String, HandoffError> {
    let manifest = canonical_manifest_at(repo, repository, base, produced)?;
    Ok(sha256_hex(
        "artifact-manifest-v1",
        &canonical_json(&manifest),
    ))
}

/// The handoff-row caller: reads the repository identity the recorded
/// row binds and computes the manifest over the handoff bare.
fn canonical_manifest(
    store: &impl Store,
    handoff: &ArtifactHandoff,
    produced: &str,
    layout: &HandoffLayout,
) -> Result<serde_json::Value, HandoffError> {
    let repository = store
        .transact(|tx| tx.work(&handoff.work_id))?
        .map(|w| w.binding.repository.repository.as_str().to_string())
        .unwrap_or_default();
    canonical_manifest_at(&layout.repository, &repository, &handoff.base, produced)
}

/// Whether the workspace and the out-directory bundle may be reclaimed:
/// only an `acknowledged` row *and* a ref resolving to `produced`.
pub fn reclaimable(layout: &HandoffLayout, handoff: &ArtifactHandoff) -> bool {
    if handoff.state != HandoffState::Acknowledged {
        return false;
    }
    let Some(produced) = &handoff.produced else {
        return false;
    };
    git(
        &layout.repository,
        &["rev-parse", "--verify", &artifact_ref(&handoff.artifact_id)],
    )
    .map(|r| r == *produced)
    .unwrap_or(false)
}

/// Wall-clock bound for one verification command under the recorded
/// v1 hygiene-only profile (docs/worker-protocol: the runner is
/// bounded by its own per-command timeout). A dispatch carrying a
/// verified `taisan.worker.request/2` body selects the approved §14.5
/// profile instead — the bound follows the durable request record,
/// never the ambient configuration.
const VERIFICATION_TIMEOUT_V1: Duration = Duration::from_secs(300);
/// Captured-output bound under the recorded v1 profile: the 64 KiB
/// tail read back after the runner settles.
const VERIFICATION_OUTPUT_V1: u64 = 64 * 1024;
/// The approved v2 verification profile (`docs/v0.3.md` §14.5): 30
/// minutes per command — never silently inherited from v1.
const VERIFICATION_TIMEOUT_V2: Duration = Duration::from_secs(30 * 60);
/// The approved v2 captured-output bound: an 8 MiB tail.
const VERIFICATION_OUTPUT_V2: u64 = 8 * 1024 * 1024;

// The bound-marker vocabulary and the artifact-ref spelling are
// durable-evidence contract: they live in `workloop_core::domain` next
// to `VerificationResult` so the lane's proof classifier reads the same
// recipe the producers write (#602 Stage B).
pub use workloop_core::domain::{
    BOUND_MARKER_PREFIX, deadline_bound_marker, is_bound_marker, is_placement_bound_marker,
    placement_bound_marker,
};

/// The resolved §14.5 enforcement for one verification command:
/// either the recorded hygiene-only runner or the contained sandbox
/// context. `identity` is the `environment_digest` fragment — the
/// effective host set and toolchain/cache digests are part of the
/// recorded environment identity, never recomputed later.
enum Enforcement {
    Hygiene,
    Contained(Box<ContainedVerification>),
}

struct ContainedVerification {
    profile: IsolationProfile,
    port: Arc<dyn ProcessControlPort + Send + Sync>,
    toolchain: Option<PathBuf>,
    caches: Vec<PathBuf>,
    /// Effective egress hosts: installation allowlist ∪ the request's
    /// declared hosts, normalized and deduplicated.
    egress_hosts: Vec<String>,
    egress_dir: PathBuf,
    relay_exe: PathBuf,
    /// The host path a `file:` runtime credential was read from,
    /// masked inside every verification mount plan — a source beneath
    /// a covered bind would otherwise stay readable at its own
    /// spelling even though the contract exposes only the staged
    /// `/taisan/runtime-auth`. `None` for `env:`/`command:` providers
    /// and for a boundary that grants no credential.
    credential_source: Option<PathBuf>,
    /// The gate's boundary identity — toolchain/cache digests plus
    /// the effective host set. Any change re-proves the battery.
    boundary_digest: String,
    /// The installation's dependency mount declarations (#672),
    /// resolved per command against the produced commit's key file.
    dependency_mounts: Vec<DependencyMountDecl>,
    identity: serde_json::Value,
}

/// The runtime boundary's answer for the credential mask a contained
/// verification needs: `Ok` carries the resolved `file:` credential
/// source path (`None` for providers with no host path and for no
/// boundary at all); `Err` is the boundary resolution refusal — a
/// contained verification records it `Inconclusive` rather than mask
/// nothing.
pub type CredentialMaskSource = Result<Option<PathBuf>, String>;

/// Resolve the §14.5 enforcement for one command. `Err` is a typed
/// refusal reason recorded `Inconclusive` — a missing toolchain or
/// cache, an egress host that names a model-API destination, an
/// unreadable boundary path, or an unresolvable credential mask
/// source is repairable configuration evidence, never an open-network
/// fallback.
fn prepare_enforcement(
    layout: &HandoffLayout,
    declared_egress_hosts: &[String],
    credential_source: &CredentialMaskSource,
) -> Result<Enforcement, String> {
    let Some(sandbox) = &layout.verification else {
        // A request declaring verification egress hosts asks for a
        // bounded proxy; a hygiene-only runner cannot grant one, so
        // it refuses rather than degrade to the host's unrestricted
        // network (§14.5: never an open-network fallback).
        if declared_egress_hosts.iter().any(|h| !h.trim().is_empty()) {
            return Err(
                "verification.egress_declared_without_sandbox: the request declares \
                 verification egress hosts but the installation configures no \
                 verification sandbox to grant them through"
                    .into(),
            );
        }
        return Ok(Enforcement::Hygiene);
    };
    // The credential mask follows the resolved boundary grant: a
    // boundary that cannot produce one refuses the verification closed
    // rather than leave a `file:` source readable inside the sandbox
    // at its own spelling.
    let credential_source = credential_source.clone()?;
    // Configured paths must exist before the first dispatch — a
    // missing toolchain or cache is a preflight failure, never a
    // download at verification time.
    if let Some(toolchain) = &sandbox.toolchain
        && !toolchain.exists()
    {
        return Err(format!(
            "verification.toolchain_missing: {}",
            toolchain.display()
        ));
    }
    // A declared boundary path that is a symlink resolves on the host
    // — `exists()` follows it — but the sandbox bind mounts the
    // declared path, never the link target, so the path dangles
    // inside. Name the shape explicitly rather than reporting the
    // unreadable-path refusal the boundary digest would emit.
    if let Some(toolchain) = &sandbox.toolchain
        && toolchain.is_symlink()
    {
        return Err(format!(
            "verification.toolchain_symlink: {}",
            toolchain.display()
        ));
    }
    for cache in &sandbox.caches {
        if !cache.exists() {
            return Err(format!("verification.cache_missing: {}", cache.display()));
        }
        if cache.is_symlink() {
            return Err(format!("verification.cache_symlink: {}", cache.display()));
        }
    }
    // Dependency mount declarations are installation configuration —
    // a malformed grammar or a missing provisioning root is a
    // preflight refusal like the cache checks above, never a
    // verify-time surprise (#672). The per-command resolution itself
    // runs against the produced commit later.
    for decl in &sandbox.dependency_mounts {
        workloop_core::domain::validate_verification_writable_path(&decl.tree_path)
            .map_err(|e| format!("verification.dep_mount_tree_path: {e}"))?;
        workloop_core::domain::validate_verification_writable_path(&decl.key_file)
            .map_err(|e| format!("verification.dep_mount_key_file: {e}"))?;
        if !decl.source_root.is_absolute() {
            return Err(format!(
                "verification.dep_mount_root: {} is not absolute",
                decl.source_root.display()
            ));
        }
        if !decl.source_root.is_dir() {
            return Err(format!(
                "verification.dep_mount_root: {} is not a directory",
                decl.source_root.display()
            ));
        }
        if decl.source_root.is_symlink() {
            return Err(format!(
                "verification.dep_mount_root: {} is a symlink",
                decl.source_root.display()
            ));
        }
    }
    let mut hosts = sandbox.egress_allowlist.clone();
    for declared in declared_egress_hosts {
        let host = declared.trim().to_lowercase();
        if !host.is_empty() && !hosts.contains(&host) {
            hosts.push(host);
        }
    }
    hosts.sort();
    hosts.dedup();
    // Verification egress never contains a model-API host — an
    // effective host that names one is an admission gap, refused
    // rather than silently granted (§14.5).
    for host in &hosts {
        if sandbox
            .model_api_hosts
            .iter()
            .any(|model| model.eq_ignore_ascii_case(host))
        {
            return Err(format!(
                "verification.egress_denied: '{host}' is a model-API host"
            ));
        }
    }
    let toolchain_digest = match &sandbox.toolchain {
        None => serde_json::Value::Null,
        Some(path) => serde_json::Value::String(
            verification_path_digest(path)
                .map_err(|e| format!("verification.toolchain_unreadable: {e}"))?,
        ),
    };
    let cache_digests = sandbox
        .caches
        .iter()
        .map(|path| {
            verification_path_digest(path)
                .map_err(|e| format!("verification.cache_unreadable: {e}"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let boundary_digest = sha256_hex(
        "verification-boundary-v1",
        &canonical_json(&serde_json::json!({
            "toolchain": toolchain_digest,
            "caches": cache_digests,
            "egress_hosts": hosts,
            // The installation's dependency provisioning policy —
            // declared shape only; per-artifact key/content identity
            // lands on the run's environment digest (#672).
            "dependency_mounts": sandbox.dependency_mounts.iter().map(|decl| {
                serde_json::json!({
                    "tree_path": decl.tree_path,
                    "key_file": decl.key_file,
                    "source_root": decl.source_root,
                })
            }).collect::<Vec<_>>(),
        })),
    );
    Ok(Enforcement::Contained(Box::new(ContainedVerification {
        profile: sandbox.profile.clone(),
        port: sandbox.port.clone(),
        toolchain: sandbox.toolchain.clone(),
        caches: sandbox.caches.clone(),
        egress_hosts: hosts.clone(),
        egress_dir: sandbox.egress_dir.clone(),
        relay_exe: sandbox.relay_exe.clone(),
        credential_source,
        dependency_mounts: sandbox.dependency_mounts.clone(),
        identity: serde_json::json!({
            "kind": "contained",
            "profile": sandbox.profile.id,
            "boundary": boundary_digest,
            "egress_hosts": hosts,
        }),
        boundary_digest,
    })))
}

/// The §14.5 setup preflight: a trivial command inside the enforced
/// profile with the toolchain and caches mounted — proves the mounts
/// exist and are read-only before the declared argv runs. `Ok(())`
/// only on a clean exit; every other outcome is a typed refusal.
fn prove_verification_mounts(
    ctx: &ContainedVerification,
    layout: &HandoffLayout,
    primitive: &Path,
    env: &WorkerEnv,
) -> Result<(), String> {
    let mut checks = Vec::new();
    if ctx.toolchain.is_some() {
        checks.push("test -d /taisan/toolchain".to_string());
    }
    // Cache paths reach the probe through the environment, never
    // spliced into the shell text — a path containing a quote or
    // space cannot rewrite the check.
    let mut probe_env = env.clone();
    for (i, cache) in ctx.caches.iter().enumerate() {
        let var = format!("TISAAN_VERIFY_CACHE_{i}");
        probe_env
            .vars
            .push((var.clone(), cache.to_string_lossy().into_owned()));
        checks.push(format!("test -d \"${var}\" && ! test -w \"${var}\""));
    }
    if checks.is_empty() {
        return Ok(());
    }
    let plan = MountPlan {
        workspace: None,
        request: None,
        input: None,
        out: None,
        gitconfig: None,
        runtime_auth: None,
        provider_config: None,
        proxy_sock: None,
        toolchain: ctx.toolchain.clone(),
        caches: ctx.caches.clone(),
        ca_bundles: containment::ca_trust_binds(&ctx.profile),
        extra_binds: vec![],
        extra_rw_binds: vec![],
        supervised_binds: vec![],
        worker: None,
        tree_binds: vec![],
        mask_roots: layout.mask_roots(),
        masked_files: ctx.credential_source.iter().cloned().collect(),
    };
    let argv = vec!["/bin/sh".to_string(), "-c".to_string(), checks.join(" && ")];
    if let Some(reason) = containment::plan_denial(&plan) {
        return Err(format!("verification.toolchain_preflight_failed: {reason}"));
    }
    let outer = containment::bwrap_args(primitive, &plan, &argv, "/tmp");
    match ctx.port.run_probe(
        &outer,
        Path::new("/"),
        &probe_env,
        containment::PROBE_TIMEOUT,
    ) {
        Ok(workloop_core::ports::ProbeOutcome::Exited { success: true, .. }) => Ok(()),
        Ok(workloop_core::ports::ProbeOutcome::Exited { .. }) => {
            Err("verification.toolchain_preflight_failed: the mounted toolchain/cache check did not pass inside the profile".into())
        }
        Ok(workloop_core::ports::ProbeOutcome::Bounded) => Err(
            "verification.toolchain_preflight_failed: the mounted toolchain/cache check did not answer within the bound".into(),
        ),
        Err(workloop_core::ports::SpawnError::Refused { reason }) => Err(format!(
            "verification.toolchain_preflight_failed: spawn refused: {reason}"
        )),
        Err(workloop_core::ports::SpawnError::Unknown { reason, .. }) => Err(format!(
            "verification.toolchain_preflight_failed: spawn unknown: {reason}"
        )),
    }
}

/// Run one declared argv inside the §14.5 sandbox: the containment
/// gate proves the negative-probe battery for this exact argv and
/// boundary identity, the toolchain/cache mounts are preflighted,
/// egress is the separate declared-host CONNECT proxy (never the
/// Worker model-API proxy, never a runtime credential), and the
/// produced tree plus handoff repository stay read-only while the
/// worktree's own gitdir is the single writable metadata bind.
#[allow(clippy::too_many_arguments)]
fn run_verification_contained(
    ctx: &ContainedVerification,
    layout: &HandoffLayout,
    argv: &[String],
    worktree: &Path,
    gitdir: &Path,
    log_path: &Path,
    env_root: &Path,
    scratch_out: &Path,
    tag: &str,
    tree_binds: Vec<containment::TreeBind>,
    timeout: Duration,
) -> VerificationRun {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let gate = match containment::gate_for_verification(
        ctx.port.as_ref(),
        &layout.workspace_root,
        &ctx.profile,
        argv,
        Some(&ctx.boundary_digest),
        now,
    ) {
        Ok(gate) => gate,
        Err(containment::GateError::Refused(reason)) => {
            return VerificationRun::Refused(format!("verification.containment_refused: {reason}"));
        }
        Err(containment::GateError::Fault(detail)) => {
            return VerificationRun::Refused(format!("verification.containment_fault: {detail}"));
        }
    };
    let Gate::Ready { primitive, worker } = gate else {
        return VerificationRun::Refused(
            "verification.profile_uncontained: the isolation profile declares no sandbox primitive"
                .into(),
        );
    };
    let env = match isolation::prepare(&ctx.profile, env_root) {
        Ok(env) => env,
        Err(why) => {
            return VerificationRun::Refused(format!(
                "isolation.environment_preparation_failed: {why}"
            ));
        }
    };
    let contained = containment::contained_env(&env, None);
    if let Err(reason) = prove_verification_mounts(ctx, layout, &primitive, &contained) {
        return VerificationRun::Refused(reason);
    }
    // The separate declared dependency-host policy: a per-command
    // CONNECT proxy on its own socket and evidence log. Empty hosts
    // start no proxy and leave egress fully denied.
    let proxy = if ctx.egress_hosts.is_empty() {
        None
    } else {
        // The socket name is digest-bounded and the directory
        // sun_path-safe: `tag` carries the artifact id and requirement
        // verbatim and a deep state root must not turn egress into an
        // unavailable-proxy refusal.
        let sock_tag = &sha256_hex("verify-egress", tag.as_bytes())[..16];
        let sock_dir = match crate::egress::socket_dir(&ctx.egress_dir) {
            Ok(dir) => dir,
            Err(e) => {
                return VerificationRun::Refused(format!("verification.egress_unavailable: {e}"));
            }
        };
        let sock = sock_dir.join(format!("verify-{sock_tag}.sock"));
        let evidence = ctx
            .egress_dir
            .join(format!("verify-{sock_tag}-egress.jsonl"));
        match ConnectProxy::start(&sock, ctx.egress_hosts.clone(), &evidence) {
            Ok(proxy) => Some(proxy),
            Err(e) => {
                return VerificationRun::Refused(format!("verification.egress_unavailable: {e}"));
            }
        }
    };
    let inner = argv.to_vec();
    let (exec_argv, proxy_url) = if proxy.is_some() {
        (
            containment::relay_wrapped(&inner, &ctx.relay_exe),
            Some(crate::egress::RELAY_PROXY_URL),
        )
    } else {
        (inner, None)
    };
    // The worktree binds read-only at its own path so the `.git`
    // pointer and the gitdir back-link resolve unchanged; the bare
    // repository binds read-only for objects and refs; the worktree's
    // own gitdir is the single writable metadata bind so `git status`
    // can refresh its index — it can never reach another artifact's
    // refs or objects. The submission's argv is not a mount
    // declaration: unlike the operator-configured worker argv, an
    // absolute-path element here names a host file the submission
    // cannot be allowed to read — nothing is derived from it, so a
    // missing path fails honestly inside the sandbox and the captured
    // output can never carry host bytes. The worktree and repository
    // binds go in `supervised_binds`, not `extra_binds`: the
    // supervisor produced the trees (a clean worktree, git-managed
    // objects and refs), so the deep tree certification `plan_denial`
    // runs on declared sources does not apply — a repository larger
    // than the scan's entry bound must still verify. The relay is a
    // single resolved file, not a supervisor-produced tree: it stays
    // a declared-class bind like the launch plans keep it.
    let mut extra_binds = Vec::new();
    if proxy.is_some() {
        let relay = ctx.relay_exe.clone();
        if relay.is_absolute() && relay.exists() && !extra_binds.contains(&relay) {
            extra_binds.push(relay);
        }
    }
    let plan = MountPlan {
        workspace: None,
        request: None,
        input: None,
        out: Some(scratch_out.to_path_buf()),
        gitconfig: Some(env_root.join("gitconfig")),
        runtime_auth: None,
        provider_config: None,
        proxy_sock: proxy.as_ref().map(|p| p.sock_path().to_path_buf()),
        toolchain: ctx.toolchain.clone(),
        caches: ctx.caches.clone(),
        ca_bundles: containment::ca_trust_binds(&ctx.profile),
        extra_binds,
        extra_rw_binds: vec![gitdir.to_path_buf()],
        supervised_binds: vec![worktree.to_path_buf(), layout.repository.clone()],
        worker: worker.clone(),
        tree_binds,
        mask_roots: layout.mask_roots(),
        masked_files: ctx.credential_source.iter().cloned().collect(),
    };
    let _ = std::fs::create_dir_all(scratch_out);
    if let Some(reason) = containment::plan_denial(&plan) {
        return VerificationRun::Refused(format!("verification.containment_refused: {reason}"));
    }
    let inner_cwd = worktree.to_string_lossy().into_owned();
    let outer = containment::bwrap_args(&primitive, &plan, &exec_argv, &inner_cwd);
    let env = containment::contained_env(&env, proxy_url);
    let run = run_verification_command(&outer, worktree, log_path, &env, timeout);
    if let Some(proxy) = proxy {
        proxy.shutdown();
    }
    run
}

/// Run one declared verification argv on an independent clean worktree
/// of the exact produced commit and record the result. Runs only on an
/// acknowledged handoff — never on a claim or an unverified tree.
/// `declared_egress_hosts` is the request's immutable
/// `verification_egress_hosts` — the Work-declared half of the §14.5
/// effective egress set.
#[allow(clippy::too_many_arguments)]
pub fn verify(
    store: &impl Store,
    layout: &HandoffLayout,
    artifact_id: &str,
    requirement: &str,
    argv: &[String],
    scratch: &Path,
    declared_egress_hosts: &[String],
    writable_paths: &[String],
    credential_source: &CredentialMaskSource,
    clock: &mut dyn FnMut() -> i64,
) -> Result<VerificationResult, HandoffError> {
    let (timeout, output_cap) = verification_bounds(store, artifact_id, clock())?;
    verify_with_timeout(
        store,
        layout,
        artifact_id,
        requirement,
        argv,
        scratch,
        timeout,
        output_cap,
        declared_egress_hosts,
        writable_paths,
        credential_source,
    )
}

/// The per-command bounds the durable subject record selects: a
/// verified `taisan.worker.request/2` body means the approved §14.5
/// 30 min / 8 MiB profile; a v1 dispatch or an absent body keeps the
/// recorded 300 s / 64 KiB values. An adopted-head subject has no
/// handoff row to read, so its own coordinator-recorded provenance
/// row (#382, #664) is the trusted declaration — a real verification
/// suite must fit the same v2 class a produced head gets (#760).
/// Selection reads durable state only — the subject's own rows
/// decide, so a later configuration change cannot silently re-bound
/// an in-flight artifact. §14.5 bounds the profile timeout by the
/// Execution deadline: the immutable wire `deadline_unix_seconds`
/// clamps it, so one command can never overrun the budget the request
/// granted. An adopted subject carries no wire request and no
/// deadline — nothing clamps its bound, the same answer
/// `request_anchor` gives for the run's wire deadline.
#[doc(hidden)]
pub fn verification_bounds(
    store: &impl Store,
    artifact_id: &str,
    now_unix_seconds: i64,
) -> Result<(Duration, u64), HandoffError> {
    let (v2, deadline) = store.transact(|tx| {
        Ok(match tx.artifact_handoff(artifact_id)? {
            Some(handoff) => match tx.worker_request_body(&handoff.request_id)? {
                Some(body) if body.verifies() => {
                    let req = WorkerRequestV2::parse(&body.canonical_body).map_err(|e| {
                        StoreError::Internal {
                            detail: format!("worker request body unreadable: {e}"),
                        }
                    })?;
                    (true, Some(req.budget.deadline_unix_seconds))
                }
                // A body row that fails integrity is corrupt durable
                // state — a fault, never a silent downgrade to the
                // recorded v1 bounds and profile.
                Some(_) => {
                    return Err(StoreError::Internal {
                        detail: format!(
                            "worker request body for {} is corrupt",
                            handoff.request_id
                        ),
                    });
                }
                None => (false, None),
            },
            // No handoff row: an adopted-head provenance row is the
            // subject's own durable declaration — coordinator-minted
            // trusted provenance, the same trust class as a verified
            // request body, so the approved v2 bound applies. A bare
            // `adopted/` id with no recorded row stays v1 like any
            // other non-subject.
            None => (tx.adopted_artifact(artifact_id)?.is_some(), None),
        })
    })?;
    let (timeout, output_cap) = if v2 {
        (VERIFICATION_TIMEOUT_V2, VERIFICATION_OUTPUT_V2)
    } else {
        (VERIFICATION_TIMEOUT_V1, VERIFICATION_OUTPUT_V1)
    };
    let timeout = match deadline {
        // A deadline that already passed bounds the run to zero: the
        // command times out immediately and records `Inconclusive`,
        // the same honest evidence a spent timeout reports.
        Some(deadline) => {
            let remaining = deadline.saturating_sub(now_unix_seconds).max(0) as u64;
            timeout.min(Duration::from_secs(remaining))
        }
        None => timeout,
    };
    Ok((timeout, output_cap))
}

#[doc(hidden)]
#[allow(clippy::too_many_arguments)]
pub fn verify_with_timeout(
    store: &impl Store,
    layout: &HandoffLayout,
    artifact_id: &str,
    requirement: &str,
    argv: &[String],
    scratch: &Path,
    timeout: Duration,
    output_cap: u64,
    declared_egress_hosts: &[String],
    writable_paths: &[String],
    credential_source: &CredentialMaskSource,
) -> Result<VerificationResult, HandoffError> {
    // The durable subject decides the produced commit: an
    // acknowledged handoff row, or an adopted-head provenance row
    // (#664) whose `produced` is the adopted head itself. Anything
    // else is not a verification subject.
    let produced = store
        .transact(|tx| -> Result<Result<String, String>, StoreError> {
            match tx.artifact_handoff(artifact_id)? {
                Some(handoff) => Ok(if handoff.state != HandoffState::Acknowledged {
                    Err(format!(
                        "handoff {artifact_id} not acknowledged ({:?})",
                        handoff.state
                    ))
                } else {
                    handoff
                        .produced
                        .ok_or_else(|| "acknowledged without produced".to_string())
                }),
                None => Ok(tx
                    .adopted_artifact(artifact_id)?
                    .map(|a| a.produced)
                    .ok_or_else(|| "no verification subject".to_string())),
            }
        })?
        .map_err(HandoffError::Transport)?;
    let reference = artifact_ref(artifact_id);
    // An unresolvable or moved produced ref is a custody problem, not
    // a concluded run — record the typed operational marker so the
    // gate reads repair-owed unavailability instead of an opaque
    // pass-fault that leaves the requirement pending (#602 Stage C,
    // M05/M06).
    match git(&layout.repository, &["rev-parse", "--verify", &reference]) {
        Ok(resolved) if resolved == produced => {}
        Ok(resolved) => {
            return record_operational(
                store,
                artifact_id,
                requirement,
                argv,
                &produced,
                format!("ref {reference} resolves {resolved}, not {produced}"),
            );
        }
        Err(e) => {
            return record_operational(
                store,
                artifact_id,
                requirement,
                argv,
                &produced,
                format!("ref {reference} unresolvable: {e}"),
            );
        }
    }

    // A spent bound permits no run at all, and the bound is known
    // before any cost is paid (`docs/v0.3.md` §14.5: bounds are checked
    // before the cost is paid). Return before enforcement resolution,
    // toolchain/cache hashing, and worktree maintenance. Enforcement
    // never ran, so the evidence carries the dedicated bound marker —
    // never a fabricated `environment_digest`.
    if timeout.is_zero() {
        let result = VerificationResult {
            id: String::new(),
            artifact_id: artifact_id.to_string(),
            requirement: requirement.to_string(),
            argv: argv.to_vec(),
            produced,
            environment_digest: deadline_bound_marker(),
            result: VerificationOutcome::Inconclusive,
            output: "execution deadline elapsed before verification started".to_string(),
            recorded_seq: 0,
        };
        let (_, result) = workloop_core::work::record_verification_result(store, result)?;
        return Ok(result);
    }

    // The §14.5 enforcement resolves before the worktree: a missing
    // toolchain/cache or a denied egress host records the same bounded
    // Inconclusive evidence a failed command would — never an
    // open-network fallback.
    let enforcement = prepare_enforcement(layout, declared_egress_hosts, credential_source);
    // #672: the spec's declared writable output areas and the
    // installation's dependency mounts resolve against the produced
    // commit's tracked tree — the git tree is the authority, not
    // filesystem existence. A declaration the tree cannot honor, a
    // provisioning gap, or any writable declaration under the
    // hygiene-only runner (which cannot keep tracked inputs
    // read-only) is a typed environment refusal: repair-owed
    // Inconclusive evidence, never a command verdict.
    let mut env_refusal = None;
    let mut writable_rels: Vec<PathBuf> = Vec::new();
    let mut dep_mounts = Vec::new();
    match &enforcement {
        Ok(Enforcement::Hygiene) if !writable_paths.is_empty() => {
            env_refusal = Some(
                "verification.writable_paths_uncontained: the spec declares writable \
                 output areas but the installation configures no verification containment — \
                 the read-only tracked-input guarantee cannot be honored"
                    .to_string(),
            );
        }
        Ok(Enforcement::Contained(ctx)) => {
            match verify_mounts::check_writable_paths(&layout.repository, &produced, writable_paths)
                .and_then(|rels| {
                    verify_mounts::resolve_dependency_mounts(
                        &layout.repository,
                        &produced,
                        &ctx.dependency_mounts,
                        &rels,
                    )
                    .map(|mounts| (rels, mounts))
                }) {
                Ok((rels, mounts)) => {
                    writable_rels = rels;
                    dep_mounts = mounts;
                }
                Err(reason) => {
                    env_refusal = Some(format!("verification.declaration_refused: {reason}"));
                }
            }
        }
        _ => {}
    }
    if let Some(reason) = env_refusal {
        let result = VerificationResult {
            id: String::new(),
            artifact_id: artifact_id.to_string(),
            requirement: requirement.to_string(),
            argv: argv.to_vec(),
            produced: produced.clone(),
            environment_digest: workloop_core::domain::refused_verification_env_digest(
                argv, &produced, &reference,
            ),
            result: VerificationOutcome::Inconclusive,
            output: reason,
            recorded_seq: 0,
        };
        let (_, result) = workloop_core::work::record_verification_result(store, result)?;
        return Ok(result);
    }
    // The applied #672 environment — declared writable areas plus
    // each resolved dependency mount's destination, key material,
    // and measured subtree — binds what the command actually read.
    let environment_digest = enforcement.as_ref().ok().map(|e| match e {
        Enforcement::Hygiene => {
            workloop_core::domain::hygiene_verification_env_digest(argv, &produced, &reference)
        }
        Enforcement::Contained(ctx) => workloop_core::domain::contained_verification_env_digest(
            argv,
            &produced,
            &reference,
            &ctx.identity,
            &writable_rels,
            &dep_mounts_json(&dep_mounts),
        ),
    });
    let environment_digest = environment_digest.unwrap_or_else(|| {
        // An enforcement refusal still records an honest digest over
        // what was attempted — the refusal reason is the evidence. The
        // recipe is shared with the lane's classifier so a refused
        // environment reads as repair-owed, never as a concluded run.
        workloop_core::domain::refused_verification_env_digest(argv, &produced, &reference)
    });

    // Independent worktree of the exact commit; nothing inherits from
    // another command's checkout.
    let tag = format!(
        "{}-{}",
        artifact_id.replace('/', "-"),
        requirement.replace(['/', '[', ']'], "-")
    );
    // A refused enforcement boundary never registers a worktree —
    // mutating the handoff repository is part of the cost the
    // refusal exists to avoid, and cleanup below is only
    // best-effort.
    let (result, output, operational) = match &enforcement {
        Err(reason) => (VerificationOutcome::Inconclusive, reason.clone(), false),
        Ok(enforcement) => execute_verification_command(
            layout,
            enforcement,
            argv,
            &produced,
            scratch,
            &tag,
            &writable_rels,
            &dep_mounts,
            timeout,
            output_cap,
        ),
    };

    let result = VerificationResult {
        id: String::new(),
        artifact_id: artifact_id.to_string(),
        requirement: requirement.to_string(),
        argv: argv.to_vec(),
        produced,
        environment_digest: if operational {
            workloop_core::domain::operational_bound_marker()
        } else {
            environment_digest
        },
        result,
        output,
        recorded_seq: 0,
    };
    let (_, result) = workloop_core::work::record_verification_result(store, result)?;
    Ok(result)
}

/// Materialize a clean detached worktree of `commit` inside `scratch`,
/// run one declared argv under the resolved enforcement, and settle
/// `(outcome, captured output, operational)`. `operational` marks
/// machinery failure — worktree, spawn, mount setup, relay — never a
/// verdict: the caller records `Inconclusive` under the operational
/// marker for a work result, or degrades a baseline (#693) — the
/// machinery could not run the command either way. The worktree is
/// always removed; removal failure is best-effort.
#[allow(clippy::too_many_arguments)]
fn execute_verification_command(
    layout: &HandoffLayout,
    enforcement: &Enforcement,
    argv: &[String],
    commit: &str,
    scratch: &Path,
    tag: &str,
    writable_rels: &[PathBuf],
    dep_mounts: &[crate::verify_mounts::ResolvedDependencyMount],
    timeout: Duration,
    output_cap: u64,
) -> (VerificationOutcome, String, bool) {
    // #854: a declared argv may opt into the typed exit-code
    // contract with a reserved leading element. It is stripped before
    // any execution path — the declared argv stays verbatim in the
    // caller's evidence/digest binding — so the executable never sees
    // the marker.
    let (contract, exec_argv) = verification_outcome_contract(argv);
    if !argv.is_empty() && exec_argv.is_empty() {
        return (
            VerificationOutcome::Inconclusive,
            "verification argv has no executable after the exit-contract marker".into(),
            false,
        );
    }
    let worktree = scratch.join(format!("verify-{tag}"));
    let log_path = scratch.join(format!("verify-out-{tag}.log"));
    let _ = std::fs::create_dir_all(scratch);
    // A crashed earlier run can leave a registered worktree whose
    // directory was swept: prune stale registrations, clear the path,
    // then add fresh — `worktree add` refuses a registered path.
    let _ = git(&layout.repository, &["worktree", "prune"]);
    let _ = std::fs::remove_dir_all(&worktree);
    // The log path is fixed per requirement and reused across retries.
    // Clear any prior attempt's log before this attempt can inherit it:
    // a refusal or a pre-create spawn failure never writes a fresh log
    // and must not read the previous attempt's evidence back. The path
    // is supervisor-owned scratch; remove a link itself, never follow it.
    match std::fs::symlink_metadata(&log_path) {
        Ok(meta) if meta.is_dir() => {
            let _ = std::fs::remove_dir_all(&log_path);
        }
        Ok(_) => {
            let _ = std::fs::remove_file(&log_path);
        }
        Err(_) => {}
    }
    let (result, output, operational) = match git(
        &layout.repository,
        &[
            "worktree",
            "add",
            "--detach",
            worktree.to_str().unwrap_or_default(),
            commit,
        ],
    ) {
        Err(e) => (
            VerificationOutcome::Inconclusive,
            format!("worktree: {e}"),
            true,
        ),
        Ok(_) => {
            let env_root = scratch.join(format!("verify-env-{tag}"));
            // The worktree's own gitdir is the single writable
            // metadata bind: `git status` can refresh its index
            // without ever reaching another artifact's refs.
            let gitdir = git(&worktree, &["rev-parse", "--absolute-git-dir"])
                .map(PathBuf::from)
                .unwrap_or_else(|_| {
                    layout
                        .repository
                        .join("worktrees")
                        .join(format!("verify-{tag}"))
                });
            let run = match enforcement {
                Enforcement::Hygiene => {
                    // The recorded v1 hygiene-only environment:
                    // allowlisted env, fresh HOME/TMPDIR, git config
                    // scrubbed of credential helpers — required, not
                    // sufficient; the namespace slice is the
                    // contained path below.
                    let _ = std::fs::create_dir_all(env_root.join("home"));
                    let _ = std::fs::create_dir_all(env_root.join("tmp"));
                    let env = WorkerEnv {
                        vars: vec![
                            (
                                "PATH".to_string(),
                                std::env::var("PATH").unwrap_or_default(),
                            ),
                            (
                                "HOME".to_string(),
                                env_root.join("home").to_string_lossy().into_owned(),
                            ),
                            (
                                "TMPDIR".to_string(),
                                env_root.join("tmp").to_string_lossy().into_owned(),
                            ),
                            ("GIT_CONFIG_NOSYSTEM".to_string(), "1".to_string()),
                            ("GIT_CONFIG_GLOBAL".to_string(), "/dev/null".to_string()),
                        ],
                    };
                    run_verification_command(exec_argv, &worktree, &log_path, &env, timeout)
                }
                Enforcement::Contained(ctx) => {
                    // #672: mount points materialize host-side in
                    // the disposable worktree (empty dirs the
                    // per-command binds shadow); each declared
                    // writable path gets a fresh scratch directory
                    // under this command's own out area — argv slot
                    // i can never read slot j's outputs. Dependency
                    // mounts bind their provisioned subtree
                    // read-only at the declared destination. A torn
                    // earlier attempt's scratch is removed before
                    // the binds are assembled, the same freshness
                    // rule the worktree itself gets above.
                    let scratch_out = scratch.join(format!("verify-scratch-{tag}"));
                    let mount_setup = (|| -> Result<Vec<containment::TreeBind>, String> {
                        // The scratch tag is fixed per requirement,
                        // not per attempt — a torn earlier attempt
                        // leaves outputs behind that this command
                        // must not read. A wipe that fails is a
                        // refusal, not a retry with stale content:
                        // the same freshness rule the remote runner
                        // applies.
                        match std::fs::symlink_metadata(&scratch_out) {
                            Ok(meta) if meta.file_type().is_symlink() => {
                                std::fs::remove_file(&scratch_out).map_err(|e| {
                                    format!("verification scratch {}: {e}", scratch_out.display())
                                })?;
                            }
                            Ok(_) => {
                                std::fs::remove_dir_all(&scratch_out).map_err(|e| {
                                    format!("verification scratch {}: {e}", scratch_out.display())
                                })?;
                            }
                            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                            Err(e) => {
                                return Err(format!(
                                    "verification scratch {}: {e}",
                                    scratch_out.display()
                                ));
                            }
                        }
                        let mut bind_rels = writable_rels.to_vec();
                        bind_rels.extend(dep_mounts.iter().map(|m| PathBuf::from(&m.tree_path)));
                        verify_mounts::materialize_mountpoints(&worktree, &bind_rels)?;
                        let mut binds = Vec::with_capacity(bind_rels.len());
                        for rel in writable_rels {
                            let host = scratch_out.join("tree").join(rel);
                            std::fs::create_dir_all(&host)
                                .map_err(|e| format!("writable scratch {}: {e}", host.display()))?;
                            // A writable area must never cover a
                            // dependency mount's source — the
                            // scratch root is supervisor-owned, but
                            // an insane installation could point a
                            // provision root inside it.
                            let host = host.canonicalize().unwrap_or(host);
                            for mount in dep_mounts {
                                if mount
                                    .source
                                    .canonicalize()
                                    .unwrap_or_else(|_| mount.source.clone())
                                    .starts_with(&host)
                                {
                                    return Err(format!(
                                        "dependency mount source {} lies inside a writable \
                                         scratch area — the verified code could mutate the cache",
                                        mount.source.display()
                                    ));
                                }
                            }
                            binds.push(containment::TreeBind {
                                host,
                                dest: worktree.join(rel),
                                writable: true,
                            });
                        }
                        for mount in dep_mounts {
                            binds.push(containment::TreeBind {
                                host: mount.source.clone(),
                                dest: worktree.join(&mount.tree_path),
                                writable: false,
                            });
                        }
                        Ok(binds)
                    })();
                    match mount_setup {
                        Err(reason) => VerificationRun::Refused(format!(
                            "verification.mount_setup_failed: {reason}"
                        )),
                        Ok(tree_binds) => run_verification_contained(
                            ctx,
                            layout,
                            exec_argv,
                            &worktree,
                            &gitdir,
                            &log_path,
                            &env_root,
                            &scratch_out,
                            tag,
                            tree_binds,
                            timeout,
                        ),
                    }
                }
            };
            // Only a run that actually produced this attempt's log may
            // supply captured bytes or failure identities: a refusal or
            // a spawn failure before the log is created must not read a
            // prior attempt's file back.
            let log_produced = matches!(
                &run,
                VerificationRun::Finished(_) | VerificationRun::TimedOut
            );
            // Read back only the bounded tail — never the whole file:
            // a large writer must not size the supervisor's memory.
            // The cap is the dispatch profile's: 64 KiB recorded v1,
            // 8 MiB approved v2.
            let captured = if log_produced {
                read_log_tail(&log_path, output_cap)
            } else {
                String::new()
            };
            // A spawn refusal, a typed pre-launch refusal, or a
            // relay-reported infrastructure failure is operational —
            // the machinery could not run the command; the marker,
            // not the resolved environment, is the honest digest
            // (#602 Stage C, M06/M16). A forged relay sentinel can
            // only downgrade a genuine Fail to Inconclusive — never
            // fabricate a Pass.
            let operational = matches!(
                &run,
                VerificationRun::SpawnFailed(_) | VerificationRun::Refused(_)
            ) || (matches!(
                &run,
                VerificationRun::Finished(s) if s.code().is_some_and(|c| c != 0)
            ) && (crate::egress::relay_status(&captured).is_some()
                || crate::containment::bwrap_setup_failure(&captured)));
            let (outcome, output) = settle_outcome(run, &captured, timeout, contract);
            // An operational failure is never a verdict: the
            // machinery could not run the command, so the outcome
            // is `Inconclusive` under the marker — the same shape
            // the remote collector records for `unavailable`
            // (#602 Stage D final, L1). A `Fail` here would mint a
            // certified negative for a command that never ran.
            let outcome = if operational {
                VerificationOutcome::Inconclusive
            } else {
                outcome
            };
            // #913: the local coordinator-side runner is a second
            // verification consumer of the same recorded-output
            // contract. A failing test can sit before the retained
            // tail (v1 64 KiB / v2 8 MiB), so prepend the bounded
            // failure identities scanned from the log within the same
            // output cap.
            let identities = if outcome == VerificationOutcome::Pass || !log_produced {
                Vec::new()
            } else {
                // Merge the bounded prefix scan with identities already
                // present in the captured tail so a diagnostic past the
                // scan cap is never trimmed away by the output budget.
                let scanned = read_log_failure_identities(&log_path, output_cap);
                let captured_identities = failure_identities(&captured);
                merge_failure_identities(&scanned, &captured_identities)
            };
            // `settle_outcome` may prepend a synthetic diagnostic
            // (timeout, out-of-contract exit) ahead of the captured
            // output. That line is evidence metadata, not captured
            // bytes: keep it ahead of the excerpt so trimming the
            // captured tail never drops why the run was
            // inconclusive. Apply the output budget unconditionally —
            // including pass outcomes, where lossy UTF-8 decoding can
            // expand an `output_cap`-sized byte capture up to three
            // times its size, and when no failure identity is
            // recognised.
            let (prefix, body) = if captured.is_empty() {
                ("", output.as_str())
            } else {
                match output.strip_suffix(captured.as_str()) {
                    Some(prefix) if prefix.is_empty() || prefix.ends_with('\n') => {
                        (prefix, captured.as_str())
                    }
                    _ => ("", output.as_str()),
                }
            };
            let remaining = output_cap.saturating_sub(prefix.len() as u64);
            let excerpt = retained_excerpt(
                body,
                &identities,
                remaining,
                usize::try_from(remaining).unwrap_or(usize::MAX),
                |s| s.len() as u64,
            );
            let output = format!("{prefix}{excerpt}");
            (outcome, output, operational)
        }
    };
    let _ = git(
        &layout.repository,
        &[
            "worktree",
            "remove",
            "--force",
            worktree.to_str().unwrap_or_default(),
        ],
    );
    (result, output, operational)
}

/// Establish verification custody over an adopted head (#664): the
/// durable artifact ref every verification path resolves must name
/// the recorded produced commit inside the handoff repository. The
/// head — and the fork point the #693 baseline measures — is fetched
/// by object id from the operator-configured source mirror, the same
/// upload-pack allowance the workspace's `SourceObject` gate relies
/// on. A ref already naming the head is a no-op; custody the mirror
/// cannot provide is a transport error to the caller, never a partial
/// ref or a silently missing object.
pub fn ensure_adopted_custody(
    layout: &HandoffLayout,
    source: &Path,
    artifact_id: &str,
    produced: &str,
    base: &str,
) -> Result<(), HandoffError> {
    let reference = artifact_ref(artifact_id);
    if git(&layout.repository, &["rev-parse", "--verify", &reference])
        .is_ok_and(|resolved| resolved == produced)
        && (base.is_empty()
            || git(&layout.repository, &["cat-file", "-t", base]).is_ok_and(|t| t == "commit"))
    {
        return Ok(());
    }
    // One fetch writes the artifact ref and lands the fork point's
    // object closure alongside — the baseline's base tree is custody
    // too.
    let src = source.to_string_lossy().into_owned();
    let mut args = vec![
        "fetch".to_string(),
        "--no-tags".to_string(),
        "--no-write-fetch-head".to_string(),
        "--".to_string(),
        src,
        format!("+{produced}:{reference}"),
    ];
    if !base.is_empty() {
        args.push(format!("+{base}"));
    }
    let argv: Vec<&str> = args.iter().map(String::as_str).collect();
    git(&layout.repository, &argv)?;
    let resolved = git(&layout.repository, &["rev-parse", "--verify", &reference])?;
    if resolved != produced {
        return Err(HandoffError::Transport(format!(
            "ref {reference} resolves {resolved}, not {produced}"
        )));
    }
    if !base.is_empty() && git(&layout.repository, &["cat-file", "-t", base]).is_err() {
        return Err(HandoffError::Transport(format!(
            "adopted fork point {base} not imported with {produced}"
        )));
    }
    Ok(())
}

/// Record one typed operational-failure row (#602 Stage C, M05/M06):
/// the machinery could not run the command — custody, spawn, or
/// containment — so the row carries the operational bound marker and
/// the gate reads repair-owed unavailability, never honest unproven.
pub(crate) fn record_operational(
    store: &impl Store,
    artifact_id: &str,
    requirement: &str,
    argv: &[String],
    produced: &str,
    reason: String,
) -> Result<VerificationResult, HandoffError> {
    let result = VerificationResult {
        id: String::new(),
        artifact_id: artifact_id.to_string(),
        requirement: requirement.to_string(),
        argv: argv.to_vec(),
        produced: produced.to_string(),
        environment_digest: workloop_core::domain::operational_bound_marker(),
        result: VerificationOutcome::Inconclusive,
        output: reason,
        recorded_seq: 0,
    };
    let (_, result) = workloop_core::work::record_verification_result(store, result)?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handoff_git_carries_fetch_by_unadvertised_sha_capability() {
        // Same contract as remote_export::GIT_CONFIG: the adopted-custody
        // fetch wants head and fork point by object id, and the declared
        // allowance is the only local guard — a permissive local
        // transport satisfies the want either way.
        assert!(
            GIT_CONFIG.contains(&"uploadpack.allowAnySHA1InWant=true"),
            "handoff git config lost uploadpack.allowAnySHA1InWant"
        );
    }
}
