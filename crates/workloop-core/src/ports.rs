//! Behavioral ports the core declares and adapters implement. Slice 0:
//! `ProcessControlPort` (POSIX supervisor in `workloop-exec`) and the
//! GitHub-integration port (fixture in `workloop-github`).

use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::domain::ProcessIdentity;

/// What `inspect` learned about one recorded process identity. Reads
/// process *state*, not presence: an unreaped zombie still lists in the
/// process table but cannot write, so it reports `Stopped`. A lookup that
/// cannot be completed reports `Unknown` — never a silent `Stopped`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProcessEvidence {
    Alive {
        identity: ProcessIdentity,
    },
    /// `exit_code` is the status proven without consuming it (e.g. a
    /// `waitid(WNOWAIT)` peek): `Some(code)` only for a proven normal
    /// exit, `None` when the status is unavailable, unproven, or the
    /// process ended by a signal. It stays readable until `reap`, so a
    /// failed durable write can be retried against the same status.
    Stopped {
        identity: ProcessIdentity,
        exit_code: Option<i32>,
    },
    Unknown {
        reason: String,
    },
}

/// One live process whose command line matches a launch signature,
/// with the evidence needed to attribute an unidentified spawn: the
/// recorded `pid + start time` identity, the working directory the
/// process runs in, and the argv the process table reports. The match
/// is system-wide, not limited to this supervisor's children — a
/// supervisor restart reparents an orphaned writer away from us, and
/// only the launch signature can still find it. `cwd` and `command`
/// are `None` when the platform cannot prove them — an unreadable
/// value is never guessed, and a `None` can only make a match *less*
/// attributable, never more.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessMatch {
    pub identity: ProcessIdentity,
    /// The process's current working directory, when readable.
    pub cwd: Option<PathBuf>,
    /// The process's argv as the process table reports it (whitespace
    /// normalized), when readable.
    pub command: Option<String>,
}

/// Why a spawn could not produce a recorded identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpawnError {
    /// Definitely no process exists — safe to record `paused`/`failed`.
    Refused { reason: String },
    /// The process may exist — must not start a second writer. `pgid`
    /// carries the spawned leader's process group when the fork itself
    /// produced a process: even when the launch's identity is lost,
    /// its process group is the handle the absence proof enumerates
    /// for descendants that escaped both the signature and the
    /// directory scans.
    Unknown { reason: String, pgid: Option<i32> },
}

/// Result of one signal attempt against a recorded identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignalOutcome {
    /// The identity re-verified and the signal was delivered.
    Sent,
    /// The pid's current start time no longer matches — a reused pid is
    /// never signaled.
    SkippedStale,
    /// The identity is already gone; counts toward stop proof.
    AlreadyGone,
    /// Delivery could not be confirmed.
    Failed { reason: String },
}

/// A stop attempt's immediate receipt. `Requested` is never stop proof;
/// only inspecting every recorded identity establishes termination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StopReceipt {
    /// Stop intent was durable and signals were issued to the group and
    /// each snapshotted identity that re-verified.
    Requested,
    /// Every recorded identity already inspected as stopped.
    AlreadyStopped,
    /// The intent could not be persisted or inspection was inconclusive.
    /// No signal was sent if persistence failed.
    Unknown { reason: String },
}

/// Result of one bounded effect-free probe (`<worker_argv...> describe`).
/// The probe is a real supervised process start: it runs in its own
/// process group like a writer, so the bound covers the whole tree —
/// a probe that forks a same-group child does not leave an orphan the
/// stop path cannot reach.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProbeOutcome {
    /// The probe exited inside the bound; `success` is the exit status
    /// and `stdout` its captured output. `exit_code` is the proven
    /// normal-exit status — `None` on a signal death or an unproven
    /// status, which is never invented. `stderr` is the bounded
    /// diagnostic capture the port retained (a fixed prefix, drained
    /// to EOF past the cap so a chatty probe can neither grow memory
    /// nor block on a full pipe); it is diagnostic detail only and
    /// never part of the declared payload. `stderr_truncated` marks a
    /// clipped or otherwise incomplete capture — an incomplete
    /// capture is never reported as a clean empty one.
    Exited {
        stdout: Vec<u8>,
        success: bool,
        exit_code: Option<i32>,
        stderr: Vec<u8>,
        stderr_truncated: bool,
    },
    /// The bound elapsed: the probe's process group and leader were
    /// signalled to stop and the leader was reaped. No partial output
    /// is trusted.
    Bounded,
}

/// The complete environment a spawned worker or probe runs under — an
/// allowlist constructed by the isolation profile, never the
/// supervisor's inherited environment. The port applies it verbatim:
/// a variable not listed here does not exist for the child, so a host
/// credential (`GH_TOKEN`, `SSH_AUTH_SOCK`, `HOME` pointing at the
/// owner's home, a git credential helper config) cannot leak in.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkerEnv {
    /// The child's whole environment as `name=value` pairs.
    pub vars: Vec<(String, String)>,
}

/// One bound role actor whose remote identity `check --probe` reads.
/// The context is pinned to the configuration the preflight already
/// validated — the probe never picks its own host or repository.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdentityRead {
    /// Bound role name (`publication` / `review` / `discussion`).
    pub role: String,
    /// The bound actor identity the observation must match.
    pub actor: String,
    /// Host instance identity (the stable endpoint), from config.
    pub host_instance: String,
    /// Repository stable id the observation is pinned to, from config.
    pub repository: String,
    /// The role binding's credential slot reference (`kind:name`), when
    /// the binding names one. A reference, never a value: the probe
    /// resolves it against its own providers so the read authenticates
    /// under the same credential the publish path will. `None` and the
    /// `default` slot both mean the transport's ambient identity (#321).
    pub credential_ref: Option<String>,
}

/// What a remote identity read observed for one bound actor: the actor
/// login or application slug plus the host instance and repository the
/// read was pinned to. Only these observed identifiers cross the port —
/// never a credential value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedIdentity {
    /// Observed actor login or application slug.
    pub login: String,
    /// Host instance the adapter reported for this read.
    pub host_instance: String,
    /// Repository stable id the adapter reported for this read.
    pub repository: String,
}

/// One capability as a preflight probe reports it. Support and grant
/// are evaluated separately per the repository-host contract, so
/// `unsupported` never masquerades as `denied` and an unreadable answer
/// stays `unknown`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CapabilitySupport {
    Supported,
    Unsupported,
    Unknown,
}

/// Whether the bound actor may perform the capability's operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CapabilityGrant {
    Allowed,
    Denied,
    Unknown,
}

/// One requested capability's reported support and grant for a bound
/// actor on the pinned repository context.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapabilityStatus {
    /// Capability name as declared in configuration.
    pub capability: String,
    pub support: CapabilitySupport,
    pub grant: CapabilityGrant,
}

/// The complete answer to one capability read: one status per requested
/// capability, in request order. A missing entry is treated by the
/// caller as `unknown`, never as an empty pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapabilityObservation {
    pub statuses: Vec<CapabilityStatus>,
}

/// The read-only adapter surface `check --probe` opts into. The trait
/// exposes identity and capability *reads* only — there is no write
/// method to call, so a probe run is read-only by construction: it can
/// never create, mutate, or delete anything remotely. Dispatch-time
/// revalidation stays mandatory; a passing probe is per-run evidence,
/// never a standing grant.
pub trait ProbePort {
    /// Read the remote identity (actor login or app slug) for one
    /// bound actor in the pinned host/repository context.
    fn read_actor_identity(&mut self, read: &IdentityRead) -> Result<ObservedIdentity, String>;

    /// Read the support/grant report for the requested capabilities of
    /// one bound actor in the pinned repository context.
    fn read_capabilities(&mut self, read: &CapabilityRead)
    -> Result<CapabilityObservation, String>;
}

/// The capability set one bound actor's probe read covers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapabilityRead {
    /// Bound role name.
    pub role: String,
    /// The bound actor identity being evaluated.
    pub actor: String,
    /// Host instance identity (the stable endpoint), from config.
    pub host_instance: String,
    /// Repository stable id the read is pinned to, from config.
    pub repository: String,
    /// The role binding's credential slot reference (`kind:name`), when
    /// the binding names one — resolved by the probe so the grant axis
    /// reads the same credential the publish path will. `None` and the
    /// `default` slot both mean the transport's ambient identity (#321).
    pub credential_ref: Option<String>,
    /// Required capability names for this role; the answer must carry
    /// one status per name.
    pub capabilities: Vec<String>,
}

/// How `execution` supervises real worker processes. Implementations must
/// satisfy the crash rules in `docs/lifecycle.md`: record `pid + start
/// time`, snapshot write-capable descendants with the stop intent, signal
/// only re-verified identities, read state not presence, and reap spawned
/// children.
pub trait ProcessControlPort {
    /// Spawn `argv` with `cwd` in its own process group under `env` — the
    /// allowlisted environment the isolation profile built; the caller's
    /// environment is never inherited. Returns the leader's
    /// host-observable identity on success.
    fn spawn(
        &self,
        argv: &[String],
        cwd: &Path,
        env: &WorkerEnv,
    ) -> Result<ProcessIdentity, SpawnError>;

    /// The leader plus every write-capable descendant, captured while the
    /// leader still exists. After the leader exits, orphans reparent and
    /// leave the process tree, so this cannot be reconstructed later.
    /// An incomplete process-table read returns an error and cannot
    /// authorize signaling from a partial descendant snapshot.
    fn snapshot_descendants(&self, leader_pid: i32) -> Result<Vec<ProcessIdentity>, String>;

    /// Every process currently belonging to `pgid`. Used to cover orphan
    /// writers still in the leader's group after it exits: they reparent
    /// out of the ppid tree `snapshot_descendants` walks but keep the
    /// recorded group. A failed enumeration is an error — never an empty
    /// proof set — so a gap cannot masquerade as "nothing left".
    fn group_members(&self, pgid: i32) -> Result<Vec<ProcessIdentity>, String>;

    /// Every live process whose command line equals `command`
    /// (whitespace-normalized on both sides, with any argv token whose
    /// file name is a runtime-boundary staging shape — `runtime-auth`,
    /// `runtime-auth.<seq>`, `runtime-auth.p<pid>.i<instance>.<seq>`, or
    /// a `.tmp` sibling — collapsed to one canonical basename: the
    /// per-grant staged name is unreconstructable when resolve rebuilds
    /// the signature, so it can never be a discriminating token), each
    /// with a re-verified `pid + start time` identity. A spawn whose
    /// outcome was never recorded leaves a writer findable only by its
    /// launch signature — and proving no match exists is the only way
    /// to prove it absent.
    /// The enumeration must be complete: a process-table read that
    /// fails or truncates returns `Err`, because a partial match list
    /// can never authorize an absence claim. An unsupported
    /// enumeration returns `Err` for the same reason.
    fn matching_processes(&self, command: &str) -> Result<Vec<ProcessMatch>, String> {
        let _ = command;
        Err("process signature enumeration unsupported".into())
    }

    /// Every live process whose working directory is inside `dir` —
    /// `dir` is compared canonically, so callers pass an already
    /// canonical path. A vanished launch's escaped descendant keeps
    /// the leader's working directory after leaving the argv
    /// signature, so this is the only handle left to prove nothing
    /// unexplained still runs in the launch directory. The
    /// enumeration must be complete to authorize absence: a live
    /// process the port cannot map to a working directory — an
    /// unreadable cwd could be inside `dir` — fails the whole read,
    /// never a truncated proof set, the same rule
    /// `matching_processes` applies. A process the port cannot even
    /// observe (e.g. one that changed uid) is the documented
    /// residual. A cwd the mechanism reports with its deleted marker
    /// (` (deleted)` on `/proc` and lsof) is judged on its
    /// pre-deletion spelling — the marker names the exact directory
    /// the process was in, so a marked spelling inside `dir` is an
    /// occupant, never a skipped row that reads back as a clear
    /// table.
    fn processes_in_directory(&self, dir: &Path) -> Result<Vec<ProcessMatch>, String> {
        let _ = dir;
        Err("directory process enumeration unsupported".into())
    }

    /// Every live process whose working directory reads inside `dir`,
    /// for a `dir` that is a mount-namespace spelling the host may not
    /// resolve — the sandbox workspace root a contained worker's cwd
    /// reports as its own. The contract is `processes_in_directory`'s
    /// except at the unresolvable-spelling edge: where the genuine
    /// scan fails the whole read because a cwd spelled inside `dir`
    /// cannot be proven outside it, this query reports that process
    /// as an occupant carrying its literal spelling — under a
    /// namespace `dir` the spelling IS the occupancy evidence, and
    /// the caller judges each returned pid (the absence proof's
    /// recorded-occupant filter). The completeness gate is unchanged:
    /// a live process with no cwd mapping at all still fails the read.
    fn processes_in_namespace_dir(&self, dir: &Path) -> Result<Vec<ProcessMatch>, String> {
        let _ = dir;
        Err("directory process enumeration unsupported".into())
    }

    /// Read the current state of one recorded identity.
    fn inspect(&self, identity: &ProcessIdentity) -> ProcessEvidence;

    /// Signal one identity only when its pid still carries the recorded
    /// start time. Returns `SkippedStale` on a pid-reuse mismatch.
    fn signal_verified(&self, identity: &ProcessIdentity, signal: i32) -> SignalOutcome;

    /// Signal the leader's whole process group. Descendants that escaped
    /// the group (e.g. `setsid`) are covered by `signal_verified` over the
    /// snapshot, not by this call.
    fn signal_group(&self, pgid: i32, signal: i32) -> SignalOutcome;

    /// Reap a child this supervisor spawned so inspection is not polluted
    /// by zombies, returning the proven exit status when the reap
    /// collected one: `Some(code)` only for a normal exit the port can
    /// prove, `None` when the pid is not our child, was already reaped,
    /// or ended by a signal — an unproven status is never invented.
    /// The reap consumes the status, so exit facts are recorded from
    /// `ProcessEvidence::Stopped::exit_code` — which `inspect` proves
    /// without consuming — and this call only runs after that record
    /// commits; a retry then peeks the same zombie again.
    fn reap(&self, pid: i32) -> Option<i32>;

    /// Run a bounded effect-free probe (`<worker_argv...> describe`) under
    /// the same containment contract as a writer: the child starts in its
    /// own process group, and when `timeout` elapses the whole group plus
    /// the leader is signalled to stop and the leader reaped — a wedged
    /// probe can never hold a dispatch pass open or leak a same-group
    /// child past the bound. The probe runs under `env`, the same
    /// allowlisted environment a writer launch gets — an untrusted
    /// adapter binary must not see more during declaration than it does
    /// during execution. `SpawnError` means no probe ran (`Refused`) or
    /// its fate is unknown (`Unknown`); a caller must treat either as
    /// "the adapter did not answer".
    fn run_probe(
        &self,
        argv: &[String],
        cwd: &Path,
        env: &WorkerEnv,
        timeout: Duration,
    ) -> Result<ProbeOutcome, SpawnError>;
}
