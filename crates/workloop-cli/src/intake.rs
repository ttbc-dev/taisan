//! The CLI's intake surface: parameter resolution shared by the
//! one-shot `intake` command and the `run` driver's scheduler, plus
//! the nonblocking driver that ticks the 60-second settings check and
//! launches due invocations on their own thread.
//!
//! The profile is re-read on every settings-check tick — never cached
//! across ticks — so a configuration reload takes effect at the next
//! tick boundary and an invalid reload suppresses intake while the
//! last valid state keeps governing. A missing profile is "intake not
//! configured", not an error: installations without the TOML profile
//! simply never schedule intake.

use std::path::{Path, PathBuf};
use std::time::Duration;

use workloop_config::profile::{
    IntakeSelectorBinding, IntakeSettings, Profile, load_profile, resolve_paths_from_env,
};
use workloop_core::domain::Actor;
use workloop_core::identity::RepositoryRef;
use workloop_core::store::{Effect, IntakeSettingsRecord, IntakeTrigger, Store};
use workloop_core::work::WorkloopConfig;
use workloop_intake::scheduler::{IntakeScheduler, SETTINGS_TICK_SECONDS, TickDecision};
use workloop_intake::{
    self, IntakeError, IntakeParams, IntakeReport, RecoveryOutcome, SelectorBinding,
};
use workloop_store::sqlite::{RunLeaseOwner, SqliteStore};

/// The resolved intake configuration for one settings-check tick:
/// the validated settings snapshot plus, when a complete selector
/// binding exists, everything an invocation needs. `selector` is
/// `None` only for a disabled intake — validation already guarantees
/// `enabled = true` implies a binding.
#[derive(Debug, Clone)]
pub struct IntakeConfig {
    pub settings: IntakeSettings,
    pub selector: Option<SelectorConfig>,
    /// The profile-derived request scope — every repository the
    /// installation can read source issues from.
    pub repositories: Vec<RepositoryRef>,
}

/// A complete `[intake.selector]` binding resolved for invocation.
#[derive(Debug, Clone)]
pub struct SelectorConfig {
    pub binding: SelectorBinding,
    pub task_constraints: Vec<String>,
    pub verification_argv: Vec<String>,
    /// #855 additional verification commands after the primary one.
    pub additional_verification_argv: Vec<Vec<String>>,
    /// The request's `verification_writable_paths` (#672).
    pub verification_writable_paths: Vec<String>,
    pub required_permissions: Vec<String>,
}

/// What the profile resolution produced for one tick.
pub enum ProfileState {
    /// No profile file exists at the resolved path — intake is simply
    /// not configured on this installation.
    Absent,
    Loaded(Box<Profile>),
    /// The profile exists but failed to load or validate; the message
    /// is the bounded loader diagnostic (values already redacted).
    Failed(String),
}

/// Resolve the TOML profile path through the fixed precedence and
/// classify what is there. Never mutates anything.
pub fn profile_state(config_flag: Option<&Path>, state_flag: Option<&Path>) -> ProfileState {
    let paths = match resolve_paths_from_env(config_flag, state_flag) {
        Ok(p) => p,
        Err(e) => return ProfileState::Failed(e),
    };
    if !paths.config_path.exists() {
        return ProfileState::Absent;
    }
    match load_profile(&paths.config_path) {
        Ok(profile) => ProfileState::Loaded(Box::new(profile)),
        Err(e) => ProfileState::Failed(e),
    }
}

/// The intake configuration for this tick, or `None` when the profile
/// is absent or `[intake]`/`source_repositories` fails validation —
/// every one of those suppresses intake rather than guessing. The
/// `Err` carries the bounded loader diagnostic for status reporting.
pub fn resolve_intake(
    config_flag: Option<&Path>,
    state_flag: Option<&Path>,
) -> Result<Option<IntakeConfig>, String> {
    let profile = match profile_state(config_flag, state_flag) {
        ProfileState::Absent => return Ok(None),
        ProfileState::Failed(e) => return Err(e),
        ProfileState::Loaded(p) => *p,
    };
    let settings = profile.intake_settings()?;
    let selector = settings
        .selector
        .as_ref()
        .map(selector_config)
        .transpose()?;
    let repositories = profile.source_repositories()?;
    Ok(Some(IntakeConfig {
        settings,
        selector,
        repositories,
    }))
}

fn selector_config(binding: &IntakeSelectorBinding) -> Result<SelectorConfig, String> {
    Ok(SelectorConfig {
        binding: SelectorBinding {
            adapter: binding.adapter.clone(),
            selector_version: binding.selector_version,
            policy_revision: binding.policy_revision,
            argv: binding.argv.clone(),
        },
        task_constraints: binding.task_constraints.clone(),
        verification_argv: binding.verification_argv.clone(),
        additional_verification_argv: binding.additional_verification_argv.clone(),
        verification_writable_paths: binding.verification_writable_paths.clone(),
        required_permissions: binding.required_permissions.clone(),
    })
}

/// Everything one spawned invocation owns — moved into the thread so
/// the driver never shares borrows across the pass loop.
struct OwnedInvocation {
    db_path: PathBuf,
    capacity: u32,
    owner: RunLeaseOwner,
    trigger: IntakeTrigger,
    binding: SelectorBinding,
    task_constraints: Vec<String>,
    verification_argv: Vec<String>,
    additional_verification_argv: Vec<Vec<String>>,
    verification_writable_paths: Vec<String>,
    required_permissions: Vec<String>,
    actor: Actor,
    work_config: WorkloopConfig,
    repositories: Vec<RepositoryRef>,
    settings_revision: String,
    cwd: PathBuf,
    timeout: Duration,
}

/// The bounded outcome a finished invocation thread reports back —
/// plain owned data, safe to cross the join boundary.
#[derive(Debug)]
pub struct InvocationOutcome {
    pub run_id: Option<String>,
    pub state: Option<String>,
    pub detail_code: Option<String>,
    pub launched: bool,
    pub accepted: usize,
    pub replayed: usize,
    pub rejected: usize,
    pub capacity_deferred: usize,
    pub unknown: usize,
    pub interrupted: usize,
    pub error: Option<String>,
}

impl InvocationOutcome {
    /// The one-line stderr diagnostic a finished invocation reports.
    fn summary(&self) -> String {
        match (&self.run_id, &self.state, &self.detail_code, &self.error) {
            (Some(run_id), Some(state), detail, None) => format!(
                "run {run_id}: {state}{} (accepted {}, replayed {}, rejected {}, \
                 capacity_deferred {}, unknown {}, interrupted {}; launched {})",
                detail
                    .as_ref()
                    .map(|d| format!(", detail {d}"))
                    .unwrap_or_default(),
                self.accepted,
                self.replayed,
                self.rejected,
                self.capacity_deferred,
                self.unknown,
                self.interrupted,
                self.launched,
            ),
            (_, _, _, Some(error)) => format!("failed before a run record: {error}"),
            _ => "finished".to_string(),
        }
    }

    fn from_report(report: IntakeReport) -> Self {
        let mut out = Self {
            run_id: Some(report.run_id),
            state: Some(format!("{:?}", report.state).to_lowercase()),
            detail_code: report.detail_code,
            launched: report.launched,
            accepted: 0,
            replayed: 0,
            rejected: 0,
            capacity_deferred: 0,
            unknown: 0,
            interrupted: 0,
            error: None,
        };
        for c in &report.candidates {
            match c.status {
                workloop_core::store::IntakeCandidateStatus::Accepted => out.accepted += 1,
                workloop_core::store::IntakeCandidateStatus::Replayed => out.replayed += 1,
                workloop_core::store::IntakeCandidateStatus::Rejected => out.rejected += 1,
                workloop_core::store::IntakeCandidateStatus::CapacityDeferred => {
                    out.capacity_deferred += 1
                }
                workloop_core::store::IntakeCandidateStatus::Unknown => out.unknown += 1,
                workloop_core::store::IntakeCandidateStatus::Interrupted => out.interrupted += 1,
                _ => {}
            }
        }
        out
    }

    fn from_error(error: &IntakeError) -> Self {
        Self {
            run_id: None,
            state: None,
            detail_code: None,
            launched: false,
            accepted: 0,
            replayed: 0,
            rejected: 0,
            capacity_deferred: 0,
            unknown: 0,
            interrupted: 0,
            error: Some(format!("{error:?}")),
        }
    }
}

/// Persist the tick's resolved settings into the durable
/// installation record (#216): the revision-guarded upsert keeps the
/// single active `pending_queue_limit` every submit transaction
/// reads, so a profile reload reaches manual and selector admission
/// at the same tick boundary. An unchanged revision is a no-op; a
/// `ConstraintConflict` means a concurrent writer landed first — the
/// next tick re-reads and converges, so the error is reported here,
/// never retried in place.
fn persist_settings(store: &SqliteStore, settings: &IntakeSettings) -> Result<(), String> {
    let revision = settings.revision();
    let current = store
        .transact_deferred(|tx| tx.intake_settings())
        .map_err(|e| format!("settings read: {e}"))?;
    if current
        .as_ref()
        .is_some_and(|s| s.settings_revision == revision)
    {
        return Ok(());
    }
    let expected_revision = current.map(|s| s.settings_revision);
    let pending_queue_limit = settings.pending_queue_limit;
    store
        .transact(|tx| {
            let recorded_seq = tx.alloc_seq()?;
            tx.apply(&Effect::SetIntakeSettings {
                settings: IntakeSettingsRecord {
                    settings_revision: revision,
                    pending_queue_limit,
                    recorded_seq,
                },
                expected_revision,
            })
        })
        .map_err(|e| format!("settings write: {e}"))
}

/// The `run` driver's intake half: a process-local scheduler ticked on
/// the 60-second settings check, spawning at most one invocation
/// thread at a time. The thread opens its own store connection — the
/// driver's connection is never shared across threads, and a faulted
/// invocation cannot poison the pass loop's store.
pub struct IntakeDriver {
    scheduler: IntakeScheduler,
    config_flag: Option<PathBuf>,
    state_flag: Option<PathBuf>,
    actor: Actor,
    work_config: WorkloopConfig,
    db_path: PathBuf,
    capacity: u32,
    /// The installation record's dispatch budget bound on the
    /// profile binding's verification commands (#855):
    /// `worker_dispatch.budget.max_verification_commands`, or `None`
    /// when the record declares no `worker_dispatch` — no v2 request
    /// bound exists to fit. Held by the driver because the TOML
    /// profile cannot see the installation record; every tick checks
    /// the live binding against this bound before spawning an
    /// invocation that could only admit undispatchable Work.
    max_verification_commands: Option<u64>,
    /// The adapter's working directory: the installation state root —
    /// a stable, installation-owned directory, never the ambient cwd.
    selector_cwd: PathBuf,
    next_check_unix_seconds: i64,
    invocation: Option<std::thread::JoinHandle<InvocationOutcome>>,
    /// The lease-owner identity recorded before the current invocation
    /// thread was spawned — the exact nonce its durable run carries.
    invocation_owner: Option<RunLeaseOwner>,
    /// Ended invocations whose run/lease reconciliation has not yet
    /// succeeded (a store fault can defeat it). Retried every tick
    /// until the close and stale-lease release commit; tracked as a
    /// list so a still-stale lease cannot be overwritten by a later
    /// invocation's identity.
    orphaned_invocations: Vec<RunLeaseOwner>,
    /// The wall-clock bound the in-flight invocation must finish
    /// inside — spawn time plus the adapter timeout plus the stall
    /// margin. Past it the invocation is a stall, not a valid run
    /// (#326): it moves to `stalled_invocations` and stops counting
    /// as `active` instead of silently suppressing every due.
    invocation_bound_unix_seconds: Option<i64>,
    /// Invocations that crossed their bound while still running.
    /// The thread is never killed and its run/lease are never
    /// touched while it lives — that would break the single-flight
    /// lease under a live owner. Each entry keeps the handle and the
    /// exact owner identity so that once the thread provably
    /// finishes its leftovers go through the ordinary orphan
    /// reconcile; one that never finishes leaves rows a recovery
    /// pass or `taisan intake-release` closes only once the owner
    /// process is gone — release refuses a provably-alive owner.
    stalled_invocations: Vec<(std::thread::JoinHandle<InvocationOutcome>, RunLeaseOwner)>,
    /// The durable run id whose stall was already announced on
    /// stderr — the same wedge is reported once, not every tick.
    stalled_run_reported: Option<String>,
    /// The last profile diagnostic already reported on stderr — the
    /// same failure is announced once, not every tick.
    last_diagnostic: Option<String>,
}

impl IntakeDriver {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config_flag: Option<PathBuf>,
        state_flag: Option<PathBuf>,
        actor: Actor,
        work_config: WorkloopConfig,
        db_path: PathBuf,
        capacity: u32,
        selector_cwd: PathBuf,
        max_verification_commands: Option<u64>,
    ) -> Self {
        Self {
            scheduler: IntakeScheduler::new(),
            config_flag,
            state_flag,
            actor,
            work_config,
            db_path,
            capacity,
            max_verification_commands,
            selector_cwd,
            // First check fires on the first boundary — an enabled
            // profile is immediately due at startup by contract.
            next_check_unix_seconds: 0,
            invocation: None,
            invocation_owner: None,
            orphaned_invocations: Vec::new(),
            invocation_bound_unix_seconds: None,
            stalled_invocations: Vec::new(),
            stalled_run_reported: None,
            last_diagnostic: None,
        }
    }

    /// Reap a finished invocation thread, reporting its bounded
    /// outcome on stderr, then reconcile anything it left behind. A
    /// panicking thread unwinds past the live-owner close guard, and a
    /// store fault can defeat the best-effort close *and* the lease
    /// drop; in both cases the durable run stays `open`/`admitting`
    /// under this live process and would suppress every later tick
    /// until restart. The identity carried from before the spawn names
    /// the exact run/lease to close, so only this invocation's leftovers
    /// are touched. Returns whether an invocation is still live.
    fn invocation_alive(&mut self, store: &SqliteStore, now_unix_seconds: i64) -> bool {
        let finished = self.invocation.as_ref().is_some_and(|h| h.is_finished());
        if finished && let Some(handle) = self.invocation.take() {
            let owner = self.invocation_owner.take();
            match handle.join() {
                Ok(outcome) => {
                    eprintln!("taisan: intake invocation finished: {}", outcome.summary())
                }
                Err(_) => eprintln!("taisan: intake invocation thread panicked"),
            }
            self.invocation_bound_unix_seconds = None;
            if let Some(owner) = owner {
                self.orphaned_invocations.push(owner);
            }
        }
        if self.invocation.is_some()
            && self
                .invocation_bound_unix_seconds
                .is_some_and(|bound| now_unix_seconds > bound)
        {
            // The invocation consumed its due slot but never emitted
            // its run's terminal marker inside the declared bound —
            // that is a stall, not a valid in-flight run (#326). The
            // thread itself is never killed and its run/lease are
            // never reconciled while it lives: closing them under a
            // live owner would break the single-flight lease and let
            // a second intake run beside it. The invocation moves to
            // the stalled list — it stops counting as `active` so
            // dues are evaluated instead of silently skipped, and
            // its leftovers are reconciled only once it provably
            // finishes — a never-finishing thread's rows wait for
            // owner proof (process exit) before the sweep or
            // `taisan intake-release` may close them.
            let handle = self.invocation.take().expect("checked is_some");
            self.invocation_bound_unix_seconds = None;
            eprintln!(
                "taisan: intake invocation stalled: exceeded its bound \
                 without completing — it no longer suppresses the \
                 schedule; its run and lease are reconciled once the \
                 thread provably ends, or after the owner process is \
                 gone via `taisan intake-release`"
            );
            if let Some(owner) = self.invocation_owner.take() {
                self.stalled_invocations.push((handle, owner));
            } else {
                drop(handle);
            }
        }
        // Reap stalled invocations that provably finished since the
        // last tick — only then do their run/lease leftovers become
        // orphans the exact-owner reconcile may close.
        let mut still_running = Vec::new();
        for (handle, owner) in std::mem::take(&mut self.stalled_invocations) {
            if handle.is_finished() {
                match handle.join() {
                    Ok(outcome) => eprintln!(
                        "taisan: stalled intake invocation finished: {}",
                        outcome.summary()
                    ),
                    Err(_) => eprintln!("taisan: stalled intake invocation thread panicked"),
                }
                self.orphaned_invocations.push(owner);
            } else {
                still_running.push((handle, owner));
            }
        }
        self.stalled_invocations = still_running;
        self.reconcile_orphans(store, now_unix_seconds);
        self.invocation.is_some()
    }

    /// Close runs whose invocation already ended and release the
    /// leases their failed drops may have left. Retained across ticks
    /// when the store is still faulting, so a transient fault cannot
    /// make an orphan permanent.
    fn reconcile_orphans(&mut self, store: &SqliteStore, now_unix_seconds: i64) {
        if self.orphaned_invocations.is_empty() {
            return;
        }
        let pending = std::mem::take(&mut self.orphaned_invocations);
        for owner in pending {
            // Close the run first: releasing the lease while a
            // non-terminal run still exists would let a concurrent
            // invocation acquire it only to be refused by the
            // active-run guard.
            match workloop_intake::recover_ended_invocation(
                store,
                &self.actor,
                &owner,
                now_unix_seconds,
            ) {
                Ok(report) if matches!(report.outcome, RecoveryOutcome::Incomplete) => {
                    eprintln!("taisan: intake orphan recovery incomplete; retrying next tick");
                    self.orphaned_invocations.push(owner);
                }
                Ok(_) => match store.release_intake_lease(&owner) {
                    Ok(()) => {}
                    Err(e) => {
                        eprintln!("taisan: intake orphan lease release: {e}");
                        self.orphaned_invocations.push(owner);
                    }
                },
                Err(e) => {
                    eprintln!("taisan: intake orphan recovery: {e}");
                    self.orphaned_invocations.push(owner);
                }
            }
        }
    }

    /// Whether a durable `open`/`admitting` run still validly counts
    /// as in-flight — the other half of "intake active". A run that
    /// outlived its declared bound is a stall record (#326): it does
    /// not suppress the due decision — each due is evaluated and the
    /// refusal the coordinator returns is the recorded evidence the
    /// stall exists, rather than the schedule being silently skipped.
    /// A run recorded by an invocation this driver already classified
    /// stalled is a stall record too, even while its declared bound
    /// has not yet lapsed — that bound is sampled inside the thread,
    /// after spawn, so it always sits later than the driver's
    /// invocation bound and would otherwise re-suppress the very tick
    /// that classified the stall. Read through the driver's own
    /// connection; a store fault suppresses the tick (fail closed).
    fn durable_active(
        store: &SqliteStore,
        now_unix_seconds: i64,
        stalled_owners: &[RunLeaseOwner],
    ) -> bool {
        store
            .transact_deferred(|tx| tx.active_intake_run())
            .map(|r| {
                r.is_some_and(|run| {
                    !stalled_owners.iter().any(|owner| {
                        run.owner_pid == owner.pid
                            && run.owner_started_at == owner.started_at
                            && run.owner_nonce == owner.nonce
                    }) && !workloop_intake::run_is_stalled(&run, now_unix_seconds)
                })
            })
            .unwrap_or(true)
    }

    /// Evaluate the settings-check tick when due. Cheap no-op between
    /// ticks; call it at pass boundaries and inside the idle sleep so
    /// the 60-second cadence holds regardless of the pass interval.
    pub fn maybe_tick(&mut self, store: &SqliteStore, now_unix_seconds: i64) {
        if now_unix_seconds < self.next_check_unix_seconds {
            return;
        }
        self.next_check_unix_seconds = now_unix_seconds + SETTINGS_TICK_SECONDS;
        self.invocation_alive(store, now_unix_seconds);

        // A run orphaned mid-session — its recorded owner proven dead
        // after this process started — would suppress every later Due
        // forever: the active-run check below never distinguishes a
        // live owner from a corpse. The sweep is idempotent and
        // owner-proof-gated, so live or uninspectable owners are left
        // untouched; a fault is reported and retried next tick. A run
        // that outlived its declared bound under a still-unproven
        // owner is classified a stall (#326): reported once and left
        // in place for owner proof or `taisan intake-release`.
        match workloop_intake::recover_intake(store, &self.actor, now_unix_seconds) {
            Ok(report) => self.report_stall(&report),
            Err(e) => eprintln!("taisan: intake recovery: {e}"),
        }

        let resolved = match resolve_intake(self.config_flag.as_deref(), self.state_flag.as_deref())
        {
            Ok(config) => {
                // #855: a profile binding whose declared verification
                // commands exceed the installation's dispatch budget
                // could only admit Work that fails every dispatch
                // (`request.invalid` at the Worker request bound), so
                // the tick treats it exactly like a malformed profile:
                // a bounded diagnostic, no spawn, scheduler state
                // untouched — retried next tick against the reloaded
                // profile. The budget bound itself is read once at
                // `run` startup, so a record-side budget change needs
                // the restart the dispatch profile already requires.
                if let Some(e) = self.budget_refusal(config.as_ref()) {
                    self.report_diagnostic(Some(e));
                    None
                } else {
                    self.report_diagnostic(None);
                    // Persist before the due decision so an invocation
                    // launched this tick admits under the fresh limit.
                    // A write fault is reported and retried next tick —
                    // it never suppresses the schedule itself.
                    if let Some(cfg) = &config
                        && let Err(e) = persist_settings(store, &cfg.settings)
                    {
                        eprintln!("taisan: intake settings persist: {e}");
                    }
                    config
                }
            }
            Err(e) => {
                // A profile that fails to load or validate suppresses
                // intake this tick; the scheduler's state is untouched
                // and the next tick retries.
                self.report_diagnostic(Some(e));
                None
            }
        };
        let settings = resolved.as_ref().map(|c| &c.settings);
        // A stalled invocation or a stall-classified durable run is
        // not a valid in-flight run: it does not suppress the due
        // decision — the spawned invocation's bounded refusal is the
        // recorded evidence the stall still exists (#326). The run a
        // stalled invocation recorded counts as stalled by owner
        // attribution: its declared bound lags the invocation bound,
        // so without the exclusion it would re-suppress the very tick
        // that classified the stall.
        let stalled_owners: Vec<RunLeaseOwner> = self
            .stalled_invocations
            .iter()
            .map(|(_, owner)| owner.clone())
            .collect();
        let active = self.invocation.is_some()
            || !self.orphaned_invocations.is_empty()
            || Self::durable_active(store, now_unix_seconds, &stalled_owners);
        let decision = self.scheduler.tick(now_unix_seconds, settings, active);
        if let (TickDecision::Due { trigger }, Some(config)) = (decision, resolved)
            && let Some(selector) = config.selector.clone()
        {
            self.spawn(trigger, config, selector, now_unix_seconds);
        }
    }

    /// Announce a stall-classified active run once per run id — the
    /// wedge keeps reporting through each refused due, so the
    /// recovery-line diagnostic is a one-shot.
    fn report_stall(&mut self, report: &workloop_intake::RecoveryReport) {
        let workloop_intake::RecoveryOutcome::Stalled { evidence } = &report.outcome else {
            return;
        };
        if self.stalled_run_reported == report.active_run {
            return;
        }
        self.stalled_run_reported = report.active_run.clone();
        eprintln!(
            "taisan: intake run {} is stalled: outlived its declared \
             bound (owner evidence: {evidence:?}) — release it with \
             `taisan intake-release --run {}` once its owner is known \
             gone",
            report.active_run.as_deref().unwrap_or("?"),
            report.active_run.as_deref().unwrap_or("?"),
        );
    }

    fn report_diagnostic(&mut self, diagnostic: Option<String>) {
        if diagnostic == self.last_diagnostic {
            return;
        }
        self.last_diagnostic = diagnostic.clone();
        if let Some(d) = diagnostic {
            eprintln!("taisan: intake settings: {d}");
        }
    }

    fn spawn(
        &mut self,
        trigger: IntakeTrigger,
        config: IntakeConfig,
        selector: SelectorConfig,
        now_unix_seconds: i64,
    ) {
        // Record the owner before spawning so a thread that panics or
        // cannot write its own close still leaves the driver able to
        // name the exact run and lease to reconcile.
        let owner = match workloop_intake::new_lease_owner() {
            Ok(owner) => owner,
            Err(e) => {
                eprintln!("taisan: intake invocation not started: {e:?}");
                return;
            }
        };
        self.invocation_owner = Some(owner.clone());
        // The invocation's own declared bound: spawn plus the adapter
        // timeout plus the stall margin. Past it the thread is a
        // stall, not a valid run (#326).
        self.invocation_bound_unix_seconds = Some(
            now_unix_seconds
                .saturating_add(i64::try_from(config.settings.timeout_seconds).unwrap_or(i64::MAX))
                .saturating_add(workloop_intake::STALL_MARGIN_SECONDS),
        );
        let owned = OwnedInvocation {
            db_path: self.db_path.clone(),
            capacity: self.capacity,
            owner,
            trigger,
            binding: selector.binding,
            task_constraints: selector.task_constraints,
            verification_argv: selector.verification_argv,
            additional_verification_argv: selector.additional_verification_argv,
            verification_writable_paths: selector.verification_writable_paths,
            required_permissions: selector.required_permissions,
            actor: self.actor.clone(),
            work_config: self.workloop_config_clone(),
            repositories: config.repositories,
            settings_revision: config.settings.revision(),
            cwd: self.selector_cwd.clone(),
            timeout: Duration::from_secs(config.settings.timeout_seconds),
        };
        self.invocation = Some(std::thread::spawn(move || run_owned(owned)));
    }

    fn workloop_config_clone(&self) -> WorkloopConfig {
        self.work_config.clone()
    }

    /// #855: the bounded refusal for a profile binding whose declared
    /// verification commands exceed the installation record's dispatch
    /// budget — `None` when the record declares no `worker_dispatch`
    /// (no v2 bound to fit) or the binding fits. The TOML profile
    /// cannot see the installation record, so the driver holds the
    /// bound (read once at `run` startup) and applies the shared
    /// config-side check to each tick's reloaded profile before any
    /// invocation spawns.
    fn budget_refusal(&self, config: Option<&IntakeConfig>) -> Option<String> {
        let budget = self.max_verification_commands?;
        let selector = config?.selector.as_ref()?;
        workloop_config::profile::check_verification_command_budget(
            "intake.selector",
            &selector.verification_argv,
            &selector.additional_verification_argv,
            budget,
        )
        .err()
    }

    /// Join the invocation thread before the driver exits — `run
    /// --once`, `--work`, shutdown, tick-limit, and abort exits all
    /// leave through here — but never past its declared bound.
    /// `join` itself has no timeout; what bounds the wait is the
    /// invocation's own work — the selector exchange is capped by the
    /// configured adapter timeout (≤ 300 s by profile validation) and
    /// admission is a bounded loop of store writes. A thread that
    /// outlives its declared bound has broken that premise — it may
    /// never finish — so the wait itself stops at the bound and the
    /// thread detaches exactly like a tick-classified stall instead
    /// of being joined. Process exit ends a detached thread; its
    /// durable run and lease leftovers reconcile on the next start's
    /// owner proof exactly like a dead owner's, while its adapter
    /// child is bounded by the exchange's own deadline only for as
    /// long as the thread runs. Every thread that provably finished —
    /// the just-joined invocation or a stalled one — has its
    /// leftovers closed through the ordinary exact-owner orphan
    /// reconcile before exit, the same contract `invocation_alive`
    /// upholds on a tick.
    pub fn finish(&mut self, store: &SqliteStore, now_unix_seconds: i64) {
        // Wait out only the remaining declared bound: a healthy
        // thread's join still returns the moment it ends — the
        // immediate-exit paths (`run --once`, abort) call finish
        // right after a spawn, inside the bound — while a runaway
        // thread that never finishes, the exact wedge the stall
        // classification exists for (#326), consumes the bound and
        // detaches below instead of gating the exit path on an
        // unbounded join. The thread is a stall only once `now`
        // passes the bound second — the strict `>` `invocation_alive`
        // and `run_is_stalled` apply — so the budget covers the bound
        // second itself: detaching at `now == bound` would cut a
        // still-legitimate invocation one second early.
        let mut remaining_ms = self
            .invocation_bound_unix_seconds
            .map(|bound| {
                bound
                    .saturating_add(1)
                    .saturating_sub(now_unix_seconds)
                    .saturating_mul(1_000)
            })
            .unwrap_or(0);
        while remaining_ms > 0 && self.invocation.as_ref().is_some_and(|h| !h.is_finished()) {
            let slice = remaining_ms.min(50);
            std::thread::sleep(std::time::Duration::from_millis(slice as u64));
            remaining_ms -= slice;
        }
        let finished = self.invocation.as_ref().is_some_and(|h| h.is_finished());
        if !finished && self.invocation_bound_unix_seconds.is_some() {
            // The bound either already read expired at entry or the
            // wait above just consumed it — a still-running
            // invocation is past its declared bound either way, a
            // stall even if no tick classified it. Joining it here
            // would hang every bounded exit path (#326). It moves to
            // the stalled list; the drain below detaches it.
            self.invocation_bound_unix_seconds = None;
            if let Some(handle) = self.invocation.take() {
                eprintln!(
                    "taisan: intake invocation stalled: exceeded its bound \
                     without completing — detaching it instead of joining \
                     so shutdown stays bounded; its run and lease are \
                     reconciled once the thread provably ends, or after \
                     the owner process is gone via `taisan intake-release`"
                );
                if let Some(owner) = self.invocation_owner.take() {
                    self.stalled_invocations.push((handle, owner));
                } else {
                    drop(handle);
                }
            }
        }
        if let Some(handle) = self.invocation.take() {
            self.invocation_bound_unix_seconds = None;
            match handle.join() {
                Ok(outcome) => {
                    eprintln!("taisan: intake invocation finished: {}", outcome.summary())
                }
                Err(_) => eprintln!("taisan: intake invocation thread panicked"),
            }
            if let Some(owner) = self.invocation_owner.take() {
                self.orphaned_invocations.push(owner);
            }
        }
        // Stalled threads already outlived their declared bound — one
        // may never finish, and joining it here would hang every
        // bounded exit path. Finished handles are still joined so the
        // outcome reports and their owners go through the ordinary
        // orphan reconcile below; a still-running one detaches —
        // process exit ends it, and its durable run/lease leftovers
        // reconcile on the next start's owner proof exactly like a
        // dead owner.
        for (handle, owner) in self.stalled_invocations.drain(..) {
            if !handle.is_finished() {
                continue;
            }
            match handle.join() {
                Ok(outcome) => eprintln!(
                    "taisan: stalled intake invocation finished: {}",
                    outcome.summary()
                ),
                Err(_) => eprintln!("taisan: stalled intake invocation thread panicked"),
            }
            self.orphaned_invocations.push(owner);
        }
        self.reconcile_orphans(store, now_unix_seconds);
    }
}

fn run_owned(owned: OwnedInvocation) -> InvocationOutcome {
    let store = match SqliteStore::open(&owned.db_path, owned.capacity) {
        Ok(s) => s,
        Err(e) => {
            let mut outcome = InvocationOutcome::from_error(&IntakeError::Lease {
                reason: format!("intake store open: {e}"),
            });
            outcome.error = Some(format!("store open: {e}"));
            return outcome;
        }
    };
    let binding = &owned.binding;
    let params = IntakeParams {
        trigger: owned.trigger,
        binding,
        actor: &owned.actor,
        work_config: &owned.work_config,
        repositories: &owned.repositories,
        task_constraints: &owned.task_constraints,
        verification_argv: &owned.verification_argv,
        additional_verification_argv: &owned.additional_verification_argv,
        verification_writable_paths: &owned.verification_writable_paths,
        required_permissions: &owned.required_permissions,
        settings_revision: Some(&owned.settings_revision),
        cwd: &owned.cwd,
        timeout: owned.timeout,
    };
    let epoch = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let now_secs = epoch.as_secs() as i64;
    let now_ms = epoch.as_millis() as i64;
    match workloop_intake::run_intake_with_owner(&store, &params, now_secs, now_ms, owned.owner) {
        Ok(report) => InvocationOutcome::from_report(report),
        Err(e) => InvocationOutcome::from_error(&e),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;
    use std::process::Command;
    use std::time::Duration;

    use workloop_core::domain::{ActorKind, AllowedEffects, ExecutionBudget, WorkPolicy};
    use workloop_core::identity::{
        ActorRole, AdapterId, CredentialRef, HostActorId, HostActorRef, HostCapability,
        HostInstanceId, RepositoryId, RoleBinding,
    };
    use workloop_core::ports::ProcessControlPort;
    use workloop_core::store::{Effect, IntakeRun, IntakeRunState};
    use workloop_core::work::HostTemplate;
    use workloop_exec::supervisor::PosixProcessControl;
    use workloop_store::sqlite::SqliteStore;

    use super::*;

    fn actor() -> Actor {
        Actor {
            kind: ActorKind::Human,
            external_id: "op".into(),
        }
    }

    fn workloop_config() -> WorkloopConfig {
        WorkloopConfig {
            placement: Ok(workloop_core::placement::PlacementPolicy::default()),
            reviewer: workloop_core::stage::Reviewer::Both,
            review_arm_revisit_seconds: 3600,
            review_arm_debounce_seconds: 300,
            host: HostTemplate {
                adapter: AdapterId::trusted("fixture"),
                repository: RepositoryRef::new(
                    HostInstanceId::trusted("test-host"),
                    RepositoryId::trusted("local-repo"),
                ),
                contract_version: 1,
                actors: vec![RoleBinding {
                    role: ActorRole::Publication,
                    actor: HostActorRef {
                        host: HostInstanceId::trusted("test-host"),
                        actor: HostActorId::trusted("pub-agent"),
                    },
                    credential_ref: CredentialRef::trusted("default"),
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
            lanes: Default::default(),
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

    /// A run left `open` by an owner that died *after* this process
    /// started would suppress every later Due forever — the driver
    /// must reconcile it on a settings tick, not only at startup.
    #[test]
    fn maybe_tick_recovers_a_run_orphaned_after_process_start() {
        let store = SqliteStore::in_memory(4).unwrap();
        // A spawned-then-reaped child: provably absent from the
        // process table, so owner inspection reports it stopped.
        let mut child = Command::new("sleep").arg("30").spawn().unwrap();
        let pid = child.id() as i32;
        let identity = PosixProcessControl::identity_of(pid).unwrap();
        child.kill().unwrap();
        child.wait().unwrap();

        let run = IntakeRun {
            run_id: "intake-orphan".into(),
            trigger: IntakeTrigger::ScheduledInterval,
            selector_id: AdapterId::trusted("test-sel"),
            selector_version: 1,
            policy_revision: 7,
            settings_revision: None,
            state: IntakeRunState::Open,
            detail_code: None,
            request_payload: b"{}".to_vec(),
            request_digest: "d".repeat(64),
            owner_pid: identity.pid,
            owner_started_at: identity.started_at,
            owner_nonce: "n".into(),
            created_unix_seconds: 1,
            finished_unix_seconds: None,
            recorded_seq: 1,
        };
        store
            .transact(|tx| tx.apply(&Effect::InsertIntakeRun { run }))
            .unwrap();

        // The profile path cannot exist, so resolution fails closed
        // and no selector invocation can spawn — only the recovery
        // sweep is under test.
        let missing = PathBuf::from("/nonexistent/taisan-intake-test/config.toml");
        let mut driver = IntakeDriver::new(
            Some(missing),
            None,
            actor(),
            workloop_config(),
            PathBuf::from("/nonexistent/workloop.db"),
            4,
            PathBuf::from("/tmp"),
            None,
        );
        driver.maybe_tick(&store, 1_700_000_000);

        let state = store
            .transact_deferred(|tx| Ok(tx.intake_run("intake-orphan")?.map(|r| r.state)))
            .unwrap()
            .unwrap();
        assert_eq!(state, IntakeRunState::Interrupted);
    }

    /// The wedge this driver must reconcile: an invocation thread ends
    /// (here by panic, standing in for a panic or a store fault that
    /// also defeated the best-effort close and lease release) while
    /// its `open` run and lease remain under this still-live process.
    /// The very next settings tick must close that run and release the
    /// lease, so the due schedule fires again without a restart.
    #[test]
    fn maybe_tick_reconciles_an_ended_invocation_and_resumes_scheduled_intake() {
        let dir = root("orphan-resume");
        let selector = selector_empty_success_script(&dir);
        let profile = dir.join("config.toml");
        std::fs::write(&profile, enabled_profile_toml(&selector, 4)).unwrap();
        let store = SqliteStore::open(&dir.join("workloop.db"), 4).unwrap();
        let mut driver = driver_for(&profile, &dir);

        // The identity a real spawn records before starting its thread.
        let owner = workloop_intake::new_lease_owner().unwrap();
        let run = IntakeRun {
            run_id: "intake-orphan-ended".into(),
            trigger: IntakeTrigger::ScheduledInterval,
            selector_id: AdapterId::trusted("test-sel"),
            selector_version: 1,
            policy_revision: 7,
            settings_revision: None,
            state: IntakeRunState::Open,
            detail_code: None,
            request_payload: b"{}".to_vec(),
            request_digest: "d".repeat(64),
            owner_pid: owner.pid,
            owner_started_at: owner.started_at.clone(),
            owner_nonce: owner.nonce.clone(),
            created_unix_seconds: TICK_NOW - 1,
            finished_unix_seconds: None,
            recorded_seq: 1,
        };
        store
            .transact(|tx| tx.apply(&Effect::InsertIntakeRun { run }))
            .unwrap();
        // Its drop-release failed too: the lease still names the ended
        // invocation, which a later acquisition would read as `Held`
        // because this pid is alive.
        store
            .acquire_intake_lease(&owner, |id| PosixProcessControl.inspect(id), TICK_NOW)
            .unwrap();

        // A finished invocation thread whose panic unwound past the
        // coordinator's close guard.
        driver.invocation_owner = Some(owner.clone());
        driver.invocation = Some(std::thread::spawn(|| -> InvocationOutcome {
            panic!("simulated intake invocation panic")
        }));
        while !driver.invocation.as_ref().unwrap().is_finished() {
            std::thread::sleep(Duration::from_millis(5));
        }

        // One settings tick reaps the thread, reconciles its run and
        // lease, then finds intake due and spawns a fresh invocation.
        driver.maybe_tick(&store, TICK_NOW);
        driver.finish(&store, TICK_NOW);

        let orphan = store
            .transact_deferred(|tx| tx.intake_run("intake-orphan-ended"))
            .unwrap()
            .unwrap();
        assert_eq!(orphan.state, IntakeRunState::Interrupted);
        assert_eq!(
            orphan.detail_code.as_deref(),
            Some("invocation_orphaned"),
            "reconciliation records a bounded reason"
        );
        assert!(
            store
                .transact_deferred(|tx| tx.active_intake_run())
                .unwrap()
                .is_none(),
            "no non-terminal run may remain to suppress the schedule"
        );
        let runs = store.transact_deferred(|tx| tx.intake_runs()).unwrap();
        assert_eq!(runs.len(), 2, "the scheduled invocation ran: {runs:?}");
        let resumed = runs
            .iter()
            .find(|r| r.run_id != "intake-orphan-ended")
            .expect("a fresh run exists");
        assert_eq!(
            resumed.state,
            IntakeRunState::Completed,
            "scheduled intake resumed without a restart"
        );
        assert_ne!(
            resumed.owner_nonce, owner.nonce,
            "the resumed run belongs to a fresh invocation"
        );
    }

    /// A selector that returns a conforming empty success response —
    /// just enough for a scheduled invocation to complete.
    fn selector_empty_success_script(dir: &Path) -> String {
        let template = String::from_utf8(workloop_selector::protocol::success_response(
            "__RID__",
            &[],
        ))
        .unwrap();
        let template_path = dir.join("response.template");
        std::fs::write(&template_path, template).unwrap();
        let script_path = dir.join("sel.sh");
        let script = format!(
            "#!/bin/sh\nreq=$(cat)\nrid=$(printf '%s' \"$req\" | sed -n \
             's/.*\"request_id\":\"\\([^\"]*\\)\".*/\\1/p')\n\
             sed \"s/__RID__/$rid/g\" '{}'\n",
            template_path.display()
        );
        std::fs::write(&script_path, script).unwrap();
        std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o755)).unwrap();
        script_path.to_string_lossy().into_owned()
    }

    fn enabled_profile_toml(selector: &str, limit: u32) -> String {
        format!(
            r#"schema_version = 1

[hosts.h1]
adapter = "github"
endpoint = "https://api.github.com"
contract_version = 1

[[hosts.h1.repositories]]
id = "acme/tool"
use = "publication"

[roles.publication]
host = "h1"
actor = "taisan-publisher"
credential_ref = "env:TAISAN_TOKEN"

[intake]
enabled = true
interval_minutes = 30
timeout_seconds = 10
pending_queue_limit = {limit}

[intake.selector]
adapter = "test-sel"
selector_version = 1
policy_revision = 7
argv = ["/bin/sh", "{selector}"]
"#
        )
    }

    /// A minimal valid profile whose `[intake]` section is disabled —
    /// ticks resolve and persist settings but never spawn an
    /// invocation thread.
    fn profile_toml(limit: u32) -> String {
        format!(
            r#"schema_version = 1

[hosts.h1]
adapter = "github"
endpoint = "https://api.github.com"
contract_version = 1

[[hosts.h1.repositories]]
id = "acme/tool"
use = "publication"

[roles.publication]
host = "h1"
actor = "taisan-publisher"
credential_ref = "env:TAISAN_TOKEN"

[intake]
enabled = false
interval_minutes = 30
timeout_seconds = 60
pending_queue_limit = {limit}
"#
        )
    }

    fn root(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "workloop-intake-driver-{tag}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn write_profile(dir: &Path, limit: u32) -> PathBuf {
        let path = dir.join("config.toml");
        std::fs::write(&path, profile_toml(limit)).unwrap();
        path
    }

    fn driver_for(profile: &Path, dir: &Path) -> IntakeDriver {
        IntakeDriver::new(
            Some(profile.to_path_buf()),
            None,
            actor(),
            workloop_config(),
            dir.join("workloop.db"),
            4,
            dir.to_path_buf(),
            None,
        )
    }

    fn driver_with_budget(profile: &Path, dir: &Path, budget: Option<u64>) -> IntakeDriver {
        IntakeDriver::new(
            Some(profile.to_path_buf()),
            None,
            actor(),
            workloop_config(),
            dir.join("workloop.db"),
            4,
            dir.to_path_buf(),
            budget,
        )
    }

    /// An enabled profile whose `[intake.selector]` declares the
    /// documented maximum of 8 additional verification commands after
    /// the primary `verification_argv` command (#855) — 9 spec
    /// commands total.
    fn verification_profile_toml(selector: &str, limit: u32) -> String {
        let commands = ["[\"npm\", \"test\"]"; 8].join(",\n  ");
        format!(
            "{}\nverification_argv = [\"npm\", \"run\", \"lint\"]\n\
             additional_verification_argv = [\n  {commands}\n]\n",
            enabled_profile_toml(selector, limit)
        )
    }

    fn settings_record(store: &SqliteStore) -> Option<IntakeSettingsRecord> {
        store.transact_deferred(|tx| tx.intake_settings()).unwrap()
    }

    const TICK_NOW: i64 = 1_700_000_000;

    /// The first valid tick persists the resolved revision and queue
    /// limit into the durable settings record every submit reads.
    #[test]
    fn settings_tick_persists_revision_and_limit() {
        let dir = root("persist");
        let profile = write_profile(&dir, 3);
        let store = SqliteStore::in_memory(4).unwrap();
        let mut driver = driver_for(&profile, &dir);

        driver.maybe_tick(&store, TICK_NOW);

        let record = settings_record(&store).expect("settings record persisted");
        let expected = load_profile(&profile)
            .unwrap()
            .intake_settings()
            .unwrap()
            .revision();
        assert_eq!(record.settings_revision, expected);
        assert_eq!(record.pending_queue_limit, 3);
        assert!(
            record.recorded_seq > 0,
            "recorded_seq allocated: {record:?}"
        );
    }

    /// Identical content keeps the revision — the record is not
    /// rewritten, so `recorded_seq` stays put.
    #[test]
    fn unchanged_tick_does_not_rewrite_the_record() {
        let dir = root("stable");
        let profile = write_profile(&dir, 3);
        let store = SqliteStore::in_memory(4).unwrap();
        let mut driver = driver_for(&profile, &dir);

        driver.maybe_tick(&store, TICK_NOW);
        let first = settings_record(&store).unwrap();
        driver.maybe_tick(&store, TICK_NOW + SETTINGS_TICK_SECONDS);
        let second = settings_record(&store).unwrap();

        assert_eq!(first, second);
    }

    /// An atomic file replacement takes effect at the next tick: the
    /// record carries the new limit and a new revision.
    #[test]
    fn edited_limit_applies_at_the_next_tick() {
        let dir = root("edited");
        let profile = write_profile(&dir, 3);
        let store = SqliteStore::in_memory(4).unwrap();
        let mut driver = driver_for(&profile, &dir);

        driver.maybe_tick(&store, TICK_NOW);
        let before = settings_record(&store).unwrap();

        write_profile(&dir, 7);
        driver.maybe_tick(&store, TICK_NOW + SETTINGS_TICK_SECONDS);

        let after = settings_record(&store).unwrap();
        assert_eq!(after.pending_queue_limit, 7);
        assert_ne!(after.settings_revision, before.settings_revision);
        assert_ne!(after.recorded_seq, before.recorded_seq);
    }

    /// An invalid reload suppresses the write: the last valid record
    /// stays active for admission and the next valid tick recovers.
    #[test]
    fn invalid_profile_keeps_the_last_valid_record() {
        let dir = root("invalid");
        let profile = write_profile(&dir, 3);
        let store = SqliteStore::in_memory(4).unwrap();
        let mut driver = driver_for(&profile, &dir);

        driver.maybe_tick(&store, TICK_NOW);
        let before = settings_record(&store).unwrap();

        std::fs::write(&profile, "this is not toml = [").unwrap();
        driver.maybe_tick(&store, TICK_NOW + SETTINGS_TICK_SECONDS);
        assert_eq!(settings_record(&store).unwrap(), before);

        write_profile(&dir, 5);
        driver.maybe_tick(&store, TICK_NOW + 2 * SETTINGS_TICK_SECONDS);
        assert_eq!(settings_record(&store).unwrap().pending_queue_limit, 5);
    }

    /// The persisted limit is what the authoritative submit
    /// transaction enforces: lowering it refuses the next manual
    /// submit, and raising it at a later tick admits again — a stale
    /// caller cannot supply or overwrite the active revision.
    #[test]
    fn manual_submit_observes_the_reloaded_queue_limit() {
        use workloop_core::command::{CommandBody, CommandDecision, CommandRequest};
        use workloop_core::work::handle_command;

        let dir = root("submit-limit");
        let profile = write_profile(&dir, 1);
        let store = SqliteStore::in_memory(8).unwrap();
        let cfg = workloop_config();
        let act = actor();
        let mut driver = driver_for(&profile, &dir);
        driver.maybe_tick(&store, TICK_NOW);

        let submit = |key: &str| {
            handle_command(
                &store,
                &cfg,
                &CommandRequest {
                    actor: act.clone(),
                    origin: workloop_core::domain::Origin("test".into()),
                    idempotency_key: key.into(),
                    body: CommandBody::Submit {
                        intent: format!("work-{key}"),
                        sources: vec![],
                        constraints: vec![],
                        verification_argv: vec![],
                        verification_writable_paths: vec![],
                    },
                },
                TICK_NOW,
            )
        };

        // Limit 1: the first submit takes the only position.
        let first = submit("first");
        assert!(
            matches!(first, Ok(CommandDecision::Accepted { .. })),
            "first submit: {first:?}"
        );
        // The queue is full — the next submit is refused capacity.
        assert!(matches!(
            submit("second"),
            Ok(CommandDecision::Rejected { .. })
        ));

        // Raising the bound at the next tick admits again without a
        // restart — the durable record, not the caller's profile,
        // decided.
        write_profile(&dir, 3);
        driver.maybe_tick(&store, TICK_NOW + SETTINGS_TICK_SECONDS);
        assert!(matches!(
            submit("third"),
            Ok(CommandDecision::Accepted { .. })
        ));
    }

    /// No profile file means intake is unconfigured — nothing is
    /// persisted and the documented default keeps applying.
    #[test]
    fn absent_profile_writes_nothing() {
        let dir = root("absent");
        let missing = dir.join("config.toml");
        let store = SqliteStore::in_memory(4).unwrap();
        let mut driver = driver_for(&missing, &dir);

        driver.maybe_tick(&store, TICK_NOW);

        assert!(settings_record(&store).is_none());
    }

    /// #855: the profile binding's verification commands must fit the
    /// installation record's dispatch budget. A binding declaring the
    /// documented maximum (1 primary + 8 additional = 9 commands)
    /// against a budget of 8 could only admit Work that fails every
    /// dispatch with `request.invalid`; the tick suppresses it exactly
    /// like a malformed profile — bounded diagnostic, no invocation
    /// spawned, no settings persisted — while a fitting budget still
    /// spawns the due invocation.
    #[test]
    fn intake_binding_over_the_dispatch_budget_is_suppressed() {
        let dir = root("budget-over");
        let selector = selector_empty_success_script(&dir);
        let profile = dir.join("config.toml");
        std::fs::write(&profile, verification_profile_toml(&selector, 4)).unwrap();
        let store = SqliteStore::open(&dir.join("workloop.db"), 4).unwrap();

        // Budget 8 < 9 declared commands: suppressed with a bounded
        // diagnostic naming the budget knob.
        let mut over = driver_with_budget(&profile, &dir, Some(8));
        over.maybe_tick(&store, TICK_NOW);
        assert!(
            over.invocation.is_none(),
            "no invocation may spawn under a binding the dispatch budget cannot fit"
        );
        assert!(
            over.last_diagnostic
                .as_deref()
                .is_some_and(|d| d.contains("worker_dispatch.budget.max_verification_commands")),
            "the suppression names the budget knob: {:?}",
            over.last_diagnostic
        );
        assert!(
            settings_record(&store).is_none(),
            "a suppressed tick persists no settings, like a malformed profile"
        );
        over.finish(&store, TICK_NOW);

        // Budget 9 fits the declaration: the ordinary due path spawns.
        let mut fits = driver_with_budget(&profile, &dir, Some(9));
        fits.maybe_tick(&store, TICK_NOW + SETTINGS_TICK_SECONDS);
        assert!(
            fits.invocation.is_some(),
            "a fitting dispatch budget keeps the scheduled due"
        );
        fits.finish(&store, TICK_NOW + SETTINGS_TICK_SECONDS);
    }

    /// Regression (#326): a durable run past its declared bound under
    /// a still-live owner stops suppressing the schedule — the tick
    /// classifies it stalled, evaluates the due anyway, and the
    /// spawned invocation's bounded refusal is the recorded evidence
    /// the marker still exists. The stall record itself is left for
    /// the operator: a live owner is never closed by a pass.
    #[test]
    fn a_stalled_run_stops_suppressing_the_due_decision() {
        let dir = root("stalled-due");
        let selector = selector_empty_success_script(&dir);
        let profile = dir.join("config.toml");
        std::fs::write(&profile, enabled_profile_toml(&selector, 4)).unwrap();
        let store = SqliteStore::open(&dir.join("workloop.db"), 4).unwrap();
        let mut driver = driver_for(&profile, &dir);

        // A run recorded by this live process whose declared bound
        // already passed — the wedge a stalled invocation leaves when
        // its process outlives the request deadline.
        let owner = workloop_intake::new_lease_owner().unwrap();
        let run = IntakeRun {
            run_id: "intake-stalled".into(),
            trigger: IntakeTrigger::ScheduledInterval,
            selector_id: AdapterId::trusted("test-sel"),
            selector_version: 1,
            policy_revision: 7,
            settings_revision: None,
            state: IntakeRunState::Open,
            detail_code: None,
            request_payload: format!("{{\"deadline_unix_ms\":{}}}", (TICK_NOW - 4000) * 1000)
                .into_bytes(),
            request_digest: "d".repeat(64),
            owner_pid: owner.pid,
            owner_started_at: owner.started_at.clone(),
            owner_nonce: owner.nonce.clone(),
            created_unix_seconds: TICK_NOW - 4000,
            finished_unix_seconds: None,
            recorded_seq: 1,
        };
        store
            .transact(|tx| tx.apply(&Effect::InsertIntakeRun { run }))
            .unwrap();

        // One tick: recovery classifies the run stalled and leaves it
        // (live owner), the stall does not suppress the due decision,
        // and the spawned invocation runs — its `ActiveRun` refusal is
        // the bounded evidence the marker still exists.
        driver.maybe_tick(&store, TICK_NOW);
        assert!(
            driver.invocation.is_some(),
            "the stalled marker no longer suppresses the scheduled due"
        );
        driver.finish(&store, TICK_NOW);

        let stalled = store
            .transact_deferred(|tx| tx.intake_run("intake-stalled"))
            .unwrap()
            .unwrap();
        assert_eq!(
            stalled.state,
            IntakeRunState::Open,
            "a stalled run under a live owner is left for the operator"
        );
        let runs = store.transact_deferred(|tx| tx.intake_runs()).unwrap();
        assert_eq!(
            runs.len(),
            1,
            "the refused invocation mints no run of its own: {runs:?}"
        );
    }

    /// Regression (#326): the two stall bounds must agree on the same
    /// tick. A run recorded by an invocation the driver just
    /// classified stalled keeps a declared deadline still ahead — it
    /// was sampled inside the thread, after spawn, so it lags the
    /// driver's invocation bound — and `run_is_stalled` alone would
    /// keep counting it active. Owner-exact attribution makes the
    /// durable run a stall record too, so the due is evaluated on the
    /// same tick rather than silently skipped.
    #[test]
    fn a_stalled_invocations_run_does_not_resuppress_the_due() {
        let dir = root("stall-owned-due");
        let selector = selector_empty_success_script(&dir);
        let profile = dir.join("config.toml");
        std::fs::write(&profile, enabled_profile_toml(&selector, 4)).unwrap();
        let store = SqliteStore::open(&dir.join("workloop.db"), 4).unwrap();
        let mut driver = driver_for(&profile, &dir);

        // The durable run the stalled invocation recorded — declared
        // deadline still ahead, so `run_is_stalled` alone keeps
        // counting it active; its owner is the invocation the tick
        // classifies stalled.
        let owner = workloop_intake::new_lease_owner().unwrap();
        let run = IntakeRun {
            run_id: "intake-stall-owned".into(),
            trigger: IntakeTrigger::ScheduledInterval,
            selector_id: AdapterId::trusted("test-sel"),
            selector_version: 1,
            policy_revision: 7,
            settings_revision: None,
            state: IntakeRunState::Open,
            detail_code: None,
            request_payload: format!("{{\"deadline_unix_ms\":{}}}", (TICK_NOW + 4000) * 1000)
                .into_bytes(),
            request_digest: "d".repeat(64),
            owner_pid: owner.pid,
            owner_started_at: owner.started_at.clone(),
            owner_nonce: owner.nonce.clone(),
            created_unix_seconds: TICK_NOW - 10,
            finished_unix_seconds: None,
            recorded_seq: 1,
        };
        store
            .transact(|tx| tx.apply(&Effect::InsertIntakeRun { run }))
            .unwrap();
        store
            .acquire_intake_lease(&owner, |r| PosixProcessControl.inspect(r), TICK_NOW)
            .unwrap();

        driver.invocation_owner = Some(owner);
        driver.invocation = Some(std::thread::spawn(|| {
            std::thread::sleep(Duration::from_secs(600));
            unreachable!("the test never waits this long")
        }));
        driver.invocation_bound_unix_seconds = Some(TICK_NOW - 1);

        // One tick: the invocation crosses its bound and moves to the
        // stalled list — and its still in-bound run does not
        // re-suppress the due decision, so a fresh invocation spawns.
        driver.maybe_tick(&store, TICK_NOW);
        assert_eq!(driver.stalled_invocations.len(), 1);
        assert!(
            driver.invocation.is_some(),
            "a stalled invocation's own run does not re-suppress the due decision"
        );
        driver.finish(&store, TICK_NOW);

        // The stall record stays untouched under its live owner —
        // the spawned invocation's bounded refusal is the evidence.
        let run = store
            .transact_deferred(|tx| tx.intake_run("intake-stall-owned"))
            .unwrap()
            .unwrap();
        assert_eq!(run.state, IntakeRunState::Open);
        let runs = store.transact_deferred(|tx| tx.intake_runs()).unwrap();
        assert_eq!(
            runs.len(),
            1,
            "the refused invocation mints no run of its own: {runs:?}"
        );
    }

    /// The owner exclusion is exact: an in-bound run under a live
    /// owner still counts as active — only a run whose recorded owner
    /// matches a still-stalled invocation stops suppressing.
    #[test]
    fn durable_active_excludes_only_the_stalled_invocations_run() {
        let store = SqliteStore::in_memory(4).unwrap();
        let owner = workloop_intake::new_lease_owner().unwrap();
        let run = IntakeRun {
            run_id: "intake-inbound".into(),
            trigger: IntakeTrigger::ScheduledInterval,
            selector_id: AdapterId::trusted("test-sel"),
            selector_version: 1,
            policy_revision: 7,
            settings_revision: None,
            state: IntakeRunState::Open,
            detail_code: None,
            request_payload: format!("{{\"deadline_unix_ms\":{}}}", (TICK_NOW + 4000) * 1000)
                .into_bytes(),
            request_digest: "d".repeat(64),
            owner_pid: owner.pid,
            owner_started_at: owner.started_at.clone(),
            owner_nonce: owner.nonce.clone(),
            created_unix_seconds: TICK_NOW - 10,
            finished_unix_seconds: None,
            recorded_seq: 1,
        };
        store
            .transact(|tx| tx.apply(&Effect::InsertIntakeRun { run }))
            .unwrap();

        // In-bound and unclassified: the run counts as active.
        assert!(IntakeDriver::durable_active(&store, TICK_NOW, &[]));
        // An owner that merely shares the pid is not this run's owner —
        // only the exact nonce match is excluded.
        let other = workloop_intake::new_lease_owner().unwrap();
        assert!(IntakeDriver::durable_active(&store, TICK_NOW, &[other]));
        // Its producer classified stalled: the run is a stall record.
        assert!(!IntakeDriver::durable_active(&store, TICK_NOW, &[owner]));
    }

    /// Regression (#326): the no-begin-marker wedge — an intake
    /// lease whose owner never recorded an `open` run. With no
    /// invocation tracked, the lease alone must not silently
    /// suppress the schedule: the due is evaluated, and the spawned
    /// invocation's bounded refusal is the recorded evidence the
    /// marker still exists. The lease itself stays held — a live
    /// owner is never released by a pass.
    #[test]
    fn a_lease_without_a_begin_marker_does_not_silently_suppress() {
        let dir = root("stall-no-begin");
        let selector = selector_empty_success_script(&dir);
        let profile = dir.join("config.toml");
        std::fs::write(&profile, enabled_profile_toml(&selector, 4)).unwrap();
        let store = SqliteStore::open(&dir.join("workloop.db"), 4).unwrap();
        let mut driver = driver_for(&profile, &dir);

        // The wedge shape: a held lease with no run row — an
        // invocation that hung between acquiring the lease and
        // recording its begin marker.
        let owner = workloop_intake::new_lease_owner().unwrap();
        store
            .acquire_intake_lease(&owner, |r| PosixProcessControl.inspect(r), TICK_NOW)
            .unwrap();

        // The due is still evaluated: the spawned invocation's
        // bounded Busy refusal is the evidence the marker exists.
        driver.maybe_tick(&store, TICK_NOW);
        assert!(
            driver.invocation.is_some(),
            "a lease without a begin marker does not suppress the due decision"
        );
        driver.finish(&store, TICK_NOW);

        // Single-flight holds: no run was minted beside the held
        // lease, and the lease row itself is untouched.
        let runs = store.transact_deferred(|tx| tx.intake_runs()).unwrap();
        assert!(runs.is_empty(), "no begin marker minted: {runs:?}");
        assert!(
            store
                .acquire_intake_lease(
                    &workloop_intake::new_lease_owner().unwrap(),
                    |r| PosixProcessControl.inspect(r),
                    TICK_NOW,
                )
                .is_err(),
            "the lease stays held under the live owner"
        );
    }

    /// Regression (#326): a still-running invocation thread that
    /// crosses its declared bound is classified stalled — never
    /// killed, and its run and lease are never torn down while it
    /// lives: closing them under a live owner would break the
    /// single-flight lease and let a second intake run beside it.
    /// Once the thread provably finishes, the exact-owner orphan
    /// reconcile closes what it left behind.
    #[test]
    fn a_live_invocation_past_its_bound_is_classified_stalled() {
        let dir = root("stall-classify");
        let profile = write_profile(&dir, 3);
        let store = SqliteStore::in_memory(4).unwrap();
        let mut driver = driver_for(&profile, &dir);

        // The durable markers a real invocation leaves: an open run
        // and the intake lease under the same recorded owner.
        let owner = workloop_intake::new_lease_owner().unwrap();
        let run = IntakeRun {
            run_id: "intake-stall-live".into(),
            trigger: IntakeTrigger::ScheduledInterval,
            selector_id: AdapterId::trusted("test-sel"),
            selector_version: 1,
            policy_revision: 7,
            settings_revision: None,
            state: IntakeRunState::Open,
            detail_code: None,
            request_payload: b"{}".to_vec(),
            request_digest: "d".repeat(64),
            owner_pid: owner.pid,
            owner_started_at: owner.started_at.clone(),
            owner_nonce: owner.nonce.clone(),
            created_unix_seconds: TICK_NOW - 10,
            finished_unix_seconds: None,
            recorded_seq: 1,
        };
        store
            .transact(|tx| tx.apply(&Effect::InsertIntakeRun { run }))
            .unwrap();
        store
            .acquire_intake_lease(&owner, |r| PosixProcessControl.inspect(r), TICK_NOW)
            .unwrap();

        driver.invocation_owner = Some(owner);
        driver.invocation = Some(std::thread::spawn(|| {
            std::thread::sleep(Duration::from_millis(300));
            InvocationOutcome {
                run_id: None,
                state: None,
                detail_code: None,
                launched: false,
                accepted: 0,
                replayed: 0,
                rejected: 0,
                capacity_deferred: 0,
                unknown: 0,
                interrupted: 0,
                error: Some("simulated hang".into()),
            }
        }));
        driver.invocation_bound_unix_seconds = Some(TICK_NOW - 1);

        // The stall is classified: the thread moves to the stalled
        // list and stops counting as live — but its run and lease
        // are untouched while it runs, so the single-flight markers
        // still exclude a second intake.
        assert!(
            !driver.invocation_alive(&store, TICK_NOW),
            "a stalled invocation no longer counts as live"
        );
        assert_eq!(driver.stalled_invocations.len(), 1);
        assert!(driver.invocation_owner.is_none());
        assert!(
            driver.orphaned_invocations.is_empty(),
            "nothing is orphaned while the thread lives"
        );
        let run = store
            .transact_deferred(|tx| tx.intake_run("intake-stall-live"))
            .unwrap()
            .unwrap();
        assert_eq!(
            run.state,
            IntakeRunState::Open,
            "a live owner's run is never closed by the stall pass"
        );
        assert!(
            store
                .acquire_intake_lease(
                    &workloop_intake::new_lease_owner().unwrap(),
                    |r| PosixProcessControl.inspect(r),
                    TICK_NOW,
                )
                .is_err(),
            "the lease stays held under the stalled invocation's owner"
        );

        // Once the thread provably finishes, the next pass reaps it
        // and the exact-owner reconcile closes its run and frees
        // the lease.
        while !driver.stalled_invocations[0].0.is_finished() {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(!driver.invocation_alive(&store, TICK_NOW));
        assert!(driver.stalled_invocations.is_empty());
        let run = store
            .transact_deferred(|tx| tx.intake_run("intake-stall-live"))
            .unwrap()
            .unwrap();
        assert_eq!(run.state, IntakeRunState::Interrupted);
        assert!(
            store
                .acquire_intake_lease(
                    &workloop_intake::new_lease_owner().unwrap(),
                    |r| PosixProcessControl.inspect(r),
                    TICK_NOW,
                )
                .is_ok(),
            "the lease is released once the stalled thread provably ends"
        );
    }

    /// A stalled thread that never finishes must not hang `finish()`:
    /// joining it would block every bounded exit path on exactly the
    /// runaway the stall classification exists for (#326). Shutdown
    /// joins only provably-finished handles; a still-running one
    /// detaches and process exit ends it.
    #[test]
    fn finish_does_not_block_on_a_never_finishing_stalled_thread() {
        let dir = root("stall-finish");
        let profile = write_profile(&dir, 3);
        let mut driver = driver_for(&profile, &dir);
        driver.stalled_invocations.push((
            std::thread::spawn(|| {
                std::thread::sleep(Duration::from_secs(600));
                unreachable!("the test never waits this long")
            }),
            workloop_intake::new_lease_owner().unwrap(),
        ));

        let store = SqliteStore::in_memory(4).unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            driver.finish(&store, TICK_NOW);
            let _ = done_tx.send(());
        });
        assert!(
            done_rx.recv_timeout(Duration::from_secs(10)).is_ok(),
            "finish() blocked on a stalled invocation that never finishes"
        );
    }

    /// Stall classification normally happens on a settings tick — but
    /// an invocation that crossed its bound without any tick running
    /// `invocation_alive` sits in `self.invocation`, unclassified. A
    /// hung thread in that shape must not hang `finish()` either: the
    /// bound is consulted before joining (#326).
    #[test]
    fn finish_detaches_an_unclassified_invocation_past_its_bound() {
        let dir = root("stall-finish-bound");
        let profile = write_profile(&dir, 3);
        let mut driver = driver_for(&profile, &dir);
        driver.invocation = Some(std::thread::spawn(|| {
            std::thread::sleep(Duration::from_secs(600));
            unreachable!("the test never waits this long")
        }));
        driver.invocation_owner = Some(workloop_intake::new_lease_owner().unwrap());
        driver.invocation_bound_unix_seconds = Some(TICK_NOW - 1);

        let store = SqliteStore::in_memory(4).unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            driver.finish(&store, TICK_NOW);
            let _ = done_tx.send(());
        });
        assert!(
            done_rx.recv_timeout(Duration::from_secs(10)).is_ok(),
            "finish() blocked on a never-finishing invocation past its bound"
        );
    }

    /// The other half of the bound rule (#326): an invocation whose
    /// bound has NOT yet expired at `finish()` time — the shape the
    /// immediate-exit paths produce, calling finish right after a
    /// spawn — still must not hang on a thread that never finishes.
    /// The wait consumes only what remains of the declared bound,
    /// then the thread detaches as a stall.
    #[test]
    fn finish_detaches_a_never_finishing_invocation_inside_its_bound() {
        let dir = root("stall-finish-inside-bound");
        let profile = write_profile(&dir, 3);
        let mut driver = driver_for(&profile, &dir);
        driver.invocation = Some(std::thread::spawn(|| {
            std::thread::sleep(Duration::from_secs(600));
            unreachable!("the test never waits this long")
        }));
        driver.invocation_owner = Some(workloop_intake::new_lease_owner().unwrap());
        // Bound still two seconds out — an unconditional join would
        // hang; the bounded wait detaches after ~2 s.
        driver.invocation_bound_unix_seconds = Some(TICK_NOW + 2);

        let store = SqliteStore::in_memory(4).unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            driver.finish(&store, TICK_NOW);
            let _ = done_tx.send(());
        });
        assert!(
            done_rx.recv_timeout(Duration::from_secs(10)).is_ok(),
            "finish() blocked on a never-finishing invocation inside its bound"
        );
    }

    /// A healthy invocation inside its bound is still joined, not
    /// detached — the bounded wait returns as soon as the thread
    /// ends, and the outcome reports through the ordinary join.
    #[test]
    fn finish_joins_a_healthy_invocation_inside_its_bound() {
        let dir = root("finish-join-inside-bound");
        let profile = write_profile(&dir, 3);
        let mut driver = driver_for(&profile, &dir);
        driver.invocation = Some(std::thread::spawn(|| {
            std::thread::sleep(Duration::from_millis(50));
            InvocationOutcome {
                run_id: None,
                state: None,
                detail_code: None,
                launched: false,
                accepted: 0,
                replayed: 0,
                rejected: 0,
                capacity_deferred: 0,
                unknown: 0,
                interrupted: 0,
                error: None,
            }
        }));
        driver.invocation_owner = Some(workloop_intake::new_lease_owner().unwrap());
        driver.invocation_bound_unix_seconds = Some(TICK_NOW + 300);

        let store = SqliteStore::in_memory(4).unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let handle = std::thread::spawn(move || {
            driver.finish(&store, TICK_NOW);
            let _ = done_tx.send(());
            driver
        });
        assert!(
            done_rx.recv_timeout(Duration::from_secs(10)).is_ok(),
            "finish() did not return promptly for a thread that finished inside its bound"
        );
        let driver = handle.join().unwrap();
        assert!(
            driver.invocation.is_none() && driver.stalled_invocations.is_empty(),
            "a healthy thread is joined and reported, never detached as a stall"
        );
    }

    /// Boundary case: `now == invocation_bound_unix_seconds` is still
    /// inside the declared bound — the stall rule is strict `now >
    /// bound`, the same one `invocation_alive` and `run_is_stalled`
    /// apply — so `finish()` waits out the bound second and joins a
    /// thread that completes inside it instead of detaching it as a
    /// stall (#326).
    #[test]
    fn finish_joins_an_invocation_finishing_inside_the_bound_second() {
        let dir = root("finish-at-bound-second");
        let profile = write_profile(&dir, 3);
        let mut driver = driver_for(&profile, &dir);
        driver.invocation = Some(std::thread::spawn(|| {
            std::thread::sleep(Duration::from_millis(200));
            InvocationOutcome {
                run_id: None,
                state: None,
                detail_code: None,
                launched: false,
                accepted: 0,
                replayed: 0,
                rejected: 0,
                capacity_deferred: 0,
                unknown: 0,
                interrupted: 0,
                error: None,
            }
        }));
        driver.invocation_owner = Some(workloop_intake::new_lease_owner().unwrap());
        // `finish()` at the exact bound second: the wait budget must
        // still cover the bound second itself.
        driver.invocation_bound_unix_seconds = Some(TICK_NOW);

        let store = SqliteStore::in_memory(4).unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let handle = std::thread::spawn(move || {
            driver.finish(&store, TICK_NOW);
            let _ = done_tx.send(());
            driver
        });
        assert!(
            done_rx.recv_timeout(Duration::from_secs(10)).is_ok(),
            "finish() blocked on a thread finishing inside its bound second"
        );
        let driver = handle.join().unwrap();
        assert!(
            driver.invocation.is_none() && driver.stalled_invocations.is_empty(),
            "a thread finishing inside the bound second is joined, never detached as a stall"
        );
    }

    /// Regression: a normal join used to leave
    /// `invocation_bound_unix_seconds` set, so a repeated `finish()`
    /// entered the stall-detach branch with `self.invocation` already
    /// `None` and panicked on `expect("checked is_some")`. After
    /// `finish()` the driver holds no stale reap state — a second call
    /// is a bounded no-op.
    #[test]
    fn finish_is_safe_to_call_a_second_time() {
        let dir = root("finish-twice");
        let profile = write_profile(&dir, 3);
        let mut driver = driver_for(&profile, &dir);
        driver.invocation = Some(std::thread::spawn(|| InvocationOutcome {
            run_id: None,
            state: None,
            detail_code: None,
            launched: false,
            accepted: 0,
            replayed: 0,
            rejected: 0,
            capacity_deferred: 0,
            unknown: 0,
            interrupted: 0,
            error: None,
        }));
        driver.invocation_owner = Some(workloop_intake::new_lease_owner().unwrap());
        driver.invocation_bound_unix_seconds = Some(TICK_NOW + 300);
        let store = SqliteStore::in_memory(4).unwrap();

        driver.finish(&store, TICK_NOW);
        assert!(driver.invocation.is_none());
        assert!(driver.invocation_bound_unix_seconds.is_none());
        driver.finish(&store, TICK_NOW);
    }

    /// Regression: a stalled thread that provably finished before the
    /// exit path ran must not have its owner discarded — the
    /// exact-owner orphan reconcile closes its `open` run and releases
    /// the lease, the same contract `invocation_alive` upholds on a
    /// tick, instead of leaving both for the next process start (#326).
    #[test]
    fn finish_reconciles_a_stalled_thread_that_ended() {
        let dir = root("stall-finish-reconcile");
        let profile = write_profile(&dir, 3);
        let store = SqliteStore::in_memory(4).unwrap();
        let mut driver = driver_for(&profile, &dir);

        // The durable markers the stalled invocation left: an open run
        // and the intake lease under the same recorded owner.
        let owner = workloop_intake::new_lease_owner().unwrap();
        let run = IntakeRun {
            run_id: "intake-stall-finished".into(),
            trigger: IntakeTrigger::ScheduledInterval,
            selector_id: AdapterId::trusted("test-sel"),
            selector_version: 1,
            policy_revision: 7,
            settings_revision: None,
            state: IntakeRunState::Open,
            detail_code: None,
            request_payload: b"{}".to_vec(),
            request_digest: "d".repeat(64),
            owner_pid: owner.pid,
            owner_started_at: owner.started_at.clone(),
            owner_nonce: owner.nonce.clone(),
            created_unix_seconds: TICK_NOW - 10,
            finished_unix_seconds: None,
            recorded_seq: 1,
        };
        store
            .transact(|tx| tx.apply(&Effect::InsertIntakeRun { run }))
            .unwrap();
        store
            .acquire_intake_lease(&owner, |r| PosixProcessControl.inspect(r), TICK_NOW)
            .unwrap();

        // A stalled thread that provably ended before the exit path
        // ran — its leftovers must not outlive the process.
        driver.stalled_invocations.push((
            std::thread::spawn(|| InvocationOutcome {
                run_id: None,
                state: None,
                detail_code: None,
                launched: false,
                accepted: 0,
                replayed: 0,
                rejected: 0,
                capacity_deferred: 0,
                unknown: 0,
                interrupted: 0,
                error: Some("simulated hang ended".into()),
            }),
            owner.clone(),
        ));
        while !driver.stalled_invocations[0].0.is_finished() {
            std::thread::sleep(Duration::from_millis(5));
        }

        driver.finish(&store, TICK_NOW);

        let run = store
            .transact_deferred(|tx| tx.intake_run("intake-stall-finished"))
            .unwrap()
            .unwrap();
        assert_eq!(run.state, IntakeRunState::Interrupted);
        assert_eq!(
            run.detail_code.as_deref(),
            Some("invocation_orphaned"),
            "the shutdown reap routes through the exact-owner reconcile"
        );
        assert!(
            store
                .acquire_intake_lease(
                    &workloop_intake::new_lease_owner().unwrap(),
                    |r| PosixProcessControl.inspect(r),
                    TICK_NOW,
                )
                .is_ok(),
            "the lease is released once the stalled thread provably ends"
        );
    }
}
