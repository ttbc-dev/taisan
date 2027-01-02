//! The single-flight nine-phase tick driver (`taisan run`).
//!
//! The loop owns timing, I/O and ordering only: it supplies the clock,
//! the tick deadline and observed facts, and every durable transition
//! still goes through Core (`dispatch_scan`, `consume_due_recovery_intents`,
//! `sweep_scoped`, `handle_observation`) or the store's own mechanisms.
//! One process holds the installation's run lease for the whole run, so
//! lock contention fails closed with `lock.held` and a crashed driver's
//! lease is reclaimed only after its recorded process identity is
//! provably gone — never two concurrent drivers.
//!
//! Phases run in the approved order. A gated phase that sees the tick
//! deadline already passed defers (reporting `tick.deadline`); item
//! loops check the deadline before starting new work; the timed sweep
//! and Attention derivation always run because they decide protective
//! outcomes and retire superseded Attention records rather than
//! starting work. A phase-level
//! infrastructure failure aborts the pass: remaining phases report
//! `pass_aborted` and the failure surfaces once — then the driver
//! continues on the next interval, and only
//! `MAX_CONSECUTIVE_ABORTED_PASSES` consecutive aborted passes exit
//! loud (#601). A SIGINT/SIGTERM
//! shutdown signal finishes the current phase boundary and exits —
//! the remaining phases report `shutdown` and the next run re-enters
//! through phase order; workers are never touched by the signal.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use serde::{Deserialize, Serialize};
use workloop_config::{
    Installation, LoopConfig, MaintenanceConfig, ReconcileSettings, RetentionConfig,
};
use workloop_core::coverage::{CoverageReport, ScanBounds};
use workloop_core::domain::{ExecutionId, ExecutionState, WorkId};
use workloop_core::observation::HostActionStatus;
use workloop_core::ports::ProcessControlPort;
use workloop_core::projection::{self, QueryResult};
use workloop_core::store::{Effect, Store, StoreError};
use workloop_core::work::{
    WorkloopConfig, consume_due_recovery_intents, dispatch_scan, sweep_scoped,
};
use workloop_core::worker_v2::{IssueSnapshotBody, WireIssue};
use workloop_exec::adapter;
use workloop_exec::bodies::{BodyStore, CAS_CATEGORY};
use workloop_exec::isolation;
use workloop_exec::supervisor::{PosixProcessControl, Supervisor};
use workloop_github::adapter::GitHubAdapter;
use workloop_github::api::IssueSnapshotRead;
use workloop_github::fixture::{FixtureGithub, OutboxReport, ReconcileReport, SourceRefreshReport};
use workloop_github::gh_cli::GhCliApi;
use workloop_store::retention::{CategoryLimits, SweepParams, SweepReport};
use workloop_store::sqlite::SqliteStore;

/// The approved phase order; a pass always reports all nine entries.
pub const PHASES: [&str; 9] = [
    "source_refresh",
    "review_coverage",
    "dispatch_admission",
    "in_flight_supervision",
    "host_outbox",
    "timed_sweep",
    "recovery_scheduling",
    "retention_sweep",
    "attention_derivation",
];

/// Owner-approved per-tick bounds the loop enforces around Core.
pub const OUTBOX_ITEMS_PER_TICK: usize = 8;
pub const RECOVERY_ITEMS_PER_TICK: usize = 16;

/// Consecutive `tick.deadline` deferrals a gated phase tolerates
/// before the pass escalates it to a guaranteed slot (#721): on the
/// next pass it runs regardless of the deadline, inside a fresh
/// bounded slice measured from the escalation point. The bound keeps
/// publication- and recovery-critical phases from starving when an
/// earlier phase's workload outgrows the tick.
pub const STARVATION_BOUND: u32 = 3;

/// host_outbox's own bound (#744): produced work can never land while
/// its intents wait in the outbox, so the phase must never report
/// `tick.deadline` for two consecutive passes with items outstanding —
/// it escalates after a single deferral, not the general bound.
pub const OUTBOX_STARVATION_BOUND: u32 = 1;

/// The consecutive `tick.deadline` deferrals a gated phase tolerates
/// before its guaranteed slot: the host outbox escalates after one
/// (#744), every other gated phase keeps [`STARVATION_BOUND`].
fn starvation_bound(index: usize) -> u32 {
    if PHASES[index] == "host_outbox" {
        OUTBOX_STARVATION_BOUND
    } else {
        STARVATION_BOUND
    }
}

/// Whether the phase consults the deadline gate (`TickSchedule::gate`)
/// before running. The timed sweep and the Attention derivation are
/// never gated — the sweep is protective enforcement (#733) and the
/// derivation recomputes Attention while its reconciler retires
/// superseded versions through the effect path — so their `deferrals`
/// slots are never consumed or reset by the gate, and nothing derived
/// from deferral streaks (the stall markers) may name them.
fn gated_phase(index: usize) -> bool {
    !matches!(PHASES[index], "timed_sweep" | "attention_derivation")
}

/// Owner-approved per-pass bound on Attention derivation (#721): an
/// unscoped pass derives at most this many Works, rotating over the
/// store's `works()` order so the per-Work derivation cost is bounded
/// per pass instead of scaling with history — the `works()`
/// enumeration itself stays O(store) bookkeeping — and every Work is
/// still covered within `ceil(works / ATTENTION_WORKS_PER_TICK)`
/// passes.
pub const ATTENTION_WORKS_PER_TICK: usize = 32;

/// How much of the Attention remainder a tick report names (#721):
/// the deferred list is diagnostic — the rotation itself re-anchors
/// on the first entry — so the report carries only the service-order
/// prefix the next pass scans, keeping the durable record bounded by
/// the per-tick limit instead of by the store's whole Work set.
pub const ATTENTION_REPORT_DEFERRED_BOUND: usize = ATTENTION_WORKS_PER_TICK;

/// How many bound Work scopes a tick report's `retire_pending` carry
/// names (#806): the carried list is a bounded rotation prefix like
/// `deferred`, keeping every durable report bounded by the per-tick
/// limit rather than by the store's whole Work set. Scopes outside the
/// prefix are reached again by the ordinary rotation.
pub const ATTENTION_REPORT_PENDING_BOUND: usize = ATTENTION_WORKS_PER_TICK;

/// Per-pass bound on the attention reconciler's durable retirements
/// (#806): the scan's superseded set can hold a backlog thousands
/// deep, so one pass retires at most this many versions. The scan
/// rotation advances normally (so `deferred[0]` stays the next
/// window's anchor); a bound Work's unretired remainder rides the
/// phase report's `retire_pending` scopes and is rescanned on the next
/// pass in addition to the rotation window, draining over successive
/// bounded writes. Within a pass, the batch rotates fairly across
/// bound scopes and the unbound pool so one backlog cannot starve the
/// others — the same amortization class as the derivation window
/// itself.
pub const ATTENTION_RETIRES_PER_TICK: usize = 256;

/// The recorded actor of reconciler-written `attention_acks` rows
/// (#806) — a durable retirement names the reconciler, not an
/// operator, matching the `review-arm-gate` convention for
/// machine-recorded decisions.
pub const ATTENTION_RECONCILER_ACTOR: &str = "attention-reconciler";

/// How far back a restart reads durable `tick_report` records to
/// re-derive the schedule (#721). The window must see past a tail of
/// passes that never consulted a streak — aborted, shutdown or
/// scoped reports — and past passes whose attention phase did not
/// complete, so it is deliberately far wider than
/// `STARVATION_BOUND`. A streak still open at the horizon restores
/// as at-bound: under-restoring could defer a starved phase past the
/// documented bound, while over-restoring costs one bounded
/// escalated slot — the safe direction for an anti-starvation bound.
pub const RESUME_REPORT_SCAN_BOUND: usize = 128;

/// Consecutive aborted passes the driver tolerates before failing
/// loud (#601). A phase-level infrastructure failure aborts only the
/// tick in which it occurs — a transient coordinator-side fault
/// (mirror staleness, a one-off store error) self-heals on the next
/// interval — so one abort must never kill supervision of every
/// execution. A streak this long cannot self-heal: a persistently
/// broken installation still exits instead of spinning forever.
pub const MAX_CONSECUTIVE_ABORTED_PASSES: u32 = 5;

/// The run's consecutive-abort streak (#601), carried by the loop
/// across passes. Every pass records its outcome: a pass aborted by
/// a phase-level failure extends the streak, a pass that ran at
/// least one phase without a `failed` report closes it, and a pass
/// that ran no phase at all — every entry skipped before its slot on
/// a shutdown boundary — proves nothing about the installation, so
/// it neither extends nor closes the streak. The driver exits with
/// the last abort reason only once the streak reaches
/// [`MAX_CONSECUTIVE_ABORTED_PASSES`]; a run that ends inside an
/// open streak (bounded `--once`/`--ticks`, or shutdown) reports
/// that reason rather than a clean terminal envelope, so a failed
/// pass still surfaces once via the loop's own output and exit
/// status.
#[derive(Debug, Default)]
pub struct AbortStreak {
    consecutive: u32,
    pending_reason: Option<String>,
}

impl AbortStreak {
    /// Record one pass's outcome, returning the abort reason the
    /// driver must exit with once the streak reaches
    /// [`MAX_CONSECUTIVE_ABORTED_PASSES`]. Below the bound the
    /// aborted pass degrades to its own tick — `None` keeps the loop.
    /// Only a pass that completed at least one phase closes the
    /// streak: an aborted-free report whose phases were all skipped
    /// before their slots (a shutdown landing at the boundary) ran no
    /// work, so it is no evidence the installation healed.
    pub fn record(&mut self, report: &TickReport) -> Option<String> {
        match report.abort_reason() {
            Some(reason) => {
                self.consecutive += 1;
                self.pending_reason = Some(reason.clone());
                (self.consecutive >= MAX_CONSECUTIVE_ABORTED_PASSES).then_some(reason)
            }
            None => {
                if report.phases.iter().any(|p| p.status == "completed") {
                    self.consecutive = 0;
                    self.pending_reason = None;
                }
                None
            }
        }
    }

    /// The abort reason a run ending now still owes its terminal
    /// envelope — `Some` while a streak is open, `None` once a clean
    /// pass has resolved it.
    pub fn pending_reason(&self) -> Option<&str> {
        self.pending_reason.as_deref()
    }

    /// Whether the pass boundary may evaluate intake scheduling. A
    /// pass that aborted launches no selector — a selector built on a
    /// faulted pass builds on the same failure — and a streak still
    /// open suppresses scheduling until a pass that ran at least one
    /// phase closes it: a boundary pass whose every phase skipped
    /// before its slot ran no work and is no evidence of health. The
    /// idle-gap tick gates on `pending_reason` alone — it has no
    /// fresh report to consult — so an open streak suppresses
    /// scheduling at both sites.
    pub fn may_schedule_intake(&self, report: &TickReport) -> bool {
        !report.aborted && self.pending_reason.is_none()
    }

    /// The reason a degraded-pass diagnostic may print for this pass,
    /// if any. Only the pass that itself aborted owns a degraded line:
    /// `pending_reason` stays set across a later pass that ran no work
    /// inside the open streak — every phase skipped before its slot on
    /// a shutdown boundary — and attributing the earlier abort's reason
    /// to that pass would report a failure it did not have. The notice
    /// also claims the loop continues, so a run that ends on this pass
    /// (a bounded `--once`/`--ticks` last pass or one already under
    /// shutdown) prints no `; continuing` — the pending reason it still
    /// owes is reported by the terminal error envelope instead.
    pub fn degraded_notice(&self, report: &TickReport, run_continues: bool) -> Option<&str> {
        if report.aborted && run_continues {
            self.pending_reason()
        } else {
            None
        }
    }
}

/// Per-run scheduling state the driver carries across passes (#721):
/// the consecutive `tick.deadline` deferral streak of each phase and
/// the Attention scan's rotation cursor — an index into the store's
/// `works()` order marking where the next bounded window starts.
/// `Pass` is rebuilt every tick, so this state lives on the run loop
/// and passes through `Pass` by reference. A process restart re-derives
/// it from the durable `tick_report` records (`TickSchedule::resumed`),
/// so the bound and the rotation survive a crash or redeploy instead
/// of restarting the streaks.
#[derive(Debug, Default)]
pub struct TickSchedule {
    deferrals: [u32; PHASES.len()],
    attention_cursor: usize,
    /// Bound Work scopes whose retirement backlog the next unscoped
    /// attention pass must rescan in addition to its rotation window
    /// (#806); restored from the durable report's `retire_pending`.
    attention_retire_pending: Vec<WorkId>,
    /// Rotation offset for the bound retirement groups when more groups
    /// compete than the per-pass budget can address, restored from the
    /// durable report's `retire_group_offset` (#806).
    attention_retire_group_offset: usize,
}

impl TickSchedule {
    /// Rebuild the streaks and the rotation from the newest durable
    /// `tick_report` records (#721). The reports each pass committed
    /// are the same record the in-memory streak counted: a trailing
    /// `deferred` continues the streak, a phase whose report shows
    /// the gate ran ends it, and a `skipped` phase the gate never
    /// consulted neither counts nor clears. The rotation re-anchors
    /// on the newest unscoped pass whose attention phase completed —
    /// its durable `next_cursor` carries the committed rotation
    /// position (even when a full-window rotation leaves `deferred`
    /// empty), and a legacy report without that field falls back to
    /// its `deferred` remainder, whose first entry is the next
    /// window's start. The scan looks
    /// past `skipped` tails up to [`RESUME_REPORT_SCAN_BOUND`]
    /// reports; a streak still open at the horizon restores as
    /// at-bound (escalating early is the safe direction for an
    /// anti-starvation bound), and a store with no anchor report
    /// starts cold, the same place a first-ever run starts.
    pub fn resumed(store: &SqliteStore) -> Result<Self, StoreError> {
        let mut schedule = Self::default();
        let reports = store.recent_events("tick_report", RESUME_REPORT_SCAN_BOUND)?;
        let mut streak_open = [true; PHASES.len()];
        // The cursor is a position, not a streak: only the newest
        // unscoped report whose attention phase completed says where
        // the rotation stands. Scoped, aborted and failed passes
        // leave it where the last completed unscoped pass put it.
        let mut cursor_open = true;
        for payload in &reports {
            if !streak_open.iter().any(|open| *open) && !cursor_open {
                break;
            }
            let Ok(report) = serde_json::from_str::<TickReport>(payload) else {
                // A report the run itself wrote is always valid JSON;
                // anything else is not evidence of a streak either way.
                continue;
            };
            for (index, phase) in report.phases.iter().enumerate().take(PHASES.len()) {
                if !streak_open[index] {
                    continue;
                }
                match phase.status.as_str() {
                    "deferred" => {
                        schedule.deferrals[index] += 1;
                        if schedule.deferrals[index] >= starvation_bound(index) {
                            // The bound is all the gate reads: a
                            // longer streak escalates the same way.
                            streak_open[index] = false;
                        }
                    }
                    "skipped" if skipped_before_the_gate(phase) => {}
                    _ => streak_open[index] = false,
                }
            }
            if !cursor_open || report.scope.is_some() {
                continue;
            }
            if let Some(attention) = report
                .phases
                .iter()
                .find(|p| p.phase == "attention_derivation")
                && attention.status == "completed"
            {
                cursor_open = false;
                schedule.attention_retire_pending = bounded_retire_pending(
                    attention
                        .retire_pending
                        .iter()
                        .take(ATTENTION_REPORT_PENDING_BOUND)
                        .map(|work| WorkId(work.clone()))
                        .collect(),
                );
                schedule.attention_retire_group_offset = attention.retire_group_offset.unwrap_or(0);
                if let Some(cursor) = attention.next_cursor {
                    // The durable cursor preserves a full-window
                    // rotation whose `deferred` remainder is empty.
                    schedule.attention_cursor = cursor;
                } else if let Some(first) = attention.deferred.first() {
                    // Legacy reports (written before the cursor field)
                    // re-anchor on their deferred remainder.
                    let works = store.transact(|tx| tx.works())?;
                    schedule.attention_cursor =
                        works.iter().position(|w| &w.id.0 == first).unwrap_or(0);
                }
            }
        }
        if reports.len() == RESUME_REPORT_SCAN_BOUND {
            // The window cut before the streak resolved — the true
            // count could be anything at or above what was observed.
            // Restoring it as at-bound never starves a phase past the
            // documented bound; the worst case is one escalated slot
            // a phase did not strictly need.
            for (index, open) in streak_open.iter().enumerate() {
                if *open {
                    schedule.deferrals[index] =
                        schedule.deferrals[index].max(starvation_bound(index));
                }
            }
        }
        Ok(schedule)
    }

    /// The deadline a gated phase runs under this pass, or `None` when
    /// the pass defers it. Inside the tick deadline the phase runs
    /// under `deadline` and its streak clears. Past the deadline the
    /// phase defers while its streak is under [`starvation_bound`];
    /// once the streak reaches the bound the phase is guaranteed the
    /// slot and runs under a fresh bounded slice of one tick measured
    /// from now — its per-item deadline checks then drain up to the
    /// per-tick item bound instead of reporting an untouched
    /// remainder. A returned deadline past `deadline` marks the
    /// escalation. The slices are per phase with no aggregate cap: a
    /// pass where every gated phase escalates can overrun the deadline
    /// by up to one slice per starved phase.
    fn gate(&mut self, index: usize, now: i64, deadline: i64, tick_seconds: i64) -> Option<i64> {
        if now < deadline {
            self.deferrals[index] = 0;
            Some(deadline)
        } else if self.deferrals[index] >= starvation_bound(index) {
            self.deferrals[index] = 0;
            Some(now + tick_seconds)
        } else {
            self.deferrals[index] += 1;
            None
        }
    }
}

/// Whether a `skipped` phase report left the deferral streak
/// untouched. Only the pre-gate skips — the pass aborted or shut down
/// before the phase's slot, or a scoped pass skipped it — report a
/// phase the gate never consulted. Every other `skipped` reason ran
/// the gate first, which cleared the streak that pass. Anything not
/// proven to be post-gate — an unknown or absent reason — is treated
/// as pre-gate: preserving a streak can only escalate a phase early,
/// while dropping one could starve it past the bound. A `skipped`
/// reason introduced ahead of the gate joins this set by staying
/// unlisted below.
fn skipped_before_the_gate(phase: &PhaseReport) -> bool {
    let Some(reason) = phase.reason.as_deref() else {
        return true;
    };
    !(reason == "config_error"
        || reason == "retention_disabled"
        || reason == "cadence"
        || reason.starts_with("already_running")
        || reason.starts_with("lock.unavailable")
        || reason.starts_with("store_error"))
}

/// Set by the SIGINT/SIGTERM handler, read at every phase boundary.
/// The handler itself only stores this flag — a pass in progress runs
/// to its current phase boundary and the driver exits between phases,
/// never mid-phase.
static SHUTDOWN: AtomicBool = AtomicBool::new(false);

extern "C" fn handle_shutdown_signal(_signal: libc::c_int) {
    SHUTDOWN.store(true, Ordering::SeqCst);
}

/// Whether a shutdown signal has been received.
pub fn shutdown_requested() -> bool {
    SHUTDOWN.load(Ordering::SeqCst)
}

/// Install the SIGINT/SIGTERM handler the `run` loop honors. With the
/// handler in place a signal never takes the default disposition (an
/// immediate mid-phase kill): it is recorded here and the loop exits
/// at the next phase boundary, leaving every durable effect already
/// committed by its store transaction.
pub fn install_shutdown_handler() -> Result<(), String> {
    unsafe {
        for signal in [libc::SIGINT, libc::SIGTERM] {
            if libc::signal(
                signal,
                handle_shutdown_signal as *const () as libc::sighandler_t,
            ) == libc::SIG_ERR as libc::sighandler_t
            {
                return Err(format!("cannot install a handler for signal {signal}"));
            }
        }
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PhaseReport {
    pub phase: String,
    /// `completed` | `deferred` | `skipped` | `failed`.
    pub status: String,
    pub processed: usize,
    /// Items left for a later pass (tick deadline or pass bound).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deferred: Vec<String>,
    /// The rotation cursor an unscoped `attention_derivation` pass
    /// committed for the next window (#329). Durable so a restart
    /// restores the exact position even when a full-window rotation
    /// leaves `deferred` empty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<usize>,
    /// Bound retirement group-rotation offset when more active bound
    /// groups compete than the per-pass budget can address (#806);
    /// restored into the schedule so every scope gets a turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retire_group_offset: Option<usize>,
    /// A bounded rotation prefix (at most
    /// `ATTENTION_REPORT_PENDING_BOUND`, the same per-tick report limit
    /// as `deferred`) of bound Work scopes whose superseded-version
    /// retirement did not fit this pass's bound and must be rescanned
    /// by the next unscoped attention pass (#806). The rotation cursor
    /// still advances; these scopes ride alongside the next window.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub retire_pending: Vec<String>,
    /// Items deliberately not acted on, with their recorded reason.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub held: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl PhaseReport {
    fn new(phase: &str, status: &str) -> Self {
        Self {
            phase: phase.to_string(),
            status: status.to_string(),
            processed: 0,
            deferred: Vec::new(),
            next_cursor: None,
            retire_group_offset: None,
            retire_pending: Vec::new(),
            held: Vec::new(),
            reason: None,
        }
    }

    fn completed(phase: &str) -> Self {
        Self::new(phase, "completed")
    }

    fn deferred_phase(phase: &str) -> Self {
        let mut p = Self::new(phase, "deferred");
        p.reason = Some("tick.deadline".into());
        p
    }

    fn skipped(phase: &str, reason: &str) -> Self {
        let mut p = Self::new(phase, "skipped");
        p.reason = Some(reason.into());
        p
    }

    fn failed(phase: &str, error: impl std::fmt::Display) -> Self {
        let mut p = Self::new(phase, "failed");
        p.reason = Some(error.to_string());
        p
    }
}

/// One bounded pass's report — the durable, always-JSON result the loop
/// leaves behind for every tick.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TickReport {
    pub schema_version: String,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    pub started_unix_seconds: i64,
    pub deadline_unix_seconds: i64,
    pub deadline_exceeded: bool,
    pub aborted: bool,
    /// Gated phases whose consecutive `tick.deadline` deferral streak
    /// stands at their starvation bound when the report is written —
    /// the durable stall marker (#329) the Attention derivation reads
    /// for the next pass. The bound's own escalation resolves the
    /// condition next pass, so a marker names a stall in progress, not
    /// a failure.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stalls: Vec<String>,
    pub phases: Vec<PhaseReport>,
}

impl TickReport {
    fn failed_phase(&self) -> Option<&str> {
        self.phases
            .iter()
            .find(|p| p.status == "failed")
            .map(|p| p.phase.as_str())
    }
}

/// Loop-driver settings for one process.
#[derive(Debug, Clone)]
pub struct PassSettings {
    pub loop_config: LoopConfig,
    pub retention: RetentionConfig,
    /// The coverage-reconciler surface (`docs/review-arming.md` §6):
    /// repository scope plus the per-pass and per-change bounds,
    /// resolved once when `PassSettings` is built at `run` setup and
    /// held as a `Result`. An invalid
    /// `[reconcile]` — or the malformed `[selector]` an absent
    /// `reconcile.repositories` resolves through — is a bounded
    /// `config_error` skip the `review_coverage` phase reports every
    /// pass, never a per-tick pass abort: the same isolation the
    /// `propose` boundary applies to a bad selector section, and a
    /// scoped `--work` pass never consults the value at all. An
    /// unknown key is the deliberate exception — it refuses the whole
    /// config load, so a misspelled bound can never silently default.
    pub reconcile: Result<ReconcileSettings, String>,
    /// Per-class maintenance sub-budgets (#329): the seconds of wall
    /// clock one maintenance class may consume inside a pass before it
    /// checkpoints and continues next pass. The ready-dispatch phases
    /// are never sub-budgeted — maintenance work bounded this way can
    /// never starve them. A scoped `--work` diagnostic pass does not
    /// consult these: diagnostic work is not per-tick maintenance.
    pub maintenance: MaintenanceConfig,
    /// The installation's own files — the live store, its SQLite
    /// sidecars and the config — that the retention sweep must never
    /// reclaim even though they live under the state root. Supplied by
    /// the composition root, which is the only place that knows the
    /// store and config paths.
    pub protected_paths: Vec<PathBuf>,
}

impl PassSettings {
    pub fn from_installation(
        installation: &Installation,
        protected_paths: Vec<PathBuf>,
    ) -> Result<Self, String> {
        let loop_config = installation.loop_settings();
        if loop_config.interval_seconds == 0 {
            return Err("loop.interval_seconds must be > 0".into());
        }
        if loop_config.tick_deadline_seconds == 0 {
            return Err("loop.tick_deadline_seconds must be > 0".into());
        }
        if loop_config.source_refresh_timeout_seconds == 0 {
            return Err("loop.source_refresh_timeout_seconds must be > 0".into());
        }
        let retention = installation.retention_settings();
        if retention.interval_seconds <= 0
            || retention.max_bodies == 0
            || retention.max_bytes == 0
            || retention.delete_error_limit == 0
        {
            return Err(
                "retention sweep bounds (interval_seconds, max_bodies, max_bytes, \
                 delete_error_limit) must all be > 0"
                    .into(),
            );
        }
        let reconcile = installation.reconcile_settings();
        let maintenance = installation.maintenance_settings()?;
        Ok(Self {
            loop_config,
            retention,
            reconcile,
            maintenance,
            protected_paths,
        })
    }
}

/// The deadline a maintenance class runs under this pass (#329): the
/// tighter of its declared per-tick sub-budget — measured from the
/// same clock read the gate consumed — and the slot the gate granted.
/// An escalated slot (a gate deadline past the tick deadline) is
/// exempt: re-bounding it would re-starve the phase the starvation
/// bound just guaranteed. A scoped `--work` diagnostic pass never
/// consults maintenance budgets.
fn class_deadline(
    budget_seconds: u64,
    gate_now: i64,
    phase_deadline: i64,
    deadline: i64,
    scoped: bool,
) -> i64 {
    if scoped || phase_deadline > deadline {
        phase_deadline
    } else {
        phase_deadline.min(gate_now.saturating_add(budget_seconds as i64))
    }
}

/// The cut label a phase report stamps when work deferred inside a
/// completed phase: the class window's own name when the sub-budget
/// was the tighter bound, `tick.deadline` otherwise — a sub-budget
/// cut never masquerades as a gate deferral.
fn cut_label(class_deadline: i64, phase_deadline: i64, class: &str) -> String {
    if class_deadline < phase_deadline {
        format!("maintenance.{class}")
    } else {
        "tick.deadline".to_string()
    }
}

/// The deadline for `host_outbox`'s read-only reconcile leg inside
/// the effective window ending at `class_deadline` (#329): the
/// window's first half, except that a one-second window gives the
/// reconcile leg the whole second. Flooring the half of a one-second
/// window to `gate_now` would make the leg observe its deadline
/// already expired and reconcile nothing before the drain; clamping
/// the half to the window keeps a leg from ever extending past the
/// effective deadline.
fn outbox_reconcile_deadline(gate_now: i64, class_deadline: i64) -> i64 {
    let window = class_deadline.saturating_sub(gate_now);
    gate_now.saturating_add((window / 2).max(1).min(window))
}

/// The cut suffix `host_outbox` stamps from what actually stopped
/// work: a reconcile stop at its leg-split boundary names that leg —
/// never `tick.deadline`, and never the class window's name when the
/// budget was not the binding bound (or the slot was exempt) — while
/// the write drain names the outer window it stopped at. When both
/// legs stop work the reason names both boundaries.
fn outbox_cut_label(
    class_deadline: i64,
    phase_deadline: i64,
    reconcile_cut: bool,
    drain_cut: bool,
) -> Option<String> {
    let drain = || cut_label(class_deadline, phase_deadline, PHASES[4]);
    match (reconcile_cut, drain_cut) {
        (false, false) => None,
        (true, false) => Some("host_outbox.reconcile".to_string()),
        (false, true) => Some(drain()),
        (true, true) => Some(format!("host_outbox.reconcile+{}", drain())),
    }
}

pub trait HostDriver {
    fn refresh_sources(
        &mut self,
        store: &SqliteStore,
        config: &WorkloopConfig,
        clock: &mut dyn FnMut() -> i64,
        deadline: Option<i64>,
        scope: Option<&WorkId>,
        retain: &mut dyn FnMut(IssueSnapshotRead, i64) -> Result<(), StoreError>,
    ) -> Result<SourceRefreshReport, StoreError>;

    fn reconcile_outbox_bounded(
        &mut self,
        store: &SqliteStore,
        config: &WorkloopConfig,
        clock: &mut dyn FnMut() -> i64,
        deadline: Option<i64>,
        scope: Option<&WorkId>,
        max_items: usize,
    ) -> Result<ReconcileReport, StoreError>;

    fn apply_outbox_bounded(
        &mut self,
        store: &SqliteStore,
        config: &WorkloopConfig,
        clock: &mut dyn FnMut() -> i64,
        deadline: Option<i64>,
        scope: Option<&WorkId>,
        max_items: usize,
    ) -> Result<OutboxReport, StoreError>;

    /// The §6 coverage pass (`docs/review-arming.md`): enumerate open
    /// change requests in each configured repository and let Core
    /// classify/arm/record coverage — read-only toward the host.
    /// `deadline` bounds servicing while `read_deadline` bounds the
    /// enumeration's remote call — the bounds cap servicing, never
    /// the listing.
    fn reconcile_review_coverage_bounded(
        &mut self,
        store: &SqliteStore,
        config: &WorkloopConfig,
        clock: &mut dyn FnMut() -> i64,
        deadline: Option<i64>,
        read_deadline: Option<i64>,
        reconcile: &ReconcileSettings,
    ) -> Result<CoverageReport, StoreError>;
}

impl HostDriver for FixtureGithub {
    fn refresh_sources(
        &mut self,
        store: &SqliteStore,
        config: &WorkloopConfig,
        clock: &mut dyn FnMut() -> i64,
        deadline: Option<i64>,
        scope: Option<&WorkId>,
        retain: &mut dyn FnMut(IssueSnapshotRead, i64) -> Result<(), StoreError>,
    ) -> Result<SourceRefreshReport, StoreError> {
        FixtureGithub::refresh_sources_retaining(
            self, store, config, clock, deadline, scope, retain,
        )
    }

    fn reconcile_outbox_bounded(
        &mut self,
        store: &SqliteStore,
        config: &WorkloopConfig,
        clock: &mut dyn FnMut() -> i64,
        deadline: Option<i64>,
        scope: Option<&WorkId>,
        max_items: usize,
    ) -> Result<ReconcileReport, StoreError> {
        FixtureGithub::reconcile_outbox_bounded(
            self, store, config, clock, deadline, scope, max_items,
        )
    }

    fn apply_outbox_bounded(
        &mut self,
        store: &SqliteStore,
        config: &WorkloopConfig,
        clock: &mut dyn FnMut() -> i64,
        deadline: Option<i64>,
        scope: Option<&WorkId>,
        max_items: usize,
    ) -> Result<OutboxReport, StoreError> {
        FixtureGithub::apply_outbox_bounded(self, store, config, clock, deadline, scope, max_items)
    }

    fn reconcile_review_coverage_bounded(
        &mut self,
        store: &SqliteStore,
        config: &WorkloopConfig,
        clock: &mut dyn FnMut() -> i64,
        deadline: Option<i64>,
        read_deadline: Option<i64>,
        reconcile: &ReconcileSettings,
    ) -> Result<CoverageReport, StoreError> {
        FixtureGithub::reconcile_review_coverage(
            self,
            store,
            config,
            clock,
            deadline,
            read_deadline,
            &reconcile.repositories,
            &scan_bounds(reconcile),
        )
    }
}

impl<C: workloop_github::api::GitHubApi> HostDriver for GitHubAdapter<C> {
    fn refresh_sources(
        &mut self,
        store: &SqliteStore,
        config: &WorkloopConfig,
        clock: &mut dyn FnMut() -> i64,
        deadline: Option<i64>,
        scope: Option<&WorkId>,
        retain: &mut dyn FnMut(IssueSnapshotRead, i64) -> Result<(), StoreError>,
    ) -> Result<SourceRefreshReport, StoreError> {
        GitHubAdapter::refresh_sources_retaining(
            self, store, config, clock, deadline, scope, retain,
        )
    }

    fn reconcile_outbox_bounded(
        &mut self,
        store: &SqliteStore,
        config: &WorkloopConfig,
        clock: &mut dyn FnMut() -> i64,
        deadline: Option<i64>,
        scope: Option<&WorkId>,
        max_items: usize,
    ) -> Result<ReconcileReport, StoreError> {
        GitHubAdapter::reconcile_outbox_bounded(
            self, store, config, clock, deadline, scope, max_items,
        )
    }

    fn apply_outbox_bounded(
        &mut self,
        store: &SqliteStore,
        config: &WorkloopConfig,
        clock: &mut dyn FnMut() -> i64,
        deadline: Option<i64>,
        scope: Option<&WorkId>,
        max_items: usize,
    ) -> Result<OutboxReport, StoreError> {
        GitHubAdapter::apply_outbox_bounded(self, store, config, clock, deadline, scope, max_items)
    }

    fn reconcile_review_coverage_bounded(
        &mut self,
        store: &SqliteStore,
        config: &WorkloopConfig,
        clock: &mut dyn FnMut() -> i64,
        deadline: Option<i64>,
        read_deadline: Option<i64>,
        reconcile: &ReconcileSettings,
    ) -> Result<CoverageReport, StoreError> {
        GitHubAdapter::reconcile_review_coverage(
            self,
            store,
            config,
            clock,
            deadline,
            read_deadline,
            &reconcile.repositories,
            &scan_bounds(reconcile),
        )
    }
}

/// The reconciler's §6 bounds, projected from the validated
/// installation settings. The per-change arm bound is not a scan
/// bound: `arm_review` charges the gate's own D7
/// `policy.max_review_arms_per_change`, so the scan's re-arms pay
/// exactly what webhook and lane producers are charged.
fn scan_bounds(reconcile: &ReconcileSettings) -> ScanBounds {
    ScanBounds {
        max_repositories_per_tick: reconcile.max_repositories_per_tick,
        max_pulls_per_repository: reconcile.max_pulls_per_repository,
    }
}

pub enum RunHost {
    Fixture(Box<FixtureGithub>),
    Github(Box<GitHubAdapter<GhCliApi>>),
}

impl RunHost {
    /// The configured host adapter; `object_source` is the local
    /// repository the GitHub transport pushes produced objects from —
    /// the installation-owned handoff repository. `None` leaves
    /// `write_ref` on the refs API (test composition and object-less
    /// hosts), where a head the host has never seen fails the write
    /// honestly.
    pub fn from_config_with_transport(
        config: &WorkloopConfig,
        object_source: Option<PathBuf>,
    ) -> Result<Self, String> {
        Self::from_config_with_transport_using_gh(config, object_source, None)
    }

    /// The same composition with an optional pinned `gh` executable —
    /// the test seam for the startup transport-capability probe. When
    /// composing the production GitHub driver (`adapter = "github"`),
    /// the local `gh` binary is probed for every flag its calls require
    /// (`gh api --paginate --slurp`) before the run lease is taken. A
    /// missing feature refuses startup with `driver.transport_incompatible`
    /// naming the missing capability and the observed `gh` version, so
    /// a broken transport is never mistaken for a transient read
    /// outage once intents are flowing. `adapter = "fixture"` is
    /// unaffected and never invokes `gh`.
    pub fn from_config_with_transport_using_gh(
        config: &WorkloopConfig,
        object_source: Option<PathBuf>,
        gh: Option<PathBuf>,
    ) -> Result<Self, String> {
        match config.host.adapter.as_str() {
            "fixture" => Ok(Self::Fixture(Box::new(FixtureGithub::new()))),
            "github" => {
                if config.host.repository.host.as_str() != "github.com"
                    || workloop_core::identity::canonical_host_instance(
                        config.host.repository.host.as_str(),
                    ) != "github.com"
                {
                    return Err("driver.host_unsupported".into());
                }
                let mut api = match gh {
                    Some(path) => GhCliApi::with_gh(path),
                    None => GhCliApi::new(),
                }
                .with_hostname("github.com");
                api.probe_transport()
                    .map_err(|error| format!("driver.transport_incompatible: {error}"))?;
                if let Some(source) = object_source {
                    api = api.with_git_transport(source);
                }
                Ok(Self::Github(Box::new(
                    GitHubAdapter::for_host(
                        workloop_core::identity::HostInstanceId::trusted("github.com"),
                        api,
                    )
                    .with_credentials(Box::new(workloop_github::credential::OsProviders)),
                )))
            }
            other => Err(format!("unsupported host adapter: {other}")),
        }
    }
}

impl HostDriver for RunHost {
    fn refresh_sources(
        &mut self,
        store: &SqliteStore,
        config: &WorkloopConfig,
        clock: &mut dyn FnMut() -> i64,
        deadline: Option<i64>,
        scope: Option<&WorkId>,
        retain: &mut dyn FnMut(IssueSnapshotRead, i64) -> Result<(), StoreError>,
    ) -> Result<SourceRefreshReport, StoreError> {
        match self {
            Self::Fixture(host) => HostDriver::refresh_sources(
                host.as_mut(),
                store,
                config,
                clock,
                deadline,
                scope,
                retain,
            ),
            Self::Github(host) => HostDriver::refresh_sources(
                host.as_mut(),
                store,
                config,
                clock,
                deadline,
                scope,
                retain,
            ),
        }
    }

    fn reconcile_outbox_bounded(
        &mut self,
        store: &SqliteStore,
        config: &WorkloopConfig,
        clock: &mut dyn FnMut() -> i64,
        deadline: Option<i64>,
        scope: Option<&WorkId>,
        max_items: usize,
    ) -> Result<ReconcileReport, StoreError> {
        match self {
            Self::Fixture(host) => {
                host.reconcile_outbox_bounded(store, config, clock, deadline, scope, max_items)
            }
            Self::Github(host) => {
                host.reconcile_outbox_bounded(store, config, clock, deadline, scope, max_items)
            }
        }
    }

    fn apply_outbox_bounded(
        &mut self,
        store: &SqliteStore,
        config: &WorkloopConfig,
        clock: &mut dyn FnMut() -> i64,
        deadline: Option<i64>,
        scope: Option<&WorkId>,
        max_items: usize,
    ) -> Result<OutboxReport, StoreError> {
        match self {
            Self::Fixture(host) => {
                host.apply_outbox_bounded(store, config, clock, deadline, scope, max_items)
            }
            Self::Github(host) => {
                host.apply_outbox_bounded(store, config, clock, deadline, scope, max_items)
            }
        }
    }

    fn reconcile_review_coverage_bounded(
        &mut self,
        store: &SqliteStore,
        config: &WorkloopConfig,
        clock: &mut dyn FnMut() -> i64,
        deadline: Option<i64>,
        read_deadline: Option<i64>,
        reconcile: &ReconcileSettings,
    ) -> Result<CoverageReport, StoreError> {
        match self {
            Self::Fixture(host) => host.reconcile_review_coverage_bounded(
                store,
                config,
                clock,
                deadline,
                read_deadline,
                reconcile,
            ),
            Self::Github(host) => host.reconcile_review_coverage_bounded(
                store,
                config,
                clock,
                deadline,
                read_deadline,
                reconcile,
            ),
        }
    }
}

/// Everything one pass drives. The supervisor and host adapter are
/// owned by the caller so their state persists across ticks of one run.
pub struct Pass<'a, H: HostDriver = FixtureGithub> {
    pub store: &'a SqliteStore,
    pub config: &'a WorkloopConfig,
    pub settings: &'a PassSettings,
    pub supervisor: Option<&'a Supervisor<PosixProcessControl>>,
    pub host: &'a mut H,
    /// The installation state root: the one boundary every reclaimable
    /// body (CAS, workspace, out directory, handoff object) lives under.
    pub state_root: &'a Path,
    /// Scheduling state carried across the run's passes (#721): like
    /// the host adapter it is owned by the caller so deferral streaks
    /// and the attention rotation survive between ticks.
    pub schedule: &'a mut TickSchedule,
}

/// Retain one issue snapshot a source refresh read as an immutable
/// CAS body (`docs/v0.3.md` §4): the envelope's canonical bytes land
/// under the spec-bound lookup path, so the dispatch builder resolves
/// the exact retained body without enumerating the catalogue and a
/// Worker never re-fetches remote context. The body's eligibility
/// horizon is the CAS category's documented age limit from now —
/// re-observation on later passes extends it, so a body lives exactly
/// as long as its source keeps being read plus the retention window.
/// The refresh adapter invokes this through the retention callback
/// between a completed authoritative read and the ingest of that
/// read's observation, so the class-window deadline check runs
/// between complete items: a cut never leaves an ingested observation
/// without its retained snapshot, and a retention fault fails the
/// phase before the observation is recorded.
fn retain_issue_snapshot(
    store: &SqliteStore,
    state_root: &Path,
    read: &IssueSnapshotRead,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    let bodies = BodyStore::new(state_root.to_path_buf());
    let horizon = CategoryLimits::documented_default(CAS_CATEGORY)
        .and_then(|limits| limits.max_age)
        .map(|max_age| now_unix_seconds.saturating_add(max_age));
    let issue = &read.issue;
    let snapshot = IssueSnapshotBody::new(
        WireIssue {
            host: issue.repository.host.as_str().to_string(),
            repository: issue.repository.repository.as_str().to_string(),
            issue: issue.issue.as_str().to_string(),
        },
        read.source_revision.clone(),
        read.title.clone(),
        read.body.clone(),
        read.content_digest.clone(),
    );
    let bytes = snapshot.canonical_bytes();
    bodies
        .retain_at(
            store,
            CAS_CATEGORY,
            &snapshot.retained_path(),
            &bytes,
            now_unix_seconds,
            horizon,
        )
        .map_err(|e| StoreError::Internal {
            detail: format!("retain issue snapshot {}: {e}", issue.issue.as_str()),
        })?;
    Ok(())
}

/// Keep the carried `retire_pending` scopes bounded to the same
/// per-tick rotation prefix as `deferred`, so durable tick reports
/// never grow with the whole Work set.
fn bounded_retire_pending(mut pending: Vec<WorkId>) -> Vec<WorkId> {
    pending.truncate(ATTENTION_REPORT_PENDING_BOUND);
    pending
}

/// The bounded retirement batch for one pass (#806): at most
/// `budget` superseded versions, rotated round-robin across each
/// bound Work scope and one shared unbound pool so a deep backlog on
/// one scope cannot starve another scope or the unbound dropped-arm
/// records appended after the per-Work scan. In the within-budget
/// rotation every active group gets a slot each pass with the unbound
/// pool placed first. When a tighter budget has more active groups
/// than it can address, all groups including the unbound pool rotate
/// from the durable `retire_group_offset` so every group gets a turn
/// on later passes instead of starving.
fn retirement_batch<'a>(
    superseded: &'a [projection::SupersededAttention],
    budget: usize,
    group_offset: usize,
) -> (Vec<&'a projection::SupersededAttention>, usize) {
    if superseded.len() <= budget {
        return (superseded.iter().collect(), 0);
    }
    let mut bound_groups: Vec<Vec<&'a projection::SupersededAttention>> = Vec::new();
    let mut group_index: std::collections::HashMap<WorkId, usize> =
        std::collections::HashMap::new();
    let mut unbound: Vec<&'a projection::SupersededAttention> = Vec::new();
    for entry in superseded {
        if entry.bound {
            if let Some(&index) = group_index.get(&entry.scope) {
                bound_groups[index].push(entry);
            } else {
                let index = bound_groups.len();
                group_index.insert(entry.scope.clone(), index);
                bound_groups.push(vec![entry]);
            }
        } else {
            unbound.push(entry);
        }
    }
    let total_groups = bound_groups.len() + usize::from(!unbound.is_empty());
    if total_groups <= budget {
        // All active groups fit in a round: round-robin gives every
        // group a fair share and the offset is not needed. The shared
        // unbound pool is placed first so it is never starved behind
        // bound scopes.
        let mut groups = bound_groups;
        if !unbound.is_empty() {
            groups.insert(0, unbound);
        }
        let mut out = Vec::with_capacity(budget);
        let mut index = 0usize;
        while out.len() < budget {
            let mut progressed = false;
            for group in &groups {
                if let Some(entry) = group.get(index) {
                    out.push(*entry);
                    progressed = true;
                    if out.len() == budget {
                        break;
                    }
                }
            }
            if !progressed {
                break;
            }
            index += 1;
        }
        return (out, 0);
    }
    // More active groups than the budget can address: rotate every
    // active group, including the shared unbound pool, from the durable
    // offset, serving one item per visited group on each pass so every
    // group gets a turn on subsequent passes instead of waiting for
    // earlier groups to drain.
    let mut groups = bound_groups;
    if !unbound.is_empty() {
        groups.push(unbound);
    }
    let start = if total_groups == 0 {
        0
    } else {
        group_offset % total_groups
    };
    let selected_groups = budget.min(total_groups);
    let mut out = Vec::with_capacity(budget);
    for step in 0..selected_groups {
        let index = (start + step) % total_groups;
        if let Some(entry) = groups[index].first() {
            out.push(*entry);
        }
    }
    let next_offset = if total_groups == 0 {
        0
    } else {
        (start + selected_groups) % total_groups
    };
    (out, next_offset)
}

/// The result of one attention phase transaction: the scan plus the
/// bound Work scopes whose retirement backlog is carried to the next
/// unscoped pass.
struct AttentionPassResult {
    scan: QueryResult<projection::AttentionScan>,
    retire_pending: Vec<WorkId>,
    /// Superseded versions durably retired in this transaction (zero
    /// for a read-only scoped diagnostic pass).
    retired: usize,
    /// Superseded versions the scan found outstanding before retiring.
    superseded_total: usize,
    /// Next rotation offset for overflowed bound retirement groups.
    retire_group_offset: usize,
}

/// The carried retirement state an unscoped attention pass resumes
/// from (#806): pending bound Work scopes to rescan and the bound-group
/// rotation offset for budgets tighter than the active group count.
struct AttentionRetireCarry<'a> {
    pending: &'a [WorkId],
    group_offset: usize,
}

/// One Attention derivation pass plus the reconciler's bounded
/// retirements (#806). This runs as an immediate transaction: the
/// retirement writes share the transaction with the scan's reads, and a
/// deferred transaction upgrading its read snapshot after another CLI
/// writer commits would fail with `SQLITE_BUSY_SNAPSHOT` instead of
/// waiting on the writer lock. `pending` names bound Work scopes whose
/// retirement backlog from a prior pass is rescanned alongside the
/// rotation window; a scoped `--work` diagnostic pass scans read-only
/// and retires nothing, carrying no backlog.
fn attention_scan_and_retire(
    store: &SqliteStore,
    scope: Option<&WorkId>,
    now: i64,
    cursor: usize,
    carry: AttentionRetireCarry<'_>,
    clock: &mut dyn FnMut() -> i64,
    deadline: Option<i64>,
) -> Result<AttentionPassResult, StoreError> {
    let retire_group_offset = carry.group_offset;
    let pending = &carry.pending[..carry.pending.len().min(ATTENTION_REPORT_PENDING_BOUND)];
    if scope.is_some() {
        // A scoped `--work` diagnostic pass is read-only for the
        // reconciler: it returns the derived scan, writes no
        // attention_acks, carries no pending backlog, and leaves the
        // unscoped rotation untouched. It takes a deferred read
        // transaction so it never contends for the writer lock.
        return store.transact_deferred(|tx| {
            let scan = projection::attention_bounded(
                tx,
                scope,
                now,
                ATTENTION_WORKS_PER_TICK,
                cursor,
                clock,
                deadline,
            )?;
            let superseded_total = match &scan {
                QueryResult::Found { value, .. } => value.superseded.len(),
                _ => 0,
            };
            Ok(AttentionPassResult {
                scan,
                retire_pending: Vec::new(),
                retired: 0,
                superseded_total,
                retire_group_offset,
            })
        });
    }
    store.transact(|tx| {
        let scan = projection::attention_bounded(
            tx,
            scope,
            now,
            ATTENTION_WORKS_PER_TICK,
            cursor,
            clock,
            deadline,
        )?;
        let QueryResult::Found {
            mut value,
            as_of,
            sources,
        } = scan
        else {
            return Ok(AttentionPassResult {
                scan,
                retire_pending: pending.to_vec(),
                retired: 0,
                superseded_total: 0,
                retire_group_offset,
            });
        };
        // The pending bound scopes ride on top of the unscoped rotation
        // window. A deadline cut leaves the unscanned pending scope for
        // the next pass.
        let mut superseded = value.superseded.clone();
        let mut seen: std::collections::BTreeSet<(WorkId, String)> = superseded
            .iter()
            .map(|s| (s.scope.clone(), s.attention_id.clone()))
            .collect();
        let mut carried_pending: std::collections::BTreeSet<WorkId> =
            std::collections::BTreeSet::new();
        for work in pending {
            match projection::attention_bounded(
                tx,
                Some(work),
                now,
                usize::MAX,
                cursor,
                &mut *clock,
                deadline,
            )? {
                QueryResult::Found { value: scoped, .. } => {
                    if scoped.window_cut {
                        // A class-window cut while rescanning carried
                        // pending work is a cut of this phase too: the
                        // report must name it and the unscanned scope
                        // rides to the next pass.
                        value.window_cut = true;
                        carried_pending.insert(work.clone());
                    }
                    for s in scoped.superseded {
                        if seen.insert((s.scope.clone(), s.attention_id.clone())) {
                            superseded.push(s);
                        }
                    }
                    // Carried rescans are retirement-only: their open
                    // Attention views are not merged into the rotation
                    // scan or its processed accounting.
                }
                QueryResult::NotFound | QueryResult::Forbidden => {}
                QueryResult::StoreUnavailable => {
                    return Ok(AttentionPassResult {
                        scan: QueryResult::StoreUnavailable,
                        retire_pending: pending.to_vec(),
                        retired: 0,
                        superseded_total: 0,
                        retire_group_offset,
                    });
                }
            }
        }
        // Put the carried pending scopes first so the batch's group
        // rotation starts with the backlog that did not get a turn on
        // the previous pass (the unserved-first order written below).
        if !pending.is_empty() {
            let pending_index: std::collections::HashMap<&str, usize> = pending
                .iter()
                .enumerate()
                .map(|(index, work)| (work.0.as_str(), index))
                .collect();
            let mut buckets: Vec<Vec<projection::SupersededAttention>> =
                (0..pending.len()).map(|_| Vec::new()).collect();
            let mut rest = Vec::new();
            for entry in std::mem::take(&mut superseded) {
                if let Some(&index) = pending_index.get(entry.scope.0.as_str()) {
                    buckets[index].push(entry);
                } else {
                    rest.push(entry);
                }
            }
            superseded = buckets.into_iter().flatten().chain(rest).collect();
        }
        // The attention reconciler (#806): versions the scan proved
        // superseded leave the actionable enumeration on read, and
        // retire durably here through the ordinary ack effect — bounded
        // per pass so a deep backlog drains over passes instead of in
        // one write. A scoped `--work` diagnostic pass is read-only:
        // it derives the superseded set but retires nothing and never
        // carries a backlog, leaving durable retirement to the
        // unscoped reconciler. Applying each effect appends its own
        // `effect` event-log position before the effect's SQL runs, so
        // the ack row's `seq` (stamped from `last_seq`) is that
        // effect's fresh committed sequence; no separate `alloc_seq`
        // is consumed.
        // Unscoped only past the early return above: retire durably
        // through the ordinary ack effect, bounded per pass so a deep
        // backlog drains over passes instead of in one write. Applying
        // each effect appends its own `effect` event-log position
        // before the effect's SQL runs, so the ack row's `seq` is that
        // effect's fresh committed sequence.
        let superseded_total = superseded.len();
        let (batch, next_retire_group_offset) =
            retirement_batch(&superseded, ATTENTION_RETIRES_PER_TICK, retire_group_offset);
        let retired_count = batch.len();
        let retired: std::collections::BTreeSet<(WorkId, String)> = batch
            .iter()
            .map(|s| (s.scope.clone(), s.attention_id.clone()))
            .collect();
        let retired_scopes: std::collections::BTreeSet<WorkId> = batch
            .iter()
            .filter(|s| s.bound)
            .map(|s| s.scope.clone())
            .collect();
        for s in &batch {
            tx.apply(&Effect::InsertAttentionAck {
                work_id: s.scope.clone(),
                attention_id: s.attention_id.clone(),
                actor_id: ATTENTION_RECONCILER_ACTOR.into(),
            })?;
        }
        // Order next pass's carry: deadline-skipped scopes first, then
        // bound scopes that got no turn at all this pass (unserved),
        // then scopes that were partly served and whose backlog
        // remains. The durable carry is bounded to a rotation prefix;
        // scopes past the prefix wait for the ordinary rotation rather
        // than growing the tick report.
        let mut next = Vec::new();
        let mut seen_pending = std::collections::BTreeSet::new();
        for work in carried_pending.into_iter() {
            if seen_pending.insert(work.clone()) {
                next.push(work);
            }
        }
        let mut unserved = Vec::new();
        let mut remaining = Vec::new();
        for s in &superseded {
            if !s.bound || retired.contains(&(s.scope.clone(), s.attention_id.clone())) {
                continue;
            }
            if retired_scopes.contains(&s.scope) {
                if seen_pending.insert(s.scope.clone()) {
                    remaining.push(s.scope.clone());
                }
            } else if seen_pending.insert(s.scope.clone()) {
                unserved.push(s.scope.clone());
            }
        }
        let mut ordered = Vec::new();
        for work in next {
            ordered.push(work);
        }
        for work in unserved {
            ordered.push(work);
        }
        for work in remaining {
            ordered.push(work);
        }
        let retire_pending = bounded_retire_pending(ordered);
        // The returned scan honors AttentionScan's contract: an
        // already-acked version never appears in `superseded`, so the
        // just-retired batch is filtered out and the pass report gets
        // the retired/total counts from this transaction explicitly.
        superseded.retain(|s| !retired.contains(&(s.scope.clone(), s.attention_id.clone())));
        value.superseded = superseded;
        Ok(AttentionPassResult {
            scan: QueryResult::Found {
                value,
                as_of,
                sources,
            },
            retire_pending,
            retired: retired_count,
            superseded_total,
            retire_group_offset: next_retire_group_offset,
        })
    })
}

/// Run exactly one bounded pass over the nine ordered phases.
/// `clock` is supplied by the caller so tests can script deadlines; in
/// production it reads the wall clock. `shutdown` is checked at every
/// phase boundary: when it reports true the current phase finishes and
/// the remaining phases are reported `shutdown`, never started.
pub fn run_pass<H: HostDriver>(
    pass: &mut Pass<'_, H>,
    scope: Option<&WorkId>,
    clock: &mut dyn FnMut() -> i64,
    shutdown: &dyn Fn() -> bool,
) -> TickReport {
    let started = clock();
    let deadline = started + pass.settings.loop_config.tick_deadline_seconds as i64;
    let source_deadline = started + pass.settings.loop_config.source_refresh_timeout_seconds as i64;
    let tick_seconds = pass.settings.loop_config.tick_deadline_seconds as i64;
    let mut phases: Vec<PhaseReport> = Vec::with_capacity(PHASES.len());
    let mut aborted = false;

    // Gated phases check the deadline before starting new work; once a
    // phase fails, every later phase reports `pass_aborted` instead of
    // silently running on a broken pass. A shutdown signal is checked
    // at the same boundary: the phase that was running finishes, the
    // rest report `shutdown` and wait for the next run. The deadline
    // gate itself is starvation-bounded (#721): a phase deferred
    // `STARVATION_BOUND` passes in a row escalates to a guaranteed
    // slot — the gate then yields a fresh bounded slice measured from
    // now instead of the elapsed tick deadline.
    macro_rules! gated {
        ($index:expr) => {{
            let name = PHASES[$index];
            if aborted {
                phases.push(PhaseReport::skipped(name, "pass_aborted"));
                None
            } else if shutdown() {
                phases.push(PhaseReport::skipped(name, "shutdown"));
                None
            } else {
                // The gate's own clock read is also the maintenance
                // class window's start (#329): a class budget measures
                // from the same instant the gate evaluated, never a
                // second read that could straddle the boundary.
                let gate_now = clock();
                match pass.schedule.gate($index, gate_now, deadline, tick_seconds) {
                    Some(phase_deadline) => Some((phase_deadline, gate_now)),
                    None => {
                        phases.push(PhaseReport::deferred_phase(name));
                        None
                    }
                }
            }
        }};
    }
    macro_rules! push {
        ($report:expr) => {{
            let report = $report;
            if report.status == "failed" {
                aborted = true;
            }
            phases.push(report);
        }};
    }

    // Phase 1 — source refresh (host adapter, read only). The
    // configured `RunHost` owns the host legs: the in-process fixture
    // or the production GitHub adapter. Any other adapter identity is
    // refused when the run configures its host, so a pass never
    // fabricates reads or receipts for an adapter that does not own
    // them.
    if let Some((phase_deadline, gate_now)) = gated!(0) {
        // The per-source window is measured from pass start inside the
        // deadline; under starvation escalation that window already
        // elapsed, so the escalated slot gets a fresh source window
        // measured from now — never an already-passed deadline that
        // would run the refresh as a 0-item no-op — still capped by
        // the fresh slice the gate granted when the per-source timeout
        // is configured wider than the tick.
        let refresh_deadline = if phase_deadline > deadline {
            (clock() + pass.settings.loop_config.source_refresh_timeout_seconds as i64)
                .min(phase_deadline)
        } else {
            source_deadline.min(phase_deadline)
        };
        // The class sub-budget composes over the refresh window
        // (#329): an escalated slot exempts itself, otherwise the
        // class window binds whenever it is tighter than the source
        // window and the tick deadline both.
        let class_deadline = class_deadline(
            pass.settings.maintenance.source_refresh_seconds,
            gate_now,
            phase_deadline,
            deadline,
            scope.is_some(),
        );
        let refresh_deadline = refresh_deadline.min(class_deadline);
        let store = pass.store;
        let config = pass.config;
        let state_root = pass.state_root;
        let result = pass.host.refresh_sources(
            store,
            config,
            clock,
            Some(refresh_deadline),
            scope,
            &mut |read, now| retain_issue_snapshot(store, state_root, &read, now),
        );
        push!(match result {
            Ok(r) => {
                let mut p = PhaseReport::completed(PHASES[0]);
                p.processed = r.unchanged + r.ingested;
                p.deferred = r.deferred;
                // A cut label names only work a window actually
                // stopped: the deferred list also carries items the
                // per-pass merge/recheck bounds set aside (#329
                // review) — those deferrals are honest remainder,
                // never a window cut.
                if r.deadline_cut {
                    p.reason = Some(if refresh_deadline == class_deadline {
                        format!(
                            "cut={}",
                            cut_label(class_deadline, phase_deadline, PHASES[0])
                        )
                    } else {
                        // The phase's own read window
                        // (`loop.source_refresh_timeout_seconds`)
                        // bound tighter than the class and tick
                        // windows.
                        "cut=source_refresh.timeout".to_string()
                    });
                }
                // The refresh adapter retained each completed read's
                // immutable snapshot through the callback before
                // ingesting its observation — before the phase reports
                // done, so a retained read is never lost between
                // observation and request materialization, and a class
                // window cut lands between complete items.
                p
            }
            Err(e) => PhaseReport::failed(PHASES[0], e),
        });
    }

    // Phase 2 — review coverage reconciler (`docs/review-arming.md`
    // §6): the configured host enumerates open change requests in each
    // managed repository; Core classifies each `(change, head)` —
    // `covered`/`never_run`/`in_flight`/`failed`/`incomplete`/`declined` — emits
    // at most one arm per uncovered head through `arm_review`, and
    // overwrites the per-head coverage row. Bounded by the configured
    // repo/PR limits and the tick deadline; a least-recently-serviced
    // cursor (the merge-check service pattern) rotates the deferred
    // tail. Read-only toward the host — it observes and emits arm
    // requests only, never writes to a pull. The scan is install-wide
    // maintenance: a diagnostic --work pass never runs it, the same
    // rule the retention sweep follows.
    {
        let name = PHASES[1];
        if aborted {
            phases.push(PhaseReport::skipped(name, "pass_aborted"));
        } else if shutdown() {
            phases.push(PhaseReport::skipped(name, "shutdown"));
        } else if scope.is_some() {
            phases.push(PhaseReport::skipped(name, "work_scope"));
        } else {
            let gate_now = clock();
            match pass.schedule.gate(1, gate_now, deadline, tick_seconds) {
                Some(phase_deadline) => {
                    // The class sub-budget composes over the gate
                    // slot (#329) — a scoped pass never reaches here,
                    // and an escalated slot exempts itself.
                    let class_deadline = class_deadline(
                        pass.settings.maintenance.review_coverage_seconds,
                        gate_now,
                        phase_deadline,
                        deadline,
                        false,
                    );
                    push!(match &pass.settings.reconcile {
                        // A section that failed boundary validation is a
                        // bounded skip, not a `failed` phase — `failed`
                        // aborts the whole pass, and a reconcile/selector
                        // misconfiguration must not stop the lane's other
                        // phases every tick.
                        Err(e) => {
                            let mut p = PhaseReport::skipped(name, "config_error");
                            p.held.push(format!("reconcile_settings: {e}"));
                            p
                        }
                        Ok(reconcile) => {
                            // The class window bounds servicing; the
                            // enumeration's remote read stays under the
                            // pass's own read deadline — the gate slot
                            // — so a slow-but-finite listing is never
                            // held back by the servicing bound.
                            let result = pass.host.reconcile_review_coverage_bounded(
                                pass.store,
                                pass.config,
                                clock,
                                Some(class_deadline),
                                Some(phase_deadline),
                                reconcile,
                            );
                            match result {
                                Ok(r) => {
                                    let mut p = PhaseReport::completed(name);
                                    p.processed = r.scanned;
                                    p.deferred = r.deferred;
                                    p.held = r.held;
                                    if r.deadline_cut {
                                        p.reason = Some(format!(
                                            "cut={}",
                                            cut_label(class_deadline, phase_deadline, PHASES[1])
                                        ));
                                    } else if r.gate_cut {
                                        // The enumeration's exempt
                                        // latency pushed the shifted
                                        // servicing deadline onto the
                                        // gate slot — the tick's own
                                        // cut, never the class window's.
                                        p.reason = Some("cut=tick.deadline".into());
                                    }
                                    p
                                }
                                Err(e) => PhaseReport::failed(name, e),
                            }
                        }
                    });
                }
                None => phases.push(PhaseReport::deferred_phase(name)),
            }
        }
    }

    // Phase 3 — dispatch admission (Core judges; the whole scan shares
    // one store transaction and isolates each admission in its own
    // attempt savepoint, with deadline and scope supplied as facts).
    // When the scan leaves unbound pending requests, the worker
    // declaration is probed per distinct request workspace — the same
    // cwd the consume-time re-verification uses, so a recorded binding
    // always re-verifies at launch — and each in-scope unbound request
    // records its binding in a following transaction. The same gate the
    // consume path applies holds here: a request whose Execution can no
    // longer launch is never probed at all. An idle pass probes
    // nothing: no unbound request means no spawned worker. A probe that
    // does not answer leaves the requests unbound; the supervisor's
    // fail-closed selection handles them at consume.
    if let Some((phase_deadline, _gate_now)) = gated!(2) {
        let store = pass.store;
        let config = pass.config;
        let result = store.transact(|tx| {
            let scan = dispatch_scan(tx, config, &mut *clock, Some(phase_deadline), scope)?;
            // The binding pass stays inside the pass scope: a scoped
            // `--work` run never writes another Work's requests, and a
            // request whose Execution is not Ready — paused, stopping,
            // cancelled — is never probed since it can never launch.
            let mut unbound = Vec::new();
            for request in tx.pending_requests()? {
                if request.adapter_binding.is_some()
                    || !scope.is_none_or(|w| request.work_id == *w)
                    || tx.execution(&request.execution_id)?.map(|e| e.state)
                        != Some(ExecutionState::Ready)
                {
                    continue;
                }
                unbound.push(request);
            }
            Ok((scan, unbound))
        });
        let result = result.and_then(|(scan, unbound)| {
            let mut binding_cut = false;
            if let Some(supervisor) = pass.supervisor
                && !unbound.is_empty()
            {
                let mut by_workspace: std::collections::BTreeMap<
                    PathBuf,
                    Vec<(String, ExecutionId)>,
                > = std::collections::BTreeMap::new();
                for request in &unbound {
                    by_workspace
                        .entry(supervisor.workspace_of(&request.work_id))
                        .or_default()
                        .push((request.request_id.clone(), request.execution_id.clone()));
                }
                for (workspace, request_ids) in by_workspace {
                    // Each probe spawns a bounded `describe`, so like
                    // every other item loop the tick deadline is
                    // checked before starting new work — a cut leaves
                    // the remaining requests unbound and durable; the
                    // consume path's fail-closed selection binds them.
                    if clock() >= phase_deadline {
                        binding_cut = true;
                        break;
                    }
                    // The dispatch-transaction Ready read is stale by
                    // now: a lease-free command (e.g. cancel) can move
                    // an Execution between it and this probe. Re-read
                    // before spawning — a request whose Execution can
                    // no longer launch is never probed at all.
                    let still_ready = store.transact(|tx| {
                        let mut ready = Vec::new();
                        for (request_id, execution_id) in &request_ids {
                            if tx
                                .execution(execution_id)?
                                .is_some_and(|e| e.state == ExecutionState::Ready)
                            {
                                ready.push((request_id.clone(), execution_id.clone()));
                            }
                        }
                        Ok(ready)
                    })?;
                    if still_ready.is_empty() {
                        continue;
                    }
                    // The probe spawns inside the profile's scratch
                    // tree, never the managed `ws-<work>` directory:
                    // `describe` is effect-free and a pre-created
                    // workspace would land `workspace::prepare` on an
                    // unreceipted conflict when the v2 consume path
                    // materializes the request. The consume path's own
                    // probe uses the same scratch-cwd rule.
                    // The shared prebind scratch is reclaimed as soon
                    // as the probe process is gone, so a fixed key never
                    // accumulates storage between passes.
                    let prebind_scratch =
                        isolation::scratch_root(&supervisor.workspace_root).join("probe-prebind");
                    let Ok(env) =
                        isolation::prepare(&supervisor.isolation_profile, &prebind_scratch)
                    else {
                        continue;
                    };
                    let probe_cwd = prebind_scratch.join("cwd");
                    if std::fs::create_dir_all(&probe_cwd).is_err() {
                        isolation::release(&prebind_scratch);
                        continue;
                    }
                    // The prebind probe proves the same boundary the
                    // consume path launches under: a profile that
                    // requires containment gets the bwrap argv and the
                    // workspace bound read-only; a refused or faulted
                    // gate simply leaves the requests unbound — the
                    // consume path records the typed refusal.
                    let gate = match supervisor.containment_gate(&supervisor.worker_argv, clock()) {
                        Ok(Ok(gate)) => gate,
                        _ => {
                            isolation::release(&prebind_scratch);
                            continue;
                        }
                    };
                    let probed = supervisor.contained_probe(
                        &gate,
                        &supervisor.worker_argv,
                        Some(workspace.as_path()),
                        &prebind_scratch.join("gitconfig"),
                        &env,
                    );
                    let Ok((probe_exec_argv, probe_exec_env)) = probed else {
                        // A boundary refusal is recorded by the consume
                        // path as a typed repair — the prebind probe
                        // simply leaves the requests unbound.
                        isolation::release(&prebind_scratch);
                        continue;
                    };
                    let declared = adapter::observe_worker_declaration_with_argv(
                        &supervisor.port,
                        &probe_exec_argv,
                        &probe_cwd,
                        &probe_exec_env,
                    );
                    isolation::release(&prebind_scratch);
                    let Ok(declaration) = declared else {
                        continue;
                    };
                    let binding = declaration.binding(&supervisor.worker_argv);
                    store.transact(|tx| {
                        for (request_id, execution_id) in &still_ready {
                            // The same gate once more inside the commit:
                            // an Execution stopped between the pre-probe
                            // read and this transaction is not bound.
                            if tx
                                .execution(execution_id)?
                                .is_some_and(|e| e.state == ExecutionState::Ready)
                            {
                                tx.apply(&Effect::BindRequestAdapter {
                                    request_id: request_id.clone(),
                                    binding: binding.clone(),
                                })?;
                            }
                        }
                        Ok(())
                    })?;
                }
            }
            Ok((scan, binding_cut))
        });
        push!(match result {
            Ok((scan, binding_cut)) => {
                let mut p = PhaseReport::completed(PHASES[2]);
                p.processed = scan.admitted.len();
                p.deferred = scan
                    .deferred_deadline
                    .into_iter()
                    .map(|e| e.0)
                    .collect::<Vec<_>>();
                if binding_cut {
                    p.reason = Some("tick.deadline".into());
                }
                p
            }
            Err(e) => PhaseReport::failed(PHASES[2], e),
        });
    }

    // Phase 4 — in-flight supervision (supervisor launches, polls and
    // drives stops; scoped passes never touch another Work's writers).
    // Every supervision item loop checks the tick deadline before it
    // starts new work; a pass cut short reports `tick.deadline` and the
    // untouched items wait, durable, for the next pass.
    if let Some((phase_deadline, _gate_now)) = gated!(3) {
        let result = (|| -> Result<(usize, bool), String> {
            let before = pass
                .store
                .transact(|tx| tx.pending_requests())
                .map_err(|e| e.to_string())?
                .len();
            let mut cut = false;
            if let Some(supervisor) = pass.supervisor {
                let now = clock();
                cut = supervisor
                    .run_once_scoped(pass.store, now, scope, clock, Some(phase_deadline))
                    .map_err(|e| e.to_string())?;
            }
            let after = pass
                .store
                .transact(|tx| tx.pending_requests())
                .map_err(|e| e.to_string())?
                .len();
            Ok((before.saturating_sub(after), cut))
        })();
        push!(match result {
            Ok((consumed, cut)) => {
                let mut p = PhaseReport::completed(PHASES[3]);
                p.processed = consumed;
                if cut {
                    p.reason = Some("tick.deadline".into());
                }
                p
            }
            Err(e) => PhaseReport::failed(PHASES[3], e),
        });
    }

    // Phase 5 — host outbox (≤ 8 attempts per tick, then report the
    // untouched remainder; the tick deadline is checked before every
    // new item, so a late pass defers the drain instead of writing
    // past the deadline). A read-only reconcile pass runs first so a
    // receipt lost mid-flight settles from the remote's observed
    // state before any new attempt — never by replaying the write.
    if let Some((phase_deadline, gate_now)) = gated!(4) {
        {
            // The class sub-budget composes over the gate slot (#329);
            // an escalated slot exempts itself.
            let class_deadline = class_deadline(
                pass.settings.maintenance.host_outbox_seconds,
                gate_now,
                phase_deadline,
                deadline,
                scope.is_some(),
            );
            // The window's two legs each own a bounded share: the
            // read-only reconcile pass ends by the midpoint of the
            // effective window the legs share — the class window on a
            // bounded pass, the granted slice on an exempt
            // (escalated or scoped) pass — and the write drain keeps
            // the remainder. The share is window-derived, never
            // budget-derived, so an exempt slot is never re-bounded by
            // the maintenance sub-budget; and a reconcile backlog —
            // or one slow reconcile read — can never consume the
            // drain's share, so outbox writes make bounded progress
            // every pass.
            let reconcile_deadline = outbox_reconcile_deadline(gate_now, class_deadline);
            let result = pass
                .host
                .reconcile_outbox_bounded(
                    pass.store,
                    pass.config,
                    clock,
                    Some(reconcile_deadline),
                    scope,
                    OUTBOX_ITEMS_PER_TICK,
                )
                .and_then(|reconciled| {
                    pass.host
                        .apply_outbox_bounded(
                            pass.store,
                            pass.config,
                            clock,
                            Some(class_deadline),
                            scope,
                            OUTBOX_ITEMS_PER_TICK,
                        )
                        .map(|applied| (reconciled, applied))
                })
                .and_then(|(reconciled, r)| {
                    // The phase reports every item left untouched for
                    // the next pass: the reconcile pass's unread
                    // remainder joins the write drain's unattempted
                    // remainder (the drain only reports `pending`
                    // intents, so an `unknown` the read never reached
                    // would otherwise vanish), deduplicated, and an
                    // item the drain settled in between is dropped —
                    // it is no longer untouched.
                    let mut deferred = reconciled.deferred.clone();
                    for id in &r.deferred {
                        if !deferred.contains(id) {
                            deferred.push(id.clone());
                        }
                    }
                    if !deferred.is_empty() {
                        let outstanding: std::collections::HashSet<String> =
                            pass.store.transact(|tx| {
                                Ok(tx
                                    .action_intents()?
                                    .into_iter()
                                    .filter(|i| {
                                        matches!(
                                            i.status,
                                            HostActionStatus::Pending
                                                | HostActionStatus::Unknown { .. }
                                        )
                                    })
                                    .map(|i| i.action_id)
                                    .collect())
                            })?;
                        deferred.retain(|id| outstanding.contains(id));
                    }
                    Ok((reconciled, r, deferred))
                });
            push!(match result {
                Ok((reconciled, r, deferred)) => {
                    let mut p = PhaseReport::completed(PHASES[4]);
                    p.processed = reconciled.examined + r.attempted;
                    p.deferred = deferred;
                    // Intents the pass examined but cannot settle —
                    // credential-blocked ones stay `pending` awaiting
                    // repair, skipped ones reappear every pass — are
                    // held with their recorded reason so a silent stall
                    // is visible in the tick report.
                    let (held, credential_blocked) = outbox_held(&reconciled, &r);
                    p.held = held;
                    p.reason = Some(format!(
                        "reconciled(applied={} failed={} unknown={}) applied={} failed={} unknown={} unsupported={} credential_blocked={} skipped={}{}",
                        reconciled.applied,
                        reconciled.failed,
                        reconciled.still_unknown,
                        r.applied,
                        r.failed,
                        r.unknown,
                        r.unsupported,
                        credential_blocked,
                        r.skipped.len(),
                        outbox_cut_label(
                            class_deadline,
                            phase_deadline,
                            reconciled.deadline_cut,
                            r.deadline_cut,
                        )
                        .map(|label| format!(" cut={label}"))
                        .unwrap_or_default()
                    ));
                    p
                }
                Err(e) => PhaseReport::failed(PHASES[4], e),
            });
        }
    }

    // Phase 6 — timed sweep (clock-derived Core decisions; always runs —
    // it stops work rather than starting it — unless the pass is
    // aborted or the driver is shutting down at this boundary).
    {
        let name = PHASES[5];
        if aborted {
            phases.push(PhaseReport::skipped(name, "pass_aborted"));
        } else if shutdown() {
            phases.push(PhaseReport::skipped(name, "shutdown"));
        } else {
            let now = clock();
            // The deferred-arm bounded revisit rides this phase (D4):
            // `service_review_arms` is the no-event fallback that
            // releases or drops deferrals the assessment path did not
            // already re-evaluate this pass. The protective sweep
            // itself stays unbudgeted (#733); the revisit leg alone
            // carries the arm_revisit sub-budget (#329), measured
            // inside the tick from the phase's own start. The
            // verdict-publication pass rides it too (#312): pending
            // obligations re-mint their delivery vehicle under the next
            // live Execution — and the head-signal pass follows it
            // (#334): pending arm/launch/settle/status/resolution
            // obligations re-mint by the same bound.
            let arm_deadline = if scope.is_some() {
                deadline
            } else {
                deadline
                    .min(now.saturating_add(pass.settings.maintenance.arm_revisit_seconds as i64))
            };
            let result = sweep_scoped(pass.store, pass.config, now, scope).and_then(|r| {
                workloop_core::arm::service_review_arms(
                    pass.store,
                    pass.config,
                    now,
                    &mut *clock,
                    Some(arm_deadline),
                    scope,
                )
                .and_then(|arms| {
                    workloop_core::publication::service_review_publications(
                        pass.store,
                        pass.config,
                        now,
                        &mut *clock,
                        Some(deadline),
                        scope,
                    )
                    .and_then(|publications| {
                        workloop_core::signal::service_review_signals(
                            pass.store,
                            pass.config,
                            now,
                            &mut *clock,
                            Some(deadline),
                            scope,
                        )
                        .map(|signals| (r, arms, publications, signals))
                    })
                })
            });
            push!(match result {
                Ok((r, arms, publications, signals)) => {
                    let mut p = PhaseReport::completed(name);
                    p.processed =
                        r.examined + arms.scanned as usize + publications.scanned + signals.scanned;
                    p.held = r
                        .conflicts
                        .iter()
                        .map(|id| format!("{}:sweep_conflict", id.0))
                        .chain(
                            arms.failed_ids
                                .iter()
                                .map(|id| format!("{id}:arm_eval_failed")),
                        )
                        .chain(
                            publications
                                .failed_ids
                                .iter()
                                .map(|id| format!("{id}:publication_eval_failed")),
                        )
                        .chain(
                            signals
                                .failed_ids
                                .iter()
                                .map(|id| format!("{id}:signal_eval_failed")),
                        )
                        .collect();
                    p.reason = Some(format!(
                        "stops_recorded={} terminal_failures={} completed={} review_arms(scanned={} armed={} deferred={} dropped={} skipped={} failed={}{}) publications(scanned={} reissued={} delivered={} superseded={} exhausted={} failed={}{}) signals(scanned={} reissued={} delivered={} superseded={} exhausted={} failed={}{})",
                        r.stops_recorded,
                        r.terminal_failures,
                        r.completed,
                        arms.scanned,
                        arms.armed,
                        arms.deferred,
                        arms.dropped,
                        arms.skipped,
                        arms.failed_ids.len(),
                        if arms.deferred_scan {
                            format!(" cut={}", cut_label(arm_deadline, deadline, "arm_revisit"))
                        } else {
                            String::new()
                        },
                        publications.scanned,
                        publications.reissued,
                        publications.delivered,
                        publications.superseded,
                        publications.exhausted,
                        publications.failed_ids.len(),
                        if publications.deferred_scan {
                            " cut=tick.deadline"
                        } else {
                            ""
                        },
                        signals.scanned,
                        signals.reissued,
                        signals.delivered,
                        signals.superseded,
                        signals.exhausted,
                        signals.failed_ids.len(),
                        if signals.deferred_scan {
                            " cut=tick.deadline"
                        } else {
                            ""
                        }
                    ));
                    p
                }
                Err(e) => PhaseReport::failed(name, e),
            });
        }
    }

    // Phase 7 — recovery scheduling (due intents, revalidated, bounded;
    // every intent fires under its own transaction — a per-Work
    // conflict is recorded against that Work, never pass-fatal).
    if let Some((phase_deadline, gate_now)) = gated!(6) {
        let store = pass.store;
        // The class sub-budget composes over the gate slot (#329);
        // an escalated slot exempts itself.
        let class_deadline = class_deadline(
            pass.settings.maintenance.recovery_scheduling_seconds,
            gate_now,
            phase_deadline,
            deadline,
            scope.is_some(),
        );
        let result = consume_due_recovery_intents(
            store,
            pass.config,
            clock,
            Some(class_deadline),
            scope,
            RECOVERY_ITEMS_PER_TICK,
        );
        push!(match result {
            Ok(scan) => {
                let mut p = PhaseReport::completed(PHASES[6]);
                p.processed = scan.consumed + scan.retired;
                p.deferred = scan.deferred;
                p.held = scan
                    .held
                    .into_iter()
                    .map(|(id, reason)| format!("{id}:{reason}"))
                    .collect();
                p.reason = Some(format!(
                    "requeued={} failed_terminal={} retired={}{}",
                    scan.requeued,
                    scan.failed_terminal,
                    scan.retired,
                    if scan.deadline_cut {
                        format!(
                            " cut={}",
                            cut_label(class_deadline, phase_deadline, PHASES[6])
                        )
                    } else {
                        String::new()
                    }
                ));
                p
            }
            Err(e) => PhaseReport::failed(PHASES[6], e),
        });
    }

    // Phase 8 — retention sweep (U2 tooling: bounded, cadence-gated,
    // protective pins honoured; a diagnostic --work pass never runs it).
    {
        let name = PHASES[7];
        if aborted {
            phases.push(PhaseReport::skipped(name, "pass_aborted"));
        } else if shutdown() {
            phases.push(PhaseReport::skipped(name, "shutdown"));
        } else if scope.is_some() {
            phases.push(PhaseReport::skipped(name, "work_scope"));
        } else {
            let gate_now = clock();
            match pass.schedule.gate(7, gate_now, deadline, tick_seconds) {
                None => phases.push(PhaseReport::deferred_phase(name)),
                Some(_) if !pass.settings.retention.enabled => {
                    phases.push(PhaseReport::skipped(name, "retention_disabled"))
                }
                Some(phase_deadline) => {
                    // The class sub-budget composes over the gate
                    // slot (#329) — a scoped pass never reaches here,
                    // and an escalated slot exempts itself.
                    let class_deadline = class_deadline(
                        pass.settings.maintenance.retention_sweep_seconds,
                        gate_now,
                        phase_deadline,
                        deadline,
                        false,
                    );
                    let now = clock();
                    // Single-owner maintenance: the sweep holds the
                    // same loop-independent installation maintenance
                    // lease as an explicit cleanup. A maintenance
                    // pass that loses the lease reports
                    // already_running instead of racing.
                    match RunLeaseGuard::acquire_maintenance(pass.store, now) {
                        Ok(_maintenance) => {
                            let r = pass.settings.retention.clone();
                            let params = SweepParams {
                                interval_seconds: r.interval_seconds,
                                max_bodies: r.max_bodies,
                                max_bytes: r.max_bytes,
                                delete_error_limit: r.delete_error_limit,
                                protected: pass.settings.protected_paths.clone(),
                            };
                            let result = pass.store.retention_sweep(
                                &params,
                                pass.state_root,
                                now,
                                Some(class_deadline),
                                &mut *clock,
                            );
                            push!(match result {
                                Ok(report) =>
                                    retention_phase(report, class_deadline, phase_deadline),
                                Err(e) => PhaseReport::failed(name, e),
                            });
                        }
                        Err(e) => {
                            let reason = match &e {
                                workloop_store::sqlite::RunLeaseError::Held { .. } => {
                                    format!("already_running: {e}")
                                }
                                workloop_store::sqlite::RunLeaseError::Unavailable { .. } => {
                                    format!("lock.unavailable: {e}")
                                }
                                workloop_store::sqlite::RunLeaseError::Store(store_error) => {
                                    format!("store_error: {store_error}")
                                }
                            };
                            phases.push(PhaseReport::skipped(name, &reason))
                        }
                    }
                }
            }
        }
    }

    // Phase 9 — Attention derivation (always runs — it starts no work,
    // must reflect this pass's durable state, and retires superseded
    // versions through the reconciler's ack effects — unless the pass
    // is aborted or the driver is shutting down). The
    // unscoped scan is amortised (#721): at most
    // `ATTENTION_WORKS_PER_TICK` Works derive per pass, rotating
    // least-recently-serviced over the store's ordering so a growing
    // installation cannot let this one phase consume the whole tick
    // budget; `deferred` names the service-order prefix of the
    // remainder — its first entry is the next window's resume anchor
    // — and `reason` carries the full remainder count.
    {
        let name = PHASES[8];
        if aborted {
            phases.push(PhaseReport::skipped(name, "pass_aborted"));
        } else if shutdown() {
            phases.push(PhaseReport::skipped(name, "shutdown"));
        } else {
            let now = clock();
            // The class sub-budget (#329) is a fresh slice measured
            // from the phase's own start — the derivation always runs,
            // so the window is bounded by its budget, not by the
            // (possibly already-passed) tick deadline; a late pass
            // still drains up to `ATTENTION_WORKS_PER_TICK` works
            // inside the slice. A scoped diagnostic pass consults no
            // budget at all.
            let attention_deadline = scope.is_none().then(|| {
                now.saturating_add(pass.settings.maintenance.attention_derivation_seconds as i64)
            });
            let cursor = pass.schedule.attention_cursor;
            let result = attention_scan_and_retire(
                pass.store,
                scope,
                now,
                cursor,
                AttentionRetireCarry {
                    pending: &pass.schedule.attention_retire_pending,
                    group_offset: pass.schedule.attention_retire_group_offset,
                },
                &mut *clock,
                attention_deadline,
            );
            push!(match result {
                Ok(AttentionPassResult {
                    scan: QueryResult::Found { value, .. },
                    retire_pending,
                    retired,
                    superseded_total,
                    retire_group_offset,
                }) => {
                    // The rotation commits only on a committed scan:
                    // a failed or rolled-back pass leaves the cursor
                    // where it was so the next pass retries the same
                    // window instead of silently skipping it. The
                    // rotation advances normally; a bound Work's
                    // retirement remainder rides `retire_pending` so
                    // the next pass rescans it alongside the window
                    // without breaking the deferred-prefix anchor.
                    pass.schedule.attention_cursor = value.next_cursor;
                    if scope.is_none() {
                        pass.schedule.attention_retire_pending = retire_pending.clone();
                        pass.schedule.attention_retire_group_offset = retire_group_offset;
                    }
                    let mut p = PhaseReport::completed(name);
                    p.processed = value.views.len();
                    p.deferred = value
                        .deferred
                        .iter()
                        .take(ATTENTION_REPORT_DEFERRED_BOUND)
                        .map(|w| w.0.clone())
                        .collect();
                    if scope.is_none() {
                        // The rotation cursor and retirement carry are
                        // unscoped state; a diagnostic `--work` pass
                        // carries none.
                        p.next_cursor = Some(value.next_cursor);
                        p.retire_pending = retire_pending
                            .iter()
                            .take(ATTENTION_REPORT_PENDING_BOUND)
                            .map(|w| w.0.clone())
                            .collect();
                        if retire_group_offset != 0 {
                            p.retire_group_offset = Some(retire_group_offset);
                        }
                    }
                    let reason = format!(
                        "works_scanned={}/{} deferred={} retired={}/{}",
                        value.works_scanned,
                        value.works_total,
                        value.deferred.len(),
                        retired,
                        superseded_total
                    );
                    p.reason = Some(if value.window_cut {
                        format!("{reason} cut=maintenance.attention_derivation")
                    } else {
                        reason
                    });
                    p
                }
                // A scoped pass over an unknown Work: no Attention, no
                // failure — distinct from an unreadable store.
                Ok(AttentionPassResult {
                    scan: QueryResult::NotFound | QueryResult::Forbidden,
                    ..
                }) => PhaseReport::completed(name),
                Ok(AttentionPassResult {
                    scan: QueryResult::StoreUnavailable,
                    ..
                }) => PhaseReport::failed(name, "store unavailable"),
                Err(e) => PhaseReport::failed(name, e),
            });
        }
    }

    // A phase that started before the deadline can still cross it: the
    // retention sweep and Attention derivation always run and have no
    // per-item deadline gate. The deferred-phase markers cover the
    // earlier gated phases; the closing clock read makes an overrun
    // inside phases 8-9 visible instead of reporting a deadline that
    // the pass actually passed as unmet.
    let deadline_exceeded = phases
        .iter()
        .any(|p| p.status == "deferred" && p.reason.as_deref() == Some("tick.deadline"))
        || clock() >= deadline;
    // The durable stall markers (#329): a gated phase whose deferral
    // streak stands at its starvation bound when the report is written
    // is a stall in progress — the bound escalates it next pass, and
    // the Attention derivation reads this list for the dispatch
    // phase's consecutive full-skip signal.
    let stalls: Vec<String> = PHASES
        .iter()
        .enumerate()
        .filter(|(index, _)| {
            // Only a phase the gate can actually defer can stall: a
            // non-gated index's deferral slot is write-only state —
            // `resumed` may restore it at-bound, but the phase behind
            // it can never report a gate deferral (#329 review).
            gated_phase(*index) && pass.schedule.deferrals[*index] >= starvation_bound(*index)
        })
        .map(|(_, name)| name.to_string())
        .collect();
    TickReport {
        schema_version: "1".into(),
        kind: "tick_report".into(),
        scope: scope.map(|w| w.0.clone()),
        started_unix_seconds: started,
        deadline_unix_seconds: deadline,
        deadline_exceeded,
        aborted,
        stalls,
        phases,
    }
}

fn retention_phase(report: SweepReport, class_deadline: i64, phase_deadline: i64) -> PhaseReport {
    let mut p = PhaseReport::completed(PHASES[7]);
    if !report.ran {
        let reason = report.defer_reason.as_deref().unwrap_or("cadence");
        return PhaseReport::skipped(PHASES[7], reason);
    }
    p.processed = report.reclaimed.len();
    p.held = report
        .held
        .iter()
        .chain(report.failed.iter())
        .map(|h| format!("{}:{}", h.body_id, h.reason))
        .collect();
    p.reason = Some(format!(
        "bytes_reclaimed={} eligible_remaining={}{}",
        report.bytes_reclaimed,
        report.eligible_remaining,
        if report.deadline_cut {
            format!(
                " cut={}",
                cut_label(class_deadline, phase_deadline, PHASES[7])
            )
        } else {
            String::new()
        }
    ));
    p
}

impl TickReport {
    /// The phase that aborted the pass, if any — used for the process
    /// exit path after the report itself has been persisted and printed.
    pub fn abort_reason(&self) -> Option<String> {
        self.failed_phase()
            .map(|phase| format!("tick aborted in phase {phase}"))
    }
}

/// Hold the run lease for the lifetime of a run. Released on drop so an
/// early return or panic cannot strand a lease that only this process
/// can clear; a crashed process leaves a lease the next driver reclaims
/// after inspecting the recorded identity as gone.
pub struct RunLeaseGuard<'a> {
    store: &'a SqliteStore,
    owner: workloop_store::sqlite::RunLeaseOwner,
    lease_key: &'static str,
}

impl<'a> RunLeaseGuard<'a> {
    pub fn acquire(
        store: &'a SqliteStore,
        now_unix_seconds: i64,
    ) -> Result<Self, workloop_store::sqlite::RunLeaseError> {
        Self::acquire_keyed(store, now_unix_seconds, "run", |store, owner, now| {
            store.acquire_run_lease(owner, |recorded| PosixProcessControl.inspect(recorded), now)
        })
    }

    /// The loop-independent maintenance lease for explicit tooling: a
    /// second maintenance writer is refused, the loop driver's lease is
    /// unaffected.
    pub fn acquire_maintenance(
        store: &'a SqliteStore,
        now_unix_seconds: i64,
    ) -> Result<Self, workloop_store::sqlite::RunLeaseError> {
        Self::acquire_keyed(
            store,
            now_unix_seconds,
            "maintenance",
            |store, owner, now| {
                store.acquire_maintenance_lease(
                    owner,
                    |recorded| PosixProcessControl.inspect(recorded),
                    now,
                )
            },
        )
    }

    fn acquire_keyed(
        store: &'a SqliteStore,
        now_unix_seconds: i64,
        lease_key: &'static str,
        acquire: impl FnOnce(
            &SqliteStore,
            &workloop_store::sqlite::RunLeaseOwner,
            i64,
        ) -> Result<
            workloop_store::sqlite::RunLeaseGrant,
            workloop_store::sqlite::RunLeaseError,
        >,
    ) -> Result<Self, workloop_store::sqlite::RunLeaseError> {
        let identity =
            PosixProcessControl::identity_of(std::process::id() as i32).map_err(|reason| {
                workloop_store::sqlite::RunLeaseError::Unavailable {
                    reason: format!("cannot record this process's identity: {reason}"),
                }
            })?;
        let owner = workloop_store::sqlite::RunLeaseOwner {
            pid: identity.pid,
            started_at: identity.started_at,
            nonce: uuidish(),
        };
        acquire(store, &owner, now_unix_seconds)?;
        Ok(Self {
            store,
            owner,
            lease_key,
        })
    }
}

impl Drop for RunLeaseGuard<'_> {
    fn drop(&mut self) {
        let _ = match self.lease_key {
            "maintenance" => self.store.release_maintenance_lease(&self.owner),
            _ => self.store.release_run_lease(&self.owner),
        };
    }
}

fn uuidish() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_else(|error| error.duration().as_nanos());
    format!("{nanos:x}-{}", std::process::id())
}

/// Compose the outbox phase's held list and credential-blocked count
/// from the reconcile and apply-drain reports. A pending intent that
/// fails the credential gate is reported by both passes; each blocked
/// intent is listed and counted once. The apply drain returns its
/// routing verdicts — a missing Execution, a denied host_write, a
/// foreign host — before reaching the credential gate, while reconcile
/// credential-checks every outstanding intent first, so one intent can
/// surface under both a credential code and a skipped reason. The
/// drain's verdict is the proximate reason no write was attempted, so
/// it wins and each intent is held exactly once.
fn outbox_held(reconciled: &ReconcileReport, applied: &OutboxReport) -> (Vec<String>, usize) {
    let skipped_ids: std::collections::HashSet<&str> = applied
        .skipped
        .iter()
        .map(|s| s.action_id.as_str())
        .collect();
    let mut held_ids = std::collections::HashSet::new();
    let mut credential_blocked = 0;
    let mut held: Vec<String> = Vec::new();
    for b in reconciled
        .credential_blocked
        .iter()
        .chain(&applied.credential_blocked)
    {
        if skipped_ids.contains(b.action_id.as_str()) {
            continue;
        }
        if held_ids.insert(b.action_id.clone()) {
            credential_blocked += 1;
            held.push(format!("{}:{}", b.action_id, b.code));
        }
    }
    held.extend(
        applied
            .skipped
            .iter()
            .map(|s| format!("{}:{}", s.action_id, s.reason)),
    );
    (held, credential_blocked)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use workloop_core::arm::{ArmSource, ArmState};
    use workloop_core::command::*;
    use workloop_core::coverage::CoverageClass;
    use workloop_core::domain::*;
    use workloop_core::identity::*;
    use workloop_core::observation::{
        ArtifactFact, BranchState, CheckConclusion, Completeness, HostActionStatus, IssueState,
        NormalizedEffectFact, Observation, ObservationFact, Outcome, ProcessStateFact,
    };
    use workloop_core::store::{Effect, HostAction, HostActionIntent};
    use workloop_core::work::handle_command;
    use workloop_github::api::{
        ApiError, GitHubApi, PermissionEvidence, PullState, RemoteCheckRun, RemoteComment,
        RemoteIssue, RemotePull, RemoteReview, RemoteReviewFinding, RemoteReviewThread,
        RemoteThreadComment, RepositoryPermissions,
    };

    const NOW: i64 = 1_700_000_000;
    const TICK: u64 = 60;

    fn config() -> WorkloopConfig {
        WorkloopConfig {
            placement: Ok(workloop_core::placement::PlacementPolicy::default()),
            reviewer: workloop_core::stage::Reviewer::Both,
            review_arm_revisit_seconds: 3600,
            review_arm_debounce_seconds: 300,
            host: workloop_core::work::HostTemplate {
                adapter: AdapterId::trusted("fixture"),
                repository: RepositoryRef::new(
                    HostInstanceId::trusted("host-local"),
                    RepositoryId::trusted("local-repo"),
                ),
                contract_version: 1,
                actors: vec![RoleBinding {
                    role: ActorRole::Publication,
                    actor: HostActorRef {
                        host: HostInstanceId::trusted("host-local"),
                        actor: HostActorId::trusted("bot-pub"),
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

    /// Write an executable stub `gh` for the RunHost probe seam.
    fn stub_gh_script(tag: &str, body: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("workloop-runhost-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("gh");
        let tmp = dir.join("gh.tmp");
        std::fs::write(&tmp, format!("#!/bin/sh\n{body}")).unwrap();
        let mut perms = std::fs::metadata(&tmp).unwrap().permissions();
        std::os::unix::fs::PermissionsExt::set_mode(&mut perms, 0o755);
        std::fs::set_permissions(&tmp, perms).unwrap();
        std::fs::rename(&tmp, &path).unwrap();
        path
    }

    fn compatible_gh(tag: &str) -> PathBuf {
        stub_gh_script(
            tag,
            r#"if [ "$1" = "--version" ]; then
  echo "gh version 2.105.0"
  exit 0
fi
if [ "$1" = "api" ] && [ "$2" = "--help" ]; then
  echo "  --paginate"
  echo "  --slurp"
  exit 0
fi
echo "unexpected gh invocation: $@" >&2
exit 1
"#,
        )
    }

    fn settings() -> PassSettings {
        PassSettings {
            loop_config: LoopConfig {
                interval_seconds: 30,
                tick_deadline_seconds: TICK,
                source_refresh_timeout_seconds: 30,
            },
            retention: RetentionConfig::default(),
            reconcile: Ok(ReconcileSettings {
                repositories: vec![config().host.repository.clone()],
                max_repositories_per_tick: 4,
                max_pulls_per_repository: 16,
            }),
            maintenance: MaintenanceConfig::default(),
            protected_paths: Vec::new(),
        }
    }

    fn submit(store: &SqliteStore, key: &str) -> (WorkId, ExecutionId) {
        let d = handle_command(
            store,
            &config(),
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
            work_id,
            effect: CommandEffect::WorkCreated { execution_id },
            ..
        } = d
        else {
            panic!("submit {key}: {d:?}")
        };
        (work_id.unwrap(), execution_id)
    }

    fn execution(store: &SqliteStore, id: &ExecutionId) -> Execution {
        store.transact(|tx| tx.execution(id)).unwrap().unwrap()
    }

    fn issue(number: u64) -> IssueRef {
        IssueRef {
            repository: config().host.repository.clone(),
            issue: IssueId::trusted(format!("issue-{number}")),
            display_number: Some(number),
        }
    }

    fn source(number: u64, revision: &str, digest: &str) -> SourceSnapshot {
        SourceSnapshot {
            issue: issue(number),
            source_revision: revision.into(),
            content_digest: digest.into(),
        }
    }

    fn config_with_issue_read() -> WorkloopConfig {
        let mut c = config();
        c.declared_capabilities.insert(HostCapability::IssueRead);
        c
    }

    fn submit_with_sources(
        store: &SqliteStore,
        key: &str,
        sources: Vec<SourceSnapshot>,
    ) -> (WorkId, ExecutionId) {
        let d = handle_command(
            store,
            &config_with_issue_read(),
            &CommandRequest {
                actor: Actor {
                    kind: ActorKind::Human,
                    external_id: "op".into(),
                },
                origin: Origin("cli".into()),
                idempotency_key: key.into(),
                body: CommandBody::Submit {
                    intent: format!("intent-{key}"),
                    sources,
                    constraints: vec![],
                    verification_argv: vec![],
                    verification_writable_paths: vec![],
                },
            },
            NOW,
        )
        .unwrap();
        let CommandDecision::Accepted {
            work_id,
            effect: CommandEffect::WorkCreated { execution_id },
            ..
        } = d
        else {
            panic!("submit {key}: {d:?}")
        };
        (work_id.unwrap(), execution_id)
    }

    fn fixture_bin() -> String {
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../target/debug/workloop-fixture-worker")
            .to_string_lossy()
            .into_owned()
    }

    fn tmp_root(tag: &str) -> std::path::PathBuf {
        let dir =
            std::env::temp_dir().join(format!("workloop-run-test-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// A unique per-call state root for pass-level tests: phase 1 now
    /// retains issue snapshot bodies under `<state_root>/bodies`, so a
    /// pass must never aim that at the process working directory.
    fn pass_state_root() -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "workloop-pass-{}-{:?}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn supervisor(mode: &str, root: std::path::PathBuf) -> Supervisor<PosixProcessControl> {
        // Contract launches are fixture-profile evidence: the
        // reference profile's bwrap boundary is proven by the
        // containment suite, not by these pass-level tests.
        Supervisor::new(
            PosixProcessControl,
            root,
            vec![fixture_bin(), mode.to_string()],
            config(),
        )
        .with_isolation_profile(
            workloop_core::worker::isolation_profile(
                workloop_core::worker::FIXTURE_ISOLATION_PROFILE_ID,
            )
            .unwrap(),
        )
    }

    /// One pass whose host adapter and (optional) supervisor are the
    /// caller's, so a test can steer source reads and inject crash
    /// boundaries between passes.
    fn run_supervised(
        store: &SqliteStore,
        settings: &PassSettings,
        host: &mut FixtureGithub,
        supervisor: Option<&Supervisor<PosixProcessControl>>,
        clock: &mut dyn FnMut() -> i64,
    ) -> TickReport {
        let state_root = pass_state_root();
        run_pass(
            &mut Pass {
                store,
                config: &config(),
                settings,
                supervisor,
                host,
                state_root: state_root.as_path(),
                schedule: &mut TickSchedule::default(),
            },
            None,
            clock,
            &|| false,
        )
    }

    fn run(
        store: &SqliteStore,
        settings: &PassSettings,
        scope: Option<&WorkId>,
        clock: &mut dyn FnMut() -> i64,
    ) -> TickReport {
        let mut host = FixtureGithub::new();
        let state_root = pass_state_root();
        run_pass(
            &mut Pass {
                store,
                config: &config(),
                settings,
                supervisor: None,
                host: &mut host,
                state_root: state_root.as_path(),
                schedule: &mut TickSchedule::default(),
            },
            scope,
            clock,
            &|| false,
        )
    }

    fn statuses(report: &TickReport) -> Vec<&str> {
        report.phases.iter().map(|p| p.status.as_str()).collect()
    }

    #[test]
    fn nine_phases_run_in_the_approved_order() {
        let store = SqliteStore::in_memory(2).unwrap();
        let settings = settings();
        let report = run(&store, &settings, None, &mut || NOW);
        let names: Vec<&str> = report.phases.iter().map(|p| p.phase.as_str()).collect();
        assert_eq!(names, PHASES.to_vec(), "all nine phases in order");
        assert!(
            report.phases.iter().all(|p| p.status == "completed"),
            "an empty installation completes every phase: {:?}",
            report.phases
        );
        assert!(!report.aborted);
        assert!(!report.deadline_exceeded);
        assert_eq!(report.schema_version, "1");
        assert_eq!(report.kind, "tick_report");
        assert_eq!(report.abort_reason(), None);
    }

    #[test]
    fn a_deadline_at_pass_start_defers_every_gated_phase() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (_w, execution_id) = submit(&store, "k-defer");
        let settings = settings();
        // Call 1 starts the pass; every later clock read is past the
        // deadline (NOW + TICK).
        let mut calls = 0u32;
        let report = run(&store, &settings, None, &mut || {
            calls += 1;
            if calls == 1 { NOW } else { NOW + TICK as i64 }
        });
        assert_eq!(
            statuses(&report),
            vec![
                "deferred",
                "deferred",
                "deferred",
                "deferred",
                "deferred",
                "completed",
                "deferred",
                "deferred",
                "completed",
            ],
            "gated phases defer; sweep and Attention still run"
        );
        assert!(report.deadline_exceeded);
        assert!(!report.aborted);
        assert!(
            report
                .phases
                .iter()
                .filter(|p| p.status == "deferred")
                .all(|p| p.reason.as_deref() == Some("tick.deadline"))
        );
        assert_eq!(
            execution(&store, &execution_id).state,
            ExecutionState::Queued,
            "a deadline never admits new work; the item waits for the next pass"
        );
    }

    /// Drive one pass with the deadline blown at the first gate, sharing
    /// the driver's scheduling state across passes the way the run loop
    /// does: `calls` restarts per pass so the first read is the pass
    /// start and every later read is past the deadline.
    fn run_blown_pass<'a>(
        store: &'a SqliteStore,
        settings: &'a PassSettings,
        schedule: &'a mut TickSchedule,
        host: &'a mut FixtureGithub,
        calls: &std::cell::Cell<u32>,
    ) -> TickReport {
        calls.set(0);
        let state_root = pass_state_root();
        run_pass(
            &mut Pass {
                store,
                config: &config(),
                settings,
                supervisor: None,
                host,
                state_root: state_root.as_path(),
                schedule,
            },
            None,
            &mut || {
                let c = calls.get() + 1;
                calls.set(c);
                if c == 1 { NOW } else { NOW + TICK as i64 }
            },
            &|| false,
        )
    }

    const DEFERRED_PASS: [&str; 9] = [
        "deferred",
        "deferred",
        "deferred",
        "deferred",
        "deferred",
        "completed",
        "deferred",
        "deferred",
        "completed",
    ];

    /// One pass driven by the caller's clock script, sharing the
    /// driver's scheduling state across passes the way the run loop
    /// does — for tests whose script is not `run_blown_pass`'s
    /// first-read-then-blown shape.
    fn run_scripted<'a>(
        store: &'a SqliteStore,
        settings: &'a PassSettings,
        schedule: &'a mut TickSchedule,
        host: &'a mut FixtureGithub,
        clock: &mut dyn FnMut() -> i64,
    ) -> TickReport {
        let state_root = pass_state_root();
        run_pass(
            &mut Pass {
                store,
                config: &config(),
                settings,
                supervisor: None,
                host,
                state_root: state_root.as_path(),
                schedule,
            },
            None,
            clock,
            &|| false,
        )
    }

    /// A durable `tick_report` carrying the given stall markers — the
    /// record the Attention stall derivation reads (#329). `scope`
    /// lets a test interleave a diagnostic pass's report, which the
    /// derivation must skip.
    fn append_stall_report(
        store: &SqliteStore,
        started: i64,
        stalls: &[&str],
        scope: Option<&str>,
    ) {
        let phases = PHASES
            .iter()
            .map(|name| PhaseReport::new(name, "completed"))
            .collect();
        let payload = serde_json::to_string(&TickReport {
            schema_version: "1".into(),
            kind: "tick_report".into(),
            scope: scope.map(str::to_string),
            started_unix_seconds: started,
            deadline_unix_seconds: started + TICK as i64,
            deadline_exceeded: true,
            aborted: false,
            stalls: stalls.iter().map(|s| s.to_string()).collect(),
            phases,
        })
        .unwrap();
        store.append_event("tick_report", &payload).unwrap();
    }

    /// A durable `tick_report` for a pass that aborted before a
    /// phase's gate — `skipped` entries from the failure down, the
    /// `stalls` list still carrying whatever the streak stood at when
    /// the report was written. The stall derivation must read it as
    /// non-evidence, never a fresh observation (#329 review).
    fn append_phased_stall_report(
        store: &SqliteStore,
        started: i64,
        statuses: &[&str; 9],
        stalls: &[&str],
    ) {
        let phases = PHASES
            .iter()
            .zip(statuses.iter())
            .map(|(name, status)| {
                let mut p = PhaseReport::new(name, status);
                if *status == "skipped" {
                    p.reason = Some("pass_aborted".into());
                }
                p
            })
            .collect();
        let payload = serde_json::to_string(&TickReport {
            schema_version: "1".into(),
            kind: "tick_report".into(),
            scope: None,
            started_unix_seconds: started,
            deadline_unix_seconds: started + TICK as i64,
            deadline_exceeded: false,
            aborted: true,
            stalls: stalls.iter().map(|s| s.to_string()).collect(),
            phases,
        })
        .unwrap();
        store.append_event("tick_report", &payload).unwrap();
    }

    /// #721: a phase deferred its bound's worth of passes in a row is
    /// guaranteed the next slot — the gate escalates it to a fresh
    /// bounded slice instead of deferring forever, and the streak then
    /// restarts so a still-overloaded pass defers again. #744 tightens
    /// the bound for `host_outbox` alone: produced work can never land
    /// while its intents wait, so it escalates after a single
    /// deferral rather than the general `STARVATION_BOUND`.
    #[test]
    fn starved_gated_phases_escalate_after_their_bounds() {
        let store = SqliteStore::in_memory(2).unwrap();
        let settings = settings();
        let mut schedule = TickSchedule::default();
        let mut host = FixtureGithub::new();
        let calls = std::cell::Cell::new(0u32);
        let report = run_blown_pass(&store, &settings, &mut schedule, &mut host, &calls);
        assert_eq!(
            statuses(&report),
            DEFERRED_PASS,
            "the first blown pass defers every gated phase: {:?}",
            report.phases
        );
        // host_outbox tolerates exactly one deferral: the next pass
        // escalates it while every other gated phase's streak is
        // still under the general bound.
        let mut outbox_escalated = DEFERRED_PASS;
        outbox_escalated[4] = "completed";
        let report = run_blown_pass(&store, &settings, &mut schedule, &mut host, &calls);
        assert_eq!(
            statuses(&report),
            outbox_escalated,
            "host_outbox escalates after a single deferral: {:?}",
            report.phases
        );
        // Its streak restarts: the next blown pass defers it again —
        // the guarantee is a bounded deferral, not a lifted deadline.
        let report = run_blown_pass(&store, &settings, &mut schedule, &mut host, &calls);
        assert_eq!(
            statuses(&report),
            DEFERRED_PASS,
            "host_outbox's streak restarts after escalation: {:?}",
            report.phases
        );
        // The general bound is reached: every remaining gated phase
        // escalates and runs — and host_outbox, one deferral deep
        // again, escalates on the same pass.
        let report = run_blown_pass(&store, &settings, &mut schedule, &mut host, &calls);
        assert!(
            report.phases.iter().all(|p| p.status != "deferred"),
            "the escalated pass runs every gated phase: {:?}",
            report.phases
        );
        assert!(
            report.deadline_exceeded,
            "an escalated pass still reports the overrun honestly: {:?}",
            report.phases
        );
        let report = run_blown_pass(&store, &settings, &mut schedule, &mut host, &calls);
        assert_eq!(
            statuses(&report),
            DEFERRED_PASS,
            "the streaks restart after escalation: {:?}",
            report.phases
        );
    }

    /// #329: a maintenance class's own sub-budget bounds its share of
    /// a pass — the source refresh drains items only inside its
    /// window, checkpoints the remainder as `deferred` under the
    /// class's own cut label (never masquerading as a gate deferral),
    /// and the next pass's fresh window drains the rest.
    #[test]
    fn a_maintenance_class_budget_cuts_and_the_next_window_resumes() {
        let store = SqliteStore::in_memory(8).unwrap();
        submit_with_sources(
            &store,
            "k-refresh-budget",
            (0..6).map(|n| source(100 + n, "rev-1", "d-1")).collect(),
        );
        let mut settings = settings();
        // Call 1 is the pass start and call 2 the gate read the class
        // window measures from, so the window closes at NOW + 5 while
        // item i is checked at NOW + 3 + i — a four-second window
        // admits exactly the first two items.
        settings.maintenance.source_refresh_seconds = 4;
        let mut t = NOW;
        let report = run(&store, &settings, None, &mut || {
            let v = t;
            t += 1;
            v
        });
        let refresh = &report.phases[0];
        assert_eq!(refresh.status, "completed");
        assert_eq!(
            refresh.processed, 2,
            "the window admitted two items: {refresh:?}"
        );
        assert_eq!(
            refresh.deferred.len(),
            4,
            "the remainder is named for the next pass: {refresh:?}"
        );
        assert_eq!(
            refresh.reason.as_deref(),
            Some("cut=maintenance.source_refresh"),
            "a class cut never masquerades as a gate deferral: {refresh:?}"
        );
        // The next pass's fresh window drains the remainder — a cut
        // item is checkpointed, never dropped.
        let report = run(&store, &settings, None, &mut || NOW);
        let refresh = &report.phases[0];
        assert_eq!(refresh.status, "completed");
        assert_eq!(refresh.processed, 6);
        assert!(refresh.deferred.is_empty(), "{refresh:?}");
    }

    /// #329's acceptance criterion: under a maximal maintenance
    /// backlog the bounded classes cut at their windows, but the
    /// never-sub-budgeted dispatch phases still run — the pass admits
    /// every queued item instead of letting maintenance consume the
    /// tick.
    #[test]
    fn maintenance_backlog_cannot_starve_ready_dispatch() {
        let store = SqliteStore::in_memory(8).unwrap();
        let (_w1, e1) = submit(&store, "k-dispatch-1");
        let (_w2, e2) = submit(&store, "k-dispatch-2");
        // The maintenance backlog: twelve declared sources the
        // refresh class can only partially drain under its window.
        submit_with_sources(
            &store,
            "k-refresh-backlog",
            (0..12).map(|n| source(200 + n, "rev-1", "d-1")).collect(),
        );
        let mut settings = settings();
        settings.maintenance.source_refresh_seconds = 4;
        // The coverage reconciler's one repository defers the moment
        // its one-second class window has elapsed.
        settings.maintenance.review_coverage_seconds = 1;
        let mut t = NOW;
        let report = run(&store, &settings, None, &mut || {
            let v = t;
            t += 1;
            v
        });
        // The maintenance classes were bounded, not absent: the
        // refresh cut at its window and the coverage scan deferred.
        let refresh = &report.phases[0];
        assert_eq!(refresh.deferred.len(), 10, "{refresh:?}");
        assert_eq!(
            refresh.reason.as_deref(),
            Some("cut=maintenance.source_refresh")
        );
        let coverage = &report.phases[1];
        assert_eq!(coverage.status, "completed");
        assert!(!coverage.deferred.is_empty(), "{coverage:?}");
        assert_eq!(
            coverage.reason.as_deref(),
            Some("cut=maintenance.review_coverage")
        );
        // The never-sub-budgeted dispatch phase still admitted every
        // ready item in the same pass.
        let dispatch = &report.phases[2];
        assert_eq!(dispatch.status, "completed");
        assert_eq!(
            dispatch.processed, 2,
            "ready dispatch is never starved by bounded maintenance: {dispatch:?}"
        );
        assert!(dispatch.deferred.is_empty(), "{dispatch:?}");
        assert_eq!(execution(&store, &e1).state, ExecutionState::Ready);
        assert_eq!(execution(&store, &e2).state, ExecutionState::Ready);
        // No phase deferred at a gate — nothing stands at a
        // starvation bound.
        assert!(report.stalls.is_empty(), "{report:?}");
    }

    /// A `cut=maintenance.*` label is honest attribution: a remainder
    /// the repository item bound produced — with the class window
    /// never reached — is still named for the next pass but carries
    /// no maintenance-cut reason.
    #[test]
    fn an_item_bound_deferral_carries_no_maintenance_cut() {
        let store = SqliteStore::in_memory(2).unwrap();
        let mut settings = settings();
        settings.reconcile = Ok(ReconcileSettings {
            repositories: (0..5)
                .map(|i| {
                    RepositoryRef::new(
                        config().host.repository.host.clone(),
                        RepositoryId::trusted(format!("repo-{i}")),
                    )
                })
                .collect(),
            max_repositories_per_tick: 4,
            max_pulls_per_repository: 16,
        });
        let report = run(&store, &settings, None, &mut || NOW);
        let coverage = &report.phases[1];
        assert_eq!(coverage.status, "completed");
        assert_eq!(
            coverage.deferred.len(),
            1,
            "the fifth repository is named for the next pass: {coverage:?}"
        );
        assert_eq!(
            coverage.reason, None,
            "an item-bound remainder never masquerades as a window cut: {coverage:?}"
        );
    }

    /// The same attribution holds for the outbox: a drain remainder
    /// the eight-item bound produced is named for the next pass and
    /// carries no maintenance-cut label — the class window never
    /// stopped it.
    #[test]
    fn an_outbox_item_bound_remainder_carries_no_maintenance_cut() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-outbox-item-bound");
        for i in 0..9 {
            insert_outbox_intent(
                &store,
                &w,
                push_intent(&format!("work/branch-{i}"), "head-1"),
                HostActionStatus::Pending,
            );
        }
        let settings = settings();
        let report = run(&store, &settings, None, &mut || NOW);
        let outbox = &report.phases[4];
        assert_eq!(outbox.phase, "host_outbox");
        assert_eq!(outbox.status, "completed");
        assert_eq!(
            outbox.deferred.len(),
            1,
            "the ninth intent defers to the next pass: {outbox:?}"
        );
        let reason = outbox.reason.as_deref().unwrap_or_default();
        assert!(
            !reason.contains("cut="),
            "the item-bound remainder is not a window cut: {outbox:?}"
        );
    }

    /// #329: an escalated slot is exempt from the class sub-budget —
    /// re-bounding it would re-starve the phase the starvation bound
    /// just guaranteed. The same one-second window that cuts the
    /// refresh before its first item on an ordinary pass leaves the
    /// escalated pass's whole slot to the backlog.
    #[test]
    fn an_escalated_slot_is_exempt_from_the_class_budget() {
        let store = SqliteStore::in_memory(8).unwrap();
        submit_with_sources(
            &store,
            "k-refresh-escalated",
            (0..6).map(|n| source(300 + n, "rev-1", "d-1")).collect(),
        );
        let mut settings = settings();
        settings.maintenance.source_refresh_seconds = 1;
        let mut host = FixtureGithub::new();
        let mut schedule = TickSchedule::default();
        // An ordinary pass: the one-second class window closes before
        // the refresh runs — every item defers under the class label.
        let mut calls = 0u32;
        let report = run_scripted(&store, &settings, &mut schedule, &mut host, &mut || {
            calls += 1;
            if calls <= 2 { NOW } else { NOW + 5 }
        });
        let refresh = &report.phases[0];
        assert_eq!(refresh.processed, 0);
        assert_eq!(refresh.deferred.len(), 6, "{refresh:?}");
        assert_eq!(
            refresh.reason.as_deref(),
            Some("cut=maintenance.source_refresh")
        );
        // Gate deferrals stand the refresh's streak at its bound.
        let blown = std::cell::Cell::new(0u32);
        for _ in 0..STARVATION_BOUND {
            run_blown_pass(&store, &settings, &mut schedule, &mut host, &blown);
        }
        // The escalated pass: the gate grants a fresh tick slice
        // measured from now; the reads inside it land past where the
        // class window would have closed but inside the slot — the
        // whole backlog drains because the slot is exempt.
        let mut calls = 0u32;
        let report = run_scripted(&store, &settings, &mut schedule, &mut host, &mut || {
            calls += 1;
            match calls {
                1 => NOW,
                2 => NOW + TICK as i64,
                _ => NOW + TICK as i64 + 30,
            }
        });
        let refresh = &report.phases[0];
        assert_eq!(refresh.status, "completed");
        assert_eq!(
            refresh.processed, 6,
            "the escalated slot is not re-bounded: {refresh:?}"
        );
        assert!(refresh.deferred.is_empty(), "{refresh:?}");
    }

    /// #329: the durable stall marker — the report names every gated
    /// phase whose `tick.deadline` deferral streak stands at its
    /// starvation bound when the report is written, in phase order.
    /// The bound's own escalation resolves the condition next pass;
    /// the marker names a stall in progress, not a failure.
    #[test]
    fn the_tick_report_marks_stalled_phases_at_their_bounds() {
        let store = SqliteStore::in_memory(2).unwrap();
        let settings = settings();
        let mut schedule = TickSchedule::default();
        let mut host = FixtureGithub::new();
        let calls = std::cell::Cell::new(0u32);
        // host_outbox's own bound (#744) is one deferral: the first
        // blown pass already marks it.
        let report = run_blown_pass(&store, &settings, &mut schedule, &mut host, &calls);
        assert_eq!(report.stalls, vec!["host_outbox"]);
        // Its bound escalates it next pass, so the second blown
        // report marks nothing — the other streaks are still open but
        // under the general bound.
        let report = run_blown_pass(&store, &settings, &mut schedule, &mut host, &calls);
        assert!(report.stalls.is_empty(), "{report:?}");
        // The third blown pass stands every gated streak at its
        // bound: host_outbox one deferral deep again, the rest at
        // STARVATION_BOUND.
        let report = run_blown_pass(&store, &settings, &mut schedule, &mut host, &calls);
        assert_eq!(
            report.stalls,
            vec![
                "source_refresh",
                "review_coverage",
                "dispatch_admission",
                "in_flight_supervision",
                "host_outbox",
                "recovery_scheduling",
                "retention_sweep",
            ],
            "{report:?}"
        );
        // The escalated pass clears every streak — no marker.
        let report = run_blown_pass(&store, &settings, &mut schedule, &mut host, &calls);
        assert!(report.stalls.is_empty(), "{report:?}");
    }

    /// #329's full-skip escalation: a `dispatch_admission` streak at
    /// its starvation bound is a first-class stall — the durable
    /// report carries the marker and the next Attention derivation
    /// surfaces an actionable, acknowledgeable unbound item. A lone
    /// deferral stays informational; a later unscoped report without
    /// the marker closes the signal; a scoped report never closes it.
    #[test]
    fn a_stalled_dispatch_pass_escalates_to_attention() {
        let store = SqliteStore::in_memory(2).unwrap();
        let settings = settings();
        let mut schedule = TickSchedule::default();
        let mut host = FixtureGithub::new();
        let calls = std::cell::Cell::new(0u32);
        let attention = |store: &SqliteStore| match store
            .transact(|tx| projection::attention(tx, None, NOW))
            .unwrap()
        {
            QueryResult::Found { value, .. } => value,
            other => panic!("attention must resolve: {other:?}"),
        };

        // One blown pass: host_outbox is at its bound but dispatch's
        // streak is still informational — no stall item.
        let report = run_blown_pass(&store, &settings, &mut schedule, &mut host, &calls);
        store
            .append_event("tick_report", &serde_json::to_string(&report).unwrap())
            .unwrap();
        assert!(
            attention(&store)
                .iter()
                .all(|v| v.reason != "dispatch_starved"),
            "a lone deferral stays informational"
        );
        for _ in 0..STARVATION_BOUND - 1 {
            let report = run_blown_pass(&store, &settings, &mut schedule, &mut host, &calls);
            store
                .append_event("tick_report", &serde_json::to_string(&report).unwrap())
                .unwrap();
        }
        // The newest unscoped report names the stalled phase.
        let views = attention(&store);
        let stall = views
            .iter()
            .find(|v| v.reason == "dispatch_starved")
            .expect("the stalled pass surfaces as Attention");
        assert!(stall.work_id.is_none());
        assert_eq!(stall.next_actor, "operator");
        // A scoped report interleaved between the driver's passes
        // neither opens nor closes the signal.
        append_stall_report(&store, NOW + 1, &[], Some("w-scoped"));
        assert!(
            attention(&store)
                .iter()
                .any(|v| v.reason == "dispatch_starved"),
            "a scoped report does not close the signal"
        );
        // The item is acknowledgeable under its own scope — the same
        // derivable-only rule the arm-drop ack applies.
        let d = handle_command(
            &store,
            &config(),
            &CommandRequest {
                actor: Actor {
                    kind: ActorKind::Human,
                    external_id: "op".into(),
                },
                origin: Origin("cli".into()),
                idempotency_key: "k-ack-stall".into(),
                body: CommandBody::Acknowledge {
                    work_id: None,
                    expected_work_version: None,
                    attention_id: stall.attention_id.clone(),
                },
            },
            NOW,
        )
        .unwrap();
        assert!(matches!(d, CommandDecision::Accepted { .. }), "{d:?}");
        assert!(
            attention(&store)
                .iter()
                .all(|v| v.reason != "dispatch_starved"),
            "the acknowledged item is filtered"
        );
        // A resolved-and-restalled condition resurfaces under a fresh
        // id anchored to the new stalled pass — the earlier ack does
        // not hide it.
        append_stall_report(&store, NOW + 5000, &["dispatch_admission"], None);
        let views = attention(&store);
        let restalled = views
            .iter()
            .find(|v| v.reason == "dispatch_starved")
            .expect("a fresh stall episode resurfaces");
        assert_ne!(restalled.attention_id, stall.attention_id);
        // A later unscoped report without the marker closes the
        // signal.
        append_stall_report(&store, NOW + 6000, &[], None);
        assert!(
            attention(&store)
                .iter()
                .all(|v| v.reason != "dispatch_starved"),
            "a clean unscoped report closes the signal"
        );
    }

    /// #329 review: scoped diagnostic reports interleave with the
    /// driver's passes in the same event log. However many land after
    /// the deciding report, they can never push the newest unscoped
    /// report out of the derivation's view — the scan's bound counts
    /// unscoped reports only, so the signal stays open until a later
    /// unscoped report resolves it.
    #[test]
    fn scoped_reports_cannot_displace_the_stall_deciding_report() {
        let store = SqliteStore::in_memory(2).unwrap();
        let attention = |store: &SqliteStore| match store
            .transact(|tx| projection::attention(tx, None, NOW))
            .unwrap()
        {
            QueryResult::Found { value, .. } => value,
            other => panic!("attention must resolve: {other:?}"),
        };

        // The stall-marked unscoped report opens the signal.
        append_stall_report(&store, NOW, &["dispatch_admission"], None);
        assert!(
            attention(&store)
                .iter()
                .any(|v| v.reason == "dispatch_starved"),
            "the stalled unscoped report opens the signal"
        );
        // Well past the scan bound's 32, a flood of scoped reports
        // neither closes the signal nor hides the deciding report.
        for index in 0..48i64 {
            append_stall_report(&store, NOW + 1 + index, &[], Some("w-scoped"));
        }
        assert!(
            attention(&store)
                .iter()
                .any(|v| v.reason == "dispatch_starved"),
            "scoped reports can never close the signal"
        );
        // A later unscoped report without the marker still closes it.
        append_stall_report(&store, NOW + 9000, &[], None);
        assert!(
            attention(&store)
                .iter()
                .all(|v| v.reason != "dispatch_starved"),
            "a clean unscoped report closes the signal"
        );
    }

    /// #329 review: a report whose pass never reached
    /// `dispatch_admission`'s gate — every entry from the failure down
    /// is `skipped` — carries no evidence either way. Its `stalls`
    /// list is the streak's carried-over state, not a fresh
    /// observation, so it neither re-anchors the open signal at its
    /// own start nor closes it; the next gate-evaluated report decides.
    #[test]
    fn a_pre_gate_skipped_report_carries_no_stall_evidence() {
        let store = SqliteStore::in_memory(2).unwrap();
        let attention = |store: &SqliteStore| match store
            .transact(|tx| projection::attention(tx, None, NOW))
            .unwrap()
        {
            QueryResult::Found { value, .. } => value,
            other => panic!("attention must resolve: {other:?}"),
        };

        // The bound-hit pass opens the signal.
        append_stall_report(&store, NOW, &["dispatch_admission"], None);
        let opened = attention(&store)
            .into_iter()
            .find(|v| v.reason == "dispatch_starved")
            .expect("the stalled report opens the signal");

        // A pass that aborted before the gate still persists a
        // marker — the at-bound streak is state at write time, not an
        // observation. It cannot re-anchor the episode at its own
        // (later) start.
        let mut aborted: [&str; 9] = ["skipped"; 9];
        aborted[0] = "completed";
        aborted[1] = "failed";
        append_phased_stall_report(&store, NOW + 5, &aborted, &["dispatch_admission"]);
        let views = attention(&store);
        let stall = views
            .iter()
            .find(|v| v.reason == "dispatch_starved")
            .expect("a non-evidence report cannot close the signal either");
        assert_eq!(
            stall.attention_id, opened.attention_id,
            "the carried-over marker cannot re-anchor the episode"
        );

        // Nor does a marker-less pre-gate report close the signal.
        append_phased_stall_report(&store, NOW + 6, &aborted, &[]);
        assert!(
            attention(&store)
                .iter()
                .any(|v| v.reason == "dispatch_starved"),
            "non-evidence counts neither toward opening nor closing"
        );

        // The next gate-evaluated report resolves the signal.
        append_stall_report(&store, NOW + 9000, &[], None);
        assert!(
            attention(&store)
                .iter()
                .all(|v| v.reason != "dispatch_starved"),
            "a clean gate-evaluated report closes the signal"
        );
    }

    /// #329 review: the derivation's bounded scan counts evidence,
    /// not rows. However many pre-gate-skipped unscoped reports land
    /// after the deciding report, they can never push it out of the
    /// scan's view — the same displacement rule the R4 seam already
    /// gives scoped reports — so the signal stays open until a later
    /// gate-evaluated report resolves it.
    #[test]
    fn pre_gate_skipped_reports_cannot_displace_the_stall_deciding_report() {
        let store = SqliteStore::in_memory(2).unwrap();
        let attention = |store: &SqliteStore| match store
            .transact(|tx| projection::attention(tx, None, NOW))
            .unwrap()
        {
            QueryResult::Found { value, .. } => value,
            other => panic!("attention must resolve: {other:?}"),
        };

        // The stall-marked unscoped report opens the signal.
        append_stall_report(&store, NOW, &["dispatch_admission"], None);
        let opened = attention(&store)
            .into_iter()
            .find(|v| v.reason == "dispatch_starved")
            .expect("the stalled unscoped report opens the signal");

        // Well past the scan bound's 32, a flood of unscoped reports
        // that never reached `dispatch_admission`'s gate neither
        // closes the signal nor pushes the deciding report out of
        // the derivation's view.
        let mut aborted: [&str; 9] = ["skipped"; 9];
        aborted[0] = "completed";
        aborted[1] = "failed";
        for index in 0..48i64 {
            append_phased_stall_report(&store, NOW + 1 + index, &aborted, &[]);
        }
        let views = attention(&store);
        let stall = views
            .iter()
            .find(|v| v.reason == "dispatch_starved")
            .expect("non-evidence reports can never displace the deciding report");
        assert_eq!(
            stall.attention_id, opened.attention_id,
            "the open episode keeps its original anchor"
        );

        // A later gate-evaluated report without the marker still
        // closes it.
        append_stall_report(&store, NOW + 9000, &[], None);
        assert!(
            attention(&store)
                .iter()
                .all(|v| v.reason != "dispatch_starved"),
            "a clean gate-evaluated report closes the signal"
        );
    }

    /// A `tick_report` written before the `stalls` marker existed
    /// still loads: the absent field defaults empty — the report
    /// feeds the resumed deferral streaks exactly as before and
    /// carries no stall signal.
    #[test]
    fn a_pre_stalls_tick_report_still_loads() {
        let store = SqliteStore::in_memory(2).unwrap();
        let phases = PHASES
            .iter()
            .enumerate()
            .map(|(i, name)| {
                let mut p = PhaseReport::new(name, DEFERRED_PASS[i]);
                if DEFERRED_PASS[i] == "deferred" {
                    p.reason = Some("tick.deadline".into());
                }
                p
            })
            .collect();
        let mut payload = serde_json::to_value(&TickReport {
            schema_version: "1".into(),
            kind: "tick_report".into(),
            scope: None,
            started_unix_seconds: NOW,
            deadline_unix_seconds: NOW + TICK as i64,
            deadline_exceeded: true,
            aborted: false,
            stalls: vec!["dispatch_admission".into()],
            phases,
        })
        .unwrap();
        // The pre-#329 wire shape: no `stalls` key at all.
        payload.as_object_mut().unwrap().remove("stalls");
        let report: TickReport = serde_json::from_value(payload.clone()).unwrap();
        assert!(report.stalls.is_empty(), "an absent marker reads as none");
        store
            .append_event("tick_report", &payload.to_string())
            .unwrap();
        // The legacy record still feeds the resumed streaks — a
        // restarted lane counts the deferral it recorded.
        let resumed = TickSchedule::resumed(&store).unwrap();
        assert_eq!(resumed.deferrals[2], 1);
        // And the stall derivation reads the same shape: no marker,
        // no signal.
        let views = match store
            .transact(|tx| projection::attention(tx, None, NOW))
            .unwrap()
        {
            QueryResult::Found { value, .. } => value,
            other => panic!("{other:?}"),
        };
        assert!(views.iter().all(|v| v.reason != "dispatch_starved"));
    }

    /// #329: the retention sweep's own class window composes with the
    /// gate slot — an exhausted window stops the sweep between
    /// deletions and the phase report names the class's cut, never
    /// the gate's.
    #[test]
    fn the_retention_sweep_reports_its_class_window_cut() {
        let store = SqliteStore::in_memory(8).unwrap();
        let mut settings = settings();
        // The window admits exactly the first candidate: the gate's
        // clock read anchors the class window and each later read —
        // the sweep start, then one per candidate — advances a second.
        settings.maintenance.retention_sweep_seconds = 3;
        let state_root = pass_state_root();
        for n in 0..3 {
            let rel = format!("bodies/cut-{n}");
            let file = state_root.join(&rel);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(&file, b"body").unwrap();
            store
                .register_body(&workloop_store::retention::CatalogBody {
                    body_id: format!("cut-{n}"),
                    category: "cas".into(),
                    path: rel,
                    bytes: 8,
                    registered_unix_seconds: NOW - 100,
                    eligible_after_unix_seconds: Some(NOW - 10),
                    pinned: false,
                })
                .unwrap();
        }
        let mut host = FixtureGithub::new();
        let mut t = NOW;
        let report = run_pass(
            &mut Pass {
                store: &store,
                config: &config(),
                settings: &settings,
                supervisor: None,
                host: &mut host,
                state_root: state_root.as_path(),
                schedule: &mut TickSchedule::default(),
            },
            None,
            &mut || {
                let v = t;
                t += 1;
                v
            },
            &|| false,
        );
        let retention = &report.phases[7];
        assert_eq!(retention.status, "completed");
        let reason = retention.reason.as_deref().unwrap_or("");
        assert!(
            reason.contains("cut=maintenance.retention_sweep"),
            "the sweep names its own window's cut: {reason}"
        );
        assert!(reason.contains("eligible_remaining=2"), "{reason}");
        let _ = std::fs::remove_dir_all(&state_root);
    }

    /// #744's load-scale evidence: with an outstanding intent every
    /// pass and the deadline blown at the first gate, `host_outbox`
    /// never reports `deferred`/`tick.deadline` twice in a row — the
    /// alternating escalate/defer pattern drains the backlog a bounded
    /// slice at a time.
    #[test]
    fn host_outbox_never_defers_two_consecutive_passes_with_outstanding_items() {
        let store = SqliteStore::in_memory(8).unwrap();
        let (w, _e) = submit(&store, "k-outbox-streak");
        let settings = settings();
        let mut schedule = TickSchedule::default();
        let mut host = FixtureGithub::new();
        let calls = std::cell::Cell::new(0u32);
        let mut streak = 0u32;
        let mut seeded = 0u32;
        let mut applied = 0usize;
        for pass in 0..8 {
            // Keep at least one intent outstanding: the criterion binds
            // only while the outbox owes the pass real work.
            let outstanding = store
                .transact(|tx| tx.action_intents())
                .unwrap()
                .iter()
                .any(|i| matches!(i.status, HostActionStatus::Pending));
            if !outstanding {
                seeded += 1;
                insert_outbox_intent(
                    &store,
                    &w,
                    push_intent(&format!("work/streak-{seeded}"), "head-1"),
                    HostActionStatus::Pending,
                );
            }
            let report = run_blown_pass(&store, &settings, &mut schedule, &mut host, &calls);
            let outbox = &report.phases[4];
            assert_eq!(outbox.phase, "host_outbox");
            if outbox.status == "deferred" {
                streak += 1;
                assert_eq!(
                    outbox.reason.as_deref(),
                    Some("tick.deadline"),
                    "the deferral is the deadline, not another reason: {outbox:?}"
                );
                assert!(
                    streak < 2,
                    "host_outbox deferred {streak} passes in a row with outstanding items at pass {pass}: {:?}",
                    report.phases
                );
            } else {
                streak = 0;
            }
            applied = store
                .transact(|tx| tx.action_intents())
                .unwrap()
                .iter()
                .filter(|i| i.status == HostActionStatus::Applied)
                .count();
        }
        assert!(
            applied >= 2,
            "the escalated slots drained work between deferrals: {applied} applied"
        );
    }

    /// The escalated slot is a real bounded slice, not a 0-item pass:
    /// a pending host intent deferred past the deadline every pass is
    /// applied when the outbox phase escalates — the wedge that parked
    /// produced work in `waiting|reconciliation` drains.
    #[test]
    fn an_escalated_host_outbox_applies_deferred_intents() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-escalated-outbox");
        let action_id = insert_outbox_intent(
            &store,
            &w,
            push_intent("work/escalated", "head-1"),
            HostActionStatus::Pending,
        );
        let settings = settings();
        let mut schedule = TickSchedule::default();
        let mut host = FixtureGithub::new();
        let calls = std::cell::Cell::new(0u32);
        for _ in 0..OUTBOX_STARVATION_BOUND {
            run_blown_pass(&store, &settings, &mut schedule, &mut host, &calls);
        }
        assert_eq!(
            store.transact(|tx| tx.action_intents()).unwrap()[0].status,
            HostActionStatus::Pending,
            "starved passes never attempted the intent"
        );
        let report = run_blown_pass(&store, &settings, &mut schedule, &mut host, &calls);
        let outbox = &report.phases[4];
        assert_eq!(outbox.phase, "host_outbox");
        assert_eq!(outbox.status, "completed");
        assert!(
            outbox.processed > 0,
            "the escalated drain attempted the intent: {outbox:?}"
        );
        assert!(
            outbox.deferred.is_empty(),
            "the deferred intent was reached: {outbox:?}"
        );
        let intents = store.transact(|tx| tx.action_intents()).unwrap();
        assert_eq!(intents.len(), 1);
        assert_eq!(
            intents[0].status,
            HostActionStatus::Applied,
            "intent {action_id} applied on the escalated pass: {:?}",
            intents[0].status
        );
    }

    /// #721: the Attention scan is amortised — at most
    /// `ATTENTION_WORKS_PER_TICK` Works derive per pass, rotating
    /// least-recently-serviced, and the unscanned remainder is named in
    /// `deferred` so no leading set can starve the tail.
    #[test]
    fn the_attention_scan_is_bounded_and_rotates() {
        let store = SqliteStore::in_memory(2).unwrap();
        workloop_core::work::set_intake_settings(
            &store,
            workloop_core::store::IntakeSettingsRecord {
                settings_revision: "test".into(),
                pending_queue_limit: 64,
                recorded_seq: 1,
            },
            None,
        )
        .unwrap();
        let total = ATTENTION_WORKS_PER_TICK + 4;
        let mut works = Vec::new();
        for n in 0..total {
            works.push(submit(&store, &format!("k-att-{n}")).0);
        }
        let settings = settings();
        let mut schedule = TickSchedule::default();
        let mut host = FixtureGithub::new();
        let mut covered: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut last_deferred: Vec<String> = Vec::new();
        for pass in 0..2 {
            let state_root = pass_state_root();
            let report = run_pass(
                &mut Pass {
                    store: &store,
                    config: &config(),
                    settings: &settings,
                    supervisor: None,
                    host: &mut host,
                    state_root: state_root.as_path(),
                    schedule: &mut schedule,
                },
                None,
                &mut || NOW,
                &|| false,
            );
            let attention = &report.phases[8];
            assert_eq!(attention.phase, "attention_derivation");
            assert_eq!(attention.status, "completed");
            assert_eq!(
                attention.deferred.len(),
                total - ATTENTION_WORKS_PER_TICK,
                "the unscanned remainder is named: {attention:?}"
            );
            assert_eq!(
                attention.reason.as_deref(),
                Some(
                    format!(
                        "works_scanned={ATTENTION_WORKS_PER_TICK}/{total} deferred={} retired=0/0",
                        total - ATTENTION_WORKS_PER_TICK
                    )
                    .as_str()
                )
            );
            // The remainder is named in service order: its first
            // entry is the next window's resume anchor.
            assert_eq!(
                attention.deferred.first(),
                Some(&works[schedule.attention_cursor].0),
                "the deferred head anchors the next window: {attention:?}"
            );
            if pass == 1 {
                assert_ne!(
                    attention.deferred, last_deferred,
                    "the second pass rotates the deferred remainder"
                );
            }
            last_deferred = attention.deferred.clone();
            let scanned: std::collections::HashSet<String> = works
                .iter()
                .map(|w| w.0.clone())
                .filter(|id| !attention.deferred.contains(id))
                .collect();
            assert_eq!(
                scanned.len(),
                ATTENTION_WORKS_PER_TICK,
                "the per-pass bound holds: {attention:?}"
            );
            covered.extend(scanned);
        }
        assert_eq!(
            covered.len(),
            total,
            "ceil(total/bound) passes cover every Work"
        );
    }

    /// #806: the attention pass is the reconciler's ownership point —
    /// versions the scan proves superseded retire durably through the
    /// ordinary ack effect inside the same transaction, under the
    /// reconciler's machine actor.
    #[test]
    fn the_attention_pass_retires_superseded_versions() {
        let store = SqliteStore::in_memory(2).unwrap();
        workloop_core::work::set_intake_settings(
            &store,
            workloop_core::store::IntakeSettingsRecord {
                settings_revision: "test".into(),
                pending_queue_limit: 64,
                recorded_seq: 1,
            },
            None,
        )
        .unwrap();
        let (work, eid) = submit(&store, "k-retire");
        // A bound arm drop's durable record, then the Execution's
        // outcome is decided — the re-arm decision is no longer owed.
        store
            .transact(|tx| {
                let seq = tx.alloc_seq()?;
                tx.apply(&Effect::InsertRecoveryDecision {
                    decision: RecoveryDecision {
                        id: "rd-retire".into(),
                        work_id: work.clone(),
                        execution_id: Some(eid.clone()),
                        classification: "review_arm_dropped:arm_bound".into(),
                        signature: None,
                        prerequisites: vec![],
                        detail: "review arm a-1 dropped: arm_bound".into(),
                        usage_after: serde_json::to_value(WorkUsage::new(&work))
                            .unwrap_or_default(),
                        seq,
                    },
                })
            })
            .unwrap();
        store
            .transact(|tx| {
                let seq = tx.alloc_seq()?;
                let mut e = tx.execution(&eid)?.unwrap();
                e.state = ExecutionState::Succeeded;
                e.terminal_code = Some("succeeded".into());
                e.outcome = Some(Outcome {
                    state: ExecutionState::Succeeded,
                    code: Some("succeeded".into()),
                    detail: None,
                    evidence_refs: vec![],
                    recorded_seq: seq,
                });
                tx.apply(&Effect::UpdateExecution {
                    execution: e,
                    expected_state: ExecutionState::Queued,
                })
            })
            .unwrap();

        let settings = settings();
        let mut schedule = TickSchedule::default();
        let mut host = FixtureGithub::new();
        let state_root = pass_state_root();
        let report = run_pass(
            &mut Pass {
                store: &store,
                config: &config(),
                settings: &settings,
                supervisor: None,
                host: &mut host,
                state_root: state_root.as_path(),
                schedule: &mut schedule,
            },
            None,
            &mut || NOW,
            &|| false,
        );
        let attention = &report.phases[8];
        assert_eq!(attention.status, "completed");
        assert_eq!(
            attention.reason.as_deref(),
            Some("works_scanned=1/1 deferred=0 retired=1/1"),
            "the pass retires the superseded version: {attention:?}"
        );
        // The retirement is a durable `attention_acks` row under the
        // reconciler's actor, and the actionable surface is empty.
        let acks = store.transact(|tx| tx.attention_acks(&work)).unwrap();
        assert_eq!(acks.len(), 1, "one retirement row: {acks:?}");
        let scan = store
            .transact(|tx| {
                projection::attention_bounded(tx, None, NOW, usize::MAX, 0, &mut || NOW, None)
            })
            .unwrap();
        let projection::QueryResult::Found { value, .. } = scan else {
            panic!("the scan resolves")
        };
        assert!(value.views.is_empty() && value.superseded.is_empty());
    }

    /// Shadow review of #806: a fresh `review_arm_dropped` recorded
    /// after the Work already succeeded is a new obligation. The
    /// attention pass must surface it and retire nothing (retired=0/0),
    /// never auto-ack it as `work_terminal`.
    #[test]
    fn a_fresh_arm_drop_after_a_terminal_work_surfaces_and_is_not_retired() {
        let store = SqliteStore::in_memory(2).unwrap();
        workloop_core::work::set_intake_settings(
            &store,
            workloop_core::store::IntakeSettingsRecord {
                settings_revision: "test".into(),
                pending_queue_limit: 64,
                recorded_seq: 1,
            },
            None,
        )
        .unwrap();
        let (work, eid) = submit(&store, "k-fresh-after-terminal");
        store
            .transact(|tx| {
                let seq = tx.alloc_seq()?;
                let mut e = tx.execution(&eid)?.unwrap();
                e.state = ExecutionState::Succeeded;
                e.terminal_code = Some("succeeded".into());
                e.outcome = Some(Outcome {
                    state: ExecutionState::Succeeded,
                    code: Some("succeeded".into()),
                    detail: None,
                    evidence_refs: vec![],
                    recorded_seq: seq,
                });
                tx.apply(&Effect::UpdateExecution {
                    execution: e,
                    expected_state: ExecutionState::Queued,
                })
            })
            .unwrap();
        store
            .transact(|tx| {
                let seq = tx.alloc_seq()?;
                tx.apply(&Effect::InsertRecoveryDecision {
                    decision: RecoveryDecision {
                        id: "rd-fresh-after-terminal".into(),
                        work_id: work.clone(),
                        execution_id: Some(eid.clone()),
                        classification: "review_arm_dropped:arm_bound".into(),
                        signature: None,
                        prerequisites: vec![],
                        detail: "review arm a-1 dropped: arm_bound".into(),
                        usage_after: serde_json::to_value(WorkUsage::new(&work))
                            .unwrap_or_default(),
                        seq,
                    },
                })
            })
            .unwrap();

        let settings = settings();
        let mut schedule = TickSchedule::default();
        let mut host = FixtureGithub::new();
        let state_root = pass_state_root();
        let report = run_pass(
            &mut Pass {
                store: &store,
                config: &config(),
                settings: &settings,
                supervisor: None,
                host: &mut host,
                state_root: state_root.as_path(),
                schedule: &mut schedule,
            },
            None,
            &mut || NOW,
            &|| false,
        );
        let attention = &report.phases[8];
        assert_eq!(
            attention.reason.as_deref(),
            Some("works_scanned=1/1 deferred=0 retired=0/0"),
            "a fresh post-terminal drop is not retired: {attention:?}"
        );
        let acks = store.transact(|tx| tx.attention_acks(&work)).unwrap();
        assert!(
            acks.is_empty(),
            "the reconciler must not auto-ack a fresh drop: {acks:?}"
        );
        let views = store
            .transact(|tx| projection::attention(tx, Some(&work), NOW))
            .unwrap();
        let projection::QueryResult::Found { value, .. } = views else {
            panic!("attention resolves")
        };
        assert!(
            value.iter().any(|v| v.reason == "review_arm_dropped"),
            "the fresh drop surfaces in the actionable Attention: {value:?}"
        );
        let scan = store
            .transact(|tx| {
                projection::attention_bounded(tx, None, NOW, usize::MAX, 0, &mut || NOW, None)
            })
            .unwrap();
        let projection::QueryResult::Found { value, .. } = scan else {
            panic!("the scan resolves")
        };
        assert!(
            value.superseded.iter().all(|s| s.scope != work),
            "the fresh drop is not in the reconciler's superseded set: {:?}",
            value.superseded
        );
    }

    /// Shadow review of #806: a superseded batch rotates round-robin
    /// across every bound Work scope and the shared unbound pool, so a
    /// deep backlog on one scope cannot monopolize the per-pass budget
    /// and starve another scope or the unbound dropped-arm records.
    #[test]
    fn retirement_batch_rotates_across_bound_scopes_and_unbound_pool() {
        let entry = |scope: &str, bound: bool, id: &str| projection::SupersededAttention {
            scope: WorkId(scope.into()),
            attention_id: format!("att:{scope}:{id}"),
            superseded: projection::AttentionSupersession::WorkTerminal,
            bound,
        };
        let mut superseded = Vec::new();
        for i in 0..10 {
            superseded.push(entry("w-1", true, &format!("w1-{i}")));
            superseded.push(entry("w-2", true, &format!("w2-{i}")));
            superseded.push(entry(&format!("arm-{i}"), false, &format!("arm-{i}")));
        }
        let (batch, offset) = retirement_batch(&superseded, 6, 0);
        assert_eq!(batch.len(), 6);
        assert_eq!(offset, 0);
        let w1 = batch
            .iter()
            .filter(|s| s.bound && s.scope == WorkId("w-1".into()))
            .count();
        let w2 = batch
            .iter()
            .filter(|s| s.bound && s.scope == WorkId("w-2".into()))
            .count();
        let unbound = batch.iter().filter(|s| !s.bound).count();
        assert_eq!(
            (w1, w2, unbound),
            (2, 2, 2),
            "round-robin gives every active scope and the unbound pool a share: {batch:?}"
        );
    }

    /// Shadow review of #806: when more active groups compete than a
    /// tighter budget can address, the durable group-rotation offset
    /// serves every group (including the unbound pool) on subsequent
    /// passes instead of waiting for earlier groups to drain.
    #[test]
    fn retirement_batch_rotates_overflow_groups_without_starvation() {
        let entry = |scope: &str, bound: bool, id: &str| projection::SupersededAttention {
            scope: WorkId(scope.into()),
            attention_id: format!("att:{scope}:{id}"),
            superseded: projection::AttentionSupersession::WorkTerminal,
            bound,
        };
        let mut superseded = Vec::new();
        for scope in ["w-1", "w-2", "w-3", "w-4"] {
            for n in 0..2 {
                superseded.push(entry(scope, true, &format!("{scope}-{n}")));
            }
        }
        superseded.push(entry("arm-a", false, "arm-a-0"));
        superseded.push(entry("arm-b", false, "arm-b-0"));

        let (first, offset) = retirement_batch(&superseded, 3, 0);
        assert_eq!(first.len(), 3);
        assert_ne!(offset, 0, "the group rotation advances for the next pass");
        let retired: std::collections::BTreeSet<String> =
            first.iter().map(|s| s.attention_id.clone()).collect();
        let remaining: Vec<projection::SupersededAttention> = superseded
            .iter()
            .filter(|s| !retired.contains(&s.attention_id))
            .cloned()
            .collect();
        let (second, _) = retirement_batch(&remaining, 3, offset);
        assert_eq!(second.len(), 3);
        assert!(
            second.iter().any(|s| !s.bound),
            "the unbound pool gets a turn on the rotated pass: {second:?}"
        );
        assert!(
            second
                .iter()
                .any(|s| !first.iter().any(|f| f.bound && f.scope == s.scope)),
            "a bound scope that got no turn on the first pass is served next: {second:?}"
        );
    }

    /// Shadow review of #806: a budget of one still alternates turns
    /// between the unbound pool and bound scopes through the durable
    /// group offset, so neither can permanently starve the other.
    #[test]
    fn retirement_batch_alternates_unbound_and_bound_at_budget_one() {
        let entry = |scope: &str, bound: bool, id: &str| projection::SupersededAttention {
            scope: WorkId(scope.into()),
            attention_id: format!("att:{scope}:{id}"),
            superseded: projection::AttentionSupersession::WorkTerminal,
            bound,
        };
        let superseded = vec![
            entry("w-1", true, "w-1-0"),
            entry("w-2", true, "w-2-0"),
            entry("arm-a", false, "arm-a-0"),
        ];
        let (first, offset) = retirement_batch(&superseded, 1, 0);
        assert_eq!(first.len(), 1);
        let retired: std::collections::BTreeSet<String> =
            first.iter().map(|s| s.attention_id.clone()).collect();
        let remaining: Vec<projection::SupersededAttention> = superseded
            .iter()
            .filter(|s| !retired.contains(&s.attention_id))
            .cloned()
            .collect();
        let (second, offset2) = retirement_batch(&remaining, 1, offset);
        assert_eq!(second.len(), 1);
        assert_ne!(
            second[0].scope, first[0].scope,
            "the durable offset advances to a different group instead of starving it"
        );
        assert_ne!(offset, offset2, "the rotation keeps advancing");
    }

    /// Shadow review of #806: the caller's active groups stay within
    /// the retirement budget, and at that boundary every active bound
    /// scope and the shared unbound pool get one item in the first
    /// round — the unbound pool is never starved behind bound scopes.
    #[test]
    fn retirement_batch_serves_every_active_group_at_the_budget_boundary() {
        let entry = |scope: &str, bound: bool, id: &str| projection::SupersededAttention {
            scope: WorkId(scope.into()),
            attention_id: format!("att:{scope}:{id}"),
            superseded: projection::AttentionSupersession::WorkTerminal,
            bound,
        };
        let mut superseded = Vec::new();
        for scope in ["w-1", "w-2"] {
            for n in 0..2 {
                superseded.push(entry(scope, true, &format!("{scope}-{n}")));
            }
        }
        superseded.push(entry("arm-a", false, "arm-a-0"));
        superseded.push(entry("arm-b", false, "arm-b-0"));

        let (batch, offset) = retirement_batch(&superseded, 3, 0);
        assert_eq!(batch.len(), 3);
        assert_eq!(offset, 0);
        let w1 = batch
            .iter()
            .filter(|s| s.bound && s.scope == WorkId("w-1".into()))
            .count();
        let w2 = batch
            .iter()
            .filter(|s| s.bound && s.scope == WorkId("w-2".into()))
            .count();
        let unbound = batch.iter().filter(|s| !s.bound).count();
        assert_eq!(
            (w1, w2, unbound),
            (1, 1, 1),
            "every active group and the unbound pool is served in the first round: {batch:?}"
        );
    }

    /// Shadow review of #806: a bound Work's retirement remainder rides
    /// the report's `retire_pending` scopes into the next pass while the
    /// rotation cursor advances normally — the next pass rescans the
    /// carried scope and drains the remainder without delaying the
    /// rotation or breaking the deferred-prefix anchor.
    #[test]
    fn a_bound_retirement_remainder_carries_pending_and_drains() {
        let store = SqliteStore::in_memory(2).unwrap();
        workloop_core::work::set_intake_settings(
            &store,
            workloop_core::store::IntakeSettingsRecord {
                settings_revision: "test".into(),
                pending_queue_limit: 64,
                recorded_seq: 1,
            },
            None,
        )
        .unwrap();
        let (work, eid) = submit(&store, "k-retire-backlog");
        let mut deferred_work = None;
        for n in 1..=ATTENTION_WORKS_PER_TICK {
            let (other, _) = submit(&store, &format!("k-retire-backlog-{n}"));
            if n == ATTENTION_WORKS_PER_TICK {
                deferred_work = Some(other);
            }
        }
        let deferred_work =
            deferred_work.expect("the last submitted Work is outside the first window");
        let total_retirements = ATTENTION_RETIRES_PER_TICK + 44;
        store
            .transact(|tx| -> Result<(), StoreError> {
                for n in 0..total_retirements {
                    let seq = tx.alloc_seq()?;
                    tx.apply(&Effect::InsertRecoveryDecision {
                        decision: RecoveryDecision {
                            id: format!("rd-backlog-{n}"),
                            work_id: work.clone(),
                            execution_id: Some(eid.clone()),
                            classification: format!("review_arm_dropped:cause-{n}"),
                            signature: None,
                            prerequisites: vec![],
                            detail: format!("review arm a-{n} dropped: cause-{n}"),
                            usage_after: serde_json::to_value(WorkUsage::new(&work))
                                .unwrap_or_default(),
                            seq,
                        },
                    })?;
                }
                Ok(())
            })
            .unwrap();
        store
            .transact(|tx| {
                let seq = tx.alloc_seq()?;
                let mut e = tx.execution(&eid)?.unwrap();
                e.state = ExecutionState::Succeeded;
                e.terminal_code = Some("succeeded".into());
                e.outcome = Some(Outcome {
                    state: ExecutionState::Succeeded,
                    code: Some("succeeded".into()),
                    detail: None,
                    evidence_refs: vec![],
                    recorded_seq: seq,
                });
                tx.apply(&Effect::UpdateExecution {
                    execution: e,
                    expected_state: ExecutionState::Queued,
                })
            })
            .unwrap();

        let settings = settings();
        let mut schedule = TickSchedule::default();
        let mut host = FixtureGithub::new();
        let state_root = pass_state_root();
        let mut run_one = |schedule: &mut TickSchedule| {
            run_pass(
                &mut Pass {
                    store: &store,
                    config: &config(),
                    settings: &settings,
                    supervisor: None,
                    host: &mut host,
                    state_root: state_root.as_path(),
                    schedule,
                },
                None,
                &mut || NOW,
                &|| false,
            )
        };
        let report = run_one(&mut schedule);
        assert_eq!(
            report.phases[8].reason.as_deref(),
            Some("works_scanned=32/33 deferred=1 retired=256/300"),
            "the first pass retires one bounded batch: {:?}",
            report.phases[8]
        );
        assert_eq!(
            schedule.attention_cursor, ATTENTION_WORKS_PER_TICK,
            "the rotation advances normally while the backlog rides retire_pending"
        );
        assert_eq!(
            report.phases[8].deferred,
            vec![deferred_work.0.clone()],
            "the report names the actual unvisited deferred Work, headed by the next window anchor"
        );
        assert_eq!(
            report.phases[8].next_cursor,
            Some(ATTENTION_WORKS_PER_TICK),
            "next_cursor equals deferred[0]'s position"
        );
        assert_eq!(
            report.phases[8].retire_pending,
            vec![work.0.clone()],
            "the bound Work's retirement backlog is carried for the next pass"
        );
        assert_eq!(
            schedule.attention_retire_pending,
            vec![work.clone()],
            "the unscheduled backlog rides the schedule"
        );
        store
            .append_event("tick_report", &serde_json::to_string(&report).unwrap())
            .unwrap();
        let resumed = TickSchedule::resumed(&store).unwrap();
        assert_eq!(resumed.attention_cursor, ATTENTION_WORKS_PER_TICK);
        assert_eq!(resumed.attention_retire_pending, vec![work.clone()]);
        let acks = store.transact(|tx| tx.attention_acks(&work)).unwrap();
        assert_eq!(acks.len(), ATTENTION_RETIRES_PER_TICK);

        let report = run_one(&mut schedule);
        assert_eq!(
            report.phases[8].reason.as_deref(),
            Some("works_scanned=32/33 deferred=1 retired=44/44"),
            "the next pass rescans the carried backlog and drains the remainder: {:?}",
            report.phases[8]
        );
        assert!(
            report.phases[8].retire_pending.is_empty(),
            "the drained backlog leaves nothing pending: {:?}",
            report.phases[8]
        );
        assert!(schedule.attention_retire_pending.is_empty());
        let acks = store.transact(|tx| tx.attention_acks(&work)).unwrap();
        assert_eq!(
            acks.len(),
            total_retirements,
            "every superseded version is retired"
        );
    }

    /// Shadow review of #806: a scoped `--work` diagnostic attention
    /// pass is read-only toward durable retirement — even a scoped Work
    /// with more superseded versions than the per-pass bound writes no
    /// acknowledgement and carries no backlog.
    #[test]
    fn a_scoped_attention_pass_retires_nothing_and_carries_no_pending() {
        let store = SqliteStore::in_memory(2).unwrap();
        workloop_core::work::set_intake_settings(
            &store,
            workloop_core::store::IntakeSettingsRecord {
                settings_revision: "test".into(),
                pending_queue_limit: 64,
                recorded_seq: 1,
            },
            None,
        )
        .unwrap();
        let (work, eid) = submit(&store, "k-scoped-no-retire");
        let total = ATTENTION_RETIRES_PER_TICK + 1;
        store
            .transact(|tx| -> Result<(), StoreError> {
                for n in 0..total {
                    let seq = tx.alloc_seq()?;
                    tx.apply(&Effect::InsertRecoveryDecision {
                        decision: RecoveryDecision {
                            id: format!("rd-scoped-{n}"),
                            work_id: work.clone(),
                            execution_id: Some(eid.clone()),
                            classification: format!("review_arm_dropped:cause-{n}"),
                            signature: None,
                            prerequisites: vec![],
                            detail: format!("review arm a-{n} dropped: cause-{n}"),
                            usage_after: serde_json::to_value(WorkUsage::new(&work))
                                .unwrap_or_default(),
                            seq,
                        },
                    })?;
                }
                Ok(())
            })
            .unwrap();
        store
            .transact(|tx| {
                let seq = tx.alloc_seq()?;
                let mut e = tx.execution(&eid)?.unwrap();
                e.state = ExecutionState::Succeeded;
                e.terminal_code = Some("succeeded".into());
                e.outcome = Some(Outcome {
                    state: ExecutionState::Succeeded,
                    code: Some("succeeded".into()),
                    detail: None,
                    evidence_refs: vec![],
                    recorded_seq: seq,
                });
                tx.apply(&Effect::UpdateExecution {
                    execution: e,
                    expected_state: ExecutionState::Queued,
                })
            })
            .unwrap();
        let settings = settings();
        let mut schedule = TickSchedule::default();
        let mut host = FixtureGithub::new();
        let state_root = pass_state_root();
        let report = run_pass(
            &mut Pass {
                store: &store,
                config: &config(),
                settings: &settings,
                supervisor: None,
                host: &mut host,
                state_root: state_root.as_path(),
                schedule: &mut schedule,
            },
            Some(&work),
            &mut || NOW,
            &|| false,
        );
        assert_eq!(
            report.phases[8].reason.as_deref(),
            Some(format!("works_scanned=1/1 deferred=0 retired=0/{total}").as_str()),
            "the scoped diagnostic pass reports its derived superseded count without retiring: {:?}",
            report.phases[8]
        );
        assert!(report.phases[8].retire_pending.is_empty());
        assert!(schedule.attention_retire_pending.is_empty());
        assert!(
            store
                .transact(|tx| tx.attention_acks(&work))
                .unwrap()
                .is_empty(),
            "a scoped diagnostic pass writes no retirement acknowledgement"
        );
    }

    /// Shadow review of #806: a scoped `--work` diagnostic attention
    /// pass uses a deferred read transaction, so it completes while a
    /// concurrent CLI writer holds the immediate writer lock instead of
    /// waiting on it.
    #[test]
    fn a_scoped_attention_pass_reads_while_a_writer_holds_the_lock() {
        let dir = tmp_root("attention-scoped-read");
        let db = dir.join("workloop.db");
        let store = SqliteStore::open(&db, 2).unwrap();
        let (work, _eid) = submit(&store, "k-scoped-read");
        let writer = SqliteStore::open(&db, 2).unwrap();
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let committing = std::thread::spawn(move || {
            let mut timed_out = false;
            writer
                .transact(|tx| -> Result<(), StoreError> {
                    tx.alloc_seq()?;
                    locked_tx.send(()).unwrap();
                    if release_rx
                        .recv_timeout(std::time::Duration::from_secs(3))
                        .is_err()
                    {
                        timed_out = true;
                    }
                    Ok(())
                })
                .expect("the concurrent writer commits");
            timed_out
        });
        locked_rx.recv().unwrap();
        let result = attention_scan_and_retire(
            &store,
            Some(&work),
            NOW,
            0,
            AttentionRetireCarry {
                pending: &[],
                group_offset: 0,
            },
            &mut || NOW,
            None,
        )
        .expect("the scoped read does not block on the writer lock");
        release_tx.send(()).unwrap();
        let timed_out = committing.join().unwrap();
        assert!(
            !timed_out,
            "the scoped read finished while the writer held its lock"
        );
        let AttentionPassResult { scan, retired, .. } = result;
        assert_eq!(retired, 0);
        assert!(matches!(scan, projection::QueryResult::Found { .. }));
    }

    /// Shadow review of #806: the retired-free carry is bounded by the
    /// same per-tick report bound as deferred, so a large backlog of
    /// bound Work scopes cannot grow every durable tick report with the
    /// whole Work set.
    #[test]
    fn the_retire_pending_report_is_bounded() {
        assert_eq!(ATTENTION_REPORT_PENDING_BOUND, ATTENTION_WORKS_PER_TICK);
        let pending: Vec<WorkId> = (0..ATTENTION_REPORT_PENDING_BOUND + 8)
            .map(|n| WorkId(format!("w-{n}")))
            .collect();
        let bounded = bounded_retire_pending(pending);
        assert_eq!(
            bounded.len(),
            ATTENTION_REPORT_PENDING_BOUND,
            "the carried prefix is bounded by the per-tick report limit"
        );
        assert_eq!(bounded.first(), Some(&WorkId("w-0".into())));
    }

    /// Shadow review of #806: a class-window deadline cut during
    /// carried pending retirement rescans surfaces as `window_cut` on
    /// the scan, so the phase report carries the maintenance-cut label
    /// and the unscanned scope rides to the next pass.
    #[test]
    fn a_pending_retirement_rescan_cut_sets_window_cut() {
        let store = SqliteStore::in_memory(2).unwrap();
        workloop_core::work::set_intake_settings(
            &store,
            workloop_core::store::IntakeSettingsRecord {
                settings_revision: "test".into(),
                pending_queue_limit: 64,
                recorded_seq: 1,
            },
            None,
        )
        .unwrap();
        let _ = submit(&store, "k-pending-cut-0");
        let mut pending_work = None;
        for n in 1..=ATTENTION_WORKS_PER_TICK {
            let (work, eid) = submit(&store, &format!("k-pending-cut-{n}"));
            if n == ATTENTION_WORKS_PER_TICK {
                pending_work = Some((work, eid));
            }
        }
        let (pending_work, pending_eid) = pending_work.unwrap();
        store
            .transact(|tx| {
                let seq = tx.alloc_seq()?;
                tx.apply(&Effect::InsertRecoveryDecision {
                    decision: RecoveryDecision {
                        id: "rd-pending-cut".into(),
                        work_id: pending_work.clone(),
                        execution_id: Some(pending_eid.clone()),
                        classification: "review_arm_dropped:arm_bound".into(),
                        signature: None,
                        prerequisites: vec![],
                        detail: "review arm a-1 dropped: arm_bound".into(),
                        usage_after: serde_json::to_value(WorkUsage::new(&pending_work))
                            .unwrap_or_default(),
                        seq,
                    },
                })?;
                let seq = tx.alloc_seq()?;
                let mut e = tx.execution(&pending_eid)?.unwrap();
                e.state = ExecutionState::Succeeded;
                e.terminal_code = Some("succeeded".into());
                e.outcome = Some(Outcome {
                    state: ExecutionState::Succeeded,
                    code: Some("succeeded".into()),
                    detail: None,
                    evidence_refs: vec![],
                    recorded_seq: seq,
                });
                tx.apply(&Effect::UpdateExecution {
                    execution: e,
                    expected_state: ExecutionState::Queued,
                })
            })
            .unwrap();
        // The 32-Work rotation window checks the clock once per Work
        // (still inside the class window); the carried pending rescan
        // then hits the expired deadline and must be reported as a cut.
        let mut calls = 0usize;
        let mut clock = || {
            calls += 1;
            if calls <= ATTENTION_WORKS_PER_TICK {
                NOW
            } else {
                NOW + 100
            }
        };
        let AttentionPassResult {
            scan,
            retire_pending,
            ..
        } = attention_scan_and_retire(
            &store,
            None,
            NOW,
            0,
            AttentionRetireCarry {
                pending: std::slice::from_ref(&pending_work),
                group_offset: 0,
            },
            &mut clock,
            Some(NOW + 1),
        )
        .unwrap();
        let projection::QueryResult::Found { value, .. } = scan else {
            panic!("the scan resolves")
        };
        assert!(
            value.window_cut,
            "the pending rescan cut surfaces on the scan: {value:?}"
        );
        assert_eq!(
            retire_pending,
            vec![pending_work.clone()],
            "the cut pending scope rides to the next pass"
        );
        assert!(
            store
                .transact(|tx| tx.attention_acks(&pending_work))
                .unwrap()
                .is_empty(),
            "a cut pending rescan retires nothing"
        );
    }

    /// Shadow review of #806: the attention phase reads and then writes
    /// `attention_acks`; a concurrent CLI writer committing between
    /// those steps must not fail the phase with a stale WAL snapshot
    /// (`SQLITE_BUSY_SNAPSHOT`). The immediate transaction waits for
    /// the writer lock, reads the committed state, and retires cleanly.
    #[test]
    fn a_concurrent_cli_writer_does_not_fail_attention_retirement() {
        let dir = tmp_root("attention-concurrent");
        let db = dir.join("workloop.db");
        let store = SqliteStore::open(&db, 2).unwrap();
        let (work, eid) = submit(&store, "k-concurrent");
        store
            .transact(|tx| {
                let seq = tx.alloc_seq()?;
                tx.apply(&Effect::InsertRecoveryDecision {
                    decision: RecoveryDecision {
                        id: "rd-concurrent".into(),
                        work_id: work.clone(),
                        execution_id: Some(eid.clone()),
                        classification: "review_arm_dropped:arm_bound".into(),
                        signature: None,
                        prerequisites: vec![],
                        detail: "review arm a-1 dropped: arm_bound".into(),
                        usage_after: serde_json::to_value(WorkUsage::new(&work))
                            .unwrap_or_default(),
                        seq,
                    },
                })
            })
            .unwrap();
        store
            .transact(|tx| {
                let seq = tx.alloc_seq()?;
                let mut e = tx.execution(&eid)?.unwrap();
                e.state = ExecutionState::Succeeded;
                e.terminal_code = Some("succeeded".into());
                e.outcome = Some(Outcome {
                    state: ExecutionState::Succeeded,
                    code: Some("succeeded".into()),
                    detail: None,
                    evidence_refs: vec![],
                    recorded_seq: seq,
                });
                tx.apply(&Effect::UpdateExecution {
                    execution: e,
                    expected_state: ExecutionState::Queued,
                })
            })
            .unwrap();

        let writer = SqliteStore::open(&db, 2).unwrap();
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let committing = std::thread::spawn(move || {
            writer
                .transact(|tx| -> Result<(), StoreError> {
                    tx.alloc_seq()?;
                    locked_tx.send(()).unwrap();
                    std::thread::sleep(std::time::Duration::from_millis(150));
                    Ok(())
                })
                .expect("the concurrent writer commits");
        });
        locked_rx.recv().unwrap();
        let result = attention_scan_and_retire(
            &store,
            None,
            NOW,
            0,
            AttentionRetireCarry {
                pending: &[],
                group_offset: 0,
            },
            &mut || NOW,
            None,
        );
        committing.join().unwrap();
        let AttentionPassResult {
            scan,
            retired,
            superseded_total,
            ..
        } = result.expect("the attention phase waits out the writer and commits");
        let projection::QueryResult::Found { value, .. } = scan else {
            panic!("the scan resolves")
        };
        assert_eq!(
            (retired, superseded_total),
            (1, 1),
            "the decided Work's drop is retired in this transaction"
        );
        assert!(
            value.superseded.is_empty(),
            "the returned scan drops the just-retired version, honoring AttentionScan's contract: {value:?}"
        );
        let acks = store.transact(|tx| tx.attention_acks(&work)).unwrap();
        assert_eq!(
            acks.len(),
            1,
            "the retirement ack committed despite the concurrent writer: {acks:?}"
        );
        let after = store
            .transact(|tx| {
                projection::attention_bounded(tx, None, NOW, usize::MAX, 0, &mut || NOW, None)
            })
            .unwrap();
        let projection::QueryResult::Found { value, .. } = after else {
            panic!("the rescan resolves")
        };
        assert!(value.superseded.is_empty());
    }

    /// The window's remainder is named in service order — the entry
    /// the next pass opens at comes first — so the report's
    /// `deferred[0]` re-anchors a restarted cursor at the true
    /// position even when the crashed pass's window did not wrap
    /// (#721): a plain `works()`-order remainder would head with
    /// `works[0]` and silently reset the rotation to the leading
    /// Works.
    #[test]
    fn an_unwrapped_window_reports_the_next_window_first() {
        let store = SqliteStore::in_memory(2).unwrap();
        workloop_core::work::set_intake_settings(
            &store,
            workloop_core::store::IntakeSettingsRecord {
                settings_revision: "test".into(),
                pending_queue_limit: 64,
                recorded_seq: 1,
            },
            None,
        )
        .unwrap();
        let total = ATTENTION_WORKS_PER_TICK + 8;
        let mut works = Vec::new();
        for n in 0..total {
            works.push(submit(&store, &format!("k-nowrap-{n}")).0);
        }
        let settings = settings();
        let mut host = FixtureGithub::new();
        let state_root = pass_state_root();
        // A mid-list cursor whose window does not wrap: [4, 36).
        let mut schedule = TickSchedule {
            attention_cursor: 4,
            ..TickSchedule::default()
        };
        let report = run_pass(
            &mut Pass {
                store: &store,
                config: &config(),
                settings: &settings,
                supervisor: None,
                host: &mut host,
                state_root: state_root.as_path(),
                schedule: &mut schedule,
            },
            None,
            &mut || NOW,
            &|| false,
        );
        let attention = &report.phases[8];
        assert_eq!(schedule.attention_cursor, 4 + ATTENTION_WORKS_PER_TICK);
        let expected: Vec<String> = works[4 + ATTENTION_WORKS_PER_TICK..]
            .iter()
            .chain(&works[..4])
            .map(|w| w.0.clone())
            .collect();
        assert_eq!(
            attention.deferred, expected,
            "the remainder is named in service order: {attention:?}"
        );
        // And that record is itself the resume anchor.
        let resumed = TickSchedule::resumed(&store).unwrap();
        assert_eq!(resumed.attention_cursor, 0, "no anchor report yet");
        store
            .append_event("tick_report", &serde_json::to_string(&report).unwrap())
            .unwrap();
        let resumed = TickSchedule::resumed(&store).unwrap();
        assert_eq!(
            resumed.attention_cursor,
            4 + ATTENTION_WORKS_PER_TICK,
            "the restarted run resumes where the crashed pass left off"
        );
    }

    /// The rotation position is a consequence of a committed scan —
    /// never of a scan that ran: a store fault inside the attention
    /// transaction fails the phase and leaves the cursor where the
    /// last committed pass put it, so the next pass retries the same
    /// window instead of silently skipping it (#721).
    #[test]
    fn a_failed_attention_pass_leaves_the_rotation_where_it_was() {
        let dir = tmp_root("attention-fault");
        let db = dir.join("workloop.db");
        let store = SqliteStore::open(&db, 2).unwrap();
        workloop_core::work::set_intake_settings(
            &store,
            workloop_core::store::IntakeSettingsRecord {
                settings_revision: "test".into(),
                pending_queue_limit: 64,
                recorded_seq: 1,
            },
            None,
        )
        .unwrap();
        let total = ATTENTION_WORKS_PER_TICK + 4;
        for n in 0..total {
            submit(&store, &format!("k-fault-{n}"));
        }
        let settings = settings();
        let mut host = FixtureGithub::new();
        let mut schedule = TickSchedule::default();
        let state_root = pass_state_root();
        let mut pass = |schedule: &mut TickSchedule| {
            run_pass(
                &mut Pass {
                    store: &store,
                    config: &config(),
                    settings: &settings,
                    supervisor: None,
                    host: &mut host,
                    state_root: state_root.as_path(),
                    schedule,
                },
                None,
                &mut || NOW,
                &|| false,
            )
        };
        let report = pass(&mut schedule);
        assert_eq!(report.phases[8].status, "completed");
        assert_eq!(schedule.attention_cursor, ATTENTION_WORKS_PER_TICK);
        // A store fault inside the scan: every work's derivation
        // reads the acknowledgement set, so the dropped table fails
        // the transaction after the window was already chosen.
        rusqlite::Connection::open(&db)
            .unwrap()
            .execute("DROP TABLE attention_acks", [])
            .unwrap();
        let report = pass(&mut schedule);
        assert_eq!(
            report.phases[8].status, "failed",
            "the faulted scan reports failed: {:?}",
            report.phases
        );
        assert_eq!(
            schedule.attention_cursor, ATTENTION_WORKS_PER_TICK,
            "the rolled-back pass did not consume a rotation window"
        );
        let report = pass(&mut schedule);
        assert_eq!(
            schedule.attention_cursor, ATTENTION_WORKS_PER_TICK,
            "still un-advanced while the fault persists"
        );
        let _ = report;
    }

    /// #329 review: the cursor is the resume anchor even when every
    /// Work fits inside one window — a mid-scan deadline cut commits
    /// `next_cursor`, and the next unscoped pass opens at it instead
    /// of re-deriving the leading Works while the deferred tail
    /// waits.
    #[test]
    fn the_attention_scan_resumes_from_its_cursor_when_everything_fits() {
        let store = SqliteStore::in_memory(2).unwrap();
        workloop_core::work::set_intake_settings(
            &store,
            workloop_core::store::IntakeSettingsRecord {
                settings_revision: "test".into(),
                pending_queue_limit: 64,
                recorded_seq: 1,
            },
            None,
        )
        .unwrap();
        let total = 4; // below ATTENTION_WORKS_PER_TICK — the fits case
        let mut works = Vec::new();
        for n in 0..total {
            works.push(submit(&store, &format!("k-att-fit-{n}")).0);
        }
        // A two-second attention budget plus a clock that advances one
        // second per read derives exactly one Work per pass — the
        // mid-scan cut's resume anchor is the committed cursor.
        let mut settings = settings();
        settings.maintenance.attention_derivation_seconds = 2;
        let mut schedule = TickSchedule::default();
        let mut host = FixtureGithub::new();
        let ticks = std::cell::Cell::new(0i64);
        let mut clock = move || {
            let t = ticks.get() + 1;
            ticks.set(t);
            NOW + t
        };
        let first = run_scripted(&store, &settings, &mut schedule, &mut host, &mut clock);
        assert_eq!(first.phases[8].status, "completed");
        assert_eq!(
            first.phases[8].deferred,
            works[1..]
                .iter()
                .map(|w| w.0.clone())
                .collect::<Vec<String>>(),
            "the first pass derives only the leading Work: {:?}",
            first.phases[8]
        );
        let second = run_scripted(&store, &settings, &mut schedule, &mut host, &mut clock);
        assert_eq!(second.phases[8].status, "completed");
        assert_eq!(
            second.phases[8].deferred.first(),
            Some(&works[2].0),
            "the second pass resumes at the cursor — the previously \
             deferred head is derived first: {:?}",
            second.phases[8]
        );
    }

    /// #721's evidence criterion at loaded-store scale: ~130 works and
    /// every pass blown past the deadline. Across ten consecutive
    /// passes no gated phase defers more than `STARVATION_BOUND`
    /// passes in a row — the publication and recovery phases each get
    /// their escalated slots — and the bounded Attention window
    /// rotates through the full work set instead of rescanning the
    /// same leading slice.
    #[test]
    fn ten_blown_passes_on_a_loaded_store_stay_within_the_bound() {
        let store = SqliteStore::in_memory(2).unwrap();
        let works_total = 130usize;
        workloop_core::work::set_intake_settings(
            &store,
            workloop_core::store::IntakeSettingsRecord {
                settings_revision: "test".into(),
                pending_queue_limit: 256,
                recorded_seq: 1,
            },
            None,
        )
        .unwrap();
        let mut works = Vec::new();
        for n in 0..works_total {
            works.push(submit(&store, &format!("k-load-{n}")).0);
        }
        let settings = settings();
        let mut schedule = TickSchedule::default();
        let mut host = FixtureGithub::new();
        let calls = std::cell::Cell::new(0u32);
        let mut streaks = [0u32; PHASES.len()];
        let mut worst = [0u32; PHASES.len()];
        let mut escalated = [0u32; PHASES.len()];
        let mut covered: std::collections::HashSet<String> = std::collections::HashSet::new();
        for _ in 0..10 {
            let report = run_blown_pass(&store, &settings, &mut schedule, &mut host, &calls);
            assert_eq!(report.phases.len(), PHASES.len());
            for (index, phase) in report.phases.iter().enumerate() {
                if phase.status == "deferred" {
                    streaks[index] += 1;
                    worst[index] = worst[index].max(streaks[index]);
                } else {
                    streaks[index] = 0;
                }
                // A slot is any non-deferred report — the cadence
                // gate may still skip the retention sweep inside its
                // own bound, which is a deliberate skip, not
                // starvation.
                if phase.status != "deferred" && index != 5 && index != 8 {
                    escalated[index] += 1;
                }
            }
            let attention = &report.phases[8];
            assert_eq!(
                attention.reason.as_deref(),
                Some(
                    format!(
                        "works_scanned={ATTENTION_WORKS_PER_TICK}/{works_total} deferred={} retired=0/0",
                        works_total - ATTENTION_WORKS_PER_TICK
                    )
                    .as_str()
                ),
                "attention reports its bounded window: {attention:?}"
            );
            // The report names only the next window's worth of the
            // remainder — the durable record stays bounded by the
            // per-tick limit, not by the store's whole Work set —
            // headed by the pass's own resume anchor.
            assert_eq!(
                attention.deferred.len(),
                ATTENTION_REPORT_DEFERRED_BOUND,
                "the report's remainder names are bounded: {attention:?}"
            );
            assert_eq!(
                attention.deferred.first(),
                Some(&works[schedule.attention_cursor].0),
                "the deferred head anchors the next window: {attention:?}"
            );
            // The scanned window is the `bound` positions ending at
            // the committed cursor — the report's truncated remainder
            // cannot enumerate it, so coverage is counted from the
            // rotation position itself.
            for offset in 0..ATTENTION_WORKS_PER_TICK {
                covered.insert(
                    works[(schedule.attention_cursor + works_total - ATTENTION_WORKS_PER_TICK
                        + offset)
                        % works_total]
                        .0
                        .clone(),
                );
            }
        }
        for index in [0, 1, 2, 3, 4, 6, 7] {
            assert!(
                worst[index] <= starvation_bound(index),
                "{} deferred {} passes in a row, beyond its bound",
                PHASES[index],
                worst[index]
            );
            assert!(
                escalated[index] >= 2,
                "{} got {} slots in ten blown passes: {:?}",
                PHASES[index],
                escalated[index],
                escalated
            );
        }
        assert_eq!(
            covered.len(),
            works_total,
            "ten bounded passes rotate the Attention scan over every Work"
        );
    }

    /// One durable tick report as the driver itself persists it —
    /// the resume derivation reads exactly this record back.
    /// `skipped_reason` names every `skipped` entry the way the pass
    /// would: `pass_aborted`/`shutdown`/`work_scope` are the pre-gate
    /// reasons; anything else is post-gate.
    fn append_report(
        store: &SqliteStore,
        statuses: &[&str; 9],
        skipped_reason: &str,
        attention_deferred: &[String],
        scope: Option<&str>,
    ) {
        let phases = PHASES
            .iter()
            .enumerate()
            .map(|(i, name)| {
                let mut p = PhaseReport::new(name, statuses[i]);
                if statuses[i] == "deferred" {
                    p.reason = Some("tick.deadline".into());
                }
                if statuses[i] == "skipped" {
                    p.reason = Some(skipped_reason.into());
                }
                if i == 8 {
                    p.deferred = attention_deferred.to_vec();
                }
                p
            })
            .collect();
        let payload = serde_json::to_string(&TickReport {
            schema_version: "1".into(),
            kind: "tick_report".into(),
            scope: scope.map(str::to_string),
            started_unix_seconds: NOW,
            deadline_unix_seconds: NOW + TICK as i64,
            deadline_exceeded: true,
            aborted: false,
            stalls: Vec::new(),
            phases,
        })
        .unwrap();
        store.append_event("tick_report", &payload).unwrap();
    }

    /// #721: the starvation bound is a property of the installation,
    /// not of one process — a restarted run re-derives the trailing
    /// deferral streaks from the durable tick reports, so a phase the
    /// crashed lane deferred `STARVATION_BOUND` times escalates on the
    /// restarted lane's first pass instead of restarting the count.
    #[test]
    fn a_restart_recovers_the_deferral_streaks_from_the_reports() {
        let store = SqliteStore::in_memory(2).unwrap();
        let settings = settings();
        let mut host = FixtureGithub::new();
        let calls = std::cell::Cell::new(0u32);
        let mut schedule = TickSchedule::default();
        for _ in 0..STARVATION_BOUND {
            let report = run_blown_pass(&store, &settings, &mut schedule, &mut host, &calls);
            let statuses: [&str; 9] = statuses(&report).try_into().unwrap();
            let attention = report.phases[8].clone();
            append_report(
                &store,
                &statuses,
                "pass_aborted",
                &attention.deferred,
                report.scope.as_deref(),
            );
        }
        // Restarted process: the resumed schedule continues the
        // streaks the durable reports recorded.
        let mut resumed = TickSchedule::resumed(&store).unwrap();
        let report = run_blown_pass(&store, &settings, &mut resumed, &mut host, &calls);
        assert!(
            report.phases.iter().all(|p| p.status != "deferred"),
            "the streak the crashed lane accrued escalates on restart: {:?}",
            report.phases
        );
        // A shorter trailing streak resumes mid-count: two deferred
        // reports seed a streak of two — the next blown pass is the
        // general bound's third while host_outbox, already at its
        // own bound of one, escalates immediately.
        let store2 = SqliteStore::in_memory(2).unwrap();
        for _ in 0..STARVATION_BOUND - 1 {
            append_report(&store2, &DEFERRED_PASS, "pass_aborted", &[], None);
        }
        let mut resumed = TickSchedule::resumed(&store2).unwrap();
        let calls = std::cell::Cell::new(0u32);
        let mut outbox_escalated = DEFERRED_PASS;
        outbox_escalated[4] = "completed";
        let report = run_blown_pass(&store2, &settings, &mut resumed, &mut host, &calls);
        assert_eq!(
            statuses(&report),
            outbox_escalated,
            "host_outbox's restored streak is already at its bound: {:?}",
            report.phases
        );
        // The general phases now reach their bound and escalate;
        // host_outbox's reset streak defers once again.
        let mut general_escalated = DEFERRED_PASS;
        for status in general_escalated.iter_mut() {
            *status = "completed";
        }
        general_escalated[4] = "deferred";
        let report = run_blown_pass(&store2, &settings, &mut resumed, &mut host, &calls);
        assert_eq!(
            statuses(&report),
            general_escalated,
            "the resumed streak reaches the bound: {:?}",
            report.phases
        );
        // A phase that ran ends its streak even inside a blown run.
        let store3 = SqliteStore::in_memory(2).unwrap();
        for _ in 0..STARVATION_BOUND {
            append_report(&store3, &DEFERRED_PASS, "pass_aborted", &[], None);
        }
        let mut clear = DEFERRED_PASS;
        clear[4] = "completed";
        append_report(&store3, &clear, "pass_aborted", &[], None);
        let resumed = TickSchedule::resumed(&store3).unwrap();
        assert_eq!(resumed.deferrals[4], 0, "the outbox ran last pass");
        assert_eq!(resumed.deferrals[6], STARVATION_BOUND);
    }

    /// A tail of passes the gate never consulted — aborted, shutdown,
    /// scoped — neither counts nor clears the streak: the restart
    /// reads past them to the deferred reports underneath instead of
    /// hiding the real trailing streak behind the `skipped` tail
    /// (#721). A post-gate skip (a `skipped` reason the pass only
    /// reaches through the gate) is different — the gate ran, so the
    /// streak ended with that pass.
    #[test]
    fn a_restart_sees_past_a_skipped_tail_to_the_deferral_streak() {
        let store = SqliteStore::in_memory(2).unwrap();
        let settings = settings();
        let mut host = FixtureGithub::new();
        let calls = std::cell::Cell::new(0u32);
        for _ in 0..STARVATION_BOUND {
            append_report(&store, &DEFERRED_PASS, "pass_aborted", &[], None);
        }
        let mut skipped = DEFERRED_PASS;
        for status in &mut skipped {
            if *status == "deferred" {
                *status = "skipped";
            }
        }
        // Two aborted passes sit between the deferred streak and the
        // restart — within the scan window they hide nothing.
        for _ in 0..2 {
            append_report(&store, &skipped, "pass_aborted", &[], None);
        }
        let mut resumed = TickSchedule::resumed(&store).unwrap();
        assert_eq!(
            resumed.deferrals[0], STARVATION_BOUND,
            "the skipped tail did not hide the deferred streak"
        );
        let report = run_blown_pass(&store, &settings, &mut resumed, &mut host, &calls);
        assert!(
            report.phases.iter().all(|p| p.status != "deferred"),
            "the streak under the skipped tail escalates on restart: {:?}",
            report.phases
        );
        // A post-gate skip is evidence the gate ran — the streak
        // ended with that pass even though nothing completed.
        let store2 = SqliteStore::in_memory(2).unwrap();
        for _ in 0..STARVATION_BOUND {
            append_report(&store2, &DEFERRED_PASS, "pass_aborted", &[], None);
        }
        append_report(&store2, &skipped, "config_error", &[], None);
        let resumed = TickSchedule::resumed(&store2).unwrap();
        assert_eq!(
            resumed.deferrals[0], 0,
            "a post-gate skip ended the streak: {:?}",
            resumed.deferrals
        );
        // A tail longer than the scan window still cannot starve a
        // phase: a streak the horizon left open restores as at-bound.
        let store3 = SqliteStore::in_memory(2).unwrap();
        for _ in 0..RESUME_REPORT_SCAN_BOUND {
            append_report(&store3, &skipped, "pass_aborted", &[], None);
        }
        let resumed = TickSchedule::resumed(&store3).unwrap();
        for index in [0, 1, 2, 3, 4, 6, 7] {
            assert_eq!(
                resumed.deferrals[index],
                starvation_bound(index),
                "{}'s unresolved streak restores as at-bound",
                PHASES[index]
            );
        }
    }

    /// Every `skipped` reason this file produces is classified at the
    /// gate boundary it is emitted on (#721): `pass_aborted`,
    /// `shutdown` and `work_scope` are pushed before the phase's gate
    /// is consulted; `config_error`, `retention_disabled`, `cadence`
    /// and the lease-failure reasons are only reachable after the
    /// gate ran and cleared the streak. A reason introduced ahead of
    /// the gate must default to preserving the streak — the safe
    /// direction — so this list is the regression boundary for that
    /// obligation.
    #[test]
    fn the_skip_reasons_classify_at_the_gate_they_are_emitted_on() {
        for reason in ["pass_aborted", "shutdown", "work_scope"] {
            assert!(
                skipped_before_the_gate(&PhaseReport::skipped("phase", reason)),
                "{reason} is emitted before the gate consults the streak"
            );
        }
        // Absent and unlisted reasons default to pre-gate: preserving
        // a streak can only escalate early, never starve past the
        // bound.
        let mut unknown = PhaseReport::skipped("phase", "some_future_reason");
        assert!(skipped_before_the_gate(&unknown));
        unknown.reason = None;
        assert!(skipped_before_the_gate(&unknown));
        for reason in [
            "config_error",
            "retention_disabled",
            "cadence",
            "already_running: lease held by run 7",
            "lock.unavailable: could not open lease file",
            "store_error: disk full",
        ] {
            assert!(
                !skipped_before_the_gate(&PhaseReport::skipped("phase", reason)),
                "{reason} is only reachable after the gate ran"
            );
        }
    }

    /// `tick_deadline_seconds = 0` is not a reachable loop
    /// configuration: the run boundary refuses it before any pass,
    /// so the escalation slice `now + tick_seconds` can never be a
    /// zero-width window that drains nothing (#721).
    #[test]
    fn a_zero_tick_deadline_is_refused_at_run_setup() {
        let installation: workloop_config::Installation =
            serde_json::from_value(serde_json::json!({
                "actor_id": "op",
                "actor_kind": "human",
                "loop": { "tick_deadline_seconds": 0 }
            }))
            .unwrap();
        let err = PassSettings::from_installation(&installation, Vec::new()).unwrap_err();
        assert!(err.contains("tick_deadline_seconds"), "{err}");
    }

    /// The rotation position is re-anchored on the newest unscoped
    /// report's own `deferred` remainder: a restarted run resumes the
    /// bounded Attention window where the crashed lane left it
    /// instead of rescanning the leading Works.
    #[test]
    fn a_restart_recovers_the_attention_cursor() {
        let store = SqliteStore::in_memory(2).unwrap();
        workloop_core::work::set_intake_settings(
            &store,
            workloop_core::store::IntakeSettingsRecord {
                settings_revision: "test".into(),
                pending_queue_limit: 64,
                recorded_seq: 1,
            },
            None,
        )
        .unwrap();
        let total = ATTENTION_WORKS_PER_TICK + 4;
        let mut works = Vec::new();
        for n in 0..total {
            works.push(submit(&store, &format!("k-resume-{n}")).0);
        }
        let mut statuses = DEFERRED_PASS;
        statuses[8] = "completed";
        // The crashed lane's last pass deferred the works() tail —
        // its first deferred entry is where the rotation stands.
        append_report(
            &store,
            &statuses,
            "pass_aborted",
            &works[ATTENTION_WORKS_PER_TICK..]
                .iter()
                .map(|w| w.0.clone())
                .collect::<Vec<_>>(),
            None,
        );
        let schedule = TickSchedule::resumed(&store).unwrap();
        assert_eq!(
            schedule.attention_cursor, ATTENTION_WORKS_PER_TICK,
            "the cursor resumes at the first unserviced Work"
        );
        // A tail of aborted passes — attention `skipped` in each —
        // sits over the anchor report; the resume reads past it.
        let mut aborted = statuses;
        aborted[8] = "skipped";
        for _ in 0..STARVATION_BOUND {
            append_report(&store, &aborted, "pass_aborted", &[], None);
        }
        let schedule = TickSchedule::resumed(&store).unwrap();
        assert_eq!(
            schedule.attention_cursor, ATTENTION_WORKS_PER_TICK,
            "the skipped tail did not hide the anchor report"
        );
        // A scoped report is a diagnostic detour: it is not the
        // rotation's position record.
        append_report(&store, &statuses, "work_scope", &[], Some("w-1"));
        let schedule = TickSchedule::resumed(&store).unwrap();
        assert_eq!(
            schedule.attention_cursor, ATTENTION_WORKS_PER_TICK,
            "a scoped report does not move the rotation"
        );
        // No reports: cold start, same as a first-ever run.
        let store2 = SqliteStore::in_memory(2).unwrap();
        assert_eq!(TickSchedule::resumed(&store2).unwrap().attention_cursor, 0);
    }

    /// #329 review: a completed full-window rotation commits its
    /// cursor even though every Work was serviced and `deferred` is
    /// empty. The durable report must carry that cursor so a restart
    /// resumes at the committed position instead of resetting to 0.
    #[test]
    fn a_completed_full_attention_rotation_resumes_at_its_committed_cursor() {
        let store = SqliteStore::in_memory(2).unwrap();
        workloop_core::work::set_intake_settings(
            &store,
            workloop_core::store::IntakeSettingsRecord {
                settings_revision: "test".into(),
                pending_queue_limit: 64,
                recorded_seq: 1,
            },
            None,
        )
        .unwrap();
        let total = 4usize; // fits in one window; a full rotation
        for n in 0..total {
            submit(&store, &format!("k-full-att-{n}"));
        }
        let settings = settings();
        let mut host = FixtureGithub::new();
        let state_root = pass_state_root();
        let mut schedule = TickSchedule {
            attention_cursor: 2,
            ..TickSchedule::default()
        };
        let report = run_pass(
            &mut Pass {
                store: &store,
                config: &config(),
                settings: &settings,
                supervisor: None,
                host: &mut host,
                state_root: state_root.as_path(),
                schedule: &mut schedule,
            },
            None,
            &mut || NOW,
            &|| false,
        );
        let attention = &report.phases[8];
        assert_eq!(attention.status, "completed");
        assert!(
            attention.deferred.is_empty(),
            "a full-window rotation leaves no deferred remainder: {attention:?}"
        );
        assert_eq!(
            schedule.attention_cursor, 2,
            "a full rotation preserves the committed cursor position"
        );
        store
            .append_event("tick_report", &serde_json::to_string(&report).unwrap())
            .unwrap();
        let resumed = TickSchedule::resumed(&store).unwrap();
        assert_eq!(
            resumed.attention_cursor, 2,
            "the durable report restores the committed cursor after restart: {attention:?}"
        );
    }

    /// A scoped `--work` pass is a diagnostic detour — it derives the
    /// one Work without disturbing the unscoped rotation, so a
    /// diagnostic interleaved between passes does not restart the
    /// window at the leading Works.
    #[test]
    fn a_scoped_pass_leaves_the_attention_rotation_alone() {
        let store = SqliteStore::in_memory(2).unwrap();
        workloop_core::work::set_intake_settings(
            &store,
            workloop_core::store::IntakeSettingsRecord {
                settings_revision: "test".into(),
                pending_queue_limit: 64,
                recorded_seq: 1,
            },
            None,
        )
        .unwrap();
        let total = ATTENTION_WORKS_PER_TICK + 4;
        let mut works = Vec::new();
        for n in 0..total {
            works.push(submit(&store, &format!("k-scope-{n}")).0);
        }
        let settings = settings();
        let mut schedule = TickSchedule::default();
        let mut host = FixtureGithub::new();
        let state_root = pass_state_root();
        for scope in [None, Some(&works[0]), None] {
            run_pass(
                &mut Pass {
                    store: &store,
                    config: &config(),
                    settings: &settings,
                    supervisor: None,
                    host: &mut host,
                    state_root: state_root.as_path(),
                    schedule: &mut schedule,
                },
                scope,
                &mut || NOW,
                &|| false,
            );
        }
        assert_eq!(
            schedule.attention_cursor,
            (2 * ATTENTION_WORKS_PER_TICK) % total,
            "the scoped pass did not consume a rotation window"
        );
    }

    #[test]
    fn a_failed_review_arm_is_named_in_the_sweep_report() {
        use workloop_core::arm::{
            ArmOutcome, ArmRequest, ArmSource, BindingProvenance, ChangeBinding, arm_review,
        };
        let store = SqliteStore::in_memory(2).unwrap();
        // A binding whose Work points at a spec revision that was never
        // written — the arm's evaluation fails inside phase 5, is
        // isolated to that arm, and surfaces by id in the report.
        let (work, execution) = submit(&store, "k-broken-arm");
        store
            .transact(|tx| {
                let mut e = tx.execution(&execution)?.unwrap();
                e.state = ExecutionState::Failed;
                tx.apply(&Effect::UpdateExecution {
                    execution: e,
                    expected_state: ExecutionState::Queued,
                })
            })
            .unwrap();
        store
            .transact(|tx| {
                let mut w = tx.work(&work)?.unwrap();
                w.spec += 1;
                tx.apply(&Effect::UpdateWork {
                    work: w,
                    expected: 1,
                })
            })
            .unwrap();
        let repo = config().host.repository.clone();
        store
            .transact(|tx| {
                let seq = tx.alloc_seq()?;
                tx.apply(&Effect::UpsertChangeBinding {
                    binding: ChangeBinding {
                        repository: repo.clone(),
                        change_request: "cr-broken".into(),
                        work_id: work.clone(),
                        target_branch: Some("main".into()),
                        base: None,
                        target_revision: None,
                        provenance: BindingProvenance::Lane,
                        recorded_seq: seq,
                    },
                    expected_seq: 0,
                })
            })
            .unwrap();
        let outcome = arm_review(
            &store,
            &config(),
            &ArmRequest {
                change: ChangeRequestRef {
                    repository: repo.clone(),
                    change_request: ChangeRequestId::trusted("cr-broken"),
                    display_number: None,
                },
                event_head: CommitRevision::new(repo, "aaa").unwrap(),
                source: ArmSource::Webhook,
                author: None,
                delivery: None,
                emitted_at_unix_seconds: Some(NOW - 400),
                source_branch: Some("work/w-broken".into()),
                target_branch: Some("main".into()),
                base: None,
                target_revision: None,
            },
            NOW - 400,
        )
        .unwrap();
        let ArmOutcome::Recorded { arm_id } = outcome else {
            panic!("the arm must record pending: {outcome:?}")
        };

        let report = run(&store, &settings(), None, &mut || NOW);
        let sweep = &report.phases[5];
        assert_eq!(sweep.status, "completed", "{:?}", report.phases);
        assert!(
            sweep
                .held
                .iter()
                .any(|h| h == &format!("{arm_id}:arm_eval_failed")),
            "the failed arm must be named in the phase report: {:?}",
            sweep.held
        );
        assert!(
            sweep.reason.as_deref().unwrap_or("").contains("failed=1"),
            "the reason must carry the failed count: {:?}",
            sweep.reason
        );
    }

    #[test]
    fn a_mid_phase_deadline_defers_the_remaining_dispatch_item() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (_w1, e1) = submit(&store, "k-1");
        let (_w2, e2) = submit(&store, "k-2");
        let settings = settings();
        // Calls 1-8 (pass start, phase-1 gate, refresh clock, phase-2
        // gate, the coverage pass's two clock reads, phase-3 gate,
        // first dispatch item) are inside the budget; the clock jumps
        // to the deadline before the second dispatch item.
        let mut calls = 0u32;
        let report = run(&store, &settings, None, &mut || {
            calls += 1;
            if calls <= 8 { NOW } else { NOW + TICK as i64 }
        });
        assert!(!report.aborted);
        let dispatch = &report.phases[2];
        assert_eq!(dispatch.phase, "dispatch_admission");
        assert_eq!(dispatch.status, "completed");
        assert_eq!(
            dispatch.processed, 1,
            "one item admitted before the deadline"
        );
        assert_eq!(
            dispatch.deferred,
            vec![e2.0.clone()],
            "the unfinished item is reported, never dropped"
        );
        assert_eq!(execution(&store, &e1).state, ExecutionState::Ready);
        assert_eq!(
            execution(&store, &e2).state,
            ExecutionState::Queued,
            "the deferred item is handled next pass"
        );
        assert!(report.deadline_exceeded);
        assert_eq!(
            statuses(&report)[3..],
            vec![
                "deferred",
                "deferred",
                "completed",
                "deferred",
                "deferred",
                "completed",
            ],
            "later gated phases defer; sweep and Attention still run: {:?}",
            report.phases
        );
    }

    /// Past the Work-wide deadline the next dispatch pass emits no new
    /// trial: admission decides the same terminal outcome the timed
    /// sweep records — at the request-creation seam, before a writer
    /// could ever launch inside the same tick.
    #[test]
    fn past_the_deadline_the_dispatch_pass_emits_no_new_execution() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, e) = submit(&store, "k-past-deadline");
        let cfg = config();
        // The deadline anchor is durable usage: the chain's first
        // dispatch was long enough ago that automatic-time accounting
        // (elapsed minus recorded human waiting) is over the ceiling.
        store
            .transact(|tx| {
                let mut usage = tx.work_usage(&w)?.unwrap_or_else(|| WorkUsage::new(&w));
                usage.first_dispatch_unix_seconds =
                    Some(NOW - cfg.policy.automatic_time_limit_seconds as i64 - 1);
                tx.apply(&Effect::UpdateWorkUsage { usage })
            })
            .unwrap();
        let settings = settings();
        let report = run(&store, &settings, None, &mut || NOW);
        assert!(!report.aborted);
        let dispatch = &report.phases[2];
        assert_eq!(dispatch.phase, "dispatch_admission");
        assert_eq!(dispatch.status, "completed");
        assert_eq!(
            dispatch.processed, 0,
            "past the deadline no new trial is dispatched"
        );
        assert!(
            dispatch.deferred.is_empty(),
            "the item is decided, not deferred past the deadline"
        );
        assert_eq!(execution(&store, &e).state, ExecutionState::Failed);
        assert_eq!(
            execution(&store, &e).terminal_code.as_deref(),
            Some("automatic_time_exhausted")
        );
        assert!(
            store
                .transact(|tx| tx.pending_requests())
                .unwrap()
                .is_empty(),
            "no Invocation request exists for a trial that never dispatched"
        );
        // The supervision record exposes the deadline that fired.
        let record = store
            .transact(|tx| projection::supervision(tx, &e, NOW))
            .unwrap()
            .unwrap();
        assert!(
            record.deadline_unix_seconds.is_some_and(|d| d < NOW),
            "the supervision record's deadline is what admission enforced"
        );
        assert!(record.capacity_slot.is_none());
        assert!(record.reservation_ids.is_empty());
    }

    #[test]
    fn the_outbox_item_loop_stops_at_the_tick_deadline() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-outbox");
        let cfg = config();
        let action_id = store
            .transact(|tx| {
                let action_id = "act-outbox".to_string();
                let created_seq = tx.alloc_seq()?;
                tx.apply(&Effect::InsertHostActionIntent {
                    intent: HostActionIntent {
                        action_id: action_id.clone(),
                        work_id: w.clone(),
                        host: cfg.host.repository.host.clone(),
                        repository: cfg.host.repository.clone(),
                        role: ActorRole::Publication,
                        actor: cfg.host.actors[0].actor.clone(),
                        action: HostAction::OpenChangeRequest {
                            source_branch: format!("work/{}", w.0),
                            target_branch: "main".into(),
                            title: "t".into(),
                            body: String::new(),
                        },
                        payload_digest: "digest".into(),
                        status: HostActionStatus::Pending,
                        authenticated_actor: None,
                        effects: vec![],
                        created_seq,
                    },
                })?;
                Ok(action_id)
            })
            .unwrap();
        let settings = settings();
        // Calls 1-10 (pass start, the phase gates, refresh, the
        // coverage pass's two clock reads, dispatch) stay inside the
        // budget; the clock reaches the tick deadline exactly where
        // the outbox item loop starts consulting it, so the drain must
        // stop before its first write instead of running all 8
        // attempts past the deadline.
        let mut calls = 0u32;
        let report = run(&store, &settings, None, &mut || {
            calls += 1;
            if calls <= 10 { NOW } else { NOW + TICK as i64 }
        });
        let outbox = &report.phases[4];
        assert_eq!(outbox.phase, "host_outbox");
        assert_eq!(outbox.status, "completed");
        assert_eq!(outbox.processed, 0, "no write starts after the deadline");
        assert_eq!(
            outbox.deferred,
            vec![action_id.clone()],
            "the untouched intent is reported for the next pass"
        );
        assert!(
            outbox.reason.as_deref().is_some_and(
                |reason| reason.contains("cut=host_outbox.reconcile+maintenance.host_outbox")
            ),
            "a pass where both legs stopped work names both boundaries: {outbox:?}"
        );
        assert!(report.deadline_exceeded);
        let intents = store.transact(|tx| tx.action_intents()).unwrap();
        assert_eq!(intents.len(), 1);
        assert_eq!(
            intents[0].status,
            HostActionStatus::Pending,
            "the intent waits durable for the next pass"
        );
        assert_eq!(
            statuses(&report),
            vec![
                "completed",
                "completed",
                "completed",
                "completed",
                "completed",
                "completed",
                "deferred",
                "deferred",
                "completed",
            ],
            "later gated phases defer; sweep and Attention still run: {:?}",
            report.phases
        );
    }

    fn insert_outbox_intent(
        store: &SqliteStore,
        work_id: &WorkId,
        action: HostAction,
        status: HostActionStatus,
    ) -> String {
        let cfg = config();
        store
            .transact(|tx| {
                let action_id = tx.alloc_id("act")?;
                let created_seq = tx.alloc_seq()?;
                tx.apply(&Effect::InsertHostActionIntent {
                    intent: HostActionIntent {
                        action_id: action_id.clone(),
                        work_id: work_id.clone(),
                        host: cfg.host.repository.host.clone(),
                        repository: cfg.host.repository.clone(),
                        role: ActorRole::Publication,
                        actor: cfg.host.actors[0].actor.clone(),
                        action,
                        payload_digest: "digest".into(),
                        status,
                        authenticated_actor: None,
                        effects: vec![],
                        created_seq,
                    },
                })?;
                Ok(action_id)
            })
            .unwrap()
    }

    fn push_intent(branch: &str, produced: &str) -> HostAction {
        HostAction::PushRef {
            branch: branch.into(),
            produced: CommitRevision::new(config().host.repository.clone(), produced).unwrap(),
            expected_prior: None,
        }
    }

    /// The reconcile pass's untouched remainder reaches the phase
    /// report: when the tick deadline stops the read-only pass before
    /// it examines an outstanding `unknown` intent, the write drain —
    /// which only ever reports `pending` intents — cannot surface it,
    /// so the phase's deferred list must carry it for the next pass.
    #[test]
    fn the_outbox_phase_reports_the_reconcile_remand_at_the_tick_deadline() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-reconcile-remand");
        let unknown_id = insert_outbox_intent(&store, &w, push_intent("work/unread", "head-1"), {
            HostActionStatus::Unknown {
                reason: "response lost".into(),
            }
        });
        let settings = settings();
        // Same budget as the write-drain deadline test: calls 1-10
        // (pass start, the phase gates, refresh, the coverage pass's
        // two clock reads, dispatch) stay inside the budget, so the
        // deadline trips where the reconcile item loop first consults
        // it — before any intent is examined.
        let mut calls = 0u32;
        let report = run(&store, &settings, None, &mut || {
            calls += 1;
            if calls <= 10 { NOW } else { NOW + TICK as i64 }
        });
        let outbox = &report.phases[4];
        assert_eq!(outbox.phase, "host_outbox");
        assert_eq!(outbox.status, "completed");
        assert_eq!(
            outbox.processed, 0,
            "the deadline stops the read before its first item"
        );
        assert_eq!(
            outbox.deferred,
            vec![unknown_id.clone()],
            "the reconcile pass's unread remainder is reported for the next pass"
        );
        assert!(report.deadline_exceeded);
        let intents = store.transact(|tx| tx.action_intents()).unwrap();
        assert_eq!(intents.len(), 1);
        assert!(
            matches!(intents[0].status, HostActionStatus::Unknown { .. }),
            "the unread intent stays outstanding: {:?}",
            intents[0].status
        );
        assert!(
            outbox
                .reason
                .as_deref()
                .is_some_and(|r| r.contains("cut=host_outbox.reconcile")),
            "the reconcile leg's split cut names its own leg: {outbox:?}"
        );
    }

    /// #329 review regression: when the class budget is not tighter
    /// than the granted slot (or the slot is escalated or scoped),
    /// the reconcile leg still ends by the effective window's
    /// midpoint, and a stop there is the internal leg split — never
    /// misattributed as `cut=tick.deadline` or a maintenance window.
    #[test]
    fn a_reconcile_leg_split_cut_never_masquerades_as_the_tick_deadline() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-reconcile-leg-split");
        let unknown_id = insert_outbox_intent(&store, &w, push_intent("work/unread", "head-1"), {
            HostActionStatus::Unknown {
                reason: "response lost".into(),
            }
        });
        let mut settings = settings();
        // The configured class budget is far wider than the tick slot:
        // the effective window is the slot, not a maintenance budget.
        settings.maintenance.host_outbox_seconds = 1000;
        let mut calls = 0u32;
        let report = run(&store, &settings, None, &mut || {
            calls += 1;
            if calls <= 10 { NOW } else { NOW + TICK as i64 }
        });
        let outbox = &report.phases[4];
        assert_eq!(outbox.phase, "host_outbox");
        assert_eq!(outbox.status, "completed");
        assert_eq!(outbox.processed, 0, "{outbox:?}");
        assert_eq!(
            outbox.deferred,
            vec![unknown_id],
            "the reconcile split stops the read before its first item: {outbox:?}"
        );
        let reason = outbox.reason.as_deref().unwrap_or_default();
        assert!(
            reason.contains("cut=host_outbox.reconcile"),
            "the reconcile leg's split cut names its own leg: {outbox:?}"
        );
        assert!(
            !reason.contains("cut=tick.deadline"),
            "the internal leg split is not a tick-deadline deferral: {outbox:?}"
        );
        assert!(
            !reason.contains("cut=maintenance.host_outbox"),
            "a stricter class window did not stop the reconcile leg: {outbox:?}"
        );
    }

    /// The escalated outbox slot is exempt from the class budget, and
    /// its split is still window-derived: a reconcile stop at the
    /// granted slice's midpoint names the leg split, not
    /// `cut=tick.deadline`.
    #[test]
    fn an_escalated_reconcile_leg_split_cut_names_the_leg_split() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-escalated-reconcile-split");
        let unknown_id = insert_outbox_intent(&store, &w, push_intent("work/unread", "head-1"), {
            HostActionStatus::Unknown {
                reason: "response lost".into(),
            }
        });
        let settings = settings();
        let mut schedule = TickSchedule::default();
        let mut host = FixtureGithub::new();
        let calls = std::cell::Cell::new(0u32);
        // The first blown pass spends host_outbox's single-deferral
        // bound; the next pass escalates it under a fresh tick slice.
        run_blown_pass(&store, &settings, &mut schedule, &mut host, &calls);
        let mut calls = 0u32;
        let report = run_scripted(&store, &settings, &mut schedule, &mut host, &mut || {
            calls += 1;
            if calls == 1 {
                NOW
            } else {
                NOW + TICK as i64 + i64::from(calls - 2) * 30
            }
        });
        let outbox = &report.phases[4];
        assert_eq!(outbox.status, "completed", "{outbox:?}");
        assert_eq!(outbox.processed, 0, "{outbox:?}");
        assert_eq!(
            outbox.deferred,
            vec![unknown_id],
            "the escalated reconcile split stops the read: {outbox:?}"
        );
        let reason = outbox.reason.as_deref().unwrap_or_default();
        assert!(
            reason.contains("cut=host_outbox.reconcile"),
            "the escalated split names its own leg: {outbox:?}"
        );
        assert!(
            !reason.contains("cut=tick.deadline"),
            "the escalated leg split is not a tick-deadline cut: {outbox:?}"
        );
    }

    /// The label matrix: the drain keeps the outer window's label and
    /// a pass where both legs stop work names both boundaries.
    #[test]
    fn outbox_cut_labels_name_the_boundary_that_stopped_work() {
        assert_eq!(
            outbox_cut_label(NOW + 15, NOW + 120, true, false).as_deref(),
            Some("host_outbox.reconcile")
        );
        assert_eq!(
            outbox_cut_label(NOW + 120, NOW + 120, true, false).as_deref(),
            Some("host_outbox.reconcile")
        );
        assert_eq!(
            outbox_cut_label(NOW + 15, NOW + 120, false, true).as_deref(),
            Some("maintenance.host_outbox")
        );
        assert_eq!(
            outbox_cut_label(NOW + 120, NOW + 120, false, true).as_deref(),
            Some("tick.deadline")
        );
        assert_eq!(
            outbox_cut_label(NOW + 15, NOW + 120, true, true).as_deref(),
            Some("host_outbox.reconcile+maintenance.host_outbox")
        );
        assert_eq!(
            outbox_cut_label(NOW + 120, NOW + 120, true, true).as_deref(),
            Some("host_outbox.reconcile+tick.deadline")
        );
        assert_eq!(outbox_cut_label(NOW + 15, NOW + 120, false, false), None);
    }

    /// The retention sweep starts inside the deadline but has no
    /// per-item deadline check. A pass that crosses the deadline while
    /// sweeping must still say so, even though no phase reports
    /// `tick.deadline` (the gated phases all started inside the budget).
    #[test]
    fn a_deadline_crossed_during_the_retention_sweep_is_reported() {
        let store = SqliteStore::in_memory(2).unwrap();
        let settings = settings();
        // Calls 1-17 (through the retention gate) are inside the
        // budget; the clock reaches the deadline before Attention
        // derivation, so the sweep itself overran the tick.
        let mut calls = 0u32;
        let report = run(&store, &settings, None, &mut || {
            calls += 1;
            if calls <= 17 { NOW } else { NOW + TICK as i64 }
        });
        assert!(
            report.phases.iter().all(|p| p.status != "deferred"),
            "no gated phase deferred: {:?}",
            report.phases
        );
        assert_eq!(report.phases[7].status, "completed");
        assert!(
            report.deadline_exceeded,
            "the retention sweep crossed the deadline: {:?}",
            report.phases
        );
    }

    /// Catalogue paths are installation-relative — a managed body
    /// records a `bodies/…` path under the state root — and the sweep
    /// resolves them under the same state root. An eligible body loses
    /// both its bytes and its `present` state; a mismatched resolution
    /// root would mark the row `reclaimed` as `missing` while the real
    /// file survives.
    #[test]
    fn the_retention_sweep_reclaims_an_eligible_body_under_the_bodies_root() {
        let store = SqliteStore::in_memory(2).unwrap();
        let settings = settings();
        let state_root = pass_state_root();
        let rel = "bodies/issue-snapshot/eligible";
        let file = state_root.join(rel);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, b"snapshot").unwrap();
        store
            .register_body(&workloop_store::retention::CatalogBody {
                body_id: "snap-1".into(),
                category: "cas".into(),
                path: rel.into(),
                bytes: 8,
                registered_unix_seconds: NOW - 100,
                eligible_after_unix_seconds: Some(NOW - 10),
                pinned: false,
            })
            .unwrap();

        let mut host = FixtureGithub::new();
        let report = run_pass(
            &mut Pass {
                store: &store,
                config: &config(),
                settings: &settings,
                supervisor: None,
                host: &mut host,
                state_root: state_root.as_path(),
                schedule: &mut TickSchedule::default(),
            },
            None,
            &mut || NOW,
            &|| false,
        );

        let retention = &report.phases[7];
        assert_eq!(retention.phase, "retention_sweep");
        assert_eq!(retention.status, "completed");
        assert!(!file.exists(), "the sweep deletes the body file: {file:?}");
        let (state, reason, _) = store.body_state("snap-1").unwrap().unwrap();
        assert_eq!(state, "reclaimed");
        assert_eq!(reason.as_deref(), Some("age_expired"));
        let _ = std::fs::remove_dir_all(&state_root);
    }

    /// Attention derivation always runs and never consults the deadline
    /// itself. The closing clock read must surface a pass that crossed
    /// the deadline while deriving Attention.
    #[test]
    fn a_deadline_crossed_during_attention_derivation_is_reported() {
        let store = SqliteStore::in_memory(2).unwrap();
        let settings = settings();
        // Calls 1-18 (through the Attention gate) are inside the
        // budget; the deadline is first observed after derivation.
        let mut calls = 0u32;
        let report = run(&store, &settings, None, &mut || {
            calls += 1;
            if calls <= 18 { NOW } else { NOW + TICK as i64 }
        });
        assert!(
            report.phases.iter().all(|p| p.status != "deferred"),
            "no gated phase deferred: {:?}",
            report.phases
        );
        assert_eq!(report.phases[8].status, "completed");
        assert!(
            report.deadline_exceeded,
            "Attention derivation crossed the deadline: {:?}",
            report.phases
        );
    }

    /// The reconcile pass's per-tick item bound stops the read before
    /// every outstanding intent: the `unknown` remainder the write
    /// drain cannot report (it drains `pending` only) must still reach
    /// the phase's deferred list, while the examined intents settle
    /// from the read alone.
    #[test]
    fn the_outbox_phase_reports_unknown_intents_past_the_reconcile_bound() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-reconcile-bound");
        let mut ids = Vec::new();
        for n in 0..=OUTBOX_ITEMS_PER_TICK {
            ids.push(insert_outbox_intent(
                &store,
                &w,
                push_intent(&format!("work/bound-{n}"), "head-1"),
                HostActionStatus::Unknown {
                    reason: "response lost".into(),
                },
            ));
        }
        let settings = settings();
        let report = run(&store, &settings, None, &mut || NOW);
        let outbox = &report.phases[4];
        assert_eq!(outbox.phase, "host_outbox");
        assert_eq!(outbox.status, "completed");
        assert_eq!(
            outbox.processed, OUTBOX_ITEMS_PER_TICK,
            "the bound stops the read at eight items"
        );
        assert_eq!(
            outbox.deferred,
            vec![ids[OUTBOX_ITEMS_PER_TICK].clone()],
            "the unexamined unknown intent is reported for the next pass"
        );
        let intents = store.transact(|tx| tx.action_intents()).unwrap();
        assert_eq!(intents.len(), OUTBOX_ITEMS_PER_TICK + 1);
        let failed = intents
            .iter()
            .filter(|i| matches!(i.status, HostActionStatus::Failed { .. }))
            .count();
        assert_eq!(
            failed, OUTBOX_ITEMS_PER_TICK,
            "the examined intents settled failed on definitive absence"
        );
        let outstanding: Vec<&str> = intents
            .iter()
            .filter(|i| matches!(i.status, HostActionStatus::Unknown { .. }))
            .map(|i| i.action_id.as_str())
            .collect();
        assert_eq!(
            outstanding,
            vec![ids[OUTBOX_ITEMS_PER_TICK].as_str()],
            "only the unexamined intent stays unknown"
        );
    }

    /// The merged remainder never reports an item the same pass
    /// already settled: eight unread `unknown` intents exhaust the
    /// reconcile bound and defer two `pending` pushes the write drain
    /// then lands — nothing is untouched, so the phase reports nothing
    /// deferred.
    #[test]
    fn the_outbox_phase_drops_from_the_remand_what_the_drain_settled() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-reconcile-merged");
        for n in 0..OUTBOX_ITEMS_PER_TICK {
            insert_outbox_intent(
                &store,
                &w,
                push_intent(&format!("work/unread-{n}"), "head-1"),
                HostActionStatus::Unknown {
                    reason: "response lost".into(),
                },
            );
        }
        let mut pending_ids = Vec::new();
        for n in 0..2 {
            pending_ids.push(insert_outbox_intent(
                &store,
                &w,
                push_intent(&format!("work/pending-{n}"), "head-2"),
                HostActionStatus::Pending,
            ));
        }
        let settings = settings();
        let report = run(&store, &settings, None, &mut || NOW);
        let outbox = &report.phases[4];
        assert_eq!(outbox.status, "completed");
        assert_eq!(
            outbox.processed,
            OUTBOX_ITEMS_PER_TICK + 2,
            "eight reads plus two writes"
        );
        assert!(
            outbox.deferred.is_empty(),
            "every item was handled this pass: {:?}",
            outbox.deferred
        );
        let intents = store.transact(|tx| tx.action_intents()).unwrap();
        let applied: Vec<&str> = intents
            .iter()
            .filter(|i| i.status == HostActionStatus::Applied)
            .map(|i| i.action_id.as_str())
            .collect();
        assert_eq!(
            applied,
            pending_ids.iter().map(String::as_str).collect::<Vec<_>>(),
            "the deferred-then-reached pending pushes were settled by the drain"
        );
        let failed = intents
            .iter()
            .filter(|i| matches!(i.status, HostActionStatus::Failed { .. }))
            .count();
        assert_eq!(failed, OUTBOX_ITEMS_PER_TICK);
    }

    #[test]
    fn a_scoped_pass_admits_only_the_named_work() {
        let store = SqliteStore::in_memory(4).unwrap();
        let (w1, e1) = submit(&store, "k-1");
        let (_w2, e2) = submit(&store, "k-2");
        let settings = settings();
        let report = run(&store, &settings, Some(&w1), &mut || NOW);
        assert_eq!(report.scope, Some(w1.0.clone()));
        assert_eq!(execution(&store, &e1).state, ExecutionState::Ready);
        assert_eq!(
            execution(&store, &e2).state,
            ExecutionState::Queued,
            "the other Work is untouched by the scoped pass"
        );
        let coverage = &report.phases[1];
        assert_eq!(coverage.phase, "review_coverage");
        assert_eq!(coverage.status, "skipped");
        assert_eq!(
            coverage.reason.as_deref(),
            Some("work_scope"),
            "the install-wide scan never runs inside a --work pass"
        );
        let retention = &report.phases[7];
        assert_eq!(retention.phase, "retention_sweep");
        assert_eq!(retention.status, "skipped");
        assert_eq!(retention.reason.as_deref(), Some("work_scope"));
        assert!(!report.aborted);
    }

    /// The coverage phase enumerates the fixture remote's open
    /// changes, classifies a never-reviewed `(change, head)` as
    /// `never_run`, and records exactly one arm — `source=reconciler`,
    /// the observed head as evidence — plus the per-head coverage
    /// row. A second pass over the same remote state mints nothing:
    /// the open arm covers the head and the coverage row records the
    /// `open_arm` dedup.
    #[test]
    fn the_coverage_phase_arms_an_uncovered_head_once() {
        let store = SqliteStore::in_memory(2).unwrap();
        let settings = settings();
        let repository = config().host.repository.clone();
        let change = ChangeRequestRef {
            repository: repository.clone(),
            change_request: ChangeRequestId::trusted("cr-9"),
            display_number: Some(9),
        };
        let actor = HostActorRef {
            host: HostInstanceId::trusted("host-local"),
            actor: HostActorId::trusted("bot-lane"),
        };
        let mut host = FixtureGithub::new();
        host.register_change(&change, "lane/cr-9", "main", "head-1", &actor);

        let first = run_supervised(&store, &settings, &mut host, None, &mut || NOW);
        assert_eq!(first.phases[1].phase, "review_coverage");
        assert_eq!(first.phases[1].status, "completed");
        assert_eq!(first.phases[1].processed, 1);

        let arms = store.transact(|tx| tx.review_arms()).unwrap();
        assert_eq!(arms.len(), 1, "exactly one arm for the uncovered head");
        assert_eq!(arms[0].change, change);
        assert_eq!(arms[0].event_head.object, "head-1");
        assert_eq!(arms[0].source, ArmSource::Reconciler);
        assert_eq!(arms[0].state, ArmState::Pending);

        let rows = store
            .transact(|tx| tx.review_coverage(&repository))
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].class, CoverageClass::NeverRun);
        assert_eq!(rows[0].head.object, "head-1");
        assert_eq!(
            rows[0].decision,
            format!("arm:{}", arms[0].arm_id),
            "the never_run emit names the minted arm"
        );

        let second = run_supervised(&store, &settings, &mut host, None, &mut || NOW);
        assert_eq!(second.phases[1].status, "completed");
        let arms_after = store.transact(|tx| tx.review_arms()).unwrap();
        assert_eq!(
            arms_after.len(),
            1,
            "the open arm covers the head — no second emit"
        );
        let rows = store
            .transact(|tx| tx.review_coverage(&repository))
            .unwrap();
        assert_eq!(rows.len(), 1, "the coverage row is overwritten in place");
        assert_eq!(rows[0].class, CoverageClass::Covered);
        assert_eq!(rows[0].decision, format!("open_arm:{}", arms[0].arm_id));
    }

    /// A malformed `[selector]` — which an absent
    /// `reconcile.repositories` resolves its managed set through — is
    /// a bounded `config_error` skip on the coverage phase, never a
    /// `run` startup abort or a per-tick pass abort: the same
    /// bounded-error rule the `propose` boundary applies. The pass
    /// starts, coverage reports the recorded reason, and every other
    /// phase still runs.
    #[test]
    fn a_malformed_selector_section_skips_only_the_coverage_phase() {
        let installation: workloop_config::Installation =
            serde_json::from_value(serde_json::json!({
                "actor_id": "op",
                "actor_kind": "human",
                "selector": "not-a-selector-object"
            }))
            .unwrap();
        let settings = PassSettings::from_installation(&installation, Vec::new())
            .expect("a bad selector never blocks run startup");
        let err = settings
            .reconcile
            .as_ref()
            .expect_err("the deferred resolution records the validation error");
        assert!(err.contains("selector"), "{err}");

        let store = SqliteStore::in_memory(2).unwrap();
        let report = run(&store, &settings, None, &mut || NOW);
        assert_eq!(report.phases[1].phase, "review_coverage");
        assert_eq!(report.phases[1].status, "skipped");
        assert_eq!(report.phases[1].reason.as_deref(), Some("config_error"));
        assert!(
            report.phases[1].held.iter().any(|h| h.contains("selector")),
            "the held detail names the failing section: {:?}",
            report.phases[1].held
        );
        assert!(!report.aborted, "the rest of the pass still runs");
        assert_eq!(report.phases[8].status, "completed");
    }

    #[test]
    fn a_phase_failure_aborts_the_pass_and_skips_the_rest() {
        let store = SqliteStore::in_memory(2).unwrap();
        let mut settings = settings();
        // Invalid retention bounds: the sweep refuses before any work,
        // the phase reports the failure, the pass aborts.
        settings.retention.max_bodies = 0;
        let report = run(&store, &settings, None, &mut || NOW);
        assert!(report.aborted);
        let retention = &report.phases[7];
        assert_eq!(retention.status, "failed");
        assert!(
            retention
                .reason
                .as_deref()
                .is_some_and(|r| r.contains("positive")),
            "{:?}",
            retention.reason
        );
        assert_eq!(report.phases[8].status, "skipped");
        assert_eq!(report.phases[8].reason.as_deref(), Some("pass_aborted"));
        // Earlier phases still reported their durable progress.
        assert_eq!(report.phases[0].status, "completed");
        assert_eq!(
            report.abort_reason().as_deref(),
            Some("tick aborted in phase retention_sweep")
        );
    }

    /// #601: one aborted pass degrades — the streak records the
    /// reason but does not exit the driver, and the next clean pass
    /// closes the streak. The reports are real `run_pass` output:
    /// the retention-bounds fault fails the sweep phase, the default
    /// settings pass completes all nine.
    #[test]
    fn a_single_aborted_pass_degrades_and_the_loop_continues() {
        let store = SqliteStore::in_memory(2).unwrap();
        let mut aborted_settings = settings();
        aborted_settings.retention.max_bodies = 0;

        let mut streak = AbortStreak::default();
        let first = run(&store, &aborted_settings, None, &mut || NOW);
        assert!(first.aborted);
        assert_eq!(
            streak.record(&first),
            None,
            "below the bound an aborted pass degrades to its own tick"
        );
        assert_eq!(
            streak.pending_reason(),
            Some("tick aborted in phase retention_sweep"),
            "an open streak still owes its reason to a run that ends on it"
        );

        let next = run(&store, &settings(), None, &mut || NOW);
        assert!(!next.aborted);
        assert_eq!(
            statuses(&next),
            vec!["completed"; PHASES.len()],
            "the next tick re-enters the full phase order"
        );
        assert_eq!(streak.record(&next), None);
        assert_eq!(streak.pending_reason(), None);
    }

    /// #601: a consecutive run of aborted passes reaching the named
    /// bound exits loud with the last abort reason — a persistently
    /// broken installation fails instead of spinning forever.
    #[test]
    fn consecutive_aborted_passes_exit_at_the_bound() {
        let store = SqliteStore::in_memory(2).unwrap();
        let mut aborted_settings = settings();
        aborted_settings.retention.max_bodies = 0;

        let mut streak = AbortStreak::default();
        for _ in 1..MAX_CONSECUTIVE_ABORTED_PASSES {
            let report = run(&store, &aborted_settings, None, &mut || NOW);
            assert_eq!(
                streak.record(&report),
                None,
                "below the bound every aborted pass degrades and continues"
            );
        }
        let report = run(&store, &aborted_settings, None, &mut || NOW);
        assert_eq!(
            streak.record(&report).as_deref(),
            Some("tick aborted in phase retention_sweep"),
            "the bound exits with the last abort reason"
        );
    }

    /// #601: only *consecutive* aborts reach the bound — a pass that
    /// ran at least one phase without a `failed` report closes the
    /// streak, so a transient burst separated by working ticks never
    /// accumulates to an exit. A shutdown-ended pass whose every
    /// phase was skipped before its slot ran no work: it is neither
    /// an abort nor evidence of health, so the streak stays open.
    #[test]
    fn a_non_aborted_pass_resets_the_consecutive_abort_streak() {
        let store = SqliteStore::in_memory(2).unwrap();
        let mut aborted_settings = settings();
        aborted_settings.retention.max_bodies = 0;

        let mut streak = AbortStreak::default();
        for _ in 1..MAX_CONSECUTIVE_ABORTED_PASSES {
            let report = run(&store, &aborted_settings, None, &mut || NOW);
            assert_eq!(streak.record(&report), None);
        }
        // One clean pass closes the streak entirely.
        let clean = run(&store, &settings(), None, &mut || NOW);
        assert_eq!(streak.record(&clean), None);
        assert_eq!(streak.pending_reason(), None);

        // Reopen the streak, then land a shutdown-ended pass: all nine
        // phases skipped before their slots — no phase ran, so the
        // report is no evidence the installation healed and the open
        // streak must survive it.
        let report = run(&store, &aborted_settings, None, &mut || NOW);
        assert_eq!(streak.record(&report), None);
        let shutdown = TickReport {
            schema_version: "1".into(),
            kind: "tick_report".into(),
            scope: None,
            started_unix_seconds: NOW,
            deadline_unix_seconds: NOW + TICK as i64,
            deadline_exceeded: false,
            aborted: false,
            stalls: Vec::new(),
            phases: PHASES
                .iter()
                .map(|name| PhaseReport::skipped(name, "shutdown"))
                .collect(),
        };
        assert_eq!(streak.record(&shutdown), None);
        assert_eq!(
            streak.pending_reason(),
            Some("tick aborted in phase retention_sweep"),
            "a pass that ran no phase leaves the streak open"
        );
        // The next working pass still closes it.
        let clean = run(&store, &settings(), None, &mut || NOW);
        assert_eq!(streak.record(&clean), None);
        assert_eq!(streak.pending_reason(), None);

        // The fresh streak counts from zero — reaching the bound again
        // needs the full run of consecutive aborts.
        for _ in 1..MAX_CONSECUTIVE_ABORTED_PASSES {
            let report = run(&store, &aborted_settings, None, &mut || NOW);
            assert_eq!(
                streak.record(&report),
                None,
                "the reset streak counts consecutive aborts only"
            );
        }
        let report = run(&store, &aborted_settings, None, &mut || NOW);
        assert_eq!(
            streak.record(&report).as_deref(),
            Some("tick aborted in phase retention_sweep")
        );
    }

    /// #601: an open abort streak suppresses intake scheduling at the
    /// pass boundary exactly as inside the idle gap. A pass that ran
    /// no phase — every entry `shutdown`-skipped before its slot — is
    /// no evidence of health: it must not re-open scheduling while
    /// the streak's reason is still pending. Only a pass that
    /// completed at least one phase closes the streak and re-opens
    /// scheduling.
    #[test]
    fn an_open_abort_streak_suppresses_pass_boundary_intake() {
        let store = SqliteStore::in_memory(2).unwrap();
        let mut aborted_settings = settings();
        aborted_settings.retention.max_bodies = 0;

        // No streak yet: a clean pass may evaluate scheduling.
        let mut streak = AbortStreak::default();
        let clean = run(&store, &settings(), None, &mut || NOW);
        assert_eq!(streak.record(&clean), None);
        assert!(streak.may_schedule_intake(&clean));

        // An aborted pass opens the streak and suppresses scheduling.
        let aborted = run(&store, &aborted_settings, None, &mut || NOW);
        assert!(aborted.aborted);
        assert_eq!(streak.record(&aborted), None);
        assert!(
            !streak.may_schedule_intake(&aborted),
            "a faulted pass launches no selector"
        );

        // A shutdown-boundary pass ran no work: the streak stays open
        // and scheduling stays suppressed — the same suppression the
        // idle gap applies.
        let shutdown = TickReport {
            schema_version: "1".into(),
            kind: "tick_report".into(),
            scope: None,
            started_unix_seconds: NOW,
            deadline_unix_seconds: NOW + TICK as i64,
            deadline_exceeded: false,
            aborted: false,
            stalls: Vec::new(),
            phases: PHASES
                .iter()
                .map(|name| PhaseReport::skipped(name, "shutdown"))
                .collect(),
        };
        assert_eq!(streak.record(&shutdown), None);
        assert!(
            !streak.may_schedule_intake(&shutdown),
            "a zero-phase pass inside an open streak launches no intake"
        );

        // The next clean pass closes the streak and re-opens
        // scheduling.
        let clean = run(&store, &settings(), None, &mut || NOW);
        assert_eq!(streak.record(&clean), None);
        assert!(streak.may_schedule_intake(&clean));
    }

    /// #601 review: the degraded-pass diagnostic names only the pass
    /// that itself aborted while the loop continues. A streak left
    /// open by an earlier abort must not stamp a later pass that ran
    /// no work — every phase `shutdown`-skipped before its slot —
    /// with a reason it did not earn, and a run that ends on the
    /// pass reports the pending reason in its terminal envelope
    /// rather than printing a `; continuing` it will not do.
    #[test]
    fn the_degraded_notice_names_only_an_aborted_pass_the_loop_survives() {
        let store = SqliteStore::in_memory(2).unwrap();
        let mut aborted_settings = settings();
        aborted_settings.retention.max_bodies = 0;

        let mut streak = AbortStreak::default();
        let aborted = run(&store, &aborted_settings, None, &mut || NOW);
        assert_eq!(streak.record(&aborted), None);
        assert_eq!(
            streak.degraded_notice(&aborted, true),
            Some("tick aborted in phase retention_sweep"),
            "the pass that aborted reports its own degradation"
        );
        // `run_continues = false` folds both run-ending causes the
        // call site computes — a bounded run's last pass and a pass
        // already under shutdown — into the same None: either way the
        // terminal envelope reports the pending reason.
        assert_eq!(
            streak.degraded_notice(&aborted, false),
            None,
            "a run ending on this pass reports the reason terminally"
        );

        // A second consecutive abort replaces the pending reason: the
        // notice names THIS pass's abort, never a stale earlier one.
        let second = TickReport {
            schema_version: "1".into(),
            kind: "tick_report".into(),
            scope: None,
            started_unix_seconds: NOW,
            deadline_unix_seconds: NOW + TICK as i64,
            deadline_exceeded: false,
            aborted: true,
            stalls: Vec::new(),
            phases: PHASES
                .iter()
                .enumerate()
                .map(|(i, name)| match i {
                    0 => PhaseReport::completed(name),
                    1 => PhaseReport::failed(name, "synthetic"),
                    _ => PhaseReport::skipped(name, "pass_aborted"),
                })
                .collect(),
        };
        assert_eq!(streak.record(&second), None);
        assert_eq!(
            streak.degraded_notice(&second, true),
            Some("tick aborted in phase review_coverage"),
            "a later abort notices its own reason, not the first pass's"
        );

        // A later pass that ran no work inside the open streak has no
        // abort reason of its own: it prints no degraded line while
        // the streak still owes the earlier reason to the terminal
        // envelope.
        let shutdown = TickReport {
            schema_version: "1".into(),
            kind: "tick_report".into(),
            scope: None,
            started_unix_seconds: NOW,
            deadline_unix_seconds: NOW + TICK as i64,
            deadline_exceeded: false,
            aborted: false,
            stalls: Vec::new(),
            phases: PHASES
                .iter()
                .map(|name| PhaseReport::skipped(name, "shutdown"))
                .collect(),
        };
        assert_eq!(streak.record(&shutdown), None);
        assert_eq!(
            streak.degraded_notice(&shutdown, true),
            None,
            "a zero-phase pass inside an open streak owns no degraded line"
        );
        assert_eq!(
            streak.pending_reason(),
            Some("tick aborted in phase review_coverage"),
            "the open streak still owes its reason to a run that ends on it"
        );
    }

    #[test]
    fn the_tick_report_is_a_single_json_object() {
        let store = SqliteStore::in_memory(2).unwrap();
        let settings = settings();
        let report = run(&store, &settings, None, &mut || NOW);
        let value = serde_json::to_value(&report).unwrap();
        assert_eq!(value["schema_version"], "1");
        assert_eq!(value["kind"], "tick_report");
        assert!(value["phases"].as_array().unwrap().len() == 9);
        assert_eq!(value["aborted"], false);
    }

    #[test]
    fn a_shutdown_signal_stops_the_pass_at_the_phase_boundary() {
        let store = SqliteStore::in_memory(2).unwrap();
        let settings = settings();
        // The signal lands at the boundary before phase 4: the first
        // three phases finish the work they already started, the
        // remaining five report `shutdown` and are never started —
        // the unconditional sweep and Attention phases included.
        let checks = std::cell::Cell::new(0u32);
        let shutdown = || {
            checks.set(checks.get() + 1);
            checks.get() > 3
        };
        let mut host = FixtureGithub::new();
        let state_root = pass_state_root();
        let report = run_pass(
            &mut Pass {
                store: &store,
                config: &config(),
                settings: &settings,
                supervisor: None,
                host: &mut host,
                state_root: state_root.as_path(),
                schedule: &mut TickSchedule::default(),
            },
            None,
            &mut || NOW,
            &shutdown,
        );
        assert_eq!(
            statuses(&report),
            vec![
                "completed",
                "completed",
                "completed",
                "skipped",
                "skipped",
                "skipped",
                "skipped",
                "skipped",
                "skipped",
            ],
            "the pass ends at the phase boundary: {:?}",
            report.phases
        );
        for phase in &report.phases[3..] {
            assert_eq!(phase.reason.as_deref(), Some("shutdown"), "{:?}", phase);
        }
        assert!(!report.aborted, "shutdown is not a phase failure");
        assert!(!report.deadline_exceeded);
        assert_eq!(report.abort_reason(), None);
        assert_eq!(report.schema_version, "1");
    }

    /// A source read that moved between the ready commit and the launch
    /// holds the durable request: refresh reports the change, the
    /// Execution holds for reapproval, and the recorded request's
    /// Invocation is abandoned without ever spawning a writer.
    #[test]
    fn a_source_change_between_ready_and_spawn_never_launches_a_writer() {
        let store = SqliteStore::in_memory(1).unwrap();
        let (w, e) = submit_with_sources(&store, "k-hold", vec![source(9, "rev-1", "d-1")]);
        let settings = settings();
        let root = tmp_root("hold");
        let mut host = FixtureGithub::new();
        host.set_issue(&issue(9), "rev-1", "d-1", IssueState::Open);

        // Pass 1 — matching read admits: queued→ready, capacity and the
        // durable request committed. No supervisor this pass: the driver
        // ends here, as a crash between the ready commit and the launch
        // would leave it.
        let sup = supervisor("hang", root.clone());
        run_supervised(&store, &settings, &mut host, None, &mut || NOW);
        assert_eq!(execution(&store, &e).state, ExecutionState::Ready);

        // The source moved under the approved spec; the next pass reads it.
        host.set_issue(&issue(9), "rev-2", "d-2", IssueState::Open);
        run_supervised(&store, &settings, &mut host, Some(&sup), &mut || NOW);

        let execution = execution(&store, &e);
        assert_eq!(
            execution.state,
            ExecutionState::Paused,
            "the hold settles after the unlaunched request is abandoned"
        );
        assert_eq!(
            execution.repair_prerequisites,
            vec![RepairPrerequisite::SpecReapproval]
        );
        let work = store.transact(|tx| tx.work(&w)).unwrap().unwrap();
        assert_eq!(work.source_gate, SourceGate::Changed);
        let invocations = store
            .transact(|tx| tx.invocations_for_execution(&e))
            .unwrap();
        assert_eq!(invocations.len(), 1, "one recorded Invocation, never two");
        assert_eq!(invocations[0].state, InvocationState::Abandoned);
        assert!(
            invocations[0].process_identity.is_none(),
            "no writer ever existed for the held request"
        );
        assert_eq!(
            execution.invocations_used, 1,
            "the charged admission survives — no budget reset"
        );
        assert!(
            store.transact(|tx| tx.slot_holders()).unwrap().is_empty(),
            "the slot is released once no writer can exist"
        );
    }

    /// Phase 1 retains every successfully-read issue source as an
    /// immutable snapshot body under the CAS root: the catalogue row
    /// resolves by the spec-bound lookup path, the file on disk
    /// verifies against the catalogue identity, and a later pass over
    /// unchanged state re-registers the same body as a replay.
    #[test]
    fn a_source_refresh_retains_the_issue_snapshot_body_for_dispatch() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (_w, _e) = submit_with_sources(&store, "k-snap", vec![source(9, "rev-1", "d-1")]);
        let settings = settings();
        let mut host = FixtureGithub::new();
        host.set_issue_content(
            &issue(9),
            "rev-1",
            "the title",
            "the body",
            IssueState::Open,
        );
        let state_root = pass_state_root();
        let mut clock = || NOW;
        run_pass(
            &mut Pass {
                store: &store,
                config: &config(),
                settings: &settings,
                supervisor: None,
                host: &mut host,
                state_root: state_root.as_path(),
                schedule: &mut TickSchedule::default(),
            },
            None,
            &mut clock,
            &|| false,
        );

        let snapshot = IssueSnapshotBody::new(
            WireIssue {
                host: "host-local".into(),
                repository: "local-repo".into(),
                issue: "issue-9".into(),
            },
            "rev-1",
            "the title",
            "the body",
            issue_content_digest("the title", "the body"),
        );
        let path = snapshot.retained_path();
        let entry = store
            .catalogue_entry_at(CAS_CATEGORY, &path)
            .unwrap()
            .expect("the read issue's snapshot is retained");
        assert_eq!(entry.state, "present");
        assert_eq!(entry.category, CAS_CATEGORY);
        // The file under the CAS root resolves to verified bytes.
        let bodies = BodyStore::new(state_root.clone());
        let resolved = bodies
            .resolve_at(&store, CAS_CATEGORY, &path)
            .unwrap()
            .expect("present");
        assert_eq!(resolved.bytes, snapshot.canonical_bytes());
        assert_eq!(resolved.body_id, entry.body_id);

        // A second pass over unchanged state replays the same body —
        // no duplicate row, no rewritten file.
        run_pass(
            &mut Pass {
                store: &store,
                config: &config(),
                settings: &settings,
                supervisor: None,
                host: &mut host,
                state_root: state_root.as_path(),
                schedule: &mut TickSchedule::default(),
            },
            None,
            &mut clock,
            &|| false,
        );
        let entry2 = store
            .catalogue_entry_at(CAS_CATEGORY, &path)
            .unwrap()
            .expect("still retained");
        assert_eq!(entry2.body_id, entry.body_id);
        assert_eq!(entry2.bytes, entry.bytes);
    }

    /// #329 review: snapshot retention is charged to the refresh
    /// item loop, before the read's observation is ingested. A slow
    /// retention that consumes the remaining class window stops the
    /// next source as deferred, and the ingested observation has its
    /// snapshot already retained.
    #[test]
    fn source_refresh_charges_snapshot_retention_to_the_window_between_items() {
        let store = SqliteStore::in_memory(8).unwrap();
        let (w, _e) = submit_with_sources(
            &store,
            "k-retain-window",
            (0..3).map(|n| source(400 + n, "rev-1", "d-1")).collect(),
        );
        let mut host = FixtureGithub::new();
        for n in 0..3 {
            host.set_issue_content(&issue(400 + n), "rev-1", "title", "body", IssueState::Open);
        }
        let state_root = pass_state_root();
        let now = std::cell::Cell::new(NOW);
        let deadline = NOW + 4;
        let mut retained = Vec::new();
        let report = host
            .refresh_sources_retaining(
                &store,
                &config(),
                &mut || now.get(),
                Some(deadline),
                None,
                &mut |read, timestamp| {
                    retain_issue_snapshot(&store, &state_root, &read, timestamp)?;
                    retained.push(read.issue.issue.as_str().to_string());
                    // Retention consumed the remaining class window.
                    now.set(deadline);
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(
            retained,
            vec!["issue-400".to_string()],
            "only the read whose retention completed inside the window retained"
        );
        assert_eq!(
            report.deferred.len(),
            2,
            "the next two sources defer after retention consumes the window: {report:?}"
        );
        assert!(report.deadline_cut, "{report:?}");
        let observations = store.transact(|tx| tx.observations_for_work(&w)).unwrap();
        let ingested_issues: Vec<String> = observations
            .iter()
            .filter_map(|o| match &o.fact {
                ObservationFact::Issue { issue, .. } => Some(issue.issue.as_str().to_string()),
                _ => None,
            })
            .collect();
        assert_eq!(
            ingested_issues,
            vec!["issue-400".to_string()],
            "no deferred source ingested an observation"
        );
        let retained_snapshot = IssueSnapshotBody::new(
            WireIssue {
                host: "host-local".into(),
                repository: "local-repo".into(),
                issue: "issue-400".into(),
            },
            "rev-1",
            "title",
            "body",
            issue_content_digest("title", "body"),
        );
        assert!(
            store
                .catalogue_entry_at(CAS_CATEGORY, &retained_snapshot.retained_path())
                .unwrap()
                .is_some(),
            "every ingested observation's snapshot is already retained"
        );
    }

    /// A retention fault aborts the refresh before the read's
    /// observation is ingested — an unretained read never becomes
    /// dispatchable material.
    #[test]
    fn a_snapshot_retention_fault_aborts_before_ingesting_the_observation() {
        let store = SqliteStore::in_memory(8).unwrap();
        let (w, _e) = submit_with_sources(
            &store,
            "k-retain-fault",
            (0..2).map(|n| source(410 + n, "rev-1", "d-1")).collect(),
        );
        let mut host = FixtureGithub::new();
        for n in 0..2 {
            host.set_issue_content(&issue(410 + n), "rev-1", "title", "body", IssueState::Open);
        }
        let state_root = pass_state_root();
        let mut calls = 0usize;
        let error = host
            .refresh_sources_retaining(
                &store,
                &config(),
                &mut || NOW,
                None,
                None,
                &mut |read, timestamp| {
                    calls += 1;
                    if calls == 2 {
                        return Err(StoreError::Internal {
                            detail: "retention fault".into(),
                        });
                    }
                    retain_issue_snapshot(&store, &state_root, &read, timestamp)
                },
            )
            .unwrap_err();
        assert!(
            error.to_string().contains("retention fault"),
            "the retention fault surfaces: {error}"
        );
        assert_eq!(calls, 2, "the first snapshot retained, the second faulted");
        let observations = store.transact(|tx| tx.observations_for_work(&w)).unwrap();
        let ingested_issues: Vec<String> = observations
            .iter()
            .filter_map(|o| match &o.fact {
                ObservationFact::Issue { issue, .. } => Some(issue.issue.as_str().to_string()),
                _ => None,
            })
            .collect();
        assert_eq!(
            ingested_issues,
            vec!["issue-410".to_string()],
            "the faulted read's observation was never ingested without its snapshot"
        );
    }

    /// A crash after the queued→ready commit replays the durable request
    /// exactly once on the next pass: the supervisor reconciles the
    /// recorded request and launches a single writer.
    #[test]
    fn a_request_persisted_before_a_crash_launches_once_on_restart() {
        let store = SqliteStore::in_memory(1).unwrap();
        let (w, e) = submit_with_sources(&store, "k-replay", vec![source(9, "rev-1", "d-1")]);
        let settings = settings();
        let root = tmp_root("replay");
        let mut host = FixtureGithub::new();
        host.set_issue(&issue(9), "rev-1", "d-1", IssueState::Open);

        // Pass 1 without supervision commits ready + request.
        run_supervised(&store, &settings, &mut host, None, &mut || NOW);
        assert_eq!(execution(&store, &e).state, ExecutionState::Ready);
        assert_eq!(
            store.transact(|tx| tx.pending_requests()).unwrap().len(),
            1,
            "the durable request survives the crash"
        );

        // Restart: a new supervisor replays the request log and launches
        // exactly one writer for it.
        let sup = supervisor("clean-exit", root.clone());
        run_supervised(&store, &settings, &mut host, Some(&sup), &mut || NOW + 1);
        let invocations = store
            .transact(|tx| tx.invocations_for_execution(&e))
            .unwrap();
        let coding: Vec<_> = invocations
            .iter()
            .filter(|i| i.role == InvocationRole::Coding)
            .collect();
        assert_eq!(coding.len(), 1, "one Invocation per request");
        assert!(
            coding[0].process_identity.is_some(),
            "the replayed request produced exactly one writer"
        );
        let execution = execution(&store, &e);
        // The replayed coding admission is the first charge; when the
        // exit lands inside this pass the publish gate may also admit
        // the pre-publication invariant check — a distinct pending
        // request, never a second writer for the replayed one.
        let pending = store.transact(|tx| tx.pending_requests()).unwrap();
        assert!(
            pending
                .iter()
                .all(|r| r.role == InvocationRole::InvariantCheck),
            "the only follow-up request is the invariant check"
        );
        assert_eq!(
            execution.invocations_used,
            1 + pending.len() as u32,
            "admissions equal the consumed coding request plus any pending check"
        );
        assert!(execution.started_seq.is_some());
        let usage = store.transact(|tx| tx.work_usage(&w)).unwrap().unwrap();
        assert_eq!(
            usage.first_dispatch_unix_seconds,
            Some(NOW),
            "the budget anchor is the first dispatch, never re-armed by restart"
        );
    }

    /// A crash between Invocation persist and spawn leaves the start
    /// unprovable: the next pass reports the process state unknown, the
    /// Execution stays owned and uncertain, and no second writer is
    /// launched — restart after restart.
    #[test]
    fn a_spawn_with_no_recorded_identity_recovers_uncertain_without_a_second_writer() {
        let store = SqliteStore::in_memory(1).unwrap();
        let (_w, e) = submit(&store, "k-nearspawn");
        let settings = settings();
        let root = tmp_root("nearspawn");
        let mut host = FixtureGithub::new();

        // Pass 1 commits ready + request; the "crash" then consumes the
        // request and persists a prepared Invocation without ever
        // reaching the spawn.
        run_supervised(&store, &settings, &mut host, None, &mut || NOW);
        let request = store
            .transact(|tx| {
                Ok(tx
                    .pending_requests()?
                    .into_iter()
                    .next()
                    .expect("one request"))
            })
            .unwrap();
        store
            .transact(|tx| {
                let inv_id = tx.alloc_id("inv")?;
                tx.apply(&Effect::InsertInvocation {
                    invocation: Invocation {
                        id: InvocationId(inv_id),
                        request_id: request.request_id.clone(),
                        execution_id: e.clone(),
                        role: InvocationRole::Coding,
                        state: InvocationState::Prepared,
                        process_identity: None,
                        descendants: vec![],
                        required_artifacts: vec![],
                        evidence_refs: vec![],
                    },
                })?;
                tx.apply(&Effect::MarkRequestConsumed {
                    request_id: request.request_id.clone(),
                })?;
                Ok(())
            })
            .unwrap();

        let sup = supervisor("hang", root.clone());
        run_supervised(&store, &settings, &mut host, Some(&sup), &mut || NOW + 1);
        let after = execution(&store, &e);
        assert_eq!(
            after.state,
            ExecutionState::Uncertain,
            "an unprovable start is uncertainty, never assumed death or success"
        );
        let invocations = store
            .transact(|tx| tx.invocations_for_execution(&e))
            .unwrap();
        assert_eq!(
            invocations.len(),
            1,
            "no second writer while the start is unproven"
        );
        assert!(invocations[0].process_identity.is_none());
        assert_eq!(after.invocations_used, 1);

        // Another restart cannot resurrect or duplicate the writer.
        run_supervised(&store, &settings, &mut host, Some(&sup), &mut || NOW + 2);
        assert_eq!(execution(&store, &e).state, ExecutionState::Uncertain);
        assert_eq!(
            store
                .transact(|tx| tx.invocations_for_execution(&e))
                .unwrap()
                .len(),
            1
        );
    }

    /// A pending intent that fails the credential gate is reported by
    /// both the reconcile pass and the apply drain; the phase lists and
    /// counts it once, alongside genuinely distinct blocks and skips.
    #[test]
    fn outbox_held_dedupes_credential_blocks_across_both_passes() {
        let block = |action_id: &str| workloop_github::fixture::CredentialBlock {
            action_id: action_id.into(),
            code: "credential.missing",
        };
        let reconciled = ReconcileReport {
            credential_blocked: vec![block("act-1"), block("act-2"), block("act-4")],
            ..Default::default()
        };
        let applied = OutboxReport {
            credential_blocked: vec![block("act-1")],
            skipped: vec![
                workloop_github::fixture::SkippedIntent {
                    action_id: "act-3".into(),
                    reason: "missing_execution",
                },
                workloop_github::fixture::SkippedIntent {
                    action_id: "act-4".into(),
                    reason: "host_write_denied",
                },
            ],
            ..Default::default()
        };
        let (held, credential_blocked) = outbox_held(&reconciled, &applied);
        assert_eq!(
            credential_blocked, 2,
            "one intent blocked once, and a credential block shadowed by              the drain's routing verdict is not counted"
        );
        assert_eq!(
            held,
            vec![
                "act-1:credential.missing".to_string(),
                "act-2:credential.missing".to_string(),
                "act-3:missing_execution".to_string(),
                "act-4:host_write_denied".to_string(),
            ],
            "act-4 is held once under the drain's verdict, not twice with              contradictory reasons"
        );
    }

    #[test]
    fn the_shutdown_handler_records_a_signal_without_killing_the_process() {
        install_shutdown_handler().expect("the handler installs");
        unsafe { libc::raise(libc::SIGINT) };
        assert!(
            shutdown_requested(),
            "SIGINT is recorded for the next phase boundary instead of \
             taking the default mid-phase kill disposition"
        );
    }

    /// A one-shot fault armed on one transport operation: `Refuse`
    /// answers before any effect lands, `Lose` performs the effect
    /// and then loses the response — the `unknown` receipt path.
    #[derive(Clone)]
    enum ArmedFault {
        Refuse(ApiError),
        Lose(ApiError),
    }

    #[derive(Default, Clone)]
    struct FakeGitHub {
        repo_ok: bool,
        issues: std::collections::HashMap<String, Result<RemoteIssue, ApiError>>,
        pulls: std::collections::HashMap<String, Result<RemotePull, ApiError>>,
        branches: std::collections::HashMap<String, Result<Option<String>, ApiError>>,
        checks: std::collections::HashMap<String, Result<Vec<RemoteCheckRun>, ApiError>>,
        reviews: std::collections::HashMap<String, Result<Vec<RemoteReview>, ApiError>>,
        findings: std::collections::HashMap<String, Result<Vec<RemoteReviewFinding>, ApiError>>,
        deadlines: Vec<Option<std::time::Instant>>,
        /// `(repository, change id)` → posted comments, in order.
        comments: std::collections::HashMap<String, Vec<RemoteComment>>,
        /// `thread id` → stored review thread.
        threads: std::collections::HashMap<String, RemoteReviewThread>,
        /// Reply identities for `reply_on_thread`.
        reply_seq: u64,
        /// Review identities for `publish_review`.
        review_seq: u64,
        /// `child object` → `parent object` — the ancestry
        /// `contains_revision` walks.
        parents: std::collections::HashMap<String, String>,
        pull_seq: u64,
        comment_seq: u64,
        /// One-shot armed faults per operation name.
        armed: std::collections::HashMap<String, ArmedFault>,
        /// The permission bits `read_permissions` reports.
        permissions: RepositoryPermissions,
        /// The login `viewer()` attests — the ambient identity the
        /// double models; `bot-pub` (the suite's bound publisher)
        /// by default.
        viewer: Option<String>,
        /// The canonical host instance `configured_host_instance`
        /// reports — github.com unless a test serves another
        /// endpoint; `production_adapter` sets it to the bound host.
        host_instance: Option<HostInstanceId>,
    }

    impl FakeGitHub {
        fn new() -> Self {
            Self {
                repo_ok: true,
                permissions: RepositoryPermissions {
                    push: true,
                    pull: true,
                    evidence: PermissionEvidence::Collaborator,
                },
                ..Default::default()
            }
        }

        fn pull(head_sha: &str) -> RemotePull {
            RemotePull {
                id: "pr-1".into(),
                display_number: 1,
                head_sha: head_sha.into(),
                source_branch: "work/w".into(),
                target_branch: "main".into(),
                title: "t".into(),
                body: String::new(),
                state: PullState::Open,
                merged: false,
                draft: Some(true),
                mergeable: None,
                mergeable_state: String::new(),
                base_sha: String::new(),
                conflicting_paths: vec![],
            }
        }

        /// Arm a one-shot fault on `op`: the next call refuses before
        /// any effect (`Refuse`) or lands the effect and loses the
        /// response (`Lose`).
        fn arm(&mut self, op: &str, fault: ArmedFault) {
            self.armed.insert(op.to_string(), fault);
        }

        /// Take the armed fault for `op`, if any — one-shot.
        fn take_fault(&mut self, op: &str) -> Option<ArmedFault> {
            self.armed.remove(op)
        }

        /// The branch head the remote records, `None` when absent.
        fn branch_head(&self, repository: &RepositoryRef, branch: &str) -> Option<String> {
            match self.branches.get(&format!("{repository}:{branch}")) {
                Some(Ok(head)) => head.clone(),
                _ => None,
            }
        }

        /// Seed `(repository, branch)` at `head` for write guards.
        fn seed_branch_head(&mut self, repository: &RepositoryRef, branch: &str, head: &str) {
            self.branches
                .insert(format!("{repository}:{branch}"), Ok(Some(head.to_string())));
        }
    }

    impl GitHubApi for FakeGitHub {
        fn configured_host_instance(&self) -> HostInstanceId {
            self.host_instance
                .clone()
                .unwrap_or_else(|| HostInstanceId::trusted("github.com"))
        }

        fn read_repository(
            &mut self,
            _repository: &RepositoryRef,
        ) -> Result<Option<String>, ApiError> {
            if self.repo_ok {
                Ok(Some("default-head".into()))
            } else {
                Err(ApiError::Unknown {
                    reason: "outage".into(),
                    deadline_cut: None,
                })
            }
        }

        fn read_permissions(
            &mut self,
            _repository: &RepositoryRef,
        ) -> Result<RepositoryPermissions, ApiError> {
            if let Some(fault) = self.take_fault("read_permissions") {
                return Err(match fault {
                    ArmedFault::Refuse(e) | ArmedFault::Lose(e) => e,
                });
            }
            Ok(self.permissions.clone())
        }

        fn read_branch(
            &mut self,
            repository: &RepositoryRef,
            branch: &str,
        ) -> Result<Option<String>, ApiError> {
            self.branches
                .get(&format!("{repository}:{branch}"))
                .cloned()
                .unwrap_or_else(|| {
                    Err(ApiError::Unknown {
                        reason: "branch read unsupported".into(),
                        deadline_cut: None,
                    })
                })
        }

        fn write_ref(
            &mut self,
            repository: &RepositoryRef,
            branch: &str,
            new_head: &str,
            expected_prior: Option<&str>,
        ) -> Result<String, ApiError> {
            let fault = self.take_fault("write_ref");
            let lost = match &fault {
                Some(ArmedFault::Refuse(e)) => return Err(e.clone()),
                Some(ArmedFault::Lose(e)) => Some(e.clone()),
                None => None,
            };
            let key = format!("{repository}:{branch}");
            let current = match self.branches.get(&key) {
                Some(Ok(head)) => head.clone(),
                Some(Err(e)) => return Err(e.clone()),
                None => None,
            };
            if current.as_deref() != expected_prior {
                return Err(ApiError::Refused {
                    reason: "stale_head".into(),
                });
            }
            self.branches.insert(key, Ok(Some(new_head.to_string())));
            if let Some(e) = lost {
                return Err(e);
            }
            Ok(new_head.to_string())
        }

        fn read_pull(
            &mut self,
            repository: &RepositoryRef,
            change_id: &ChangeRequestId,
        ) -> Result<RemotePull, ApiError> {
            self.pulls
                .get(&format!("{repository}:{}", change_id.as_str()))
                .cloned()
                .unwrap_or_else(|| {
                    Err(ApiError::Unknown {
                        reason: "outage".into(),
                        deadline_cut: None,
                    })
                })
        }

        fn open_pull(
            &mut self,
            repository: &RepositoryRef,
            source_branch: &str,
            target_branch: &str,
            title: &str,
            body: &str,
        ) -> Result<RemotePull, ApiError> {
            let fault = self.take_fault("open_pull");
            let lost = match &fault {
                Some(ArmedFault::Refuse(e)) => return Err(e.clone()),
                Some(ArmedFault::Lose(e)) => Some(e.clone()),
                None => None,
            };
            let prefix = format!("{repository}:");
            let duplicate = self.pulls.iter().any(|(key, p)| {
                key.starts_with(&prefix)
                    && matches!(p, Ok(pull)
                        if pull.source_branch == source_branch
                            && pull.target_branch == target_branch
                            && !pull.merged)
            });
            if duplicate {
                return Err(ApiError::Refused {
                    reason: "pull request already exists".into(),
                });
            }
            self.pull_seq += 1;
            let head_sha = self
                .branch_head(repository, source_branch)
                .unwrap_or_default();
            let pull = RemotePull {
                id: format!("pr-{}", self.pull_seq),
                display_number: self.pull_seq,
                head_sha,
                source_branch: source_branch.to_string(),
                target_branch: target_branch.to_string(),
                title: title.to_string(),
                body: body.to_string(),
                state: PullState::Open,
                merged: false,
                draft: Some(true),
                mergeable: None,
                mergeable_state: String::new(),
                base_sha: String::new(),
                conflicting_paths: vec![],
            };
            self.pulls
                .insert(format!("{repository}:{}", pull.id), Ok(pull.clone()));
            if let Some(e) = lost {
                return Err(e);
            }
            Ok(pull)
        }

        fn update_pull(
            &mut self,
            repository: &RepositoryRef,
            change_id: &ChangeRequestId,
            title: Option<&str>,
            body: Option<&str>,
        ) -> Result<RemotePull, ApiError> {
            let fault = self.take_fault("update_pull");
            let lost = match &fault {
                Some(ArmedFault::Refuse(e)) => return Err(e.clone()),
                Some(ArmedFault::Lose(e)) => Some(e.clone()),
                None => None,
            };
            let key = format!("{repository}:{}", change_id.as_str());
            let mut pull = match self.pulls.get(&key) {
                Some(Ok(pull)) => pull.clone(),
                Some(Err(e)) => return Err(e.clone()),
                None => {
                    return Err(ApiError::Refused {
                        reason: "pull not found".into(),
                    });
                }
            };
            if let Some(title) = title {
                pull.title = title.to_string();
            }
            if let Some(body) = body {
                pull.body = body.to_string();
            }
            self.pulls.insert(key, Ok(pull.clone()));
            if let Some(e) = lost {
                return Err(e);
            }
            Ok(pull)
        }

        fn comment_on_pull(
            &mut self,
            repository: &RepositoryRef,
            change_id: &ChangeRequestId,
            marker: &str,
            body: &str,
        ) -> Result<RemoteComment, ApiError> {
            let fault = self.take_fault("comment_on_pull");
            let lost = match &fault {
                Some(ArmedFault::Refuse(e)) => return Err(e.clone()),
                Some(ArmedFault::Lose(e)) => Some(e.clone()),
                None => None,
            };
            self.comment_seq += 1;
            let comment = RemoteComment {
                comment_id: format!("c-{}", self.comment_seq),
                marker: marker.to_string(),
                body: body.to_string(),
                author: self.viewer.clone().unwrap_or_else(|| "bot-pub".into()),
            };
            self.comments
                .entry(format!("{repository}:{}", change_id.as_str()))
                .or_default()
                .push(comment.clone());
            if let Some(e) = lost {
                return Err(e);
            }
            Ok(comment)
        }

        fn find_comment(
            &mut self,
            repository: &RepositoryRef,
            change_id: &ChangeRequestId,
            marker: &str,
            author: Option<&str>,
        ) -> Result<Option<RemoteComment>, ApiError> {
            let fault = self.take_fault("find_comment");
            if let Some(ArmedFault::Refuse(e)) | Some(ArmedFault::Lose(e)) = &fault {
                return Err(e.clone());
            }
            let found = self
                .comments
                .get(&format!("{repository}:{}", change_id.as_str()))
                .and_then(|comments| {
                    comments
                        .iter()
                        .find(|c| c.marker == marker && author.is_none_or(|a| c.author == a))
                        .cloned()
                });
            Ok(found)
        }

        fn update_comment(
            &mut self,
            _repository: &RepositoryRef,
            comment_id: &str,
            marker: &str,
            body: &str,
        ) -> Result<RemoteComment, ApiError> {
            let fault = self.take_fault("update_comment");
            let lost = match &fault {
                Some(ArmedFault::Refuse(e)) => return Err(e.clone()),
                Some(ArmedFault::Lose(e)) => Some(e.clone()),
                None => None,
            };
            let Some(comment) = self
                .comments
                .values_mut()
                .flat_map(|comments| comments.iter_mut())
                .find(|c| c.comment_id == comment_id)
            else {
                return Err(ApiError::Refused {
                    reason: "comment not found".into(),
                });
            };
            comment.body = body.to_string();
            comment.marker = marker.to_string();
            let updated = comment.clone();
            if let Some(e) = lost {
                return Err(e);
            }
            Ok(updated)
        }

        fn list_pulls_on_branch(
            &mut self,
            repository: &RepositoryRef,
            source_branch: &str,
            head_sha: Option<&str>,
        ) -> Result<Vec<RemotePull>, ApiError> {
            let fault = self.take_fault("list_pulls_on_branch");
            if let Some(ArmedFault::Refuse(e)) | Some(ArmedFault::Lose(e)) = &fault {
                return Err(e.clone());
            }
            let prefix = format!("{repository}:");
            Ok(self
                .pulls
                .iter()
                .filter(|(key, _)| key.starts_with(&prefix))
                .filter_map(|(_, p)| match p {
                    Ok(pull)
                        if pull.source_branch == source_branch
                            && head_sha.is_none_or(|sha| pull.head_sha == sha) =>
                    {
                        Some(pull.clone())
                    }
                    _ => None,
                })
                .collect())
        }

        fn check_runs(
            &mut self,
            repository: &RepositoryRef,
            head_sha: &str,
        ) -> Result<Vec<RemoteCheckRun>, ApiError> {
            self.checks
                .get(&format!("{repository}:{head_sha}"))
                .cloned()
                .unwrap_or(Ok(vec![]))
        }

        fn reviews(
            &mut self,
            repository: &RepositoryRef,
            change_id: &ChangeRequestId,
        ) -> Result<Vec<RemoteReview>, ApiError> {
            self.reviews
                .get(&format!("{repository}:{}", change_id.as_str()))
                .cloned()
                .unwrap_or(Ok(vec![]))
        }

        fn review_findings(
            &mut self,
            repository: &RepositoryRef,
            change_id: &ChangeRequestId,
        ) -> Result<Vec<RemoteReviewFinding>, ApiError> {
            self.findings
                .get(&format!("{repository}:{}", change_id.as_str()))
                .cloned()
                .unwrap_or(Ok(vec![]))
        }

        fn publish_review(
            &mut self,
            repository: &RepositoryRef,
            change_id: &ChangeRequestId,
            head: &str,
            body: &str,
            _comments: &[workloop_core::publication::InlineReviewComment],
        ) -> Result<RemoteReview, ApiError> {
            let fault = self.take_fault("publish_review");
            let lost = match &fault {
                Some(ArmedFault::Refuse(e)) => return Err(e.clone()),
                Some(ArmedFault::Lose(e)) => Some(e.clone()),
                None => None,
            };
            let key = format!("{repository}:{}", change_id.as_str());
            match self.pulls.get(&key) {
                Some(Ok(_)) => {}
                Some(Err(e)) => return Err(e.clone()),
                None => {
                    return Err(ApiError::Refused {
                        reason: "pull not found".into(),
                    });
                }
            }
            self.review_seq += 1;
            let review = RemoteReview {
                review_id: format!("rv-{}", self.review_seq),
                commit_sha: head.to_string(),
                author: self.viewer.clone().unwrap_or_else(|| "bot-pub".into()),
                body: body.to_string(),
                changes_requested: false,
            };
            if let Ok(list) = self.reviews.entry(key).or_insert_with(|| Ok(vec![])) {
                list.push(review.clone());
            }
            if let Some(e) = lost {
                return Err(e);
            }
            Ok(review)
        }

        fn read_thread(
            &mut self,
            _repository: &RepositoryRef,
            thread_id: &str,
        ) -> Result<Option<RemoteReviewThread>, ApiError> {
            let fault = self.take_fault("read_thread");
            if let Some(ArmedFault::Refuse(e)) | Some(ArmedFault::Lose(e)) = &fault {
                return Err(e.clone());
            }
            Ok(self.threads.get(thread_id).cloned())
        }

        fn reply_on_thread(
            &mut self,
            repository: &RepositoryRef,
            thread_id: &str,
            marker: &str,
            body: &str,
        ) -> Result<RemoteThreadComment, ApiError> {
            let _ = repository;
            let fault = self.take_fault("reply_on_thread");
            let lost = match &fault {
                Some(ArmedFault::Refuse(e)) => return Err(e.clone()),
                Some(ArmedFault::Lose(e)) => Some(e.clone()),
                None => None,
            };
            let Some(thread) = self.threads.get_mut(thread_id) else {
                return Err(ApiError::Refused {
                    reason: "unknown thread".into(),
                });
            };
            self.reply_seq += 1;
            let reply = RemoteThreadComment {
                reply_id: format!("rp-{}", self.reply_seq),
                body: format!("{body}\n\n<!-- {marker} -->"),
                author: self.viewer.clone().unwrap_or_else(|| "bot-pub".into()),
            };
            thread.comments.push(reply.clone());
            if let Some(e) = lost {
                return Err(e);
            }
            Ok(reply)
        }

        fn resolve_thread(
            &mut self,
            repository: &RepositoryRef,
            thread_id: &str,
        ) -> Result<(), ApiError> {
            let _ = repository;
            let fault = self.take_fault("resolve_thread");
            let lost = match &fault {
                Some(ArmedFault::Refuse(e)) => return Err(e.clone()),
                Some(ArmedFault::Lose(e)) => Some(e.clone()),
                None => None,
            };
            let Some(thread) = self.threads.get_mut(thread_id) else {
                return Err(ApiError::Refused {
                    reason: "unknown thread".into(),
                });
            };
            thread.resolved = true;
            if let Some(e) = lost {
                return Err(e);
            }
            Ok(())
        }

        fn mark_pull_ready(
            &mut self,
            repository: &RepositoryRef,
            change_id: &ChangeRequestId,
        ) -> Result<(), ApiError> {
            let fault = self.take_fault("mark_pull_ready");
            let lost = match &fault {
                Some(ArmedFault::Refuse(e)) => return Err(e.clone()),
                Some(ArmedFault::Lose(e)) => Some(e.clone()),
                None => None,
            };
            let key = format!("{repository}:{}", change_id.as_str());
            match self.pulls.get_mut(&key) {
                Some(Ok(pull)) => pull.draft = Some(false),
                Some(Err(e)) => return Err(e.clone()),
                None => {
                    return Err(ApiError::Refused {
                        reason: "pull not found".into(),
                    });
                }
            }
            if let Some(e) = lost {
                return Err(e);
            }
            Ok(())
        }

        fn contains_revision(
            &mut self,
            _repository: &RepositoryRef,
            ancestor: &str,
            descendant: &str,
        ) -> Result<bool, ApiError> {
            let fault = self.take_fault("contains_revision");
            if let Some(ArmedFault::Refuse(e)) | Some(ArmedFault::Lose(e)) = &fault {
                return Err(e.clone());
            }
            let mut current = descendant.to_string();
            for _ in 0..=self.parents.len() {
                if current == ancestor {
                    return Ok(true);
                }
                match self.parents.get(&current) {
                    Some(parent) => current = parent.clone(),
                    None => return Ok(false),
                }
            }
            Ok(false)
        }

        fn read_issue(&mut self, issue: &IssueRef) -> Result<RemoteIssue, ApiError> {
            self.issues
                .get(issue.issue.as_str())
                .cloned()
                .unwrap_or_else(|| {
                    Err(ApiError::Unknown {
                        reason: "outage".into(),
                        deadline_cut: None,
                    })
                })
        }

        fn viewer(&mut self) -> Result<Option<String>, ApiError> {
            Ok(Some(
                self.viewer.clone().unwrap_or_else(|| "bot-pub".into()),
            ))
        }

        fn set_read_deadline(&mut self, deadline: Option<std::time::Instant>) {
            self.deadlines.push(deadline);
        }
    }

    fn remote_key(repository: &RepositoryRef, id: &str) -> String {
        format!("{repository}:{id}")
    }

    fn cfg_key(id: &str) -> String {
        remote_key(&config().host.repository, id)
    }

    fn change_ref(id: &str) -> ChangeRequestRef {
        ChangeRequestRef {
            repository: config().host.repository.clone(),
            change_request: ChangeRequestId::trusted(id),
            display_number: None,
        }
    }

    fn production_adapter(mut client: FakeGitHub) -> GitHubAdapter<FakeGitHub> {
        // The transport serves the host the adapter is bound to —
        // the same pairing `RunHost::from_config_with_transport`
        // builds for the real `GhCliApi`.
        let host = config().host.repository.host.clone();
        client.host_instance = Some(host.clone());
        GitHubAdapter::for_host(host, client)
    }

    fn run_production(
        store: &SqliteStore,
        settings: &PassSettings,
        adapter: &mut GitHubAdapter<FakeGitHub>,
        clock: &mut dyn FnMut() -> i64,
    ) -> TickReport {
        let cfg = config();
        let state_root = pass_state_root();
        run_pass(
            &mut Pass {
                store,
                config: &cfg,
                settings,
                supervisor: None,
                host: adapter,
                state_root: state_root.as_path(),
                schedule: &mut TickSchedule::default(),
            },
            None,
            clock,
            &|| false,
        )
    }

    fn issue_facts(store: &SqliteStore, work_id: &WorkId) -> Vec<(String, String, IssueState)> {
        store
            .transact(|tx| tx.observations_for_work(work_id))
            .unwrap()
            .iter()
            .filter_map(|o| match &o.fact {
                ObservationFact::Issue {
                    source_revision,
                    content_digest,
                    state,
                    ..
                } => Some((
                    source_revision.clone(),
                    content_digest.clone(),
                    state.clone(),
                )),
                _ => None,
            })
            .collect()
    }

    fn head_facts(store: &SqliteStore, work_id: &WorkId) -> Vec<String> {
        store
            .transact(|tx| tx.observations_for_work(work_id))
            .unwrap()
            .iter()
            .filter_map(|o| match &o.fact {
                ObservationFact::ChangeHead { head, .. } => Some(head.object.clone()),
                _ => None,
            })
            .collect()
    }

    fn review_facts(store: &SqliteStore, work_id: &WorkId) -> Vec<(String, Completeness)> {
        store
            .transact(|tx| tx.observations_for_work(work_id))
            .unwrap()
            .iter()
            .filter_map(|o| match &o.fact {
                ObservationFact::Review {
                    target,
                    completeness,
                    ..
                } => Some((target.head.object.clone(), completeness.clone())),
                _ => None,
            })
            .collect()
    }

    fn open_change_receipt(
        store: &SqliteStore,
        work_id: &WorkId,
        change: &ChangeRequestRef,
        target_branch: &str,
    ) {
        let action_id = insert_outbox_intent(
            store,
            work_id,
            HostAction::OpenChangeRequest {
                source_branch: "work/w".into(),
                target_branch: target_branch.into(),
                title: "t".into(),
                body: String::new(),
            },
            HostActionStatus::Applied,
        );
        workloop_core::work::handle_observation(
            store,
            &config(),
            &Observation {
                delivery: None,
                subject_work_id: Some(work_id.clone()),
                subject_execution_id: None,
                fact: ObservationFact::HostActionResult {
                    action_id,
                    authenticated_actor: None,
                    status: HostActionStatus::Applied,
                    effects: vec![NormalizedEffectFact::ChangeOpened {
                        change: change.clone(),
                        head: CommitRevision::new(config().host.repository.clone(), "head-open")
                            .unwrap(),
                        source_branch: "work/w".into(),
                        target_branch: target_branch.into(),
                    }],
                },
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
    }

    #[test]
    fn the_run_driver_selects_the_configured_adapter_visibly() {
        let mut cfg = config();
        let gh = compatible_gh("select-adapter");
        assert!(
            matches!(
                RunHost::from_config_with_transport(&cfg, None),
                Ok(RunHost::Fixture(_))
            ),
            "fixture config must not pick production"
        );
        cfg.host.adapter = AdapterId::trusted("github");
        cfg.allowed_effects.host_write = false;
        cfg.host.repository = RepositoryRef::new(
            HostInstanceId::trusted("github.com"),
            RepositoryId::trusted("owner/repo"),
        );
        assert!(
            matches!(
                RunHost::from_config_with_transport_using_gh(&cfg, None, Some(gh.clone())),
                Ok(RunHost::Github(_))
            ),
            "github config must not pick the fixture"
        );
        cfg.host.repository = RepositoryRef::new(
            HostInstanceId::trusted("host-local"),
            RepositoryId::trusted("local-repo"),
        );
        let err = RunHost::from_config_with_transport(&cfg, None)
            .err()
            .unwrap();
        assert!(
            err.contains("driver.host_unsupported"),
            "a non-github.com host refuses before any run"
        );
        cfg.host.repository = RepositoryRef::new(
            HostInstanceId::trusted("ghe.corp.example"),
            RepositoryId::trusted("owner/repo"),
        );
        let err = RunHost::from_config_with_transport(&cfg, None)
            .err()
            .unwrap();
        assert!(
            err.contains("driver.host_unsupported"),
            "an enterprise host refuses before any run"
        );
        for alias in ["api.github.com", "https://github.com", "github.com/owner"] {
            cfg.host.repository = RepositoryRef::new(
                HostInstanceId::trusted(alias),
                RepositoryId::trusted("owner/repo"),
            );
            let err = RunHost::from_config_with_transport(&cfg, None)
                .err()
                .unwrap();
            assert!(
                err.contains("driver.host_unsupported"),
                "raw host {alias} must refuse rather than be remapped"
            );
        }
        cfg.host.repository = RepositoryRef::new(
            HostInstanceId::trusted("github.com"),
            RepositoryId::trusted("owner/repo"),
        );
        cfg.allowed_effects.host_write = true;
        assert!(
            matches!(
                RunHost::from_config_with_transport_using_gh(&cfg, None, Some(gh.clone())),
                Ok(RunHost::Github(_))
            ),
            "github + host_write composes the production driver: {cfg:?}"
        );
        // The production GitHub driver probes the local `gh` feature set:
        // a binary that does not advertise `--slurp` refuses startup with
        // the typed diagnostic naming the transport, missing flag, and
        // observed version. The fixture adapter is unaffected.
        let incompatible = stub_gh_script(
            "probe-missing-slurp",
            r#"if [ "$1" = "--version" ]; then
  echo "gh version 2.45.0 (Ubuntu 2.45.0)"
  exit 0
fi
if [ "$1" = "api" ] && [ "$2" = "--help" ]; then
  echo "  --paginate"
  exit 0
fi
exit 1
"#,
        );
        let err =
            RunHost::from_config_with_transport_using_gh(&cfg, None, Some(incompatible.clone()))
                .err()
                .unwrap();
        assert!(
            err.starts_with("driver.transport_incompatible:"),
            "the startup refusal names the typed driver diagnostic: {err}"
        );
        assert!(
            err.contains("gh 2.45.0") && err.contains("--slurp"),
            "the diagnostic names the observed version and missing capability: {err}"
        );
        assert!(
            matches!(
                RunHost::from_config_with_transport_using_gh(&config(), None, Some(incompatible)),
                Ok(RunHost::Fixture(_))
            ),
            "fixture adapter is unaffected by the gh probe"
        );
        cfg.host.adapter = AdapterId::trusted("s1_bridge");
        let err = RunHost::from_config_with_transport(&cfg, None)
            .err()
            .unwrap();
        assert!(
            err.contains("unsupported host adapter"),
            "an unknown adapter is a visible config error"
        );
    }

    #[test]
    fn the_production_driver_ingests_source_issue_facts_and_deduplicates() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) =
            submit_with_sources(&store, "k-prod-src", vec![source(7, "rev-1", "digest-1")]);
        let mut fake = FakeGitHub::new();
        fake.issues.insert(
            "issue-7".into(),
            Ok(RemoteIssue {
                source_revision: "rev-1".into(),
                content_digest: "digest-1".into(),
                state: IssueState::Open,
                title: String::new(),
                body: String::new(),
            }),
        );
        let mut adapter = production_adapter(fake);
        let settings = settings();
        let report = run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(statuses(&report), vec!["completed"; 9]);
        assert_eq!(
            issue_facts(&store, &w).last().unwrap(),
            &("rev-1".into(), "digest-1".into(), IssueState::Open)
        );
        let before = store
            .transact(|tx| tx.observations_for_work(&w))
            .unwrap()
            .len();
        let report = run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(report.phases[0].status, "completed");
        assert_eq!(
            store
                .transact(|tx| tx.observations_for_work(&w))
                .unwrap()
                .len(),
            before
        );
    }

    #[test]
    fn the_production_driver_records_outage_then_recovers() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit_with_sources(&store, "k-prod-out", vec![source(7, "rev-1", "d1")]);
        let mut adapter = production_adapter(FakeGitHub::new());
        let settings = settings();
        let report = run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(statuses(&report), vec!["completed"; 9]);
        assert_eq!(
            issue_facts(&store, &w).last().unwrap(),
            &(String::new(), String::new(), IssueState::Unavailable),
            "an unreadable source is recorded unavailable, never clean"
        );
        adapter.client_mut().issues.insert(
            "issue-7".into(),
            Ok(RemoteIssue {
                source_revision: "rev-1".into(),
                content_digest: "d1".into(),
                state: IssueState::Open,
                title: String::new(),
                body: String::new(),
            }),
        );
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(
            issue_facts(&store, &w).last().unwrap(),
            &("rev-1".into(), "d1".into(), IssueState::Open),
            "the next pass records the recovered read"
        );
    }

    #[test]
    fn two_works_sharing_one_change_each_record_their_own_facts() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w1, _e1) = submit(&store, "k-share-1");
        let (w2, _e2) = submit(&store, "k-share-2");
        let change = change_ref("cr-shared");
        let head = CommitRevision::new(config().host.repository.clone(), "head-1").unwrap();
        for w in [&w1, &w2] {
            insert_outbox_intent(
                &store,
                w,
                HostAction::MarkReady {
                    change: change.clone(),
                    expected_head: head.clone(),
                },
                HostActionStatus::Applied,
            );
        }
        let mut fake = FakeGitHub::new();
        fake.pulls
            .insert(cfg_key("cr-shared"), Ok(FakeGitHub::pull("head-1")));
        fake.checks.insert(
            cfg_key("head-1"),
            Ok(vec![RemoteCheckRun {
                check_run_id: "run-9".into(),
                name: "ci".into(),
                head_sha: "head-1".into(),
                conclusion: CheckConclusion::Success,
                producer: "app-ci".into(),
            }]),
        );
        fake.reviews.insert(cfg_key("cr-shared"), Ok(vec![]));
        fake.findings.insert(cfg_key("cr-shared"), Ok(vec![]));
        fake.branches
            .insert(cfg_key("main"), Ok(Some("tb-1".into())));
        let mut adapter = production_adapter(fake);
        let settings = settings();
        let report = run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(statuses(&report), vec!["completed"; 9]);
        for w in [&w1, &w2] {
            assert_eq!(head_facts(&store, w), vec!["head-1".to_string()]);
            let observations = store.transact(|tx| tx.observations_for_work(w)).unwrap();
            let check = observations.iter().find_map(|o| match &o.fact {
                ObservationFact::Check {
                    check_id,
                    producer,
                    conclusion,
                    head,
                    ..
                } => Some((
                    check_id.clone(),
                    producer.actor.clone(),
                    conclusion.clone(),
                    head.object.clone(),
                )),
                _ => None,
            });
            assert_eq!(
                check.map(|(id, actor, conclusion, head)| (
                    id,
                    actor.as_str().to_string(),
                    conclusion,
                    head
                )),
                Some((
                    "ci".into(),
                    "app-ci".into(),
                    CheckConclusion::Success,
                    "head-1".into()
                )),
                "work {} keeps the exact check producer and head",
                w.0
            );
        }
        let ids: Vec<String> = store
            .transact(|tx| tx.all_observations())
            .unwrap()
            .iter()
            .filter_map(|o| o.delivery.as_ref().map(|d| d.event_id.clone()))
            .filter(|id| id.starts_with("check:"))
            .collect();
        assert_eq!(ids.len(), 2, "each work records its own check fact");
        assert!(ids.iter().any(|id| id.contains(&w1.0)));
        assert!(ids.iter().any(|id| id.contains(&w2.0)));
        for w in [&w1, &w2] {
            let review = review_facts(&store, w)
                .into_iter()
                .find(|(_, completeness)| completeness.is_complete());
            assert_eq!(
                review.map(|(h, _)| h),
                Some("head-1".to_string()),
                "work {} keeps its own complete review at the exact head",
                w.0
            );
        }
    }

    #[test]
    fn a_fresh_adapter_instance_still_records_the_new_head() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-fresh");
        let change = change_ref("cr-fresh");
        let head = CommitRevision::new(config().host.repository.clone(), "head-1").unwrap();
        insert_outbox_intent(
            &store,
            &w,
            HostAction::MarkReady {
                change: change.clone(),
                expected_head: head,
            },
            HostActionStatus::Applied,
        );
        let settings = settings();
        let mut fake = FakeGitHub::new();
        fake.pulls
            .insert(cfg_key("cr-fresh"), Ok(FakeGitHub::pull("head-1")));
        let mut adapter = production_adapter(fake);
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        let mut fake = FakeGitHub::new();
        fake.pulls
            .insert(cfg_key("cr-fresh"), Ok(FakeGitHub::pull("head-2")));
        let mut adapter = production_adapter(fake);
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(
            head_facts(&store, &w),
            vec!["head-1".to_string(), "head-2".to_string()],
            "the fresh instance records the moved head"
        );
    }

    #[test]
    fn a_failed_review_read_records_unavailable_not_empty() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-review-out");
        let change = change_ref("cr-review");
        let head = CommitRevision::new(config().host.repository.clone(), "head-9").unwrap();
        insert_outbox_intent(
            &store,
            &w,
            HostAction::MarkReady {
                change: change.clone(),
                expected_head: head,
            },
            HostActionStatus::Applied,
        );
        let mut fake = FakeGitHub::new();
        fake.pulls
            .insert(cfg_key("cr-review"), Ok(FakeGitHub::pull("head-9")));
        fake.reviews.insert(
            cfg_key("cr-review"),
            Err(ApiError::Unknown {
                reason: "outage".into(),
                deadline_cut: None,
            }),
        );
        fake.branches
            .insert(cfg_key("main"), Ok(Some("tb-1".into())));
        let mut adapter = production_adapter(fake);
        let settings = settings();
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        let completeness = store
            .transact(|tx| tx.observations_for_work(&w))
            .unwrap()
            .iter()
            .find_map(|o| match &o.fact {
                ObservationFact::Review {
                    target,
                    completeness,
                    ..
                } => Some((target.head.object.clone(), completeness.clone())),
                _ => None,
            });
        assert_eq!(
            completeness,
            Some((
                "head-9".into(),
                Completeness::Unavailable {
                    reason: "reviews read failed: outage".into()
                }
            )),
            "a review endpoint failure is unavailable evidence at the exact head"
        );
        let mut fake = FakeGitHub::new();
        fake.pulls
            .insert(cfg_key("cr-review"), Ok(FakeGitHub::pull("head-9")));
        fake.reviews.insert(cfg_key("cr-review"), Ok(vec![]));
        fake.findings.insert(
            cfg_key("cr-review"),
            Err(ApiError::Unknown {
                reason: "outage".into(),
                deadline_cut: None,
            }),
        );
        let mut adapter = production_adapter(fake);
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        let observations = store.transact(|tx| tx.observations_for_work(&w)).unwrap();
        let unavailable: Vec<_> = observations
            .iter()
            .filter(|o| {
                matches!(
                    &o.fact,
                    ObservationFact::Review {
                        completeness: Completeness::Unavailable { .. },
                        ..
                    }
                )
            })
            .collect();
        assert_eq!(unavailable.len(), 2);
    }

    #[test]
    fn production_outbox_attempts_pending_intents_through_the_bounded_drain() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-prod-outbox");
        let push_id = insert_outbox_intent(
            &store,
            &w,
            HostAction::PushRef {
                branch: "work/w".into(),
                produced: CommitRevision::new(config().host.repository.clone(), "h-1").unwrap(),
                expected_prior: None,
            },
            HostActionStatus::Pending,
        );
        // The branch read cannot be answered: the pre-write check is
        // indeterminate, so the intent stays `pending` and the write
        // is never attempted blind — an unreadable read fabricates no
        // `unknown` verdict the next absent reconcile could settle
        // `failed` against a write that never ran.
        let mut adapter = production_adapter(FakeGitHub::new());
        let settings = settings();
        let report = run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(report.phases[4].phase, "host_outbox");
        assert_eq!(
            report.phases[4].status, "completed",
            "the bounded drain completes with the item held: {:?}",
            report.phases[4]
        );
        assert!(
            matches!(intent_status(&store, &push_id), HostActionStatus::Pending),
            "an indeterminate pre-write read stays pending, never a blind write"
        );
        // A second pass keeps the intent pending — it is never dropped
        // and never re-attempted blind while the read cannot answer.
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert!(matches!(
            intent_status(&store, &push_id),
            HostActionStatus::Pending
        ));
        let store = SqliteStore::in_memory(2).unwrap();
        submit(&store, "k-prod-empty");
        let mut adapter = production_adapter(FakeGitHub::new());
        let report = run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(
            statuses(&report),
            vec!["completed"; 9],
            "no outstanding intents means an empty outbox report"
        );
    }

    /// #355: the production driver itself produces the CapabilityReport
    /// evidence the publish gate reads. A Work parked at `waiting` with
    /// complete producing evidence — the state the non-live acceptance
    /// capture stalled in — gets its stage intents recorded and applied
    /// by the ordinary pass, with no test-injected report.
    #[test]
    fn the_production_driver_reports_capabilities_and_publishes() {
        let store = SqliteStore::in_memory(2).unwrap();
        // Lanes off: this test isolates the capability gate; lane
        // evidence has its own coverage.
        let mut submit_cfg = config();
        submit_cfg.lanes = LanePolicy {
            invariant_check: false,
            code_review: false,
        };
        let (w, e) = {
            let d = handle_command(
                &store,
                &submit_cfg,
                &CommandRequest {
                    actor: Actor {
                        kind: ActorKind::Human,
                        external_id: "op".into(),
                    },
                    origin: Origin("cli".into()),
                    idempotency_key: "k-cap-publish".into(),
                    body: CommandBody::Submit {
                        intent: "intent-cap-publish".into(),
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
                work_id,
                effect: CommandEffect::WorkCreated { execution_id },
                ..
            } = d
            else {
                panic!("submit: {d:?}")
            };
            (work_id.unwrap(), execution_id)
        };
        // The producing Invocation resolved `Done` with its required
        // artifact present — the durable shape a finished worker
        // leaves — and the Execution waits for reconciliation.
        let digest = "produced-commit-1".to_string();
        let invocation_id = store
            .transact(|tx| {
                let invocation = Invocation {
                    id: InvocationId(tx.alloc_id("inv")?),
                    request_id: format!("{}:inv:1", e.0),
                    execution_id: e.clone(),
                    role: InvocationRole::Coding,
                    state: InvocationState::Done,
                    process_identity: None,
                    descendants: vec![],
                    required_artifacts: vec![RequiredArtifact {
                        kind: "artifact.json".into(),
                        path: "artifact.json".into(),
                        expected_digest: Some(digest.clone()),
                    }],
                    evidence_refs: vec![],
                };
                tx.apply(&Effect::InsertInvocation {
                    invocation: invocation.clone(),
                })?;
                let mut execution = tx.execution(&e)?.unwrap();
                let expected_state = execution.state.clone();
                execution.state = ExecutionState::Waiting;
                execution.waiting_reason = Some(WaitingReason::Reconciliation);
                tx.apply(&Effect::UpdateExecution {
                    execution,
                    expected_state,
                })?;
                Ok(invocation.id)
            })
            .unwrap();
        workloop_core::work::handle_observation(
            &store,
            &submit_cfg,
            &Observation {
                delivery: None,
                subject_work_id: Some(w.clone()),
                subject_execution_id: Some(e.clone()),
                fact: ObservationFact::Artifact {
                    invocation_id,
                    required_artifact: "artifact.json".into(),
                    state: ArtifactFact::Present {
                        digest: digest.clone(),
                    },
                },
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
        // The #355 stall, reproduced: complete evidence, no capability
        // report, zero intents.
        assert!(
            store.transact(|tx| tx.action_intents()).unwrap().is_empty(),
            "no report means the publish gate records nothing"
        );
        let mut fake = FakeGitHub::new();
        // The managed branch does not exist yet: the first push
        // expects an absent prior ref.
        let install = store.transact(|tx| tx.store_id()).unwrap();
        fake.branches.insert(
            format!("{}:work/{}/{}", submit_cfg.host.repository, install, w.0),
            Ok(None),
        );
        let mut adapter = production_adapter(fake);
        let settings = settings();
        let report = run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert!(
            report.phases.iter().all(|p| p.status != "failed"),
            "the pass completes: {:?}",
            report.phases
        );
        let intents = store.transact(|tx| tx.action_intents()).unwrap();
        let push = intents
            .iter()
            .find(|i| matches!(i.action, HostAction::PushRef { .. }))
            .expect("the capability report unblocked the push intent");
        assert_eq!(
            push.status,
            HostActionStatus::Applied,
            "the bounded drain applied the recorded push: {intents:?}"
        );
        // The applied push's read-back lands as durable evidence, and
        // the open-change-request stage follows on the same pass.
        assert!(
            intents
                .iter()
                .any(|i| matches!(i.action, HostAction::OpenChangeRequest { .. })),
            "the publish chain advanced past push_ref: {intents:?}"
        );
        let reports: Vec<_> = store
            .transact(|tx| tx.all_observations())
            .unwrap()
            .into_iter()
            .filter(|o| {
                matches!(
                    o.fact,
                    ObservationFact::CapabilityReport { ref host, .. }
                        if canonical_host_instance(host.as_str())
                            == canonical_host_instance(config().host.repository.host.as_str())
                )
            })
            .collect();
        assert_eq!(reports.len(), 1, "one capability report per change");
    }

    #[test]
    fn the_refresh_deadline_defers_subjects_and_later_phases_report() {
        let store = SqliteStore::in_memory(2).unwrap();
        submit_with_sources(&store, "k-dl-1", vec![source(7, "r", "d")]);
        submit_with_sources(&store, "k-dl-2", vec![source(8, "r", "d")]);
        let mut adapter = production_adapter(FakeGitHub::new());
        let settings = settings();
        let mut calls = 0u32;
        let report = run_production(&store, &settings, &mut adapter, &mut || {
            calls += 1;
            if calls <= 4 { NOW } else { NOW + TICK as i64 }
        });
        assert_eq!(report.phases.len(), 9);
        assert_eq!(report.phases[0].status, "completed");
        assert_eq!(
            report.phases[0].deferred.len(),
            1,
            "one source is deferred to the next pass: {:?}",
            report.phases[0]
        );
        assert!(
            report.phases.iter().all(|p| p.status != "failed"),
            "deadline deferral is never a failed phase: {:?}",
            report.phases
        );
        assert_eq!(
            adapter.client_mut().deadlines.len(),
            1,
            "the adapter installs one absolute read deadline per refresh"
        );
    }

    /// #329 regression: the coverage pass's servicing window bounds
    /// repositories visited and pulls classified — never the
    /// enumeration's remote read itself. A shrunken servicing window
    /// still leaves the open-pull listing the pass's own read
    /// deadline — the gate slot — so a slow-but-finite listing is
    /// never refused by the servicing bound.
    #[test]
    fn the_coverage_listing_reads_under_the_gate_slot_not_the_class_window() {
        let store = SqliteStore::in_memory(2).unwrap();
        let mut settings = settings();
        settings.maintenance.review_coverage_seconds = 5;
        let mut adapter = production_adapter(FakeGitHub::new());
        let report = run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(
            report.phases[1].status, "completed",
            "the coverage pass completes: {:?}",
            report.phases[1]
        );
        // Read deadlines land in phase order: the refresh, the
        // coverage enumeration, the outbox reconcile leg, the drain.
        let deadlines = &adapter.client_mut().deadlines;
        assert_eq!(
            deadlines.len(),
            4,
            "one read deadline per bounded remote leg: {deadlines:?}"
        );
        let listing = deadlines[1].expect("the enumeration installs an absolute read deadline");
        // The servicing window was five seconds; the listing's bound
        // is the whole gate slot — far past the window's end.
        assert!(
            listing > std::time::Instant::now() + std::time::Duration::from_secs(30),
            "the listing reads under the gate slot, never the servicing window: {listing:?}"
        );
    }

    /// #329 regression: the outbox class window splits between its
    /// two legs — the read-only reconcile pass ends by the window's
    /// first half while the write drain keeps the remainder — so a
    /// reconcile backlog (or one slow reconcile read) can never
    /// consume the drain's share and starve outbox writes. Each leg's
    /// remote calls read under its own leg deadline.
    #[test]
    fn the_outbox_window_splits_between_reconcile_and_the_drain() {
        let store = SqliteStore::in_memory(2).unwrap();
        let settings = settings();
        let mut adapter = production_adapter(FakeGitHub::new());
        let report = run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(
            report.phases[4].status, "completed",
            "the outbox phase completes: {:?}",
            report.phases[4]
        );
        let deadlines = &adapter.client_mut().deadlines;
        assert_eq!(deadlines.len(), 4, "{deadlines:?}");
        let reconcile = deadlines[2].expect("the reconcile leg installs its own read deadline");
        let drain = deadlines[3].expect("the drain installs its own read deadline");
        assert!(
            reconcile < drain,
            "the reconcile leg ends by the window's first half; the drain keeps the remainder"
        );
    }

    /// #329 review: a one-second outbox window — a one-second class
    /// budget or one second remaining before tick.deadline — must not
    /// round the reconcile leg's midpoint to gate_now. A zero-length
    /// reconcile slice always observes its deadline already expired
    /// and reconciles nothing; instead the reconcile leg gets the
    /// whole one-second window and settles outstanding work before
    /// the drain.
    #[test]
    fn a_one_second_outbox_window_still_reconciles_before_the_drain() {
        for one_second_tick in [false, true] {
            let store = SqliteStore::in_memory(2).unwrap();
            let key = if one_second_tick {
                "k-one-sec-tick-window"
            } else {
                "k-one-sec-class-window"
            };
            let (w, _e) = submit(&store, key);
            insert_outbox_intent(
                &store,
                &w,
                push_intent("work/prod", "prod-head-1"),
                HostActionStatus::Applied,
            );
            let mut fake = FakeGitHub::new();
            fake.seed_branch_head(&config().host.repository, "work/prod", "prod-head-1");
            let open_id = insert_outbox_intent(
                &store,
                &w,
                HostAction::OpenChangeRequest {
                    source_branch: "work/prod".into(),
                    target_branch: "main".into(),
                    title: "t".into(),
                    body: String::new(),
                },
                HostActionStatus::Pending,
            );
            // The create lands but its response is lost: `unknown`,
            // with the remote now holding one matching change.
            fake.arm(
                "open_pull",
                ArmedFault::Lose(ApiError::Unknown {
                    reason: "response lost".into(),
                    deadline_cut: None,
                }),
            );
            let mut adapter = production_adapter(fake);
            let wide = settings();
            run_production(&store, &wide, &mut adapter, &mut || NOW);
            assert!(
                matches!(
                    intent_status(&store, &open_id),
                    HostActionStatus::Unknown { .. }
                ),
                "the lost response is unknown before the narrow pass"
            );
            let remote = adapter.client().clone();
            let mut adapter = production_adapter(remote);
            let mut narrow = settings();
            if one_second_tick {
                narrow.loop_config.tick_deadline_seconds = 1;
            } else {
                narrow.maintenance.host_outbox_seconds = 1;
            }
            let report = run_production(&store, &narrow, &mut adapter, &mut || NOW);
            let outbox = &report.phases[4];
            assert_eq!(outbox.status, "completed", "{outbox:?}");
            assert_eq!(
                intent_status(&store, &open_id),
                HostActionStatus::Applied,
                "a one-second window still reconciles the unknown intent first: {outbox:?}"
            );
            assert!(
                !outbox.deferred.contains(&open_id),
                "the reconciled intent is no longer deferred: {outbox:?}"
            );
            let reason = outbox.reason.as_deref().unwrap_or_default();
            assert!(
                !reason.contains("cut=host_outbox.reconcile"),
                "a positive one-second slice did not cut the reconcile leg: {outbox:?}"
            );
            assert_eq!(
                adapter.client().pull_seq,
                1,
                "reconciliation adopts the landed change instead of re-issuing it"
            );
        }
    }

    /// A pending write still drains inside a one-second outbox
    /// window after the reconcile leg takes it: the static clock has
    /// not crossed the shared one-second deadline, and the completed
    /// pass stamps no false cut label.
    #[test]
    fn a_one_second_outbox_window_still_drains_a_pending_intent() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-one-sec-drain");
        let push_id = insert_outbox_intent(
            &store,
            &w,
            push_intent("work/one-sec-drain", "h-1"),
            HostActionStatus::Pending,
        );
        let mut fake = FakeGitHub::new();
        fake.branches
            .insert(cfg_key("work/one-sec-drain"), Ok(None));
        let mut adapter = production_adapter(fake);
        let mut narrow = settings();
        narrow.maintenance.host_outbox_seconds = 1;
        let report = run_production(&store, &narrow, &mut adapter, &mut || NOW);
        let outbox = &report.phases[4];
        assert_eq!(outbox.status, "completed", "{outbox:?}");
        assert_eq!(
            intent_status(&store, &push_id),
            HostActionStatus::Applied,
            "the one-second window still drains the pending intent after reconcile: {outbox:?}"
        );
        assert!(outbox.deferred.is_empty(), "{outbox:?}");
        let reason = outbox.reason.as_deref().unwrap_or_default();
        assert!(
            !reason.contains("cut="),
            "a completed one-second outbox pass stamps no cut: {outbox:?}"
        );
    }

    /// A one-second outbox window consumed by the reconcile leg
    /// leaves the drain at the shared deadline: the drain defers the
    /// pending intent honestly under the outer bound, never stamping
    /// a lone `cut=host_outbox.reconcile` for work that a later leg
    /// stopped.
    #[test]
    fn a_one_second_outbox_window_defers_the_drain_honestly_when_reconcile_consumes_it() {
        use std::cell::Cell as StdCell;
        use std::rc::Rc;

        struct ConsumingHost {
            adapter: GitHubAdapter<FakeGitHub>,
            reconcile_done: Rc<StdCell<bool>>,
        }

        impl HostDriver for ConsumingHost {
            fn refresh_sources(
                &mut self,
                store: &SqliteStore,
                config: &WorkloopConfig,
                clock: &mut dyn FnMut() -> i64,
                deadline: Option<i64>,
                scope: Option<&WorkId>,
                retain: &mut dyn FnMut(IssueSnapshotRead, i64) -> Result<(), StoreError>,
            ) -> Result<SourceRefreshReport, StoreError> {
                HostDriver::refresh_sources(
                    &mut self.adapter,
                    store,
                    config,
                    clock,
                    deadline,
                    scope,
                    retain,
                )
            }

            fn reconcile_outbox_bounded(
                &mut self,
                store: &SqliteStore,
                config: &WorkloopConfig,
                clock: &mut dyn FnMut() -> i64,
                deadline: Option<i64>,
                scope: Option<&WorkId>,
                max_items: usize,
            ) -> Result<ReconcileReport, StoreError> {
                let report = self
                    .adapter
                    .reconcile_outbox_bounded(store, config, clock, deadline, scope, max_items);
                self.reconcile_done.set(true);
                report
            }

            fn apply_outbox_bounded(
                &mut self,
                store: &SqliteStore,
                config: &WorkloopConfig,
                clock: &mut dyn FnMut() -> i64,
                deadline: Option<i64>,
                scope: Option<&WorkId>,
                max_items: usize,
            ) -> Result<OutboxReport, StoreError> {
                self.adapter
                    .apply_outbox_bounded(store, config, clock, deadline, scope, max_items)
            }

            fn reconcile_review_coverage_bounded(
                &mut self,
                store: &SqliteStore,
                config: &WorkloopConfig,
                clock: &mut dyn FnMut() -> i64,
                deadline: Option<i64>,
                read_deadline: Option<i64>,
                reconcile: &ReconcileSettings,
            ) -> Result<CoverageReport, StoreError> {
                self.adapter.reconcile_review_coverage_bounded(
                    store,
                    config,
                    clock,
                    deadline,
                    read_deadline,
                    reconcile,
                )
            }
        }

        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-one-sec-consumed");
        let push_id = insert_outbox_intent(
            &store,
            &w,
            push_intent("work/one-sec-consumed", "h-1"),
            HostActionStatus::Pending,
        );
        let mut fake = FakeGitHub::new();
        fake.branches
            .insert(cfg_key("work/one-sec-consumed"), Ok(None));
        let reconcile_done = Rc::new(StdCell::new(false));
        let mut host = ConsumingHost {
            adapter: production_adapter(fake),
            reconcile_done: reconcile_done.clone(),
        };
        let mut narrow = settings();
        narrow.maintenance.host_outbox_seconds = 1;
        let cfg = config();
        let state_root = pass_state_root();
        let mut clock = || if reconcile_done.get() { NOW + 1 } else { NOW };
        let report = run_pass(
            &mut Pass {
                store: &store,
                config: &cfg,
                settings: &narrow,
                supervisor: None,
                host: &mut host,
                state_root: state_root.as_path(),
                schedule: &mut TickSchedule::default(),
            },
            None,
            &mut clock,
            &|| false,
        );
        let outbox = &report.phases[4];
        assert_eq!(outbox.status, "completed", "{outbox:?}");
        assert_eq!(
            intent_status(&store, &push_id),
            HostActionStatus::Pending,
            "the drain deferred the pending intent instead of applying it past the window: {outbox:?}"
        );
        assert_eq!(
            outbox.deferred,
            vec![push_id],
            "the pending intent is named as the deferred remainder: {outbox:?}"
        );
        let reason = outbox.reason.as_deref().unwrap_or_default();
        assert!(
            reason.contains("cut=maintenance.host_outbox"),
            "the drain attributes its stop to the outer class window: {outbox:?}"
        );
        assert!(
            !reason.contains("cut=host_outbox.reconcile"),
            "a reconcile leg that consumed its window before the drain never stamps a lone reconcile cut: {outbox:?}"
        );
    }

    /// A starvation-escalated outbox slot is exempt from the class
    /// window — and the leg split is window-derived, not
    /// budget-derived: the reconcile leg ends by the granted slice's
    /// midpoint, never by `maintenance.host_outbox_seconds / 2`
    /// (~7.5 s under the default 15 s budget), and the drain keeps
    /// the rest (#329 review: re-bounding an escalated leg by the
    /// configured budget would re-impose the window the escalation
    /// just exempted).
    #[test]
    fn an_escalated_outbox_slot_splits_the_granted_slice_not_the_budget() {
        let store = SqliteStore::in_memory(2).unwrap();
        let settings = settings();
        let cfg = config();
        let mut adapter = production_adapter(FakeGitHub::new());
        let mut schedule = TickSchedule::default();
        let state_root = pass_state_root();
        let calls = std::cell::Cell::new(0u32);
        let mut blown = || {
            let c = calls.get() + 1;
            calls.set(c);
            if c == 1 { NOW } else { NOW + TICK as i64 }
        };
        // The first blown pass defers every gated phase — host_outbox's
        // single-deferral bound is spent.
        run_pass(
            &mut Pass {
                store: &store,
                config: &cfg,
                settings: &settings,
                supervisor: None,
                host: &mut adapter,
                state_root: state_root.as_path(),
                schedule: &mut schedule,
            },
            None,
            &mut blown,
            &|| false,
        );
        // The second pass escalates host_outbox under a fresh bounded
        // slice of one tick while every other gated phase still defers.
        calls.set(0);
        let report = run_pass(
            &mut Pass {
                store: &store,
                config: &cfg,
                settings: &settings,
                supervisor: None,
                host: &mut adapter,
                state_root: state_root.as_path(),
                schedule: &mut schedule,
            },
            None,
            &mut blown,
            &|| false,
        );
        assert_eq!(
            report.phases[4].status, "completed",
            "the escalated pass runs the outbox phase: {:?}",
            report.phases[4]
        );
        let deadlines = &adapter.client_mut().deadlines;
        assert_eq!(
            deadlines.len(),
            2,
            "only the escalated phase installed read deadlines: {deadlines:?}"
        );
        let reconcile = deadlines[0].expect("the reconcile leg installs its own deadline");
        let drain = deadlines[1].expect("the drain installs its own deadline");
        assert!(
            reconcile > std::time::Instant::now() + std::time::Duration::from_secs(20),
            "the escalated reconcile leg shares the granted slice (a full tick), \
             not the maintenance half-budget: {reconcile:?}"
        );
        assert!(reconcile < drain, "the drain keeps the slice's remainder");
    }

    /// A deadline that trips at the loop head *after* the last intent
    /// was drained stopped no work: the remainder is empty and the
    /// report must not claim a window cut — otherwise the phase
    /// stamps `cut=maintenance.host_outbox` for a drain that finished
    /// everything in front of it (#329 review).
    #[test]
    fn an_empty_drain_remainder_stamps_no_deadline_cut() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-empty-drain-cut");
        insert_outbox_intent(
            &store,
            &w,
            push_intent("work/drained", "head-1"),
            HostActionStatus::Pending,
        );
        let cfg = config();
        let mut host = FixtureGithub::new();
        let mut calls = 0u32;
        let report = host
            .apply_outbox_bounded(
                &store,
                &cfg,
                &mut || {
                    calls += 1;
                    if calls <= 2 { NOW } else { NOW + 10_000 }
                },
                Some(NOW + 5),
                None,
                8,
            )
            .unwrap();
        assert_eq!(report.attempted, 1, "the single intent drained: {report:?}");
        assert!(report.deferred.is_empty(), "{report:?}");
        assert!(
            !report.deadline_cut,
            "an empty remainder is not a window cut: {report:?}"
        );
    }

    /// The same honesty holds on the read-only leg: a reconcile whose
    /// deadline trips only after every outstanding intent was
    /// examined carries an empty remainder and no cut flag.
    #[test]
    fn an_empty_reconcile_remainder_stamps_no_deadline_cut() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-empty-reconcile-cut");
        insert_outbox_intent(
            &store,
            &w,
            push_intent("work/examined", "head-1"),
            HostActionStatus::Pending,
        );
        let cfg = config();
        let host = FixtureGithub::new();
        let mut calls = 0u32;
        let report = host
            .reconcile_outbox_bounded(
                &store,
                &cfg,
                &mut || {
                    calls += 1;
                    if calls <= 2 { NOW } else { NOW + 10_000 }
                },
                Some(NOW + 5),
                None,
                8,
            )
            .unwrap();
        assert_eq!(
            report.examined, 1,
            "the single intent was examined: {report:?}"
        );
        assert!(report.deferred.is_empty(), "{report:?}");
        assert!(
            !report.deadline_cut,
            "an empty remainder is not a window cut: {report:?}"
        );
    }

    /// The production adapter's drain follows the same rule.
    #[test]
    fn an_empty_production_drain_remainder_stamps_no_deadline_cut() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-empty-prod-drain");
        insert_outbox_intent(
            &store,
            &w,
            push_intent("work/prod-drained", "head-1"),
            HostActionStatus::Pending,
        );
        let cfg = config();
        let mut fake = FakeGitHub::new();
        fake.branches.insert(cfg_key("work/prod-drained"), Ok(None));
        let mut adapter = production_adapter(fake);
        let mut calls = 0u32;
        let report = adapter
            .apply_outbox_bounded(
                &store,
                &cfg,
                &mut || {
                    calls += 1;
                    if calls <= 2 { NOW } else { NOW + 10_000 }
                },
                Some(NOW + 5),
                None,
                8,
            )
            .unwrap();
        assert_eq!(report.attempted, 1, "the single intent drained: {report:?}");
        assert!(report.deferred.is_empty(), "{report:?}");
        assert!(
            !report.deadline_cut,
            "an empty remainder is not a window cut: {report:?}"
        );
    }

    /// And the production adapter's reconcile leg.
    #[test]
    fn an_empty_production_reconcile_remainder_stamps_no_deadline_cut() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-empty-prod-reconcile");
        insert_outbox_intent(
            &store,
            &w,
            push_intent("work/prod-examined", "head-1"),
            HostActionStatus::Pending,
        );
        let cfg = config();
        let mut adapter = production_adapter(FakeGitHub::new());
        let mut calls = 0u32;
        let report = adapter
            .reconcile_outbox_bounded(
                &store,
                &cfg,
                &mut || {
                    calls += 1;
                    if calls <= 2 { NOW } else { NOW + 10_000 }
                },
                Some(NOW + 5),
                None,
                8,
            )
            .unwrap();
        assert_eq!(
            report.examined, 1,
            "the single intent was examined: {report:?}"
        );
        assert!(report.deferred.is_empty(), "{report:?}");
        assert!(
            !report.deadline_cut,
            "an empty remainder is not a window cut: {report:?}"
        );
    }

    /// A bounded leg's read deadline never leaks into a later
    /// unbounded call on the same sticky client: the install is
    /// unconditional, so an unbounded call clears the slot instead of
    /// inheriting a previous leg's bound (#329 review).
    #[test]
    fn an_unbounded_call_clears_a_stale_read_deadline() {
        let store = SqliteStore::in_memory(2).unwrap();
        let cfg = config();
        let mut adapter = production_adapter(FakeGitHub::new());
        adapter
            .reconcile_outbox_bounded(&store, &cfg, &mut || NOW, Some(NOW + 30), None, 8)
            .unwrap();
        adapter
            .reconcile_outbox_bounded(&store, &cfg, &mut || NOW, None, None, 8)
            .unwrap();
        let deadlines = &adapter.client_mut().deadlines;
        assert_eq!(deadlines.len(), 2, "{deadlines:?}");
        assert!(
            deadlines[0].is_some(),
            "the bounded call installed its deadline"
        );
        assert!(
            deadlines[1].is_none(),
            "the unbounded call cleared the slot: {deadlines:?}"
        );
    }

    /// The same unconditional-install rule holds on the drain leg's
    /// `host_write`-denied early return (#329 review): a denied drain
    /// makes no remote calls, but skipping the install would leave the
    /// previous leg's deadline in the sticky slot — the slot must be
    /// cleared (or set) before any early return.
    #[test]
    fn a_denied_drain_still_clears_the_sticky_read_deadline() {
        let store = SqliteStore::in_memory(2).unwrap();
        let mut denied = config();
        denied.allowed_effects.host_write = false;
        let mut adapter = production_adapter(FakeGitHub::new());
        adapter
            .reconcile_outbox_bounded(&store, &config(), &mut || NOW, Some(NOW + 30), None, 8)
            .unwrap();
        adapter
            .apply_outbox_bounded(&store, &denied, &mut || NOW, None, None, 8)
            .unwrap();
        let deadlines = &adapter.client_mut().deadlines;
        assert_eq!(deadlines.len(), 2, "{deadlines:?}");
        assert!(
            deadlines[1].is_none(),
            "the denied drain still clears the leftover deadline: {deadlines:?}"
        );
    }

    /// Stall markers name only gated phases: a `deferrals` slot
    /// restored at-bound for a non-gated index (the timed sweep, the
    /// Attention derivation) is inert state — that phase can never
    /// report a gate deferral, so it can never stall (#329 review).
    #[test]
    fn a_non_gated_index_is_never_named_stalled() {
        let store = SqliteStore::in_memory(2).unwrap();
        let settings = settings();
        let mut host = FixtureGithub::new();
        let mut schedule = TickSchedule::default();
        schedule.deferrals[5] = STARVATION_BOUND;
        schedule.deferrals[8] = STARVATION_BOUND;
        let report = run_scripted(&store, &settings, &mut schedule, &mut host, &mut || NOW);
        assert!(
            !report
                .stalls
                .iter()
                .any(|s| s == "timed_sweep" || s == "attention_derivation"),
            "non-gated phases are never named stalled: {:?}",
            report.stalls
        );
    }

    #[test]
    fn the_source_refresh_queue_rotates_its_deferred_tail() {
        // #809: a pass window that admits fewer reads than the queue
        // holds must not starve the same trailing sources forever —
        // the queue orders least-recently-serviced on the durable
        // per-source service cursor, and a consumed slot stamps the
        // cursor even when the read lands unchanged.
        let store = SqliteStore::in_memory(2).unwrap();
        let (w1, _e1) = submit_with_sources(&store, "k-rot-1", vec![source(7, "r1", "d1")]);
        let (w2, _e2) = submit_with_sources(&store, "k-rot-2", vec![source(8, "r2", "d2")]);
        let (w3, _e3) = submit_with_sources(&store, "k-rot-3", vec![source(9, "r3", "d3")]);
        let mut fake = FakeGitHub::new();
        for (n, r, d) in [(7, "r1", "d1"), (8, "r2", "d2"), (9, "r3", "d3")] {
            fake.issues.insert(
                format!("issue-{n}"),
                Ok(RemoteIssue {
                    source_revision: r.into(),
                    content_digest: d.into(),
                    state: IssueState::Open,
                    title: String::new(),
                    body: String::new(),
                }),
            );
        }
        let mut adapter = production_adapter(fake);
        let cfg = config();
        let (k7, k8, k9) = (
            issue(7).to_string(),
            issue(8).to_string(),
            issue(9).to_string(),
        );
        // One read slot per pass: `now` is the first clock call and
        // each queued source's deadline check the next, so the second
        // check lands exactly on the deadline and defers the rest.
        let calls = std::cell::Cell::new(0i64);
        let pass = |adapter: &mut GitHubAdapter<FakeGitHub>| {
            calls.set(0);
            adapter
                .refresh_sources(
                    &store,
                    &cfg,
                    &mut || {
                        calls.set(calls.get() + 1);
                        NOW + calls.get()
                    },
                    Some(NOW + 3),
                    None,
                )
                .unwrap()
        };
        let first = pass(&mut adapter);
        assert_eq!(
            (first.ingested, first.deferred.clone()),
            (1, vec![k8.clone(), k9.clone()]),
            "the window admits the queue's first source: {first:?}"
        );
        let second = pass(&mut adapter);
        assert_eq!(
            (second.ingested, second.deferred.clone()),
            (1, vec![k9.clone(), k7.clone()]),
            "the serviced source leaves the head; the next never-serviced one leads: {second:?}"
        );
        let third = pass(&mut adapter);
        assert_eq!(
            (third.ingested, third.deferred.clone()),
            (1, vec![k7.clone(), k8.clone()]),
            "the last never-serviced source is reached: {third:?}"
        );
        for (work, key) in [(&w1, "r1"), (&w2, "r2"), (&w3, "r3")] {
            assert_eq!(
                issue_facts(&store, work).last().map(|(r, _, _)| r.as_str()),
                Some(key),
                "every source was read once its turn came"
            );
        }
        let observed = store
            .transact(|tx| tx.observations_for_work(&w1))
            .unwrap()
            .len();
        let fourth = pass(&mut adapter);
        assert_eq!(
            (fourth.ingested, fourth.unchanged, fourth.deferred.clone()),
            (0, 1, vec![k8.clone(), k9.clone()]),
            "a deduped re-read still consumed and stamped its slot: {fourth:?}"
        );
        assert_eq!(
            store
                .transact(|tx| tx.observations_for_work(&w1))
                .unwrap()
                .len(),
            observed,
            "the service record stamps the usage cursor, never the observation log"
        );
        let fifth = pass(&mut adapter);
        assert_eq!(
            (fifth.unchanged, fifth.deferred.clone()),
            (1, vec![k9.clone(), k7.clone()]),
            "the rotation keeps moving through already-serviced sources: {fifth:?}"
        );
    }

    #[test]
    fn out_of_order_head_history_never_rolls_the_current_head_back() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, e) = submit(&store, "k-order");
        let cfg = config();
        let change = change_ref("cr-order");
        open_change_receipt(&store, &w, &change, "main");
        let obs = |head: &str, at: i64| Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: Some(e.clone()),
            fact: ObservationFact::ChangeHead {
                change: change.clone(),
                head: CommitRevision::new(cfg.host.repository.clone(), head).unwrap(),
            },
            observed_unix_seconds: at,
        };
        workloop_core::work::handle_observation(&store, &cfg, &obs("head-new", NOW + 10), NOW + 10)
            .unwrap();
        workloop_core::work::handle_observation(&store, &cfg, &obs("head-new", NOW + 10), NOW + 10)
            .unwrap();
        workloop_core::work::handle_observation(&store, &cfg, &obs("head-old", NOW), NOW + 20)
            .unwrap();
        let heads = head_facts(&store, &w);
        assert_eq!(
            heads,
            vec![
                "head-new".to_string(),
                "head-new".to_string(),
                "head-old".to_string()
            ],
            "history keeps every delivery"
        );
        let detail = store
            .transact(|tx| projection::work_detail(&*tx, &w, NOW + 30))
            .unwrap();
        let QueryResult::Found { value: detail, .. } = detail else {
            panic!("work detail missing: {detail:?}")
        };
        assert_eq!(
            detail
                .current_change
                .and_then(|(_, head)| head)
                .map(|h| h.object),
            Some("head-new".to_string()),
            "the stale delivery stays history — current never rolls back"
        );
    }

    #[test]
    fn a_change_outside_the_works_binding_is_never_rebound() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, e) = submit(&store, "k-rebind");
        let foreign = ChangeRequestRef {
            repository: RepositoryRef::new(
                config().host.repository.host.clone(),
                RepositoryId::trusted("other-repo"),
            ),
            change_request: ChangeRequestId::trusted("cr-9"),
            display_number: None,
        };
        let mut adapter = production_adapter(FakeGitHub::new());
        let cfg = config();
        let result = adapter.refresh_change_for_work(&store, &cfg, &foreign, &w, &Some(e), NOW);
        assert!(
            matches!(result, Err(StoreError::ConstraintConflict { .. })),
            "a foreign repository cannot be re-attributed: {result:?}"
        );
        assert!(head_facts(&store, &w).is_empty(), "no fact was ingested");
    }

    #[test]
    fn a_poll_availability_cycle_at_one_head_recovers_then_fails_again() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-cycle");
        let change = change_ref("cr-cycle");
        let head = CommitRevision::new(config().host.repository.clone(), "head-9").unwrap();
        open_change_receipt(&store, &w, &change, "main");
        insert_outbox_intent(
            &store,
            &w,
            HostAction::MarkReady {
                change: change.clone(),
                expected_head: head,
            },
            HostActionStatus::Applied,
        );
        let mut fake = FakeGitHub::new();
        fake.pulls
            .insert(cfg_key("cr-cycle"), Ok(FakeGitHub::pull("head-9")));
        fake.reviews.insert(cfg_key("cr-cycle"), Ok(vec![]));
        fake.findings.insert(cfg_key("cr-cycle"), Ok(vec![]));
        fake.branches
            .insert(cfg_key("main"), Ok(Some("tb-1".into())));
        let mut adapter = production_adapter(fake);
        let settings = settings();
        let review_availability = |store: &SqliteStore| {
            let detail = store
                .transact(|tx| projection::work_detail(&*tx, &w, NOW))
                .unwrap();
            let QueryResult::Found { sources, value, .. } = detail else {
                panic!("work detail missing: {detail:?}")
            };
            (
                sources
                    .iter()
                    .find(|s| s.source.starts_with("review"))
                    .map(|s| s.availability.clone()),
                value.current_round_id.is_some(),
            )
        };
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(
            review_availability(&store),
            (Some(projection::Availability::Known), true),
            "the first clean poll seals the complete round"
        );
        adapter.client_mut().reviews.insert(
            cfg_key("cr-cycle"),
            Err(ApiError::Unknown {
                reason: "outage".into(),
                deadline_cut: None,
            }),
        );
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(
            review_facts(&store, &w).last().unwrap().1,
            Completeness::Unavailable {
                reason: "reviews read failed: outage".into()
            },
            "the outage is the latest recorded review evidence"
        );
        assert_eq!(
            review_availability(&store),
            (Some(projection::Availability::Known), true),
            "the projection retains the prior sealed round through the outage window"
        );
        adapter
            .client_mut()
            .reviews
            .insert(cfg_key("cr-cycle"), Ok(vec![]));
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(
            review_facts(&store, &w).last().unwrap().1,
            Completeness::Complete,
            "the recovered poll is re-ingested at the same head, not deduplicated away"
        );
        assert_eq!(
            review_availability(&store),
            (Some(projection::Availability::Known), true),
            "the projected review availability is known again"
        );
        adapter.client_mut().reviews.insert(
            cfg_key("cr-cycle"),
            Err(ApiError::Unknown {
                reason: "outage".into(),
                deadline_cut: None,
            }),
        );
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(
            review_facts(&store, &w).last().unwrap().1,
            Completeness::Unavailable {
                reason: "reviews read failed: outage".into()
            },
            "the second identical outage is recorded too"
        );
        assert_eq!(
            review_availability(&store),
            (Some(projection::Availability::Known), true),
            "the prior complete round stays projected through the second outage"
        );
        let review_observations = review_facts(&store, &w);
        assert_eq!(
            review_observations
                .iter()
                .map(|(_, c)| c.is_complete())
                .collect::<Vec<_>>(),
            vec![true, false, true, false],
            "every poll episode lands its own review fact"
        );
    }

    #[test]
    fn findings_changes_a_b_a_resurface_the_first_set() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-aba");
        let change = change_ref("cr-aba");
        let head = CommitRevision::new(config().host.repository.clone(), "head-1").unwrap();
        insert_outbox_intent(
            &store,
            &w,
            HostAction::MarkReady {
                change: change.clone(),
                expected_head: head,
            },
            HostActionStatus::Applied,
        );
        let finding = |id: &str| RemoteReviewFinding {
            finding_id: id.into(),
            review_id: "rv-1".into(),
            commit_sha: "head-1".into(),
            path: None,
            line: None,
            is_reply: false,
            body: format!("body-{id}"),
        };
        let mut fake = FakeGitHub::new();
        fake.pulls
            .insert(cfg_key("cr-aba"), Ok(FakeGitHub::pull("head-1")));
        fake.reviews.insert(cfg_key("cr-aba"), Ok(vec![]));
        fake.findings
            .insert(cfg_key("cr-aba"), Ok(vec![finding("f-a")]));
        fake.branches
            .insert(cfg_key("main"), Ok(Some("tb-1".into())));
        let mut adapter = production_adapter(fake);
        let settings = settings();
        let round_sets = |store: &SqliteStore| {
            store
                .transact(|tx| {
                    let rounds = tx.rounds_for_work(&w)?;
                    let mut sets = Vec::new();
                    for round in &rounds {
                        sets.push(
                            tx.occurrences(&round.id)?
                                .into_iter()
                                .map(|o| o.source_key)
                                .collect::<Vec<_>>(),
                        );
                    }
                    Ok(sets)
                })
                .unwrap()
        };
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(round_sets(&store), vec![vec!["f-a".to_string()]]);
        adapter
            .client_mut()
            .findings
            .insert(cfg_key("cr-aba"), Ok(vec![finding("f-b")]));
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(
            round_sets(&store),
            vec![vec!["f-a".to_string()], vec!["f-b".to_string()]]
        );
        adapter
            .client_mut()
            .findings
            .insert(cfg_key("cr-aba"), Ok(vec![finding("f-a")]));
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        let sets = round_sets(&store);
        assert_eq!(
            sets.last().unwrap(),
            &vec!["f-a".to_string()],
            "the return to the earlier finding set is re-ingested, not suppressed: {sets:?}"
        );
    }

    #[test]
    fn a_work_bound_to_a_different_adapter_is_never_read() {
        let store = SqliteStore::in_memory(2).unwrap();
        let mut drifted_cfg = config_with_issue_read();
        drifted_cfg.host.adapter = AdapterId::trusted("legacy-github");
        let d = handle_command(
            &store,
            &drifted_cfg,
            &CommandRequest {
                actor: Actor {
                    kind: ActorKind::Human,
                    external_id: "op".into(),
                },
                origin: Origin("cli".into()),
                idempotency_key: "k-drifted".into(),
                body: CommandBody::Submit {
                    intent: "intent-drifted".into(),
                    sources: vec![source(7, "rev-1", "d1")],
                    constraints: vec![],
                    verification_argv: vec![],
                    verification_writable_paths: vec![],
                },
            },
            NOW,
        )
        .unwrap();
        let CommandDecision::Accepted {
            work_id: Some(w),
            effect: CommandEffect::WorkCreated { execution_id },
            ..
        } = d
        else {
            panic!("submit drifted: {d:?}")
        };
        let mut fake = FakeGitHub::new();
        fake.issues.insert(
            "issue-7".into(),
            Ok(RemoteIssue {
                source_revision: "rev-1".into(),
                content_digest: "d1".into(),
                state: IssueState::Open,
                title: String::new(),
                body: String::new(),
            }),
        );
        let mut adapter = production_adapter(fake);
        let settings = settings();
        let report = run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(statuses(&report), vec!["completed"; 9]);
        assert!(
            issue_facts(&store, &w).is_empty(),
            "a foreign-adapter work is skipped, never read: {:?}",
            issue_facts(&store, &w)
        );
        let cfg = config();
        let change = change_ref("cr-drifted");
        let result = adapter.refresh_change_for_work(
            &store,
            &cfg,
            &change,
            &w,
            &Some(execution_id.clone()),
            NOW,
        );
        assert!(
            matches!(result, Err(StoreError::ConstraintConflict { .. })),
            "an explicit read of a drifted-adapter work is rejected: {result:?}"
        );
        assert!(head_facts(&store, &w).is_empty());
    }

    #[test]
    fn refresh_change_for_work_rejects_a_foreign_execution() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w1, _e1) = submit(&store, "k-exec-1");
        let (_w2, e2) = submit(&store, "k-exec-2");
        let mut adapter = production_adapter(FakeGitHub::new());
        let cfg = config();
        let change = change_ref("cr-exec");
        let result = adapter.refresh_change_for_work(&store, &cfg, &change, &w1, &Some(e2), NOW);
        assert!(
            matches!(result, Err(StoreError::ConstraintConflict { .. })),
            "an execution of another work is rejected: {result:?}"
        );
        assert!(head_facts(&store, &w1).is_empty());
    }

    #[test]
    fn the_same_change_id_in_another_repository_never_crosses() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-cross");
        let change = change_ref("cr-x");
        let head = CommitRevision::new(config().host.repository.clone(), "head-a").unwrap();
        insert_outbox_intent(
            &store,
            &w,
            HostAction::MarkReady {
                change: change.clone(),
                expected_head: head,
            },
            HostActionStatus::Applied,
        );
        let other_repo = RepositoryRef::new(
            config().host.repository.host.clone(),
            RepositoryId::trusted("other-repo"),
        );
        let foreign_change = ChangeRequestRef {
            repository: other_repo.clone(),
            change_request: ChangeRequestId::trusted("cr-x"),
            display_number: None,
        };
        workloop_core::work::handle_observation(
            &store,
            &config(),
            &Observation {
                delivery: None,
                subject_work_id: Some(w.clone()),
                subject_execution_id: None,
                fact: ObservationFact::ChangeHead {
                    change: foreign_change,
                    head: CommitRevision::new(other_repo.clone(), "head-b").unwrap(),
                },
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
        let mut fake = FakeGitHub::new();
        fake.pulls
            .insert(cfg_key("cr-x"), Ok(FakeGitHub::pull("head-a")));
        fake.pulls.insert(
            remote_key(&other_repo, "cr-x"),
            Ok(FakeGitHub::pull("head-b")),
        );
        let mut adapter = production_adapter(fake);
        let settings = settings();
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        let heads = head_facts(&store, &w);
        assert_eq!(
            heads.iter().filter(|h| h.as_str() == "head-a").count(),
            1,
            "the bound repository's read lands: {heads:?}"
        );
        assert_eq!(
            heads.iter().filter(|h| h.as_str() == "head-b").count(),
            1,
            "the foreign repository's observation stays its own evidence: {heads:?}"
        );
    }

    #[test]
    fn a_target_branch_move_updates_the_current_target_without_a_head_move() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-target");
        let change = change_ref("cr-target");
        let head = CommitRevision::new(config().host.repository.clone(), "head-1").unwrap();
        open_change_receipt(&store, &w, &change, "main");
        insert_outbox_intent(
            &store,
            &w,
            HostAction::MarkReady {
                change: change.clone(),
                expected_head: head,
            },
            HostActionStatus::Applied,
        );
        let mut fake = FakeGitHub::new();
        fake.pulls
            .insert(cfg_key("cr-target"), Ok(FakeGitHub::pull("head-1")));
        fake.reviews.insert(cfg_key("cr-target"), Ok(vec![]));
        fake.findings.insert(cfg_key("cr-target"), Ok(vec![]));
        fake.branches
            .insert(cfg_key("main"), Ok(Some("tb-1".into())));
        let mut adapter = production_adapter(fake);
        let settings = settings();
        let detail = |store: &SqliteStore| {
            let detail = store
                .transact(|tx| projection::work_detail(&*tx, &w, NOW))
                .unwrap();
            let QueryResult::Found { value, .. } = detail else {
                panic!("work detail missing: {detail:?}")
            };
            value
        };
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        let first = detail(&store);
        assert!(
            first.current_round_id.is_some(),
            "the review fact binds the observed target revision: {first:?}"
        );
        adapter
            .client_mut()
            .branches
            .insert(cfg_key("main"), Ok(Some("tb-2".into())));
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        let second = detail(&store);
        assert_eq!(
            head_facts(&store, &w)
                .iter()
                .filter(|h| h.as_str() == "head-1")
                .count(),
            1,
            "the head never moved and the identical re-read is deduplicated"
        );
        assert_ne!(
            first.current_round_id, second.current_round_id,
            "a target-only move is a new diff target with its own round"
        );
        let targets: Vec<Option<String>> = store
            .transact(|tx| tx.observations_for_work(&w))
            .unwrap()
            .iter()
            .filter_map(|o| match &o.fact {
                ObservationFact::Review { target, .. } => {
                    Some(target.target_revision.as_ref().map(|r| r.object.clone()))
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            targets,
            vec![Some("tb-1".to_string()), Some("tb-2".to_string())],
            "each review binds the target revision it was read against"
        );
    }

    #[test]
    fn a_historical_review_is_never_rebound_onto_a_moved_target() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-pin");
        let change = change_ref("cr-pin");
        let head = CommitRevision::new(config().host.repository.clone(), "head-1").unwrap();
        open_change_receipt(&store, &w, &change, "main");
        insert_outbox_intent(
            &store,
            &w,
            HostAction::MarkReady {
                change: change.clone(),
                expected_head: head,
            },
            HostActionStatus::Applied,
        );
        let review = |id: &str| RemoteReview {
            review_id: id.into(),
            commit_sha: "head-1".into(),
            author: "reviewer".into(),
            body: String::new(),
            changes_requested: false,
        };
        let mut fake = FakeGitHub::new();
        fake.pulls
            .insert(cfg_key("cr-pin"), Ok(FakeGitHub::pull("head-1")));
        fake.reviews
            .insert(cfg_key("cr-pin"), Ok(vec![review("rv-1")]));
        fake.findings.insert(cfg_key("cr-pin"), Ok(vec![]));
        fake.branches
            .insert(cfg_key("main"), Ok(Some("tb-1".into())));
        let mut adapter = production_adapter(fake);
        let settings = settings();
        let detail = |store: &SqliteStore| {
            let detail = store
                .transact(|tx| projection::work_detail(&*tx, &w, NOW))
                .unwrap();
            let QueryResult::Found { value, sources, .. } = detail else {
                panic!("work detail missing: {detail:?}")
            };
            (value, sources)
        };
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        let (first, _) = detail(&store);
        assert!(
            first.current_round_id.is_some(),
            "the clean review seals a round for the observed target"
        );
        adapter
            .client_mut()
            .branches
            .insert(cfg_key("main"), Ok(Some("tb-2".into())));
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        let (moved, moved_sources) = detail(&store);
        assert_eq!(
            moved.current_round_id, None,
            "the old review is not re-sealed for the moved target"
        );
        assert!(
            moved_sources
                .iter()
                .any(|s| s.source == "review"
                    && s.availability == projection::Availability::Unavailable),
            "the review surface reports unavailable for the unmanned target: {moved_sources:?}"
        );
        let rv1_targets: Vec<Option<String>> = store
            .transact(|tx| tx.observations_for_work(&w))
            .unwrap()
            .iter()
            .filter_map(|o| match &o.fact {
                ObservationFact::Review {
                    target,
                    source_revision,
                    ..
                } if source_revision.as_deref() == Some("rv-1") => {
                    Some(target.target_revision.as_ref().map(|r| r.object.clone()))
                }
                _ => None,
            })
            .collect();
        assert!(
            rv1_targets.iter().all(|t| t.as_deref() == Some("tb-1")),
            "the historical review stays bound to the target it examined: {rv1_targets:?}"
        );
        adapter
            .client_mut()
            .reviews
            .insert(cfg_key("cr-pin"), Ok(vec![review("rv-1"), review("rv-2")]));
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        let (fresh, _) = detail(&store);
        assert!(
            fresh.current_round_id.is_some(),
            "the genuinely new review seals the current target"
        );
        let rv2_targets: Vec<Option<String>> = store
            .transact(|tx| tx.observations_for_work(&w))
            .unwrap()
            .iter()
            .filter_map(|o| match &o.fact {
                ObservationFact::Review {
                    target,
                    source_revision,
                    ..
                } if source_revision.as_deref() == Some("rv-2") => {
                    Some(target.target_revision.as_ref().map(|r| r.object.clone()))
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            rv2_targets,
            vec![Some("tb-2".to_string())],
            "the new review binds the target it was observed under"
        );
    }

    #[test]
    fn identical_polls_record_each_fact_once_per_state() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-dedup");
        let change = change_ref("cr-dedup");
        let head = CommitRevision::new(config().host.repository.clone(), "head-1").unwrap();
        insert_outbox_intent(
            &store,
            &w,
            HostAction::MarkReady {
                change: change.clone(),
                expected_head: head,
            },
            HostActionStatus::Applied,
        );
        let mut fake = FakeGitHub::new();
        fake.pulls
            .insert(cfg_key("cr-dedup"), Ok(FakeGitHub::pull("head-1")));
        fake.checks.insert(
            cfg_key("head-1"),
            Ok(vec![RemoteCheckRun {
                check_run_id: "run-1".into(),
                name: "ci".into(),
                head_sha: "head-1".into(),
                conclusion: CheckConclusion::Success,
                producer: "app-ci".into(),
            }]),
        );
        fake.reviews.insert(cfg_key("cr-dedup"), Ok(vec![]));
        fake.findings.insert(cfg_key("cr-dedup"), Ok(vec![]));
        fake.branches
            .insert(cfg_key("main"), Ok(Some("tb-1".into())));
        let mut adapter = production_adapter(fake);
        let settings = settings();
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        // A merge-detection check is service bookkeeping, not evidence:
        // its durable record is the pair's service cursor on the usage
        // row, overwritten in place — never an observation per pass.
        let count = |store: &SqliteStore| {
            store
                .transact(|tx| tx.observations_for_work(&w))
                .unwrap()
                .len()
        };
        let service_position = |store: &SqliteStore| {
            store
                .transact(|tx| tx.work_usage(&w))
                .unwrap()
                .and_then(|usage| usage.merge_check_position(&change))
        };
        let first = count(&store);
        let first_service = service_position(&store);
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(
            count(&store),
            first,
            "identical polls record no duplicate facts"
        );
        let service = service_position(&store);
        assert!(
            service.is_some() && service > first_service,
            "each pass advances the pair's service cursor"
        );
        let rounds = store.transact(|tx| tx.rounds_for_work(&w)).unwrap().len();
        assert_eq!(rounds, 1, "identical polls seal no extra round");
        adapter.client_mut().checks.insert(
            cfg_key("head-1"),
            Ok(vec![RemoteCheckRun {
                check_run_id: "run-1".into(),
                name: "ci".into(),
                head_sha: "head-1".into(),
                conclusion: CheckConclusion::Failure,
                producer: "app-ci".into(),
            }]),
        );
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert!(
            count(&store) > first,
            "a changed conclusion is new evidence"
        );
    }
    #[test]
    fn the_source_refresh_report_counts_each_change_subject_exactly_once() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-report");
        let change = change_ref("cr-report");
        let head = CommitRevision::new(config().host.repository.clone(), "head-1").unwrap();
        insert_outbox_intent(
            &store,
            &w,
            HostAction::MarkReady {
                change: change.clone(),
                expected_head: head,
            },
            HostActionStatus::Applied,
        );
        let mut fake = FakeGitHub::new();
        fake.pulls
            .insert(cfg_key("cr-report"), Ok(FakeGitHub::pull("head-1")));
        fake.checks.insert(
            cfg_key("head-1"),
            Ok(vec![RemoteCheckRun {
                check_run_id: "run-1".into(),
                name: "ci".into(),
                head_sha: "head-1".into(),
                conclusion: CheckConclusion::Success,
                producer: "app-ci".into(),
            }]),
        );
        fake.reviews.insert(cfg_key("cr-report"), Ok(vec![]));
        fake.findings.insert(cfg_key("cr-report"), Ok(vec![]));
        fake.branches
            .insert(cfg_key("main"), Ok(Some("tb-1".into())));
        let mut adapter = production_adapter(fake);
        let cfg = config();
        let first = adapter
            .refresh_sources(&store, &cfg, &mut || NOW, None, None)
            .unwrap();
        assert_eq!(
            (first.ingested, first.unchanged, first.deferred.len()),
            (1, 0, 0),
            "the first poll of one change subject is one ingested subject"
        );
        let repeat = adapter
            .refresh_sources(&store, &cfg, &mut || NOW, None, None)
            .unwrap();
        assert_eq!(
            (repeat.ingested, repeat.unchanged),
            (0, 1),
            "an identical repeat is one unchanged subject"
        );
        adapter.client_mut().checks.insert(
            cfg_key("head-1"),
            Ok(vec![RemoteCheckRun {
                check_run_id: "run-1".into(),
                name: "ci".into(),
                head_sha: "head-1".into(),
                conclusion: CheckConclusion::Failure,
                producer: "app-ci".into(),
            }]),
        );
        let changed = adapter
            .refresh_sources(&store, &cfg, &mut || NOW, None, None)
            .unwrap();
        assert_eq!(
            (changed.ingested, changed.unchanged),
            (1, 0),
            "a check-only transition still counts as an ingested subject"
        );
        adapter.client_mut().reviews.insert(
            cfg_key("cr-report"),
            Err(ApiError::Unknown {
                reason: "outage".into(),
                deadline_cut: None,
            }),
        );
        let outage = adapter
            .refresh_sources(&store, &cfg, &mut || NOW, None, None)
            .unwrap();
        assert_eq!(
            (outage.ingested, outage.unchanged),
            (1, 0),
            "unavailable evidence is still a new observation for the subject"
        );
        let settings = settings();
        let report = run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(
            report.phases[0].processed, 1,
            "phase 1 reports the processed change subject"
        );
    }

    #[test]
    fn a_webhook_partial_review_pins_the_first_concrete_target() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-whpin");
        let change = change_ref("cr-whpin");
        let head = CommitRevision::new(config().host.repository.clone(), "head-1").unwrap();
        open_change_receipt(&store, &w, &change, "main");
        insert_outbox_intent(
            &store,
            &w,
            HostAction::MarkReady {
                change: change.clone(),
                expected_head: head.clone(),
            },
            HostActionStatus::Applied,
        );
        let review = |id: &str| RemoteReview {
            review_id: id.into(),
            commit_sha: "head-1".into(),
            author: "reviewer".into(),
            body: String::new(),
            changes_requested: false,
        };
        let mut fake = FakeGitHub::new();
        fake.pulls
            .insert(cfg_key("cr-whpin"), Ok(FakeGitHub::pull("head-1")));
        fake.reviews
            .insert(cfg_key("cr-whpin"), Ok(vec![review("rv-1")]));
        fake.findings.insert(cfg_key("cr-whpin"), Ok(vec![]));
        fake.branches
            .insert(cfg_key("main"), Ok(Some("tb-1".into())));
        let mut adapter = production_adapter(fake);
        let settings = settings();
        let cfg = config();
        let delivery = workloop_github::adapter::WebhookDelivery {
            event_id: "guid-rv1".into(),
            emitted_at: NOW,
            fact: workloop_github::adapter::WebhookFact::Review {
                change: change.clone(),
                head: head.clone(),
                review_id: "rv-1".into(),
                source: "reviewer".into(),
            },
        };
        let receipt = adapter
            .deliver_webhook(&store, &cfg, &delivery, NOW)
            .unwrap();
        assert_eq!(
            receipt,
            workloop_core::work::IngestReceipt::Recorded,
            "the webhook records its partial, target-less review"
        );
        let detail = |store: &SqliteStore| {
            let detail = store
                .transact(|tx| projection::work_detail(&*tx, &w, NOW))
                .unwrap();
            let QueryResult::Found { value, .. } = detail else {
                panic!("work detail missing: {detail:?}")
            };
            value
        };
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert!(
            detail(&store).current_round_id.is_some(),
            "the first concrete target seals the review seen earlier as partial"
        );
        let dup = adapter
            .deliver_webhook(&store, &cfg, &delivery, NOW)
            .unwrap();
        assert_eq!(
            dup,
            workloop_core::work::IngestReceipt::Duplicate,
            "the same delivery GUID stays idempotent"
        );
        adapter
            .client_mut()
            .branches
            .insert(cfg_key("main"), Ok(Some("tb-2".into())));
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(
            detail(&store).current_round_id,
            None,
            "the pinned review is not rebound to the moved target"
        );
        adapter.client_mut().reviews.insert(
            cfg_key("cr-whpin"),
            Ok(vec![review("rv-1"), review("rv-2")]),
        );
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert!(
            detail(&store).current_round_id.is_some(),
            "a genuinely new review under the moved target seals the current round"
        );
    }

    #[test]
    fn the_production_adapter_declares_issue_read_for_source_bound_work() {
        // A config derived from the adapter's own declared set — the
        // shape contract and live tests build — must admit a
        // source-bound Submit. The driver reads declared issues, so a
        // missing `issue_read` rejects that Work as
        // unsupported_capability even though the read exists.
        let store = SqliteStore::in_memory(2).unwrap();
        let mut cfg = config_with_issue_read();
        cfg.declared_capabilities = GitHubAdapter::<FakeGitHub>::declared_capabilities()
            .iter()
            .map(|name| HostCapability::from_name(name).expect("contract capability name"))
            .collect();
        let d = handle_command(
            &store,
            &cfg,
            &CommandRequest {
                actor: Actor {
                    kind: ActorKind::Human,
                    external_id: "op".into(),
                },
                origin: Origin("cli".into()),
                idempotency_key: "k-caps".into(),
                body: CommandBody::Submit {
                    intent: "intent-caps".into(),
                    sources: vec![source(7, "rev-1", "d1")],
                    constraints: vec![],
                    verification_argv: vec![],
                    verification_writable_paths: vec![],
                },
            },
            NOW,
        )
        .unwrap();
        assert!(
            matches!(d, CommandDecision::Accepted { .. }),
            "a source-bound submit under the adapter's declared set is admitted: {d:?}"
        );
    }

    #[test]
    fn a_source_on_an_unserved_host_records_unavailable_and_is_never_read() {
        let store = SqliteStore::in_memory(2).unwrap();
        let foreign_source = SourceSnapshot {
            issue: IssueRef {
                repository: RepositoryRef::new(
                    HostInstanceId::trusted("ghe.corp.example"),
                    RepositoryId::trusted("other/repo"),
                ),
                issue: IssueId::trusted("issue-9"),
                display_number: Some(9),
            },
            source_revision: "rev-f".into(),
            content_digest: "digest-f".into(),
        };
        let (w, _e) = submit_with_sources(&store, "k-foreign-src", vec![foreign_source]);
        let mut fake = FakeGitHub::new();
        // The answer the served host would return if the read were
        // attempted: recording it would bind the foreign source to the
        // wrong remote's state.
        fake.issues.insert(
            "issue-9".into(),
            Ok(RemoteIssue {
                source_revision: "rev-wrong-host".into(),
                content_digest: "d-wrong".into(),
                state: IssueState::Open,
                title: String::new(),
                body: String::new(),
            }),
        );
        let mut adapter = production_adapter(fake);
        let settings = settings();
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(
            issue_facts(&store, &w).last().unwrap(),
            &(String::new(), String::new(), IssueState::Unavailable),
            "an unserved host is unavailable evidence, never the served host's answer"
        );
    }

    #[test]
    fn a_finished_works_change_is_never_polled_again() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, e) = submit(&store, "k-finished");
        let change = change_ref("cr-done");
        let head = CommitRevision::new(config().host.repository.clone(), "head-1").unwrap();
        insert_outbox_intent(
            &store,
            &w,
            HostAction::MarkReady {
                change: change.clone(),
                expected_head: head,
            },
            HostActionStatus::Applied,
        );
        // The Execution reaches a terminal state: the Work's change is
        // history and phase 1 owes it no further reads — the same
        // active-Execution scope `declared_sources` applies to issues.
        store
            .transact(|tx| {
                let mut execution = tx.execution(&e)?.unwrap();
                let expected = execution.state.clone();
                execution.state = ExecutionState::Succeeded;
                tx.apply(&Effect::UpdateExecution {
                    execution,
                    expected_state: expected,
                })
            })
            .unwrap();
        let mut fake = FakeGitHub::new();
        fake.pulls
            .insert(cfg_key("cr-done"), Ok(FakeGitHub::pull("head-1")));
        fake.reviews.insert(cfg_key("cr-done"), Ok(vec![]));
        fake.findings.insert(cfg_key("cr-done"), Ok(vec![]));
        fake.branches
            .insert(cfg_key("main"), Ok(Some("tb-1".into())));
        let mut adapter = production_adapter(fake);
        let settings = settings();
        let report = run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(statuses(&report), vec!["completed"; 9]);
        assert!(
            head_facts(&store, &w).is_empty(),
            "a finished Work's change is never re-read: {:?}",
            head_facts(&store, &w)
        );
    }

    fn intent_status(store: &SqliteStore, action_id: &str) -> HostActionStatus {
        store
            .transact(|tx| {
                Ok(tx
                    .action_intents()?
                    .into_iter()
                    .find(|i| i.action_id == action_id)
                    .map(|i| i.status))
            })
            .unwrap()
            .unwrap()
    }

    /// Every `host_action_result` receipt recorded for the Work, in
    /// observation order.
    fn action_receipts(
        store: &SqliteStore,
        work_id: &WorkId,
    ) -> Vec<(String, HostActionStatus, Vec<NormalizedEffectFact>)> {
        store
            .transact(|tx| tx.observations_for_work(work_id))
            .unwrap()
            .iter()
            .filter_map(|o| match &o.fact {
                ObservationFact::HostActionResult {
                    action_id,
                    status,
                    effects,
                    ..
                } => Some((action_id.clone(), status.clone(), effects.clone())),
                _ => None,
            })
            .collect()
    }

    /// Push lands and the follow-up create is refused: each stage keeps
    /// its own receipt — the push `applied`, the create `failed` — and
    /// the terminal failure is never retried into a duplicate effect.
    #[test]
    fn a_production_push_and_a_failed_create_keep_separate_receipts() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-prod-separate");
        let mut fake = FakeGitHub::new();
        fake.branches.insert(cfg_key("work/prod"), Ok(None));
        fake.arm(
            "open_pull",
            ArmedFault::Refuse(ApiError::Refused {
                reason: "validation failed".into(),
            }),
        );
        let push_id = insert_outbox_intent(
            &store,
            &w,
            push_intent("work/prod", "prod-head-1"),
            HostActionStatus::Pending,
        );
        let open_id = insert_outbox_intent(
            &store,
            &w,
            HostAction::OpenChangeRequest {
                source_branch: "work/prod".into(),
                target_branch: "main".into(),
                title: "t".into(),
                body: String::new(),
            },
            HostActionStatus::Pending,
        );
        let mut adapter = production_adapter(fake);
        let settings = settings();
        run_production(&store, &settings, &mut adapter, &mut || NOW);

        assert_eq!(
            intent_status(&store, &push_id),
            HostActionStatus::Applied,
            "the push receipt lands applied"
        );
        assert!(
            matches!(
                intent_status(&store, &open_id),
                HostActionStatus::Failed { .. }
            ),
            "the refused create is a definite failure, never unknown: {:?}",
            intent_status(&store, &open_id)
        );
        let receipts = action_receipts(&store, &w);
        assert_eq!(receipts.len(), 2, "one receipt per stage: {receipts:?}");
        assert!(receipts.iter().any(|(id, status, effects)| {
            id == &push_id
                && *status == HostActionStatus::Applied
                && effects.iter().any(|e| {
                    matches!(e, NormalizedEffectFact::RefPublished { branch, .. }
                        if branch == "work/prod")
                })
        }));
        assert!(receipts.iter().any(|(id, status, _)| {
            id == &open_id && matches!(status, HostActionStatus::Failed { .. })
        }));
        assert_eq!(
            adapter
                .client()
                .branch_head(&config().host.repository, "work/prod")
                .as_deref(),
            Some("prod-head-1"),
            "the remote branch carries the produced revision"
        );
        assert!(
            !adapter.client().pulls.values().any(|p| p.is_ok()),
            "the refused create left no change request"
        );

        // The failed stage is terminal: the next pass replays nothing.
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(action_receipts(&store, &w).len(), 2);
        assert!(
            !adapter.client().pulls.values().any(|p| p.is_ok()),
            "no blind retry opened a change request"
        );
    }

    /// A create whose response was lost lands remotely anyway: after a
    /// restart the read-only reconcile pass finds the recorded
    /// revision's matching change and settles `applied` — the original
    /// action id, payload, and actor are never re-issued.
    #[test]
    fn an_unknown_create_reconciles_from_the_remote_after_restart() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-prod-unknown");
        // The push already settled: it is the recorded source revision
        // the open's read-back matches against.
        insert_outbox_intent(
            &store,
            &w,
            push_intent("work/prod", "prod-head-1"),
            HostActionStatus::Applied,
        );
        let mut fake = FakeGitHub::new();
        fake.seed_branch_head(&config().host.repository, "work/prod", "prod-head-1");
        let open_id = insert_outbox_intent(
            &store,
            &w,
            HostAction::OpenChangeRequest {
                source_branch: "work/prod".into(),
                target_branch: "main".into(),
                title: "t".into(),
                body: String::new(),
            },
            HostActionStatus::Pending,
        );
        // The create lands but its response is lost: `unknown`, and the
        // remote now holds exactly one matching change request.
        fake.arm(
            "open_pull",
            ArmedFault::Lose(ApiError::Unknown {
                reason: "response lost".into(),
                deadline_cut: None,
            }),
        );
        let mut adapter = production_adapter(fake);
        let settings = settings();
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert!(
            matches!(
                intent_status(&store, &open_id),
                HostActionStatus::Unknown { .. }
            ),
            "the lost response is unknown, never failed: {:?}",
            intent_status(&store, &open_id)
        );
        assert_eq!(adapter.client().pull_seq, 1, "one create attempt landed");

        // Restart: a fresh adapter over the same remote state. The
        // reconcile pass — not a re-issued write — settles the intent.
        let remote = adapter.client().clone();
        let mut adapter = production_adapter(remote);
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(
            intent_status(&store, &open_id),
            HostActionStatus::Applied,
            "the read-back adopts the landed change under the original action id"
        );
        assert_eq!(
            adapter.client().pull_seq,
            1,
            "reconciliation never issues a second create"
        );
        let opened = action_receipts(&store, &w)
            .into_iter()
            .flat_map(|(_, _, effects)| effects)
            .find_map(|e| match e {
                NormalizedEffectFact::ChangeOpened { change, .. } => Some(change),
                _ => None,
            })
            .expect("the settled receipt carries the opened change");
        assert_eq!(opened.change_request.as_str(), "pr-1");
    }

    /// The remote head moved past the recorded prior: the guarded
    /// write refuses `stale_head`, the receipt is `failed`, and the
    /// observed remote position is recorded before the refusal so a
    /// later re-issue derives its guard from fresh evidence.
    #[test]
    fn a_stale_expected_head_refuses_the_push_and_records_the_remote_position() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, _e) = submit(&store, "k-prod-stale");
        let prior = CommitRevision::new(config().host.repository.clone(), "old-head").unwrap();
        let push_id = insert_outbox_intent(
            &store,
            &w,
            HostAction::PushRef {
                branch: "work/stale".into(),
                produced: CommitRevision::new(config().host.repository.clone(), "prod-head-2")
                    .unwrap(),
                expected_prior: Some(prior),
            },
            HostActionStatus::Pending,
        );
        let mut fake = FakeGitHub::new();
        fake.seed_branch_head(&config().host.repository, "work/stale", "new-head");
        let mut adapter = production_adapter(fake);
        let settings = settings();
        run_production(&store, &settings, &mut adapter, &mut || NOW);

        assert!(
            matches!(
                intent_status(&store, &push_id),
                HostActionStatus::Failed { ref reason } if reason.contains("stale_head")
            ),
            "the stale guard is a definite refusal: {:?}",
            intent_status(&store, &push_id)
        );
        let branch_states: Vec<BranchState> = store
            .transact(|tx| tx.observations_for_work(&w))
            .unwrap()
            .iter()
            .filter_map(|o| match &o.fact {
                ObservationFact::BranchState { state, .. } => Some(state.clone()),
                _ => None,
            })
            .collect();
        assert!(
            branch_states.iter().any(|s| matches!(
                s,
                BranchState::At { revision } if revision.object == "new-head"
            )),
            "the fresh remote position is recorded before the refusal: {branch_states:?}"
        );
        assert_eq!(
            adapter
                .client()
                .branch_head(&config().host.repository, "work/stale")
                .as_deref(),
            Some("new-head"),
            "the refused write never moved the remote"
        );
    }

    /// Permission drift has two honest shapes: a revoked execution
    /// grant skips the drain without a receipt or a spent attempt, and
    /// a remote refusal is a definite `failed` — never `unknown`,
    /// never retried blind.
    #[test]
    fn permission_drift_skips_or_fails_never_retries_blind() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, e) = submit(&store, "k-prod-drift");
        let push_id = insert_outbox_intent(
            &store,
            &w,
            push_intent("work/drift", "prod-head-3"),
            HostActionStatus::Pending,
        );
        // The execution's host_write grant is revoked after admission.
        store
            .transact(|tx| {
                let mut execution = tx.execution(&e)?.unwrap();
                let expected = execution.state.clone();
                execution.allowed_effects.host_write = false;
                tx.apply(&Effect::UpdateExecution {
                    execution,
                    expected_state: expected,
                })
            })
            .unwrap();
        let mut fake = FakeGitHub::new();
        fake.branches.insert(cfg_key("work/drift"), Ok(None));
        let mut adapter = production_adapter(fake);
        let settings = settings();
        let report = run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(
            intent_status(&store, &push_id),
            HostActionStatus::Pending,
            "a denied grant leaves the intent pending"
        );
        assert!(
            action_receipts(&store, &w).is_empty(),
            "no receipt is recorded for an attempt that never reached the host"
        );
        assert_eq!(
            adapter
                .client()
                .branch_head(&config().host.repository, "work/drift"),
            None,
            "the remote was never touched"
        );
        let _ = report;

        // Restore the grant; the remote now refuses the write — a
        // definite failure recorded once, terminal thereafter.
        store
            .transact(|tx| {
                let mut execution = tx.execution(&e)?.unwrap();
                let expected = execution.state.clone();
                execution.allowed_effects.host_write = true;
                tx.apply(&Effect::UpdateExecution {
                    execution,
                    expected_state: expected,
                })
            })
            .unwrap();
        adapter.client_mut().arm(
            "write_ref",
            ArmedFault::Refuse(ApiError::Refused {
                reason: "permission denied".into(),
            }),
        );
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert!(
            matches!(
                intent_status(&store, &push_id),
                HostActionStatus::Failed { ref reason } if reason == "permission denied"
            ),
            "the remote refusal is a definite failure: {:?}",
            intent_status(&store, &push_id)
        );
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(action_receipts(&store, &w).len(), 1);
    }

    /// A terminal settle waits for the outstanding receipt: with the
    /// writer proven gone and a cancel recorded, the Execution stays
    /// `stopping` — no Outcome — while the intent is `unknown`. The
    /// reconcile pass's `failed` receipt is what lets the settle
    /// record the cancelled Outcome.
    #[test]
    fn a_terminal_settle_waits_for_the_outstanding_receipt() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, e) = submit(&store, "k-prod-settle");
        let settings = settings();
        // A writer exists so its proven exit is the stop proof the
        // settle requires.
        let mut adapter = production_adapter(FakeGitHub::new());
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        let request = store
            .transact(|tx| {
                Ok(tx
                    .pending_requests()?
                    .into_iter()
                    .next()
                    .expect("one request"))
            })
            .unwrap();
        let invocation_id = store
            .transact(|tx| {
                let inv_id = tx.alloc_id("inv")?;
                tx.apply(&Effect::InsertInvocation {
                    invocation: Invocation {
                        id: InvocationId(inv_id.clone()),
                        request_id: request.request_id.clone(),
                        execution_id: e.clone(),
                        role: InvocationRole::Coding,
                        state: InvocationState::Prepared,
                        process_identity: Some(ProcessIdentity {
                            pid: 4242,
                            started_at: "boot".into(),
                            pgid: None,
                        }),
                        descendants: vec![],
                        required_artifacts: vec![],
                        evidence_refs: vec![],
                    },
                })?;
                Ok(InvocationId(inv_id))
            })
            .unwrap();
        // The push's response was lost: outstanding until reconciled.
        let push_id = insert_outbox_intent(
            &store,
            &w,
            push_intent("work/settle", "prod-head-4"),
            HostActionStatus::Unknown {
                reason: "response lost".into(),
            },
        );
        // Cancel the Work, then prove the writer gone.
        let version = store
            .transact(|tx| Ok(tx.work(&w)?.unwrap().version))
            .unwrap();
        handle_command(
            &store,
            &config(),
            &CommandRequest {
                actor: Actor {
                    kind: ActorKind::Human,
                    external_id: "op".into(),
                },
                origin: Origin("cli".into()),
                idempotency_key: "k-prod-settle-cancel".into(),
                body: CommandBody::Cancel {
                    work_id: w.clone(),
                    expected_work_version: version,
                    execution_id: Some(e.clone()),
                },
            },
            NOW,
        )
        .unwrap();
        assert_eq!(execution(&store, &e).state, ExecutionState::Stopping);
        workloop_core::work::handle_observation(
            &store,
            &config(),
            &Observation {
                delivery: None,
                subject_work_id: Some(w.clone()),
                subject_execution_id: Some(e.clone()),
                fact: ObservationFact::ProcessState {
                    invocation_id,
                    process_identity: "4242@boot".into(),
                    state: ProcessStateFact::Exited,
                    exit_code: Some(0),
                },
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
        let settled = execution(&store, &e);
        assert_eq!(
            settled.state,
            ExecutionState::Stopping,
            "the outstanding intent blocks the terminal settle"
        );
        assert!(settled.outcome.is_none(), "no Outcome before the receipt");

        // The remote branch is definitively absent: reconcile records
        // `failed`, and that receipt re-drives the deferred settle.
        adapter
            .client_mut()
            .branches
            .insert(cfg_key("work/settle"), Ok(None));
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert!(
            matches!(
                intent_status(&store, &push_id),
                HostActionStatus::Failed { .. }
            ),
            "definitive absence settles the unknown intent failed"
        );
        let settled = execution(&store, &e);
        assert_eq!(settled.state, ExecutionState::Cancelled);
        assert_eq!(
            settled.outcome.map(|o| o.state),
            Some(ExecutionState::Cancelled),
            "the Outcome lands only after the receipt and the stop proof"
        );
    }

    /// The cancel side of the tombstone window, locked end-to-end:
    /// the cancel decision retires the unattempted `push_ref` in its
    /// own commit (#576), so a live `pending` write under a
    /// `stopping`-for-cancel Execution is a shape commands cannot
    /// produce — the #453 drain gate is never what keeps this write
    /// from firing. What this pins is that the decision-side
    /// tombstone holds across the whole cancel→settle window: the
    /// first unscoped run pass after the cancel fires nothing and
    /// mints no replacement intent, the remote stays untouched, and
    /// the settle lands the Execution `Cancelled` once the stop
    /// proof arrives. The gate-side coverage for a live `pending`
    /// under a non-live parent is
    /// `a_stopping_executions_pending_push_is_skipped_by_the_drain`,
    /// and the settle-side retire under a fail desire is the
    /// `fail_stop_settles_and_retires_an_unattemptable_pending_intent`
    /// contract test.
    #[test]
    fn a_cancelled_executions_tombstoned_pending_push_never_fires() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, e) = submit(&store, "k-cancel-push");
        let settings = settings();
        let mut adapter = production_adapter(FakeGitHub::new());
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        // A live writer exists so the cancel parks `stopping` on the
        // stop proof — the cancel→settle window this test walks.
        let request = store
            .transact(|tx| {
                Ok(tx
                    .pending_requests()?
                    .into_iter()
                    .next()
                    .expect("one request"))
            })
            .unwrap();
        let invocation_id = store
            .transact(|tx| {
                let inv_id = tx.alloc_id("inv")?;
                tx.apply(&Effect::InsertInvocation {
                    invocation: Invocation {
                        id: InvocationId(inv_id.clone()),
                        request_id: request.request_id.clone(),
                        execution_id: e.clone(),
                        role: InvocationRole::Coding,
                        state: InvocationState::Prepared,
                        process_identity: Some(ProcessIdentity {
                            pid: 5150,
                            started_at: "boot".into(),
                            pgid: None,
                        }),
                        descendants: vec![],
                        required_artifacts: vec![],
                        evidence_refs: vec![],
                    },
                })?;
                Ok(InvocationId(inv_id))
            })
            .unwrap();
        let branch = format!("work/{}", w.0);
        let push_id = insert_outbox_intent(
            &store,
            &w,
            push_intent(&branch, "prod-head-cancel"),
            HostActionStatus::Pending,
        );
        // Cancel while the write is still pending and the writer
        // unproven — the run-4 leftover shape.
        let version = store
            .transact(|tx| Ok(tx.work(&w)?.unwrap().version))
            .unwrap();
        handle_command(
            &store,
            &config(),
            &CommandRequest {
                actor: Actor {
                    kind: ActorKind::Human,
                    external_id: "op".into(),
                },
                origin: Origin("cli".into()),
                idempotency_key: "k-cancel-push-cancel".into(),
                body: CommandBody::Cancel {
                    work_id: w.clone(),
                    expected_work_version: version,
                    execution_id: Some(e.clone()),
                },
            },
            NOW,
        )
        .unwrap();
        assert_eq!(execution(&store, &e).state, ExecutionState::Stopping);
        assert_eq!(
            intent_status(&store, &push_id),
            HostActionStatus::Retired {
                reason: "execution_terminal".into()
            },
            "the cancel's commit tombstones the unattempted write"
        );

        // An unscoped pass on the leftover state: the remote is
        // resolvable (branch absent), but the tombstoned row is the
        // durable record — the drain must find nothing live to fire
        // and mint no replacement.
        adapter
            .client_mut()
            .branches
            .insert(cfg_key(&branch), Ok(None));
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(
            adapter
                .client()
                .branch_head(&config().host.repository, &branch),
            None,
            "no write landed for the cancelled execution"
        );
        assert!(
            matches!(
                intent_status(&store, &push_id),
                HostActionStatus::Retired { .. }
            ),
            "the tombstone survives the pass: {:?}",
            intent_status(&store, &push_id)
        );
        let pushes = store
            .transact(|tx| {
                Ok(tx
                    .action_intents()?
                    .into_iter()
                    .filter(|i| matches!(i.action, HostAction::PushRef { .. }))
                    .map(|i| i.action_id)
                    .collect::<Vec<_>>())
            })
            .unwrap();
        assert_eq!(
            pushes,
            [push_id.as_str()],
            "no replacement push_ref intent was minted between the cancel and the settle"
        );

        // Settle completes on the stop proof; the remote stays
        // untouched across later passes.
        workloop_core::work::handle_observation(
            &store,
            &config(),
            &Observation {
                delivery: None,
                subject_work_id: Some(w.clone()),
                subject_execution_id: Some(e.clone()),
                fact: ObservationFact::ProcessState {
                    invocation_id,
                    process_identity: "5150@boot".into(),
                    state: ProcessStateFact::Exited,
                    exit_code: Some(0),
                },
                observed_unix_seconds: NOW,
            },
            NOW,
        )
        .unwrap();
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(execution(&store, &e).state, ExecutionState::Cancelled);
        run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(
            adapter
                .client()
                .branch_head(&config().host.repository, &branch),
            None,
            "the remote is never touched after the terminal settle"
        );
    }

    /// #453 admission gate: a `pending` intent whose owning Execution
    /// is `stopping` — the cancel→settle or repair-stop window — is
    /// non-live and must be skipped, never fired. The drain's
    /// admission gate is the only belt under the decision-side retire.
    #[test]
    fn a_stopping_executions_pending_push_is_skipped_by_the_drain() {
        let store = SqliteStore::in_memory(2).unwrap();
        let (w, e) = submit(&store, "k-stopping-push");
        let branch = format!("work/{}", w.0);
        let push_id = insert_outbox_intent(
            &store,
            &w,
            push_intent(&branch, "prod-head-stopping"),
            HostActionStatus::Pending,
        );
        // The repair-stop shape a parked republish actually takes:
        // `stopping` with a pause desire and no stop proof yet.
        store
            .transact(|tx| {
                let mut execution = tx.execution(&e)?.unwrap();
                let expected = execution.state.clone();
                execution.state = ExecutionState::Stopping;
                execution.desired_action = Some(DesiredAction::Pause);
                tx.apply(&Effect::UpdateExecution {
                    execution,
                    expected_state: expected,
                })
            })
            .unwrap();
        let mut fake = FakeGitHub::new();
        fake.branches.insert(cfg_key(&branch), Ok(None));
        let mut adapter = production_adapter(fake);
        let report = adapter
            .apply_outbox_bounded(&store, &config(), &mut || NOW, None, None, 8)
            .unwrap();
        assert_eq!(
            adapter
                .client()
                .branch_head(&config().host.repository, &branch),
            None,
            "a stopping execution's write never lands"
        );
        assert!(
            !matches!(intent_status(&store, &push_id), HostActionStatus::Applied),
            "the non-live parent's intent is not fired: {:?} (report {report:?})",
            intent_status(&store, &push_id)
        );
    }

    // ---- adopt: admitting an existing change request (#382) ----------

    /// An exact commit revision in the installation's bound repository.
    fn adopt_rev(object: &str) -> CommitRevision {
        CommitRevision::new(config().host.repository.clone(), object).unwrap()
    }

    /// A 40-hex commit object spelling — the adopt binding pins exact
    /// objects, so bound test heads/bases are hex-shaped. `tag` must be
    /// a hex digit; distinct tags give distinct objects.
    fn hex40(tag: char) -> String {
        tag.to_string().repeat(40)
    }

    /// The adopt binding the CLI mints once the boundary resolver has
    /// fixed the change identity and the exact head/base — Core never
    /// resolves these references itself. `head`/`base` are hex tags
    /// expanded to 40-hex objects.
    fn adopt_body(change_id: &str, head: char, base: char) -> CommandBody {
        CommandBody::Adopt {
            intent: "converge the existing change".into(),
            sources: vec![],
            constraints: vec![],
            verification_argv: vec![],
            verification_writable_paths: vec![],
            invariant_set: None,
            binding: Box::new(AdoptBinding {
                change: change_ref(change_id),
                source_branch: "feat-adopted".into(),
                target_branch: "main".into(),
                head: adopt_rev(&hex40(head)),
                base: adopt_rev(&hex40(base)),
            }),
        }
    }

    fn adopt(store: &SqliteStore, key: &str, body: CommandBody) -> CommandDecision {
        handle_command(
            store,
            &config(),
            &CommandRequest {
                actor: Actor {
                    kind: ActorKind::Human,
                    external_id: "op".into(),
                },
                origin: Origin("cli".into()),
                idempotency_key: key.into(),
                body,
            },
            NOW,
        )
        .unwrap()
    }

    fn branch_facts(store: &SqliteStore, work_id: &WorkId) -> Vec<(String, String)> {
        store
            .transact(|tx| tx.observations_for_work(work_id))
            .unwrap()
            .iter()
            .filter_map(|o| match &o.fact {
                ObservationFact::BranchState {
                    branch,
                    state: BranchState::At { revision },
                    ..
                } => Some((branch.clone(), revision.object.clone())),
                _ => None,
            })
            .collect()
    }

    /// Valid admission (#382): the adopt command binds change, branches,
    /// and the exact head/base; the Work's first Invocation is Review —
    /// the externally produced head only converges. One normal driver
    /// pass then polls the change and admits the seeded Review under
    /// the same budget accounting a produced Work uses, while no
    /// open_change_request intent is ever minted and no handoff or
    /// Invocation row is fabricated at admission.
    #[test]
    fn an_adopted_change_enters_review_convergence_under_the_normal_driver() {
        let store = SqliteStore::in_memory(2).unwrap();
        let d = adopt(&store, "k-adopt-1", adopt_body("pr-7", 'a', 'b'));
        let CommandDecision::Accepted {
            work_id,
            effect: CommandEffect::WorkCreated { execution_id },
            ..
        } = d
        else {
            panic!("adopt rejected: {d:?}")
        };
        let work_id = work_id.unwrap();
        let work = store.transact(|tx| tx.work(&work_id)).unwrap().unwrap();
        let binding = work
            .change_binding
            .as_ref()
            .expect("adoption binding recorded");
        assert_eq!(binding.change, change_ref("pr-7"));
        assert_eq!(binding.source_branch, "feat-adopted");
        assert_eq!(binding.target_branch, "main");
        assert_eq!(binding.head.object, hex40('a'));
        assert_eq!(binding.base.object, hex40('b'));
        assert_eq!(binding.adopted_by.external_id, "op");
        // The writer reservation is the change's own source branch —
        // republish lands there, never on `work/<id>` (#382).
        assert!(
            store
                .transact(|tx| workloop_core::work::work_resources(tx, &work))
                .unwrap()
                .iter()
                .any(|r| matches!(
                    r,
                    WriteResource::Branch { branch, .. } if branch == "feat-adopted"
                )),
            "the source branch is the writer reservation"
        );
        // The immutable spec froze at admission; the first Invocation
        // is Review, never a producer.
        assert_eq!(work.spec, 1);
        assert_eq!(work.approved_spec, 1);
        let spec = store
            .transact(|tx| tx.spec(&work_id, Some(1)))
            .unwrap()
            .expect("spec rev 1");
        assert_eq!(spec.payload.intent, "converge the existing change");
        assert_eq!(
            execution(&store, &execution_id).next_role,
            Some(InvocationRole::Review)
        );
        // Nothing was fabricated: no Invocation, no handoff, no
        // adopted-artifact row — provenance lands only when a request
        // gathers against repository objects.
        assert!(
            store
                .transact(|tx| tx.invocations_for_execution(&execution_id))
                .unwrap()
                .is_empty()
        );
        assert!(
            store
                .transact(|tx| tx.adopted_artifacts_for_work(&work_id))
                .unwrap()
                .is_empty(),
            "admission mints no artifact row"
        );

        // The remote: the change's head sits on its own source branch.
        let mut fake = FakeGitHub::new();
        let mut pull = FakeGitHub::pull(&hex40('a'));
        pull.id = "pr-7".into();
        pull.source_branch = "feat-adopted".into();
        pull.target_branch = "main".into();
        fake.pulls.insert(cfg_key("pr-7"), Ok(pull));
        fake.branches
            .insert(cfg_key("main"), Ok(Some("tb-1".into())));
        fake.branches
            .insert(cfg_key("feat-adopted"), Ok(Some(hex40('a'))));
        let mut adapter = production_adapter(fake);
        let settings = settings();
        let report = run_production(&store, &settings, &mut adapter, &mut || NOW);
        assert_eq!(statuses(&report), vec!["completed"; 9]);

        // The adopted change is a refresh subject: the poll recorded
        // the head plus BOTH branch positions — the source branch's
        // observed state is the republish push guard's expected_prior.
        assert_eq!(head_facts(&store, &work_id), vec![hex40('a')]);
        let branches = branch_facts(&store, &work_id);
        assert!(
            branches.contains(&("main".to_string(), "tb-1".to_string())),
            "target branch observed: {branches:?}"
        );
        assert!(
            branches.contains(&("feat-adopted".to_string(), hex40('a'))),
            "source branch observed: {branches:?}"
        );

        // The refresh's review-state poll answered with an empty
        // stream and an empty findings surface, sealing a `complete`
        // round on the adopted head before dispatch — durable coverage
        // the seeded `next_role = Review` must not re-mint (#773): the
        // resolved Review suppresses against the sealed round, and the
        // convergence's next mint is the pre-publication invariant
        // check, charged under the ordinary counters.
        let exec = execution(&store, &execution_id);
        assert_eq!(exec.state, ExecutionState::Ready);
        assert_eq!(
            exec.review_rounds_used, 0,
            "a covered head mints no redundant review"
        );
        assert_eq!(exec.invocations_used, 1);
        let requests = store.transact(|tx| tx.pending_requests()).unwrap();
        assert_eq!(requests.len(), 1, "{requests:?}");
        assert_eq!(requests[0].role, InvocationRole::InvariantCheck);
        let intents = store.transact(|tx| tx.action_intents()).unwrap();
        assert!(
            !intents
                .iter()
                .any(|i| matches!(i.action, HostAction::OpenChangeRequest { .. })),
            "no open_change_request intent is minted for an adopted change"
        );
    }

    /// Missing spec/context (#382): adoption without an immutable goal
    /// converges against nothing, and a binding field that is not an
    /// exact reference is refused rather than resolved.
    #[test]
    fn adopt_rejects_a_missing_goal_and_a_non_exact_binding() {
        let store = SqliteStore::in_memory(2).unwrap();
        let mut body = adopt_body("pr-8", 'c', 'd');
        let CommandBody::Adopt { intent, .. } = &mut body else {
            unreachable!()
        };
        *intent = "   ".into();
        let d = adopt(&store, "k-adopt-nointent", body);
        assert!(
            matches!(
                d,
                CommandDecision::Rejected {
                    reason: RejectionCode::InvalidRequest,
                    ..
                }
            ),
            "an empty goal is refused: {d:?}"
        );

        for (source, target) in [
            ("refs/heads/feat-x", "main"),
            ("feat..x", "main"),
            ("", "main"),
            ("main", "main"),
        ] {
            let mut body = adopt_body("pr-8", 'c', 'd');
            let CommandBody::Adopt { binding, .. } = &mut body else {
                unreachable!()
            };
            binding.source_branch = source.into();
            binding.target_branch = target.into();
            let d = adopt(&store, &format!("k-adopt-ref-{source}"), body);
            assert!(
                matches!(
                    d,
                    CommandDecision::Rejected {
                        reason: RejectionCode::InvalidRequest,
                        ..
                    }
                ),
                "non-exact binding {source:?}/{target:?} refused: {d:?}"
            );
        }
    }

    /// Foreign ownership (#382): change, head, or base naming a
    /// repository the installation is not bound to is a fork shape —
    /// refused at admission for manual intervention, never converged
    /// against objects outside the bound repository.
    #[test]
    fn adopt_rejects_foreign_ownership() {
        let store = SqliteStore::in_memory(2).unwrap();
        let foreign = RepositoryRef::new(
            HostInstanceId::trusted("host-elsewhere"),
            RepositoryId::trusted("fork/repo"),
        );
        // A change in the foreign repository.
        let mut body = adopt_body("pr-9", 'e', 'f');
        let CommandBody::Adopt { binding, .. } = &mut body else {
            unreachable!()
        };
        binding.change.repository = foreign.clone();
        let d = adopt(&store, "k-adopt-f1", body);
        assert!(
            matches!(
                d,
                CommandDecision::Rejected {
                    reason: RejectionCode::Ineligible,
                    ..
                }
            ),
            "foreign change refused: {d:?}"
        );
        // A head in the foreign repository — the fork-PR shape.
        let mut body = adopt_body("pr-9", 'e', 'f');
        let CommandBody::Adopt { binding, .. } = &mut body else {
            unreachable!()
        };
        binding.head.repository = foreign.clone();
        let d = adopt(&store, "k-adopt-f2", body);
        assert!(
            matches!(
                d,
                CommandDecision::Rejected {
                    reason: RejectionCode::Ineligible,
                    ..
                }
            ),
            "foreign head refused: {d:?}"
        );
        // A base in the foreign repository.
        let mut body = adopt_body("pr-9", 'e', 'f');
        let CommandBody::Adopt { binding, .. } = &mut body else {
            unreachable!()
        };
        binding.base.repository = foreign;
        let d = adopt(&store, "k-adopt-f3", body);
        assert!(
            matches!(
                d,
                CommandDecision::Rejected {
                    reason: RejectionCode::Ineligible,
                    ..
                }
            ),
            "foreign base refused: {d:?}"
        );
        assert!(
            store.transact(|tx| tx.works()).unwrap().is_empty(),
            "no refused adoption left a Work behind"
        );
    }

    /// Duplicate command (#382): a replayed adopt returns the recorded
    /// decision verbatim and creates no second Work; the same key under
    /// a different payload is `idempotency_conflict`.
    #[test]
    fn adopt_replays_the_recorded_decision_and_refuses_a_changed_body() {
        let store = SqliteStore::in_memory(2).unwrap();
        let body = adopt_body("pr-10", '0', '1');
        let first = adopt(&store, "k-adopt-dup", body.clone());
        let CommandDecision::Accepted {
            work_id: Some(work_id),
            ..
        } = &first
        else {
            panic!("adopt rejected: {first:?}")
        };
        let replayed = adopt(&store, "k-adopt-dup", body);
        assert_eq!(
            format!("{replayed:?}"),
            format!("{first:?}"),
            "the replay returns the recorded decision verbatim"
        );
        assert_eq!(
            store.transact(|tx| tx.works()).unwrap().len(),
            1,
            "the replay minted no second Work"
        );

        let mut other = adopt_body("pr-10", '0', '1');
        let CommandBody::Adopt { intent, .. } = &mut other else {
            unreachable!()
        };
        *intent = "a different goal".into();
        let conflict = adopt(&store, "k-adopt-dup", other);
        assert!(
            matches!(
                conflict,
                CommandDecision::Rejected {
                    reason: RejectionCode::IdempotencyConflict,
                    ..
                }
            ),
            "a changed body under the same key conflicts: {conflict:?}"
        );
        // The conflicting replay leaves the original owner in place.
        let work = store
            .transact(|tx| tx.work(work_id))
            .unwrap()
            .expect("the admitted work persists");
        assert!(work.change_binding.is_some());
    }

    /// Moved head (#382): a head observation already on file that
    /// disagrees with the bound head is `stale_head` — the operator's
    /// pin must be the position the coordinator last saw. An agreeing
    /// observation is no contradiction.
    #[test]
    fn adopt_rejects_a_bound_head_the_recorded_observation_disagrees_with() {
        let store = SqliteStore::in_memory(2).unwrap();
        let change = change_ref("pr-11");
        // The coordinator's last recorded position for this change.
        store
            .transact(|tx| {
                tx.apply(&Effect::InsertObservation {
                    observation: Observation {
                        delivery: None,
                        subject_work_id: None,
                        subject_execution_id: None,
                        fact: ObservationFact::ChangeHead {
                            change: change.clone(),
                            head: adopt_rev(&hex40('2')),
                        },
                        observed_unix_seconds: NOW,
                    },
                })
            })
            .unwrap();
        let d = adopt(&store, "k-adopt-stale", adopt_body("pr-11", '3', '4'));
        assert!(
            matches!(
                d,
                CommandDecision::Rejected {
                    reason: RejectionCode::StaleHead,
                    ..
                }
            ),
            "a bound head behind the recorded position is stale: {d:?}"
        );
        // Binding the observed head admits — the pin is the freshest
        // position on file.
        let d = adopt(&store, "k-adopt-fresh", adopt_body("pr-11", '2', '4'));
        assert!(
            matches!(d, CommandDecision::Accepted { .. }),
            "the agreeing head admits: {d:?}"
        );
    }

    /// Newest-observation ordering (#382): the recorded head the
    /// stale-head check compares against is the newest by
    /// (observed time, insertion index) — the position
    /// `current_target` derives. A delayed older observation inserted
    /// after a newer one does not shadow it in either direction.
    #[test]
    fn adopt_compares_the_bound_head_against_the_newest_recorded_observation() {
        let store = SqliteStore::in_memory(2).unwrap();
        let record = |change: ChangeRequestRef, head: char, at: i64| {
            store
                .transact(|tx| {
                    tx.apply(&Effect::InsertObservation {
                        observation: Observation {
                            delivery: None,
                            subject_work_id: None,
                            subject_execution_id: None,
                            fact: ObservationFact::ChangeHead {
                                change,
                                head: adopt_rev(&hex40(head)),
                            },
                            observed_unix_seconds: at,
                        },
                    })
                })
                .unwrap();
        };
        // The newer observation lands first; the delayed older one is
        // inserted second — insertion order alone would name the stale
        // head as the recorded position.
        let change = change_ref("pr-17");
        record(change.clone(), '2', NOW);
        record(change, '3', NOW - 60);
        let d = adopt(&store, "k-adopt-order", adopt_body("pr-17", '2', '4'));
        assert!(
            matches!(d, CommandDecision::Accepted { .. }),
            "the newest observed head admits: {d:?}"
        );

        // Binding the superseded head is still `stale_head` — the
        // newest position, not the last-inserted one, disagrees.
        let change = change_ref("pr-18");
        record(change.clone(), '2', NOW);
        record(change, '3', NOW - 60);
        let d = adopt(&store, "k-adopt-order-stale", adopt_body("pr-18", '3', '4'));
        assert!(
            matches!(
                d,
                CommandDecision::Rejected {
                    reason: RejectionCode::StaleHead,
                    ..
                }
            ),
            "binding the superseded head is stale: {d:?}"
        );
    }

    /// Non-exact objects (#382): a symbolic name or a short id cannot
    /// pin "the observed head" — admission refuses the shape rather
    /// than leaving it for a later dispatch to reject.
    #[test]
    fn adopt_rejects_a_non_exact_head_or_base() {
        let store = SqliteStore::in_memory(2).unwrap();
        for (index, object, kind) in [
            (0, "refs/pull/9/head", "head"),
            (1, "abc123", "head"),
            (2, "origin/main", "base"),
            // Uppercase hex is not the canonical object spelling the
            // host reports — an admitted-but-never-matching binding is
            // refused here, not left to diverge downstream.
            (3, "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", "head"),
        ] {
            let mut body = adopt_body("pr-16", 'a', 'b');
            let CommandBody::Adopt { binding, .. } = &mut body else {
                unreachable!()
            };
            if kind == "head" {
                binding.head = adopt_rev(object);
            } else {
                binding.base = adopt_rev(object);
            }
            let d = adopt(&store, &format!("k-adopt-nonexact-{index}"), body);
            assert!(
                matches!(
                    d,
                    CommandDecision::Rejected {
                        reason: RejectionCode::InvalidRequest,
                        ..
                    }
                ),
                "a non-exact {kind} ({object}) is refused: {d:?}"
            );
        }
        assert!(
            store.transact(|tx| tx.works()).unwrap().is_empty(),
            "no refused adoption left a Work behind"
        );
    }

    /// Duplicate ownership (#382): one live Work owns a change; a
    /// second adoption of it names the existing owner.
    #[test]
    fn a_second_adopt_of_the_same_change_is_ineligible() {
        let store = SqliteStore::in_memory(2).unwrap();
        let first = adopt(&store, "k-adopt-own1", adopt_body("pr-12", '5', '6'));
        let CommandDecision::Accepted {
            work_id: Some(owner),
            ..
        } = &first
        else {
            panic!("adopt rejected: {first:?}")
        };
        let d = adopt(&store, "k-adopt-own2", adopt_body("pr-12", '5', '6'));
        assert!(
            matches!(
                &d,
                CommandDecision::Rejected {
                    reason: RejectionCode::Ineligible,
                    current_work_id: Some(current),
                    ..
                } if current == owner
            ),
            "the second adoption names the live owner: {d:?}"
        );
        // A different change under a different branch still admits —
        // ownership is per change, not per installation.
        let d = adopt(&store, "k-adopt-own3", adopt_body("pr-13", '7', '8'));
        assert!(
            matches!(d, CommandDecision::Accepted { .. }),
            "a distinct change admits: {d:?}"
        );
    }

    /// Bounded Fix (#382): an adopted Work consumes the ordinary
    /// invocation/review/fix accounts at the one admission seam —
    /// judge → release → dispatch — and the fix bound pauses the
    /// Execution for an operator decision rather than dispatching a
    /// fourth automatic repair.
    #[test]
    fn an_adopted_works_fix_stops_at_the_recorded_bound() {
        let store = SqliteStore::in_memory(2).unwrap();
        let change = change_ref("pr-14");
        let d = adopt(&store, "k-adopt-budget", adopt_body("pr-14", '9', 'e'));
        let CommandDecision::Accepted {
            work_id: Some(work_id),
            effect: CommandEffect::WorkCreated { execution_id },
            ..
        } = d
        else {
            panic!("adopt rejected: {d:?}")
        };
        let head = adopt_rev(&hex40('9'));
        // A sealed round plus its Fix judgment is the durable record a
        // completed Review leaves behind — bound to the adopted
        // change's exact target. Each review cycle seals a new round:
        // one judgment per sealed round is a store constraint, never a
        // shortcut the test may take.
        let seal_round = |round_id: &str| {
            store
                .transact(|tx| {
                    let round = ReviewRound {
                        id: round_id.into(),
                        work_id: work_id.clone(),
                        target: DiffTarget {
                            change: change.clone(),
                            head: head.clone(),
                            base: None,
                            target_revision: None,
                        },
                        source: "reviewer".into(),
                        source_revision: None,
                        completeness: "complete".into(),
                        set_digest: format!("set-{round_id}"),
                        generation: 0,
                        seq: tx.alloc_seq()?,
                    };
                    tx.apply(&Effect::InsertReviewRound {
                        round,
                        occurrences: vec![FindingOccurrence {
                            id: format!("occ-{round_id}"),
                            round_id: round_id.into(),
                            source_key: "src/lib.rs:10".into(),
                            content_digest: Some("finding-digest".into()),
                            severity: None,
                            position: None,
                            thread_id: None,
                            summary: Some("a finding".into()),
                            disposition: None,
                        }],
                    })
                })
                .unwrap();
        };
        let pause = |expected: ExecutionState| {
            store
                .transact(|tx| {
                    let exec = tx.execution(&execution_id)?.unwrap();
                    assert_eq!(exec.state, expected);
                    let mut next = exec.clone();
                    next.state = ExecutionState::Paused;
                    tx.apply(&Effect::UpdateExecution {
                        execution: next,
                        expected_state: exec.state.clone(),
                    })
                })
                .unwrap();
        };
        // The first admission is the seeded Review — both counters
        // move before any fix account is touched.
        let admitted = store
            .transact(|tx| workloop_core::work::admit_queued(tx, &config(), &execution_id, NOW))
            .unwrap();
        assert!(admitted.is_some());
        assert_eq!(
            execution(&store, &execution_id).review_rounds_used,
            1,
            "the seeded Review consumes a round"
        );

        let cfg = config();
        let max = store
            .transact(|tx| Ok(tx.work(&work_id)?.unwrap().policy.max_fix_invocations))
            .unwrap();
        for round in 0..=max {
            let round_id = format!("round-{round}");
            seal_round(&round_id);
            // The review resolved into a human gate: paused for the
            // judgment the operator records next.
            pause(ExecutionState::Ready);
            let version = store
                .transact(|tx| Ok(tx.work(&work_id)?.unwrap().version))
                .unwrap();
            let d = handle_command(
                &store,
                &cfg,
                &CommandRequest {
                    actor: Actor {
                        kind: ActorKind::Human,
                        external_id: "op".into(),
                    },
                    origin: Origin("cli".into()),
                    idempotency_key: format!("k-jdg-{round}"),
                    body: CommandBody::JudgeFindings {
                        work_id: work_id.clone(),
                        expected_work_version: version,
                        expected_head: head.clone(),
                        decisions: vec![FindingDecision {
                            occurrence_id: format!("occ-{round_id}"),
                            choice: FindingChoice::Fix,
                            rationale: None,
                        }],
                    },
                },
                NOW,
            )
            .unwrap();
            assert!(
                matches!(d, CommandDecision::Accepted { .. }),
                "judgment {round} accepted: {d:?}"
            );
            let version = store
                .transact(|tx| Ok(tx.work(&work_id)?.unwrap().version))
                .unwrap();
            let d = handle_command(
                &store,
                &cfg,
                &CommandRequest {
                    actor: Actor {
                        kind: ActorKind::Human,
                        external_id: "op".into(),
                    },
                    origin: Origin("cli".into()),
                    idempotency_key: format!("k-rel-{round}"),
                    body: CommandBody::ReleaseJudgment {
                        work_id: work_id.clone(),
                        expected_work_version: version,
                        expected_head: head.clone(),
                    },
                },
                NOW,
            )
            .unwrap();
            assert!(
                matches!(d, CommandDecision::Accepted { .. }),
                "release {round} accepted: {d:?}"
            );
            let scan = store
                .transact(|tx| dispatch_scan(tx, &cfg, &mut || NOW, None, None))
                .unwrap();
            if round < max {
                assert_eq!(scan.admitted, vec![execution_id.clone()]);
                assert_eq!(
                    store
                        .transact(|tx| tx.work_usage(&work_id))
                        .unwrap()
                        .unwrap()
                        .fix_invocations_used,
                    round + 1,
                    "fix admission {} charges the account",
                    round + 1
                );
            } else {
                // The bound stops this admission itself.
                assert!(
                    scan.admitted.is_empty(),
                    "the bound stops the admission: {scan:?}"
                );
            }
        }
        let exec = execution(&store, &execution_id);
        assert_eq!(exec.state, ExecutionState::Paused);
        assert_eq!(
            exec.repair_prerequisites,
            vec![RepairPrerequisite::OperatorDecision],
            "the exhausted fix bound is a human gate"
        );
        let decisions = store
            .transact(|tx| tx.recovery_decisions(&work_id))
            .unwrap();
        assert!(
            decisions
                .iter()
                .any(|d| d.classification == "fix_budget_exhausted"),
            "the pause records the exhausted bound"
        );
        assert_eq!(
            store
                .transact(|tx| tx.work_usage(&work_id))
                .unwrap()
                .unwrap()
                .fix_invocations_used,
            max,
            "no admission charged past the bound"
        );
    }

    /// Restart (#382): the adoption binding, its recorded decision, and
    /// the Work survive a store close/reopen — a replayed adopt returns
    /// the recorded decision and mints no second Work.
    #[test]
    fn an_adoption_survives_a_store_reopen() {
        let dir = tmp_root("adopt-reopen");
        let db = dir.join("workloop.db");
        let work_id;
        let first;
        {
            let store = SqliteStore::open(&db, 2).unwrap();
            first = adopt(&store, "k-adopt-reopen", adopt_body("pr-15", 'a', 'b'));
            let CommandDecision::Accepted {
                work_id: Some(w), ..
            } = &first
            else {
                panic!("adopt rejected: {first:?}")
            };
            work_id = w.clone();
        }
        let reopened = SqliteStore::open(&db, 2).unwrap();
        let work = reopened
            .transact(|tx| tx.work(&work_id))
            .unwrap()
            .expect("the adopted work survives the reopen");
        let binding = work.change_binding.expect("the binding is durable");
        assert_eq!(binding.change, change_ref("pr-15"));
        assert_eq!(binding.head.object, hex40('a'));
        assert_eq!(binding.base.object, hex40('b'));
        let executions = reopened
            .transact(|tx| tx.executions_for_work(&work_id))
            .unwrap();
        assert_eq!(executions.len(), 1);
        assert_eq!(
            executions[0].next_role,
            Some(InvocationRole::Review),
            "the seeded role survives the restart"
        );
        let replayed = adopt(&reopened, "k-adopt-reopen", adopt_body("pr-15", 'a', 'b'));
        assert_eq!(
            format!("{replayed:?}"),
            format!("{first:?}"),
            "the replay returns the recorded decision after restart"
        );
        assert_eq!(
            reopened.transact(|tx| tx.works()).unwrap().len(),
            1,
            "no second adoption after restart"
        );
    }
}
