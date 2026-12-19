//! The reconciler ownership inventory (#330).
//!
//! Every durable record class that can sit in a non-terminal or gated
//! state appears in [`RECORD_CLASSES`] with the reconciler that owns
//! its revisit and the path that revisit takes. A class without an
//! owning reconciler is a defect — the inventory contract test fails
//! — and every schema table is either claimed by a class or listed in
//! [`TERMINAL_TABLES`] as terminal-on-record (written once as a
//! complete record; no revisitation can change its state).
//!
//! The reconciler census (`census::record_classes`) counts each
//! class's non-terminal rows across every record store — a record on
//! a non-primary board or scope is still counted.

use serde::Serialize;

/// A named reconciler: a `taisan run` phase, a sweep, a driver, or a
/// settle/command surface that owns a record class's revisit. Phase
/// names match `run_loop::PHASES`; the rest name the surface that
/// owns the revisit outside the tick.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Reconciler {
    /// `source_refresh` — re-reads each Work's source gate.
    SourceRefresh,
    /// `review_coverage` — the bounded arm/coverage service scan,
    /// including revisit-bound enforcement on open arms.
    ReviewCoverage,
    /// `dispatch_admission` — consumes pending requests and clears
    /// deferrals.
    DispatchAdmission,
    /// `in_flight_supervision` — polls unresolved writer invocations,
    /// drives remote reconcile and verification custody, and proves or
    /// re-binds orphaned writers.
    InFlightSupervision,
    /// `host_outbox` — drains outbox holds and pending/unknown
    /// intents.
    HostOutbox,
    /// `timed_sweep` — re-scores every nonterminal execution and
    /// releases expired holds.
    TimedSweep,
    /// `recovery_scheduling` — fires due recovery intents.
    RecoveryScheduling,
    /// `retention_sweep` — two-phase body reclaim plus open reclaim
    /// plan reconcile.
    RetentionSweep,
    /// `attention_derivation` — recomputes the attention set; the
    /// surface that keeps an unresolved condition visible.
    AttentionDerivation,
    /// The intake recovery pass — reconciles open runs and unresolved
    /// candidates on restart.
    IntakeRecovery,
    /// The run-lease acquire path — the next acquire attempt reclaims
    /// a dead owner's lease by its recorded `owner_pid`.
    RunLease,
    /// The endpoint's own deadline enforcement — bounds `collected`
    /// record retention on the endpoint's clock (#667).
    ExecutorEndpoint,
    /// The execution's terminal settle — the deciding transaction
    /// that releases slots, reservations, and claims.
    TerminalSettle,
    /// `taisan retention cleanup` — the operator command that resumes
    /// an open reclaim plan.
    RetentionCleanup,
}

/// How the owning reconciler revisits a stranded record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Revisit {
    /// Re-evaluated on every pass of the owner.
    EveryPass,
    /// The record carries its own bound — a deadline, revisit
    /// timestamp, expiry, or retention bound the owner reads back;
    /// passage of the bound is what revisits it.
    RecordedBound,
    /// Exhausted budget or failed proof escalates the record to
    /// attention; the revisit after that is the operator's.
    Attention,
    /// Retired when the subject commits terminal — the settle
    /// transaction is the revisit.
    TerminalSubject,
    /// Revisited by an explicit operator command, not a pass.
    OperatorCommand,
}

/// One durable record class's ownership entry.
#[derive(Debug, Clone)]
pub struct RecordClass {
    /// Inventory name (snake_case, stable — the census reports it).
    pub name: &'static str,
    /// Schema tables holding the class's durable rows.
    pub tables: &'static [&'static str],
    /// The non-terminal shape the census counts.
    pub non_terminal: &'static str,
    /// The reconciler that owns the revisit.
    pub owner: Reconciler,
    /// How the revisit happens.
    pub revisit: &'static [Revisit],
}

/// The record-class inventory: every durable record class that can
/// hold a non-terminal or gated state, its owning reconciler, and its
/// revisit path.
pub const RECORD_CLASSES: &[RecordClass] = &[
    RecordClass {
        name: "works_source_gate",
        tables: &["works"],
        non_terminal: "source_gate = changed|needs_check|unavailable",
        owner: Reconciler::SourceRefresh,
        revisit: &[Revisit::EveryPass],
    },
    RecordClass {
        name: "executions_nonterminal",
        tables: &["executions"],
        non_terminal: "queued|ready|running|paused|waiting|stopping|uncertain",
        owner: Reconciler::TimedSweep,
        revisit: &[Revisit::EveryPass],
    },
    RecordClass {
        name: "invocations_unresolved",
        tables: &["invocations"],
        non_terminal: "prepared|running|unknown writer",
        owner: Reconciler::InFlightSupervision,
        revisit: &[Revisit::EveryPass, Revisit::Attention],
    },
    RecordClass {
        name: "invocation_requests_pending",
        tables: &["invocation_requests"],
        non_terminal: "consumed = 0",
        owner: Reconciler::DispatchAdmission,
        revisit: &[Revisit::EveryPass],
    },
    RecordClass {
        name: "resource_reservations_held",
        tables: &["resource_reservations"],
        non_terminal: "held until settle or expiry",
        owner: Reconciler::TerminalSettle,
        revisit: &[Revisit::TerminalSubject, Revisit::RecordedBound],
    },
    RecordClass {
        name: "capacity_slots_held",
        tables: &["capacity_slots"],
        non_terminal: "execution_id held",
        owner: Reconciler::TerminalSettle,
        revisit: &[Revisit::TerminalSubject],
    },
    RecordClass {
        name: "outbox_holds",
        tables: &["outbox_holds"],
        non_terminal: "held",
        owner: Reconciler::HostOutbox,
        revisit: &[Revisit::EveryPass, Revisit::Attention],
    },
    RecordClass {
        name: "host_action_intents",
        tables: &["host_action_intents"],
        non_terminal: "pending|unknown",
        owner: Reconciler::HostOutbox,
        revisit: &[Revisit::EveryPass, Revisit::Attention],
    },
    RecordClass {
        name: "stop_intents",
        tables: &["stop_intents"],
        non_terminal: "recorded intent still awaiting its stop proof — invocation unresolved or its execution still non-terminal",
        owner: Reconciler::InFlightSupervision,
        revisit: &[Revisit::EveryPass],
    },
    RecordClass {
        name: "artifact_handoffs",
        tables: &["artifact_handoffs"],
        non_terminal: "incomplete state",
        owner: Reconciler::InFlightSupervision,
        revisit: &[Revisit::EveryPass],
    },
    RecordClass {
        name: "adopted_artifacts",
        tables: &["adopted_artifacts"],
        non_terminal: "verification_placement IS NULL",
        owner: Reconciler::InFlightSupervision,
        revisit: &[Revisit::EveryPass],
    },
    RecordClass {
        name: "deferrals",
        tables: &["deferrals"],
        non_terminal: "parked row",
        owner: Reconciler::DispatchAdmission,
        revisit: &[Revisit::EveryPass, Revisit::Attention],
    },
    RecordClass {
        name: "run_lease",
        tables: &["run_lease"],
        non_terminal: "held row",
        owner: Reconciler::RunLease,
        revisit: &[Revisit::RecordedBound],
    },
    RecordClass {
        name: "recovery_intents",
        tables: &["recovery_intents"],
        non_terminal: "pending",
        owner: Reconciler::RecoveryScheduling,
        revisit: &[Revisit::EveryPass, Revisit::TerminalSubject],
    },
    RecordClass {
        name: "body_catalog",
        tables: &["body_catalog", "body_pins"],
        non_terminal: "present|reclaiming; pins held while the body stays",
        owner: Reconciler::RetentionSweep,
        revisit: &[Revisit::EveryPass, Revisit::RecordedBound],
    },
    RecordClass {
        name: "worker_request_exports",
        tables: &["worker_request_exports"],
        non_terminal: "state = exported (never bound); the row binds at launch or orphan re-bind, and a terminal-subject row is residue — counted, never retired",
        owner: Reconciler::InFlightSupervision,
        revisit: &[Revisit::EveryPass],
    },
    RecordClass {
        name: "bound_requests",
        tables: &["executor_bindings", "executor_operations"],
        non_terminal: "operation receipt IS NULL, or a binding with no operation row on a pending request",
        owner: Reconciler::InFlightSupervision,
        revisit: &[
            Revisit::EveryPass,
            Revisit::RecordedBound,
            Revisit::Attention,
        ],
    },
    RecordClass {
        name: "executor_collections",
        tables: &["executor_collections"],
        non_terminal: "collecting|collected",
        owner: Reconciler::InFlightSupervision,
        revisit: &[Revisit::EveryPass, Revisit::RecordedBound],
    },
    RecordClass {
        name: "executor_reconcile_cursors",
        tables: &["executor_reconcile"],
        non_terminal: "retrying or fenced cursor row",
        owner: Reconciler::InFlightSupervision,
        revisit: &[Revisit::RecordedBound, Revisit::Attention],
    },
    RecordClass {
        name: "verification_runs",
        tables: &["verification_runs"],
        non_terminal: "bound|prepared|started|stopping|collected",
        owner: Reconciler::InFlightSupervision,
        revisit: &[Revisit::EveryPass, Revisit::RecordedBound],
    },
    RecordClass {
        name: "reclaim_plans",
        tables: &["reclaim_plans", "reclaim_plan_entries"],
        non_terminal: "open plan or entry outcome IS NULL",
        owner: Reconciler::RetentionSweep,
        revisit: &[Revisit::EveryPass, Revisit::OperatorCommand],
    },
    RecordClass {
        name: "intake_runs",
        tables: &["intake_runs"],
        non_terminal: "open|admitting",
        owner: Reconciler::IntakeRecovery,
        revisit: &[Revisit::EveryPass],
    },
    RecordClass {
        name: "intake_candidates",
        tables: &["intake_candidates"],
        non_terminal: "pending|unknown|capacity_deferred",
        owner: Reconciler::IntakeRecovery,
        revisit: &[Revisit::EveryPass, Revisit::Attention],
    },
    RecordClass {
        name: "review_arms",
        tables: &["review_arms"],
        non_terminal: "pending|deferred",
        owner: Reconciler::ReviewCoverage,
        revisit: &[
            Revisit::EveryPass,
            Revisit::RecordedBound,
            Revisit::Attention,
            Revisit::TerminalSubject,
        ],
    },
    RecordClass {
        name: "review_coverage",
        tables: &["review_coverage"],
        non_terminal: "class = never_run|in_flight|failed|incomplete|declined",
        owner: Reconciler::ReviewCoverage,
        revisit: &[Revisit::EveryPass],
    },
    RecordClass {
        name: "issue_claims",
        tables: &["issue_claims"],
        non_terminal: "live claim row",
        owner: Reconciler::TerminalSettle,
        revisit: &[Revisit::TerminalSubject],
    },
    RecordClass {
        name: "unjudged_rounds",
        tables: &["review_rounds", "finding_occurrences", "round_judgments"],
        non_terminal: "sealed round, non-empty occurrences, no covering judgment",
        owner: Reconciler::AttentionDerivation,
        revisit: &[Revisit::Attention, Revisit::OperatorCommand],
    },
];

/// Schema tables whose rows are terminal-on-record: each row is
/// written once as a complete record — a decision, an immutable body,
/// bookkeeping — and no revisitation changes its state. Not a record
/// class.
pub const TERMINAL_TABLES: &[&str] = &[
    "artifact_verify_envs",
    "attention_acks",
    "change_bindings",
    "commands",
    "event_log",
    "id_counters",
    "intake_settings",
    "observations",
    "recovery_decisions",
    "review_arm_decisions",
    "review_repository_service",
    "specs",
    "store_meta",
    "verification_baselines",
    "verification_results",
    "work_issue_refs",
    "work_usage",
    "worker_request_bodies",
];

/// The class inventory entry for `name`, or `None`.
pub fn record_class(name: &str) -> Option<&'static RecordClass> {
    RECORD_CLASSES.iter().find(|c| c.name == name)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// AC1: every inventory entry names an owning reconciler and at
    /// least one revisit path — an unowned class is a test failure by
    /// construction, and the test pins the shape so a table-only row
    /// cannot sneak in.
    #[test]
    fn every_record_class_has_an_owning_reconciler() {
        let mut names = std::collections::HashSet::new();
        for class in RECORD_CLASSES {
            assert!(!class.name.is_empty());
            assert!(
                names.insert(class.name),
                "duplicate class name {}",
                class.name
            );
            assert!(!class.tables.is_empty(), "{} claims no tables", class.name);
            assert!(
                !class.non_terminal.is_empty(),
                "{} does not name its non-terminal shape",
                class.name
            );
            assert!(
                !class.revisit.is_empty(),
                "{} names no revisit path",
                class.name
            );
        }
        // The class tables and the terminal table list are disjoint:
        // a table cannot be both a revisitable record class and
        // terminal-on-record.
        for terminal in TERMINAL_TABLES {
            for class in RECORD_CLASSES {
                assert!(
                    !class.tables.contains(terminal),
                    "{terminal} is both a record class table ({}) and terminal-on-record",
                    class.name
                );
            }
        }
    }
}
