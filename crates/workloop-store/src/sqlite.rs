//! The SQLite store: current-state tables plus an append-only `event_log`.
//! Structural invariants live in constraints and partial unique indexes;
//! transition legality stays in `work`. One connection behind a mutex
//! serializes transactions within a process; across processes (every CLI
//! invocation is one) immediate transactions reserve the writer before reading.
//! Contenders wait on the busy timeout before observing a snapshot, so a later
//! `transact` write never needs to upgrade a stale WAL snapshot. Queries and
//! `preview` instead use `transact_deferred`: they hold no writer lock while
//! only reading, and a write they perform upgrades the snapshot — failing
//! with `SQLITE_BUSY`/`SQLITE_BUSY_SNAPSHOT` when a writer or a newer commit
//! intervened rather than waiting on the lock.
//!
//! `PRAGMA user_version` is the format gate: `48` is the current format
//! (see `FORMAT_VERSION`). A file stamped `1` through `47`
//! must carry the complete recognized schema of its version and
//! upgrades additively at open; a stamped file whose schema is foreign
//! or incomplete, an unversioned database with user tables (a slice-0
//! file — archive-only), and a newer version are all refused at open.

use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};
use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};
use std::time::Duration;

use workloop_core::arm::{
    ArmDecision, ArmHold, ArmState, BindingProvenance, ChangeBinding, ReviewArm,
};
use workloop_core::command::{CommandDecision, CommandId, RejectionCode};
use workloop_core::domain::*;
use workloop_core::identity::{
    AdapterId, ChangeRequestRef, CommitRevision, HostActorRef, HostInstanceId, RepositoryId,
    RepositoryRef, StoreId, canonical_host_instance,
};
use workloop_core::observation::{DeliveryId, DeliveryScope, Observation};
use workloop_core::ports::ProcessEvidence;
use workloop_core::publication::{
    PublicationDecision, PublicationState, PublicationVerdict, ReviewPublication,
};
use workloop_core::signal::{ReviewSignal, SignalDecision, SignalStatus};
use workloop_core::store::{
    CommandRecord, Deferral, Effect, HostActionIntent, IntakeCandidate, IntakeCandidateStatus,
    IntakePinRelease, IntakeRun, IntakeRunState, IntakeSettingsRecord, IntakeSourceOwner,
    OutboxHold, ReadView, RecoveryIntent, RecoveryIntentState, Store, StoreError, TxView,
    released_replay_key,
};
use workloop_core::worker::WorkerRequestExport;

const SCHEMA: &str = include_str!("schema.sql");

/// The only store format this binary reads or writes. `2` added the
/// `invocations.descendants` column and the artifact-handoff and
/// verification tables; `3` adds the `worker_request_exports` table;
/// `4` adds the body catalogue's explicit `pin_state`; `5` adds the
/// `reclaim_plans` / `reclaim_plan_entries` tables; `6` adds the
/// request's durable Worker adapter binding; `7` adds the usage row's
/// durable `last_progress_basis`; `8` adds the `intake_runs` /
/// `intake_candidates` tables (`docs/intake-identity-storage.md`);
/// `9` adds the `intake_settings` admission record (#213);
/// `10` adds the `recovery_intents.retirement_generation` column (#139);
/// `11` adds the `worker_request_bodies` canonical-body record for the
/// versioned executable Worker request (`docs/v0.3.md`, #256);
/// `12` adds the `finding_occurrences.summary` column (#264);
/// `13` adds the `observations_execution` evidence-lookup index;
/// `14` adds the `executor_bindings` / `executor_operations` durable
/// remote-binding tables (`docs/executor-transport-contract.md`, #375);
/// `15` adds the `executor_collections` durable remote-collection
/// record (`docs/executor-transport-contract.md` §6, #376);
/// `16` adds the usage row's per-pair `merge_check_services` cursor,
/// which replaces the merge-check service record's observation rows.
/// `17` adds the `invocation_requests.placement_binding` column —
/// the immutable executor-placement record every request carries at
/// admission (`docs/remote-executor.md` §2.2, #379);
/// `18` adds the `outbox_holds` record (#516) — why each held pending
/// intent was not attempted in the pass that last recorded it.
/// `19` adds the `artifact_handoffs.verification_placement` column —
/// the verification placement and bound executor pinned when the
/// handoff row is created (#506).
/// `20` adds the `executor_reconcile` durable reconciliation cursor
/// (`docs/executor-transport-contract.md` §14, #378).
/// `21` adds the `review_arms` / `review_arm_events` review-arm ledger
/// (`docs/review-arming.md` §3, #310).
/// `22` adds the `verification_runs` durable supervisor-authorized
/// remote-verification record (`docs/executor-transport-contract.md`
/// §6, #383).
/// `23` adds the `works.change_binding` adoption record and the
/// `adopted_artifacts` per-head provenance rows
/// (`docs/existing-pr-adoption.md`, #382).
/// `24` adds the `review_coverage` per-head evidence table and the
/// `review_repository_service` per-repository service stamp
/// (`docs/review-arming.md` §6, #322).
/// `25` reshapes `review_arms` into the producer-liveness
/// gate's arm ledger, replaces `review_arm_events` with the
/// `review_arm_decisions` log, adds `change_bindings`, and adds
/// `works.provenance` (`docs/review-arming.md` §3–§4, #311).
/// `26` adds `verification_baselines`, the base-revision
/// verification failure record, and `artifact_verify_envs`, the
/// per-artifact environment pin the settle-side split joins on
/// (#693).
/// `27` widens `review_coverage.class` for the `declined` coverage
/// class (`docs/review-arming.md` §6, #694).
/// `28` widens the verification subjects to adopted heads (#664):
/// `verification_results` and `verification_runs` lose their
/// `REFERENCES artifact_handoffs` clauses (the write path enforces
/// the handoff-or-adopted union), and `adopted_artifacts` gains the
/// `verification_placement` pin column the handoff row already
/// carried.
/// `29` adds the observation-read indexes the bounded pass requires
/// (#733): `observations_work` on `subject_work_id`,
/// `observations_fact_kind` on the serialized `$.kind` tag, and
/// `observations_change` on the change identity in whichever recorded
/// slot the fact carries it — so pass-time reads no longer scan and
/// deserialize the whole append-only log — plus the
/// `executor_reconcile.settled` flag a terminal-adopted request's
/// ledger skip keys on. Indexes and one additive column, no new
/// table.
/// `30` adds `executions.paused_seconds_total`, the durable
/// per-Execution pause accumulation the active-time runtime bound
/// subtracts (#710).
/// `31` adds `executions.resume_note` and
/// `invocation_requests.resume_note`, the operator resume-note
/// channel (#704).
/// `32` adds `work_usage.last_dispatch_unix_seconds`, the latest
/// dispatch commit the no-progress clock re-anchors at (#748).
/// `33` widens `change_bindings.provenance` for the `cli_adopted` tag
/// (#599): the CLI `adopt` acceptance commit's re-bind names its own
/// write path instead of sharing `adopted` with the review-arm gate's
/// D2 adoption.
/// `34` releases parked live-marker conflict refusals (#326):
/// `ineligible` rejections of an issue claim or a live change
/// binding recorded before `CommandDecision::Rejected.transient`
/// existed would replay a superseded exclusion marker forever — the
/// upgrade transaction deletes those ledger rows and repairs their
/// linked candidates to `capacity_deferred`. No table or column
/// changes.
/// `35` adds `intake_pin_releases`, the append-only operator pin
/// release record (#789): a released `proposal/` replay pin is
/// superseded by the family's next effective key
/// `base_key#r<generation>` while its saved decision stays durable
/// and replays verbatim.
/// `36` adds `finding_decisions`, the append-only per-occurrence
/// decision log review-finding auto-disposition records on (#787),
/// and `finding_occurrences.disposition`, the producer's recorded
/// decidability claim.
/// `37` adds `work_usage.source_refresh_services`, the bounded
/// per-source service cursor the source-refresh queue's
/// least-recently-serviced ordering reads (#809) — the same shape
/// `merge_check_services` gave the merge-detection and merge-scan
/// queues.
/// `38` adds `executions.stop_cause`, the typed cause recorded with a
/// `fail` stop intent so writer-stop settlement names the reason —
/// not the mechanism — as the terminal code (#816).
/// `39` adds the `review_publications` verdict-publication ledger and
/// the `review_publication_decisions` append-only log
/// (`docs/review-publication.md`, #312). `40` adds the
/// `review_signals` head-signal ledger and the
/// `review_signal_decisions` append-only log
/// (`docs/review-signals.md`, #334). `41` adds
/// `work_usage.change_poll_services` and `work_usage.poll_enqueues`,
/// the bounded per-pair change-poll service cursor and never-serviced
/// arrival positions the source-refresh scheduler reads (#852).
/// `42` adds `work_usage.human_wait_open_since_unix_seconds`, the
/// open anchor of the execution-less wait — a Work whose last
/// nonterminal Execution settled with no open arm able to mint a
/// successor waits on a human Command, and the derivation charges
/// that span as human-decision waiting, not automatic usage — and
/// `work_usage.human_wait_seconds_at_first_dispatch`, the recorded
/// human-wait baseline at the first-dispatch anchor (#831).
/// `43` adds `executions.paused_waiting_reason`, the Waiting lane
/// reason a source-gate repair pause interrupted, which requeue
/// admission restores instead of minting a default Coding Invocation
/// (#892).
/// `44` adds the `review_publications` summary-body metadata columns
/// (`verdict_sha256`, `snapshot_id`, `snapshot_sha256`,
/// `category_counts`, `reconciled_counts`) so the hermes summary body
/// (#900) is derived from fields recorded on the durable obligation.
/// `45` adds `work_usage.advisory_transport_retries_used`, the separate
/// cumulative account for advisory/review-delivery host-effect failures
/// so they never exhaust the publication transport retry bound (#911).
/// `46` adds `works.terminal_intent` and `works.terminal_intent_seq`
/// (#910). `47` adds `review_publications.inline_comments`, the rendered
/// inline PR review comments for anchored verdict findings (#904); `48`
/// adds `review_publications.lifecycle`, the durable cross-round
/// verified-fixed finding/thread lifecycle plan (#936).
/// Older files upgrade additively at open.
pub(crate) const FORMAT_VERSION: i64 = 48;

/// The tables `SCHEMA` installs. A file stamped `user_version=1` must
/// hold all of them before any mutating pragma runs — the version stamp
/// alone is not proof the file is this store's format — unless it is the
/// previous release's v1 store, which holds every table except
/// [`ADDITIVE_TABLES`] and is upgraded in place.
const EXPECTED_TABLES: &[&str] = &[
    "adopted_artifacts",
    "artifact_handoffs",
    "artifact_verify_envs",
    "attention_acks",
    "body_catalog",
    "body_pins",
    "capacity_slots",
    "change_bindings",
    "commands",
    "deferrals",
    "event_log",
    "executions",
    "executor_bindings",
    "executor_collections",
    "executor_operations",
    "executor_reconcile",
    "finding_decisions",
    "finding_occurrences",
    "host_action_intents",
    "id_counters",
    "intake_candidates",
    "intake_pin_releases",
    "intake_runs",
    "intake_settings",
    "invocations",
    "invocation_requests",
    "issue_claims",
    "observations",
    "outbox_holds",
    "reclaim_plan_entries",
    "reclaim_plans",
    "recovery_decisions",
    "recovery_intents",
    "resource_reservations",
    "review_arm_decisions",
    "review_arms",
    "review_coverage",
    "review_publication_decisions",
    "review_publications",
    "review_repository_service",
    "review_rounds",
    "review_signal_decisions",
    "review_signals",
    "round_judgments",
    "run_lease",
    "specs",
    "stop_intents",
    "store_meta",
    "verification_baselines",
    "verification_results",
    "verification_runs",
    "worker_request_bodies",
    "worker_request_exports",
    "work_issue_refs",
    "work_usage",
    "works",
];

/// The tables the run-lease slice added on top of the previous
/// release's v1 store while it was still stamped `1`. Together with
/// [`V2_ADDED_TABLES`], [`V3_ADDED_TABLES`], [`V5_ADDED_TABLES`], and
/// [`V8_ADDED_TABLES`] they are the set a stamped file may legitimately
/// lack and still be upgraded in place by the additive migration.
const ADDITIVE_TABLES: &[&str] = &["body_catalog", "body_pins", "recovery_intents", "run_lease"];

/// Tables the v1 → v2 migration adds. Everything else in
/// `EXPECTED_TABLES` must already be present for a `user_version=1`
/// file to migrate — that check is what keeps a foreign stamped file
/// refused instead of silently reshaped.
const V2_ADDED_TABLES: &[&str] = &["artifact_handoffs", "verification_results"];

/// Tables the v2 → v3 migration adds (same additive shape as v1 → v2).
const V3_ADDED_TABLES: &[&str] = &["worker_request_exports"];

/// The tables the U2.6 two-phase cleanup slice adds on top of the
/// format-4 store while it is still stamped `4`. Like the additive set
/// they are installed by the same `SCHEMA` batch on upgrade.
const V5_ADDED_TABLES: &[&str] = &["reclaim_plan_entries", "reclaim_plans"];

/// Tables the v7 → v8 migration adds (the v0.2 intake records). Like
/// the earlier additive sets, they are installed by the same `SCHEMA`
/// batch on upgrade.
const V8_ADDED_TABLES: &[&str] = &["intake_candidates", "intake_runs"];

/// The table the v8 → v9 migration adds (the intake-settings admission
/// record). Installed by the same `SCHEMA` batch on upgrade.
const V9_ADDED_TABLES: &[&str] = &["intake_settings"];

/// The table the v10 → v11 migration adds (the canonical v2 Worker
/// request bodies). Installed by the same `SCHEMA` batch on upgrade.
const V10_ADDED_TABLES: &[&str] = &["worker_request_bodies"];

/// The tables the v13 → v14 migration adds (the durable executor
/// bindings and operation ledger). Installed by the same `SCHEMA`
/// batch on upgrade.
const V13_ADDED_TABLES: &[&str] = &["executor_bindings", "executor_operations"];

/// The table the v14 → v15 migration adds (the durable remote
/// collection record). Installed by the same `SCHEMA` batch on
/// upgrade.
const V14_ADDED_TABLES: &[&str] = &["executor_collections"];

/// The table the v17 → v18 migration adds (the durable outbox hold
/// record, #516). Installed by the same `SCHEMA` batch on upgrade.
const V17_ADDED_TABLES: &[&str] = &["outbox_holds"];

/// The table the v19 → v20 migration adds (the durable remote
/// reconciliation cursor, #378). Installed by the same `SCHEMA`
/// batch on upgrade.
const V19_ADDED_TABLES: &[&str] = &["executor_reconcile"];

/// The tables the v20 → v21 migration adds (the review-arm ledger —
/// `docs/review-arming.md` §3, #310). Installed by the same `SCHEMA`
/// batch on upgrade.
const V21_ADDED_TABLES: &[&str] = &["review_arm_events", "review_arms"];

/// The table the v21 → v22 migration adds (the durable
/// supervisor-authorized remote-verification record, #383).
/// Installed by the same `SCHEMA` batch on upgrade.
const V22_ADDED_TABLES: &[&str] = &["verification_runs"];

/// The table the v22 → v23 migration adds (the adopted-artifact
/// provenance rows, #382). Installed by the same `SCHEMA` batch on
/// upgrade; v23 also adds the `works.change_binding` column.
const V23_ADDED_TABLES: &[&str] = &["adopted_artifacts"];

/// The tables the v23 → v24 migration adds (the per-head coverage
/// evidence table and the per-repository service stamp,
/// `docs/review-arming.md` §6, #322). Installed by the same `SCHEMA`
/// batch on upgrade.
const V24_ADDED_TABLES: &[&str] = &["review_coverage", "review_repository_service"];

/// The tables the v24 → v25 migration adds (the review-arming gate:
/// durable change bindings and the arm decision log, #311; the
/// `review_arms` reshape, the `review_arm_events` drop, and
/// `works.provenance` are guarded ALTER/DDL, not new tables).
const V25_ADDED_TABLES: &[&str] = &["change_bindings", "review_arm_decisions"];
/// The tables the v25 → v26 migration adds (the base-revision
/// verification baseline record and the per-artifact verify
/// environment pin, #693). Installed by the same `SCHEMA` batch on
/// upgrade.
const V26_ADDED_TABLES: &[&str] = &["artifact_verify_envs", "verification_baselines"];
/// The v26 → v27 migration adds no tables — it widens
/// `review_coverage.class` for the `declined` coverage class (#694) by
/// renaming the table aside before `SCHEMA` recreates it and copying
/// the rows back, the same reshape `review_arms` took at v25.
const V27_ADDED_TABLES: &[&str] = &[];
/// The v27 → v28 migration adds no tables — it reshapes
/// `verification_results` and `verification_runs` to drop the
/// `artifact_handoffs` reference so adopted-head rows are lawful
/// verification subjects (#664), and adds the
/// `adopted_artifacts.verification_placement` column by guarded ALTER.
const V28_ADDED_TABLES: &[&str] = &[];
/// The v28 → v29 migration adds no tables — it installs the
/// observation-read indexes (`observations_work`,
/// `observations_fact_kind`, `observations_change`, #733) via the
/// same `SCHEMA` batch.
const V29_ADDED_TABLES: &[&str] = &[];
/// The v29 → v30 migration adds no tables — it adds
/// `executions.paused_seconds_total` by guarded ALTER (#710).
const V30_ADDED_TABLES: &[&str] = &[];
/// The v30 → v31 migration adds columns only — `executions.resume_note`
/// and `invocation_requests.resume_note` (#704) — no new table.
const V31_ADDED_TABLES: &[&str] = &[];
/// The v31 → v32 migration adds no tables — it adds
/// `work_usage.last_dispatch_unix_seconds` by guarded ALTER (#748).
const V32_ADDED_TABLES: &[&str] = &[];
/// The v32 → v33 migration adds no tables — it widens
/// `change_bindings.provenance` for the `cli_adopted` tag (#599) by
/// renaming the table aside before `SCHEMA` recreates it and copying
/// the rows back, the same reshape `review_coverage` took at v27.
const V33_ADDED_TABLES: &[&str] = &[];
/// The v33 → v34 migration adds no tables — it deletes parked
/// live-marker `ineligible` refusals (issue claim or change binding)
/// persisted before the `transient` flag existed and repairs their
/// linked intake candidates (#326), all row-level work the name
/// check cannot see.
const V34_ADDED_TABLES: &[&str] = &[];
/// The table the v34 → v35 migration adds (the operator pin release
/// record, #789). Installed by the same `SCHEMA` batch on upgrade.
const V35_ADDED_TABLES: &[&str] = &["intake_pin_releases"];
/// The table the v35 → v36 migration adds (the append-only
/// per-occurrence decision log, #787). Installed by the same `SCHEMA`
/// batch on upgrade; `finding_occurrences.disposition` is a guarded
/// ALTER.
const V36_ADDED_TABLES: &[&str] = &["finding_decisions"];
/// The tables the v38 → v39 migration adds — the review-verdict
/// publication ledger and its append-only decision log (#312,
/// `docs/review-publication.md`). Installed by the same `SCHEMA`
/// batch on upgrade.
const V39_ADDED_TABLES: &[&str] = &["review_publication_decisions", "review_publications"];
/// The tables the v39 → v40 migration adds — the review head-signal
/// ledger and its append-only decision log (#334,
/// `docs/review-signals.md`). Installed by the same `SCHEMA` batch on
/// upgrade.
const V40_ADDED_TABLES: &[&str] = &["review_signal_decisions", "review_signals"];
/// Store-meta marker for the one-time legacy adopted-artifact sequence
/// migration: older builds allocated `adopted_artifacts.recorded_seq`
/// from the isolated `adopted_artifact` id counter, while the FIFO
/// verification queue now compares adopted and handoff subjects in the
/// single global event-sequence domain (#891).
const ADOPTED_SEQ_DOMAIN_KEY: &str = "adopted_artifact_recorded_seq_global";

/// Re-anchor every legacy adopted-artifact row to a fresh global event
/// sequence in its stable recorded order, once per store, and record the
/// migration in `store_meta`. Runs after bootstrap/upgrade (no schema
/// change, so `FORMAT_VERSION` stays unchanged) and is idempotent: a
/// store that completed it skips in one read. Newly minted adopted rows
/// already allocate from `alloc_seq` and are never touched after the
/// marker lands.
fn migrate_adopted_artifact_sequences(conn: &Connection) -> Result<(), StoreError> {
    // Completed stores pay one read only — no OPEN transaction on the
    // common path. Only when the marker is absent does this open an
    // immediate transaction and re-check inside it, so concurrent
    // first-openers serialize and migrate exactly once.
    let done: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM store_meta WHERE key=?1)",
            params![ADOPTED_SEQ_DOMAIN_KEY],
            |r| r.get(0),
        )
        .map_err(internal)?;
    if done {
        return Ok(());
    }
    let tx = rusqlite::Transaction::new_unchecked(conn, TransactionBehavior::Immediate)
        .map_err(internal)?;
    let done: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM store_meta WHERE key=?1)",
            params![ADOPTED_SEQ_DOMAIN_KEY],
            |r| r.get(0),
        )
        .map_err(internal)?;
    if !done {
        let ids: Vec<String> = {
            let mut stmt = tx
                .prepare(
                    "SELECT artifact_id FROM adopted_artifacts \
                     ORDER BY recorded_seq, artifact_id",
                )
                .map_err(internal)?;
            let rows = stmt.query_map([], |r| r.get(0)).map_err(internal)?;
            let mut ids = Vec::new();
            for row in rows {
                ids.push(row.map_err(internal)?);
            }
            ids
        };
        for artifact_id in ids {
            tx.execute(
                "INSERT INTO event_log (kind, payload) VALUES ('tick', '{}')",
                [],
            )
            .map_err(internal)?;
            let seq = tx.last_insert_rowid();
            tx.execute(
                "UPDATE adopted_artifacts SET recorded_seq=?2 WHERE artifact_id=?1",
                params![artifact_id, seq],
            )
            .map_err(internal)?;
        }
        tx.execute(
            "INSERT INTO store_meta (key, value) VALUES (?1, '1')",
            params![ADOPTED_SEQ_DOMAIN_KEY],
        )
        .map_err(internal)?;
    }
    tx.commit().map_err(internal)?;
    Ok(())
}

/// Store-meta marker for the one-time backfill of `verification_runs.detail`
/// queue_seq values on legacy live rows: pre-#891 run details carry no
/// durable FIFO key, so `queue_key` would fall back to the mutable
/// `updated_seq` and let waits reorder the queue (#891).
const VERIFICATION_QUEUE_SEQ_KEY: &str = "verification_run_queue_seq_backfilled";

/// Backfill a stable `queue_seq` into every legacy verification run detail
/// that lacks one (missing or null), using the row's current event tail as
/// the one-time anchor and preserving every other detail member. Completed
/// stores pay one read only; malformed/non-object details are left untouched
/// (their fail-closed decode path stays as before).
fn migrate_verification_run_queue_seq(conn: &Connection) -> Result<(), StoreError> {
    let done: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM store_meta WHERE key=?1)",
            params![VERIFICATION_QUEUE_SEQ_KEY],
            |r| r.get(0),
        )
        .map_err(internal)?;
    if done {
        return Ok(());
    }
    let tx = rusqlite::Transaction::new_unchecked(conn, TransactionBehavior::Immediate)
        .map_err(internal)?;
    let done: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM store_meta WHERE key=?1)",
            params![VERIFICATION_QUEUE_SEQ_KEY],
            |r| r.get(0),
        )
        .map_err(internal)?;
    if !done {
        let rows: Vec<(String, String, i64)> = {
            let mut stmt = tx
                .prepare(
                    "SELECT verification_id, detail, updated_seq \
                     FROM verification_runs WHERE detail IS NOT NULL",
                )
                .map_err(internal)?;
            let mapped = stmt
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                .map_err(internal)?;
            let mut rows = Vec::new();
            for row in mapped {
                rows.push(row.map_err(internal)?);
            }
            rows
        };
        for (verification_id, raw, updated_seq) in rows {
            let Ok(serde_json::Value::Object(mut detail)) =
                serde_json::from_str::<serde_json::Value>(&raw)
            else {
                continue;
            };
            let missing = matches!(
                detail.get("queue_seq"),
                None | Some(serde_json::Value::Null)
            );
            if !missing {
                continue;
            }
            detail.insert(
                "queue_seq".to_string(),
                serde_json::Value::from(updated_seq),
            );
            let written =
                serde_json::to_string(&serde_json::Value::Object(detail)).map_err(internal)?;
            tx.execute(
                "UPDATE verification_runs SET detail=?2 WHERE verification_id=?1",
                params![verification_id, written],
            )
            .map_err(internal)?;
        }
        tx.execute(
            "INSERT INTO store_meta (key, value) VALUES (?1, '1')",
            params![VERIFICATION_QUEUE_SEQ_KEY],
        )
        .map_err(internal)?;
    }
    tx.commit().map_err(internal)?;
    Ok(())
}

/// How long a writer waits on the file lock before `SQLITE_BUSY` surfaces.
/// Connection-local (applies inside `transact` and during `init` itself) and
/// set explicitly so the guarantee does not depend on the binding's default.
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

pub struct SqliteStore {
    pub(crate) conn: Mutex<Connection>,
}

/// The process claiming the run lease: pid plus the opaque start-time
/// verifier captured for it, and a per-acquisition nonce so two
/// acquisitions by one process (or one test process standing in for two
/// drivers) never read as the same holder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunLeaseOwner {
    pub pid: i32,
    pub started_at: String,
    pub nonce: String,
}

/// Why the run lease could not be granted. Every variant fails closed:
/// the caller starts no pass.
#[derive(Debug)]
pub enum RunLeaseError {
    /// The recorded owner is provably alive — a second driver is
    /// refused with `lock.held`.
    Held {
        owner_pid: i32,
    },
    /// The recorded owner's liveness could not be inspected — never
    /// treated as stop proof, never granted.
    Unavailable {
        reason: String,
    },
    Store(StoreError),
}

impl std::fmt::Display for RunLeaseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Held { owner_pid } => write!(f, "lock.held: run lease held by pid {owner_pid}"),
            Self::Unavailable { reason } => {
                write!(
                    f,
                    "lock.unavailable: run lease owner uninspectable: {reason}"
                )
            }
            Self::Store(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for RunLeaseError {}

/// Nonces of lease grants held by live guards in this process, with a
/// reference count so one holder's release cannot mark dead a nonce
/// another live holder still owns. A recorded owner row naming this
/// process (same pid and started_at) with a nonce absent from the map
/// belongs to a guard that was dropped while its release write failed
/// — provably gone, so the lease is reclaimable without waiting for
/// the process to die. A nonce still present belongs to a live guard
/// in this process and must report `Held` like any other live owner.
static LIVE_LEASE_NONCES: LazyLock<Mutex<HashMap<String, usize>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Process-wide gate held across the whole lease acquire window —
/// row read, ownership write, commit, and nonce registration. The
/// committed row and the holder's nonce registration must be atomic
/// with respect to other connections in this process: without the
/// gate, a second connection can observe the committed row in the
/// gap before `register_live_nonce` runs, find the recorded nonce
/// absent from [`LIVE_LEASE_NONCES`], and reclaim a lease a live
/// same-process guard still holds.
static LEASE_ACQUIRE_GATE: Mutex<()> = Mutex::new(());

fn register_live_nonce(nonce: &str) {
    if let Ok(mut nonces) = LIVE_LEASE_NONCES.lock() {
        *nonces.entry(nonce.to_string()).or_insert(0) += 1;
    }
}

fn renew_live_nonce(nonce: &str) {
    // A renewal is the same logical grant re-entering: it must not
    // double-count its own presence, but it re-arms the nonce when an
    // earlier release write forgot it while the row survived.
    if let Ok(mut nonces) = LIVE_LEASE_NONCES.lock() {
        nonces.entry(nonce.to_string()).or_insert(1);
    }
}

fn forget_live_nonce(nonce: &str) {
    if let Ok(mut nonces) = LIVE_LEASE_NONCES.lock()
        && let Some(count) = nonces.get_mut(nonce)
    {
        *count = count.saturating_sub(1);
        if *count == 0 {
            nonces.remove(nonce);
        }
    }
}

fn is_live_nonce(nonce: &str) -> bool {
    // An uninspectable registry fails closed: the nonce reads as live
    // so a recorded owner is never reclaimed on doubt.
    LIVE_LEASE_NONCES
        .lock()
        .map(|nonces| nonces.contains_key(nonce))
        .unwrap_or(true)
}

/// A granted run lease.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunLeaseGrant {
    /// No prior owner (or the same holder re-entering).
    Acquired,
    /// A previous owner's lease was reclaimed after inspection proved
    /// it gone.
    Reclaimed { previous_pid: i32 },
}

/// What the read-only gate probe (`SqliteStore::store_probe`) learns
/// about a `--db` candidate without mutating it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreProbe {
    /// The file already is (or claims to be) a store: a nonzero
    /// `user_version` stamp, or a version-0 database still carrying
    /// user tables — the pre-v1 archive shape `open` refuses as
    /// unsupported rather than bootstrapping. Route it to `open`,
    /// whose format gate classifies it before any mutating pragma.
    Existing,
    /// `open` would bootstrap this file: a version-0 database with no
    /// user tables — the exact shape `init`'s gate reads as a fresh
    /// store candidate (an empty file included). Refuse it.
    BootstrapEligible,
    /// The probe could not open the file or read its stamp (a
    /// non-database, a permission failure, or a lock it could not
    /// wait out): nothing is proven about it.
    Unreadable,
}

/// The managed bodies root beside a store file: the absolute parent of
/// the database path, resolving a bare relative filename (`workloop.db`)
/// against the current directory rather than skipping root recording.
fn managed_body_root_for(db_path: &std::path::Path) -> std::path::PathBuf {
    let absolute = std::path::absolute(db_path).unwrap_or_else(|_| db_path.to_path_buf());
    absolute
        .parent()
        .map(std::path::Path::to_path_buf)
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| std::path::PathBuf::from("."))
}

impl SqliteStore {
    pub fn open(path: &std::path::Path, capacity: u32) -> Result<Self, StoreError> {
        let conn = Connection::open(path).map_err(internal)?;
        let store = Self::init(conn, capacity, BUSY_TIMEOUT)?;
        Self::record_managed_root(&store, path)?;
        Ok(store)
    }

    /// Record the default managed bodies root beside an on-disk store
    /// file only when none was recorded yet — a store whose explicit
    /// BodyStore root differs from the database parent (remote/transfer
    /// rigs) keeps its recorded root across reopen, while a legacy store
    /// with no root metadata gains the parent default (#871).
    fn record_managed_root(store: &Self, db_path: &std::path::Path) -> Result<(), StoreError> {
        store.record_default_body_root(&managed_body_root_for(db_path).to_string_lossy())
    }

    fn record_default_body_root(&self, root: &str) -> Result<(), StoreError> {
        let guard = self.conn.lock().map_err(|_| StoreError::Internal {
            detail: "store lock poisoned".into(),
        })?;
        guard
            .execute(
                "INSERT OR IGNORE INTO store_meta (key, value) VALUES ('body_root', ?1)",
                params![root],
            )
            .map_err(map_err)?;
        Ok(())
    }

    /// Open with an explicit writer-lock wait budget. Mutating operator
    /// commands open through this with a bound that spans a normal
    /// run-loop pass: the connection's busy handler then retries every
    /// lock acquisition — the housekeeping writes below and each
    /// `transact`'s `BEGIN IMMEDIATE` — on a bounded backoff instead of
    /// surfacing `SQLITE_BUSY` to the operator mid-pass. Past the bound
    /// the same `StoreError::Internal` refusal surfaces; the wait
    /// changes only whether a transient lock is an immediate failure.
    /// The budget is per lock acquisition, not a deadline across the
    /// command: a sequence of contended acquisitions is each bounded,
    /// never unbounded.
    pub fn open_with_busy_timeout(
        path: &std::path::Path,
        capacity: u32,
        busy_timeout: Duration,
    ) -> Result<Self, StoreError> {
        let conn = Connection::open(path).map_err(internal)?;
        let store = Self::init(conn, capacity, busy_timeout)?;
        Self::record_managed_root(&store, path)?;
        Ok(store)
    }

    /// In-memory store for contract tests.
    pub fn in_memory(capacity: u32) -> Result<Self, StoreError> {
        let conn = Connection::open_in_memory().map_err(internal)?;
        Self::init(conn, capacity, BUSY_TIMEOUT)
    }

    /// Read-only probe for the missing-store gate: classify `path` by
    /// the same markers `init`'s format gate reads — the
    /// `user_version` stamp and, for a version-0 file, whether any
    /// user tables remain. No bootstrap, no WAL pragma, no schema
    /// writes.
    pub fn store_probe(path: &std::path::Path) -> StoreProbe {
        let Ok(conn) = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        ) else {
            return StoreProbe::Unreadable;
        };
        if conn.busy_timeout(BUSY_TIMEOUT).is_err() {
            return StoreProbe::Unreadable;
        }
        let Ok(version) = conn.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0)) else {
            return StoreProbe::Unreadable;
        };
        if version != 0 {
            return StoreProbe::Existing;
        }
        match conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master \
             WHERE type='table' AND name NOT LIKE 'sqlite_%')",
            [],
            |r| r.get::<_, bool>(0),
        ) {
            Ok(true) => StoreProbe::Existing,
            Ok(false) => StoreProbe::BootstrapEligible,
            Err(_) => StoreProbe::Unreadable,
        }
    }

    fn init(conn: Connection, capacity: u32, busy_timeout: Duration) -> Result<Self, StoreError> {
        // Install the busy handler first so even the WAL/schema batch below
        // waits on a concurrent initializer instead of failing with
        // SQLITE_BUSY; a residual timeout still maps to `StoreError::Internal`,
        // which callers propagate without persisting a rejection.
        conn.busy_timeout(busy_timeout).map_err(internal)?;
        // foreign_keys is per-connection state; journal_mode persists in
        // the file header, so it is deferred until after the format gate
        // — a refused file must not be mutated.
        conn.execute_batch("PRAGMA foreign_keys=ON;")
            .map_err(internal)?;

        // Format gate (identity-storage): refuse anything that is not the
        // current format or an empty file. An unversioned database with
        // user tables is a pre-v1 slice-0 file — archive-only.
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .map_err(internal)?;
        if version != 0 && !(1..=FORMAT_VERSION).contains(&version) {
            return Err(StoreError::UnsupportedFormat {
                detail: format!("store format {version} is newer than supported {FORMAT_VERSION}"),
            });
        }
        // A version stamp alone is not proof this is our store: verify
        // the schema shape before any mutating pragma. A foreign or
        // truncated file carrying the stamp is refused as unsupported —
        // never WAL-flipped, migrated, or seeded first.
        let table_set =
            |conn: &Connection| -> Result<std::collections::HashSet<String>, StoreError> {
                let mut stmt = conn
                    .prepare(
                        "SELECT name FROM sqlite_master \
                     WHERE type='table' AND name NOT LIKE 'sqlite_%'",
                    )
                    .map_err(internal)?;
                stmt.query_map([], |r| r.get(0))
                    .map_err(internal)?
                    .collect::<Result<_, _>>()
                    .map_err(internal)
            };

        let mut bootstrapping = false;
        if version == 0 {
            if !table_set(&conn)?.is_empty() {
                // The stamp read above and this table scan are two
                // separate autocommit reads: a concurrent first-opener can
                // commit its bootstrap between them, leaving this opener
                // with version==0 and the winner's tables. Re-read the
                // stamp before refusing — a stamp still 0 is the genuine
                // pre-v1 archive, refused untouched; a stamp that changed
                // is the winner's store, reopened through the ordinary
                // gate instead of being misread as a legacy file.
                let stamped_now: i64 = conn
                    .query_row("PRAGMA user_version", [], |r| r.get(0))
                    .map_err(internal)?;
                if stamped_now == 0 {
                    return Err(StoreError::UnsupportedFormat {
                        detail: "unversioned store file (pre-v1 format); \
                                 archive it and start a new store"
                            .into(),
                    });
                }
                // The stamp only ever moves 0 -> FORMAT_VERSION (one
                // atomic bootstrap commit), so the re-run reads a nonzero
                // stamp, skips this branch, and cannot recurse again.
                return Self::init(conn, capacity, busy_timeout);
            }
            bootstrapping = true;
        } else if version < FORMAT_VERSION {
            // An upgrade is legitimate only for a file that holds the
            // complete schema of its stamped version: a v1 file must
            // hold every expected table except the ones added since —
            // the run-lease slice's additive set, the v2, v3, v5, v8,
            // and v9 additions — a v2 file everything except the v3,
            // v5, v8, and v9 additions, a v3 or v4 file everything
            // except the v5, v8, and v9 additions (v4 adds a column,
            // not a table), a v5–v7 file everything except the v8 and
            // v9 additions (v6 and v7 each add a column, not a table),
            // and a v8 file everything except the v9 addition, a
            // v9–v13 file everything except the v13, v14, v17, and
            // v19 additions, a v14 file everything except the v14,
            // v17, and v19 additions, a v15–v17 file everything
            // except the v17 and v19 additions (v16 and v17 each
            // add a column, not a table), and a v18–v20 file
            // everything except v20's reconcile cursor, v21's arm
            // ledger, v22's verification record, v23's
            // adopted-artifact rows, v24's coverage tables,
            // v25's gate tables, and v26's baseline record (v19
            // and v23 each add a column, not a table), and a
            // v26–v33 file only v35's pin-release and v36's
            // decision-log tables (v27 and v28 reshape tables in
            // place, v29 adds indexes, v30–v32 add columns, v33
            // reshapes a table in place, and v34 is a row-level
            // cleanup — no table changes), and a v34–v37 file only
            // v36's decision log (v37 and v38 each add a column, not a
            // table). A
            // foreign or
            // truncated stamped file fails this check untouched, and
            // the accepted difference is a previous release's store: it
            // holds every base table and none of the additions, so it
            // is upgraded in place instead of being locked out with a
            // misleading "not the recognized schema" refusal.
            let present = table_set(&conn)?;
            let required_complete = if version == 1 {
                EXPECTED_TABLES
                    .iter()
                    .filter(|t| {
                        !V2_ADDED_TABLES.contains(t)
                            && !ADDITIVE_TABLES.contains(t)
                            && !V3_ADDED_TABLES.contains(t)
                            && !V5_ADDED_TABLES.contains(t)
                            && !V8_ADDED_TABLES.contains(t)
                            && !V9_ADDED_TABLES.contains(t)
                            && !V10_ADDED_TABLES.contains(t)
                            && !V13_ADDED_TABLES.contains(t)
                            && !V14_ADDED_TABLES.contains(t)
                            && !V17_ADDED_TABLES.contains(t)
                            && !V19_ADDED_TABLES.contains(t)
                            && !V21_ADDED_TABLES.contains(t)
                            && !V22_ADDED_TABLES.contains(t)
                            && !V23_ADDED_TABLES.contains(t)
                            && !V24_ADDED_TABLES.contains(t)
                            && !V25_ADDED_TABLES.contains(t)
                            && !V26_ADDED_TABLES.contains(t)
                            && !V27_ADDED_TABLES.contains(t)
                            && !V28_ADDED_TABLES.contains(t)
                            && !V29_ADDED_TABLES.contains(t)
                            && !V35_ADDED_TABLES.contains(t)
                            && !V36_ADDED_TABLES.contains(t)
                            && !V39_ADDED_TABLES.contains(t)
                            && !V40_ADDED_TABLES.contains(t)
                    })
                    .all(|t| present.contains(*t))
            } else if version == 2 {
                EXPECTED_TABLES
                    .iter()
                    .filter(|t| {
                        !V3_ADDED_TABLES.contains(t)
                            && !V5_ADDED_TABLES.contains(t)
                            && !V8_ADDED_TABLES.contains(t)
                            && !V9_ADDED_TABLES.contains(t)
                            && !V10_ADDED_TABLES.contains(t)
                            && !V13_ADDED_TABLES.contains(t)
                            && !V14_ADDED_TABLES.contains(t)
                            && !V17_ADDED_TABLES.contains(t)
                            && !V19_ADDED_TABLES.contains(t)
                            && !V21_ADDED_TABLES.contains(t)
                            && !V22_ADDED_TABLES.contains(t)
                            && !V23_ADDED_TABLES.contains(t)
                            && !V24_ADDED_TABLES.contains(t)
                            && !V25_ADDED_TABLES.contains(t)
                            && !V26_ADDED_TABLES.contains(t)
                            && !V27_ADDED_TABLES.contains(t)
                            && !V28_ADDED_TABLES.contains(t)
                            && !V29_ADDED_TABLES.contains(t)
                            && !V35_ADDED_TABLES.contains(t)
                            && !V36_ADDED_TABLES.contains(t)
                            && !V39_ADDED_TABLES.contains(t)
                            && !V40_ADDED_TABLES.contains(t)
                    })
                    .all(|t| present.contains(*t))
            } else if version < 5 {
                EXPECTED_TABLES
                    .iter()
                    .filter(|t| {
                        !V5_ADDED_TABLES.contains(t)
                            && !V8_ADDED_TABLES.contains(t)
                            && !V9_ADDED_TABLES.contains(t)
                            && !V10_ADDED_TABLES.contains(t)
                            && !V13_ADDED_TABLES.contains(t)
                            && !V14_ADDED_TABLES.contains(t)
                            && !V17_ADDED_TABLES.contains(t)
                            && !V19_ADDED_TABLES.contains(t)
                            && !V21_ADDED_TABLES.contains(t)
                            && !V22_ADDED_TABLES.contains(t)
                            && !V23_ADDED_TABLES.contains(t)
                            && !V24_ADDED_TABLES.contains(t)
                            && !V25_ADDED_TABLES.contains(t)
                            && !V26_ADDED_TABLES.contains(t)
                            && !V27_ADDED_TABLES.contains(t)
                            && !V28_ADDED_TABLES.contains(t)
                            && !V29_ADDED_TABLES.contains(t)
                            && !V35_ADDED_TABLES.contains(t)
                            && !V36_ADDED_TABLES.contains(t)
                            && !V39_ADDED_TABLES.contains(t)
                            && !V40_ADDED_TABLES.contains(t)
                    })
                    .all(|t| present.contains(*t))
            } else if version < 8 {
                EXPECTED_TABLES
                    .iter()
                    .filter(|t| {
                        !V8_ADDED_TABLES.contains(t)
                            && !V9_ADDED_TABLES.contains(t)
                            && !V10_ADDED_TABLES.contains(t)
                            && !V13_ADDED_TABLES.contains(t)
                            && !V14_ADDED_TABLES.contains(t)
                            && !V17_ADDED_TABLES.contains(t)
                            && !V19_ADDED_TABLES.contains(t)
                            && !V21_ADDED_TABLES.contains(t)
                            && !V22_ADDED_TABLES.contains(t)
                            && !V23_ADDED_TABLES.contains(t)
                            && !V24_ADDED_TABLES.contains(t)
                            && !V25_ADDED_TABLES.contains(t)
                            && !V26_ADDED_TABLES.contains(t)
                            && !V27_ADDED_TABLES.contains(t)
                            && !V28_ADDED_TABLES.contains(t)
                            && !V29_ADDED_TABLES.contains(t)
                            && !V35_ADDED_TABLES.contains(t)
                            && !V36_ADDED_TABLES.contains(t)
                            && !V39_ADDED_TABLES.contains(t)
                            && !V40_ADDED_TABLES.contains(t)
                    })
                    .all(|t| present.contains(*t))
            } else if version < 9 {
                EXPECTED_TABLES
                    .iter()
                    .filter(|t| {
                        !V9_ADDED_TABLES.contains(t)
                            && !V10_ADDED_TABLES.contains(t)
                            && !V13_ADDED_TABLES.contains(t)
                            && !V14_ADDED_TABLES.contains(t)
                            && !V17_ADDED_TABLES.contains(t)
                            && !V19_ADDED_TABLES.contains(t)
                            && !V21_ADDED_TABLES.contains(t)
                            && !V22_ADDED_TABLES.contains(t)
                            && !V23_ADDED_TABLES.contains(t)
                            && !V24_ADDED_TABLES.contains(t)
                            && !V25_ADDED_TABLES.contains(t)
                            && !V26_ADDED_TABLES.contains(t)
                            && !V27_ADDED_TABLES.contains(t)
                            && !V28_ADDED_TABLES.contains(t)
                            && !V29_ADDED_TABLES.contains(t)
                            && !V35_ADDED_TABLES.contains(t)
                            && !V36_ADDED_TABLES.contains(t)
                            && !V39_ADDED_TABLES.contains(t)
                            && !V40_ADDED_TABLES.contains(t)
                    })
                    .all(|t| present.contains(*t))
            } else if version < 11 {
                EXPECTED_TABLES
                    .iter()
                    .filter(|t| {
                        !V10_ADDED_TABLES.contains(t)
                            && !V13_ADDED_TABLES.contains(t)
                            && !V14_ADDED_TABLES.contains(t)
                            && !V17_ADDED_TABLES.contains(t)
                            && !V19_ADDED_TABLES.contains(t)
                            && !V21_ADDED_TABLES.contains(t)
                            && !V22_ADDED_TABLES.contains(t)
                            && !V23_ADDED_TABLES.contains(t)
                            && !V24_ADDED_TABLES.contains(t)
                            && !V25_ADDED_TABLES.contains(t)
                            && !V26_ADDED_TABLES.contains(t)
                            && !V27_ADDED_TABLES.contains(t)
                            && !V28_ADDED_TABLES.contains(t)
                            && !V29_ADDED_TABLES.contains(t)
                            && !V35_ADDED_TABLES.contains(t)
                            && !V36_ADDED_TABLES.contains(t)
                            && !V39_ADDED_TABLES.contains(t)
                            && !V40_ADDED_TABLES.contains(t)
                    })
                    .all(|t| present.contains(*t))
            } else if version < 14 {
                EXPECTED_TABLES
                    .iter()
                    .filter(|t| {
                        !V13_ADDED_TABLES.contains(t)
                            && !V14_ADDED_TABLES.contains(t)
                            && !V17_ADDED_TABLES.contains(t)
                            && !V19_ADDED_TABLES.contains(t)
                            && !V21_ADDED_TABLES.contains(t)
                            && !V22_ADDED_TABLES.contains(t)
                            && !V23_ADDED_TABLES.contains(t)
                            && !V24_ADDED_TABLES.contains(t)
                            && !V25_ADDED_TABLES.contains(t)
                            && !V26_ADDED_TABLES.contains(t)
                            && !V27_ADDED_TABLES.contains(t)
                            && !V28_ADDED_TABLES.contains(t)
                            && !V29_ADDED_TABLES.contains(t)
                            && !V35_ADDED_TABLES.contains(t)
                            && !V36_ADDED_TABLES.contains(t)
                            && !V39_ADDED_TABLES.contains(t)
                            && !V40_ADDED_TABLES.contains(t)
                    })
                    .all(|t| present.contains(*t))
            } else if version < 15 {
                // A v14 file holds every table the v13 → v14
                // migration installed; only the v15, v18, and v20
                // additions may be absent (v16 and v17 each add a
                // column, not a table, and v19 adds a column, not
                // a table).
                EXPECTED_TABLES
                    .iter()
                    .filter(|t| {
                        !V14_ADDED_TABLES.contains(t)
                            && !V17_ADDED_TABLES.contains(t)
                            && !V19_ADDED_TABLES.contains(t)
                            && !V21_ADDED_TABLES.contains(t)
                            && !V22_ADDED_TABLES.contains(t)
                            && !V23_ADDED_TABLES.contains(t)
                            && !V24_ADDED_TABLES.contains(t)
                            && !V25_ADDED_TABLES.contains(t)
                            && !V26_ADDED_TABLES.contains(t)
                            && !V27_ADDED_TABLES.contains(t)
                            && !V28_ADDED_TABLES.contains(t)
                            && !V29_ADDED_TABLES.contains(t)
                            && !V35_ADDED_TABLES.contains(t)
                            && !V36_ADDED_TABLES.contains(t)
                            && !V39_ADDED_TABLES.contains(t)
                            && !V40_ADDED_TABLES.contains(t)
                    })
                    .all(|t| present.contains(*t))
            } else if version < 18 {
                // A v15–v17 file holds every table except the v18
                // hold record, v20's reconcile cursor, v21's
                // review-arm tables, v22's verification record, v23's
                // adopted-artifact rows, v24's coverage tables, and
                // v25's gate tables (v16 and v17 each add a column,
                // not a table, and v19 adds a column, not a table).
                EXPECTED_TABLES
                    .iter()
                    .filter(|t| {
                        !V17_ADDED_TABLES.contains(t)
                            && !V19_ADDED_TABLES.contains(t)
                            && !V21_ADDED_TABLES.contains(t)
                            && !V22_ADDED_TABLES.contains(t)
                            && !V23_ADDED_TABLES.contains(t)
                            && !V24_ADDED_TABLES.contains(t)
                            && !V25_ADDED_TABLES.contains(t)
                            && !V26_ADDED_TABLES.contains(t)
                            && !V27_ADDED_TABLES.contains(t)
                            && !V28_ADDED_TABLES.contains(t)
                            && !V29_ADDED_TABLES.contains(t)
                            && !V35_ADDED_TABLES.contains(t)
                            && !V36_ADDED_TABLES.contains(t)
                            && !V39_ADDED_TABLES.contains(t)
                            && !V40_ADDED_TABLES.contains(t)
                    })
                    .all(|t| present.contains(*t))
            } else if version < 20 {
                // A v18–v19 file holds every table except v20's
                // reconcile cursor, v21's arm-ledger tables, v22's
                // verification record, v23's adopted-artifact rows,
                // v24's coverage tables, and v25's gate tables (v19
                // and v23 each add a column, not a table).
                EXPECTED_TABLES
                    .iter()
                    .filter(|t| {
                        !V19_ADDED_TABLES.contains(t)
                            && !V21_ADDED_TABLES.contains(t)
                            && !V22_ADDED_TABLES.contains(t)
                            && !V23_ADDED_TABLES.contains(t)
                            && !V24_ADDED_TABLES.contains(t)
                            && !V25_ADDED_TABLES.contains(t)
                            && !V26_ADDED_TABLES.contains(t)
                            && !V27_ADDED_TABLES.contains(t)
                            && !V28_ADDED_TABLES.contains(t)
                            && !V29_ADDED_TABLES.contains(t)
                            && !V35_ADDED_TABLES.contains(t)
                            && !V36_ADDED_TABLES.contains(t)
                            && !V39_ADDED_TABLES.contains(t)
                            && !V40_ADDED_TABLES.contains(t)
                    })
                    .all(|t| present.contains(*t))
            } else if version < 21 {
                // A v20 file went through the v19 → v20 migration, so
                // it already holds the reconcile cursor; only v21's,
                // v22's, v23's, v24's, and v25's tables may be absent.
                EXPECTED_TABLES
                    .iter()
                    .filter(|t| {
                        !V21_ADDED_TABLES.contains(t)
                            && !V22_ADDED_TABLES.contains(t)
                            && !V23_ADDED_TABLES.contains(t)
                            && !V24_ADDED_TABLES.contains(t)
                            && !V25_ADDED_TABLES.contains(t)
                            && !V26_ADDED_TABLES.contains(t)
                            && !V27_ADDED_TABLES.contains(t)
                            && !V28_ADDED_TABLES.contains(t)
                            && !V29_ADDED_TABLES.contains(t)
                            && !V35_ADDED_TABLES.contains(t)
                            && !V36_ADDED_TABLES.contains(t)
                            && !V39_ADDED_TABLES.contains(t)
                            && !V40_ADDED_TABLES.contains(t)
                    })
                    .all(|t| present.contains(*t))
            } else if version < 22 {
                // A v21 file lacks v22's verification record, v23's
                // adopted-artifact rows, v24's coverage tables, and
                // v25's gate tables (the v25 reshape of review_arms
                // and the review_arm_events drop are column/table
                // work the name check cannot see).
                EXPECTED_TABLES
                    .iter()
                    .filter(|t| {
                        !V22_ADDED_TABLES.contains(t)
                            && !V23_ADDED_TABLES.contains(t)
                            && !V24_ADDED_TABLES.contains(t)
                            && !V25_ADDED_TABLES.contains(t)
                            && !V26_ADDED_TABLES.contains(t)
                            && !V27_ADDED_TABLES.contains(t)
                            && !V28_ADDED_TABLES.contains(t)
                            && !V29_ADDED_TABLES.contains(t)
                            && !V35_ADDED_TABLES.contains(t)
                            && !V36_ADDED_TABLES.contains(t)
                            && !V39_ADDED_TABLES.contains(t)
                            && !V40_ADDED_TABLES.contains(t)
                    })
                    .all(|t| present.contains(*t))
            } else if version < 23 {
                // A v22 file lacks v23's adopted-artifact rows, v24's
                // coverage tables, and v25's gate tables.
                EXPECTED_TABLES
                    .iter()
                    .filter(|t| {
                        !V23_ADDED_TABLES.contains(t)
                            && !V24_ADDED_TABLES.contains(t)
                            && !V25_ADDED_TABLES.contains(t)
                            && !V26_ADDED_TABLES.contains(t)
                            && !V27_ADDED_TABLES.contains(t)
                            && !V28_ADDED_TABLES.contains(t)
                            && !V29_ADDED_TABLES.contains(t)
                            && !V35_ADDED_TABLES.contains(t)
                            && !V36_ADDED_TABLES.contains(t)
                            && !V39_ADDED_TABLES.contains(t)
                            && !V40_ADDED_TABLES.contains(t)
                    })
                    .all(|t| present.contains(*t))
            } else if version < 24 {
                // A v23 file lacks v24's coverage tables, v25's
                // gate tables, and v26's baseline record.
                EXPECTED_TABLES
                    .iter()
                    .filter(|t| {
                        !V24_ADDED_TABLES.contains(t)
                            && !V25_ADDED_TABLES.contains(t)
                            && !V26_ADDED_TABLES.contains(t)
                            && !V27_ADDED_TABLES.contains(t)
                            && !V28_ADDED_TABLES.contains(t)
                            && !V29_ADDED_TABLES.contains(t)
                            && !V35_ADDED_TABLES.contains(t)
                            && !V36_ADDED_TABLES.contains(t)
                            && !V39_ADDED_TABLES.contains(t)
                            && !V40_ADDED_TABLES.contains(t)
                    })
                    .all(|t| present.contains(*t))
            } else if version < 25 {
                // A v24 file lacks v25's gate tables and v26's
                // baseline record.
                EXPECTED_TABLES
                    .iter()
                    .filter(|t| {
                        !V25_ADDED_TABLES.contains(t)
                            && !V26_ADDED_TABLES.contains(t)
                            && !V27_ADDED_TABLES.contains(t)
                            && !V28_ADDED_TABLES.contains(t)
                            && !V29_ADDED_TABLES.contains(t)
                            && !V35_ADDED_TABLES.contains(t)
                            && !V36_ADDED_TABLES.contains(t)
                            && !V39_ADDED_TABLES.contains(t)
                            && !V40_ADDED_TABLES.contains(t)
                    })
                    .all(|t| present.contains(*t))
            } else if version < 26 {
                // A v25 file lacks only v26's baseline record.
                EXPECTED_TABLES
                    .iter()
                    .filter(|t| {
                        !V26_ADDED_TABLES.contains(t)
                            && !V27_ADDED_TABLES.contains(t)
                            && !V28_ADDED_TABLES.contains(t)
                            && !V29_ADDED_TABLES.contains(t)
                            && !V35_ADDED_TABLES.contains(t)
                            && !V36_ADDED_TABLES.contains(t)
                            && !V39_ADDED_TABLES.contains(t)
                            && !V40_ADDED_TABLES.contains(t)
                    })
                    .all(|t| present.contains(*t))
            } else if version < 27 {
                // A v26 file lacks only v35's pin-release table —
                // v27 reshapes `review_coverage` in place, no new
                // table (v28 reshapes, v29 indexes, v30–v32 add
                // columns, v33 reshapes, v34 is a row-level cleanup —
                // no new table either).
                EXPECTED_TABLES
                    .iter()
                    .filter(|t| {
                        !V27_ADDED_TABLES.contains(t)
                            && !V28_ADDED_TABLES.contains(t)
                            && !V29_ADDED_TABLES.contains(t)
                            && !V30_ADDED_TABLES.contains(t)
                            && !V31_ADDED_TABLES.contains(t)
                            && !V32_ADDED_TABLES.contains(t)
                            && !V33_ADDED_TABLES.contains(t)
                            && !V34_ADDED_TABLES.contains(t)
                            && !V35_ADDED_TABLES.contains(t)
                            && !V36_ADDED_TABLES.contains(t)
                            && !V39_ADDED_TABLES.contains(t)
                            && !V40_ADDED_TABLES.contains(t)
                    })
                    .all(|t| present.contains(*t))
            } else if version < 28 {
                // A v27 file lacks only v35's pin-release table —
                // v28 reshapes `verification_results` and
                // `verification_runs` in place and alters
                // `adopted_artifacts`, no new table; v29 adds
                // indexes, v30–v32 add columns, v33 reshapes
                // `change_bindings`, v34 is a row-level cleanup — no
                // new table.
                EXPECTED_TABLES
                    .iter()
                    .filter(|t| {
                        !V28_ADDED_TABLES.contains(t)
                            && !V29_ADDED_TABLES.contains(t)
                            && !V30_ADDED_TABLES.contains(t)
                            && !V31_ADDED_TABLES.contains(t)
                            && !V32_ADDED_TABLES.contains(t)
                            && !V33_ADDED_TABLES.contains(t)
                            && !V34_ADDED_TABLES.contains(t)
                            && !V35_ADDED_TABLES.contains(t)
                            && !V36_ADDED_TABLES.contains(t)
                            && !V39_ADDED_TABLES.contains(t)
                            && !V40_ADDED_TABLES.contains(t)
                    })
                    .all(|t| present.contains(*t))
            } else if version < 35 {
                // A v28–v34 file lacks v35's pin-release table and
                // v36's decision log — v29 adds the observation-read
                // indexes, v30–v32 add columns, v33 reshapes
                // `change_bindings`, and v34 is a row-level cleanup —
                // no new table.
                EXPECTED_TABLES
                    .iter()
                    .filter(|t| {
                        !V29_ADDED_TABLES.contains(t)
                            && !V30_ADDED_TABLES.contains(t)
                            && !V31_ADDED_TABLES.contains(t)
                            && !V32_ADDED_TABLES.contains(t)
                            && !V33_ADDED_TABLES.contains(t)
                            && !V34_ADDED_TABLES.contains(t)
                            && !V35_ADDED_TABLES.contains(t)
                            && !V36_ADDED_TABLES.contains(t)
                            && !V39_ADDED_TABLES.contains(t)
                            && !V40_ADDED_TABLES.contains(t)
                    })
                    .all(|t| present.contains(*t))
            } else if version < 36 {
                // A v35 file lacks v36's decision log, v39's
                // publication ledger, and v40's signal ledger — every
                // earlier addition, including v35's pin-release table,
                // must already be present (v37 and v38 add columns,
                // not tables).
                EXPECTED_TABLES
                    .iter()
                    .filter(|t| {
                        !V36_ADDED_TABLES.contains(t)
                            && !V39_ADDED_TABLES.contains(t)
                            && !V40_ADDED_TABLES.contains(t)
                    })
                    .all(|t| present.contains(*t))
            } else if version < 39 {
                // A v36–v38 file lacks v39's publication ledger and
                // v40's signal ledger.
                EXPECTED_TABLES
                    .iter()
                    .filter(|t| !V39_ADDED_TABLES.contains(t) && !V40_ADDED_TABLES.contains(t))
                    .all(|t| present.contains(*t))
            } else if version < 40 {
                // A v39 file lacks only v40's signal ledger.
                EXPECTED_TABLES
                    .iter()
                    .filter(|t| !V40_ADDED_TABLES.contains(t))
                    .all(|t| present.contains(*t))
            } else {
                // A v40+ file holds the full table set — v41 through
                // v44 add columns, not tables.
                EXPECTED_TABLES.iter().all(|t| present.contains(*t))
            };
            if !required_complete {
                return Err(StoreError::UnsupportedFormat {
                    detail: format!(
                        "store file claims the v{version} format but does \\
                         not hold the recognized schema"
                    ),
                });
            }
            // invocations.descendants, body_catalog.pin_state,
            // invocation_requests.adapter_binding,
            // work_usage.last_progress_basis,
            // recovery_intents.retirement_generation,
            // finding_occurrences.summary,
            // work_usage.merge_check_services,
            // invocation_requests.placement_binding,
            // artifact_handoffs.verification_placement,
            // works.change_binding, works.provenance,
            // executions.resume_note, invocation_requests.resume_note,
            // work_usage.last_dispatch_unix_seconds,
            // finding_occurrences.disposition,
            // work_usage.source_refresh_services,
            // work_usage.change_poll_services, work_usage.poll_enqueues,
            // work_usage.human_wait_open_since_unix_seconds,
            // work_usage.human_wait_seconds_at_first_dispatch,
            // executions.paused_waiting_reason, executions.stop_cause,
            // and the
            // pin-ledger reconstruction. A crash leaves the old stamp and the
            // migration reruns idempotently (CREATE IF NOT EXISTS; each
            // column check guards a partial ALTER; the ledger insert is
            // guarded by NOT EXISTS).
            let mut tx = conn.unchecked_transaction().map_err(internal)?;
            // v21's `review_arms` predates the producer-liveness gate
            // ledger shape (#310 ingest slice vs #311's gate record). A
            // table carrying the v21-only `host` column is moved aside
            // before the SCHEMA batch so SCHEMA recreates the current
            // shape plus its indexes; the rows are copied back below.
            // `review_arm_events` (the ingest-side per-event dedup log)
            // is retired outright — the arm row's `delivery` column is
            // the surviving dedup store.
            let has_legacy_arms: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('review_arms') \
                     WHERE name='host')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if has_legacy_arms {
                tx.execute_batch("ALTER TABLE review_arms RENAME TO review_arms_v21")
                    .map_err(internal)?;
            }
            // The pre-v27 `review_coverage` CHECK names the five
            // coverage classes; v27 adds `declined` (#694). SQLite
            // cannot widen a CHECK in place — a table stamped with
            // the narrow constraint moves aside before SCHEMA
            // recreates the current shape; the rows copy back below.
            let has_narrow_coverage: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master \
                     WHERE type='table' AND name='review_coverage' \
                     AND sql NOT LIKE '%''declined''%')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if has_narrow_coverage {
                tx.execute_batch("ALTER TABLE review_coverage RENAME TO review_coverage_v26")
                    .map_err(internal)?;
            }
            // The pre-v28 verification tables carry `REFERENCES
            // artifact_handoffs(artifact_id)` — a clause an adopted-head
            // subject can never satisfy (#664). SQLite cannot drop a
            // foreign key in place: a table stamped with the clause
            // moves aside before SCHEMA recreates the current shape;
            // the rows copy back below. The run table's index name
            // follows the renamed table, so it is dropped here — the
            // SCHEMA `CREATE INDEX IF NOT EXISTS` recreates it on the
            // new table instead of no-opping on the old one.
            let has_fenced_results: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master \
                     WHERE type='table' AND name='verification_results' \
                     AND sql LIKE '%REFERENCES artifact_handoffs%')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if has_fenced_results {
                tx.execute_batch(
                    "ALTER TABLE verification_results RENAME TO verification_results_v27",
                )
                .map_err(internal)?;
            }
            let has_fenced_runs: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master \
                     WHERE type='table' AND name='verification_runs' \
                     AND sql LIKE '%REFERENCES artifact_handoffs%')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if has_fenced_runs {
                tx.execute_batch(
                    "ALTER TABLE verification_runs RENAME TO verification_runs_v27; \
                     DROP INDEX IF EXISTS verification_runs_artifact",
                )
                .map_err(internal)?;
            }
            // The pre-v33 `change_bindings` CHECK names the two write
            // paths; v33 adds `cli_adopted` (#599). SQLite cannot widen
            // a CHECK in place — a table stamped with the narrow
            // constraint moves aside before SCHEMA recreates the
            // current shape; the rows copy back below. The work index
            // name follows the renamed table, so it is dropped here —
            // the SCHEMA `CREATE INDEX IF NOT EXISTS` recreates it on
            // the new table instead of no-opping on the old one.
            let has_narrow_bindings: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master \
                     WHERE type='table' AND name='change_bindings' \
                     AND sql NOT LIKE '%''cli_adopted''%')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if has_narrow_bindings {
                tx.execute_batch(
                    "ALTER TABLE change_bindings RENAME TO change_bindings_v32; \
                     DROP INDEX IF EXISTS change_bindings_work",
                )
                .map_err(internal)?;
            }
            tx.execute_batch("DROP TABLE IF EXISTS review_arm_events")
                .map_err(internal)?;
            tx.execute_batch(SCHEMA).map_err(internal)?;
            let has_descendants: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('invocations') \
                     WHERE name='descendants')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_descendants {
                tx.execute_batch(
                    "ALTER TABLE invocations ADD COLUMN descendants TEXT NOT NULL DEFAULT '[]'",
                )
                .map_err(internal)?;
            }
            let has_pin_state: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('body_catalog') \
                     WHERE name='pin_state')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_pin_state {
                tx.execute_batch(
                    "ALTER TABLE body_catalog ADD COLUMN pin_state TEXT NOT NULL \
                     DEFAULT 'none' CHECK (pin_state IN \
                     ('none', 'active', 'paused', 'recovering', 'unknown-effect'))",
                )
                .map_err(internal)?;
            }
            // Existing protected rows were expressed as the bare boolean;
            // materialize them as the catalogue's `active` pin state.
            tx.execute(
                "UPDATE body_catalog SET pin_state='active' \
                 WHERE pinned=1 AND pin_state='none'",
                [],
            )
            .map_err(internal)?;
            let has_adapter_binding: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('invocation_requests') \
                     WHERE name='adapter_binding')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_adapter_binding {
                tx.execute_batch("ALTER TABLE invocation_requests ADD COLUMN adapter_binding TEXT")
                    .map_err(internal)?;
            }
            let has_progress_basis: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('work_usage') \
                     WHERE name='last_progress_basis')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_progress_basis {
                tx.execute_batch("ALTER TABLE work_usage ADD COLUMN last_progress_basis TEXT")
                    .map_err(internal)?;
            }
            let has_retirement_generation: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('recovery_intents') \
                     WHERE name='retirement_generation')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_retirement_generation {
                tx.execute_batch(
                    "ALTER TABLE recovery_intents ADD COLUMN retirement_generation INTEGER",
                )
                .map_err(internal)?;
            }
            let has_occurrence_summary: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('finding_occurrences') \
                     WHERE name='summary')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_occurrence_summary {
                tx.execute_batch("ALTER TABLE finding_occurrences ADD COLUMN summary TEXT")
                    .map_err(internal)?;
            }
            // v36: the producer decidability claim the auto-disposition
            // gate reads (#787) — absent on occurrences sealed before
            // the claim existed.
            let has_occurrence_disposition: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('finding_occurrences') \
                     WHERE name='disposition')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_occurrence_disposition {
                tx.execute_batch("ALTER TABLE finding_occurrences ADD COLUMN disposition TEXT")
                    .map_err(internal)?;
            }
            let has_merge_check_services: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('work_usage') \
                     WHERE name='merge_check_services')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_merge_check_services {
                tx.execute_batch("ALTER TABLE work_usage ADD COLUMN merge_check_services TEXT")
                    .map_err(internal)?;
            }
            let has_source_refresh_services: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('work_usage') \
                     WHERE name='source_refresh_services')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_source_refresh_services {
                tx.execute_batch("ALTER TABLE work_usage ADD COLUMN source_refresh_services TEXT")
                    .map_err(internal)?;
            }
            // v40 → v41: the fair change-poll queue's service cursor
            // and never-serviced arrival positions (#852).
            let has_change_poll_services: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('work_usage') \
                     WHERE name='change_poll_services')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_change_poll_services {
                tx.execute_batch("ALTER TABLE work_usage ADD COLUMN change_poll_services TEXT")
                    .map_err(internal)?;
            }
            let has_poll_enqueues: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('work_usage') \
                     WHERE name='poll_enqueues')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_poll_enqueues {
                tx.execute_batch("ALTER TABLE work_usage ADD COLUMN poll_enqueues TEXT")
                    .map_err(internal)?;
            }
            // v37 → v38: the typed cause recorded with a `fail` stop
            // intent (#816), carried through writer-stop settlement to
            // the terminal code. Rows written before the column existed
            // decode to NULL — their settle keeps `stopped`, the
            // unknown-provenance code, rather than inventing a cause.
            let has_stop_cause: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('executions') \
                     WHERE name='stop_cause')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_stop_cause {
                tx.execute_batch("ALTER TABLE executions ADD COLUMN stop_cause TEXT")
                    .map_err(internal)?;
            }
            // v42 → v43: the source-gate Waiting continuation (#892).
            // Rows written before the column existed decode to NULL —
            // no interrupted Waiting lane was recorded, exactly as
            // before the field existed.
            let has_paused_waiting_reason: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('executions') \
                     WHERE name='paused_waiting_reason')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_paused_waiting_reason {
                tx.execute_batch("ALTER TABLE executions ADD COLUMN paused_waiting_reason TEXT")
                    .map_err(internal)?;
            }
            // v43 → v44: the review-publication summary-body metadata
            // (#900). Existing rows written before the columns existed
            // decode to empty/default metadata; their already-rendered
            // bodies stay untouched.
            for (column, definition) in [
                (
                    "verdict_sha256",
                    "ALTER TABLE review_publications ADD COLUMN verdict_sha256 TEXT NOT NULL DEFAULT ''",
                ),
                (
                    "snapshot_id",
                    "ALTER TABLE review_publications ADD COLUMN snapshot_id TEXT NOT NULL DEFAULT ''",
                ),
                (
                    "snapshot_sha256",
                    "ALTER TABLE review_publications ADD COLUMN snapshot_sha256 TEXT NOT NULL DEFAULT ''",
                ),
                (
                    "category_counts",
                    "ALTER TABLE review_publications ADD COLUMN category_counts TEXT NOT NULL DEFAULT '[]'",
                ),
                (
                    "reconciled_counts",
                    "ALTER TABLE review_publications ADD COLUMN reconciled_counts TEXT NOT NULL DEFAULT '{}'",
                ),
            ] {
                let present: bool = tx
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('review_publications') \
                         WHERE name=?1)",
                        params![column],
                        |r| r.get(0),
                    )
                    .map_err(internal)?;
                if !present {
                    tx.execute_batch(definition).map_err(internal)?;
                }
            }
            // v44 → v45: the separate cumulative account for definite
            // no-effect failures of advisory/review-delivery host
            // effects (#911). Existing rows decode to 0 — no historical
            // failure is retroactively reclassified.
            let has_advisory_transport_retries: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('work_usage') \
                     WHERE name='advisory_transport_retries_used')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_advisory_transport_retries {
                tx.execute_batch(
                    "ALTER TABLE work_usage ADD COLUMN advisory_transport_retries_used INTEGER NOT NULL DEFAULT 0",
                )
                .map_err(internal)?;
            }
            // v45 → v46: the durable Work-level operator terminal intent
            // and its committed boundary sequence (#910). Existing
            // cancelled Works are backfilled from durable cancellation
            // evidence — a settled `cancelled` Execution or a nonterminal
            // stop still carrying `desired_action='cancel'` — so an
            // already-observed cancelled Work cannot be re-opened by a
            // later-created successor row. Rows without either stay NULL.
            let has_work_terminal_intent: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('works') \
                     WHERE name='terminal_intent')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_work_terminal_intent {
                tx.execute_batch("ALTER TABLE works ADD COLUMN terminal_intent TEXT")
                    .map_err(internal)?;
                tx.execute_batch(
                    "UPDATE works SET terminal_intent='cancelled' \
                     WHERE EXISTS (SELECT 1 FROM executions e \
                                   WHERE e.work_id = works.id \
                                     AND (e.state='cancelled' \
                                          OR (e.desired_action='cancel' \
                                              AND e.state NOT IN \
                                                  ('succeeded','failed','cancelled'))))",
                )
                .map_err(internal)?;
            }
            // The committed sequence that recorded the Work terminal
            // intent: pre-v46 cancelled Works have no recorded command
            // boundary, so pin it at the upgrade's last committed
            // sequence — historical arm drops retire and only fresh
            // post-upgrade drops stay actionable.
            let has_work_terminal_intent_seq: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('works') \
                     WHERE name='terminal_intent_seq')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_work_terminal_intent_seq {
                tx.execute_batch("ALTER TABLE works ADD COLUMN terminal_intent_seq INTEGER")
                    .map_err(internal)?;
            }
            tx.execute_batch(
                "UPDATE works SET terminal_intent_seq = \
                    (SELECT COALESCE(MAX(seq), 0) FROM event_log) \
                 WHERE terminal_intent='cancelled' AND terminal_intent_seq IS NULL",
            )
            .map_err(internal)?;
            // v46 → v47: the rendered inline review comments attached to
            // a review-verdict publication (#904). Rows written before
            // the column existed carry no inline comments; their summary
            // body already listed every finding and stays untouched.
            let has_inline_comments: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('review_publications') \
                     WHERE name='inline_comments')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_inline_comments {
                tx.execute_batch(
                    "ALTER TABLE review_publications ADD COLUMN inline_comments TEXT NOT NULL DEFAULT '[]'",
                )
                .map_err(internal)?;
            }
            // v47 → v48: the cross-round verified-fixed lifecycle plan
            // recorded on the verdict publication obligation (#936).
            // Rows written before the column existed decode to an empty
            // plan and keep their already-rendered body untouched.
            let has_publication_lifecycle: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('review_publications') \
                     WHERE name='lifecycle')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_publication_lifecycle {
                tx.execute_batch(
                    "ALTER TABLE review_publications ADD COLUMN lifecycle TEXT NOT NULL DEFAULT '{}'",
                )
                .map_err(internal)?;
            }
            let has_placement_binding: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('invocation_requests') \
                     WHERE name='placement_binding')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_placement_binding {
                tx.execute_batch(
                    "ALTER TABLE invocation_requests ADD COLUMN placement_binding TEXT",
                )
                .map_err(internal)?;
            }
            let has_handoff_verification_placement: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('artifact_handoffs') \
                     WHERE name='verification_placement')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_handoff_verification_placement {
                tx.execute_batch(
                    "ALTER TABLE artifact_handoffs ADD COLUMN verification_placement TEXT",
                )
                .map_err(internal)?;
            }
            let has_change_binding: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('works') \
                     WHERE name='change_binding')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_change_binding {
                tx.execute_batch("ALTER TABLE works ADD COLUMN change_binding TEXT")
                    .map_err(internal)?;
            }
            let has_work_provenance: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('works') \
                     WHERE name='provenance')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_work_provenance {
                tx.execute_batch(
                    "ALTER TABLE works ADD COLUMN provenance TEXT NOT NULL DEFAULT 'lane' \
                     CHECK (provenance IN ('lane','adopted'))",
                )
                .map_err(internal)?;
            }
            // v41 → v42: the open execution-less wait anchor (#831).
            // Rows written before the column existed decode to NULL —
            // the marker simply reads unset, exactly as before the
            // field existed: their dead span was never recorded, and
            // no retroactive correction is owed.
            let has_wait_baseline: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('work_usage') \
                     WHERE name='human_wait_seconds_at_first_dispatch')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_wait_baseline {
                tx.execute_batch(
                    "ALTER TABLE work_usage ADD COLUMN human_wait_seconds_at_first_dispatch INTEGER",
                )
                .map_err(internal)?;
            }
            let has_adopted_verification_placement: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('adopted_artifacts') \
                     WHERE name='verification_placement')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_adopted_verification_placement {
                tx.execute_batch(
                    "ALTER TABLE adopted_artifacts ADD COLUMN verification_placement TEXT",
                )
                .map_err(internal)?;
            }
            // v30 → v31: the operator resume-note channel (#704): the
            // note rides the Execution until the next Coding/Fix mint
            // moves it onto the request row — both nullable, both
            // absent on rows written before the columns existed.
            let has_execution_resume_note: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('executions') \
                     WHERE name='resume_note')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_execution_resume_note {
                tx.execute_batch("ALTER TABLE executions ADD COLUMN resume_note TEXT")
                    .map_err(internal)?;
            }
            let has_request_resume_note: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('invocation_requests') \
                     WHERE name='resume_note')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_request_resume_note {
                tx.execute_batch("ALTER TABLE invocation_requests ADD COLUMN resume_note TEXT")
                    .map_err(internal)?;
            }
            // v29 (#733): the reconcile cursor's `settled` flag — a
            // terminal-adopted request's operation ledger is never
            // re-read by a later pass.
            let has_reconcile_settled: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('executor_reconcile') \
                     WHERE name='settled')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_reconcile_settled {
                tx.execute_batch(
                    "ALTER TABLE executor_reconcile ADD COLUMN settled \
                     INTEGER NOT NULL DEFAULT 0",
                )
                .map_err(internal)?;
            }
            // A pre-ledger store recorded protection as the bare
            // `pinned` boolean. Reconstruct the ledger row under the
            // unnamed `registered` dependency so the materialized flag
            // and the row set agree, and so clearing an unrelated
            // dependency can never silently un-protect the body.
            tx.execute(
                "INSERT INTO body_pins (body_id, dependency) \
                 SELECT body_id, 'registered' FROM body_catalog AS c \
                 WHERE c.pinned = 1 \
                   AND NOT EXISTS (SELECT 1 FROM body_pins AS p \
                                   WHERE p.body_id = c.body_id)",
                [],
            )
            .map_err(internal)?;
            // v21 → v25 arm-ledger carryover: port the v21 rows into the
            // reshaped `review_arms` (renamed aside before SCHEMA ran).
            // v21 stored the change identity split across `host` +
            // `repository` columns and the heads as bare object strings;
            // the v25 row carries the `RepositoryRef` and
            // `CommitRevision`s as JSON, so the old columns are decoded
            // here and re-encoded through the same helpers the codec
            // uses. `author` narrows from the JSON `HostActorRef` to the
            // actor id string the v25 record keeps; `delivery` is the
            // same `DeliveryId` JSON on both sides and passes through.
            // Gate-only columns (`source_branch`, `target_branch`,
            // `base`, `target_revision`, `bound_*`, `deferred_since`,
            // `armed_*`) have no v21 source and stay NULL — a
            // `pending`/`deferred` arm the gate next evaluates simply
            // binds through the ordinary `change_binding` path.
            let has_arms_v21: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master \
                     WHERE type='table' AND name='review_arms_v21')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if has_arms_v21 {
                let mut stmt = tx
                    .prepare(
                        "SELECT arm_id, host, repository, change_request, event_head, \
                         resolved_head, source, author, delivery, state, hold_reason, \
                         state_reason, revisit_count, revisit_due_unix_seconds, \
                         emitted_at, last_event_unix_seconds, recorded_seq, armed_seq \
                         FROM review_arms_v21",
                    )
                    .map_err(internal)?;
                let rows = stmt
                    .query_map([], |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                            r.get::<_, String>(3)?,
                            r.get::<_, String>(4)?,
                            r.get::<_, Option<String>>(5)?,
                            r.get::<_, String>(6)?,
                            r.get::<_, Option<String>>(7)?,
                            r.get::<_, Option<String>>(8)?,
                            r.get::<_, String>(9)?,
                            r.get::<_, Option<String>>(10)?,
                            r.get::<_, Option<String>>(11)?,
                            r.get::<_, i64>(12)?,
                            r.get::<_, Option<i64>>(13)?,
                            r.get::<_, i64>(14)?,
                            r.get::<_, i64>(15)?,
                            r.get::<_, i64>(16)?,
                            r.get::<_, Option<i64>>(17)?,
                        ))
                    })
                    .map_err(internal)?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(internal)?;
                drop(stmt);
                for (
                    arm_id,
                    host,
                    repository_id,
                    change_request,
                    event_head,
                    resolved_head,
                    source,
                    author,
                    delivery,
                    state,
                    hold_reason,
                    state_reason,
                    revisit_count,
                    revisit_due,
                    emitted_at,
                    last_event,
                    recorded_seq,
                    armed_seq,
                ) in rows
                {
                    let canonical = canonical_host_instance(&host);
                    let repository = RepositoryRef::new(
                        HostInstanceId::trusted(if canonical.is_empty() {
                            host
                        } else {
                            canonical
                        }),
                        RepositoryId::trusted(repository_id),
                    );
                    let author = author
                        .as_deref()
                        .and_then(|s| serde_json::from_str::<HostActorRef>(s).ok())
                        .map(|a| a.actor.as_str().to_string());
                    tx.execute(
                        "INSERT INTO review_arms (arm_id, repository, change_request, \
                         event_head, resolved_head, source, author, delivery, \
                         emitted_at_unix_seconds, state, hold_reason, revisit_count, \
                         next_revisit_unix_seconds, last_head_update_unix_seconds, \
                         recorded_seq, armed_seq, closed_reason) \
                         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,\
                         ?15,?16,?17)",
                        params![
                            arm_id,
                            json(&repository)?,
                            change_request,
                            json(&CommitRevision {
                                repository: repository.clone(),
                                object: event_head,
                            })?,
                            resolved_head
                                .map(|object| {
                                    json(&CommitRevision {
                                        repository: repository.clone(),
                                        object,
                                    })
                                })
                                .transpose()?,
                            source,
                            author,
                            delivery,
                            emitted_at,
                            state,
                            hold_reason,
                            revisit_count,
                            revisit_due,
                            last_event,
                            recorded_seq,
                            armed_seq,
                            state_reason,
                        ],
                    )
                    .map_err(internal)?;
                }
                tx.execute_batch("DROP TABLE review_arms_v21")
                    .map_err(internal)?;
            }
            // v29 → v30: the durable per-Execution pause accumulation
            // the active-time runtime bound subtracts (#710). Existing
            // rows decode to zero closed paused time — spans that
            // closed before the field existed are never recovered, so
            // elapsed history measures the full wall clock, the
            // conservative side. A row still paused at migration keeps
            // its open `paused_since` span excluded: the derived bound
            // slides with the still-open span only, so such a row is
            // revived on resume rather than settled for time the
            // ledger never recorded.
            let has_paused_seconds_total: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('executions') \
                     WHERE name='paused_seconds_total')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_paused_seconds_total {
                tx.execute_batch(
                    "ALTER TABLE executions ADD COLUMN paused_seconds_total INTEGER NOT NULL DEFAULT 0",
                )
                .map_err(internal)?;
            }
            // v31 → v32: the durable latest-dispatch stamp the
            // no-progress clock re-anchors at (#748). Rows written
            // before the column existed decode to NULL — the
            // derivation then anchors exactly as it did before the
            // field existed, the conservative side: a stale progress
            // commit keeps firing `no_progress` until the Work's next
            // admission re-anchors it.
            let has_last_dispatch: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('work_usage') \
                     WHERE name='last_dispatch_unix_seconds')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_last_dispatch {
                tx.execute_batch(
                    "ALTER TABLE work_usage ADD COLUMN last_dispatch_unix_seconds INTEGER",
                )
                .map_err(internal)?;
            }
            // v26 → v27 coverage carryover: port the rows the narrow
            // CHECK table held into the widened `review_coverage`
            // (renamed aside before SCHEMA ran). OR IGNORE keeps a
            // crash mid-copy restartable — a partial port leaves both
            // tables and the stamp unset, so the rerun re-copies.
            let has_coverage_v26: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master \
                     WHERE type='table' AND name='review_coverage_v26')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if has_coverage_v26 {
                tx.execute_batch(
                    "INSERT OR IGNORE INTO review_coverage \
                     (repository, change_request, \"change\", head, class, decision, \
                     work_id, arm_id, observed_unix_seconds, recorded_seq) \
                     SELECT repository, change_request, \"change\", head, class, \
                     decision, work_id, arm_id, observed_unix_seconds, recorded_seq \
                     FROM review_coverage_v26; \
                     DROP TABLE review_coverage_v26",
                )
                .map_err(internal)?;
            }
            // v27 → v28 verification-subject carryover (#664): port
            // the rows the `REFERENCES artifact_handoffs` tables held
            // into the reshaped tables (renamed aside before SCHEMA
            // ran). OR IGNORE keeps a crash mid-copy restartable —
            // a partial port leaves both tables and the stamp unset,
            // so the rerun re-copies.
            let has_results_v27: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master \
                     WHERE type='table' AND name='verification_results_v27')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if has_results_v27 {
                tx.execute_batch(
                    "INSERT OR IGNORE INTO verification_results \
                     (id, artifact_id, requirement, argv, produced, \
                     environment_digest, result, output, recorded_seq) \
                     SELECT id, artifact_id, requirement, argv, produced, \
                     environment_digest, result, output, recorded_seq \
                     FROM verification_results_v27; \
                     DROP TABLE verification_results_v27",
                )
                .map_err(internal)?;
            }
            let has_runs_v27: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master \
                     WHERE type='table' AND name='verification_runs_v27')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if has_runs_v27 {
                tx.execute_batch(
                    "INSERT OR IGNORE INTO verification_runs \
                     (verification_id, artifact_id, endpoint_id, \
                     bound_incarnation_id, endpoint_identity_digest, \
                     protocol_version, capabilities_digest, \
                     launch_config_digest, request_digest, \
                     deadline_unix_seconds, phase, stop_intent, \
                     collection_body, collection_digest, detail, updated_seq) \
                     SELECT verification_id, artifact_id, endpoint_id, \
                     bound_incarnation_id, endpoint_identity_digest, \
                     protocol_version, capabilities_digest, \
                     launch_config_digest, request_digest, \
                     deadline_unix_seconds, phase, stop_intent, \
                     collection_body, collection_digest, detail, updated_seq \
                     FROM verification_runs_v27; \
                     DROP TABLE verification_runs_v27",
                )
                .map_err(internal)?;
            }
            // v32 → v33 binding carryover (#599): port the rows the
            // narrow-CHECK `change_bindings` held into the widened
            // table (renamed aside before SCHEMA ran). OR IGNORE keeps
            // a crash mid-copy restartable — a partial port leaves
            // both tables and the stamp unset, so the rerun re-copies.
            let has_bindings_v32: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master \
                     WHERE type='table' AND name='change_bindings_v32')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if has_bindings_v32 {
                tx.execute_batch(
                    "INSERT OR IGNORE INTO change_bindings \
                     (repository, change_request, work_id, target_branch, \
                     base, target_revision, provenance, recorded_seq) \
                     SELECT repository, change_request, work_id, target_branch, \
                     base, target_revision, provenance, recorded_seq \
                     FROM change_bindings_v32; \
                     DROP TABLE change_bindings_v32",
                )
                .map_err(internal)?;
            }
            // v33 → v34 (#326): release parked live-marker conflict
            // refusals. Before `CommandDecision::Rejected.transient`
            // existed, a live issue-claim or live change-binding
            // `ineligible` rejection was persisted like any durable
            // decision and would replay the superseded exclusion
            // marker verbatim forever — the same stale marker
            // `live_issue_claim` or the adopt binding check releases
            // at the admission gates, parked in the command ledger.
            // The produced evidence strings are the discriminator
            // from fact-based `ineligible` rejections, which keep
            // their durable record. Each linked candidate repairs to
            // `capacity_deferred` — the honest status for a refusal
            // that was never a decision about the proposal's facts —
            // before its ledger row deletes (the row's `command_id`
            // is a foreign key target, so the link drops first).
            let mut parked_commands: Vec<String> = Vec::new();
            {
                let mut stmt = tx
                    .prepare("SELECT command_id, decision FROM commands")
                    .map_err(internal)?;
                let rows = stmt
                    .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
                    .map_err(internal)?;
                for row in rows {
                    let (command_id, blob) = row.map_err(internal)?;
                    if let Ok(CommandDecision::Rejected {
                        reason: RejectionCode::Ineligible,
                        transient: false,
                        evidence,
                        ..
                    }) = serde_json::from_str::<CommandDecision>(&blob)
                        && evidence.iter().any(|e| {
                            (e.starts_with("issue ")
                                && (e.contains(" already claimed by ")
                                    || e.contains(" now owned by ")))
                                || (e.starts_with("change request ")
                                    && e.contains(" already bound to "))
                        })
                    {
                        parked_commands.push(command_id);
                    }
                }
            }
            for command_id in &parked_commands {
                tx.execute(
                    "UPDATE intake_candidates SET status='capacity_deferred', \
                     command_id=NULL, work_id=NULL, committed_seq=NULL \
                     WHERE command_id=?1",
                    params![command_id],
                )
                .map_err(internal)?;
                tx.execute(
                    "DELETE FROM commands WHERE command_id=?1",
                    params![command_id],
                )
                .map_err(internal)?;
            }
            // v41 → v42: the open execution-less wait anchor (#831).
            // The column + backfill sit at the end of the upgrade
            // block: the predicate reads `review_arms` and
            // `change_bindings` through their CURRENT names, and both
            // are populated by the copy-backs above (review_arms_v21,
            // change_bindings_v32) — before them the tables exist but
            // hold nothing for stores upgraded from pre-v25/pre-v33
            // formats, and open arms would be invisible to the
            // predicate. `works.change_binding` is likewise only
            // present once the v23 ALTER above has run.
            let has_open_wait: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('work_usage') \
                     WHERE name='human_wait_open_since_unix_seconds')",
                    [],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !has_open_wait {
                tx.execute_batch(
                    "ALTER TABLE work_usage ADD COLUMN human_wait_open_since_unix_seconds INTEGER",
                )
                .map_err(internal)?;
                // The forward-looking half: a Work already holding no
                // nonterminal Execution — and no open arm able to mint
                // one — is mid-wait on a human Command right now, so
                // the marker anchors at the upgrade instant rather
                // than letting the pre-existing drain continue. The
                // span before it stays unrecorded — no retroactive
                // correction. The predicate is the runtime's own
                // `execution_less_wait_opens` evaluated over this
                // transaction's reads — a SQL mirror drifts each time
                // a staleness rule lands (the live-binding currency
                // rules of #831 had already left it holding stale
                // linkage as proof of work).
                let view = Tx { tx };
                // One anchor instant for every row the backfill opens —
                // the marker anchors at the upgrade instant.
                let anchor: i64 = view
                    .tx
                    .query_row("SELECT CAST(strftime('%s','now') AS INTEGER)", [], |r| {
                        r.get(0)
                    })
                    .map_err(internal)?;
                let mut work_ids: Vec<String> = Vec::new();
                {
                    // Pre-filter to genuinely dead Works — the
                    // predicate's first check rejects nonterminal
                    // Executions anyway, so the cheap NOT EXISTS keeps
                    // live Works out of the per-work evaluation.
                    let mut stmt = view
                        .tx
                        .prepare(
                            "SELECT work_id FROM work_usage \
                             WHERE human_wait_open_since_unix_seconds IS NULL \
                             AND NOT EXISTS ( \
                                 SELECT 1 FROM executions e \
                                 WHERE e.work_id = work_usage.work_id \
                                 AND e.state NOT IN ('succeeded','failed','cancelled'))",
                        )
                        .map_err(internal)?;
                    let rows = stmt
                        .query_map([], |r| r.get::<_, String>(0))
                        .map_err(internal)?;
                    for row in rows {
                        work_ids.push(row.map_err(internal)?);
                    }
                }
                for work_id in work_ids {
                    // A Work whose linkage data the predicate cannot
                    // read keeps its marker off — the conservative
                    // direction for the spend bound, and it must never
                    // block the upgrade for every other Work (#831).
                    if matches!(
                        workloop_core::work::execution_less_wait_opens(
                            &view,
                            &WorkId(work_id.clone()),
                            None,
                        ),
                        Ok(true)
                    ) {
                        view.tx
                            .execute(
                                "UPDATE work_usage \
                                 SET human_wait_open_since_unix_seconds = ?2 \
                                 WHERE work_id=?1 \
                                 AND human_wait_open_since_unix_seconds IS NULL",
                                params![work_id, anchor],
                            )
                            .map_err(internal)?;
                    }
                }
                tx = view.tx;
            }
            tx.pragma_update(None, "user_version", FORMAT_VERSION)
                .map_err(internal)?;
            tx.commit().map_err(internal)?;
        }
        if !bootstrapping {
            let present = table_set(&conn)?;
            if !EXPECTED_TABLES.iter().all(|t| present.contains(*t)) {
                return Err(StoreError::UnsupportedFormat {
                    detail: "store file claims the current format but does \
                             not hold the recognized schema"
                        .into(),
                });
            }
        }
        // journal_mode cannot change inside a transaction, so it is set
        // here — only for a file the gate accepted.
        conn.execute_batch("PRAGMA journal_mode=WAL;")
            .map_err(internal)?;
        if bootstrapping {
            // Bootstrap is one transaction: schema, format version, and
            // the store_meta row land together or not at all, so a crash
            // can never leave a table-bearing version-0 file (refused as
            // a legacy archive on next open) or a stamped store without a
            // store_id. The gate above runs before this transaction, so a
            // second first-opener can have passed it too; begin IMMEDIATE
            // to take the writer lock before touching the file. Re-read the
            // stamp under that lock: if a winner committed while this
            // connection waited, reopen through the ordinary gate so an
            // older winner is upgraded and a foreign one is refused rather
            // than overwriting its commit.
            let tx = rusqlite::Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)
                .map_err(internal)?;
            let stamped: i64 = tx
                .query_row("PRAGMA user_version", [], |r| r.get(0))
                .map_err(internal)?;
            if stamped != 0 {
                tx.rollback().map_err(internal)?;
                return Self::init(conn, capacity, busy_timeout);
            }
            tx.execute_batch(SCHEMA).map_err(internal)?;
            tx.pragma_update(None, "user_version", FORMAT_VERSION)
                .map_err(internal)?;
            // The insert is still OR IGNORE: a duplicate store_id must never
            // surface as a bootstrap failure.
            tx.execute(
                "INSERT OR IGNORE INTO store_meta (key, value) VALUES ('store_id', ?1)",
                params![new_id("store")],
            )
            .map_err(internal)?;
            tx.commit().map_err(internal)?;
        }
        migrate_adopted_artifact_sequences(&conn)?;
        migrate_verification_run_queue_seq(&conn)?;
        // The evidence epoch is a durable per-file identity: minted
        // once, never touched by additive migrations, and carried by
        // the file itself so tokens from another store generation
        // mismatch rather than silently continuing a diverged history.
        conn.execute(
            "INSERT OR IGNORE INTO store_meta (key, value) VALUES ('history_epoch', ?1)",
            params![new_id("epoch")],
        )
        .map_err(internal)?;
        // Seed the fixed slot rows once; claiming is an UPDATE inside the
        // caller's transaction. The configured capacity is the effective
        // limit, recorded here so a later open with a smaller value
        // shrinks admission: free rows beyond it are trimmed, rows still
        // held are honored until released but can never be re-claimed —
        // the claim picks only `slot_id < configured_capacity`.
        for slot in 0..capacity {
            conn.execute(
                "INSERT OR IGNORE INTO capacity_slots (slot_id) VALUES (?1)",
                params![i64::from(slot)],
            )
            .map_err(internal)?;
        }
        conn.execute(
            "INSERT OR REPLACE INTO store_meta (key, value) \
             VALUES ('configured_capacity', ?1)",
            params![capacity.to_string()],
        )
        .map_err(internal)?;
        conn.execute(
            "DELETE FROM capacity_slots \
             WHERE slot_id >= ?1 AND execution_id IS NULL",
            params![i64::from(capacity)],
        )
        .map_err(internal)?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    /// Claim the installation's single-flight run lease. Acquisition is
    /// one immediate transaction, so contenders serialize on the writer
    /// lock and at most one driver can hold the row. A recorded owner is
    /// displaced only when the supplied inspection proves it gone; a
    /// live owner is refused and an uninspectable owner fails closed —
    /// lock contention and restart can never create two drivers.
    pub fn acquire_run_lease(
        &self,
        owner: &RunLeaseOwner,
        inspect: impl Fn(&ProcessIdentity) -> ProcessEvidence,
        now_unix_seconds: i64,
    ) -> Result<RunLeaseGrant, RunLeaseError> {
        self.acquire_lease(owner, inspect, now_unix_seconds, "default")
    }

    /// The loop-independent installation maintenance lease for explicit
    /// tooling (cleanup, sweep-style passes). A second maintenance
    /// writer is refused with `lock.held`; the loop's driver lease is
    /// unaffected and vice versa.
    pub fn acquire_maintenance_lease(
        &self,
        owner: &RunLeaseOwner,
        inspect: impl Fn(&ProcessIdentity) -> ProcessEvidence,
        now_unix_seconds: i64,
    ) -> Result<RunLeaseGrant, RunLeaseError> {
        self.acquire_lease(owner, inspect, now_unix_seconds, "maintenance")
    }

    fn acquire_lease(
        &self,
        owner: &RunLeaseOwner,
        inspect: impl Fn(&ProcessIdentity) -> ProcessEvidence,
        now_unix_seconds: i64,
        lease_key: &str,
    ) -> Result<RunLeaseGrant, RunLeaseError> {
        let _acquire_gate = LEASE_ACQUIRE_GATE.lock().map_err(|_| {
            RunLeaseError::Store(StoreError::Internal {
                detail: "lease acquire gate poisoned".into(),
            })
        })?;
        let mut guard = self.conn.lock().map_err(|_| {
            RunLeaseError::Store(StoreError::Internal {
                detail: "store lock poisoned".into(),
            })
        })?;
        let tx = guard
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|e| RunLeaseError::Store(internal(e)))?;
        let existing: Option<(i32, String, String)> = tx
            .query_row(
                "SELECT owner_pid, owner_started_at, owner_nonce \
                 FROM run_lease WHERE lease_key=?1",
                params![lease_key],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .map_err(|e| RunLeaseError::Store(map_err(e)))?;
        let mut renewed = false;
        let grant = match existing {
            None => {
                insert_lease(&tx, owner, now_unix_seconds, lease_key)
                    .map_err(RunLeaseError::Store)?;
                RunLeaseGrant::Acquired
            }
            Some((pid, _started_at, nonce)) if nonce == owner.nonce && pid == owner.pid => {
                // The same holder re-entering (a repeated pass of one
                // driver): refresh the acquisition stamp, keep ownership.
                // The nonce is renewed, not registered — this grant
                // already counted its presence when it was granted.
                renewed = true;
                tx.execute(
                    "UPDATE run_lease SET acquired_unix_seconds=?1 \
                     WHERE lease_key=?2",
                    params![now_unix_seconds, lease_key],
                )
                .map_err(|e| RunLeaseError::Store(map_err(e)))?;
                RunLeaseGrant::Acquired
            }
            Some((pid, started_at, nonce)) => {
                let dead_guard_here =
                    pid == owner.pid && started_at == owner.started_at && !is_live_nonce(&nonce);
                if dead_guard_here {
                    // The recorded owner is this very process but its
                    // nonce is held by no live guard here: the guard
                    // was dropped while its release write failed.
                    // Reclaiming cannot create concurrency — a live
                    // same-process holder keeps its nonce registered
                    // and reads `Alive` below instead.
                    tx.execute(
                        "UPDATE run_lease SET owner_pid=?1, \
                         owner_started_at=?2, owner_nonce=?3, \
                         acquired_unix_seconds=?4 \
                         WHERE lease_key=?5",
                        params![
                            owner.pid,
                            owner.started_at,
                            owner.nonce,
                            now_unix_seconds,
                            lease_key
                        ],
                    )
                    .map_err(|e| RunLeaseError::Store(map_err(e)))?;
                    RunLeaseGrant::Reclaimed { previous_pid: pid }
                } else {
                    let evidence = inspect(&ProcessIdentity {
                        pid,
                        started_at,
                        pgid: None,
                    });
                    match evidence {
                        ProcessEvidence::Alive { .. } => {
                            return Err(RunLeaseError::Held { owner_pid: pid });
                        }
                        ProcessEvidence::Stopped { .. } => {
                            // The recorded driver is provably gone (or its
                            // pid was reused under a different start time):
                            // its lease is reclaimable, never concurrent.
                            tx.execute(
                                "UPDATE run_lease SET owner_pid=?1, \
                             owner_started_at=?2, owner_nonce=?3, \
                             acquired_unix_seconds=?4 \
                             WHERE lease_key=?5",
                                params![
                                    owner.pid,
                                    owner.started_at,
                                    owner.nonce,
                                    now_unix_seconds,
                                    lease_key
                                ],
                            )
                            .map_err(|e| RunLeaseError::Store(map_err(e)))?;
                            RunLeaseGrant::Reclaimed { previous_pid: pid }
                        }
                        ProcessEvidence::Unknown { reason } => {
                            return Err(RunLeaseError::Unavailable { reason });
                        }
                    }
                }
            }
        };
        tx.commit().map_err(|e| RunLeaseError::Store(internal(e)))?;
        if renewed {
            renew_live_nonce(&owner.nonce);
        } else {
            register_live_nonce(&owner.nonce);
        }
        Ok(grant)
    }

    /// Release only this owner's maintenance lease.
    pub fn release_maintenance_lease(&self, owner: &RunLeaseOwner) -> Result<(), StoreError> {
        self.release_lease(owner, "maintenance")
    }

    /// Release only this owner's lease. A stale holder's release can
    /// never clear a lease that was reclaimed by another driver.
    pub fn release_run_lease(&self, owner: &RunLeaseOwner) -> Result<(), StoreError> {
        self.release_lease(owner, "default")
    }

    /// Claim the installation-wide intake invocation lease
    /// (`docs/intake-identity-storage.md`): at most one automatic or
    /// manual intake owner at a time. Same reclaim semantics as the
    /// run lease — a recorded owner is displaced only on proof it is
    /// gone; a live owner yields `Held`, an uninspectable one
    /// `Unavailable`.
    pub fn acquire_intake_lease(
        &self,
        owner: &RunLeaseOwner,
        inspect: impl Fn(&ProcessIdentity) -> ProcessEvidence,
        now_unix_seconds: i64,
    ) -> Result<RunLeaseGrant, RunLeaseError> {
        self.acquire_lease(owner, inspect, now_unix_seconds, "intake")
    }

    /// Release only this owner's intake lease. A stale holder's release
    /// can never clear a lease reclaimed by another invocation.
    pub fn release_intake_lease(&self, owner: &RunLeaseOwner) -> Result<(), StoreError> {
        self.release_lease(owner, "intake")
    }

    fn release_lease(&self, owner: &RunLeaseOwner, lease_key: &str) -> Result<(), StoreError> {
        // The guard is dead once release runs, whatever the write's
        // outcome: forgetting the nonce first means a failed delete
        // leaves a reclaimable row instead of a same-process wedge.
        forget_live_nonce(&owner.nonce);
        let mut guard = self.conn.lock().map_err(|_| StoreError::Internal {
            detail: "store lock poisoned".into(),
        })?;
        let tx = guard
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(internal)?;
        tx.execute(
            "DELETE FROM run_lease WHERE lease_key=?3 \
             AND owner_nonce=?1 AND owner_pid=?2",
            params![owner.nonce, owner.pid, lease_key],
        )
        .map_err(map_err)?;
        tx.commit().map_err(internal)?;
        Ok(())
    }

    /// How many events of one kind the audit log holds — used to verify
    /// durable per-pass records (e.g. `tick_report`) after a run.
    pub fn count_events(&self, kind: &str) -> Result<usize, StoreError> {
        let guard = self.conn.lock().map_err(|_| StoreError::Internal {
            detail: "store lock poisoned".into(),
        })?;
        let n: i64 = guard
            .query_row(
                "SELECT COUNT(*) FROM event_log WHERE kind=?1",
                params![kind],
                |r| r.get(0),
            )
            .map_err(map_err)?;
        Ok(n as usize)
    }

    /// The audit-log payloads for one kind, in sequence order — used to
    /// inspect durable per-pass records (e.g. `tick_report`) after a run.
    pub fn events(&self, kind: &str) -> Result<Vec<String>, StoreError> {
        let guard = self.conn.lock().map_err(|_| StoreError::Internal {
            detail: "store lock poisoned".into(),
        })?;
        let mut stmt = guard
            .prepare("SELECT payload FROM event_log WHERE kind=?1 ORDER BY seq")
            .map_err(map_err)?;
        stmt.query_map(params![kind], |r| r.get(0))
            .map_err(map_err)?
            .collect::<Result<Vec<String>, _>>()
            .map_err(map_err)
    }

    /// The `limit` newest audit-log payloads for one kind, newest first —
    /// the bounded tail a restart reads to re-derive per-pass scheduling
    /// state without scanning the whole log.
    pub fn recent_events(&self, kind: &str, limit: usize) -> Result<Vec<String>, StoreError> {
        let guard = self.conn.lock().map_err(|_| StoreError::Internal {
            detail: "store lock poisoned".into(),
        })?;
        let mut stmt = guard
            .prepare(
                "SELECT payload FROM event_log WHERE kind=?1 \
                 ORDER BY seq DESC LIMIT ?2",
            )
            .map_err(map_err)?;
        stmt.query_map(params![kind, limit as i64], |r| r.get(0))
            .map_err(map_err)?
            .collect::<Result<Vec<String>, _>>()
            .map_err(map_err)
    }

    /// Append one non-effect event to the audit log (e.g. a durable tick
    /// report). Returns the assigned sequence.
    pub fn append_event(
        &self,
        kind: &str,
        payload_json: &str,
    ) -> Result<EventSequence, StoreError> {
        let mut guard = self.conn.lock().map_err(|_| StoreError::Internal {
            detail: "store lock poisoned".into(),
        })?;
        let tx = guard
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(internal)?;
        tx.execute(
            "INSERT INTO event_log (kind, payload) VALUES (?1, ?2)",
            params![kind, payload_json],
        )
        .map_err(map_err)?;
        let seq = tx.last_insert_rowid();
        tx.commit().map_err(internal)?;
        Ok(seq)
    }
}

fn insert_lease(
    tx: &rusqlite::Transaction<'_>,
    owner: &RunLeaseOwner,
    now_unix_seconds: i64,
    lease_key: &str,
) -> Result<(), StoreError> {
    tx.execute(
        "INSERT INTO run_lease (lease_key, owner_pid, owner_started_at, \
         owner_nonce, acquired_unix_seconds) VALUES (?5, ?1, ?2, ?3, ?4)",
        params![
            owner.pid,
            owner.started_at,
            owner.nonce,
            now_unix_seconds,
            lease_key
        ],
    )
    .map_err(map_err)?;
    Ok(())
}

pub(crate) fn internal(e: impl std::fmt::Display) -> StoreError {
    StoreError::Internal {
        detail: e.to_string(),
    }
}

/// Map a rusqlite failure to the store's conflict vocabulary.
pub(crate) fn map_err(e: rusqlite::Error) -> StoreError {
    match e {
        rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error {
                code: rusqlite::ErrorCode::ConstraintViolation,
                ..
            },
            Some(msg),
        ) => StoreError::ConstraintConflict { detail: msg },
        other => internal(other),
    }
}

fn json<T: serde::Serialize>(v: &T) -> Result<String, StoreError> {
    serde_json::to_string(v).map_err(internal)
}

fn opt_json<T: serde::Serialize>(v: &Option<T>) -> Result<Option<String>, StoreError> {
    v.as_ref().map(json).transpose()
}

/// Unit-variant enums are stored as their plain serde tag (`queued`, not
/// `"queued"`) so SQL constraints and partial indexes match on text.
fn tag<T: serde::Serialize>(v: &T) -> String {
    match serde_json::to_value(v) {
        Ok(serde_json::Value::String(s)) => s,
        _ => panic!("expected a string-tagged enum"),
    }
}

fn untag<T: serde::de::DeserializeOwned>(s: &str) -> Result<T, rusqlite::Error> {
    serde_json::from_value(serde_json::Value::String(s.to_string())).map_err(conv)
}

fn opt_untag<T: serde::de::DeserializeOwned>(
    s: Option<String>,
) -> Result<Option<T>, rusqlite::Error> {
    s.map(|v| untag(&v)).transpose()
}

/// Row-closure error conversion: inside `query_row`/`query_map` callbacks the
/// error type is `rusqlite::Error`, so `StoreError` helpers map through this.
fn conv(e: impl std::fmt::Display) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(RowConv(e.to_string())))
}

fn de_row<T: serde::de::DeserializeOwned>(s: &str) -> Result<T, rusqlite::Error> {
    serde_json::from_str(s).map_err(conv)
}

fn opt_de_row<T: serde::de::DeserializeOwned>(
    s: Option<String>,
) -> Result<Option<T>, rusqlite::Error> {
    s.map(|v| de_row(&v)).transpose()
}

/// A stored command's idempotency key belongs to `replay_key` when it
/// is that key itself or its idempotency-conflict key
/// (`<replay_key>#<digest>`), where the suffix is exactly that
/// command's own payload digest — the form `handle_command` derives
/// from the same origin/actor/key payload. A key that merely shares
/// the prefix (an operator-chosen key, or a key whose selector itself
/// contains `#`) is not this identity and cannot back the candidate.
fn command_key_matches_replay(stored_key: &str, stored_digest: &str, replay_key: &str) -> bool {
    stored_key == replay_key
        || stored_key
            .strip_prefix(replay_key)
            .and_then(|suffix| suffix.strip_prefix('#'))
            .is_some_and(|suffix| suffix == stored_digest)
}

/// The identity two spellings of one Issue share: the canonical host
/// instance replaces whatever endpoint spelling was persisted. Rows
/// written before host canonicalization carry the raw endpoint; every
/// claim and membership read compares this form so an upgraded store
/// still enforces one-Issue-one-claim.
fn canonical_issue(issue: &workloop_core::identity::IssueRef) -> workloop_core::identity::IssueRef {
    let mut issue = issue.clone();
    let canonical = canonical_host_instance(issue.repository.host.as_str());
    if !canonical.is_empty() {
        issue.repository.host = HostInstanceId::trusted(canonical);
    }
    issue
}

/// Issue identity key: repository + opaque issue id — never the display
/// number, which is presentational and must not participate in claims.
/// The key is computed over the canonical host instance; rows written
/// before canonicalization keep their original key and are matched by
/// the tolerant reads, not by this value.
fn issue_key(issue: &workloop_core::identity::IssueRef) -> String {
    let issue = canonical_issue(issue);
    json(&(issue.repository, issue.issue.as_str()))
        .unwrap_or_else(|_| unreachable!("issue key serializes"))
}

struct Tx<'t> {
    tx: rusqlite::Transaction<'t>,
}

impl SqliteStore {
    fn run<R>(
        &self,
        behavior: TransactionBehavior,
        f: impl FnOnce(&mut dyn TxView) -> Result<R, StoreError>,
    ) -> Result<R, StoreError> {
        let mut guard = self.conn.lock().map_err(|_| StoreError::Internal {
            detail: "store lock poisoned".into(),
        })?;
        let tx = guard
            .transaction_with_behavior(behavior)
            .map_err(internal)?;
        let mut view = Tx { tx };
        let result = f(&mut view);
        match result {
            Ok(r) => {
                view.tx.commit().map_err(internal)?;
                Ok(r)
            }
            Err(e) => {
                let _ = view.tx.rollback();
                Err(e)
            }
        }
    }
}

impl Store for SqliteStore {
    fn transact<R>(
        &self,
        f: impl FnOnce(&mut dyn TxView) -> Result<R, StoreError>,
    ) -> Result<R, StoreError> {
        self.run(TransactionBehavior::Immediate, f)
    }

    fn transact_deferred<R>(
        &self,
        f: impl FnOnce(&mut dyn TxView) -> Result<R, StoreError>,
    ) -> Result<R, StoreError> {
        self.run(TransactionBehavior::Deferred, f)
    }

    fn body_catalog(&self) -> &dyn workloop_core::store::BodyCatalog {
        self
    }
}

impl Tx<'_> {
    fn exec(&self, sql: &str, p: impl rusqlite::Params) -> Result<usize, StoreError> {
        self.tx.execute(sql, p).map_err(map_err)
    }

    fn query_opt<T>(
        &self,
        sql: &str,
        p: impl rusqlite::Params,
        f: impl FnOnce(&rusqlite::Row<'_>) -> Result<T, rusqlite::Error>,
    ) -> Result<Option<T>, StoreError> {
        self.tx.query_row(sql, p, f).optional().map_err(map_err)
    }

    fn query_all<T>(
        &self,
        sql: &str,
        p: impl rusqlite::Params,
        f: impl FnMut(&rusqlite::Row<'_>) -> Result<T, rusqlite::Error>,
    ) -> Result<Vec<T>, StoreError> {
        let mut stmt = self.tx.prepare(sql).map_err(internal)?;
        let rows = stmt.query_map(p, f).map_err(map_err)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(map_err)
    }

    /// Collect rows, dropping the `None`s a gating row decoder returns.
    /// The decoder decides which rows are skippable — only the
    /// pre-unification malformed-repository class (see
    /// `repository_decodes`); every other decode failure is corruption
    /// and propagates.
    fn query_some<T>(
        &self,
        sql: &str,
        p: impl rusqlite::Params,
        f: impl FnMut(&rusqlite::Row<'_>) -> Result<Option<T>, rusqlite::Error>,
    ) -> Result<Vec<T>, StoreError> {
        Ok(self.query_all(sql, p, f)?.into_iter().flatten().collect())
    }

    /// The decision a candidate may link: the command row must belong
    /// to the candidate's own replay identity, so a candidate can never
    /// borrow an unrelated proposal's accepted command or Work. An
    /// idempotency conflict is durable under
    /// `<replay_key>#<payload_digest>`, which is the same identity with
    /// the payload-derived suffix; a prefix-sharing key whose suffix is
    /// not the command's own digest is not that identity.
    fn command_decision_for_replay(
        &self,
        command_id: &CommandId,
        replay_key: &str,
    ) -> Result<Option<CommandDecision>, StoreError> {
        let row: Option<(String, String, String)> = self.query_opt(
            "SELECT idempotency_key, payload_digest, decision FROM commands \
             WHERE command_id=?1",
            params![command_id.0],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
        match row {
            Some((key, digest, decision))
                if command_key_matches_replay(&key, &digest, replay_key) =>
            {
                Ok(Some(de_row(&decision).map_err(map_err)?))
            }
            _ => Ok(None),
        }
    }
}

#[derive(Debug)]
struct RowConv(String);
impl std::fmt::Display for RowConv {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for RowConv {}

fn execution_from_row(row: &rusqlite::Row<'_>) -> Result<Execution, rusqlite::Error> {
    Ok(Execution {
        id: ExecutionId(row.get::<_, String>(0)?),
        work_id: WorkId(row.get::<_, String>(1)?),
        ordinal: row.get::<_, u32>(2)?,
        state: untag(&row.get::<_, String>(3)?)?,
        waiting_reason: opt_untag(row.get::<_, Option<String>>(4)?)?,
        desired_action: opt_untag(row.get::<_, Option<String>>(5)?)?,
        terminal_code: row.get(6)?,
        pause_reason: row.get(7)?,
        repair_prerequisites: de_row(&row.get::<_, String>(8)?)?,
        outcome: opt_de_row(row.get::<_, Option<String>>(9)?)?,
        enqueued_seq: row.get(10)?,
        allowed_effects: de_row(&row.get::<_, String>(11)?)?,
        input: de_row(&row.get::<_, String>(12)?)?,
        budget: de_row(&row.get::<_, String>(13)?)?,
        invocations_used: row.get(14)?,
        review_rounds_used: row.get(15)?,
        started_seq: row.get(16)?,
        started_unix_seconds: row.get(17)?,
        recovery_attempts_used: row.get(18)?,
        recovery_deadline_unix_seconds: row.get(19)?,
        uncertain_since_unix_seconds: row.get(20)?,
        paused_since_unix_seconds: row.get(21)?,
        paused_seconds_total: row.get::<_, i64>(22)? as u64,
        next_role: opt_untag(row.get::<_, Option<String>>(23)?)?,
        resume_note: row.get(24)?,
        stop_cause: row.get(25)?,
        paused_waiting_reason: opt_untag(row.get::<_, Option<String>>(26)?)?,
    })
}

const EXECUTION_COLS: &str = "id, work_id, ordinal, state, waiting_reason, \
    desired_action, terminal_code, pause_reason, repair_prerequisites, outcome, \
    enqueued_seq, allowed_effects, input, budget, invocations_used, \
    review_rounds_used, started_seq, started_unix_seconds, \
    recovery_attempts_used, recovery_deadline_unix_seconds, \
    uncertain_since_unix_seconds, paused_since_unix_seconds, \
    paused_seconds_total, next_role, resume_note, stop_cause, paused_waiting_reason";

const INVOCATION_COLS: &str = "id, request_id, execution_id, role, state, \
    process_identity, descendants, required_artifacts, evidence_refs";

fn invocation_from_row(row: &rusqlite::Row<'_>) -> Result<Invocation, rusqlite::Error> {
    Ok(Invocation {
        id: InvocationId(row.get::<_, String>(0)?),
        request_id: row.get(1)?,
        execution_id: ExecutionId(row.get::<_, String>(2)?),
        role: untag(&row.get::<_, String>(3)?)?,
        state: untag(&row.get::<_, String>(4)?)?,
        process_identity: opt_de_row(row.get::<_, Option<String>>(5)?)?,
        descendants: de_row(&row.get::<_, String>(6)?)?,
        required_artifacts: de_row(&row.get::<_, String>(7)?)?,
        evidence_refs: de_row(&row.get::<_, String>(8)?)?,
    })
}

const HANDOFF_COLS: &str = "artifact_id, invocation_id, request_id, work_id, \
    execution_id, base, produced, manifest_digest, state, invalid_reason, \
    attempt, verification_placement, recorded_seq";

fn handoff_from_row(row: &rusqlite::Row<'_>) -> Result<ArtifactHandoff, rusqlite::Error> {
    Ok(ArtifactHandoff {
        artifact_id: row.get(0)?,
        invocation_id: InvocationId(row.get::<_, String>(1)?),
        request_id: row.get(2)?,
        work_id: WorkId(row.get::<_, String>(3)?),
        execution_id: ExecutionId(row.get::<_, String>(4)?),
        base: row.get(5)?,
        produced: row.get(6)?,
        manifest_digest: row.get(7)?,
        state: untag(&row.get::<_, String>(8)?)?,
        invalid_reason: row.get(9)?,
        attempt: row.get::<_, u32>(10)?,
        verification_placement: opt_de_row(row.get::<_, Option<String>>(11)?)?,
        recorded_seq: row.get(12)?,
    })
}

const WORKER_REQUEST_EXPORT_COLS: &str =
    "invocation_id, request_id, profile_id, workspace_root, digest, state, process_identity";

fn worker_request_export_from_row(
    row: &rusqlite::Row<'_>,
) -> Result<WorkerRequestExport, rusqlite::Error> {
    Ok(WorkerRequestExport {
        invocation_id: InvocationId(row.get::<_, String>(0)?),
        request_id: row.get(1)?,
        profile_id: row.get(2)?,
        workspace_root: row.get(3)?,
        digest: row.get(4)?,
        state: untag(&row.get::<_, String>(5)?)?,
        process_identity: row.get(6)?,
    })
}

const WORKER_REQUEST_BODY_COLS: &str = "request_id, format_version, canonical_body, body_digest";

fn worker_request_body_from_row(
    row: &rusqlite::Row<'_>,
) -> Result<workloop_core::worker_v2::WorkerRequestBody, rusqlite::Error> {
    Ok(workloop_core::worker_v2::WorkerRequestBody {
        request_id: row.get(0)?,
        format_version: row.get(1)?,
        canonical_body: row.get(2)?,
        body_digest: row.get(3)?,
    })
}

const EXECUTOR_BINDING_COLS: &str = "request_id, binding_body, binding_digest";

fn executor_binding_from_row(
    row: &rusqlite::Row<'_>,
) -> Result<workloop_core::executor::ExecutorBinding, rusqlite::Error> {
    Ok(workloop_core::executor::ExecutorBinding {
        request_id: row.get(0)?,
        binding_body: row.get(1)?,
        binding_digest: row.get(2)?,
    })
}

const EXECUTOR_OPERATION_COLS: &str = "request_id, operation_id, operation_kind, command_body, command_digest, \
     receipt_body, receipt_digest";

fn executor_operation_from_row(
    row: &rusqlite::Row<'_>,
) -> Result<workloop_core::executor::ExecutorOperation, rusqlite::Error> {
    Ok(workloop_core::executor::ExecutorOperation {
        request_id: row.get(0)?,
        operation_id: row.get(1)?,
        operation_kind: untag(&row.get::<_, String>(2)?)?,
        command_body: row.get(3)?,
        command_digest: row.get(4)?,
        receipt_body: row.get(5)?,
        receipt_digest: row.get(6)?,
    })
}

const EXECUTOR_RECONCILE_COLS: &str =
    "request_id, consecutive_faults, fenced_class, next_attempt_unix_ms, updated_seq, settled";

fn executor_reconcile_from_row(
    row: &rusqlite::Row<'_>,
) -> Result<workloop_core::executor::ExecutorReconcile, rusqlite::Error> {
    Ok(workloop_core::executor::ExecutorReconcile {
        request_id: row.get(0)?,
        consecutive_faults: row.get(1)?,
        fenced_class: row.get(2)?,
        next_attempt_unix_ms: row.get(3)?,
        updated_seq: row.get(4)?,
        settled: row.get::<_, i64>(5)? != 0,
    })
}

const VERIFICATION_RUN_COLS: &str = "verification_id, artifact_id, endpoint_id, \
     bound_incarnation_id, endpoint_identity_digest, protocol_version, capabilities_digest, \
     launch_config_digest, request_digest, deadline_unix_seconds, phase, stop_intent, \
     collection_body, collection_digest, detail, updated_seq";

fn verification_run_from_row(
    row: &rusqlite::Row<'_>,
) -> Result<workloop_core::executor::VerificationRunRecord, rusqlite::Error> {
    Ok(workloop_core::executor::VerificationRunRecord {
        verification_id: row.get(0)?,
        artifact_id: row.get(1)?,
        endpoint_id: row.get(2)?,
        bound_incarnation_id: row.get(3)?,
        endpoint_identity_digest: row.get(4)?,
        protocol_version: row.get(5)?,
        capabilities_digest: row.get(6)?,
        launch_config_digest: row.get(7)?,
        request_digest: row.get(8)?,
        deadline_unix_seconds: row.get(9)?,
        phase: row.get(10)?,
        stop_intent: row.get::<_, i64>(11)? != 0,
        collection_body: row.get(12)?,
        collection_digest: row.get(13)?,
        detail: row.get(14)?,
        updated_seq: row.get(15)?,
    })
}

const EXECUTOR_COLLECTION_COLS: &str = "request_id, invocation_id, collection_id, \
     collection_digest, collection_body, body_digest, state, invalid_reason, recorded_seq";

fn executor_collection_from_row(
    row: &rusqlite::Row<'_>,
) -> Result<workloop_core::executor::ExecutorCollection, rusqlite::Error> {
    Ok(workloop_core::executor::ExecutorCollection {
        request_id: row.get(0)?,
        invocation_id: row.get(1)?,
        collection_id: row.get(2)?,
        collection_digest: row.get(3)?,
        collection_body: row.get(4)?,
        body_digest: row.get(5)?,
        state: untag(&row.get::<_, String>(6)?)?,
        invalid_reason: row.get(7)?,
        recorded_seq: row.get(8)?,
    })
}

const VERIFICATION_COLS: &str = "id, artifact_id, requirement, argv, produced, \
    environment_digest, result, output, recorded_seq";

fn verification_from_row(row: &rusqlite::Row<'_>) -> Result<VerificationResult, rusqlite::Error> {
    Ok(VerificationResult {
        id: row.get(0)?,
        artifact_id: row.get(1)?,
        requirement: row.get(2)?,
        argv: de_row(&row.get::<_, String>(3)?)?,
        produced: row.get(4)?,
        environment_digest: row.get(5)?,
        result: untag(&row.get::<_, String>(6)?)?,
        output: row.get(7)?,
        recorded_seq: row.get(8)?,
    })
}

const VERIFICATION_BASELINE_COLS: &str = "id, repository, base, environment_key, \
    command_set_digest, known_base_failures, state, detail, recorded_seq";

fn baseline_from_row(row: &rusqlite::Row<'_>) -> Result<VerificationBaseline, rusqlite::Error> {
    Ok(VerificationBaseline {
        id: row.get(0)?,
        repository: row.get(1)?,
        base: row.get(2)?,
        environment_key: row.get(3)?,
        command_set_digest: row.get(4)?,
        known_base_failures: de_row(&row.get::<_, String>(5)?)?,
        state: untag(&row.get::<_, String>(6)?)?,
        detail: row.get(7)?,
        recorded_seq: row.get(8)?,
    })
}

const VERIFY_ENV_COLS: &str = "artifact_id, requirement, environment_key, recorded_seq";

fn verify_env_from_row(row: &rusqlite::Row<'_>) -> Result<ArtifactVerifyEnv, rusqlite::Error> {
    Ok(ArtifactVerifyEnv {
        artifact_id: row.get(0)?,
        requirement: row.get(1)?,
        environment_key: row.get(2)?,
        recorded_seq: row.get(3)?,
    })
}

fn request_from_row(row: &rusqlite::Row<'_>) -> Result<InvocationRequest, rusqlite::Error> {
    Ok(InvocationRequest {
        request_id: row.get(0)?,
        work_id: WorkId(row.get::<_, String>(1)?),
        execution_id: ExecutionId(row.get::<_, String>(2)?),
        role: untag(&row.get::<_, String>(3)?)?,
        spec_revision: row.get::<_, i64>(4)? as u64,
        payload: de_row(&row.get::<_, String>(5)?)?,
        adapter_binding: opt_de_row(row.get::<_, Option<String>>(6)?)?,
        placement: opt_de_row(row.get::<_, Option<String>>(7)?)?,
        resume_note: row.get(8)?,
    })
}

fn observation_from_row(row: &rusqlite::Row<'_>) -> Result<Observation, rusqlite::Error> {
    let scope: Option<String> = row.get(0)?;
    let host: Option<String> = row.get(1)?;
    let source: Option<String> = row.get(2)?;
    let event_id: Option<String> = row.get(3)?;
    let delivery = match (scope.as_deref(), host, source, event_id) {
        (Some("host"), Some(h), Some(s), Some(e)) => Some(DeliveryId {
            scope: DeliveryScope::Host {
                host: HostInstanceId::trusted(h),
            },
            source: s,
            event_id: e,
        }),
        (Some("local"), _, Some(s), Some(e)) => Some(DeliveryId {
            scope: DeliveryScope::Local,
            source: s,
            event_id: e,
        }),
        _ => None,
    };
    Ok(Observation {
        delivery,
        subject_work_id: row.get::<_, Option<String>>(4)?.map(WorkId),
        subject_execution_id: row.get::<_, Option<String>>(5)?.map(ExecutionId),
        fact: de_row(&row.get::<_, String>(6)?)?,
        observed_unix_seconds: row.get(7)?,
    })
}

const OBSERVATION_COLS: &str = "delivery_scope, delivery_host, delivery_source, \
    delivery_event_id, subject_work_id, subject_execution_id, fact, \
    observed_unix_seconds";

fn work_from_row(row: &rusqlite::Row<'_>) -> Result<Work, rusqlite::Error> {
    Ok(Work {
        id: WorkId(row.get::<_, String>(0)?),
        version: row.get::<_, i64>(1)? as u64,
        binding: de_row(&row.get::<_, String>(2)?)?,
        spec: row.get::<_, i64>(3)? as u64,
        approved_spec: row.get::<_, i64>(4)? as u64,
        source_gate: untag(&row.get::<_, String>(5)?)?,
        policy: de_row(&row.get::<_, String>(6)?)?,
        provenance: match row.get::<_, String>(8)?.as_str() {
            "adopted" => WorkProvenance::Adopted,
            _ => WorkProvenance::Lane,
        },
        created_seq: row.get(7)?,
        change_binding: opt_de_row(row.get::<_, Option<String>>(9)?)?,
        terminal_intent: opt_untag(row.get::<_, Option<String>>(10)?)?,
        terminal_intent_seq: row.get(11)?,
    })
}

const WORK_COLS: &str = "id, version, binding, spec, approved_spec, source_gate, policy, \
    created_seq, provenance, change_binding, terminal_intent, terminal_intent_seq";

const ADOPTED_ARTIFACT_COLS: &str = "artifact_id, work_id, produced, base, manifest_digest, \
     verification_placement, recorded_seq";

fn adopted_artifact_from_row(row: &rusqlite::Row<'_>) -> Result<AdoptedArtifact, rusqlite::Error> {
    Ok(AdoptedArtifact {
        artifact_id: row.get(0)?,
        work_id: WorkId(row.get::<_, String>(1)?),
        produced: row.get(2)?,
        base: row.get(3)?,
        manifest_digest: row.get(4)?,
        verification_placement: opt_de_row(row.get::<_, Option<String>>(5)?)?,
        recorded_seq: row.get(6)?,
    })
}

const BINDING_COLS: &str = "repository, change_request, work_id, target_branch, base, target_revision, \
     provenance, recorded_seq";

fn binding_from_row(row: &rusqlite::Row<'_>) -> Result<ChangeBinding, rusqlite::Error> {
    Ok(ChangeBinding {
        repository: de_row(&row.get::<_, String>(0)?)?,
        change_request: row.get(1)?,
        work_id: WorkId(row.get(2)?),
        target_branch: row.get(3)?,
        base: opt_de_row(row.get::<_, Option<String>>(4)?)?,
        target_revision: opt_de_row(row.get::<_, Option<String>>(5)?)?,
        provenance: match row.get::<_, String>(6)?.as_str() {
            "adopted" => BindingProvenance::Adopted,
            "cli_adopted" => BindingProvenance::CliAdopted,
            _ => BindingProvenance::Lane,
        },
        recorded_seq: row.get(7)?,
    })
}

const ARM_COLS: &str = "arm_id, repository, change_request, event_head, \
    resolved_head, source, author, delivery, emitted_at_unix_seconds, \
    source_branch, target_branch, base, target_revision, state, hold_reason, \
    bound_work_id, bound_execution_id, deferred_since_unix_seconds, \
    revisit_count, next_revisit_unix_seconds, last_head_update_unix_seconds, \
    recorded_seq, armed_seq, armed_execution_id, armed_request_id, closed_reason";

fn arm_from_row(row: &rusqlite::Row<'_>) -> Result<ReviewArm, rusqlite::Error> {
    let repository: workloop_core::identity::RepositoryRef = de_row(&row.get::<_, String>(1)?)?;
    let change_request: String = row.get(2)?;
    Ok(ReviewArm {
        arm_id: row.get(0)?,
        change: ChangeRequestRef {
            repository,
            change_request: workloop_core::identity::ChangeRequestId::trusted(change_request),
            display_number: None,
        },
        event_head: de_row(&row.get::<_, String>(3)?)?,
        resolved_head: opt_de_row(row.get::<_, Option<String>>(4)?)?,
        source: match row.get::<_, String>(5)?.as_str() {
            "lane_emit" => workloop_core::arm::ArmSource::LaneEmit,
            "reconciler" => workloop_core::arm::ArmSource::Reconciler,
            _ => workloop_core::arm::ArmSource::Webhook,
        },
        author: row.get(6)?,
        delivery: opt_de_row(row.get::<_, Option<String>>(7)?)?,
        emitted_at_unix_seconds: row.get(8)?,
        source_branch: row.get(9)?,
        target_branch: row.get(10)?,
        base: opt_de_row(row.get::<_, Option<String>>(11)?)?,
        target_revision: opt_de_row(row.get::<_, Option<String>>(12)?)?,
        state: match row.get::<_, String>(13)?.as_str() {
            "deferred" => ArmState::Deferred,
            "armed" => ArmState::Armed,
            "superseded" => ArmState::Superseded,
            "dropped" => ArmState::Dropped,
            "skipped" => ArmState::Skipped,
            _ => ArmState::Pending,
        },
        hold_reason: row
            .get::<_, Option<String>>(14)?
            .as_deref()
            .map(|s| match s {
                "binding_unresolvable" => ArmHold::BindingUnresolvable,
                "dispatch_deferred" => ArmHold::DispatchDeferred,
                _ => ArmHold::ProducerLive,
            }),
        bound_work_id: row.get::<_, Option<String>>(15)?.map(WorkId),
        bound_execution_id: row.get::<_, Option<String>>(16)?.map(ExecutionId),
        deferred_since_unix_seconds: row.get(17)?,
        revisit_count: row.get::<_, i64>(18)? as u32,
        next_revisit_unix_seconds: row.get(19)?,
        last_head_update_unix_seconds: row.get(20)?,
        recorded_seq: row.get(21)?,
        armed_seq: row.get(22)?,
        armed_execution_id: row.get::<_, Option<String>>(23)?.map(ExecutionId),
        armed_request_id: row.get(24)?,
        closed_reason: row.get(25)?,
    })
}

/// Whether a stored `repository` JSON value deserializes to a
/// `RepositoryRef`. A row whose repository reference fails to decode is
/// the pre-unification malformed-legacy class — it can never attribute
/// to a canonical ref, so no lookup could ever return it; that is the
/// only row the review-linkage reads may skip. Any other decode failure
/// on an attributable row is store corruption and propagates.
fn repository_decodes(raw: &str) -> bool {
    de_row::<workloop_core::identity::RepositoryRef>(raw).is_ok()
}

fn work_from_row_or_skip(row: &rusqlite::Row<'_>) -> Result<Option<Work>, rusqlite::Error> {
    // `works.change_binding` (column 9) is the repository-bearing
    // field — a stored adoption record that fails to deserialize can
    // never attribute the Work to a change.
    if let Some(raw) = row.get::<_, Option<String>>(9)?
        && de_row::<Box<workloop_core::domain::ChangeBinding>>(&raw).is_err()
    {
        return Ok(None);
    }
    work_from_row(row).map(Some)
}

fn binding_from_row_or_skip(
    row: &rusqlite::Row<'_>,
) -> Result<Option<ChangeBinding>, rusqlite::Error> {
    if !repository_decodes(&row.get::<_, String>(0)?) {
        return Ok(None);
    }
    binding_from_row(row).map(Some)
}

fn arm_from_row_or_skip(row: &rusqlite::Row<'_>) -> Result<Option<ReviewArm>, rusqlite::Error> {
    if !repository_decodes(&row.get::<_, String>(1)?) {
        return Ok(None);
    }
    arm_from_row(row).map(Some)
}

fn arm_decision_from_row(row: &rusqlite::Row<'_>) -> Result<ArmDecision, rusqlite::Error> {
    Ok(ArmDecision {
        arm_id: row.get(0)?,
        seq: row.get(1)?,
        decision: row.get(2)?,
        reason: row.get(3)?,
        source: untag(&row.get::<_, String>(4)?)?,
    })
}

const PUB_COLS: &str = "publication_id, work_id, repository, change_request, \
    \"change\", head, verdict, findings_count, run_id, round_id, marker, body, \
    action_id, state, attempts, last_failure, recorded_seq, delivered_seq, \
    verdict_sha256, snapshot_id, snapshot_sha256, category_counts, reconciled_counts, \
    inline_comments, lifecycle";

fn publication_from_row(row: &rusqlite::Row<'_>) -> Result<ReviewPublication, rusqlite::Error> {
    Ok(ReviewPublication {
        publication_id: row.get(0)?,
        work_id: WorkId(row.get::<_, String>(1)?),
        repository: de_row(&row.get::<_, String>(2)?)?,
        change_request: row.get(3)?,
        change: de_row(&row.get::<_, String>(4)?)?,
        head: de_row(&row.get::<_, String>(5)?)?,
        verdict: match row.get::<_, String>(6)?.as_str() {
            "findings" => PublicationVerdict::Findings,
            "inconclusive" => PublicationVerdict::Inconclusive,
            _ => PublicationVerdict::Pass,
        },
        findings_count: row.get::<_, i64>(7)? as u32,
        run_id: row.get(8)?,
        round_id: row.get(9)?,
        marker: row.get(10)?,
        body: row.get(11)?,
        inline_comments: de_row(&row.get::<_, String>(23)?)?,
        action_id: row.get(12)?,
        state: match row.get::<_, String>(13)?.as_str() {
            "delivered" => PublicationState::Delivered,
            "superseded" => PublicationState::Superseded,
            _ => PublicationState::Pending,
        },
        attempts: row.get::<_, i64>(14)? as u32,
        last_failure: row.get(15)?,
        recorded_seq: row.get(16)?,
        delivered_seq: row.get(17)?,
        verdict_sha256: row.get(18)?,
        snapshot_id: row.get(19)?,
        snapshot_sha256: row.get(20)?,
        category_counts: de_row(&row.get::<_, String>(21)?)?,
        reconciled_counts: de_row(&row.get::<_, String>(22)?)?,
        lifecycle: de_row(&row.get::<_, String>(24)?)?,
    })
}

fn publication_decision_from_row(
    row: &rusqlite::Row<'_>,
) -> Result<PublicationDecision, rusqlite::Error> {
    Ok(PublicationDecision {
        publication_id: row.get(0)?,
        seq: row.get(1)?,
        decision: row.get(2)?,
        reason: row.get(3)?,
    })
}

/// Version-guarded upsert of one publication-obligation row — the
/// same `recorded_seq`-as-optimistic-version contract
/// `upsert_review_arm` follows: an update commits only against the
/// `recorded_seq` the writer read.
fn upsert_review_publication(
    tx: &Tx<'_>,
    publication: &ReviewPublication,
    expected_seq: i64,
) -> Result<(), StoreError> {
    let repo = json(&publication.repository)?;
    let exists: bool = tx
        .tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM review_publications WHERE publication_id=?1)",
            params![publication.publication_id],
            |r| r.get(0),
        )
        .map_err(map_err)?;
    if !exists {
        tx.exec(
            "INSERT INTO review_publications (publication_id, work_id, \
             repository, change_request, \"change\", head, verdict, \
             findings_count, run_id, round_id, marker, body, action_id, \
             state, attempts, last_failure, recorded_seq, delivered_seq, \
             verdict_sha256, snapshot_id, snapshot_sha256, category_counts, \
             reconciled_counts, inline_comments, lifecycle) \
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,\
             ?16,?17,?18,?19,?20,?21,?22,?23,?24,?25)",
            params![
                publication.publication_id,
                publication.work_id.0,
                repo,
                publication.change_request,
                json(&publication.change)?,
                json(&publication.head)?,
                publication.verdict.as_str(),
                publication.findings_count as i64,
                publication.run_id,
                publication.round_id,
                publication.marker,
                publication.body,
                publication.action_id,
                publication.state.as_str(),
                publication.attempts as i64,
                publication.last_failure,
                publication.recorded_seq,
                publication.delivered_seq,
                publication.verdict_sha256,
                publication.snapshot_id,
                publication.snapshot_sha256,
                json(&publication.category_counts)?,
                json(&publication.reconciled_counts)?,
                json(&publication.inline_comments)?,
                json(&publication.lifecycle)?,
            ],
        )?;
        return Ok(());
    }
    let n = tx.exec(
        "UPDATE review_publications SET work_id=?2, repository=?3, \
         change_request=?4, \"change\"=?5, head=?6, verdict=?7, \
         findings_count=?8, run_id=?9, round_id=?10, marker=?11, body=?12, \
         action_id=?13, state=?14, attempts=?15, last_failure=?16, \
         recorded_seq=?17, delivered_seq=?18, verdict_sha256=?19, \
         snapshot_id=?20, snapshot_sha256=?21, category_counts=?22, \
         reconciled_counts=?23, inline_comments=?24, lifecycle=?25 \
         WHERE publication_id=?1 AND recorded_seq=?26",
        params![
            publication.publication_id,
            publication.work_id.0,
            repo,
            publication.change_request,
            json(&publication.change)?,
            json(&publication.head)?,
            publication.verdict.as_str(),
            publication.findings_count as i64,
            publication.run_id,
            publication.round_id,
            publication.marker,
            publication.body,
            publication.action_id,
            publication.state.as_str(),
            publication.attempts as i64,
            publication.last_failure,
            publication.recorded_seq,
            publication.delivered_seq,
            publication.verdict_sha256,
            publication.snapshot_id,
            publication.snapshot_sha256,
            json(&publication.category_counts)?,
            json(&publication.reconciled_counts)?,
            json(&publication.inline_comments)?,
            json(&publication.lifecycle)?,
            expected_seq,
        ],
    )?;
    if n == 0 {
        return Err(StoreError::ConstraintConflict {
            detail: format!(
                "review_publication {} recorded_seq conflict (expected {expected_seq})",
                publication.publication_id
            ),
        });
    }
    Ok(())
}

const SIG_COLS: &str = "signal_id, work_id, repository, change_request, \
    \"change\", head, artifact, run_id, detail, marker, body, action_id, \
    state, attempts, last_failure, recorded_seq, delivered_seq";

fn signal_from_row(row: &rusqlite::Row<'_>) -> Result<ReviewSignal, rusqlite::Error> {
    Ok(ReviewSignal {
        signal_id: row.get(0)?,
        work_id: WorkId(row.get::<_, String>(1)?),
        repository: de_row(&row.get::<_, String>(2)?)?,
        change_request: row.get(3)?,
        change: de_row(&row.get::<_, String>(4)?)?,
        head: de_row(&row.get::<_, String>(5)?)?,
        artifact: row.get(6)?,
        run_id: row.get(7)?,
        detail: row.get(8)?,
        marker: row.get(9)?,
        body: row.get(10)?,
        action_id: row.get(11)?,
        state: match row.get::<_, String>(12)?.as_str() {
            "delivered" => SignalStatus::Delivered,
            "superseded" => SignalStatus::Superseded,
            _ => SignalStatus::Pending,
        },
        attempts: row.get::<_, i64>(13)? as u32,
        last_failure: row.get(14)?,
        recorded_seq: row.get(15)?,
        delivered_seq: row.get(16)?,
    })
}

fn signal_decision_from_row(row: &rusqlite::Row<'_>) -> Result<SignalDecision, rusqlite::Error> {
    Ok(SignalDecision {
        signal_id: row.get(0)?,
        seq: row.get(1)?,
        decision: row.get(2)?,
        reason: row.get(3)?,
    })
}

/// Version-guarded upsert of one signal-obligation row — the same
/// `recorded_seq`-as-optimistic-version contract
/// `upsert_review_publication` follows: an update commits only
/// against the `recorded_seq` the writer read.
fn upsert_review_signal(
    tx: &Tx<'_>,
    signal: &ReviewSignal,
    expected_seq: i64,
) -> Result<(), StoreError> {
    let repo = json(&signal.repository)?;
    let exists: bool = tx
        .tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM review_signals WHERE signal_id=?1)",
            params![signal.signal_id],
            |r| r.get(0),
        )
        .map_err(map_err)?;
    if !exists {
        tx.exec(
            "INSERT INTO review_signals (signal_id, work_id, \
             repository, change_request, \"change\", head, artifact, \
             run_id, detail, marker, body, action_id, state, attempts, \
             last_failure, recorded_seq, delivered_seq) \
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,\
             ?16,?17)",
            params![
                signal.signal_id,
                signal.work_id.0,
                repo,
                signal.change_request,
                json(&signal.change)?,
                json(&signal.head)?,
                signal.artifact,
                signal.run_id,
                signal.detail,
                signal.marker,
                signal.body,
                signal.action_id,
                signal.state.as_str(),
                signal.attempts as i64,
                signal.last_failure,
                signal.recorded_seq,
                signal.delivered_seq,
            ],
        )?;
        return Ok(());
    }
    let n = tx.exec(
        "UPDATE review_signals SET work_id=?2, repository=?3, \
         change_request=?4, \"change\"=?5, head=?6, artifact=?7, \
         run_id=?8, detail=?9, marker=?10, body=?11, action_id=?12, \
         state=?13, attempts=?14, last_failure=?15, recorded_seq=?16, \
         delivered_seq=?17 \
         WHERE signal_id=?1 AND recorded_seq=?18",
        params![
            signal.signal_id,
            signal.work_id.0,
            repo,
            signal.change_request,
            json(&signal.change)?,
            json(&signal.head)?,
            signal.artifact,
            signal.run_id,
            signal.detail,
            signal.marker,
            signal.body,
            signal.action_id,
            signal.state.as_str(),
            signal.attempts as i64,
            signal.last_failure,
            signal.recorded_seq,
            signal.delivered_seq,
            expected_seq,
        ],
    )?;
    if n == 0 {
        return Err(StoreError::ConstraintConflict {
            detail: format!(
                "review_signal {} recorded_seq conflict (expected {expected_seq})",
                signal.signal_id
            ),
        });
    }
    Ok(())
}

/// Upgrade-guarded upsert of the change→Work binding: a write over an
/// existing row must read its exact `recorded_seq` (`expected_seq`), and
/// a lane write keeps the previously recorded base/target revisions
/// when it carries none (`COALESCE`). An adoption write's record is the
/// fresh authority instead — the revision columns replace outright, so
/// a re-bind carrying no `target_revision` clears the previous bound
/// Work's value rather than inheriting it (#599).
fn upsert_change_binding(
    tx: &Tx<'_>,
    binding: &ChangeBinding,
    expected_seq: i64,
) -> Result<(), StoreError> {
    let repo = json(&binding.repository)?;
    let revision_columns = if binding.provenance.is_adoption() {
        "base=?6, target_revision=?7"
    } else {
        "base=COALESCE(?6, base), target_revision=COALESCE(?7, target_revision)"
    };
    let n = tx.exec(
        &format!(
            "UPDATE change_bindings SET work_id=?3, provenance=?4, \
             target_branch=COALESCE(?5, target_branch), \
             {revision_columns}, recorded_seq=?8 \
             WHERE repository=?1 AND change_request=?2 AND recorded_seq=?9"
        ),
        params![
            repo,
            binding.change_request,
            binding.work_id.0,
            tag(&binding.provenance),
            binding.target_branch,
            binding.base.as_ref().map(json).transpose()?,
            binding.target_revision.as_ref().map(json).transpose()?,
            binding.recorded_seq,
            expected_seq,
        ],
    )?;
    if n > 0 {
        delete_shadow_binding_rows(tx, binding)?;
        return Ok(());
    }
    // Pre-unification rows may carry a raw host spelling in the stored
    // RepositoryRef JSON that the exact key cannot match; resolve the
    // row host-insensitively the way `change_binding` does (newest
    // recorded_seq among canonically-equal rows) and repair it in place
    // — inserting the canonical key would shadow it with a second row
    // and leave the stale row's Work linkage live
    // (`change_bindings_for_work`, #831).
    let legacy = tx
        .query_some(
            &format!(
                "SELECT {BINDING_COLS} FROM change_bindings \
                 WHERE json_extract(CASE WHEN json_valid(repository) \
                     THEN repository END, '$.repository')=?1 \
                   AND change_request=?2 \
                 ORDER BY recorded_seq DESC"
            ),
            params![
                binding.repository.repository.as_str(),
                binding.change_request
            ],
            binding_from_row_or_skip,
        )?
        .into_iter()
        .find(|b| b.repository == binding.repository && b.change_request == binding.change_request);
    if let Some(legacy) = legacy {
        if legacy.recorded_seq != expected_seq {
            return Err(StoreError::ConstraintConflict {
                detail: "change_binding recorded_seq conflict".into(),
            });
        }
        // The stored repository text converges to the canonical
        // spelling — the row's PK text — so the ledger keeps one row
        // per change. An older canonical-text row is stale residue
        // that would collide on that key once the live raw row
        // converges, so it is superseded first.
        tx.exec(
            "DELETE FROM change_bindings \
             WHERE repository=?1 AND change_request=?2 AND recorded_seq < ?3",
            params![repo, binding.change_request, expected_seq],
        )?;
        let n = tx.exec(
            &format!(
                "UPDATE change_bindings SET repository=?1, work_id=?3, provenance=?4, \
                 target_branch=COALESCE(?5, target_branch), \
                 {revision_columns}, recorded_seq=?8 \
                 WHERE json_extract(CASE WHEN json_valid(repository) \
                     THEN repository END, '$.repository')=?10 \
                   AND change_request=?2 AND recorded_seq=?9"
            ),
            params![
                repo,
                binding.change_request,
                binding.work_id.0,
                tag(&binding.provenance),
                binding.target_branch,
                binding.base.as_ref().map(json).transpose()?,
                binding.target_revision.as_ref().map(json).transpose()?,
                binding.recorded_seq,
                expected_seq,
                binding.repository.repository.as_str(),
            ],
        )?;
        return if n > 0 {
            delete_shadow_binding_rows(tx, binding)
        } else {
            Err(StoreError::ConstraintConflict {
                detail: "change_binding recorded_seq conflict".into(),
            })
        };
    }
    tx.exec(
        "INSERT INTO change_bindings (repository, change_request, work_id, \
         target_branch, base, target_revision, provenance, recorded_seq) \
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
        params![
            repo,
            binding.change_request,
            binding.work_id.0,
            binding.target_branch,
            binding.base.as_ref().map(json).transpose()?,
            binding.target_revision.as_ref().map(json).transpose()?,
            tag(&binding.provenance),
            binding.recorded_seq,
        ],
    )?;
    Ok(())
}

/// Delete rows that canonically name the same `(repository,
/// change_request)` under a non-canonical spelling — shadow residue
/// from before repository unification. A successful write owns the
/// logical row, so the ledger converges to one row per change; the
/// shadow's fields are superseded residue (#831).
fn delete_shadow_binding_rows(tx: &Tx<'_>, binding: &ChangeBinding) -> Result<(), StoreError> {
    let canonical = json(&binding.repository)?;
    // Only the repository column is decoded: a row whose stored
    // spelling canonicalizes to this binding's ref is residue of the
    // same logical row whatever its other columns hold — a
    // corrupt-non-repository sibling converges instead of surviving
    // or failing this write. A row whose repository itself cannot
    // decode is unattributable and kept (skip). The canonical
    // post-filter is what keeps a different host's same-repo-id row —
    // the narrowing predicate alone cannot distinguish them.
    let shadows = tx.query_some(
        "SELECT repository, recorded_seq FROM change_bindings \
         WHERE json_extract(CASE WHEN json_valid(repository) \
             THEN repository END, '$.repository')=?1 \
           AND change_request=?2 AND repository != ?3",
        params![
            binding.repository.repository.as_str(),
            binding.change_request,
            canonical,
        ],
        |row| {
            let raw: String = row.get(0)?;
            let same = de_row::<workloop_core::identity::RepositoryRef>(&raw)
                .ok()
                .is_some_and(|r| r == binding.repository);
            let seq: Option<i64> = row.get::<_, Option<i64>>(1).ok().flatten();
            Ok(same.then_some((raw, seq)))
        },
    )?;
    for (raw, seq) in shadows {
        // Defence in depth: a shadow newer than this write — or one
        // whose recorded_seq cannot even be read — is unproven
        // residue; keep it rather than discard possibly-live linkage.
        // Unreachable under a monotonic recorded_seq, since every
        // write carries a fresh global seq.
        if seq.is_some_and(|seq| seq <= binding.recorded_seq) {
            tx.exec(
                "DELETE FROM change_bindings WHERE repository=?1 AND change_request=?2",
                params![raw, binding.change_request],
            )?;
        }
    }
    Ok(())
}

/// Close every other open arm row canonically naming the same change —
/// the residue of pre-unification spellings coexisting with a
/// canonical row, which the textual `one_open_arm_per_change` index
/// permits. The incoming open write is the live arm and converges its
/// stored `repository` text to the canonical spelling; leaving a
/// canonical-equivalent sibling open would make that UPDATE collide
/// with the unique index and wedge the arm. The sibling is history
/// (superseded), so its original spelling stays in place and no
/// foreign-key-referenced row is deleted (#831).
///
/// No wait re-evaluation runs for the closed sibling: the incoming
/// write keeps the same logical change open (a newer arm row), so a
/// Work held through the shared binding or adoption linkage stays
/// held, while a Work linked only through a stale `bound_work_id` was
/// already settled at the re-bind seam (INV-012) and is excluded by
/// the predicate's live-binding currency rule — closing the sibling
/// cannot change any Work's wait outcome.
fn close_shadow_open_arms(tx: &Tx<'_>, arm: &ReviewArm) -> Result<(), StoreError> {
    if !arm.state.is_open() {
        return Ok(());
    }
    let shadows = tx.query_some(
        "SELECT arm_id, repository FROM review_arms \
         WHERE json_extract(CASE WHEN json_valid(repository) \
             THEN repository END, '$.repository')=?1 \
           AND change_request=?2 AND state IN ('pending','deferred') \
           AND arm_id != ?3",
        params![
            arm.change.repository.repository.as_str(),
            arm.change.change_request.as_str(),
            arm.arm_id,
        ],
        |row| {
            let arm_id: String = row.get(0)?;
            let raw: String = row.get(1)?;
            let same = de_row::<workloop_core::identity::RepositoryRef>(&raw)
                .ok()
                .is_some_and(|r| r == arm.change.repository);
            Ok(same.then_some(arm_id))
        },
    )?;
    for arm_id in shadows {
        tx.exec(
            "UPDATE review_arms SET state='superseded', \
             closed_reason='duplicate_spelling' \
             WHERE arm_id=?1 AND state IN ('pending','deferred')",
            params![arm_id],
        )?;
    }
    Ok(())
}

/// Version-guarded upsert of one deferred-arm ledger row: absent inserts,
/// existing updates only against the `recorded_seq` the caller read.
fn upsert_review_arm(tx: &Tx<'_>, arm: &ReviewArm, expected_seq: i64) -> Result<(), StoreError> {
    let repo = json(&arm.change.repository)?;
    // Converge canonical-equivalent open spellings before the write so
    // the canonical `repository` text never collides with a sibling
    // under the textual partial unique index (#831).
    close_shadow_open_arms(tx, arm)?;
    let exists: bool = tx
        .tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM review_arms WHERE arm_id=?1)",
            params![arm.arm_id],
            |r| r.get(0),
        )
        .map_err(map_err)?;
    if !exists {
        tx.exec(
            "INSERT INTO review_arms (arm_id, repository, change_request, \
             event_head, resolved_head, source, author, delivery, \
             emitted_at_unix_seconds, source_branch, target_branch, base, \
             target_revision, state, hold_reason, bound_work_id, \
             bound_execution_id, deferred_since_unix_seconds, revisit_count, \
             next_revisit_unix_seconds, last_head_update_unix_seconds, \
             recorded_seq, armed_seq, armed_execution_id, armed_request_id, \
             closed_reason) \
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,\
             ?17,?18,?19,?20,?21,?22,?23,?24,?25,?26)",
            params![
                arm.arm_id,
                repo,
                arm.change.change_request.as_str(),
                json(&arm.event_head)?,
                arm.resolved_head.as_ref().map(json).transpose()?,
                tag(&arm.source),
                arm.author,
                arm.delivery.as_ref().map(json).transpose()?,
                arm.emitted_at_unix_seconds,
                arm.source_branch,
                arm.target_branch,
                arm.base.as_ref().map(json).transpose()?,
                arm.target_revision.as_ref().map(json).transpose()?,
                tag(&arm.state),
                arm.hold_reason.as_ref().map(ArmHold::as_str),
                arm.bound_work_id.as_ref().map(|w| w.0.clone()),
                arm.bound_execution_id.as_ref().map(|e| e.0.clone()),
                arm.deferred_since_unix_seconds,
                arm.revisit_count as i64,
                arm.next_revisit_unix_seconds,
                arm.last_head_update_unix_seconds,
                arm.recorded_seq,
                arm.armed_seq,
                arm.armed_execution_id.as_ref().map(|e| e.0.clone()),
                arm.armed_request_id,
                arm.closed_reason,
            ],
        )?;
        return Ok(());
    }
    let n = tx.exec(
        "UPDATE review_arms SET repository=?2, change_request=?3, \
         event_head=?4, resolved_head=?5, source=?6, author=?7, delivery=?8, \
         emitted_at_unix_seconds=?9, source_branch=?10, target_branch=?11, \
         base=?12, target_revision=?13, state=?14, hold_reason=?15, \
         bound_work_id=?16, bound_execution_id=?17, \
         deferred_since_unix_seconds=?18, revisit_count=?19, \
         next_revisit_unix_seconds=?20, last_head_update_unix_seconds=?21, \
         recorded_seq=?22, armed_seq=?23, armed_execution_id=?24, \
         armed_request_id=?25, closed_reason=?26 \
         WHERE arm_id=?1 AND recorded_seq=?27",
        params![
            arm.arm_id,
            repo,
            arm.change.change_request.as_str(),
            json(&arm.event_head)?,
            arm.resolved_head.as_ref().map(json).transpose()?,
            tag(&arm.source),
            arm.author,
            arm.delivery.as_ref().map(json).transpose()?,
            arm.emitted_at_unix_seconds,
            arm.source_branch,
            arm.target_branch,
            arm.base.as_ref().map(json).transpose()?,
            arm.target_revision.as_ref().map(json).transpose()?,
            tag(&arm.state),
            arm.hold_reason.as_ref().map(ArmHold::as_str),
            arm.bound_work_id.as_ref().map(|w| w.0.clone()),
            arm.bound_execution_id.as_ref().map(|e| e.0.clone()),
            arm.deferred_since_unix_seconds,
            arm.revisit_count as i64,
            arm.next_revisit_unix_seconds,
            arm.last_head_update_unix_seconds,
            arm.recorded_seq,
            arm.armed_seq,
            arm.armed_execution_id.as_ref().map(|e| e.0.clone()),
            arm.armed_request_id,
            arm.closed_reason,
            expected_seq,
        ],
    )?;
    if n == 0 {
        return Err(StoreError::ConstraintConflict {
            detail: format!(
                "review_arm {} recorded_seq conflict (expected {expected_seq})",
                arm.arm_id
            ),
        });
    }
    Ok(())
}

fn spec_from_row(row: &rusqlite::Row<'_>) -> Result<SpecSnapshot, rusqlite::Error> {
    Ok(SpecSnapshot {
        work_id: WorkId(row.get::<_, String>(0)?),
        revision: row.get::<_, i64>(1)? as u64,
        payload: de_row(&row.get::<_, String>(2)?)?,
        digest: row.get(3)?,
        approved_by: de_row(&row.get::<_, String>(4)?)?,
        recorded_seq: row.get(5)?,
    })
}

fn intent_from_row(row: &rusqlite::Row<'_>) -> Result<HostActionIntent, rusqlite::Error> {
    Ok(HostActionIntent {
        action_id: row.get(0)?,
        work_id: WorkId(row.get::<_, String>(1)?),
        // The recorded host is an endpoint spelling on rows written
        // before host-instance unification; reads reduce it to the
        // canonical identity the bound adapter compares against.
        host: HostInstanceId::trusted(canonical_host_instance(&row.get::<_, String>(2)?)),
        repository: de_row(&row.get::<_, String>(3)?)?,
        role: untag(&row.get::<_, String>(4)?)?,
        actor: de_row(&row.get::<_, String>(5)?)?,
        action: de_row(&row.get::<_, String>(6)?)?,
        payload_digest: row.get(7)?,
        status: de_row(&row.get::<_, String>(8)?)?,
        authenticated_actor: opt_de_row(row.get::<_, Option<String>>(9)?)?,
        effects: de_row(&row.get::<_, String>(10)?)?,
        created_seq: row.get(11)?,
    })
}

fn round_from_row(row: &rusqlite::Row<'_>) -> Result<ReviewRound, rusqlite::Error> {
    Ok(ReviewRound {
        id: row.get(0)?,
        work_id: WorkId(row.get::<_, String>(1)?),
        target: de_row(&row.get::<_, String>(2)?)?,
        source: row.get(3)?,
        source_revision: row.get(4)?,
        completeness: row.get(5)?,
        set_digest: row.get(6)?,
        generation: row.get::<_, i64>(7)? as u64,
        seq: row.get(8)?,
    })
}

fn judgment_from_row(row: &rusqlite::Row<'_>) -> Result<RoundJudgment, rusqlite::Error> {
    Ok(RoundJudgment {
        id: row.get(0)?,
        work_id: WorkId(row.get::<_, String>(1)?),
        round_id: row.get(2)?,
        set_digest: row.get(3)?,
        decisions: de_row(&row.get::<_, String>(4)?)?,
        actor_id: row.get(5)?,
        seq: row.get(6)?,
    })
}

fn review_coverage_from_row(
    row: &rusqlite::Row<'_>,
) -> Result<workloop_core::coverage::ReviewCoverage, rusqlite::Error> {
    let change: ChangeRequestRef = de_row(&row.get::<_, String>(2)?)?;
    let head =
        CommitRevision::new(change.repository.clone(), row.get::<_, String>(3)?).map_err(conv)?;
    Ok(workloop_core::coverage::ReviewCoverage {
        repository: change.repository.clone(),
        head,
        class: untag(&row.get::<_, String>(4)?)?,
        decision: row.get(5)?,
        work_id: row.get::<_, Option<String>>(6)?.map(WorkId),
        arm_id: row.get(7)?,
        observed_unix_seconds: row.get(8)?,
        recorded_seq: row.get(9)?,
        change,
    })
}

fn usage_from_row(row: &rusqlite::Row<'_>) -> Result<WorkUsage, rusqlite::Error> {
    Ok(WorkUsage {
        work_id: WorkId(row.get::<_, String>(0)?),
        fix_invocations_used: row.get(1)?,
        transport_retries_used: row.get(2)?,
        equivalent_failure_streak: row.get(3)?,
        equivalent_signature: row.get(4)?,
        // `automatic_seconds_used` stays unselected: the column is a
        // retired slot (#817); the consumed figure derives from
        // `first_dispatch_unix_seconds` and `human_wait_seconds_total`.
        first_dispatch_unix_seconds: row.get(5)?,
        last_dispatch_unix_seconds: row.get(6)?,
        last_progress_unix_seconds: row.get(7)?,
        human_wait_seconds_total: row.get::<_, i64>(8)? as u64,
        last_progress_basis: row
            .get::<_, Option<String>>(9)?
            .and_then(|s| MaterialProgressBasis::parse(&s)),
        // NULL on rows migrated from a pre-cursor store — the pair then
        // sorts least-recently-serviced until its first service lands.
        merge_check_services: row
            .get::<_, Option<String>>(10)?
            .map(|s| de_row(&s))
            .transpose()?
            .unwrap_or_default(),
        // Same NULL decode: a source on a migrated row sorts
        // least-recently-serviced until its first service lands (#809).
        source_refresh_services: row
            .get::<_, Option<String>>(11)?
            .map(|s| de_row(&s))
            .transpose()?
            .unwrap_or_default(),
        // NULL on rows migrated from a pre-#831 store — the open
        // execution-less wait simply reads unset, as before the field
        // existed.
        human_wait_open_since_unix_seconds: row.get(12)?,
        // NULL on rows migrated from a pre-#831 store: a pre-dispatch
        // pause span (#710) may already sit in human_wait_seconds_total,
        // but the baseline cannot be reconstructed for an already-
        // dispatched row — it reads as 0, preserving the pre-#831
        // derivation (no retroactive usage correction).
        human_wait_seconds_at_first_dispatch: row.get::<_, Option<i64>>(13)?.map(|v| v as u64),
        // Same NULL decode: a pair on a migrated row sorts
        // least-recently-serviced until its first poll lands (#852).
        change_poll_services: row
            .get::<_, Option<String>>(14)?
            .map(|s| de_row(&s))
            .transpose()?
            .unwrap_or_default(),
        poll_enqueues: row
            .get::<_, Option<String>>(15)?
            .map(|s| de_row(&s))
            .transpose()?
            .unwrap_or_default(),
        advisory_transport_retries_used: row.get::<_, Option<i64>>(16)?.map_or(Ok(0), |v| {
            u32::try_from(v).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(16, v))
        })?,
    })
}

const USAGE_COLS: &str = "work_id, fix_invocations_used, transport_retries_used, \
    equivalent_failure_streak, equivalent_signature, \
    first_dispatch_unix_seconds, last_dispatch_unix_seconds, \
    last_progress_unix_seconds, \
    human_wait_seconds_total, last_progress_basis, merge_check_services, \
    source_refresh_services, human_wait_open_since_unix_seconds, \
    human_wait_seconds_at_first_dispatch, change_poll_services, poll_enqueues, \
    advisory_transport_retries_used";

fn write_execution(tx: &Tx<'_>, e: &Execution) -> Result<(), StoreError> {
    tx.exec(
        "INSERT INTO executions (id, work_id, ordinal, state, waiting_reason, \
         desired_action, terminal_code, pause_reason, repair_prerequisites, \
         outcome, enqueued_seq, allowed_effects, input, budget, \
         invocations_used, review_rounds_used, started_seq, \
         started_unix_seconds, recovery_attempts_used, \
         recovery_deadline_unix_seconds, uncertain_since_unix_seconds, \
         paused_since_unix_seconds, paused_seconds_total, next_role, \
         resume_note, stop_cause, paused_waiting_reason) \
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24,?25,?26,?27)",
        params![
            e.id.0,
            e.work_id.0,
            e.ordinal,
            tag(&e.state),
            e.waiting_reason.as_ref().map(tag),
            e.desired_action.as_ref().map(tag),
            e.terminal_code,
            e.pause_reason,
            json(&e.repair_prerequisites)?,
            e.outcome.as_ref().map(json).transpose()?,
            e.enqueued_seq,
            json(&e.allowed_effects)?,
            json(&e.input)?,
            json(&e.budget)?,
            e.invocations_used,
            e.review_rounds_used,
            e.started_seq,
            e.started_unix_seconds,
            e.recovery_attempts_used,
            e.recovery_deadline_unix_seconds,
            e.uncertain_since_unix_seconds,
            e.paused_since_unix_seconds,
            e.paused_seconds_total as i64,
            e.next_role.as_ref().map(tag),
            e.resume_note,
            e.stop_cause,
            e.paused_waiting_reason.as_ref().map(tag),
        ],
    )?;
    Ok(())
}

fn update_execution(
    tx: &Tx<'_>,
    e: &Execution,
    expected: &ExecutionState,
) -> Result<(), StoreError> {
    let n = tx.exec(
        "UPDATE executions SET state=?4, waiting_reason=?5, desired_action=?6, \
         terminal_code=?7, pause_reason=?8, repair_prerequisites=?9, outcome=?10, \
         enqueued_seq=?11, allowed_effects=?12, input=?13, budget=?14, \
         invocations_used=?15, review_rounds_used=?16, started_seq=?17, \
         started_unix_seconds=?18, recovery_attempts_used=?19, \
         recovery_deadline_unix_seconds=?20, uncertain_since_unix_seconds=?21, \
         paused_since_unix_seconds=?22, paused_seconds_total=?23, next_role=?24, \
         resume_note=?25, stop_cause=?26, paused_waiting_reason=?27 \
         WHERE id=?1 AND work_id=?2 AND ordinal=?3 AND state=?28",
        params![
            e.id.0,
            e.work_id.0,
            e.ordinal,
            tag(&e.state),
            e.waiting_reason.as_ref().map(tag),
            e.desired_action.as_ref().map(tag),
            e.terminal_code,
            e.pause_reason,
            json(&e.repair_prerequisites)?,
            e.outcome.as_ref().map(json).transpose()?,
            e.enqueued_seq,
            json(&e.allowed_effects)?,
            json(&e.input)?,
            json(&e.budget)?,
            e.invocations_used,
            e.review_rounds_used,
            e.started_seq,
            e.started_unix_seconds,
            e.recovery_attempts_used,
            e.recovery_deadline_unix_seconds,
            e.uncertain_since_unix_seconds,
            e.paused_since_unix_seconds,
            e.paused_seconds_total as i64,
            e.next_role.as_ref().map(tag),
            e.resume_note,
            e.stop_cause,
            e.paused_waiting_reason.as_ref().map(tag),
            tag(expected),
        ],
    )?;
    if n == 0 {
        let current = tx
            .tx
            .query_row(
                "SELECT state FROM executions WHERE id=?1",
                params![e.id.0],
                |r| r.get::<_, String>(0),
            )
            .optional()
            .map_err(map_err)?
            .map(|s| untag::<ExecutionState>(&s).map_err(internal))
            .transpose()?
            .unwrap_or(ExecutionState::Cancelled);
        return Err(StoreError::StateConflict {
            execution_id: e.id.clone(),
            current_state: current,
        });
    }
    // A non-holding state carries no capacity slot: the release is bound
    // to the durable transition itself, not to whether the deciding path
    // remembered to push `Effect::ReleaseSlot` — a path that skipped it
    // (or a `paused`/`queued` Execution still holding a retained row)
    // would otherwise leak the slot forever. #593 bound the release to
    // terminal transitions; #324 generalizes the same rule to every
    // non-holding state — `paused` and `queued` provably hold none
    // (`ExecutionState::holds_capacity` is the one accounting rule), so
    // a transition into either frees a retained row the same commit.
    // The release is a logged one: `release_slot` records it on
    // `event_log` when a held row is freed.
    //
    // The claim side binds the same way (#324 review): a holding-state
    // resident with no row — a `queued`/`paused` Execution suppressed or
    // discharged into `waiting` — claims a free row in the transition's
    // own commit, so the accounting rule's "waiting holds one slot" is a
    // ledger fact and not only a release boundary. A pool at or over the
    // configured limit claims nothing — the held count, not just a free
    // row below the bound, decides; shrink overhang leaves `used` at or
    // over the limit and the transition is correctness-mandatory and
    // cannot be refused — the resident lands `unbacked` and re-claims on
    // a later update or competes at re-admission.
    // The claim is logged the same way: `claim_free_slot` records it on
    // `event_log` when a row is taken.
    if !e.state.holds_capacity() {
        release_slot(tx, &e.id)?;
    } else {
        claim_free_slot(tx, &e.id)?;
    }
    Ok(())
}

/// Free `execution_id`'s held capacity-slot row, if any. The release —
/// whether applied as `Effect::ReleaseSlot` or bound to a terminal
/// `UpdateExecution` — appends a `release_slot` effect record to
/// `event_log` exactly when a held row is freed, so the log never
/// diverges from the live table: each release is recorded once,
/// whoever performed it, and a release that finds nothing held mints
/// no record (#593).
fn release_slot(tx: &Tx<'_>, execution_id: &ExecutionId) -> Result<(), StoreError> {
    let n = tx.exec(
        "UPDATE capacity_slots SET execution_id=NULL WHERE execution_id=?1",
        params![execution_id.0],
    )?;
    if n > 0 {
        tx.exec(
            "INSERT INTO event_log (kind, payload) VALUES (?1, ?2)",
            params![
                "effect",
                json(&Effect::ReleaseSlot {
                    execution_id: execution_id.clone(),
                })?,
            ],
        )?;
    }
    Ok(())
}

/// Claim a free capacity-slot row for `execution_id` when it holds none
/// — the conditional mirror of [`release_slot`], bound to the same
/// durable transition (#324 review). A `waiting` resident's `waiting →
/// queued` requeue releases and re-claims at admission; a resident that
/// never passed admission would otherwise sit in a holding state the
/// accounting rule counts without the row to back it. A holder keeps
/// its single row (the `NOT EXISTS` guard — `Effect::ClaimSlot` stays
/// the explicit, error-on-full claim), and a pool at or over the
/// configured limit claims nothing: saturation is the held-count rule
/// admission enforces (`slot_holders().len() >= slot_limit()`), so a
/// free row below the bound does not alone authorize a claim — after a
/// shrink leaves rows held past the bound, a free low row would
/// otherwise push `used` above the limit the configuration sets.
/// The claim is a logged one — an `Effect::ClaimSlot` record lands on
/// `event_log` exactly when a row is taken, so the audit log never
/// diverges from the live table (the log records the mutation, not the
/// attempt, same as the release side).
fn claim_free_slot(tx: &Tx<'_>, execution_id: &ExecutionId) -> Result<(), StoreError> {
    let n = tx.exec(
        "UPDATE capacity_slots SET execution_id=?1 \
         WHERE slot_id = (SELECT slot_id FROM capacity_slots \
                          WHERE execution_id IS NULL AND slot_id < ?2 \
                          LIMIT 1) \
         AND NOT EXISTS (SELECT 1 FROM capacity_slots WHERE execution_id=?1) \
         AND (SELECT COUNT(*) FROM capacity_slots \
              WHERE execution_id IS NOT NULL) < ?2",
        params![execution_id.0, i64::from(tx.slot_limit()?)],
    )?;
    if n > 0 {
        tx.exec(
            "INSERT INTO event_log (kind, payload) VALUES (?1, ?2)",
            params![
                "effect",
                json(&Effect::ClaimSlot {
                    execution_id: execution_id.clone(),
                })?,
            ],
        )?;
    }
    Ok(())
}

fn update_work(tx: &Tx<'_>, work: &Work, expected: u64) -> Result<(), StoreError> {
    let n = tx.exec(
        "UPDATE works SET version=?2, binding=?3, spec=?4, approved_spec=?5, \
         source_gate=?6, policy=?7, change_binding=?8, terminal_intent=?10, \
         terminal_intent_seq=?11 WHERE id=?1 AND version=?9",
        params![
            work.id.0,
            work.version as i64,
            json(&work.binding)?,
            work.spec as i64,
            work.approved_spec as i64,
            tag(&work.source_gate),
            json(&work.policy)?,
            opt_json(&work.change_binding)?,
            expected as i64,
            work.terminal_intent.as_ref().map(tag),
            work.terminal_intent_seq,
        ],
    )?;
    if n == 0 {
        let current: u64 = tx
            .tx
            .query_row(
                "SELECT version FROM works WHERE id=?1",
                params![work.id.0],
                |r| r.get::<_, i64>(0),
            )
            .optional()
            .map_err(map_err)?
            .unwrap_or(0) as u64;
        return Err(StoreError::VersionConflict {
            work_id: work.id.clone(),
            current_version: current,
        });
    }
    Ok(())
}

fn insert_spec(tx: &Tx<'_>, spec: &SpecSnapshot) -> Result<(), StoreError> {
    tx.exec(
        "INSERT INTO specs (work_id, revision, payload, digest, approved_by, \
         recorded_seq) VALUES (?1,?2,?3,?4,?5,?6)",
        params![
            spec.work_id.0,
            spec.revision as i64,
            json(&spec.payload)?,
            spec.digest,
            json(&spec.approved_by)?,
            spec.recorded_seq,
        ],
    )?;
    Ok(())
}

fn insert_claims(
    tx: &Tx<'_>,
    work_id: &WorkId,
    issues: &[workloop_core::identity::IssueRef],
) -> Result<(), StoreError> {
    for issue in issues {
        tx.exec(
            "INSERT INTO issue_claims (issue_key, issue, work_id) \
             VALUES (?1,?2,?3)",
            params![issue_key(issue), json(issue)?, work_id.0],
        )?;
    }
    Ok(())
}

impl ReadView for Tx<'_> {
    fn store_id(&self) -> Result<StoreId, StoreError> {
        let s: String = self
            .tx
            .query_row(
                "SELECT value FROM store_meta WHERE key='store_id'",
                [],
                |r| r.get(0),
            )
            .map_err(map_err)?;
        Ok(StoreId::trusted(s))
    }

    fn retained_body_entry(
        &self,
        body_id: &str,
    ) -> Result<Option<workloop_core::store::BodyCatalogEntry>, StoreError> {
        self.query_opt(
            "SELECT body_id, category, path, bytes, state, pinned \
             FROM body_catalog WHERE body_id=?1",
            params![body_id],
            |r| {
                Ok(workloop_core::store::BodyCatalogEntry {
                    body_id: r.get(0)?,
                    category: r.get(1)?,
                    path: r.get(2)?,
                    bytes: r.get::<_, i64>(3)?.max(0) as u64,
                    state: r.get(4)?,
                    pinned: r.get::<_, i64>(5)? != 0,
                })
            },
        )
    }

    fn retained_body_entry_at(
        &self,
        category: &str,
        path: &str,
    ) -> Result<Option<workloop_core::store::BodyCatalogEntry>, StoreError> {
        self.query_opt(
            "SELECT body_id, category, path, bytes, state, pinned \
             FROM body_catalog WHERE category=?1 AND path=?2",
            params![category, path],
            |r| {
                Ok(workloop_core::store::BodyCatalogEntry {
                    body_id: r.get(0)?,
                    category: r.get(1)?,
                    path: r.get(2)?,
                    bytes: r.get::<_, i64>(3)?.max(0) as u64,
                    state: r.get(4)?,
                    pinned: r.get::<_, i64>(5)? != 0,
                })
            },
        )
    }

    fn read_retained_body(
        &self,
        category: &str,
        path: &str,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        let Some(entry) = self.retained_body_entry_at(category, path)? else {
            return Ok(None);
        };
        if entry.state != "present" {
            return Ok(None);
        }
        let root: Option<String> = self.query_opt(
            "SELECT value FROM store_meta WHERE key='body_root'",
            [],
            |r| r.get(0),
        )?;
        let Some(root) = root else {
            return Ok(None);
        };
        let raw = std::path::Path::new(&entry.path);
        if raw.as_os_str().is_empty()
            || raw.components().any(|c| {
                matches!(
                    c,
                    std::path::Component::ParentDir
                        | std::path::Component::RootDir
                        | std::path::Component::Prefix(_)
                )
            })
        {
            return Ok(None);
        }
        let root = std::path::PathBuf::from(root);
        let file = root.join(raw);
        if file == root {
            return Ok(None);
        }
        let Ok(bytes) = std::fs::read(&file) else {
            return Ok(None);
        };
        if bytes.len() as u64 != entry.bytes
            || workloop_core::store::retained_body_content_id(&bytes) != entry.body_id
        {
            return Ok(None);
        }
        Ok(Some(bytes))
    }

    fn stored_decision(
        &self,
        origin: &Origin,
        actor: &Actor,
        idempotency_key: &str,
    ) -> Result<Option<(String, CommandDecision)>, StoreError> {
        let actor_kind = tag(&actor.kind);
        self.query_opt(
            "SELECT payload_digest, decision FROM commands \
             WHERE origin=?1 AND actor_kind=?2 AND actor_id=?3 AND idempotency_key=?4",
            params![origin.0, actor_kind, actor.external_id, idempotency_key],
            |row| Ok((row.get::<_, String>(0)?, de_row(&row.get::<_, String>(1)?)?)),
        )
    }

    fn decided_idempotency_keys(
        &self,
        origin: &Origin,
        actor: &Actor,
        prefix: &str,
        limit: u32,
    ) -> Result<Vec<String>, StoreError> {
        let actor_kind = tag(&actor.kind);
        // Range-scan the unique (origin, actor_kind, actor_id,
        // idempotency_key) index instead of materializing the whole
        // unpruned ledger; `LIMIT` bounds how many keys cross into
        // Rust. An empty prefix has no meaningful upper bound, and a
        // non-ASCII prefix cannot be byte-incremented safely.
        let Some(upper) = prefix_upper_bound(prefix) else {
            return Ok(Vec::new());
        };
        self.query_all(
            "SELECT idempotency_key FROM commands \
             WHERE origin=?1 AND actor_kind=?2 AND actor_id=?3 \
               AND idempotency_key >= ?4 AND idempotency_key < ?5 \
             ORDER BY idempotency_key LIMIT ?6",
            params![
                origin.0,
                actor_kind,
                actor.external_id,
                prefix,
                upper,
                limit
            ],
            |row| row.get(0),
        )
    }

    fn pin_releases(
        &self,
        origin: &Origin,
        actor: &Actor,
        base_key: &str,
    ) -> Result<Vec<IntakePinRelease>, StoreError> {
        let actor_kind = tag(&actor.kind);
        self.query_all(
            "SELECT release_id, base_key, released_key, generation, \
                    released_command_id, released_work_id, recorded_seq, \
                    recorded_unix_seconds \
             FROM intake_pin_releases \
             WHERE origin=?1 AND actor_kind=?2 AND actor_id=?3 AND base_key=?4 \
             ORDER BY generation",
            params![origin.0, actor_kind, actor.external_id, base_key],
            |row| {
                Ok(IntakePinRelease {
                    release_id: row.get(0)?,
                    origin: origin.clone(),
                    actor: actor.clone(),
                    base_key: row.get(1)?,
                    released_key: row.get(2)?,
                    generation: row.get::<_, i64>(3)? as u64,
                    released_command_id: CommandId(row.get(4)?),
                    released_work_id: row.get::<_, Option<String>>(5)?.map(WorkId),
                    recorded_seq: row.get(6)?,
                    recorded_unix_seconds: row.get(7)?,
                })
            },
        )
    }

    fn decision_key_for_work(
        &self,
        origin: &Origin,
        actor: &Actor,
        work_id: &WorkId,
    ) -> Result<Option<(String, CommandDecision)>, StoreError> {
        let actor_kind = tag(&actor.kind);
        self.query_opt(
            "SELECT idempotency_key, decision FROM commands \
             WHERE origin=?1 AND actor_kind=?2 AND actor_id=?3 \
               AND idempotency_key LIKE 'proposal/%' \
               AND json_extract(decision, '$.work_id')=?4 \
             ORDER BY seq LIMIT 1",
            params![origin.0, actor_kind, actor.external_id, work_id.0],
            |row| Ok((row.get(0)?, de_row(&row.get::<_, String>(1)?)?)),
        )
    }

    fn command_decision(
        &self,
        command_id: &CommandId,
    ) -> Result<Option<CommandDecision>, StoreError> {
        self.query_opt(
            "SELECT decision FROM commands WHERE command_id=?1",
            params![command_id.0],
            |row| de_row(&row.get::<_, String>(0)?),
        )
    }

    fn work(&self, work_id: &WorkId) -> Result<Option<Work>, StoreError> {
        self.query_opt(
            &format!("SELECT {WORK_COLS} FROM works WHERE id=?1"),
            params![work_id.0],
            work_from_row,
        )
    }

    fn spec(
        &self,
        work_id: &WorkId,
        revision: Option<SpecRevision>,
    ) -> Result<Option<SpecSnapshot>, StoreError> {
        match revision {
            Some(rev) => self.query_opt(
                "SELECT work_id, revision, payload, digest, approved_by, \
                 recorded_seq FROM specs WHERE work_id=?1 AND revision=?2",
                params![work_id.0, rev as i64],
                spec_from_row,
            ),
            None => self.query_opt(
                "SELECT s.work_id, s.revision, s.payload, s.digest, \
                 s.approved_by, s.recorded_seq FROM specs s \
                 JOIN works w ON w.id = s.work_id AND w.spec = s.revision \
                 WHERE s.work_id=?1",
                params![work_id.0],
                spec_from_row,
            ),
        }
    }

    fn execution(&self, execution_id: &ExecutionId) -> Result<Option<Execution>, StoreError> {
        self.query_opt(
            &format!("SELECT {EXECUTION_COLS} FROM executions WHERE id=?1"),
            params![execution_id.0],
            execution_from_row,
        )
    }

    fn active_execution(&self, work_id: &WorkId) -> Result<Option<Execution>, StoreError> {
        self.query_opt(
            &format!(
                "SELECT {EXECUTION_COLS} FROM executions WHERE work_id=?1 \
                 AND state NOT IN ('succeeded','failed','cancelled')"
            ),
            params![work_id.0],
            execution_from_row,
        )
    }

    fn executions_for_work(&self, work_id: &WorkId) -> Result<Vec<Execution>, StoreError> {
        self.query_all(
            &format!("SELECT {EXECUTION_COLS} FROM executions WHERE work_id=?1 ORDER BY ordinal"),
            params![work_id.0],
            execution_from_row,
        )
    }

    fn queued_executions(&self) -> Result<Vec<Execution>, StoreError> {
        self.query_all(
            &format!(
                "SELECT {EXECUTION_COLS} FROM executions WHERE state='queued' \
                 ORDER BY enqueued_seq"
            ),
            [],
            execution_from_row,
        )
    }

    fn issue_refs(
        &self,
        work_id: &WorkId,
    ) -> Result<Vec<workloop_core::identity::IssueRef>, StoreError> {
        self.query_all(
            "SELECT issue FROM work_issue_refs WHERE work_id=?1 ORDER BY issue_key",
            params![work_id.0],
            |row| de_row(&row.get::<_, String>(0)?),
        )
    }

    fn issue_claim(
        &self,
        issue: &workloop_core::identity::IssueRef,
    ) -> Result<Option<WorkId>, StoreError> {
        // Rows persisted before host canonicalization carry the raw
        // endpoint spelling in both the key and the document, so the
        // match is on the canonical identity rather than the stored
        // key bytes. `issue_claims` holds only active claims — the
        // scan stays small.
        let want = canonical_issue(issue);
        let rows = self.query_all("SELECT issue, work_id FROM issue_claims", [], |row| {
            Ok((
                de_row::<workloop_core::identity::IssueRef>(&row.get::<_, String>(0)?)?,
                WorkId(row.get::<_, String>(1)?),
            ))
        })?;
        Ok(rows
            .into_iter()
            .find(|(stored, _)| canonical_issue(stored) == want)
            .map(|(_, work_id)| work_id))
    }

    fn work_usage(&self, work_id: &WorkId) -> Result<Option<WorkUsage>, StoreError> {
        self.query_opt(
            &format!("SELECT {USAGE_COLS} FROM work_usage WHERE work_id=?1"),
            params![work_id.0],
            usage_from_row,
        )
    }

    fn reservation(&self, resource_key: &str) -> Result<Option<ResourceReservation>, StoreError> {
        self.query_opt(
            "SELECT resource_key, resource, holder, expires_at_unix_seconds \
             FROM resource_reservations WHERE resource_key=?1",
            params![resource_key],
            |row| {
                Ok(ResourceReservation {
                    resource_key: row.get(0)?,
                    resource: de_row(&row.get::<_, String>(1)?)?,
                    holder: de_row(&row.get::<_, String>(2)?)?,
                    expires_at_unix_seconds: row.get(3)?,
                })
            },
        )
    }

    fn reservations(&self) -> Result<Vec<ResourceReservation>, StoreError> {
        self.query_all(
            "SELECT resource_key, resource, holder, expires_at_unix_seconds \
             FROM resource_reservations",
            [],
            |row| {
                Ok(ResourceReservation {
                    resource_key: row.get(0)?,
                    resource: de_row(&row.get::<_, String>(1)?)?,
                    holder: de_row(&row.get::<_, String>(2)?)?,
                    expires_at_unix_seconds: row.get(3)?,
                })
            },
        )
    }

    fn slot_limit(&self) -> Result<u32, StoreError> {
        // The effective limit is the last configured capacity — the
        // row count can exceed it while slots beyond the shrink point
        // remain held.
        let configured: Option<String> = self
            .tx
            .query_row(
                "SELECT value FROM store_meta WHERE key='configured_capacity'",
                [],
                |r| r.get(0),
            )
            .optional()
            .map_err(map_err)?;
        match configured {
            Some(value) => value.parse::<u32>().map_err(|_| StoreError::Internal {
                detail: format!("corrupt configured_capacity: {value:?}"),
            }),
            None => {
                let n: i64 = self
                    .tx
                    .query_row("SELECT COUNT(*) FROM capacity_slots", [], |r| r.get(0))
                    .map_err(map_err)?;
                Ok(n as u32)
            }
        }
    }

    fn slot_holders(&self) -> Result<Vec<(ExecutionId, EventSequence)>, StoreError> {
        // LEFT JOIN: a held row whose `execution_id` names no Execution
        // is the unaccountable-leak shape (#324) — it physically blocks
        // claims, so the holder set must surface it (with `since` -1)
        // rather than the inner join silently hiding it.
        self.query_all(
            "SELECT s.execution_id, COALESCE(e.enqueued_seq, -1) FROM capacity_slots s \
             LEFT JOIN executions e ON e.id = s.execution_id \
             WHERE s.execution_id IS NOT NULL",
            [],
            |row| Ok((ExecutionId(row.get::<_, String>(0)?), row.get::<_, i64>(1)?)),
        )
    }

    fn pending_requests(&self) -> Result<Vec<InvocationRequest>, StoreError> {
        self.query_all(
            "SELECT request_id, work_id, execution_id, role, spec_revision, \
             payload, adapter_binding, placement_binding, resume_note \
             FROM invocation_requests \
             WHERE consumed=0 ORDER BY rowid",
            [],
            request_from_row,
        )
    }

    fn requests_for_execution(
        &self,
        execution_id: &ExecutionId,
    ) -> Result<Vec<InvocationRequest>, StoreError> {
        self.query_all(
            "SELECT request_id, work_id, execution_id, role, spec_revision, \
             payload, adapter_binding, placement_binding, resume_note \
             FROM invocation_requests \
             WHERE execution_id=?1 ORDER BY rowid",
            params![execution_id.0],
            request_from_row,
        )
    }

    fn request(&self, request_id: &str) -> Result<Option<InvocationRequest>, StoreError> {
        self.query_opt(
            "SELECT request_id, work_id, execution_id, role, spec_revision, \
             payload, adapter_binding, placement_binding, resume_note \
             FROM invocation_requests WHERE request_id=?1",
            params![request_id],
            request_from_row,
        )
    }

    fn invocations_for_execution(
        &self,
        execution_id: &ExecutionId,
    ) -> Result<Vec<Invocation>, StoreError> {
        self.query_all(
            &format!(
                "SELECT {INVOCATION_COLS} FROM invocations \
                      WHERE execution_id=?1 ORDER BY rowid"
            ),
            params![execution_id.0],
            invocation_from_row,
        )
    }

    fn invocation_for_request(&self, request_id: &str) -> Result<Option<Invocation>, StoreError> {
        self.query_opt(
            &format!("SELECT {INVOCATION_COLS} FROM invocations WHERE request_id=?1"),
            params![request_id],
            invocation_from_row,
        )
    }

    fn unresolved_invocations(&self) -> Result<Vec<Invocation>, StoreError> {
        self.query_all(
            &format!(
                "SELECT {INVOCATION_COLS} FROM invocations \
                      WHERE state IN ('prepared','running','unknown') ORDER BY rowid"
            ),
            [],
            invocation_from_row,
        )
    }

    fn pending_report_invocations(&self) -> Result<Vec<Invocation>, StoreError> {
        // Resolved v2 Invocations carrying a terminal process
        // observation for the launched process but no accepted report
        // fact: the durable retry set for a crash between the terminal
        // commit and report ingestion. The launch acceptance is either
        // a recorded `running` fact or the identity durably persisted
        // on the Invocation row when that observation was lost. The
        // order and identity checks are re-evaluated in Rust before
        // collection; this query only bounds the candidate set so a
        // pass never scans all history.
        self.query_all(
            &format!(
                "SELECT {INVOCATION_COLS} FROM invocations i \
                 WHERE i.state IN ('done','abandoned') \
                   AND EXISTS (SELECT 1 FROM worker_request_bodies b \
                               WHERE b.request_id=i.request_id) \
                   AND EXISTS (SELECT 1 FROM observations t \
                               WHERE t.subject_execution_id=i.execution_id \
                                 AND json_extract(t.fact,'$.kind')='process_state' \
                                 AND json_extract(t.fact,'$.state')='exited' \
                                 AND json_extract(t.fact,'$.invocation_id')=i.id \
                                 AND ((i.process_identity IS NOT NULL \
                                       AND json_extract(t.fact,'$.process_identity')=\
                                           CAST(json_extract(i.process_identity,'$.pid') AS TEXT) || '@' || \
                                           json_extract(i.process_identity,'$.started_at')) \
                                      OR EXISTS (SELECT 1 FROM observations o \
                                                 WHERE o.subject_execution_id=i.execution_id \
                                                   AND o.id < t.id \
                                                   AND json_extract(o.fact,'$.kind')='process_state' \
                                                   AND json_extract(o.fact,'$.state')='running' \
                                                   AND json_extract(o.fact,'$.invocation_id')=i.id \
                                                   AND json_extract(o.fact,'$.process_identity')<>'' \
                                                   AND json_extract(o.fact,'$.process_identity')=\
                                                       json_extract(t.fact,'$.process_identity')))) \
                   AND NOT EXISTS (SELECT 1 FROM observations r \
                                   WHERE r.subject_execution_id=i.execution_id \
                                     AND json_extract(r.fact,'$.kind')='worker_report' \
                                     AND json_extract(r.fact,'$.invocation_id')=i.id) \
                 ORDER BY i.rowid"
            ),
            [],
            invocation_from_row,
        )
    }

    fn works(&self) -> Result<Vec<Work>, StoreError> {
        self.query_all(
            &format!("SELECT {WORK_COLS} FROM works ORDER BY created_seq"),
            [],
            work_from_row,
        )
    }

    fn works_bound_to_change(
        &self,
        repository: &workloop_core::identity::RepositoryRef,
        change_request: &str,
    ) -> Result<Vec<Work>, StoreError> {
        // The predicate narrows on the host-insensitive repository id:
        // the stored adoption record may carry a pre-unification host
        // spelling that deserializes to the canonical ref, so the whole
        // `$.change.repository` JSON text must not be compared — the
        // caller confirms the exact (canonicalized) change equality.
        // A malformed legacy adoption record is skipped rather than
        // aborting the arm's wait-linkage re-check.
        self.query_some(
            &format!(
                "SELECT {WORK_COLS} FROM works \
                      WHERE json_extract(CASE WHEN json_valid(change_binding) \
                          THEN change_binding END, '$.change.repository.repository') = ?1 \
                        AND json_extract(CASE WHEN json_valid(change_binding) \
                          THEN change_binding END, '$.change.change_request') = ?2 \
                      ORDER BY created_seq"
            ),
            params![repository.repository.as_str(), change_request],
            work_from_row_or_skip,
        )
    }

    fn nonterminal_executions(&self) -> Result<Vec<Execution>, StoreError> {
        self.query_all(
            &format!(
                "SELECT {EXECUTION_COLS} FROM executions \
                      WHERE state NOT IN ('succeeded','failed','cancelled') \
                      ORDER BY enqueued_seq"
            ),
            [],
            execution_from_row,
        )
    }

    fn stop_intent(&self, invocation_id: &InvocationId) -> Result<Option<StopIntent>, StoreError> {
        self.query_opt(
            "SELECT invocation_id, identities, recorded_seq \
             FROM stop_intents WHERE invocation_id=?1",
            params![invocation_id.0],
            |row| {
                Ok(StopIntent {
                    invocation_id: InvocationId(row.get::<_, String>(0)?),
                    identities: de_row(&row.get::<_, String>(1)?)?,
                    recorded_seq: row.get(2)?,
                })
            },
        )
    }

    fn worker_request_export(
        &self,
        request_id: &str,
    ) -> Result<Option<WorkerRequestExport>, StoreError> {
        self.query_opt(
            &format!(
                "SELECT {WORKER_REQUEST_EXPORT_COLS} FROM worker_request_exports \
                 WHERE request_id=?1"
            ),
            params![request_id],
            worker_request_export_from_row,
        )
    }

    fn worker_request_body(
        &self,
        request_id: &str,
    ) -> Result<Option<workloop_core::worker_v2::WorkerRequestBody>, StoreError> {
        let body = self.query_opt(
            &format!(
                "SELECT {WORKER_REQUEST_BODY_COLS} FROM worker_request_bodies \
                 WHERE request_id=?1"
            ),
            params![request_id],
            worker_request_body_from_row,
        )?;
        // The durable body is replayed verbatim, so the read re-checks
        // the recorded format and digest: a tampered or foreign-version
        // row is corrupt, never replayable — and never silently absent,
        // which would downgrade the dispatch onto the legacy v1 path.
        match body {
            Some(body) if body.verifies() => Ok(Some(body)),
            Some(_) => Err(StoreError::Internal {
                detail: format!("worker request body {request_id} failed integrity verification"),
            }),
            None => Ok(None),
        }
    }

    fn executor_binding(
        &self,
        request_id: &str,
    ) -> Result<Option<workloop_core::executor::ExecutorBinding>, StoreError> {
        let binding = self.query_opt(
            &format!("SELECT {EXECUTOR_BINDING_COLS} FROM executor_bindings WHERE request_id=?1"),
            params![request_id],
            executor_binding_from_row,
        )?;
        // A durable binding is dispatched under verbatim, so the read
        // re-checks the recorded digest and fields: a tampered or
        // foreign row is corrupt — an error, never a silently absent
        // binding the caller could misread as "request not remote".
        match binding {
            Some(binding) if binding.verifies() => Ok(Some(binding)),
            Some(_) => Err(StoreError::Internal {
                detail: format!("executor binding {request_id} failed integrity verification"),
            }),
            None => Ok(None),
        }
    }

    fn executor_operation(
        &self,
        request_id: &str,
        operation_id: &str,
    ) -> Result<Option<workloop_core::executor::ExecutorOperation>, StoreError> {
        let operation = self.query_opt(
            &format!(
                "SELECT {EXECUTOR_OPERATION_COLS} FROM executor_operations \
                 WHERE request_id=?1 AND operation_id=?2"
            ),
            params![request_id, operation_id],
            executor_operation_from_row,
        )?;
        match operation {
            Some(operation) if operation.verifies() => Ok(Some(operation)),
            Some(_) => Err(StoreError::Internal {
                detail: format!(
                    "executor operation {request_id}/{operation_id} failed integrity verification"
                ),
            }),
            None => Ok(None),
        }
    }

    fn executor_operations_for_request(
        &self,
        request_id: &str,
    ) -> Result<Vec<workloop_core::executor::ExecutorOperation>, StoreError> {
        let operations = self.query_all(
            // Issue order — the record lands before its send, so
            // insertion order is mint order. `operation_id` text
            // order cannot stand in for it: `prepare:9` sorts after
            // `prepare:12`, and the replay/`find_receipt` readers
            // take first/last by this sequence.
            &format!(
                "SELECT {EXECUTOR_OPERATION_COLS} FROM executor_operations \
                 WHERE request_id=?1 ORDER BY rowid"
            ),
            params![request_id],
            executor_operation_from_row,
        )?;
        // One corrupt row corrupts the replay set as a whole — a
        // restart must never reconcile from a partially forged ledger.
        for operation in &operations {
            if !operation.verifies() {
                return Err(StoreError::Internal {
                    detail: format!(
                        "executor operation {request_id}/{} failed integrity verification",
                        operation.operation_id
                    ),
                });
            }
        }
        Ok(operations)
    }

    fn executor_operations_for_requests(
        &self,
        request_ids: &[String],
    ) -> Result<Vec<workloop_core::executor::ExecutorOperation>, StoreError> {
        if request_ids.is_empty() {
            return Ok(Vec::new());
        }
        let marks = request_ids
            .iter()
            .map(|_| "?")
            .collect::<Vec<_>>()
            .join(",");
        // Per-request slices keep mint order — `request_id` groups the
        // batch, `rowid` is issue order inside each group.
        let operations = self.query_all(
            &format!(
                "SELECT {EXECUTOR_OPERATION_COLS} FROM executor_operations \
                 WHERE request_id IN ({marks}) ORDER BY request_id, rowid"
            ),
            rusqlite::params_from_iter(request_ids.iter()),
            executor_operation_from_row,
        )?;
        for operation in &operations {
            if !operation.verifies() {
                return Err(StoreError::Internal {
                    detail: format!(
                        "executor operation {}/{} failed integrity verification",
                        operation.request_id, operation.operation_id
                    ),
                });
            }
        }
        Ok(operations)
    }

    fn executor_bindings_for_endpoint(
        &self,
        endpoint_id: &str,
    ) -> Result<Vec<workloop_core::executor::ExecutorBinding>, StoreError> {
        // One read for the endpoint's admission set (contract §2.3):
        // the join resolves each binding's recorded placement, and a
        // binding whose placement cannot be resolved — a missing
        // request row or a null/malformed/executor-less placement or a
        // non-text `$.executor` — is a same-endpoint candidate, never
        // an exclusion: the slot probe fails closed on a writer it
        // cannot attribute.
        let bindings = self.query_all(
            "SELECT b.request_id, b.binding_body, b.binding_digest \
             FROM executor_bindings b \
             LEFT JOIN invocation_requests r ON r.request_id = b.request_id \
             WHERE r.request_id IS NULL \
                OR r.placement_binding IS NULL \
                OR json_valid(r.placement_binding) = 0 \
                OR json_extract(r.placement_binding, '$.executor') IS NULL \
                OR json_type(r.placement_binding, '$.executor') <> 'text' \
                OR json_extract(r.placement_binding, '$.executor') = ?1 \
             ORDER BY b.request_id",
            params![endpoint_id],
            executor_binding_from_row,
        )?;
        for binding in &bindings {
            if !binding.verifies() {
                return Err(StoreError::Internal {
                    detail: format!(
                        "executor binding {} failed integrity verification",
                        binding.request_id
                    ),
                });
            }
        }
        Ok(bindings)
    }

    fn executor_bindings(
        &self,
    ) -> Result<Vec<workloop_core::executor::ExecutorBinding>, StoreError> {
        // Rows are returned verbatim: the reconcile driver verifies each
        // binding's `fields()` per request and fences `record_corrupt`
        // for the one that fails — a single corrupt row must never
        // stall every other bound request's reconciliation.
        self.query_all(
            &format!("SELECT {EXECUTOR_BINDING_COLS} FROM executor_bindings ORDER BY request_id"),
            params![],
            executor_binding_from_row,
        )
    }

    fn executor_reconcile(
        &self,
        request_id: &str,
    ) -> Result<Option<workloop_core::executor::ExecutorReconcile>, StoreError> {
        self.query_opt(
            &format!(
                "SELECT {EXECUTOR_RECONCILE_COLS} FROM executor_reconcile WHERE request_id=?1"
            ),
            params![request_id],
            executor_reconcile_from_row,
        )
    }

    fn verification_run(
        &self,
        verification_id: &str,
    ) -> Result<Option<workloop_core::executor::VerificationRunRecord>, StoreError> {
        let run = self.query_opt(
            &format!(
                "SELECT {VERIFICATION_RUN_COLS} FROM verification_runs WHERE verification_id=?1"
            ),
            params![verification_id],
            verification_run_from_row,
        )?;
        // A row carrying a phase outside the closed vocabulary is
        // corrupt — an error the drive fences on, never a state a
        // resume could silently act on.
        match run {
            Some(run)
                if workloop_core::executor::VERIFICATION_RUN_PHASES
                    .contains(&run.phase.as_str()) =>
            {
                Ok(Some(run))
            }
            Some(run) => Err(StoreError::Internal {
                detail: format!(
                    "verification run {} carries unknown phase {:?}",
                    run.verification_id, run.phase
                ),
            }),
            None => Ok(None),
        }
    }

    fn verification_runs_for_artifact(
        &self,
        artifact_id: &str,
    ) -> Result<Vec<workloop_core::executor::VerificationRunRecord>, StoreError> {
        let runs = self.query_all(
            &format!(
                "SELECT {VERIFICATION_RUN_COLS} FROM verification_runs \
                 WHERE artifact_id=?1 ORDER BY updated_seq"
            ),
            params![artifact_id],
            verification_run_from_row,
        )?;
        for run in &runs {
            if !workloop_core::executor::VERIFICATION_RUN_PHASES.contains(&run.phase.as_str()) {
                return Err(StoreError::Internal {
                    detail: format!(
                        "verification run {} carries unknown phase {:?}",
                        run.verification_id, run.phase
                    ),
                });
            }
        }
        Ok(runs)
    }

    fn live_verification_runs(
        &self,
    ) -> Result<Vec<workloop_core::executor::VerificationRunRecord>, StoreError> {
        let runs = self.query_all(
            &format!(
                "SELECT {VERIFICATION_RUN_COLS} FROM verification_runs \
                 WHERE phase NOT IN ('acknowledged','refused','lost') ORDER BY updated_seq"
            ),
            params![],
            verification_run_from_row,
        )?;
        for run in &runs {
            if !workloop_core::executor::VERIFICATION_RUN_PHASES.contains(&run.phase.as_str()) {
                return Err(StoreError::Internal {
                    detail: format!(
                        "verification run {} carries unknown phase {:?}",
                        run.verification_id, run.phase
                    ),
                });
            }
        }
        Ok(runs)
    }

    fn verification_runs(
        &self,
    ) -> Result<Vec<workloop_core::executor::VerificationRunRecord>, StoreError> {
        let runs = self.query_all(
            &format!("SELECT {VERIFICATION_RUN_COLS} FROM verification_runs ORDER BY updated_seq"),
            params![],
            verification_run_from_row,
        )?;
        for run in &runs {
            if !workloop_core::executor::VERIFICATION_RUN_PHASES.contains(&run.phase.as_str()) {
                return Err(StoreError::Internal {
                    detail: format!(
                        "verification run {} carries unknown phase {:?}",
                        run.verification_id, run.phase
                    ),
                });
            }
        }
        Ok(runs)
    }

    fn executor_collection(
        &self,
        request_id: &str,
    ) -> Result<Option<workloop_core::executor::ExecutorCollection>, StoreError> {
        let collection = self.query_opt(
            &format!(
                "SELECT {EXECUTOR_COLLECTION_COLS} FROM executor_collections \
                 WHERE request_id=?1"
            ),
            params![request_id],
            executor_collection_from_row,
        )?;
        // The durable record is the acknowledgement's only authority,
        // so the read re-checks the self-digest, identity, and the
        // contract collection digest: a tampered row is corrupt — an
        // error, never a silently absent collection the caller could
        // misread as "not yet collected" and duplicate.
        match collection {
            Some(collection) if collection.verifies() => Ok(Some(collection)),
            Some(_) => Err(StoreError::Internal {
                detail: format!("executor collection {request_id} failed integrity verification"),
            }),
            None => Ok(None),
        }
    }

    fn incomplete_executor_collections(
        &self,
    ) -> Result<Vec<workloop_core::executor::ExecutorCollection>, StoreError> {
        let collections = self.query_all(
            &format!(
                "SELECT {EXECUTOR_COLLECTION_COLS} FROM executor_collections \
                 WHERE state NOT IN ('acknowledged','invalid') ORDER BY recorded_seq"
            ),
            params![],
            executor_collection_from_row,
        )?;
        for collection in &collections {
            if !collection.verifies() {
                return Err(StoreError::Internal {
                    detail: format!(
                        "executor collection {} failed integrity verification",
                        collection.request_id
                    ),
                });
            }
        }
        Ok(collections)
    }

    fn artifact_handoff(&self, artifact_id: &str) -> Result<Option<ArtifactHandoff>, StoreError> {
        self.query_opt(
            &format!("SELECT {HANDOFF_COLS} FROM artifact_handoffs WHERE artifact_id=?1"),
            params![artifact_id],
            handoff_from_row,
        )
    }

    fn adopted_artifact(&self, artifact_id: &str) -> Result<Option<AdoptedArtifact>, StoreError> {
        self.query_opt(
            &format!("SELECT {ADOPTED_ARTIFACT_COLS} FROM adopted_artifacts WHERE artifact_id=?1"),
            params![artifact_id],
            adopted_artifact_from_row,
        )
    }

    fn adopted_artifacts_for_work(
        &self,
        work_id: &WorkId,
    ) -> Result<Vec<AdoptedArtifact>, StoreError> {
        self.query_all(
            &format!(
                "SELECT {ADOPTED_ARTIFACT_COLS} FROM adopted_artifacts \
                 WHERE work_id=?1 ORDER BY recorded_seq"
            ),
            params![work_id.0],
            adopted_artifact_from_row,
        )
    }

    fn handoff_for_invocation(
        &self,
        invocation_id: &InvocationId,
    ) -> Result<Option<ArtifactHandoff>, StoreError> {
        self.query_opt(
            &format!(
                "SELECT {HANDOFF_COLS} FROM artifact_handoffs \
                 WHERE invocation_id=?1 ORDER BY artifact_id"
            ),
            params![invocation_id.0],
            handoff_from_row,
        )
    }

    fn incomplete_handoffs(&self) -> Result<Vec<ArtifactHandoff>, StoreError> {
        self.query_all(
            &format!(
                "SELECT {HANDOFF_COLS} FROM artifact_handoffs \
                 WHERE state NOT IN ('acknowledged','invalid') ORDER BY recorded_seq"
            ),
            [],
            handoff_from_row,
        )
    }

    fn verification_results(
        &self,
        artifact_id: &str,
    ) -> Result<Vec<VerificationResult>, StoreError> {
        self.query_all(
            &format!(
                "SELECT {VERIFICATION_COLS} FROM verification_results \
                 WHERE artifact_id=?1 ORDER BY recorded_seq"
            ),
            params![artifact_id],
            verification_from_row,
        )
    }

    fn verification_baselines(
        &self,
        repository: &str,
        base: &str,
    ) -> Result<Vec<VerificationBaseline>, StoreError> {
        self.query_all(
            &format!(
                "SELECT {VERIFICATION_BASELINE_COLS} FROM verification_baselines \
                 WHERE repository=?1 AND base=?2 ORDER BY recorded_seq"
            ),
            params![repository, base],
            baseline_from_row,
        )
    }

    fn artifact_verify_envs(
        &self,
        artifact_id: &str,
    ) -> Result<Vec<ArtifactVerifyEnv>, StoreError> {
        self.query_all(
            &format!(
                "SELECT {VERIFY_ENV_COLS} FROM artifact_verify_envs \
                 WHERE artifact_id=?1 ORDER BY requirement"
            ),
            params![artifact_id],
            verify_env_from_row,
        )
    }

    fn deferrals(&self) -> Result<Vec<Deferral>, StoreError> {
        self.query_all(
            "SELECT execution_id, reason, diagnostic, since_seq FROM deferrals",
            [],
            |row| {
                Ok(Deferral {
                    execution_id: ExecutionId(row.get::<_, String>(0)?),
                    reason: row.get(1)?,
                    diagnostic: row.get(2)?,
                    since_seq: row.get(3)?,
                })
            },
        )
    }

    fn outbox_holds(&self) -> Result<Vec<OutboxHold>, StoreError> {
        self.query_all(
            "SELECT action_id, work_id, kind, reason, \
             since_seq, last_seen_seq FROM outbox_holds ORDER BY action_id",
            [],
            |row| {
                Ok(OutboxHold {
                    action_id: row.get(0)?,
                    work_id: WorkId(row.get(1)?),
                    kind: untag(&row.get::<_, String>(2)?)?,
                    reason: row.get(3)?,
                    since_seq: row.get(4)?,
                    last_seen_seq: row.get(5)?,
                })
            },
        )
    }

    fn recent_events(&self, kind: &str, limit: usize) -> Result<Vec<String>, StoreError> {
        self.query_all(
            "SELECT payload FROM event_log WHERE kind=?1 \
             ORDER BY seq DESC LIMIT ?2",
            params![kind, limit as i64],
            |row| row.get(0),
        )
    }

    fn recent_unscoped_events(
        &self,
        kind: &str,
        evaluated_phase: Option<&str>,
        limit: usize,
    ) -> Result<Vec<String>, StoreError> {
        // `json_valid` guards the `json_extract`: a malformed payload
        // errors the extract instead of yielding NULL, so it is
        // filtered out here rather than failing the scan — the caller
        // still treats it as not-a-report if an implementation passes
        // one through. A `scope` key that is absent or explicit null
        // both mean unscoped. `evaluated_phase` demands a `phases`
        // entry for that phase with a status other than `skipped` —
        // the pre-gate-skip reports a derivation must step past are
        // filtered before the bound, never inside the bounded window
        // (#329 review).
        self.query_all(
            "SELECT payload FROM event_log WHERE kind=?1 \
             AND json_valid(payload) \
             AND json_extract(payload, '$.scope') IS NULL \
             AND (?2 IS NULL OR EXISTS ( \
                 SELECT 1 FROM json_each(payload, '$.phases') \
                 WHERE json_extract(value, '$.phase') = ?2 \
                 AND json_extract(value, '$.status') <> 'skipped' \
             )) \
             ORDER BY seq DESC LIMIT ?3",
            params![kind, evaluated_phase, limit as i64],
            |row| row.get(0),
        )
    }

    fn attention_acks(&self, work_id: &WorkId) -> Result<Vec<String>, StoreError> {
        self.query_all(
            "SELECT attention_id FROM attention_acks WHERE work_id=?1",
            params![work_id.0],
            |row| row.get(0),
        )
    }

    fn observations_for_execution(
        &self,
        execution_id: &ExecutionId,
    ) -> Result<Vec<Observation>, StoreError> {
        self.query_all(
            &format!(
                "SELECT {OBSERVATION_COLS} FROM observations \
                 WHERE subject_execution_id=?1 ORDER BY id"
            ),
            params![execution_id.0],
            observation_from_row,
        )
    }

    fn observations_for_work(&self, work_id: &WorkId) -> Result<Vec<Observation>, StoreError> {
        self.query_all(
            &format!(
                "SELECT {OBSERVATION_COLS} FROM observations \
                 WHERE subject_work_id=?1 \
                    OR subject_execution_id IN (SELECT id FROM executions WHERE work_id=?1) \
                 ORDER BY id"
            ),
            params![work_id.0],
            observation_from_row,
        )
    }

    fn all_observations(&self) -> Result<Vec<Observation>, StoreError> {
        self.query_all(
            &format!("SELECT {OBSERVATION_COLS} FROM observations ORDER BY id"),
            [],
            observation_from_row,
        )
    }

    fn observations_for_change(
        &self,
        change: &ChangeRequestRef,
    ) -> Result<Vec<Observation>, StoreError> {
        // The `observations_change` index keys the change identity in
        // whichever top-level recorded slot the serialized fact carries
        // it — `$.change`, `$.subject.change`, or `$.target.change`.
        // An applied `HostActionResult` carries the identity inside its
        // normalized effects' `$.change` field instead, matched through
        // the kind index (`observations_fact_kind`). The host half is deliberately not
        // in the key: rows written before host-instance unification
        // carry raw endpoint spellings only the canonicalized
        // parsed-fact comparison can match, so callers keep their own
        // `==` on the parsed fact.
        self.query_all(
            &format!(
                "SELECT {OBSERVATION_COLS} FROM observations \
                 WHERE (COALESCE(\
                     json_extract(fact,'$.change.repository.repository'),\
                     json_extract(fact,'$.subject.change.repository.repository'),\
                     json_extract(fact,'$.target.change.repository.repository')) = ?1 \
                   AND COALESCE(\
                     json_extract(fact,'$.change.change_request'),\
                     json_extract(fact,'$.subject.change.change_request'),\
                     json_extract(fact,'$.target.change.change_request')) = ?2) \
                 OR (json_extract(fact,'$.kind') = 'host_action_result' \
                   AND json_extract(fact,'$.status.kind') = 'applied' \
                   AND EXISTS (\
                     SELECT 1 FROM json_each(observations.fact,'$.effects') AS effect \
                     WHERE json_extract(effect.value,'$.change.repository.repository') = ?1 \
                       AND json_extract(effect.value,'$.change.change_request') = ?2)) \
                 ORDER BY id"
            ),
            params![
                change.repository.repository.as_str(),
                change.change_request.as_str()
            ],
            observation_from_row,
        )
    }

    fn observations_of_kind(&self, kind: &str) -> Result<Vec<Observation>, StoreError> {
        self.query_all(
            &format!(
                "SELECT {OBSERVATION_COLS} FROM observations \
                 WHERE json_extract(fact,'$.kind') = ?1 ORDER BY id"
            ),
            params![kind],
            observation_from_row,
        )
    }

    fn observation_for_delivery(
        &self,
        delivery: &DeliveryId,
    ) -> Result<Option<Observation>, StoreError> {
        let (scope, host) = match &delivery.scope {
            DeliveryScope::Host { host } => ("host", host.as_str().to_string()),
            // A Local scope persists an empty host key — see the
            // insert mapping in `Effect::InsertObservation`.
            DeliveryScope::Local => ("local", String::new()),
        };
        self.query_opt(
            &format!(
                "SELECT {OBSERVATION_COLS} FROM observations \
                 WHERE delivery_scope=?1 AND delivery_host=?2 \
                   AND delivery_source=?3 AND delivery_event_id=?4 \
                 ORDER BY id LIMIT 1"
            ),
            params![
                scope,
                host,
                delivery.source.as_str(),
                delivery.event_id.as_str()
            ],
            observation_from_row,
        )
    }

    fn action_intents(&self) -> Result<Vec<HostActionIntent>, StoreError> {
        self.query_all(
            "SELECT action_id, work_id, host, repository, role, actor, action, \
             payload_digest, status, authenticated_actor, effects, created_seq \
             FROM host_action_intents ORDER BY rowid",
            [],
            intent_from_row,
        )
    }

    fn change_binding(
        &self,
        repository: &workloop_core::identity::RepositoryRef,
        change_request: &str,
    ) -> Result<Option<ChangeBinding>, StoreError> {
        // Pre-unification rows may carry a raw host spelling in the
        // stored RepositoryRef JSON; narrow on the host-insensitive
        // repository id and confirm the canonical ref after
        // deserialization, matching works_bound_to_change. `json_valid`
        // only proves syntax, so structurally malformed rows are skipped
        // rather than failing the lookup. Every matching spelling —
        // canonical or raw — competes on recorded_seq: the newest write
        // is the live row, the same latest-wins read
        // `change_binding_for_work` already applies (#831).
        let candidates = self.query_some(
            &format!(
                "SELECT {BINDING_COLS} FROM change_bindings \
                 WHERE json_extract(CASE WHEN json_valid(repository) \
                     THEN repository END, '$.repository')=?1 \
                   AND change_request=?2 \
                 ORDER BY recorded_seq DESC"
            ),
            params![repository.repository.as_str(), change_request],
            binding_from_row_or_skip,
        )?;
        Ok(candidates
            .into_iter()
            .find(|b| b.repository == *repository && b.change_request == change_request))
    }

    fn change_binding_for_work(
        &self,
        work_id: &WorkId,
    ) -> Result<Option<ChangeBinding>, StoreError> {
        let mut bindings = self.query_some(
            &format!(
                "SELECT {BINDING_COLS} FROM change_bindings \
                 WHERE work_id=?1 ORDER BY recorded_seq DESC"
            ),
            params![work_id.0],
            binding_from_row_or_skip,
        )?;
        Ok(bindings.drain(..).next())
    }

    fn change_bindings_for_work(&self, work_id: &WorkId) -> Result<Vec<ChangeBinding>, StoreError> {
        self.query_some(
            &format!(
                "SELECT {BINDING_COLS} FROM change_bindings \
                 WHERE work_id=?1 ORDER BY recorded_seq"
            ),
            params![work_id.0],
            binding_from_row_or_skip,
        )
    }

    fn open_arm(
        &self,
        repository: &workloop_core::identity::RepositoryRef,
        change_request: &str,
    ) -> Result<Option<ReviewArm>, StoreError> {
        // Pre-unification rows may carry a raw host spelling in the
        // stored RepositoryRef JSON; narrow on the host-insensitive
        // repository id and confirm the canonical ref after
        // deserialization. `json_valid` only proves syntax, so
        // structurally malformed rows are skipped rather than failing
        // the lookup. Every matching spelling — canonical or raw —
        // competes on recorded_seq; multiple open arms surviving under
        // different spellings resolve to the newest, the live arm
        // (#831). `pending` and `deferred` are both open and callers
        // never distinguish them (ingest supersession re-targets whichever
        // row this lookup returns, so the newest mint stays the live
        // arm regardless of the state it holds).
        let candidates = self.query_some(
            &format!(
                "SELECT {ARM_COLS} FROM review_arms \
                 WHERE json_extract(CASE WHEN json_valid(repository) \
                     THEN repository END, '$.repository')=?1 \
                   AND change_request=?2 \
                   AND state IN ('pending','deferred') \
                 ORDER BY recorded_seq DESC"
            ),
            params![repository.repository.as_str(), change_request],
            arm_from_row_or_skip,
        )?;
        Ok(candidates.into_iter().find(|a| {
            a.change.repository == *repository && a.change.change_request.as_str() == change_request
        }))
    }

    fn arms_for_change(
        &self,
        repository: &workloop_core::identity::RepositoryRef,
        change_request: &str,
    ) -> Result<Vec<ReviewArm>, StoreError> {
        // The same host-insensitive narrowing `open_arm` carries:
        // pre-unification rows may store a raw host spelling in the
        // RepositoryRef JSON, so the D7 bound count and coverage
        // classification narrow on the repository id and confirm the
        // canonical ref after deserialization — a raw-host row must
        // not be invisible here.
        let candidates = self.query_some(
            &format!(
                "SELECT {ARM_COLS} FROM review_arms \
                 WHERE json_extract(CASE WHEN json_valid(repository) \
                     THEN repository END, '$.repository')=?1 \
                   AND change_request=?2 \
                 ORDER BY recorded_seq"
            ),
            params![repository.repository.as_str(), change_request],
            arm_from_row_or_skip,
        )?;
        Ok(candidates
            .into_iter()
            .filter(|a| {
                a.change.repository == *repository
                    && a.change.change_request.as_str() == change_request
            })
            .collect())
    }

    fn open_arms(&self) -> Result<Vec<ReviewArm>, StoreError> {
        self.query_some(
            &format!(
                "SELECT {ARM_COLS} FROM review_arms \
                 WHERE state IN ('pending','deferred') ORDER BY recorded_seq"
            ),
            [],
            arm_from_row_or_skip,
        )
    }

    fn arms_for_work(&self, work_id: &WorkId) -> Result<Vec<ReviewArm>, StoreError> {
        self.query_some(
            &format!(
                "SELECT {ARM_COLS} FROM review_arms \
                 WHERE bound_work_id=?1 ORDER BY recorded_seq"
            ),
            params![work_id.0],
            arm_from_row_or_skip,
        )
    }

    fn dropped_arms(&self) -> Result<Vec<ReviewArm>, StoreError> {
        self.query_some(
            &format!(
                "SELECT {ARM_COLS} FROM review_arms \
                 WHERE state='dropped' ORDER BY recorded_seq"
            ),
            [],
            arm_from_row_or_skip,
        )
    }

    fn arm_decisions(&self, arm_id: &str) -> Result<Vec<ArmDecision>, StoreError> {
        self.query_all(
            "SELECT arm_id, seq, decision, reason, source \
             FROM review_arm_decisions WHERE arm_id=?1 ORDER BY id",
            params![arm_id],
            arm_decision_from_row,
        )
    }

    fn arm_for_delivery(&self, delivery: &DeliveryId) -> Result<Option<ReviewArm>, StoreError> {
        self.query_opt(
            &format!("SELECT {ARM_COLS} FROM review_arms WHERE delivery=?1"),
            params![json(delivery)?],
            arm_from_row,
        )
    }

    fn publications_for_change(
        &self,
        repository: &RepositoryRef,
        change_request: &str,
    ) -> Result<Vec<ReviewPublication>, StoreError> {
        // `recorded_seq` is the optimistic version and bumps on every
        // delivery/reissue update, so it is not commit order. The
        // implicit rowid preserves insert order across those updates
        // (the table is a rowid table with a TEXT primary key) and
        // satisfies the ReadView "oldest first" contract the status
        // selection depends on.
        self.query_all(
            &format!(
                "SELECT {PUB_COLS} FROM review_publications \
                 WHERE repository=?1 AND change_request=?2 ORDER BY rowid"
            ),
            params![json(repository)?, change_request],
            publication_from_row,
        )
    }

    fn pending_publications(&self) -> Result<Vec<ReviewPublication>, StoreError> {
        self.query_all(
            &format!(
                "SELECT {PUB_COLS} FROM review_publications \
                 WHERE state='pending' ORDER BY recorded_seq"
            ),
            [],
            publication_from_row,
        )
    }

    fn publications_for_work(
        &self,
        work_id: &WorkId,
    ) -> Result<Vec<ReviewPublication>, StoreError> {
        self.query_all(
            &format!(
                "SELECT {PUB_COLS} FROM review_publications \
                 WHERE work_id=?1 ORDER BY recorded_seq"
            ),
            params![work_id.0],
            publication_from_row,
        )
    }

    fn publication_for_action(
        &self,
        action_id: &str,
    ) -> Result<Option<ReviewPublication>, StoreError> {
        self.query_opt(
            &format!("SELECT {PUB_COLS} FROM review_publications WHERE action_id=?1"),
            params![action_id],
            publication_from_row,
        )
    }

    fn publication_decisions(
        &self,
        publication_id: &str,
    ) -> Result<Vec<PublicationDecision>, StoreError> {
        self.query_all(
            "SELECT publication_id, seq, decision, reason \
             FROM review_publication_decisions WHERE publication_id=?1 ORDER BY id",
            params![publication_id],
            publication_decision_from_row,
        )
    }

    fn signals_for_change(
        &self,
        repository: &RepositoryRef,
        change_request: &str,
    ) -> Result<Vec<ReviewSignal>, StoreError> {
        // Commit/insertion order (implicit rowid), not the mutable
        // optimistic version `recorded_seq`: delivery/reissue updates
        // bump recorded_seq, while status refresh selection needs the
        // latest committed status artifact.
        self.query_all(
            &format!(
                "SELECT {SIG_COLS} FROM review_signals \
                 WHERE repository=?1 AND change_request=?2 ORDER BY rowid"
            ),
            params![json(repository)?, change_request],
            signal_from_row,
        )
    }

    fn pending_signals(&self) -> Result<Vec<ReviewSignal>, StoreError> {
        self.query_all(
            &format!(
                "SELECT {SIG_COLS} FROM review_signals \
                 WHERE state='pending' ORDER BY recorded_seq"
            ),
            [],
            signal_from_row,
        )
    }

    fn signals_for_work(&self, work_id: &WorkId) -> Result<Vec<ReviewSignal>, StoreError> {
        // Commit/insertion order (implicit rowid), matching
        // signals_for_change; recorded_seq bumps on delivery/reissue.
        self.query_all(
            &format!(
                "SELECT {SIG_COLS} FROM review_signals \
                 WHERE work_id=?1 ORDER BY rowid"
            ),
            params![work_id.0],
            signal_from_row,
        )
    }

    fn signal_for_action(&self, action_id: &str) -> Result<Option<ReviewSignal>, StoreError> {
        self.query_opt(
            &format!("SELECT {SIG_COLS} FROM review_signals WHERE action_id=?1"),
            params![action_id],
            signal_from_row,
        )
    }

    fn signal_decisions(&self, signal_id: &str) -> Result<Vec<SignalDecision>, StoreError> {
        self.query_all(
            "SELECT signal_id, seq, decision, reason \
             FROM review_signal_decisions WHERE signal_id=?1 ORDER BY id",
            params![signal_id],
            signal_decision_from_row,
        )
    }

    fn latest_round(&self, work_id: &WorkId) -> Result<Option<ReviewRound>, StoreError> {
        self.query_opt(
            "SELECT id, work_id, target, source, source_revision, completeness, \
             set_digest, generation, seq FROM review_rounds \
             WHERE work_id=?1 ORDER BY seq DESC LIMIT 1",
            params![work_id.0],
            round_from_row,
        )
    }

    fn rounds_for_work(&self, work_id: &WorkId) -> Result<Vec<ReviewRound>, StoreError> {
        self.query_all(
            "SELECT id, work_id, target, source, source_revision, completeness, \
             set_digest, generation, seq FROM review_rounds \
             WHERE work_id=?1 ORDER BY seq",
            params![work_id.0],
            round_from_row,
        )
    }

    fn review_arms(&self) -> Result<Vec<ReviewArm>, StoreError> {
        self.query_all(
            &format!("SELECT {ARM_COLS} FROM review_arms ORDER BY recorded_seq"),
            [],
            arm_from_row,
        )
    }

    fn review_coverage(
        &self,
        repository: &RepositoryRef,
    ) -> Result<Vec<workloop_core::coverage::ReviewCoverage>, StoreError> {
        self.query_all(
            "SELECT repository, change_request, \"change\", head, class, \
             decision, work_id, arm_id, observed_unix_seconds, recorded_seq \
             FROM review_coverage WHERE repository=?1 \
             ORDER BY recorded_seq",
            params![repository.to_string()],
            review_coverage_from_row,
        )
    }

    fn review_repository_service(
        &self,
        repository: &RepositoryRef,
    ) -> Result<Option<EventSequence>, StoreError> {
        self.query_opt(
            "SELECT recorded_seq FROM review_repository_service WHERE repository=?1",
            params![repository.to_string()],
            |row| row.get(0),
        )
    }

    fn occurrences(&self, round_id: &str) -> Result<Vec<FindingOccurrence>, StoreError> {
        self.query_all(
            "SELECT id, round_id, source_key, content_digest, severity, \
             position, thread_id, summary, disposition FROM finding_occurrences \
             WHERE round_id=?1 ORDER BY id",
            params![round_id],
            |row| {
                Ok(FindingOccurrence {
                    id: row.get(0)?,
                    round_id: row.get(1)?,
                    source_key: row.get(2)?,
                    content_digest: row.get(3)?,
                    severity: row.get(4)?,
                    position: row.get(5)?,
                    thread_id: row.get(6)?,
                    summary: row.get(7)?,
                    disposition: opt_untag(row.get::<_, Option<String>>(8)?)?,
                })
            },
        )
    }

    fn finding_decisions(&self, round_id: &str) -> Result<Vec<FindingDecisionRecord>, StoreError> {
        self.query_all(
            "SELECT id, round_id, occurrence_id, choice, actor_id, \
             rationale, seq FROM finding_decisions \
             WHERE round_id=?1 ORDER BY seq, id",
            params![round_id],
            |row| {
                Ok(FindingDecisionRecord {
                    id: row.get(0)?,
                    round_id: row.get(1)?,
                    occurrence_id: row.get(2)?,
                    choice: untag(&row.get::<_, String>(3)?)?,
                    actor_id: row.get(4)?,
                    rationale: row.get(5)?,
                    seq: row.get(6)?,
                })
            },
        )
    }

    fn judgment_for_round(&self, round_id: &str) -> Result<Option<RoundJudgment>, StoreError> {
        self.query_opt(
            "SELECT id, work_id, round_id, set_digest, decisions, actor_id, seq \
             FROM round_judgments WHERE round_id=?1",
            params![round_id],
            judgment_from_row,
        )
    }

    fn latest_judgment(&self, work_id: &WorkId) -> Result<Option<RoundJudgment>, StoreError> {
        self.query_opt(
            "SELECT id, work_id, round_id, set_digest, decisions, actor_id, seq \
             FROM round_judgments WHERE work_id=?1 ORDER BY seq DESC LIMIT 1",
            params![work_id.0],
            judgment_from_row,
        )
    }

    fn recovery_decisions(&self, work_id: &WorkId) -> Result<Vec<RecoveryDecision>, StoreError> {
        self.query_all(
            "SELECT id, work_id, execution_id, classification, signature, \
             prerequisites, detail, usage_after, seq FROM recovery_decisions \
             WHERE work_id=?1 ORDER BY seq",
            params![work_id.0],
            |row| {
                Ok(RecoveryDecision {
                    id: row.get(0)?,
                    work_id: WorkId(row.get::<_, String>(1)?),
                    execution_id: row.get::<_, Option<String>>(2)?.map(ExecutionId),
                    classification: row.get(3)?,
                    signature: row.get(4)?,
                    prerequisites: de_row(&row.get::<_, String>(5)?)?,
                    detail: row.get(6)?,
                    usage_after: de_row(&row.get::<_, String>(7)?)?,
                    seq: row.get(8)?,
                })
            },
        )
    }

    fn last_seq(&self) -> Result<EventSequence, StoreError> {
        let s: Option<i64> = self
            .tx
            .query_row("SELECT MAX(seq) FROM event_log", [], |r| r.get(0))
            .map_err(map_err)?;
        Ok(s.unwrap_or(0))
    }

    fn recovery_intents(&self) -> Result<Vec<RecoveryIntent>, StoreError> {
        self.query_all(
            "SELECT intent_id, work_id, execution_id, kind, \
             due_at_unix_seconds, generation, evidence_basis, state, \
             retirement_reason, retirement_generation, scheduled_seq \
             FROM recovery_intents \
             ORDER BY due_at_unix_seconds, intent_id",
            [],
            |row| {
                Ok(RecoveryIntent {
                    intent_id: row.get(0)?,
                    work_id: WorkId(row.get::<_, String>(1)?),
                    execution_id: row.get::<_, Option<String>>(2)?.map(ExecutionId),
                    kind: row.get(3)?,
                    due_at_unix_seconds: row.get(4)?,
                    generation: row.get::<_, i64>(5)? as u64,
                    evidence_basis: row.get(6)?,
                    state: untag(&row.get::<_, String>(7)?)?,
                    retirement_reason: row.get(8)?,
                    retirement_generation: row.get::<_, Option<i64>>(9)?.map(|g| g as u64),
                    scheduled_seq: row.get(10)?,
                })
            },
        )
    }

    fn intake_run(&self, run_id: &str) -> Result<Option<IntakeRun>, StoreError> {
        self.query_opt(
            &format!("SELECT {INTAKE_RUN_COLS} FROM intake_runs WHERE run_id=?1"),
            params![run_id],
            intake_run_from_row,
        )
    }

    fn intake_runs(&self) -> Result<Vec<IntakeRun>, StoreError> {
        self.query_all(
            &format!("SELECT {INTAKE_RUN_COLS} FROM intake_runs ORDER BY recorded_seq"),
            [],
            intake_run_from_row,
        )
    }

    fn active_intake_run(&self) -> Result<Option<IntakeRun>, StoreError> {
        self.query_opt(
            &format!(
                "SELECT {INTAKE_RUN_COLS} FROM intake_runs \
                 WHERE state IN ('open', 'admitting')"
            ),
            [],
            intake_run_from_row,
        )
    }

    fn intake_candidates(&self, run_id: &str) -> Result<Vec<IntakeCandidate>, StoreError> {
        self.query_all(
            &format!(
                "SELECT {INTAKE_CANDIDATE_COLS} FROM intake_candidates \
                 WHERE run_id=?1 ORDER BY ordinal"
            ),
            params![run_id],
            intake_candidate_from_row,
        )
    }

    fn intake_candidates_for_proposal(
        &self,
        proposal_key: &str,
    ) -> Result<Vec<IntakeCandidate>, StoreError> {
        self.query_all(
            &format!(
                "SELECT {INTAKE_CANDIDATE_COLS} FROM intake_candidates \
                 WHERE proposal_key=?1 ORDER BY recorded_seq, run_id, ordinal"
            ),
            params![proposal_key],
            intake_candidate_from_row,
        )
    }

    fn intake_candidates_for_command(
        &self,
        command_id: &CommandId,
    ) -> Result<Vec<IntakeCandidate>, StoreError> {
        self.query_all(
            &format!(
                "SELECT {INTAKE_CANDIDATE_COLS} FROM intake_candidates \
                 WHERE command_id=?1 ORDER BY recorded_seq, run_id, ordinal"
            ),
            params![command_id.0],
            intake_candidate_from_row,
        )
    }

    fn intake_candidates_by_status(
        &self,
        statuses: &[IntakeCandidateStatus],
    ) -> Result<Vec<IntakeCandidate>, StoreError> {
        if statuses.is_empty() {
            return Ok(Vec::new());
        }
        let placeholders = statuses.iter().map(|_| "?").collect::<Vec<_>>().join(",");
        let sql = format!(
            "SELECT {INTAKE_CANDIDATE_COLS} FROM intake_candidates \
             WHERE status IN ({placeholders}) ORDER BY recorded_seq, run_id, ordinal"
        );
        let tags: Vec<String> = statuses.iter().map(tag).collect();
        self.query_all(
            &sql,
            rusqlite::params_from_iter(tags.iter()),
            intake_candidate_from_row,
        )
    }

    fn intake_settings(&self) -> Result<Option<IntakeSettingsRecord>, StoreError> {
        self.query_opt(
            "SELECT settings_revision, pending_queue_limit, recorded_seq \
             FROM intake_settings WHERE singleton=1",
            [],
            |row| {
                Ok(IntakeSettingsRecord {
                    settings_revision: row.get(0)?,
                    pending_queue_limit: row.get::<_, i64>(1)? as u32,
                    recorded_seq: row.get(2)?,
                })
            },
        )
    }

    fn pending_queue_count(&self) -> Result<u64, StoreError> {
        // The pending queue is the set of distinct Works whose active
        // (nonterminal) Execution is `queued`; executing states and
        // `paused` hold no position. At most one nonterminal Execution
        // exists per Work, so the DISTINCT guard is belt-and-braces
        // over the documented semantics.
        let n: i64 = self
            .tx
            .query_row(
                "SELECT COUNT(DISTINCT work_id) FROM executions \
                 WHERE state='queued'",
                [],
                |r| r.get(0),
            )
            .map_err(map_err)?;
        Ok(n as u64)
    }

    fn intake_source_owners(
        &self,
        issues: &[workloop_core::identity::IssueRef],
    ) -> Result<Vec<IntakeSourceOwner>, StoreError> {
        if issues.is_empty() {
            return Ok(Vec::new());
        }
        // Immutable membership (work_issue_refs), not live claims: a
        // paused Work holds no claim yet still owns its issues for
        // exclusion purposes. The active Execution's state decides
        // whether the owner is live for the selector's scope —
        // Every non-terminal state: `ready`, `waiting`, `stopping`,
        // and `uncertain` own their issues exactly like `queued`,
        // `running`, and `paused` — only the three terminal states
        // release them.
        // The match is on canonical identity, not stored key bytes:
        // membership rows written before host canonicalization carry
        // the raw endpoint spelling. The candidate set is bounded by
        // the preflight scope and the owner set by live Works, so the
        // filter runs in memory over the joined rows.
        let wanted: std::collections::BTreeSet<workloop_core::identity::IssueRef> =
            issues.iter().map(canonical_issue).collect();
        let owners = self.query_all(
            "SELECT wir.issue, wir.work_id, e.state \
             FROM work_issue_refs wir \
             JOIN executions e ON e.work_id = wir.work_id \
             WHERE e.state NOT IN ('succeeded','failed','cancelled') \
             ORDER BY wir.issue_key, wir.work_id",
            [],
            |row| {
                let issue: workloop_core::identity::IssueRef = de_row(&row.get::<_, String>(0)?)?;
                Ok(IntakeSourceOwner {
                    issue: canonical_issue(&issue),
                    work_id: WorkId(row.get::<_, String>(1)?),
                    execution_state: untag(&row.get::<_, String>(2)?)?,
                })
            },
        )?;
        Ok(owners
            .into_iter()
            .filter(|o| wanted.contains(&o.issue))
            .collect())
    }

    fn intake_owned_issues(&self) -> Result<Vec<workloop_core::identity::IssueRef>, StoreError> {
        // The unfiltered owner set: every issue whose immutable
        // membership belongs to a Work holding a non-terminal
        // Execution — the same live-owner rule `intake_source_owners`
        // applies, minus the candidate filter.
        // Dedup is by scoped identity (`IssueRef` ordering ignores
        // `display_number`): two Works may record the same issue under
        // different display numbers, and exclusions must see each
        // identity once. The stored `issue` document's display number
        // is kept — the protocol's exclusion rule also matches a
        // non-null display number within the same repository — but a
        // zero is normalized away because the wire requires a display
        // number to be positive or absent.
        let rows: Vec<workloop_core::identity::IssueRef> = self.query_all(
            "SELECT DISTINCT wir.issue FROM work_issue_refs wir \
             JOIN executions e ON e.work_id = wir.work_id \
             WHERE e.state NOT IN ('succeeded','failed','cancelled') \
             ORDER BY wir.issue_key, wir.issue",
            [],
            |row| {
                let mut issue: workloop_core::identity::IssueRef =
                    de_row(&row.get::<_, String>(0)?)?;
                // Membership written before host canonicalization keeps
                // the raw endpoint spelling; consumers compare against
                // canonical request repositories, so the read returns
                // the canonical identity.
                issue = canonical_issue(&issue);
                if issue.display_number == Some(0) {
                    issue.display_number = None;
                }
                Ok(issue)
            },
        )?;
        Ok(rows
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect())
    }

    fn commands(&self) -> Result<Vec<CommandRecord>, StoreError> {
        self.query_all(
            "SELECT command_id, canonical_payload, decision, seq \
             FROM commands ORDER BY seq, command_id",
            [],
            |row| {
                let (kind, work_id, execution_id) = command_target(&row.get::<_, Vec<u8>>(1)?);
                let decision: String = row.get(2)?;
                // An undecodable decision can never prove acceptance:
                // it reads as not-accepted so a census never treats an
                // unreadable record as a recorded release. The check
                // decodes the full CommandDecision — a bare
                // `{"status":"accepted"}` envelope is not a decision.
                let parsed = serde_json::from_str::<CommandDecision>(&decision).ok();
                Ok(CommandRecord {
                    command_id: CommandId(row.get::<_, String>(0)?),
                    kind,
                    work_id,
                    execution_id,
                    accepted: parsed
                        .as_ref()
                        .is_some_and(|d| matches!(d, CommandDecision::Accepted { .. })),
                    committed_at: parsed.as_ref().map(CommandDecision::committed_at),
                    seq: row.get(3)?,
                })
            },
        )
    }
}

const INTAKE_RUN_COLS: &str = "run_id, trigger, selector_id, selector_version, \
    policy_revision, settings_revision, state, detail_code, request_payload, \
    request_digest, owner_pid, owner_started_at, owner_nonce, \
    created_unix_seconds, finished_unix_seconds, recorded_seq";

const INTAKE_CANDIDATE_COLS: &str = "run_id, ordinal, proposal_key, replay_key, \
    payload, payload_digest, status, status_reason, command_id, work_id, \
    committed_seq, recorded_seq";

fn intake_run_from_row(row: &rusqlite::Row<'_>) -> Result<IntakeRun, rusqlite::Error> {
    Ok(IntakeRun {
        run_id: row.get(0)?,
        trigger: untag(&row.get::<_, String>(1)?)?,
        selector_id: AdapterId::trusted(row.get::<_, String>(2)?),
        selector_version: row.get::<_, u32>(3)?,
        policy_revision: row.get::<_, i64>(4)? as u64,
        settings_revision: row.get(5)?,
        state: untag(&row.get::<_, String>(6)?)?,
        detail_code: row.get(7)?,
        request_payload: row.get(8)?,
        request_digest: row.get(9)?,
        owner_pid: row.get(10)?,
        owner_started_at: row.get(11)?,
        owner_nonce: row.get(12)?,
        created_unix_seconds: row.get(13)?,
        finished_unix_seconds: row.get(14)?,
        recorded_seq: row.get(15)?,
    })
}

/// The exclusive upper bound for a `BINARY` range scan over every key
/// starting with `prefix`. The last ASCII byte below `0x7f` is
/// incremented so `prefix <= key < upper` selects exactly the keys
/// sharing the prefix within the index order. An empty or non-ASCII
/// prefix has no such bound and returns `None`.
fn prefix_upper_bound(prefix: &str) -> Option<String> {
    if prefix.is_empty() || !prefix.is_ascii() {
        return None;
    }
    let mut bytes = prefix.as_bytes().to_vec();
    while let Some(last) = bytes.pop() {
        if last < 0x7f {
            bytes.push(last + 1);
            return String::from_utf8(bytes).ok();
        }
    }
    None
}

fn intake_candidate_from_row(row: &rusqlite::Row<'_>) -> Result<IntakeCandidate, rusqlite::Error> {
    Ok(IntakeCandidate {
        run_id: row.get(0)?,
        ordinal: row.get::<_, u32>(1)?,
        proposal_key: row.get(2)?,
        replay_key: row.get(3)?,
        payload: row.get(4)?,
        payload_digest: row.get(5)?,
        status: untag(&row.get::<_, String>(6)?)?,
        status_reason: row.get(7)?,
        command_id: row.get::<_, Option<String>>(8)?.map(CommandId),
        work_id: row.get::<_, Option<String>>(9)?.map(WorkId),
        committed_seq: row.get(10)?,
        recorded_seq: row.get(11)?,
    })
}

/// Reduce a stored canonical command payload to the census fields: the
/// Command kind tag, the Work target, and the Execution target
/// (`execution_id` for resume/cancel, `expected_execution_id` for
/// retry). An undecodable payload yields a `None` kind — the caller
/// surfaces it as an unreadable record rather than dropping it.
fn command_target(payload: &[u8]) -> (Option<String>, Option<WorkId>, Option<ExecutionId>) {
    let Ok(v) = serde_json::from_slice::<serde_json::Value>(payload) else {
        return (None, None, None);
    };
    let Some(body) = v.get("body") else {
        return (None, None, None);
    };
    let Some(kind) = body.get("kind").and_then(|k| k.as_str()) else {
        return (None, None, None);
    };
    let work_id = body
        .get("work_id")
        .and_then(|w| w.as_str())
        .map(|s| WorkId(s.to_string()));
    let execution_id = body
        .get("execution_id")
        .or_else(|| body.get("expected_execution_id"))
        .and_then(|e| e.as_str())
        .map(|s| ExecutionId(s.to_string()));
    (Some(kind.to_string()), work_id, execution_id)
}

impl TxView for Tx<'_> {
    fn alloc_seq(&mut self) -> Result<EventSequence, StoreError> {
        self.exec(
            "INSERT INTO event_log (kind, payload) VALUES ('tick', '{}')",
            [],
        )?;
        Ok(self.tx.last_insert_rowid())
    }

    fn next_counter(&mut self, name: &str) -> Result<i64, StoreError> {
        self.exec(
            "INSERT INTO id_counters (prefix, next) VALUES (?1, 1) \
             ON CONFLICT(prefix) DO UPDATE SET next = next + 1",
            params![name],
        )?;
        self.tx
            .query_row(
                "SELECT next FROM id_counters WHERE prefix=?1",
                params![name],
                |r| r.get(0),
            )
            .map_err(map_err)
    }

    fn write_merge_check_services(
        &mut self,
        work_id: &WorkId,
        services: &[MergeCheckService],
    ) -> Result<(), StoreError> {
        self.exec(
            "UPDATE work_usage SET merge_check_services=?2 WHERE work_id=?1",
            params![work_id.0, json(&services.to_vec())?],
        )?;
        Ok(())
    }

    fn write_source_refresh_services(
        &mut self,
        work_id: &WorkId,
        services: &[SourceRefreshService],
    ) -> Result<(), StoreError> {
        self.exec(
            "UPDATE work_usage SET source_refresh_services=?2 WHERE work_id=?1",
            params![work_id.0, json(&services.to_vec())?],
        )?;
        Ok(())
    }

    fn write_change_poll_services(
        &mut self,
        work_id: &WorkId,
        services: &[ChangePollService],
    ) -> Result<(), StoreError> {
        self.exec(
            "UPDATE work_usage SET change_poll_services=?2 WHERE work_id=?1",
            params![work_id.0, json(&services.to_vec())?],
        )?;
        Ok(())
    }

    fn write_poll_enqueues(
        &mut self,
        work_id: &WorkId,
        enqueues: &[PollEnqueue],
    ) -> Result<(), StoreError> {
        self.exec(
            "UPDATE work_usage SET poll_enqueues=?2 WHERE work_id=?1",
            params![work_id.0, json(&enqueues.to_vec())?],
        )?;
        Ok(())
    }

    fn write_review_repository_service(
        &mut self,
        repository: &RepositoryRef,
        recorded_seq: EventSequence,
    ) -> Result<(), StoreError> {
        self.exec(
            "INSERT INTO review_repository_service (repository, recorded_seq) \
             VALUES (?1, ?2) ON CONFLICT (repository) \
             DO UPDATE SET recorded_seq=?2",
            params![repository.to_string(), recorded_seq],
        )?;
        Ok(())
    }

    fn write_review_coverage(
        &mut self,
        record: &workloop_core::coverage::ReviewCoverage,
    ) -> Result<(), StoreError> {
        self.exec(
            "INSERT INTO review_coverage (repository, change_request, \"change\", \
             head, class, decision, work_id, arm_id, observed_unix_seconds, \
             recorded_seq) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10) \
             ON CONFLICT (repository, change_request, head) DO UPDATE SET \
             \"change\"=?3, class=?5, decision=?6, work_id=?7, arm_id=?8, \
             observed_unix_seconds=?9, recorded_seq=?10",
            params![
                record.repository.to_string(),
                record.change.change_request.as_str(),
                json(&record.change)?,
                record.head.object,
                tag(&record.class),
                record.decision,
                record.work_id.as_ref().map(|w| w.0.clone()),
                record.arm_id,
                record.observed_unix_seconds,
                record.recorded_seq,
            ],
        )?;
        Ok(())
    }

    fn alloc_id(&mut self, prefix: &str) -> Result<String, StoreError> {
        self.exec(
            "INSERT INTO id_counters (prefix, next) VALUES (?1, 1) \
             ON CONFLICT(prefix) DO UPDATE SET next = next + 1",
            params![prefix],
        )?;
        let n: i64 = self
            .tx
            .query_row(
                "SELECT next FROM id_counters WHERE prefix=?1",
                params![prefix],
                |r| r.get(0),
            )
            .map_err(map_err)?;
        Ok(format!("{prefix}-{n}"))
    }

    fn begin_attempt(&mut self) -> Result<(), StoreError> {
        self.exec("SAVEPOINT attempt", [])?;
        Ok(())
    }

    fn revert_attempt(&mut self) -> Result<(), StoreError> {
        self.exec("ROLLBACK TO SAVEPOINT attempt", [])?;
        self.exec("RELEASE SAVEPOINT attempt", [])?;
        Ok(())
    }

    fn commit_attempt(&mut self) -> Result<(), StoreError> {
        self.exec("RELEASE SAVEPOINT attempt", [])?;
        Ok(())
    }

    fn apply(&mut self, effect: &Effect) -> Result<(), StoreError> {
        // Every applied effect is an event: the log is the audit trail.
        // `release_slot` is the exception — `release_slot()` records it
        // exactly when a held row is freed, so an applied release that
        // frees nothing (or one the terminal-bound store release already
        // performed this commit) never mints a second or phantom record.
        if !matches!(effect, Effect::ReleaseSlot { .. }) {
            self.exec(
                "INSERT INTO event_log (kind, payload) VALUES (?1, ?2)",
                params!["effect", json(effect)?],
            )?;
        }
        match effect {
            Effect::InsertWork {
                work,
                spec,
                issue_refs,
                claims,
                usage,
            } => {
                self.exec(
                    "INSERT INTO works (id, version, binding, spec, \
                     approved_spec, source_gate, policy, created_seq, provenance, \
                     change_binding, terminal_intent, terminal_intent_seq) \
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
                    params![
                        work.id.0,
                        work.version as i64,
                        json(&work.binding)?,
                        work.spec as i64,
                        work.approved_spec as i64,
                        tag(&work.source_gate),
                        json(&work.policy)?,
                        work.created_seq,
                        tag(&work.provenance),
                        opt_json(&work.change_binding)?,
                        work.terminal_intent.as_ref().map(tag),
                        work.terminal_intent_seq,
                    ],
                )?;
                insert_spec(self, spec)?;
                for r in issue_refs {
                    self.exec(
                        "INSERT INTO work_issue_refs (work_id, issue_key, issue) \
                         VALUES (?1,?2,?3)",
                        params![r.work_id.0, issue_key(&r.issue), json(&r.issue)?],
                    )?;
                }
                insert_claims(self, &work.id, claims)?;
                self.exec(
                    "INSERT INTO work_usage (work_id, fix_invocations_used, \
                     transport_retries_used, equivalent_failure_streak, \
                     equivalent_signature, \
                     first_dispatch_unix_seconds, last_dispatch_unix_seconds, \
                     last_progress_unix_seconds, \
                     human_wait_seconds_total, last_progress_basis, \
                     merge_check_services, source_refresh_services, \
                     human_wait_open_since_unix_seconds, \
                     human_wait_seconds_at_first_dispatch, \
                     change_poll_services, poll_enqueues, \
                     advisory_transport_retries_used) \
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17)",
                    params![
                        usage.work_id.0,
                        usage.fix_invocations_used,
                        usage.transport_retries_used,
                        usage.equivalent_failure_streak,
                        usage.equivalent_signature,
                        usage.first_dispatch_unix_seconds,
                        usage.last_dispatch_unix_seconds,
                        usage.last_progress_unix_seconds,
                        usage.human_wait_seconds_total as i64,
                        usage.last_progress_basis.map(|b| b.as_str()),
                        json(&usage.merge_check_services)?,
                        json(&usage.source_refresh_services)?,
                        usage.human_wait_open_since_unix_seconds,
                        usage.human_wait_seconds_at_first_dispatch.map(|v| v as i64),
                        json(&usage.change_poll_services)?,
                        json(&usage.poll_enqueues)?,
                        usage.advisory_transport_retries_used,
                    ],
                )?;
            }
            Effect::UpdateWork { work, expected } => {
                update_work(self, work, *expected)?;
            }
            Effect::InsertSpec { spec } => {
                insert_spec(self, spec)?;
            }
            Effect::InsertExecution { execution } => {
                write_execution(self, execution)?;
            }
            Effect::UpdateExecution {
                execution,
                expected_state,
            } => {
                update_execution(self, execution, expected_state)?;
            }
            Effect::ClaimSlot { execution_id } => {
                let limit = self.slot_limit()?;
                let n = self.exec(
                    "UPDATE capacity_slots SET execution_id=?1 \
                     WHERE slot_id = (SELECT slot_id FROM capacity_slots \
                                      WHERE execution_id IS NULL AND slot_id < ?2 \
                                      LIMIT 1)",
                    params![execution_id.0, i64::from(limit)],
                )?;
                if n == 0 {
                    return Err(StoreError::NoFreeSlot);
                }
            }
            Effect::ReleaseSlot { execution_id } => {
                release_slot(self, execution_id)?;
            }
            Effect::InsertReservation { reservation } => {
                self.exec(
                    "INSERT INTO resource_reservations (resource_key, resource, \
                     holder, expires_at_unix_seconds) VALUES (?1,?2,?3,?4)",
                    params![
                        reservation.resource_key,
                        json(&reservation.resource)?,
                        json(&reservation.holder)?,
                        reservation.expires_at_unix_seconds,
                    ],
                )?;
            }
            Effect::DeleteReservations {
                resource_keys,
                holder,
            } => {
                let holder_json = json(holder)?;
                for key in resource_keys {
                    self.exec(
                        "DELETE FROM resource_reservations \
                         WHERE resource_key=?1 AND holder=?2",
                        params![key, holder_json],
                    )?;
                }
            }
            Effect::RenewReservation {
                resource_key,
                holder,
                expires_at_unix_seconds,
            } => {
                self.exec(
                    "UPDATE resource_reservations SET expires_at_unix_seconds=?1 \
                     WHERE resource_key=?2 AND holder=?3",
                    params![expires_at_unix_seconds, resource_key, json(holder)?],
                )?;
            }
            Effect::InsertRequest { request } => {
                self.exec(
                    "INSERT INTO invocation_requests (request_id, work_id, \
                     execution_id, role, spec_revision, payload, adapter_binding, \
                     placement_binding, resume_note) \
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                    params![
                        request.request_id,
                        request.work_id.0,
                        request.execution_id.0,
                        tag(&request.role),
                        request.spec_revision as i64,
                        json(&request.payload)?,
                        request.adapter_binding.as_ref().map(json).transpose()?,
                        request.placement.as_ref().map(json).transpose()?,
                        request.resume_note,
                    ],
                )?;
            }
            Effect::BindRequestAdapter {
                request_id,
                binding,
            } => {
                // First binding wins: a request already dispatched under
                // one adapter is never migrated to another.
                self.exec(
                    "UPDATE invocation_requests SET adapter_binding=?2 \
                     WHERE request_id=?1 AND adapter_binding IS NULL",
                    params![request_id, json(&binding)?],
                )?;
            }
            Effect::InsertInvocation { invocation } => {
                self.exec(
                    "INSERT INTO invocations (id, request_id, execution_id, role, \
                     state, process_identity, descendants, required_artifacts, \
                     evidence_refs) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                    params![
                        invocation.id.0,
                        invocation.request_id,
                        invocation.execution_id.0,
                        tag(&invocation.role),
                        tag(&invocation.state),
                        invocation.process_identity.as_ref().map(json).transpose()?,
                        json(&invocation.descendants)?,
                        json(&invocation.required_artifacts)?,
                        json(&invocation.evidence_refs)?,
                    ],
                )?;
            }
            Effect::InsertWorkerRequestExport { export } => {
                self.exec(
                    "INSERT INTO worker_request_exports \
                     (invocation_id, request_id, profile_id, workspace_root, \
                      digest, state, process_identity) \
                     VALUES (?1,?2,?3,?4,?5,?6,?7)",
                    params![
                        export.invocation_id.0,
                        export.request_id,
                        export.profile_id,
                        export.workspace_root,
                        export.digest,
                        tag(&export.state),
                        export.process_identity,
                    ],
                )?;
            }
            Effect::BindWorkerRequestExport {
                request_id,
                process_identity,
            } => {
                let n = self.exec(
                    "UPDATE worker_request_exports \
                     SET state='bound', process_identity=?2 \
                     WHERE request_id=?1 AND state='exported'",
                    params![request_id, process_identity],
                )?;
                if n == 0 {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "worker request export {request_id} is absent or already bound"
                        ),
                    });
                }
            }
            Effect::InsertWorkerRequestBody { body } => {
                // The primary key makes a second insert conflict; the
                // effect resolves it rather than failing the
                // transaction — identical bytes are a replay, different
                // bytes mean the store is asked to replace a body an
                // already-launched worker may hold, which is refused
                // here rather than by the schema alone.
                if !body.verifies() {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "worker request body {} failed integrity verification",
                            body.request_id
                        ),
                    });
                }
                let existing: Option<(Vec<u8>, String, String)> = self.query_opt(
                    "SELECT canonical_body, format_version, body_digest \
                         FROM worker_request_bodies WHERE request_id=?1",
                    params![body.request_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )?;
                match existing {
                    Some((bytes, version, digest))
                        if bytes == body.canonical_body
                            && version == body.format_version
                            && digest == body.body_digest => {}
                    Some(..) => {
                        return Err(StoreError::ConstraintConflict {
                            detail: format!(
                                "worker request body {} already recorded with different content",
                                body.request_id
                            ),
                        });
                    }
                    None => {
                        self.exec(
                            "INSERT INTO worker_request_bodies \
                             (request_id, format_version, canonical_body, body_digest) \
                             VALUES (?1,?2,?3,?4)",
                            params![
                                body.request_id,
                                body.format_version,
                                body.canonical_body,
                                body.body_digest
                            ],
                        )?;
                    }
                }
            }
            Effect::InsertAdoptedArtifact { artifact } => {
                // Same replay rule as the executor binding: the
                // primary key makes a second insert conflict and the
                // effect resolves it — identical content replays,
                // different content never silently rewrites the
                // recorded provenance of a bound adopted head.
                let existing: Option<(String, String, String, String, EventSequence)> = self
                    .query_opt(
                        "SELECT artifact_id, produced, base, manifest_digest, recorded_seq \
                         FROM adopted_artifacts WHERE artifact_id=?1",
                        params![artifact.artifact_id],
                        |row| {
                            Ok((
                                row.get(0)?,
                                row.get(1)?,
                                row.get(2)?,
                                row.get(3)?,
                                row.get(4)?,
                            ))
                        },
                    )?;
                match existing {
                    Some((_, produced, base, manifest_digest, _))
                        if produced == artifact.produced
                            && base == artifact.base
                            && manifest_digest == artifact.manifest_digest => {}
                    Some(..) => {
                        return Err(StoreError::ConstraintConflict {
                            detail: format!(
                                "adopted artifact {} already recorded with different content",
                                artifact.artifact_id
                            ),
                        });
                    }
                    None => {
                        self.exec(
                            "INSERT INTO adopted_artifacts \
                             (artifact_id, work_id, produced, base, manifest_digest, \
                              verification_placement, recorded_seq) \
                             VALUES (?1,?2,?3,?4,?5,?6,?7)",
                            params![
                                artifact.artifact_id,
                                artifact.work_id.0,
                                artifact.produced,
                                artifact.base,
                                artifact.manifest_digest,
                                artifact
                                    .verification_placement
                                    .as_ref()
                                    .map(serde_json::to_string)
                                    .transpose()
                                    .map_err(|e| internal(Box::new(e)))?,
                                artifact.recorded_seq,
                            ],
                        )?;
                    }
                }
            }
            Effect::UpdateAdoptedArtifactPlacement {
                artifact,
                expected_seq,
            } => {
                // The pin is write-once (#664): a row already pinned —
                // to this or any placement — is a conflict the caller's
                // next pass resolves by re-reading the recorded pin,
                // never an overwrite.
                let existing: Option<(Option<String>, EventSequence)> = self.query_opt(
                    "SELECT verification_placement, recorded_seq \
                         FROM adopted_artifacts WHERE artifact_id=?1",
                    params![artifact.artifact_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?;
                match existing {
                    Some((pin, seq)) if pin.is_none() && seq == *expected_seq => {
                        self.exec(
                            "UPDATE adopted_artifacts SET verification_placement=?1 \
                             WHERE artifact_id=?2",
                            params![
                                artifact
                                    .verification_placement
                                    .as_ref()
                                    .map(serde_json::to_string)
                                    .transpose()
                                    .map_err(|e| internal(Box::new(e)))?,
                                artifact.artifact_id
                            ],
                        )?;
                    }
                    Some((pin, _)) if pin.is_some() => {
                        return Err(StoreError::ConstraintConflict {
                            detail: format!(
                                "adopted artifact {} is already placement-pinned",
                                artifact.artifact_id
                            ),
                        });
                    }
                    Some(..) => {
                        return Err(StoreError::ConstraintConflict {
                            detail: format!(
                                "adopted artifact {} advanced concurrently",
                                artifact.artifact_id
                            ),
                        });
                    }
                    None => {
                        return Err(StoreError::ConstraintConflict {
                            detail: format!(
                                "adopted artifact {} was believed recorded at \
                                 seq {} but is absent",
                                artifact.artifact_id, expected_seq
                            ),
                        });
                    }
                }
            }
            Effect::InsertExecutorBinding { binding } => {
                // Same replay rule as the Worker request body: the
                // primary key makes a second insert conflict and the
                // effect resolves it — identical content replays,
                // different content is the store's `conflicting_replay`
                // and never silently rebinds a request to another
                // endpoint, incarnation, or launch configuration.
                if !binding.verifies() {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "executor binding {} failed integrity verification",
                            binding.request_id
                        ),
                    });
                }
                let existing: Option<(Vec<u8>, String)> = self.query_opt(
                    "SELECT binding_body, binding_digest FROM executor_bindings \
                         WHERE request_id=?1",
                    params![binding.request_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?;
                match existing {
                    Some((body, digest))
                        if body == binding.binding_body && digest == binding.binding_digest => {}
                    Some(..) => {
                        return Err(StoreError::ConstraintConflict {
                            detail: format!(
                                "executor binding {} already recorded with different content",
                                binding.request_id
                            ),
                        });
                    }
                    None => {
                        self.exec(
                            "INSERT INTO executor_bindings \
                             (request_id, binding_body, binding_digest) \
                             VALUES (?1,?2,?3)",
                            params![
                                binding.request_id,
                                binding.binding_body,
                                binding.binding_digest
                            ],
                        )?;
                    }
                }
            }
            Effect::RecordExecutorCommand { operation } => {
                // Persist-before-send is enforced by construction: the
                // command's canonical bytes land in this table inside
                // the caller's transaction, before any endpoint
                // contact is possible. The row's embedded identity is
                // checked against the durable binding — a command
                // naming a foreign endpoint, a stale incarnation, or
                // a mismatched request is refused, never recorded.
                if !operation.verifies() {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "executor operation {}/{} failed integrity verification",
                            operation.request_id, operation.operation_id
                        ),
                    });
                }
                let binding_row: Option<(Vec<u8>, String)> = self.query_opt(
                    "SELECT binding_body, binding_digest FROM executor_bindings \
                         WHERE request_id=?1",
                    params![operation.request_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?;
                let Some((binding_body, binding_digest)) = binding_row else {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "executor operation {} names unbound request {}",
                            operation.operation_id, operation.request_id
                        ),
                    });
                };
                let binding = workloop_core::executor::ExecutorBinding {
                    request_id: operation.request_id.clone(),
                    binding_body,
                    binding_digest,
                };
                let fields = binding
                    .fields()
                    .map_err(|e| StoreError::ConstraintConflict {
                        detail: format!(
                            "executor binding {} is corrupt: {e}",
                            operation.request_id
                        ),
                    })?;
                let command =
                    workloop_core::executor::ExecutorCommandV1::parse(&operation.command_body)
                        .map_err(|e| StoreError::ConstraintConflict {
                            detail: format!(
                                "executor command {}/{} does not parse: {e}",
                                operation.request_id, operation.operation_id
                            ),
                        })?;
                let violations = command.binding_violations(&fields);
                if !violations.is_empty() {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "executor command {}/{} is foreign to the recorded binding: {}",
                            operation.request_id,
                            operation.operation_id,
                            violations.join(", ")
                        ),
                    });
                }
                let existing: Option<(Vec<u8>, String, String)> = self.query_opt(
                    "SELECT command_body, command_digest, operation_kind \
                         FROM executor_operations \
                         WHERE request_id=?1 AND operation_id=?2",
                    params![operation.request_id, operation.operation_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )?;
                match existing {
                    Some((body, digest, kind))
                        if body == operation.command_body
                            && digest == operation.command_digest
                            && kind == tag(&operation.operation_kind) => {}
                    Some(..) => {
                        return Err(StoreError::ConstraintConflict {
                            detail: format!(
                                "conflicting_replay: executor operation {}/{} already \
                                 recorded with different content",
                                operation.request_id, operation.operation_id
                            ),
                        });
                    }
                    None => {
                        self.exec(
                            "INSERT INTO executor_operations \
                             (request_id, operation_id, operation_kind, command_digest, \
                              command_body) \
                             VALUES (?1,?2,?3,?4,?5)",
                            params![
                                operation.request_id,
                                operation.operation_id,
                                tag(&operation.operation_kind),
                                operation.command_digest,
                                operation.command_body
                            ],
                        )?;
                    }
                }
            }
            Effect::RecordExecutorReceipt {
                request_id,
                operation_id,
                receipt_body,
            } => {
                // A receipt attaches to its recorded command only: it
                // must parse as a complete v1 receipt and echo the
                // command's every identity field (contract §4). An
                // identical re-record replays; differing bytes are a
                // conflicting replay; a receipt for an unrecorded
                // operation is refused — the durable record never
                // holds an orphan receipt.
                type ReceiptRow = (Vec<u8>, Option<Vec<u8>>, Option<String>);
                let existing: Option<ReceiptRow> = self.query_opt(
                    "SELECT command_body, receipt_body, receipt_digest \
                         FROM executor_operations \
                         WHERE request_id=?1 AND operation_id=?2",
                    params![request_id, operation_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )?;
                let Some((command_body, receipt_stored, receipt_digest_stored)) = existing else {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "executor receipt for {request_id}/{operation_id} answers \
                             an unrecorded command"
                        ),
                    });
                };
                match (&receipt_stored, &receipt_digest_stored) {
                    (Some(stored), Some(_)) if stored == receipt_body => {
                        return Ok(());
                    }
                    (Some(stored), _) => {
                        // The one supersede: a `start` receipt whose
                        // stored answer is the transient
                        // `limit_exceeded` busy status was never the
                        // operation's verdict (fresh writes record no
                        // receipt for it at all — this arm covers rows
                        // sealed before that rule), so re-admission's
                        // real answer replaces it. The scope check is
                        // the shared one: only the execution-slot
                        // bound's answer (or a pre-#696 scope-less
                        // row) is supersedeable — a `limit_exceeded`
                        // naming any other bound is a recorded
                        // verdict and refuses.
                        let supersedable =
                            workloop_core::executor::ExecutorCommandV1::parse(&command_body)
                                .ok()
                                .is_some_and(|command| {
                                    command.operation_kind
                                        == workloop_core::executor::OperationKind::Start
                                })
                                && workloop_core::executor::ExecutorReceiptV1::parse(stored)
                                    .map(|receipt| {
                                        workloop_core::executor::receipt_is_slot_saturation(
                                            &receipt,
                                        )
                                    })
                                    .unwrap_or(false);
                        if !supersedable {
                            return Err(StoreError::ConstraintConflict {
                                detail: format!(
                                    "conflicting_replay: executor receipt for \
                                     {request_id}/{operation_id} already recorded \
                                     with different content"
                                ),
                            });
                        }
                    }
                    (None, Some(_)) => {
                        return Err(StoreError::Internal {
                            detail: format!(
                                "executor operation {request_id}/{operation_id} holds \
                                 a digest without a receipt body"
                            ),
                        });
                    }
                    (None, None) => {}
                }
                let command = workloop_core::executor::ExecutorCommandV1::parse(&command_body)
                    .map_err(|e| StoreError::Internal {
                        detail: format!(
                            "stored executor command {request_id}/{operation_id} \
                                 is corrupt: {e}"
                        ),
                    })?;
                let receipt = workloop_core::executor::verify_receipt(&command, receipt_body)
                    .map_err(|violations| StoreError::ConstraintConflict {
                        detail: format!(
                            "executor receipt for {request_id}/{operation_id} is \
                             foreign or malformed: {}",
                            violations.join(", ")
                        ),
                    })?;
                self.exec(
                    "UPDATE executor_operations SET receipt_body=?3, receipt_digest=?4 \
                         WHERE request_id=?1 AND operation_id=?2",
                    params![
                        request_id,
                        operation_id,
                        receipt_body,
                        receipt.receipt_digest
                    ],
                )?;
            }
            Effect::ClearExecutorReceipt {
                request_id,
                operation_id,
            } => {
                // Un-answer is the resend half of the transient rule:
                // only a `start` receipt stored `refused:limit_exceeded`
                // on the execution-slot bound — the resendable busy
                // status a pre-upgrade build could seal — may leave the
                // row. Stripping it before the wire send keeps a
                // surviving stored receipt meaning "the endpoint's
                // last answer", so the stale-receipt shape can never
                // mask a spawn the re-admission committed (#756). Any
                // other stored answer — including a `limit_exceeded`
                // naming another bound — is a recorded verdict and
                // refuses: the ledger never un-answers one.
                type OpRow = (Vec<u8>, Option<Vec<u8>>);
                let existing: Option<OpRow> = self.query_opt(
                    "SELECT command_body, receipt_body FROM executor_operations \
                         WHERE request_id=?1 AND operation_id=?2",
                    params![request_id, operation_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?;
                let Some((command_body, receipt_stored)) = existing else {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "executor receipt clear for {request_id}/{operation_id} names \
                             an unrecorded command"
                        ),
                    });
                };
                let Some(stored) = receipt_stored else {
                    // Already unanswered — the resend already stripped it.
                    return Ok(());
                };
                let clearable = workloop_core::executor::ExecutorCommandV1::parse(&command_body)
                    .ok()
                    .is_some_and(|command| {
                        command.operation_kind == workloop_core::executor::OperationKind::Start
                    })
                    && workloop_core::executor::ExecutorReceiptV1::parse(&stored)
                        .map(|receipt| {
                            workloop_core::executor::receipt_is_slot_saturation(&receipt)
                        })
                        .unwrap_or(false);
                if !clearable {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "conflicting_replay: executor receipt for \
                             {request_id}/{operation_id} is a recorded verdict, \
                             not the resendable transient start answer"
                        ),
                    });
                }
                self.exec(
                    "UPDATE executor_operations SET receipt_body=NULL, receipt_digest=NULL \
                         WHERE request_id=?1 AND operation_id=?2",
                    params![request_id, operation_id],
                )?;
            }
            Effect::UpsertExecutorCollection {
                collection,
                expected_seq,
            } => {
                // One bound request admits one collection identity
                // (contract §6): a row naming a different collection,
                // invocation, or digest is a conflict — never an
                // overwrite. State moves are monotonic, and
                // `expected_seq` is the compare-and-set cursor so a
                // concurrent collector's commit lands as a conflict
                // instead of regressing the row it read.
                if !collection.verifies() {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "executor collection {} failed integrity verification",
                            collection.request_id
                        ),
                    });
                }
                let bound: Option<i64> = self.query_opt(
                    "SELECT 1 FROM executor_bindings WHERE request_id=?1",
                    params![collection.request_id],
                    |row| row.get(0),
                )?;
                if bound.is_none() {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "executor collection {} names unbound request {}",
                            collection.collection_id, collection.request_id
                        ),
                    });
                }
                let existing: Option<(String, String, String, String, i64)> = self.query_opt(
                    "SELECT invocation_id, collection_id, collection_digest, state, \
                     recorded_seq FROM executor_collections WHERE request_id=?1",
                    params![collection.request_id],
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                        ))
                    },
                )?;
                match existing {
                    Some((invocation_id, collection_id, collection_digest, _state, _))
                        if invocation_id != collection.invocation_id
                            || collection_id != collection.collection_id
                            || collection_digest != collection.collection_digest =>
                    {
                        return Err(StoreError::ConstraintConflict {
                            detail: format!(
                                "executor collection for {} already recorded under \
                                 a different identity or digest",
                                collection.request_id
                            ),
                        });
                    }
                    Some((_, _, _, state, _)) => {
                        let from: workloop_core::executor::ExecutorCollectionState = untag(&state)
                            .map_err(|e| StoreError::Internal {
                                detail: format!(
                                    "executor collection {} holds an unreadable state: {e}",
                                    collection.request_id
                                ),
                            })?;
                        if !workloop_core::executor::ExecutorCollection::transition_permitted(
                            from,
                            collection.state,
                        ) {
                            return Err(StoreError::ConstraintConflict {
                                detail: format!(
                                    "executor collection {} cannot move \
                                     {state} → {}",
                                    collection.request_id,
                                    tag(&collection.state)
                                ),
                            });
                        }
                    }
                    None if *expected_seq != 0 => {
                        return Err(StoreError::ConstraintConflict {
                            detail: format!(
                                "executor collection {} was believed recorded at \
                                 seq {} but is absent",
                                collection.request_id, expected_seq
                            ),
                        });
                    }
                    None => {}
                }
                let n = self.exec(
                    "INSERT INTO executor_collections \
                     (request_id, invocation_id, collection_id, collection_digest, \
                      collection_body, body_digest, state, invalid_reason, recorded_seq) \
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9) \
                     ON CONFLICT(request_id) DO UPDATE SET collection_body=?5, \
                     body_digest=?6, state=?7, invalid_reason=?8, recorded_seq=?9 \
                     WHERE executor_collections.recorded_seq=?10",
                    params![
                        collection.request_id,
                        collection.invocation_id,
                        collection.collection_id,
                        collection.collection_digest,
                        collection.collection_body,
                        collection.body_digest,
                        tag(&collection.state),
                        collection.invalid_reason,
                        collection.recorded_seq,
                        expected_seq,
                    ],
                )?;
                if n == 0 {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "executor collection {} advanced concurrently",
                            collection.request_id
                        ),
                    });
                }
            }
            Effect::UpsertExecutorReconcile {
                cursor,
                expected_seq,
            } => {
                let bound: Option<i64> = self.query_opt(
                    "SELECT 1 FROM executor_bindings WHERE request_id=?1",
                    params![cursor.request_id],
                    |row| row.get(0),
                )?;
                if bound.is_none() {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "executor reconcile cursor names unbound request {}",
                            cursor.request_id
                        ),
                    });
                }
                // The expectation is checked before the write: an
                // insert claims absence (expected_seq == 0), an
                // update names the seq it read — a mismatched
                // expectation conflicts instead of silently losing a
                // newer fault count.
                let existing_seq: Option<i64> = self.query_opt(
                    "SELECT updated_seq FROM executor_reconcile WHERE request_id=?1",
                    params![cursor.request_id],
                    |row| row.get(0),
                )?;
                match existing_seq {
                    None if *expected_seq != 0 => {
                        return Err(StoreError::ConstraintConflict {
                            detail: format!(
                                "executor reconcile cursor {} was believed recorded at \
                                 seq {} but is absent",
                                cursor.request_id, expected_seq
                            ),
                        });
                    }
                    Some(seq) if seq != *expected_seq => {
                        return Err(StoreError::ConstraintConflict {
                            detail: format!(
                                "executor reconcile cursor {} advanced concurrently",
                                cursor.request_id
                            ),
                        });
                    }
                    _ => {}
                }
                let n = self.exec(
                    "INSERT INTO executor_reconcile \
                     (request_id, consecutive_faults, fenced_class, \
                      next_attempt_unix_ms, updated_seq, settled) \
                     VALUES (?1,?2,?3,?4,?5,?6) \
                     ON CONFLICT(request_id) DO UPDATE SET \
                     consecutive_faults=?2, fenced_class=?3, \
                     next_attempt_unix_ms=?4, updated_seq=?5, \
                     settled=?6 \
                     WHERE executor_reconcile.updated_seq=?7",
                    params![
                        cursor.request_id,
                        cursor.consecutive_faults,
                        cursor.fenced_class,
                        cursor.next_attempt_unix_ms,
                        cursor.updated_seq,
                        cursor.settled as i64,
                        expected_seq,
                    ],
                )?;
                if n == 0 {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "executor reconcile cursor {} advanced concurrently",
                            cursor.request_id
                        ),
                    });
                }
            }
            Effect::UpsertVerificationRun { run, expected_seq } => {
                // The durable verification subject: a handed-off row,
                // or an adopted-head provenance row (#664). A run
                // naming anything else is a conflict — the ledger
                // never records a drive against a subject that does
                // not exist.
                let bound: Option<i64> = self.query_opt(
                    "SELECT 1 FROM artifact_handoffs WHERE artifact_id=?1 \
                     UNION SELECT 1 FROM adopted_artifacts WHERE artifact_id=?1",
                    params![run.artifact_id],
                    |row| row.get(0),
                )?;
                if bound.is_none() {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "verification run {} names artifact {} with no \
                             handoff or adopted row",
                            run.verification_id, run.artifact_id
                        ),
                    });
                }
                // Phase moves are monotonic forward along the closed
                // vocabulary: the write gate refuses a phase outside it,
                // a regression, or a move off a terminal
                // (`acknowledged`/`refused`/`lost`) row.
                if !workloop_core::executor::VERIFICATION_RUN_PHASES.contains(&run.phase.as_str()) {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "verification run {} carries unknown phase {:?}",
                            run.verification_id, run.phase
                        ),
                    });
                }
                let existing: Option<(String, i64, i64)> = self.query_opt(
                    "SELECT phase, stop_intent, updated_seq FROM verification_runs \
                     WHERE verification_id=?1",
                    params![run.verification_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )?;
                match existing {
                    None if *expected_seq != 0 => {
                        return Err(StoreError::ConstraintConflict {
                            detail: format!(
                                "verification run {} was believed recorded at \
                                 seq {} but is absent",
                                run.verification_id, expected_seq
                            ),
                        });
                    }
                    Some((_, _, seq)) if seq != *expected_seq => {
                        return Err(StoreError::ConstraintConflict {
                            detail: format!(
                                "verification run {} advanced concurrently",
                                run.verification_id
                            ),
                        });
                    }
                    Some((old_phase, old_stop, _)) => {
                        let ordinal = |p: &str| {
                            workloop_core::executor::VERIFICATION_RUN_PHASES
                                .iter()
                                .position(|v| *v == p)
                                .unwrap_or(usize::MAX)
                        };
                        let terminal = |p: &str| matches!(p, "acknowledged" | "refused" | "lost");
                        if terminal(&old_phase)
                            || ordinal(&run.phase) < ordinal(&old_phase)
                            || (old_stop != 0 && !run.stop_intent)
                        {
                            return Err(StoreError::ConstraintConflict {
                                detail: format!(
                                    "verification run {} regressed from {old_phase} to {}",
                                    run.verification_id, run.phase
                                ),
                            });
                        }
                    }
                    _ => {}
                }
                let n = self.exec(
                    "INSERT INTO verification_runs \
                     (verification_id, artifact_id, endpoint_id, \
                      bound_incarnation_id, endpoint_identity_digest, protocol_version, \
                      capabilities_digest, launch_config_digest, request_digest, \
                      deadline_unix_seconds, phase, stop_intent, collection_body, \
                      collection_digest, detail, updated_seq) \
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16) \
                     ON CONFLICT(verification_id) DO UPDATE SET \
                     artifact_id=?2, endpoint_id=?3, bound_incarnation_id=?4, \
                     endpoint_identity_digest=?5, protocol_version=?6, \
                     capabilities_digest=?7, launch_config_digest=?8, request_digest=?9, \
                     deadline_unix_seconds=?10, phase=?11, stop_intent=?12, \
                     collection_body=?13, collection_digest=?14, detail=?15, \
                     updated_seq=?16 \
                     WHERE verification_runs.updated_seq=?17",
                    params![
                        run.verification_id,
                        run.artifact_id,
                        run.endpoint_id,
                        run.bound_incarnation_id,
                        run.endpoint_identity_digest,
                        run.protocol_version,
                        run.capabilities_digest,
                        run.launch_config_digest,
                        run.request_digest,
                        run.deadline_unix_seconds,
                        run.phase,
                        run.stop_intent as i64,
                        run.collection_body,
                        run.collection_digest,
                        run.detail,
                        run.updated_seq,
                        expected_seq,
                    ],
                )?;
                if n == 0 {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "verification run {} advanced concurrently",
                            run.verification_id
                        ),
                    });
                }
            }
            Effect::SetIntakeSettings {
                settings,
                expected_revision,
            } => {
                // The singleton row is compare-and-set on the
                // caller-observed revision: the first write requires an
                // explicit absent expectation (`None`), every later
                // write the exact revision it read. Anything else —
                // a stale reload snapshot, a missing row, a forged
                // expectation — conflicts instead of overwriting the
                // active limit (#213).
                let current: Option<String> = self
                    .tx
                    .query_row(
                        "SELECT settings_revision FROM intake_settings \
                         WHERE singleton=1",
                        [],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(map_err)?;
                let guard_ok = match (current.as_deref(), expected_revision.as_deref()) {
                    (None, None) => true,
                    (Some(c), Some(e)) => c == e,
                    _ => false,
                };
                if !guard_ok {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "intake settings revision guard failed: record is {}, \
                             caller expected {}",
                            current.as_deref().unwrap_or("<absent>"),
                            expected_revision.as_deref().unwrap_or("<absent>")
                        ),
                    });
                }
                self.exec(
                    "INSERT INTO intake_settings (singleton, settings_revision, \
                     pending_queue_limit, recorded_seq) \
                     VALUES (1, ?1, ?2, ?3) \
                     ON CONFLICT(singleton) DO UPDATE SET \
                     settings_revision=excluded.settings_revision, \
                     pending_queue_limit=excluded.pending_queue_limit, \
                     recorded_seq=excluded.recorded_seq",
                    params![
                        settings.settings_revision,
                        i64::from(settings.pending_queue_limit),
                        settings.recorded_seq,
                    ],
                )?;
            }
            Effect::UpsertChangeBinding {
                binding,
                expected_seq,
            } => {
                upsert_change_binding(self, binding, *expected_seq)?;
            }
            Effect::UpsertReviewArm { arm, expected_seq } => {
                upsert_review_arm(self, arm, *expected_seq)?;
            }
            Effect::InsertArmDecision { decision } => {
                self.exec(
                    "INSERT INTO review_arm_decisions \
                     (arm_id, seq, decision, reason, source) \
                     VALUES (?1,?2,?3,?4,?5)",
                    params![
                        decision.arm_id,
                        decision.seq,
                        decision.decision,
                        decision.reason,
                        tag(&decision.source),
                    ],
                )?;
            }
            Effect::UpsertReviewPublication {
                publication,
                expected_seq,
            } => {
                upsert_review_publication(self, publication, *expected_seq)?;
            }
            Effect::InsertPublicationDecision { decision } => {
                self.exec(
                    "INSERT INTO review_publication_decisions \
                     (publication_id, seq, decision, reason) \
                     VALUES (?1,?2,?3,?4)",
                    params![
                        decision.publication_id,
                        decision.seq,
                        decision.decision,
                        decision.reason,
                    ],
                )?;
            }
            Effect::UpsertReviewSignal {
                signal,
                expected_seq,
            } => {
                upsert_review_signal(self, signal, *expected_seq)?;
            }
            Effect::InsertSignalDecision { decision } => {
                self.exec(
                    "INSERT INTO review_signal_decisions \
                     (signal_id, seq, decision, reason) \
                     VALUES (?1,?2,?3,?4)",
                    params![
                        decision.signal_id,
                        decision.seq,
                        decision.decision,
                        decision.reason,
                    ],
                )?;
            }
            Effect::UpdateInvocation {
                invocation,
                expected_state,
            } => {
                let n = self.exec(
                    "UPDATE invocations SET state=?2, process_identity=?3, \
                     descendants=?4, required_artifacts=?5, evidence_refs=?6 \
                     WHERE id=?1 AND state=?7",
                    params![
                        invocation.id.0,
                        tag(&invocation.state),
                        invocation.process_identity.as_ref().map(json).transpose()?,
                        json(&invocation.descendants)?,
                        json(&invocation.required_artifacts)?,
                        json(&invocation.evidence_refs)?,
                        tag(expected_state),
                    ],
                )?;
                if n == 0 {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "invocation {} no longer in state {:?}",
                            invocation.id.0, expected_state
                        ),
                    });
                }
            }
            Effect::InsertObservation { observation } => {
                let (scope, host, source, event_id) = match &observation.delivery {
                    Some(DeliveryId {
                        scope: DeliveryScope::Host { host },
                        source,
                        event_id,
                    }) => (
                        Some("host".to_string()),
                        Some(host.as_str().to_string()),
                        Some(source.clone()),
                        Some(event_id.clone()),
                    ),
                    Some(DeliveryId {
                        scope: DeliveryScope::Local,
                        source,
                        event_id,
                    }) => (
                        Some("local".to_string()),
                        // A NULL host key would dedupe nothing: SQLite
                        // treats NULLs as distinct in UNIQUE indexes, so
                        // every local redelivery would insert again.
                        Some(String::new()),
                        Some(source.clone()),
                        Some(event_id.clone()),
                    ),
                    None => (None, None, None, None),
                };
                self.exec(
                    "INSERT INTO observations (delivery_scope, delivery_host, \
                     delivery_source, delivery_event_id, subject_work_id, \
                     subject_execution_id, fact, observed_unix_seconds) \
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
                    params![
                        scope,
                        host,
                        source,
                        event_id,
                        observation.subject_work_id.as_ref().map(|w| w.0.clone()),
                        observation
                            .subject_execution_id
                            .as_ref()
                            .map(|e| e.0.clone()),
                        json(&observation.fact)?,
                        observation.observed_unix_seconds,
                    ],
                )?;
            }
            Effect::InsertStopIntent { intent } => {
                self.exec(
                    "INSERT INTO stop_intents (invocation_id, identities, \
                     recorded_seq) VALUES (?1,?2,?3)",
                    params![
                        intent.invocation_id.0,
                        json(&intent.identities)?,
                        intent.recorded_seq,
                    ],
                )?;
            }
            Effect::InsertHostActionIntent { intent } => {
                self.exec(
                    "INSERT INTO host_action_intents (action_id, work_id, host, \
                     repository, role, actor, action, payload_digest, status, \
                     authenticated_actor, effects, created_seq) \
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
                    params![
                        intent.action_id,
                        intent.work_id.0,
                        intent.host.as_str(),
                        json(&intent.repository)?,
                        tag(&intent.role),
                        json(&intent.actor)?,
                        json(&intent.action)?,
                        intent.payload_digest,
                        json(&intent.status)?,
                        intent.authenticated_actor.as_ref().map(json).transpose()?,
                        json(&intent.effects)?,
                        intent.created_seq,
                    ],
                )?;
            }
            Effect::UpdateHostActionIntent {
                action_id,
                status,
                authenticated_actor,
                effects,
            } => {
                self.exec(
                    "UPDATE host_action_intents SET status=?2, \
                     authenticated_actor=?3, effects=?4 WHERE action_id=?1",
                    params![
                        action_id,
                        json(status)?,
                        authenticated_actor.as_ref().map(json).transpose()?,
                        json(effects)?,
                    ],
                )?;
                // A receipt is the intent's newest outcome: any
                // recorded hold is superseded on every settle path —
                // write drain, reconcile read, or manual record.
                self.exec(
                    "DELETE FROM outbox_holds WHERE action_id=?1",
                    params![action_id],
                )?;
            }
            Effect::InsertReviewRound { round, occurrences } => {
                self.exec(
                    "INSERT INTO review_rounds (id, work_id, target, source, \
                     source_revision, completeness, set_digest, generation, seq) \
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                    params![
                        round.id,
                        round.work_id.0,
                        json(&round.target)?,
                        round.source,
                        round.source_revision,
                        round.completeness,
                        round.set_digest,
                        round.generation as i64,
                        round.seq,
                    ],
                )?;
                for o in occurrences {
                    self.exec(
                        "INSERT INTO finding_occurrences (id, round_id, \
                         source_key, content_digest, severity, position, \
                         thread_id, summary, disposition) \
                         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                        params![
                            o.id,
                            o.round_id,
                            o.source_key,
                            o.content_digest,
                            o.severity,
                            o.position,
                            o.thread_id,
                            o.summary,
                            o.disposition.map(|d| tag(&d)),
                        ],
                    )?;
                }
            }
            Effect::InsertFindingDecision { decision } => {
                self.exec(
                    "INSERT INTO finding_decisions (id, round_id, \
                     occurrence_id, choice, actor_id, rationale, seq) \
                     VALUES (?1,?2,?3,?4,?5,?6,?7)",
                    params![
                        decision.id,
                        decision.round_id,
                        decision.occurrence_id,
                        tag(&decision.choice),
                        decision.actor_id,
                        decision.rationale,
                        decision.seq,
                    ],
                )?;
            }
            Effect::InsertRoundJudgment { judgment } => {
                self.exec(
                    "INSERT INTO round_judgments (id, work_id, round_id, \
                     set_digest, decisions, actor_id, seq) \
                     VALUES (?1,?2,?3,?4,?5,?6,?7)",
                    params![
                        judgment.id,
                        judgment.work_id.0,
                        judgment.round_id,
                        judgment.set_digest,
                        json(&judgment.decisions)?,
                        judgment.actor_id,
                        judgment.seq,
                    ],
                )?;
            }
            Effect::InsertIssueClaims { work_id, issues } => {
                insert_claims(self, work_id, issues)?;
            }
            Effect::ReleaseIssueClaims { work_id } => {
                self.exec(
                    "DELETE FROM issue_claims WHERE work_id=?1",
                    params![work_id.0],
                )?;
            }
            Effect::UpdateWorkUsage { usage } => {
                self.exec(
                    "UPDATE work_usage SET fix_invocations_used=?2, \
                     transport_retries_used=?3, equivalent_failure_streak=?4, \
                     equivalent_signature=?5, \
                     first_dispatch_unix_seconds=?6, \
                     last_dispatch_unix_seconds=?7, \
                     last_progress_unix_seconds=?8, \
                     human_wait_seconds_total=?9, last_progress_basis=?10, \
                     merge_check_services=?11, source_refresh_services=?12, \
                     human_wait_open_since_unix_seconds=?13, \
                     human_wait_seconds_at_first_dispatch=?14, \
                     change_poll_services=?15, poll_enqueues=?16, \
                     advisory_transport_retries_used=?17 \
                     WHERE work_id=?1",
                    params![
                        usage.work_id.0,
                        usage.fix_invocations_used,
                        usage.transport_retries_used,
                        usage.equivalent_failure_streak,
                        usage.equivalent_signature,
                        usage.first_dispatch_unix_seconds,
                        usage.last_dispatch_unix_seconds,
                        usage.last_progress_unix_seconds,
                        usage.human_wait_seconds_total as i64,
                        usage.last_progress_basis.map(|b| b.as_str()),
                        json(&usage.merge_check_services)?,
                        json(&usage.source_refresh_services)?,
                        usage.human_wait_open_since_unix_seconds,
                        usage.human_wait_seconds_at_first_dispatch.map(|v| v as i64),
                        json(&usage.change_poll_services)?,
                        json(&usage.poll_enqueues)?,
                        usage.advisory_transport_retries_used,
                    ],
                )?;
            }
            Effect::InsertRecoveryDecision { decision } => {
                self.exec(
                    "INSERT INTO recovery_decisions (id, work_id, execution_id, \
                     classification, signature, prerequisites, detail, \
                     usage_after, seq) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                    params![
                        decision.id,
                        decision.work_id.0,
                        decision.execution_id.as_ref().map(|e| e.0.clone()),
                        decision.classification,
                        decision.signature,
                        json(&decision.prerequisites)?,
                        decision.detail,
                        json(&decision.usage_after)?,
                        decision.seq,
                    ],
                )?;
            }
            Effect::InsertRecoveryIntent { intent } => {
                self.exec(
                    "INSERT INTO recovery_intents (intent_id, work_id, \
                     execution_id, kind, due_at_unix_seconds, generation, \
                     evidence_basis, state, retirement_reason, \
                     retirement_generation, scheduled_seq) \
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
                    params![
                        intent.intent_id,
                        intent.work_id.0,
                        intent.execution_id.as_ref().map(|e| e.0.clone()),
                        intent.kind,
                        intent.due_at_unix_seconds,
                        intent.generation as i64,
                        intent.evidence_basis,
                        tag(&intent.state),
                        intent.retirement_reason,
                        intent.retirement_generation.map(|g| g as i64),
                        intent.scheduled_seq,
                    ],
                )?;
            }
            Effect::UpdateRecoveryIntent {
                intent_id,
                state,
                retirement_reason,
                evidence_generation,
            } => {
                // Closed lifecycle with idempotent retirement: a repeat
                // of the recorded transition is a no-op, any other
                // transition is refused.
                let current: Option<(String, i64, String)> = self
                    .tx
                    .query_row(
                        "SELECT state, generation, work_id FROM recovery_intents \
                         WHERE intent_id=?1",
                        params![intent_id],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                    )
                    .optional()
                    .map_err(map_err)?;
                let Some((current, intent_generation, work_id)) = current else {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!("recovery intent {intent_id} is absent"),
                    });
                };
                let target = tag(state);
                if current == target {
                    return Ok(());
                }
                if current != tag(&RecoveryIntentState::Pending) {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!("recovery intent {intent_id} is {current}, not pending"),
                    });
                }
                let retirement_generation = if matches!(state, RecoveryIntentState::Retired) {
                    let evidence = evidence_generation.ok_or_else(|| StoreError::Internal {
                        detail: format!(
                            "recovery intent {intent_id} retirement carries no evidence generation"
                        ),
                    })?;
                    // A decision made from evidence older than the
                    // intent's own scheduling generation, or older than
                    // the Work's current generation, is stale: it cannot
                    // retire an intent newer activity owns.
                    let work_generation: Option<i64> = self
                        .tx
                        .query_row(
                            "SELECT version FROM works WHERE id=?1",
                            params![work_id],
                            |r| r.get(0),
                        )
                        .optional()
                        .map_err(map_err)?;
                    let required = work_generation
                        .map(|g| (g as u64).max(intent_generation as u64))
                        .unwrap_or(intent_generation as u64);
                    if evidence < required {
                        return Err(StoreError::ConstraintConflict {
                            detail: format!(
                                "recovery intent {intent_id} cannot be retired by evidence \
                                 generation {evidence} older than generation {required}"
                            ),
                        });
                    }
                    Some(evidence as i64)
                } else {
                    None
                };
                self.exec(
                    "UPDATE recovery_intents SET state=?2, retirement_reason=?3, \
                     retirement_generation=?4 WHERE intent_id=?1 AND state='pending'",
                    params![intent_id, target, retirement_reason, retirement_generation],
                )?;
            }
            Effect::InsertIntakeRun { run } => {
                // Runs are born `open` (invocation owned, adapter call
                // in flight) or `skipped` (recorded without a launch,
                // terminal at insert) — the only insert states the spec
                // table allows. Every other state is reached through
                // the guarded UpdateIntakeRun transition.
                if !matches!(run.state, IntakeRunState::Open | IntakeRunState::Skipped) {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "intake run {} cannot be inserted in state {}",
                            run.run_id,
                            tag(&run.state)
                        ),
                    });
                }
                // Field invariants match the state table: a live run
                // keeps `detail_code`/`finished_unix_seconds` NULL; a
                // terminal insert (`skipped`) records both its bounded
                // diagnostic and its finish time.
                match run.state {
                    IntakeRunState::Open
                        if run.detail_code.is_some() || run.finished_unix_seconds.is_some() =>
                    {
                        return Err(StoreError::ConstraintConflict {
                            detail: format!(
                                "live intake run {} must keep detail_code and finished_unix_seconds NULL",
                                run.run_id
                            ),
                        });
                    }
                    IntakeRunState::Skipped
                        if run.detail_code.is_none() || run.finished_unix_seconds.is_none() =>
                    {
                        return Err(StoreError::ConstraintConflict {
                            detail: format!(
                                "terminal intake run {} must record detail_code and finished_unix_seconds",
                                run.run_id
                            ),
                        });
                    }
                    _ => {}
                }
                // Single-active backstop: the intake lease is the real
                // mutex, but a second live run must conflict even if a
                // caller bypassed it — the partial unique index makes
                // the same guarantee structural. Terminal records
                // (`skipped`, `failed`, …) never occupy the active slot
                // and stay recordable while another run is live.
                if matches!(run.state, IntakeRunState::Open | IntakeRunState::Admitting) {
                    let active: i64 = self
                        .tx
                        .query_row(
                            "SELECT COUNT(*) FROM intake_runs \
                             WHERE state IN ('open', 'admitting')",
                            [],
                            |r| r.get(0),
                        )
                        .map_err(map_err)?;
                    if active > 0 {
                        return Err(StoreError::ConstraintConflict {
                            detail: "an intake run is already active".into(),
                        });
                    }
                }
                self.exec(
                    "INSERT INTO intake_runs (run_id, trigger, selector_id, \
                     selector_version, policy_revision, settings_revision, \
                     state, detail_code, request_payload, request_digest, \
                     owner_pid, owner_started_at, owner_nonce, \
                     created_unix_seconds, finished_unix_seconds, \
                     recorded_seq) \
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16)",
                    params![
                        run.run_id,
                        tag(&run.trigger),
                        run.selector_id.as_str(),
                        i64::from(run.selector_version),
                        run.policy_revision as i64,
                        run.settings_revision,
                        tag(&run.state),
                        run.detail_code,
                        run.request_payload,
                        run.request_digest,
                        run.owner_pid,
                        run.owner_started_at,
                        run.owner_nonce,
                        run.created_unix_seconds,
                        run.finished_unix_seconds,
                        run.recorded_seq,
                    ],
                )?;
            }
            Effect::AdmitIntakeBatch { run_id, candidates } => {
                // Commit boundary B1 in one apply: the validated batch
                // and the run's `open` → `admitting` transition commit
                // together, so a crash can never leave candidates
                // without their run state, an `open` run holding
                // candidates, or `admitting` with a partial batch
                // (`docs/intake-identity-storage.md`).
                let run_state: Option<String> = self
                    .tx
                    .query_row(
                        "SELECT state FROM intake_runs WHERE run_id=?1",
                        params![run_id],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(map_err)?;
                let Some(state_tag) = run_state else {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!("intake run {run_id} is absent"),
                    });
                };
                let state: IntakeRunState = untag(&state_tag).map_err(map_err)?;
                if state != IntakeRunState::Open {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!("intake run {run_id} is {}, not open", tag(&state)),
                    });
                }
                for c in candidates {
                    // A validated batch is persisted all-`pending` with
                    // no decision links; every other status and every
                    // link is reached through the guarded
                    // UpdateIntakeCandidate transition after its submit
                    // resolves.
                    if c.run_id != run_id.as_str() {
                        return Err(StoreError::ConstraintConflict {
                            detail: format!(
                                "intake candidate ordinal {} belongs to run {}, not {run_id}",
                                c.ordinal, c.run_id
                            ),
                        });
                    }
                    if c.status != IntakeCandidateStatus::Pending
                        || c.command_id.is_some()
                        || c.work_id.is_some()
                        || c.committed_seq.is_some()
                    {
                        return Err(StoreError::ConstraintConflict {
                            detail: format!(
                                "intake candidate {}/{} must be pending with no decision links",
                                c.run_id, c.ordinal
                            ),
                        });
                    }
                    self.exec(
                        "INSERT INTO intake_candidates (run_id, ordinal, \
                         proposal_key, replay_key, payload, payload_digest, \
                         status, status_reason, command_id, work_id, \
                         committed_seq, recorded_seq) \
                         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
                        params![
                            run_id,
                            i64::from(c.ordinal),
                            c.proposal_key,
                            c.replay_key,
                            c.payload,
                            c.payload_digest,
                            tag(&c.status),
                            c.status_reason,
                            c.command_id.as_ref().map(|id| id.0.clone()),
                            c.work_id.as_ref().map(|id| id.0.clone()),
                            c.committed_seq,
                            c.recorded_seq,
                        ],
                    )?;
                }
                self.exec(
                    "UPDATE intake_runs SET state='admitting' \
                     WHERE run_id=?1 AND state='open'",
                    params![run_id],
                )?;
            }
            Effect::UpdateIntakeRun {
                run_id,
                state,
                detail_code,
                finished_unix_seconds,
                expected_state,
            } => {
                // Closed lifecycle plus an expected-state guard: the
                // store enforces both so a coordinator bug cannot
                // regress a terminal run or skip the admitting phase.
                // `docs/intake-identity-storage.md` is the table.
                let current: Option<String> = self
                    .tx
                    .query_row(
                        "SELECT state FROM intake_runs WHERE run_id=?1",
                        params![run_id],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(map_err)?;
                let Some(current) = current else {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!("intake run {run_id} is absent"),
                    });
                };
                let current_state: IntakeRunState = untag(&current).map_err(map_err)?;
                if current_state != *expected_state {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!("intake run {run_id} is {current}, not the expected state"),
                    });
                }
                let legal = matches!(
                    (current_state, *state),
                    (IntakeRunState::Open, IntakeRunState::Admitting)
                        | (IntakeRunState::Open, IntakeRunState::Failed)
                        | (IntakeRunState::Open, IntakeRunState::Interrupted)
                        | (IntakeRunState::Admitting, IntakeRunState::Completed)
                        | (IntakeRunState::Admitting, IntakeRunState::Interrupted)
                );
                if !legal {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "intake run {run_id} cannot move {current} -> {}",
                            tag(state)
                        ),
                    });
                }
                // Field invariants match the state table: live runs
                // keep both columns NULL, every terminal transition
                // records a finish time, and only `failed`/`interrupted`
                // carry a failure diagnostic.
                let fields_ok = match state {
                    IntakeRunState::Open | IntakeRunState::Admitting => {
                        detail_code.is_none() && finished_unix_seconds.is_none()
                    }
                    IntakeRunState::Completed => {
                        detail_code.is_none() && finished_unix_seconds.is_some()
                    }
                    IntakeRunState::Failed | IntakeRunState::Interrupted => {
                        detail_code.is_some() && finished_unix_seconds.is_some()
                    }
                    IntakeRunState::Skipped => false,
                };
                if !fields_ok {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "intake run {run_id} transition to {} carries an inconsistent detail/finish field set",
                            tag(state)
                        ),
                    });
                }
                // `completed` means every candidate reached a resolved
                // terminal status; a coordinator that still holds a
                // `pending`/`unknown` candidate must close the run
                // `interrupted` instead. An `interrupted` candidate is
                // terminal but unresolved: recovery never closes such a
                // run `completed`, so the store refuses it too.
                if *state == IntakeRunState::Completed {
                    let unresolved: i64 = self
                        .tx
                        .query_row(
                            "SELECT COUNT(*) FROM intake_candidates WHERE run_id=?1 \
                             AND status NOT IN ('accepted', 'replayed', 'rejected', \
                             'capacity_deferred')",
                            params![run_id],
                            |r| r.get(0),
                        )
                        .map_err(map_err)?;
                    if unresolved > 0 {
                        return Err(StoreError::ConstraintConflict {
                            detail: format!(
                                "intake run {run_id} cannot complete with {unresolved} unresolved or interrupted candidates"
                            ),
                        });
                    }
                }
                self.exec(
                    "UPDATE intake_runs SET state=?2, detail_code=?3, \
                     finished_unix_seconds=?4 \
                     WHERE run_id=?1 AND state=?5",
                    params![
                        run_id,
                        tag(state),
                        detail_code,
                        finished_unix_seconds,
                        tag(expected_state),
                    ],
                )?;
            }
            Effect::UpdateIntakeCandidate {
                candidate,
                expected_status,
            } => {
                // Identity fields are immutable: the UPDATE names only
                // the status and decision-link columns. The closed
                // transition table plus the expected-status guard mean
                // a stale or terminal writer conflicts instead of
                // regressing the row
                // (`docs/intake-identity-storage.md`).
                let current: Option<(String, String)> = self
                    .tx
                    .query_row(
                        "SELECT status, replay_key FROM intake_candidates \
                         WHERE run_id=?1 AND ordinal=?2",
                        params![candidate.run_id, i64::from(candidate.ordinal)],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()
                    .map_err(map_err)?;
                let Some((current, replay_key)) = current else {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "intake candidate {}/{} is absent",
                            candidate.run_id, candidate.ordinal
                        ),
                    });
                };
                let current_status: IntakeCandidateStatus = untag(&current).map_err(map_err)?;
                if current_status != *expected_status {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "intake candidate {}/{} is {current}, not the expected status",
                            candidate.run_id, candidate.ordinal
                        ),
                    });
                }
                use IntakeCandidateStatus as S;
                let legal = matches!(
                    (current_status, candidate.status),
                    (S::Pending, S::Accepted)
                        | (S::Pending, S::Replayed)
                        | (S::Pending, S::Rejected)
                        | (S::Pending, S::CapacityDeferred)
                        | (S::Pending, S::Unknown)
                        | (S::Pending, S::Interrupted)
                        | (S::Unknown, S::Accepted)
                        | (S::Unknown, S::Replayed)
                        | (S::Unknown, S::Rejected)
                        | (S::Unknown, S::Interrupted)
                );
                if !legal {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "intake candidate {}/{} cannot move {current} -> {}",
                            candidate.run_id,
                            candidate.ordinal,
                            tag(&candidate.status)
                        ),
                    });
                }
                // The spec's Links column is enforced, not just
                // documented: unresolved statuses keep every decision
                // link NULL (a deferred candidate must never look
                // decided), a rejection never creates Work, and the
                // decided statuses carry the command identity their
                // outcome came from. The linked ledger row itself must
                // agree: a status can never contradict the saved
                // decision it points at, and `committed_seq` is that
                // decision's `committed_at`, not an arbitrary value.
                // A replay must mirror the saved decision: when that
                // decision accepted and created a Work, the candidate
                // links the original Work; when it rejected, the
                // candidate links no Work. The linked ledger row is
                // the decision stored under *this candidate's* replay
                // key, not merely some command with the same shape — an
                // accepted decision from another proposal's key cannot
                // back this candidate.
                let saved_decision = match candidate.command_id.as_ref() {
                    Some(id) => self.command_decision_for_replay(id, &replay_key)?,
                    None => None,
                };
                let links_clear = candidate.command_id.is_none()
                    && candidate.work_id.is_none()
                    && candidate.committed_seq.is_none();
                let links_ok = match candidate.status {
                    IntakeCandidateStatus::Pending
                    | IntakeCandidateStatus::CapacityDeferred
                    | IntakeCandidateStatus::Unknown
                    | IntakeCandidateStatus::Interrupted => links_clear,
                    IntakeCandidateStatus::Rejected => match &saved_decision {
                        Some(CommandDecision::Rejected {
                            reason,
                            committed_at,
                            ..
                        }) => {
                            candidate.command_id.is_some()
                                && candidate.work_id.is_none()
                                && candidate.committed_seq == Some(*committed_at)
                                && candidate.status_reason.as_deref() == Some(tag(reason).as_str())
                        }
                        _ => false,
                    },
                    IntakeCandidateStatus::Accepted => match &saved_decision {
                        Some(CommandDecision::Accepted {
                            work_id,
                            committed_at,
                            ..
                        }) => {
                            candidate.command_id.is_some()
                                && work_id.is_some()
                                && candidate.work_id == *work_id
                                && candidate.committed_seq == Some(*committed_at)
                                && candidate.status_reason.is_none()
                        }
                        _ => false,
                    },
                    IntakeCandidateStatus::Replayed => match &saved_decision {
                        Some(CommandDecision::Accepted {
                            work_id,
                            committed_at,
                            ..
                        }) => {
                            candidate.command_id.is_some()
                                && work_id.is_some()
                                && candidate.work_id == *work_id
                                && candidate.committed_seq == Some(*committed_at)
                                && candidate.status_reason.is_none()
                        }
                        Some(CommandDecision::Rejected {
                            reason,
                            committed_at,
                            ..
                        }) => {
                            candidate.command_id.is_some()
                                && candidate.work_id.is_none()
                                && candidate.committed_seq == Some(*committed_at)
                                && candidate.status_reason.as_deref() == Some(tag(reason).as_str())
                        }
                        // An absent ledger row is refused here as well as
                        // by the command_id foreign key.
                        None => false,
                    },
                };
                if !links_ok {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "intake candidate {}/{} status {} carries an inconsistent decision-link set",
                            candidate.run_id,
                            candidate.ordinal,
                            tag(&candidate.status)
                        ),
                    });
                }
                // `replayed` reports the saved decision's outcome, so
                // the Work link is whatever that decision recorded:
                // an accepted decision that created Work must surface
                // the same `work_id` here — the link can never be
                // silently dropped — and a rejected decision never
                // carries one. The command ledger is the authority.
                if candidate.status == IntakeCandidateStatus::Replayed {
                    let command_id = candidate
                        .command_id
                        .as_ref()
                        .expect("links_ok guarantees a replayed command_id");
                    match self.command_decision(command_id)? {
                        Some(CommandDecision::Accepted { work_id, .. }) => {
                            if candidate.work_id != work_id {
                                return Err(StoreError::ConstraintConflict {
                                    detail: format!(
                                        "intake candidate {}/{} replayed link does not \
                                         match the saved decision's work",
                                        candidate.run_id, candidate.ordinal
                                    ),
                                });
                            }
                        }
                        Some(CommandDecision::Rejected { .. }) => {
                            if candidate.work_id.is_some() {
                                return Err(StoreError::ConstraintConflict {
                                    detail: format!(
                                        "intake candidate {}/{} replayed a rejection \
                                         but carries a work link",
                                        candidate.run_id, candidate.ordinal
                                    ),
                                });
                            }
                        }
                        None => {
                            return Err(StoreError::ConstraintConflict {
                                detail: format!(
                                    "intake candidate {}/{} replays an absent command \
                                     decision",
                                    candidate.run_id, candidate.ordinal
                                ),
                            });
                        }
                    }
                }
                self.exec(
                    "UPDATE intake_candidates SET status=?3, \
                     status_reason=?4, command_id=?5, work_id=?6, \
                     committed_seq=?7 \
                     WHERE run_id=?1 AND ordinal=?2 AND status=?8",
                    params![
                        candidate.run_id,
                        i64::from(candidate.ordinal),
                        tag(&candidate.status),
                        candidate.status_reason,
                        candidate.command_id.as_ref().map(|id| id.0.clone()),
                        candidate.work_id.as_ref().map(|id| id.0.clone()),
                        candidate.committed_seq,
                        tag(expected_status),
                    ],
                )?;
            }
            Effect::ReleaseProposalPin { release } => {
                // The release's structural truth, enforced inside the
                // applying transaction (#789): `released_key` must be
                // the family's current effective replay key —
                // `base_key` with no prior release, `base_key#r<N>`
                // after N — so a concurrent release conflicts rather
                // than skipping or sharing a generation, and a stale
                // release that names a superseded pin never lands.
                let actor_kind = tag(&release.actor.kind);
                let family: i64 = self
                    .tx
                    .query_row(
                        "SELECT COUNT(*) FROM intake_pin_releases \
                         WHERE origin=?1 AND actor_kind=?2 AND actor_id=?3 \
                           AND base_key=?4",
                        params![
                            release.origin.0,
                            actor_kind,
                            release.actor.external_id,
                            release.base_key
                        ],
                        |r| r.get(0),
                    )
                    .map_err(map_err)?;
                let family = family as u64;
                if release.base_key.contains('#')
                    || release.released_key != released_replay_key(&release.base_key, family)
                    || release.generation != family + 1
                {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "pin release {} does not name the family's live pin",
                            release.release_id
                        ),
                    });
                }
                // The released pin must be a saved decision of this
                // identity: releasing a key the ledger never pinned
                // mints nothing.
                let pinned: Option<CommandDecision> = self.query_opt(
                    "SELECT decision FROM commands \
                     WHERE command_id=?1 AND origin=?2 AND actor_kind=?3 \
                       AND actor_id=?4 AND idempotency_key=?5",
                    params![
                        release.released_command_id.0,
                        release.origin.0,
                        actor_kind,
                        release.actor.external_id,
                        release.released_key
                    ],
                    |row| de_row(&row.get::<_, String>(0)?),
                )?;
                let Some(decision) = pinned else {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "pin release {} names no saved decision under its replay key",
                            release.release_id
                        ),
                    });
                };
                // The row must faithfully name the Work the pinned
                // decision minted — an accepted decision's `work_id`,
                // none for a rejection. An immutable release row that
                // misattributes the release to an unrelated Work
                // corrupts the ledger the operator audits.
                let minted_work = match &decision {
                    CommandDecision::Accepted { work_id, .. } => work_id.clone(),
                    CommandDecision::Rejected { .. } => None,
                };
                if minted_work != release.released_work_id {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "pin release {} misattributes the pinned decision's work",
                            release.release_id
                        ),
                    });
                }
                // An accepted pin releases only a settled Work, checked
                // inside the applying transaction: a concurrent Retry
                // that revived the Work before this transaction began
                // is visible here and conflicts — the release never
                // unpins live work.
                if let Some(work_id) = &release.released_work_id {
                    let live: bool = self
                        .tx
                        .query_row(
                            "SELECT EXISTS(SELECT 1 FROM executions \
                             WHERE work_id=?1 \
                               AND state NOT IN ('succeeded','failed','cancelled'))",
                            params![work_id.0],
                            |r| r.get(0),
                        )
                        .map_err(map_err)?;
                    if live {
                        return Err(StoreError::ConstraintConflict {
                            detail: format!(
                                "pin release {} unpins a work that still holds a \
                                 nonterminal execution",
                                release.release_id
                            ),
                        });
                    }
                }
                self.exec(
                    "INSERT INTO intake_pin_releases \
                     (release_id, origin, actor_kind, actor_id, base_key, \
                      released_key, generation, released_command_id, \
                      released_work_id, recorded_seq, recorded_unix_seconds) \
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
                    params![
                        release.release_id,
                        release.origin.0,
                        actor_kind,
                        release.actor.external_id,
                        release.base_key,
                        release.released_key,
                        release.generation as i64,
                        release.released_command_id.0,
                        release.released_work_id.as_ref().map(|id| id.0.clone()),
                        release.recorded_seq,
                        release.recorded_unix_seconds,
                    ],
                )?;
            }
            Effect::RecordDeferral {
                execution_id,
                reason,
                diagnostic,
            } => {
                self.exec(
                    "INSERT INTO deferrals (execution_id, reason, diagnostic, \
                     since_seq) VALUES (?1,?2,?3,?4) \
                     ON CONFLICT(execution_id) DO UPDATE SET \
                     reason=?2, diagnostic=?3",
                    params![execution_id.0, reason, diagnostic, self.last_seq()?],
                )?;
            }
            Effect::ClearDeferral { execution_id } => {
                self.exec(
                    "DELETE FROM deferrals WHERE execution_id=?1",
                    params![execution_id.0],
                )?;
            }
            Effect::RecordOutboxHold {
                action_id,
                work_id,
                hold_kind,
                reason,
            } => {
                self.exec(
                    "INSERT INTO outbox_holds (action_id, work_id, \
                     kind, reason, since_seq, last_seen_seq) \
                     VALUES (?1,?2,?3,?4,?5,?5) \
                     ON CONFLICT(action_id) DO UPDATE SET work_id=?2, \
                     kind=?3, reason=?4, last_seen_seq=?5",
                    params![
                        action_id,
                        work_id.0,
                        tag(hold_kind),
                        reason,
                        self.last_seq()?,
                    ],
                )?;
            }
            Effect::ClearOutboxHold { action_id } => {
                self.exec(
                    "DELETE FROM outbox_holds WHERE action_id=?1",
                    params![action_id],
                )?;
            }
            Effect::InsertAttentionAck {
                work_id,
                attention_id,
                actor_id,
            } => {
                // Acknowledgement is a no-op upsert: a repeat of the same
                // (work, attention, actor) key is idempotent, never a
                // constraint conflict.
                self.exec(
                    "INSERT OR IGNORE INTO attention_acks (work_id, attention_id, \
                     actor_id, seq) VALUES (?1,?2,?3,?4)",
                    params![work_id.0, attention_id, actor_id, self.last_seq()?],
                )?;
            }
            Effect::MarkRequestConsumed { request_id } => {
                self.exec(
                    "UPDATE invocation_requests SET consumed=1 WHERE request_id=?1",
                    params![request_id],
                )?;
            }
            Effect::UpsertHandoff {
                handoff,
                expected_seq,
            } => {
                // Compare-and-set on recorded_seq: a concurrent
                // supervisor's write first lands here, and the loser's
                // write becomes a conflict instead of regressing the
                // row it read before doing its git work.
                let n = self.exec(
                    "INSERT INTO artifact_handoffs (artifact_id, invocation_id, \
                     request_id, work_id, execution_id, base, produced, \
                     manifest_digest, state, invalid_reason, attempt, \
                     verification_placement, recorded_seq) \
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13) \
                     ON CONFLICT(artifact_id) DO UPDATE SET base=?6, produced=?7, \
                     manifest_digest=?8, state=?9, invalid_reason=?10, \
                     attempt=?11, verification_placement=?12, recorded_seq=?13 \
                     WHERE artifact_handoffs.recorded_seq=?14",
                    params![
                        handoff.artifact_id,
                        handoff.invocation_id.0,
                        handoff.request_id,
                        handoff.work_id.0,
                        handoff.execution_id.0,
                        handoff.base,
                        handoff.produced,
                        handoff.manifest_digest,
                        tag(&handoff.state),
                        handoff.invalid_reason,
                        handoff.attempt,
                        handoff
                            .verification_placement
                            .as_ref()
                            .map(serde_json::to_string)
                            .transpose()
                            .map_err(|e| internal(Box::new(e)))?,
                        handoff.recorded_seq,
                        expected_seq,
                    ],
                )?;
                if n == 0 {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "artifact_handoffs {} advanced concurrently",
                            handoff.artifact_id
                        ),
                    });
                }
            }
            Effect::InsertVerificationResult { result } => {
                // The pre-v28 foreign key guaranteed the subject was a
                // handoff row; since #664 the union is handoff row,
                // adopted-artifact row, or a well-formed
                // `adopted/<work>/<head>` identity naming a live Work —
                // the last lets a custody deferral be recorded before
                // the provenance row's own mint (which can fault on a
                // missing source mirror). Anything else is a conflict:
                // evidence never lands on a subject that cannot exist.
                let bound: Option<i64> = self.query_opt(
                    "SELECT 1 FROM artifact_handoffs WHERE artifact_id=?1 \
                     UNION SELECT 1 FROM adopted_artifacts WHERE artifact_id=?1",
                    params![result.artifact_id],
                    |row| row.get(0),
                )?;
                let bound = bound.is_some() || {
                    match adopted_artifact_work_id(&result.artifact_id) {
                        Some(work_id) => self
                            .query_opt(
                                "SELECT 1 FROM works WHERE id=?1",
                                params![work_id],
                                |row| row.get::<_, i64>(0),
                            )?
                            .is_some(),
                        None => false,
                    }
                };
                if !bound {
                    return Err(StoreError::ConstraintConflict {
                        detail: format!(
                            "verification result for {} names artifact {} with no \
                             handoff or adopted row",
                            result.id, result.artifact_id
                        ),
                    });
                }
                // One row per (artifact, requirement): a retried
                // inconclusive run replaces its previous record so the
                // latest result is the evidence of record.
                self.exec(
                    "INSERT INTO verification_results (id, artifact_id, \
                     requirement, argv, produced, environment_digest, result, \
                     output, recorded_seq) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9) \
                     ON CONFLICT (artifact_id, requirement) DO UPDATE SET \
                     id=excluded.id, argv=excluded.argv, produced=excluded.produced, \
                     environment_digest=excluded.environment_digest, \
                     result=excluded.result, output=excluded.output, \
                     recorded_seq=excluded.recorded_seq",
                    params![
                        result.id,
                        result.artifact_id,
                        result.requirement,
                        json(&result.argv)?,
                        result.produced,
                        result.environment_digest,
                        tag(&result.result),
                        result.output,
                        result.recorded_seq,
                    ],
                )?;
            }
            Effect::InsertVerificationBaseline { baseline } => {
                // One row per (repository, base, environment key,
                // command set): a replay naming identical content is
                // absorbed; differing content under the same key is a
                // ConstraintConflict — two baseline runs must never
                // disagree about what failed on one base. A `Degraded`
                // row is the exception: it records a measurement that
                // never ran, so a later attempt replaces it rather
                // than pinning the key on a transient failure.
                let recorded: Option<VerificationBaseline> = self
                    .tx
                    .query_row(
                        &format!(
                            "SELECT {VERIFICATION_BASELINE_COLS} FROM \
                             verification_baselines WHERE repository=?1 AND \
                             base=?2 AND environment_key=?3 AND \
                             command_set_digest=?4"
                        ),
                        params![
                            baseline.repository,
                            baseline.base,
                            baseline.environment_key,
                            baseline.command_set_digest,
                        ],
                        baseline_from_row,
                    )
                    .optional()
                    .map_err(map_err)?;
                let identical = recorded.as_ref().is_some_and(|r| {
                    r.known_base_failures == baseline.known_base_failures
                        && r.state == baseline.state
                        && r.detail == baseline.detail
                });
                match recorded {
                    // `id` and `recorded_seq` name the row's own
                    // mint — the replay test is the recorded failure
                    // set, state, and detail.
                    Some(r) if r.state == VerificationBaselineState::Recorded && !identical => {
                        return Err(StoreError::ConstraintConflict {
                            detail: format!(
                                "verification baseline {} disagrees with the \
                                 recorded baseline for ({}, {}, {}, {})",
                                baseline.id,
                                baseline.repository,
                                baseline.base,
                                baseline.environment_key,
                                baseline.command_set_digest,
                            ),
                        });
                    }
                    Some(_) if identical => {}
                    Some(_) => {
                        // A degraded row stands for a measurement that
                        // never ran — the retry's row supersedes it
                        // under the same key.
                        self.exec(
                            "DELETE FROM verification_baselines WHERE \
                             repository=?1 AND base=?2 AND environment_key=?3 \
                             AND command_set_digest=?4",
                            params![
                                baseline.repository,
                                baseline.base,
                                baseline.environment_key,
                                baseline.command_set_digest,
                            ],
                        )?;
                        self.exec(
                            "INSERT INTO verification_baselines (id, repository, \
                             base, environment_key, command_set_digest, \
                             known_base_failures, state, detail, recorded_seq) \
                             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                            params![
                                baseline.id,
                                baseline.repository,
                                baseline.base,
                                baseline.environment_key,
                                baseline.command_set_digest,
                                json(&baseline.known_base_failures)?,
                                tag(&baseline.state),
                                baseline.detail,
                                baseline.recorded_seq,
                            ],
                        )?;
                    }
                    None => {
                        self.exec(
                            "INSERT INTO verification_baselines (id, repository, \
                             base, environment_key, command_set_digest, \
                             known_base_failures, state, detail, recorded_seq) \
                             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                            params![
                                baseline.id,
                                baseline.repository,
                                baseline.base,
                                baseline.environment_key,
                                baseline.command_set_digest,
                                json(&baseline.known_base_failures)?,
                                tag(&baseline.state),
                                baseline.detail,
                                baseline.recorded_seq,
                            ],
                        )?;
                    }
                }
            }
            Effect::InsertArtifactVerifyEnv { env } => {
                // One pin per (artifact, requirement): an identical
                // replay is absorbed; a slot that re-ran under a
                // drifted environment re-pins to the env its newest
                // result came from while a settled sibling keeps its
                // own key — the settle split reads the per-slot map.
                let recorded: Option<ArtifactVerifyEnv> = self
                    .tx
                    .query_row(
                        &format!(
                            "SELECT {VERIFY_ENV_COLS} FROM artifact_verify_envs \
                             WHERE artifact_id=?1 AND requirement=?2"
                        ),
                        params![env.artifact_id, env.requirement],
                        verify_env_from_row,
                    )
                    .optional()
                    .map_err(map_err)?;
                if recorded
                    .as_ref()
                    .is_none_or(|r| r.environment_key != env.environment_key)
                {
                    self.exec(
                        "INSERT OR REPLACE INTO artifact_verify_envs \
                         (artifact_id, requirement, environment_key, recorded_seq) \
                         VALUES (?1,?2,?3,?4)",
                        params![
                            env.artifact_id,
                            env.requirement,
                            env.environment_key,
                            env.recorded_seq
                        ],
                    )?;
                }
            }
        }
        Ok(())
    }

    fn save_decision(
        &mut self,
        origin: &Origin,
        actor: &Actor,
        idempotency_key: &str,
        payload_digest: &str,
        canonical_payload: &[u8],
        decision: &CommandDecision,
    ) -> Result<(), StoreError> {
        let command_id = match decision {
            CommandDecision::Accepted { command_id, .. } => command_id.0.clone(),
            CommandDecision::Rejected { command_id, .. } => command_id.0.clone(),
        };
        self.exec(
            "INSERT INTO commands (origin, actor_kind, actor_id, \
             idempotency_key, payload_digest, canonical_payload, command_id, \
             decision, seq) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
            params![
                origin.0,
                tag(&actor.kind),
                actor.external_id,
                idempotency_key,
                payload_digest,
                canonical_payload,
                command_id,
                json(decision)?,
                self.last_seq()?,
            ],
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_header_declares_the_current_format() {
        // The banner comment is the human-readable stamp: it must name
        // the same version FORMAT_VERSION enforces (#704 shadow review).
        assert!(
            SCHEMA.contains(&format!("workloop v{FORMAT_VERSION} store")),
            "schema.sql banner drifted from FORMAT_VERSION"
        );
        assert!(
            SCHEMA.contains(&format!("user_version = {FORMAT_VERSION}")),
            "schema.sql pragma comment drifted from FORMAT_VERSION"
        );
    }

    #[test]
    fn reopening_a_store_preserves_its_recorded_managed_body_root() {
        let dir = std::env::temp_dir().join(format!(
            "workloop-store-root-preserve-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("store.db");
        {
            let store = SqliteStore::open(&db, 1).unwrap();
            workloop_core::store::BodyCatalog::record_body_root(&store, "/custom/state-root")
                .unwrap();
        }
        let reopened = SqliteStore::open(&db, 1).unwrap();
        let root: String = reopened
            .conn
            .lock()
            .unwrap()
            .query_row(
                "SELECT value FROM store_meta WHERE key='body_root'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            root, "/custom/state-root",
            "reopening must not overwrite an explicit managed bodies root"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn opening_a_legacy_store_records_the_parent_default_body_root() {
        let dir =
            std::env::temp_dir().join(format!("workloop-store-root-legacy-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("store.db");
        let body = b"legacy-retained-body".to_vec();
        let body_id = workloop_core::store::retained_body_content_id(&body);
        let path = format!("bodies/{body_id}");
        {
            let store = SqliteStore::open(&db, 1).unwrap();
            // Simulate a store populated before body_root metadata existed.
            store
                .conn
                .lock()
                .unwrap()
                .execute("DELETE FROM store_meta WHERE key='body_root'", [])
                .unwrap();
            std::fs::create_dir_all(dir.join("bodies")).unwrap();
            std::fs::write(dir.join(&path), &body).unwrap();
            workloop_core::store::BodyCatalog::register_body(
                &store,
                &workloop_core::store::NewCatalogBody {
                    body_id: body_id.clone(),
                    category: "cas".into(),
                    path: path.clone(),
                    bytes: body.len() as u64,
                    registered_unix_seconds: 1,
                    eligible_after_unix_seconds: None,
                    pinned: false,
                },
            )
            .unwrap();
        }
        let reopened = SqliteStore::open(&db, 1).unwrap();
        let root: String = reopened
            .conn
            .lock()
            .unwrap()
            .query_row(
                "SELECT value FROM store_meta WHERE key='body_root'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            root,
            managed_body_root_for(&db).to_string_lossy(),
            "a legacy store without body_root metadata gains the database parent default"
        );
        let resolved = reopened
            .transact(|tx| tx.read_retained_body("cas", &path))
            .unwrap();
        assert_eq!(
            resolved.as_deref(),
            Some(body.as_slice()),
            "pre-existing retained bodies resolve after upgrade"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_relative_db_basename_resolves_to_the_absolute_current_directory() {
        let root = managed_body_root_for(std::path::Path::new("workloop.db"));
        assert!(root.is_absolute(), "{root:?}");
        assert_eq!(root, std::env::current_dir().unwrap());
    }

    #[test]
    fn legacy_adopted_rows_are_reanchored_to_the_global_event_sequence_domain() {
        let dir =
            std::env::temp_dir().join(format!("workloop-store-adopted-seq-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("store.db");
        let before;
        {
            let store = SqliteStore::open(&db, 1).unwrap();
            let conn = store.conn.lock().unwrap();
            // Reconstruct a pre-fix store: the migration marker absent,
            // the legacy id counter present, and two adopted rows carrying
            // the isolated counter's small recorded_seq values.
            conn.execute_batch(
                "PRAGMA foreign_keys=OFF; \
                 DELETE FROM store_meta WHERE key='adopted_artifact_recorded_seq_global'; \
                 INSERT OR REPLACE INTO id_counters (prefix, next) VALUES ('adopted_artifact', 2); \
                 INSERT INTO adopted_artifacts \
                     (artifact_id, work_id, produced, base, manifest_digest, \
                      verification_placement, recorded_seq) \
                     VALUES ('adopted/w/old1', 'w', 'p1', 'b1', 'm1', NULL, 1), \
                            ('adopted/w/old2', 'w', 'p2', 'b2', 'm2', NULL, 2);",
            )
            .unwrap();
            before = conn
                .query_row("SELECT COALESCE(MAX(seq), 0) FROM event_log", [], |r| {
                    r.get::<_, i64>(0)
                })
                .unwrap();
        }
        let reopened = SqliteStore::open(&db, 1).unwrap();
        let first = reopened
            .transact(|tx| tx.adopted_artifact("adopted/w/old1"))
            .unwrap()
            .unwrap();
        let second = reopened
            .transact(|tx| tx.adopted_artifact("adopted/w/old2"))
            .unwrap()
            .unwrap();
        assert!(
            first.recorded_seq > before && second.recorded_seq > before,
            "legacy adopted rows are re-anchored past the prior event tail: \
             before={before}, first={first:?}, second={second:?}"
        );
        assert!(
            first.recorded_seq < second.recorded_seq,
            "the legacy relative order is preserved in the global domain: {first:?} {second:?}"
        );
        let marker: bool = reopened
            .conn
            .lock()
            .unwrap()
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM store_meta \
                 WHERE key='adopted_artifact_recorded_seq_global')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(
            marker,
            "the migration records its one-time completion marker"
        );
        drop(reopened);

        // Reopening again is idempotent: the already-global sequences stay.
        let again = SqliteStore::open(&db, 1).unwrap();
        let first_again = again
            .transact(|tx| tx.adopted_artifact("adopted/w/old1"))
            .unwrap()
            .unwrap();
        let second_again = again
            .transact(|tx| tx.adopted_artifact("adopted/w/old2"))
            .unwrap()
            .unwrap();
        assert_eq!(first_again.recorded_seq, first.recorded_seq);
        assert_eq!(second_again.recorded_seq, second.recorded_seq);
        let next_seq = again.transact(|tx| tx.alloc_seq()).unwrap();
        assert!(
            next_seq > second.recorded_seq,
            "a fresh alloc_seq after migration continues past the re-anchored rows: \
             next={next_seq}, second={}",
            second.recorded_seq
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn legacy_verification_runs_backfill_a_stable_queue_seq_at_open() {
        let dir = std::env::temp_dir().join(format!(
            "workloop-store-verify-queue-seq-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("store.db");
        {
            let store = SqliteStore::open(&db, 1).unwrap();
            let conn = store.conn.lock().unwrap();
            conn.execute(
                "DELETE FROM store_meta WHERE key=?1",
                params![VERIFICATION_QUEUE_SEQ_KEY],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO verification_runs \
                 (verification_id, artifact_id, endpoint_id, bound_incarnation_id, \
                  endpoint_identity_digest, protocol_version, capabilities_digest, \
                  launch_config_digest, request_digest, deadline_unix_seconds, \
                  phase, stop_intent, collection_body, collection_digest, detail, \
                  updated_seq) \
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,NULL,NULL,?13,?14)",
                params![
                    "verify/legacy/a",
                    "a",
                    "edge-1",
                    "inc-1",
                    "e",
                    "p",
                    "c",
                    "l",
                    "r",
                    1_700_000_000i64,
                    "prepared",
                    0,
                    r#"{"op_counts":{"prepare":1},"note":"legacy"}"#,
                    42i64,
                ],
            )
            .unwrap();
            // A malformed detail stays untouched rather than being
            // rewritten into a decodable default row.
            conn.execute(
                "INSERT INTO verification_runs \
                 (verification_id, artifact_id, endpoint_id, bound_incarnation_id, \
                  endpoint_identity_digest, protocol_version, capabilities_digest, \
                  launch_config_digest, request_digest, deadline_unix_seconds, \
                  phase, stop_intent, collection_body, collection_digest, detail, \
                  updated_seq) \
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,NULL,NULL,?13,?14)",
                params![
                    "verify/legacy/corrupt",
                    "a",
                    "edge-1",
                    "inc-1",
                    "e",
                    "p",
                    "c",
                    "l",
                    "r",
                    1_700_000_000i64,
                    "prepared",
                    0,
                    "not-json",
                    43i64,
                ],
            )
            .unwrap();
        }
        let reopened = SqliteStore::open(&db, 1).unwrap();
        let detail: String = reopened
            .conn
            .lock()
            .unwrap()
            .query_row(
                "SELECT detail FROM verification_runs WHERE verification_id=?1",
                params!["verify/legacy/a"],
                |r| r.get(0),
            )
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&detail).unwrap();
        assert_eq!(parsed["queue_seq"].as_i64(), Some(42), "{detail}");
        assert_eq!(parsed["op_counts"]["prepare"].as_i64(), Some(1), "{detail}");
        assert_eq!(parsed["note"].as_str(), Some("legacy"), "{detail}");
        let corrupt: String = reopened
            .conn
            .lock()
            .unwrap()
            .query_row(
                "SELECT detail FROM verification_runs WHERE verification_id=?1",
                params!["verify/legacy/corrupt"],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(corrupt, "not-json", "malformed detail is never rewritten");
        drop(reopened);
        // Reopening keeps the frozen value and the migration marker.
        let again = SqliteStore::open(&db, 1).unwrap();
        let detail_again: String = again
            .conn
            .lock()
            .unwrap()
            .query_row(
                "SELECT detail FROM verification_runs WHERE verification_id=?1",
                params!["verify/legacy/a"],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(detail_again, detail, "the backfill is idempotent");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn expected_tables_cover_the_declared_schema() {
        let declared: std::collections::BTreeSet<String> = SCHEMA
            .lines()
            .filter_map(|l| l.strip_prefix("CREATE TABLE IF NOT EXISTS "))
            .map(|l| l.split('(').next().unwrap().trim().to_string())
            .collect();
        let expected: std::collections::BTreeSet<&str> = EXPECTED_TABLES.iter().copied().collect();
        assert_eq!(
            declared,
            expected.into_iter().map(String::from).collect(),
            "EXPECTED_TABLES drifted from schema.sql"
        );
    }
}
