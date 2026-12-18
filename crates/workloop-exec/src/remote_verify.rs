//! The coordinator-side remote-verification drive (`#383`,
//! `docs/remote-executor.md` §5): a remote-pinned handoff's declared
//! verification argv runs on the bound remote executor as a
//! supervisor-authorized `verify` request — never the local runner,
//! never a Worker claim.
//!
//! One run covers one artifact's whole declared command set: the
//! staged `taisan.executor.verify-task/1` body seals the verification
//! identity (`verify/<artifact_id>[/<attempt>]`), the produced
//! commit, the argv, the declared environment, and the per-command
//! bounds; the produced object closure travels as a `source.bundle`
//! workspace item exactly like an Invocation dispatch's. Evidence
//! returns inside the `collected` receipt as `verification.json`, a
//! `verify-result/1` body whose own digests re-verify at record time.
//!
//! The durable `verification_runs` row is the run's ledger — the
//! executor operation tables are Worker-request territory
//! (`executor_bindings.request_id` foreign-keys `invocation_requests`),
//! so the run row records the sealed digests, the phase the drive
//! reached, the durable stop intent, and the collected evidence.
//! Minted operations are re-derivable from the row: each op of a kind
//! mints under a monotonic ordinal persisted in the run's detail
//! before it is sent, so a crash mid-drive replays without minting a
//! conflicting command under a spent operation id.
//!
//! Invariants this module holds:
//!
//! - **Placement is the row's pin.** A remote-pinned artifact never
//!   verifies locally; the drive answers to the endpoint the run was
//!   bound to — a different configured endpoint descriptor leaves the
//!   run pending, never retargets it.
//! - **Resume only under the bound incarnation.** A session whose
//!   responder incarnation differs from the recorded one means the
//!   endpoint restarted — the run marks `lost` (a possibly-live
//!   verifier's evidence is never adopted) and a fresh attempt mints
//!   under a new verification identity, bounded by
//!   [`MAX_VERIFY_ATTEMPTS`].
//! - **No release without proof.** Collection requires a `stopped`
//!   receipt whose proof names the bound incarnation; `running`,
//!   `exited`, `unknown`, and transport faults defer the pass.
//! - **Evidence binds before it records.** `verification.json`
//!   re-parses and re-binds verification id, artifact, produced
//!   commit, command-set digest, and the declared environment — a
//!   mismatch refuses the collection and records nothing.
//! - **Inconclusive stays honest.** Refused, lost, interrupted, or
//!   evidence-less requirements keep an `Inconclusive` record — a
//!   bound marker, never a fabricated environment digest — and a
//!   bounded retry mints a fresh attempt identity.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{Value, json};
use workloop_core::domain::{VerificationOutcome, VerificationResult};
use workloop_core::executor::{
    CollectionEntry, ExecutorBindingFields, ExecutorChunkV1, ExecutorCommandV1,
    ExecutorHelloReplyV1, ExecutorLimits, ExecutorReceiptV1, ExecutorTransferV1, HandoffRepository,
    MAX_COMMAND_BYTES, MAX_VERIFY_ATTEMPTS, MAX_VERIFY_COMMANDS, MAX_VERIFY_TASK_BYTES,
    OperationKind, TransferItemV1, VerificationRunRecord, VerifyBounds, VerifyResultV1,
    VerifyTaskEnvironment, VerifyTaskV1, collection_digest, executor_canonical_json,
    input_transfer_id, item_content_digest, launch_config_digest, request_collection_id,
    verify_command_set_digest,
};
use workloop_core::placement::{BoundEndpoint, PlacementTarget};
use workloop_core::store::{Effect, Store, StoreError};
use workloop_core::worker_v2::WorkerRequestV2;

use crate::handoff::{
    self, HandoffError, HandoffLayout, VerifySpec, VerifySubject, artifact_ref,
    placement_bound_marker,
};
use crate::remote_dispatch::{RemoteDispatch, RemoteDispatchError};
use crate::remote_reconcile::{
    CHUNKED_COLLECT_CAPABILITY, CHUNKED_PREPARE_CAPABILITY, RemoteTransport,
    VERIFY_WRITABLE_PATHS_CAPABILITY, deadline_payload, mint_command, receipt_reason,
};
use crate::remote_transfer::{TransferBound, TransferError, TransferStore, item_path};

/// The total remote run attempts one artifact's verification admits —
/// a fresh attempt mints only when the previous run is terminal
/// (`refused`/`lost`) or acknowledged with unsettled requirements.
/// Retries beyond the bound leave the pending marker standing: the
/// requirement stays unproven rather than retrying forever.
/// `MAX_VERIFY_ATTEMPTS` lives in `workloop_core::executor` — the
/// lane's proof classifier reads the same bound (#602).
/// The stop grace the minted verify launch config grants — the same
/// bounded escalation window the Invocation dispatch declares.
const VERIFY_STOP_GRACE_MS: u64 = 5_000;
/// Margin beyond the per-command timeouts the run deadline carries —
/// workspace construction and collection time; staging time is
/// priced separately from the staged byte count (#738).
const VERIFY_RUN_MARGIN_SECONDS: i64 = 120;
/// The acknowledge leg's wall-clock bound, anchored on the run's
/// sealed `deadline_unix_seconds` (#667): inside the window a
/// `collected` run replays the acknowledge each pass; past it the run
/// settles `lost` — a permanently undeliverable acknowledgement can
/// neither leak mint ordinals nor pin the endpoint's staged
/// collection (the endpoint's own retention bound releases it
/// independently). Well inside the endpoint's retention so the
/// ordinary wedge resolves coordinator-side first.
pub const VERIFY_ACKNOWLEDGE_BOUND_SECONDS: i64 = 3_600;
/// The staged `verification.json` collection item id.
const VERIFICATION_JSON_ITEM: &str = "verification.json";
/// A sanity bound on transfer legs one pass issues — far past any
/// legitimate manifest (the declared input/output bound over the
/// chunk size), so reaching it means a misbehaving peer's answers
/// never advanced the journaled position.
const MAX_TRANSFER_LEGS_PER_PASS: usize = 4096;
/// Legs the staging bound prices beyond the declared chunk legs —
/// the declare and finalize legs plus slack for faulted-leg
/// re-sends the endpoint's journaled position already makes
/// idempotent (#738).
const VERIFY_PREPARE_SLACK_LEGS: u64 = 4;

/// Where one attempt's run budgets come from (#738): a fresh mint
/// prices the staging bound against the staged bytes and adds the
/// verify window; a resumed `bound` run rebuilds under the deadline
/// it sealed, so the re-derived launch config stays byte-identical.
enum DeadlineSource {
    /// A fresh mint: `verify_seconds` is the per-command bounds
    /// summed with the run margin — the verify-phase window the
    /// staging bound never borrows from. `wire_deadline` caps both
    /// budgets when the request body carries one.
    Mint {
        now_unix_seconds: i64,
        wire_deadline: Option<i64>,
        verify_seconds: i64,
    },
    /// A resumed `bound` run — the sealed row deadline stands in for
    /// both members; the staging member is ignored in that phase.
    Sealed(i64),
}

/// The bounds one attempt's staged material mints (#738).
struct AttemptBudgets {
    /// The run's absolute deadline — the value the row and the
    /// sealed launch config carry: staging plus the verify window.
    deadline_unix_seconds: i64,
    /// The coordinator-side staging bound persisted in the run
    /// detail — the `bound` phase refuses against it so a
    /// persistently faulting endpoint can hold the transfer no
    /// longer than the staged bytes' own window.
    prepare_deadline_unix_seconds: i64,
}

impl DeadlineSource {
    /// Resolve the attempt's budgets over the staged item sizes.
    fn resolve(&self, item_bytes: &[u64], limits: &ExecutorLimits) -> AttemptBudgets {
        match self {
            DeadlineSource::Mint {
                now_unix_seconds,
                wire_deadline,
                verify_seconds,
            } => {
                let staging = staging_budget_seconds(item_bytes, limits);
                let cap = wire_deadline.unwrap_or(i64::MAX);
                AttemptBudgets {
                    deadline_unix_seconds: now_unix_seconds
                        .saturating_add(staging)
                        .saturating_add(*verify_seconds)
                        .min(cap),
                    prepare_deadline_unix_seconds: now_unix_seconds
                        .saturating_add(staging)
                        .min(cap),
                }
            }
            DeadlineSource::Sealed(deadline) => AttemptBudgets {
                deadline_unix_seconds: *deadline,
                prepare_deadline_unix_seconds: *deadline,
            },
        }
    }
}

/// The transfer legs one attempt's staging window prices — whole
/// chunk legs per staged item plus the declare/finalize legs and
/// resend slack. The same count caps the Prepare operations an
/// attempt may mint: the spend is the bound's own unit, so the
/// attempt can never stage more than the window priced (#738). The
/// companion per-pass cap `staging_window_legs` stops a resumed pass
/// starting just before the bound from spending the window a second
/// time on the wall clock.
fn staging_leg_budget(item_bytes: &[u64]) -> u64 {
    let chunk_legs: u64 = item_bytes
        .iter()
        .map(|bytes| {
            bytes
                .div_ceil(crate::remote_driver::PREPARE_CHUNK_BYTES)
                .max(1)
        })
        .sum();
    chunk_legs + 2 + VERIFY_PREPARE_SLACK_LEGS
}

/// The attempt's priced Prepare-leg spend is exhausted — its ordinal
/// ledger already minted at least the leg count the staging window
/// priced for these staged bytes, whatever wire shape the legs took
/// (#738). A pre-split row mints under no priced bound — its legs
/// answer to the sealed run deadline alone.
fn staging_budget_spent(detail: &RunDetail, item_bytes: &[u64]) -> bool {
    detail.prepare_deadline_unix_seconds.is_some()
        && detail
            .op_counts
            .get(OperationKind::Prepare.as_str())
            .copied()
            .unwrap_or(0)
            >= staging_leg_budget(item_bytes)
}

/// The coordinator-side staging bound in seconds — the priced leg
/// count times the sealed per-operation bound (#738). Pricing the
/// transfer itself — instead of folding staging into the verify
/// window — is what keeps a large source bundle's staging honest
/// about the wall clock it spends.
fn staging_budget_seconds(item_bytes: &[u64], limits: &ExecutorLimits) -> i64 {
    let per_leg_seconds = limits.operation_timeout_ms.div_ceil(1000).max(1);
    staging_leg_budget(item_bytes)
        .saturating_mul(per_leg_seconds)
        .min(i64::MAX as u64) as i64
}

/// The legs a pass may still mint inside the staging bound — the
/// remaining window read in the bound's own unit: each minted leg is
/// one bounded round-trip (≤ the sealed per-operation timeout), so a
/// leg minted when fewer than `per_leg` seconds remain could hold
/// `bound` past the priced window by its own worst-case spend (#738
/// review). Counting attempts — not wall time — keeps the cap honest
/// under the pass's frozen `now`. A pre-split row's sealed run
/// deadline stands in for the bound, the same as the phase guard.
fn staging_window_legs(
    detail: &RunDetail,
    run: &VerificationRunRecord,
    now_unix_seconds: i64,
) -> u64 {
    let bound = detail
        .prepare_deadline_unix_seconds
        .unwrap_or(run.deadline_unix_seconds);
    let per_leg_seconds = detail
        .sealed_limits()
        .operation_timeout_ms
        .div_ceil(1000)
        .max(1)
        .min(i64::MAX as u64) as i64;
    ((bound - now_unix_seconds) / per_leg_seconds).max(0) as u64
}

/// The wired remote-verification drive carried on the handoff layout:
/// present exactly when the placement policy pins verification remote
/// and a remote dispatch port is configured. `None` keeps the
/// recorded deferral — remote-pending markers stand with no drive.
pub struct RemoteVerifyDrive {
    /// The session factory — the same port Invocation dispatch uses.
    pub port: std::sync::Arc<dyn RemoteDispatch>,
    /// The verification executor descriptor the run binds — the
    /// placement policy's endpoint, pinned when the row bound remote.
    pub endpoint: BoundEndpoint,
    /// The endpoint's live launch limits — read only when a new run
    /// mints; an in-flight run drives under the limits sealed into
    /// its detail, so a config reload can never move a sealed run.
    pub limits: ExecutorLimits,
    /// Coordinator scratch root the source bundle stages under.
    pub scratch_root: PathBuf,
    /// The isolation profile id the task's environment declares — the
    /// coordinator's honest expectation; the endpoint refuses a task
    /// naming a profile it does not run.
    pub profile_id: String,
}

impl Clone for RemoteVerifyDrive {
    fn clone(&self) -> Self {
        Self {
            port: self.port.clone(),
            endpoint: self.endpoint.clone(),
            limits: self.limits.clone(),
            scratch_root: self.scratch_root.clone(),
            profile_id: self.profile_id.clone(),
        }
    }
}

impl std::fmt::Debug for RemoteVerifyDrive {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteVerifyDrive")
            .field("endpoint_id", &self.endpoint.endpoint_id)
            .field("profile_id", &self.profile_id)
            .finish_non_exhaustive()
    }
}

/// The milestone state the run row's `detail` carries while the drive
/// is live: the staged `prepared_id`, the proving receipt a collect
/// must name, the collection identity an acknowledge must name, the
/// per-kind mint ordinals (persisted before send so a crash never
/// re-mints a spent operation id), and the sealed per-command bounds a
/// resumed run must re-derive byte-identically. Terminal phases reuse
/// `note` for the bounded refusal/loss reason.
#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(default)]
struct RunDetail {
    prepared_id: Option<String>,
    stop_receipt: Option<String>,
    collection_id: Option<String>,
    op_counts: BTreeMap<String, u64>,
    timeout_ms: u64,
    output_cap: u64,
    note: Option<String>,
    /// The recorded refusal is deterministic — a retried attempt
    /// derives the identical task and refuses identically, so the
    /// drive never spends another attempt identity on it.
    #[serde(default)]
    deterministic_refusal: bool,
    /// The endpoint's journaled per-item position mid chunked
    /// prepare: the `pending` answer's `next_offset` for the item the
    /// leg covered — the resume cursor a later pass continues from
    /// instead of re-sending landed bytes.
    #[serde(default)]
    prepare_offsets: BTreeMap<String, u64>,
    /// A chunked collect pull is in flight — later passes skip the
    /// bare `collect` probe and resume the pull directly, since the
    /// bare answer (`incomplete`/`limit_exceeded`) only re-engages
    /// the same pull anyway.
    #[serde(default)]
    collect_pull: bool,
    /// The requirements a collected body contested (#602 Stage C,
    /// M11): each entry names the slot and both verdicts so the
    /// contradiction is durable on the run row.
    #[serde(default)]
    conflict: Vec<String>,
    /// The recorded body is unusable — unparseable, or bound against
    /// a different seal (#602 Stage D, W1): the disposition is
    /// decided once and persisted so a replayed pass refuses without
    /// re-deriving the same fault from the same bytes.
    #[serde(default)]
    evidence_fault: Option<String>,
    /// The transfer limits the run minted under — sealed once, then
    /// re-derived byte-identically on every resumed pass (#670, D8):
    /// a config change after mint never rebinds a live run. `None`
    /// is a record minted before the field existed — those runs
    /// bound the documented fixed defaults, so `None` resolves to
    /// exactly `ExecutorLimits::default()` as the explicit legacy
    /// seal; a malformed value fails the whole-detail parse, and the
    /// rebuilt material's digest mismatch against the row's sealed
    /// digests lands `lost` — never a silently repaired seal.
    #[serde(default)]
    limits: Option<ExecutorLimits>,
    /// The endpoint's execution-slot bound the run minted under —
    /// sealed once, then read on every resumed pass's slot probe
    /// (#696): a config reload after mint never rebinds a live run's
    /// admission. `None` is a record minted before the field existed;
    /// those runs bound the documented single-slot default, so `None`
    /// resolves to exactly 1 — the same backfill `BoundEndpoint`'s
    /// serde default gives a pre-field record.
    #[serde(default)]
    max_concurrent_invocations: Option<u32>,
    /// The coordinator-side staging bound the `bound` phase refuses
    /// against (#738): staging time is priced from the staged byte
    /// count at mint and never borrows from the verify window the
    /// row deadline covers. `None` is a record minted
    /// before the split — those runs refuse at the sealed row
    /// deadline exactly as they did when minted, so the anti-wedge
    /// bound holds either way.
    #[serde(default)]
    prepare_deadline_unix_seconds: Option<i64>,
    /// The refusal landed before the remote run ever started — a
    /// `bound`/`prepared` deadline miss with no start operation
    /// spent: coordinator-side slowness, transient and retry-
    /// eligible, never consuming `MAX_VERIFY_ATTEMPTS` (#726). A
    /// record minted before the flag carries the same knowledge in
    /// its note plus an unspent `op_counts.start` — the record
    /// predicate reads both shapes.
    #[serde(default)]
    refused_before_remote_start: bool,
    /// The canonical command bytes of the start attempt still
    /// awaiting its answer — sealed at mint, resent verbatim every
    /// pass while pending so the endpoint replays admission on the
    /// one recorded operation id (`unreceipted_op`'s rule: a fresh
    /// ordinal would supersede the pending attempt and commit a new
    /// unanswered op record on the endpoint's ledger each pass,
    /// #696 review). `None` is a record minted before the field —
    /// one bounded fresh-ordinal resend, then the body seals.
    #[serde(default)]
    pending_start_command_body: Option<String>,
}

impl RunDetail {
    fn decode(raw: Option<&str>) -> Self {
        raw.and_then(|d| serde_json::from_str(d).ok())
            .unwrap_or_default()
    }

    /// The limits this run's commands and material re-derive under —
    /// the mint-time seal, or the legacy fixed defaults for a
    /// pre-#670 record.
    fn sealed_limits(&self) -> ExecutorLimits {
        self.limits.clone().unwrap_or_default()
    }

    /// The execution-slot bound this run's slot probe admits under —
    /// the mint-time seal, or the documented single-slot default for
    /// a pre-#696 record.
    fn sealed_max_concurrent_invocations(&self) -> u32 {
        self.max_concurrent_invocations.unwrap_or(1)
    }
}

/// Whether the run's endpoint request record may still hold one of
/// the endpoint's bounded execution slots — the coordinator-side
/// admission probe `remote_slot_busy` runs before any start mint.
/// `started` and
/// `stopping` map to a live record until a stop receipt bound to the
/// run's incarnation proves the writer gone — the collect/record tail
/// past that proof holds no slot. A `prepared` run that already spent
/// a start op may sit `live_unknown` endpoint-side: the answer was
/// lost but the endpoint's durable start intent could still have
/// spawned the task. Later phases are proven past live. An
/// undecodable or absent detail proves nothing about the ops the run
/// spent — the answer fails closed rather than let a corrupt record
/// admit a second start over a possibly-live verifier.
pub(crate) fn run_holds_execution_slot(run: &VerificationRunRecord) -> bool {
    let detail = run
        .detail
        .as_deref()
        .map(|raw| serde_json::from_str::<RunDetail>(raw).ok());
    match run.phase.as_str() {
        "started" | "stopping" => match detail {
            Some(Some(detail)) => detail.stop_receipt.is_none(),
            _ => true,
        },
        "prepared" => match detail {
            Some(Some(detail)) => {
                detail
                    .op_counts
                    .get(OperationKind::Start.as_str())
                    .copied()
                    .unwrap_or(0)
                    > 0
            }
            _ => true,
        },
        _ => false,
    }
}

/// One staged input body — the verify task or the produced object
/// closure — carried to the endpoint either inline (`data_b64`
/// inside one `MAX_COMMAND_BYTES` command) or as a chunked
/// `ExecutorTransferV1` manifest item.
struct StagedItem {
    item_id: &'static str,
    path: &'static str,
    body: Vec<u8>,
}

/// The inputs one run attempt is minted from — everything a resumed
/// `bound` run re-derives byte-identically.
struct RunMaterial {
    task: VerifyTaskV1,
    launch_config: Value,
    items: Vec<StagedItem>,
}

/// The material build's two outcomes: the sealed staging inputs, or a
/// deterministic refusal — a resolved bound the request's own budget
/// cannot satisfy, a task the validator declines, or a bundle over
/// the inline-item bound re-derives identically on every attempt, so
/// the refusal mints terminal rather than faulting the pass.
enum Material {
    Ready(RunMaterial),
    Refused {
        task: VerifyTaskV1,
        launch_config: Value,
        reason: String,
    },
}

/// Drive remote verification for one remote-pinned acknowledged
/// handoff: resume the in-flight run or mint the next attempt, then
/// advance it as far as this pass can — bind → prepare → start →
/// observe → collect → record → acknowledge. A transport fault or an
/// unproven answer leaves the run in its recorded phase for the next
/// pass; a terminal `refused`/`lost` run records bounded `Inconclusive`
/// evidence for every still-unsettled requirement.
///
/// Callers hold the pass-level markers: requirements without terminal
/// evidence already carry their remote-pending marker, so an
/// unsettled requirement is never silent while the drive waits on
/// remote progress.
#[allow(clippy::too_many_arguments)]
pub fn drive(
    store: &impl Store,
    layout: &HandoffLayout,
    remote: &RemoteVerifyDrive,
    subject: &VerifySubject,
    spec: &VerifySpec,
    recorded: &HashMap<String, VerificationResult>,
    now_unix_seconds: i64,
) -> Result<(), HandoffError> {
    let Some(produced) = subject.produced().map(str::to_string) else {
        return Ok(());
    };
    let argv_set = &spec.verification_argv;
    // An empty declared set settles nothing — no requirement exists
    // to refuse. A non-empty declaration the wire schema can never
    // validate (an argv over the element bound, an element over the
    // string bound, a set over the command bound) fails
    // `VerifyTaskV1::validate` at mint and lands as a deterministic
    // terminal refusal — never a silent re-index of honest entries,
    // never a requirement left pending forever.
    if argv_set.is_empty() {
        return Ok(());
    }
    // The drive answers to the executor the subject row pinned —
    // never the live configuration. A config reload naming a
    // different endpoint leaves every run pending: the live-run check
    // below already refuses resumption, and the same pin gates the
    // mint path so a fresh attempt can never bind the reloaded
    // endpoint (and terminated markers keep naming the pinned one).
    // The mismatch is a typed deferral, not a silent pass (#602
    // Stage C, M05): the gate reads repair-owed unavailability.
    if subject.placement().is_some_and(|pin| {
        pin.target != PlacementTarget::Remote || pin.executor != remote.endpoint.endpoint_id
    }) {
        return record_deferral(
            store,
            subject,
            argv_set,
            &produced,
            recorded,
            "pin_mismatch",
            "the subject's recorded verification placement names a \
             different executor than the configured verification drive",
        );
    }
    // Every requirement already carrying terminal evidence for this
    // argv and produced commit is final — the drive owes nothing. A
    // contested slot (conflict-marker row) is settled too: nothing
    // under the same binding may rewrite it (#602 Stage C, M11).
    let settled_row = |r: &&VerificationResult, argv: &[String]| {
        r.argv == argv
            && (matches!(
                r.result,
                VerificationOutcome::Pass | VerificationOutcome::Fail
            ) || workloop_core::domain::is_conflict_bound_marker(&r.environment_digest))
    };
    let unsettled: Vec<usize> = (0..argv_set.len())
        .filter(|i| {
            let requirement = format!("verification_argv[{i}]");
            !recorded
                .get(&requirement)
                .is_some_and(|r| settled_row(&r, &argv_set[*i]) && r.produced == produced)
        })
        .collect();
    let mut attempts =
        store.transact(|tx| tx.verification_runs_for_artifact(subject.artifact_id()))?;
    attempts.sort_by_key(|r| r.updated_seq);
    let live = attempts.last().filter(|r| !r.is_terminal()).cloned();

    // A run bound to a different endpoint descriptor than the
    // configured verification executor can never be resumed — the
    // recorded identity refuses retargeting. The run stays pending.
    if let Some(run) = &live
        && run.endpoint_id != remote.endpoint.endpoint_id
    {
        return record_deferral(
            store,
            subject,
            argv_set,
            &produced,
            recorded,
            "pin_mismatch",
            "the live run is bound to a different endpoint than the \
             configured verification drive — the recorded identity \
             refuses retargeting",
        );
    }
    // Everything already carries terminal evidence — unless a live
    // run is still owed its acknowledge: evidence rows landed before
    // the tombstone, so a faulted acknowledge must replay here, not
    // strand the reservation `collected` forever (#602 Stage C, M08).
    if live.is_none() && unsettled.is_empty() {
        return Ok(());
    }
    // Attempt accounting counts only runs the remote may have
    // executed: a refusal before the remote run ever started is
    // transient coordinator-side slowness and frees the bound (#726).
    // The full row count still feeds `mint_run`'s identity ordinal
    // below — verification ids stay unique across freed rows.
    let spent_attempts = attempts
        .iter()
        .filter(|r| !r.refused_before_remote_start())
        .count();
    if live.is_none() && spent_attempts >= MAX_VERIFY_ATTEMPTS {
        return Ok(());
    }
    // A recorded deterministic refusal is durable knowledge under
    // the material rules that wrote it — but the staged-input
    // surface has since grown a chunked path, so the verdict is
    // re-derived before another pass stands down on it: if the next
    // attempt's material still refuses deterministically, no attempt
    // identity is spent; if it now builds, the fresh attempt mints
    // below under its own verification identity.
    if live.is_none()
        && attempts
            .last()
            .is_some_and(|r| r.phase == "refused" && r.deterministic_refusal())
    {
        // The #672 capability gate lives in the material now, so its
        // re-derivation needs the live capability set — a session only
        // in this narrow branch. A session that cannot be established
        // yields an empty set: a task declaring writable paths
        // re-derives the same refusal (deferring the mint one pass),
        // a declaration-free task is unaffected.
        let capabilities = if spec.verification_writable_paths.is_empty() {
            Vec::new()
        } else {
            match remote
                .port
                .session(&remote.endpoint, now_unix_seconds.saturating_mul(1000))
            {
                Ok(t) => t.capabilities().to_vec(),
                Err(_) => Vec::new(),
            }
        };
        if matches!(
            attempt_material(
                store,
                remote,
                layout,
                subject,
                spec,
                argv_set,
                &produced,
                attempts.len(),
                &capabilities,
                now_unix_seconds,
            )?
            .material,
            Material::Refused { .. }
        ) {
            return Ok(());
        }
    }

    // A missing produced ref or unstageable bundle is a custody
    // problem the next pass cannot repair by itself — typed deferral,
    // not a silent pass-fault (#602 Stage C, M05).
    if live.is_none() {
        let reference = artifact_ref(subject.artifact_id());
        match handoff::git(&layout.repository, &["rev-parse", "--verify", &reference]) {
            Ok(resolved) if resolved == produced => {}
            Ok(resolved) => {
                return record_deferral(
                    store,
                    subject,
                    argv_set,
                    &produced,
                    recorded,
                    "artifact_unavailable",
                    &format!("ref {reference} resolves {resolved}, not {produced}"),
                );
            }
            Err(e) => {
                return record_deferral(
                    store,
                    subject,
                    argv_set,
                    &produced,
                    recorded,
                    "artifact_unavailable",
                    &format!("ref {reference} unresolvable: {e}"),
                );
            }
        }
    }

    let mut transport = match remote
        .port
        .session(&remote.endpoint, now_unix_seconds.saturating_mul(1000))
    {
        Ok(t) => t,
        Err(RemoteDispatchError::Unavailable { detail })
        | Err(RemoteDispatchError::Fault(detail))
        | Err(RemoteDispatchError::Busy { detail })
        | Err(RemoteDispatchError::IncarnationDrift { detail }) => {
            // A session that cannot be established is a typed
            // transient deferral: the marker row names the reason,
            // the gate keeps the requirement pending on the next
            // pass's concrete retry — never an opaque pass-fault
            // (#602 Stage C, M05). `Busy` and `IncarnationDrift` cannot
            // arise from session establishment, but they too are
            // transient statuses — the deferral marker is their only
            // safe outcome.
            return record_deferral(
                store,
                subject,
                argv_set,
                &produced,
                recorded,
                "session_unavailable",
                &format!("remote verification session: {detail}"),
            );
        }
    };

    // A live run resumed under a foreign incarnation: the endpoint
    // restarted and the bound verifier's fate is unproven — the run
    // is lost; nothing it might have produced is ever adopted.
    let mut run = match live {
        Some(mut run) if transport.session_incarnation() != run.bound_incarnation_id => {
            let mut detail = RunDetail::decode(run.detail.as_deref());
            detail.note = Some(format!(
                "bound incarnation {} no longer answers",
                run.bound_incarnation_id
            ));
            run.phase = "lost".into();
            persist_run(store, &mut run, &detail)?;
            record_terminal_inconclusive(
                store,
                remote,
                subject,
                argv_set,
                &produced,
                recorded,
                "remote run lost: bound endpoint incarnation no longer answers",
            )?;
            if spent_attempts >= MAX_VERIFY_ATTEMPTS {
                return Ok(());
            }
            match mint_run(
                store,
                remote,
                layout,
                subject,
                spec,
                argv_set,
                &produced,
                attempts.len(),
                transport.as_mut(),
                now_unix_seconds,
            )? {
                Some(run) => run,
                None => return Ok(()),
            }
        }
        Some(run) => run,
        None => match mint_run(
            store,
            remote,
            layout,
            subject,
            spec,
            argv_set,
            &produced,
            attempts.len(),
            transport.as_mut(),
            now_unix_seconds,
        )? {
            Some(run) => run,
            None => return Ok(()),
        },
    };

    // A bounded refusal at mint (an oversized source bundle) leaves a
    // terminal row and no wire traffic — land the terminated-unproven
    // evidence over the pending markers and stop.
    if run.is_terminal() {
        let detail = RunDetail::decode(run.detail.as_deref());
        record_terminal_inconclusive(
            store,
            remote,
            subject,
            argv_set,
            &produced,
            recorded,
            detail.note.as_deref().unwrap_or("remote run refused"),
        )?;
        return Ok(());
    }

    drive_run(
        store,
        remote,
        transport.as_mut(),
        layout,
        subject,
        spec,
        &mut run,
        recorded,
        now_unix_seconds,
    )
}

/// Mint the next attempt's durable run row: the verify task, the
/// sealed launch config, the staged source bundle, and the `bound`
/// record committed before any operation exists. `attempt` is the
/// count of prior runs — the verification identity derives it, so a
/// lost run's retry never reuses a spent request id.
/// The identity, deadline, and staged material one attempt
/// re-derives — shared by the bound-row mint and the
/// deterministic-refusal probe so a re-derived attempt is judged by
/// the identical inputs it would mint under.
struct AttemptMaterial {
    verification_id: String,
    deadline: i64,
    /// The coordinator-side staging bound minted with the run — the
    /// `bound` phase refuses against it; `prepared` answers to the
    /// run deadline so slot backpressure never spends the staged
    /// window (#738).
    prepare_deadline: i64,
    material: Material,
}

#[allow(clippy::too_many_arguments)]
fn attempt_material(
    store: &impl Store,
    remote: &RemoteVerifyDrive,
    layout: &HandoffLayout,
    subject: &VerifySubject,
    spec: &VerifySpec,
    argv_set: &[Vec<String>],
    produced: &str,
    attempt: usize,
    capabilities: &[String],
    now_unix_seconds: i64,
) -> Result<AttemptMaterial, HandoffError> {
    let verification_id = if attempt == 0 {
        format!("verify/{}", subject.artifact_id())
    } else {
        format!("verify/{}/{attempt}", subject.artifact_id())
    };
    let (timeout, output_cap) =
        handoff::verification_bounds(store, subject.artifact_id(), now_unix_seconds)?;
    let (wire_deadline, repository) = request_anchor(store, subject)?;
    // The verify-phase window: the wire request's own deadline caps
    // the run's absolute deadline when the body carries one, else the
    // per-command bounds summed with the run margin. Staging time is
    // priced separately inside `build_material` from the staged byte
    // count (#738) — each attempt binds its own budget fresh, never
    // refunding a spent one.
    let verify_seconds =
        timeout.as_secs() as i64 * argv_set.len() as i64 + VERIFY_RUN_MARGIN_SECONDS;
    let built = build_material(
        remote,
        layout,
        subject,
        spec,
        argv_set,
        produced,
        &verification_id,
        repository,
        (timeout, output_cap),
        &DeadlineSource::Mint {
            now_unix_seconds,
            wire_deadline,
            verify_seconds,
        },
        &remote.limits,
    )?;
    // The #672 grant rides the material so the deterministic-refusal
    // probe re-derives it: an endpoint that does not declare the
    // writable-path capability never receives the launch — the
    // refusal is durable knowledge, not a retryable fault, and a
    // gained capability re-drives under a fresh identity.
    let material = match built.material {
        Material::Ready(m)
            if !spec.verification_writable_paths.is_empty()
                && !capabilities
                    .iter()
                    .any(|c| c == VERIFY_WRITABLE_PATHS_CAPABILITY) =>
        {
            Material::Refused {
                task: m.task,
                launch_config: m.launch_config,
                reason: format!(
                    "verify task declares writable_paths but the endpoint does not declare \
                     {VERIFY_WRITABLE_PATHS_CAPABILITY}"
                ),
            }
        }
        m => m,
    };
    Ok(AttemptMaterial {
        verification_id,
        deadline: built.deadline_unix_seconds,
        prepare_deadline: built.prepare_deadline_unix_seconds,
        material,
    })
}

#[allow(clippy::too_many_arguments)]
fn mint_run(
    store: &impl Store,
    remote: &RemoteVerifyDrive,
    layout: &HandoffLayout,
    subject: &VerifySubject,
    spec: &VerifySpec,
    argv_set: &[Vec<String>],
    produced: &str,
    attempt: usize,
    transport: &mut dyn RemoteTransport,
    now_unix_seconds: i64,
) -> Result<Option<VerificationRunRecord>, HandoffError> {
    let attempt_inputs = attempt_material(
        store,
        remote,
        layout,
        subject,
        spec,
        argv_set,
        produced,
        attempt,
        transport.capabilities(),
        now_unix_seconds,
    )?;
    let verification_id = attempt_inputs.verification_id;
    let deadline = attempt_inputs.deadline;
    let material = attempt_inputs.material;
    // The #672 grant is negotiated inside the material: an endpoint
    // that does not declare the writable-path capability refuses
    // deterministically — the refusal lands unproven markers instead
    // of a degraded read-only environment silently ignoring the
    // declaration, and the refusal probe re-derives the same verdict.
    let (task, launch_config, refusal) = match material {
        Material::Ready(m) => (m.task, m.launch_config, None),
        Material::Refused {
            task,
            launch_config,
            reason,
        } => (task, launch_config, Some(reason)),
    };
    let canonical_config = executor_canonical_json(&launch_config)
        .map_err(|e| HandoffError::Transport(format!("launch config: {e}")))?;
    let capabilities_digest =
        ExecutorHelloReplyV1::capabilities_digest_of(transport.capabilities())
            .map_err(|e| HandoffError::Transport(format!("capabilities digest: {e}")))?;
    let detail = RunDetail {
        timeout_ms: task.bounds.per_command_timeout_ms,
        output_cap: task.bounds.output_cap_bytes,
        // Mint is the only point live-config limits are read — every
        // resumed pass re-derives from this seal (#670, D8).
        limits: Some(remote.limits.clone()),
        // The slot bound seals the same way — a config reload never
        // rebinds a live run's admission (#696).
        max_concurrent_invocations: Some(remote.endpoint.max_concurrent_invocations),
        note: refusal.clone(),
        // A material refusal derives identically on every attempt —
        // the refusal is durable knowledge, not a retryable fault.
        deterministic_refusal: refusal.is_some(),
        // The staging bound the `bound` phase refuses against —
        // minted from the staged bytes, sealed on the row for every
        // resumed pass (#738).
        prepare_deadline_unix_seconds: Some(attempt_inputs.prepare_deadline),
        ..RunDetail::default()
    };
    let mut run = VerificationRunRecord {
        verification_id,
        artifact_id: subject.artifact_id().to_string(),
        endpoint_id: remote.endpoint.endpoint_id.clone(),
        bound_incarnation_id: transport.session_incarnation().to_string(),
        endpoint_identity_digest: remote.endpoint.expected_identity_digest.clone(),
        protocol_version: transport.protocol_version().to_string(),
        capabilities_digest,
        launch_config_digest: launch_config_digest(&canonical_config),
        request_digest: task
            .digest()
            .map_err(|e| HandoffError::Transport(format!("task digest: {e}")))?,
        deadline_unix_seconds: deadline,
        // A bounded refusal mints terminal: no operation is ever
        // issued, the durable row records why, and the caller lands
        // the terminated-unproven evidence.
        phase: if refusal.is_some() {
            "refused".into()
        } else {
            "bound".into()
        },
        stop_intent: false,
        collection_body: None,
        collection_digest: None,
        detail: None,
        updated_seq: 0,
    };
    // The bound row commits before the first operation mints — the
    // sealed digests are what every later command derives from.
    match store.transact(|tx| {
        run.updated_seq = tx.alloc_seq()?;
        run.detail = Some(
            serde_json::to_string(&detail).map_err(|_| StoreError::Internal {
                detail: "run detail cannot serialize".into(),
            })?,
        );
        tx.apply(&Effect::UpsertVerificationRun {
            run: run.clone(),
            expected_seq: 0,
        })
    }) {
        // A concurrent supervisor minted first — resume theirs.
        Err(StoreError::ConstraintConflict { .. }) => {
            Ok(store.transact(|tx| tx.verification_run(&run.verification_id))?)
        }
        other => Ok(other.map(|_| Some(run))?),
    }
}

/// The staged material plus the budgets it resolved (#738): the mint
/// path seals the absolute deadline on the row and into the launch
/// config, and the staging bound into the run detail; a resumed
/// `bound` run rebuilds the material under its sealed deadline and
/// ignores the budgets.
struct MaterialBuild {
    material: Material,
    deadline_unix_seconds: i64,
    prepare_deadline_unix_seconds: i64,
}

/// The task + launch config + staged items one attempt mints —
/// deterministic for one (verification identity, subject, spec,
/// bounds, deadline) tuple so a resumed `bound` run rebuilds the
/// byte-identical payload.
#[allow(clippy::too_many_arguments)]
fn build_material(
    remote: &RemoteVerifyDrive,
    layout: &HandoffLayout,
    subject: &VerifySubject,
    spec: &VerifySpec,
    argv_set: &[Vec<String>],
    produced: &str,
    verification_id: &str,
    repository: HandoffRepository,
    bounds: (Duration, u64),
    deadline: &DeadlineSource,
    limits: &ExecutorLimits,
) -> Result<MaterialBuild, HandoffError> {
    let egress_hosts = declared_egress(spec);
    let task = VerifyTaskV1 {
        format_version: workloop_core::executor::VERIFY_TASK_V1_FORMAT.into(),
        verification_id: verification_id.to_string(),
        artifact_id: subject.artifact_id().to_string(),
        repository,
        base_commit: subject.base().to_string(),
        produced_commit: produced.to_string(),
        argv: argv_set.to_vec(),
        environment: VerifyTaskEnvironment {
            profile_id: remote.profile_id.to_string(),
            egress_hosts,
            writable_paths: spec.verification_writable_paths.clone(),
        },
        bounds: VerifyBounds {
            per_command_timeout_ms: bounds.0.as_millis() as u64,
            output_cap_bytes: bounds.1,
        },
    };

    let mut launch_config = json!({
        "profile_id": remote.profile_id,
        // The verify workspace is endpoint-built from the staged
        // object closure — the verifier needs a writable tree for
        // build outputs; the read-only grant would demand a
        // capability the honest descriptor never requires.
        "workspace_grant": "writable",
        "workspace_git": true,
        "work_id": subject.work_id().0.as_str(),
        "stop_grace_ms": VERIFY_STOP_GRACE_MS,
        "limits": {
            "max_input_bytes": limits.max_input_bytes,
            "max_output_bytes": limits.max_output_bytes,
            "max_item_count": limits.max_item_count,
            "operation_timeout_ms": limits.operation_timeout_ms,
        },
        "required_capabilities": if spec.verification_writable_paths.is_empty() {
            serde_json::json!(["artifact_verification"])
        } else {
            // A declared writable-path grant is negotiated, never
            // silently ignored: an endpoint that cannot bind fresh
            // per-command output areas refuses this launch at prepare
            // (#672).
            serde_json::json!(["artifact_verification", VERIFY_WRITABLE_PATHS_CAPABILITY])
        },
        "runtime_auth_mount": false,
    });

    // A deterministic refusal still seals a consistent deadline pair
    // — the budgets price the staged bytes where they exist, and the
    // launch config digests over the resolved absolute deadline.
    let refused = |task: VerifyTaskV1, mut launch_config: Value, reason: String, staged: &[u64]| {
        let budgets = deadline.resolve(staged, limits);
        launch_config["deadline_unix_seconds"] = json!(budgets.deadline_unix_seconds);
        MaterialBuild {
            material: Material::Refused {
                task,
                launch_config,
                reason,
            },
            deadline_unix_seconds: budgets.deadline_unix_seconds,
            prepare_deadline_unix_seconds: budgets.prepare_deadline_unix_seconds,
        }
    };

    // A bound the request's own budget cannot satisfy is not a
    // wire-shape violation — `verify_task.invalid` names a malformed
    // body a peer could forge, but a zero resolved bound here is the
    // request's spent deadline clamping the per-command timeout to
    // zero (#743). Classify it before the validator sees the task:
    // `verify_task.unsatisfiable`, naming the bound and the input
    // that zeroed it.
    if let Some(reason) = unsatisfiable_bounds_reason(&task, deadline) {
        return Ok(refused(task, launch_config, reason, &[]));
    }

    // A task the validator declines is a deterministic refusal — any
    // declaration outside the wire bounds (an over-long element or
    // identity, an over-sized argv or command set, a malformed egress
    // host) lands here. The refusal mints terminal instead of
    // faulting the pass: no retry repairs a bound that can only
    // shrink further.
    if let Err(e) = task.validate() {
        return Ok(refused(
            task,
            launch_config,
            format!("verify task refused: {e}"),
            &[],
        ));
    }

    // A shape-valid task can still exceed the canonical wire bound —
    // the prepare frame must carry it inline beside the bundle inside
    // one MAX_COMMAND_BYTES command. Same deterministic-refusal
    // treatment: a send that can never succeed spends no retry loop.
    let task_bytes = task
        .to_canonical_bytes()
        .map_err(|e| HandoffError::Transport(format!("verify task: {e}")))?;
    let task_len = task_bytes.len() as u64;
    if task_len > MAX_VERIFY_TASK_BYTES {
        return Ok(refused(
            task,
            launch_config,
            format!(
                "verify task {task_len} bytes exceeds the {MAX_VERIFY_TASK_BYTES}-byte canonical bound"
            ),
            &[],
        ));
    }

    // The produced object closure: one bundle pinning the artifact
    // ref the produced commit is acknowledged under — the endpoint
    // verifies the bundle, imports the pinned commit, and checks it
    // out detached. The declared input bound is checked on the
    // staged file before a single byte is read: an input no
    // staging path can ever carry refuses deterministically rather
    // than reading unbounded bytes.
    let bundle_path = stage_source_bundle(layout, subject, produced, verification_id)?;
    let bundle_bytes = std::fs::metadata(&bundle_path)?.len();
    let total = task_len + bundle_bytes;
    if total > limits.max_input_bytes {
        return Ok(refused(
            task,
            launch_config,
            format!(
                "staged input {total} bytes (task {task_len} + bundle {bundle_bytes}) exceeds the declared input bound {}",
                limits.max_input_bytes
            ),
            &[task_len, bundle_bytes],
        ));
    }
    let bundle = std::fs::read(&bundle_path)?;
    let items = vec![
        StagedItem {
            item_id: crate::remote_export::REQUEST_ITEM,
            path: crate::remote_export::REQUEST_PATH,
            body: task_bytes,
        },
        StagedItem {
            item_id: crate::remote_export::SOURCE_ITEM,
            path: crate::remote_export::SOURCE_PATH,
            body: bundle,
        },
    ];
    // The budgets resolve over the bytes the transfer legs carry —
    // the staging bound prices the chunked shape even when the
    // staged items would fit the inline frame (#738).
    let budgets = deadline.resolve(&[task_len, bundle_bytes], limits);
    launch_config["deadline_unix_seconds"] = json!(budgets.deadline_unix_seconds);
    Ok(MaterialBuild {
        material: Material::Ready(RunMaterial {
            task,
            launch_config,
            items,
        }),
        deadline_unix_seconds: budgets.deadline_unix_seconds,
        prepare_deadline_unix_seconds: budgets.prepare_deadline_unix_seconds,
    })
}

/// The honest classification a zero resolved bound earns (#743): the
/// wire validator's `verify_task.invalid` names a shape violation in
/// a staged body, but a bound the coordinator's own inputs resolved
/// to zero means the request's budget left nothing — a spent wire
/// deadline clamps the per-command timeout to zero
/// (`handoff::verification_bounds`). The refusal is
/// `verify_task.unsatisfiable` and names the offending bound plus
/// the input that zeroed it, so the terminated evidence
/// distinguishes a spent bound from a malformed task.
fn unsatisfiable_bounds_reason(task: &VerifyTaskV1, deadline: &DeadlineSource) -> Option<String> {
    let name = if task.bounds.per_command_timeout_ms == 0 {
        "per_command_timeout_ms"
    } else if task.bounds.output_cap_bytes == 0 {
        "output_cap_bytes"
    } else {
        return None;
    };
    let cause = match deadline {
        DeadlineSource::Mint {
            wire_deadline: Some(wire_deadline),
            now_unix_seconds,
            ..
        } if name == "per_command_timeout_ms" && *wire_deadline <= *now_unix_seconds => {
            format!(
                " — the request deadline {wire_deadline} is already elapsed \
                 at mint (now {now_unix_seconds})"
            )
        }
        _ => String::new(),
    };
    Some(format!(
        "verify task refused: verify_task.unsatisfiable: {name} resolved to 0{cause}"
    ))
}

/// The normalized egress host set the task declares — lowercased and
/// deduplicated, the same set `record_evidence` re-binds the reported
/// environment against.
fn declared_egress(spec: &VerifySpec) -> Vec<String> {
    spec.verification_egress_hosts
        .iter()
        .map(|h| h.to_lowercase())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// The v2 request body's wire deadline and repository identity — the
/// same immutable anchors `verification_bounds` reads. A v1 artifact
/// carries neither: the deadline is unbounded and the repository
/// identity is the local artifact store's own. An adopted-head
/// subject (#664) carries no request body either — its deadline is
/// unbounded the same way, but the repository identity is the Work's
/// recorded binding, the repository the adopted head lives in.
fn request_anchor(
    store: &impl Store,
    subject: &VerifySubject,
) -> Result<(Option<i64>, HandoffRepository), HandoffError> {
    let local = HandoffRepository {
        host: "local".into(),
        repository: subject.artifact_id().to_string(),
    };
    let Some(request_id) = subject.request_id() else {
        let work = store
            .transact(|tx| tx.work(subject.work_id()))?
            .ok_or_else(|| StoreError::Internal {
                detail: format!(
                    "adopted subject {} names a missing work",
                    subject.artifact_id()
                ),
            })?;
        return Ok((
            None,
            HandoffRepository {
                host: work.binding.repository.host.to_string(),
                repository: work.binding.repository.repository.to_string(),
            },
        ));
    };
    let body = store.transact(|tx| tx.worker_request_body(request_id))?;
    let Some(body) = body else {
        return Ok((None, local));
    };
    let req = WorkerRequestV2::parse(&body.canonical_body).map_err(|e| StoreError::Internal {
        detail: format!("worker request body unreadable: {e}"),
    })?;
    Ok((
        Some(req.budget.deadline_unix_seconds),
        HandoffRepository {
            host: req.repository.host.clone(),
            repository: req.repository.repository.clone(),
        },
    ))
}

/// `git bundle create` over the artifact ref inside the installation
/// repository — the produced commit's full reachable history under
/// the ref name the endpoint resolves. Staged under a deterministic
/// per-attempt path so a crashed mint reuses the exact bytes; the
/// caller bounds and reads the file itself.
fn stage_source_bundle(
    layout: &HandoffLayout,
    subject: &VerifySubject,
    produced: &str,
    verification_id: &str,
) -> Result<PathBuf, HandoffError> {
    let reference = artifact_ref(subject.artifact_id());
    let resolved = handoff::git(&layout.repository, &["rev-parse", "--verify", &reference])?;
    if resolved != produced {
        return Err(HandoffError::Transport(format!(
            "ref {reference} resolves {resolved}, not {produced}"
        )));
    }
    let dir = layout.out_root.join("remote-verify");
    std::fs::create_dir_all(&dir)?;
    let bundle = dir.join(format!(
        "{}.bundle",
        crate::isolation::sanitize_key(verification_id)
    ));
    if !bundle.exists() {
        handoff::git(
            &layout.repository,
            &[
                "bundle",
                "create",
                bundle.to_str().unwrap_or_default(),
                &reference,
            ],
        )?;
    }
    Ok(bundle)
}

/// The `ExecutorBindingFields` shape a mint derives from — the run
/// row's sealed identity: a verify request's `invocation_id` is the
/// verification identity itself (no Invocation exists for it).
fn fields_for(
    run: &VerificationRunRecord,
    endpoint: &BoundEndpoint,
    limits: &ExecutorLimits,
) -> ExecutorBindingFields {
    ExecutorBindingFields {
        installation_id: endpoint.installation_id.clone(),
        endpoint_id: run.endpoint_id.clone(),
        endpoint_identity_digest: run.endpoint_identity_digest.clone(),
        bound_incarnation_id: run.bound_incarnation_id.clone(),
        protocol_version: run.protocol_version.clone(),
        capabilities_digest: run.capabilities_digest.clone(),
        launch_config_digest: run.launch_config_digest.clone(),
        request_id: run.verification_id.clone(),
        invocation_id: run.verification_id.clone(),
        request_digest: run.request_digest.clone(),
        deadline_unix_ms: run.deadline_unix_seconds.saturating_mul(1000),
        limits: limits.clone(),
    }
}

/// Write the run row: detail serialized, fresh seq, compare-and-set on
/// the seq the caller last persisted at — a concurrent supervisor's
/// write conflicts instead of silently regressing.
fn persist_run(
    store: &impl Store,
    run: &mut VerificationRunRecord,
    detail: &RunDetail,
) -> Result<(), HandoffError> {
    let expected = run.updated_seq;
    let mut next = run.clone();
    next.detail = Some(
        serde_json::to_string(detail)
            .map_err(|_| HandoffError::Transport("run detail cannot serialize".into()))?,
    );
    store.transact(|tx| {
        next.updated_seq = tx.alloc_seq()?;
        tx.apply(&Effect::UpsertVerificationRun {
            run: next.clone(),
            expected_seq: expected,
        })
    })?;
    run.updated_seq = next.updated_seq;
    run.detail = next.detail;
    Ok(())
}

/// Persist the typed deferral rows (#602 Stage C, M05): when the
/// drive cannot progress — the pinned executor no longer matches the
/// configured endpoint, the produced ref cannot be staged, the
/// session cannot be established, or no remote drive is wired —
/// every still-unsettled requirement records one `Inconclusive`
/// whose environment digest is the `bound-marker-v1:deferred:<class>`
/// marker. The marker names the class the lane classifier reads
/// (`session_unavailable`/`slot_busy` stay pending; the rest are
/// repair-owed unavailable); it is a bound-marker row, so it never
/// satisfies proof, and real evidence supersedes it the pass the
/// drive recovers.
#[allow(clippy::too_many_arguments)]
pub fn record_deferral(
    store: &impl Store,
    subject: &VerifySubject,
    argv_set: &[Vec<String>],
    produced: &str,
    recorded: &HashMap<String, VerificationResult>,
    class: &str,
    note: &str,
) -> Result<(), HandoffError> {
    let executor = subject
        .placement()
        .map(|p| p.executor.as_str())
        .unwrap_or_default();
    let marker = workloop_core::domain::deferred_bound_marker(class, executor);
    for (i, argv) in argv_set.iter().enumerate() {
        let requirement = format!("verification_argv[{i}]");
        let output = format!(
            "remote verification deferred ({class}) on pinned executor '{executor}': {note}"
        );
        // A settled row (terminal verdict or contested slot) is
        // final; an identical deferred row already landed by an
        // earlier pass is a replay — never a second record.
        if recorded.get(&requirement).is_some_and(|r| {
            r.argv == *argv
                && r.produced == produced
                && (matches!(
                    r.result,
                    VerificationOutcome::Pass | VerificationOutcome::Fail
                ) || workloop_core::domain::is_conflict_bound_marker(&r.environment_digest)
                    || (r.environment_digest == marker
                        && r.result == VerificationOutcome::Inconclusive
                        && r.output == output))
        }) {
            continue;
        }
        let result = VerificationResult {
            id: String::new(),
            artifact_id: subject.artifact_id().to_string(),
            requirement,
            argv: argv.clone(),
            produced: produced.to_string(),
            environment_digest: marker.clone(),
            result: VerificationOutcome::Inconclusive,
            output,
            recorded_seq: 0,
        };
        workloop_core::work::record_verification_result(store, result)?;
    }
    Ok(())
}

/// Persist the mint ordinal for one operation kind before the command
/// it numbers is sent — the run row's copy of persist-before-send. A
/// transport fault leaves no answer: the run stays in its phase and
/// the next pass replays the recorded command — the start leg's
/// verbatim bytes, or the following ordinal's fresh operation id for
/// the other kinds — never a conflicting replay.
#[allow(clippy::too_many_arguments)]
fn mint_and_issue(
    store: &impl Store,
    run: &mut VerificationRunRecord,
    detail: &mut RunDetail,
    transport: &mut dyn RemoteTransport,
    fields: &ExecutorBindingFields,
    kind: OperationKind,
    payload: Value,
) -> Result<Option<ExecutorReceiptV1>, HandoffError> {
    let ordinal = *detail
        .op_counts
        .entry(kind.as_str().to_string())
        .or_insert(0);
    let command = mint_command(fields, kind, ordinal as usize, payload)
        .map_err(|e| HandoffError::Transport(format!("{e:?}")))?;
    if kind == OperationKind::Start
        && let Ok(bytes) = command.to_canonical_bytes()
    {
        // The pending attempt seals its canonical bytes before the
        // send — a lost answer replays the same operation id rather
        // than superseding it with a fresh ordinal that orphans the
        // recorded op on the endpoint's ledger.
        detail.pending_start_command_body = String::from_utf8(bytes).ok();
    }
    *detail
        .op_counts
        .entry(kind.as_str().to_string())
        .or_insert(0) += 1;
    persist_run(store, run, detail)?;
    match transport.issue_recorded(&command) {
        Ok(receipt) => Ok(Some(receipt)),
        Err(_) => Ok(None),
    }
}

fn receipt_status(receipt: &ExecutorReceiptV1) -> String {
    receipt
        .result
        .get("status")
        .and_then(|s| s.as_str())
        .unwrap_or("unknown")
        .to_string()
}

/// Whether a `stopped` receipt's proof names the run's bound
/// incarnation — the only release the verification reservation admits.
fn proof_binds(receipt: &ExecutorReceiptV1, bound_incarnation_id: &str) -> bool {
    receipt
        .result
        .get("proof")
        .and_then(|p| p.get("incarnation_id"))
        .and_then(|i| i.as_str())
        == Some(bound_incarnation_id)
}

/// One bounded drive pass over a live run — advances phases until a
/// remote answer leaves the drive waiting (running/exited/unknown/
/// transport fault), terminal, or complete.
#[allow(clippy::too_many_arguments)]
fn drive_run(
    store: &impl Store,
    remote: &RemoteVerifyDrive,
    transport: &mut dyn RemoteTransport,
    layout: &HandoffLayout,
    subject: &VerifySubject,
    spec: &VerifySpec,
    run: &mut VerificationRunRecord,
    recorded: &HashMap<String, VerificationResult>,
    now_unix_seconds: i64,
) -> Result<(), HandoffError> {
    let mut detail = RunDetail::decode(run.detail.as_deref());
    let fields = fields_for(run, &remote.endpoint, &detail.sealed_limits());
    let produced = subject.produced().unwrap_or_default().to_string();
    // At most this many stage advances per pass — a fresh observe
    // mint per pass keeps a long verifier's polling bounded.
    for _ in 0..16 {
        match run.phase.as_str() {
            // A run whose staging bound elapsed before the remote run
            // ever started refuses outright — a persistently faulting
            // endpoint can hold `bound` no longer than the transfer
            // window the staged bytes priced (#738). This check runs
            // once per pass; the per-leg `staging_window_legs` cap in
            // the transfer path keeps a pass starting just inside the
            // window from minting spend that outlives it. A run minted
            // before the split carries no staging bound: the sealed
            // row deadline stands in for it, so the anti-wedge rule
            // holds either way.
            "bound"
                if now_unix_seconds
                    >= detail
                        .prepare_deadline_unix_seconds
                        .unwrap_or(run.deadline_unix_seconds) =>
            {
                let note = if detail.prepare_deadline_unix_seconds.is_some() {
                    "verification staging deadline elapsed before the remote run started"
                } else {
                    "verification deadline elapsed before the remote run started"
                };
                // A `bound` run never minted a start — the remote run
                // provably never began, so the refusal is transient
                // and frees the attempt bound (#726).
                detail.refused_before_remote_start = true;
                return terminal_refused(
                    store,
                    remote,
                    run,
                    &mut detail,
                    subject,
                    &spec.verification_argv,
                    recorded,
                    note,
                );
            }
            // Once the transfer lands, `prepared` waits on the
            // endpoint's execution slot under the run deadline alone —
            // slot backpressure must not spend the staging-priced
            // window, which can sit inside the verify window a live
            // peer is entitled to hold. The refusal is transient only
            // while no start operation was ever spent: a minted start
            // ordinal means the endpoint may already hold the run, so
            // that refusal drops the never-started claim and keeps
            // the attempt (#726).
            "prepared" if now_unix_seconds >= run.deadline_unix_seconds => {
                let never_started = detail
                    .op_counts
                    .get(OperationKind::Start.as_str())
                    .copied()
                    .unwrap_or(0)
                    == 0;
                let note = if never_started {
                    detail.refused_before_remote_start = true;
                    "verification deadline elapsed before the remote run started"
                } else {
                    "verification deadline elapsed"
                };
                return terminal_refused(
                    store,
                    remote,
                    run,
                    &mut detail,
                    subject,
                    &spec.verification_argv,
                    recorded,
                    note,
                );
            }
            "bound" => {
                // Rebuild the staged material byte-identically: the
                // sealed bounds and limits live in the run's detail
                // and the sealed deadline on the row, so a resumed
                // prepare is the same payload a crash interrupted.
                let (_, repository) = request_anchor(store, subject)?;
                let material = build_material(
                    remote,
                    layout,
                    subject,
                    spec,
                    &spec.verification_argv,
                    &produced,
                    &run.verification_id,
                    repository,
                    (Duration::from_millis(detail.timeout_ms), detail.output_cap),
                    &DeadlineSource::Sealed(run.deadline_unix_seconds),
                    &detail.sealed_limits(),
                )?
                .material;
                let material = match material {
                    Material::Ready(m) => m,
                    Material::Refused { reason, .. } => {
                        return terminal_refused(
                            store,
                            remote,
                            run,
                            &mut detail,
                            subject,
                            &spec.verification_argv,
                            recorded,
                            &reason,
                        );
                    }
                };
                if material
                    .task
                    .digest()
                    .map_err(|e| HandoffError::Transport(format!("task digest: {e}")))?
                    != run.request_digest
                {
                    run.phase = "lost".into();
                    detail.note = Some("rebuilt task no longer matches the sealed digest".into());
                    persist_run(store, run, &detail)?;
                    continue;
                }
                // The sealed launch config — including its limits —
                // re-derives identically or the run cannot proceed:
                // a detail whose seal no longer produces the sealed
                // digest is `lost`, never driven under a repaired one.
                let canonical_config = executor_canonical_json(&material.launch_config)
                    .map_err(|e| HandoffError::Transport(format!("launch config: {e}")))?;
                if launch_config_digest(&canonical_config) != run.launch_config_digest {
                    run.phase = "lost".into();
                    detail.note =
                        Some("rebuilt launch config no longer matches the sealed digest".into());
                    persist_run(store, run, &detail)?;
                    continue;
                }
                let mut payload = deadline_payload(&fields, now_unix_seconds);
                payload["launch_config"] = material.launch_config.clone();
                payload["launch_config_digest"] = json!(run.launch_config_digest);
                // The inline-vs-chunked decision is priced from the
                // staged byte counts before any wire shape is built:
                // the canonical command is strictly larger than the
                // raw bodies it base64-encodes, so a raw total past
                // the frame bound can only ride the transfer legs —
                // materializing the oversized inline shape just to
                // measure it would hold several hundred MB for a
                // `max_input_bytes`-sized closure on every pass.
                let raw_items: u64 = material.items.iter().map(|i| i.body.len() as u64).sum();
                // The inline prepare stays the wire shape whenever the
                // sealed command fits one `MAX_COMMAND_BYTES` frame —
                // byte-identical to the pre-transfer path. Past the
                // bound the staged items ride the §6 transfer legs
                // instead (#658): the same declare → chunk×N →
                // finalize sequence Invocation dispatch drives, the
                // endpoint's journaled store resuming exactly where a
                // faulted pass left off.
                let chunked = raw_items > MAX_COMMAND_BYTES || {
                    payload["items"] = Value::Array(inline_items(&material));
                    mint_command(
                        &fields,
                        OperationKind::Prepare,
                        detail
                            .op_counts
                            .get(OperationKind::Prepare.as_str())
                            .copied()
                            .unwrap_or(0) as usize,
                        payload.clone(),
                    )
                    .map_err(|e| HandoffError::Transport(format!("{e:?}")))?
                    .to_canonical_bytes()
                    .map_err(|e| HandoffError::Transport(format!("prepare command: {e}")))?
                    .len() as u64
                        > MAX_COMMAND_BYTES
                };
                if chunked {
                    // The chunked sequence is the endpoint's declared
                    // mechanism — an endpoint that only speaks the
                    // inline shape refuses the attempt before any
                    // transfer leg mints, the same terminal verdict
                    // the inline bound itself was.
                    if !transport
                        .capabilities()
                        .iter()
                        .any(|c| c == CHUNKED_PREPARE_CAPABILITY)
                    {
                        return terminal_refused(
                            store,
                            remote,
                            run,
                            &mut detail,
                            subject,
                            &spec.verification_argv,
                            recorded,
                            "staged input exceeds the inline prepare bound and the endpoint does not declare chunked_prepare",
                        );
                    }
                    match drive_prepare_transfer(
                        store,
                        run,
                        &mut detail,
                        transport,
                        &fields,
                        &material,
                        now_unix_seconds,
                    )? {
                        PrepareLeg::Prepared { prepared_id } => {
                            detail.prepared_id = prepared_id;
                            run.phase = "prepared".into();
                            persist_run(store, run, &detail)?;
                        }
                        PrepareLeg::Refused { reason } => {
                            return terminal_refused(
                                store,
                                remote,
                                run,
                                &mut detail,
                                subject,
                                &spec.verification_argv,
                                recorded,
                                &reason,
                            );
                        }
                        PrepareLeg::Pending => return Ok(()),
                    }
                    continue;
                }
                // The inline Prepare spends the same priced legs the
                // chunked legs do — one op per pass still cannot
                // outspend the leg count the window priced (#738
                // review).
                if staging_budget_spent(
                    &detail,
                    &material
                        .items
                        .iter()
                        .map(|i| i.body.len() as u64)
                        .collect::<Vec<u64>>(),
                ) {
                    return terminal_refused(
                        store,
                        remote,
                        run,
                        &mut detail,
                        subject,
                        &spec.verification_argv,
                        recorded,
                        "verification staging spent its priced transfer legs",
                    );
                }
                // One inline Prepare is one bounded leg of the same
                // staging spend — a leg that cannot finish inside the
                // priced window does not mint; the pass defers and the
                // bound guard issues the refusal (#738 review).
                if staging_window_legs(&detail, run, now_unix_seconds) < 1 {
                    return Ok(());
                }
                let Some(receipt) = mint_and_issue(
                    store,
                    run,
                    &mut detail,
                    transport,
                    &fields,
                    OperationKind::Prepare,
                    payload,
                )?
                else {
                    return Ok(());
                };
                match receipt_status(&receipt).as_str() {
                    "prepared" => {
                        detail.prepared_id = receipt
                            .result
                            .get("prepared_id")
                            .and_then(|p| p.as_str())
                            .map(str::to_string);
                        run.phase = "prepared".into();
                        persist_run(store, run, &detail)?;
                    }
                    "refused" => {
                        return terminal_refused(
                            store,
                            remote,
                            run,
                            &mut detail,
                            subject,
                            &spec.verification_argv,
                            recorded,
                            &receipt_reason(Some(&receipt)),
                        );
                    }
                    _ => return Ok(()),
                }
            }
            "prepared" => {
                // A start attempt whose answer is still outstanding
                // resends byte-for-byte — the pending attempt is
                // replayed verbatim before any fresh mint
                // (`unreceipted_op`'s rule): the endpoint's replay
                // fence re-runs admission on the one recorded
                // operation id, while a fresh ordinal would commit a
                // new unanswered op record on its ledger every pass
                // the slot stays saturated (#696 review).
                let pending = detail
                    .pending_start_command_body
                    .as_deref()
                    .and_then(|b| ExecutorCommandV1::parse(b.as_bytes()).ok());
                let receipt = if let Some(command) = pending {
                    match transport.issue_recorded(&command) {
                        Ok(receipt) => receipt,
                        Err(_) => return Ok(()),
                    }
                } else {
                    // The endpoint's bounded execution slots may still
                    // hold other live requests — capacity admission is
                    // coordinator-side (docs/remote-executor.md §2.3),
                    // so possibly-live peers at the bound's limit
                    // defer this start to a later pass rather than
                    // spending a durable refused receipt on it. The
                    // bound is the run's mint-time seal, not the
                    // drive's live descriptor: a config reload never
                    // rebinds an in-flight run's admission (#670's
                    // rule, #696). A run that already spent a start op
                    // must not defer — its endpoint record may sit
                    // `live_unknown`, which peers already count as a
                    // held slot, so gating the resend would wait on
                    // itself forever; the resend is the only thing
                    // that resolves the record (the worker dispatch
                    // path bypasses the probe on a recorded start for
                    // the same reason, #756). A pre-field record
                    // carries no verbatim body — this mint seals one.
                    let start_spent = detail
                        .op_counts
                        .get(OperationKind::Start.as_str())
                        .copied()
                        .unwrap_or(0)
                        > 0;
                    if !start_spent
                        && crate::remote_reconcile::remote_slot_busy(
                            store,
                            &run.endpoint_id,
                            &run.verification_id,
                            detail.sealed_max_concurrent_invocations(),
                        )?
                    {
                        // The wait is typed knowledge, not a silent
                        // pass: a `slot_busy` deferred marker records
                        // why the live run is not advancing —
                        // transient backpressure the lane classifier
                        // keeps pending, superseded by real evidence
                        // the pass the slot frees.
                        return record_deferral(
                            store,
                            subject,
                            &spec.verification_argv,
                            &produced,
                            recorded,
                            "slot_busy",
                            "the endpoint's execution slots are held by \
                             possibly-live peer bindings or verification runs",
                        );
                    }
                    let mut payload = deadline_payload(&fields, now_unix_seconds);
                    payload["prepared_id"] = json!(
                        detail
                            .prepared_id
                            .clone()
                            .unwrap_or_else(|| format!("prep-{}", &run.request_digest[..16]))
                    );
                    payload["launch_config_digest"] = json!(run.launch_config_digest);
                    let Some(receipt) = mint_and_issue(
                        store,
                        run,
                        &mut detail,
                        transport,
                        &fields,
                        OperationKind::Start,
                        payload,
                    )?
                    else {
                        return Ok(());
                    };
                    receipt
                };
                match receipt_status(&receipt).as_str() {
                    "started" => {
                        detail.pending_start_command_body = None;
                        run.phase = "started".into();
                        persist_run(store, run, &detail)?;
                    }
                    // A start-leg `limit_exceeded` is the endpoint's
                    // execution slots holding other live requests —
                    // transient backpressure, never a
                    // durable verdict: neither ledger seals it (the
                    // endpoint keeps the operation unanswered and its
                    // request `prepared`; the run detail's minted
                    // ordinal only records that a start was spent, so
                    // no `refused`-then-`started` pair is ever
                    // recorded for one request identity). The record
                    // stays `prepared` and the next pass resends the
                    // sealed start bytes verbatim — the deadline
                    // bounds the wait, and spending a bounded
                    // `refused` attempt on a busy slot would burn the
                    // retry bound on a condition the run can simply
                    // wait out. A refusal carrying another
                    // `limit_scope` is a different bound's verdict
                    // and stays terminal.
                    "refused" if crate::remote_reconcile::receipt_is_slot_saturation(&receipt) => {
                        return Ok(());
                    }
                    "known_not_started" | "refused" => {
                        return terminal_refused(
                            store,
                            remote,
                            run,
                            &mut detail,
                            subject,
                            &spec.verification_argv,
                            recorded,
                            &receipt_reason(Some(&receipt)),
                        );
                    }
                    _ => return Ok(()),
                }
            }
            "started" | "stopping" => {
                if detail.stop_receipt.is_none() {
                    // A spent deadline commits a durable stop intent —
                    // the endpoint's own sweep SIGKILLs on its clock
                    // either way; the intent makes the stop
                    // authorized, never resumed.
                    if run.phase == "started" && now_unix_seconds >= run.deadline_unix_seconds {
                        run.stop_intent = true;
                        run.phase = "stopping".into();
                        persist_run(store, run, &detail)?;
                        continue;
                    }
                    let kind = if run.phase == "stopping"
                        && detail.op_counts.get("request_stop").copied().unwrap_or(0) == 0
                    {
                        OperationKind::RequestStop
                    } else {
                        OperationKind::Observe
                    };
                    let payload = deadline_payload(&fields, now_unix_seconds);
                    let Some(receipt) =
                        mint_and_issue(store, run, &mut detail, transport, &fields, kind, payload)?
                    else {
                        return Ok(());
                    };
                    if receipt_status(&receipt) == "stopped"
                        && proof_binds(&receipt, &run.bound_incarnation_id)
                    {
                        detail.stop_receipt = Some(receipt.receipt_digest.clone());
                        persist_run(store, run, &detail)?;
                    } else {
                        // running / exited / unknown / foreign proof —
                        // nothing proven, nothing released.
                        return Ok(());
                    }
                }
                // Stop proof held — the collect tail (bare probe or
                // §6 pull) is budgeted inside the run's deadline:
                // VERIFY_RUN_MARGIN_SECONDS prices collection into
                // it (staging carries its own bound), so a spent
                // deadline with the body still outstanding refuses
                // rather than waiting on sessions that may never
                // arrive.
                if now_unix_seconds >= run.deadline_unix_seconds {
                    return terminal_refused(
                        store,
                        remote,
                        run,
                        &mut detail,
                        subject,
                        &spec.verification_argv,
                        recorded,
                        "verification deadline elapsed with the collection still outstanding",
                    );
                }
                // Collect is authorized by the proving receipt's
                // digest. A pull in flight skips the bare probe and
                // resumes directly: the bare answer it would get is
                // the `incomplete`/`limit_exceeded` that engaged the
                // pull in the first place.
                let receipt = if detail.collect_pull {
                    None
                } else {
                    let mut payload = deadline_payload(&fields, now_unix_seconds);
                    payload["stop_proof_receipt"] = json!(detail.stop_receipt);
                    mint_and_issue(
                        store,
                        run,
                        &mut detail,
                        transport,
                        &fields,
                        OperationKind::Collect,
                        payload,
                    )?
                };
                let Some(receipt) = receipt else {
                    match drive_collect_pull(
                        store,
                        remote,
                        run,
                        &mut detail,
                        transport,
                        &fields,
                        now_unix_seconds,
                    )? {
                        CollectLeg::Collected => continue,
                        CollectLeg::Refused { reason } => {
                            return terminal_refused(
                                store,
                                remote,
                                run,
                                &mut detail,
                                subject,
                                &spec.verification_argv,
                                recorded,
                                &reason,
                            );
                        }
                        CollectLeg::Pending => return Ok(()),
                    }
                };
                match receipt_status(&receipt).as_str() {
                    "collected" => {
                        let body = match evidence_body(&receipt) {
                            Some(body) => body,
                            None => {
                                return terminal_refused(
                                    store,
                                    remote,
                                    run,
                                    &mut detail,
                                    subject,
                                    &spec.verification_argv,
                                    recorded,
                                    "collected set lacks verification.json",
                                );
                            }
                        };
                        run.collection_body = Some(body);
                        detail.collection_id = receipt
                            .result
                            .get("collection_id")
                            .and_then(|c| c.as_str())
                            .map(str::to_string);
                        run.collection_digest = receipt
                            .result
                            .get("collection_digest")
                            .and_then(|c| c.as_str())
                            .map(str::to_string);
                        run.phase = "collected".into();
                        persist_run(store, run, &detail)?;
                    }
                    "incomplete" => {
                        // An over-budget collection is only
                        // undeliverable inline: an endpoint
                        // advertising `chunked_collect` serves it over
                        // the §6 pull (#650) instead of sealing the
                        // refusal.
                        if receipt_reason(Some(&receipt)) == "limit_exceeded"
                            && transport
                                .capabilities()
                                .iter()
                                .any(|c| c == CHUNKED_COLLECT_CAPABILITY)
                        {
                            detail.collect_pull = true;
                            match drive_collect_pull(
                                store,
                                remote,
                                run,
                                &mut detail,
                                transport,
                                &fields,
                                now_unix_seconds,
                            )? {
                                CollectLeg::Collected => continue,
                                CollectLeg::Refused { reason } => {
                                    return terminal_refused(
                                        store,
                                        remote,
                                        run,
                                        &mut detail,
                                        subject,
                                        &spec.verification_argv,
                                        recorded,
                                        &reason,
                                    );
                                }
                                CollectLeg::Pending => return Ok(()),
                            }
                        }
                        return terminal_refused(
                            store,
                            remote,
                            run,
                            &mut detail,
                            subject,
                            &spec.verification_argv,
                            recorded,
                            &receipt_reason(Some(&receipt)),
                        );
                    }
                    "invalid" => {
                        return terminal_refused(
                            store,
                            remote,
                            run,
                            &mut detail,
                            subject,
                            &spec.verification_argv,
                            recorded,
                            &receipt_reason(Some(&receipt)),
                        );
                    }
                    _ => return Ok(()),
                }
            }
            "collected" => {
                // Evidence is durable — derive the requirement rows
                // before the acknowledge tombstone lands so a crash
                // re-derives from the recorded body, never a
                // re-collection. An unusable or contested body still
                // owes the acknowledge — rejecting the evidence and
                // ending the collection are separate contracts
                // (#602 Stage D, W1): the endpoint releases its
                // staged set, then the run settles `refused`.
                let read = record_evidence(
                    store,
                    remote,
                    run,
                    &mut detail,
                    subject,
                    spec,
                    &spec.verification_argv,
                    recorded,
                )?;
                // The acknowledge leg is bounded by the run's sealed
                // deadline plus the acknowledge margin (#667): an
                // answer that can never land — `acknowledgement_conflict`,
                // a permanently unreachable endpoint, a lost incarnation —
                // must not re-mint one operation per sweep forever. Past
                // the bound the run settles `lost`: recorded evidence
                // rows stand, every still-unsettled requirement gets the
                // bounded terminated-unproven marker, and the endpoint's
                // own retention sweep releases the staged set on its own
                // clock without a tombstone — a late acknowledge still
                // lands.
                if now_unix_seconds
                    >= run
                        .deadline_unix_seconds
                        .saturating_add(VERIFY_ACKNOWLEDGE_BOUND_SECONDS)
                {
                    run.phase = "lost".into();
                    detail.note =
                        Some("acknowledgement could not be delivered within the bound".into());
                    persist_run(store, run, &detail)?;
                    return record_terminal_inconclusive(
                        store,
                        remote,
                        subject,
                        &spec.verification_argv,
                        &produced,
                        recorded,
                        "remote run lost: the collection acknowledge could not be delivered within the bound",
                    );
                }
                let mut payload = deadline_payload(&fields, now_unix_seconds);
                payload["collection_id"] = json!(detail.collection_id);
                payload["collection_digest"] = json!(run.collection_digest);
                let Some(receipt) = mint_and_issue(
                    store,
                    run,
                    &mut detail,
                    transport,
                    &fields,
                    OperationKind::Acknowledge,
                    payload,
                )?
                else {
                    return Ok(());
                };
                match receipt_status(&receipt).as_str() {
                    "acknowledged" => match read {
                        EvidenceRead::Ready => {
                            run.phase = "acknowledged".into();
                            persist_run(store, run, &detail)?;
                            return Ok(());
                        }
                        EvidenceRead::Refuse {
                            terminal: Some(reason),
                        } => {
                            return terminal_refused(
                                store,
                                remote,
                                run,
                                &mut detail,
                                subject,
                                &spec.verification_argv,
                                recorded,
                                &reason,
                            );
                        }
                        EvidenceRead::Refuse { terminal: None } => {
                            run.phase = "refused".into();
                            persist_run(store, run, &detail)?;
                            return Ok(());
                        }
                    },
                    // A conflict or unknown answer keeps the run
                    // collected — the acknowledge replays next pass.
                    _ => return Ok(()),
                }
            }
            _ => return Ok(()),
        }
    }
    Ok(())
}

/// The staged items in their inline wire shape — `data_b64` bodies
/// inside the prepare payload's `items` array, the exact members the
/// pre-transfer prepare carried.
fn inline_items(material: &RunMaterial) -> Vec<Value> {
    material
        .items
        .iter()
        .map(|i| {
            json!({
                "item_id": i.item_id,
                "dest": if i.item_id == crate::remote_export::REQUEST_ITEM {
                    "request"
                } else {
                    "workspace"
                },
                "path": i.path,
                "digest": item_content_digest(&i.body),
                "bytes": i.body.len(),
                "data_b64": base64_encode(&i.body),
            })
        })
        .collect()
}

/// The declared input transfer the staged items ride when the inline
/// command cannot carry them: `tr-in-`/collection identities derive
/// from the verification identity — safe inside the transfer-id
/// grammar even though `verify/...` request ids carry `/` (#658).
fn prepare_manifest(run: &VerificationRunRecord, material: &RunMaterial) -> ExecutorTransferV1 {
    ExecutorTransferV1::declared(
        input_transfer_id(&run.verification_id),
        request_collection_id(&run.verification_id),
        crate::remote_driver::PREPARE_CHUNK_BYTES,
        material
            .items
            .iter()
            .map(|i| TransferItemV1 {
                item_id: i.item_id.into(),
                path: i.path.into(),
                bytes: i.body.len() as u64,
                digest: item_content_digest(&i.body),
            })
            .collect(),
    )
    .expect("staged items always declare a valid transfer manifest")
}

/// One chunked prepare's outcome for this pass: the staged tree
/// committed (`prepared`), a terminal typed refusal, or an
/// unproven/deferred answer the next pass resumes from.
enum PrepareLeg {
    Prepared { prepared_id: Option<String> },
    Refused { reason: String },
    Pending,
}

/// Drive the §6 `declare → chunk×N → finalize` sequence carrying the
/// staged inputs — the same mechanism Invocation dispatch uses
/// (#642), minted as `Prepare` operations under the run's ordinal
/// ledger. The endpoint's journaled store is the resume authority:
/// `detail.prepare_offsets` mirrors each item's acknowledged position
/// so a faulted pass re-sends only what the journal lacks, and an
/// endpoint answer reporting a position behind the cursor resyncs the
/// cursor rather than faulting the pass.
fn drive_prepare_transfer(
    store: &impl Store,
    run: &mut VerificationRunRecord,
    detail: &mut RunDetail,
    transport: &mut dyn RemoteTransport,
    fields: &ExecutorBindingFields,
    material: &RunMaterial,
    now_unix_seconds: i64,
) -> Result<PrepareLeg, HandoffError> {
    let manifest = prepare_manifest(run, material);
    let manifest_json = serde_json::to_value(&manifest)
        .map_err(|e| HandoffError::Transport(format!("transfer manifest: {e}")))?;

    // The staging window is priced in legs, so the spend itself is
    // the bound's unit: the attempt mints no more Prepare operations
    // than the staged bytes bought, whatever wall clock or re-sent
    // position a leg's answer takes — a pass's frozen `now` never
    // sees the time legs spend inside it (#738 review). The ordinal
    // ledger is the authoritative count: a minted-but-faulted leg
    // spends the same op a landed one did. A pre-split row mints
    // under no priced bound — its legs answer to the sealed run
    // deadline alone. Spending the last priced leg is a refusal of
    // this attempt's transfer, retryable under the attempt bound —
    // the next attempt mints under a fresh verification id, so its
    // transfer is a new journal that re-stages from zero under its
    // own priced budget; the journaled-position resume above holds
    // across passes within an attempt, not across attempts.
    let item_bytes: Vec<u64> = material.items.iter().map(|i| i.body.len() as u64).collect();
    let budget_spent = |detail: &RunDetail| staging_budget_spent(detail, &item_bytes);
    if budget_spent(detail) {
        return Ok(PrepareLeg::Refused {
            reason: "verification staging spent its priced transfer legs".into(),
        });
    }
    // The leg budget bounds the attempt's total spend; this second
    // count bounds what a single pass may still spend on the wall
    // clock — `drive_run` checks the bound once per pass, and a
    // resumed pass entering just before it could otherwise mint its
    // whole remaining budget past the deadline (#738 review). The
    // pass defers rather than refuses here: the phase guard issues
    // the typed refusal once the bound itself elapses.
    let window_legs = staging_window_legs(detail, run, now_unix_seconds);
    let mut pass_mints = 0u64;
    if pass_mints >= window_legs {
        return Ok(PrepareLeg::Pending);
    }

    // declare — the journaled position the endpoint already holds
    // replays as `pending`; a `prepared` verdict is the bound-request
    // shortcut answering for a committed request.
    let mut legs = 0usize;
    pass_mints += 1;
    match issue_prepare_leg(
        store,
        run,
        detail,
        transport,
        fields,
        material,
        &manifest,
        now_unix_seconds,
        json!({"phase": "declare", "manifest": manifest_json}),
    )? {
        LegAnswer::Prepared { prepared_id } => return Ok(PrepareLeg::Prepared { prepared_id }),
        LegAnswer::Refused { reason } => return Ok(PrepareLeg::Refused { reason }),
        LegAnswer::Pending => return Ok(PrepareLeg::Pending),
        LegAnswer::At { .. } | LegAnswer::Staged => {}
    }
    legs += 1;

    // chunks — per-item cursors resume at the position the endpoint
    // last acknowledged; an answer behind the cursor rewinds it (the
    // endpoint's journal is authoritative), an answer past it skips
    // landed bytes.
    for item in &material.items {
        loop {
            let staged = detail
                .prepare_offsets
                .get(item.item_id)
                .copied()
                .unwrap_or(0);
            if staged >= item.body.len() as u64 {
                break;
            }
            if legs >= MAX_TRANSFER_LEGS_PER_PASS {
                return Ok(PrepareLeg::Pending);
            }
            if budget_spent(detail) {
                return Ok(PrepareLeg::Refused {
                    reason: "verification staging spent its priced transfer legs".into(),
                });
            }
            if pass_mints >= window_legs {
                return Ok(PrepareLeg::Pending);
            }
            let end = (staged + manifest.chunk_size).min(item.body.len() as u64);
            let body = &item.body[staged as usize..end as usize];
            let chunk = ExecutorChunkV1::new(
                manifest.transfer_id.clone(),
                manifest.collection_id.clone(),
                item.item_id,
                staged,
                body,
            );
            let transfer = json!({
                "phase": "chunk",
                "chunk": serde_json::to_value(&chunk)
                    .map_err(|e| HandoffError::Transport(format!("chunk header: {e}")))?,
                "data_b64": base64_encode(body),
            });
            pass_mints += 1;
            match issue_prepare_leg(
                store,
                run,
                detail,
                transport,
                fields,
                material,
                &manifest,
                now_unix_seconds,
                transfer,
            )? {
                LegAnswer::Prepared { prepared_id } => {
                    return Ok(PrepareLeg::Prepared { prepared_id });
                }
                LegAnswer::Refused { reason } => return Ok(PrepareLeg::Refused { reason }),
                // A chunk answer without the journaled position is the
                // wire's unproven outcome — the pass defers rather
                // than re-sending a leg the endpoint may have
                // sequenced.
                LegAnswer::Pending | LegAnswer::Staged => return Ok(PrepareLeg::Pending),
                LegAnswer::At { next_offset } => {
                    legs += 1;
                    detail
                        .prepare_offsets
                        .insert(item.item_id.to_string(), next_offset);
                }
            }
        }
    }

    // finalize — the endpoint commits the declared manifest into the
    // same prepared tree the inline path produces.
    if legs >= MAX_TRANSFER_LEGS_PER_PASS {
        return Ok(PrepareLeg::Pending);
    }
    if budget_spent(detail) {
        return Ok(PrepareLeg::Refused {
            reason: "verification staging spent its priced transfer legs".into(),
        });
    }
    if pass_mints >= window_legs {
        return Ok(PrepareLeg::Pending);
    }
    match issue_prepare_leg(
        store,
        run,
        detail,
        transport,
        fields,
        material,
        &manifest,
        now_unix_seconds,
        json!({"phase": "finalize", "manifest": manifest_json}),
    )? {
        LegAnswer::Prepared { prepared_id } => Ok(PrepareLeg::Prepared { prepared_id }),
        LegAnswer::Refused { reason } => Ok(PrepareLeg::Refused { reason }),
        LegAnswer::Pending | LegAnswer::Staged | LegAnswer::At { .. } => Ok(PrepareLeg::Pending),
    }
}

/// Mint and issue one chunked-prepare leg under the run's `Prepare`
/// ordinal ledger — the declared envelope members the inline prepare
/// carries (`launch_config`/`launch_config_digest`/deadline) plus the
/// `transfer` frame, so the endpoint validates the same binding a
/// bare prepare names.
#[allow(clippy::too_many_arguments)]
fn issue_prepare_leg(
    store: &impl Store,
    run: &mut VerificationRunRecord,
    detail: &mut RunDetail,
    transport: &mut dyn RemoteTransport,
    fields: &ExecutorBindingFields,
    material: &RunMaterial,
    manifest: &ExecutorTransferV1,
    now_unix_seconds: i64,
    transfer: Value,
) -> Result<LegAnswer, HandoffError> {
    let mut payload = deadline_payload(fields, now_unix_seconds);
    payload["launch_config"] = material.launch_config.clone();
    payload["launch_config_digest"] = json!(run.launch_config_digest);
    payload["transfer"] = transfer;
    let Some(receipt) = mint_and_issue(
        store,
        run,
        detail,
        transport,
        fields,
        OperationKind::Prepare,
        payload,
    )?
    else {
        return Ok(LegAnswer::Pending);
    };
    Ok(leg_answer(&receipt, manifest))
}

/// A `pending` receipt's journaled position for the leg's item, or
/// the terminal answer the leg carried — `pending` without an
/// attached position is the declare leg's progress signal.
enum LegAnswer {
    /// `pending`, no per-item position to apply (declare replay).
    Staged,
    /// `pending` reporting the journaled end for the leg's item.
    At {
        next_offset: u64,
    },
    Prepared {
        prepared_id: Option<String>,
    },
    Refused {
        reason: String,
    },
    /// Transport fault or an unproven status — the pass defers.
    Pending,
}

/// Classify one transfer leg's receipt: `pending` answers carry the
/// endpoint's journaled position (validated against the leg's own
/// transfer id), `prepared` commits, `refused` is the typed terminal
/// verdict, anything else is unproven.
fn leg_answer(receipt: &ExecutorReceiptV1, manifest: &ExecutorTransferV1) -> LegAnswer {
    match receipt_status(receipt).as_str() {
        "pending" => {
            if receipt.result.get("transfer_id").and_then(|t| t.as_str())
                != Some(manifest.transfer_id.as_str())
            {
                return LegAnswer::Pending;
            }
            match receipt.result.get("next_offset").and_then(|n| n.as_u64()) {
                Some(next_offset) => LegAnswer::At { next_offset },
                None => LegAnswer::Staged,
            }
        }
        "prepared" => LegAnswer::Prepared {
            prepared_id: receipt
                .result
                .get("prepared_id")
                .and_then(|p| p.as_str())
                .map(str::to_string),
        },
        "refused" => LegAnswer::Refused {
            reason: receipt_reason(Some(receipt)),
        },
        _ => LegAnswer::Pending,
    }
}

/// One chunked collect pull's outcome for this pass.
enum CollectLeg {
    Collected,
    Refused { reason: String },
    Pending,
}

/// Drive the §6 `declare → chunk×N → finalize` pull the endpoint
/// serves an over-inline collection under (#650): `Collect`
/// operations minted under the run's ordinal ledger, staged bodies
/// journaled into the coordinator's own transfer store so a faulted
/// pull re-serves nothing. The finalize `collected` receipt's
/// descriptors re-verify against the staged bytes before any evidence
/// lands — the same binding the inline arm's `data_b64` bodies carry.
#[allow(clippy::too_many_arguments)]
fn drive_collect_pull(
    store: &impl Store,
    remote: &RemoteVerifyDrive,
    run: &mut VerificationRunRecord,
    detail: &mut RunDetail,
    transport: &mut dyn RemoteTransport,
    fields: &ExecutorBindingFields,
    now_unix_seconds: i64,
) -> Result<CollectLeg, HandoffError> {
    // Capability honesty is per session, not per pull (#650): both
    // entries into a recorded pull — the persisted `collect_pull`
    // resume and the faulted bare probe's fallback — re-check the
    // live session before any leg mints, so a session that does not
    // declare `chunked_collect` never sees a `transfer` member. The
    // pull stays open: a later capable session resumes it from the
    // journaled position, and the run's deadline bounds the wait.
    if !transport
        .capabilities()
        .iter()
        .any(|c| c == CHUNKED_COLLECT_CAPABILITY)
    {
        return Ok(CollectLeg::Pending);
    }
    let store_root = remote
        .scratch_root
        .join("remote-collect-transfer")
        .join(crate::isolation::sanitize_key(&run.verification_id));
    let transfers = TransferStore::new(store_root);
    let bound = TransferBound::output(&detail.sealed_limits());
    let stop_receipt = detail.stop_receipt.clone();

    // declare — the endpoint commits (or replays) its durable
    // collection and names the manifest its retained bodies serve
    // under; the coordinator's store journals what the pull still
    // owes.
    let Some(receipt) = issue_collect_leg(
        store,
        run,
        detail,
        transport,
        fields,
        stop_receipt.clone(),
        now_unix_seconds,
        json!({"phase": "declare"}),
    )?
    else {
        return Ok(CollectLeg::Pending);
    };
    let status = receipt_status(&receipt);
    if status != "pending" {
        return Ok(collect_leg_refusal(&receipt, &status));
    }
    let manifest = receipt
        .result
        .get("manifest")
        .and_then(|m| serde_json::to_vec(m).ok())
        .and_then(|raw| ExecutorTransferV1::parse(&raw).ok());
    let Some(manifest) = manifest else {
        return Ok(CollectLeg::Refused {
            reason: "declare receipt carries no parseable manifest".into(),
        });
    };
    let mut progress: BTreeMap<String, u64> = match transfers.declare(&manifest, &bound) {
        Ok(progress) => progress.into_iter().collect(),
        Err(TransferError::ConflictingReplay { detail: d }) => {
            return Ok(CollectLeg::Refused {
                reason: format!("collection transfer conflicts: {d}"),
            });
        }
        Err(TransferError::LimitExceeded { detail: d }) => {
            return Ok(CollectLeg::Refused {
                reason: format!("limit_exceeded: {d}"),
            });
        }
        Err(e) => {
            return Ok(CollectLeg::Refused {
                reason: format!("collection transfer declare: {e}"),
            });
        }
    };

    // chunks — only the ranges the coordinator's journal still owes.
    let mut legs = 1usize;
    for item in &manifest.items {
        loop {
            let staged = progress.get(&item.item_id).copied().unwrap_or(0);
            if staged >= item.bytes {
                break;
            }
            if legs >= MAX_TRANSFER_LEGS_PER_PASS {
                return Ok(CollectLeg::Pending);
            }
            let want = (item.bytes - staged).min(manifest.chunk_size);
            let Some(receipt) = issue_collect_leg(
                store,
                run,
                detail,
                transport,
                fields,
                stop_receipt.clone(),
                now_unix_seconds,
                json!({
                    "phase": "chunk",
                    "transfer_id": manifest.transfer_id,
                    "collection_id": manifest.collection_id,
                    "item_id": item.item_id,
                    "offset": staged,
                    "bytes": want,
                }),
            )?
            else {
                return Ok(CollectLeg::Pending);
            };
            let status = receipt_status(&receipt);
            if status != "pending" {
                return Ok(collect_leg_refusal(&receipt, &status));
            }
            // The served header names the slice this leg requested —
            // anything else is the wire's unproven outcome.
            let chunk = receipt
                .result
                .get("chunk")
                .and_then(|c| serde_json::to_vec(c).ok())
                .and_then(|raw| ExecutorChunkV1::parse(&raw).ok());
            let body = receipt
                .result
                .get("data_b64")
                .and_then(|d| d.as_str())
                .and_then(|s| base64_decode(s).ok());
            let (Some(chunk), Some(body)) = (chunk, body) else {
                return Ok(CollectLeg::Pending);
            };
            if chunk.item_id != item.item_id || chunk.offset != staged {
                return Ok(CollectLeg::Pending);
            }
            match transfers.accept_chunk(&manifest, &bound, &chunk, &body) {
                Ok(crate::remote_transfer::ChunkOutcome::Accepted { next_offset })
                | Ok(crate::remote_transfer::ChunkOutcome::Replayed { next_offset })
                | Err(TransferError::OutOfOrder { next_offset }) => {
                    progress.insert(item.item_id.clone(), next_offset);
                    legs += 1;
                }
                // Served bytes that fail the declared descriptor are
                // the endpoint's own evidence refusing the manifest —
                // `collection_invalid`, the same verdict an inline
                // digest mismatch carries.
                Err(TransferError::DigestMismatch { .. }) | Err(TransferError::Foreign { .. }) => {
                    return Ok(CollectLeg::Refused {
                        reason: "collection_invalid".into(),
                    });
                }
                Err(TransferError::ConflictingReplay { detail: d }) => {
                    return Ok(CollectLeg::Refused {
                        reason: format!("collection transfer conflicts: {d}"),
                    });
                }
                Err(TransferError::LimitExceeded { detail: d }) => {
                    return Ok(CollectLeg::Refused {
                        reason: format!("limit_exceeded: {d}"),
                    });
                }
                Err(_) => {
                    return Ok(CollectLeg::Pending);
                }
            }
        }
    }

    // finalize — local verification runs before the sealing op:
    // every declared item whole and re-digesting to the manifest.
    let staged_dir = match transfers.finalize(&manifest) {
        Ok(dir) => dir,
        // The whole set landed but fails its declared digests — the
        // endpoint's retained bodies refuse the manifest the declare
        // leg named; `collection_invalid`, never evidence.
        Err(TransferError::DigestMismatch { .. })
        | Err(TransferError::ConflictingReplay { .. }) => {
            return Ok(CollectLeg::Refused {
                reason: "collection_invalid".into(),
            });
        }
        Err(TransferError::LimitExceeded { detail: d }) => {
            return Ok(CollectLeg::Refused {
                reason: format!("limit_exceeded: {d}"),
            });
        }
        Err(_) => return Ok(CollectLeg::Pending),
    };
    let manifest_json = serde_json::to_value(&manifest)
        .map_err(|e| HandoffError::Transport(format!("transfer manifest: {e}")))?;
    let Some(receipt) = issue_collect_leg(
        store,
        run,
        detail,
        transport,
        fields,
        stop_receipt.clone(),
        now_unix_seconds,
        json!({"phase": "finalize", "manifest": manifest_json}),
    )?
    else {
        return Ok(CollectLeg::Pending);
    };
    let status = receipt_status(&receipt);
    if status != "collected" {
        return Ok(collect_leg_refusal(&receipt, &status));
    }
    match verified_collect_bodies(&receipt, &manifest, &staged_dir, &detail.sealed_limits()) {
        Ok(bodies) => {
            let Some((_, body)) = bodies.iter().find(|(id, _)| id == VERIFICATION_JSON_ITEM) else {
                return Ok(CollectLeg::Refused {
                    reason: "collected set lacks verification.json".into(),
                });
            };
            run.collection_body = Some(body.clone());
            detail.collect_pull = false;
            detail.collection_id = receipt
                .result
                .get("collection_id")
                .and_then(|c| c.as_str())
                .map(str::to_string);
            run.collection_digest = receipt
                .result
                .get("collection_digest")
                .and_then(|c| c.as_str())
                .map(str::to_string);
            run.phase = "collected".into();
            persist_run(store, run, detail)?;
            Ok(CollectLeg::Collected)
        }
        Err(reason) => Ok(CollectLeg::Refused { reason }),
    }
}

/// Mint and issue one chunked-collect leg under the run's `Collect`
/// ordinal ledger — the proving receipt the bare collect carries
/// plus the `transfer` frame, so the endpoint validates the same
/// stop-proof binding.
#[allow(clippy::too_many_arguments)]
fn issue_collect_leg(
    store: &impl Store,
    run: &mut VerificationRunRecord,
    detail: &mut RunDetail,
    transport: &mut dyn RemoteTransport,
    fields: &ExecutorBindingFields,
    stop_receipt: Option<String>,
    now_unix_seconds: i64,
    transfer: Value,
) -> Result<Option<ExecutorReceiptV1>, HandoffError> {
    let mut payload = deadline_payload(fields, now_unix_seconds);
    payload["stop_proof_receipt"] = json!(stop_receipt);
    payload["transfer"] = transfer;
    mint_and_issue(
        store,
        run,
        detail,
        transport,
        fields,
        OperationKind::Collect,
        payload,
    )
}

/// A non-`pending`/`collected` leg answer mapped to the pull's
/// outcome: the endpoint's typed `incomplete`/`invalid` are terminal
/// refusals; `unknown` and anything else is the wire's unproven
/// answer the next pass re-drives.
fn collect_leg_refusal(receipt: &ExecutorReceiptV1, status: &str) -> CollectLeg {
    match status {
        "incomplete" | "invalid" | "refused" | "conflict" => CollectLeg::Refused {
            reason: receipt_reason(Some(receipt)),
        },
        _ => CollectLeg::Pending,
    }
}

/// The staged bodies a finalize `collected` receipt names — each
/// re-digested against the manifest's declared descriptor, the
/// receipt's own `content_digest`, and the receipt's
/// `collection_digest` over the whole set. A body that fails any
/// binding is `collection_invalid`, never evidence.
fn verified_collect_bodies(
    receipt: &ExecutorReceiptV1,
    manifest: &ExecutorTransferV1,
    dir: &Path,
    limits: &ExecutorLimits,
) -> Result<Vec<(String, Vec<u8>)>, String> {
    let items = receipt
        .result
        .get("items")
        .and_then(|i| i.as_array())
        .cloned()
        .unwrap_or_default();
    if items.len() as u64 > limits.max_item_count {
        return Err("limit_exceeded".into());
    }
    let mut bodies = Vec::with_capacity(items.len());
    let mut entries = Vec::with_capacity(items.len());
    let mut total = 0u64;
    for item in &items {
        let item_id = item
            .get("item_id")
            .and_then(|i| i.as_str())
            .ok_or_else(|| "collection_invalid".to_string())?;
        let Some(declared) = manifest.item(item_id) else {
            return Err("collection_invalid".into());
        };
        let body = std::fs::read(item_path(dir, item_id))
            .map_err(|e| format!("staged collection body {item_id:?}: {e}"))?;
        total = total.saturating_add(body.len() as u64);
        if total > limits.max_output_bytes {
            return Err("limit_exceeded".into());
        }
        let digest = item_content_digest(&body);
        if body.len() as u64 != declared.bytes || digest != declared.digest {
            return Err("collection_invalid".into());
        }
        if item
            .get("content_digest")
            .and_then(|d| d.as_str())
            .is_some_and(|d| d != digest)
        {
            return Err("collection_invalid".into());
        }
        entries.push(CollectionEntry {
            item_id: item_id.to_string(),
            bytes: body.len() as u64,
            content_digest: digest,
            source: item
                .get("source")
                .and_then(|s| s.as_str())
                .unwrap_or("out")
                .to_string(),
        });
        bodies.push((item_id.to_string(), body));
    }
    let computed = collection_digest(&entries).map_err(|e| format!("collection digest: {e}"))?;
    let named = receipt
        .result
        .get("collection_digest")
        .and_then(|c| c.as_str())
        .unwrap_or_default();
    if computed != named {
        return Err("collection_invalid".into());
    }
    Ok(bodies)
}

/// The `verification.json` member body inside a `collected` receipt's
/// inline items.
fn evidence_body(receipt: &ExecutorReceiptV1) -> Option<Vec<u8>> {
    let items = receipt.result.get("items")?.as_array()?;
    for item in items {
        if item.get("item_id").and_then(|i| i.as_str()) != Some(VERIFICATION_JSON_ITEM) {
            continue;
        }
        let encoded = item.get("data_b64").and_then(|d| d.as_str())?;
        return base64_decode(encoded).ok();
    }
    None
}

/// The evidence-read outcome a `collected` run derives (#602 Stage
/// D, W1): rejecting the recorded body and ending the collection are
/// separate contracts — `Refuse` still owes the acknowledge leg so
/// the endpoint releases its staged set before the run settles
/// `refused`. `terminal` carries the marker reason when nothing
/// usable was recorded (every unsettled requirement gets the typed
/// terminal row); a contested settle carries `None` — the conflict
/// rows already landed and unsettled siblings retry bounded.
enum EvidenceRead {
    /// Every usable verdict recorded — the acknowledge completes the
    /// run.
    Ready,
    /// The recorded evidence cannot stand — the run refuses after
    /// its acknowledge lands.
    Refuse { terminal: Option<String> },
}

/// Derive the `VerificationResult` rows a `collected` run owes:
/// re-parse the recorded evidence, re-bind it to the sealed run, and
/// upsert one row per finished command whose requirement slot is not
/// already terminal. A body that cannot parse or cannot bind the
/// sealed run is never evidence — the run refuses after the
/// collection receipt is acknowledged, never wedged `collected`
/// replaying the same parse fault (#602 Stage D, W1).
#[allow(clippy::too_many_arguments)]
fn record_evidence(
    store: &impl Store,
    remote: &RemoteVerifyDrive,
    run: &mut VerificationRunRecord,
    detail: &mut RunDetail,
    subject: &VerifySubject,
    spec: &VerifySpec,
    argv_set: &[Vec<String>],
    recorded: &HashMap<String, VerificationResult>,
) -> Result<EvidenceRead, HandoffError> {
    if let Some(reason) = detail.evidence_fault.clone() {
        // The fault is durable on the run row — never re-derive it
        // from the same bytes; only the acknowledge remains.
        return Ok(EvidenceRead::Refuse {
            terminal: Some(reason),
        });
    }
    let Some(body) = &run.collection_body else {
        return Ok(EvidenceRead::Ready);
    };
    let parsed = match VerifyResultV1::parse(body, MAX_VERIFY_COMMANDS as u64) {
        Ok(parsed) => parsed,
        Err(e) => {
            let reason = "remote evidence did not parse as a verify result".to_string();
            detail.note = Some(format!("recorded verify evidence unreadable: {e}"));
            detail.evidence_fault = Some(reason.clone());
            persist_run(store, run, detail)?;
            return Ok(EvidenceRead::Refuse {
                terminal: Some(reason),
            });
        }
    };
    let produced = subject.produced().unwrap_or_default().to_string();
    let (_, repository) = request_anchor(store, subject)?;
    let egress_hosts = declared_egress(spec);
    // The whole-task binding: identity, artifact, produced commit,
    // the exact repository, the sealed command set, and the declared
    // environment — profile id, the enforced egress set, and an
    // honest enforcement label. A forged or drifted field binds
    // nothing.
    let command_set = verify_command_set_digest(argv_set)
        .map_err(|e| HandoffError::Transport(format!("command set digest: {e}")))?;
    if parsed.verification_id != run.verification_id
        || parsed.artifact_id != run.artifact_id
        || parsed.repository != repository
        || parsed.produced_commit != produced
        || parsed.command_set_digest != command_set
        || parsed.environment.profile_id != remote.profile_id
        || parsed.environment.egress_hosts != egress_hosts
        // #672: the reported writable set must equal the declaration
        // the sealed task carried — a drifted or forged environment
        // binds nothing.
        || parsed.environment.writable_paths != spec.verification_writable_paths
        || !matches!(
            parsed.environment.enforcement.as_str(),
            "contained" | "hygiene"
        )
        || parsed.results.len() > argv_set.len()
        || parsed
            .results
            .iter()
            .enumerate()
            .any(|(i, e)| e.argv != argv_set[i])
    {
        let reason = "remote evidence did not bind the sealed verification run".to_string();
        detail.note = Some(reason.clone());
        detail.evidence_fault = Some(reason.clone());
        persist_run(store, run, detail)?;
        return Ok(EvidenceRead::Refuse {
            terminal: Some(reason),
        });
    }
    let mut contested: Vec<String> = Vec::new();
    for (i, evidence) in parsed.results.iter().enumerate() {
        let requirement = format!("verification_argv[{i}]");
        // `unavailable` names an operational failure on the endpoint —
        // the machinery could not run the command; it records the
        // honest operational marker, never a fabricated environment
        // (#602 Stage C, M06/M16).
        let (outcome, environment_digest, output) = match evidence.outcome.as_str() {
            "pass" => (
                VerificationOutcome::Pass,
                parsed.environment_digest.clone(),
                evidence.output_tail.clone(),
            ),
            "fail" => (
                VerificationOutcome::Fail,
                parsed.environment_digest.clone(),
                evidence.output_tail.clone(),
            ),
            "unavailable" => (
                VerificationOutcome::Inconclusive,
                workloop_core::domain::operational_bound_marker(),
                if evidence.detail.is_empty() {
                    evidence.output_tail.clone()
                } else {
                    format!("{}\n{}", evidence.detail, evidence.output_tail)
                },
            ),
            _ => (
                VerificationOutcome::Inconclusive,
                parsed.environment_digest.clone(),
                if evidence.detail.is_empty() {
                    evidence.output_tail.clone()
                } else {
                    format!("{}\n{}", evidence.detail, evidence.output_tail)
                },
            ),
        };
        // A recorded conflict-marker row is settled — nothing under
        // the same binding may rewrite it, and the run's refused
        // disposition stands on replay. An identical row is a
        // replay. A recorded terminal facing an incoming terminal of
        // the *same* verdict dedups, and a non-terminal incoming
        // against terminal is preserved — but a *contradicting*
        // terminal must reach the guarded write: that is the
        // contest path, never a dedup case (#602 Stage C, M11).
        let incoming_terminal = matches!(
            outcome,
            VerificationOutcome::Pass | VerificationOutcome::Fail
        );
        if let Some(r) = recorded.get(&requirement)
            && r.argv == argv_set[i]
            && r.produced == produced
        {
            if workloop_core::domain::is_conflict_bound_marker(&r.environment_digest) {
                contested.push(format!(
                    "{requirement}: contested slot (recorded {:?}), incoming {outcome:?}",
                    r.result
                ));
                continue;
            }
            if (r.environment_digest == environment_digest
                && r.result == outcome
                && r.output == output)
                || (matches!(
                    r.result,
                    VerificationOutcome::Pass | VerificationOutcome::Fail
                ) && !(incoming_terminal && r.result != outcome))
            {
                continue;
            }
        }
        let result = VerificationResult {
            id: String::new(),
            artifact_id: run.artifact_id.clone(),
            requirement: requirement.clone(),
            argv: argv_set[i].clone(),
            produced: produced.clone(),
            environment_digest,
            result: outcome.clone(),
            output,
            recorded_seq: 0,
        };
        let recorded_verdict = recorded.get(&requirement).map(|r| r.result.clone());
        if let (workloop_core::work::VerificationRecordOutcome::Contested, _) =
            workloop_core::work::record_verification_result(store, result)?
        {
            contested.push(format!(
                "{requirement}: recorded {recorded_verdict:?}, incoming {outcome:?}"
            ));
        }
    }
    if !contested.is_empty() {
        detail.conflict = contested;
        detail.note = Some("collected evidence contradicts recorded terminal verdicts".to_string());
        persist_run(store, run, detail)?;
        return Ok(EvidenceRead::Refuse { terminal: None });
    }
    Ok(EvidenceRead::Ready)
}

/// Terminal refusal/loss: the run goes terminal and every still-
/// unsettled requirement records one bounded `Inconclusive` whose
/// marker names the bound executor — the same placement-bound marker
/// the deferral writes, never a fabricated environment.
#[allow(clippy::too_many_arguments)]
fn terminal_refused(
    store: &impl Store,
    remote: &RemoteVerifyDrive,
    run: &mut VerificationRunRecord,
    detail: &mut RunDetail,
    subject: &VerifySubject,
    argv_set: &[Vec<String>],
    recorded: &HashMap<String, VerificationResult>,
    reason: &str,
) -> Result<(), HandoffError> {
    detail.note = Some(reason.chars().take(1024).collect());
    run.phase = "refused".into();
    persist_run(store, run, detail)?;
    record_terminal_inconclusive(
        store,
        remote,
        subject,
        argv_set,
        subject.produced().unwrap_or_default(),
        recorded,
        reason,
    )
}

/// Write the terminal `Inconclusive` rows a `refused`/`lost` run
/// leaves: one per unsettled requirement, marker-bound to the
/// executor that owed the run.
#[allow(clippy::too_many_arguments)]
fn record_terminal_inconclusive(
    store: &impl Store,
    remote: &RemoteVerifyDrive,
    subject: &VerifySubject,
    argv_set: &[Vec<String>],
    produced: &str,
    recorded: &HashMap<String, VerificationResult>,
    reason: &str,
) -> Result<(), HandoffError> {
    let marker = placement_bound_marker(&remote.endpoint.endpoint_id);
    for (i, argv) in argv_set.iter().enumerate() {
        let requirement = format!("verification_argv[{i}]");
        let output = format!(
            "remote verification on executor '{}' terminated unproven: {reason}",
            remote.endpoint.endpoint_id
        );
        // A recorded terminal result for this argv and produced is
        // final, a contested slot is settled (nothing under the same
        // binding may rewrite it), and an identical terminated row
        // already landed by a faulted pass is a replay — never a
        // second evidence record.
        if recorded.get(&requirement).is_some_and(|r| {
            r.argv == *argv
                && r.produced == produced
                && (matches!(
                    r.result,
                    VerificationOutcome::Pass | VerificationOutcome::Fail
                ) || workloop_core::domain::is_conflict_bound_marker(&r.environment_digest)
                    || (r.environment_digest == marker
                        && r.result == VerificationOutcome::Inconclusive
                        && r.output == output))
        }) {
            continue;
        }
        let result = VerificationResult {
            id: String::new(),
            artifact_id: subject.artifact_id().to_string(),
            requirement,
            argv: argv.clone(),
            produced: produced.to_string(),
            environment_digest: marker.clone(),
            result: VerificationOutcome::Inconclusive,
            output,
            recorded_seq: 0,
        };
        workloop_core::work::record_verification_result(store, result)?;
    }
    Ok(())
}

// ---------------------------------------------------------------------
// Base64 (URL-safe, no padding) — the wire body encoding, kept local
// to match remote_driver's envelope grammar.
// ---------------------------------------------------------------------

fn base64_encode(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = *chunk.get(1).unwrap_or(&0) as u32;
        let b2 = *chunk.get(2).unwrap_or(&0) as u32;
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(ALPHABET[(n >> 18) as usize & 63] as char);
        out.push(ALPHABET[(n >> 12) as usize & 63] as char);
        if chunk.len() > 1 {
            out.push(ALPHABET[(n >> 6) as usize & 63] as char);
        }
        if chunk.len() > 2 {
            out.push(ALPHABET[n as usize & 63] as char);
        }
    }
    out
}

fn base64_decode(text: &str) -> Result<Vec<u8>, ()> {
    let mut table = [255u8; 256];
    for (i, b) in b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
        .iter()
        .enumerate()
    {
        table[*b as usize] = i as u8;
    }
    let bytes = text.as_bytes();
    if bytes.len() % 4 == 1 {
        return Err(());
    }
    let mut out = Vec::with_capacity(bytes.len() * 3 / 4);
    for chunk in bytes.chunks(4) {
        let mut n: u32 = 0;
        for (i, &c) in chunk.iter().enumerate() {
            let v = table[c as usize];
            if v == 255 {
                return Err(());
            }
            n |= (v as u32) << (18 - 6 * i);
        }
        let pad = 4 - chunk.len();
        out.push((n >> 16) as u8);
        if pad < 2 {
            out.push((n >> 8) as u8);
        }
        if pad < 1 {
            out.push(n as u8);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod slot_hold_tests {
    use super::*;
    use workloop_core::executor::EXECUTOR_PROTOCOL_V1;

    fn run(phase: &str, detail: Option<&str>) -> VerificationRunRecord {
        VerificationRunRecord {
            verification_id: "verify/a.json".into(),
            artifact_id: "a.json".into(),
            endpoint_id: "edge-1".into(),
            bound_incarnation_id: "inc-1".into(),
            endpoint_identity_digest: "e".repeat(64),
            protocol_version: EXECUTOR_PROTOCOL_V1.into(),
            capabilities_digest: "0".repeat(64),
            launch_config_digest: "0".repeat(64),
            request_digest: "0".repeat(64),
            deadline_unix_seconds: 1_800_000_000,
            phase: phase.into(),
            stop_intent: false,
            collection_body: None,
            collection_digest: None,
            detail: detail.map(str::to_string),
            updated_seq: 1,
        }
    }

    /// A `started`/`stopping` run holds the endpoint's single slot
    /// until a stop receipt bound to the incarnation proves the writer
    /// gone; anything that cannot prove the detail fails closed — a
    /// corrupt record never admits a second start over a possibly-live
    /// verifier.
    #[test]
    fn slot_hold_is_fail_closed_and_released_by_stop_proof() {
        for (phase, detail, want) in [
            ("started", None, true),
            ("started", Some("not json"), true),
            ("started", Some("{}"), true),
            ("stopping", Some("{}"), true),
            ("started", Some(r#"{"stop_receipt":"rcpt"}"#), false),
            ("stopping", Some(r#"{"stop_receipt":"rcpt"}"#), false),
            ("prepared", None, true),
            ("prepared", Some("not json"), true),
            ("prepared", Some("{}"), false),
            ("prepared", Some(r#"{"op_counts":{"prepare":1}}"#), false),
            ("prepared", Some(r#"{"op_counts":{"start":1}}"#), true),
            ("collected", None, false),
            ("acknowledged", Some("not json"), false),
            ("lost", None, false),
            ("refused", None, false),
        ] {
            assert_eq!(
                run_holds_execution_slot(&run(phase, detail)),
                want,
                "phase={phase} detail={detail:?}"
            );
        }
    }

    /// #726: a refusal is freed only while the record proves the
    /// remote run never started — the durable flag, or a pre-flag
    /// row's deadline note with no start ordinal spent. A spent
    /// start, any other refusal reason, or a detail that cannot be
    /// parsed keeps the attempt (fail closed).
    #[test]
    fn pre_launch_refusal_recognition() {
        for (phase, detail, want) in [
            (
                "refused",
                Some(r#"{"refused_before_remote_start":true}"#),
                true,
            ),
            (
                "refused",
                Some(
                    r#"{"note":"verification deadline elapsed before the remote run started","deterministic_refusal":false,"op_counts":{"prepare":37}}"#,
                ),
                true,
            ),
            (
                "refused",
                Some(
                    r#"{"note":"verification staging deadline elapsed before the remote run started"}"#,
                ),
                true,
            ),
            (
                "refused",
                Some(
                    r#"{"note":"verification deadline elapsed before the remote run started","op_counts":{"prepare":37,"start":1}}"#,
                ),
                false,
            ),
            (
                "refused",
                Some(r#"{"note":"verification deadline elapsed"}"#),
                false,
            ),
            (
                "refused",
                Some(r#"{"note":"collected set lacks verification.json"}"#),
                false,
            ),
            ("refused", Some(r#"{"deterministic_refusal":true}"#), false),
            ("refused", None, false),
            ("refused", Some("not json"), false),
            (
                "lost",
                Some(r#"{"refused_before_remote_start":true}"#),
                false,
            ),
            (
                "acknowledged",
                Some(r#"{"refused_before_remote_start":true}"#),
                false,
            ),
        ] {
            assert_eq!(
                run(phase, detail).refused_before_remote_start(),
                want,
                "phase={phase} detail={detail:?}"
            );
        }
    }
}
