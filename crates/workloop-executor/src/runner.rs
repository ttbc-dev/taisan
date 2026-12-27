//! The executor-side Invocation lifecycle: stage inputs, launch the
//! configured Worker through the unchanged `describe` / `run`
//! contract under the endpoint's approved isolation profile, inspect
//! and stop by recorded identities, and collect bounded output.
//!
//! Process custody reuses the supervisor's components —
//! `ProcessControlPort` for spawn/inspect/signal/reap, the
//! `containment` gate and mount plan for the v0.3 profile, and
//! `isolation` for the scrubbed environment. The executor never picks
//! an adapter: `worker_argv` is endpoint configuration, and the
//! observed `describe` declaration must match the digest the
//! coordinator's launch configuration bound.

use std::io::{Read as _, Seek as _, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use workloop_core::domain::{ExecutionId, InvocationId, ProcessIdentity, sha256_hex};
use workloop_core::executor::{
    CollectionEntry, ExecutorChunkV1, ExecutorTransferV1, MAX_RECEIPT_BYTES, MAX_VERIFY_COMMANDS,
    RemoteHandoffV1, TransferItemV1, collection_digest, item_content_digest,
};
use workloop_core::identity::HostInstanceId;
use workloop_core::ports::{ProcessControlPort, ProcessEvidence, SpawnError};
use workloop_core::provenance::{
    ClassificationContext, EffectClass, ObservedMutation, WriterAssertions,
    checkpoint_effect_digest, classify_mutation,
};
use workloop_core::worker::IsolationProfile;
use workloop_core::worker_v2::WorkerRequestV2;
use workloop_exec::supervisor::UNIDENTIFIED_LAUNCH_ABSENT_SECONDS;
use workloop_exec::{adapter, bounded, containment, isolation, self_effect};

use crate::lifecycle as lifecycle_evidence;
use crate::state::{
    CollectionItemRecord, CollectionRecord, EndpointState, ProcessRecord, RequestRecord,
    StateError, StopProof, write_atomic, write_atomic_private,
};

/// Signals used by the bounded escalation (SIGTERM → grace → SIGKILL).
const SIGTERM: i32 = 15;
const SIGKILL: i32 = 9;

/// The remote out-directory whitelist (contract §6): everything else
/// in `out/` stays executor-local. `artifact.json` carries the bound
/// manifest the produced commit no longer holds (#788).
const OUT_WHITELIST: &[&str] = &[
    "report.json",
    "runtime.log",
    "checkpoint.json",
    "handoff.json",
    "artifact.json",
];

/// The produced-object closure item: one git bundle over
/// `base..produced` for producing roles.
const OBJECTS_ITEM: &str = "objects.bundle";

/// The tombstone an over-bound gather leaves in the request dir when
/// it reclaims `out/` (#650): the `limit_exceeded` verdict survives
/// restarts so a replayed collect or a chunked-pull `declare`
/// re-derives it instead of mis-reading the stripped tree as
/// `collection_incomplete`. Lane state, never Worker-writable.
const COLLECTION_OVER_BOUND: &str = "collection-over-bound";

/// Headroom the inline budget reserves inside the receipt envelope:
/// the receipt's own members plus every item descriptor around the
/// `data_b64` bodies — far above what a collect result can carry.
const INLINE_RECEIPT_RESERVE: u64 = 64 * 1024;

/// The inline delivery ceiling for one collect result, in raw item
/// bytes. The receipt bound is on encoded wire bytes and bodies
/// travel base64 (~4/3), so a raw-byte budget must buy back the
/// expansion plus the envelope reserve — a successful collection
/// always fits `MAX_RECEIPT_BYTES` and never degrades to
/// unknown/unavailable after the ledger already committed it. A
/// collection whose bounded items exceed it is `incomplete` on the
/// inline path — the §6 chunked pull (#650) serves it instead.
const INLINE_COLLECT_BUDGET: u64 = (MAX_RECEIPT_BYTES - INLINE_RECEIPT_RESERVE) * 3 / 4;

/// The chunk bound the endpoint declares on a collection transfer
/// (contract §6, #650): one `pending` receipt's `data_b64` stays inside
/// `MAX_RECEIPT_BYTES` after base64 expansion — the same sizing the
/// coordinator's input direction declares.
const COLLECT_CHUNK_BYTES: u64 = 384 * 1024;

/// The endpoint-side retention bound for a `collected` request's
/// staged bodies (#667), anchored on the collection record's own
/// `collected_at` timestamp — the endpoint's clock, so no coordinator
/// liveness or skew conversion enters it. Well past the coordinator's
/// acknowledge bound (its run deadline plus its margin), so in the
/// ordinary wedge the run's `lost` verdict lands while the staged set
/// is still held and this sweep is the backstop for a coordinator
/// that never returns.
const COLLECTION_RETENTION_SECONDS: i64 = 86_400;

/// Poll cadence while a stop escalation waits out the grace period
/// and the post-KILL settle window.
const STOP_POLL: Duration = Duration::from_millis(50);
const KILL_SETTLE: Duration = Duration::from_secs(3);
/// Bounded git invocation timeouts for workspace construction and
/// object bundling.
const GIT_TIMEOUT: Duration = Duration::from_secs(30);

/// One staged input item from a `prepare` payload.
#[derive(Debug, Clone)]
pub struct StageItem {
    pub item_id: String,
    /// `request` | `input` | `workspace`.
    pub dest: String,
    /// Relative path within the destination (ignored for `request`,
    /// which always lands as `request.json`).
    pub path: String,
    pub digest: String,
    pub bytes: Vec<u8>,
}

/// Why `prepare` refused — mapped to a receipt status + §9 code by
/// the service.
#[derive(Debug)]
pub struct Refusal {
    pub code: &'static str,
    pub detail: String,
}

impl Refusal {
    fn new(code: &'static str, detail: impl Into<String>) -> Self {
        Self {
            code,
            detail: detail.into(),
        }
    }
}

impl From<StateError> for Refusal {
    fn from(e: StateError) -> Self {
        Self::new("unavailable", e.to_string())
    }
}

/// A safe relative path: UTF-8 slash-separated, non-empty, no
/// absolute form, backslash, NUL, or `.`/`..` component — the same
/// grammar the handoff manifest pins.
fn path_is_safe(path: &str) -> bool {
    RemoteHandoffV1::path_is_valid(path)
}

pub enum LaunchOutcome {
    /// `started` — durable process identity exists.
    Started {
        evidence_ref: String,
        identity_digest: String,
    },
    /// `known_not_started` — durable state proves no process exists.
    KnownNotStarted { code: &'static str, detail: String },
    /// `unknown` — a process may exist; nothing was proven.
    Unknown { code: &'static str, detail: String },
}

pub enum ObserveOutcome {
    Running {
        evidence_ref: String,
        identity_digest: String,
    },
    Exited {
        evidence_ref: String,
        identity_digest: String,
    },
    Stopped {
        proof: StopProof,
    },
    Unknown {
        code: &'static str,
        detail: String,
    },
}

pub enum StopOutcome {
    /// Intent is durable and signals were issued; final proof comes
    /// through a later `observe`.
    StopRequested,
    Stopped {
        proof: StopProof,
    },
    Unknown {
        code: &'static str,
        detail: String,
    },
}

pub enum CollectOutcome {
    Collected {
        collection_id: String,
        collection_digest: String,
        /// Items with bodies attached for inline delivery.
        items: Vec<(CollectionItemRecord, Vec<u8>)>,
    },
    Incomplete {
        code: &'static str,
        detail: String,
    },
    Invalid {
        code: &'static str,
        detail: String,
    },
    Unknown {
        code: &'static str,
        detail: String,
    },
}

/// The pull request one `collect` `chunk` phase names (contract §6,
/// #650): the coordinates of the slice the coordinator asks the
/// endpoint to serve. Unlike the push form a `prepare` chunk carries,
/// the request holds no digest — the served header in the `pending`
/// receipt does.
#[derive(Debug, Clone)]
pub struct CollectChunkRequest {
    pub transfer_id: String,
    pub collection_id: String,
    pub item_id: String,
    pub offset: u64,
    pub bytes: u64,
}

/// The outcome of a `collect` transfer phase (contract §6, #650): the
/// endpoint is the sender — `declare` commits the durable collection
/// and names its manifest, `chunk` serves one bounded slice of a
/// retained body, and `finalize` seals the collection once the
/// manifest the coordinator reports re-derives byte-identically. The
/// remaining variants share the `collect` operation's closed
/// vocabulary.
pub enum CollectTransferOutcome {
    /// `declare` — the durable collection's declared manifest.
    Declared {
        manifest: ExecutorTransferV1,
    },
    /// `chunk` — the bounded slice served at the requested offset.
    Chunk {
        chunk: ExecutorChunkV1,
        body: Vec<u8>,
    },
    /// `finalize` — the collection seals; items are the verbatim
    /// descriptors the durable record carries.
    Finalized {
        collection_id: String,
        collection_digest: String,
        items: Vec<CollectionItemRecord>,
    },
    Incomplete {
        code: &'static str,
        detail: String,
    },
    Invalid {
        code: &'static str,
        detail: String,
    },
    Unknown {
        code: &'static str,
        detail: String,
    },
}

impl From<CollectOutcome> for CollectTransferOutcome {
    fn from(outcome: CollectOutcome) -> Self {
        match outcome {
            CollectOutcome::Collected {
                collection_id,
                collection_digest,
                items,
            } => CollectTransferOutcome::Finalized {
                collection_id,
                collection_digest,
                items: items.into_iter().map(|(item, _)| item).collect(),
            },
            CollectOutcome::Incomplete { code, detail } => {
                CollectTransferOutcome::Incomplete { code, detail }
            }
            CollectOutcome::Invalid { code, detail } => {
                CollectTransferOutcome::Invalid { code, detail }
            }
            CollectOutcome::Unknown { code, detail } => {
                CollectTransferOutcome::Unknown { code, detail }
            }
        }
    }
}

/// A `&dyn` handle wrapped so the generic `&impl ProcessControlPort`
/// probe helpers accept it — every call delegates verbatim.
struct PortRef<'a>(&'a (dyn ProcessControlPort + Send + Sync));

impl ProcessControlPort for PortRef<'_> {
    fn spawn(
        &self,
        argv: &[String],
        cwd: &Path,
        env: &workloop_core::ports::WorkerEnv,
    ) -> Result<ProcessIdentity, SpawnError> {
        self.0.spawn(argv, cwd, env)
    }
    fn snapshot_descendants(&self, leader_pid: i32) -> Result<Vec<ProcessIdentity>, String> {
        self.0.snapshot_descendants(leader_pid)
    }
    fn group_members(&self, pgid: i32) -> Result<Vec<ProcessIdentity>, String> {
        self.0.group_members(pgid)
    }
    fn matching_processes(
        &self,
        command: &str,
    ) -> Result<Vec<workloop_core::ports::ProcessMatch>, String> {
        self.0.matching_processes(command)
    }
    fn processes_in_directory(
        &self,
        dir: &Path,
    ) -> Result<Vec<workloop_core::ports::ProcessMatch>, String> {
        self.0.processes_in_directory(dir)
    }
    fn processes_in_namespace_dir(
        &self,
        dir: &Path,
    ) -> Result<Vec<workloop_core::ports::ProcessMatch>, String> {
        self.0.processes_in_namespace_dir(dir)
    }
    fn inspect(&self, identity: &ProcessIdentity) -> ProcessEvidence {
        self.0.inspect(identity)
    }
    fn signal_verified(
        &self,
        identity: &ProcessIdentity,
        signal: i32,
    ) -> workloop_core::ports::SignalOutcome {
        self.0.signal_verified(identity, signal)
    }
    fn signal_group(&self, pgid: i32, signal: i32) -> workloop_core::ports::SignalOutcome {
        self.0.signal_group(pgid, signal)
    }
    fn reap(&self, pid: i32) -> Option<i32> {
        self.0.reap(pid)
    }
    fn run_probe(
        &self,
        argv: &[String],
        cwd: &Path,
        env: &workloop_core::ports::WorkerEnv,
        timeout: Duration,
    ) -> Result<workloop_core::ports::ProbeOutcome, SpawnError> {
        self.0.run_probe(argv, cwd, env, timeout)
    }
}

/// The executor-side runner. Holds no mutable in-memory Invocation
/// state — everything consults the durable records so a transport
/// session's lifetime is irrelevant.
pub struct Runner {
    port: Arc<dyn ProcessControlPort + Send + Sync>,
    state: EndpointState,
    profile: IsolationProfile,
    worker_argv: Vec<String>,
    /// The endpoint's configured verification boundary (`#383`);
    /// `None` means `verify-task/1` requests were already refused at
    /// prepare.
    verification: Option<crate::config::VerificationConfig>,
    /// Live verification egress proxies, keyed by request id — a
    /// live resource, never durable state: the proxy grants egress
    /// only while the verifier it serves is running, and a service
    /// restart ends both together (the bound incarnation is gone).
    egress_proxies:
        std::sync::Mutex<std::collections::HashMap<String, workloop_exec::egress::ConnectProxy>>,
    max_state_bytes: u64,
    max_one_way_delay_ms: u64,
    clock_offset_ms: std::sync::atomic::AtomicI64,
    clock_uncertainty_ms: u64,
}

impl Runner {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        port: Arc<dyn ProcessControlPort + Send + Sync>,
        state: EndpointState,
        profile: IsolationProfile,
        worker_argv: Vec<String>,
        verification: Option<crate::config::VerificationConfig>,
        max_state_bytes: u64,
        max_one_way_delay_ms: u64,
        clock_uncertainty_ms: u64,
    ) -> Self {
        Self {
            port,
            state,
            profile,
            worker_argv,
            verification,
            egress_proxies: std::sync::Mutex::new(std::collections::HashMap::new()),
            max_state_bytes,
            max_one_way_delay_ms,
            clock_offset_ms: std::sync::atomic::AtomicI64::new(0),
            clock_uncertainty_ms,
        }
    }

    /// Record the measured coordinator↔endpoint offset (coordinator
    /// minus endpoint wall clock) from the authenticated session's
    /// challenge timestamp. Applied at the conservative edge when a
    /// deadline is converted to local time (contract §8): skew may
    /// consume the authorized interval but never extend it, so an
    /// offset that would inflate the remaining runtime clamps to
    /// zero.
    pub fn record_clock_offset(&self, coordinator_time_unix_ms: i64, received_at_unix_ms: i64) {
        self.clock_offset_ms.store(
            coordinator_time_unix_ms
                .saturating_sub(received_at_unix_ms)
                .max(0),
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    pub fn measured_clock_offset_ms(&self) -> i64 {
        self.clock_offset_ms
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    fn now_seconds() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0)
    }

    fn now_ms() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0)
    }

    fn request_dir(&self, record: &RequestRecord) -> PathBuf {
        self.state.request_path(&record.request_id)
    }

    // -----------------------------------------------------------------
    // prepare: validated, digest-checked staging
    // -----------------------------------------------------------------

    /// Stage the declared items: every body is digest-verified before
    /// it lands, staging is atomic (a `staging/` scratch renamed into
    /// `prepared/` only after every check), and no Worker process can
    /// exist yet. Returns the input-manifest digest recorded in the
    /// request record.
    pub fn stage(&self, record: &RequestRecord, items: &[StageItem]) -> Result<String, Refusal> {
        let dir = self.request_dir(record);
        let staging = dir.join("staging");
        let prepared = dir.join("prepared");
        if prepared.is_dir() {
            return Err(Refusal::new(
                "request_identity_mismatch",
                "request already has a prepared input set",
            ));
        }
        if items.len() as u64 > record.limits.max_item_count {
            return Err(Refusal::new(
                "limit_exceeded",
                format!("{} items exceed max_item_count", items.len()),
            ));
        }
        let total: u64 = items.iter().map(|i| i.bytes.len() as u64).sum();
        if total > record.limits.max_input_bytes {
            return Err(Refusal::new(
                "limit_exceeded",
                format!("input {total} bytes exceed max_input_bytes"),
            ));
        }
        if total > self.max_state_bytes {
            return Err(Refusal::new(
                "limit_exceeded",
                format!("input {total} bytes exceed the endpoint storage bound"),
            ));
        }
        // The storage bound also covers the produced output this
        // request retains beside its staged input (`gather_collection`
        // computes `min(max_output_bytes, max_state - staged)`). A
        // request whose declared output bound cannot fit beside its
        // own — now final — input bytes could never honor its sealed
        // limits, so it refuses here, before any request record or
        // process exists (#670). Saturating arithmetic: an oversized
        // output bound still lands the verdict, never wraps.
        if total.saturating_add(record.limits.max_output_bytes) > self.max_state_bytes {
            return Err(Refusal::new(
                "limit_exceeded",
                format!(
                    "input {total} bytes plus the {}-byte output bound exceed the endpoint storage bound",
                    record.limits.max_output_bytes
                ),
            ));
        }
        let _ = std::fs::remove_dir_all(&staging);
        std::fs::create_dir_all(&staging)
            .map_err(|e| Refusal::new("unavailable", e.to_string()))?;

        let mut request_seen = false;
        let mut provider_seen = false;
        let mut manifest_entries: Vec<serde_json::Value> = Vec::new();
        for item in items {
            if !matches!(
                item.dest.as_str(),
                "request" | "input" | "workspace" | "provider"
            ) {
                return Err(Refusal::new(
                    "input_invalid",
                    format!(
                        "item {:?} names unknown destination {:?}",
                        item.item_id, item.dest
                    ),
                ));
            }
            if item.bytes.len() as u64 > record.limits.max_input_bytes {
                return Err(Refusal::new(
                    "limit_exceeded",
                    "one item exceeds max_input_bytes",
                ));
            }
            if item_content_digest(&item.bytes) != item.digest {
                return Err(Refusal::new(
                    "input_invalid",
                    format!(
                        "item {:?} digest does not match its declared value",
                        item.item_id
                    ),
                ));
            }
            let target = match item.dest.as_str() {
                "request" => {
                    if request_seen {
                        return Err(Refusal::new("input_invalid", "duplicate request body"));
                    }
                    // The request body must be well-formed JSON — the
                    // Worker parses it verbatim, so an unparseable
                    // body is refused here, before any process exists.
                    if serde_json::from_slice::<serde_json::Value>(&item.bytes).is_err() {
                        return Err(Refusal::new(
                            "input_invalid",
                            "request body is not valid JSON",
                        ));
                    }
                    request_seen = true;
                    staging.join("request.json")
                }
                "input" => {
                    if !path_is_safe(&item.path) {
                        return Err(Refusal::new(
                            "input_invalid",
                            format!("item {:?} path {:?} is unsafe", item.item_id, item.path),
                        ));
                    }
                    staging.join("input").join(&item.path)
                }
                "provider" => {
                    if provider_seen {
                        return Err(Refusal::new(
                            "input_invalid",
                            "duplicate provider contract item",
                        ));
                    }
                    // The provider contract stages at a fixed name —
                    // its declared path is never consulted, so nothing
                    // submitted can steer the mount source.
                    provider_seen = true;
                    staging.join("provider-config")
                }
                _ => {
                    if !path_is_safe(&item.path) {
                        return Err(Refusal::new(
                            "input_invalid",
                            format!("item {:?} path {:?} is unsafe", item.item_id, item.path),
                        ));
                    }
                    staging.join("workspace-items").join(&item.path)
                }
            };
            if let Some(parent) = target.parent() {
                std::fs::create_dir_all(parent)
                    .map_err(|e| Refusal::new("unavailable", e.to_string()))?;
            }
            write_atomic(&target, &item.bytes)?;
            manifest_entries.push(serde_json::json!({
                "item_id": item.item_id,
                "dest": item.dest,
                "path": if item.dest == "request" { "request.json" } else { item.path.as_str() },
                "bytes": item.bytes.len(),
                "digest": item.digest,
            }));
        }
        if !request_seen {
            return Err(Refusal::new("input_invalid", "no request body item staged"));
        }
        manifest_entries.sort_by(|a, b| {
            a["item_id"]
                .as_str()
                .unwrap_or_default()
                .cmp(b["item_id"].as_str().unwrap_or_default())
        });
        let manifest_digest = sha256_hex(
            "taisan.executor.input-manifest.v1",
            &workloop_core::domain::canonical_json(&serde_json::Value::Array(manifest_entries)),
        );
        std::fs::rename(&staging, &prepared)
            .map_err(|e| Refusal::new("unavailable", e.to_string()))?;
        Ok(manifest_digest)
    }

    /// The canonical request body bytes staged at prepare — needed to
    /// serve them to the Worker at `/taisan/request.json`.
    fn prepared_request(&self, record: &RequestRecord) -> PathBuf {
        self.request_dir(record).join("prepared/request.json")
    }

    // -----------------------------------------------------------------
    // runtime credential staging (contract §7)
    // -----------------------------------------------------------------

    /// Stage the one-Invocation runtime credential into a mode-0600
    /// file bound to the launch configuration digest. It never
    /// appears in argv, env, receipts, or logs.
    pub fn stage_credential(
        &self,
        record: &RequestRecord,
        launch_config_digest: &str,
        secret: &[u8],
    ) -> Result<(), &'static str> {
        if launch_config_digest != record.launch_config_digest {
            return Err("request_unknown");
        }
        if record.state != "prepared" {
            return Err("not_prepared");
        }
        if secret.is_empty() || secret.len() as u64 > 4096 {
            return Err(if secret.is_empty() {
                "secret_invalid"
            } else {
                "secret_oversize"
            });
        }
        let path = self.request_dir(record).join("runtime-auth");
        // Owner-only from creation: the contract requires mode 0600,
        // and a permission failure refuses the staging rather than
        // leaving a world-readable credential.
        write_atomic_private(&path, secret).map_err(|_| "unavailable")?;
        Ok(())
    }

    /// Whether a staged runtime credential exists for this request.
    pub fn has_credential(&self, record: &RequestRecord) -> bool {
        self.request_dir(record).join("runtime-auth").is_file()
    }

    /// Remove the staged credential — after stop proof, and on every
    /// terminal not-started answer the file's retention ends
    /// (contract §7).
    pub(crate) fn release_credential(&self, record: &RequestRecord) {
        let _ = std::fs::remove_file(self.request_dir(record).join("runtime-auth"));
    }

    /// Shut down and release a live verification egress proxy — on a
    /// failed launch the grant ends before any verifier could use it,
    /// and at stop proof the process it served is gone.
    fn release_egress_proxy(&self, record: &RequestRecord) {
        let proxy = self
            .egress_proxies
            .lock()
            .expect("egress proxy lock")
            .remove(&record.request_id);
        if let Some(proxy) = proxy {
            proxy.shutdown();
        }
    }

    // -----------------------------------------------------------------
    // start
    // -----------------------------------------------------------------

    /// The conservative local cutoff for the bound deadline: the
    /// coordinator's absolute deadline converted to endpoint time at
    /// the pessimistic edge — measured offset plus uncertainty plus
    /// the configured one-way delay — so skew can only shorten the
    /// authorized interval (contract §8). `None` means no positive
    /// interval remains.
    fn local_deadline_ms(&self, record: &RequestRecord) -> Option<i64> {
        let offset = self
            .clock_offset_ms
            .load(std::sync::atomic::Ordering::Relaxed);
        let coordinator_now_ms = Self::now_ms().saturating_add(offset);
        let remaining = record
            .deadline_unix_seconds
            .saturating_mul(1000)
            .saturating_sub(coordinator_now_ms);
        let conservative = remaining
            .saturating_sub(self.clock_uncertainty_ms as i64)
            .saturating_sub(self.max_one_way_delay_ms as i64);
        if conservative <= 0 {
            return None;
        }
        Some(Self::now_ms().saturating_add(conservative))
    }

    /// Construct the managed workspace and launch the Worker. The
    /// caller holds the durable record; this runs the whole gate →
    /// declaration → spawn sequence and returns the outcome the
    /// start receipt carries.
    pub fn launch(&self, record: &RequestRecord, current_incarnation: &str) -> LaunchOutcome {
        // A `verify-task/1` request runs the endpoint-configured
        // verifier, never the Worker adapter (`#383`).
        if record.task_kind == "verify" {
            return self.launch_verify(record, current_incarnation);
        }
        let dir = self.request_dir(record);
        let prepared = dir.join("prepared");
        let workspace = dir.join("workspace");
        let out_dir = dir.join("out");
        let scratch = dir.join("scratch");

        // Deadline first: no positive remaining interval refuses the
        // start — skew and delay may consume budget, never extend it.
        let Some(local_deadline_ms) = self.local_deadline_ms(record) else {
            return LaunchOutcome::KnownNotStarted {
                code: "limit_exceeded",
                detail: "no positive runtime interval remains under the bound deadline".into(),
            };
        };

        // The declared runtime credential must be staged before a
        // launch that mounts it.
        if record.runtime_auth_mount && !self.has_credential(record) {
            return LaunchOutcome::KnownNotStarted {
                code: "input_invalid",
                detail: "runtime_auth_mount declared but no credential is staged".into(),
            };
        }

        // --- construct the managed workspace -------------------------
        let git_wanted = record
            .launch_config_body
            .get("workspace_git")
            .and_then(|v| v.as_bool())
            .unwrap_or(record.workspace_grant == "writable");
        if let Err(detail) = self.build_workspace(record, &prepared, &workspace, git_wanted) {
            return LaunchOutcome::KnownNotStarted {
                code: "input_invalid",
                detail,
            };
        }
        if let Err(e) = std::fs::create_dir_all(&out_dir) {
            return LaunchOutcome::KnownNotStarted {
                code: "unavailable",
                detail: format!("out dir: {e}"),
            };
        }

        // --- scrubbed environment ------------------------------------
        if let Err(e) = std::fs::create_dir_all(&scratch) {
            return LaunchOutcome::KnownNotStarted {
                code: "unavailable",
                detail: format!("scratch dir: {e}"),
            };
        }
        let mut env = match isolation::prepare(&self.profile, &scratch) {
            Ok(env) => env,
            Err(why) => {
                return LaunchOutcome::KnownNotStarted {
                    code: "input_invalid",
                    detail: format!("isolation.environment_preparation_failed: {why}"),
                };
            }
        };
        // Every request this endpoint serves arrived over the executor
        // transport — the run is remote by definition. The marker is a
        // non-credential constant the Worker shim reads to write the
        // remote handoff manifest the collection contract requires.
        env.vars
            .push(("TAISAN_REMOTE_INVOCATION".into(), "1".into()));

        // --- containment gate: the negative preflight -----------------
        let now = Self::now_seconds();
        let port: &dyn ProcessControlPort = self.port.as_ref();
        let gate = match containment::gate(
            port,
            self.state.root(),
            &self.profile,
            &self.worker_argv,
            None,
            now,
        ) {
            Ok(gate) => gate,
            Err(containment::GateError::Refused(reason)) => {
                return LaunchOutcome::KnownNotStarted {
                    code: "capability_missing",
                    detail: format!("isolation.containment_refused: {reason}"),
                };
            }
            Err(containment::GateError::Fault(detail)) => {
                return LaunchOutcome::Unknown {
                    code: "unavailable",
                    detail: format!("isolation.containment_fault: {detail}"),
                };
            }
        };
        // A declared read-only workspace grant is only meaningful when
        // the gate can enforce it.
        if record.workspace_grant == "read_only" {
            let enforceable = matches!(gate, containment::Gate::Ready { .. });
            if !enforceable {
                return LaunchOutcome::KnownNotStarted {
                    code: "capability_missing",
                    detail: "workspace_grant read_only requires enforceable containment".into(),
                };
            }
        }

        // --- §7 worker egress: declared-host CONNECT proxy ------------
        // Declared model-API hosts grant egress only through the
        // proxy — declared hosts on an uncontained launch refuse, the
        // same refusal the verify egress applies. The proxy serves
        // the declaration probe and the launch alike: both mount the
        // same boundary (the coordinator-side `contained_exec` fills
        // the grant for probes and launches the same way).
        let declared_hosts: Vec<String> = record
            .launch_config_body
            .get("model_api_hosts")
            .and_then(|v| v.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        let proxy = if declared_hosts.is_empty() {
            None
        } else {
            if !matches!(gate, containment::Gate::Ready { .. }) {
                return LaunchOutcome::KnownNotStarted {
                    code: "capability_missing",
                    detail: "worker launch declares model-API egress hosts but the launch is uncontained".into(),
                };
            }
            let sock_tag = &sha256_hex("worker-egress", record.request_id.as_bytes())[..16];
            let egress_dir = self.state.root().join("egress");
            // Proxy setup is pre-spawn machinery — its failure proves
            // no Worker exists, so the answer is `known_not_started`,
            // never the `live_unknown` fence that would hold the
            // execution slot for a launch that cannot have happened.
            let sock_dir = match workloop_exec::egress::socket_dir(&egress_dir) {
                Ok(dir) => dir,
                Err(e) => {
                    return LaunchOutcome::KnownNotStarted {
                        code: "unavailable",
                        detail: format!("worker.egress_unavailable: {e}"),
                    };
                }
            };
            let sock = sock_dir.join(format!("worker-{sock_tag}.sock"));
            let evidence = egress_dir.join(format!("worker-{sock_tag}-egress.jsonl"));
            match workloop_exec::egress::ConnectProxy::start(&sock, declared_hosts, &evidence) {
                Ok(proxy) => Some(proxy),
                Err(e) => {
                    return LaunchOutcome::KnownNotStarted {
                        code: "unavailable",
                        detail: format!("worker.egress_unavailable: {e}"),
                    };
                }
            }
        };
        let proxy_sock = proxy.as_ref().map(|p| p.sock_path().to_path_buf());
        // The relay executable is the executor binary's own
        // `__sandbox-relay` — bound read-only like every argv path.
        let relay_exe = if proxy.is_some() {
            match std::env::current_exe() {
                Ok(exe) if exe.is_absolute() && exe.exists() => Some(exe),
                _ => {
                    if let Some(proxy) = proxy {
                        proxy.shutdown();
                    }
                    return LaunchOutcome::KnownNotStarted {
                        code: "unavailable",
                        detail: "worker.egress_unavailable: no sandbox relay executable".into(),
                    };
                }
            }
        } else {
            None
        };
        // The staged provider contract, when one was staged —
        // re-validated at launch against the staged credential the
        // same way the coordinator-side boundary validates every
        // grant (a staged credential makes the containment check
        // meaningful; without one the check is structural).
        let provider_config = {
            let path = prepared.join("provider-config");
            if path.is_file() {
                let staged_secret = if record.runtime_auth_mount {
                    std::fs::read(dir.join("runtime-auth")).ok()
                } else {
                    None
                };
                match workloop_exec::bindings::validate(&path, staged_secret.as_deref()) {
                    Ok(()) => Some(path),
                    Err(why) => {
                        if let Some(proxy) = proxy {
                            proxy.shutdown();
                        }
                        return LaunchOutcome::KnownNotStarted {
                            code: "input_invalid",
                            detail: format!("provider contract refused: {why}"),
                        };
                    }
                }
            } else {
                None
            }
        };

        // --- Worker declaration: unchanged `describe` contract --------
        let declaration = match &gate {
            containment::Gate::Uncontained => {
                match adapter::observe_worker_declaration_v2(
                    &PortRef(self.port.as_ref()),
                    &self.worker_argv,
                    &workspace,
                    &env,
                ) {
                    Ok((_, surface)) => surface,
                    Err(why) => {
                        return LaunchOutcome::KnownNotStarted {
                            code: "input_invalid",
                            detail: format!("worker declaration unavailable: {why}"),
                        };
                    }
                }
            }
            containment::Gate::Ready { primitive, worker } => {
                let gitconfig = scratch.join("gitconfig");
                let describe_argv = adapter::describe_argv(&self.worker_argv);
                let mut extra_binds = containment::extra_binds(&describe_argv, worker.as_deref());
                // A granted proxy runs its relay as the sandbox init —
                // the same wrap the launch gets, so the declaration
                // observes the boundary the run will.
                let describe_exec = if let Some(exe) = &relay_exe {
                    extra_binds.push(exe.clone());
                    containment::relay_wrapped(&describe_argv, exe)
                } else {
                    describe_argv.clone()
                };
                let plan = containment::MountPlan {
                    workspace: Some((workspace.clone(), true)),
                    request: None,
                    input: None,
                    out: None,
                    gitconfig: Some(gitconfig),
                    runtime_auth: None,
                    provider_config: provider_config.clone(),
                    proxy_sock: proxy_sock.clone(),
                    toolchain: None,
                    caches: vec![],
                    ca_bundles: containment::ca_trust_binds(&self.profile),
                    extra_binds,
                    extra_rw_binds: vec![],
                    supervised_binds: vec![],
                    worker: worker.clone(),
                    tree_binds: vec![],
                    mask_roots: vec![self.state.root().to_path_buf()],
                    masked_files: vec![],
                };
                let outer = containment::bwrap_args(primitive, &plan, &describe_exec, "/workspace");
                let contained = containment::contained_env(
                    &env,
                    proxy_sock
                        .is_some()
                        .then_some(workloop_exec::egress::RELAY_PROXY_URL),
                );
                match adapter::observe_worker_declaration_v2_with_argv(
                    &PortRef(self.port.as_ref()),
                    &outer,
                    &scratch,
                    &contained,
                ) {
                    Ok((_, surface)) => surface,
                    Err(why) => {
                        if let Some(proxy) = proxy {
                            proxy.shutdown();
                        }
                        return LaunchOutcome::KnownNotStarted {
                            code: "input_invalid",
                            detail: format!("worker declaration unavailable: {why}"),
                        };
                    }
                }
            }
        };

        // The observed declaration must match the binding the launch
        // configuration pinned — a drifted adapter is a configuration
        // refusal, never a quiet substitution.
        if let Err(detail) = self.check_worker_binding(record, &declaration) {
            if let Some(proxy) = proxy {
                proxy.shutdown();
            }
            return LaunchOutcome::KnownNotStarted {
                code: "configuration_mismatch",
                detail,
            };
        }

        // --- spawn ----------------------------------------------------
        let mut inner = self.worker_argv.clone();
        let (argv, launch_env, cwd): (Vec<String>, _, PathBuf) = match &gate {
            containment::Gate::Uncontained => {
                inner.extend([
                    "run".into(),
                    "--request".into(),
                    self.prepared_request(record).to_string_lossy().into_owned(),
                    "--out".into(),
                    out_dir.to_string_lossy().into_owned(),
                ]);
                (inner, env, workspace.clone())
            }
            containment::Gate::Ready { primitive, worker } => {
                inner.extend([
                    "run".into(),
                    "--request".into(),
                    containment::SANDBOX_REQUEST.into(),
                    "--out".into(),
                    containment::SANDBOX_OUT.into(),
                ]);
                let input_dir = dir.join("prepared/input");
                let mut extra_binds = containment::extra_binds(&inner, worker.as_deref());
                // A granted proxy runs its relay as the sandbox init —
                // the worker argv never sees the socket path; the
                // contained environment points HTTPS_PROXY at the
                // relay.
                let exec_argv = if let Some(exe) = &relay_exe {
                    extra_binds.push(exe.clone());
                    containment::relay_wrapped(&inner, exe)
                } else {
                    inner.clone()
                };
                let plan = containment::MountPlan {
                    workspace: Some((workspace.clone(), record.workspace_grant == "read_only")),
                    request: Some(self.prepared_request(record)),
                    input: input_dir.is_dir().then_some(input_dir),
                    out: Some(out_dir.clone()),
                    gitconfig: Some(scratch.join("gitconfig")),
                    runtime_auth: if record.runtime_auth_mount {
                        Some(dir.join("runtime-auth"))
                    } else {
                        None
                    },
                    provider_config: provider_config.clone(),
                    proxy_sock: proxy_sock.clone(),
                    toolchain: None,
                    caches: vec![],
                    ca_bundles: containment::ca_trust_binds(&self.profile),
                    extra_binds,
                    extra_rw_binds: vec![],
                    supervised_binds: vec![],
                    worker: worker.clone(),
                    tree_binds: vec![],
                    mask_roots: vec![self.state.root().to_path_buf()],
                    masked_files: vec![],
                };
                if let Some(reason) = containment::plan_denial(&plan) {
                    if let Some(proxy) = proxy {
                        proxy.shutdown();
                    }
                    return LaunchOutcome::KnownNotStarted {
                        code: "capability_missing",
                        detail: format!("mount plan denied: {reason}"),
                    };
                }
                (
                    containment::bwrap_args(primitive, &plan, &exec_argv, "/workspace"),
                    containment::contained_env(
                        &env,
                        proxy_sock
                            .is_some()
                            .then_some(workloop_exec::egress::RELAY_PROXY_URL),
                    ),
                    workspace.clone(),
                )
            }
        };

        match self.port.spawn(&argv, &cwd, &launch_env) {
            Ok(identity) => {
                // Descendant coverage starts at launch — a writer that
                // escapes before the first poll is still recorded.
                let mut descendants = self
                    .port
                    .snapshot_descendants(identity.pid)
                    .unwrap_or_default();
                descendants.retain(|d| d.pid != identity.pid);
                let evidence_ref = format!(
                    "proc-{}-{}",
                    sanitize_branch_component(&record.request_id),
                    sanitize_branch_component(&record.invocation_id)
                );
                let snapshot = std::iter::once(identity.clone())
                    .chain(descendants.iter().cloned())
                    .collect::<Vec<_>>();
                let identity_digest = Self::process_identity_digest(&snapshot);
                let snapshot_digest = Self::snapshot_digest(&snapshot);
                let process = ProcessRecord {
                    evidence_ref: evidence_ref.clone(),
                    identity_digest: identity_digest.clone(),
                    leader: identity,
                    descendants,
                    snapshot_digest,
                    leader_exit_code: None,
                    local_deadline_unix_ms: local_deadline_ms,
                };
                if let Err(e) = self.state.put_process(&record.request_id, &process) {
                    if let Some(proxy) = proxy {
                        proxy.shutdown();
                    }
                    return LaunchOutcome::Unknown {
                        code: "process_identity_unavailable",
                        detail: format!("process identity could not be recorded: {e}"),
                    };
                }
                // Durable process identity is already the truth: commit
                // the lifecycle snapshot here, before the post-launch
                // verdict path can be interrupted, so a crash between
                // spawn and the operation receipt never leaves the
                // lifecycle at Starting without a process identity.
                let now = Self::now_seconds();
                let _ = lifecycle_evidence::update(
                    &self.state,
                    record,
                    current_incarnation,
                    now,
                    |lc| {
                        lifecycle_evidence::note_spawned(lc, &process, now);
                    },
                );
                // The declared-host grant lives exactly as long as the
                // worker it serves: held in-memory until stop proof
                // releases it.
                if let Some(proxy) = proxy {
                    self.egress_proxies
                        .lock()
                        .expect("egress proxy lock")
                        .insert(record.request_id.clone(), proxy);
                }
                LaunchOutcome::Started {
                    evidence_ref,
                    identity_digest,
                }
            }
            Err(SpawnError::Refused { reason }) => {
                if let Some(proxy) = proxy {
                    proxy.shutdown();
                }
                LaunchOutcome::KnownNotStarted {
                    code: "known_not_started",
                    detail: format!("spawn refused: {reason}"),
                }
            }
            Err(SpawnError::Unknown { reason, .. }) => {
                if let Some(proxy) = proxy {
                    proxy.shutdown();
                }
                LaunchOutcome::Unknown {
                    code: "process_identity_unavailable",
                    detail: format!("spawn outcome unknown: {reason}"),
                }
            }
        }
    }

    /// Verify the observed `describe` surface against the launch
    /// configuration's `worker_binding` block.
    fn check_worker_binding(
        &self,
        record: &RequestRecord,
        observed: &adapter::WorkerDeclaration,
    ) -> Result<(), String> {
        let binding = record
            .launch_config_body
            .get("worker_binding")
            .cloned()
            .unwrap_or(serde_json::Value::Null);
        let expected = |key: &str| binding.get(key).and_then(|v| v.as_str());
        let mut mismatches = Vec::new();
        if let Some(adapter_id) = expected("adapter")
            && adapter_id != observed.adapter.as_str()
        {
            mismatches.push(format!(
                "adapter identity {adapter_id:?} bound, {:?} declared",
                observed.adapter.as_str()
            ));
        }
        if let Some(version) = expected("adapter_version")
            && version != observed.adapter_version
        {
            mismatches.push(format!(
                "adapter version {version:?} bound, {:?} declared",
                observed.adapter_version
            ));
        }
        if let Some(version) = expected("runtime_version")
            && version != observed.runtime_version
        {
            mismatches.push(format!(
                "runtime version {version:?} bound, {:?} declared",
                observed.runtime_version
            ));
        }
        if let Some(digest) = expected("capability_digest") {
            let observed_digest = observed.capability_digest();
            if digest != observed_digest {
                mismatches.push(format!(
                    "capability digest {digest} bound, {observed_digest} declared"
                ));
            }
        }
        if mismatches.is_empty() {
            Ok(())
        } else {
            Err(mismatches.join("; "))
        }
    }

    /// Build the managed workspace: when the launch declares a git
    /// workspace, the staged `source.bundle` object's pinned refs are
    /// imported and `work/<work_id>` checks out the request-pinned
    /// head — the same rebuild the canonical `remote_prepare` runs,
    /// verified against the request body, never the staged claim
    /// alone. A surviving tree from a torn earlier start is reused
    /// when it re-verifies against the same pin and rebuilt
    /// otherwise — managed state, never preserved.
    fn build_workspace(
        &self,
        record: &RequestRecord,
        prepared: &Path,
        workspace: &Path,
        git_wanted: bool,
    ) -> Result<(), String> {
        let items = prepared.join("workspace-items");
        if !git_wanted {
            if workspace.exists() {
                return Err("workspace already exists".into());
            }
            std::fs::create_dir_all(workspace).map_err(|e| format!("workspace: {e}"))?;
            if items.is_dir() {
                copy_tree(&items, workspace).map_err(|e| format!("workspace items: {e}"))?;
            }
            return Ok(());
        }

        // The head the managed tree checks out is the request's own
        // pin, derived from the staged, digest-bound body — never
        // from a staged claim.
        let request_bytes = std::fs::read(prepared.join("request.json"))
            .map_err(|e| format!("request body: {e}"))?;
        let request = workloop_core::worker_v2::WorkerRequestV2::parse(&request_bytes)
            .map_err(|e| format!("request body does not parse: {e}"))?;
        let head = workloop_exec::remote_prepare::expected_head(&request);
        let head_ref = workloop_exec::remote_prepare::expected_head_ref(&request);
        let bundle = items.join("source.bundle");
        if !bundle.is_file() {
            return Err("workspace rebuild requires a source bundle item".into());
        }

        // Only a torn earlier start can leave a tree here — the
        // one-start slot keeps worker-modified trees out of this
        // path. A tree that verifies against the same pin is reused —
        // the staged overlays below still apply, the same files a
        // clean build lays — anything else is rebuilt: the workspace
        // is managed, never preserved.
        let reused = workspace.exists() && Self::workspace_is_pinned(workspace, &head);
        if workspace.exists() && !reused {
            std::fs::remove_dir_all(workspace).map_err(|e| format!("workspace: {e}"))?;
        }
        if !reused {
            std::fs::create_dir_all(workspace).map_err(|e| format!("workspace: {e}"))?;

            let branch = format!("work/{}", sanitize_branch_component(&record.work_id));
            run_git(&["init"], workspace).map_err(|e| format!("git init: {e}"))?;
            workloop_exec::workspace::seed_residue_excludes(&workspace.join(".git"))
                .map_err(|e| format!("seed residue excludes: {e}"))?;

            // The bundle must verify and its recorded tips must name the
            // exact commits the request pins — a closure for different
            // commits is refused, never imported. `git bundle` needs a
            // repository context; the fresh init supplies it.
            run_git(&["bundle", "verify", &bundle.to_string_lossy()], workspace)
                .map_err(|e| format!("source bundle fails verification: {e}"))?;
            let heads = run_git_out(
                &["bundle", "list-heads", &bundle.to_string_lossy()],
                workspace,
            )
            .map_err(|e| format!("source bundle: {e}"))?;
            let expect_base = format!(
                "{} {}base",
                request.base.object,
                workloop_exec::remote_export::EXPORT_REF_PREFIX
            );
            if !heads.lines().any(|l| l.trim() == expect_base) {
                return Err("source bundle does not pin the request base".into());
            }
            if head != request.base.object {
                let expect_head = format!(
                    "{head} {}{head_ref}",
                    workloop_exec::remote_export::EXPORT_REF_PREFIX
                );
                if !heads.lines().any(|l| l.trim() == expect_head) {
                    return Err("source bundle does not pin the request head".into());
                }
            }

            let src = bundle.to_string_lossy().into_owned();
            run_git(
                &[
                    "fetch",
                    "--no-tags",
                    "--no-write-fetch-head",
                    "--",
                    &src,
                    &format!(
                        "+{}base:refs/heads/taisan-base",
                        workloop_exec::remote_export::EXPORT_REF_PREFIX
                    ),
                ],
                workspace,
            )
            .map_err(|_| "base objects could not be imported from the bundle".to_string())?;
            if head != request.base.object {
                run_git(
                    &[
                        "fetch",
                        "--no-tags",
                        "--no-write-fetch-head",
                        "--",
                        &src,
                        &format!(
                            "+{}{head_ref}:refs/heads/taisan-head",
                            workloop_exec::remote_export::EXPORT_REF_PREFIX
                        ),
                    ],
                    workspace,
                )
                .map_err(|_| "head objects could not be imported from the bundle".to_string())?;
            }
            run_git(&["checkout", "-b", &branch, &head], workspace)
                .map_err(|e| format!("checkout: {e}"))?;
            if run_git_out(&["rev-parse", "--verify", "HEAD"], workspace)? != head {
                return Err("checkout did not land on the pinned head".into());
            }
            if !run_git_out(&["status", "--porcelain"], workspace)?.is_empty() {
                return Err("workspace is not clean after checkout".into());
            }
            if workspace.join(".git/objects/info/alternates").exists() {
                return Err("workspace carries object alternates".into());
            }
            if !run_git_out(&["remote"], workspace)?.is_empty() {
                return Err("workspace carries remotes".into());
            }
        }

        // Overlay any remaining workspace items after the checkout —
        // the source bundle itself is the object source, never
        // workspace content: a runtime `git add -A` would commit it
        // into produced. A reused tree gets the same application: a
        // start torn between checkout and overlay left a pinned,
        // clean tree whose staged inputs were never laid.
        if items.is_dir() {
            for entry in walk(&items) {
                let rel = entry
                    .strip_prefix(&items)
                    .map_err(|_| "path outside staging".to_string())?;
                if rel == std::path::Path::new("source.bundle") {
                    continue;
                }
                let rel_str = rel.to_string_lossy();
                if !path_is_safe(&rel_str) {
                    return Err(format!("unsafe workspace path {rel_str:?}"));
                }
                let meta = entry.symlink_metadata().map_err(|e| e.to_string())?;
                if meta.file_type().is_symlink() {
                    return Err(format!("workspace item {rel_str:?} is a symlink"));
                }
                if meta.is_dir() {
                    std::fs::create_dir_all(workspace.join(rel)).map_err(|e| e.to_string())?;
                } else {
                    std::fs::copy(&entry, workspace.join(rel)).map_err(|e| e.to_string())?;
                }
            }
        }
        Ok(())
    }

    /// `true` only when an existing managed tree still verifies
    /// against the request's pinned head: a `.git` carrying the exact
    /// checkout and a clean status. Reuse is replay evidence, not a
    /// trust in the tree's existence — anything that does not
    /// re-verify is rebuilt.
    fn workspace_is_pinned(workspace: &Path, head: &str) -> bool {
        if !workspace.join(".git").is_dir() {
            return false;
        }
        let Ok(current) = run_git_out(&["rev-parse", "--verify", "HEAD"], workspace) else {
            return false;
        };
        if current != head {
            return false;
        }
        run_git_out(&["status", "--porcelain"], workspace)
            .map(|s| s.is_empty())
            .unwrap_or(false)
    }

    // -----------------------------------------------------------------
    // verify: the supervisor-authorized verification task (#383)
    // -----------------------------------------------------------------

    /// Launch a `verify-task/1` request: the endpoint-configured
    /// verifier binary — never the Worker adapter — runs the staged
    /// task's declared command set under the same deadline,
    /// containment, and process-record discipline every launch
    /// answers to. The workspace is a detached checkout of the
    /// task-pinned produced commit imported from the staged object
    /// bundle; egress grants only what the task declares and the
    /// endpoint allowlist admitted at prepare, through the same
    /// CONNECT-proxy boundary the coordinator-side runner uses.
    fn launch_verify(&self, record: &RequestRecord, current_incarnation: &str) -> LaunchOutcome {
        let dir = self.request_dir(record);
        let prepared = dir.join("prepared");
        let workspace = dir.join("workspace");
        let out_dir = dir.join("out");
        let scratch = dir.join("scratch");

        // Deadline first: no positive remaining interval refuses the
        // start — skew and delay may consume budget, never extend it.
        let Some(local_deadline_ms) = self.local_deadline_ms(record) else {
            return LaunchOutcome::KnownNotStarted {
                code: "limit_exceeded",
                detail: "no positive runtime interval remains under the bound deadline".into(),
            };
        };

        // A verification boundary carries no credential — prepare
        // already refused the combination; the belt repeats it here
        // so a record written around that gate still cannot launch.
        if record.runtime_auth_mount {
            return LaunchOutcome::KnownNotStarted {
                code: "input_invalid",
                detail: "verify requests never mount a runtime credential".into(),
            };
        }

        let task = match std::fs::read(self.prepared_request(record))
            .map_err(|e| format!("staged verify task: {e}"))
            .and_then(|bytes| {
                workloop_core::executor::VerifyTaskV1::parse(&bytes)
                    .map_err(|e| format!("staged verify task refused: {e}"))
            }) {
            Ok(task) => task,
            Err(detail) => {
                return LaunchOutcome::KnownNotStarted {
                    code: "input_invalid",
                    detail,
                };
            }
        };
        let Some(verification) = &self.verification else {
            return LaunchOutcome::KnownNotStarted {
                code: "capability_missing",
                detail: "endpoint is not configured for artifact verification".into(),
            };
        };

        // --- the pinned workspace: detached produced commit ----------
        let staged_inputs = match self.build_verify_workspace(&prepared, &workspace, &task) {
            Ok(staged) => staged,
            Err(detail) => {
                return LaunchOutcome::KnownNotStarted {
                    code: "input_invalid",
                    detail,
                };
            }
        };
        if let Err(e) = std::fs::create_dir_all(&out_dir) {
            return LaunchOutcome::KnownNotStarted {
                code: "unavailable",
                detail: format!("out dir: {e}"),
            };
        }

        // --- scrubbed environment --------------------------------------
        if let Err(e) = std::fs::create_dir_all(&scratch) {
            return LaunchOutcome::KnownNotStarted {
                code: "unavailable",
                detail: format!("scratch dir: {e}"),
            };
        }
        let env = match isolation::prepare(&self.profile, &scratch) {
            Ok(env) => env,
            Err(why) => {
                return LaunchOutcome::KnownNotStarted {
                    code: "input_invalid",
                    detail: format!("isolation.environment_preparation_failed: {why}"),
                };
            }
        };

        // --- containment gate over the verifier argv --------------------
        let now = Self::now_seconds();
        let port: &dyn ProcessControlPort = self.port.as_ref();
        let gate = match containment::gate(
            port,
            self.state.root(),
            &self.profile,
            &verification.verifier_argv,
            None,
            now,
        ) {
            Ok(gate) => gate,
            Err(containment::GateError::Refused(reason)) => {
                return LaunchOutcome::KnownNotStarted {
                    code: "capability_missing",
                    detail: format!("isolation.containment_refused: {reason}"),
                };
            }
            Err(containment::GateError::Fault(detail)) => {
                return LaunchOutcome::Unknown {
                    code: "unavailable",
                    detail: format!("isolation.containment_fault: {detail}"),
                };
            }
        };

        // --- separately governed egress --------------------------------
        // Declared hosts travel through the endpoint's CONNECT proxy:
        // a hygiene-only (uncontained) run cannot grant egress, the
        // same refusal the coordinator-side runner records.
        let proxy = if task.environment.egress_hosts.is_empty() {
            None
        } else {
            if !matches!(gate, containment::Gate::Ready { .. }) {
                return LaunchOutcome::KnownNotStarted {
                    code: "capability_missing",
                    detail: "verify task declares egress hosts but the launch is uncontained"
                        .into(),
                };
            }
            let sock_tag = &sha256_hex("verify-egress", record.request_id.as_bytes())[..16];
            let egress_dir = self.state.root().join("egress");
            let sock_dir = match workloop_exec::egress::socket_dir(&egress_dir) {
                Ok(dir) => dir,
                Err(e) => {
                    return LaunchOutcome::Unknown {
                        code: "unavailable",
                        detail: format!("verification.egress_unavailable: {e}"),
                    };
                }
            };
            let sock = sock_dir.join(format!("verify-{sock_tag}.sock"));
            let evidence = egress_dir.join(format!("verify-{sock_tag}-egress.jsonl"));
            match workloop_exec::egress::ConnectProxy::start(
                &sock,
                task.environment.egress_hosts.clone(),
                &evidence,
            ) {
                Ok(proxy) => Some(proxy),
                Err(e) => {
                    return LaunchOutcome::Unknown {
                        code: "unavailable",
                        detail: format!("verification.egress_unavailable: {e}"),
                    };
                }
            }
        };

        // --- spawn ------------------------------------------------------
        // The verifier argv always carries host paths: the verifier
        // itself runs outside the command sandbox (a contained launch
        // passes it the per-command mount plan through --sandbox), so
        // evidence paths are host paths in either mode and no
        // command-visible mount can reach them. The provisioned
        // toolchain/cache paths and the enforcement descriptor go to
        // the environment report — the verifier digests what is
        // configured, never installs.
        let mut inner = verification.verifier_argv.clone();
        inner.extend([
            "run".into(),
            "--task".into(),
            self.prepared_request(record).to_string_lossy().into_owned(),
            "--workspace".into(),
            workspace.to_string_lossy().into_owned(),
            "--out".into(),
            out_dir.to_string_lossy().into_owned(),
            "--enforcement".into(),
            if matches!(gate, containment::Gate::Ready { .. }) {
                "contained"
            } else {
                "hygiene"
            }
            .to_string(),
        ]);
        if let Some(toolchain) = &verification.toolchain {
            inner.extend([
                "--toolchain".into(),
                toolchain.to_string_lossy().into_owned(),
            ]);
        }
        for cache in &verification.caches {
            inner.extend(["--cache".into(), cache.to_string_lossy().into_owned()]);
        }
        if proxy.is_some() {
            inner.extend([
                "--egress-proxy".into(),
                workloop_exec::egress::RELAY_PROXY_URL.to_string(),
            ]);
        }

        // #672: the task's declared writable output areas and the
        // endpoint's dependency mounts resolve against the produced
        // commit's tracked tree — `git ls-tree`/`git show` on the
        // workspace's own object store is the authority, never
        // filesystem existence. A declaration the tree cannot honor
        // refuses the launch as invalid input; a provisioning gap or
        // setup failure is an environment `unavailable`, never a
        // verdict.
        let git_dir = workspace.join(".git");
        let writable_rels = match workloop_exec::verify_mounts::check_writable_paths(
            &git_dir,
            &task.produced_commit,
            &task.environment.writable_paths,
        ) {
            Ok(rels) => rels,
            Err(reason) => {
                if let Some(proxy) = proxy {
                    proxy.shutdown();
                }
                return LaunchOutcome::KnownNotStarted {
                    code: "input_invalid",
                    detail: format!("verification.writable_paths: {reason}"),
                };
            }
        };
        let dep_decls: Vec<workloop_exec::verify_mounts::DependencyMountDecl> = verification
            .dependency_mounts
            .iter()
            .map(|mount| workloop_exec::verify_mounts::DependencyMountDecl {
                tree_path: mount.tree_path.clone(),
                key_file: mount.key_file.clone(),
                source_root: mount.source_root.clone(),
            })
            .collect();
        let dep_mounts = match workloop_exec::verify_mounts::resolve_dependency_mounts(
            &git_dir,
            &task.produced_commit,
            &dep_decls,
            &writable_rels,
        ) {
            Ok(mounts) => mounts,
            Err(reason) => {
                if let Some(proxy) = proxy {
                    proxy.shutdown();
                }
                return LaunchOutcome::KnownNotStarted {
                    code: "unavailable",
                    detail: format!("verification.dependency_mounts: {reason}"),
                };
            }
        };

        // A declared mount destination must not cover a coordinator-
        // staged input either — the tracked-tree check cannot see the
        // untracked overlay (#672): the same shadow rules apply to
        // whatever workspace-items landed on top of the checkout.
        // Each declaration class is checked under its own member name
        // so a refusal attributes the violated grant correctly.
        let writable_dests: Vec<String> = writable_rels
            .iter()
            .map(|rel| rel.to_string_lossy().into_owned())
            .collect();
        let dep_dests: Vec<String> = dep_mounts
            .iter()
            .map(|mount| mount.tree_path.clone())
            .collect();
        let staged_refusal = workloop_exec::verify_mounts::check_against_staged(
            &staged_inputs,
            &writable_dests,
            "writable path",
        )
        .map_err(|reason| format!("verification.writable_paths: {reason}"))
        .and_then(|_| {
            workloop_exec::verify_mounts::check_against_staged(
                &staged_inputs,
                &dep_dests,
                "dependency mount destination",
            )
            .map_err(|reason| format!("verification.dependency_mounts: {reason}"))
        });
        if let Err(detail) = staged_refusal {
            if let Some(proxy) = proxy {
                proxy.shutdown();
            }
            return LaunchOutcome::KnownNotStarted {
                code: "input_invalid",
                detail,
            };
        }

        let (argv, launch_env, cwd): (Vec<String>, _, PathBuf) = match &gate {
            containment::Gate::Uncontained => {
                // A hygiene launch cannot keep tracked inputs
                // read-only or mount anything: a task declaring
                // writable areas — or an artifact that resolves a
                // configured dependency mount — refuses rather than
                // silently run a weaker environment than the one
                // negotiated.
                if !writable_rels.is_empty() || !dep_mounts.is_empty() {
                    if let Some(proxy) = proxy {
                        proxy.shutdown();
                    }
                    return LaunchOutcome::KnownNotStarted {
                        code: "capability_missing",
                        detail: "verify task declares writable paths or resolves a dependency \
                                 mount but the launch is uncontained"
                            .into(),
                    };
                }
                (inner, env, workspace.clone())
            }
            containment::Gate::Ready { primitive, worker } => {
                // The verifier stays host-side and wraps each declared
                // command in the profile's sandbox itself — the same
                // shape the coordinator-side verification runner uses.
                // The commands' plan mounts no path that could author
                // or block the evidence: `out` points at a scratch
                // subdirectory, never the dir verification.json lands
                // in, and the staged task is not mounted at all so a
                // produced-tree command can neither forge a body the
                // digest re-binding would accept nor read the digest
                // recipe. The verifier binary doubles as the
                // in-sandbox egress relay when hosts are declared.
                let scratch_out = out_dir.join("verify-env");
                if let Err(e) = std::fs::create_dir_all(&scratch_out) {
                    if let Some(proxy) = proxy {
                        proxy.shutdown();
                    }
                    return LaunchOutcome::KnownNotStarted {
                        code: "unavailable",
                        detail: format!("verify scratch dir: {e}"),
                    };
                }
                // The submission's argv is not a mount declaration —
                // the same rule the coordinator-side runner applies:
                // an absolute-path element that exists on the host
                // would bind that file into the command sandbox
                // read-only, where the produced tree could read it
                // back through the output tail — the endpoint
                // credential file or content under the tmpfs-masked
                // state root (extra binds render after `mask_roots`)
                // alike. Every such element refuses the launch; the
                // plan's extra binds are coordinator-derived only.
                let refused_binds = refused_verify_command_binds(&task.argv);
                if !refused_binds.is_empty() {
                    if let Some(proxy) = proxy {
                        proxy.shutdown();
                    }
                    return LaunchOutcome::KnownNotStarted {
                        code: "input_invalid",
                        detail: format!(
                            "verify argv elements name host paths outside the declared mounts: {}",
                            bind_refusal_detail(&refused_binds)
                        ),
                    };
                }
                let mut extra_binds: Vec<PathBuf> = Vec::new();
                // A declared-egress run re-execs the verifier binary
                // as the in-sandbox relay — bind the gate-resolved
                // executable and hand the spec that exact path
                // spelling, or refuse before launch: a `current_exe`
                // resolution could land on a path the plan never
                // bound.
                let relay_exe = if proxy.is_some() {
                    match worker {
                        Some(resolved) => {
                            if !extra_binds.contains(resolved) {
                                extra_binds.push(resolved.clone());
                            }
                            Some(resolved.to_string_lossy().into_owned())
                        }
                        None => {
                            if let Some(proxy) = proxy {
                                proxy.shutdown();
                            }
                            return LaunchOutcome::KnownNotStarted {
                                code: "capability_missing",
                                detail: "verification.egress_unavailable: the verifier executable does not resolve for the in-sandbox relay".into(),
                            };
                        }
                    }
                } else {
                    None
                };
                // #672: mount points materialize host-side in the
                // workspace — empty directories the per-command binds
                // shadow — and each command's writable areas land on a
                // fresh scratch directory that command alone reaches:
                // argv slot i can never read slot j's outputs. The
                // scratch tree lives OUTSIDE the mounted `out` dir —
                // a scratch beneath it would be visible to every
                // command through the shared out mount.
                let mut bind_rels = writable_rels.clone();
                bind_rels.extend(
                    dep_mounts
                        .iter()
                        .map(|mount| PathBuf::from(&mount.tree_path)),
                );
                if let Err(reason) =
                    workloop_exec::verify_mounts::materialize_mountpoints(&workspace, &bind_rels)
                {
                    if let Some(proxy) = proxy {
                        proxy.shutdown();
                    }
                    return LaunchOutcome::KnownNotStarted {
                        code: "unavailable",
                        detail: format!("verification.mount_setup_failed: {reason}"),
                    };
                }
                // The shared legacy prefix is emitted only for a
                // declaration-free spec (#677): when the per-command
                // prefixes carry binds it is withheld, so the
                // tree-bind-free plan is neither rendered nor
                // denial-checked here — each command's own plan below
                // still passes the denial gate.
                let withhold_shared = crate::verify_run::SandboxSpec::withholds_shared_prefix(
                    &bind_rels,
                    task.argv.len(),
                );
                let base_prefix = if withhold_shared {
                    Vec::new()
                } else {
                    let base_plan = Self::verify_command_plan(
                        &workspace,
                        &scratch_out,
                        &scratch.join("gitconfig"),
                        proxy.as_ref().map(|p| p.sock_path().to_path_buf()),
                        verification.toolchain.clone(),
                        verification.caches.clone(),
                        containment::ca_trust_binds(&self.profile),
                        extra_binds.clone(),
                        vec![],
                        self.state.root().to_path_buf(),
                    );
                    if let Some(reason) = containment::plan_denial(&base_plan) {
                        if let Some(proxy) = proxy {
                            proxy.shutdown();
                        }
                        return LaunchOutcome::KnownNotStarted {
                            code: "capability_missing",
                            detail: format!("mount plan denied: {reason}"),
                        };
                    }
                    containment::bwrap_args(
                        primitive,
                        &base_plan,
                        &[],
                        containment::SANDBOX_WORKSPACE,
                    )
                };
                // One plan per command — each carries that command's
                // own `out` dir and writable-scratch tree binds, so a
                // produced-tree command can never read a sibling's
                // outputs.
                let mut argv_prefixes = Vec::with_capacity(task.argv.len());
                for (i, _) in task.argv.iter().enumerate() {
                    let command_out = scratch_out.join(format!("cmd-{i}"));
                    let scratch_i = out_dir.join(format!("verify-scratch-{i}"));
                    // A re-driven attempt must still hand every command
                    // a FRESH writable area and out dir: a torn earlier
                    // attempt's leftovers under the same invocation out
                    // dir are removed before the binds are assembled —
                    // never shared across attempts. Removal is ordered
                    // after the prior attempt's custody is proven
                    // (this plan assembly only runs on a new launch).
                    for stale in [&scratch_i, &command_out] {
                        let wipe = match std::fs::symlink_metadata(stale) {
                            Ok(meta) if meta.file_type().is_symlink() => {
                                std::fs::remove_file(stale)
                            }
                            Ok(_) => std::fs::remove_dir_all(stale),
                            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                            Err(e) => Err(e),
                        };
                        if let Err(e) = wipe {
                            if let Some(proxy) = proxy {
                                proxy.shutdown();
                            }
                            return LaunchOutcome::KnownNotStarted {
                                code: "unavailable",
                                detail: format!("verify scratch reset: {e}"),
                            };
                        }
                    }
                    let mut binds: Vec<containment::TreeBind> = Vec::with_capacity(bind_rels.len());
                    let mut bind_setup = || -> Result<(), String> {
                        for rel in &writable_rels {
                            let host = scratch_i.join("tree").join(rel);
                            std::fs::create_dir_all(&host)
                                .map_err(|e| format!("writable scratch {}: {e}", host.display()))?;
                            let host = host.canonicalize().unwrap_or(host);
                            // A writable area must never cover a
                            // dependency mount's source — the scratch
                            // root is supervisor-owned, but an insane
                            // installation could point a provision root
                            // inside it.
                            for mount in &dep_mounts {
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
                                dest: Path::new(containment::SANDBOX_WORKSPACE).join(rel),
                                writable: true,
                            });
                        }
                        for mount in &dep_mounts {
                            binds.push(containment::TreeBind {
                                host: mount.source.clone(),
                                dest: Path::new(containment::SANDBOX_WORKSPACE)
                                    .join(&mount.tree_path),
                                writable: false,
                            });
                        }
                        Ok(())
                    };
                    if let Err(reason) = bind_setup() {
                        if let Some(proxy) = proxy {
                            proxy.shutdown();
                        }
                        return LaunchOutcome::KnownNotStarted {
                            code: "unavailable",
                            detail: format!("verification.mount_setup_failed: {reason}"),
                        };
                    }
                    if let Err(e) = std::fs::create_dir_all(&command_out) {
                        if let Some(proxy) = proxy {
                            proxy.shutdown();
                        }
                        return LaunchOutcome::KnownNotStarted {
                            code: "unavailable",
                            detail: format!("verify command out dir: {e}"),
                        };
                    }
                    let plan = Self::verify_command_plan(
                        &workspace,
                        &command_out,
                        &scratch.join("gitconfig"),
                        proxy.as_ref().map(|p| p.sock_path().to_path_buf()),
                        verification.toolchain.clone(),
                        verification.caches.clone(),
                        containment::ca_trust_binds(&self.profile),
                        extra_binds.clone(),
                        binds,
                        self.state.root().to_path_buf(),
                    );
                    if let Some(reason) = containment::plan_denial(&plan) {
                        if let Some(proxy) = proxy {
                            proxy.shutdown();
                        }
                        return LaunchOutcome::KnownNotStarted {
                            code: "capability_missing",
                            detail: format!("mount plan denied: {reason}"),
                        };
                    }
                    argv_prefixes.push(containment::bwrap_args(
                        primitive,
                        &plan,
                        &[],
                        containment::SANDBOX_WORKSPACE,
                    ));
                }
                let spec = crate::verify_run::SandboxSpec::for_launch(
                    &bind_rels,
                    base_prefix,
                    argv_prefixes,
                    relay_exe,
                    &dep_mounts,
                );
                let spec_path = scratch.join("verify-sandbox.json");
                if let Err(e) = spec.write(&spec_path) {
                    if let Some(proxy) = proxy {
                        proxy.shutdown();
                    }
                    return LaunchOutcome::KnownNotStarted {
                        code: "unavailable",
                        detail: format!("verify sandbox spec: {e}"),
                    };
                }
                let mut spawn_argv = inner;
                spawn_argv.extend(["--sandbox".into(), spec_path.to_string_lossy().into_owned()]);
                (spawn_argv, env, workspace.clone())
            }
        };

        // Workspace import, tree walks, provisioning, and plan
        // assembly all consume the authorized interval — re-evaluate
        // the bound deadline immediately before spawn: skew may
        // consume runtime, never extend it.
        if self.local_deadline_ms(record).is_none() {
            if let Some(proxy) = proxy {
                proxy.shutdown();
            }
            return LaunchOutcome::KnownNotStarted {
                code: "limit_exceeded",
                detail: "no positive runtime interval remains under the bound deadline".into(),
            };
        }

        match self.port.spawn(&argv, &cwd, &launch_env) {
            Ok(identity) => {
                let mut descendants = self
                    .port
                    .snapshot_descendants(identity.pid)
                    .unwrap_or_default();
                descendants.retain(|d| d.pid != identity.pid);
                let evidence_ref = format!(
                    "proc-{}-verify",
                    sanitize_branch_component(&record.request_id),
                );
                let snapshot = std::iter::once(identity.clone())
                    .chain(descendants.iter().cloned())
                    .collect::<Vec<_>>();
                let identity_digest = Self::process_identity_digest(&snapshot);
                let snapshot_digest = Self::snapshot_digest(&snapshot);
                let process = ProcessRecord {
                    evidence_ref: evidence_ref.clone(),
                    identity_digest: identity_digest.clone(),
                    leader: identity,
                    descendants,
                    snapshot_digest,
                    leader_exit_code: None,
                    local_deadline_unix_ms: local_deadline_ms,
                };
                if let Err(e) = self.state.put_process(&record.request_id, &process) {
                    if let Some(proxy) = proxy {
                        proxy.shutdown();
                    }
                    return LaunchOutcome::Unknown {
                        code: "process_identity_unavailable",
                        detail: format!("process identity could not be recorded: {e}"),
                    };
                }
                // Durable process identity is already the truth: commit
                // the lifecycle snapshot here, before the post-launch
                // verdict path can be interrupted.
                let now = Self::now_seconds();
                let _ = lifecycle_evidence::update(
                    &self.state,
                    record,
                    current_incarnation,
                    now,
                    |lc| {
                        lifecycle_evidence::note_spawned(lc, &process, now);
                    },
                );
                // The declared-host grant lives exactly as long as the
                // verifier it serves: held in-memory until stop proof
                // releases it.
                if let Some(proxy) = proxy {
                    self.egress_proxies
                        .lock()
                        .expect("egress proxy lock")
                        .insert(record.request_id.clone(), proxy);
                }
                LaunchOutcome::Started {
                    evidence_ref,
                    identity_digest,
                }
            }
            Err(SpawnError::Refused { reason }) => {
                if let Some(proxy) = proxy {
                    proxy.shutdown();
                }
                LaunchOutcome::KnownNotStarted {
                    code: "known_not_started",
                    detail: format!("spawn refused: {reason}"),
                }
            }
            Err(SpawnError::Unknown { reason, .. }) => {
                if let Some(proxy) = proxy {
                    proxy.shutdown();
                }
                LaunchOutcome::Unknown {
                    code: "process_identity_unavailable",
                    detail: format!("spawn outcome unknown: {reason}"),
                }
            }
        }
    }

    /// The mount plan every verify command's sandbox binds: the
    /// produced-commit workspace read-only, the scratch output dir —
    /// and nothing else writable except the declared `tree_binds`
    /// shadowing it. The staged request body and the
    /// evidence dir are never mounted: a produced-tree command can
    /// neither read the digest recipe nor author or block the
    /// `verification.json` the host-side verifier writes.
    #[allow(clippy::too_many_arguments)]
    pub fn verify_command_plan(
        workspace: &Path,
        scratch_out: &Path,
        gitconfig: &Path,
        proxy_sock: Option<PathBuf>,
        toolchain: Option<PathBuf>,
        caches: Vec<PathBuf>,
        ca_bundles: Vec<PathBuf>,
        extra_binds: Vec<PathBuf>,
        tree_binds: Vec<containment::TreeBind>,
        mask_root: PathBuf,
    ) -> containment::MountPlan {
        containment::MountPlan {
            workspace: Some((workspace.to_path_buf(), true)),
            request: None,
            input: None,
            out: Some(scratch_out.to_path_buf()),
            gitconfig: Some(gitconfig.to_path_buf()),
            runtime_auth: None,
            provider_config: None,
            proxy_sock,
            toolchain,
            caches,
            ca_bundles,
            extra_binds,
            extra_rw_binds: vec![],
            supervised_binds: vec![],
            // Commands resolve through PATH or the coordinator-derived
            // extra binds — the verifier executable never leads their
            // argv.
            worker: None,
            tree_binds,
            mask_roots: vec![mask_root],
            masked_files: vec![],
        }
    }

    /// Build the verify workspace: the staged `source.bundle` object
    /// closure imports the task-pinned produced commit, checked out
    /// detached — a verification run reads and writes inside the
    /// produced tree but never claims a branch. The bundle must
    /// verify and pin the exact commit the task names; anything else
    /// is refused, never imported.
    /// Returns the workspace-items overlay the checkout received,
    /// split by kind — the untracked input set a declared mount
    /// destination must not shadow (#672). Staged directories are
    /// containers, not coverable content; empty when no items applied.
    fn build_verify_workspace(
        &self,
        prepared: &Path,
        workspace: &Path,
        task: &workloop_core::executor::VerifyTaskV1,
    ) -> Result<workloop_exec::verify_mounts::StagedInputs, String> {
        let items = prepared.join("workspace-items");
        let bundle = items.join("source.bundle");
        if !bundle.is_file() {
            return Err("verify workspace requires a source bundle item".into());
        }
        let head = &task.produced_commit;

        // A torn earlier start can leave a tree here — reuse only one
        // that re-verifies against the same pin; anything else is
        // rebuilt. Managed state, never preserved.
        let reused = workspace.exists() && Self::workspace_is_pinned(workspace, head);
        if workspace.exists() && !reused {
            std::fs::remove_dir_all(workspace).map_err(|e| format!("workspace: {e}"))?;
        }
        if !reused {
            std::fs::create_dir_all(workspace).map_err(|e| format!("workspace: {e}"))?;
            run_git(&["init"], workspace).map_err(|e| format!("git init: {e}"))?;
            workloop_exec::workspace::seed_residue_excludes(&workspace.join(".git"))
                .map_err(|e| format!("seed residue excludes: {e}"))?;

            run_git(&["bundle", "verify", &bundle.to_string_lossy()], workspace)
                .map_err(|e| format!("source bundle fails verification: {e}"))?;
            let heads = run_git_out(
                &["bundle", "list-heads", &bundle.to_string_lossy()],
                workspace,
            )
            .map_err(|e| format!("source bundle: {e}"))?;
            // The produced commit travels under a ref the coordinator
            // named; the pin the task seals is what this checkout
            // answers to — a bundle that does not carry the exact
            // commit is refused.
            let produced_ref = heads
                .lines()
                .filter_map(|line| {
                    let mut parts = line.split_whitespace();
                    let (sha, r) = (parts.next()?, parts.next()?);
                    (sha == head).then_some(r.to_string())
                })
                .next()
                .ok_or_else(|| {
                    "source bundle does not pin the task's produced commit".to_string()
                })?;
            let src = bundle.to_string_lossy().into_owned();
            run_git(
                &[
                    "fetch",
                    "--no-tags",
                    "--no-write-fetch-head",
                    "--",
                    &src,
                    &format!("+{produced_ref}:refs/taisan-verify"),
                ],
                workspace,
            )
            .map_err(|_| "produced objects could not be imported from the bundle".to_string())?;
            run_git(&["checkout", "--detach", "refs/taisan-verify"], workspace)
                .map_err(|e| format!("checkout: {e}"))?;
            if run_git_out(&["rev-parse", "--verify", "HEAD"], workspace)? != *head {
                return Err("checkout did not land on the pinned commit".into());
            }
            if !run_git_out(&["status", "--porcelain"], workspace)?.is_empty() {
                return Err("workspace is not clean after checkout".into());
            }
            if workspace.join(".git/objects/info/alternates").exists() {
                return Err("workspace carries object alternates".into());
            }
            if !run_git_out(&["remote"], workspace)?.is_empty() {
                return Err("workspace carries remotes".into());
            }
        }

        // Staged workspace overlays apply on top of the checkout —
        // the same rule the Invocation workspace keeps: safe paths,
        // no symlinks, source.bundle excluded.
        let mut staged = workloop_exec::verify_mounts::StagedInputs::default();
        if items.is_dir() {
            for entry in walk(&items) {
                let rel = entry
                    .strip_prefix(&items)
                    .map_err(|_| "path outside staging".to_string())?;
                if rel == std::path::Path::new("source.bundle") {
                    continue;
                }
                let rel_str = rel.to_string_lossy();
                if !path_is_safe(&rel_str) {
                    return Err(format!("unsafe workspace path {rel_str:?}"));
                }
                let meta = entry.symlink_metadata().map_err(|e| e.to_string())?;
                if meta.file_type().is_symlink() {
                    return Err(format!("workspace item {rel_str:?} is a symlink"));
                }
                if meta.is_dir() {
                    std::fs::create_dir_all(workspace.join(rel)).map_err(|e| e.to_string())?;
                    staged.dirs.push(rel_str.into_owned());
                } else {
                    std::fs::copy(&entry, workspace.join(rel)).map_err(|e| e.to_string())?;
                    staged.files.push(rel_str.into_owned());
                }
            }
        }
        Ok(staged)
    }

    /// Tagged digest over the recorded process identity set — the
    /// `identity_digest` member of `process` evidence in receipts.
    fn process_identity_digest(set: &[ProcessIdentity]) -> String {
        let entries: Vec<serde_json::Value> = set
            .iter()
            .map(|p| {
                serde_json::json!({
                    "pid": p.pid,
                    "started_at": p.started_at,
                    "pgid": p.pgid,
                })
            })
            .collect();
        sha256_hex(
            "taisan.executor.process-identity.v1",
            &workloop_core::domain::canonical_json(&serde_json::Value::Array(entries)),
        )
    }

    fn snapshot_digest(set: &[ProcessIdentity]) -> String {
        let mut sorted = set.to_vec();
        sorted.sort_by_key(|p| p.pid);
        let entries: Vec<serde_json::Value> = sorted
            .iter()
            .map(|p| {
                serde_json::json!({
                    "pid": p.pid,
                    "started_at": p.started_at,
                    "pgid": p.pgid,
                })
            })
            .collect();
        sha256_hex(
            "taisan.executor.descendant-snapshot.v1",
            &workloop_core::domain::canonical_json(&serde_json::Value::Array(entries)),
        )
    }

    // -----------------------------------------------------------------
    // observe
    // -----------------------------------------------------------------

    /// Inspect the recorded identities and return the observation the
    /// receipt carries. A durable stop proof or a stale incarnation
    /// dominates anything the process table could say.
    pub fn observe(&self, record: &RequestRecord, current_incarnation: &str) -> ObserveOutcome {
        // Durable terminal evidence replays across incarnations.
        match self.state.stop_proof(&record.request_id) {
            Ok(Some(proof)) => {
                // A torn prove pass can leave the staged grants behind —
                // the proof ended their retention, so the replay repairs
                // the same release tail `prove_stopped` runs, and
                // repairs lifecycle evidence from the durable proof
                // before any restart observation can mark it Interrupted.
                self.release_credential(record);
                self.release_egress_proxy(record);
                self.repair_lifecycle_from_stop_proof(record, &proof, current_incarnation);
                return ObserveOutcome::Stopped { proof };
            }
            Ok(None) => {}
            // A sealed record that cannot be read is a `Corrupt` (or
            // io) error, never a silent absence — the same fail-closed
            // the settlement sweep runs: never answer `stopped`, never
            // let a prove pass write fresh evidence over the
            // unreadable record. `unavailable` names the unreadable
            // store — the operation-ledger convention.
            Err(e) => {
                return ObserveOutcome::Unknown {
                    code: "unavailable",
                    detail: format!("stop proof unreadable: {e}"),
                };
            }
        }
        if record.bound_incarnation_id != current_incarnation {
            self.note_executor_restart(record, current_incarnation);
            return ObserveOutcome::Unknown {
                code: "incarnation_mismatch",
                detail: format!(
                    "request bound to incarnation {} cannot be inspected by {current_incarnation}",
                    record.bound_incarnation_id
                ),
            };
        }
        let process = match self.state.process(&record.request_id) {
            Ok(Some(p)) => p,
            Ok(None) => {
                // `prepared` plus durable stop intent is terminal
                // never-started proof — the same close `stop` gives.
                if record.state == "prepared"
                    && self
                        .state
                        .stop_intent(&record.request_id)
                        .ok()
                        .flatten()
                        .is_some()
                {
                    return ObserveOutcome::Stopped {
                        proof: self.prove_never_started(record, "", current_incarnation),
                    };
                }
                return ObserveOutcome::Unknown {
                    code: "unknown",
                    detail: "no process record exists".into(),
                };
            }
            Err(e) => {
                return ObserveOutcome::Unknown {
                    code: "unknown",
                    detail: format!("process record unreadable: {e}"),
                };
            }
        };
        let leader_state = self.port.inspect(&process.leader);
        let out_dir = self.request_dir(record).join("out");
        match leader_state {
            ProcessEvidence::Alive { .. } => {
                // The deadline is an authorized-runtime bound, not a
                // liveness hint — enforce it as a stop, not a report.
                if let Some(outcome) = self.enforce_deadline(record, &process, current_incarnation)
                {
                    return outcome;
                }
                let now = Self::now_seconds();
                let identity = lifecycle_evidence::process_identity(&process);
                let _ = lifecycle_evidence::update(
                    &self.state,
                    record,
                    current_incarnation,
                    now,
                    |lc| {
                        lifecycle_evidence::note_running(lc, Some(identity), &out_dir, now);
                    },
                );
                ObserveOutcome::Running {
                    evidence_ref: process.evidence_ref,
                    identity_digest: process.identity_digest,
                }
            }
            ProcessEvidence::Stopped { exit_code, .. } => {
                // Record the proven exit once; the descendant set is
                // inspected before final exit may finalize output
                // absence/custody.
                let mut updated = process.clone();
                if updated.leader_exit_code.is_none() {
                    updated.leader_exit_code = Some(exit_code);
                    let _ = self.state.put_process(&record.request_id, &updated);
                }
                let alive = self.remaining_identities(&updated);
                let final_exit = matches!(&alive, Ok(alive) if alive.is_empty());
                let exit_for_evidence = updated.leader_exit_code.flatten();
                let now = Self::now_seconds();
                let _ = lifecycle_evidence::update(
                    &self.state,
                    record,
                    current_incarnation,
                    now,
                    |lc| {
                        lifecycle_evidence::restore_process_identity(lc, &updated);
                        if final_exit {
                            lifecycle_evidence::note_exit(lc, &out_dir, exit_for_evidence, now);
                        } else {
                            lifecycle_evidence::note_leader_exit(
                                lc,
                                &out_dir,
                                exit_for_evidence,
                                now,
                            );
                        }
                    },
                );
                match alive {
                    Ok(alive) if alive.is_empty() => {
                        let proof =
                            self.prove_stopped(record, &updated, "exit", "", current_incarnation);
                        ObserveOutcome::Stopped { proof }
                    }
                    Ok(_) => {
                        // Surviving members still run on the
                        // authorized interval — a dead leader does
                        // not exempt the request's recorded identity
                        // set from the bound deadline.
                        if let Some(outcome) =
                            self.enforce_deadline(record, &updated, current_incarnation)
                        {
                            return outcome;
                        }
                        ObserveOutcome::Exited {
                            evidence_ref: updated.evidence_ref,
                            identity_digest: updated.identity_digest,
                        }
                    }
                    Err(detail) => ObserveOutcome::Unknown {
                        code: "unknown",
                        detail,
                    },
                }
            }
            ProcessEvidence::Unknown { reason } => {
                let now = Self::now_seconds();
                let _ = lifecycle_evidence::update(
                    &self.state,
                    record,
                    current_incarnation,
                    now,
                    |lc| {
                        lifecycle_evidence::note_inspection_unknown(lc, now, false);
                    },
                );
                ObserveOutcome::Unknown {
                    code: "unknown",
                    detail: format!("leader inspection inconclusive: {reason}"),
                }
            }
        }
    }

    /// Deadline enforcement: if the conservative local cutoff passed
    /// while the leader is alive, the executor itself escalates a
    /// stop — an authorized-runtime bound enforced without waiting on
    /// the coordinator. Returns the resulting outcome when it fired.
    pub fn enforce_deadline(
        &self,
        record: &RequestRecord,
        process: &ProcessRecord,
        current_incarnation: &str,
    ) -> Option<ObserveOutcome> {
        let deadline = process.local_deadline_unix_ms;
        if deadline <= 0 || Self::now_ms() <= deadline {
            return None;
        }
        let now = Self::now_seconds();
        let _ = lifecycle_evidence::update(&self.state, record, current_incarnation, now, |lc| {
            lifecycle_evidence::restore_process_identity(lc, process);
            lifecycle_evidence::note_deadline_enforced(lc, now, deadline);
        });
        match self.stop_escalation(record, process, current_incarnation) {
            StopOutcome::Stopped { proof } => Some(ObserveOutcome::Stopped { proof }),
            StopOutcome::StopRequested => Some(ObserveOutcome::Running {
                evidence_ref: process.evidence_ref.clone(),
                identity_digest: process.identity_digest.clone(),
            }),
            StopOutcome::Unknown { code, detail } => Some(ObserveOutcome::Unknown { code, detail }),
        }
    }

    /// Sweep every live request for an expired deadline — called on
    /// each incoming operation and by the serve loop's ticker so
    /// enforcement does not depend on coordinator liveness. The
    /// deadline binds the whole recorded identity set: a leader that
    /// already exited leaves surviving descendants on authorized
    /// time, and a fully-gone request earns its stop proof here.
    pub fn enforce_deadlines(&self, current_incarnation: &str) {
        let Ok(requests) = self.state.requests() else {
            return;
        };
        for record in requests {
            // A `collected` record's staged bodies are retained for
            // the acknowledgement, but only for a bounded window
            // anchored on the collection record's own timestamp
            // (#667): an acknowledgement that can never arrive — a
            // lost incarnation, a permanently gone coordinator —
            // must not pin the staged set forever. The sweep never
            // writes an acknowledgement tombstone and the record
            // stays `collected`: a late `op_acknowledge` still
            // digests against the durable collection identity,
            // commits its tombstone, and answers `acknowledged`.
            // This runs before the incarnation check — a record
            // orphaned by a restart reaches the same removal point.
            if record.state == "collected" {
                match self.state.collection(&record.request_id) {
                    Ok(Some(collection))
                        if Self::now_seconds()
                            >= collection
                                .collected_at_unix_seconds
                                .saturating_add(COLLECTION_RETENTION_SECONDS)
                            && self.state.reclaim_bodies(&record.request_id).is_ok() =>
                    {
                        let now = Self::now_seconds();
                        let collection_id = collection.collection_id.clone();
                        let _ = lifecycle_evidence::update(
                            &self.state,
                            &record,
                            current_incarnation,
                            now,
                            |lc| {
                                lifecycle_evidence::note_reclaimed(
                                    lc,
                                    Some(collection_id),
                                    "retention_expired",
                                    now,
                                );
                            },
                        );
                    }
                    // An unreadable or absent collection record
                    // proves no timestamp — retention fails closed
                    // and the bodies stay.
                    _ => {}
                }
                continue;
            }
            // Settlement sweep for a binding whose bound incarnation
            // is dead (#758): the endpoint re-evaluates custody from
            // its own durable records and the process table, so a
            // dead-incarnation residue can never hold the single
            // execution slot without expiry. Provable shapes settle
            // to the durable `stopped` proof the coordinator's
            // terminal path adopts; ambiguous custody stays
            // fail-closed — the sweep never releases on
            // pid-absence, elapsed time, or incarnation identity
            // alone.
            if record.bound_incarnation_id != current_incarnation {
                self.note_executor_restart(&record, current_incarnation);
                self.settle_dead_incarnation(&record, current_incarnation);
                continue;
            }
            // A `prepared` request whose bound deadline already passed
            // can never launch — `launch` refuses it the same
            // `limit_exceeded` — so its staged credential's retention
            // ends here instead of lingering for an acknowledgement
            // that may never arrive. (A `prepared` record bound to a
            // dead incarnation reaches full settlement above instead:
            // it can never launch, so its `never_started` proof —
            // which releases the credential the same way — is the
            // terminal close.)
            if record.state == "prepared" && self.local_deadline_ms(&record).is_none() {
                self.release_credential(&record);
                continue;
            }
            if !record.is_live() {
                continue;
            }
            let Ok(Some(process)) = self.state.process(&record.request_id) else {
                continue;
            };
            let _ = self.enforce_deadline(&record, &process, current_incarnation);
        }
    }

    /// The dead-incarnation settlement sweep's per-record arm (#758):
    /// re-evaluate a binding whose `bound_incarnation_id` is not this
    /// service's incarnation and close it to durable terminal evidence
    /// when custody is provable — never on pid-absence, elapsed time,
    /// or heartbeat-miss alone. Provable shapes:
    ///
    /// - `prepared`: start intent (`live_unknown`) was never
    ///   committed, so `launch` never ran and no spawn can exist —
    ///   the binding is provably never-started, and it can never
    ///   launch now (the bound incarnation is dead; a new incarnation
    ///   cannot adopt it). Durable stop intent plus the `prepared`
    ///   record is the `never_started` proof the request_stop path
    ///   writes (#756).
    /// - `started`/`live_unknown` with a process record: recorded
    ///   identities answer custody — all inspected gone proves
    ///   termination (`exit` proof); a live recorded leader keeps the
    ///   slot until the recorded local deadline enforces it.
    /// - `started`/`live_unknown` with no process record: the dead
    ///   incarnation's start was dispatched but its spawn outcome
    ///   never durably landed — custody is the process table, not
    ///   the record. The launch's argv signature finds a writer that
    ///   left its spawn directory, the request's own directory tree
    ///   is the only working directory an uncontained launch could
    ///   have spawned into, and a contained tree's cwd spells the
    ///   sandbox workspace — so `swept` requires a complete empty
    ///   enumeration across all three. An occupant, a signature
    ///   match, or a scan that cannot prove completeness stays
    ///   fail-closed.
    fn note_executor_restart(&self, record: &RequestRecord, current_incarnation: &str) {
        // A durable stop proof is terminal evidence and dominates any
        // restart observation: repair nonterminal lifecycle evidence
        // from the proof instead of marking the already-settled
        // request Interrupted.
        match self.state.stop_proof(&record.request_id) {
            Ok(Some(proof)) => {
                self.repair_lifecycle_from_stop_proof(record, &proof, current_incarnation);
                return;
            }
            Ok(None) => {}
            Err(_) => return,
        }
        // Only a writer/prepared record can be interrupted by the
        // executor restart; an already-stopped or collected record is
        // not rewriting its settled outcome.
        let lifecycle = self.state.lifecycle(&record.request_id).ok().flatten();
        let terminal_process_missing = lifecycle
            .as_ref()
            .is_some_and(|lc| lc.is_terminal() && lc.process.is_none());
        let watched_phase = lifecycle.as_ref().is_some_and(|lifecycle| {
            matches!(
                lifecycle.phase,
                workloop_core::lifecycle_evidence::LifecyclePhase::Prepared
                    | workloop_core::lifecycle_evidence::LifecyclePhase::Starting
                    | workloop_core::lifecycle_evidence::LifecyclePhase::Running
                    | workloop_core::lifecycle_evidence::LifecyclePhase::Stopping
                    | workloop_core::lifecycle_evidence::LifecyclePhase::Exited
            )
        });
        if !(record.is_live()
            || record.state == "prepared"
            || watched_phase
            || terminal_process_missing)
        {
            return;
        }
        let process = self.state.process(&record.request_id).ok().flatten();
        let now = Self::now_seconds();
        let _ = lifecycle_evidence::update(&self.state, record, current_incarnation, now, |lc| {
            lifecycle_evidence::note_executor_restart(
                lc,
                &record.bound_incarnation_id,
                current_incarnation,
                process.as_ref(),
                now,
            );
        });
    }

    fn settle_dead_incarnation(&self, record: &RequestRecord, current_incarnation: &str) {
        // A durable proof is terminal evidence — replay-safe no-op
        // except repairing what a pass torn between proof commit and
        // the release tail could have lost: the staged grants, whose
        // retention the proof ended, and the record advance.
        match self.state.stop_proof(&record.request_id) {
            Ok(Some(proof)) => {
                self.release_credential(record);
                self.release_egress_proxy(record);
                if record.is_live() || record.state == "prepared" {
                    let mut advanced = record.clone();
                    advanced.state = "stopped".into();
                    let _ = self.state.put_request(&advanced);
                }
                self.repair_lifecycle_from_stop_proof(record, &proof, current_incarnation);
                return;
            }
            Ok(None) => {}
            // Sealed-record corruption is a `Corrupt` error, never a
            // silent absence — never write fresh evidence or release
            // grants over an unreadable record.
            Err(_) => return,
        }
        match record.state.as_str() {
            "prepared" => {
                // The stop intent the `never_started` proof rests on:
                // durable intent before the terminal claim, the same
                // ordering the request_stop path runs. An intent that
                // already committed — a torn request_stop — keeps its
                // recorded operation id; only an absent one is written.
                match self.state.stop_intent(&record.request_id) {
                    Ok(Some(_)) => {}
                    Ok(None) => {
                        let intent = crate::state::StopIntent {
                            operation_id: "incarnation-settlement".into(),
                            recorded_at_unix_seconds: Self::now_seconds(),
                            state: "requested".into(),
                        };
                        let _ = self.state.put_stop_intent(&record.request_id, &intent);
                    }
                    // A corrupt intent is never an absent one — fail
                    // closed rather than write over sealed state.
                    Err(_) => return,
                }
                if matches!(self.state.stop_intent(&record.request_id), Ok(Some(_))) {
                    let _ = self.prove_never_started(record, "", current_incarnation);
                }
            }
            "started" | "live_unknown" => match self.state.process(&record.request_id) {
                Ok(Some(process)) => {
                    self.settle_dead_incarnation_process(record, &process, current_incarnation)
                }
                Ok(None) => self.settle_dead_incarnation_unrecorded(record, current_incarnation),
                // An unreadable process record is ambiguous custody —
                // fail closed and re-read on the next pass.
                Err(_) => {}
            },
            _ => {}
        }
    }

    /// The recorded-identity custody arm: inspect the recorded
    /// leader, then the recorded descendant set plus live group
    /// members — the same sequence `observe` runs for its own
    /// incarnation. A proven-gone set earns the `exit` proof; a live
    /// remainder answers to the recorded deadline, not the sweep.
    fn settle_dead_incarnation_process(
        &self,
        record: &RequestRecord,
        process: &ProcessRecord,
        current_incarnation: &str,
    ) {
        match self.port.inspect(&process.leader) {
            ProcessEvidence::Alive { .. } => {
                // A writer the endpoint can prove live holds the slot
                // until its recorded deadline — the same bound the
                // current-incarnation arm enforces.
                let _ = self.enforce_deadline(record, process, current_incarnation);
            }
            ProcessEvidence::Stopped { exit_code, .. } => {
                let mut updated = process.clone();
                if updated.leader_exit_code.is_none() {
                    updated.leader_exit_code = Some(exit_code);
                    let _ = self.state.put_process(&record.request_id, &updated);
                }
                match self.remaining_identities(&updated) {
                    // The recorded leader is proven gone and every
                    // recorded identity inspected stopped — the dead
                    // incarnation's writer is proven terminated.
                    Ok(alive) if alive.is_empty() => {
                        let _ =
                            self.prove_stopped(record, &updated, "exit", "", current_incarnation);
                    }
                    // Surviving recorded members still run on the
                    // authorized interval — a dead leader does not
                    // exempt the request's identity set from its
                    // bound deadline.
                    Ok(_) => {
                        let _ = self.enforce_deadline(record, &updated, current_incarnation);
                    }
                    // An inconclusive custody read is never absence.
                    Err(_) => {}
                }
            }
            ProcessEvidence::Unknown { .. } => {}
        }
    }

    /// The unrecorded-spawn custody arm: `live_unknown`/`started`
    /// with no process record means the dead incarnation's start was
    /// dispatched but its spawn outcome never durably landed — an
    /// unrecorded writer may exist. Proving nothing attributable
    /// survives is the same absence contract the unresolved-launch
    /// resolution runs: the launch *signature* finds a writer that
    /// left its spawn directory (argv survives chdir), the request's
    /// directory tree still catches an argv-escaped descendant that
    /// kept its cwd, and a contained tree's cwd spells the sandbox
    /// workspace the host-dir scan cannot see. Every enumeration
    /// must complete and come back empty; an occupant, a signature
    /// match, or a scan that cannot prove completeness stays
    /// fail-closed and is re-read on the next pass. The one handle
    /// this shape lacks is a recorded launch group — no process
    /// record exists — so a descendant that escaped BOTH argv and
    /// directory is the same documented residual the resolution
    /// carries.
    fn settle_dead_incarnation_unrecorded(
        &self,
        record: &RequestRecord,
        current_incarnation: &str,
    ) {
        // The cheap staleness gate: start intent commits before the
        // whole pre-spawn sequence (workspace build, declaration
        // probe, spawn), and no transition rewrites the record while
        // it stays `live_unknown`/`started` without a process record,
        // so the binding file's mtime bounds the intent's age from
        // below. It does NOT bound the spawn's age — that is what the
        // observed-absence window below is for.
        let intent_age = std::fs::metadata(self.request_dir(record).join("binding.json"))
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| Self::now_seconds() - d.as_secs() as i64);
        if intent_age.is_none_or(|age| age < UNIDENTIFIED_LAUNCH_ABSENT_SECONDS) {
            return;
        }
        // The signature set is the one the BOUND incarnation committed
        // with its start intent — never this incarnation's config: a
        // re-bind between incarnations can swap `worker_argv`,
        // `profile`, or `verification`, and evidence rebuilt from
        // serving config would sign a launch that never ran while
        // missing the one that did. A record committed before the
        // field existed cannot prove unrecorded custody — the slot
        // stays held.
        let Some(signatures) = &record.launch_signatures else {
            return;
        };
        for signature in signatures {
            match self.port.matching_processes(signature) {
                Ok(matches) if matches.is_empty() => {}
                // A live same-signature process — possibly the dead
                // launch's own writer — or a scan that could not
                // complete: either way absence is unproven.
                _ => return,
            }
        }
        let Ok(dir) = self.request_dir(record).canonicalize() else {
            return;
        };
        let Ok(occupants) = self.port.processes_in_directory(&dir) else {
            return;
        };
        if !(occupants.is_empty() && self.dead_incarnation_sandbox_clear(record)) {
            return;
        }
        // Every custody scan just completed empty — but absence is
        // provable only once that observation has STOOD for the
        // bounded window (`UNIDENTIFIED_LAUNCH_ABSENT_SECONDS`), the
        // same contract the unresolved-launch resolution anchors on
        // `uncertain_since`: the intent-age gate above cannot prove
        // the spawn outlived the fork-exec gap because the pre-spawn
        // sequence between them is unbounded — a slow launch can put
        // the spawn past the intent window entirely. Every fork
        // predates this incarnation (the bound one is dead), so a
        // child still inside the gap — argv and cwd not yet its own —
        // is visible by observation-time plus the gap, and a stalled
        // exec cannot stretch that past the window. The anchor is a
        // durable marker written on the first complete empty pass; it
        // is never refreshed or deleted — a later occupant sighting
        // only delays settle, and that writer's own fork-gap children
        // carry its signature argv, so no new invisibility window
        // opens. An unreadable or unnormalizable marker age fails
        // closed — re-read next pass.
        let observed = dir.join("sweep_observed.json");
        let observed_age = std::fs::metadata(&observed)
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| Self::now_seconds() - d.as_secs() as i64);
        match observed_age {
            Some(age) if age >= UNIDENTIFIED_LAUNCH_ABSENT_SECONDS => {
                let _ = self.prove_swept(record, current_incarnation);
            }
            Some(_) => {}
            None => {
                let _ = std::fs::File::create(&observed);
            }
        }
    }

    /// Whether the sandbox workspace root holds no process — the
    /// namespace-spelling half of the unrecorded custody picture. A
    /// contained worker's `/proc` cwd reads `/workspace`, never the
    /// host request dir, so the host-dir scan alone cannot see it.
    /// Only a bound profile that could have launched contained can
    /// have left such a tree: the record carries that answer from the
    /// incarnation that committed the launch, so a serving profile
    /// without a primitive cannot skip the scan a contained survivor
    /// would defeat.
    fn dead_incarnation_sandbox_clear(&self, record: &RequestRecord) -> bool {
        if !record.launch_contained_possible {
            return true;
        }
        matches!(
            self.port
                .processes_in_namespace_dir(Path::new(containment::SANDBOX_WORKSPACE)),
            Ok(occupants) if occupants.is_empty()
        )
    }

    /// Whether this incarnation's profile could launch contained —
    /// committed with start intent so a later incarnation's custody
    /// check answers for the bound configuration, not its own.
    pub(crate) fn contained_launch_possible(&self) -> bool {
        self.profile.sandbox_primitive.is_some()
    }

    /// Every command line this incarnation's configuration could
    /// exec for the record's launch — committed into the record with
    /// start intent so the dead-incarnation sweep's `swept` proof
    /// names the launch the BOUND configuration produced, not the
    /// serving one's: a writer that left its launch directory still
    /// carries its argv. The durable record does not name the gate
    /// the launch took, so the set enumerates every shape the line
    /// could have taken rather than re-deriving the dead gate's
    /// answer; a shape the launch could never have produced simply
    /// matches nothing. The contained bwrap *outer* argv is
    /// intentionally absent: `--die-with-parent` binds the sandbox
    /// init to the service process, so the dead incarnation's
    /// contained tree cannot outlive it — while the worker's own
    /// argv still signs any contained shape that somehow survives.
    pub(crate) fn launch_signatures(&self, record: &RequestRecord) -> Vec<String> {
        if record.task_kind == "verify" {
            return self.unrecorded_verify_signatures(record);
        }
        let dir = self.request_dir(record);
        let mut signatures = Vec::new();
        // The uncontained exec'd line: host paths throughout.
        let mut host = self.worker_argv.clone();
        host.extend([
            "run".into(),
            "--request".into(),
            self.prepared_request(record).to_string_lossy().into_owned(),
            "--out".into(),
            dir.join("out").to_string_lossy().into_owned(),
        ]);
        signatures.push(host.join(" "));
        // The contained worker's own exec'd line: sandbox spellings.
        // The shape is not request-unique — a match can be another
        // request's live contained worker — but an unexplained
        // same-argv process keeps custody unproven either way, which
        // is the conservative answer.
        if self.profile.sandbox_primitive.is_some() {
            let mut inner = self.worker_argv.clone();
            inner.extend([
                "run".into(),
                "--request".into(),
                containment::SANDBOX_REQUEST.into(),
                "--out".into(),
                containment::SANDBOX_OUT.into(),
            ]);
            signatures.push(inner.join(" "));
        }
        signatures
    }

    /// The verify leader's possible exec'd lines — the verifier
    /// always runs host-side with host-path args, so its argv is a
    /// request-unique signature in every gate mode. `--enforcement`,
    /// `--egress-proxy`, and `--sandbox` depend on the dead gate's
    /// answer and the task's declared egress, neither of which the
    /// record carries: enumerate every shape a spawn could have
    /// produced — one it could not produces no match.
    fn unrecorded_verify_signatures(&self, record: &RequestRecord) -> Vec<String> {
        let Some(verification) = &self.verification else {
            // No configured boundary means no verify launch could
            // ever have spawned — nothing to sign.
            return Vec::new();
        };
        let dir = self.request_dir(record);
        let spec = dir.join("scratch/verify-sandbox.json");
        let mut signatures = Vec::new();
        // A hygiene launch could never carry egress or a spec; a
        // contained one always carries the spec and carries egress
        // only when the task declared hosts — the record cannot name
        // which, so both are enumerated.
        for (enforcement, egress, sandbox) in [
            ("hygiene", false, false),
            ("contained", false, true),
            ("contained", true, true),
        ] {
            let mut argv = verification.verifier_argv.clone();
            argv.extend([
                "run".into(),
                "--task".into(),
                self.prepared_request(record).to_string_lossy().into_owned(),
                "--workspace".into(),
                dir.join("workspace").to_string_lossy().into_owned(),
                "--out".into(),
                dir.join("out").to_string_lossy().into_owned(),
                "--enforcement".into(),
                enforcement.into(),
            ]);
            if let Some(toolchain) = &verification.toolchain {
                argv.extend([
                    "--toolchain".into(),
                    toolchain.to_string_lossy().into_owned(),
                ]);
            }
            for cache in &verification.caches {
                argv.extend(["--cache".into(), cache.to_string_lossy().into_owned()]);
            }
            if egress {
                argv.extend([
                    "--egress-proxy".into(),
                    workloop_exec::egress::RELAY_PROXY_URL.to_string(),
                ]);
            }
            if sandbox {
                argv.extend(["--sandbox".into(), spec.to_string_lossy().into_owned()]);
            }
            signatures.push(argv.join(" "));
        }
        signatures
    }

    /// Every identity the stop path must account for: the recorded
    /// descendant set plus every live member of the leader's group —
    /// orphans that kept the group stay covered. A failed group read
    /// is an error, never an empty proof set, and an inconclusive
    /// liveness read is uncertainty, never a silent absence.
    fn remaining_identities(
        &self,
        process: &ProcessRecord,
    ) -> Result<Vec<ProcessIdentity>, String> {
        let mut alive: Vec<ProcessIdentity> = Vec::new();
        for identity in &process.descendants {
            match self.port.inspect(identity) {
                ProcessEvidence::Alive { identity } => alive.push(identity),
                ProcessEvidence::Stopped { .. } => {}
                ProcessEvidence::Unknown { reason } => {
                    return Err(format!("descendant inspection inconclusive: {reason}"));
                }
            }
        }
        if let Some(pgid) = process.leader.pgid {
            match self.port.group_members(pgid) {
                Ok(members) => {
                    // pgid == the leader's pid (spawn sets
                    // process_group(0)), so the member at that slot
                    // owns the group: a different start there means
                    // the number was recycled — a group cannot be
                    // recycled while a member lives, so a foreign
                    // owner also proves no member of ours remains.
                    // The whole enumeration is a foreign family the
                    // custody read must not count in either
                    // direction. An absent owner slot is a
                    // straggler-held group of ours and stays ours.
                    if !Self::group_owner_is_foreign(&members, &process.leader, pgid) {
                        for member in members {
                            if member.pid == process.leader.pid {
                                continue;
                            }
                            match self.port.inspect(&member) {
                                ProcessEvidence::Alive { identity } => {
                                    if !alive.iter().any(|a| a.pid == identity.pid) {
                                        alive.push(identity);
                                    }
                                }
                                ProcessEvidence::Stopped { .. } => {}
                                ProcessEvidence::Unknown { reason } => {
                                    return Err(format!(
                                        "group member inspection inconclusive: {reason}"
                                    ));
                                }
                            }
                        }
                    }
                }
                Err(detail) => {
                    return Err(format!("process group enumeration failed: {detail}"));
                }
            }
        }
        Ok(alive)
    }

    /// The owner slot attributes the recorded group: `pgid` is the
    /// leader's pid, so a member there whose start differs from the
    /// recorded leader's means the number was recycled by an
    /// unrelated process — the group is not ours to inspect or
    /// signal. An absent owner slot means only stragglers (or
    /// nothing) still hold the group: it stays ours.
    fn group_owner_is_foreign(
        members: &[ProcessIdentity],
        leader: &ProcessIdentity,
        pgid: i32,
    ) -> bool {
        members
            .iter()
            .any(|m| m.pid == pgid && m.started_at != leader.started_at)
    }

    /// `signal_group` is a bare `killpg` — it carries no identity
    /// verification — so the group is signaled only while no
    /// verifiably-foreign process owns the owner slot. An absent or
    /// recorded owner means the group is still ours (or nothing);
    /// an inconclusive enumeration is fail-closed: no signal.
    fn group_is_ours(&self, process: &ProcessRecord, pgid: i32) -> bool {
        match self.port.group_members(pgid) {
            Ok(members) => !Self::group_owner_is_foreign(&members, &process.leader, pgid),
            Err(_) => false,
        }
    }

    // -----------------------------------------------------------------
    // request_stop
    // -----------------------------------------------------------------

    /// Persist stop intent, then run the bounded escalation. The
    /// caller writes the durable intent first (identity before
    /// effect); a replayed intent returns its durable state.
    pub fn stop(&self, record: &RequestRecord, current_incarnation: &str) -> StopOutcome {
        match self.state.stop_proof(&record.request_id) {
            Ok(Some(proof)) => {
                // Same torn-tail repair `observe` runs: the proof ended
                // the staged grants' retention, so the replay releases
                // whatever a crashed prove pass left behind and repairs
                // lifecycle evidence from the durable proof.
                self.release_credential(record);
                self.release_egress_proxy(record);
                self.repair_lifecycle_from_stop_proof(record, &proof, current_incarnation);
                return StopOutcome::Stopped { proof };
            }
            Ok(None) => {}
            // A sealed record that cannot be read is a `Corrupt` (or
            // io) error, never a silent absence — never release grants
            // and never let the escalation's prove pass write a fresh
            // proof over the unreadable record. `unavailable` names
            // the unreadable store — the operation-ledger convention.
            Err(e) => {
                return StopOutcome::Unknown {
                    code: "unavailable",
                    detail: format!("stop proof unreadable: {e}"),
                };
            }
        }
        if record.bound_incarnation_id != current_incarnation {
            return StopOutcome::Unknown {
                code: "incarnation_mismatch",
                detail: format!(
                    "request bound to incarnation {} cannot be inspected by {current_incarnation}",
                    record.bound_incarnation_id
                ),
            };
        }
        let process = match self.state.process(&record.request_id) {
            Ok(Some(p)) => p,
            Ok(None) => {
                // A record still `prepared` never committed a start
                // intent — identity before effect, so no writer can
                // exist — and the durable stop intent the caller just
                // recorded fences every later start. The pair is the
                // terminal fact a `stopped` proof names for a
                // never-spawned Invocation (#756): the residue closes
                // instead of answering `unknown` forever.
                if record.state == "prepared"
                    && self
                        .state
                        .stop_intent(&record.request_id)
                        .ok()
                        .flatten()
                        .is_some()
                {
                    return StopOutcome::Stopped {
                        proof: self.prove_never_started(record, "", current_incarnation),
                    };
                }
                return StopOutcome::Unknown {
                    code: "unknown",
                    detail: "no process record to stop".into(),
                };
            }
            Err(e) => {
                return StopOutcome::Unknown {
                    code: "unknown",
                    detail: format!("process record unreadable: {e}"),
                };
            }
        };
        // Refresh the snapshot while the leader may still exist —
        // stop intent is the last point full descendant coverage can
        // be captured.
        let mut process = process;
        if let Ok(snapshot) = self.port.snapshot_descendants(process.leader.pid) {
            let mut merged = process.descendants.clone();
            for d in snapshot {
                if d.pid != process.leader.pid
                    && !merged
                        .iter()
                        .any(|m| m.pid == d.pid && m.started_at == d.started_at)
                {
                    merged.push(d);
                }
            }
            if merged != process.descendants {
                process.snapshot_digest = Self::snapshot_digest(
                    &std::iter::once(process.leader.clone())
                        .chain(merged.iter().cloned())
                        .collect::<Vec<_>>(),
                );
                process.descendants = merged;
                let _ = self.state.put_process(&record.request_id, &process);
            }
        }
        self.stop_escalation(record, &process, current_incarnation)
    }

    /// The intent→snapshot→signal→inspect order: TERM the group and
    /// every re-verified identity, wait out the bound grace, KILL
    /// what remains, then inspect. Only an all-gone inspection earns
    /// `stopped`.
    fn stop_escalation(
        &self,
        record: &RequestRecord,
        process: &ProcessRecord,
        current_incarnation: &str,
    ) -> StopOutcome {
        // TERM: group first so members that kept the pgid die
        // together, then each recorded identity that re-verifies —
        // escaped descendants (setsid) are covered individually.
        // `signal_group` is a bare `killpg`: it runs only while no
        // verifiably-foreign process owns the group — a recycled
        // pgid must never carry our signal.
        if let Some(pgid) = process.leader.pgid
            && self.group_is_ours(process, pgid)
        {
            let _ = self.port.signal_group(pgid, SIGTERM);
        }
        for identity in &process.descendants {
            let _ = self.port.signal_verified(identity, SIGTERM);
        }
        let _ = self.port.signal_verified(&process.leader, SIGTERM);

        let grace = Duration::from_millis(record.stop_grace_ms.min(60_000));
        let deadline_wait = std::time::Instant::now() + grace;
        loop {
            match self.all_stopped(process) {
                Ok(true) => {
                    let proof =
                        self.prove_stopped(record, process, "signaled", "", current_incarnation);
                    return StopOutcome::Stopped { proof };
                }
                Ok(false) => {
                    if std::time::Instant::now() >= deadline_wait {
                        break;
                    }
                    std::thread::sleep(STOP_POLL);
                }
                Err(detail) => {
                    return StopOutcome::Unknown {
                        code: "unknown",
                        detail,
                    };
                }
            }
        }
        // Escalate.
        if let Some(pgid) = process.leader.pgid
            && self.group_is_ours(process, pgid)
        {
            let _ = self.port.signal_group(pgid, SIGKILL);
        }
        for identity in &process.descendants {
            let _ = self.port.signal_verified(identity, SIGKILL);
        }
        let _ = self.port.signal_verified(&process.leader, SIGKILL);

        let kill_deadline = std::time::Instant::now() + KILL_SETTLE;
        loop {
            match self.all_stopped(process) {
                Ok(true) => {
                    let proof =
                        self.prove_stopped(record, process, "signaled", "", current_incarnation);
                    return StopOutcome::Stopped { proof };
                }
                Ok(false) => {
                    if std::time::Instant::now() >= kill_deadline {
                        return StopOutcome::StopRequested;
                    }
                    std::thread::sleep(STOP_POLL);
                }
                Err(detail) => {
                    return StopOutcome::Unknown {
                        code: "unknown",
                        detail,
                    };
                }
            }
        }
    }

    /// `true` only when every recorded identity — leader, snapshot,
    /// and live group members — is inspected gone.
    fn all_stopped(&self, process: &ProcessRecord) -> Result<bool, String> {
        let leader_gone = match self.port.inspect(&process.leader) {
            ProcessEvidence::Alive { .. } => false,
            ProcessEvidence::Stopped { .. } => true,
            ProcessEvidence::Unknown { reason } => {
                return Err(format!("leader inspection inconclusive: {reason}"));
            }
        };
        if !leader_gone {
            return Ok(false);
        }
        match self.remaining_identities(process) {
            Ok(alive) => Ok(alive.is_empty()),
            Err(detail) => Err(detail),
        }
    }

    /// Reap the leader if it is ours, then build and persist the stop
    /// proof. The credential file's retention ends with proof.
    fn prove_stopped(
        &self,
        record: &RequestRecord,
        process: &ProcessRecord,
        manner: &str,
        operation_id: &str,
        current_incarnation: &str,
    ) -> StopProof {
        // Record the proven exit once — `reap` consumes the wait
        // status, and a stop-driven proof (request_stop, deadline
        // enforcement) can reach here without the observe arm ever
        // persisting the code the status-zero gate reads. The durable
        // record is re-read so a stale caller snapshot neither rolls
        // back other fields nor overwrites a recorded observation. A
        // signal death or unprovable status writes nothing — the
        // contract's absent rule.
        if process.leader_exit_code.is_none()
            && let ProcessEvidence::Stopped {
                exit_code: Some(code),
                ..
            } = self.port.inspect(&process.leader)
            && let Ok(Some(mut latest)) = self.state.process(&record.request_id)
            && latest.leader_exit_code.is_none()
        {
            latest.leader_exit_code = Some(Some(code));
            let _ = self.state.put_process(&record.request_id, &latest);
        }
        let _ = self.port.reap(process.leader.pid);
        let mut proof = StopProof {
            manner: manner.into(),
            leader_identity_digest: process.identity_digest.clone(),
            snapshot_digest: process.snapshot_digest.clone(),
            incarnation_id: record.bound_incarnation_id.clone(),
            proven_at_unix_seconds: Self::now_seconds(),
            proving_operation_id: operation_id.into(),
            proof_digest: String::new(),
        };
        proof.proof_digest = sha256_hex(
            "taisan.executor.stop-proof.v1",
            &workloop_core::domain::canonical_json(&serde_json::json!({
                "manner": proof.manner,
                "leader_identity_digest": proof.leader_identity_digest,
                "snapshot_digest": proof.snapshot_digest,
                "incarnation_id": proof.incarnation_id,
            })),
        );
        // The durable proof is the commit point for the terminal
        // state: a request freed without it leaves a `stopped` record
        // no settle arm ever retries — custody released, proof absent.
        // On a lost write the provable state stands and the next pass
        // (or a later stop/observe) re-runs the prove.
        if self
            .state
            .put_stop_proof(&record.request_id, &proof)
            .is_err()
        {
            return proof;
        }
        self.release_credential(record);
        // The verifier is proven gone: its declared-host grant ends
        // with it.
        self.release_egress_proxy(record);
        // Advance the durable record with the proof: a request left
        // `started`/`live_unknown` would hold the single execution
        // slot until collect/ack freed it.
        if record.is_live() {
            let mut advanced = record.clone();
            advanced.state = "stopped".into();
            let _ = self.state.put_request(&advanced);
        }
        let exit_code = self
            .state
            .process(&record.request_id)
            .ok()
            .flatten()
            .and_then(|p| p.leader_exit_code)
            .flatten();
        let now = Self::now_seconds();
        let out_dir = self.request_dir(record).join("out");
        let _ = lifecycle_evidence::update(&self.state, record, current_incarnation, now, |lc| {
            lifecycle_evidence::restore_process_identity(lc, process);
            lifecycle_evidence::note_stopped(lc, &out_dir, manner, exit_code, now);
        });
        proof
    }

    /// Repair lifecycle evidence from an already-durable stop proof.
    /// The proof is terminal authority; a crash or failed diagnostic
    /// write between `put_stop_proof` and `note_stopped` must converge
    /// to Stopped (never later Interrupted) on every replay path.
    fn repair_lifecycle_from_stop_proof(
        &self,
        record: &RequestRecord,
        proof: &StopProof,
        current_incarnation: &str,
    ) {
        let process = self.state.process(&record.request_id).ok().flatten();
        let exit_code = if matches!(proof.manner.as_str(), "never_started" | "swept") {
            None
        } else {
            process.as_ref().and_then(|p| p.leader_exit_code).flatten()
        };
        let now = Self::now_seconds();
        let out_dir = self.request_dir(record).join("out");
        let _ = lifecycle_evidence::update(&self.state, record, current_incarnation, now, |lc| {
            if let Some(process) = &process {
                lifecycle_evidence::restore_process_identity(lc, process);
            }
            lifecycle_evidence::note_stopped(lc, &out_dir, &proof.manner, exit_code, now);
        });
    }

    /// The terminal proof for a request that never committed a start
    /// intent: a `prepared` record plus durable stop intent can never
    /// produce a writer — the start intent is what spawns (identity
    /// before effect) and the intent fences it for good. The proof
    /// carries no recorded identities because none exist; it binds
    /// the bound incarnation like every `stopped` answer so the
    /// coordinator adopts it through the normal terminal path and
    /// releases the slot the `prepared` residue held (#756).
    fn prove_never_started(
        &self,
        record: &RequestRecord,
        operation_id: &str,
        current_incarnation: &str,
    ) -> StopProof {
        self.prove_unrecorded(record, "never_started", operation_id, current_incarnation)
    }

    /// The settlement sweep's terminal proof (#758): a `live_unknown`/
    /// `started` record whose start outcome never durably landed, on a
    /// dead incarnation, with a complete empty custody enumeration —
    /// no process matching any launch signature, no unexplained
    /// occupant of the request's directory tree, and none under the
    /// sandbox workspace when the launch could have run contained —
    /// the spawn question the durable record can never answer resolved
    /// by the endpoint's own existence check. `swept` is honest about
    /// what was proven: nothing attributable to this request survives,
    /// not that the spawn never ran. It binds the record's incarnation
    /// like every `stopped` answer so the coordinator adopts it
    /// through the normal terminal path.
    fn prove_swept(&self, record: &RequestRecord, current_incarnation: &str) -> StopProof {
        self.prove_unrecorded(record, "swept", "", current_incarnation)
    }

    /// Persist a `stopped` proof carrying no recorded identities,
    /// release the request's staged grants, and advance the record to
    /// `stopped` — the shared tail of the `never_started` and `swept`
    /// proofs.
    fn prove_unrecorded(
        &self,
        record: &RequestRecord,
        manner: &str,
        operation_id: &str,
        current_incarnation: &str,
    ) -> StopProof {
        let mut proof = StopProof {
            manner: manner.into(),
            leader_identity_digest: String::new(),
            snapshot_digest: String::new(),
            incarnation_id: record.bound_incarnation_id.clone(),
            proven_at_unix_seconds: Self::now_seconds(),
            proving_operation_id: operation_id.into(),
            proof_digest: String::new(),
        };
        proof.proof_digest = sha256_hex(
            "taisan.executor.stop-proof.v1",
            &workloop_core::domain::canonical_json(&serde_json::json!({
                "manner": proof.manner,
                "leader_identity_digest": proof.leader_identity_digest,
                "snapshot_digest": proof.snapshot_digest,
                "incarnation_id": proof.incarnation_id,
            })),
        );
        // The durable proof is the commit point — the same rule
        // `prove_stopped` runs: releases and the record advance are
        // the proof's commit tail, so a lost proof write returns
        // with the record still settle-eligible and the grants held
        // for the retry.
        if self
            .state
            .put_stop_proof(&record.request_id, &proof)
            .is_err()
        {
            return proof;
        }
        self.release_credential(record);
        // The verifier's declared-host grant ends with the proof —
        // the same release `prove_stopped` runs.
        self.release_egress_proxy(record);
        // A `prepared` record is not `is_live()`, so the advance is
        // unconditional here — the terminal state is what frees the
        // reservation the residue held.
        let mut advanced = record.clone();
        advanced.state = "stopped".into();
        let _ = self.state.put_request(&advanced);
        let now = Self::now_seconds();
        let out_dir = self.request_dir(record).join("out");
        let _ = lifecycle_evidence::update(&self.state, record, current_incarnation, now, |lc| {
            lifecycle_evidence::note_stopped(lc, &out_dir, manner, None, now);
        });
        proof
    }

    /// Re-point an already-computed proof at the operation the
    /// receipt belongs to.
    pub fn finalize_proof(
        &self,
        record: &RequestRecord,
        mut proof: StopProof,
        operation_id: &str,
        current_incarnation: &str,
    ) -> StopProof {
        if proof.proving_operation_id.is_empty() {
            proof.proving_operation_id = operation_id.into();
            let _ = self.state.put_stop_proof(&record.request_id, &proof);
        }
        // Whoever observes the durable commit runs the release tail
        // `prove_stopped` / `prove_unrecorded` run: the staged
        // credential and the egress proxy ended their retention with
        // the proof, and the record advance frees the slot the
        // provable state held. Checking durable state — not this
        // call's own write — also repairs a bound proof whose earlier
        // pass died inside the tail, and keeps every grant held when
        // the write could not land: never a release without the
        // proof. The tail keys on a *bound* durable proof — the
        // `stopped` answer's commit point is a proof carrying a
        // proving operation, so an unbound durable proof whose
        // binding write just failed leaves the record provable and
        // the grants held for the binding retry (contract §4).
        if let Some(proof) = self
            .state
            .stop_proof(&record.request_id)
            .ok()
            .flatten()
            .filter(|p| !p.proving_operation_id.is_empty())
        {
            self.repair_lifecycle_from_stop_proof(record, &proof, current_incarnation);
            self.release_credential(record);
            self.release_egress_proxy(record);
            if record.is_live() || record.state == "prepared" {
                let mut advanced = record.clone();
                advanced.state = "stopped".into();
                let _ = self.state.put_request(&advanced);
            }
        }
        proof
    }

    /// Remove a torn prepare: the atomic staging commit survived but
    /// the binding record did not. The staged set is this request's
    /// own in-flight input — never a foreign one — so re-staging is
    /// the repair, not a reset.
    pub fn clear_torn_prepare(&self, request_id: &str) {
        let dir = self.state.request_path(request_id);
        let prepared = dir.join("prepared");
        if prepared.is_dir() {
            let _ = std::fs::remove_dir_all(&prepared);
        }
        // A fresh prepared set invalidates the staged credential too:
        // it was delivered bound to the launch identity being replaced,
        // so it never rides into a launch under a different digest —
        // delivery re-stages under the new prepared set.
        let _ = std::fs::remove_file(dir.join("runtime-auth"));
    }

    // -----------------------------------------------------------------
    // collect
    // -----------------------------------------------------------------

    /// Gather the bounded output set: the whitelisted out-dir members,
    /// a validated `handoff.json` for producing roles, and the
    /// produced object bundle it names. Everything is read,
    /// validated, and digested before the durable collection record
    /// commits.
    pub fn collect(&self, record: &RequestRecord) -> CollectOutcome {
        match self.ensure_collection(record) {
            Ok(collection) => self.attach_bodies(record, &collection),
            Err(outcome) => outcome,
        }
    }

    /// The durable collection record — gathered, validated, and
    /// committed on first use, replayed from durable state after. The
    /// chunked collect path (#650) binds its declared manifest to this
    /// record: the record exists whether or not the inline receipt
    /// could carry the bodies.
    fn ensure_collection(
        &self,
        record: &RequestRecord,
    ) -> Result<CollectionRecord, CollectOutcome> {
        if let Ok(Some(existing)) = self.state.collection(&record.request_id) {
            return Ok(existing);
        }
        // A prior gather's over-bound refusal reclaimed `out/` to
        // hold the storage bound — the tombstone preserves the
        // `limit_exceeded` verdict so a replayed collect or a
        // chunked-pull `declare` never mis-reads the stripped tree
        // as `collection_incomplete` over a produced-but-
        // undeliverable output (#650).
        let dir = self.request_dir(record);
        if dir.join(COLLECTION_OVER_BOUND).exists() {
            return Err(CollectOutcome::Incomplete {
                code: "limit_exceeded",
                detail: "collection reclaimed over the output bound".into(),
            });
        }
        if record.task_kind == "verify" {
            self.ensure_collection_verify(record)
        } else {
            self.gather_collection(record)
        }
    }

    /// Persist the over-bound verdict as the request's
    /// `collection-over-bound` marker *before* the over-limit bodies
    /// are reclaimed (#670): the marker lands first so a write
    /// failure leaves `out/` in place and the next gather re-derives
    /// the same refusal — reclaim follows only a durable marker, so a
    /// permanent verdict can never degrade into
    /// `collection_incomplete`. The marker carries bounded diagnostic
    /// identity — request/invocation ids, the over-bound member, the
    /// measured size against the applied bound — plus, where the
    /// handoff manifest was parsed, the *worker-claimed* commits
    /// (labeled `claimed_*`, never presented as verified artifact
    /// identity). Returns the refusal detail for the `Incomplete`
    /// outcome either way: the verdict is returned this pass even
    /// when persisting the marker failed.
    fn refuse_collection_over_bound(
        &self,
        record: &RequestRecord,
        member: &str,
        member_bytes: u64,
        remaining_bound: u64,
        output_bound: u64,
        claimed_commits: Option<(&str, &str)>,
    ) -> String {
        let detail = format!(
            "{member} is {member_bytes} bytes; {remaining_bound} remain inside the output bound"
        );
        let dir = self.request_dir(record);
        let mut marker = serde_json::json!({
            "format_version": "taisan.executor.collection-over-bound/1",
            "request_id": record.request_id,
            "invocation_id": record.invocation_id,
            "member": member,
            "member_bytes": member_bytes,
            "remaining_bound_bytes": remaining_bound,
            "output_bound_bytes": output_bound,
            "detail": detail,
        });
        if let Some((base, produced)) = claimed_commits {
            marker["claimed_base_commit"] = serde_json::json!(base);
            marker["claimed_produced_commit"] = serde_json::json!(produced);
        }
        // The bodies are reclaimed only once the verdict is durable:
        // a lost marker with `out/` intact re-derives the identical
        // refusal on the next gather; a lost marker with `out/` gone
        // would misread stripped members as a transient incompleteness.
        if write_atomic(
            &dir.join(COLLECTION_OVER_BOUND),
            marker.to_string().as_bytes(),
        )
        .is_ok()
        {
            let _ = std::fs::remove_dir_all(dir.join("out"));
        }
        detail
    }

    /// The worker-task gather half of `ensure_collection`: read and
    /// validate the whitelisted members plus the produced object
    /// bundle, then commit the sealed record.
    fn gather_collection(
        &self,
        record: &RequestRecord,
    ) -> Result<CollectionRecord, CollectOutcome> {
        if self
            .state
            .stop_proof(&record.request_id)
            .ok()
            .flatten()
            .is_none()
        {
            return Err(CollectOutcome::Invalid {
                code: "collection_incomplete",
                detail: "no durable stop proof authorizes collection".into(),
            });
        }
        let dir = self.request_dir(record);
        let out_dir = dir.join("out");
        // Produced output shares `max_state_bytes` with the staged
        // inputs still on disk — the endpoint storage bound covers
        // both halves of a request's retained state (bounded_storage).
        let staged = staged_bytes(&dir.join("prepared"));
        let output_bound = record
            .limits
            .max_output_bytes
            .min(self.max_state_bytes.saturating_sub(staged));
        let mut collected = 0u64;
        let mut items: Vec<(CollectionItemRecord, Vec<u8>)> = Vec::new();

        let mut item = |name: &str, required: bool, source: &str| -> Result<bool, CollectOutcome> {
            let path = out_dir.join(name);
            match read_bounded_file(&path, output_bound.saturating_sub(collected)) {
                Ok(bytes) => {
                    collected += bytes.len() as u64;
                    items.push((
                        CollectionItemRecord {
                            item_id: name.to_string(),
                            bytes: bytes.len() as u64,
                            content_digest: item_content_digest(&bytes),
                            source: source.to_string(),
                        },
                        bytes,
                    ));
                    Ok(true)
                }
                Err(ReadFailure::Missing) => {
                    if required {
                        Err(CollectOutcome::Incomplete {
                            code: "collection_incomplete",
                            detail: format!("required member {name} is absent"),
                        })
                    } else {
                        Ok(false)
                    }
                }
                // An over-bound member is refused before its body is
                // buffered — and the over-limit bodies are reclaimed
                // so the storage bound holds on disk, not only on the
                // wire. The tombstone keeps the verdict durable for
                // every later collect or declare replay — and lands
                // before the reclaim, so a lost marker can never turn
                // a permanent refusal into `collection_incomplete`
                // (#670).
                Err(ReadFailure::OverBound { bytes, bound }) => {
                    let detail = self.refuse_collection_over_bound(
                        record,
                        name,
                        bytes,
                        bound,
                        output_bound,
                        None,
                    );
                    Err(CollectOutcome::Incomplete {
                        code: "limit_exceeded",
                        detail,
                    })
                }
                // out/ is Worker-writable: a member that exists but is
                // not a plain file — a symlink at a host path, a FIFO,
                // a device — invalidates the collection rather than
                // being followed or blocking the service lock.
                Err(ReadFailure::NotRegular(detail)) => Err(CollectOutcome::Invalid {
                    code: "collection_invalid",
                    detail: format!("{name}: {detail}"),
                }),
                Err(ReadFailure::Io(e)) => Err(CollectOutcome::Unknown {
                    code: "unavailable",
                    detail: format!("{name}: {e}"),
                }),
            }
        };

        // `report.json` is the one unconditionally required member;
        // the remaining whitelist members are collected when present.
        match item("report.json", true, "out/report.json") {
            Ok(_) => {}
            Err(outcome) => return Err(outcome),
        }
        for name in &OUT_WHITELIST[1..] {
            match item(name, false, &format!("out/{name}")) {
                Ok(_) => {}
                Err(outcome) => return Err(outcome),
            }
        }

        // A producing Invocation's manifest: strict parse plus the
        // request/Invocation identity check — a foreign or stale
        // manifest invalidates the collection.
        // The gated whitelist pass already read any `handoff.json` —
        // reusing those bytes never re-opens a Worker-controlled path.
        let handoff_bytes = items
            .iter()
            .find(|(i, _)| i.item_id == "handoff.json")
            .map(|(_, bytes)| bytes.clone());
        if let Some(bytes) = &handoff_bytes {
            let manifest = match RemoteHandoffV1::parse(bytes, record.limits.max_item_count) {
                Ok(m) => m,
                Err(e) => {
                    return Err(CollectOutcome::Invalid {
                        code: "collection_invalid",
                        detail: format!("handoff manifest refused: {e}"),
                    });
                }
            };
            let violations =
                manifest.identity_violations(&record.request_id, &record.invocation_id);
            if !violations.is_empty() {
                return Err(CollectOutcome::Invalid {
                    code: "collection_invalid",
                    detail: violations.join("; "),
                });
            }
            // The produced object closure travels as one git bundle —
            // real object transport, never a ref claim. Its read is
            // bounded by what remains of the output budget too.
            match self.bundle_objects(record, &manifest, output_bound.saturating_sub(collected)) {
                Ok(bundle) => {
                    items.push((
                        CollectionItemRecord {
                            item_id: OBJECTS_ITEM.into(),
                            bytes: bundle.len() as u64,
                            content_digest: item_content_digest(&bundle),
                            source: format!(
                                "git:{}..{}",
                                manifest.base_commit, manifest.produced_commit
                            ),
                        },
                        bundle,
                    ));
                }
                Err(BundleFailure::OverBound { bytes, bound }) => {
                    let detail = self.refuse_collection_over_bound(
                        record,
                        OBJECTS_ITEM,
                        bytes,
                        bound,
                        output_bound,
                        // The manifest passed identity binding, but its
                        // commits are still the worker's claim — the
                        // artifact custody verdict never ran — so the
                        // tombstone records them under `claimed_*`,
                        // never as verified identity (#670).
                        Some((&manifest.base_commit, &manifest.produced_commit)),
                    );
                    return Err(CollectOutcome::Incomplete {
                        code: "limit_exceeded",
                        detail,
                    });
                }
                Err(BundleFailure::Failed(detail)) => {
                    return Err(CollectOutcome::Invalid {
                        code: "collection_invalid",
                        detail,
                    });
                }
            }
        }

        let mut entries: Vec<CollectionEntry> = items
            .iter()
            .map(|(i, _)| CollectionEntry {
                item_id: i.item_id.clone(),
                bytes: i.bytes,
                content_digest: i.content_digest.clone(),
                source: i.source.clone(),
            })
            .collect();
        entries.sort_by(|a, b| a.item_id.cmp(&b.item_id));
        let digest = match collection_digest(&entries) {
            Ok(d) => d,
            Err(e) => {
                return Err(CollectOutcome::Unknown {
                    code: "unavailable",
                    detail: format!("collection digest: {e}"),
                });
            }
        };
        let collection = CollectionRecord {
            collection_id: workloop_core::executor::derived_collection_id(&record.request_id),
            collection_digest: digest,
            items: items.iter().map(|(i, _)| i.clone()).collect(),
            collected_at_unix_seconds: Self::now_seconds(),
        };
        // Persist the bundle body under the request dir so the durable
        // record alone retains it until acknowledgement.
        if let Some((_, bundle)) = items.iter().find(|(i, _)| i.item_id == OBJECTS_ITEM)
            && let Err(e) = write_atomic(&dir.join(OBJECTS_ITEM), bundle)
        {
            return Err(CollectOutcome::Unknown {
                code: "unavailable",
                detail: format!("object bundle: {e}"),
            });
        }
        // The settle-path checkpoint flush is the lane's own write into
        // the durable collection — stamp it under the request dir (lane
        // state, never Worker-writable) so an adopting provenance
        // consumer proves the flush `own` rather than failing closed
        // `unverifiable` into the hold the stamp exists to prevent.
        // A replayed collect re-stamps the same subject and digest.
        if let Some((_, checkpoint)) = items.iter().find(|(i, _)| i.item_id == "checkpoint.json") {
            let request_bytes = match std::fs::read(self.prepared_request(record)) {
                Ok(bytes) => bytes,
                Err(e) => {
                    return Err(CollectOutcome::Unknown {
                        code: "unavailable",
                        detail: format!("staged request body: {e}"),
                    });
                }
            };
            let request: WorkerRequestV2 = match serde_json::from_slice(&request_bytes) {
                Ok(request) => request,
                Err(e) => {
                    return Err(CollectOutcome::Invalid {
                        code: "collection_invalid",
                        detail: format!("staged request body refused: {e}"),
                    });
                }
            };
            if request.invocation_id != record.invocation_id {
                return Err(CollectOutcome::Invalid {
                    code: "collection_invalid",
                    detail: "staged request body names a foreign Invocation".into(),
                });
            }
            let stamp_dir = dir.join(self_effect::SELF_EFFECT_DIR);
            let stamp_authority = match self_effect::load_or_create_authority(self.state.root()) {
                Ok(authority) => authority,
                Err(e) => {
                    return Err(CollectOutcome::Unknown {
                        code: "unavailable",
                        detail: format!("self-effect authority: {e}"),
                    });
                }
            };
            if let Err(e) = self_effect::stamp_checkpoint(
                &stamp_dir,
                &stamp_authority,
                &ExecutionId(request.execution_id.clone()),
                &InvocationId(request.invocation_id.clone()),
                &record.invocation_id,
                checkpoint,
            ) {
                return Err(CollectOutcome::Unknown {
                    code: "unavailable",
                    detail: format!("self-effect stamp: {e}"),
                });
            }
        }
        if let Err(e) = self.state.put_collection(&record.request_id, &collection) {
            return Err(CollectOutcome::Unknown {
                code: "unavailable",
                detail: format!("collection record: {e}"),
            });
        }
        Ok(collection)
    }

    /// Gather the verification evidence a `verify-task/1` run leaves
    /// (`#383`): `verification.json` required, `verification.log`
    /// optional — no `report.json`, no `handoff.json`, no produced
    /// object bundle; the verifier's output is the whole collection.
    /// The evidence parses under its own self-digests, then binds
    /// back to the staged task: identity, artifact, produced commit,
    /// command set, and the declared environment fields must all
    /// agree — a foreign or tampered evidence body invalidates the
    /// collection, never downgrades.
    fn ensure_collection_verify(
        &self,
        record: &RequestRecord,
    ) -> Result<CollectionRecord, CollectOutcome> {
        if self
            .state
            .stop_proof(&record.request_id)
            .ok()
            .flatten()
            .is_none()
        {
            return Err(CollectOutcome::Invalid {
                code: "collection_incomplete",
                detail: "no durable stop proof authorizes collection".into(),
            });
        }
        let dir = self.request_dir(record);
        let out_dir = dir.join("out");
        let staged = staged_bytes(&dir.join("prepared"));
        let output_bound = record
            .limits
            .max_output_bytes
            .min(self.max_state_bytes.saturating_sub(staged));
        let mut collected = 0u64;
        let mut items: Vec<(CollectionItemRecord, Vec<u8>)> = Vec::new();
        for name in ["verification.json", "verification.log"] {
            let path = out_dir.join(name);
            match read_bounded_file(&path, output_bound.saturating_sub(collected)) {
                Ok(bytes) => {
                    collected += bytes.len() as u64;
                    items.push((
                        CollectionItemRecord {
                            item_id: name.to_string(),
                            bytes: bytes.len() as u64,
                            content_digest: item_content_digest(&bytes),
                            source: format!("out/{name}"),
                        },
                        bytes,
                    ));
                }
                Err(ReadFailure::Missing) => {
                    if name == "verification.json" {
                        return Err(CollectOutcome::Incomplete {
                            code: "collection_incomplete",
                            detail: "required member verification.json is absent".into(),
                        });
                    }
                }
                Err(ReadFailure::OverBound { bytes, bound }) => {
                    let detail = self.refuse_collection_over_bound(
                        record,
                        name,
                        bytes,
                        bound,
                        output_bound,
                        None,
                    );
                    return Err(CollectOutcome::Incomplete {
                        code: "limit_exceeded",
                        detail,
                    });
                }
                Err(ReadFailure::NotRegular(detail)) => {
                    return Err(CollectOutcome::Invalid {
                        code: "collection_invalid",
                        detail: format!("{name}: {detail}"),
                    });
                }
                Err(ReadFailure::Io(e)) => {
                    return Err(CollectOutcome::Unknown {
                        code: "unavailable",
                        detail: format!("{name}: {e}"),
                    });
                }
            }
        }

        // The evidence binds back to the staged task: identity,
        // artifact, produced commit, and the command-set digest it
        // claims must all agree with the sealed request — a body that
        // answers a different task is invalid, never evidence.
        let body = items
            .iter()
            .find(|(i, _)| i.item_id == "verification.json")
            .map(|(_, b)| b.clone())
            .unwrap_or_default();
        let evidence =
            match workloop_core::executor::VerifyResultV1::parse(&body, MAX_VERIFY_COMMANDS as u64)
            {
                Ok(evidence) => evidence,
                Err(e) => {
                    return Err(CollectOutcome::Invalid {
                        code: "collection_invalid",
                        detail: format!("verification evidence refused: {e}"),
                    });
                }
            };
        if evidence.verification_id != record.request_id {
            return Err(CollectOutcome::Invalid {
                code: "collection_invalid",
                detail: "verification evidence names a foreign identity".into(),
            });
        }
        let task = match std::fs::read(self.prepared_request(record))
            .ok()
            .and_then(|bytes| workloop_core::executor::VerifyTaskV1::parse(&bytes).ok())
        {
            Some(task) => task,
            None => {
                return Err(CollectOutcome::Unknown {
                    code: "unavailable",
                    detail: "staged verify task unreadable".into(),
                });
            }
        };
        let declared_set = match workloop_core::executor::verify_command_set_digest(&task.argv) {
            Ok(d) => d,
            Err(e) => {
                return Err(CollectOutcome::Invalid {
                    code: "collection_invalid",
                    detail: format!("verify task command set digest: {e}"),
                });
            }
        };
        let mut mismatches = Vec::new();
        if evidence.artifact_id != task.artifact_id {
            mismatches.push("artifact_id");
        }
        if evidence.produced_commit != task.produced_commit {
            mismatches.push("produced_commit");
        }
        if evidence.command_set_digest != declared_set {
            mismatches.push("command_set_digest");
        }
        if evidence.environment.profile_id != task.environment.profile_id {
            mismatches.push("environment.profile_id");
        }
        if evidence.environment.egress_hosts != task.environment.egress_hosts {
            mismatches.push("environment.egress_hosts");
        }
        // #672: the reported writable declaration must equal the
        // task's sealed set — an environment report that echoes a
        // different (or empty) set cannot stand for the environment
        // the launch applied.
        if evidence.environment.writable_paths != task.environment.writable_paths {
            mismatches.push("environment.writable_paths");
        }
        // The resolved dependency mounts the launch bound are durable
        // in the sandbox spec the verifier consumed; the reported set
        // must equal it exactly — a verifier that cannot see the
        // member (a pre-#672 binary) reports an empty set, which
        // mismatches a launch that bound mounts.
        let spec_path = self
            .request_dir(record)
            .join("scratch")
            .join("verify-sandbox.json");
        let expected_deps = match std::fs::symlink_metadata(&spec_path) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            _ => match crate::verify_run::SandboxSpec::read(&spec_path) {
                Ok(spec) => spec.dependency_mounts,
                Err(reason) => {
                    return Err(CollectOutcome::Unknown {
                        code: "unavailable",
                        detail: format!("verify sandbox spec unreadable: {reason}"),
                    });
                }
            },
        };
        if evidence.environment.dependency_mounts != expected_deps {
            mismatches.push("environment.dependency_mounts");
        }
        if !mismatches.is_empty() {
            return Err(CollectOutcome::Invalid {
                code: "collection_invalid",
                detail: format!(
                    "verification evidence disagrees with the sealed task: {}",
                    mismatches.join(", ")
                ),
            });
        }

        let mut entries: Vec<CollectionEntry> = items
            .iter()
            .map(|(i, _)| CollectionEntry {
                item_id: i.item_id.clone(),
                bytes: i.bytes,
                content_digest: i.content_digest.clone(),
                source: i.source.clone(),
            })
            .collect();
        entries.sort_by(|a, b| a.item_id.cmp(&b.item_id));
        let digest = match collection_digest(&entries) {
            Ok(d) => d,
            Err(e) => {
                return Err(CollectOutcome::Unknown {
                    code: "unavailable",
                    detail: format!("collection digest: {e}"),
                });
            }
        };
        let collection = CollectionRecord {
            collection_id: workloop_core::executor::derived_collection_id(&record.request_id),
            collection_digest: digest,
            items: items.iter().map(|(i, _)| i.clone()).collect(),
            collected_at_unix_seconds: Self::now_seconds(),
        };
        if let Err(e) = self.state.put_collection(&record.request_id, &collection) {
            return Err(CollectOutcome::Unknown {
                code: "unavailable",
                detail: format!("collection record: {e}"),
            });
        }
        Ok(collection)
    }

    /// Attach retained bodies to the durable collection for inline
    /// delivery — bounded by the inline budget so the receipt stays
    /// inside its class bound.
    fn attach_bodies(
        &self,
        record: &RequestRecord,
        collection: &CollectionRecord,
    ) -> CollectOutcome {
        let dir = self.request_dir(record);
        let mut with_bodies = Vec::new();
        let mut total = 0u64;
        for item in &collection.items {
            let path = if item.item_id == OBJECTS_ITEM {
                dir.join(OBJECTS_ITEM)
            } else {
                dir.join(&item.source)
            };
            // Retained bodies are read under the same inline bound —
            // an over-budget body is refused before it is buffered.
            match read_bounded_file(&path, INLINE_COLLECT_BUDGET.saturating_sub(total)) {
                Ok(body) => {
                    if item.item_id == "checkpoint.json"
                        && let Err(outcome) = self.checkpoint_flush_gate(record, &dir, &body)
                    {
                        return outcome;
                    }
                    total += body.len() as u64;
                    with_bodies.push((item.clone(), body));
                }
                Err(ReadFailure::OverBound { .. }) => {
                    return CollectOutcome::Incomplete {
                        code: "limit_exceeded",
                        detail: format!(
                            "collection bodies exceed the {INLINE_COLLECT_BUDGET}-byte \
                             inline delivery bound; the chunked transfer path serves them"
                        ),
                    };
                }
                Err(e) => {
                    return CollectOutcome::Unknown {
                        code: "unavailable",
                        detail: format!(
                            "retained body {} unreadable: {}",
                            item.item_id,
                            read_failure_detail(e)
                        ),
                    };
                }
            }
        }
        CollectOutcome::Collected {
            collection_id: collection.collection_id.clone(),
            collection_digest: collection.collection_digest.clone(),
            items: with_bodies,
        }
    }

    /// The §6 manifest the endpoint declares over a durable
    /// collection — the sender half of the collect-direction transfer
    /// (#650). Item ids are the durable record's own file-named
    /// vocabulary; `path` names the body under the transfer root.
    fn collection_manifest(
        &self,
        record: &RequestRecord,
        collection: &CollectionRecord,
    ) -> Result<ExecutorTransferV1, CollectOutcome> {
        let items: Vec<TransferItemV1> = collection
            .items
            .iter()
            .map(|item| TransferItemV1 {
                item_id: item.item_id.clone(),
                path: item.item_id.clone(),
                bytes: item.bytes,
                digest: item.content_digest.clone(),
            })
            .collect();
        ExecutorTransferV1::declared(
            workloop_core::executor::output_transfer_id(&record.request_id),
            &collection.collection_id,
            COLLECT_CHUNK_BYTES,
            items,
        )
        .map_err(|e| CollectOutcome::Unknown {
            code: "unavailable",
            detail: format!("collection manifest: {e}"),
        })
    }

    /// `collect` `transfer.phase = "declare"` (#650): ensure the
    /// durable collection — the same gather a bare `collect` runs,
    /// without inline assembly — then declare the manifest its
    /// retained bodies serve under. The checkpoint flush gate runs
    /// here because it is a collection-level authorization, and once
    /// more at serve time for the checkpoint item itself.
    pub fn collect_declare(&self, record: &RequestRecord) -> CollectTransferOutcome {
        let collection = match self.ensure_collection(record) {
            Ok(collection) => collection,
            Err(outcome) => return outcome.into(),
        };
        let dir = self.request_dir(record);
        if let Some(item) = collection
            .items
            .iter()
            .find(|i| i.item_id == "checkpoint.json")
        {
            match read_bounded_file(&dir.join(&item.source), item.bytes) {
                Ok(body) => {
                    if let Err(outcome) = self.checkpoint_flush_gate(record, &dir, &body) {
                        return outcome.into();
                    }
                }
                Err(e) => {
                    return CollectTransferOutcome::Unknown {
                        code: "unavailable",
                        detail: format!(
                            "retained body checkpoint.json unreadable: {}",
                            read_failure_detail(e)
                        ),
                    };
                }
            }
        }
        match self.collection_manifest(record, &collection) {
            Ok(manifest) => CollectTransferOutcome::Declared { manifest },
            Err(outcome) => outcome.into(),
        }
    }

    /// `collect` `transfer.phase = "chunk"` (#650): serve the bounded
    /// slice the pull request names. Every coordinate is checked
    /// against the manifest the endpoint re-derives from the durable
    /// record — a foreign transfer or collection is `conflicting_
    /// replay`, an undeclared item or out-of-range slice is
    /// `collection_invalid`. A checkpoint slice re-runs the flush
    /// gate on the recorded whole before any byte of it is served.
    pub fn collect_serve_chunk(
        &self,
        record: &RequestRecord,
        request: &CollectChunkRequest,
    ) -> CollectTransferOutcome {
        let collection = match self.state.collection(&record.request_id) {
            Ok(Some(collection)) => collection,
            Ok(None) => {
                return CollectTransferOutcome::Incomplete {
                    code: "collection_incomplete",
                    detail: "no durable collection record exists to serve".into(),
                };
            }
            Err(e) => {
                return CollectTransferOutcome::Unknown {
                    code: "unavailable",
                    detail: format!("collection record unreadable: {e}"),
                };
            }
        };
        let manifest = match self.collection_manifest(record, &collection) {
            Ok(manifest) => manifest,
            Err(outcome) => return outcome.into(),
        };
        if request.transfer_id != manifest.transfer_id
            || request.collection_id != manifest.collection_id
        {
            return CollectTransferOutcome::Invalid {
                code: "conflicting_replay",
                detail: "chunk names a foreign transfer or collection".into(),
            };
        }
        let Some(declared) = manifest.item(&request.item_id) else {
            return CollectTransferOutcome::Invalid {
                code: "collection_invalid",
                detail: format!("chunk names undeclared item {:?}", request.item_id),
            };
        };
        if request.bytes == 0 || request.bytes > manifest.chunk_size {
            return CollectTransferOutcome::Invalid {
                code: "collection_invalid",
                detail: format!(
                    "chunk of {} bytes outside 1..={}",
                    request.bytes, manifest.chunk_size
                ),
            };
        }
        let Some(end) = request.offset.checked_add(request.bytes) else {
            return CollectTransferOutcome::Invalid {
                code: "collection_invalid",
                detail: "chunk range overflows".into(),
            };
        };
        if end > declared.bytes {
            return CollectTransferOutcome::Invalid {
                code: "collection_invalid",
                detail: format!(
                    "chunk {}+{} overruns item {:?} ({} bytes)",
                    request.offset, request.bytes, request.item_id, declared.bytes
                ),
            };
        }
        let dir = self.request_dir(record);
        let source = collection
            .items
            .iter()
            .find(|i| i.item_id == request.item_id)
            .map(|i| i.source.clone())
            .unwrap_or_else(|| request.item_id.clone());
        let path = if request.item_id == OBJECTS_ITEM {
            dir.join(OBJECTS_ITEM)
        } else {
            dir.join(&source)
        };
        let slice = if request.item_id == "checkpoint.json" {
            // The gate classifies the recorded whole — read it under
            // its declared bound, gate, then serve the slice from the
            // gated bytes.
            match read_bounded_file(&path, declared.bytes) {
                Ok(body) => {
                    if let Err(outcome) = self.checkpoint_flush_gate(record, &dir, &body) {
                        return outcome.into();
                    }
                    body[request.offset as usize..end as usize].to_vec()
                }
                Err(e) => {
                    return CollectTransferOutcome::Unknown {
                        code: "unavailable",
                        detail: format!(
                            "retained body {} unreadable: {}",
                            request.item_id,
                            read_failure_detail(e)
                        ),
                    };
                }
            }
        } else {
            match read_item_slice(&path, request.offset, request.bytes) {
                Ok(slice) => slice,
                Err(e) => {
                    return CollectTransferOutcome::Unknown {
                        code: "unavailable",
                        detail: format!(
                            "retained body {} unreadable: {}",
                            request.item_id,
                            read_failure_detail(e)
                        ),
                    };
                }
            }
        };
        CollectTransferOutcome::Chunk {
            chunk: ExecutorChunkV1::new(
                manifest.transfer_id.clone(),
                manifest.collection_id.clone(),
                request.item_id.clone(),
                request.offset,
                &slice,
            ),
            body: slice,
        }
    }

    /// `collect` `transfer.phase = "finalize"` (#650): the manifest
    /// the coordinator reports must re-derive byte-identically from
    /// the durable record — anything else is `conflicting_replay`,
    /// never a seal over a different declared set.
    pub fn collect_finalize(
        &self,
        record: &RequestRecord,
        manifest: &ExecutorTransferV1,
    ) -> CollectTransferOutcome {
        let collection = match self.state.collection(&record.request_id) {
            Ok(Some(collection)) => collection,
            Ok(None) => {
                return CollectTransferOutcome::Incomplete {
                    code: "collection_incomplete",
                    detail: "no durable collection record exists to seal".into(),
                };
            }
            Err(e) => {
                return CollectTransferOutcome::Unknown {
                    code: "unavailable",
                    detail: format!("collection record unreadable: {e}"),
                };
            }
        };
        let local = match self.collection_manifest(record, &collection) {
            Ok(manifest) => manifest,
            Err(outcome) => return outcome.into(),
        };
        let mismatch = || CollectTransferOutcome::Invalid {
            code: "conflicting_replay",
            detail: "finalize names a manifest the durable collection does not re-derive".into(),
        };
        let Ok(local_canonical) = local.to_canonical_bytes() else {
            return CollectTransferOutcome::Unknown {
                code: "unavailable",
                detail: "collection manifest does not canonicalize".into(),
            };
        };
        match manifest.to_canonical_bytes() {
            Ok(offered) if offered == local_canonical => CollectTransferOutcome::Finalized {
                collection_id: collection.collection_id.clone(),
                collection_digest: collection.collection_digest.clone(),
                items: collection.items.clone(),
            },
            Ok(_) => mismatch(),
            Err(e) => CollectTransferOutcome::Invalid {
                code: "collection_invalid",
                detail: format!("offered manifest does not canonicalize: {e}"),
            },
        }
    }

    /// Serve-time adoption gate for the checkpoint flush: the retained
    /// body is classified against the lane's self-effect stamp. Only an
    /// `own` classification serves the checkpoint — a missing, corrupt,
    /// or non-binding stamp fails closed `collection_invalid`, the hold
    /// the stamp exists to prevent, rather than serving unverifiable
    /// bytes under the recorded digest.
    fn checkpoint_flush_gate(
        &self,
        record: &RequestRecord,
        dir: &Path,
        body: &[u8],
    ) -> Result<(), CollectOutcome> {
        let stamp_dir = dir.join(self_effect::SELF_EFFECT_DIR);
        let subject = format!("checkpoint:{}", record.invocation_id);
        // A stamp directory only ever exists where collect wrote one —
        // a legacy record predating stamps has none. The endpoint's key
        // lives at the state root, shared by every request's stamps;
        // when either is absent the placeholder authority the stamp
        // can never verify against keeps the outcome fail-closed.
        let (authority, stamp) = if stamp_dir.is_dir() {
            let authority = self_effect::load_authority(self.state.root())
                .map_err(|e| CollectOutcome::Unknown {
                    code: "unavailable",
                    detail: format!("self-effect authority: {e}"),
                })?
                .unwrap_or_else(self_effect::placeholder_authority);
            let stamp = self_effect::read_stamp(&stamp_dir, &subject).map_err(|e| {
                CollectOutcome::Invalid {
                    code: "collection_invalid",
                    detail: format!("checkpoint flush stamp refused: {e}"),
                }
            })?;
            (authority, stamp)
        } else {
            (self_effect::placeholder_authority(), None)
        };
        let request_bytes =
            std::fs::read(self.prepared_request(record)).map_err(|e| CollectOutcome::Unknown {
                code: "unavailable",
                detail: format!("staged request body: {e}"),
            })?;
        let request: WorkerRequestV2 =
            serde_json::from_slice(&request_bytes).map_err(|e| CollectOutcome::Invalid {
                code: "collection_invalid",
                detail: format!("staged request body refused: {e}"),
            })?;
        if request.invocation_id != record.invocation_id {
            return Err(CollectOutcome::Invalid {
                code: "collection_invalid",
                detail: "staged request body names a foreign Invocation".into(),
            });
        }
        let installation = HostInstanceId::trusted(record.installation_id.clone());
        let execution_id = ExecutionId(request.execution_id.clone());
        let invocation_id = InvocationId(request.invocation_id.clone());
        let classified = classify_mutation(
            &ClassificationContext {
                installation: &installation,
                execution_id: &execution_id,
                invocation_id: &invocation_id,
                self_effects: &authority,
                lane_runs: &[],
            },
            &ObservedMutation {
                subject: subject.clone(),
                effect_digest: checkpoint_effect_digest(body),
                self_effect: stamp,
                authenticated_writer: None,
                assertions: WriterAssertions::default(),
            },
        );
        if classified.class != EffectClass::Own {
            return Err(CollectOutcome::Invalid {
                code: "collection_invalid",
                detail: format!("checkpoint flush is unverifiable: {}", classified.reason),
            });
        }
        Ok(())
    }

    /// `git bundle create` of the managed work branch — the produced
    /// object closure as real git transport, with the full history
    /// `remote_custody`'s canonical assembly ships. The bundle body
    /// is Worker-influenced, so its read honors `bound` like every
    /// other output member.
    fn bundle_objects(
        &self,
        record: &RequestRecord,
        manifest: &RemoteHandoffV1,
        bound: u64,
    ) -> Result<Vec<u8>, BundleFailure> {
        let dir = self.request_dir(record);
        let workspace = dir.join("workspace");
        let bundle = dir.join("objects.bundle.tmp");
        // The managed work branch bundles with its full history — the
        // same shape `remote_custody::assemble_collection` produces.
        // A thin `base..produced` bundle would pin `base` as a
        // prerequisite the coordinator's quarantine repo may not
        // hold: `bundle verify` and the ancestry check would both
        // refuse a complete collection. The branch ref's name is what
        // `list-heads` records for the produced tip.
        let spec = format!("work/{}", sanitize_branch_component(&record.work_id));
        // The bundle tip must be the commit the manifest declared —
        // a Worker claiming a produced commit it did not leave on
        // the managed branch is refused here, not at quarantine.
        match run_git_out(&["rev-parse", "--verify", &spec], &workspace) {
            Ok(tip) if tip == manifest.produced_commit => {}
            Ok(_) => {
                return Err(BundleFailure::Failed(
                    "managed branch tip is not the declared produced commit".into(),
                ));
            }
            Err(e) => return Err(BundleFailure::Failed(e)),
        }
        let argv = vec![
            "git".to_string(),
            "-C".to_string(),
            workspace.to_string_lossy().into_owned(),
            "bundle".to_string(),
            "create".to_string(),
            bundle.to_string_lossy().into_owned(),
            spec,
        ];
        let bounds = bounded::ExchangeBounds {
            max_stdin: 0,
            max_stdout: 8192,
            max_stderr: 8192,
        };
        match bounded::exchange(&argv, &dir, &git_env(), &[], &bounds, GIT_TIMEOUT) {
            Ok(out) if out.exit_code == Some(0) => {
                let body = read_bounded_file(&bundle, bound).map_err(|e| match e {
                    ReadFailure::OverBound { bytes, bound } => {
                        BundleFailure::OverBound { bytes, bound }
                    }
                    other => BundleFailure::Failed(format!(
                        "object bundle read: {}",
                        read_failure_detail(other)
                    )),
                });
                let _ = std::fs::remove_file(&bundle);
                body
            }
            Ok(out) => Err(BundleFailure::Failed(format!(
                "object closure bundle failed (exit {:?}); the produced range is not provable",
                out.exit_code
            ))),
            Err(e) => Err(BundleFailure::Failed(format!(
                "object closure bundle: {e:?}"
            ))),
        }
    }
}

/// A state-key rendering safe for use inside identifiers.
pub(crate) fn sanitize_branch_component(s: &str) -> String {
    isolation::sanitize_key(s)
}

/// The `verify-task` submission argv elements that would translate
/// into host bind mounts — every absolute-path element that exists on
/// the host and does not cover a supervisor-owned sandbox mount,
/// exactly what `containment::extra_binds` binds for trusted argv.
/// The submission's argv is never a mount declaration (the same rule
/// the coordinator-side runner applies), so a non-empty result
/// refuses the contained launch instead of becoming binds.
fn refused_verify_command_binds(argv_set: &[Vec<String>]) -> Vec<PathBuf> {
    let mut refused = Vec::new();
    for argv in argv_set {
        for bind in containment::extra_binds(argv, None) {
            if !refused.contains(&bind) {
                refused.push(bind);
            }
        }
    }
    refused
}

/// Render the refused submission-bind paths for a launch refusal —
/// the first spelling plus the remaining count, so the recorded
/// reason stays bounded no matter how many elements the submission
/// named.
fn bind_refusal_detail(refused: &[PathBuf]) -> String {
    match refused.split_first() {
        Some((first, [])) => format!("{}", first.display()),
        Some((first, rest)) => format!("{} (+{} more)", first.display(), rest.len()),
        None => String::new(),
    }
}

/// Environment allowlist for the executor's own git invocations —
/// the same sealed rules the supervisor's workspace path uses.
fn git_env() -> workloop_core::ports::WorkerEnv {
    let mut env = bounded::selector_env();
    env.vars.push(("GIT_TERMINAL_PROMPT".into(), "0".into()));
    env.vars.push(("GIT_ALLOW_PROTOCOL".into(), "file".into()));
    env.vars.push(("GIT_CONFIG_NOSYSTEM".into(), "1".into()));
    env
}

fn run_git(args: &[&str], cwd: &Path) -> Result<(), String> {
    run_git_out(args, cwd).map(|_| ())
}

fn run_git_out(args: &[&str], cwd: &Path) -> Result<String, String> {
    let argv: Vec<String> = std::iter::once("git".to_string())
        .chain(args.iter().map(|s| s.to_string()))
        .collect();
    let bounds = bounded::ExchangeBounds {
        max_stdin: 0,
        max_stdout: 8192,
        max_stderr: 8192,
    };
    match bounded::exchange(&argv, cwd, &git_env(), &[], &bounds, GIT_TIMEOUT) {
        Ok(out) if out.exit_code == Some(0) => {
            Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
        }
        Ok(out) => Err(format!("git {:?} exited {:?}", args, out.exit_code)),
        Err(e) => Err(format!("git {:?}: {e:?}", args)),
    }
}

/// Why a bounded Worker-output read refused — each arm maps to a
/// different collection outcome.
enum ReadFailure {
    /// No member at the path.
    Missing,
    /// Exists but is not a plain file — symlink, FIFO, device.
    NotRegular(String),
    /// A regular file over the remaining bound — refused before its
    /// body was buffered.
    OverBound { bytes: u64, bound: u64 },
    /// A read fault unrelated to membership or size.
    Io(std::io::Error),
}

/// Why producing the object bundle failed — an over-bound bundle is
/// a limit refusal, everything else invalidates the collection.
enum BundleFailure {
    Failed(String),
    OverBound { bytes: u64, bound: u64 },
}

/// Render a `ReadFailure` for diagnostics.
fn read_failure_detail(e: ReadFailure) -> String {
    match e {
        ReadFailure::Missing => "absent".to_string(),
        ReadFailure::NotRegular(detail) => detail,
        ReadFailure::OverBound { bytes, bound } => {
            format!("{bytes} bytes exceed the {bound}-byte bound")
        }
        ReadFailure::Io(e) => e.to_string(),
    }
}

/// Read at most `bound` bytes of a file that must be a plain regular
/// file — `symlink_metadata` refuses symlinks, FIFOs, and devices
/// before any open can follow or block, and a body over `bound` is
/// refused before it is buffered. Applied to every Worker-controlled
/// `out/` read: a symlink at a host path would exfiltrate it into
/// the collection, a FIFO open would hang under the service lock,
/// and an unbounded body would make the declared `bounded_output`
/// capability unenforceable at read time.
fn read_bounded_file(path: &Path, bound: u64) -> Result<Vec<u8>, ReadFailure> {
    let meta = std::fs::symlink_metadata(path).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => ReadFailure::Missing,
        _ => ReadFailure::Io(e),
    })?;
    if !meta.file_type().is_file() {
        return Err(ReadFailure::NotRegular(format!(
            "{} is not a regular file",
            path.display()
        )));
    }
    if meta.len() > bound {
        return Err(ReadFailure::OverBound {
            bytes: meta.len(),
            bound,
        });
    }
    // The file may grow between metadata and open — the read itself
    // is capped, so a growing body can never force the bound.
    let file = std::fs::File::open(path).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => ReadFailure::Missing,
        _ => ReadFailure::Io(e),
    })?;
    let mut body = Vec::new();
    std::io::Read::take(file, bound.saturating_add(1))
        .read_to_end(&mut body)
        .map_err(ReadFailure::Io)?;
    if body.len() as u64 > bound {
        return Err(ReadFailure::OverBound {
            bytes: body.len() as u64,
            bound,
        });
    }
    Ok(body)
}

/// Read a bounded slice of a regular file at `offset` — the collect
/// direction's chunk read (#650). Same refusal vocabulary as
/// `read_bounded_file`; a slice that reaches past end-of-file is
/// `OverBound` against the requested range.
fn read_item_slice(path: &Path, offset: u64, bytes: u64) -> Result<Vec<u8>, ReadFailure> {
    let meta = std::fs::symlink_metadata(path).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => ReadFailure::Missing,
        _ => ReadFailure::Io(e),
    })?;
    if !meta.file_type().is_file() {
        return Err(ReadFailure::NotRegular(format!(
            "{} is not a regular file",
            path.display()
        )));
    }
    let end = offset.saturating_add(bytes);
    if end > meta.len() {
        return Err(ReadFailure::OverBound {
            bytes: meta.len(),
            bound: end,
        });
    }
    let mut file = std::fs::File::open(path).map_err(ReadFailure::Io)?;
    file.seek(SeekFrom::Start(offset))
        .map_err(ReadFailure::Io)?;
    let mut slice = vec![0u8; bytes as usize];
    file.read_exact(&mut slice).map_err(ReadFailure::Io)?;
    Ok(slice)
}

/// Total bytes this request's staged inputs still occupy under
/// `prepared/` — the input half of the per-Invocation
/// `max_state_bytes` budget that produced output must share.
fn staged_bytes(prepared: &Path) -> u64 {
    walk(prepared)
        .iter()
        .filter_map(|p| {
            p.symlink_metadata()
                .ok()
                .filter(|m| m.is_file())
                .map(|m| m.len())
        })
        .sum()
}

/// Copy a prepared tree into the workspace, verifying every path
/// stays inside the destination (no traversal, no symlinks).
fn copy_tree(src: &Path, dst: &Path) -> Result<(), String> {
    for entry in walk(src) {
        let rel = entry
            .strip_prefix(src)
            .map_err(|_| "path outside staging".to_string())?;
        let rel_str = rel.to_string_lossy();
        if !path_is_safe(&rel_str) {
            return Err(format!("unsafe workspace path {rel_str:?}"));
        }
        let meta = entry.symlink_metadata().map_err(|e| e.to_string())?;
        if meta.file_type().is_symlink() {
            return Err(format!("workspace item {rel_str:?} is a symlink"));
        }
        if meta.is_dir() {
            std::fs::create_dir_all(dst.join(rel)).map_err(|e| e.to_string())?;
        } else {
            std::fs::copy(&entry, dst.join(rel)).map_err(|e| e.to_string())?;
        }
    }
    Ok(())
}

fn walk(root: &Path) -> Vec<PathBuf> {
    fn rec(dir: &Path, out: &mut Vec<PathBuf>) {
        if let Ok(entries) = std::fs::read_dir(dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                out.push(path.clone());
                if path.is_dir() && !path.is_symlink() {
                    rec(&path, out);
                }
            }
        }
    }
    let mut out = Vec::new();
    rec(root, &mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn runner(dir: &Path) -> Runner {
        Runner::new(
            Arc::new(workloop_exec::scripted::ScriptedProcessControl::new()),
            EndpointState::open(dir.join("state")).expect("state"),
            workloop_core::worker::default_isolation_profile(),
            vec!["fixture-worker".into()],
            None,
            u64::MAX,
            0,
            0,
        )
    }

    #[test]
    fn a_past_coordinator_timestamp_cannot_extend_the_deadline() {
        // Contract §8: skew consumes budget, never extends it. A
        // challenge timestamp behind the endpoint clock measures a
        // negative offset; recorded verbatim it would inflate every
        // remaining interval — the record clamps to zero instead.
        let dir = std::env::temp_dir().join(format!("runner-test-{}", std::process::id()));
        let runner = runner(&dir);
        let now = Runner::now_ms();
        runner.record_clock_offset(now - 60_000, now);
        assert_eq!(runner.measured_clock_offset_ms(), 0);
        runner.record_clock_offset(now + 250, now);
        assert_eq!(runner.measured_clock_offset_ms(), 250);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_verify_command_plan_keeps_evidence_and_task_out_of_command_reach() {
        // The command sandbox mounts a scratch dir at /taisan/out —
        // never the evidence dir itself — and the staged request body
        // is not bound at all, so produced-tree code can neither
        // author verification.json nor read the digest recipe.
        let plan = Runner::verify_command_plan(
            Path::new("/state/req/workspace"),
            Path::new("/state/req/out/verify-env"),
            Path::new("/state/req/scratch/gitconfig"),
            None,
            None,
            vec![],
            vec![],
            vec![PathBuf::from("/opt/taisan/bin/taisan-verifier")],
            vec![],
            PathBuf::from("/state"),
        );
        assert!(plan.request.is_none());
        assert!(plan.input.is_none());
        assert!(plan.worker.is_none());
        assert_eq!(
            plan.out.as_deref(),
            Some(Path::new("/state/req/out/verify-env"))
        );
        assert!(
            matches!(plan.workspace, Some((ref p, true)) if p == Path::new("/state/req/workspace"))
        );
        let prefix = containment::bwrap_args(Path::new("/bwrap"), &plan, &[], "/workspace");
        assert_eq!(prefix.last().map(String::as_str), Some("--"));
        assert!(!prefix.iter().any(|a| a == "/state/req/out"));
        assert!(
            prefix.iter().any(|a| a == "/state/req/out/verify-env"),
            "the scratch dir is the commands' only writable mount besides the workspace"
        );
        assert!(!prefix.iter().any(|a| a.contains("request")));
        assert!(
            prefix
                .iter()
                .any(|a| a == "/opt/taisan/bin/taisan-verifier"),
            "the declared-egress relay binary is bound at the spec's spelling"
        );
    }

    #[test]
    fn a_declared_writable_path_lands_as_a_writable_bind_over_the_workspace() {
        // #677 regression pin for the w-54/e-64 report: a verify
        // task's declared writable_paths must reach the per-command
        // mount plan as writable tree binds shadowing the read-only
        // workspace — never silently dropped. Replays launch_verify's
        // assembly (check_writable_paths → materialize_mountpoints →
        // TreeBind{writable} → verify_command_plan → bwrap_args)
        // against a real git tree.
        let dir = std::env::temp_dir().join(format!("verify-writable-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let workspace = dir.join("workspace");
        std::fs::create_dir_all(workspace.join("src")).unwrap();
        std::fs::write(workspace.join("src/main.ts"), b"export {}").unwrap();
        let git = |args: &[&str]| {
            let out = std::process::Command::new("git")
                .arg("-C")
                .arg(&workspace)
                .args(args)
                .env("GIT_AUTHOR_NAME", "t")
                .env("GIT_AUTHOR_EMAIL", "t@t")
                .env("GIT_COMMITTER_NAME", "t")
                .env("GIT_COMMITTER_EMAIL", "t@t")
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };
        git(&["init", "-b", "main"]);
        git(&["add", "-A"]);
        git(&["commit", "-m", "tree"]);
        let commit = git(&["rev-parse", "HEAD"]);
        // `dist` is untracked in the produced commit — the declared
        // writable path resolves to a writable destination.
        let rels = workloop_exec::verify_mounts::check_writable_paths(
            &workspace.join(".git"),
            &commit,
            &["dist".into()],
        )
        .expect("an untracked declaration resolves");
        assert_eq!(rels, vec![PathBuf::from("dist")]);
        workloop_exec::verify_mounts::materialize_mountpoints(&workspace, &rels)
            .expect("mount point materializes");
        assert!(workspace.join("dist").is_dir());
        // The per-command writable scratch — what launch_verify binds
        // over /workspace/dist.
        let host = dir.join("out/verify-scratch-0/tree/dist");
        std::fs::create_dir_all(&host).unwrap();
        let plan = Runner::verify_command_plan(
            &workspace,
            &dir.join("out/verify-env/cmd-0"),
            &dir.join("scratch/gitconfig"),
            None,
            None,
            vec![],
            vec![],
            vec![],
            vec![containment::TreeBind {
                host: host.clone(),
                dest: Path::new(containment::SANDBOX_WORKSPACE).join("dist"),
                writable: true,
            }],
            dir.join("state"),
        );
        assert!(
            matches!(plan.workspace, Some((ref p, true)) if p == &workspace),
            "the tracked workspace itself stays read-only"
        );
        assert_eq!(containment::plan_denial(&plan), None);
        let prefix = containment::bwrap_args(
            Path::new("/bwrap"),
            &plan,
            &[],
            containment::SANDBOX_WORKSPACE,
        );
        let ws_idx = prefix
            .iter()
            .position(|a| a == containment::SANDBOX_WORKSPACE)
            .expect("workspace mount destination");
        assert_eq!(prefix[ws_idx - 2].as_str(), "--ro-bind");
        assert_eq!(
            prefix[ws_idx - 1].as_str(),
            workspace.to_string_lossy().as_ref()
        );
        let dist_idx = prefix
            .iter()
            .position(|a| a == "/workspace/dist")
            .expect("writable bind for the declared path");
        assert_eq!(prefix[dist_idx - 2].as_str(), "--bind");
        assert_eq!(
            prefix[dist_idx - 1].as_str(),
            host.to_string_lossy().as_ref()
        );
        assert!(
            dist_idx > ws_idx,
            "the writable bind renders after the workspace mount it shadows"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_submission_argv_host_path_refuses_the_verify_launch() {
        // The submission's argv is never a mount declaration: an
        // absolute-path element naming an existing host file — the
        // endpoint credential spelling, or content beneath the
        // tmpfs-masked state root — would otherwise bind into the
        // command sandbox and exfiltrate through the output tail.
        // The refused set is exactly the elements that would have
        // become binds, so the launch fails closed before any spawn.
        let dir = std::env::temp_dir().join(format!("verify-bind-refusal-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let credential = dir.join("endpoint.cred");
        std::fs::write(&credential, b"secret").unwrap();
        let refused = refused_verify_command_binds(&[
            vec!["cat".into(), credential.to_string_lossy().into_owned()],
            vec!["sh".into(), "-c".into(), "true".into()],
        ]);
        assert_eq!(refused, vec![credential.clone()]);
        assert!(bind_refusal_detail(&refused).contains("endpoint.cred"));
        // Bare command names, host-absent absolute spellings (sandbox
        // paths like /workspace never exist on the host), and elements
        // covering supervisor-owned mounts produce no bind and no
        // refusal — they fail honestly inside the sandbox.
        assert!(refused_verify_command_binds(&[vec!["cargo".into(), "test".into()]]).is_empty());
        assert!(
            refused_verify_command_binds(&[vec![
                "/workspace/check.sh".into(),
                "/taisan/out/report".into()
            ]])
            .is_empty()
        );
        assert!(refused_verify_command_binds(&[vec!["/tmp".into(), "/".into()]]).is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_inline_budget_always_fits_the_receipt_bound() {
        // A full-budget collection base64-encodes to ~4/3 raw plus
        // the envelope reserve — the receipt must fit its class bound
        // or the ledger stores a degraded receipt that poisons replay.
        let encoded = INLINE_COLLECT_BUDGET.div_ceil(3) * 4;
        assert!(encoded + INLINE_RECEIPT_RESERVE <= MAX_RECEIPT_BYTES);
    }

    /// A `started` record with its staged credential still mounted —
    /// the shape a prove pass leaves when its own proof write failed.
    fn live_record(dir_state: &EndpointState, request_id: &str) -> RequestRecord {
        let record = RequestRecord {
            installation_id: "inst".into(),
            endpoint_id: "ep".into(),
            endpoint_identity_digest: "e".repeat(64),
            bound_incarnation_id: "inc-dead".into(),
            request_id: request_id.into(),
            invocation_id: "inv".into(),
            request_digest: "r".repeat(64),
            prepared_id: "prep".into(),
            launch_config_body: serde_json::json!({}),
            launch_config_digest: "l".repeat(64),
            input_manifest_digest: "m".repeat(64),
            workspace_grant: "writable".into(),
            work_id: "w".into(),
            deadline_unix_seconds: i64::MAX,
            limits: workloop_core::executor::ExecutorLimits::default(),
            stop_grace_ms: 1000,
            required_capabilities: Vec::new(),
            runtime_auth_mount: true,
            task_kind: "worker".into(),
            launch_signatures: None,
            launch_contained_possible: false,
            state: "started".into(),
        };
        dir_state.put_request(&record).expect("record");
        record
    }

    fn unbound_proof(record: &RequestRecord) -> StopProof {
        StopProof {
            manner: "exit".into(),
            leader_identity_digest: "i".repeat(64),
            snapshot_digest: "s".repeat(64),
            incarnation_id: record.bound_incarnation_id.clone(),
            proven_at_unix_seconds: Runner::now_seconds(),
            proving_operation_id: String::new(),
            proof_digest: "p".repeat(64),
        }
    }

    #[test]
    fn a_finalize_commit_runs_the_proofs_release_tail() {
        // The prove pass's lost write held the whole commit tail —
        // grants and the record advance. The binding retry that lands
        // the durable proof is the commit and runs that tail: the
        // staged credential's retention ended with the proof, and the
        // record advance frees the slot the provable state held.
        let dir = std::env::temp_dir().join(format!("runner-finalize-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let runner = runner(&dir);
        let record = live_record(&runner.state, "req-1");
        let credential = runner.request_dir(&record).join("runtime-auth");
        std::fs::write(&credential, b"staged-secret").expect("credential");

        let bound =
            runner.finalize_proof(&record, unbound_proof(&record), "op-observe", "inc-dead");
        assert_eq!(bound.proving_operation_id, "op-observe");
        assert!(
            runner
                .state
                .stop_proof(&record.request_id)
                .expect("proof")
                .is_some_and(|p| p.proving_operation_id == "op-observe"),
            "the bound proof is durable"
        );
        assert!(
            !credential.is_file(),
            "the commit that lands the proof removes the staged credential"
        );
        assert_eq!(
            runner
                .state
                .request(&record.request_id)
                .expect("record")
                .expect("record")
                .state,
            "stopped"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_bound_proofs_replay_repairs_the_torn_tail() {
        // An earlier finalize committed the bound proof and died
        // inside the release tail: durable bound proof, live record,
        // staged credential still mounted. Re-pointing nothing to
        // rewrite, finalize still observes the durable proof and runs
        // the idempotent tail — the same repair observe/stop's
        // existing-proof arms run.
        let dir = std::env::temp_dir().join(format!("runner-finalize-torn-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let runner = runner(&dir);
        let record = live_record(&runner.state, "req-3");
        let credential = runner.request_dir(&record).join("runtime-auth");
        std::fs::write(&credential, b"staged-secret").expect("credential");
        let mut proof = unbound_proof(&record);
        proof.proving_operation_id = "op-earlier".into();
        runner
            .state
            .put_stop_proof(&record.request_id, &proof)
            .expect("durable bound proof");

        let _ = runner.finalize_proof(&record, proof, "op-later", "inc-dead");
        assert!(
            !credential.is_file(),
            "the bound proof's torn release tail is repaired"
        );
        assert_eq!(
            runner
                .state
                .request(&record.request_id)
                .expect("record")
                .expect("record")
                .state,
            "stopped"
        );
        // The earlier binding stands — a bound proof is never
        // re-pointed at a different operation.
        assert_eq!(
            runner
                .state
                .stop_proof(&record.request_id)
                .expect("proof")
                .expect("proof")
                .proving_operation_id,
            "op-earlier"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_finalize_write_failure_releases_nothing() {
        // The durable proof is the commit point: a finalize write that
        // cannot land holds the staged grants and the provable record
        // state for the next pass — never a release without the proof.
        let dir = std::env::temp_dir().join(format!("runner-finalize-fail-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let runner = runner(&dir);
        let record = live_record(&runner.state, "req-2");
        let credential = runner.request_dir(&record).join("runtime-auth");
        std::fs::write(&credential, b"staged-secret").expect("credential");
        // Poison the proof path: a directory where the proof file
        // belongs makes every write_record fail.
        std::fs::create_dir(runner.request_dir(&record).join("stop_proof.json"))
            .expect("poisoned proof path");

        let proof =
            runner.finalize_proof(&record, unbound_proof(&record), "op-observe", "inc-dead");
        assert_eq!(proof.proving_operation_id, "op-observe");
        assert!(
            !matches!(runner.state.stop_proof(&record.request_id), Ok(Some(_))),
            "no durable proof"
        );
        assert!(credential.is_file(), "no release without the durable proof");
        assert_eq!(
            runner
                .state
                .request(&record.request_id)
                .expect("record")
                .expect("record")
                .state,
            "started"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_settle_pass_never_writes_over_corrupt_sealed_state() {
        // Corruption is a `Corrupt` error, never a silent absence: a
        // poisoned stop intent or stop proof is fail-closed — the
        // sweep writes no fresh intent or proof over it and releases
        // no staged grants.
        let dir =
            std::env::temp_dir().join(format!("runner-settle-corrupt-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let runner = runner(&dir);
        let mut record = live_record(&runner.state, "req-corrupt");
        record.state = "prepared".into();
        runner.state.put_request(&record).expect("record");
        let credential = runner.request_dir(&record).join("runtime-auth");
        std::fs::write(&credential, b"staged-secret").expect("credential");
        // Poison the sealed intent: a truncated body fails the digest
        // check on read.
        let intent_path = runner.request_dir(&record).join("stop_intent.json");
        std::fs::write(&intent_path, b"{\"corrupt\":").expect("poisoned intent");

        runner.settle_dead_incarnation(&record, "inc-dead");

        assert!(
            runner.state.stop_intent(&record.request_id).is_err(),
            "the corrupt intent is left for a repair pass, never overwritten"
        );
        assert!(
            matches!(runner.state.stop_proof(&record.request_id), Ok(None)),
            "no proof is written over corrupt sealed state"
        );
        assert!(
            credential.is_file(),
            "no grant release over corrupt sealed state"
        );
        assert_eq!(
            runner
                .state
                .request(&record.request_id)
                .expect("record")
                .expect("record")
                .state,
            "prepared",
            "the record is not advanced"
        );

        // A corrupt proof is the same fail-closed shape: the repair
        // tail runs only on a readable durable proof.
        let proof_path = runner.request_dir(&record).join("stop_proof.json");
        std::fs::write(&proof_path, b"{\"corrupt\":").expect("poisoned proof");
        runner.settle_dead_incarnation(&record, "inc-dead");
        assert!(
            runner.state.stop_proof(&record.request_id).is_err(),
            "the corrupt proof is never overwritten"
        );
        assert!(
            runner.state.stop_intent(&record.request_id).is_err(),
            "the corrupt intent is still untouched"
        );
        assert!(credential.is_file());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn observe_and_stop_fail_closed_on_a_corrupt_sealed_proof() {
        // The sealed proof's `Corrupt` error is never a silent
        // absence: `observe`/`stop` hold the same fail-closed line
        // the settlement sweep does — an unreadable proof answers
        // `unknown`, and no prove pass writes fresh evidence over it
        // or releases the staged grants.
        let dir = std::env::temp_dir().join(format!("runner-op-corrupt-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let runner = runner(&dir);
        let mut record = live_record(&runner.state, "req-op-corrupt");
        record.state = "prepared".into();
        runner.state.put_request(&record).expect("record");
        let credential = runner.request_dir(&record).join("runtime-auth");
        std::fs::write(&credential, b"staged-secret").expect("credential");
        // The prepared+intent pair would prove never-started if the
        // corrupt proof read as absent.
        runner
            .state
            .put_stop_intent(
                &record.request_id,
                &crate::state::StopIntent {
                    operation_id: "op-stop".into(),
                    recorded_at_unix_seconds: Runner::now_seconds(),
                    state: "requested".into(),
                },
            )
            .expect("intent");
        let proof_path = runner.request_dir(&record).join("stop_proof.json");
        std::fs::write(&proof_path, b"{\"corrupt\":").expect("poisoned proof");

        let outcome = runner.observe(&record, "inc-dead");
        assert!(
            matches!(outcome, ObserveOutcome::Unknown { .. }),
            "observe answers unknown over the corrupt proof, never a prove pass"
        );
        assert!(
            runner.state.stop_proof(&record.request_id).is_err(),
            "observe never writes over the corrupt sealed proof"
        );
        assert!(credential.is_file(), "observe releases nothing");

        let outcome = runner.stop(&record, "inc-dead");
        assert!(
            matches!(outcome, StopOutcome::Unknown { .. }),
            "stop answers unknown over the corrupt proof, never a prove pass"
        );
        assert!(
            runner.state.stop_proof(&record.request_id).is_err(),
            "stop never writes over the corrupt sealed proof"
        );
        assert!(credential.is_file(), "stop releases nothing");
        assert_eq!(
            runner
                .state
                .request(&record.request_id)
                .expect("record")
                .expect("record")
                .state,
            "prepared",
            "the record is not advanced"
        );

        // The same line holds on the prove_stopped fall-through
        // shape: a live `started` record whose sealed proof is
        // corrupt answers unknown too — the corrupt record is not
        // masked by a fresh `exit` proof.
        let record2 = live_record(&runner.state, "req-op-corrupt-live");
        let credential2 = runner.request_dir(&record2).join("runtime-auth");
        std::fs::write(&credential2, b"staged-secret").expect("credential");
        let proof_path2 = runner.request_dir(&record2).join("stop_proof.json");
        std::fs::write(&proof_path2, b"{\"corrupt\":").expect("poisoned proof");
        let outcome = runner.observe(&record2, "inc-dead");
        assert!(
            matches!(outcome, ObserveOutcome::Unknown { .. }),
            "observe on a started record answers unknown over the corrupt proof"
        );
        let outcome = runner.stop(&record2, "inc-dead");
        assert!(
            matches!(outcome, StopOutcome::Unknown { .. }),
            "stop on a started record answers unknown over the corrupt proof"
        );
        assert!(
            runner.state.stop_proof(&record2.request_id).is_err(),
            "the corrupt proof is never overwritten by prove_stopped"
        );
        assert!(credential2.is_file(), "stop releases nothing");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_recycled_group_owner_never_counts_or_signals_foreign_members() {
        // The settlement sweep's recorded-identity arm holds the
        // same owner check the supervisor applies: a dead leader's
        // pgid recycled by an unrelated process group means the
        // whole enumeration is a foreign family — it must not count
        // as surviving recorded identities, and `signal_group` (a
        // bare `killpg`) must never run against it.
        let dir = std::env::temp_dir().join(format!("runner-recycled-pgid-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("dir");
        let port = Arc::new(workloop_exec::scripted::ScriptedProcessControl::new());
        let runner = Runner::new(
            port.clone(),
            EndpointState::open(dir.join("state")).expect("state"),
            workloop_core::worker::default_isolation_profile(),
            vec!["fixture-worker".into()],
            None,
            u64::MAX,
            0,
            0,
        );
        let record = live_record(&runner.state, "req-recycled");
        // The recorded writer: a leader plus a recorded descendant
        // that left its group (setsid) — still ours, still alive.
        let leader = port
            .spawn(
                &["fixture-worker".into()],
                &dir,
                &workloop_core::ports::WorkerEnv::default(),
            )
            .expect("leader");
        let descendant = port.adopt_child(leader.pid);
        let descendant_identity = ProcessIdentity {
            pid: descendant,
            started_at: format!("scripted-lstart-{descendant}"),
            pgid: Some(descendant),
        };
        let process = ProcessRecord {
            evidence_ref: "ev".into(),
            identity_digest: "i".repeat(64),
            leader: leader.clone(),
            descendants: vec![descendant_identity],
            snapshot_digest: "s".repeat(64),
            leader_exit_code: None,
            // Expired — the deadline arm would fire if any recorded
            // identity reads alive.
            local_deadline_unix_ms: 1,
        };
        runner
            .state
            .put_process(&record.request_id, &process)
            .expect("process");
        // The leader exits; its pid is recycled as a foreign group
        // leader that gains a foreign member — the recorded pgid now
        // names a family that is not ours.
        port.exit(leader.pid, 0);
        port.recycle_as(leader.pid, "unrelated-daemon", &dir);
        port.adopt_child_in_group(leader.pid, "unrelated-member");

        runner.settle_dead_incarnation(&record, "inc-dead");

        assert!(
            !port.signals().iter().any(|s| s.pgid.is_some()),
            "a recycled foreign group is never signaled: {:?}",
            port.signals()
        );
        assert!(
            port.signals().iter().any(|s| s.pid == Some(descendant)),
            "the recorded surviving descendant is still verified-signaled: {:?}",
            port.signals()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_unbound_proofs_failed_binding_leaves_the_record_provable() {
        // Contract §4: a binding write that cannot land leaves the
        // record provable — the release/advance tail keys on a
        // committed AND operation-bound durable proof, so an unbound
        // durable proof whose binding write just failed releases no
        // grants and advances no record.
        let dir =
            std::env::temp_dir().join(format!("runner-finalize-unbound-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let runner = runner(&dir);
        let record = live_record(&runner.state, "req-unbound");
        let credential = runner.request_dir(&record).join("runtime-auth");
        std::fs::write(&credential, b"staged-secret").expect("credential");
        // A durable proof no operation produced — the sweep's
        // unbound shape — committed before the binding attempt.
        runner
            .state
            .put_stop_proof(&record.request_id, &unbound_proof(&record))
            .expect("unbound durable proof");
        // Fail only the proof write: the atomic write's tmp path as
        // a directory makes put_stop_proof fail while the read and
        // the rest of the request dir stay writable.
        std::fs::create_dir(runner.request_dir(&record).join("stop_proof.tmp-partial"))
            .expect("poisoned tmp path");

        let _ = runner.finalize_proof(&record, unbound_proof(&record), "op-observe", "inc-dead");

        assert!(
            !matches!(
                runner.state.stop_proof(&record.request_id),
                Ok(Some(ref p)) if !p.proving_operation_id.is_empty()
            ),
            "the durable proof stays unbound"
        );
        assert!(
            credential.is_file(),
            "no grant release over a failed binding write"
        );
        assert_eq!(
            runner
                .state
                .request(&record.request_id)
                .expect("record")
                .expect("record")
                .state,
            "started",
            "the record stays provable"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
