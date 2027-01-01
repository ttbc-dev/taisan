//! Worker adapter selection and binding. One durable request is bound to
//! exactly one adapter declaration: the first binding recorded on the
//! request is the stored declaration, immutable for the request's
//! life. A later `worker_argv` change applies only to requests not yet
//! bound. At launch the bound argv is probed again; a
//! declaration that no longer matches the request's stored binding is a
//! configuration repair that authorizes no start, and a request refused
//! on that repair is terminal for its binding — the operator abandons it
//! and re-issues the work under a new request, which binds the current
//! declaration.
//!
//! `describe` is fail-closed: when the probe does not answer with a
//! declaration (spawn refused, bound elapsed, non-zero exit, unparseable
//! body, or no adapter identity), the adapter is not selectable — no
//! synthetic declaration is compared or dispatched on, so a transient
//! probe failure can never masquerade as a version mismatch or an empty
//! capability surface.

use std::path::Path;
use std::time::{Duration, Instant};

use workloop_core::describe_budget::{
    DESCRIBE_PROBE_ATTEMPTS, DESCRIBE_PROBE_RETRY_DELAY, DESCRIBE_PROBE_TIMEOUT,
    DESCRIBE_RETRY_MIN_REMAINING, DescribeProbeFailureClass, classified_describe_failure,
    classify_describe_failure_message,
};
use workloop_core::domain::{WorkerAdapterBinding, canonical_json, sha256_hex};
use workloop_core::identity::AdapterId;
use workloop_core::ports::{ProbeOutcome, ProcessControlPort, SpawnError, WorkerEnv};
use workloop_core::text::forges_line_shape;

/// The effect-free declaration an adapter reports through `describe`.
/// `capabilities` and `roles` are part of the request binding's
/// capability digest; the runtime version is compared against the
/// request's stored binding before a bound request may start a worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerDeclaration {
    pub adapter: AdapterId,
    pub adapter_version: String,
    /// The declared runtime product identity (`runtime.name` or
    /// `runtime.product`). A product swap under the same version string
    /// is a different worker, so the product digests with the
    /// capability surface while the version compares on its own.
    pub runtime_product: String,
    pub runtime_version: String,
    pub protocol_versions: Vec<String>,
    pub roles: Vec<String>,
    pub capabilities: Vec<String>,
    /// The declared `WorkerCapabilities` fields the supervisor does not
    /// model individually — `resume`, `checkpoints`,
    /// `runtime_artifact_store`, `local_retries` — kept verbatim so a
    /// drift confined to any of them still shifts the capability
    /// digest into a configuration repair instead of an invisible
    /// launch.
    pub declared_surface: serde_json::Value,
}

impl WorkerDeclaration {
    /// SHA-256 over the canonical declaration fields that define the
    /// adapter's contract surface. The runtime version is deliberately
    /// excluded: a version change is reported separately as
    /// `runtime.version_mismatch`, not folded into a capability change.
    /// The reported lists are sets, so the digest sorts them — an
    /// adapter reporting the same surface in a different order hashes
    /// identically.
    pub fn capability_digest(&self) -> String {
        let sorted = |items: &[String]| -> Vec<String> {
            let mut v = items.to_vec();
            v.sort();
            v
        };
        let payload = serde_json::json!({
            "adapter": self.adapter.as_str(),
            "adapter_version": self.adapter_version,
            "runtime_product": self.runtime_product,
            "protocol_versions": sorted(&self.protocol_versions),
            "roles": sorted(&self.roles),
            "capabilities": sorted(&self.capabilities),
            "declared_surface": self.declared_surface,
        });
        sha256_hex(
            "worker-capability-declaration-v1",
            &canonical_json(&payload),
        )
    }

    /// The immutable request binding for this declaration and argv.
    pub fn binding(&self, argv: &[String]) -> WorkerAdapterBinding {
        WorkerAdapterBinding {
            adapter: self.adapter.clone(),
            adapter_version: self.adapter_version.clone(),
            runtime_version: self.runtime_version.clone(),
            capability_digest: self.capability_digest(),
            argv: argv.to_vec(),
        }
    }
}

/// Why a selected adapter may not start a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdapterSelection {
    Ready(WorkerAdapterBinding),
    /// The freshly observed declaration no longer matches the request's
    /// stored binding. No spawn is authorized, and the request is
    /// terminal for its binding: it is abandoned and the work is
    /// re-issued under a new request, never resumed under the old one.
    ConfigurationRepair {
        reason: String,
    },
}

/// Verify a fresh `describe` observation against the request's stored
/// binding. Every differing field is named with its own reason code —
/// a capability change is never reported as a runtime-version repair.
pub fn select_adapter(
    observed: &WorkerDeclaration,
    stored: &WorkerAdapterBinding,
) -> AdapterSelection {
    let mut mismatches: Vec<String> = Vec::new();
    if observed.adapter != stored.adapter {
        mismatches.push(format!(
            "adapter.identity_mismatch: adapter {} declared, stored binding is {}",
            observed.adapter, stored.adapter
        ));
    }
    if observed.adapter_version != stored.adapter_version {
        mismatches.push(format!(
            "adapter.version_mismatch: adapter {} declared version {}, stored binding is {}",
            observed.adapter, observed.adapter_version, stored.adapter_version
        ));
    }
    if observed.runtime_version != stored.runtime_version {
        mismatches.push(format!(
            "runtime.version_mismatch: adapter {} declared runtime {}, stored binding is {}",
            observed.adapter, observed.runtime_version, stored.runtime_version
        ));
    }
    let observed_digest = observed.capability_digest();
    if observed_digest != stored.capability_digest {
        mismatches.push(format!(
            "capability.digest_mismatch: adapter {} declared capability {}, stored binding is {}",
            observed.adapter, observed_digest, stored.capability_digest
        ));
    }
    if mismatches.is_empty() {
        AdapterSelection::Ready(stored.clone())
    } else {
        AdapterSelection::ConfigurationRepair {
            reason: mismatches.join("; "),
        }
    }
}

/// Run the effect-free `describe` operation through the process-control
/// port (own process group, bounded wait, group signalled on timeout —
/// the same containment a writer gets) and return its stdout bytes.
/// Every failure is `Err`: no probe answer means no declaration and no
/// selection, so a failed `describe` never produces a synthetic
/// declaration that is then compared or dispatched on.
/// `env` is the allowlisted environment the adapter runs under — the
/// same profile environment a writer launch gets, so an untrusted
/// adapter binary sees no host credential during declaration.
pub fn observe_worker_declaration(
    port: &impl ProcessControlPort,
    argv: &[String],
    cwd: &Path,
    env: &WorkerEnv,
) -> Result<WorkerDeclaration, String> {
    observe_worker_declaration_within(port, argv, cwd, env, DESCRIBE_PROBE_TIMEOUT)
}

/// The argv a `describe` probe runs for a worker argv: the argv plus
/// the `describe` subcommand. Containment callers build the same
/// list inside the sandbox argv instead — the helpers taking a
/// *complete* argv never append it again.
pub fn describe_argv(argv: &[String]) -> Vec<String> {
    let mut probe_argv = argv.to_vec();
    probe_argv.push("describe".into());
    probe_argv
}

// The describe-probe attempt count, retry delay, and outer bound are
// single-sourced in `workloop_core::describe_budget` (#862): the outer
// bound covers the shims' declared inner sub-probe budget plus the
// retry budget, so a slow sub-probe is reported by the shim instead of
// killing the whole `describe` as an opaque timeout.

/// The byte bound on the stderr excerpt a refusal reason carries —
/// the 200-byte probe-detail convention `run_named_probe` already
/// applies to battery output. The probe's environment is the
/// allowlisted worker env, so the stream can carry no host credential;
/// the bound exists for record size and line shape.
const DESCRIBE_STDERR_DETAIL_BYTES: usize = 200;

/// Run a fully-formed probe argv — one that already ends in
/// `describe` — through the process-control port and return its
/// stdout. This is the raw half both declaration eras share; the
/// public observers below own the grammar.
///
/// A probe that does not answer — spawn refused or unknown, non-zero
/// exit, bound elapsed — is retried up to `DESCRIBE_PROBE_ATTEMPTS`
/// times with `DESCRIBE_PROBE_RETRY_DELAY` between attempts, all
/// inside the caller's single bound: a retry re-asks the effect-free
/// question with whatever budget is left, never a replenished one
/// (the v0.3 contract's "no bound is replenished by a retry"). A
/// retry only starts while the remainder after the retry delay still
/// covers a full worst-case shim attempt plus the endpoint-side spawn
/// margin (`DESCRIBE_RETRY_MIN_REMAINING` = inner sub-probe budget +
/// bounded teardown + margin), so a fresh shim is never launched with
/// more inner budget than the endpoint will let it report and then
/// killed as an opaque whole-describe timeout (#862 FIND-004/FIND-006);
/// a slow failing attempt exhausts as its own specific failure. The
/// outer bound reserves a per-attempt spawn/scheduling allowance
/// (`DESCRIBE_PROBE_ATTEMPT_OVERHEAD_MILLIS`) for every attempt, so
/// parallel-load probe overhead cannot starve a fast failing probe
/// out of its bounded retries (#422 Canary flake). An attempt that elapsed the bound leaves nothing for a
/// retry to spend, so aggregate probe runtime stays `timeout` — plus
/// at most the port's one bounded post-signal reap
/// (`PROBE_BOUND_REAP_GRACE`, the `Bounded` arm's teardown) — and a
/// wedged worker can never hold a dispatch pass open past that. A
/// probe that answers is never retried — what it declared (or
/// failed to declare) is content, and content outcomes stay
/// single-shot.
fn run_probe_argv(
    port: &impl ProcessControlPort,
    argv: &[String],
    cwd: &Path,
    env: &WorkerEnv,
    timeout: Duration,
) -> Result<Vec<u8>, String> {
    let deadline = Instant::now() + timeout;
    let mut failures: Vec<String> = Vec::new();
    loop {
        let attempt = failures.len() + 1;
        let budget = deadline.saturating_duration_since(Instant::now());
        let failure = match port.run_probe(argv, cwd, env, budget) {
            Ok(ProbeOutcome::Exited {
                stdout,
                success: true,
                ..
            }) => return Ok(stdout),
            Ok(ProbeOutcome::Exited {
                success: false,
                exit_code,
                stderr,
                stderr_truncated,
                ..
            }) => {
                // A shim that already classified its own sub-probe
                // timeout carries the token in stderr (the cloud-review
                // delegate probe, #810); preserve that class across the
                // process boundary instead of flattening it into an
                // opaque non-zero declaration failure.
                let class = classify_describe_failure_message(&String::from_utf8_lossy(&stderr));
                classified_describe_failure(
                    class,
                    describe_exit_detail(exit_code, &stderr, stderr_truncated),
                )
            }
            Ok(ProbeOutcome::Bounded) => classified_describe_failure(
                DescribeProbeFailureClass::ProbeTimeout,
                format!("describe did not answer within {budget:?}"),
            ),
            Err(SpawnError::Refused { reason }) => classified_describe_failure(
                DescribeProbeFailureClass::DeclarationFailed,
                format!("describe spawn refused: {reason}"),
            ),
            Err(SpawnError::Unknown { reason, .. }) => classified_describe_failure(
                DescribeProbeFailureClass::DeclarationFailed,
                format!("describe spawn unknown: {reason}"),
            ),
        };
        failures.push(failure);
        // A retry is worthwhile only while the bound still has room
        // for the delay plus a full worst-case shim attempt — a retry
        // starting with less would launch a shim whose own inner
        // budget the endpoint then kills opaque (#862 FIND-004).
        let remaining = deadline.saturating_duration_since(Instant::now());
        let retry_fits = remaining > DESCRIBE_PROBE_RETRY_DELAY
            && remaining - DESCRIBE_PROBE_RETRY_DELAY >= DESCRIBE_RETRY_MIN_REMAINING;
        if attempt >= DESCRIBE_PROBE_ATTEMPTS || !retry_fits {
            return Err(describe_attempts_exhausted(&failures));
        }
        std::thread::sleep(DESCRIBE_PROBE_RETRY_DELAY);
    }
}

/// The refusal reason once the bounded describe attempts are spent:
/// the last attempt's failure, with the earlier attempts named only
/// when they differed — a probe that failed the same way every time
/// reads as one failure with the attempt count, not a repeated
/// sentence.
fn describe_attempts_exhausted(failures: &[String]) -> String {
    let attempts = failures.len();
    let last = failures.last().map(String::as_str).unwrap_or_default();
    if attempts == 1 {
        // A lone failure means the caller's bound was spent before a
        // retry could run — the failure already says what happened.
        return last.to_string();
    }
    if failures.iter().all(|f| f == last) {
        format!("{last} ({attempts} describe attempts exhausted)")
    } else {
        // Mixed attempts keep their per-attempt class tokens; the
        // aggregate class is `declaration_failed` when any attempt
        // observed a real declaration failure, and `probe_timeout` only
        // when every attempt was a bounded timeout (#810).
        let class = if failures.iter().all(|f| {
            classify_describe_failure_message(f) == DescribeProbeFailureClass::ProbeTimeout
        }) {
            DescribeProbeFailureClass::ProbeTimeout
        } else {
            DescribeProbeFailureClass::DeclarationFailed
        };
        classified_describe_failure(
            class,
            format!(
                "describe failed {attempts}/{DESCRIBE_PROBE_ATTEMPTS} bounded attempts: {}",
                failures.join("; ")
            ),
        )
    }
}

/// The bounded diagnostic detail for a probe that exited non-zero:
/// the proven exit status — `None` is reported as an unproven status,
/// never an invented code — plus a single-line stderr excerpt bounded
/// to `DESCRIBE_STDERR_DETAIL_BYTES`. The excerpt is untrusted worker
/// output rendered record-safe: control characters are dropped to a
/// marker so the reason stays one line, and a clipped or incomplete
/// capture is flagged rather than presented whole.
fn describe_exit_detail(exit_code: Option<i32>, stderr: &[u8], stderr_truncated: bool) -> String {
    let status = match exit_code {
        Some(code) => format!("exit {code}"),
        None => "no proven exit status".to_string(),
    };
    let mut detail = format!("describe exited non-zero ({status})");
    let text = String::from_utf8_lossy(stderr);
    let trimmed = text.trim();
    let mut clipped = stderr_truncated;
    if !trimmed.is_empty() {
        let (excerpt, excerpt_clipped) = single_line_bounded(trimmed, DESCRIBE_STDERR_DETAIL_BYTES);
        clipped |= excerpt_clipped;
        detail.push_str(&format!("; stderr: {excerpt}"));
    }
    if clipped {
        detail.push_str(" [stderr truncated]");
    }
    detail
}

/// Render untrusted probe output record-safe: one line, at most
/// `bound` bytes rendered, with forging characters — `Cc` controls
/// (newlines included), the `Zl`/`Zp` line/paragraph separators, and
/// the invisible or display-altering `Cf` format controls — replaced
/// by a marker so the excerpt can never forge additional log lines or
/// reorder rendered text. The bound applies to the rendered output:
/// a marker is wider than the raw character it replaces, so the
/// render stops mid-stream rather than exceed it, and the caller is
/// told the excerpt was clipped.
pub(crate) fn single_line_bounded(text: &str, bound: usize) -> (String, bool) {
    let mut rendered = String::new();
    for c in text.chars() {
        let c = if forges_line_shape(c) { '�' } else { c };
        if rendered.len() + c.len_utf8() > bound {
            return (rendered, true);
        }
        rendered.push(c);
    }
    (rendered, false)
}

/// The raw `describe` probe both declaration eras share: spawn the
/// worker argv plus `describe`, wait bounded, and hand back stdout.
/// Spawn refusal, non-zero exit, and an over-bound wait are all
/// `Err` — the caller decides which declaration grammar the bytes
/// must satisfy.
fn run_describe_probe(
    port: &impl ProcessControlPort,
    argv: &[String],
    cwd: &Path,
    env: &WorkerEnv,
    timeout: Duration,
) -> Result<Vec<u8>, String> {
    run_probe_argv(port, &describe_argv(argv), cwd, env, timeout)
}

/// The v2-era `describe`: same probe, strict
/// `taisan.worker.declaration/1` parse. Returns the wire declaration
/// for `negotiate_v2` plus the capability-digest surface the durable
/// binding records — the two views of one answer, never two probes.
pub fn observe_worker_declaration_v2(
    port: &impl ProcessControlPort,
    argv: &[String],
    cwd: &Path,
    env: &WorkerEnv,
) -> Result<
    (
        workloop_core::worker_v2::WorkerDeclarationV1,
        WorkerDeclaration,
    ),
    String,
> {
    observe_worker_declaration_v2_within(port, argv, cwd, env, DESCRIBE_PROBE_TIMEOUT)
}

/// `describe` over a *complete* probe argv — the containment path's
/// sandbox argv already ends in `describe`. Same strict
/// `taisan.worker.declaration/1` parse and fail-closed contract; the
/// argv is never re-appended.
pub fn observe_worker_declaration_v2_with_argv(
    port: &impl ProcessControlPort,
    argv: &[String],
    cwd: &Path,
    env: &WorkerEnv,
) -> Result<
    (
        workloop_core::worker_v2::WorkerDeclarationV1,
        WorkerDeclaration,
    ),
    String,
> {
    observe_worker_declaration_v2_with_argv_within(port, argv, cwd, env, DESCRIBE_PROBE_TIMEOUT)
}

fn observe_worker_declaration_v2_within(
    port: &impl ProcessControlPort,
    argv: &[String],
    cwd: &Path,
    env: &WorkerEnv,
    timeout: Duration,
) -> Result<
    (
        workloop_core::worker_v2::WorkerDeclarationV1,
        WorkerDeclaration,
    ),
    String,
> {
    let stdout = run_describe_probe(port, argv, cwd, env, timeout)?;
    parse_declaration_v2(&stdout)
        .map_err(|e| classified_describe_failure(DescribeProbeFailureClass::DeclarationFailed, e))
}

fn observe_worker_declaration_v2_with_argv_within(
    port: &impl ProcessControlPort,
    argv: &[String],
    cwd: &Path,
    env: &WorkerEnv,
    timeout: Duration,
) -> Result<
    (
        workloop_core::worker_v2::WorkerDeclarationV1,
        WorkerDeclaration,
    ),
    String,
> {
    let stdout = run_probe_argv(port, argv, cwd, env, timeout)?;
    parse_declaration_v2(&stdout)
        .map_err(|e| classified_describe_failure(DescribeProbeFailureClass::DeclarationFailed, e))
}

/// The strict `taisan.worker.declaration/1` parse plus the
/// capability-digest surface — one answer, two views, shared by both
/// probe shapes.
fn parse_declaration_v2(
    stdout: &[u8],
) -> Result<
    (
        workloop_core::worker_v2::WorkerDeclarationV1,
        WorkerDeclaration,
    ),
    String,
> {
    let declared = workloop_core::worker_v2::WorkerDeclarationV1::parse(stdout)
        .map_err(|e| format!("describe declaration refused: {e}"))?;
    let surface = declaration_v1_surface(&declared)?;
    Ok((declared, surface))
}

/// The digest/binding view of a v2 declaration: the same fields the
/// v1 `WorkerDeclaration` capability digest covers, mapped one-to-one
/// so a stored `WorkerAdapterBinding` compares like-for-like across
/// the cutover. The adapter identity is untrusted worker output and
/// passes the same `check_opaque` rules `AdapterId::new` enforces.
fn declaration_v1_surface(
    declared: &workloop_core::worker_v2::WorkerDeclarationV1,
) -> Result<WorkerDeclaration, String> {
    let adapter = AdapterId::new(declared.adapter.clone())
        .map_err(|why| format!("describe declared an invalid adapter identity: {why}"))?;
    Ok(WorkerDeclaration {
        adapter,
        adapter_version: declared.adapter_version.clone(),
        runtime_product: declared.runtime.product.clone(),
        runtime_version: declared.runtime.version.clone(),
        protocol_versions: declared.protocol_versions.clone(),
        roles: declared.roles.clone(),
        capabilities: declared.capabilities.clone(),
        declared_surface: serde_json::json!({
            "resume": declared.resume,
            "checkpoints": declared.checkpoints,
            "runtime_artifact_store": declared.runtime_artifact_store,
            "local_retries": declared.local_retries,
        }),
    })
}

/// `describe` over a *complete* probe argv — the containment path's
/// sandbox argv already ends in `describe`. Same lenient parse and
/// fail-closed contract; the argv is never re-appended.
pub fn observe_worker_declaration_with_argv(
    port: &impl ProcessControlPort,
    argv: &[String],
    cwd: &Path,
    env: &WorkerEnv,
) -> Result<WorkerDeclaration, String> {
    observe_worker_declaration_with_argv_within(port, argv, cwd, env, DESCRIBE_PROBE_TIMEOUT)
}

fn observe_worker_declaration_within(
    port: &impl ProcessControlPort,
    argv: &[String],
    cwd: &Path,
    env: &WorkerEnv,
    timeout: Duration,
) -> Result<WorkerDeclaration, String> {
    let stdout = run_describe_probe(port, argv, cwd, env, timeout)?;
    parse_declaration_v1(&stdout)
        .map_err(|e| classified_describe_failure(DescribeProbeFailureClass::DeclarationFailed, e))
}

fn observe_worker_declaration_with_argv_within(
    port: &impl ProcessControlPort,
    argv: &[String],
    cwd: &Path,
    env: &WorkerEnv,
    timeout: Duration,
) -> Result<WorkerDeclaration, String> {
    let stdout = run_probe_argv(port, argv, cwd, env, timeout)?;
    parse_declaration_v1(&stdout)
        .map_err(|e| classified_describe_failure(DescribeProbeFailureClass::DeclarationFailed, e))
}

/// The lenient declaration parse shared by both probe shapes.
fn parse_declaration_v1(stdout: &[u8]) -> Result<WorkerDeclaration, String> {
    let value = serde_json::from_slice::<serde_json::Value>(stdout)
        .map_err(|e| format!("describe output is not JSON: {e}"))?;
    let adapter = value
        .get("adapter")
        .or_else(|| value.get("adapter_id"))
        .and_then(|v| v.as_str())
        .filter(|v| !v.is_empty())
        .ok_or_else(|| "describe omitted the adapter identity".to_string())?;
    // The reported identity is untrusted worker output and gets bound
    // verbatim: it must pass the same `check_opaque` rules that gate
    // `AdapterId::new` and deserialization — an oversized or
    // control-character id stored now would fail every pending-request
    // read back (#152).
    let adapter = AdapterId::new(adapter)
        .map_err(|why| format!("describe declared an invalid adapter identity: {why}"))?;
    let strings = |key: &str| -> Vec<String> {
        value
            .get(key)
            .and_then(|v| v.as_array())
            .map(|items| {
                items
                    .iter()
                    .filter_map(|item| item.as_str().map(ToString::to_string))
                    .collect()
            })
            .unwrap_or_default()
    };
    let runtime = value.get("runtime");
    let declared = |key: &str| value.get(key).cloned().unwrap_or(serde_json::Value::Null);
    Ok(WorkerDeclaration {
        adapter,
        adapter_version: value
            .get("adapter_version")
            .and_then(|v| v.as_str())
            .unwrap_or("undeclared")
            .to_string(),
        runtime_product: runtime
            .and_then(|r| r.get("name").or_else(|| r.get("product")))
            .and_then(|v| v.as_str())
            .unwrap_or("undeclared")
            .to_string(),
        runtime_version: value
            .get("runtime_version")
            .or_else(|| runtime.and_then(|runtime| runtime.get("version")))
            .and_then(|v| v.as_str())
            .unwrap_or("undeclared")
            .to_string(),
        protocol_versions: strings("protocol_versions"),
        roles: strings("roles"),
        capabilities: strings("capabilities"),
        declared_surface: serde_json::json!({
            "resume": declared("resume"),
            "checkpoints": declared("checkpoints"),
            "runtime_artifact_store": declared("runtime_artifact_store"),
            "local_retries": declared("local_retries"),
        }),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use workloop_core::domain::ProcessIdentity;
    use workloop_core::ports::{ProcessEvidence, SignalOutcome};

    fn declaration(adapter: &str, runtime: &str) -> WorkerDeclaration {
        WorkerDeclaration {
            adapter: AdapterId::trusted(adapter),
            adapter_version: "1.0.0".into(),
            runtime_product: "fixture-runtime".into(),
            runtime_version: runtime.into(),
            protocol_versions: vec!["taisan.worker/1".into()],
            roles: vec!["coding".into()],
            capabilities: vec!["workspace_write".into()],
            declared_surface: serde_json::json!({
                "resume": "unsupported",
                "checkpoints": "workspace_commits",
                "runtime_artifact_store": null,
                "local_retries": "runtime_internal",
            }),
        }
    }

    #[test]
    fn a_same_adapter_runtime_change_is_a_configuration_repair() {
        let argv = vec!["worker".into()];
        let stored = declaration("adapter-a", "1.0.0").binding(&argv);
        match select_adapter(&declaration("adapter-a", "2.0.0"), &stored) {
            AdapterSelection::ConfigurationRepair { reason } => {
                assert!(reason.contains("runtime.version_mismatch"), "{reason}");
            }
            other => panic!("expected configuration repair, got {other:?}"),
        }
    }

    #[test]
    fn mismatch_reasons_name_the_differing_field() {
        let argv = vec!["worker".into()];
        let stored = declaration("adapter-a", "1.0.0").binding(&argv);
        let mut changed = declaration("adapter-a", "1.0.0");
        changed.adapter_version = "2.0.0".into();
        changed.capabilities = vec!["workspace_write".into(), "artifact_json".into()];
        match select_adapter(&changed, &stored) {
            AdapterSelection::ConfigurationRepair { reason } => {
                assert!(reason.contains("adapter.version_mismatch"), "{reason}");
                assert!(reason.contains("capability.digest_mismatch"), "{reason}");
                assert!(!reason.contains("runtime.version_mismatch"), "{reason}");
            }
            other => panic!("expected configuration repair, got {other:?}"),
        }
    }

    /// A drift confined to the unmodelled `WorkerCapabilities` fields
    /// still shifts the capability digest, so it selects a
    /// configuration repair rather than an invisible launch.
    #[test]
    fn a_declared_surface_drift_is_a_capability_repair() {
        let argv = vec!["worker".into()];
        let stored = declaration("adapter-a", "1.0.0").binding(&argv);
        let mut changed = declaration("adapter-a", "1.0.0");
        changed.declared_surface["resume"] = serde_json::json!("supported");
        match select_adapter(&changed, &stored) {
            AdapterSelection::ConfigurationRepair { reason } => {
                assert!(reason.contains("capability.digest_mismatch"), "{reason}");
            }
            other => panic!("expected configuration repair, got {other:?}"),
        }
    }

    #[test]
    fn a_matching_declaration_reuses_the_stored_binding() {
        let argv = vec!["worker".into()];
        let stored = declaration("adapter-a", "1.0.0").binding(&argv);
        match select_adapter(&declaration("adapter-a", "1.0.0"), &stored) {
            AdapterSelection::Ready(binding) => assert_eq!(binding, stored),
            other => panic!("expected ready, got {other:?}"),
        }
    }

    #[test]
    fn the_capability_digest_is_order_insensitive() {
        let mut reordered = declaration("adapter-a", "1.0.0");
        reordered.protocol_versions = vec!["taisan.worker/2".into(), "taisan.worker/1".into()];
        reordered.roles = vec!["review".into(), "coding".into()];
        reordered.capabilities = vec!["process_control".into(), "workspace_write".into()];
        let mut ordered = declaration("adapter-a", "1.0.0");
        ordered.protocol_versions = vec!["taisan.worker/1".into(), "taisan.worker/2".into()];
        ordered.roles = vec!["coding".into(), "review".into()];
        ordered.capabilities = vec!["workspace_write".into(), "process_control".into()];
        assert_eq!(ordered.capability_digest(), reordered.capability_digest());
    }

    struct Declaring {
        outcome: Result<ProbeOutcome, SpawnError>,
    }

    impl ProcessControlPort for Declaring {
        fn spawn(
            &self,
            _: &[String],
            _: &Path,
            _: &WorkerEnv,
        ) -> Result<ProcessIdentity, SpawnError> {
            unimplemented!()
        }
        fn snapshot_descendants(&self, _: i32) -> Result<Vec<ProcessIdentity>, String> {
            unimplemented!()
        }
        fn group_members(&self, _: i32) -> Result<Vec<ProcessIdentity>, String> {
            unimplemented!()
        }
        fn inspect(&self, _: &ProcessIdentity) -> ProcessEvidence {
            unimplemented!()
        }
        fn signal_verified(&self, _: &ProcessIdentity, _: i32) -> SignalOutcome {
            unimplemented!()
        }
        fn signal_group(&self, _: i32, _: i32) -> SignalOutcome {
            unimplemented!()
        }
        fn reap(&self, _: i32) -> Option<i32> {
            None
        }
        fn run_probe(
            &self,
            _: &[String],
            _: &Path,
            _: &WorkerEnv,
            _: Duration,
        ) -> Result<ProbeOutcome, SpawnError> {
            self.outcome.clone()
        }
    }

    fn declaring(stdout: &str) -> Declaring {
        Declaring {
            outcome: Ok(ProbeOutcome::Exited {
                stdout: stdout.as_bytes().to_vec(),
                success: true,
                exit_code: Some(0),
                stderr: Vec::new(),
                stderr_truncated: false,
            }),
        }
    }

    #[test]
    fn a_describe_answer_parses_into_the_declaration() {
        let port = declaring(
            r#"{"adapter":"adapter-a","adapter_version":"1.0.0",
               "runtime_version":"2.0.0","capabilities":["workspace_write"]}"#,
        );
        let observed = observe_worker_declaration(
            &port,
            &["worker".into()],
            Path::new("/tmp"),
            &WorkerEnv::default(),
        )
        .expect("declaration");
        assert_eq!(observed.adapter.as_str(), "adapter-a");
        assert_eq!(observed.runtime_version, "2.0.0");
    }

    #[test]
    fn a_failed_describe_is_not_selectable() {
        for port in [
            Declaring {
                outcome: Ok(ProbeOutcome::Exited {
                    stdout: b"{}".to_vec(),
                    success: false,
                    exit_code: Some(1),
                    stderr: Vec::new(),
                    stderr_truncated: false,
                }),
            },
            Declaring {
                outcome: Ok(ProbeOutcome::Bounded),
            },
            Declaring {
                outcome: Err(SpawnError::Refused {
                    reason: "missing binary".into(),
                }),
            },
            declaring("not json"),
            declaring(r#"{"adapter_version":"1.0.0"}"#),
        ] {
            assert!(
                observe_worker_declaration(
                    &port,
                    &["worker".into()],
                    Path::new("/tmp"),
                    &WorkerEnv::default()
                )
                .is_err()
            );
        }
    }

    /// A malformed adapter identity is refused at the describe
    /// boundary, never bound: the same `check_opaque` rules that gate
    /// `AdapterId::new` and deserialization apply to worker output —
    /// storing one would break every pending-request read back (#152).
    #[test]
    fn a_malformed_adapter_identity_is_refused() {
        for body in [
            format!(r#"{{"adapter":"{}"}}"#, "a".repeat(600)),
            r#"{"adapter":"has\ncontrol"}"#.to_string(),
        ] {
            let why = observe_worker_declaration(
                &declaring(&body),
                &["worker".into()],
                Path::new("/tmp"),
                &WorkerEnv::default(),
            )
            .expect_err("a malformed adapter identity must be refused");
            assert!(why.contains("invalid adapter identity"), "{why}");
        }
    }

    #[test]
    fn a_wedged_describe_is_bounded_and_not_selectable() {
        let argv = vec!["/bin/sh".into(), "-c".into(), "sleep 5".into()];
        let started = std::time::Instant::now();
        let result = observe_worker_declaration_within(
            &crate::supervisor::PosixProcessControl,
            &argv,
            Path::new("/tmp"),
            &WorkerEnv::default(),
            Duration::from_millis(50),
        );
        assert!(started.elapsed() < Duration::from_secs(4));
        assert!(result.is_err());
    }

    /// A port answering probes from a scripted sequence — one outcome
    /// per call, in order, and the call count observed so a test can
    /// prove how many attempts a verdict took. A call past the
    /// scripted end panics: a probe that should not have run is a
    /// failure of the code under test, not more script.
    struct Sequenced {
        outcomes: std::cell::RefCell<std::collections::VecDeque<Result<ProbeOutcome, SpawnError>>>,
        calls: std::cell::Cell<usize>,
        timeouts: std::cell::RefCell<Vec<Duration>>,
    }

    impl Sequenced {
        fn new(outcomes: Vec<Result<ProbeOutcome, SpawnError>>) -> Self {
            Self {
                outcomes: std::cell::RefCell::new(outcomes.into()),
                calls: std::cell::Cell::new(0),
                timeouts: std::cell::RefCell::new(Vec::new()),
            }
        }
    }

    impl ProcessControlPort for Sequenced {
        fn spawn(
            &self,
            _: &[String],
            _: &Path,
            _: &WorkerEnv,
        ) -> Result<ProcessIdentity, SpawnError> {
            unimplemented!()
        }
        fn snapshot_descendants(&self, _: i32) -> Result<Vec<ProcessIdentity>, String> {
            unimplemented!()
        }
        fn group_members(&self, _: i32) -> Result<Vec<ProcessIdentity>, String> {
            unimplemented!()
        }
        fn inspect(&self, _: &ProcessIdentity) -> ProcessEvidence {
            unimplemented!()
        }
        fn signal_verified(&self, _: &ProcessIdentity, _: i32) -> SignalOutcome {
            unimplemented!()
        }
        fn signal_group(&self, _: i32, _: i32) -> SignalOutcome {
            unimplemented!()
        }
        fn reap(&self, _: i32) -> Option<i32> {
            None
        }
        fn run_probe(
            &self,
            _: &[String],
            _: &Path,
            _: &WorkerEnv,
            timeout: Duration,
        ) -> Result<ProbeOutcome, SpawnError> {
            self.calls.set(self.calls.get() + 1);
            self.timeouts.borrow_mut().push(timeout);
            self.outcomes
                .borrow_mut()
                .pop_front()
                .expect("a probe ran past the scripted sequence")
        }
    }

    /// A port whose probe always consumes its whole bound before
    /// reporting `Bounded` — the wedged-worker shape the aggregate
    /// deadline exists for.
    struct SlowBounded {
        calls: std::cell::Cell<usize>,
    }

    impl ProcessControlPort for SlowBounded {
        fn spawn(
            &self,
            _: &[String],
            _: &Path,
            _: &WorkerEnv,
        ) -> Result<ProcessIdentity, SpawnError> {
            unimplemented!()
        }
        fn snapshot_descendants(&self, _: i32) -> Result<Vec<ProcessIdentity>, String> {
            unimplemented!()
        }
        fn group_members(&self, _: i32) -> Result<Vec<ProcessIdentity>, String> {
            unimplemented!()
        }
        fn inspect(&self, _: &ProcessIdentity) -> ProcessEvidence {
            unimplemented!()
        }
        fn signal_verified(&self, _: &ProcessIdentity, _: i32) -> SignalOutcome {
            unimplemented!()
        }
        fn signal_group(&self, _: i32, _: i32) -> SignalOutcome {
            unimplemented!()
        }
        fn reap(&self, _: i32) -> Option<i32> {
            None
        }
        fn run_probe(
            &self,
            _: &[String],
            _: &Path,
            _: &WorkerEnv,
            timeout: Duration,
        ) -> Result<ProbeOutcome, SpawnError> {
            self.calls.set(self.calls.get() + 1);
            std::thread::sleep(timeout);
            Ok(ProbeOutcome::Bounded)
        }
    }

    /// A port whose probe consumes `delay` and then reports a
    /// non-zero exit — the slow-failure shape that must not be
    /// retried into an opaque timeout (#862 FIND-004).
    struct SlowFailure {
        calls: std::cell::Cell<usize>,
        delay: Duration,
    }

    impl ProcessControlPort for SlowFailure {
        fn spawn(
            &self,
            _: &[String],
            _: &Path,
            _: &WorkerEnv,
        ) -> Result<ProcessIdentity, SpawnError> {
            unimplemented!()
        }
        fn snapshot_descendants(&self, _: i32) -> Result<Vec<ProcessIdentity>, String> {
            unimplemented!()
        }
        fn group_members(&self, _: i32) -> Result<Vec<ProcessIdentity>, String> {
            unimplemented!()
        }
        fn inspect(&self, _: &ProcessIdentity) -> ProcessEvidence {
            unimplemented!()
        }
        fn signal_verified(&self, _: &ProcessIdentity, _: i32) -> SignalOutcome {
            unimplemented!()
        }
        fn signal_group(&self, _: i32, _: i32) -> SignalOutcome {
            unimplemented!()
        }
        fn reap(&self, _: i32) -> Option<i32> {
            None
        }
        fn run_probe(
            &self,
            _: &[String],
            _: &Path,
            _: &WorkerEnv,
            _: Duration,
        ) -> Result<ProbeOutcome, SpawnError> {
            self.calls.set(self.calls.get() + 1);
            std::thread::sleep(self.delay);
            exited_failure(7, "slow transient failure")
        }
    }

    const DECL_BODY: &str = r#"{"adapter":"adapter-a","adapter_version":"1.0.0",
        "runtime_version":"1.0.0","capabilities":["workspace_write"]}"#;

    fn exited_decl() -> Result<ProbeOutcome, SpawnError> {
        Ok(ProbeOutcome::Exited {
            stdout: DECL_BODY.as_bytes().to_vec(),
            success: true,
            exit_code: Some(0),
            stderr: Vec::new(),
            stderr_truncated: false,
        })
    }

    fn exited_failure(code: i32, stderr: &str) -> Result<ProbeOutcome, SpawnError> {
        Ok(ProbeOutcome::Exited {
            stdout: Vec::new(),
            success: false,
            exit_code: Some(code),
            stderr: stderr.as_bytes().to_vec(),
            stderr_truncated: false,
        })
    }

    /// #862: every public describe observer bounds the probe with the
    /// single-source outer bound — no stale local default remains.
    #[test]
    fn public_describe_observers_use_the_shared_outer_bound() {
        fn first_attempt_bound(run: impl FnOnce(&Sequenced)) -> Duration {
            let port = Sequenced::new(vec![
                exited_failure(1, "cold start"),
                exited_failure(1, "cold start"),
                exited_failure(1, "cold start"),
            ]);
            run(&port);
            let timeouts = port.timeouts.borrow();
            assert_eq!(timeouts.len(), DESCRIBE_PROBE_ATTEMPTS);
            timeouts[0]
        }

        let argv = vec!["worker".to_string()];
        let env = WorkerEnv::default();
        for bound in [
            first_attempt_bound(|port| {
                let _ = observe_worker_declaration(port, &argv, Path::new("/tmp"), &env);
            }),
            first_attempt_bound(|port| {
                let _ = observe_worker_declaration_with_argv(port, &argv, Path::new("/tmp"), &env);
            }),
            first_attempt_bound(|port| {
                let _ = observe_worker_declaration_v2(port, &argv, Path::new("/tmp"), &env);
            }),
            first_attempt_bound(|port| {
                let _ =
                    observe_worker_declaration_v2_with_argv(port, &argv, Path::new("/tmp"), &env);
            }),
        ] {
            assert!(
                bound <= DESCRIBE_PROBE_TIMEOUT
                    && bound > DESCRIBE_PROBE_TIMEOUT - Duration::from_millis(100),
                "observer bound {bound:?} is not the shared outer bound {DESCRIBE_PROBE_TIMEOUT:?}"
            );
        }
    }

    /// #862: a describe fixture whose cold start takes just over the
    /// old 5 s outer bound still answers inside the single-source outer
    /// bound — dispatch is not refused by a bound mismatch.
    #[cfg(unix)]
    #[test]
    fn issue_862_slow_describe_over_five_seconds_is_not_refused() {
        let argv = vec![
            "/bin/sh".to_string(),
            "-c".to_string(),
            format!("sleep 5.2; printf '%s' '{DECL_BODY}'"),
        ];
        let started = Instant::now();
        let observed = observe_worker_declaration(
            &crate::supervisor::PosixProcessControl,
            &argv,
            Path::new("/tmp"),
            &WorkerEnv::default(),
        )
        .expect("a >5 s cold start inside the shared outer bound must declare");
        assert_eq!(observed.adapter.as_str(), "adapter-a");
        assert!(
            started.elapsed() > Duration::from_secs(5),
            "the fixture must exceed the old 5 s outer bound: {:?}",
            started.elapsed()
        );
        assert!(
            started.elapsed() < DESCRIBE_PROBE_TIMEOUT,
            "the declaration must land inside the shared outer bound: {:?}",
            started.elapsed()
        );
    }

    /// #862 FIND-004: a retry only starts while the remaining outer
    /// budget covers a full worst-case shim attempt (inner + teardown).
    /// A slow first failure therefore exhausts as its own specific
    /// failure instead of launching a fresh shim whose 10 s inner
    /// deadline the endpoint then kills as an opaque timeout.
    #[test]
    fn a_slow_failure_is_not_retried_into_an_opaque_timeout() {
        // Consume past the retry budget (delays + per-attempt overhead)
        // so the remaining outer bound no longer covers a full shim
        // attempt plus the endpoint margin.
        let port = SlowFailure {
            calls: std::cell::Cell::new(0),
            delay: workloop_core::describe_budget::DESCRIBE_RETRY_BUDGET
                + Duration::from_millis(100),
        };
        let started = Instant::now();
        let why = observe_worker_declaration(
            &port,
            &["worker".into()],
            Path::new("/tmp"),
            &WorkerEnv::default(),
        )
        .expect_err("a slow failing probe is not selectable");
        assert_eq!(
            port.calls.get(),
            1,
            "a retry without room for a full shim attempt must not start"
        );
        assert!(
            why.contains("describe exited non-zero (exit 7)"),
            "the specific first failure is reported: {why}"
        );
        assert!(!why.contains("did not answer within"), "{why}");
        assert!(!why.contains("attempts exhausted"), "{why}");
        assert!(
            started.elapsed() < DESCRIBE_PROBE_TIMEOUT,
            "the slow failure stays inside the outer bound: {:?}",
            started.elapsed()
        );
    }

    /// #862 FIND-006: the retry guard must reserve the endpoint-side
    /// spawn margin too — remaining budget that covers only the shim's
    /// worst attempt (without the margin) could still let the endpoint
    /// kill the retry as an opaque timeout.
    #[test]
    fn retry_requires_a_full_attempt_budget_including_spawn_margin() {
        let port = Sequenced::new(vec![exited_failure(1, "cold start"), exited_decl()]);
        let timeout =
            DESCRIBE_PROBE_RETRY_DELAY + DESCRIBE_RETRY_MIN_REMAINING - Duration::from_millis(100);
        let why = observe_worker_declaration_within(
            &port,
            &["worker".into()],
            Path::new("/tmp"),
            &WorkerEnv::default(),
            timeout,
        )
        .expect_err("remaining budget short of the margin must not retry");
        assert_eq!(
            port.calls.get(),
            1,
            "a retry without the full attempt + margin budget must not start"
        );
        assert!(why.contains("describe exited non-zero (exit 1)"), "{why}");
        assert!(!why.contains("did not answer within"), "{why}");
    }

    /// #422 Canary flake: fresh probe spawns under parallel test load
    /// can each consume hundreds of milliseconds before the child runs.
    /// The per-attempt overhead reservation must keep all three bounded
    /// attempts admissible, so an unanswered declaration still reports
    /// `3 describe attempts exhausted` instead of stopping at 2/3 when
    /// host scheduling is slow.
    #[test]
    fn parallel_spawn_overhead_still_exhausts_the_bounded_attempts() {
        let port = SlowFailure {
            calls: std::cell::Cell::new(0),
            delay: Duration::from_millis(350),
        };
        let why = observe_worker_declaration(
            &port,
            &["worker".into()],
            Path::new("/tmp"),
            &WorkerEnv::default(),
        )
        .expect_err("an adapter that never answers is not selectable");
        assert_eq!(
            port.calls.get(),
            DESCRIBE_PROBE_ATTEMPTS,
            "parallel-load spawn overhead must not starve the bounded retries: {why}"
        );
        assert!(
            why.contains("3 describe attempts exhausted"),
            "the refusal names all bounded attempts spent: {why}"
        );
    }

    /// #580: a probe that does not answer on the first attempt is
    /// re-asked — a transient exit declares on the retry and the
    /// declaration proceeds as if the flake never happened.
    #[test]
    fn a_transient_describe_failure_is_retried_through_to_a_declaration() {
        for outcomes in [
            vec![exited_failure(1, "cold start"), exited_decl()],
            vec![Ok(ProbeOutcome::Bounded), exited_decl()],
            vec![
                Err(SpawnError::Refused {
                    reason: "text busy".into(),
                }),
                exited_decl(),
            ],
        ] {
            let port = Sequenced::new(outcomes);
            let observed = observe_worker_declaration(
                &port,
                &["worker".into()],
                Path::new("/tmp"),
                &WorkerEnv::default(),
            )
            .expect("a transient probe failure must not refuse the declaration");
            assert_eq!(observed.adapter.as_str(), "adapter-a");
            assert_eq!(port.calls.get(), 2, "one flake, one retry");
        }
    }

    /// #580: every attempt failing keeps the verdict fail-closed and
    /// the refusal names the bounded attempt count plus the last
    /// probe's exit status and stderr excerpt.
    #[test]
    fn a_describe_failure_exhausts_the_bounded_attempts() {
        let port = Sequenced::new(vec![
            exited_failure(7, "bwrap: execvp failed"),
            exited_failure(7, "bwrap: execvp failed"),
            exited_failure(7, "bwrap: execvp failed"),
        ]);
        let why = observe_worker_declaration(
            &port,
            &["worker".into()],
            Path::new("/tmp"),
            &WorkerEnv::default(),
        )
        .expect_err("an adapter that never answers is not selectable");
        assert_eq!(port.calls.get(), DESCRIBE_PROBE_ATTEMPTS);
        assert!(why.contains("describe exited non-zero (exit 7)"), "{why}");
        assert!(why.contains("bwrap: execvp failed"), "{why}");
        assert!(
            why.contains("3 describe attempts exhausted"),
            "the refusal names the spent budget: {why}"
        );
    }

    /// #580: a retry re-asks within the caller's bound, never a
    /// replenished one — each attempt gets the budget that remains,
    /// and an attempt that consumed the bound leaves nothing to retry
    /// with. A wedged worker therefore holds a dispatch pass for
    /// `timeout`, never `ATTEMPTS × timeout`.
    #[test]
    fn a_bound_consuming_attempt_is_not_retried() {
        let port = SlowBounded {
            calls: std::cell::Cell::new(0),
        };
        let started = std::time::Instant::now();
        let why = observe_worker_declaration_within(
            &port,
            &["worker".into()],
            Path::new("/tmp"),
            &WorkerEnv::default(),
            Duration::from_millis(120),
        )
        .expect_err("a wedged probe is not selectable");
        assert_eq!(
            port.calls.get(),
            1,
            "a bound-consuming attempt leaves nothing to retry with"
        );
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "one bounded attempt spends the whole deadline: {:?}",
            started.elapsed()
        );
        assert!(why.contains("did not answer within"), "{why}");
        // The leftover budget after a fast failure still shrinks per
        // attempt — never a fresh `timeout`.
        let port = Sequenced::new(vec![
            exited_failure(1, "cold start"),
            exited_failure(1, "cold start"),
            exited_failure(1, "cold start"),
        ]);
        let _ = observe_worker_declaration_within(
            &port,
            &["worker".into()],
            Path::new("/tmp"),
            &WorkerEnv::default(),
            DESCRIBE_PROBE_TIMEOUT,
        );
        let timeouts = port.timeouts.borrow();
        assert_eq!(timeouts.len(), 3);
        assert!(
            timeouts[1] < timeouts[0] && timeouts[2] < timeouts[1],
            "{timeouts:?}"
        );
    }

    /// Attempts that failed differently are each named — the first
    /// failing mode (timeout vs non-zero) is diagnostic, never folded
    /// into the last one.
    #[test]
    fn distinct_attempt_failures_are_all_recorded() {
        let port = Sequenced::new(vec![
            Ok(ProbeOutcome::Bounded),
            exited_failure(3, "mount failed"),
            Err(SpawnError::Refused {
                reason: "no such program".into(),
            }),
        ]);
        let why = observe_worker_declaration(
            &port,
            &["worker".into()],
            Path::new("/tmp"),
            &WorkerEnv::default(),
        )
        .expect_err("no attempt answered");
        assert!(why.contains("did not answer within"), "{why}");
        assert!(why.contains("exit 3"), "{why}");
        assert!(why.contains("spawn refused: no such program"), "{why}");
    }

    /// A probe that answers is never re-asked: a successful exit with
    /// a body that is not a declaration is a content failure — the
    /// retry budget only covers the probe not answering.
    #[test]
    fn an_answered_but_malformed_describe_is_not_retried() {
        let port = Sequenced::new(vec![Ok(ProbeOutcome::Exited {
            stdout: b"not json".to_vec(),
            success: true,
            exit_code: Some(0),
            stderr: Vec::new(),
            stderr_truncated: false,
        })]);
        let why = observe_worker_declaration(
            &port,
            &["worker".into()],
            Path::new("/tmp"),
            &WorkerEnv::default(),
        )
        .expect_err("a non-declaration body refuses");
        assert_eq!(port.calls.get(), 1, "content outcomes stay single-shot");
        assert!(why.contains("not JSON"), "{why}");
    }

    /// #810: a bound-elapsed probe is classified `probe_timeout`; a
    /// non-zero exit without a shim timeout classification is a
    /// `declaration_failed`. The remediation differs even though both
    /// remain fail-closed `adapter.declaration_unavailable` refusals.
    #[test]
    fn issue_810_probe_timeout_and_declaration_failure_are_classified() {
        let timeout_port = SlowBounded {
            calls: std::cell::Cell::new(0),
        };
        let timeout = observe_worker_declaration_within(
            &timeout_port,
            &["worker".into()],
            Path::new("/tmp"),
            &WorkerEnv::default(),
            Duration::from_millis(120),
        )
        .expect_err("a wedged probe has no declaration");
        assert!(timeout.starts_with("probe_timeout:"), "{timeout}");
        assert!(!timeout.contains("declaration_failed:"), "{timeout}");

        let failed_port = Sequenced::new(vec![
            exited_failure(7, "missing runtime"),
            exited_failure(7, "missing runtime"),
            exited_failure(7, "missing runtime"),
        ]);
        let failed = observe_worker_declaration(
            &failed_port,
            &["worker".into()],
            Path::new("/tmp"),
            &WorkerEnv::default(),
        )
        .expect_err("a failing probe has no declaration");
        assert!(failed.starts_with("declaration_failed:"), "{failed}");
        assert!(!failed.starts_with("probe_timeout:"), "{failed}");

        // A shim sub-probe timeout crosses the process boundary as its
        // own class token instead of flattening into declaration_failed.
        let inner_timeout_port = Sequenced::new(vec![
            exited_failure(
                1,
                "adapter.declaration_unavailable: probe_timeout: delegate describe did not answer within 11s",
            ),
            exited_failure(
                1,
                "adapter.declaration_unavailable: probe_timeout: delegate describe did not answer within 11s",
            ),
            exited_failure(
                1,
                "adapter.declaration_unavailable: probe_timeout: delegate describe did not answer within 11s",
            ),
        ]);
        let inner_timeout = observe_worker_declaration(
            &inner_timeout_port,
            &["worker".into()],
            Path::new("/tmp"),
            &WorkerEnv::default(),
        )
        .expect_err("an inner timeout has no declaration");
        assert!(
            inner_timeout.starts_with("probe_timeout:"),
            "{inner_timeout}"
        );
        assert!(
            inner_timeout.contains("delegate describe did not answer"),
            "{inner_timeout}"
        );
    }

    /// #810: aggregate exhaustion over mixed attempts is classified
    /// `declaration_failed` when any attempt observed a real declaration
    /// failure; only an all-timeout exhaustion stays `probe_timeout`.
    #[test]
    fn issue_810_mixed_attempt_exhaustion_is_declaration_failed() {
        let port = Sequenced::new(vec![
            Ok(ProbeOutcome::Bounded),
            exited_failure(3, "mount failed"),
            exited_failure(3, "mount failed"),
        ]);
        let why = observe_worker_declaration(
            &port,
            &["worker".into()],
            Path::new("/tmp"),
            &WorkerEnv::default(),
        )
        .expect_err("mixed exhaustions have no declaration");
        assert!(why.starts_with("declaration_failed:"), "{why}");
        assert!(why.contains("probe_timeout:"), "{why}");
        assert!(why.contains("describe exited non-zero (exit 3)"), "{why}");
        assert!(why.contains("3/3 bounded attempts"), "{why}");

        let failures = vec![
            "probe_timeout: describe did not answer within 1s".to_string(),
            "probe_timeout: describe did not answer within 1s".to_string(),
        ];
        let all_timeout = describe_attempts_exhausted(&failures);
        assert!(all_timeout.starts_with("probe_timeout:"), "{all_timeout}");
    }

    /// #810: a timeout retry that observes a genuinely changed capability
    /// still surfaces the changed declaration; binding selection then
    /// refuses the drift — a transient timeout is never converted into a
    /// reduced binding that silently passes.
    #[test]
    fn issue_810_timeout_retry_capability_change_still_fails_binding_check() {
        let argv = vec!["worker".into()];
        let stored = declaration("adapter-a", "1.0.0").binding(&argv);
        let mut changed = declaration("adapter-a", "1.0.0");
        changed.roles = vec!["review".into()];
        let port = Sequenced::new(vec![
            Ok(ProbeOutcome::Bounded),
            Ok(ProbeOutcome::Exited {
                stdout: serde_json::to_vec(&serde_json::json!({
                    "adapter": "adapter-a",
                    "adapter_version": "1.0.0",
                    "runtime_version": "1.0.0",
                    "protocol_versions": ["taisan.worker/1"],
                    "roles": ["review"],
                    "capabilities": ["workspace_write"],
                }))
                .unwrap(),
                success: true,
                exit_code: Some(0),
                stderr: Vec::new(),
                stderr_truncated: false,
            }),
        ]);
        let observed =
            observe_worker_declaration(&port, &argv, Path::new("/tmp"), &WorkerEnv::default())
                .expect("the fresh retry declares its actual capability surface");
        assert_eq!(observed.roles, vec!["review".to_string()]);
        assert_eq!(port.calls.get(), 2);
        match select_adapter(&observed, &stored) {
            AdapterSelection::ConfigurationRepair { reason } => {
                assert!(reason.contains("capability.digest_mismatch"), "{reason}");
            }
            other => panic!("expected configuration repair, got {other:?}"),
        }
    }

    #[test]
    fn describe_exit_detail_is_bounded_and_single_line() {
        // The proven status is named; an unproven one is never
        // invented.
        assert_eq!(
            describe_exit_detail(Some(2), b"", false),
            "describe exited non-zero (exit 2)"
        );
        assert_eq!(
            describe_exit_detail(None, b"", false),
            "describe exited non-zero (no proven exit status)"
        );
        // stderr is untrusted worker output: control characters —
        // newlines included — can never forge extra record lines, and
        // the excerpt is bounded on a char boundary.
        let detail = describe_exit_detail(Some(2), b"first\nsecond\x07third", false);
        assert!(detail.contains("stderr: first"), "{detail}");
        assert!(!detail.contains('\n'), "{detail}");
        let over = describe_exit_detail(
            Some(1),
            "x".repeat(DESCRIBE_STDERR_DETAIL_BYTES * 3).as_bytes(),
            true,
        );
        assert!(over.contains("[stderr truncated]"), "{over}");
        assert!(
            over.len() < DESCRIBE_STDERR_DETAIL_BYTES + 80,
            "the reason stays record-sized: {}",
            over.len()
        );
        // The bound applies to the rendered excerpt: a marker is wider
        // than the raw control byte it replaces, so a stream of control
        // characters cannot inflate the record past the bound.
        let controls =
            describe_exit_detail(Some(1), &[b'\x01'; DESCRIBE_STDERR_DETAIL_BYTES], false);
        assert!(
            controls.len() < DESCRIBE_STDERR_DETAIL_BYTES + 80,
            "a control-heavy stream still stays record-sized: {}",
            controls.len()
        );
        // Forging characters beyond `Cc` are flattened too: the
        // Unicode line/paragraph separators and the bidi/invisible
        // format controls can never break the line or reorder the
        // rendered excerpt (#580).
        let forged = describe_exit_detail(
            Some(2),
            "plain\u{2028}forged\u{2029}line\u{202E}esrever\u{200B}\u{0890}\u{17B4}\u{17B5}tail"
                .as_bytes(),
            false,
        );
        assert!(
            !forged.contains([
                '\u{2028}', '\u{2029}', '\u{202E}', '\u{200B}', '\u{0890}', '\u{17B4}', '\u{17B5}'
            ]),
            "{forged}"
        );
        assert!(forged.contains("stderr: plain"), "{forged}");
        // Ordinary multibyte text still renders unchanged.
        assert!(
            describe_exit_detail(Some(2), "héllo wörld".as_bytes(), false).contains("héllo wörld")
        );
        // An incomplete capture is never reported as a clean empty
        // stream: the drain-grace path returns an empty buffer with the
        // truncation flag, and the marker still lands in the reason.
        let drained_empty = describe_exit_detail(Some(1), b"", true);
        assert!(
            drained_empty.contains("[stderr truncated]"),
            "{drained_empty}"
        );
        assert!(!drained_empty.contains("stderr:"), "{drained_empty}");
        // An excerpt clipped by the detail bound is flagged too —
        // the capture was complete but the record could not hold it.
        let clipped_only = describe_exit_detail(
            Some(1),
            "y".repeat(DESCRIBE_STDERR_DETAIL_BYTES * 2).as_bytes(),
            false,
        );
        assert!(
            clipped_only.contains("[stderr truncated]"),
            "{clipped_only}"
        );
        // An empty stream contributes no stderr clause at all.
        assert_eq!(
            describe_exit_detail(Some(9), b"  \n ", false),
            "describe exited non-zero (exit 9)"
        );
    }
}
