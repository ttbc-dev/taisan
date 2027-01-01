//! `taisan-worker-cloud-review` — a `taisan.worker.declaration/1` +
//! `taisan.worker.request/2` + `taisan.worker.report/2` Worker over the
//! argv-v2 transport that executes `review` invocations on the proven
//! Cloud Run review lane (bundle → GCS → Cloud Run job → collected
//! results) instead of a local model runtime.
//!
//! The endpoint's `worker_argv` is a single descriptor for every
//! remote role, so this shim fronts all of them: `task.kind ==
//! "code_review"` goes to the cloud lane; every other role is spawned
//! through the configured `--delegate` argv unchanged (the real local
//! Worker). A review never falls back to a local runtime — every
//! failure is a typed `report.json` with a closed §6.2 reason.
//!
//! Transport (exactly two commands, no shell, no stdin protocol):
//!
//! ```text
//! taisan-worker-cloud-review [flags] describe
//! taisan-worker-cloud-review [flags] run --request <path> --out <dir>
//! ```
//!
//! Flags bound by installation config (`worker_argv`):
//!   --runtime-auth <path>        staged env-style credential file
//!                                (default /taisan/runtime-auth):
//!                                GH_TOKEN=<token>                   — gh api
//!                                GOOGLE_APPLICATION_CREDENTIALS_JSON=<sa json>
//!                                  or GOOGLE_APPLICATION_CREDENTIALS=<path>
//!   --provider-config <path>     JSON bindings/1 doc (default
//!                                /taisan/provider-config); the shim's
//!                                lane config lives in its adapter-owned
//!                                `cloud_review` extension member
//!   --cwctl <argv0>              cwctl executable (default `cwctl`)
//!   --coding-worker <argv0>      coding-worker executable (default
//!                                `coding-worker`; for a node install use
//!                                `--coding-worker node --coding-worker-arg
//!                                <dist/src/cli.js>`)
//!   --coding-worker-arg <arg>    leading argv for --coding-worker
//!   --gh <argv0>                 gh executable (default `gh`)
//!   --delegate <arg>             one element of the delegate Worker
//!                                argv for non-review roles (repeatable,
//!                                in order)
//!   --bind <path>                mount hint only: kept in argv so the
//!                                supervisor's extra-binds mounts it —
//!                                the shim never reads it
//!
//! `describe` is effect-free and bounded: it probes `cwctl --version`
//! under a short deadline, folds in the delegate's declaration when a
//! delegate is configured, and prints one declaration JSON object.

use std::{
    env, fs,
    io::Read,
    path::{Path, PathBuf},
    process::exit,
    time::{Duration, Instant},
};

use serde_json::json;
use workloop_core::describe_budget::{
    CLOUD_REVIEW_DESCRIBE_SHIM_WORST_BOUND, CWCTL_DESCRIBE_PROBE_TIMEOUT_MILLIS,
    DELEGATE_DESCRIBE_ATTEMPT_TIMEOUT, DELEGATE_DESCRIBE_ATTEMPTS,
    DELEGATE_DESCRIBE_MAX_RETRY_DELAY_MILLIS, DELEGATE_DESCRIBE_MIN_ATTEMPT_MILLIS,
    DELEGATE_DESCRIBE_RETRY_DELAY_MILLIS, DELEGATE_DESCRIBE_TIMEOUT_ATTEMPTS,
    DELEGATE_DESCRIBE_TOTAL_WAIT, DESCRIBE_INNER_BUDGET, DescribeProbeFailureClass,
    classified_describe_failure, classify_describe_failure_message,
};
use workloop_core::worker_v2::{
    TaskBody, WORKER_DECLARATION_V1_FORMAT, WORKER_REPORT_V2_FORMAT, WORKER_REQUEST_V2_FORMAT,
    WorkerRequestV2,
};

mod lane;
mod procutil;
mod report;

use lane::CloudConfig;

const SANDBOX_RUNTIME_AUTH: &str = "/taisan/runtime-auth";
/// The delegate's own credential path — distinct from the cloud
/// lane's staged file. An endpoint binds ONE `credential_ref` for
/// every role (worker-protocol.md §Credential delivery): on a
/// cloud-cred-bound endpoint `/taisan/runtime-auth` holds the lane's
/// KEY=VALUE env file, and a delegate reading it as its model
/// credential would send cloud secrets to the model API. The
/// delegate is therefore pointed at a path the cloud lane never
/// writes; operators serving coding roles stage the delegate's
/// credential there (or name it with --delegate-runtime-auth).
const SANDBOX_DELEGATE_RUNTIME_AUTH: &str = "/taisan/delegate-runtime-auth";
const SANDBOX_PROVIDER_CONFIG: &str = "/taisan/provider-config";
/// Bytes the request body itself may occupy — requests are small; a
/// corrupt giant file fails fast instead of being parsed.
const MAX_REQUEST_BYTES: u64 = 16 * 1024 * 1024;

const USAGE: &str = "taisan-worker-cloud-review [--runtime-auth <path>] \
[--provider-config <path>] [--cwctl <argv0>] [--coding-worker <argv0>] \
[--coding-worker-arg <arg>]... [--gh <argv0>] [--delegate <arg>]... \
[--bind <path>]... [--delegate-runtime-auth <path>] \
<describe | run --request <path> --out <dir> | --version>";

/// The closed, fail-closed invocation flags. Everything not listed is
/// rejected — a mistyped flag must never silently reshape the launch.
/// `--bind` values are pure mount declarations for the supervisor's
/// extra-binds; the shim intentionally never opens them itself.
pub(crate) struct Config {
    pub(crate) runtime_auth: PathBuf,
    /// The delegate's own credential path — never `runtime_auth` (the
    /// cloud lane's staged file); see SANDBOX_DELEGATE_RUNTIME_AUTH.
    pub(crate) delegate_runtime_auth: PathBuf,
    pub(crate) provider_config: PathBuf,
    pub(crate) cwctl: String,
    pub(crate) coding_worker: Vec<String>,
    pub(crate) gh: String,
    pub(crate) delegate: Vec<String>,
    pub(crate) state_root: PathBuf,
}

fn parse_args(args: &[String]) -> Result<(Config, Vec<String>), String> {
    let mut cfg = Config {
        runtime_auth: PathBuf::from(SANDBOX_RUNTIME_AUTH),
        delegate_runtime_auth: PathBuf::from(SANDBOX_DELEGATE_RUNTIME_AUTH),
        provider_config: PathBuf::from(SANDBOX_PROVIDER_CONFIG),
        cwctl: "cwctl".into(),
        coding_worker: vec!["coding-worker".into()],
        gh: "gh".into(),
        delegate: Vec::new(),
        state_root: env::temp_dir().join("cwctl-state"),
    };
    let mut cw_argv_set = false;
    let mut i = 0;
    while i < args.len() {
        let value = |i: usize| -> Result<&String, String> {
            args.get(i + 1)
                .ok_or_else(|| format!("{} needs a value", args[i]))
        };
        match args[i].as_str() {
            "--runtime-auth" => cfg.runtime_auth = PathBuf::from(value(i)?),
            "--delegate-runtime-auth" => cfg.delegate_runtime_auth = PathBuf::from(value(i)?),
            "--provider-config" => cfg.provider_config = PathBuf::from(value(i)?),
            "--cwctl" => cfg.cwctl = value(i)?.clone(),
            "--gh" => cfg.gh = value(i)?.clone(),
            "--coding-worker" => {
                if !cw_argv_set {
                    cfg.coding_worker.clear();
                    cw_argv_set = true;
                }
                cfg.coding_worker.push(value(i)?.clone());
            }
            "--coding-worker-arg" => cfg.coding_worker.push(value(i)?.clone()),
            "--delegate" => cfg.delegate.push(value(i)?.clone()),
            "--bind" => {
                let _ = value(i)?; // mount declaration only
            }
            "--state-root" => cfg.state_root = PathBuf::from(value(i)?),
            _token => break, // first non-flag is the subcommand
        }
        i += 2;
    }
    Ok((cfg, args[i..].to_vec()))
}

fn main() {
    let args: Vec<String> = env::args().skip(1).collect();
    let code = match parse_args(&args) {
        Err(e) => {
            eprintln!("{e}\n{USAGE}");
            2
        }
        Ok((cfg, tail)) => match tail.first().map(String::as_str) {
            Some("describe") if tail.len() == 1 => cmd_describe(&cfg),
            Some("--version") if tail.len() == 1 => cmd_version(&cfg),
            Some("run") => cmd_run(&cfg, &tail[1..]),
            _ => {
                eprintln!("{USAGE}");
                2
            }
        },
    };
    exit(code);
}

/// The cloud lane's declared runtime version — `cwctl --version`
/// (clap prints `<name> <semver>`; the tail is the version triple the
/// preflight reads). Bounded by the caller's shared inner describe
/// deadline, so a slow probe is reported as a specific cwctl failure
/// before the endpoint's outer bound can cut off the whole process.
fn probe_cwctl_version(cfg: &Config, deadline: Instant) -> Result<String, String> {
    let budget = deadline.saturating_duration_since(Instant::now());
    let out = procutil::run_with_env_deadline(
        std::slice::from_ref(&cfg.cwctl),
        &["--version".to_string()],
        &[],
        Some(deadline),
        8 * 1024,
    )
    .map_err(|e| classified_describe_failure(DescribeProbeFailureClass::DeclarationFailed, e))?;
    if out.timed_out {
        return Err(classified_describe_failure(
            DescribeProbeFailureClass::ProbeTimeout,
            format!("cwctl --version did not answer within {budget:?}"),
        ));
    }
    if !out.success {
        return Err(classified_describe_failure(
            DescribeProbeFailureClass::DeclarationFailed,
            format!("cwctl --version exited {}", out.status_text()),
        ));
    }
    let line = out
        .stdout_text()
        .lines()
        .find(|l| !l.trim().is_empty())
        .unwrap_or("")
        .trim()
        .to_string();
    if line.is_empty() {
        return Err(classified_describe_failure(
            DescribeProbeFailureClass::DeclarationFailed,
            "empty cwctl --version output",
        ));
    }
    Ok(line.chars().take(256).collect())
}

fn cmd_version(cfg: &Config) -> i32 {
    match probe_cwctl_version(cfg, Instant::now() + DESCRIBE_INNER_BUDGET) {
        Ok(v) => {
            println!("{v}");
            0
        }
        Err(e) => {
            eprintln!("cwctl probe failed: {e}");
            1
        }
    }
}

/// The bounded retry policy for the delegate `describe` sub-probe.
/// Production uses the single-sourced constants in `describe_budget`
/// (#810); tests scale the windows down so timeout/retry behavior is
/// exercised without multi-second sleeps.
#[derive(Debug, Clone, Copy)]
struct DelegateProbePolicy {
    attempts: usize,
    timeout_attempts: usize,
    attempt_timeout: Duration,
    total_wait: Duration,
    retry_delay: Duration,
    max_retry_delay: Duration,
    min_attempt: Duration,
}

impl Default for DelegateProbePolicy {
    fn default() -> Self {
        Self {
            attempts: DELEGATE_DESCRIBE_ATTEMPTS,
            timeout_attempts: DELEGATE_DESCRIBE_TIMEOUT_ATTEMPTS,
            attempt_timeout: DELEGATE_DESCRIBE_ATTEMPT_TIMEOUT,
            total_wait: DELEGATE_DESCRIBE_TOTAL_WAIT,
            retry_delay: Duration::from_millis(DELEGATE_DESCRIBE_RETRY_DELAY_MILLIS),
            max_retry_delay: Duration::from_millis(DELEGATE_DESCRIBE_MAX_RETRY_DELAY_MILLIS),
            min_attempt: Duration::from_millis(DELEGATE_DESCRIBE_MIN_ATTEMPT_MILLIS),
        }
    }
}

/// Bounded probe of the delegate's own `describe` — its declared role
/// set is unioned into ours so the endpoint keeps serving non-review
/// roles through delegation. Capability and readiness are separate: no
/// configured delegate is a genuine review-only capability
/// (`Ok(None)`), while a configured delegate that cannot answer is
/// `Err` (`adapter.declaration_unavailable`) — never a fabricated
/// reduced declaration that looks like a real capability shrink (#870).
///
/// A fast transient failure is retried with bounded backoff; a timed-out
/// probe is a transient `probe_timeout` readiness failure and is retried
/// up to `DELEGATE_DESCRIBE_TIMEOUT_ATTEMPTS` times (#810). Each attempt
/// gets its own bounded window derived from the shared inner sub-probe
/// budget plus a short handoff allowance, and every window plus backoff
/// stays inside one total delegate wait budget, so a retry never
/// replenishes the bound. A declaration failure (`declaration_failed`:
/// non-zero exit, invalid/role-less JSON, spawn failure) is retried up to
/// the existing bounded attempts and never converted into a reduced
/// capability declaration.
fn probe_delegate_declaration(
    cfg: &Config,
    deadline: Instant,
    policy: DelegateProbePolicy,
) -> Result<Option<serde_json::Value>, String> {
    if cfg.delegate.is_empty() {
        return Ok(None);
    }
    // Track the bounded *wait* budget separately from per-attempt
    // teardown: a timed-out attempt's SIGTERM→SIGKILL grace happens after
    // its wait window and must not shrink the next attempt's advertised
    // window (#810 FIND-002). The caller's wall deadline still caps the
    // whole sequence and the outer bound accounts every teardown.
    let mut wait_left = policy
        .total_wait
        .min(deadline.saturating_duration_since(Instant::now()));
    let mut failures: Vec<String> = Vec::new();
    let mut timeout_attempts = 0usize;
    let mut delay = policy.retry_delay;
    loop {
        let attempt = failures.len() + 1;
        let now = Instant::now();
        let wall_left = deadline.saturating_duration_since(now);
        let budget = policy.attempt_timeout.min(wait_left).min(wall_left);
        let attempt_deadline = now + budget;
        let (class, failure) = match procutil::run_with_env_deadline(
            &cfg.delegate,
            &["describe".to_string()],
            &[],
            Some(attempt_deadline),
            64 * 1024,
        ) {
            Ok(out) if out.timed_out => (
                DescribeProbeFailureClass::ProbeTimeout,
                format!("delegate describe did not answer within {budget:?}"),
            ),
            Ok(out) if !out.success => {
                // Preserve a delegate shim's own sub-probe class token
                // across the process boundary (#810).
                let class =
                    classify_describe_failure_message(&String::from_utf8_lossy(&out.stderr_tail));
                (
                    class,
                    format!("delegate describe exited {}", out.status_text()),
                )
            }
            Ok(out) => match serde_json::from_str::<serde_json::Value>(out.stdout_text().trim()) {
                Ok(value) => match validate_delegate_declaration(value) {
                    Ok(value) => return Ok(Some(value)),
                    Err(why) => (
                        DescribeProbeFailureClass::DeclarationFailed,
                        format!("delegate describe declaration invalid: {why}"),
                    ),
                },
                Err(e) => (
                    DescribeProbeFailureClass::DeclarationFailed,
                    format!("delegate describe output is not JSON: {e}"),
                ),
            },
            Err(e) => (
                DescribeProbeFailureClass::DeclarationFailed,
                format!("delegate describe spawn failed: {e}"),
            ),
        };
        if class == DescribeProbeFailureClass::ProbeTimeout {
            timeout_attempts += 1;
        }
        failures.push(classified_describe_failure(class, failure));
        // Charge only the attempt's wait window against the wait budget,
        // never the post-deadline teardown wall-clock.
        let waited = now.elapsed().min(budget);
        wait_left = wait_left.saturating_sub(waited);
        let backoff = delay.min(policy.max_retry_delay);
        let wall_left = deadline.saturating_duration_since(Instant::now());
        // Every retry must be able to grant a full attempt window
        // (inner budget + bounded teardown + spawn slack); a shrunken
        // window would kill a healthy delegate as an opaque probe_timeout
        // (pi-review round-2 FIND-003 / round-4 FIND-002). The scheduling
        // slack in the total wait budget keeps fast-then-timeout retries
        // admissible.
        let required = policy.attempt_timeout.max(policy.min_attempt);
        let retry_fits = wait_left > backoff
            && wait_left - backoff >= required
            && wall_left > backoff
            && wall_left - backoff >= required;
        if attempt >= policy.attempts || timeout_attempts >= policy.timeout_attempts || !retry_fits
        {
            // Report attempts against the bound that actually ended the
            // sequence: the timeout-attempt cap when it stopped the loop
            // before the total attempt cap, otherwise the total attempt
            // cap in force for this probe policy (#810 shadow-verdict
            // round 2). A budget-gate stop keeps the nominal total cap.
            let bound = if attempt >= policy.attempts {
                policy.attempts
            } else if timeout_attempts >= policy.timeout_attempts {
                // The timeout cap ended the sequence: no further attempt
                // is admissible, so the spent attempt count is the bound
                // (never a denominator smaller than the numerator even
                // for a policy with attempts > timeout_attempts + 1).
                attempt
            } else {
                policy.attempts
            };
            return Err(delegate_attempts_exhausted(&failures, bound));
        }
        std::thread::sleep(backoff);
        wait_left = wait_left.saturating_sub(backoff);
        delay = delay.saturating_mul(2).min(policy.max_retry_delay);
    }
}

/// A configured delegate must answer with a JSON object declaring at
/// least one role (and string arrays for the other merged members). A
/// syntactically valid but role-less body is a parse/shape failure, not
/// a silent review-only degrade.
fn validate_delegate_declaration(value: serde_json::Value) -> Result<serde_json::Value, String> {
    let object = value
        .as_object()
        .ok_or_else(|| "output is not a JSON object".to_string())?;
    let roles = object
        .get("roles")
        .ok_or_else(|| "declaration omitted roles".to_string())?
        .as_array()
        .ok_or_else(|| "roles is not an array".to_string())?;
    if roles.is_empty()
        || roles
            .iter()
            .any(|v| v.as_str().is_none_or(|s| s.is_empty()))
    {
        return Err("roles is empty or contains a non-string".to_string());
    }
    for member in ["capabilities", "protocol_versions"] {
        if let Some(arr) = object.get(member) {
            let arr = arr
                .as_array()
                .ok_or_else(|| format!("{member} is not an array"))?;
            if arr.iter().any(|v| v.as_str().is_none()) {
                return Err(format!("{member} contains a non-string"));
            }
        }
    }
    Ok(value)
}

/// The refusal reason once bounded delegate attempts are spent: a
/// repeated failure reads as one failure with the attempt count; mixed
/// failures name each bounded attempt's outcome against `bound`, the
/// attempt cap that ended the sequence.
fn delegate_attempts_exhausted(failures: &[String], bound: usize) -> String {
    let attempts = failures.len();
    let last = failures.last().map(String::as_str).unwrap_or_default();
    if attempts == 1 {
        return last.to_string();
    }
    if failures.iter().all(|f| f == last) {
        format!("{last} ({attempts} delegate describe attempts exhausted)")
    } else {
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
                "delegate describe failed {attempts}/{bound} bounded attempts: {}",
                failures.join("; ")
            ),
        )
    }
}

fn build_declaration(cfg: &Config) -> Result<serde_json::Value, String> {
    build_declaration_within(cfg, Instant::now() + CLOUD_REVIEW_DESCRIBE_SHIM_WORST_BOUND)
}

fn build_declaration_within(cfg: &Config, deadline: Instant) -> Result<serde_json::Value, String> {
    build_declaration_with_policy(cfg, deadline, DelegateProbePolicy::default())
}

fn build_declaration_with_policy(
    cfg: &Config,
    deadline: Instant,
    policy: DelegateProbePolicy,
) -> Result<serde_json::Value, String> {
    // cwctl has its own short wait so a slow cwctl probe cannot consume
    // the delegate attempt window (#810).
    let cwctl_deadline =
        deadline.min(Instant::now() + Duration::from_millis(CWCTL_DESCRIBE_PROBE_TIMEOUT_MILLIS));
    let version = probe_cwctl_version(cfg, cwctl_deadline)
        .map_err(|e| format!("adapter.declaration_unavailable: {e}"))?;

    let mut roles: Vec<String> = vec!["review".into()];
    let mut capabilities: Vec<String> = [
        "invocation_transport.argv-v2",
        "process_control",
        "report_json",
        "workspace_read_only",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    let mut protocols: Vec<String> = vec![
        WORKER_REQUEST_V2_FORMAT.into(),
        WORKER_REPORT_V2_FORMAT.into(),
    ];
    if let Some(delegate) = probe_delegate_declaration(cfg, deadline, policy)
        .map_err(|e| format!("adapter.declaration_unavailable: {e}"))?
    {
        let merge = |member: &str, into: &mut Vec<String>| {
            if let Some(arr) = delegate.get(member).and_then(|v| v.as_array()) {
                for v in arr.iter().filter_map(|v| v.as_str()) {
                    if !into.iter().any(|x| x == v) {
                        into.push(v.to_string());
                    }
                }
            }
        };
        merge("roles", &mut roles);
        merge("capabilities", &mut capabilities);
        merge("protocol_versions", &mut protocols);
    }

    Ok(json!({
        "format_version": WORKER_DECLARATION_V1_FORMAT,
        "adapter": "taisan-worker-cloud-review",
        "adapter_version": env!("CARGO_PKG_VERSION"),
        "runtime": {"product": "cwctl-review-pilot", "version": version},
        "protocol_versions": protocols,
        "roles": roles,
        "capabilities": capabilities,
        "resume": "unsupported",
        "checkpoints": "none",
        "runtime_artifact_store": null,
        "local_retries": "none",
    }))
}

fn cmd_describe(cfg: &Config) -> i32 {
    match build_declaration(cfg) {
        Ok(declaration) => {
            println!(
                "{}",
                serde_json::to_string(&declaration).expect("declaration serializes")
            );
            0
        }
        // `adapter.declaration_unavailable` at the probe boundary — a
        // non-zero exit with a stderr note, never a fabricated
        // declaration.
        Err(e) => {
            eprintln!("{e}");
            1
        }
    }
}

// ----------------------------------------------------------------------
// run
// ----------------------------------------------------------------------

fn cmd_run(cfg: &Config, argv: &[String]) -> i32 {
    let (request_path, out_dir) = match parse_run_args(argv) {
        Ok(v) => v,
        Err(e) => {
            eprintln!("{e}\n{USAGE}");
            return 2;
        }
    };
    match run_invocation(cfg, &request_path, &out_dir) {
        Ok(code) => code,
        // Any failure before `report.json` is durable is the contract's
        // `absent` class — never a silently minted fallback report.
        Err(e) => {
            eprintln!("run failed: {e}");
            1
        }
    }
}

fn parse_run_args(argv: &[String]) -> Result<(PathBuf, PathBuf), String> {
    let mut request = None;
    let mut out = None;
    let mut i = 0;
    while i < argv.len() {
        match argv[i].as_str() {
            "--request" => {
                request = Some(PathBuf::from(
                    argv.get(i + 1).ok_or("--request needs a value")?,
                ));
                i += 2;
            }
            "--out" => {
                out = Some(PathBuf::from(argv.get(i + 1).ok_or("--out needs a value")?));
                i += 2;
            }
            other => return Err(format!("unexpected run argument {other}")),
        }
    }
    Ok((
        request.ok_or("run needs --request <path>")?,
        out.ok_or("run needs --out <dir>")?,
    ))
}

fn run_invocation(cfg: &Config, request_path: &Path, out_dir: &Path) -> Result<i32, String> {
    let request_bytes = read_bounded(request_path, MAX_REQUEST_BYTES)?;
    // Closed-schema parse + digest verification: a request that fails
    // never produces a process or a report — `absent`, by contract.
    let request =
        WorkerRequestV2::parse(&request_bytes).map_err(|e| format!("request rejected: {e:?}"))?;
    fs::create_dir_all(out_dir).map_err(|e| format!("create out dir: {e}"))?;

    match &request.task {
        TaskBody::CodeReview { .. } => {
            let input_dir = request_path
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .join("input");
            lane::run_review(cfg, &request, &input_dir, out_dir)
        }
        _ => run_delegate(cfg, &request, request_path, out_dir),
    }
}

/// Non-review roles: spawn the configured delegate Worker with the
/// exact argv-v2 tail and let it own `out/` — the shim only bounds the
/// wait. The delegate's environment is the contained allowlist minus
/// every credential-bearing name the cloud lane mints, so a delegated
/// launch can never observe cloud secrets it does not need.
fn run_delegate(
    cfg: &Config,
    request: &WorkerRequestV2,
    request_path: &Path,
    out_dir: &Path,
) -> Result<i32, String> {
    if cfg.delegate.is_empty() {
        let mut log = report::RuntimeLog::new();
        log.note(format!(
            "role '{}' is not handled by this adapter",
            serde_json::to_value(&request.role)
                .ok()
                .and_then(|v| v.as_str().map(str::to_string))
                .unwrap_or_else(|| format!("{:?}", request.role))
        ));
        let desc = log.finish(out_dir, request.budget.max_log_bytes).ok();
        report::write_typed(request, out_dir, "failed", "unsupported_role", desc)?;
        return Ok(0);
    }
    let env = procutil::ambient_env_sanitized();
    let deadline = request_deadline(
        request.budget.deadline_unix_seconds,
        request.budget.max_runtime_seconds,
        Instant::now(),
    );
    let tail = delegate_tail(cfg, request_path, out_dir);
    let outcome = procutil::run_with_env_deadline(&cfg.delegate, &tail, &env, deadline, 0);
    match outcome {
        Ok(out) if out.timed_out => {
            // The delegate may have written its report in the kill
            // window — only synthesize the deadline report when no
            // complete report/2 body landed (a torn write is not a
            // report), and never overwrite a finished one.
            if !delegate_report_present(out_dir, request) {
                let mut log = report::RuntimeLog::new();
                log.note("delegate exceeded the request deadline; killed");
                let desc = log.finish(out_dir, request.budget.max_log_bytes).ok();
                report::write_typed(request, out_dir, "limit_reached", "deadline_reached", desc)?;
            }
            Ok(1)
        }
        Ok(out) => Ok(if out.success { 0 } else { 1 }),
        Err(e) => Err(format!("delegate spawn: {e}")),
    }
}

// ----------------------------------------------------------------------
// shared helpers
// ----------------------------------------------------------------------

/// The delegate's argv tail — `run` plus the request/out paths, the
/// delegate's own credential path, and `--provider-config` when a
/// launch overrode the /taisan/ default so the delegate does not
/// silently fall back to defaults the supervisor never intended.
/// `cfg.runtime_auth` — the cloud lane's staged file — is NEVER
/// forwarded: the delegate must not consume it as its model
/// credential, so it is pointed at `delegate_runtime_auth` even at
/// the default (its own default would resolve to the cloud file).
fn delegate_tail(cfg: &Config, request_path: &Path, out_dir: &Path) -> Vec<String> {
    let mut tail = vec![
        "run".into(),
        "--request".into(),
        request_path.to_string_lossy().into_owned(),
        "--out".into(),
        out_dir.to_string_lossy().into_owned(),
        "--runtime-auth".into(),
        cfg.delegate_runtime_auth.to_string_lossy().into_owned(),
    ];
    if cfg.provider_config != Path::new(SANDBOX_PROVIDER_CONFIG) {
        tail.push("--provider-config".into());
        tail.push(cfg.provider_config.to_string_lossy().into_owned());
    }
    tail
}

/// `true` when `out/report.json` holds a complete `report/2` body the
/// delegate finished writing — classified against this request's
/// binding so a torn kill-window write or an envelope answering a
/// different invocation is not a report and must not suppress
/// deadline synthesis.
fn delegate_report_present(out_dir: &Path, request: &WorkerRequestV2) -> bool {
    let Ok(bytes) = read_bounded(
        &out_dir.join("report.json"),
        request.budget.max_report_bytes,
    ) else {
        return false;
    };
    let binding = workloop_core::worker_v2::ReportBinding {
        request_id: &request.request_id,
        invocation_id: &request.invocation_id,
        request_digest: &request.request_digest,
        role: request.role.clone(),
        invariant_set: None,
    };
    workloop_core::worker_v2::classify_report(&bytes, &binding, request.budget.max_report_bytes)
        .report
        .is_some()
}

pub(crate) fn read_bounded(path: &Path, cap: u64) -> Result<Vec<u8>, String> {
    // Worker- and child-writable paths are read under the repo's
    // never-follow convention: symlink_metadata plus a regular-file
    // gate, so a planted symlink or FIFO is a typed refusal, never a
    // follow or a blocking open.
    let meta = fs::symlink_metadata(path).map_err(|e| format!("{}: {e}", path.display()))?;
    if !meta.file_type().is_file() {
        return Err(format!("{}: not a regular file", path.display()));
    }
    let file = fs::File::open(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let mut bytes = Vec::new();
    file.take(cap + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| format!("{}: {e}", path.display()))?;
    if bytes.len() as u64 > cap {
        return Err(format!("{}: exceeds the {cap}-byte bound", path.display()));
    }
    Ok(bytes)
}

pub(crate) fn unix_deadline(deadline_unix_seconds: i64) -> Option<std::time::Instant> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let secs = deadline_unix_seconds - now;
    if secs <= 0 {
        return Some(std::time::Instant::now());
    }
    std::time::Instant::now().checked_add(Duration::from_secs(secs as u64))
}

/// The effective request deadline: the tighter of the absolute
/// `deadline_unix_seconds` and `started + max_runtime_seconds` — the
/// same shape the reference adapter computes, so a runtime-budgeted
/// request never outruns its declared runtime on either lane.
pub(crate) fn request_deadline(
    deadline_unix_seconds: i64,
    max_runtime_seconds: u64,
    started: std::time::Instant,
) -> Option<std::time::Instant> {
    let by_runtime = started.checked_add(Duration::from_secs(max_runtime_seconds));
    match (unix_deadline(deadline_unix_seconds), by_runtime) {
        (Some(abs), Some(rt)) => Some(abs.min(rt)),
        (d, None) | (None, d) => d,
    }
}

/// Provider bindings (`taisan.worker.bindings/1`) plus the adapter-owned
/// `cloud_review` extension member — the shim's lane configuration.
/// An absent file means nothing was staged; a present document must
/// parse or the launch refuses (same discipline as the reference
/// adapter).
pub(crate) fn load_cloud_config(cfg: &Config) -> Result<Option<CloudConfig>, String> {
    lane::load_cloud_config(&cfg.provider_config)
}

// ----------------------------------------------------------------------
// tests
// ----------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};
    use workloop_core::{
        domain::canonical_json,
        worker_v2::{WORKER_REQUEST_V2_FORMAT, request_v2_digest},
    };

    fn args(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    /// A request/2 body that parses — `request_digest` is computed over
    /// the canonical body minus the member, exactly as the boundary
    /// verifies it.
    pub(crate) fn request_json(role: &str, task: Value) -> Vec<u8> {
        let hex = "a".repeat(64);
        let mut req = json!({
            "format_version": WORKER_REQUEST_V2_FORMAT,
            "request_id": "exec-1:inv-1",
            "invocation_id": "inv-1",
            "store_id": "store-1",
            "work_id": "w-1",
            "execution_id": "exec-1",
            "role": role,
            "repository": {"host": "github.com", "repository": "owner/repo"},
            "base": {
                "repository": {"host": "github.com", "repository": "owner/repo"},
                "object": "b".repeat(40),
            },
            "spec": {"revision": 1, "digest": hex},
            "workspace": {
                "workspace_id": "ws-w-1", "mount": "/workspace",
                "read_only": role == "review" || role == "invariant_check",
            },
            "budget": {
                "deadline_unix_seconds": 4_000_000_000i64,
                "max_runtime_seconds": 600,
                "max_turns": 50,
                "max_report_bytes": 65536,
                "max_log_bytes": 65536,
                "max_verification_commands": 4,
                "max_continuation_refs": 4,
            },
            "required_capabilities": {
                "role": role,
                "protocol_versions": [
                    "taisan.worker.request/2", "taisan.worker.report/2"],
                "capabilities": [],
                "resume": "unsupported",
                "verification_egress_hosts": [],
            },
            "continuation": [],
            "task": task,
        });
        let digest = request_v2_digest(&canonical_json(&req));
        req["request_digest"] = json!(digest);
        canonical_json(&req)
    }

    pub(crate) fn review_task() -> Value {
        json!({
            "kind": "code_review",
            "target": {
                "change": "PR_kwDOABCDEF",
                "base": "c".repeat(40),
                "head": "d".repeat(40),
                "diff_digest": "e".repeat(64),
                "target_revision": "f".repeat(40),
            },
            "review_source": {
                "source": "review-source",
                "bytes": 100,
                "digest": "0".repeat(64),
                "source_revision": "rev-1",
            },
        })
    }

    fn coding_task() -> Value {
        json!({
            "kind": "coding",
            "goal": {"ref": "bodies/goal.md", "media_type": "text/markdown", "bytes": 10, "digest": "0".repeat(64)},
            "issues": [],
            "constraints": [],
            "verification_argv": [],
        })
    }

    fn write_request(dir: &Path, bytes: &[u8]) -> PathBuf {
        fs::create_dir_all(dir).unwrap();
        let p = dir.join("request.json");
        fs::write(&p, bytes).unwrap();
        p
    }

    pub(crate) fn test_cfg(tmp: &Path) -> Config {
        Config {
            runtime_auth: tmp.join("no-auth"),
            delegate_runtime_auth: tmp.join("no-delegate-auth"),
            provider_config: tmp.join("no-bindings"),
            cwctl: "definitely-not-cwctl".into(),
            coding_worker: vec!["definitely-not-coding-worker".into()],
            gh: "definitely-not-gh".into(),
            delegate: Vec::new(),
            state_root: tmp.join("state"),
        }
    }

    /// Deterministic fake `cwctl` for cloud-review tests: prints one
    /// fixed version line regardless of the host `/bin/echo` flavor
    /// (GNU echo and uutils coreutils echo disagree on `--version`).
    #[cfg(unix)]
    fn fake_cwctl(tmp: &Path) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let p = tmp.join("fake-cwctl.sh");
        if !p.exists() {
            fs::write(&p, "#!/bin/sh\nprintf '%s\\n' 'cwctl-test 1.2.3'\n").unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
        }
        p
    }

    fn test_probe_policy(
        attempt_ms: u64,
        total_ms: u64,
        retry_ms: u64,
        max_retry_ms: u64,
        min_ms: u64,
    ) -> DelegateProbePolicy {
        DelegateProbePolicy {
            attempts: DELEGATE_DESCRIBE_ATTEMPTS,
            timeout_attempts: DELEGATE_DESCRIBE_TIMEOUT_ATTEMPTS,
            attempt_timeout: Duration::from_millis(attempt_ms),
            total_wait: Duration::from_millis(total_ms),
            retry_delay: Duration::from_millis(retry_ms),
            max_retry_delay: Duration::from_millis(max_retry_ms),
            min_attempt: Duration::from_millis(min_ms),
        }
    }

    /// Serialize tests that exercise real bounded child-process waits so
    /// incidental parallel spawn contention cannot starve a fixture's
    /// attempt window. The explicit six-parallel regression keeps its own
    /// internal concurrency under this guard.
    fn timing_guard() -> std::sync::MutexGuard<'static, ()> {
        static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        LOCK.lock().unwrap_or_else(|poison| poison.into_inner())
    }

    /// Shadow-review R2-F3: worker-writable reads go through
    /// symlink_metadata + a regular-file gate — a planted symlink is a
    /// typed refusal, never a follow.
    #[cfg(unix)]
    #[test]
    fn read_bounded_refuses_a_symlink() {
        let dir = std::env::temp_dir().join(format!("cr-rb-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("real.json"), b"{}").unwrap();
        std::os::unix::fs::symlink(dir.join("real.json"), dir.join("link.json")).unwrap();
        let err = read_bounded(&dir.join("link.json"), 1024).unwrap_err();
        assert!(err.contains("not a regular file"), "{err}");
        assert_eq!(read_bounded(&dir.join("real.json"), 1024).unwrap(), b"{}");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn closed_flags_reject_unknown() {
        let (cfg, tail) = parse_args(&args(&[
            "--runtime-auth",
            "/x/auth",
            "--delegate",
            "/bin/w",
            "run",
            "--request",
            "/r",
            "--out",
            "/o",
        ]))
        .unwrap();
        assert_eq!(cfg.runtime_auth, PathBuf::from("/x/auth"));
        assert_eq!(cfg.delegate, vec!["/bin/w"]);
        assert_eq!(tail, args(&["run", "--request", "/r", "--out", "/o"]));
        // An unknown token becomes the tail — `main` then fails it.
        let (_c, tail) = parse_args(&args(&["--bogus", "x", "describe"])).unwrap();
        assert_eq!(tail[0], "--bogus");
    }

    #[test]
    fn review_without_bindings_reports_missing_input() {
        let tmp = env::temp_dir().join(format!("cr-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let req = write_request(&tmp, &request_json("review", review_task()));
        let out = tmp.join("out");
        let code = run_invocation(&test_cfg(&tmp), &req, &out).unwrap();
        assert_eq!(code, 0);
        let report: Value =
            serde_json::from_slice(&fs::read(out.join("report.json")).unwrap()).unwrap();
        assert_eq!(report["status"], "unavailable");
        assert_eq!(report["reason"]["code"], "missing_required_input");
        assert_eq!(report["request_id"], "exec-1:inv-1");
        assert!(report["report_digest"].is_string());
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn non_review_without_delegate_reports_unsupported_role() {
        let tmp = env::temp_dir().join(format!("cr-test2-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let req = write_request(&tmp, &request_json("coding", coding_task()));
        let out = tmp.join("out");
        let code = run_invocation(&test_cfg(&tmp), &req, &out).unwrap();
        assert_eq!(code, 0);
        let report: Value =
            serde_json::from_slice(&fs::read(out.join("report.json")).unwrap()).unwrap();
        assert_eq!(report["status"], "failed");
        assert_eq!(report["reason"]["code"], "unsupported_role");
        let _ = fs::remove_dir_all(&tmp);
    }

    #[cfg(unix)]
    #[test]
    fn delegate_passthrough_lets_delegate_own_the_out_dir() {
        let tmp = env::temp_dir().join(format!("cr-test3-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        // A fixture delegate that writes a minimal report to --out.
        let script = tmp.join("delegate.sh");
        fs::create_dir_all(&tmp).unwrap();
        fs::write(
            &script,
            "#!/bin/sh\nout=\"\"\nwhile [ $# -gt 0 ]; do\n  if [ \"$1\" = \"--out\" ]; then out=\"$2\"; fi\n  shift\ndone\nmkdir -p \"$out\"\necho '{\"status\":\"success\",\"reason\":{\"code\":\"completed\"}}' > \"$out/report.json\"\n",
        )
        .unwrap();
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();

        let mut cfg = test_cfg(&tmp);
        cfg.delegate = vec!["/bin/sh".into(), script.to_string_lossy().into()];
        let req = write_request(&tmp, &request_json("coding", coding_task()));
        let out = tmp.join("out");
        let code = run_invocation(&cfg, &req, &out).unwrap();
        assert_eq!(code, 0);
        let report: Value =
            serde_json::from_slice(&fs::read(out.join("report.json")).unwrap()).unwrap();
        // The delegate's own report passes through verbatim — the shim
        // writes nothing for it.
        assert_eq!(report["status"], "success");
        assert!(report.get("request_id").is_none());
        let _ = fs::remove_dir_all(&tmp);
    }

    #[cfg(unix)]
    #[test]
    fn delegate_deadline_writes_limit_report_only_when_absent() {
        let tmp = env::temp_dir().join(format!("cr-test4-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let script = tmp.join("slow-delegate.sh");
        fs::create_dir_all(&tmp).unwrap();
        fs::write(&script, "#!/bin/sh\nsleep 30\n").unwrap();
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();

        let mut cfg = test_cfg(&tmp);
        cfg.delegate = vec!["/bin/sh".into(), script.to_string_lossy().into()];
        // Past deadline → the delegate is killed and a typed
        // limit_reached report is synthesized.
        let mut body: Value =
            serde_json::from_slice(&request_json("coding", coding_task())).unwrap();
        body["budget"]["deadline_unix_seconds"] = json!(1);
        body.as_object_mut().unwrap().remove("request_digest");
        let digest = request_v2_digest(&canonical_json(&body));
        body["request_digest"] = json!(digest);
        let req = write_request(&tmp, &canonical_json(&body));
        let out = tmp.join("out");
        let code = run_invocation(&cfg, &req, &out).unwrap();
        assert_eq!(code, 1);
        let report: Value =
            serde_json::from_slice(&fs::read(out.join("report.json")).unwrap()).unwrap();
        assert_eq!(report["status"], "limit_reached");
        assert_eq!(report["reason"]["code"], "deadline_reached");
        let _ = fs::remove_dir_all(&tmp);
    }

    /// #870: capability and readiness are separate. With no delegate
    /// configured the review-only capability is genuine; a configured
    /// delegate that cannot answer is `adapter.declaration_unavailable`
    /// rather than a silently reduced review-only declaration.
    /// INV-010: a healthy delegate unions its declared surface, and a
    /// failed cwctl probe still fails closed.
    #[cfg(unix)]
    #[test]
    fn describe_unions_delegate_and_fails_closed() {
        let tmp = env::temp_dir().join(format!("cr-desc-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        use std::os::unix::fs::PermissionsExt;
        let make = |name: &str, body: &str| {
            let p = tmp.join(name);
            fs::write(&p, body).unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
            p
        };
        let cwctl = fake_cwctl(&tmp);
        let delegate = make(
            "delegate.sh",
            "#!/bin/sh\necho '{\"roles\":[\"review\",\"coding\",\"fix\"],\"capabilities\":[\"report_json\",\"workspace_read_write\"],\"protocol_versions\":[\"taisan.worker.request/2\"]}'\n",
        );
        let dead_delegate = make("dead.sh", "#!/bin/sh\nexit 3\n");

        let mut cfg = test_cfg(&tmp);
        cfg.cwctl = cwctl.to_string_lossy().into();
        cfg.delegate = vec!["/bin/sh".into(), delegate.to_string_lossy().into()];
        let decl = build_declaration(&cfg).unwrap();
        let roles = decl["roles"].as_array().unwrap();
        for r in ["review", "coding", "fix"] {
            assert!(roles.iter().any(|v| v == r), "missing role {r}");
        }
        assert!(
            decl["capabilities"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v == "workspace_read_write")
        );
        assert_eq!(decl["runtime"]["product"], "cwctl-review-pilot");
        assert_eq!(decl["format_version"], WORKER_DECLARATION_V1_FORMAT);

        // A configured delegate that fails is declaration-unavailable,
        // never a review-only success.
        cfg.delegate = vec!["/bin/sh".into(), dead_delegate.to_string_lossy().into()];
        let why =
            build_declaration(&cfg).expect_err("a failed configured delegate has no declaration");
        assert!(why.contains("adapter.declaration_unavailable"), "{why}");
        assert!(why.contains("delegate describe exited exit 3"), "{why}");

        // No configured delegate is a genuine review-only capability.
        cfg.delegate.clear();
        let decl = build_declaration(&cfg).unwrap();
        assert_eq!(decl["roles"], json!(["review"]));

        // A failed cwctl probe fails closed — no fabricated declaration.
        cfg.cwctl = "definitely-not-cwctl".into();
        assert!(build_declaration(&cfg).is_err());
        let _ = fs::remove_dir_all(&tmp);
    }

    /// #870: non-zero exit, invalid JSON, and a role-less/malformed
    /// delegate declaration all yield the explicit
    /// `adapter.declaration_unavailable` outcome — never a review-only
    /// success and never a stored degraded binding.
    #[cfg(unix)]
    #[test]
    fn issue_870_delegate_nonzero_parse_and_shape_failures_are_unavailable() {
        let tmp = env::temp_dir().join(format!("cr-870-fail-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        use std::os::unix::fs::PermissionsExt;
        let make = |name: &str, body: &str| {
            let p = tmp.join(name);
            fs::write(&p, body).unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
            p
        };
        let cwctl = fake_cwctl(&tmp);
        let nonzero = make(
            "nonzero.sh",
            "#!/bin/sh\necho 'delegate down' >&2\nexit 3\n",
        );
        let not_json = make("not-json.sh", "#!/bin/sh\necho 'not-json'\n");
        let no_roles = make("no-roles.sh", "#!/bin/sh\necho '{}'\n");
        let malformed = make("malformed.sh", "#!/bin/sh\necho '{\"roles\":\"coding\"}'\n");

        for (script, want) in [
            (nonzero, "delegate describe exited exit 3"),
            (not_json, "delegate describe output is not JSON"),
            (no_roles, "declaration omitted roles"),
            (malformed, "roles is not an array"),
        ] {
            let mut cfg = test_cfg(&tmp);
            cfg.cwctl = cwctl.to_string_lossy().into();
            cfg.delegate = vec!["/bin/sh".into(), script.to_string_lossy().into()];
            let deadline = Instant::now() + CLOUD_REVIEW_DESCRIBE_SHIM_WORST_BOUND;
            let why = build_declaration_within(&cfg, deadline)
                .expect_err("a broken configured delegate has no declaration");
            assert!(why.contains("adapter.declaration_unavailable"), "{why}");
            assert!(why.contains(want), "expected {want:?} in {why}");
        }
        let _ = fs::remove_dir_all(&tmp);
    }

    /// #870: a fast transient delegate failure is retried with bounded
    /// backoff inside the shared inner budget and still declares — the
    /// retry is a fresh probe, not a cached or reduced surface.
    #[cfg(unix)]
    #[test]
    fn issue_870_transient_delegate_failure_is_retried_with_bounded_backoff() {
        let _guard = timing_guard();
        let tmp = env::temp_dir().join(format!("cr-870-retry-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        use std::os::unix::fs::PermissionsExt;
        let make = |name: &str, body: &str| {
            let p = tmp.join(name);
            fs::write(&p, body).unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
            p
        };
        let cwctl = fake_cwctl(&tmp);
        let flag = tmp.join("flaked");
        let flaky = make(
            "flaky-delegate.sh",
            &format!(
                "#!/bin/sh\nif [ ! -f '{flag}' ]; then touch '{flag}'; exit 7; fi\necho '{{\"roles\":[\"review\",\"coding\",\"fix\"],\"capabilities\":[\"report_json\",\"workspace_write\"],\"protocol_versions\":[\"taisan.worker.request/2\"]}}'\n",
                flag = flag.display()
            ),
        );
        let mut cfg = test_cfg(&tmp);
        cfg.cwctl = cwctl.to_string_lossy().into();
        cfg.delegate = vec!["/bin/sh".into(), flaky.to_string_lossy().into()];
        let started = Instant::now();
        let decl = build_declaration_within(
            &cfg,
            Instant::now() + CLOUD_REVIEW_DESCRIBE_SHIM_WORST_BOUND,
        )
        .expect("a transient delegate failure is retried to a declaration");
        assert!(flag.exists(), "the first probe failed as scripted");
        assert!(
            started.elapsed()
                >= Duration::from_millis(
                    workloop_core::describe_budget::DELEGATE_DESCRIBE_RETRY_DELAY_MILLIS
                ),
            "the bounded backoff elapsed before the retry: {:?}",
            started.elapsed()
        );
        let roles = decl["roles"].as_array().unwrap();
        for role in ["review", "coding", "fix"] {
            assert!(
                roles.iter().any(|v| v == role),
                "missing role {role}: {roles:?}"
            );
        }
        let _ = fs::remove_dir_all(&tmp);
    }

    /// #870: a genuine delegate capability change is reflected verbatim
    /// on the next fresh `describe`, and the unchanged negotiation still
    /// refuses a request whose role the changed declaration lacks — no
    /// gate bypass and no silent flattening.
    #[cfg(unix)]
    #[test]
    fn issue_870_genuine_capability_change_is_reflected_and_still_refused() {
        let tmp = env::temp_dir().join(format!("cr-870-change-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        use std::os::unix::fs::PermissionsExt;
        let make = |name: &str, body: &str| {
            let p = tmp.join(name);
            fs::write(&p, body).unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
            p
        };
        let cwctl = fake_cwctl(&tmp);
        let decl_file = tmp.join("delegate-decl.json");
        let healthy = r#"{"roles":["review","coding","fix"],"capabilities":["report_json","workspace_write"],"protocol_versions":["taisan.worker.request/2"]}"#;
        fs::write(&decl_file, healthy).unwrap();
        let delegate = make(
            "delegate.sh",
            &format!("#!/bin/sh\ncat '{}'\n", decl_file.display()),
        );
        let mut cfg = test_cfg(&tmp);
        cfg.cwctl = cwctl.to_string_lossy().into();
        cfg.delegate = vec!["/bin/sh".into(), delegate.to_string_lossy().into()];

        let request = WorkerRequestV2::parse(&request_json("coding", coding_task())).unwrap();
        let declared = build_declaration(&cfg).unwrap();
        let parsed = workloop_core::worker_v2::WorkerDeclarationV1::parse(
            &serde_json::to_vec(&declared).unwrap(),
        )
        .unwrap();
        assert!(parsed.negotiate_v2(&request).is_ok());

        // A genuine capability change: the delegate now declares only
        // review. Each describe is fresh, and validation refuses the
        // coding request instead of bypassing the gate.
        fs::write(&decl_file, r#"{"roles":["review"]}"#).unwrap();
        let changed = build_declaration(&cfg).unwrap();
        assert_eq!(changed["roles"], json!(["review"]));
        let parsed = workloop_core::worker_v2::WorkerDeclarationV1::parse(
            &serde_json::to_vec(&changed).unwrap(),
        )
        .unwrap();
        let refusal = parsed
            .negotiate_v2(&request)
            .expect_err("a genuinely missing role must still refuse");
        assert!(
            refusal.to_string().contains("adapter.role_mismatch"),
            "{refusal}"
        );
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn request_deadline_is_the_tighter_of_absolute_and_runtime() {
        let started = Instant::now();
        // absolute deadline far out, runtime budget small → runtime wins
        let d = request_deadline(4_000_000_000, 60, started).unwrap();
        assert!(d <= started + Duration::from_secs(61));
        assert!(d > started + Duration::from_secs(55));
        // absolute deadline sooner → absolute wins
        let now_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let d = request_deadline(now_unix + 10, 3600, started).unwrap();
        assert!(d <= started + Duration::from_secs(11));
        // a spent deadline yields now, never a negative duration
        let d = request_deadline(1, 3600, started).unwrap();
        assert!(d <= Instant::now());
    }

    /// FIND-037: the delegate's credential path is its own — the cloud
    /// lane's staged file (`cfg.runtime_auth`) never reaches the
    /// delegate's `--runtime-auth`, so cloud secrets cannot ride a
    /// coding role into the model API.
    #[test]
    fn delegate_tail_never_forwards_the_cloud_lane_credential() {
        let tmp = env::temp_dir().join(format!("cr-tail-{}", std::process::id()));
        let mut cfg = test_cfg(&tmp);
        cfg.runtime_auth = PathBuf::from(SANDBOX_RUNTIME_AUTH);
        cfg.delegate_runtime_auth = PathBuf::from(SANDBOX_DELEGATE_RUNTIME_AUTH);
        cfg.provider_config = PathBuf::from(SANDBOX_PROVIDER_CONFIG);
        // The delegate always gets its own (default-absent) auth path
        // — left at default it would resolve to the cloud file.
        assert_eq!(
            delegate_tail(&cfg, Path::new("/r"), Path::new("/o")),
            args(&[
                "run",
                "--request",
                "/r",
                "--out",
                "/o",
                "--runtime-auth",
                "/taisan/delegate-runtime-auth",
            ])
        );
        // Even when the lane's own path is overridden, the delegate's
        // credential path is the delegate flag's value, never the
        // lane file; an overridden provider config forwards too.
        cfg.runtime_auth = PathBuf::from("/x/cloud-auth");
        cfg.delegate_runtime_auth = PathBuf::from("/x/delegate-auth");
        cfg.provider_config = PathBuf::from("/x/bindings.json");
        let t = delegate_tail(&cfg, Path::new("/r"), Path::new("/o"));
        assert!(
            t.windows(2)
                .any(|w| w == ["--runtime-auth", "/x/delegate-auth"])
        );
        assert!(!t.iter().any(|a| a == "/x/cloud-auth"));
        assert!(
            t.windows(2)
                .any(|w| w == ["--provider-config", "/x/bindings.json"])
        );
    }

    #[test]
    fn torn_delegate_report_is_not_a_report() {
        let tmp = env::temp_dir().join(format!("cr-test5-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let out = tmp.join("out");
        fs::create_dir_all(&out).unwrap();
        let req = WorkerRequestV2::parse(&request_json("coding", coding_task())).unwrap();
        assert!(!delegate_report_present(&out, &req));
        // A torn kill-window write is not a report — deadline
        // synthesis must not be suppressed by mere file existence.
        fs::write(
            out.join("report.json"),
            b"{\"format_version\":\"taisan.worker.rep",
        )
        .unwrap();
        assert!(!delegate_report_present(&out, &req));
        // A complete, well-bound report/2 body stands.
        report::write_typed(&req, &out, "failed", "unsupported_role", None).unwrap();
        assert!(delegate_report_present(&out, &req));
        let _ = fs::remove_dir_all(&tmp);
    }

    /// #862/#870: a describe process that overruns the inner sub-probe
    /// budget but finishes inside the outer bound reports the specific
    /// sub-probe failure (cwctl or delegate) — never an opaque
    /// whole-describe timeout and never a silently degraded review-only
    /// declaration.
    #[cfg(unix)]
    #[test]
    fn describe_subprobe_timeout_is_specific_not_opaque() {
        let _guard = timing_guard();
        let tmp = env::temp_dir().join(format!("cr-subprobe-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        use std::os::unix::fs::PermissionsExt;
        let make = |name: &str, body: &str| {
            let p = tmp.join(name);
            fs::write(&p, body).unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
            p
        };
        let slow = make("slow.sh", "#!/bin/sh\nexec sleep 10\n");
        // A deterministic fake cwctl prints a fixed version line on every
        // host (platform-independent; the cwctl wait gets the whole 2 s
        // budget so shell startup has ample headroom under parallel load).
        let cwctl = fake_cwctl(&tmp);
        // Generous enough for process startup under parallel test load,
        // small enough that the slow fixture never answers.
        let budget = Duration::from_millis(2000);

        // cwctl overruns the inner budget → the specific cwctl sub-probe
        // failure, named before any outer timeout.
        let mut cfg = test_cfg(&tmp);
        cfg.cwctl = slow.to_string_lossy().into();
        let started = Instant::now();
        let why = build_declaration_within(&cfg, Instant::now() + budget)
            .expect_err("a timed-out cwctl sub-probe has no declaration");
        assert!(why.contains("adapter.declaration_unavailable"), "{why}");
        assert!(why.contains("cwctl --version"), "{why}");
        assert!(why.contains("did not answer within"), "{why}");
        assert!(
            started.elapsed() < DESCRIBE_INNER_BUDGET,
            "the sub-probe failed inside the inner budget: {:?}",
            started.elapsed()
        );

        // The delegate overruns the remaining inner budget → the
        // explicit declaration-unavailable outcome, never a fabricated
        // review-only declaration and never an opaque kill.
        cfg.cwctl = cwctl.to_string_lossy().into();
        cfg.delegate = vec!["/bin/sh".into(), slow.to_string_lossy().into()];
        let started = Instant::now();
        let why = build_declaration_within(&cfg, Instant::now() + budget)
            .expect_err("a timed-out delegate sub-probe has no declaration");
        assert!(why.contains("adapter.declaration_unavailable"), "{why}");
        assert!(
            why.contains("delegate describe did not answer within"),
            "{why}"
        );
        assert!(
            started.elapsed() < DESCRIBE_INNER_BUDGET,
            "the delegate timeout was reported inside the inner budget: {:?}",
            started.elapsed()
        );
        let _ = fs::remove_dir_all(&tmp);
    }

    /// #862 FIND-001: a SIGTERM-resistant sub-probe cannot push the
    /// shim past the endpoint's outer bound — that bound accounts for
    /// the shim's SIGTERM→SIGKILL grace and drain, so the specific
    /// cwctl sub-probe failure still reaches the endpoint inside it.
    #[cfg(unix)]
    #[test]
    fn sigterm_resistant_subprobe_reports_specific_failure_inside_outer_bound() {
        let _guard = timing_guard();
        let tmp = env::temp_dir().join(format!("cr-subprobe-term-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        use std::os::unix::fs::PermissionsExt;
        let stubborn = tmp.join("stubborn.sh");
        // The shell ignores SIGTERM and keeps working even after its
        // sleep child dies in the same process-group signal.
        fs::write(&stubborn, "#!/bin/sh\ntrap '' TERM\nwhile :; do :; done\n").unwrap();
        fs::set_permissions(&stubborn, fs::Permissions::from_mode(0o755)).unwrap();
        // Give the script ample time to install the TERM trap before the
        // deadline fires, even under parallel test load.
        let budget = Duration::from_millis(3000);
        let mut cfg = test_cfg(&tmp);
        cfg.cwctl = stubborn.to_string_lossy().into();
        let started = Instant::now();
        let why = build_declaration_within(&cfg, Instant::now() + budget)
            .expect_err("a timed-out cwctl sub-probe has no declaration");
        assert!(
            why.contains("cwctl --version did not answer within"),
            "{why}"
        );
        // The sub-probe failure returns only after the bounded teardown
        // (SIGTERM grace elapsed, then SIGKILL) and still inside the
        // endpoint's single-source outer bound.
        // Surviving SIGTERM costs the full inner budget plus the kill
        // grace; an immediate TERM death would return at ~budget only.
        assert!(
            started.elapsed()
                >= budget + workloop_core::describe_budget::DESCRIBE_SUBPROBE_KILL_GRACE
                    - Duration::from_millis(200),
            "the fixture must survive SIGTERM and use the kill grace after the full budget: {:?}",
            started.elapsed()
        );
        assert!(
            started.elapsed()
                < budget
                    + workloop_core::describe_budget::DESCRIBE_TEARDOWN_BUDGET
                    + Duration::from_millis(500),
            "teardown stayed bounded: {:?}",
            started.elapsed()
        );
        assert!(
            started.elapsed() < workloop_core::describe_budget::DESCRIBE_PROBE_TIMEOUT,
            "the specific failure is reported inside the outer bound: {:?}",
            started.elapsed()
        );
        let _ = fs::remove_dir_all(&tmp);
    }

    /// #862: a delegate/Node cold start just over the old 5 s outer
    /// bound still declares within the shared inner budget and the
    /// endpoint's outer bound — dispatch is not refused by a bound
    /// mismatch.
    #[cfg(unix)]
    #[test]
    fn slow_delegate_over_five_seconds_still_declares_within_outer_bound() {
        let _guard = timing_guard();
        let tmp = env::temp_dir().join(format!("cr-slow-delegate-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        use std::os::unix::fs::PermissionsExt;
        let make = |name: &str, body: &str| {
            let p = tmp.join(name);
            fs::write(&p, body).unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
            p
        };
        let cwctl = fake_cwctl(&tmp);
        let declaration = r#"{"roles":["review","coding","fix"],"capabilities":["report_json","workspace_write"],"protocol_versions":["taisan.worker.request/2"]}"#;
        let fast_delegate = make(
            "fast-delegate.sh",
            &format!("#!/bin/sh\nprintf '%s\\n' '{}'\n", declaration),
        );
        let slow_delegate = make(
            "slow-delegate.sh",
            &format!("#!/bin/sh\nsleep 5.2\nprintf '%s\\n' '{}'\n", declaration),
        );
        let mut cfg = test_cfg(&tmp);
        cfg.cwctl = cwctl.to_string_lossy().into();
        cfg.delegate = vec!["/bin/sh".into(), slow_delegate.to_string_lossy().into()];
        let started = Instant::now();
        let decl = build_declaration(&cfg).expect("a slow delegate must not refuse describe");
        let elapsed = started.elapsed();
        assert!(
            elapsed > Duration::from_secs(5),
            "the fixture must exceed the old 5 s outer bound: {elapsed:?}"
        );
        assert!(
            elapsed < workloop_core::describe_budget::DESCRIBE_PROBE_TIMEOUT,
            "the declaration must land inside the endpoint outer bound: {elapsed:?}"
        );
        let roles = decl["roles"].as_array().unwrap();
        for role in ["review", "coding", "fix"] {
            assert!(
                roles.iter().any(|v| v == role),
                "missing role {role}: {roles:?}"
            );
        }
        assert_eq!(decl["runtime"]["version"], "cwctl-test 1.2.3");

        // #870: the delayed delegate yields the same declaration — the
        // same capability surface and therefore the same binding digest
        // — as the fast one, so a launch-time re-probe records no
        // role/digest mismatch.
        cfg.delegate = vec!["/bin/sh".into(), fast_delegate.to_string_lossy().into()];
        let baseline = build_declaration(&cfg).expect("a fast delegate declares");
        assert_eq!(
            decl, baseline,
            "a delayed delegate must not shrink capability"
        );
        let _ = fs::remove_dir_all(&tmp);
    }

    /// #810: a timed-out delegate probe is `probe_timeout` and is
    /// retried with bounded backoff to a declaration; a wedged delegate
    /// still fails bounded after the timeout-attempt budget, and a
    /// non-zero exit stays the distinct deterministic
    /// `declaration_failed` class. A shim that classifies its own
    /// sub-probe timeout propagates that class across the process
    /// boundary and is retried as a timeout, not flattened into a
    /// declaration failure.
    #[cfg(unix)]
    #[test]
    fn issue_810_timeout_is_classified_retried_and_bounded() {
        use std::os::unix::fs::PermissionsExt;
        let _guard = timing_guard();
        let tmp = env::temp_dir().join(format!("cr-810-class-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        let make = |name: &str, body: &str| {
            let p = tmp.join(name);
            fs::write(&p, body).unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
            p
        };
        let cwctl = fake_cwctl(&tmp);
        let declaration = r#"{"roles":["review","coding","fix"],"capabilities":["report_json","workspace_write"],"protocol_versions":["taisan.worker.request/2"]}"#;
        let flag = tmp.join("timed-out-once");
        let slow_once = make(
            "slow-once.sh",
            &format!(
                "#!/bin/sh\nflag=\"$1\"\nif [ ! -f \"$flag\" ]; then touch \"$flag\"; sleep 4; fi\nprintf '%s\\n' '{}'\n",
                declaration
            ),
        );
        let policy = test_probe_policy(1200, 5000, 100, 200, 200);
        let mut cfg = test_cfg(&tmp);
        cfg.cwctl = cwctl.to_string_lossy().into();
        cfg.delegate = vec![
            "/bin/sh".into(),
            slow_once.to_string_lossy().into(),
            flag.to_string_lossy().into(),
        ];
        let started = Instant::now();
        let decl =
            build_declaration_with_policy(&cfg, Instant::now() + Duration::from_secs(10), policy)
                .expect("a timed-out first probe is retried to a declaration");
        assert!(flag.exists(), "the first probe timed out as scripted");
        assert!(
            started.elapsed() < Duration::from_secs(8),
            "the retry did not wait out the full blocked probe: {:?}",
            started.elapsed()
        );
        let roles = decl["roles"].as_array().unwrap();
        for role in ["review", "coding", "fix"] {
            assert!(
                roles.iter().any(|v| v == role),
                "missing role {role}: {roles:?}"
            );
        }

        // A wedged delegate: timeout retries are bounded and classified.
        let wedged = make("wedged.sh", "#!/bin/sh\nexec sleep 30\n");
        cfg.delegate = vec!["/bin/sh".into(), wedged.to_string_lossy().into()];
        let started = Instant::now();
        let why =
            build_declaration_with_policy(&cfg, Instant::now() + Duration::from_secs(10), policy)
                .expect_err("a wedged delegate has no declaration");
        assert!(why.contains("adapter.declaration_unavailable"), "{why}");
        assert!(why.contains("probe_timeout:"), "{why}");
        assert!(!why.contains("declaration_failed:"), "{why}");
        assert!(
            started.elapsed() < Duration::from_secs(8),
            "the wedged probe stayed bounded: {:?}",
            started.elapsed()
        );

        // A deterministic declaration failure is classified separately.
        let broken = make("broken.sh", "#!/bin/sh\nexit 3\n");
        cfg.delegate = vec!["/bin/sh".into(), broken.to_string_lossy().into()];
        let why =
            build_declaration_with_policy(&cfg, Instant::now() + Duration::from_secs(10), policy)
                .expect_err("a broken delegate has no declaration");
        assert!(why.contains("adapter.declaration_unavailable"), "{why}");
        assert!(why.contains("declaration_failed:"), "{why}");
        assert!(why.contains("delegate describe exited exit 3"), "{why}");
        assert!(!why.contains("probe_timeout:"), "{why}");

        // A delegate shim's own classified timeout crosses the process
        // boundary as `probe_timeout` and is retried as a timeout.
        let child_flag = tmp.join("child-timeout-once");
        let child_timeout = make(
            "child-timeout.sh",
            &format!(
                "#!/bin/sh\nflag=\"$1\"\nif [ ! -f \"$flag\" ]; then touch \"$flag\"; echo 'adapter.declaration_unavailable: probe_timeout: delegate describe did not answer within 11s' >&2; exit 1; fi\nprintf '%s\\n' '{}'\n",
                declaration
            ),
        );
        cfg.delegate = vec![
            "/bin/sh".into(),
            child_timeout.to_string_lossy().into(),
            child_flag.to_string_lossy().into(),
        ];
        let decl =
            build_declaration_with_policy(&cfg, Instant::now() + Duration::from_secs(10), policy)
                .expect("a classified child timeout is retried");
        assert!(child_flag.exists());
        assert!(
            decl["roles"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v == "coding")
        );
        let _ = fs::remove_dir_all(&tmp);
    }

    /// #810 pi-review FIND-003: once a timeout attempt has occurred,
    /// a later retry may start only when the remaining wait and wall
    /// budgets cover a full attempt window (inner + bounded teardown
    /// and spawn slack). A slow non-timeout failure after a timeout must
    /// not launch a third attempt with a shrunken window that kills a
    /// healthy delegate as probe_timeout.
    ///
    /// The doc comment above is one paragraph; the regression pins the
    /// full-window retry gate.
    #[cfg(unix)]
    #[test]
    fn issue_810_retry_does_not_start_with_less_than_full_attempt_window() {
        use std::os::unix::fs::PermissionsExt;
        let _guard = timing_guard();
        let tmp = env::temp_dir().join(format!("cr-810-window-gate-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        let make = |name: &str, body: &str| {
            let p = tmp.join(name);
            fs::write(&p, body).unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
            p
        };
        let cwctl = fake_cwctl(&tmp);
        let counter = tmp.join("count");
        let delegate = make(
            "three-phase.sh",
            &format!(
                "#!/bin/sh\ncount=\"$1\"\nn=0; [ -f \"$count\" ] && n=$(cat \"$count\")\nn=$((n+1)); printf '%s\\n' \"$n\" > \"$count.tmp\" && mv \"$count.tmp\" \"$count\"\nif [ $n -eq 1 ]; then sleep 30; fi\nif [ $n -eq 2 ]; then sleep 0.4; exit 3; fi\nsleep 0.2\nprintf '%s\\n' '{}'\n",
                r#"{"roles":["review","coding","fix"],"capabilities":["report_json","workspace_write"],"protocol_versions":["taisan.worker.request/2"]}"#
            ),
        );
        let mut cfg = test_cfg(&tmp);
        cfg.cwctl = cwctl.to_string_lossy().into();
        cfg.delegate = vec![
            "/bin/sh".into(),
            delegate.to_string_lossy().into(),
            counter.to_string_lossy().into(),
        ];
        // total wait 3.4 s: attempt1 timeout charges 1.5 s, backoff 100 ms,
        // attempt2 slow non-timeout charges ~0.4 s, backoff 200 ms → only
        // ~1.2 s left, shorter than a full 1.5 s window. The old gate
        // (min 200 ms) would launch attempt3 with a shrunken window and kill it.
        let err = build_declaration_with_policy(
            &cfg,
            Instant::now() + Duration::from_secs(10),
            test_probe_policy(1500, 3400, 100, 200, 200),
        )
        .expect_err("no declaration after the slow non-timeout failure");
        let attempts: u32 = fs::read_to_string(&counter)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert_eq!(attempts, 2, "a shrunken third window must not start: {err}");
        assert!(err.contains("delegate describe exited exit 3"), "{err}");
        assert!(
            err.contains("2/3 bounded attempts"),
            "a budget-gate stop keeps the nominal total-attempt bound: {err}"
        );
        let _ = fs::remove_dir_all(&tmp);
    }

    /// #810 pi-review round-4 FIND-002: the full-attempt-window retry
    /// gate applies even without any prior timeout. Two slow
    /// non-timeout declaration failures must not start a third attempt
    /// with a shrunken window that could kill a healthy delegate.
    #[cfg(unix)]
    #[test]
    fn issue_810_retry_never_starts_with_less_than_full_attempt_window_without_prior_timeout() {
        use std::os::unix::fs::PermissionsExt;
        let _guard = timing_guard();
        let tmp = env::temp_dir().join(format!("cr-810-window-gate-fast-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        let make = |name: &str, body: &str| {
            let p = tmp.join(name);
            fs::write(&p, body).unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
            p
        };
        let cwctl = fake_cwctl(&tmp);
        let counter = tmp.join("count");
        let delegate = make(
            "slow-fail-three.sh",
            &format!(
                "#!/bin/sh\ncount=\"$1\"\nn=0; [ -f \"$count\" ] && n=$(cat \"$count\")\nn=$((n+1)); printf '%s\\n' \"$n\" > \"$count.tmp\" && mv \"$count.tmp\" \"$count\"\nif [ $n -le 2 ]; then sleep 0.4; exit 3; fi\nsleep 0.2\nprintf '%s\\n' '{}'\n",
                r#"{"roles":["review","coding","fix"],"capabilities":["report_json","workspace_write"],"protocol_versions":["taisan.worker.request/2"]}"#
            ),
        );
        let mut cfg = test_cfg(&tmp);
        cfg.cwctl = cwctl.to_string_lossy().into();
        cfg.delegate = vec![
            "/bin/sh".into(),
            delegate.to_string_lossy().into(),
            counter.to_string_lossy().into(),
        ];
        let err = build_declaration_with_policy(
            &cfg,
            Instant::now() + Duration::from_secs(10),
            test_probe_policy(1500, 2600, 100, 200, 200),
        )
        .expect_err("no declaration after two slow declaration failures");
        let attempts: u32 = fs::read_to_string(&counter)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert_eq!(
            attempts, 2,
            "a third attempt with 150 ms would be shrunken: {err}"
        );
        assert!(err.contains("delegate describe exited exit 3"), "{err}");
        assert!(!err.contains("probe_timeout:"), "{err}");
        let _ = fs::remove_dir_all(&tmp);
    }

    /// #810 pi-review round 3: the backoff doubles per attempt across
    /// the bounded schedule (200 ms then 400 ms in production). A fast
    /// declaration failure followed by a self-reported probe_timeout
    /// therefore uses the next slot (400 ms), and the full-window retry
    /// gate still grants the third attempt a complete window.
    #[cfg(unix)]
    #[test]
    fn issue_810_mixed_fast_then_timeout_retry_follows_backoff_schedule() {
        use std::os::unix::fs::PermissionsExt;
        let _guard = timing_guard();
        let tmp = env::temp_dir().join(format!("cr-810-mixed-backoff-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        let make = |name: &str, body: &str| {
            let p = tmp.join(name);
            fs::write(&p, body).unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
            p
        };
        let cwctl = fake_cwctl(&tmp);
        let counter = tmp.join("count");
        let delegate = make(
            "mixed-schedule.sh",
            &format!(
                "#!/bin/sh\ncount=\"$1\"\nn=0; [ -f \"$count\" ] && n=$(cat \"$count\")\nn=$((n+1)); printf '%s\\n' \"$n\" > \"$count.tmp\" && mv \"$count.tmp\" \"$count\"\nif [ $n -eq 1 ]; then exit 3; fi\nif [ $n -eq 2 ]; then sleep 30; fi\nsleep 0.2\nprintf '%s\\n' '{}'\n",
                r#"{"roles":["review","coding","fix"],"capabilities":["report_json","workspace_write"],"protocol_versions":["taisan.worker.request/2"]}"#
            ),
        );
        let mut cfg = test_cfg(&tmp);
        cfg.cwctl = cwctl.to_string_lossy().into();
        cfg.delegate = vec![
            "/bin/sh".into(),
            delegate.to_string_lossy().into(),
            counter.to_string_lossy().into(),
        ];
        // Retry delays double: 100 ms then 200 ms in this scaled policy.
        let started = Instant::now();
        let decl = build_declaration_with_policy(
            &cfg,
            Instant::now() + Duration::from_secs(10),
            test_probe_policy(1200, 3500, 100, 200, 200),
        )
        .expect("the mixed fast->timeout retry declares on the third attempt");
        let attempts: u32 = fs::read_to_string(&counter)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert_eq!(attempts, 3);
        assert!(
            started.elapsed() >= Duration::from_millis(500),
            "the doubling schedule elapsed on the mixed path: {:?}",
            started.elapsed()
        );
        let roles = decl["roles"].as_array().unwrap();
        for role in ["review", "coding", "fix"] {
            assert!(
                roles.iter().any(|v| v == role),
                "missing role {role}: {roles:?}"
            );
        }
        let _ = fs::remove_dir_all(&tmp);
    }

    /// #810 shadow-verdict round 2: a mixed exhaustion that stopped
    /// early at the timeout-attempt cap names that cap as the bound
    /// (2/2), never the larger total-attempt constant (2/3). Two
    /// failures with different details but the same `probe_timeout`
    /// class reach the mixed branch; the loop stops at the timeout cap
    /// after two attempts.
    #[cfg(unix)]
    #[test]
    fn issue_810_mixed_attempt_exhaustion_reports_reached_attempt_bound() {
        use std::os::unix::fs::PermissionsExt;
        let _guard = timing_guard();
        let tmp = env::temp_dir().join(format!("cr-810-bound-denom-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        let make = |name: &str, body: &str| {
            let p = tmp.join(name);
            fs::write(&p, body).unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
            p
        };
        let cwctl = fake_cwctl(&tmp);
        let counter = tmp.join("count");
        let delegate = make(
            "reported-timeout-then-wedge.sh",
            "#!/bin/sh\ncount=\"$1\"\nn=0; [ -f \"$count\" ] && n=$(cat \"$count\")\nn=$((n+1)); printf '%s\\n' \"$n\" > \"$count.tmp\" && mv \"$count.tmp\" \"$count\"\nif [ $n -eq 1 ]; then printf '%s\\n' 'probe_timeout: delegate sub-probe deadline elapsed' >&2; exit 1; fi\nsleep 30\n",
        );
        let mut cfg = test_cfg(&tmp);
        cfg.cwctl = cwctl.to_string_lossy().into();
        cfg.delegate = vec![
            "/bin/sh".into(),
            delegate.to_string_lossy().into(),
            counter.to_string_lossy().into(),
        ];
        let err = build_declaration_with_policy(
            &cfg,
            Instant::now() + Duration::from_secs(10),
            test_probe_policy(1200, 4000, 100, 200, 200),
        )
        .expect_err("two timed-out attempts exhaust the timeout cap");
        let attempts: u32 = fs::read_to_string(&counter)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert_eq!(attempts, 2, "the timeout cap stops the loop: {err}");
        assert!(err.contains("probe_timeout:"), "{err}");
        assert!(
            err.contains("2/2 bounded attempts"),
            "the refusal names the bound that stopped the loop: {err}"
        );
        assert!(!err.contains("2/3 bounded attempts"), "{err}");
        let _ = fs::remove_dir_all(&tmp);

        // Adjacent case: a policy with more total attempts than the
        // timeout cap plus fast failures must not report a denominator
        // smaller than the attempts spent (a `3/2` fraction).
        let tmp = env::temp_dir().join(format!("cr-810-bound-denom-more-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        let make_second = |name: &str, body: &str| {
            let p = tmp.join(name);
            fs::write(&p, body).unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
            p
        };
        let cwctl = fake_cwctl(&tmp);
        let counter = tmp.join("count");
        let delegate = make_second(
            "fast-then-timeouts.sh",
            "#!/bin/sh\ncount=\"$1\"\nn=0; [ -f \"$count\" ] && n=$(cat \"$count\")\nn=$((n+1)); printf '%s\\n' \"$n\" > \"$count.tmp\" && mv \"$count.tmp\" \"$count\"\nif [ $n -eq 1 ]; then exit 3; fi\nif [ $n -eq 2 ]; then printf '%s\\n' 'probe_timeout: delegate sub-probe deadline elapsed' >&2; exit 1; fi\nsleep 30\n",
        );
        let mut cfg = test_cfg(&tmp);
        cfg.cwctl = cwctl.to_string_lossy().into();
        cfg.delegate = vec![
            "/bin/sh".into(),
            delegate.to_string_lossy().into(),
            counter.to_string_lossy().into(),
        ];
        let mut policy = test_probe_policy(1200, 4000, 100, 200, 200);
        policy.attempts = 4;
        let err =
            build_declaration_with_policy(&cfg, Instant::now() + Duration::from_secs(10), policy)
                .expect_err("two timeouts exhaust the timeout cap before the total cap");
        let attempts: u32 = fs::read_to_string(&counter)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert_eq!(
            attempts, 3,
            "the timeout cap stops the third attempt: {err}"
        );
        assert!(err.contains("declaration_failed:"), "{err}");
        assert!(
            err.contains("3/3 bounded attempts"),
            "the numerator can never exceed the reported bound: {err}"
        );
        assert!(!err.contains("3/2 bounded attempts"), "{err}");
        let _ = fs::remove_dir_all(&tmp);
    }

    /// #810 FIND-001: the cwctl sub-probe has its own dedicated three
    /// second bound — independent of the delegate retry budget — and a
    /// timed-out cwctl refuses before the delegate is ever probed.
    #[cfg(unix)]
    #[test]
    fn issue_810_cwctl_probe_is_bounded_at_three_seconds() {
        use std::os::unix::fs::PermissionsExt;
        let _guard = timing_guard();
        let tmp = env::temp_dir().join(format!("cr-810-cwctl-bound-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        let make = |name: &str, body: &str| {
            let p = tmp.join(name);
            fs::write(&p, body).unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
            p
        };
        let slow_cwctl = make("slow-cwctl.sh", "#!/bin/sh\nexec sleep 30\n");
        let marker = tmp.join("delegate-probed");
        let delegate = make(
            "delegate.sh",
            "#!/bin/sh\ntouch \"$1\"\necho '{\"roles\":[\"review\",\"coding\"],\"capabilities\":[],\"protocol_versions\":[\"taisan.worker.request/2\"]}'\n",
        );
        let mut cfg = test_cfg(&tmp);
        cfg.cwctl = slow_cwctl.to_string_lossy().into();
        cfg.delegate = vec![
            "/bin/sh".into(),
            delegate.to_string_lossy().into(),
            marker.to_string_lossy().into(),
        ];
        assert_eq!(
            workloop_core::describe_budget::CWCTL_DESCRIBE_PROBE_TIMEOUT_MILLIS,
            3000
        );
        let started = Instant::now();
        let why = build_declaration_with_policy(
            &cfg,
            Instant::now() + Duration::from_secs(10),
            DelegateProbePolicy::default(),
        )
        .expect_err("a wedged cwctl has no declaration");
        let elapsed = started.elapsed();
        assert!(why.contains("probe_timeout:"), "{why}");
        assert!(why.contains("cwctl --version did not answer"), "{why}");
        assert!(
            elapsed >= Duration::from_millis(2500) && elapsed < Duration::from_secs(7),
            "the cwctl wait stays inside its dedicated 3 s bound: {elapsed:?}"
        );
        assert!(
            !marker.exists(),
            "a failed cwctl probe returns before the delegate is probed"
        );
        let _ = fs::remove_dir_all(&tmp);
    }

    /// #810 FIND-001: every cwctl probe refusal carries the
    /// `declaration_failed` class token, including a spawn/wait failure
    /// that never produced an exit status (the endpoint's fail-closed
    /// default must not be the only classifier).
    #[test]
    fn issue_810_cwctl_spawn_failure_carries_declaration_failed_class() {
        let tmp = env::temp_dir().join(format!("cr-810-cwctl-class-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let mut cfg = test_cfg(&tmp);
        cfg.cwctl = "definitely-not-cwctl".into();
        let why = build_declaration(&cfg).expect_err("a missing cwctl has no declaration");
        assert!(why.contains("adapter.declaration_unavailable"), "{why}");
        assert!(why.contains("declaration_failed:"), "{why}");
        assert!(!why.contains("probe_timeout:"), "{why}");
        assert!(
            why.contains("cwctl --version") || why.contains("spawn"),
            "{why}"
        );
    }

    /// #810 FIND-002: a prior attempt's bounded post-deadline teardown
    /// must not eat the second timeout attempt's window. The first probe
    /// ignores SIGTERM (using the full teardown grace), then the retry
    /// still gets its full attempt window and declares.
    #[cfg(unix)]
    #[test]
    fn issue_810_teardown_does_not_shrink_the_second_timeout_attempt_window() {
        use std::os::unix::fs::PermissionsExt;
        let _guard = timing_guard();
        let tmp = env::temp_dir().join(format!("cr-810-teardown-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        let make = |name: &str, body: &str| {
            let p = tmp.join(name);
            fs::write(&p, body).unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
            p
        };
        let cwctl = fake_cwctl(&tmp);
        let flag = tmp.join("stubborn-once");
        let stubborn_once = make(
            "stubborn-once.sh",
            &format!(
                "#!/bin/sh\nflag=\"$1\"\nif [ ! -f \"$flag\" ]; then touch \"$flag\"; trap '' TERM; sleep 30; fi\nsleep 0.12\nprintf '%s\\n' '{}'\n",
                r#"{"roles":["review","coding","fix"],"capabilities":["report_json","workspace_write"],"protocol_versions":["taisan.worker.request/2"]}"#
            ),
        );
        let mut cfg = test_cfg(&tmp);
        cfg.cwctl = cwctl.to_string_lossy().into();
        cfg.delegate = vec![
            "/bin/sh".into(),
            stubborn_once.to_string_lossy().into(),
            flag.to_string_lossy().into(),
        ];
        // The total delegate wait is only 3.0 s: the first 1.2 s
        // attempt plus 100 ms backoff leaves 1.7 s for the second 1.2 s
        // window. The ~3 s teardown must be accounted separately, not
        // subtracted from that wait budget.
        let started = Instant::now();
        let decl = build_declaration_with_policy(
            &cfg,
            Instant::now() + Duration::from_secs(12),
            test_probe_policy(1200, 3000, 100, 200, 200),
        )
        .expect("the retry keeps its full attempt window after teardown");
        assert!(flag.exists());
        assert!(
            started.elapsed() >= workloop_core::describe_budget::DESCRIBE_SUBPROBE_KILL_GRACE,
            "the first attempt actually consumed the SIGTERM grace: {:?}",
            started.elapsed()
        );
        let roles = decl["roles"].as_array().unwrap();
        for role in ["review", "coding", "fix"] {
            assert!(
                roles.iter().any(|v| v == role),
                "missing role {role}: {roles:?}"
            );
        }
        let _ = fs::remove_dir_all(&tmp);
    }

    /// #810: a timeout retry performs a fresh probe — if the delegate
    /// genuinely changed capability by the retry, the new declaration is
    /// returned verbatim (never a cached or synthesized old surface), so
    /// the endpoint's stored-binding check still refuses the drift.
    #[cfg(unix)]
    #[test]
    fn issue_810_timeout_retry_returns_fresh_changed_declaration() {
        use std::os::unix::fs::PermissionsExt;
        let _guard = timing_guard();
        let tmp = env::temp_dir().join(format!("cr-810-change-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        let make = |name: &str, body: &str| {
            let p = tmp.join(name);
            fs::write(&p, body).unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
            p
        };
        let cwctl = fake_cwctl(&tmp);
        let flag = tmp.join("changed");
        let delegate = make(
            "changed.sh",
            &format!(
                "#!/bin/sh\nflag=\"$1\"\nif [ ! -f \"$flag\" ]; then touch \"$flag\"; sleep 4; fi\nprintf '%s\\n' '{}'\n",
                r#"{"roles":["review"],"capabilities":[],"protocol_versions":["taisan.worker.request/2"]}"#
            ),
        );
        let mut cfg = test_cfg(&tmp);
        cfg.cwctl = cwctl.to_string_lossy().into();
        cfg.delegate = vec![
            "/bin/sh".into(),
            delegate.to_string_lossy().into(),
            flag.to_string_lossy().into(),
        ];
        let decl = build_declaration_with_policy(
            &cfg,
            Instant::now() + Duration::from_secs(10),
            test_probe_policy(1200, 5000, 100, 200, 200),
        )
        .expect("the retry declares");
        assert!(flag.exists());
        assert_eq!(decl["roles"], json!(["review"]));
        assert!(
            decl["capabilities"]
                .as_array()
                .unwrap()
                .iter()
                .all(|v| v != "workspace_write"),
            "a changed capability must be surfaced fresh, not cached: {decl}"
        );
        let _ = fs::remove_dir_all(&tmp);
    }

    /// #810: six concurrent probes (the production six-slot contention
    /// envelope) all survive one timed-out first probe through bounded
    /// retry, and six concurrent wedged delegates all refuse bounded
    /// with the `probe_timeout` class — positive and negative load
    /// regressions.
    #[cfg(unix)]
    #[test]
    fn issue_810_six_parallel_timeout_retries_and_wedges_stay_bounded() {
        use std::os::unix::fs::PermissionsExt;
        let _guard = timing_guard();
        let tmp = env::temp_dir().join(format!("cr-810-load-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();
        let make = |name: &str, body: &str| {
            let p = tmp.join(name);
            fs::write(&p, body).unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
            p
        };
        let cwctl = fake_cwctl(&tmp);
        let declaration = r#"{"roles":["review","coding","fix"],"capabilities":["report_json","workspace_write"],"protocol_versions":["taisan.worker.request/2"]}"#;
        let slow_once_script = make(
            "load-slow-once.sh",
            &format!(
                "#!/bin/sh\nflag=\"$1\"\nif [ ! -f \"$flag\" ]; then touch \"$flag\"; sleep 4; fi\nprintf '%s\\n' '{}'\n",
                declaration
            ),
        );
        let wedged_script = make("load-wedged.sh", "#!/bin/sh\nexec sleep 30\n");

        // Positive: six slots time out on their first probe together and
        // every one recovers on the bounded retry.
        let handles: Vec<_> = (0..6)
            .map(|i| {
                let tmp = tmp.clone();
                let cwctl = cwctl.clone();
                let script = slow_once_script.clone();
                let flag = tmp.join(format!("slow-flag-{i}"));
                std::thread::spawn(move || {
                    let mut cfg = test_cfg(&tmp);
                    cfg.cwctl = cwctl.to_string_lossy().into();
                    cfg.delegate = vec![
                        "/bin/sh".into(),
                        script.to_string_lossy().into(),
                        flag.to_string_lossy().into(),
                    ];
                    let started = Instant::now();
                    let decl = build_declaration_with_policy(
                        &cfg,
                        Instant::now() + Duration::from_secs(12),
                        test_probe_policy(1500, 5000, 100, 200, 200),
                    )
                    .unwrap_or_else(|e| panic!("slot {i} failed to recover: {e}"));
                    (flag.exists(), started.elapsed(), decl)
                })
            })
            .collect();
        for (i, handle) in handles.into_iter().enumerate() {
            let (probed, elapsed, decl) = handle.join().expect("parallel positive thread");
            assert!(probed, "slot {i} first probe ran");
            assert!(
                elapsed < Duration::from_secs(12),
                "slot {i} did not wait out the blocked first probe: {elapsed:?}"
            );
            let roles = decl["roles"].as_array().unwrap();
            for role in ["review", "coding", "fix"] {
                assert!(
                    roles.iter().any(|v| v == role),
                    "slot {i} missing {role}: {roles:?}"
                );
            }
        }

        // Negative: six slots contend with a wedged delegate together;
        // each still fails bounded with the timeout class, never pauses
        // unbounded or fabricates capability.
        let handles: Vec<_> = (0..6)
            .map(|_| {
                let tmp = tmp.clone();
                let cwctl = cwctl.clone();
                let script = wedged_script.clone();
                std::thread::spawn(move || {
                    let mut cfg = test_cfg(&tmp);
                    cfg.cwctl = cwctl.to_string_lossy().into();
                    cfg.delegate = vec!["/bin/sh".into(), script.to_string_lossy().into()];
                    let started = Instant::now();
                    let err = build_declaration_with_policy(
                        &cfg,
                        Instant::now() + Duration::from_secs(12),
                        test_probe_policy(1000, 4000, 100, 200, 200),
                    )
                    .expect_err("a wedged delegate has no declaration");
                    (started.elapsed(), err)
                })
            })
            .collect();
        for (i, handle) in handles.into_iter().enumerate() {
            let (elapsed, err) = handle.join().expect("parallel negative thread");
            assert!(
                err.contains("adapter.declaration_unavailable"),
                "slot {i}: {err}"
            );
            assert!(err.contains("probe_timeout:"), "slot {i}: {err}");
            assert!(
                elapsed < Duration::from_secs(12),
                "slot {i} wedged test not bounded: {elapsed:?}"
            );
        }
        let _ = fs::remove_dir_all(&tmp);
    }
}
