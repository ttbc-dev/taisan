//! The Cloud Run review lane: build the portable review bundle
//! (bundle/request/verdict schemas per the infra repo's review-pilot
//! contract — private, owner-verifiable locator `docs/review-pilot/
//! contract.md` §3; the cwctl CLI surface this lane drives is
//! `review-pilot verify-bundle|submit|status|cancel|collect`),
//! dispatch it through `cwctl review-pilot`, poll to a terminal
//! remote state, collect the results, and translate the verdict into
//! a `report/2`.
//!
//! Submission happens entirely inside containment — every network
//! call is a child tool (`gh`, `coding-worker`, `cwctl` → `gcloud`/
//! `curl`) honouring the granted CONNECT proxy. There is no local
//! review fallback: any failure is a typed report, never silent.

use std::{
    collections::BTreeMap,
    fs,
    io::Read,
    path::{Path, PathBuf},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use workloop_core::{
    domain::parse_unique_members,
    worker_v2::{DiffTarget, ReportFinding, TaskBody, WorkerRequestV2},
};

use crate::{Config, procutil, read_bounded, report};

// --- tool wall-clock bounds (each also clamped to the request deadline) ---
const GH_API_TIMEOUT: Duration = Duration::from_secs(60);
const GIT_TIMEOUT: Duration = Duration::from_secs(60);
const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(120);
const CWCTL_TIMEOUT: Duration = Duration::from_secs(300);
const STATUS_TIMEOUT: Duration = Duration::from_secs(60);
const CANCEL_TIMEOUT: Duration = Duration::from_secs(60);
const OUT_CAP: usize = 4 * 1024 * 1024;
/// Bound on the staged credential file (the contract stages ≤4096).
const MAX_AUTH_BYTES: u64 = 8 * 1024;
/// Bound on the bindings/1 document — settings, not a payload.
const MAX_BINDINGS_BYTES: u64 = 64 * 1024;
/// Bound on collected evidence documents.
const MAX_EVIDENCE_BYTES: u64 = 16 * 1024 * 1024;
/// `cwctl review-pilot status` poll cadence.
const STATUS_POLL: Duration = Duration::from_secs(30);
/// Per-string bound on bindings extension members.
const MAX_FIELD_CHARS: usize = 1024;
/// Bound on the materialized `input/review-source.json`.
const MAX_REVIEW_SOURCE_BYTES: u64 = 16 * 1024 * 1024;
/// The capture's file-count bound — mirrors upstream
/// `DEFAULT_MAX_FILES`; exceeded diffs fail closed, never truncate.
const CAPTURE_MAX_FILES: usize = 200;
/// The capture's patch-byte budget — mirrors upstream
/// `DEFAULT_MAX_PATCH_BYTES`; beyond it the capture degrades to a
/// stat-overview plus the highest-risk patches.
const CAPTURE_MAX_PATCH_BYTES: usize = 256 * 1024;

const PROVIDER_CONTRACT_FORMAT: &str = "taisan.worker.bindings/1";

/// Lane outcome that maps to a typed report.
#[derive(Debug)]
struct LaneFail {
    status: &'static str,
    reason: &'static str,
    detail: String,
}

impl LaneFail {
    fn new(status: &'static str, reason: &'static str, detail: impl Into<String>) -> Self {
        Self {
            status,
            reason,
            detail: detail.into(),
        }
    }
    fn unavailable(detail: impl Into<String>) -> Self {
        Self::new("unavailable", "provider_unavailable", detail)
    }
    fn auth(detail: impl Into<String>) -> Self {
        Self::new("unavailable", "auth_unavailable", detail)
    }
    fn missing(detail: impl Into<String>) -> Self {
        Self::new("unavailable", "missing_required_input", detail)
    }
    fn refused(detail: impl Into<String>) -> Self {
        Self::new("refused", "provider_refused", detail)
    }
    fn deadline(detail: impl Into<String>) -> Self {
        Self::new("limit_reached", "deadline_reached", detail)
    }
}

/// Classify a failed `cwctl submit` on its typed outcome vocabulary
/// (infra repo `cloud_ops.rs::SubmitOutcome`), never a loose
/// substring: `dispatch refused:` is a remote admission refusal and
/// `review capacity full:` is a full review slot — both persist a
/// resubmittable failed record. Transport noise like curl's
/// "Connection refused" matches neither and stays provider-unavailable.
fn submit_is_refusal(tail_lower: &str) -> bool {
    tail_lower.contains("dispatch refused:") || tail_lower.contains("review capacity full:")
}

/// The call's wall clock was capped at `min(tool bound, remaining
/// deadline)`, so `timed_out` is `deadline_reached` only when the
/// request budget is actually spent — a spent *call* bound is the
/// provider being slow (same rule `tool()` applies to other tools).
fn cwctl_fail(out: procutil::Outcome, deadline: Option<Instant>, name: &str) -> LaneFail {
    if out.timed_out {
        if remaining(deadline).is_zero() {
            LaneFail::deadline(format!("{name} hit the request deadline"))
        } else {
            LaneFail::unavailable(format!("{name} exceeded its bound"))
        }
    } else {
        LaneFail::unavailable(format!("{name} failed: {}", out.status_text()))
    }
}

// ----------------------------------------------------------------------
// configuration (provider bindings + credentials)
// ----------------------------------------------------------------------

/// The adapter-owned `cloud_review` extension member of the
/// bindings/1 mount — the shim's lane configuration.
#[derive(Default)]
pub struct CloudConfig {
    pub adapter: String,
    pub model_provider: Option<String>,
    pub model_id: Option<String>,
    pub model_variant: Option<String>,
    pub gcp_project: String,
    pub region: String,
    pub job_name: String,
    pub bundle_uri: String,
    pub results_uri: String,
    pub repo_checkout: bool,
    pub transport: String,
    /// Scratch root for the `fake` cloud transport (dry runs only) —
    /// forwarded to cwctl as `CWCTL_CLOUD_FAKE_ROOT`.
    pub fake_root: Option<String>,
    /// Operator-staged gcloud config dir for builds lacking
    /// `CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE` — forwarded to cwctl
    /// as `CLOUDSDK_CONFIG`; ambient values stay deny-listed.
    pub cloudsdk_config: Option<String>,
    pub judge: Option<Value>,
}

/// Load and validate the bindings/1 mount's `cloud_review` member.
/// `Err` refuses the launch (invalid present document); `Ok(None)`
/// means nothing was staged at all.
pub fn load_cloud_config(path: &Path) -> Result<Option<CloudConfig>, String> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("provider_config.unreadable: {e}")),
    };
    if !metadata.is_file() {
        return Err("provider_config.contract_invalid: not a regular file".into());
    }
    let bytes = read_bounded(path, MAX_BINDINGS_BYTES)
        .map_err(|e| format!("provider_config.contract_invalid: {e}"))?;
    let document = parse_unique_members(&bytes)
        .map_err(|e| format!("provider_config.contract_invalid: {e}"))?;
    if !document.is_object() {
        return Err("provider_config.contract_invalid: not a JSON object".into());
    }
    if document.get("format_version").and_then(|v| v.as_str()) != Some(PROVIDER_CONTRACT_FORMAT) {
        return Err(format!(
            "provider_config.contract_version: format_version must be \
             '{PROVIDER_CONTRACT_FORMAT}'"
        ));
    }
    let ext = match document.get("cloud_review") {
        Some(v) if v.is_object() => v.clone(),
        _ => {
            return Err("provider_config.contract_invalid: 'cloud_review' member required".into());
        }
    };

    let field = |name: &str, required: bool| -> Result<Option<String>, String> {
        match ext.get(name) {
            None | Some(Value::Null) if !required => Ok(None),
            Some(Value::String(s)) if !s.trim().is_empty() => {
                if s.chars().count() > MAX_FIELD_CHARS {
                    return Err(format!(
                        "provider_config.contract_invalid: 'cloud_review.{name}' exceeds the field bound"
                    ));
                }
                Ok(Some(s.clone()))
            }
            _ => Err(format!(
                "provider_config.contract_invalid: 'cloud_review.{name}' must be a non-empty string"
            )),
        }
    };
    let required = |name: &str| -> Result<String, String> {
        field(name, true)?.ok_or_else(|| {
            format!("provider_config.contract_invalid: 'cloud_review.{name}' is required")
        })
    };

    let adapter = required("adapter")?;
    if !["opencode", "fixture", "pi"].contains(&adapter.as_str()) {
        return Err(
            "provider_config.contract_invalid: 'cloud_review.adapter' must be opencode|fixture|pi"
                .into(),
        );
    }
    let model_provider = field("model_provider", false)?;
    let model_id = field("model_id", false)?;
    if adapter != "fixture" && (model_provider.is_none() || model_id.is_none()) {
        return Err(
            "provider_config.contract_invalid: 'cloud_review.model_provider'/'model_id' \
             required for a non-fixture adapter"
                .into(),
        );
    }
    let judge = match ext.get("judge") {
        None | Some(Value::Null) => None,
        Some(v) if v.is_object() => Some(v.clone()),
        _ => {
            return Err(
                "provider_config.contract_invalid: 'cloud_review.judge' must be an object".into(),
            );
        }
    };
    Ok(Some(CloudConfig {
        adapter,
        model_provider,
        model_id,
        model_variant: field("model_variant", false)?,
        gcp_project: required("gcp_project")?,
        region: required("region")?,
        job_name: required("job_name")?,
        bundle_uri: required("bundle_uri")?,
        results_uri: required("results_uri")?,
        repo_checkout: ext
            .get("repo_checkout")
            .and_then(|v| v.as_bool())
            .unwrap_or(false),
        transport: field("transport", false)?.unwrap_or_else(|| "gcloud".into()),
        fake_root: field("fake_root", false)?,
        cloudsdk_config: field("cloudsdk_config", false)?,
        judge,
    }))
}

/// The staged dispatcher credentials — one env-style file; values are
/// injected only into the children that need them.
struct LaneCreds {
    gh_token: Option<String>,
    /// Inline SA key JSON → staged to a scratch file for gcloud.
    gcp_key_json: Option<String>,
    /// Path to an operator-staged SA file already bound into the sandbox.
    gcp_key_path: Option<String>,
    /// `CW_REVIEW_GH_*` mint material (repo_checkout only) — staged in
    /// the same env file and forwarded only to the cwctl child;
    /// ambient names stay deny-listed.
    review_gh: Vec<(String, String)>,
}

fn load_creds(path: &Path) -> Result<LaneCreds, String> {
    let bytes =
        read_bounded(path, MAX_AUTH_BYTES).map_err(|e| format!("runtime_auth.unreadable: {e}"))?;
    let text = String::from_utf8_lossy(&bytes);
    let mut creds = LaneCreds {
        gh_token: None,
        gcp_key_json: None,
        gcp_key_path: None,
        review_gh: Vec::new(),
    };
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((k, v)) = line.split_once('=') else {
            return Err("runtime_auth.invalid: expected KEY=VALUE lines".into());
        };
        match k.trim() {
            "GH_TOKEN" | "GITHUB_TOKEN" => creds.gh_token = Some(v.trim().to_string()),
            "GOOGLE_APPLICATION_CREDENTIALS_JSON" => {
                creds.gcp_key_json = Some(v.trim().to_string())
            }
            "GOOGLE_APPLICATION_CREDENTIALS" => creds.gcp_key_path = Some(v.trim().to_string()),
            k if k.starts_with("CW_REVIEW_GH_") => {
                creds.review_gh.push((k.to_string(), v.trim().to_string()))
            }
            _ => {}
        }
    }
    Ok(creds)
}

// ----------------------------------------------------------------------
// child envs — least-privilege secret fan-out (INV-001)
// ----------------------------------------------------------------------

fn gh_env(creds: &LaneCreds) -> Vec<(String, String)> {
    let mut env = procutil::ambient_env_sanitized();
    if let Some(t) = &creds.gh_token {
        env.push(("GH_TOKEN".into(), t.clone()));
    }
    env
}

fn cwctl_env(
    creds: &LaneCreds,
    cfg: &Config,
    cc: &CloudConfig,
    key_file: Option<&Path>,
) -> Vec<(String, String)> {
    let mut env = procutil::ambient_env_sanitized();
    env.push((
        "CW_COORD_ROOT".into(),
        cfg.state_root.to_string_lossy().into(),
    ));
    env.push(("CWCTL_CLOUD_TRANSPORT".into(), cc.transport.clone()));
    if let Some(root) = &cc.fake_root {
        env.push(("CWCTL_CLOUD_FAKE_ROOT".into(), root.clone()));
    }
    if let Some(dir) = &cc.cloudsdk_config {
        env.push(("CLOUDSDK_CONFIG".into(), dir.clone()));
    }
    for kv in &creds.review_gh {
        env.push(kv.clone());
    }
    if let Some(p) = key_file {
        env.push((
            "CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE".into(),
            p.to_string_lossy().into_owned(),
        ));
        env.push((
            "GOOGLE_APPLICATION_CREDENTIALS".into(),
            p.to_string_lossy().into_owned(),
        ));
    } else if let Some(p) = &creds.gcp_key_path {
        env.push(("CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE".into(), p.clone()));
        env.push(("GOOGLE_APPLICATION_CREDENTIALS".into(), p.clone()));
    }
    env
}

// ----------------------------------------------------------------------
// review flow
// ----------------------------------------------------------------------

/// Remaining wall clock to the request deadline.
fn remaining(deadline: Option<Instant>) -> Duration {
    match deadline {
        Some(d) => d.saturating_duration_since(Instant::now()),
        None => Duration::from_secs(3600),
    }
}

fn capped(bound: Duration, deadline: Option<Instant>) -> Result<Duration, LaneFail> {
    let rem = remaining(deadline);
    if rem.is_zero() {
        return Err(LaneFail::deadline("request deadline reached"));
    }
    Ok(bound.min(rem))
}

/// Run one lane tool; spawn/transport failures map to typed unavailability.
fn tool(
    name: &str,
    argv0: &[String],
    args: &[String],
    env: &[(String, String)],
    bound: Duration,
    deadline: Option<Instant>,
    log: &mut report::RuntimeLog,
) -> Result<procutil::Outcome, LaneFail> {
    let timeout = capped(bound, deadline)?;
    log.note(format!("$ {} {}", argv0.join(" "), args.join(" ")));
    let out = procutil::run(argv0, args, env, timeout, OUT_CAP)
        .map_err(|e| LaneFail::unavailable(format!("{name}: {e}")))?;
    if out.timed_out {
        log.note(format!("{name}: timed out at {timeout:?}"));
        // The bound was min(tool bound, remaining deadline) — only a
        // spent request deadline is `deadline_reached`; a spent tool
        // bound is the provider being slow.
        return Err(if remaining(deadline).is_zero() {
            LaneFail::deadline(format!("{name} hit the request deadline"))
        } else {
            LaneFail::unavailable(format!("{name} exceeded its bound"))
        });
    }
    if !out.success {
        log.note(format!(
            "{name}: {} — {}",
            out.status_text(),
            out.tail(2048)
        ));
        let tail = out.tail(2048).to_lowercase();
        if tail.contains("auth") || tail.contains("401") || tail.contains("403") {
            return Err(LaneFail::auth(format!(
                "{name} failed: {}",
                out.status_text()
            )));
        }
        return Err(LaneFail::unavailable(format!(
            "{name} failed: {}",
            out.status_text()
        )));
    }
    Ok(out)
}

/// `run` for `task.kind == "code_review"`.
pub fn run_review(
    cfg: &Config,
    request: &WorkerRequestV2,
    input_dir: &Path,
    out_dir: &Path,
) -> Result<i32, String> {
    let mut log = report::RuntimeLog::new();
    let started = Instant::now();
    let deadline = crate::request_deadline(
        request.budget.deadline_unix_seconds,
        request.budget.max_runtime_seconds,
        started,
    );

    let outcome = review_inner(cfg, request, input_dir, deadline, &mut log);
    // The staged SA key is secret material at rest — remove it with the
    // lane regardless of outcome.
    let _ = fs::remove_file(
        std::env::temp_dir()
            .join(format!("taisan-cloud-{}", run_id_for(request)))
            .join("gcp-key.json"),
    );
    if let Err(f) = &outcome {
        log.note(format!("{}:{} — {}", f.status, f.reason, f.detail));
    }
    let log_desc = log.finish(out_dir, request.budget.max_log_bytes).ok();

    match outcome {
        Err(f) => {
            report::write_typed(request, out_dir, f.status, f.reason, log_desc)?;
            Ok(0)
        }
        Ok((status, reason, findings, usage)) => {
            let mut usage = usage;
            usage["elapsed_ms"] = json!(started.elapsed().as_millis() as u64);
            let log = log_desc.ok_or_else(|| "runtime.log descriptor missing".to_string())?;
            report::write_final(request, out_dir, status, reason, findings, usage, log)?;
            Ok(0)
        }
    }
}

type ReviewOutcome = Result<(&'static str, &'static str, Vec<Value>, Value), LaneFail>;

fn review_inner(
    cfg: &Config,
    request: &WorkerRequestV2,
    input_dir: &Path,
    deadline: Option<Instant>,
    log: &mut report::RuntimeLog,
) -> ReviewOutcome {
    let TaskBody::CodeReview {
        target,
        review_source,
    } = &request.task
    else {
        return Err(LaneFail::new(
            "failed",
            "invalid_request",
            "not a code_review task",
        ));
    };
    let repo = request.repository.repository.clone();
    if !request.repository.host.eq_ignore_ascii_case("github.com") {
        return Err(LaneFail::missing(format!(
            "host '{}' is not a GitHub cloud-review lane target",
            request.repository.host
        )));
    }
    // `target_revision` is the coordinator's freshness axis (the
    // dispatch-time target-branch revision `bind_review` compares when
    // the report lands): the lane never diffs it, but it is part of the
    // bound target — an absent member reports `missing` here rather
    // than spending a cloud run on an unbindable report.
    let Some(target_revision) = target.target_revision.clone() else {
        return Err(LaneFail::missing(
            "target_revision is absent — the bound target-branch revision cannot be proven",
        ));
    };
    // The pinned object ids are shape-checked to the 40-lowercase-hex
    // contract before any use — `base`/`head` land in `git diff` argv,
    // where a non-SHA `base` like `--output=…` would parse as a flag.
    for (name, sha) in [
        ("target.base", &target.base),
        ("target.head", &target.head),
        ("target_revision", &target_revision),
    ] {
        if !is_sha40(sha) {
            return Err(LaneFail::new(
                "failed",
                "invalid_request",
                format!("{name} is not a 40-hex object id"),
            ));
        }
    }

    // --- the sealed review source ------------------------------------------
    // R78/WS-24: review input is supervisor-materialized, never fetched.
    verify_review_source(input_dir, review_source, target)?;

    // --- config + credentials ------------------------------------------
    let cc = match crate::load_cloud_config(cfg) {
        Ok(Some(cc)) => cc,
        Ok(None) => {
            return Err(LaneFail::missing(
                "no provider bindings staged (cloud_review config absent)",
            ));
        }
        Err(e) => return Err(LaneFail::new("failed", "invalid_request", e)),
    };
    let creds =
        load_creds(&cfg.runtime_auth).map_err(|e| LaneFail::auth(format!("runtime_auth: {e}")))?;
    if creds.gh_token.is_none() {
        return Err(LaneFail::auth("runtime_auth: GH_TOKEN missing"));
    }
    if creds.gcp_key_json.is_none() && creds.gcp_key_path.is_none() {
        return Err(LaneFail::auth(
            "runtime_auth: no GCP credential (GOOGLE_APPLICATION_CREDENTIALS_JSON or _path)",
        ));
    }

    // --- scratch ---------------------------------------------------------
    let run_id = run_id_for(request);
    let scratch = std::env::temp_dir().join(format!("taisan-cloud-{run_id}"));
    let bundle = scratch.join("bundle");
    let results = scratch.join("results");
    fs::create_dir_all(bundle.join("capture"))
        .and_then(|_| fs::create_dir_all(bundle.join("snapshot")))
        .and_then(|_| fs::create_dir_all(bundle.join("request")))
        .and_then(|_| fs::create_dir_all(bundle.join("profile")))
        .map_err(|e| LaneFail::unavailable(format!("scratch dir: {e}")))?;

    // Stage the inline SA key to a scratch file for gcloud — mode 0600.
    let key_file = if let Some(j) = &creds.gcp_key_json {
        let p = scratch.join("gcp-key.json");
        write_private(&p, j.as_bytes())
            .map_err(|e| LaneFail::unavailable(format!("gcp key staging: {e}")))?;
        Some(p)
    } else {
        None
    };
    let cw_env = cwctl_env(&creds, cfg, &cc, key_file.as_deref());
    let gh_env = gh_env(&creds);

    // --- resolve the change id → PR number + pin --------------------------
    let pr = resolve_pull(&cfg.gh, &gh_env, &repo, &target.change, deadline, log)?;
    check_pull_pins(&pr, &target.head, &target.base)?;
    log.note(format!("resolved {} -> PR #{}", target.change, pr.number));

    // --- capture from the sealed workspace diff ----------------------------
    // The review input is the supervisor-bound checkout — the exact
    // DiffTarget objects — never a live fetch (R78/WS-24). The bundle
    // contract accepts a supplied capture: `shadow snapshot` below is
    // the pure local transform over it, and cwctl's verify-bundle
    // re-checks request↔capture↔snapshot identity before any effect.
    let workspace = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let local_env = procutil::ambient_env_sanitized();
    let capture = build_capture(
        &CaptureArgs {
            workspace: &workspace,
            repo: &repo,
            pr: pr.number,
            target,
            env: &local_env,
            deadline,
        },
        log,
    )?;
    let capture_dir = bundle.join("capture");
    write_member(&capture_dir.join("capture.json"), &capture).map_err(LaneFail::unavailable)?;
    check_capture(&capture, &repo, pr.number, &target.base, &target.head)?;

    let snapshot_path = bundle.join("snapshot/snapshot.json");
    tool(
        "shadow snapshot",
        &cfg.coding_worker,
        &[
            "shadow".into(),
            "snapshot".into(),
            "--capture".into(),
            capture_dir.to_string_lossy().into_owned(),
            "--out".into(),
            snapshot_path.to_string_lossy().into_owned(),
        ],
        // A pure local transform of the already-built capture —
        // least privilege means no GH_TOKEN on the Node child.
        &local_env,
        SNAPSHOT_TIMEOUT,
        deadline,
        log,
    )?;

    // --- request + profile + manifest -------------------------------------
    let cloud_request = build_cloud_request(request, &cc, &capture, pr.number);
    write_member(&bundle.join("request/review-request.json"), &cloud_request)
        .map_err(LaneFail::unavailable)?;
    write_member(
        &bundle.join("profile/cw-profile.json"),
        &profile_doc(request),
    )
    .map_err(LaneFail::unavailable)?;
    write_manifest(
        &bundle,
        &format!("{}--{run_id}", job_id_for(&repo, pr.number)),
    )
    .map_err(LaneFail::unavailable)?;

    // --- verify + submit ----------------------------------------------------
    let job = job_id_for(&repo, pr.number);
    cwctl(
        cfg,
        &cw_env,
        CWCTL_TIMEOUT,
        deadline,
        log,
        &[
            "review-pilot".into(),
            "verify-bundle".into(),
            bundle.to_string_lossy().into_owned(),
        ],
        "verify-bundle",
    )
    .map_err(|o| cwctl_fail(o, deadline, "verify-bundle"))?;
    let submit = cwctl(
        cfg,
        &cw_env,
        CWCTL_TIMEOUT,
        deadline,
        log,
        &[
            "review-pilot".into(),
            "submit".into(),
            job.clone(),
            run_id.clone(),
            "--bundle".into(),
            bundle.to_string_lossy().into_owned(),
            "--gcp-project".into(),
            cc.gcp_project.clone(),
            "--region".into(),
            cc.region.clone(),
            "--job-name".into(),
            cc.job_name.clone(),
            "--bundle-uri".into(),
            cc.bundle_uri.clone(),
            "--results-uri".into(),
            cc.results_uri.clone(),
        ],
        "submit",
    );
    if let Err(out) = submit {
        if submit_is_refusal(&out.tail(2048).to_lowercase()) {
            return Err(LaneFail::refused(format!(
                "submit refused: {}",
                out.status_text()
            )));
        }
        return Err(cwctl_fail(out, deadline, "submit"));
    }
    log.note(format!("submitted {job}/{run_id}"));

    // --- poll to terminal ----------------------------------------------------
    let remote = poll(cfg, &cw_env, deadline, log, &job, &run_id)?;
    log.note(format!("remote terminal state: {remote}"));
    finish_cloud_review(
        cfg, &cw_env, deadline, log, &cc, job, run_id, &remote, &results,
    )
}

/// Everything after a terminal poll state: collect the results, then
/// translate them into the (status, reason, findings, usage) report.
///
/// A non-`succeeded` terminal still collects best-effort — a failed
/// run can retain status/verdict/attempt evidence whose provenance
/// decides between a transient retry and a repair park (#813). The
/// classification runs whether or not collect itself succeeded: a
/// collect that exits non-zero can still have left artifacts behind,
/// and whatever exists decides — absent evidence fails open to the
/// plain `provider_unavailable`.
#[allow(clippy::too_many_arguments)]
fn finish_cloud_review(
    cfg: &Config,
    cw_env: &[(String, String)],
    deadline: Option<Instant>,
    log: &mut report::RuntimeLog,
    cc: &CloudConfig,
    job: String,
    run_id: String,
    remote: &str,
    results: &Path,
) -> ReviewOutcome {
    // --- collect --------------------------------------------------------------
    let collected = cwctl(
        cfg,
        cw_env,
        CWCTL_TIMEOUT,
        deadline,
        log,
        &[
            "review-pilot".into(),
            "collect".into(),
            job,
            run_id,
            results.to_string_lossy().into_owned(),
        ],
        "collect",
    );
    if remote != "succeeded" {
        if let Err(out) = &collected {
            // A collect that consumed the request deadline reports
            // the deadline class, never a transient retry — same
            // split `cwctl_fail` applies on the success path (a
            // spent *tool* bound still classifies residual evidence).
            if out.timed_out && remaining(deadline).is_zero() {
                return Err(LaneFail::deadline("collect hit the request deadline"));
            }
            log.note(format!(
                "collect on terminal '{remote}' produced no evidence"
            ));
        }
        return Err(terminal_failure(results, remote, log));
    }
    collected.map_err(|o| cwctl_fail(o, deadline, "collect"))?;

    // --- verdict -> report -----------------------------------------------------
    let status_doc = read_json_bounded(
        &results.join("status.json"),
        MAX_EVIDENCE_BYTES,
        "status.json",
    )?;
    let verdict = read_json_bounded(
        &results.join("verdict.json"),
        MAX_EVIDENCE_BYTES,
        "verdict.json",
    )?;
    interpret_collected(cc, &status_doc, &verdict, results, log)
}

/// Collected documents → the (status, reason, findings, usage) tuple the
/// final report carries. Pure over the parsed bodies plus the bounded
/// attempt-event scan under `results_dir`; every failure is a typed
/// `LaneFail`, never a silently degraded verdict (INV-005).
fn interpret_collected(
    cc: &CloudConfig,
    status_doc: &Value,
    verdict: &Value,
    results_dir: &Path,
    log: &mut report::RuntimeLog,
) -> Result<(&'static str, &'static str, Vec<Value>, Value), LaneFail> {
    let outcome = status_doc
        .get("outcome")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    match outcome {
        "completed" => {}
        "timed_out" => {
            return Err(LaneFail::deadline("cloud execution timed_out"));
        }
        other => {
            return Err(remote_failure(
                &format!("cloud outcome '{other}'"),
                status_doc,
                verdict,
                results_dir,
                log,
            ));
        }
    }
    let result = verdict.get("result").and_then(|v| v.as_str()).unwrap_or("");
    if result != "completed" {
        return Err(remote_failure(
            &format!("verdict result '{result}'"),
            status_doc,
            verdict,
            results_dir,
            log,
        ));
    }
    // `findings` is a required array on a completed verdict — an
    // absent or non-array member is a malformed cloud response, not
    // zero findings.
    let Some(arr) = verdict.get("findings").and_then(|v| v.as_array()) else {
        return Err(LaneFail::unavailable(
            "verdict.completed lacks the required findings array",
        ));
    };
    let mut findings = Vec::new();
    let mut skipped = 0usize;
    for f in arr {
        if f.get("disposition").and_then(|v| v.as_str()) != Some("finding") {
            skipped += 1;
            continue;
        }
        // A finding member that cannot map to the report member shape
        // fails closed — a malformed verdict is a typed unavailable,
        // never a silently-degraded completed.
        let Some(m) = report::map_finding(f) else {
            return Err(LaneFail::unavailable(
                "verdict finding member lacks path/category/claim",
            ));
        };
        if ReportFinding::parse_member(&m).is_err() {
            return Err(LaneFail::unavailable(
                "verdict finding fails the report member schema",
            ));
        }
        findings.push(m);
    }
    if skipped > 0 {
        log.note(format!(
            "verdict carried {skipped} non-finding candidates (inconclusive or unresolved)"
        ));
    }
    let findings = report::cap_findings(findings);
    log.note(format!("verdict completed; findings={}", findings.len()));
    let usage = json!({
        "turns": Value::Null,
        "elapsed_ms": Value::Null,
        "runtime_product": format!(
            "cwctl-review-pilot({}:{})",
            cc.adapter,
            cc.model_id.as_deref().unwrap_or("-")
        ),
    });
    Ok(if findings.is_empty() {
        ("success", "completed", findings, usage)
    } else {
        ("negative", "findings_reported", findings, usage)
    })
}

// ----------------------------------------------------------------------
// remote failure classification (#813)
// ----------------------------------------------------------------------

/// Bound on one attempt's event-stream read — auth provenance lives
/// in the lowest layer's events; the scan is evidence-hunting over a
/// bounded window, not a document parse.
const MAX_ATTEMPT_EVENTS_BYTES: u64 = 512 * 1024;
/// Bound on the number of attempt directories scanned.
const MAX_ATTEMPT_DIRS: usize = 16;
/// Bound on one provenance field clipped into the failure detail.
const MAX_PROVENANCE_CHARS: usize = 192;
/// Bound on declared kind tokens collected for classification — the
/// classification needs presence, not the full remote token stream,
/// so a detail packed with tokens cannot amplify memory.
const MAX_KIND_TOKENS: usize = 32;

/// Kind tokens carrying an authentication/credential class — a retry
/// buys the same verdict until the credential is renewed, so the
/// failure parks for repair instead of re-dispatching.
const AUTH_KINDS: &[&str] = &[
    "auth",
    "auth_error",
    "authentication",
    "authentication_error",
    "credential",
    "credentials",
    "unauthorized",
    "permission_denied",
];

/// Kind tokens carrying a contract/deterministic class — an identical
/// re-issue buys the same verdict, so the failure parks rather than
/// spending the transient-retry account.
const NONRETRYABLE_KINDS: &[&str] = &[
    "invalid_judge_output",
    "fetch_bounds",
    "contract",
    "contract_invalid",
    "invalid_request",
    "malformed",
];

/// Classify a failed remote execution or verdict (#813): propagate the
/// remote's own failure provenance — a typed `error_class` or
/// `failure` member when the remote emits one, the `(kinds: …)` list
/// in `status.detail`, the adapter outcome kind `verdict.note` tails,
/// and the collected attempt-level event streams — into the closed
/// §6.2 reason codes the recovery taxonomy splits on. Auth/credential
/// evidence reports `auth_unavailable` (credential renewal, never a
/// blind retry); a remote-declared non-retryable or contract-class
/// failure reports `provider_refused` (an identical re-issue buys the
/// same verdict); anything else keeps `provider_unavailable` and its
/// bounded transient retry. The provenance rides the failure detail —
/// through `runtime.log` into the durable `WorkerReport` fact — so a
/// spent Cloud Run execution is visible, not silent.
fn remote_failure(
    what: &str,
    status_doc: &Value,
    verdict: &Value,
    results_dir: &Path,
    log: &mut report::RuntimeLog,
) -> LaneFail {
    // `what` embeds remote `outcome`/`result` strings — flatten it
    // through the same provenance clip so control characters can
    // never forge a log line or stretch the detail field.
    let what = clip_field(what);
    let status_detail = status_doc
        .get("detail")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let verdict_note = verdict.get("note").and_then(|v| v.as_str()).unwrap_or("");

    // Kind tokens the remote declares — `status.error_class`, the
    // `failure.class`/`failure.kind` member (shadow-schema name varies
    // across contract revisions), the `(kinds: …)` attempt list, and
    // the kind `verdict.note` tails. Every token passes the same
    // grammar + bound before it reaches a kind set or the provenance
    // line — remote-controlled text never enters the log unfiltered.
    let mut kinds: Vec<String> = Vec::new();
    if let Some(k) = status_doc
        .get("error_class")
        .and_then(|v| v.as_str())
        .and_then(kind_token)
    {
        kinds.push(k);
    }
    for doc in [status_doc, verdict] {
        if let Some(f) = doc.get("failure") {
            for key in ["class", "kind"] {
                if let Some(k) = f.get(key).and_then(|v| v.as_str()).and_then(kind_token) {
                    kinds.push(k);
                }
            }
        }
    }
    detail_kinds(status_detail, &mut kinds);
    if let Some(k) = note_kind(verdict_note) {
        kinds.push(k);
    }
    // Kind tokens declared on error-typed events join the same set —
    // an `error_class:"auth"` in the attempt stream classifies like
    // the same token on status.json (a bare "auth" token in scan
    // text is deliberately not a prose marker).
    let attempt_ev = attempts_evidence(results_dir);
    kinds.extend(attempt_ev.kinds);
    // A kind the remote repeats across sources is one kind — the
    // provenance line carries each once (case-insensitive).
    let mut seen = std::collections::HashSet::new();
    kinds.retain(|k| seen.insert(k.to_ascii_lowercase()));

    // `failure.retryable` may be declared on either document — an
    // explicit `false` anywhere declares non-retryable (it must not be
    // masked by an earlier `true`); a `true` anywhere keeps the
    // transient class over our kind inference.
    let declared: Vec<bool> = [status_doc, verdict]
        .iter()
        .filter_map(|doc| doc.get("failure"))
        .filter_map(|f| f.get("retryable"))
        .filter_map(|v| v.as_bool())
        .collect();
    let declared_refused = declared.contains(&false);
    let declared_retryable = declared.contains(&true);
    // Kind matching is case-insensitive like the prose markers —
    // remote declarations arrive in whatever casing the emitter used.
    let has_kind = |set: &[&str]| {
        kinds
            .iter()
            .any(|k| set.iter().any(|t| t.eq_ignore_ascii_case(k)))
    };
    let auth = has_kind(AUTH_KINDS)
        || text_has_auth_marker(status_detail)
        || text_has_auth_marker(verdict_note)
        || attempt_ev.auth_marker;
    let non_retryable = declared_refused || (!declared_retryable && has_kind(NONRETRYABLE_KINDS));

    let provenance = failure_provenance(status_detail, verdict_note, &kinds);
    log.note(format!("{what} — remote provenance: {provenance}"));
    if auth {
        return LaneFail::auth(format!("{what}: {provenance}"));
    }
    if non_retryable {
        return LaneFail::refused(format!("{what} (non-retryable): {provenance}"));
    }
    LaneFail::unavailable(format!("{what}: {provenance}"))
}

/// Classify a non-`succeeded` remote terminal state (#813): whatever
/// evidence the failed run retained — status/verdict documents and
/// the collected attempt events — decides the §6.2 reason through the
/// same `remote_failure` provenance the documents path uses. Absent
/// or unreadable documents contribute no members, so the
/// classification fails open to `provider_unavailable`, never to a
/// repair park.
fn terminal_failure(results_dir: &Path, remote: &str, log: &mut report::RuntimeLog) -> LaneFail {
    let read = |name: &str| {
        read_json_bounded(&results_dir.join(name), MAX_EVIDENCE_BYTES, name).unwrap_or(Value::Null)
    };
    let status_doc = read("status.json");
    // A retained `timed_out` outcome settles the deadline class the
    // succeeded path reports in `interpret_collected` — the remote's
    // own timeout declaration outranks provenance inference, on
    // either path.
    if status_doc.get("outcome").and_then(|v| v.as_str()) == Some("timed_out") {
        return LaneFail::deadline("cloud execution timed_out");
    }
    remote_failure(
        &format!("cloud run ended '{remote}'"),
        &status_doc,
        &read("verdict.json"),
        results_dir,
        log,
    )
}

/// The `(kinds: a, b)` attempt-kind list `status.detail` carries —
/// "judge retry budget exhausted after 3 attempt(s) (kinds: a, b)".
fn detail_kinds(detail: &str, out: &mut Vec<String>) {
    let mut rest = detail;
    while let Some(i) = rest.find("kinds:") {
        rest = &rest[i + "kinds:".len()..];
        let end = rest.find(')').unwrap_or(rest.len());
        for tok in rest[..end].split(|c: char| c == ',' || c.is_whitespace()) {
            let tok =
                tok.trim_matches(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '-'));
            if let Some(t) = kind_token(tok) {
                out.push(t);
                if out.len() >= MAX_KIND_TOKENS {
                    return;
                }
            }
        }
        rest = &rest[end..];
    }
}

/// `verdict.note` names the adapter outcome kind after the last ':' —
/// "adapter outcome error: session_error". A free-form tail that does
/// not look like a kind token contributes nothing.
fn note_kind(note: &str) -> Option<String> {
    kind_token(note.rsplit(':').next()?.trim())
}

/// One declared kind token: the closed `[A-Za-z0-9_-]` grammar under a
/// 64-char bound — anything else (whitespace, control characters,
/// punctuation, unbounded text) is not a kind and is dropped.
fn kind_token(token: &str) -> Option<String> {
    (token.len() <= 64
        && !token.is_empty()
        && token
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-')))
    .then(|| token.to_string())
}

/// The bounded provenance line the failure detail and runtime log
/// carry — remote-controlled prose clipped per field, never
/// request-derived data.
fn failure_provenance(status_detail: &str, verdict_note: &str, kinds: &[String]) -> String {
    let mut parts = Vec::new();
    if !kinds.is_empty() {
        parts.push(format!("kinds: {}", clip_field(&kinds.join(","))));
    }
    if !status_detail.is_empty() {
        parts.push(format!("status.detail: {}", clip_field(status_detail)));
    }
    if !verdict_note.is_empty() {
        parts.push(format!("verdict.note: {}", clip_field(verdict_note)));
    }
    if parts.is_empty() {
        "no remote failure detail".to_string()
    } else {
        parts.join("; ")
    }
}

/// One bounded provenance field — remote-controlled prose clipped to
/// `MAX_PROVENANCE_CHARS` and flattened to a single line: a control
/// character must not forge extra `runtime.log` lines, since the log
/// tail lands in the durable report fact's diagnostic.
fn clip_field(s: &str) -> String {
    s.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .take(MAX_PROVENANCE_CHARS)
        .collect()
}

/// Whether bounded remote prose names auth-class provenance — the
/// provider's own error vocabulary, matched case-insensitively. The
/// strong markers are unambiguous credential vocabulary; "unauthorized"
/// alone is ordinary prose (it appears in tool/diff evidence), so it
/// counts only as a quoted type value — a bare `401 Unauthorized` or
/// `Unauthorized 401` ordering is deliberately not admitted: without a
/// status keyword it is indistinguishable from "line 401: unauthorized
/// access logged".
/// Status codes count only when the *immediately preceding word* is a
/// status keyword — a bare "401" in a timestamp fraction, SHA, or
/// "error on line 401" is not the HTTP status. Bare "forbidden" is
/// deliberately absent: it is ordinary refusal prose (branch
/// protection, read-only policies), not credential repair — a 403
/// rides the status-context check instead.
fn text_has_auth_marker(text: &str) -> bool {
    let lower = text.to_lowercase();
    [
        "authentication_error",
        "authentication error",
        "invalid credential",
        "invalid api key",
        "invalid_api_key",
        "bad credentials",
        "bad_credentials",
        "invalid_token",
    ]
    .iter()
    .any(|m| lower.contains(m))
        || lower.contains("\"unauthorized\"")
        || lower.contains("'unauthorized'")
        || contains_status_code(&lower, "401")
        || contains_status_code(&lower, "403")
}

/// A status-code mention whose *immediately preceding word* — the
/// last `[A-Za-z0-9_]+` run before it, separated only by punctuation
/// and whitespace — is a status keyword. Whole-word matching is what
/// keeps "error on line 401", "barcode 401", "https 403", SHAs, and
/// "session_error" from satisfying the context gate while
/// "statusCode":401, "status_code: 401", "error_code=401",
/// "error: 401", and "HTTP 401" all match.
fn contains_status_code(text: &str, code: &str) -> bool {
    text.match_indices(code).any(|(i, _)| {
        // The code must stand alone: any alphanumeric neighbor — a
        // timestamp fraction's digits or a SHA's hex letters — means
        // the digits are part of a longer token, not an HTTP status.
        let before = text[..i].chars().next_back();
        let after = text[i + code.len()..].chars().next();
        if before.is_some_and(|c| c.is_ascii_alphanumeric())
            || after.is_some_and(|c| c.is_ascii_alphanumeric())
        {
            return false;
        }
        preceding_status_word(&text[..i])
    })
}

/// The last identifier-like word before `prefix`'s end must be a
/// status keyword — skipping only non-word separators between the
/// word and the code.
fn preceding_status_word(prefix: &str) -> bool {
    let is_word = |c: char| c.is_ascii_alphanumeric() || c == '_';
    let mut idx = prefix.len();
    while idx > 0 {
        let c = prefix[..idx].chars().next_back().unwrap();
        if is_word(c) {
            break;
        }
        idx -= c.len_utf8();
    }
    let mut start = idx;
    while start > 0 {
        let c = prefix[..start].chars().next_back().unwrap();
        if !is_word(c) {
            break;
        }
        start -= c.len_utf8();
    }
    matches!(
        &prefix[start..idx],
        "status"
            | "statuscode"
            | "status_code"
            | "http_status"
            | "httpstatus"
            | "code"
            | "errorcode"
            | "error_code"
            | "http"
            | "error"
            | "response_code"
            | "responsecode"
    )
}

/// Evidence the attempt-level event streams carry — kind tokens the
/// remote *declares* on error-typed events (the events-layer mirror
/// of the document-level `error_class`/`failure.class`/`failure.kind`
/// extraction: `remote_failure`'s kind set treats them identically)
/// plus whether any error-bearing member's text carries an auth
/// marker.
#[derive(Default)]
struct AttemptEvidence {
    auth_marker: bool,
    kinds: Vec<String>,
}

/// What the collected attempt event streams
/// (`attempts/<attempt>/events.jsonl`) retain as provenance — the
/// layer where a `401 authentication_error` or a declared
/// `error_class` survives when the upper layers flatten it to
/// `session_error`. Absent or unreadable streams contribute no
/// evidence — never a failure. The scan walks at most
/// `MAX_ATTEMPT_DIRS` attempt directories in sorted order —
/// `read_dir` order is OS-dependent, so the cap must not pick a
/// different subset run to run.
fn attempts_evidence(results_dir: &Path) -> AttemptEvidence {
    let mut ev = AttemptEvidence::default();
    // The `attempts` root itself is gated like every other level — a
    // symlinked root is never followed out of the results tree.
    let attempts_root = results_dir.join("attempts");
    let Ok(root_type) = fs::symlink_metadata(&attempts_root).map(|m| m.file_type()) else {
        return ev;
    };
    if !root_type.is_dir() || root_type.is_symlink() {
        return ev;
    }
    let Ok(entries) = fs::read_dir(&attempts_root) else {
        return ev;
    };
    // Keep only the MAX_ATTEMPT_DIRS lexicographically-smallest real
    // directories — a bounded max-heap over `DirEntry::file_type`
    // (which never traverses the link, same never-follow convention as
    // `copy_tree`'s per-level check). The scan's memory stays bounded
    // no matter how many entries the remote tree carries, the selected
    // subset is independent of `read_dir`'s OS-dependent order, and
    // non-directory entries consume no slots.
    let mut top: std::collections::BinaryHeap<std::ffi::OsString> =
        std::collections::BinaryHeap::new();
    for entry in entries.flatten() {
        if !entry
            .file_type()
            .is_ok_and(|ft| ft.is_dir() && !ft.is_symlink())
        {
            continue;
        }
        top.push(entry.file_name());
        if top.len() > MAX_ATTEMPT_DIRS {
            top.pop();
        }
    }
    let mut dirs: Vec<_> = top
        .into_iter()
        .map(|name| attempts_root.join(name))
        .collect();
    dirs.sort();
    // Kind tokens dedupe case-insensitively and cap like detail_kinds
    // — presence, not the full stream, is what classification needs.
    let mut seen = std::collections::HashSet::new();
    for path in dirs {
        let window = read_window(&path.join("events.jsonl"), MAX_ATTEMPT_EVENTS_BYTES);
        let text = String::from_utf8_lossy(&window);
        for line in text.lines() {
            let Some(line_ev) = event_evidence(line) else {
                continue;
            };
            for kind in line_ev.kinds {
                if ev.kinds.len() < MAX_KIND_TOKENS && seen.insert(kind.to_ascii_lowercase()) {
                    ev.kinds.push(kind);
                }
            }
            if line_ev.text.is_some_and(|t| text_has_auth_marker(&t)) {
                ev.auth_marker = true;
            }
        }
    }
    ev
}

/// The provenance one events.jsonl line can carry — `Some` only for
/// an *error-typed* JSON event, and then only the error-bearing
/// members' content plus the kind tokens it declares. The stream is
/// the reviewer agent's telemetry: tool and read results embed the
/// *reviewed source* as payload, and that source can carry this
/// crate's own marker vocabulary verbatim ("authentication_error" in
/// a fixture is code, not a credential failure) — so a marker in a
/// non-error event, a sibling payload field of an error event, or a
/// malformed non-JSON line is prose, never provenance. An
/// `error`-family member that carries no content — null, false,
/// zero, an empty string, or an empty array/object — does not make a
/// line error-typed either: telemetry schemas that stamp
/// `"error": false` on every event would otherwise void the gate.
/// Each line parses under the crate's duplicate-member rule, same as
/// `read_json_bounded`: a duplicate-member line refuses rather than
/// last-winning a different gate or marker value.
struct EventEvidence {
    text: Option<String>,
    kinds: Vec<String>,
}

fn event_evidence(line: &str) -> Option<EventEvidence> {
    let v: Value = parse_unique_members(line.as_bytes()).ok()?;
    let obj = v.as_object()?;
    // An error-family member counts only when it carries content.
    let bearing = |v: &Value| match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().is_some_and(|f| f != 0.0),
        Value::String(s) => !s.is_empty(),
        Value::Array(a) => !a.is_empty(),
        Value::Object(o) => !o.is_empty(),
    };
    let member = |k: &str| obj.get(k).filter(|v| bearing(v));
    let mut errorish = ["error", "error_class", "failure"]
        .iter()
        .any(|k| member(k).is_some());
    for key in ["type", "event", "kind", "status", "level"] {
        if let Some(t) = obj.get(key).and_then(|v| v.as_str())
            && matches!(
                t.to_ascii_lowercase().as_str(),
                "error" | "failed" | "failure" | "fatal"
            )
        {
            errorish = true;
        }
    }
    if !errorish {
        return None;
    }
    // Evidence lives inside the error-bearing members — serialized so
    // structured fields keep their key context (a `"statusCode":401`
    // member must still match the status-word gate). Sibling payload
    // fields never join.
    let mut parts = Vec::new();
    for key in ["error", "error_class", "failure"] {
        if let Some(v) = member(key) {
            parts.push(match v {
                Value::String(s) => s.clone(),
                other => serde_json::to_string(other).unwrap_or_default(),
            });
        }
    }
    for key in ["message", "detail", "summary", "reason"] {
        if let Some(v) = obj.get(key) {
            parts.push(match v {
                Value::String(s) => s.clone(),
                other => serde_json::to_string(other).unwrap_or_default(),
            });
        }
    }
    // Kind tokens the event declares — the events-layer mirror of the
    // document-level `error_class`/`failure.class`/`failure.kind`
    // extraction: a bare "auth" in scan text is deliberately not a
    // prose marker, so the declared token rides the kind set instead.
    // Every token passes `kind_token`'s closed grammar first.
    let mut kinds = Vec::new();
    if let Some(k) = obj
        .get("error_class")
        .and_then(|v| v.as_str())
        .and_then(kind_token)
    {
        kinds.push(k);
    }
    for holder in ["error", "failure"] {
        if let Some(m) = obj.get(holder).and_then(|v| v.as_object()) {
            for key in ["class", "kind"] {
                if let Some(k) = m.get(key).and_then(|v| v.as_str()).and_then(kind_token) {
                    kinds.push(k);
                }
            }
        }
    }
    Some(EventEvidence {
        text: (!parts.is_empty()).then(|| parts.join("\n")),
        kinds,
    })
}

/// A bounded read *window* — unlike `read_bounded`, an over-cap file
/// yields its first `cap` bytes rather than a refusal: the scan hunts
/// provenance, it does not need the complete body. The same
/// symlink-refusal and regular-file gate apply; anything else yields
/// no evidence.
fn read_window(path: &Path, cap: u64) -> Vec<u8> {
    let Ok(meta) = fs::symlink_metadata(path) else {
        return Vec::new();
    };
    if !meta.file_type().is_file() {
        return Vec::new();
    }
    let Ok(file) = fs::File::open(path) else {
        return Vec::new();
    };
    let mut bytes = Vec::new();
    let _ = file.take(cap).read_to_end(&mut bytes);
    bytes
}

// ----------------------------------------------------------------------
// pieces
// ----------------------------------------------------------------------

struct PullRef {
    number: u64,
    merge_base_oid: String,
    head_oid: String,
}

/// The node resolution stage — the GraphQL fields `resolve_pull`
/// needs before the compare call: display number, the live head pin,
/// and the base branch name the merge-base is computed against.
struct PullNode {
    number: u64,
    head_oid: String,
    base_ref_name: String,
}

/// `gh api graphql` argv for the node-id resolution — every
/// request-supplied value rides `-f` (a raw string field). `-F`
/// would read an `@`-prefixed value as a FILENAME and send the file's
/// contents to api.github.com — a credential path, not an option.
fn graphql_node_args(query: &str, node_id: &str) -> Vec<String> {
    vec![
        "api".into(),
        "graphql".into(),
        "-f".into(),
        format!("query={query}"),
        "-f".into(),
        format!("id={node_id}"),
    ]
}

/// `target.change` is the GitHub PR node/database id — resolve it to
/// the display number + ref pins in one bounded GraphQL call.
fn resolve_pull(
    gh: &str,
    env: &[(String, String)],
    repo: &str,
    node_id: &str,
    deadline: Option<Instant>,
    log: &mut report::RuntimeLog,
) -> Result<PullRef, LaneFail> {
    // The node→repository binding is part of the identity check: a
    // node id minted on another repository must never resolve through
    // this repository's pull namespace (mirrors the reference
    // resolver in workloop-github).
    const QUERY: &str = "query($id:ID!){node(id:$id){__typename ... on PullRequest{number headRefOid baseRefName repository{nameWithOwner}}}}";
    let out = tool(
        "gh api graphql",
        &[gh.to_string()],
        &graphql_node_args(QUERY, node_id),
        env,
        GH_API_TIMEOUT,
        deadline,
        log,
    )?;
    let v: Value = serde_json::from_str(out.stdout_text().trim())
        .map_err(|e| LaneFail::unavailable(format!("graphql response parse: {e}")))?;
    let node = pull_ref_from_node(&v["data"]["node"], repo)?;
    let merge_base_oid = resolve_merge_base(
        gh,
        env,
        repo,
        &node.base_ref_name,
        &node.head_oid,
        deadline,
        log,
    )?;
    Ok(PullRef {
        number: node.number,
        merge_base_oid,
        head_oid: node.head_oid,
    })
}

/// Interpret the resolved `node` as this repository's pull request. A
/// node id minted on another repository — or on a non-PR object — is a
/// typed refusal, never a number to bundle (INV-002).
fn pull_ref_from_node(node: &Value, repo: &str) -> Result<PullNode, LaneFail> {
    if node.get("__typename").and_then(|t| t.as_str()) != Some("PullRequest") {
        return Err(LaneFail::missing(format!(
            "change id does not resolve to a PullRequest on {repo}"
        )));
    }
    let nwo = node
        .pointer("/repository/nameWithOwner")
        .and_then(|s| s.as_str())
        .unwrap_or("");
    if !nwo.eq_ignore_ascii_case(repo) {
        return Err(LaneFail::missing(format!(
            "change id resolves to {nwo}, not {repo}"
        )));
    }
    let number = node
        .get("number")
        .and_then(|n| n.as_u64())
        .ok_or_else(|| LaneFail::missing("pull number absent from node resolution"))?;
    let base_ref_name = node
        .get("baseRefName")
        .and_then(|s| s.as_str())
        .unwrap_or("")
        .to_string();
    // Remote data bound for a REST path segment — hold it to a
    // conservative ref grammar before it enters argv.
    if !is_branch_ref(&base_ref_name) {
        return Err(LaneFail::missing(format!(
            "pull base ref name absent or unsafe: {base_ref_name:?}"
        )));
    }
    let head_oid = node
        .get("headRefOid")
        .and_then(|s| s.as_str())
        .unwrap_or("")
        .to_string();
    Ok(PullNode {
        number,
        head_oid,
        base_ref_name,
    })
}

/// A ref name headed for a REST compare path segment: ref-format
/// characters only, no traversal or absolute path.
fn is_branch_ref(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 255
        && !name.contains("..")
        && !name.starts_with('/')
        && !name.ends_with('/')
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | '/'))
}

/// `gh api` argv for the live merge-base: REST `compare` answers
/// `merge_base_commit` — the commit the PR's diff is actually computed
/// against — which GraphQL `baseRefOid` is NOT (it records the base
/// branch head at the PR's last sync event).
fn merge_base_args(repo: &str, base_ref_name: &str, head_oid: &str) -> Vec<String> {
    vec![
        "api".into(),
        format!("repos/{repo}/compare/{base_ref_name}...{head_oid}"),
        "--jq".into(),
        ".merge_base_commit.sha".into(),
    ]
}

/// The live merge-base of the pull's base branch and head —
/// `merge_base(baseRefName, headRefOid)`. `--jq` keeps the stdout
/// under the cap: the REST compare body itself can carry hundreds of
/// file entries past the output bound.
fn resolve_merge_base(
    gh: &str,
    env: &[(String, String)],
    repo: &str,
    base_ref_name: &str,
    head_oid: &str,
    deadline: Option<Instant>,
    log: &mut report::RuntimeLog,
) -> Result<String, LaneFail> {
    let out = tool(
        "gh api compare",
        &[gh.to_string()],
        &merge_base_args(repo, base_ref_name, head_oid),
        env,
        GH_API_TIMEOUT,
        deadline,
        log,
    )?;
    let stdout = out.stdout_text();
    let sha = stdout.trim();
    if !is_sha40(sha) {
        return Err(LaneFail::missing(format!(
            "merge-base unresolved for {repo} {base_ref_name}...{head_oid}"
        )));
    }
    Ok(sha.to_string())
}

/// The live ref pins must equal the bound target — a moved head or a
/// moved diff base means the request's review target no longer exists
/// (INV-002). The base pin is the PR's live merge-base compared
/// against the bound diff base `target.base` — the fork point the
/// sealed capture diffs from. A rebase or retarget moves the
/// merge-base; an ordinary advance of the target branch does not —
/// and a head push under an advanced base does not either, so the
/// publish→re-review arc survives a moving base.
fn check_pull_pins(pr: &PullRef, bound_head: &str, bound_base: &str) -> Result<(), LaneFail> {
    if pr.head_oid != bound_head {
        return Err(LaneFail::missing(format!(
            "review target stale: live head {} != bound head {}",
            pr.head_oid, bound_head
        )));
    }
    if pr.merge_base_oid != bound_base {
        return Err(LaneFail::missing(format!(
            "review target stale: live merge-base {} != bound diff base {}",
            pr.merge_base_oid, bound_base
        )));
    }
    Ok(())
}

fn check_capture(
    capture: &Value,
    repo: &str,
    pr: u64,
    base: &str,
    head: &str,
) -> Result<(), LaneFail> {
    if capture.get("kind").and_then(|v| v.as_str()) != Some("live-pr-capture")
        || capture.get("schema_version").and_then(|v| v.as_u64()) != Some(1)
    {
        return Err(LaneFail::unavailable("capture is not a live-pr-capture v1"));
    }
    let pr_obj = &capture["pull_request"];
    if capture.get("repo").and_then(|v| v.as_str()) != Some(repo)
        || capture.get("pr").and_then(|v| v.as_u64()) != Some(pr)
    {
        return Err(LaneFail::missing(
            "capture repo/pr does not match the bound target",
        ));
    }
    if pr_obj.get("head_sha").and_then(|v| v.as_str()) != Some(head)
        || pr_obj.get("base_sha").and_then(|v| v.as_str()) != Some(base)
    {
        return Err(LaneFail::missing(
            "review target stale: captured base/head diverged from the bound target",
        ));
    }
    Ok(())
}

fn build_cloud_request(
    request: &WorkerRequestV2,
    cc: &CloudConfig,
    capture: &Value,
    pr: u64,
) -> Value {
    let pr_obj = &capture["pull_request"];
    let mut model = json!({"provider": cc.model_provider, "id": cc.model_id});
    if let Some(v) = &cc.model_variant {
        model["variant"] = json!(v);
    }
    let timeout = request.budget.max_runtime_seconds.clamp(1, 3600);
    let mut req = json!({
        "schema_version": 1,
        "kind": "cloud-review-request",
        "repo": capture.get("repo").and_then(|v| v.as_str()).unwrap_or(""),
        "pr": pr,
        "base_sha": pr_obj.get("base_sha").and_then(|v| v.as_str()).unwrap_or(""),
        "head_sha": pr_obj.get("head_sha").and_then(|v| v.as_str()).unwrap_or(""),
        "execution": "shadow-judge",
        "adapter": cc.adapter,
        "model": model,
        "timeout_seconds": timeout,
        "repo_checkout": cc.repo_checkout,
        "publication_mode": "dry-run",
        "profile_member": "profile/cw-profile.json",
        "ledger_member": Value::Null,
        "evidence_members": [],
    });
    let mut judge = cc.judge.clone().unwrap_or_else(|| json!({}));
    // The dispatch turn bound maps to the judge's step bound when the
    // lane config does not pin one.
    if judge.get("max_steps").is_none() && request.budget.max_turns > 0 {
        judge["max_steps"] = json!(request.budget.max_turns.min(10000));
    }
    if judge.as_object().is_some_and(|o| !o.is_empty()) {
        req["judge"] = judge;
    }
    req
}

/// The bundle's provenance member — opaque JSON to the lane; carries
/// the taisan invocation identity (never secrets).
fn profile_doc(request: &WorkerRequestV2) -> Value {
    json!({
        "kind": "taisan-cloud-review",
        "adapter": "taisan-worker-cloud-review",
        "adapter_version": env!("CARGO_PKG_VERSION"),
        "request_id": request.request_id,
        "invocation_id": request.invocation_id,
        "work_id": request.work_id,
        "execution_id": request.execution_id,
        "store_id": request.store_id,
    })
}

fn write_member(path: &Path, doc: &Value) -> Result<(), String> {
    fs::write(path, serde_json::to_vec_pretty(doc).expect("json"))
        .map_err(|e| format!("{}: {e}", path.display()))
}

/// Secret material at rest: the file must exist 0600 from creation —
/// never a umask-window write followed by a chmod (INV-001).
#[cfg(unix)]
fn write_private(path: &Path, bytes: &[u8]) -> Result<(), String> {
    use std::os::unix::fs::OpenOptionsExt;
    let mut f = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .map_err(|e| format!("{}: {e}", path.display()))?;
    std::io::Write::write_all(&mut f, bytes).map_err(|e| format!("{}: {e}", path.display()))
}

#[cfg(not(unix))]
fn write_private(path: &Path, bytes: &[u8]) -> Result<(), String> {
    fs::write(path, bytes).map_err(|e| format!("{}: {e}", path.display()))
}

/// `review-bundle-manifest` v1 — every regular file declared with
/// path/sha256/bytes/kind; symlinks and special files refuse.
fn write_manifest(dir: &Path, bundle_id: &str) -> Result<(), String> {
    let mut members = Vec::new();
    walk(dir, dir, &mut members)?;
    members.sort_by(|a, b| a.0.cmp(&b.0));
    let members: Vec<Value> = members
        .into_iter()
        .map(|(rel, sha, bytes)| {
            json!({
                "path": rel,
                "sha256": sha,
                "bytes": bytes,
                "kind": rel.split('/').next().unwrap_or("file"),
            })
        })
        .collect();
    write_member(
        &dir.join("manifest.json"),
        &json!({
            "schema_version": 1,
            "kind": "review-bundle-manifest",
            "bundle_id": bundle_id.chars().take(128).collect::<String>(),
            "created_at": rfc3339_now(),
            "members": members,
        }),
    )
}

fn walk(dir: &Path, root: &Path, out: &mut Vec<(String, String, u64)>) -> Result<(), String> {
    for entry in fs::read_dir(dir).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        let ft = entry.file_type().map_err(|e| e.to_string())?;
        if ft.is_symlink() {
            return Err(format!("symlink in bundle: {}", entry.path().display()));
        }
        if ft.is_dir() {
            walk(&entry.path(), root, out)?;
        } else if ft.is_file() {
            let rel = entry
                .path()
                .strip_prefix(root)
                .map_err(|_| "bundle path escape".to_string())?
                .to_string_lossy()
                .replace('\\', "/");
            if rel == "manifest.json" {
                continue;
            }
            // Members under capture/ are child-produced — read them
            // under the evidence bound instead of buffering untrusted
            // bytes without a cap.
            let data = read_bounded(&entry.path(), MAX_EVIDENCE_BYTES)?;
            let mut h = Sha256::new();
            h.update(&data);
            use std::fmt::Write;
            let hex = h
                .finalize()
                .iter()
                .fold(String::with_capacity(64), |mut s, b| {
                    let _ = write!(s, "{b:02x}");
                    s
                });
            out.push((rel, hex, data.len() as u64));
        } else {
            return Err(format!(
                "special file in bundle: {}",
                entry.path().display()
            ));
        }
    }
    Ok(())
}

/// R78/WS-24: the review input the supervisor materialized under
/// `input/review-source.json` must parse, digest to the request's
/// declared `review_source.digest`, and bind the same wire `target`
/// (which transitively binds `diff_digest`). An absent, stale, or
/// foreign source makes the request invalid — `missing_required_input`.
fn verify_review_source(
    input_dir: &Path,
    review_source: &workloop_core::worker_v2::ReviewSourceRef,
    target: &DiffTarget,
) -> Result<(), LaneFail> {
    let bytes = read_bounded(
        &input_dir.join("review-source.json"),
        MAX_REVIEW_SOURCE_BYTES,
    )
    .map_err(|e| LaneFail::missing(format!("review source undeliverable: {e}")))?;
    let source = workloop_core::worker_v2::ReviewSourceBody::parse(&bytes)
        .map_err(|e| LaneFail::missing(format!("review source malformed: {e:?}")))?;
    if source.wire_digest() != review_source.digest {
        return Err(LaneFail::missing(
            "review source digest mismatch — the materialized body is stale or foreign",
        ));
    }
    let wire_target = serde_json::to_value(target)
        .map_err(|e| LaneFail::unavailable(format!("target serialize: {e}")))?;
    if source.target != wire_target {
        return Err(LaneFail::missing(
            "review source target mismatch — the materialized body binds a different target",
        ));
    }
    Ok(())
}

/// Per-file `git diff` argv — `--literal-pathspecs` because a leading
/// `:` in a repo filename is pathspec magic even after `--`; a file
/// named `:(exclude)*` must name itself, never a magic pattern.
fn diff_file_args<'a>(base: &'a str, head: &'a str, path: &'a str) -> [&'a str; 6] {
    ["--literal-pathspecs", "diff", base, head, "--", path]
}

/// One capture file member — the same names upstream `filesFromRaw`
/// emits for `live-pr-capture` v1 (`status`/`additions`/`deletions`/
/// `patch` all optional in the schema).
struct CapturedFile {
    path: String,
    status: Option<String>,
    additions: Option<u64>,
    deletions: Option<u64>,
    /// The measured patch byte size (pass A); the retained text
    /// (pass B) lands in `patch` only for the budget-retained set.
    patch_bytes: Option<usize>,
    patch: Option<String>,
}

impl CapturedFile {
    fn wire(&self) -> Value {
        let mut f = json!({"path": self.path});
        let m = f.as_object_mut().expect("path member is an object");
        if let Some(s) = &self.status {
            m.insert("status".into(), json!(s));
        }
        if let Some(a) = self.additions {
            m.insert("additions".into(), json!(a));
        }
        if let Some(d) = self.deletions {
            m.insert("deletions".into(), json!(d));
        }
        if let Some(p) = &self.patch {
            m.insert("patch".into(), json!(p));
        }
        f
    }

    /// The risk-order key upstream uses for budget degrade: changed
    /// lines descending.
    fn changed_lines(&self) -> u64 {
        self.additions.unwrap_or(0) + self.deletions.unwrap_or(0)
    }
}

/// `git diff --numstat -z` → `(path, additions, deletions)` — `-`
/// counts (binary) parse to `None`, and a rename record's empty path
/// field is followed by old/new NUL-separated names where the new
/// name is canonical.
type NumStat = (String, Option<u64>, Option<u64>);

fn parse_numstat_z(bytes: &[u8]) -> Result<Vec<NumStat>, String> {
    let toks: Vec<&[u8]> = bytes.split(|b| *b == 0).filter(|t| !t.is_empty()).collect();
    let mut out = Vec::with_capacity(toks.len());
    let mut i = 0;
    while i < toks.len() {
        let rec = String::from_utf8_lossy(toks[i]);
        i += 1;
        let mut parts = rec.splitn(3, '\t');
        let adds = parts.next().unwrap_or("").parse::<u64>().ok();
        let dels = parts.next().unwrap_or("").parse::<u64>().ok();
        let mut path = parts.next().unwrap_or("").to_string();
        if path.is_empty() {
            i += 1; // old name — the new name is the canonical capture path
            path = toks
                .get(i)
                .map(|t| String::from_utf8_lossy(t).into_owned())
                .unwrap_or_default();
            i += 1;
        }
        if path.is_empty() {
            return Err("numstat record without a path".into());
        }
        out.push((path, adds, dels));
    }
    Ok(out)
}

/// `git diff --name-status -z` → `(new-path, status)` — a rename/copy
/// record is `<code>`\0old\0new where the new name is canonical.
fn parse_name_status_z(bytes: &[u8]) -> Result<Vec<(String, String)>, String> {
    let toks: Vec<String> = bytes
        .split(|b| *b == 0)
        .filter(|t| !t.is_empty())
        .map(|t| String::from_utf8_lossy(t).into_owned())
        .collect();
    let mut out = Vec::with_capacity(toks.len());
    let mut i = 0;
    while i < toks.len() {
        let status = toks[i].clone();
        i += 1;
        let path = match status.chars().next().unwrap_or('?') {
            'R' | 'C' => {
                i += 1; // old name — the new name is canonical
                toks.get(i).cloned().unwrap_or_default()
            }
            _ => toks.get(i).cloned().unwrap_or_default(),
        };
        i += 1;
        if path.is_empty() {
            return Err("name-status record without a path".into());
        }
        out.push((path, status));
    }
    Ok(out)
}

/// `DiffTarget` objects are documented 40-lowercase-hex — check the
/// shape before any argv use.
fn is_sha40(s: &str) -> bool {
    s.len() == 40
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// The GitHub-status spelling the capture schema carries, from the
/// `name-status` letter.
fn status_name(letter: char) -> Option<String> {
    match letter {
        'A' => Some("added".into()),
        'M' | 'T' => Some("modified".into()),
        'D' => Some("removed".into()),
        'R' => Some("renamed".into()),
        'C' => Some("copied".into()),
        _ => None,
    }
}

/// Seconds-since-epoch → `YYYY-MM-DDTHH:MM:SSZ` — the `captured_at`
/// member spelling (Howard Hinnant's civil-from-days).
fn iso_utc(secs: u64) -> String {
    let z = (secs / 86400) as i64 + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = (z - era * 146097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    let t = secs % 86400;
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        y,
        m,
        d,
        t / 3600,
        (t % 3600) / 60,
        t % 60
    )
}

/// Build the `live-pr-capture` v1 member from the sealed workspace
/// checkout — the diff between the request's pinned `base` and `head`
/// objects. No remote read happens here (R78/WS-24): review evidence
/// that only exists remotely (threads, check runs) is named in
/// `missing` rather than invented, the same honesty convention the
/// upstream fetch path uses. The file-count bound fails closed; the
/// patch-byte budget degrades stat-first, risk-ordered, mirroring
/// upstream `filesFromRaw`.
struct CaptureArgs<'a> {
    workspace: &'a Path,
    repo: &'a str,
    pr: u64,
    target: &'a DiffTarget,
    env: &'a [(String, String)],
    deadline: Option<Instant>,
}

fn build_capture(args: &CaptureArgs<'_>, log: &mut report::RuntimeLog) -> Result<Value, LaneFail> {
    let CaptureArgs {
        workspace,
        repo,
        pr,
        target,
        env,
        deadline,
    } = args;
    let ws = workspace.to_string_lossy().into_owned();
    let argv0 = ["git".to_string()];
    let mut git = |name: &str, args: &[&str]| {
        let mut argv = vec![
            "-C".into(),
            ws.clone(),
            "-c".into(),
            "safe.directory=*".into(),
        ];
        argv.extend(args.iter().map(|s| (*s).to_string()));
        tool(name, &argv0, &argv, env, GIT_TIMEOUT, *deadline, log)
    };

    let name_status = git(
        "git diff --name-status",
        &["diff", "--name-status", "-z", &target.base, &target.head],
    )?;
    let numstat = git(
        "git diff --numstat",
        &["diff", "--numstat", "-z", &target.base, &target.head],
    )?;
    let listed = parse_name_status_z(&name_status.stdout)
        .map_err(|e| LaneFail::unavailable(format!("git name-status: {e}")))?;
    if listed.len() > CAPTURE_MAX_FILES {
        return Err(LaneFail::missing(format!(
            "the bound diff touches {} files, beyond the capture bound of {CAPTURE_MAX_FILES}",
            listed.len()
        )));
    }
    let stats: BTreeMap<String, (Option<u64>, Option<u64>)> = parse_numstat_z(&numstat.stdout)
        .map_err(|e| LaneFail::unavailable(format!("git numstat: {e}")))?
        .into_iter()
        .map(|(p, a, d)| (p, (a, d)))
        .collect();

    let mut missing: Vec<String> = vec!["threads".into(), "ci".into()];
    if listed.is_empty() {
        missing.push("diff_empty".into());
    }
    let mut files: Vec<CapturedFile> = Vec::with_capacity(listed.len());
    let mut total_patch_bytes = 0usize;
    // Pass A — measure each file's patch byte size without retaining
    // it: a 200-file diff times the per-call output cap is never
    // buffered at once. Only the ≤CAPTURE_MAX_PATCH_BYTES retained
    // set is read a second time below.
    for (path, status) in &listed {
        let (adds, dels) = stats.get(path).copied().unwrap_or((None, None));
        let mut file = CapturedFile {
            path: path.clone(),
            status: status_name(status.chars().next().unwrap_or('?')),
            additions: adds,
            deletions: dels,
            patch_bytes: None,
            patch: None,
        };
        // Binary entries (no line counts) and any per-file hunk over
        // the output cap carry no patch — evidence loss is named,
        // never invented (upstream `diff_hunk:` convention).
        if file.additions.is_some() || file.deletions.is_some() {
            let out = git(
                "git diff file",
                &diff_file_args(&target.base, &target.head, path),
            )?;
            if out.stdout.len() >= OUT_CAP {
                missing.push(format!("diff_hunk:{path}"));
            } else {
                file.patch_bytes = Some(out.stdout.len());
                total_patch_bytes += out.stdout.len();
            }
        } else {
            missing.push(format!("diff_hunk:{path}"));
        }
        files.push(file);
    }

    // Patch-byte budget — upstream `filesFromRaw` semantics: stats
    // stay on every file; when the total exceeds the bound the files
    // order risk-first (changed lines descending, path ascending) and
    // the greedy fit keeps the most-changed hunks, the rest go
    // stat-only and the coverage marker records the degrade.
    let degraded = total_patch_bytes > CAPTURE_MAX_PATCH_BYTES;
    if degraded {
        files.sort_by(|a, b| {
            b.changed_lines()
                .cmp(&a.changed_lines())
                .then_with(|| a.path.cmp(&b.path))
        });
    }
    // Pass B — fetch the text only for patches that fit the budget.
    let mut reviewed_bytes = 0usize;
    let mut reviewed_files = 0usize;
    for f in &mut files {
        let Some(size) = f.patch_bytes else { continue };
        if reviewed_bytes + size > CAPTURE_MAX_PATCH_BYTES {
            missing.push(format!("diff_hunk:{}", f.path));
            continue;
        }
        let out = git(
            "git diff file",
            &diff_file_args(&target.base, &target.head, &f.path),
        )?;
        if out.stdout.len() >= OUT_CAP {
            missing.push(format!("diff_hunk:{}", f.path));
            continue;
        }
        let patch = String::from_utf8_lossy(&out.stdout).into_owned();
        reviewed_bytes += patch.len();
        reviewed_files += 1;
        f.patch = Some(patch);
    }
    let mut coverage = Value::Null;
    if degraded {
        coverage = json!({
            "total_files": files.len(),
            "reviewed_files": reviewed_files,
            "total_patch_bytes": total_patch_bytes,
            "reviewed_patch_bytes": reviewed_bytes,
            "patch_percent": (reviewed_bytes * 100) / total_patch_bytes,
        });
    }

    let captured_at = iso_utc(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0),
    );
    let mut doc = json!({
        "schema_version": 1,
        "kind": "live-pr-capture",
        "repo": repo,
        "pr": pr,
        "captured_at": captured_at,
        "pull_request": {
            // The base the sealed diff was computed against — the same
            // pin `check_pull_pins` verifies against the live
            // merge-base, never the moving target-branch head.
            "base_sha": target.base,
            "head_sha": target.head,
            "head_pinned": true,
        },
        "files": files.iter().map(CapturedFile::wire).collect::<Vec<_>>(),
        "threads": [],
        "missing": missing,
    });
    if !coverage.is_null() {
        doc["coverage"] = coverage;
    }
    log.note(format!(
        "capture: {} files, {} patch bytes from the sealed workspace diff",
        files.len(),
        total_patch_bytes
    ));
    Ok(doc)
}

/// Map arbitrary text onto the cwctl ident grammar
/// `[A-Za-z0-9][A-Za-z0-9._-]{0,62}` — bytes outside the set become
/// `-`, leading non-alphanumerics drop so the emitted id always opens
/// with an alphanumeric, and `fallback` covers an all-invalid input.
fn sanitize_ident(text: &str, max: usize, fallback: &str) -> String {
    let mut out = String::with_capacity(max.min(text.len()));
    for c in text.chars() {
        let c = if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
            c
        } else {
            '-'
        };
        if out.is_empty() && !c.is_ascii_alphanumeric() {
            continue;
        }
        out.push(c);
        if out.len() >= max {
            break;
        }
    }
    if out.is_empty() { fallback.into() } else { out }
}

/// `<repo-slug>-cloud-pr-<N>` — the pilot job-id convention, bounded to
/// the cwctl ident grammar (jobs cap at 60 chars).
fn job_id_for(repo: &str, pr: u64) -> String {
    let suffix = format!("-cloud-pr-{pr}");
    let slug = sanitize_ident(
        &repo.replace('/', "-"),
        60usize.saturating_sub(suffix.len()),
        "repo",
    );
    format!("{slug}{suffix}")
}

/// A cwctl-ident run id derived from the invocation: deterministic per
/// dispatch, unique across re-mints via the request-id digest tail.
fn run_id_for(request: &WorkerRequestV2) -> String {
    let digest =
        workloop_core::domain::sha256_hex("cloud-run-id-v1", request.request_id.as_bytes());
    let head = sanitize_ident(&request.invocation_id, 63usize.saturating_sub(9), "inv");
    format!("{head}-{}", &digest[..8])
}

/// `cwctl review-pilot <sub>` with the lane env; a non-zero exit is
/// returned as the outcome for the caller to classify.
fn cwctl(
    cfg: &Config,
    env: &[(String, String)],
    bound: Duration,
    deadline: Option<Instant>,
    log: &mut report::RuntimeLog,
    args: &[String],
    name: &str,
) -> Result<procutil::Outcome, procutil::Outcome> {
    let timeout = capped(bound, deadline).map_err(|_| procutil::Outcome {
        success: false,
        code: None,
        stdout: vec![],
        stdout_tail: vec![],
        stderr_tail: vec![],
        timed_out: true,
    })?;
    log.note(format!("$ cwctl {}", args.join(" ")));
    match procutil::run(
        std::slice::from_ref(&cfg.cwctl),
        args,
        env,
        timeout,
        OUT_CAP,
    ) {
        Err(e) => {
            log.note(format!("{name}: spawn {e}"));
            Err(procutil::Outcome {
                success: false,
                code: None,
                stdout: vec![],
                stdout_tail: vec![],
                stderr_tail: e.into_bytes(),
                timed_out: false,
            })
        }
        Ok(out) => {
            if out.timed_out {
                log.note(format!("{name}: timed out"));
                return Err(out);
            }
            if !out.success {
                log.note(format!(
                    "{name}: {} — {}",
                    out.status_text(),
                    out.tail(2048)
                ));
                return Err(out);
            }
            Ok(out)
        }
    }
}

/// Poll `cwctl review-pilot status` to a terminal remote state or the
/// request deadline. Terminal set: succeeded/failed/cancelled —
/// `uncertain` and in-flight states keep polling; a cwctl-level error
/// is transient for polling purposes (the record is durable).
fn poll(
    cfg: &Config,
    env: &[(String, String)],
    deadline: Option<Instant>,
    log: &mut report::RuntimeLog,
    job: &str,
    run: &str,
) -> Result<String, LaneFail> {
    loop {
        if remaining(deadline).is_zero() {
            // Best-effort cancel — the cloud run may be past recall.
            let _ = cwctl(
                cfg,
                env,
                CANCEL_TIMEOUT,
                Some(Instant::now() + CANCEL_TIMEOUT),
                log,
                &[
                    "review-pilot".into(),
                    "cancel".into(),
                    job.to_string(),
                    run.to_string(),
                ],
                "cancel",
            );
            return Err(LaneFail::deadline(
                "cloud run exceeded the request deadline",
            ));
        }
        let out = cwctl(
            cfg,
            env,
            STATUS_TIMEOUT,
            deadline,
            log,
            &[
                "review-pilot".into(),
                "status".into(),
                job.to_string(),
                run.to_string(),
            ],
            "status",
        );
        match out {
            Ok(o) => {
                let text = o.stdout_text();
                if let Some(state) = parse_remote_state(&text)
                    && ["succeeded", "failed", "cancelled"].contains(&state.as_str())
                {
                    return Ok(state);
                }
            }
            Err(o) => {
                // A single status call exhausting its own bound is a
                // transient — loop back and let the top-of-loop check
                // decide whether the request deadline itself fired.
                if o.timed_out {
                    log.note("status call hit its bound; re-polling");
                }
            }
        }
        std::thread::sleep(STATUS_POLL.min(remaining(deadline)));
    }
}

/// `<job>: <run> remote=<state> exec=<name>` — extract `remote=`.
fn parse_remote_state(text: &str) -> Option<String> {
    let idx = text.find("remote=")? + 7;
    let tail = &text[idx..];
    let end = tail.find(' ').unwrap_or(tail.len());
    Some(tail[..end].trim().to_string())
}

fn read_json_bounded(path: &Path, cap: u64, name: &str) -> Result<Value, LaneFail> {
    let bytes =
        read_bounded(path, cap).map_err(|e| LaneFail::unavailable(format!("{name}: {e}")))?;
    // Remote-produced evidence parses under the same rule as the
    // bindings loader: duplicate member names refuse at every depth —
    // a duplicate-key verdict must never last-win a different result.
    parse_unique_members(&bytes).map_err(|e| LaneFail::unavailable(format!("{name}: parse {e}")))
}

fn rfc3339_now() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    // Minimal UTC formatting — no chrono dep.
    let (days, rem) = (secs / 86400, secs % 86400);
    let (h, m, s) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    let (y, mo, d) = civil_from_days(days as i64);
    format!("{y:04}-{mo:02}-{d:02}T{h:02}:{m:02}:{s:02}Z")
}

fn civil_from_days(z: i64) -> (i64, u64, u64) {
    // Howard Hinnant's civil-from-days.
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = (z - era * 146097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

// ----------------------------------------------------------------------
// tests
// ----------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::io::Write;
    use std::path::PathBuf;

    fn tmpdir(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("cr-lane-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        fs::create_dir_all(&d).unwrap();
        d
    }

    fn bindings(cloud_review: Value) -> Value {
        json!({
            "format_version": "taisan.worker.bindings/1",
            "model": "m",
            "cloud_review": cloud_review,
        })
    }

    fn full_cloud() -> Value {
        json!({
            "adapter": "opencode",
            "model_provider": "p", "model_id": "m-id",
            "gcp_project": "proj", "region": "us-central1",
            "job_name": "cw-review-pilot",
            "bundle_uri": "gs://b/bundles",
            "results_uri": "gs://b/results",
        })
    }

    #[test]
    fn cloud_config_validates_the_extension_member() {
        let dir = tmpdir("cfg");
        let p = dir.join("b.json");

        // absent file → None
        assert!(load_cloud_config(&dir.join("absent")).unwrap().is_none());

        // missing extension member → refused
        fs::write(
            &p,
            json!({"format_version": "taisan.worker.bindings/1", "model": "m"}).to_string(),
        )
        .unwrap();
        assert!(load_cloud_config(&p).is_err());

        // wrong format version → refused
        fs::write(
            &p,
            json!({"format_version": "x/9", "cloud_review": full_cloud()}).to_string(),
        )
        .unwrap();
        assert!(load_cloud_config(&p).is_err());

        // bad adapter → refused
        let mut bad = full_cloud();
        bad["adapter"] = json!("nope");
        fs::write(&p, bindings(bad).to_string()).unwrap();
        assert!(load_cloud_config(&p).is_err());

        // non-fixture without model pins → refused
        let mut bad = full_cloud();
        bad.as_object_mut().unwrap().remove("model_id");
        fs::write(&p, bindings(bad).to_string()).unwrap();
        assert!(load_cloud_config(&p).is_err());

        // fixture adapter tolerates absent model pins
        let mut fix = full_cloud();
        fix["adapter"] = json!("fixture");
        fix.as_object_mut().unwrap().remove("model_id");
        fix.as_object_mut().unwrap().remove("model_provider");
        fs::write(&p, bindings(fix).to_string()).unwrap();
        let cc = load_cloud_config(&p).unwrap().unwrap();
        assert_eq!(cc.adapter, "fixture");
        assert_eq!(cc.transport, "gcloud");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn creds_parse_env_file() {
        let dir = tmpdir("creds");
        let p = dir.join("auth");
        let mut f = fs::File::create(&p).unwrap();
        writeln!(f, "# comment").unwrap();
        writeln!(f, "GH_TOKEN=tok123").unwrap();
        writeln!(f, "GOOGLE_APPLICATION_CREDENTIALS_JSON={{\"k\":1}}").unwrap();
        drop(f);
        let c = load_creds(&p).unwrap();
        assert_eq!(c.gh_token.as_deref(), Some("tok123"));
        assert!(c.gcp_key_json.is_some());

        // The CW_REVIEW_GH_* mint trio rides the same env file and is
        // forwarded only to cwctl — ambient names stay deny-listed.
        fs::write(&p, "CW_REVIEW_GH_APP_ID=42\nCW_REVIEW_GH_SECRET=s\n").unwrap();
        let c = load_creds(&p).unwrap();
        assert_eq!(c.review_gh.len(), 2);

        // malformed line refuses
        fs::write(&p, "NOEQUALS\n").unwrap();
        assert!(load_creds(&p).is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    /// INV-001: each child sees only the secret class it needs; the
    /// sanitized ambient env (also the delegate's) carries none of the
    /// credential-bearing names.
    #[test]
    fn child_envs_scope_secrets_least_privilege() {
        let creds = LaneCreds {
            gh_token: Some("ghtok".into()),
            gcp_key_json: None,
            gcp_key_path: Some("/taisan/sa.json".into()),
            review_gh: Vec::new(),
        };
        let gh = gh_env(&creds);
        assert_eq!(
            gh.iter()
                .filter(|(k, _)| k == "GH_TOKEN")
                .collect::<Vec<_>>(),
            vec![&("GH_TOKEN".to_string(), "ghtok".to_string())]
        );
        for denied in [
            "GOOGLE_APPLICATION_CREDENTIALS",
            "GOOGLE_APPLICATION_CREDENTIALS_JSON",
            "CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE",
            "CW_COORD_ROOT",
            "CWCTL_CLOUD_TRANSPORT",
        ] {
            assert!(!gh.iter().any(|(k, _)| k == denied), "{denied} leaked");
        }

        let cfg = crate::tests::test_cfg(&tmpdir("envcfg"));
        let dir = tmpdir("envbind");
        let bp = dir.join("bindings.json");
        fs::write(&bp, bindings(full_cloud()).to_string()).unwrap();
        let cc = load_cloud_config(&bp).unwrap().unwrap();
        let cw = cwctl_env(&creds, &cfg, &cc, None);
        for denied in [
            "GH_TOKEN",
            "GITHUB_TOKEN",
            "GOOGLE_APPLICATION_CREDENTIALS_JSON",
        ] {
            assert!(!cw.iter().any(|(k, _)| k == denied), "{denied} leaked");
        }
        assert_eq!(
            cw.iter()
                .find(|(k, _)| k == "GOOGLE_APPLICATION_CREDENTIALS"),
            Some(&(
                "GOOGLE_APPLICATION_CREDENTIALS".into(),
                "/taisan/sa.json".into()
            ))
        );
        assert!(cw.iter().any(|(k, _)| k == "CWCTL_CLOUD_TRANSPORT"));

        for (k, _) in procutil::ambient_env_sanitized() {
            assert!(
                ![
                    "GH_TOKEN",
                    "GITHUB_TOKEN",
                    "GOOGLE_APPLICATION_CREDENTIALS",
                    "GOOGLE_APPLICATION_CREDENTIALS_JSON",
                    "CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE",
                    "CW_REVIEW_GCP_PROJECT",
                    "CW_REVIEW_GH_APP_KEY",
                ]
                .contains(&k.as_str()),
                "ambient env leaked {k}"
            );
        }
    }

    /// INV-005: every collected-document outcome maps to the exact closed
    /// (status, reason) pair — nothing degrades silently.
    #[test]
    fn collected_outcomes_map_to_closed_reason_pairs() {
        let dir = tmpdir("interp");
        let bp = dir.join("bindings.json");
        fs::write(&bp, bindings(full_cloud()).to_string()).unwrap();
        let cc = load_cloud_config(&bp).unwrap().unwrap();
        let mut log = report::RuntimeLog::new();

        // completed + findings → negative/findings_reported
        let (s, r, f, _) = interpret_collected(
            &cc,
            &json!({"outcome": "completed"}),
            &json!({"result": "completed", "findings": [
                {"disposition": "finding", "path": "a.rs", "line": 7,
                 "category": "bug", "claim": "x"},
                {"disposition": "inconclusive", "path": "b.rs", "line": 1,
                 "category": "bug", "claim": "not counted"},
            ]}),
            &dir,
            &mut log,
        )
        .unwrap();
        assert_eq!((s, r), ("negative", "findings_reported"));
        assert_eq!(f.len(), 1);

        // completed, no findings → success/completed
        let (s, r, f, _) = interpret_collected(
            &cc,
            &json!({"outcome": "completed"}),
            &json!({"result": "completed", "findings": []}),
            &dir,
            &mut log,
        )
        .unwrap();
        assert_eq!((s, r), ("success", "completed"));
        assert!(f.is_empty());

        // `findings` is required on a completed verdict — absent or
        // non-array is a malformed cloud response, never success.
        for verdict in [
            json!({"result": "completed"}),
            json!({"result": "completed", "findings": "n/a"}),
            // FIND-035: a `finding` member missing its evidence fields
            // fails closed — never dropped into a clean completed.
            json!({"result": "completed", "findings": [
                {"disposition": "finding", "line": 1},
            ]}),
        ] {
            assert!(
                interpret_collected(
                    &cc,
                    &json!({"outcome": "completed"}),
                    &verdict,
                    &dir,
                    &mut log
                )
                .is_err()
            );
        }

        for (status_doc, verdict, want) in [
            // timed out → limit_reached/deadline_reached
            (
                json!({"outcome": "timed_out"}),
                json!({}),
                ("limit_reached", "deadline_reached"),
            ),
            // inconclusive / failed verdicts → unavailable
            (
                json!({"outcome": "failed"}),
                json!({}),
                ("unavailable", "provider_unavailable"),
            ),
            (
                json!({"outcome": "completed"}),
                json!({"result": "inconclusive"}),
                ("unavailable", "provider_unavailable"),
            ),
            (
                json!({"outcome": "completed"}),
                json!({"result": "failed"}),
                ("unavailable", "provider_unavailable"),
            ),
            (
                json!({}),
                json!({"result": "completed"}),
                ("unavailable", "provider_unavailable"),
            ),
        ] {
            let err = interpret_collected(&cc, &status_doc, &verdict, &dir, &mut log).unwrap_err();
            assert_eq!(
                (err.status, err.reason),
                want,
                "for {status_doc} + {verdict}"
            );
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// #813: a failed remote run must propagate its failure class —
    /// auth/credential evidence reports `auth_unavailable` (credential
    /// renewal, no blind retry), a remote-declared non-retryable or
    /// contract-class failure reports `provider_refused` (an identical
    /// re-issue buys the same verdict), and only genuinely ambiguous
    /// failures keep the bounded-transient `provider_unavailable`.
    #[test]
    fn remote_failures_classify_by_provenance() {
        let dir = tmpdir("remote-fail");
        let bp = dir.join("bindings.json");
        fs::write(&bp, bindings(full_cloud()).to_string()).unwrap();
        let cc = load_cloud_config(&bp).unwrap().unwrap();
        let mut log = report::RuntimeLog::new();
        let results = dir.join("results");
        fs::create_dir_all(&results).unwrap();

        // The incident shape: kinds carry only the flattened
        // `session_error` — ambiguous, so it stays transient. The
        // detail/note provenance is propagated into the failure
        // detail either way.
        let err = interpret_collected(
            &cc,
            &json!({"outcome": "failed",
                    "detail": "judge retry budget exhausted after 3 attempt(s) (kinds: session_error)"}),
            &json!({"result": "failed", "note": "adapter outcome error: session_error"}),
            &results,
            &mut log,
        )
        .unwrap_err();
        assert_eq!(
            (err.status, err.reason),
            ("unavailable", "provider_unavailable")
        );
        assert!(err.detail.contains("session_error"), "{}", err.detail);

        // Auth-class kind tokens — typed `error_class`, the detail
        // kind list, and the verdict-note tail each classify
        // credential repair, never a doomed re-dispatch.
        for (status_doc, verdict) in [
            (
                json!({"outcome": "failed", "error_class": "auth"}),
                json!({"result": "failed"}),
            ),
            (
                json!({"outcome": "failed",
                       "detail": "judge retry budget exhausted after 1 attempt(s) (kinds: auth)"}),
                json!({"result": "failed"}),
            ),
            (
                json!({"outcome": "failed"}),
                json!({"result": "failed", "note": "adapter outcome error: authentication_error"}),
            ),
            (
                json!({"outcome": "failed",
                       "detail": "judge stopped: APIError statusCode 401"}),
                json!({"result": "failed"}),
            ),
            (
                json!({"outcome": "failed",
                       "detail": "provider responded (status_code: 403)"}),
                json!({"result": "failed"}),
            ),
            (
                json!({"outcome": "failed",
                       "detail": "provider returned HTTP 401 Unauthorized"}),
                json!({"result": "failed"}),
            ),
            (
                json!({"outcome": "failed",
                       "detail": "rejected: \"unauthorized\""}),
                json!({"result": "failed"}),
            ),
            (
                json!({"outcome": "completed"}),
                json!({"result": "failed",
                       "failure": {"class": "auth", "retryable": true}}),
            ),
        ] {
            let err =
                interpret_collected(&cc, &status_doc, &verdict, &results, &mut log).unwrap_err();
            assert_eq!(
                (err.status, err.reason),
                ("unavailable", "auth_unavailable"),
                "for {status_doc} + {verdict}"
            );
        }

        // Remote-declared non-retryable and contract-class kinds park
        // deterministically — `provider_refused`, never the transient
        // account.
        for (status_doc, verdict) in [
            (
                json!({"outcome": "failed"}),
                json!({"result": "failed",
                       "failure": {"class": "hard_deadline", "retryable": false}}),
            ),
            (
                json!({"outcome": "failed",
                       "detail": "judge retry budget exhausted after 3 attempt(s) (kinds: fetch_bounds)"}),
                json!({"result": "failed"}),
            ),
            (
                json!({"outcome": "completed"}),
                json!({"result": "failed", "note": "adapter outcome error: invalid_judge_output"}),
            ),
        ] {
            let err =
                interpret_collected(&cc, &status_doc, &verdict, &results, &mut log).unwrap_err();
            assert_eq!(
                (err.status, err.reason),
                ("refused", "provider_refused"),
                "for {status_doc} + {verdict}"
            );
        }

        // A declared `false` anywhere is authoritative — an earlier
        // `retryable: true` on the status document must not mask the
        // verdict's non-retryable declaration.
        let err = interpret_collected(
            &cc,
            &json!({"outcome": "failed",
                    "failure": {"class": "session_error", "retryable": true}}),
            &json!({"result": "failed",
                    "failure": {"class": "hard_deadline", "retryable": false}}),
            &results,
            &mut log,
        )
        .unwrap_err();
        assert_eq!((err.status, err.reason), ("refused", "provider_refused"));

        // An explicit `retryable: true` keeps the transient class even
        // beside a contract-ish kind token — the remote's own
        // declaration outranks our kind inference.
        let err = interpret_collected(
            &cc,
            &json!({"outcome": "failed"}),
            &json!({"result": "failed",
                    "failure": {"class": "fetch_bounds", "retryable": true}}),
            &results,
            &mut log,
        )
        .unwrap_err();
        assert_eq!(
            (err.status, err.reason),
            ("unavailable", "provider_unavailable")
        );

        // Ordinary remote content that merely *contains* the digits
        // 401/403 — a millisecond timestamp, a SHA, a count — is not
        // auth provenance: the code must sit in a status context.
        for (status_doc, verdict) in [
            (
                json!({"outcome": "failed",
                       "detail": "judge attempt ended 2026-12-19T22:40:01.401Z (kinds: session_error)"}),
                json!({"result": "failed"}),
            ),
            (
                json!({"outcome": "failed",
                       "detail": "run 3f0a401b9c2d failed with kinds: session_error"}),
                json!({"result": "failed"}),
            ),
            // Words that merely *contain* a context keyword
            // (barcode→code, encoded→code, https→http, session_error→
            // error) are not status context either — nor is a status
            // keyword appearing anywhere in the preceding window
            // ("error on line 401"), and unquoted "unauthorized" in
            // ordinary evidence prose is not credential repair.
            (
                json!({"outcome": "failed",
                       "detail": "request barcode 401 rejected; callback https 403 logged"}),
                json!({"result": "failed"}),
            ),
            (
                json!({"outcome": "failed",
                       "detail": "tool error on line 401 of the diff; unauthorized access logged"}),
                json!({"result": "failed"}),
            ),
            (
                json!({"outcome": "failed",
                       "detail": "tool error on line 401: unauthorized access logged"}),
                json!({"result": "failed"}),
            ),
            // "unauthorized" as the word before the code is prose, not
            // status context — same closed-path as the gap form.
            (
                json!({"outcome": "failed",
                       "detail": "client unauthorized 401 times today"}),
                json!({"result": "failed"}),
            ),
            (
                json!({"outcome": "failed",
                       "detail": "provider returned 401 Unauthorized"}),
                json!({"result": "failed"}),
            ),
        ] {
            let err =
                interpret_collected(&cc, &status_doc, &verdict, &results, &mut log).unwrap_err();
            assert_eq!(
                (err.status, err.reason),
                ("unavailable", "provider_unavailable"),
                "for {status_doc} + {verdict}"
            );
        }

        // A status-context code still classifies auth — and a kind
        // member carrying control characters or whitespace is not a
        // kind at all: it is filtered out of both the classification
        // sets and the provenance line, never logged verbatim.
        let err = interpret_collected(
            &cc,
            &json!({"outcome": "failed",
                    "error_class": "auth\nforged-line",
                    "detail": "judge stopped: APIError statusCode 401"}),
            &json!({"result": "failed"}),
            &results,
            &mut log,
        )
        .unwrap_err();
        assert_eq!(
            (err.status, err.reason),
            ("unavailable", "auth_unavailable")
        );
        assert!(!err.detail.contains("forged"), "{}", err.detail);

        // Remote prose is arbitrary UTF-8: a status-code mention
        // sliding off a multi-byte boundary must not panic, and a
        // control character inside `outcome`/`result` is flattened —
        // never a forged log line or unbounded detail.
        let err = interpret_collected(
            &cc,
            &json!({"outcome": "failed",
                    "detail": "三次再試行のあと status 401 で停止"}),
            &json!({"result": "failed"}),
            &results,
            &mut log,
        )
        .unwrap_err();
        assert_eq!(
            (err.status, err.reason),
            ("unavailable", "auth_unavailable")
        );
        let err = interpret_collected(
            &cc,
            &json!({"outcome": "failed\nforged-log-line"}),
            &json!({"result": "completed", "findings": []}),
            &results,
            &mut log,
        )
        .unwrap_err();
        assert!(!err.detail.contains('\n'), "{}", err.detail);

        // Transient kinds stay transient: session/deadline classes buy
        // a fresh remote run under the bounded account.
        for (status_doc, verdict) in [
            (
                json!({"outcome": "failed",
                       "detail": "judge retry budget exhausted after 3 attempt(s) (kinds: judge_deadline)"}),
                json!({"result": "failed"}),
            ),
            (
                json!({"outcome": "completed"}),
                json!({"result": "failed", "note": "adapter outcome error: session_error"}),
            ),
        ] {
            let err =
                interpret_collected(&cc, &status_doc, &verdict, &results, &mut log).unwrap_err();
            assert_eq!(
                (err.status, err.reason),
                ("unavailable", "provider_unavailable"),
                "for {status_doc} + {verdict}"
            );
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// #813: when the upper layers flatten a credential failure to
    /// `session_error`, the collected attempt-level events still carry
    /// the `401` provenance — the scan classifies credential repair.
    /// An absent `attempts/` tree contributes no evidence and never
    /// fails the interpretation.
    #[test]
    fn attempt_events_recover_auth_provenance() {
        let dir = tmpdir("remote-fail-events");
        let bp = dir.join("bindings.json");
        fs::write(&bp, bindings(full_cloud()).to_string()).unwrap();
        let cc = load_cloud_config(&bp).unwrap().unwrap();
        let mut log = report::RuntimeLog::new();
        let results = dir.join("results");
        let attempt = results.join("attempts").join("attempt-1");
        fs::create_dir_all(&attempt).unwrap();
        fs::write(
            attempt.join("events.jsonl"),
            "{\"type\":\"error\",\"error\":{\"statusCode\":401,\
             \"type\":\"authentication_error\",\"message\":\"Invalid credential\",\
             \"isRetryable\":false}}\n",
        )
        .unwrap();

        let err = interpret_collected(
            &cc,
            &json!({"outcome": "failed",
                    "detail": "judge retry budget exhausted after 3 attempt(s) (kinds: session_error)"}),
            &json!({"result": "failed", "note": "adapter outcome error: session_error"}),
            &results,
            &mut log,
        )
        .unwrap_err();
        assert_eq!(
            (err.status, err.reason),
            ("unavailable", "auth_unavailable")
        );

        // A symlinked events file is refused like every collected
        // read — it contributes no evidence, never a follow.
        #[cfg(unix)]
        {
            let dir2 = tmpdir("remote-fail-symlink");
            let results2 = dir2.join("results");
            let attempt2 = results2.join("attempts").join("attempt-1");
            fs::create_dir_all(&attempt2).unwrap();
            std::os::unix::fs::symlink(attempt.join("events.jsonl"), attempt2.join("events.jsonl"))
                .unwrap();
            let err = interpret_collected(
                &cc,
                &json!({"outcome": "failed",
                        "detail": "judge retry budget exhausted (kinds: session_error)"}),
                &json!({"result": "failed"}),
                &results2,
                &mut log,
            )
            .unwrap_err();
            assert_eq!(
                (err.status, err.reason),
                ("unavailable", "provider_unavailable")
            );
            let _ = fs::remove_dir_all(&dir2);

            // A symlinked `attempts` root is refused the same way —
            // the scan never follows it out of the results tree.
            let dir3 = tmpdir("remote-fail-symlink-root");
            let results3 = dir3.join("results");
            fs::create_dir_all(&results3).unwrap();
            std::os::unix::fs::symlink(results.join("attempts"), results3.join("attempts"))
                .unwrap();
            let err = interpret_collected(
                &cc,
                &json!({"outcome": "failed",
                        "detail": "judge retry budget exhausted (kinds: session_error)"}),
                &json!({"result": "failed"}),
                &results3,
                &mut log,
            )
            .unwrap_err();
            assert_eq!(
                (err.status, err.reason),
                ("unavailable", "provider_unavailable")
            );
            let _ = fs::remove_dir_all(&dir3);
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// #813 (verdict round 7): marker vocabulary inside non-error
    /// events — tool/read result payloads embedding the *reviewed
    /// source*, which can carry this crate's own markers verbatim —
    /// contributes no auth evidence. Only error-typed event lines do.
    #[test]
    fn non_error_events_carry_no_auth_evidence() {
        let dir = tmpdir("remote-fail-event-gate");
        let bp = dir.join("bindings.json");
        fs::write(&bp, bindings(full_cloud()).to_string()).unwrap();
        let cc = load_cloud_config(&bp).unwrap().unwrap();
        let mut log = report::RuntimeLog::new();
        let results = dir.join("results");
        let attempt = results.join("attempts").join("attempt-1");
        fs::create_dir_all(&attempt).unwrap();
        // Every marker class in non-provenance positions: a tool
        // result echoing reviewed source (strong marker + status
        // context + quoted value), a non-error event kind, telemetry
        // schemas that stamp a *falsy* error member (null, false, 0,
        // empty string/object/array) on every event — sibling text
        // must stay out of scope for all of them — an error event
        // whose *sibling payload* embeds the reviewed source, a
        // duplicate-member line that must refuse rather than
        // last-win, and a malformed non-JSON tail line that *would*
        // match if scanned.
        fs::write(
            attempt.join("events.jsonl"),
            "{\"type\":\"tool_result\",\"tool\":\"read\",\
             \"output\":\"\\\"authentication_error\\\" fixture; status_code: 403; \\\"unauthorized\\\"\"}\n\
             {\"type\":\"info\",\"message\":\"reviewed the authentication_error marker list\"}\n\
             {\"type\":\"tool_result\",\"error\":null,\
             \"output\":\"status_code: 403 in the reviewed fixture\"}\n\
             {\"type\":\"tool_result\",\"error\":false,\
             \"message\":\"authentication_error in the fixture\"}\n\
             {\"type\":\"tool_result\",\"error\":0,\
             \"message\":\"authentication_error in the fixture\"}\n\
             {\"type\":\"tool_result\",\"error\":{},\
             \"message\":\"authentication_error in the fixture\"}\n\
             {\"type\":\"tool_result\",\"error\":[],\
             \"message\":\"authentication_error in the fixture\"}\n\
             {\"type\":\"tool_result\",\"error\":\"\",\
             \"message\":\"authentication_error in the fixture\"}\n\
             {\"type\":\"error\",\"error\":\"provider timeout\",\
             \"details\":\"read \\\"authentication_error\\\" from lane.rs\"}\n\
             {\"type\":\"error\",\"type\":\"info\",\
             \"message\":\"authentication_error in the fixture\"}\n\
             {\"error\":false,\"error\":{\"statusCode\":401}}\n\
             {\"type\":\"error\",\"error\":{\"code\":1,\"code\":401}}\n\
             stray tail: error 401 authentication_error\n",
        )
        .unwrap();
        let err = interpret_collected(
            &cc,
            &json!({"outcome": "failed",
                    "detail": "judge retry budget exhausted (kinds: session_error)"}),
            &json!({"result": "failed"}),
            &results,
            &mut log,
        )
        .unwrap_err();
        assert_eq!(
            (err.status, err.reason),
            ("unavailable", "provider_unavailable")
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// #813 (verdict round 7): a remote run ending `failed`/`cancelled`
    /// classifies through the same provenance layer — retained evidence
    /// parks for repair, absent evidence fails open to the transient
    /// account.
    #[test]
    fn terminal_failure_classifies_remote_provenance() {
        let mut log = report::RuntimeLog::new();

        // No collected evidence at all — fail open to transient.
        let dir = tmpdir("terminal-empty");
        let results = dir.join("results");
        fs::create_dir_all(&results).unwrap();
        let err = terminal_failure(&results, "failed", &mut log);
        assert_eq!(
            (err.status, err.reason),
            ("unavailable", "provider_unavailable")
        );

        // A retained status document declares the credential class.
        fs::write(
            results.join("status.json"),
            r#"{"outcome":"failed","error_class":"auth"}"#,
        )
        .unwrap();
        let err = terminal_failure(&results, "failed", &mut log);
        assert_eq!(
            (err.status, err.reason),
            ("unavailable", "auth_unavailable")
        );
        let _ = fs::remove_dir_all(&dir);

        // A remote-declared non-retryable failure parks as refused.
        let dir = tmpdir("terminal-refused");
        let results = dir.join("results");
        fs::create_dir_all(&results).unwrap();
        fs::write(
            results.join("verdict.json"),
            r#"{"result":"failed","failure":{"retryable":false}}"#,
        )
        .unwrap();
        let err = terminal_failure(&results, "cancelled", &mut log);
        assert_eq!((err.status, err.reason), ("refused", "provider_refused"));
        let _ = fs::remove_dir_all(&dir);

        // Auth evidence surviving only in the attempt events parks
        // for credential repair.
        let dir = tmpdir("terminal-events");
        let results = dir.join("results");
        let attempt = results.join("attempts").join("attempt-1");
        fs::create_dir_all(&attempt).unwrap();
        fs::write(
            attempt.join("events.jsonl"),
            "{\"type\":\"error\",\"error\":{\"statusCode\":401}}\n",
        )
        .unwrap();
        let err = terminal_failure(&results, "failed", &mut log);
        assert_eq!(
            (err.status, err.reason),
            ("unavailable", "auth_unavailable")
        );
        let _ = fs::remove_dir_all(&dir);

        // A retained `timed_out` outcome settles the deadline class —
        // the same mapping the succeeded path applies, and it
        // outranks retained auth provenance (verdict round 10).
        let dir = tmpdir("terminal-timed-out");
        let results = dir.join("results");
        fs::create_dir_all(&results).unwrap();
        fs::write(
            results.join("status.json"),
            r#"{"outcome":"timed_out","error_class":"auth"}"#,
        )
        .unwrap();
        let err = terminal_failure(&results, "failed", &mut log);
        assert_eq!(
            (err.status, err.reason),
            ("limit_reached", "deadline_reached")
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// #813 (verdict round 9): kind tokens *declared* on error-typed
    /// events classify like the same tokens on status.json/verdict.json
    /// — a bare "auth" in scan text is not a prose marker, so the
    /// declared token must ride the kind set (auth AND non-retryable).
    #[test]
    fn terminal_failure_honors_event_declared_kinds() {
        let mut log = report::RuntimeLog::new();
        let events = |dir: &std::path::Path, body: &str| {
            let results = dir.join("results");
            let attempt = results.join("attempts").join("attempt-1");
            fs::create_dir_all(&attempt).unwrap();
            fs::write(attempt.join("events.jsonl"), body).unwrap();
            results
        };

        // Top-level error_class — the shadow-schema auth declaration.
        let dir = tmpdir("events-kind-auth");
        let results = events(&dir, "{\"type\":\"error\",\"error_class\":\"auth\"}\n");
        let err = terminal_failure(&results, "failed", &mut log);
        assert_eq!(
            (err.status, err.reason),
            ("unavailable", "auth_unavailable")
        );
        let _ = fs::remove_dir_all(&dir);

        // Nested class/kind spellings inside the failure and error
        // members classify the same way.
        let dir = tmpdir("events-kind-nested");
        let results = events(
            &dir,
            "{\"type\":\"error\",\"failure\":{\"class\":\"credential\"}}\n\
             {\"type\":\"error\",\"error\":{\"kind\":\"unauthorized\"}}\n",
        );
        let err = terminal_failure(&results, "cancelled", &mut log);
        assert_eq!(
            (err.status, err.reason),
            ("unavailable", "auth_unavailable")
        );
        let _ = fs::remove_dir_all(&dir);

        // A declared contract-class kind parks as refused — the
        // document-level non-retryable mapping holds on the events
        // layer too.
        let dir = tmpdir("events-kind-refused");
        let results = events(
            &dir,
            "{\"type\":\"error\",\"error_class\":\"invalid_judge_output\"}\n",
        );
        let err = terminal_failure(&results, "failed", &mut log);
        assert_eq!((err.status, err.reason), ("refused", "provider_refused"));
        let _ = fs::remove_dir_all(&dir);

        // A kind token on a non-error event is payload, never a
        // declaration — the error gate still owns admission.
        let dir = tmpdir("events-kind-gated");
        let results = events(
            &dir,
            "{\"type\":\"tool_result\",\"output\":\"{\\\"error_class\\\":\\\"auth\\\"}\"}\n",
        );
        let err = terminal_failure(&results, "failed", &mut log);
        assert_eq!(
            (err.status, err.reason),
            ("unavailable", "provider_unavailable")
        );
        let _ = fs::remove_dir_all(&dir);

        // An explicit `retryable: true` suppresses kind inference
        // over event-declared kinds exactly as it does over
        // document-level ones (pi round-9 FIND-003 pin).
        let dir = tmpdir("events-kind-retryable");
        let results = events(
            &dir,
            "{\"type\":\"error\",\"error_class\":\"invalid_judge_output\"}\n",
        );
        fs::write(
            results.join("status.json"),
            r#"{"outcome":"failed","failure":{"retryable":true}}"#,
        )
        .unwrap();
        let err = terminal_failure(&results, "failed", &mut log);
        assert_eq!(
            (err.status, err.reason),
            ("unavailable", "provider_unavailable")
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// #813 (verdict round 7, pi FIND-001): the post-poll wiring
    /// itself — a `failed`/`cancelled` terminal runs collect and
    /// classifies whatever evidence it retained, never an early
    /// transient exit; a collect that leaves nothing fails open the
    /// same way.
    #[cfg(unix)]
    #[test]
    fn terminal_remote_collects_and_classifies() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tmpdir("terminal-wiring");
        let bp = dir.join("bindings.json");
        fs::write(&bp, bindings(full_cloud()).to_string()).unwrap();
        let cc = load_cloud_config(&bp).unwrap().unwrap();
        let mut log = report::RuntimeLog::new();

        // A fake cwctl whose `collect` stages an auth-declaring
        // status.json into the results dir it is handed.
        let fake = dir.join("cwctl");
        fs::write(
            &fake,
            "#!/bin/sh\n\
             if [ \"$2\" = \"collect\" ]; then\n\
               mkdir -p \"$5\"\n\
               printf '%s' '{\"error_class\":\"auth\"}' > \"$5/status.json\"\n\
             fi\n",
        )
        .unwrap();
        fs::set_permissions(&fake, fs::Permissions::from_mode(0o755)).unwrap();
        let mut cfg = crate::tests::test_cfg(&dir.join("cfg"));
        cfg.cwctl = fake.to_string_lossy().into_owned();
        let results = dir.join("results");
        let err = finish_cloud_review(
            &cfg,
            &[],
            None,
            &mut log,
            &cc,
            "job".into(),
            "run".into(),
            "failed",
            &results,
        )
        .unwrap_err();
        assert_eq!(
            (err.status, err.reason),
            ("unavailable", "auth_unavailable")
        );

        // A collect that exits non-zero leaves no evidence — the
        // terminal still classifies open to the transient account.
        let fake_fail = dir.join("cwctl-fail");
        fs::write(&fake_fail, "#!/bin/sh\nexit 7\n").unwrap();
        fs::set_permissions(&fake_fail, fs::Permissions::from_mode(0o755)).unwrap();
        cfg.cwctl = fake_fail.to_string_lossy().into_owned();
        let err = finish_cloud_review(
            &cfg,
            &[],
            None,
            &mut log,
            &cc,
            "job".into(),
            "run".into(),
            "cancelled",
            &dir.join("results2"),
        )
        .unwrap_err();
        assert_eq!(
            (err.status, err.reason),
            ("unavailable", "provider_unavailable")
        );

        // A collect that finds the request deadline already spent
        // reports the deadline class — residual evidence never turns
        // an exhausted budget into a transient retry (verdict
        // round 10).
        let err = finish_cloud_review(
            &cfg,
            &[],
            Some(Instant::now() - Duration::from_secs(1)),
            &mut log,
            &cc,
            "job".into(),
            "run".into(),
            "failed",
            &dir.join("results3"),
        )
        .unwrap_err();
        assert_eq!(
            (err.status, err.reason),
            ("limit_reached", "deadline_reached")
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// INV-002 / FIND-006: live ref pins must equal the bound target —
    /// a moved head or a moved merge-base is a typed miss, never a
    /// submission.
    #[test]
    fn pull_pins_refuse_a_moved_target() {
        let pr = PullRef {
            number: 7,
            merge_base_oid: "a".repeat(40),
            head_oid: "b".repeat(40),
        };
        assert!(check_pull_pins(&pr, &"b".repeat(40), &"a".repeat(40)).is_ok());
        let moved_head = PullRef {
            number: 7,
            merge_base_oid: "a".repeat(40),
            head_oid: "c".repeat(40),
        };
        let err = check_pull_pins(&moved_head, &"b".repeat(40), &"a".repeat(40)).unwrap_err();
        assert_eq!(
            (err.status, err.reason),
            ("unavailable", "missing_required_input")
        );
        let moved_base = PullRef {
            number: 7,
            merge_base_oid: "d".repeat(40),
            head_oid: "b".repeat(40),
        };
        let err = check_pull_pins(&moved_base, &"b".repeat(40), &"a".repeat(40)).unwrap_err();
        assert_eq!(
            (err.status, err.reason),
            ("unavailable", "missing_required_input")
        );
    }

    /// #706: the base pin is the PR's live merge-base against the bound
    /// DIFF base (`target.base`), never `target_revision` — the two are
    /// distinct revisions whenever the target branch advanced past the
    /// merge-base after the lane forked, and whenever a head was pushed
    /// under an advanced base (`baseRefOid` tracks the branch head at
    /// last sync, not the merge-base). Such a PR must still pass; a
    /// merge-base that moved to the branch head is the retarget case
    /// the check exists to refuse.
    #[test]
    fn diff_base_is_the_staleness_axis() {
        // Merge-base `a…` trails the bound target-branch revision
        // `d…`: the pre-#706 wiring compared `d…` and refused every
        // stale-base PR; the live merge-base `a…` must pass.
        let target = DiffTarget {
            change: "PR_kw".into(),
            base: "a".repeat(40),
            head: "b".repeat(40),
            diff_digest: "c".repeat(64),
            target_revision: Some("d".repeat(40)),
        };
        let stale_base_pr = PullRef {
            number: 7,
            merge_base_oid: "a".repeat(40),
            head_oid: "b".repeat(40),
        };
        check_pull_pins(&stale_base_pr, &target.head, &target.base).unwrap();

        // A live merge-base that moved to the current branch head is a
        // rebase/retarget against a different base — refused.
        let retargeted = PullRef {
            number: 7,
            merge_base_oid: "d".repeat(40),
            head_oid: "b".repeat(40),
        };
        let err = check_pull_pins(&retargeted, &target.head, &target.base).unwrap_err();
        assert_eq!(
            (err.status, err.reason),
            ("unavailable", "missing_required_input")
        );

        // The capture member follows the same axis: `base_sha` is the
        // diff base, verified against `target.base` — the branch
        // revision never enters it.
        let capture = json!({
            "kind": "live-pr-capture", "schema_version": 1,
            "repo": "o/r", "pr": 7,
            "pull_request": {"base_sha": target.base, "head_sha": target.head},
        });
        check_capture(&capture, "o/r", 7, &target.base, &target.head).unwrap();
        assert!(
            check_capture(
                &capture,
                "o/r",
                7,
                target.target_revision.as_deref().unwrap(),
                &target.head
            )
            .is_err()
        );
    }

    /// INV-002 / shadow-review F1: a `node(id:)` result must be bound
    /// to the request's repository — a node minted elsewhere is a
    /// typed refusal, never a pull number.
    #[test]
    fn node_resolution_refuses_a_cross_repo_pull() {
        let node = serde_json::json!({
            "__typename": "PullRequest",
            "number": 42,
            "baseRefName": "main",
            "headRefOid": "b".repeat(40),
            "repository": {"nameWithOwner": "other-owner/other-repo"},
        });
        let err = pull_ref_from_node(&node, "ttbc-dev/taisan").err().unwrap();
        assert_eq!(
            (err.status, err.reason),
            ("unavailable", "missing_required_input")
        );

        let own = pull_ref_from_node(
            &serde_json::json!({
                "__typename": "PullRequest",
                "number": 42,
                "baseRefName": "main",
                "headRefOid": "b".repeat(40),
                "repository": {"nameWithOwner": "TTBC-DEV/TAISAN"},
            }),
            "ttbc-dev/taisan",
        )
        .unwrap();
        assert_eq!(own.number, 42);
        assert_eq!(own.base_ref_name, "main");
        assert_eq!(own.head_oid, "b".repeat(40));

        let not_pr = pull_ref_from_node(
            &serde_json::json!({"__typename": "Issue", "number": 42}),
            "ttbc-dev/taisan",
        );
        assert!(not_pr.is_err());
    }

    /// The REST compare path carries a remote-controlled ref name —
    /// the grammar check keeps traversal out of the API path, and the
    /// argv pins the merge-base member extraction.
    #[test]
    fn merge_base_argv_and_ref_grammar() {
        let args = merge_base_args("o/r", "release/1.x", &"b".repeat(40));
        assert_eq!(
            args[1],
            format!("repos/o/r/compare/release/1.x...{}", "b".repeat(40))
        );
        assert_eq!(args[3], ".merge_base_commit.sha");
        for ok in ["main", "release/1.x", "feat_a-b.c"] {
            assert!(is_branch_ref(ok), "{ok}");
        }
        for bad in ["", "../x", "/x", "x/", "x..y", "x y", "x:y", "@/file"] {
            assert!(!is_branch_ref(bad), "{bad}");
        }
        let node = serde_json::json!({
            "__typename": "PullRequest",
            "number": 42,
            "baseRefName": "../x",
            "headRefOid": "b".repeat(40),
            "repository": {"nameWithOwner": "o/r"},
        });
        assert!(pull_ref_from_node(&node, "o/r").is_err());
    }

    /// FIND-033: a request-supplied node id must ride `-f` (raw
    /// string) — `-F` reads `@`-prefixed values as filenames and would
    /// exfiltrate the staged credential file to api.github.com.
    #[test]
    fn graphql_node_id_is_a_raw_string_field() {
        let args = graphql_node_args("query{}", "@/taisan/runtime-auth");
        assert!(!args.iter().any(|a| a == "-F"));
        assert!(
            args.windows(2)
                .any(|w| w == ["-f", "id=@/taisan/runtime-auth"])
        );
    }

    /// FIND-034: the per-file diff keeps repo filenames literal — a
    /// `:`-leading name is pathspec magic otherwise, even after `--`.
    #[test]
    fn diff_file_argv_disables_pathspec_magic() {
        let a = diff_file_args("b", "h", ":(exclude)*");
        assert_eq!(a[0], "--literal-pathspecs");
        assert_eq!(&a[4..], ["--", ":(exclude)*"]);
    }

    /// FIND-039: submit refusal classification keys on cwctl's typed
    /// outcome vocabulary — transport noise naming "refused" in
    /// another sentence stays provider-unavailable.
    #[test]
    fn submit_refusal_keys_on_the_typed_vocabulary() {
        assert!(submit_is_refusal(
            "dispatch refused: policy (failed record persisted for j/r)"
        ));
        assert!(submit_is_refusal("review capacity full: j/r holds a slot"));
        for noise in [
            "curl: (7) failed to connect: connection refused",
            "gcloud: the request was refused by the network",
            "dispatch outcome uncertain (timeout); reconcile j/r",
        ] {
            assert!(!submit_is_refusal(noise));
        }
    }

    /// FIND-041: worker-produced JSON parses under the duplicate-key
    /// rule — a duplicate member never last-wins a different result.
    #[test]
    fn read_json_bounded_refuses_duplicate_members() {
        let dir = tmpdir("dupjson");
        let p = dir.join("verdict.json");
        fs::write(
            &p,
            br#"{"result":"failed","result":"completed","findings":[]}"#,
        )
        .unwrap();
        assert!(read_json_bounded(&p, 1024, "verdict").is_err());
        fs::write(&p, br#"{"result":"completed","findings":[]}"#).unwrap();
        assert!(read_json_bounded(&p, 1024, "verdict").is_ok());
        let _ = fs::remove_dir_all(&dir);
    }

    /// Shadow-review R2-F1: a cwctl call hitting only its own bound is
    /// provider-slow, never `deadline_reached` — the class splits on
    /// the request budget, the same rule `tool()` applies.
    #[test]
    fn cwctl_fail_splits_call_bound_from_request_deadline() {
        let timed = || procutil::Outcome {
            success: false,
            code: None,
            stdout: vec![],
            stdout_tail: vec![],
            stderr_tail: vec![],
            timed_out: true,
        };
        let f = cwctl_fail(
            timed(),
            Some(Instant::now() + Duration::from_secs(60)),
            "verify-bundle",
        );
        assert_eq!(
            (f.status, f.reason),
            ("unavailable", "provider_unavailable")
        );
        // No request deadline at all → never the deadline class.
        let f = cwctl_fail(timed(), None, "verify-bundle");
        assert_eq!(
            (f.status, f.reason),
            ("unavailable", "provider_unavailable")
        );
        // Budget actually spent → deadline_reached.
        let f = cwctl_fail(
            timed(),
            Some(Instant::now() - Duration::from_secs(1)),
            "collect",
        );
        assert_eq!((f.status, f.reason), ("limit_reached", "deadline_reached"));
        // A plain non-zero exit stays provider-unavailable.
        let f = cwctl_fail(
            procutil::Outcome {
                success: false,
                code: Some(2),
                stdout: vec![],
                stdout_tail: vec![],
                stderr_tail: vec![],
                timed_out: false,
            },
            None,
            "collect",
        );
        assert_eq!(
            (f.status, f.reason),
            ("unavailable", "provider_unavailable")
        );
    }

    /// Shadow-review R2-F2: bundle members under capture/ are
    /// child-produced — they are hashed under the evidence bound,
    /// never buffered without a cap.
    #[test]
    fn bundle_members_are_read_under_the_evidence_bound() {
        let dir = tmpdir("walkbound");
        fs::create_dir_all(dir.join("capture")).unwrap();
        fs::write(
            dir.join("capture/big.bin"),
            vec![b'x'; (MAX_EVIDENCE_BYTES + 1) as usize],
        )
        .unwrap();
        let mut out = Vec::new();
        let err = walk(&dir, &dir, &mut out).unwrap_err();
        assert!(err.contains("bound"), "{err}");
        let _ = fs::remove_dir_all(&dir);
    }

    /// Shadow-review R2-F4: the fake-transport root reaches cwctl only
    /// through the bindings member — ambient env can never set it.
    #[test]
    fn cwctl_env_forwards_fake_root_only_when_configured() {
        let creds = LaneCreds {
            gh_token: None,
            gcp_key_json: None,
            gcp_key_path: None,
            review_gh: Vec::new(),
        };
        let cfg = crate::tests::test_cfg(&tmpdir("fakecfg"));
        let dir = tmpdir("fakebind");
        fs::create_dir_all(&dir).unwrap();
        let bp = dir.join("bindings.json");
        let mut cloud = full_cloud();
        cloud["transport"] = serde_json::json!("fake");
        cloud["fake_root"] = serde_json::json!("/tmp/cw-fake");
        fs::write(&bp, bindings(cloud).to_string()).unwrap();
        let cc = load_cloud_config(&bp).unwrap().unwrap();
        let cw = cwctl_env(&creds, &cfg, &cc, None);
        assert_eq!(
            cw.iter().find(|(k, _)| k == "CWCTL_CLOUD_TRANSPORT"),
            Some(&("CWCTL_CLOUD_TRANSPORT".into(), "fake".into()))
        );
        assert_eq!(
            cw.iter().find(|(k, _)| k == "CWCTL_CLOUD_FAKE_ROOT"),
            Some(&("CWCTL_CLOUD_FAKE_ROOT".into(), "/tmp/cw-fake".into()))
        );

        cloud = full_cloud();
        fs::write(&bp, bindings(cloud.clone()).to_string()).unwrap();
        let cc = load_cloud_config(&bp).unwrap().unwrap();
        let cw = cwctl_env(&creds, &cfg, &cc, None);
        assert!(!cw.iter().any(|(k, _)| k == "CWCTL_CLOUD_FAKE_ROOT"));
        assert!(!cw.iter().any(|(k, _)| k == "CLOUDSDK_CONFIG"));

        // The opt-in config dir reaches cwctl only through the member.
        cloud["cloudsdk_config"] = serde_json::json!("/gcloud-config");
        fs::write(&bp, bindings(cloud).to_string()).unwrap();
        let cc = load_cloud_config(&bp).unwrap().unwrap();
        let cw = cwctl_env(&creds, &cfg, &cc, None);
        assert_eq!(
            cw.iter().find(|(k, _)| k == "CLOUDSDK_CONFIG"),
            Some(&("CLOUDSDK_CONFIG".into(), "/gcloud-config".into()))
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn ids_stay_in_the_cwctl_grammar() {
        let j = job_id_for("ttbc-dev/taisan", 644);
        assert_eq!(j, "ttbc-dev-taisan-cloud-pr-644");
        assert!(j.len() <= 63);
        let long = job_id_for(&format!("{}/{}", "o".repeat(60), "r".repeat(60)), 1);
        assert!(long.len() <= 63);
        assert!(long.ends_with("-cloud-pr-1"));
    }

    #[test]
    fn remote_state_parses_from_status_line() {
        assert_eq!(
            parse_remote_state("job-1: run-9 remote=running exec=abc\n"),
            Some("running".into())
        );
        assert_eq!(
            parse_remote_state("job-1: run-9 remote=succeeded exec=abc"),
            Some("succeeded".into())
        );
        assert_eq!(parse_remote_state("no state"), None);
    }

    /// #706 / INV-003: `build_capture` writes `pull_request.base_sha`
    /// from `target.base` — the fork point the sealed diff is computed
    /// against — never `target_revision` (the dispatch-time branch
    /// head). Verified against a real `git diff` workspace.
    #[test]
    fn capture_records_the_bound_diff_base() {
        let dir = tmpdir("capbase");
        let ws = dir.join("ws");
        fs::create_dir_all(&ws).unwrap();
        let env: Vec<(String, String)> = [
            ("GIT_AUTHOR_NAME", "t"),
            ("GIT_AUTHOR_EMAIL", "t@t"),
            ("GIT_COMMITTER_NAME", "t"),
            ("GIT_COMMITTER_EMAIL", "t@t"),
            ("GIT_CONFIG_NOSYSTEM", "1"),
            ("GIT_CONFIG_GLOBAL", "/dev/null"),
        ]
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let git = |args: &[&str]| -> Option<String> {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(&ws)
                .envs(env.iter().cloned())
                .output()
                .ok()?;
            out.status
                .success()
                .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
        };
        if git(&["init", "-q"]).is_none() {
            return; // no git on this host — axis is covered by the pin tests
        }
        fs::write(ws.join("f.txt"), "one\n").unwrap();
        git(&["add", "f.txt"]).unwrap();
        git(&["commit", "-q", "-m", "base"]).unwrap();
        let base = git(&["rev-parse", "HEAD"]).unwrap();
        fs::write(ws.join("f.txt"), "two\n").unwrap();
        git(&["commit", "-q", "-am", "head"]).unwrap();
        let head = git(&["rev-parse", "HEAD"]).unwrap();

        let target = DiffTarget {
            change: "PR_kw".into(),
            base: base.clone(),
            head: head.clone(),
            diff_digest: "c".repeat(64),
            // A distinct moved branch head — the pre-#706 write would
            // have put this in `base_sha`.
            target_revision: Some("d".repeat(40)),
        };
        let mut log = report::RuntimeLog::new();
        let capture = build_capture(
            &CaptureArgs {
                workspace: &ws,
                repo: "o/r",
                pr: 7,
                target: &target,
                env: &env,
                deadline: None,
            },
            &mut log,
        )
        .unwrap();
        assert_eq!(capture["pull_request"]["base_sha"], json!(base));
        assert_eq!(capture["pull_request"]["head_sha"], json!(head));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn capture_identity_binding_is_enforced() {
        let base = "a".repeat(40);
        let head = "b".repeat(40);
        let cap = json!({
            "kind": "live-pr-capture", "schema_version": 1,
            "repo": "o/r", "pr": 7,
            "pull_request": {"base_sha": base, "head_sha": head},
        });
        assert!(check_capture(&cap, "o/r", 7, &base, &head).is_ok());
        // moved head → refuse
        assert!(check_capture(&cap, "o/r", 7, &base, &"c".repeat(40)).is_err());
        // moved base → refuse
        assert!(check_capture(&cap, "o/r", 7, &"c".repeat(40), &head).is_err());
        // wrong shape → unavailable
        assert!(check_capture(&json!({"kind": "other"}), "o/r", 7, &base, &head).is_err());
    }

    #[test]
    fn manifest_declares_every_member() {
        let dir = tmpdir("bundle");
        fs::create_dir_all(dir.join("capture")).unwrap();
        fs::write(dir.join("capture/capture.json"), b"{}").unwrap();
        fs::write(dir.join("profile.json"), b"x").unwrap();
        write_manifest(&dir, "b-1").unwrap();
        let m: Value =
            serde_json::from_slice(&fs::read(dir.join("manifest.json")).unwrap()).unwrap();
        assert_eq!(m["kind"], "review-bundle-manifest");
        assert_eq!(m["bundle_id"], "b-1");
        let members = m["members"].as_array().unwrap();
        // every regular file declared except manifest.json itself
        assert_eq!(members.len(), 2);
        assert!(
            members
                .iter()
                .any(|mm| mm["path"] == "capture/capture.json" && mm["kind"] == "capture")
        );
        assert!(
            members
                .iter()
                .all(|mm| mm["sha256"].as_str().unwrap().len() == 64)
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn manifest_refuses_symlinks() {
        let dir = tmpdir("bsym");
        fs::write(dir.join("real"), b"x").unwrap();
        std::os::unix::fs::symlink(dir.join("real"), dir.join("link")).unwrap();
        assert!(write_manifest(&dir, "b").is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn cloud_request_carries_the_wire_shape() {
        let cap = json!({
            "repo": "o/r", "pr": 5,
            "pull_request": {"base_sha": "a".repeat(40), "head_sha": "b".repeat(40)},
        });
        let cc = CloudConfig {
            adapter: "opencode".into(),
            model_provider: Some("p".into()),
            model_id: Some("m".into()),
            model_variant: Some("v".into()),
            gcp_project: "g".into(),
            region: "r".into(),
            job_name: "j".into(),
            bundle_uri: "gs://b".into(),
            results_uri: "gs://r".into(),
            repo_checkout: false,
            transport: "gcloud".into(),
            fake_root: None,
            cloudsdk_config: None,
            judge: Some(json!({"verdict_reserve_seconds": 24})),
        };
        // build a minimal parsed request to borrow budget fields
        let req_bytes = crate::tests::request_json("review", crate::tests::review_task());
        let req = WorkerRequestV2::parse(&req_bytes).unwrap();
        let cloud = build_cloud_request(&req, &cc, &cap, 5);
        assert_eq!(cloud["kind"], "cloud-review-request");
        assert_eq!(cloud["execution"], "shadow-judge");
        assert_eq!(cloud["publication_mode"], "dry-run");
        assert_eq!(cloud["repo"], "o/r");
        assert_eq!(cloud["pr"], 5);
        assert_eq!(cloud["adapter"], "opencode");
        assert_eq!(cloud["model"]["variant"], "v");
        assert_eq!(cloud["timeout_seconds"], 600);
        assert_eq!(cloud["judge"]["max_steps"], 50); // from budget.max_turns
        assert_eq!(cloud["judge"]["verdict_reserve_seconds"], 24);
    }

    #[test]
    fn sealed_review_source_must_digest_and_bind_the_target() {
        use workloop_core::worker_v2::{ReviewSourceBody, ReviewSourceRef};
        let dir = tmpdir("source-verify");
        let input = dir.join("input");
        fs::create_dir_all(&input).unwrap();
        let target = DiffTarget {
            change: "PR_kw".into(),
            base: "a".repeat(40),
            head: "b".repeat(40),
            diff_digest: "c".repeat(64),
            target_revision: Some("d".repeat(40)),
        };
        let wire_target = serde_json::to_value(&target).unwrap();
        let body = ReviewSourceBody::new("w-1", wire_target.clone(), None);
        fs::write(
            input.join("review-source.json"),
            serde_json::to_vec(&body).unwrap(),
        )
        .unwrap();
        let ref_ok = ReviewSourceRef {
            source: "review-source".into(),
            bytes: 0,
            digest: body.wire_digest(),
            source_revision: "rev-1".into(),
        };
        verify_review_source(&input, &ref_ok, &target).unwrap();

        // a foreign or stale body — different content, declared digest
        // unchanged — is refused
        let tampered = ReviewSourceBody::new("w-1", json!({"other": "target"}), None);
        fs::write(
            input.join("review-source.json"),
            serde_json::to_vec(&tampered).unwrap(),
        )
        .unwrap();
        let err = verify_review_source(&input, &ref_ok, &target).unwrap_err();
        assert_eq!(err.status, "unavailable");
        assert_eq!(err.reason, "missing_required_input");

        // same body but the request binds a different target — refused
        let mut moved = target.clone();
        moved.head = "e".repeat(40);
        assert!(verify_review_source(&input, &ref_ok, &moved).is_err());

        // an absent source is refused, never treated as optional
        let _ = fs::remove_file(input.join("review-source.json"));
        assert!(verify_review_source(&input, &ref_ok, &target).is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn numstat_and_name_status_parse_z_records() {
        // modified + added + binary + rename records
        let numstat = b"12\t3\tsrc/a.rs\0-\t-\timg.png\x004\t1\t\0old.rs\0new.rs\0";
        let parsed = parse_numstat_z(numstat).unwrap();
        assert_eq!(
            parsed,
            vec![
                ("src/a.rs".to_string(), Some(12), Some(3)),
                ("img.png".to_string(), None, None),
                ("new.rs".to_string(), Some(4), Some(1)),
            ]
        );
        let name_status = b"M\0src/a.rs\0A\0img.png\0R100\0old.rs\0new.rs\0";
        let parsed = parse_name_status_z(name_status).unwrap();
        assert_eq!(
            parsed,
            vec![
                ("src/a.rs".to_string(), "M".to_string()),
                ("img.png".to_string(), "A".to_string()),
                ("new.rs".to_string(), "R100".to_string()),
            ]
        );
        // a truncated rename record is a typed failure, not a panic
        assert!(parse_name_status_z(b"R100\0old.rs\0").is_err());
        assert!(parse_numstat_z(b"1\t2\t").is_err());
    }

    #[test]
    fn iso_utc_renders_the_capture_timestamp() {
        assert_eq!(iso_utc(0), "1970-01-01T00:00:00Z");
        assert_eq!(iso_utc(1_700_000_000), "2023-11-14T22:13:20Z");
        assert_eq!(iso_utc(951_827_999), "2000-02-29T12:39:59Z");
    }

    #[test]
    fn non_sha_diff_objects_are_refused() {
        assert!(is_sha40("0123456789abcdef0123456789abcdef01234567"));
        assert!(!is_sha40("--output=/tmp/x"));
        assert!(!is_sha40("--no-index"));
        assert!(!is_sha40(&"a".repeat(39)));
        assert!(!is_sha40(&"A".repeat(40)));
        assert!(!is_sha40("HEAD"));
    }

    #[test]
    fn emitted_ids_satisfy_the_cwctl_grammar() {
        let valid = |id: &str, max: usize| {
            id.len() <= max
                && id.chars().next().is_some_and(|c| c.is_ascii_alphanumeric())
                && id
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
        };
        // leading non-alphanumeric and out-of-set bytes are cleaned
        assert!(valid(&job_id_for("../.weird repo!!", 644), 60));
        assert!(valid(&job_id_for("x", 1), 60));
        let long = job_id_for(&format!("{}/{}", "o".repeat(60), "r".repeat(60)), 1);
        assert!(valid(&long, 60) && long.ends_with("-cloud-pr-1"));
        // run ids: all-symbol invocation ids still emit an alnum head
        let req_bytes = {
            let mut t = crate::tests::review_task();
            t["kind"] = json!("code_review");
            crate::tests::request_json("review", t)
        };
        let mut req = WorkerRequestV2::parse(&req_bytes).unwrap();
        req.invocation_id = "-._/!!".into();
        let run = run_id_for(&req);
        assert!(valid(&run, 63));
        assert_eq!(&run[..3], "inv");
    }
}
