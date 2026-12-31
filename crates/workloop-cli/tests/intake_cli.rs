//! CLI surface tests for intake (#209/#210): `intake`,
//! `intake-runs`, and `intake-detail` — profile resolution through
//! the flag/env/XDG precedence, the bounded config refusals, the
//! end-to-end manual invocation, and the run projections.
//!
//! `--config` cannot point at the TOML profile: store-backed
//! commands read it as the JSON installation record first. The
//! profile therefore arrives through `TAISAN_CONFIG`, exactly the
//! precedence `resolve_paths_from_env` documents.

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use workloop_core::identity::{
    AdapterId, HostInstanceId, IssueId, IssueRef, RepositoryId, RepositoryRef,
};
use workloop_core::ports::ProcessControlPort;
use workloop_core::store::{Effect, IntakeRun, IntakeRunState, IntakeTrigger, Store};
use workloop_exec::supervisor::PosixProcessControl;
use workloop_selector::protocol;
use workloop_selector::{Proposal, Provenance, SourceBinding, TaskInput, proposal_key};
use workloop_store::sqlite::{RunLeaseOwner, SqliteStore};

fn bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_workloop-cli"))
}

fn root(tag: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("workloop-intake-cli-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Build `taisan` against `root`'s store with the TOML profile
/// supplied through `TAISAN_CONFIG` (or deliberately absent).
/// `--config` is never passed: it would be read as the JSON
/// installation record.
fn intake_command(root: &Path, profile: Option<&Path>, args: &[&str]) -> Command {
    let mut full = vec![
        "--db".to_string(),
        root.join("workloop.db").to_string_lossy().into_owned(),
        "--state-dir".to_string(),
        root.to_string_lossy().into_owned(),
    ];
    full.extend(args.iter().map(|s| s.to_string()));
    let mut command = Command::new(bin());
    command.args(&full);
    // The profile path is an absolute override; XDG is pinned empty so
    // an ambient user config can never leak into a test.
    command.env("XDG_CONFIG_HOME", root.join("xdg-config"));
    command.env("XDG_STATE_HOME", root.join("xdg-state"));
    match profile {
        Some(p) => {
            command.env("TAISAN_CONFIG", p);
        }
        None => {
            command.env_remove("TAISAN_CONFIG");
        }
    }
    command
}

/// Run `taisan` to completion and return its output.
fn intake_cli(root: &Path, profile: Option<&Path>, args: &[&str]) -> Output {
    intake_command(root, profile, args)
        .output()
        .expect("taisan runs")
}

fn envelope(output: &Output) -> serde_json::Value {
    let stdout = String::from_utf8_lossy(&output.stdout);
    serde_json::from_str(&stdout)
        .unwrap_or_else(|e| panic!("stdout is one JSON object ({e}): {stdout}"))
}

fn run_ok(root: &Path, profile: Option<&Path>, args: &[&str]) -> serde_json::Value {
    let out = intake_cli(root, profile, args);
    assert!(
        out.status.success(),
        "taisan {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    envelope(&out)
}

/// A minimal valid profile: one publication repository in scope and
/// an intake bound to the fixture selector script.
fn profile_toml_enabled(selector_argv: &[String], enabled: bool) -> String {
    let argv = selector_argv
        .iter()
        .map(|a| format!("\"{a}\""))
        .collect::<Vec<_>>()
        .join(", ");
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
enabled = {enabled}
interval_minutes = 30
timeout_seconds = 60
pending_queue_limit = 10

[intake.selector]
adapter = "test-sel"
selector_version = 1
policy_revision = 7
argv = [{argv}]
"#
    )
}

/// The one proposal the fixture selector returns: a single source in
/// the profile's repository scope, empty task defaults matching the
/// unset `[intake.selector]` task fields.
fn proposal() -> Proposal {
    let source = SourceBinding {
        issue: IssueRef {
            repository: RepositoryRef::new(
                // The profile endpoint `https://api.github.com`
                // normalizes to the `github.com` host instance — the
                // identity every intake-bound source carries.
                HostInstanceId::trusted("github.com"),
                RepositoryId::trusted("acme/tool"),
            ),
            issue: IssueId::trusted("issue-1"),
            display_number: None,
        },
        revision: "rev-1".to_string(),
        content_digest: "digest-1".to_string(),
    };
    let task = TaskInput {
        intent: "cli intake work".to_string(),
        constraints: vec![],
        verification_argv: vec![],
        additional_verification_argv: vec![],
        verification_writable_paths: vec![],
    };
    let permissions = vec![];
    let sources = vec![source];
    Proposal {
        key: proposal_key("test-sel", 1, 7, &sources, &task, &permissions),
        selector: AdapterId::trusted("test-sel"),
        selector_version: 1,
        policy_revision: 7,
        sources,
        task,
        required_permissions: permissions,
        provenance: Provenance::default(),
    }
}

/// Write the selector script + response template; returns the argv
/// the profile binds.
fn selector_fixture(root: &Path) -> Vec<String> {
    let template = String::from_utf8(protocol::success_response("__RID__", &[proposal()]))
        .expect("template is UTF-8");
    let template_path = root.join("response.template");
    std::fs::write(&template_path, template).unwrap();
    let capture = root.join("request.json");
    let script_path = root.join("sel.sh");
    let script = format!(
        "#!/bin/sh\nreq=$(cat)\nprintf '%s' \"$req\" > '{}'\nrid=$(printf '%s' \"$req\" | sed -n 's/.*\"request_id\":\"\\([^\"]*\\)\".*/\\1/p')\nsed \"s/__RID__/$rid/g\" '{}'\n",
        capture.display(),
        template_path.display()
    );
    std::fs::write(&script_path, script).unwrap();
    std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o755)).unwrap();
    vec![
        "/bin/sh".to_string(),
        script_path.to_string_lossy().into_owned(),
    ]
}

/// The same scripted selector as [`selector_fixture`], but the
/// script holds the exchange open for `delay_secs` after capturing
/// the request — a deterministic "selector still deciding" window
/// for concurrency scenarios.
fn slow_selector_fixture(root: &Path, delay_secs: u64) -> Vec<String> {
    let template = String::from_utf8(protocol::success_response("__RID__", &[proposal()]))
        .expect("template is UTF-8");
    let template_path = root.join("response.template");
    std::fs::write(&template_path, template).unwrap();
    let capture = root.join("request.json");
    let script_path = root.join("slow-sel.sh");
    // Each launch appends one line — the durable count of adapter
    // exchanges the test can assert on afterwards.
    let exchanges = root.join("exchanges.log");
    let script = format!(
        "#!/bin/sh\nreq=$(cat)\nprintf '%s' \"$req\" > '{}'\necho x >> '{}'\nsleep {delay_secs}\nrid=$(printf '%s' \"$req\" | sed -n 's/.*\"request_id\":\"\\([^\"]*\\)\".*/\\1/p')\nsed \"s/__RID__/$rid/g\" '{}'\n",
        capture.display(),
        exchanges.display(),
        template_path.display(),
    );
    std::fs::write(&script_path, script).unwrap();
    std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o755)).unwrap();
    vec![
        "/bin/sh".to_string(),
        script_path.to_string_lossy().into_owned(),
    ]
}

/// The bundled fixture adapter's argv, reading a scripted sources
/// file scoped to the profile's host/repository — it echoes the
/// request's verification members verbatim, so a declared binding
/// completes instead of failing the echo contract.
fn fixture_selector_argv(root: &Path) -> Vec<String> {
    let sources = root.join("sources.json");
    std::fs::write(
        &sources,
        serde_json::json!({
            "repositories": {
                "github.com/acme/tool": { "pages": [{ "issues": [{
                    "issue": {
                        "repository": { "host": "github.com", "repository": "acme/tool" },
                        "issue": "issue-1",
                        "display_number": 1
                    },
                    "state": "open",
                    "labels": ["intake"],
                    "created_unix_seconds": 100,
                    "title": "cli intake work",
                    "revision": "rev-issue-1",
                    "content_digest": "digest-issue-1"
                }] }] }
            }
        })
        .to_string(),
    )
    .unwrap();
    let exe = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/debug/workloop-fixture-selector");
    vec![
        exe.to_string_lossy().into_owned(),
        "select".into(),
        "--sources".into(),
        sources.to_string_lossy().into_owned(),
        "--label".into(),
        "intake".into(),
    ]
}

fn write_profile(root: &Path, argv: &[String]) -> PathBuf {
    write_profile_enabled(root, argv, true)
}

fn write_profile_enabled(root: &Path, argv: &[String], enabled: bool) -> PathBuf {
    let path = root.join("profile.toml");
    std::fs::write(&path, profile_toml_enabled(argv, enabled)).unwrap();
    path
}

/// #855: an enabled profile whose `[intake.selector]` declares the
/// documented maximum — a primary `verification_argv` command plus 8
/// additional commands, 9 spec commands total.
fn write_profile_over_budget(root: &Path, argv: &[String]) -> PathBuf {
    let commands = ["[\"npm\", \"test\"]"; 8].join(",\n  ");
    let text = format!(
        "{}\nverification_argv = [\"npm\", \"run\", \"lint\"]\n\
         additional_verification_argv = [\n  {commands}\n]\n",
        profile_toml_enabled(argv, true)
    );
    let path = root.join("profile.toml");
    std::fs::write(&path, text).unwrap();
    path
}

/// Give the installation record a `worker_dispatch` section with the
/// given verification-command budget. The record is first created by
/// the CLI's own default bootstrap, then rewritten with the dispatch
/// budget — `run` additionally needs a worker argv to construct the
/// supervisor under the dispatch profile.
fn record_with_dispatch_budget(root: &Path, profile: &Path, budget: u64, worker: bool) -> PathBuf {
    let _ = run_ok(root, Some(profile), &["intake-runs"]);
    let path = root.join("workloop.config.json");
    let mut record: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    if worker {
        record["worker_argv"] = serde_json::json!(["true"]);
    }
    record["worker_dispatch"] = serde_json::json!({
        "source_path": "/tmp/taisan-intake-cli-source",
        "budget": {
            "max_turns": 200,
            "max_report_bytes": 1048576,
            "max_log_bytes": 33554432,
            "max_verification_commands": budget,
            "max_continuation_refs": 4
        },
        "capabilities": [
            "invocation_transport.argv-v2",
            "report_json",
            "process_control"
        ]
    });
    std::fs::write(&path, serde_json::to_string_pretty(&record).unwrap()).unwrap();
    path
}

#[test]
fn intake_without_a_profile_is_a_bounded_config_refusal() {
    let dir = root("noprofile");
    let out = intake_cli(&dir, None, &["intake"]);
    assert!(!out.status.success());
    let env = envelope(&out);
    assert_eq!(env["status"], "error");
    assert_eq!(env["reason"]["code"], "config");
    assert!(
        env["reason"]["message"]
            .as_str()
            .unwrap()
            .contains("no installation profile"),
        "{env}"
    );
}

#[test]
fn intake_runs_reports_unconfigured_without_a_profile() {
    let dir = root("runs-noprofile");
    let env = run_ok(&dir, None, &["intake-runs"]);
    assert_eq!(env["status"], "accepted");
    assert_eq!(env["command"]["kind"], "intake_runs");
    assert_eq!(env["result"]["status"]["configured"], false);
    assert_eq!(env["result"]["items"].as_array().unwrap().len(), 0);
}

#[test]
fn intake_with_an_invalid_profile_is_a_bounded_refusal() {
    let dir = root("badprofile");
    let profile = dir.join("profile.toml");
    std::fs::write(&profile, "this is not = valid toml [[[").unwrap();
    let out = intake_cli(&dir, Some(&profile), &["intake"]);
    assert!(!out.status.success());
    let env = envelope(&out);
    assert_eq!(env["status"], "error");
    assert_eq!(env["reason"]["code"], "config");
}

/// #855: the manual `intake` boundary cross-checks the profile
/// binding's verification commands against the installation record's
/// dispatch budget — a binding the budget can never fit is a bounded
/// config error, never admitted Work that fails every dispatch with
/// `request.invalid`.
#[test]
fn manual_intake_over_the_dispatch_budget_is_a_config_error() {
    let dir = root("budget-manual");
    let argv = selector_fixture(&dir);
    let profile = write_profile_over_budget(&dir, &argv);

    // Budget 8 < the 9 declared commands: the manual intake refuses
    // with a bounded Config envelope naming the budget knob.
    record_with_dispatch_budget(&dir, &profile, 8, false);
    let out = intake_cli(&dir, Some(&profile), &["intake"]);
    assert!(
        !out.status.success(),
        "an over-budget binding must refuse the manual intake"
    );
    let env = envelope(&out);
    assert_eq!(env["status"], "error", "{env}");
    assert_eq!(env["reason"]["code"], "config", "{env}");
    let message = env["reason"]["message"].as_str().unwrap();
    assert!(
        message.contains("worker_dispatch.budget.max_verification_commands"),
        "{env}"
    );

    // A budget that fits keeps the manual path working end to end:
    // the bundled adapter echoes the declared commands verbatim and
    // the intake completes with one accepted candidate.
    record_with_dispatch_budget(&dir, &profile, 9, false);
    let fits_argv = fixture_selector_argv(&dir);
    let fits_profile = write_profile_over_budget(&dir, &fits_argv);
    let env = run_ok(&dir, Some(&fits_profile), &["intake"]);
    assert_eq!(env["status"], "accepted", "{env}");
    assert_eq!(env["result"]["state"], "completed", "{env}");
    assert_eq!(env["result"]["launched"], true, "{env}");
    assert_eq!(
        env["result"]["candidates"][0]["status"], "accepted",
        "{env}"
    );
}

/// #855: the `run` composition root wires the record's dispatch
/// budget into the intake driver — the scheduled tick suppresses an
/// over-budget profile binding with a bounded diagnostic instead of
/// admitting undispatchable Work.
#[test]
fn run_once_suppresses_an_intake_binding_over_the_dispatch_budget() {
    let dir = root("budget-run");
    let argv = selector_fixture(&dir);
    let profile = write_profile_over_budget(&dir, &argv);
    record_with_dispatch_budget(&dir, &profile, 8, true);

    let out = intake_cli(&dir, Some(&profile), &["run", "--once"]);
    assert!(
        out.status.success(),
        "run --once failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("worker_dispatch.budget.max_verification_commands"),
        "expected the budget suppression diagnostic on stderr: {stderr}"
    );
    assert!(
        !stderr.contains("intake invocation finished"),
        "no intake invocation may spawn under an over-budget binding: {stderr}"
    );
    // No durable run was minted for the suppressed binding.
    let env = run_ok(&dir, Some(&profile), &["intake-runs"]);
    assert_eq!(env["result"]["items"].as_array().unwrap().len(), 0, "{env}");
}

#[test]
fn intake_runs_reports_the_enabled_profile_state() {
    let dir = root("runs-profile");
    let argv = selector_fixture(&dir);
    let profile = write_profile(&dir, &argv);
    let env = run_ok(&dir, Some(&profile), &["intake-runs"]);
    assert_eq!(env["status"], "accepted");
    let status = &env["result"]["status"];
    assert_eq!(status["configured"], true);
    assert_eq!(status["enabled"], true);
    assert_eq!(status["interval_minutes"], 30);
    assert_eq!(status["pending_queue_limit"], 10);
    assert!(status["settings_revision"].as_str().unwrap().len() == 64);
}

#[test]
fn intake_detail_for_an_unknown_run_is_a_completed_not_found() {
    let dir = root("detail-missing");
    let argv = selector_fixture(&dir);
    let profile = write_profile(&dir, &argv);
    let env = run_ok(
        &dir,
        Some(&profile),
        &["intake-detail", "--run", "intake-nope"],
    );
    assert_eq!(env["status"], "accepted");
    assert_eq!(env["command"]["kind"], "intake_detail");
    // NotFound is a completed query: accepted envelope, null result.
    assert!(env["result"].is_null(), "{env}");
    // The run id is not a Work identity: the envelope's work_id stays
    // null for run-scoped queries.
    assert!(env["work_id"].is_null(), "{env}");
}

#[test]
fn intake_runs_the_coordinator_and_projects_the_run() {
    let dir = root("roundtrip");
    let argv = selector_fixture(&dir);
    let profile = write_profile(&dir, &argv);

    // The one-shot manual invocation: completed with one accepted
    // candidate carrying its decision links.
    let env = run_ok(&dir, Some(&profile), &["intake"]);
    assert_eq!(env["status"], "accepted", "{env}");
    assert_eq!(env["command"]["kind"], "intake");
    let result = &env["result"];
    assert_eq!(result["state"], "completed", "{result}");
    assert_eq!(result["launched"], true);
    let candidates = result["candidates"].as_array().unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0]["status"], "accepted");
    assert!(candidates[0]["work_id"].as_str().is_some());
    assert!(candidates[0]["command_id"].as_str().is_some());
    assert!(
        candidates[0]["replay_key"]
            .as_str()
            .unwrap()
            .starts_with("proposal/test-sel:")
    );
    let run_id = result["run_id"].as_str().unwrap().to_string();

    // The run list carries the durable status facts.
    let env = run_ok(&dir, Some(&profile), &["intake-runs"]);
    let items = env["result"]["items"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["run_id"], run_id);
    assert_eq!(items[0]["state"], "completed");
    assert_eq!(items[0]["trigger"], "manual");
    assert_eq!(env["result"]["last_completed_run"], run_id);
    assert_eq!(env["result"]["active_run"], serde_json::Value::Null);

    // The detail projection resolves the candidate's links.
    let env = run_ok(&dir, Some(&profile), &["intake-detail", "--run", &run_id]);
    // The run id is not a Work identity: the envelope's work_id stays
    // null for run-scoped queries.
    assert!(env["work_id"].is_null(), "{env}");
    let detail = &env["result"];
    assert_eq!(detail["run"]["run_id"], run_id);
    let candidates = detail["candidates"].as_array().unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0]["status"], "accepted");
    assert!(candidates[0]["work_id"].as_str().is_some());
    assert!(candidates[0]["command_id"].as_str().is_some());
    assert!(candidates[0]["committed_seq"].is_number());
    assert_eq!(candidates[0]["proposal_key"].as_str().unwrap().len(), 64);
    // The candidate payload digest is exposed as the audit anchor; for
    // a proposal-v1 candidate it is the semantic proposal key.
    assert_eq!(
        candidates[0]["payload_digest"], candidates[0]["proposal_key"],
        "{detail}"
    );
}

#[test]
fn run_once_drives_a_scheduled_startup_intake_without_blocking() {
    let dir = root("run-scheduled");
    let argv = selector_fixture(&dir);
    let profile = write_profile(&dir, &argv);

    // `run --once` evaluates the driver's first settings-check tick
    // after the pass: an enabled profile is due at startup, the
    // invocation runs on its own thread, and `finish()` joins it
    // before the run's terminal envelope — the selector never blocks
    // a phase.
    let out = intake_cli(&dir, Some(&profile), &["run", "--once"]);
    assert!(
        out.status.success(),
        "run --once failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("intake invocation finished"),
        "expected the bounded intake diagnostic on stderr: {stderr}"
    );

    // The scheduled run is durable and projected like a manual one.
    let env = run_ok(&dir, Some(&profile), &["intake-runs"]);
    let items = env["result"]["items"].as_array().unwrap();
    assert_eq!(items.len(), 1, "{env}");
    assert_eq!(items[0]["trigger"], "scheduled_startup");
    assert_eq!(items[0]["state"], "completed");
    assert_eq!(items[0]["candidates"]["accepted"], 1);
}

#[test]
fn run_work_diagnostic_scope_never_evaluates_intake_scheduling() {
    let dir = root("run-work-scope");
    let argv = selector_fixture(&dir);
    let profile = write_profile(&dir, &argv);

    // docs/execution-loop.md: `run --work <id>` restricts the
    // execution phases to one Work and does not evaluate intake
    // scheduling — no driver exists for the scoped run, so the
    // enabled-and-due profile cannot launch anything.
    let out = intake_cli(
        &dir,
        Some(&profile),
        &["run", "--work", "w_missing", "--once"],
    );
    assert!(
        out.status.success(),
        "run --work --once failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !stderr.contains("intake invocation"),
        "a work-scoped diagnostic run must not launch intake: {stderr}"
    );

    let env = run_ok(&dir, Some(&profile), &["intake-runs"]);
    let items = env["result"]["items"].as_array().unwrap();
    assert!(items.is_empty(), "no intake run may be recorded: {env}");
}

#[test]
fn intake_profile_resolution_never_reads_the_json_install_config_flag() {
    // `--config` on a store-backed command names the JSON installation
    // record — the TOML profile resolves through `TAISAN_CONFIG`/XDG
    // only. Passing `--config` must neither feed the JSON record to
    // the profile loader nor suppress intake.
    let dir = root("configflag");
    let argv = selector_fixture(&dir);
    let profile = write_profile(&dir, &argv);
    let install = dir.join("install.json");
    let install_arg = install.to_string_lossy().into_owned();
    let out = intake_cli(
        &dir,
        Some(&profile),
        &["--config", install_arg.as_str(), "intake"],
    );
    assert!(
        out.status.success(),
        "intake with --config failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let env = envelope(&out);
    assert_eq!(env["status"], "accepted", "{env}");
    assert_eq!(env["result"]["state"], "completed", "{env}");
    // The flag did name the installation record: it now exists as
    // JSON, proving the two config channels stayed separate.
    let record: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&install).unwrap()).unwrap();
    assert!(record["actor_id"].is_string(), "{record}");
}

#[test]
fn intake_runs_with_automatic_intake_disabled() {
    // A disabled `[intake]` stops the scheduler, not the verb: a
    // complete selector binding is sufficient for a manual run.
    let dir = root("disabled");
    let argv = selector_fixture(&dir);
    let profile = write_profile_enabled(&dir, &argv, false);
    let env = run_ok(&dir, Some(&profile), &["intake"]);
    assert_eq!(env["status"], "accepted", "{env}");
    assert_eq!(env["result"]["state"], "completed", "{env}");
    assert_eq!(env["result"]["launched"], true, "{env}");
}

#[test]
fn intake_is_refused_while_the_intake_lease_is_held() {
    let dir = root("busy");
    let argv = selector_fixture(&dir);
    let profile = write_profile(&dir, &argv);
    // Hold the installation intake lease from this live process —
    // the subprocess must refuse `intake_busy`, never queue.
    let store = SqliteStore::open(&dir.join("workloop.db"), 10).unwrap();
    let identity = PosixProcessControl::identity_of(std::process::id() as i32).unwrap();
    let owner = RunLeaseOwner {
        pid: identity.pid,
        started_at: identity.started_at,
        nonce: "cli-test-lease".to_string(),
    };
    store
        .acquire_intake_lease(&owner, |id| PosixProcessControl.inspect(id), unix_now())
        .unwrap();
    let out = intake_cli(&dir, Some(&profile), &["intake"]);
    assert!(!out.status.success());
    let env = envelope(&out);
    assert_eq!(env["status"], "rejected", "{env}");
    assert_eq!(env["reason"]["code"], "intake_busy", "{env}");
}

#[test]
fn intake_is_refused_while_a_run_is_active() {
    let dir = root("activerun");
    let argv = selector_fixture(&dir);
    let profile = write_profile(&dir, &argv);
    // Seed a durable `open` run owned by this live process: the
    // recovery sweep leaves it (owner provably alive) and the
    // coordinator's active-run guard refuses the new invocation.
    let store = SqliteStore::open(&dir.join("workloop.db"), 10).unwrap();
    let identity = PosixProcessControl::identity_of(std::process::id() as i32).unwrap();
    let now = unix_now();
    store
        .transact(|tx| {
            let run = IntakeRun {
                run_id: tx.alloc_id("intake")?,
                trigger: IntakeTrigger::Manual,
                selector_id: AdapterId::trusted("test-sel"),
                selector_version: 1,
                policy_revision: 7,
                settings_revision: None,
                state: IntakeRunState::Open,
                detail_code: None,
                request_payload: b"{}".to_vec(),
                request_digest: "0".repeat(64),
                owner_pid: identity.pid,
                owner_started_at: identity.started_at.clone(),
                owner_nonce: "cli-test-run".to_string(),
                created_unix_seconds: now,
                finished_unix_seconds: None,
                recorded_seq: tx.alloc_seq()?,
            };
            tx.apply(&Effect::InsertIntakeRun { run })
        })
        .unwrap();
    let out = intake_cli(&dir, Some(&profile), &["intake"]);
    assert!(!out.status.success());
    let env = envelope(&out);
    assert_eq!(env["status"], "rejected", "{env}");
    assert_eq!(env["reason"]["code"], "intake_active", "{env}");
}

/// #217 — configuration-only adapter replacement. The same store,
/// the same sources file, the same profile shape: only
/// `[intake.selector]`'s `adapter`/`argv` differ between runs. The
/// durable run records prove which executable each invocation
/// selected, and the second run admits nothing new because the
/// first run's Work already owns the issue — existing Work and
/// submit semantics are untouched by the swap.
#[test]
fn swapping_only_the_profile_selector_selects_the_fixture_adapter() {
    let dir = root("swap");

    // Scripted source for the profile's one in-scope repository —
    // the file backend both selector executables read.
    let sources = dir.join("sources.json");
    std::fs::write(
        &sources,
        serde_json::to_string(&serde_json::json!({
            "repositories": {
                "github.com/acme/tool": {
                    "pages": [{
                        "issues": [{
                            "issue": {
                                "repository": {
                                    "host": "github.com",
                                    "repository": "acme/tool",
                                },
                                "issue": "issue-9",
                                "display_number": 9,
                            },
                            "state": "open",
                            "labels": [],
                            "created_unix_seconds": 100,
                            "title": "swapped adapter work",
                            "revision": "rev-9",
                            "content_digest": "digest-9",
                        }]
                    }]
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();

    let fixture_exe = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/debug/workloop-fixture-selector")
        .to_string_lossy()
        .into_owned();
    let reference_exe = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/debug/public-issue-selector")
        .to_string_lossy()
        .into_owned();
    let sources_arg = sources.to_string_lossy().into_owned();

    // Run 1: the profile binds the independent fixture adapter.
    let argv = vec![
        fixture_exe.clone(),
        "select".to_string(),
        "--sources".to_string(),
        sources_arg.clone(),
    ];
    let profile = write_profile(&dir, &argv);
    // The profile's declared adapter id must match the binding.
    let profile_text = std::fs::read_to_string(&profile).unwrap().replace(
        "adapter = \"test-sel\"",
        "adapter = \"workloop-fixture-selector\"",
    );
    std::fs::write(&profile, profile_text).unwrap();

    let env = run_ok(&dir, Some(&profile), &["intake"]);
    assert_eq!(env["result"]["state"], "completed", "{env}");
    assert_eq!(
        env["result"]["candidates"][0]["status"], "accepted",
        "{env}"
    );

    // Run 2: rewrite ONLY the selector binding — same store, same
    // sources file, same task defaults — to the packaged reference.
    let argv = vec![
        reference_exe,
        "select".to_string(),
        "--sources".to_string(),
        sources_arg,
    ];
    let profile_text = profile_toml_enabled(&argv, true).replace(
        "adapter = \"test-sel\"",
        "adapter = \"public-issue-selector\"",
    );
    std::fs::write(&profile, profile_text).unwrap();

    let env = run_ok(&dir, Some(&profile), &["intake"]);
    assert_eq!(env["result"]["state"], "completed", "{env}");
    // The issue is now source-owned: the swapped adapter runs,
    // validates the same exclusions, and proposes nothing new.
    assert_eq!(
        env["result"]["candidates"].as_array().unwrap().len(),
        0,
        "{env}"
    );

    // The durable run records name the adapter each invocation used
    // (the list is newest-first).
    let env = run_ok(&dir, Some(&profile), &["intake-runs"]);
    let items = env["result"]["items"].as_array().unwrap();
    assert_eq!(items.len(), 2, "{env}");
    assert_eq!(items[0]["selector_id"], "public-issue-selector");
    assert_eq!(items[0]["candidates"]["accepted"], 0);
    assert_eq!(items[1]["selector_id"], "workloop-fixture-selector");
    assert_eq!(items[1]["candidates"]["accepted"], 1);

    // Exactly one Work exists — the swap neither duplicated nor
    // split the admitted work.
    let store = SqliteStore::open(&dir.join("workloop.db"), 10).unwrap();
    let works = store.transact_deferred(|tx| tx.works()).unwrap();
    assert_eq!(works.len(), 1);
}

fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}

// --- #218 cross-component acceptance ---------------------------------------

/// Wait (bounded) for `path` to appear — the request capture the
/// slow selector writes once the exchange is open.
fn wait_for_file(path: &Path, what: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    while !path.exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "{what} never appeared"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

/// Two `taisan intake` processes racing the same store: the durable
/// intake lease admits exactly one invocation. The loser is refused
/// `intake_busy` before any run record exists, and `intake-runs`
/// shows the single winner's completed run — never two exchanges,
/// never a duplicate admission pass.
#[test]
fn concurrent_intake_invocations_are_single_flight() {
    let dir = root("concurrent");
    let argv = slow_selector_fixture(&dir, 2);
    let profile = write_profile(&dir, &argv);
    // Materialize the store first: two processes racing the *store
    // bootstrap* is a different (pre-existing) concern — this
    // scenario isolates the intake lease.
    run_ok(&dir, Some(&profile), &["intake-runs"]);

    let mut first = intake_command(&dir, Some(&profile), &["intake"])
        .spawn()
        .expect("first intake spawns");
    // Deterministic sync: the selector's request capture proves the
    // first invocation holds the lease, has opened its run record,
    // and is mid-exchange — the second cannot beat it to the lease.
    wait_for_file(&dir.join("request.json"), "first selector request");
    let second = intake_cli(&dir, Some(&profile), &["intake"]);
    assert!(
        !second.status.success(),
        "second intake must be refused: {}",
        String::from_utf8_lossy(&second.stderr)
    );
    let env = envelope(&second);
    assert_eq!(env["status"], "rejected", "{env}");
    assert_eq!(env["reason"]["code"], "intake_busy", "{env}");

    let status = first.wait().expect("first intake exits");
    assert!(status.success(), "winner intake failed: {status}");

    // Exactly one durable run exists — the refused invocation never
    // reached run-record creation.
    let env = run_ok(&dir, Some(&profile), &["intake-runs"]);
    let items = env["result"]["items"].as_array().unwrap();
    assert_eq!(items.len(), 1, "{env}");
    assert_eq!(items[0]["state"], "completed");
    assert_eq!(items[0]["trigger"], "manual");
    assert_eq!(items[0]["candidates"]["accepted"], 1);
    // Exactly one adapter exchange happened — the refused invocation
    // never reached process launch.
    let exchanges = std::fs::read_to_string(dir.join("exchanges.log")).unwrap();
    assert_eq!(exchanges.lines().count(), 1, "{exchanges}");
}

/// While a manual `taisan intake` holds its lease and the selector
/// is still deciding, the rest of the installation keeps working:
/// a manual `submit` is accepted, `run --once` drives its pass
/// (the scheduler observes the active run and skips the due slot
/// rather than launching a second invocation), and `intake-runs`
/// projects the in-flight run. When the selector answers, the
/// invocation completes normally.
#[test]
fn an_in_flight_intake_leaves_submit_run_and_queries_free() {
    let dir = root("inflight");
    let argv = slow_selector_fixture(&dir, 3);
    let profile = write_profile(&dir, &argv);
    run_ok(&dir, Some(&profile), &["intake-runs"]);

    let mut intake = intake_command(&dir, Some(&profile), &["intake"])
        .spawn()
        .expect("intake spawns");
    // The exchange is open once the selector has captured the
    // request — everything below runs inside that window.
    wait_for_file(&dir.join("request.json"), "selector request capture");

    // Manual submit through the ordinary command path.
    let env = run_ok(
        &dir,
        Some(&profile),
        &[
            "submit",
            "--intent",
            "manual work during intake",
            "--idempotency-key",
            "during-intake-1",
        ],
    );
    assert_eq!(env["status"], "accepted", "{env}");
    assert!(env["work_id"].as_str().is_some(), "{env}");

    // The run driver completes a full pass while intake is in
    // flight; its scheduler tick sees the durable active run and
    // skips the due slot instead of double-invoking.
    let out = intake_cli(&dir, Some(&profile), &["run", "--once"]);
    assert!(
        out.status.success(),
        "run --once failed during in-flight intake: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    // The scheduler observed the durable active run and skipped the
    // due slot: no invocation thread was spawned, so the driver never
    // prints its finish diagnostic.
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !stderr.contains("intake invocation finished"),
        "run --once must not launch a second invocation: {stderr}"
    );

    // The projection shows the live run, not a phantom or a wedge.
    let env = run_ok(&dir, Some(&profile), &["intake-runs"]);
    let items = env["result"]["items"].as_array().unwrap();
    assert_eq!(items.len(), 1, "{env}");
    assert!(
        matches!(items[0]["state"].as_str().unwrap(), "open" | "admitting"),
        "in-flight run must project live: {env}"
    );

    let status = intake.wait().expect("intake exits");
    assert!(status.success(), "intake failed: {status}");
    let env = run_ok(&dir, Some(&profile), &["intake-runs"]);
    let items = env["result"]["items"].as_array().unwrap();
    assert_eq!(items.len(), 1, "{env}");
    assert_eq!(items[0]["state"], "completed");
    assert_eq!(items[0]["candidates"]["accepted"], 1);
}

/// #326 — `taisan intake-release --run` is the operator release path
/// for a wedged single-flight marker: an `open` run whose owner is
/// proven gone closes `interrupted` under `operator_release`, and
/// every refusal class is a bounded code — `unknown_run`,
/// `run_not_active`, `owner_alive`, `owner_unknown`.
#[test]
fn intake_release_closes_a_dead_owned_run_and_refuses_the_rest() {
    let dir = root("release");
    let argv = selector_fixture(&dir);
    let profile = write_profile(&dir, &argv);
    let store = SqliteStore::open(&dir.join("workloop.db"), 10).unwrap();
    let now = unix_now();

    // A dead owner — a spawned-then-reaped child whose pid is
    // provably absent from the process table.
    let mut child = Command::new("sleep").arg("30").spawn().unwrap();
    let dead = PosixProcessControl::identity_of(child.id() as i32).unwrap();
    child.kill().unwrap();
    child.wait().unwrap();
    let insert_run = |run_id: &str, pid: i32, started_at: &str, nonce: &str| {
        store
            .transact(|tx| {
                let recorded_seq = tx.alloc_seq()?;
                tx.apply(&Effect::InsertIntakeRun {
                    run: IntakeRun {
                        run_id: run_id.into(),
                        trigger: IntakeTrigger::Manual,
                        selector_id: AdapterId::trusted("test-sel"),
                        selector_version: 1,
                        policy_revision: 7,
                        settings_revision: None,
                        state: IntakeRunState::Open,
                        detail_code: None,
                        request_payload: b"{}".to_vec(),
                        request_digest: "0".repeat(64),
                        owner_pid: pid,
                        owner_started_at: started_at.into(),
                        owner_nonce: nonce.into(),
                        created_unix_seconds: now,
                        finished_unix_seconds: None,
                        recorded_seq,
                    },
                })
            })
            .unwrap();
    };
    insert_run("intake-wedged", dead.pid, &dead.started_at, "cli-dead");

    // The wedged marker releases: interrupted under the operator's
    // recorded authority.
    let env = run_ok(
        &dir,
        Some(&profile),
        &["intake-release", "--run", "intake-wedged"],
    );
    assert_eq!(env["status"], "accepted", "{env}");
    assert_eq!(env["command"]["kind"], "intake_release", "{env}");
    assert_eq!(env["result"]["run_id"], "intake-wedged", "{env}");
    assert_eq!(env["result"]["outcome"], "released", "{env}");
    assert_eq!(env["result"]["final_state"], "interrupted", "{env}");
    // The durable record carries the bounded reason.
    let env = run_ok(
        &dir,
        Some(&profile),
        &["intake-detail", "--run", "intake-wedged"],
    );
    assert_eq!(env["result"]["run"]["state"], "interrupted", "{env}");
    assert_eq!(
        env["result"]["run"]["detail_code"], "operator_release",
        "{env}"
    );

    // The freed marker no longer suppresses intake — the next manual
    // invocation launches instead of refusing `intake_active`.
    let env = run_ok(&dir, Some(&profile), &["intake"]);
    assert_eq!(env["status"], "accepted", "{env}");
    assert_eq!(env["result"]["state"], "completed", "{env}");

    // Unknown ids are a bounded refusal, never a silent no-op.
    let out = intake_cli(
        &dir,
        Some(&profile),
        &["intake-release", "--run", "intake-nope"],
    );
    assert!(!out.status.success());
    let env = envelope(&out);
    assert_eq!(env["status"], "rejected", "{env}");
    assert_eq!(env["reason"]["code"], "unknown_run", "{env}");

    // Already-terminal markers refuse `run_not_active`.
    let out = intake_cli(
        &dir,
        Some(&profile),
        &["intake-release", "--run", "intake-wedged"],
    );
    assert!(!out.status.success());
    let env = envelope(&out);
    assert_eq!(env["status"], "rejected", "{env}");
    assert_eq!(env["reason"]["code"], "run_not_active", "{env}");

    // A run whose owner is this live test process refuses
    // `owner_alive` — a live invocation is never torn down from
    // outside.
    let me = PosixProcessControl::identity_of(std::process::id() as i32).unwrap();
    insert_run("intake-live", me.pid, &me.started_at, "cli-live");
    let out = intake_cli(
        &dir,
        Some(&profile),
        &["intake-release", "--run", "intake-live"],
    );
    assert!(!out.status.success());
    let env = envelope(&out);
    assert_eq!(env["status"], "rejected", "{env}");
    assert_eq!(env["reason"]["code"], "owner_alive", "{env}");
    // The live-owned marker is untouched.
    let env = run_ok(
        &dir,
        Some(&profile),
        &["intake-detail", "--run", "intake-live"],
    );
    assert_eq!(env["result"]["run"]["state"], "open", "{env}");

    // Retire the live-owned marker so the single-active backstop
    // admits the next fixture run — a release under a live owner is
    // exactly what `owner_alive` refused, so the close is written
    // directly like a recovery sweep would.
    store
        .transact(|tx| {
            tx.apply(&Effect::UpdateIntakeRun {
                run_id: "intake-live".into(),
                state: IntakeRunState::Interrupted,
                detail_code: Some("owner_lost".into()),
                finished_unix_seconds: Some(now),
                expected_state: IntakeRunState::Open,
            })
        })
        .unwrap();

    // A run whose owner inspection fails — pid `-1` makes `ps` itself
    // error — refuses `owner_unknown`: an unproven owner is never
    // released, and the marker stays `open`.
    insert_run("intake-uninspectable", -1, "bogus-start", "cli-unk");
    let out = intake_cli(
        &dir,
        Some(&profile),
        &["intake-release", "--run", "intake-uninspectable"],
    );
    assert!(!out.status.success());
    let env = envelope(&out);
    assert_eq!(env["status"], "rejected", "{env}");
    assert_eq!(env["reason"]["code"], "owner_unknown", "{env}");
    let env = run_ok(
        &dir,
        Some(&profile),
        &["intake-detail", "--run", "intake-uninspectable"],
    );
    assert_eq!(env["result"]["run"]["state"], "open", "{env}");
}
