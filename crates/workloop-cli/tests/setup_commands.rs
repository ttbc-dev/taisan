//! U2.4 CLI surface: `taisan init` scaffolds the profile from observed
//! evidence, `taisan check` is the ordered offline preflight, and
//! `check --probe` is opt-in and fails closed when no probe backend is
//! wired — one JSON envelope per result, exit codes per the CLI contract.

use std::path::PathBuf;
use std::process::{Command, Output};

use workloop_config::load_or_create;

fn bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_workloop-cli"))
}

struct Install {
    root: PathBuf,
    config: PathBuf,
    state: PathBuf,
}

fn install(tag: &str) -> Install {
    let root = std::env::temp_dir().join(format!("taisan-setup-{}-{tag}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let config = root.join("config.toml");
    let state = root.join("state");
    Install {
        root,
        config,
        state,
    }
}

/// A `gh` stub that always fails: `check --probe` on a github-bound
/// installation wires the real adapter backend, and the probe must
/// fail closed deterministically — never touching the ambient `gh`
/// session or the network. Prepend `<root>/fakebin` to `PATH` so the
/// transport resolves the stub.
fn stub_gh(install: &Install) {
    let fakebin = install.root.join("fakebin");
    std::fs::create_dir_all(&fakebin).unwrap();
    let gh = fakebin.join("gh");
    std::fs::write(&gh, "#!/bin/sh\nexit 1\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&gh, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
}

fn command(install: &Install, args: &[&str]) -> Command {
    let fakebin = install.root.join("fakebin");
    let path = match std::env::var("PATH") {
        Ok(existing) => format!("{}:{existing}", fakebin.display()),
        Err(_) => fakebin.display().to_string(),
    };
    let mut command = Command::new(bin());
    command
        .args(args)
        .env("TAISAN_CONFIG", &install.config)
        .env("TAISAN_STATE_DIR", &install.state)
        .env("TAISAN_TEST_TOKEN", "seeded-secret-value")
        .env("PATH", path);
    command
}

fn envelope(output: &Output) -> serde_json::Value {
    let stdout = String::from_utf8_lossy(&output.stdout);
    serde_json::from_str(&stdout)
        .unwrap_or_else(|e| panic!("stdout is one JSON object ({e}): {stdout}"))
}

fn init_args(install: &Install) -> Vec<String> {
    let _ = install;
    vec![
        "init".into(),
        "--endpoint".into(),
        "https://***.github.com".into(),
        "--repo".into(),
        "acme/tool:publication".into(),
        "--role".into(),
        "publication:taisan-publisher:env:TAISAN_TEST_TOKEN".into(),
        "--observe".into(),
        "publication:taisan-publisher@https://***.github.com/acme/tool".into(),
        "--egress".into(),
        "crates.io".into(),
    ]
}

fn run(install: &Install, args: &[String]) -> Output {
    let refs: Vec<&str> = args.iter().map(String::as_str).collect();
    command(install, &refs).output().expect("taisan runs")
}

/// Seed `probe_unix_seconds` and its configuration binding
/// (`probe_binding`, #837 shadow verdict 76aec25c) into every
/// `[identity_evidence.*]` table — the readiness marker a passing
/// `check --probe` records. CLI tests cannot produce a real probe
/// (the `gh` stub fails every call), so the marker is seeded the way
/// the refresh would have written it, beside the seeded
/// `observed_unix_seconds`.
fn seed_probe_evidence(config: &std::path::Path) {
    let text = std::fs::read_to_string(config).unwrap();
    let profile = workloop_config::profile::parse_profile(&text).expect("profile parses");
    let mut seeded = String::with_capacity(text.len() + 160);
    let mut current_role: Option<String> = None;
    for line in text.lines() {
        if let Some(role) = line.trim().strip_prefix("[identity_evidence.") {
            current_role = Some(role.trim_end_matches(']').to_string());
        } else if line.trim_start().starts_with('[') {
            current_role = None;
        }
        seeded.push_str(line);
        seeded.push('\n');
        if line.starts_with("observed_unix_seconds") {
            seeded.push_str("probe_unix_seconds = 1\n");
            if let Some(role) = &current_role
                && let Some(binding) =
                    workloop_config::preflight::probe_binding_digest(&profile, role, None)
            {
                seeded.push_str(&format!("probe_binding = \"{binding}\"\n"));
            }
        }
    }
    std::fs::write(config, seeded).unwrap();
}

/// `init` then a plain `check`: both succeed, the config carries the
/// allowlist, credential ref, and identities, and the check report is
/// the per-run structured result with stage 8 `not_run`.
#[test]
fn init_then_plain_check_round_trip() {
    let install = install("roundtrip");
    let output = run(&install, &init_args(&install));
    assert!(
        output.status.success(),
        "init: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let env = envelope(&output);
    assert_eq!(env["schema_version"], "1");
    assert_eq!(env["status"], "accepted");
    assert_eq!(env["result"]["kind"], "init");
    assert!(install.config.exists(), "init published the profile");
    // #468: a github-backend init emits the owner/name slug — never
    // the numeric repository id — as the single id spelling.
    let profile = std::fs::read_to_string(&install.config).unwrap();
    assert!(
        profile.contains("id = \"acme/tool\""),
        "the emitted repository id is the slug: {profile}"
    );

    // #837: init-seeded evidence alone is not readiness — a plain
    // `check` refuses at the identity stage until a `--probe` run has
    // been recorded. The CLI surface cannot produce a real probe here
    // (no live adapter), so the marker is seeded the way a passing
    // `--probe` refresh writes it.
    let output = command(&install, &["check"]).output().expect("taisan runs");
    assert_eq!(output.status.code(), Some(3), "{output:?}");
    let env = envelope(&output);
    let stages = env["result"]["stages"].as_array().unwrap();
    let identity = stages
        .iter()
        .find(|stage| stage["stage"] == "identity_tuples")
        .expect("identity stage reported");
    assert!(
        identity["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .any(|diagnostic| diagnostic["code"] == "identity.probe_evidence_absent"),
        "the absent probe evidence is named: {identity}"
    );

    seed_probe_evidence(&install.config);
    let output = command(&install, &["check"]).output().expect("taisan runs");
    assert!(
        output.status.success(),
        "check: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let env = envelope(&output);
    assert_eq!(env["status"], "accepted");
    assert_eq!(env["result"]["kind"], "check");
    assert_eq!(env["result"]["success"], true, "{env}");
    // Setup commands are not replayable mutations: no actor identity is
    // fabricated for them on the envelope.
    assert!(env["command"].is_null());
    let stages = env["result"]["stages"].as_array().unwrap();
    assert_eq!(stages.len(), 8, "all eight stages are reported");
    for stage in stages.iter().take(7) {
        assert_eq!(stage["status"], "pass", "{stage}");
    }
    assert_eq!(stages[7]["stage"], "probe_capabilities");
    assert_eq!(stages[7]["status"], "not_run", "a plain check never probes");
    assert!(
        env["result"]["probe_operations"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(env["result"]["remote_writes"], 0);
    // check is strictly read-only: an absent installation record is
    // left absent — nothing is published under the state root.
    assert!(
        !install.state.join("store.config.json").exists(),
        "check published an installation record"
    );

    let _ = std::fs::remove_dir_all(&install.root);
}

/// The record the `store` stage inspects is the one under the state
/// root: an explicit `--db` belongs to the store-backed surface and
/// never steers `check` to a different installation record (#469
/// verdict).
#[test]
fn check_ignores_db_for_record_resolution() {
    let install = install("record-ignores-db");
    let output = run(&install, &init_args(&install));
    assert!(
        output.status.success(),
        "init: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    // Readiness evidence (#837): seed the recorded --probe marker so
    // the run reaches the paths stage under test.
    seed_probe_evidence(&install.config);

    let record_path = install.state.join("store.config.json");
    std::fs::create_dir_all(&install.state).unwrap();
    let mut record = load_or_create(&record_path).expect("record publishes");
    let real = install.root.join("real-cache");
    std::fs::create_dir_all(&real).unwrap();
    let link = install.root.join("cache-link");
    std::os::unix::fs::symlink(&real, &link).unwrap();
    record.verification_cache_paths = vec![link.to_string_lossy().into_owned()];
    std::fs::write(&record_path, serde_json::to_string_pretty(&record).unwrap()).unwrap();

    // A clean record beside an explicit --db must not be the one
    // inspected: the state-root record still fails the paths stage.
    let foreign_db = install.root.join("elsewhere").join("x.db");
    std::fs::create_dir_all(foreign_db.parent().unwrap()).unwrap();
    let _ =
        load_or_create(&foreign_db.with_extension("config.json")).expect("decoy record publishes");
    let output = command(&install, &["check", "--db", foreign_db.to_str().unwrap()])
        .output()
        .expect("taisan runs");
    assert_eq!(output.status.code(), Some(3), "{output:?}");
    let env = envelope(&output);
    let stages = env["result"]["stages"].as_array().unwrap();
    let paths = stages
        .iter()
        .find(|stage| stage["stage"] == "paths")
        .expect("paths stage reported");
    assert!(
        paths["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .any(|diagnostic| diagnostic["code"] == "paths.cache_symlink"),
        "the state-root record, not the --db-side one, was inspected: {paths}"
    );

    let _ = std::fs::remove_dir_all(&install.root);
}

/// An unparseable config fails at stage 1 — later stages reported
/// `not_run` — with exit class 3 (config) and the diagnostic in the
/// per-stage report.
#[test]
fn check_on_unparseable_config_fails_at_the_config_stage() {
    let install = install("unparseable");
    std::fs::write(&install.config, "schema_version = 1\n[hosts.h1\n").unwrap();

    let output = command(&install, &["check"]).output().expect("taisan runs");
    assert_eq!(output.status.code(), Some(3), "{output:?}");
    let env = envelope(&output);
    assert_eq!(env["status"], "error");
    assert_eq!(env["reason"]["code"], "config");
    assert!(
        env["reason"]["message"]
            .as_str()
            .unwrap()
            .contains("check failed at config_parse"),
        "{env}"
    );
    let stages = env["result"]["stages"].as_array().unwrap();
    assert_eq!(stages[0]["stage"], "config_parse");
    assert_eq!(stages[0]["status"], "fail");
    assert_eq!(
        stages[0]["diagnostics"][0]["code"], "config.invalid_toml",
        "{env}"
    );
    for stage in stages.iter().skip(1) {
        assert_eq!(stage["status"], "not_run", "no later step ran: {stage}");
    }
    assert_eq!(env["result"]["success"], false);

    let _ = std::fs::remove_dir_all(&install.root);
}

/// `--probe` is opt-in and fails closed without a wired backend:
/// an installation binding no github host gets no probe backend, so
/// stage 8 fails `capability.unknown`, the operation log is empty, and
/// zero remote writes are recorded.
#[test]
fn check_probe_is_opt_in_and_fails_closed_without_a_backend() {
    let install = install("probe-flag");
    let output = run(&install, &init_args(&install));
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    // The scaffolded profile binds the github adapter — the only
    // adapter with a probe backend. Rebind the host to another adapter
    // id so this installation stands in for the no-backend case.
    let profile = std::fs::read_to_string(&install.config).unwrap();
    std::fs::write(
        &install.config,
        profile.replace("adapter = \"github\"", "adapter = \"test-sel\""),
    )
    .unwrap();

    // Plain check never runs the probe (stage 8 `not_run`, above).
    // With --probe, the requested stage fails closed — read-only, no
    // fabricated result, no operation performed.
    let output = command(&install, &["check", "--probe"])
        .output()
        .expect("taisan runs");
    assert_eq!(output.status.code(), Some(3), "{output:?}");
    let env = envelope(&output);
    assert_eq!(env["status"], "error");
    assert_eq!(env["reason"]["code"], "config");
    let stages = env["result"]["stages"].as_array().unwrap();
    assert_eq!(stages[7]["stage"], "probe_capabilities");
    assert_eq!(stages[7]["status"], "fail");
    assert_eq!(stages[7]["diagnostics"][0]["code"], "capability.unknown");
    for stage in stages.iter().take(7) {
        assert_eq!(stage["status"], "pass", "{stage}");
    }
    assert!(
        env["result"]["probe_operations"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(env["result"]["remote_writes"], 0);

    let _ = std::fs::remove_dir_all(&install.root);
}

/// `--probe` wires the github adapter's backend (#321): the probe
/// runs the declared reads under the bound role's credential slot, and
/// when the transport cannot answer — here a `gh` stub that fails
/// every call — the stage fails closed `capability.unknown`. The
/// operation log records the attempted reads; nothing is written.
#[test]
fn check_probe_wires_the_github_backend_and_fails_closed_when_the_transport_cannot_answer() {
    let install = install("probe-wired");
    stub_gh(&install);
    let output = run(&install, &init_args(&install));
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let output = command(&install, &["check", "--probe"])
        .output()
        .expect("taisan runs");
    assert_eq!(output.status.code(), Some(3), "{output:?}");
    let env = envelope(&output);
    assert_eq!(env["status"], "error");
    assert_eq!(env["reason"]["code"], "config");
    let stages = env["result"]["stages"].as_array().unwrap();
    assert_eq!(stages[7]["stage"], "probe_capabilities");
    assert_eq!(stages[7]["status"], "fail");
    assert_eq!(stages[7]["diagnostics"][0]["code"], "capability.unknown");
    for stage in stages.iter().take(7) {
        assert_eq!(stage["status"], "pass", "{stage}");
    }
    // The backend is wired: the bound role's identity and capability
    // reads were attempted and logged — every operation a read, never
    // a write. The failed identity read collects rather than stopping
    // the stage (#837): the capability read still runs on its own axis.
    let operations = env["result"]["probe_operations"].as_array().unwrap();
    assert_eq!(operations.len(), 2, "{operations:?}");
    assert_eq!(operations[0]["kind"], "read");
    assert_eq!(operations[0]["call"], "identity");
    assert_eq!(operations[0]["role"], "publication");
    assert_eq!(operations[1]["kind"], "read");
    assert_eq!(operations[1]["call"], "capabilities");
    assert_eq!(operations[1]["role"], "publication");
    assert_eq!(env["result"]["remote_writes"], 0);

    let _ = std::fs::remove_dir_all(&install.root);
}

/// `check` inspects the installation record beside the store file its
/// `store` stage validates — `<state_root>/store.config.json` — never
/// the `--db`-derived default in the ambient working directory: a
/// record there declaring a symlinked verification cache path fails
/// the paths stage `paths.cache_symlink` (#469 verdict).
#[test]
fn check_inspects_the_state_root_installation_record() {
    let install = install("record-path");
    let output = run(&install, &init_args(&install));
    assert!(
        output.status.success(),
        "init: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    // Readiness evidence (#837): seed the recorded --probe marker so
    // the run reaches the paths stage under test.
    seed_probe_evidence(&install.config);

    let record_path = install.state.join("store.config.json");
    std::fs::create_dir_all(&install.state).unwrap();
    let mut record = load_or_create(&record_path).expect("record publishes");
    let real = install.root.join("real-cache");
    std::fs::create_dir_all(&real).unwrap();
    let link = install.root.join("cache-link");
    std::os::unix::fs::symlink(&real, &link).unwrap();
    record.verification_cache_paths = vec![link.to_string_lossy().into_owned()];
    std::fs::write(&record_path, serde_json::to_string_pretty(&record).unwrap()).unwrap();

    let output = command(&install, &["check"]).output().expect("taisan runs");
    assert_eq!(output.status.code(), Some(3), "{output:?}");
    let env = envelope(&output);
    assert_eq!(env["status"], "error");
    assert_eq!(env["reason"]["code"], "config");
    let stages = env["result"]["stages"].as_array().unwrap();
    let paths = stages
        .iter()
        .find(|stage| stage["stage"] == "paths")
        .expect("paths stage reported");
    assert_eq!(paths["status"], "fail", "{paths}");
    assert!(
        paths["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .any(|diagnostic| diagnostic["code"] == "paths.cache_symlink"),
        "the declared symlink is named: {paths}"
    );

    let _ = std::fs::remove_dir_all(&install.root);
}

/// A present-but-foreign installation record is not "absent": `check`
/// treats an empty or malformed `store.config.json` as a config-class
/// failure and never passes with the declared verification boundary
/// uninspected — the same refusal `load_existing` documents.
#[test]
fn check_fails_closed_on_a_foreign_installation_record() {
    let install = install("record-foreign");
    let output = run(&install, &init_args(&install));
    assert!(
        output.status.success(),
        "init: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let record_path = install.state.join("store.config.json");
    std::fs::create_dir_all(&install.state).unwrap();
    for content in ["", "{ not json"] {
        std::fs::write(&record_path, content).unwrap();
        let output = command(&install, &["check"]).output().expect("taisan runs");
        assert_eq!(
            output.status.code(),
            Some(3),
            "foreign record {content:?}: {output:?}"
        );
        let env = envelope(&output);
        assert_eq!(env["status"], "error");
        assert_eq!(env["reason"]["code"], "config", "{env}");
    }

    // A record whose boundary keys violate the validated surface —
    // a relative cache path — fails at the same boundary rather than
    // reaching the paths stage uninspected.
    std::fs::remove_file(&record_path).unwrap();
    let mut record = load_or_create(&record_path).expect("record publishes");
    record.verification_cache_paths = vec!["relative/cache".into()];
    std::fs::write(&record_path, serde_json::to_string_pretty(&record).unwrap()).unwrap();
    let output = command(&install, &["check"]).output().expect("taisan runs");
    assert_eq!(output.status.code(), Some(3), "{output:?}");
    let env = envelope(&output);
    assert_eq!(env["status"], "error");
    assert_eq!(env["reason"]["code"], "config", "{env}");

    let _ = std::fs::remove_dir_all(&install.root);
}

/// `init` is non-destructive and never fabricates identity; malformed
/// flag shapes are usage errors (exit 2).
#[test]
fn init_refuses_existing_configs_and_fabrication_and_bad_shapes() {
    let guarded = install("init-guard");
    let output = run(&guarded, &init_args(&guarded));
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let first = std::fs::read(&guarded.config).unwrap();

    // Re-run over an existing config: refused, operator-set fields and
    // the file bytes untouched.
    let output = run(&guarded, &init_args(&guarded));
    assert_eq!(output.status.code(), Some(3), "{output:?}");
    let env = envelope(&output);
    assert_eq!(env["status"], "error");
    assert!(
        env["reason"]["message"]
            .as_str()
            .unwrap()
            .contains("config.exists"),
        "{env}"
    );
    assert_eq!(std::fs::read(&guarded.config).unwrap(), first);

    // A well-formed role with no observed identity: refused at config
    // class, nothing published.
    let unobserved = install("init-no-observe");
    let output = command(
        &unobserved,
        &[
            "init",
            "--endpoint",
            "https://***.github.com",
            "--repo",
            "acme/tool:publication",
            "--role",
            "publication:taisan-publisher:env:TAISAN_TEST_TOKEN",
        ],
    )
    .output()
    .expect("taisan runs");
    assert_eq!(output.status.code(), Some(3), "{output:?}");
    let env = envelope(&output);
    assert!(
        env["reason"]["message"]
            .as_str()
            .unwrap()
            .contains("never fabricates"),
        "{env}"
    );
    assert!(!unobserved.config.exists(), "no partial config published");

    // Malformed flag shapes are usage errors.
    for args in [
        vec![
            "init",
            "--endpoint",
            "https://***.github.com",
            "--role",
            "publication",
        ],
        vec![
            "init",
            "--endpoint",
            "https://***.github.com",
            "--repo",
            "0123456789",
        ],
        vec![
            "init",
            "--endpoint",
            "https://***.github.com",
            "--repo",
            "acme/tool:publication",
            "--observe",
            "publication:login-without-context",
        ],
    ] {
        let output = command(&unobserved, &args).output().expect("taisan runs");
        assert_eq!(output.status.code(), Some(2), "{args:?}: {output:?}");
        let env = envelope(&output);
        assert_eq!(env["status"], "error");
        assert_eq!(env["reason"]["code"], "usage");
        assert!(!unobserved.config.exists());
    }

    // A relative config override is refused — the ambient working
    // directory is never consulted (flag → env → XDG precedence).
    let output = command(&guarded, &["check", "--config", "relative.toml"])
        .output()
        .expect("taisan runs");
    assert_eq!(output.status.code(), Some(3), "{output:?}");
    let env = envelope(&output);
    assert_eq!(env["status"], "error");
    assert_eq!(env["reason"]["code"], "config");
    assert!(
        env["reason"]["message"]
            .as_str()
            .unwrap()
            .contains("absolute"),
        "{env}"
    );

    let _ = std::fs::remove_dir_all(&guarded.root);
    let _ = std::fs::remove_dir_all(&unobserved.root);
}

/// A path-bearing host instance — a GitHub Enterprise endpoint like
/// `https://ghe.example/api/v3`, a spelling `canonical_host_instance`
/// explicitly supports — is expressible in `--observe`: the declared
/// endpoint and repository set disambiguate the host/repo separator
/// that a first-`/` split would mis-assign.
#[test]
fn observe_accepts_a_path_bearing_host_instance() {
    let ghe = install("ghe-path");
    let output = run(
        &ghe,
        &[
            "init".into(),
            "--endpoint".into(),
            "https://ghe.example/api/v3".into(),
            "--repo".into(),
            "acme/tool:publication".into(),
            "--role".into(),
            "publication:taisan-publisher:env:TAISAN_TEST_TOKEN".into(),
            "--observe".into(),
            "publication:taisan-publisher@https://ghe.example/api/v3/acme/tool".into(),
            "--egress".into(),
            "crates.io".into(),
        ],
    );
    assert!(
        output.status.success(),
        "init accepts the path-bearing observation: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let profile = std::fs::read_to_string(&ghe.config).unwrap();
    assert!(
        profile.contains("repository = \"acme/tool\""),
        "the observed repository is the slug, not the mis-split path tail: {profile}"
    );
    assert!(
        profile.contains("host_instance = \"ghe.example\""),
        "the host instance persists in canonical form: {profile}"
    );

    // An undeclared repository under the same path-bearing endpoint is
    // still refused — the disambiguation never widens acceptance.
    let refused = install("ghe-path-refused");
    let output = run(
        &refused,
        &[
            "init".into(),
            "--endpoint".into(),
            "https://ghe.example/api/v3".into(),
            "--repo".into(),
            "acme/tool:publication".into(),
            "--role".into(),
            "publication:taisan-publisher:env:TAISAN_TEST_TOKEN".into(),
            "--observe".into(),
            "publication:taisan-publisher@https://ghe.example/api/v3/ghost/tool".into(),
        ],
    );
    assert_eq!(output.status.code(), Some(3), "{output:?}");
    let env = envelope(&output);
    assert!(
        env["reason"]["message"]
            .as_str()
            .unwrap()
            .contains("not declared"),
        "{env}"
    );
    assert!(!refused.config.exists(), "nothing published");

    let _ = std::fs::remove_dir_all(&ghe.root);
    let _ = std::fs::remove_dir_all(&refused.root);
}

/// #468: a github-backend installation binds the `owner/name` slug —
/// `init` refuses a numeric repository id, and `check` fails a
/// profile carrying one with the typed `identity.repository_id_form`
/// diagnostic.
#[test]
fn github_repository_id_is_the_owner_name_slug() {
    let install = install("github-slug");

    // init refuses a numeric repository id — it never emits the form
    // the backend cannot address.
    let output = command(
        &install,
        &[
            "init",
            "--endpoint",
            "https://***.github.com",
            "--repo",
            "0123456789:publication",
            "--role",
            "publication:taisan-publisher:env:TAISAN_TEST_TOKEN",
            "--observe",
            "publication:taisan-publisher@https://***.github.com/0123456789",
        ],
    )
    .output()
    .expect("taisan runs");
    assert_eq!(output.status.code(), Some(3), "{output:?}");
    let env = envelope(&output);
    assert_eq!(env["status"], "error");
    assert!(
        env["reason"]["message"]
            .as_str()
            .unwrap()
            .contains("owner/name"),
        "{env}"
    );
    assert!(!install.config.exists(), "nothing published");

    // A profile carrying the numeric id — hand-written, or scaffolded
    // before this rule — fails check at the identity stage.
    std::fs::write(
        &install.config,
        r#"schema_version = 1

[hosts.h1]
adapter = "github"
endpoint = "https://***.github.com"
contract_version = 1

[[hosts.h1.repositories]]
id = "0123456789"
use = "publication"

[roles.publication]
host = "h1"
actor = "taisan-publisher"
credential_ref = "env:TAISAN_TEST_TOKEN"

[identity_evidence.publication]
login = "taisan-publisher"
host_instance = "https://***.github.com"
repository = "0123456789"
observed_unix_seconds = 1763000000
"#,
    )
    .unwrap();
    let output = command(&install, &["check"]).output().expect("taisan runs");
    assert_eq!(output.status.code(), Some(3), "{output:?}");
    let env = envelope(&output);
    let stages = env["result"]["stages"].as_array().unwrap();
    let identity = stages
        .iter()
        .find(|stage| stage["stage"] == "identity_tuples")
        .expect("identity stage reported");
    assert_eq!(identity["status"], "fail", "{identity}");
    assert!(
        identity["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .any(|diagnostic| diagnostic["code"] == "identity.repository_id_form"),
        "the non-slug id is named: {identity}"
    );

    let _ = std::fs::remove_dir_all(&install.root);
}
