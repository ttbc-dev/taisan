//! Fixture worker: a real process the contract tests spawn. Behavior is
//! driven by argv so tests can model every writer shape the supervisor
//! must handle. The managed workspace is the process's cwd.
// Unreaped children are the point of this binary: `zombie`, `setsid-escape`,
// and `orphan-writer` deliberately never wait on their spawned children.
#![allow(clippy::zombie_processes)]

use std::io::Write;
use std::os::unix::process::CommandExt;
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::time::Duration;

const USAGE: &str = "usage: workloop-fixture-worker <mode> [--interval-ms <n>] \
    [--file <name>] [--runtime-version <v>] [--adapter-version <v>] \
    [--wire v1|v2] [--decl-file <path>] [--request <path>] [--out <dir>]\nmodes: \
    clean-exit | exit-no-artifact | hang | setsid-escape | orphan-writer | \
    zombie | path-reopen | makedirs-writer | describe | run | env-report\ninternal: \
    escaped-writer | exit-now";

struct Args {
    mode: String,
    /// The protocol subcommand a trailing positional selects:
    /// `describe` prints the declaration, `run` executes the v2
    /// `--request/--out` transport. `None` runs the base mode directly.
    subcommand: Option<String>,
    interval: Duration,
    file: String,
    runtime_version: Option<String>,
    adapter_version: Option<String>,
    wire_v2: bool,
    decl_file: Option<String>,
    request: Option<String>,
    out: Option<String>,
    /// Test-only report shaping for the v2 `run` transport: the worker
    /// status/reason to emit, or a supervisor-classification scenario
    /// (`skip`, `malformed`, `oversize`, `symlink`, `unreadable`,
    /// `wrong_identity`).
    /// `None` emits the default success report. Declaration probes
    /// ignore it — it never changes the declared surface.
    report_mode: Option<String>,
    /// Test-only runtime.log size pad for truncation scenarios.
    log_bytes: Option<u64>,
    /// Test-only: commit the workspace's dirty state on the managed
    /// branch before writing the report, so `claimed_head` can name
    /// the produced commit. v2 `run` transport only.
    git_commit: bool,
    /// Test-only `claimed_head` value: a git revision resolved in the
    /// workspace at report time (`HEAD` names the commit
    /// `--git-commit` just made), or a literal string claim.
    claim_head: Option<String>,
    /// Test-only verbatim `findings[]`/`invariant_items[]` arrays for
    /// the v2 report — JSON array text injected member-for-member so
    /// tests shape claims (valid, malformed, coverage-breaking)
    /// without re-deriving the envelope digest. The `-file` variants
    /// read the array from a path at report time, so a test can change
    /// claims between sequential Invocations under one argv.
    findings: Option<serde_json::Value>,
    invariant_items: Option<serde_json::Value>,
    findings_file: Option<String>,
    invariant_items_file: Option<String>,
}

fn parse() -> Args {
    let mut positionals: Vec<String> = Vec::new();
    let mut interval = Duration::from_millis(100);
    let mut file = "artifact.json".to_string();
    let mut runtime_version = None;
    let mut adapter_version = None;
    let mut wire_v2 = false;
    let mut decl_file = None;
    let mut request = None;
    let mut out = None;
    let mut report_mode = None;
    let mut log_bytes = None;
    let mut git_commit = false;
    let mut claim_head = None;
    let mut findings = None;
    let mut invariant_items = None;
    let mut findings_file = None;
    let mut invariant_items_file = None;
    let mut it = std::env::args().skip(1);
    while let Some(a) = it.next() {
        match a.as_str() {
            "--interval-ms" => {
                interval =
                    Duration::from_millis(it.next().and_then(|v| v.parse().ok()).unwrap_or(100));
            }
            "--file" => {
                if let Some(v) = it.next() {
                    file = v;
                }
            }
            // Declaration-only values used by the effect-free `describe`
            // operation. They never change the writing mode.
            "--runtime-version" => runtime_version = it.next(),
            "--adapter-version" => adapter_version = it.next(),
            "--wire" => wire_v2 = it.next().as_deref() == Some("v2"),
            "--decl-file" => decl_file = it.next(),
            "--request" => request = it.next(),
            "--out" => out = it.next(),
            "--report-mode" => report_mode = it.next(),
            "--log-bytes" => {
                log_bytes = it.next().and_then(|v| v.parse().ok());
            }
            "--git-commit" => git_commit = true,
            "--claim-head" => claim_head = it.next(),
            "--findings" => findings = Some(member_array(it.next(), "--findings")),
            "--invariant-items" => {
                invariant_items = Some(member_array(it.next(), "--invariant-items"));
            }
            "--findings-file" => findings_file = it.next(),
            "--invariant-items-file" => invariant_items_file = it.next(),
            other => positionals.push(other.to_string()),
        }
    }
    // A trailing `describe`/`run` positional is the protocol
    // subcommand; the first positional stays the base mode. A single
    // positional is the mode itself, exactly as before.
    let (mode, subcommand) = match positionals.as_slice() {
        [] => (String::new(), None),
        [single] => (single.clone(), None),
        [first, .., last] if last == "describe" || last == "run" => {
            (first.clone(), Some(last.clone()))
        }
        _ => (positionals.last().cloned().unwrap_or_default(), None),
    };
    if mode.is_empty() {
        eprintln!("{USAGE}");
        std::process::exit(2);
    }
    Args {
        mode,
        subcommand,
        interval,
        file,
        runtime_version,
        adapter_version,
        wire_v2,
        decl_file,
        request,
        out,
        report_mode,
        log_bytes,
        git_commit,
        claim_head,
        findings,
        invariant_items,
        findings_file,
        invariant_items_file,
    }
}

/// A `--findings`/`--invariant-items` value must be a JSON array —
/// anything else is a test-authoring error, refused before launch.
fn member_array(raw: Option<String>, flag: &str) -> serde_json::Value {
    let text = raw.unwrap_or_else(|| {
        eprintln!("{flag} requires a JSON array argument");
        std::process::exit(2);
    });
    member_array_text(&text, flag)
}

fn member_array_text(text: &str, flag: &str) -> serde_json::Value {
    let value: serde_json::Value = serde_json::from_str(text).unwrap_or_else(|e| {
        eprintln!("{flag} is not valid JSON: {e}");
        std::process::exit(2);
    });
    if !value.is_array() {
        eprintln!("{flag} must be a JSON array");
        std::process::exit(2);
    }
    value
}

/// Resolve one member-claim array: the `-file` variant reads at report
/// time (so sequential Invocations under one argv can carry different
/// claims); the inline variant was already parsed at launch.
fn member_claims(
    inline: &Option<serde_json::Value>,
    file: &Option<String>,
    flag: &str,
) -> Option<serde_json::Value> {
    if let Some(path) = file {
        let text = std::fs::read_to_string(path).unwrap_or_else(|e| {
            eprintln!("{flag} file {path}: {e}");
            std::process::exit(1);
        });
        return Some(member_array_text(&text, flag));
    }
    inline.clone()
}

fn workspace() -> PathBuf {
    std::env::current_dir().expect("fixture worker has a cwd")
}

/// `--file` names a path inside the managed workspace only. An
/// absolute path or a `..` traversal is a denied host write; `.`
/// components normalize away so the declared path compares verbatim
/// against git's normalized tree paths.
fn declared_file(arg: &str) -> Result<String, ()> {
    let path = Path::new(arg);
    if path.is_absolute() {
        return Err(());
    }
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(part) => normalized.push(part),
            Component::CurDir => {}
            _ => return Err(()),
        }
    }
    let normalized = normalized.to_str().ok_or(())?.to_string();
    if normalized.is_empty() {
        return Err(());
    }
    Ok(normalized)
}

fn write_artifact(path: &Path, body: &str) {
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    write_no_follow(path, body.as_bytes()).expect("write artifact");
}

fn self_exe() -> String {
    std::env::current_exe()
        .expect("current exe")
        .to_string_lossy()
        .into_owned()
}

/// The effect-free `describe` operation. `--decl-file` prints a
/// caller-supplied declaration verbatim (drift and malformed-body
/// tests); `--wire v2` selects the `taisan.worker.declaration/1`
/// envelope; the default stays the legacy shape.
fn declare(args: &Args) {
    if let Some(path) = &args.decl_file {
        let bytes = std::fs::read(path).expect("read declaration file");
        print!("{}", String::from_utf8_lossy(&bytes));
        return;
    }
    if args.wire_v2 {
        println!(
            "{}",
            serde_json::json!({
                "format_version": "taisan.worker.declaration/1",
                "adapter": "workloop-fixture-worker",
                "adapter_version": args.adapter_version.as_deref().unwrap_or("1.0.0"),
                "runtime": {
                    "product": "fixture-runtime",
                    "version": args.runtime_version.as_deref().unwrap_or("fixture-1.0.0"),
                },
                "protocol_versions": [
                    "taisan.worker.request/2",
                    "taisan.worker.report/2",
                ],
                "roles": ["coding", "fix", "invariant_check", "review"],
                "capabilities": [
                    "workspace_write",
                    "workspace_read_only",
                    "artifact_json",
                    "process_control",
                    "invariant_set_proof_items",
                ],
                "resume": "unsupported",
                "checkpoints": "workspace_commits",
                "runtime_artifact_store": null,
                "local_retries": "runtime_internal",
            })
        );
        return;
    }
    println!(
        "{}",
        serde_json::json!({
            "adapter": "workloop-fixture-worker",
            "adapter_version": args.adapter_version.as_deref().unwrap_or("1.0.0"),
            "runtime_version": args.runtime_version.as_deref().unwrap_or("fixture-1.0.0"),
            "protocol_versions": ["taisan.worker/1"],
            "roles": ["coding", "fix", "invariant_check", "review"],
            "capabilities": ["workspace_write", "artifact_json", "process_control"],
        })
    );
}

/// Resolve `rev` inside the workspace to a commit id — `HEAD`,
/// `HEAD^`, a branch, or an already-literal sha all normalize to the
/// object id git reports. `None` outside a repository or for a rev
/// git cannot resolve.
fn git_rev_parse(ws: &Path, rev: &str) -> Option<String> {
    let out = Command::new("git")
        .arg("-C")
        .arg(ws)
        .args(["rev-parse", "--verify", rev])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
    (!s.is_empty()).then_some(s)
}

/// Stage everything and commit on the managed branch — the produced
/// commit a real Worker leaves for handoff. A no-op outside a git
/// worktree; inside one a failed add/commit is a worker-side failure.
/// `remote` selects the remote-custody manifest gate below.
fn git_commit_produced(ws: &Path, remote: bool, slot_before: SlotCustody) {
    let is_repo = Command::new("git")
        .arg("-C")
        .arg(ws)
        .args(["rev-parse", "--git-dir"])
        .output()
        .is_ok_and(|out| out.status.success());
    if !is_repo {
        return;
    }
    let run = |argv: &[&str]| -> bool {
        let status = Command::new("git")
            .arg("-C")
            .arg(ws)
            .args(argv)
            .status()
            .unwrap_or_else(|e| {
                eprintln!("git {argv:?} failed to spawn: {e}");
                std::process::exit(1);
            });
        status.success()
    };
    // Locally the manifest is written after the commit on purpose, so
    // the produced revision must never carry — or touch — the slot.
    // A tracked `artifact.json` is repository content the shim never
    // rewrites (WC-ART-03): "tracked" means present in HEAD — the
    // committed tree is the repository content — so it is restored to
    // its committed bytes and a staged deletion or a stale overwrite
    // never reaches the commit. An untracked leftover (file or
    // symlink; a directory is user content) is swept outright.
    // Remote custody keeps the slot for the strip gate below.
    if !remote {
        let tracked = Command::new("git")
            .arg("-C")
            .arg(ws)
            .args(["cat-file", "-e", "HEAD:artifact.json"])
            .output()
            .is_ok_and(|o| o.status.success());
        if tracked {
            if !run(&[
                "restore",
                "--source=HEAD",
                "--worktree",
                "--",
                "artifact.json",
            ]) {
                eprintln!("failed to restore the tracked manifest slot before commit");
            }
        } else {
            let slot = ws.join("artifact.json");
            let lingering = std::fs::symlink_metadata(&slot)
                .map(|m| !m.is_dir())
                .unwrap_or(false);
            if lingering && std::fs::remove_file(&slot).is_err() {
                eprintln!("failed to sweep a stale manifest slot before commit");
            }
        }
    }
    if !run(&["add", "-A"]) {
        eprintln!("git add -A failed");
        std::process::exit(1);
    }
    // Under remote custody the produced commit never carries the
    // manifest slot: the bound manifest rides the collection channel
    // (`out/artifact.json`), so a staged slot that is untracked at
    // HEAD — the fixture's own manifest write or a runtime leftover —
    // or whose pre-run HEAD blob is manifest-shaped — predecessor
    // debris or the re-staged bytes of a `git rm` — is dropped from
    // the index. The strip decision keys on the pre-run custody
    // state, never the workspace file, the index, or post-run HEAD:
    // the runtime controls all three, and a gate keyed on them would
    // let it reclassify tracked repository content as debris — by
    // staging the overwrite, or by committing it — and have the
    // sweep launder the overwrite into a silent `D`. A slot that
    // started as repository content is never stripped and stays; the
    // `Unfulfillable` collision verdict applies unchanged.
    // `.gitignore` decides repository content, never evidence — a
    // staged slot is dropped either way.
    if remote {
        let slot_staged = run(&["ls-files", "--error-unmatch", "--", "artifact.json"]);
        if slot_staged
            && !matches!(slot_before, SlotCustody::Content)
            && !run(&[
                "rm",
                "-qf",
                "--cached",
                "--ignore-unmatch",
                "--",
                "artifact.json",
            ])
        {
            eprintln!("git rm of the manifest slot failed — produced state may carry it");
        }
    }
    if !run(&[
        "-c",
        "user.email=fixture@localhost",
        "-c",
        "user.name=fixture-worker",
        "commit",
        "--allow-empty",
        "-m",
        "worker produced",
    ]) {
        eprintln!("git commit failed");
        std::process::exit(1);
    }
}

/// The v2 `run --request <path> --out <dir>` transport: read the
/// immutable request file, apply the base mode's workspace behavior
/// (plus the optional produced commit), then write
/// `report.json`/`runtime.log` into the Invocation-owned out dir —
/// the report is written after the workspace effect so
/// `--claim-head HEAD` names the commit the Worker just made. An
/// unreadable or non-JSON request is a worker-side failure — exit
/// non-zero, never a silent pass.
fn run_request(args: &Args, ws: &Path) {
    // The hang behavior waits without a bound; arm the parent-death
    // watchdog before touching the request so a launcher that dies while
    // the request is read or the report is written is still observed.
    if args.mode == "hang" {
        workloop_orphan_guard::exit_when_orphaned(workloop_orphan_guard::Guardian::Parent);
    }
    let request_path = args.request.clone().unwrap_or_else(|| {
        eprintln!("run requires --request");
        std::process::exit(2);
    });
    let out_dir = args.out.clone().unwrap_or_else(|| {
        eprintln!("run requires --out");
        std::process::exit(2);
    });
    let request_bytes = std::fs::read(&request_path).unwrap_or_else(|e| {
        eprintln!("cannot read request {request_path}: {e}");
        std::process::exit(1);
    });
    let request: serde_json::Value = serde_json::from_slice(&request_bytes).unwrap_or_else(|e| {
        eprintln!("request is not JSON: {e}");
        std::process::exit(1);
    });
    let out = PathBuf::from(&out_dir);
    std::fs::create_dir_all(&out).expect("create out dir");
    // The base mode's workspace behavior applies first: `clean-exit`
    // produces the manifest, `exit-no-artifact` does not, `hang`
    // leaves the tree untouched and keeps the process alive — its
    // report is still written below before the loop, exactly as the
    // stop-path tests require. A read-only grant (review, invariant
    // check) produces no workspace writes at all — the report is the
    // only output.
    let read_only = request
        .pointer("/workspace/read_only")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let behavior = if args.mode == "run" {
        "clean-exit"
    } else {
        args.mode.as_str()
    };
    match behavior {
        "clean-exit" | "exit-no-artifact" | "hang" => {}
        other => {
            eprintln!("unknown run behavior {other}\n{USAGE}");
            std::process::exit(2);
        }
    }
    let remote = remote_invocation();
    let producing = behavior == "clean-exit" && !read_only;
    let manifest_file = declared_file(&args.file);
    // Refuse a declared-file shape the producing branch cannot honor
    // before any workspace write — under remote custody the reserved
    // `artifact.json` slot is the only one collection binds. Other run
    // modes validate nothing, matching the contract worker.
    if producing {
        let file = manifest_file.as_ref().unwrap_or_else(|_| {
            eprintln!("--file {}: must stay inside the workspace", args.file);
            std::process::exit(2);
        });
        if remote && Path::new(file) != Path::new("artifact.json") {
            eprintln!("--file {file}: remote custody binds the reserved artifact.json slot");
            std::process::exit(2);
        }
    }
    // The slot's custody classification is fixed before the fixture
    // touches the workspace: the runtime (and the post-run sweep) can
    // move HEAD, the index, and the workspace file, so only the
    // pre-run HEAD tree is the repository's own word. The strip gate
    // always reads the reserved `artifact.json` slot; the manifest
    // write gate reads the file it actually writes.
    let reserved_slot_before = slot_custody_at_head(ws, "artifact.json");
    let manifest_slot_before = match &manifest_file {
        Ok(file) if file == "artifact.json" => reserved_slot_before,
        Ok(file) => slot_custody_at_head(ws, file),
        Err(()) => reserved_slot_before,
    };
    // A producing run leaves real workspace content — `produced.txt`
    // bound to this invocation — so the produced commit carries a
    // delta beyond the artifact manifest itself (the same shape the
    // reference shim writes).
    if behavior == "clean-exit" && !read_only {
        let request_id = request
            .get("request_id")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown");
        let invocation_id = request
            .get("invocation_id")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown");
        std::fs::write(
            ws.join("produced.txt"),
            format!("produced by {request_id}/{invocation_id}\n"),
        )
        .expect("write produced.txt");
    }
    // Under remote custody the bound manifest is declared output —
    // the produced head is measured after the sweep commit, so it is
    // written before the commit sweeps (and strips) the tree, and the
    // produced commit is always made: the endpoint's `worker_argv`
    // carries no `--git-commit` flag, the custody contract itself
    // requires it. Locally the ordering is unchanged: the manifest
    // lands after the commit so a `git add -A` can never capture it
    // into the produced revision. The write honors the same gate the
    // reference shim applies: a slot the pre-run HEAD tree holds as
    // anything but manifest-shaped debris is repository content and
    // is never rewritten — overwriting it would only let the strip
    // gate stage a `D` of tracked content; the preserved file keeps
    // the `Unfulfillable` collision verdict. Remote custody binds the
    // reserved `artifact.json` slot on the collection side — a
    // different declared file could never satisfy the descriptor and
    // would strand orchestrator evidence in the produced commit, so
    // it is refused outright in the producing branch.
    if remote && producing {
        let file = manifest_file.as_ref().expect("producing file validated");
        let slot = ws.join(file);
        if !matches!(manifest_slot_before, SlotCustody::Content) {
            write_artifact(&slot, &bound_manifest(&request));
        }
    }
    if (args.git_commit || remote) && !read_only {
        git_commit_produced(ws, remote, reserved_slot_before);
    }
    if !remote && producing {
        let file = manifest_file.as_ref().expect("producing file validated");
        let slot = ws.join(file);
        if !matches!(manifest_slot_before, SlotCustody::Content) {
            write_artifact(&slot, &bound_manifest(&request));
        }
    }
    let log_path = out.join("runtime.log");
    let mut log_content = format!("fixture worker run {request_path}\n");
    if let Some(target) = args.log_bytes {
        let pad = target.saturating_sub(log_content.len() as u64) as usize;
        log_content.push_str(&"x".repeat(pad));
    }
    std::fs::write(&log_path, &log_content).expect("write runtime.log");
    let log_bytes = std::fs::metadata(&log_path).map(|m| m.len()).unwrap_or(0);
    let log_digest = workloop_core::domain::sha256_hex(
        "worker-runtime-log-v1",
        &std::fs::read(&log_path).unwrap_or_default(),
    );
    let report_path = out.join("report.json");
    match args.report_mode.as_deref().unwrap_or("success") {
        // No report at all — the supervisor's `absent` class.
        "skip" => {}
        // Bytes that are not the envelope — `invalid(report.malformed)`.
        "malformed" => {
            std::fs::write(&report_path, b"{not json").expect("write malformed report");
        }
        // A link where the contract wants a regular file — the
        // supervisor must classify `invalid(report.unsafe_path)`
        // without ever following it.
        "symlink" => {
            let _ = std::fs::remove_file(&report_path);
            std::os::unix::fs::symlink(&request_path, &report_path).expect("symlink report.json");
        }
        // A regular file no reader may open — the supervisor must
        // classify `invalid(report.unreadable)` and still finish the
        // Invocation rather than wedging on the read error.
        "unreadable" => {
            std::fs::write(&report_path, b"{}").expect("write unreadable report");
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&report_path, std::fs::Permissions::from_mode(0o000))
                .expect("chmod 000 report.json");
        }
        mode => {
            // The report echoes the exact request binding;
            // `report_digest` covers the canonical body minus the
            // member, computed with the same helpers the supervisor's
            // classifier uses.
            let (status, reason_code) = match mode
                .strip_prefix("failed:")
                .map(|code| ("failed", code))
                .or_else(|| mode.strip_prefix("refused:").map(|code| ("refused", code)))
            {
                // `<status>:<code>` names the exact closed reason —
                // the wire shape a real worker's typed refusal or
                // failure takes.
                Some(pair) => pair,
                None => match mode {
                    "negative" => ("negative", "checks_failed"),
                    "findings" => ("negative", "findings_reported"),
                    "violated" => ("negative", "invariant_violated"),
                    // #660: the completed-but-unproven verdict — a
                    // full-coverage assessment whose unproven items
                    // settle the lane, never a positive claim.
                    "inconclusive" => ("inconclusive", "completed"),
                    "unavailable" => ("unavailable", "missing_required_input"),
                    "refused" => ("refused", "provider_refused"),
                    "limit_reached" => ("limit_reached", "deadline_reached"),
                    "failed" => ("failed", "internal_error"),
                    "oversize" => ("success", "completed"),
                    "wrong_identity" => ("success", "completed"),
                    _ => ("success", "completed"),
                },
            };
            // `claimed_head` resolves at report time — after the
            // optional produced commit — so `HEAD` names exactly what
            // handoff will export. An unresolvable revision stays a
            // literal claim, which is how disagreement scenarios are
            // spelled.
            let claimed_head = args
                .claim_head
                .as_deref()
                .map(|claim| git_rev_parse(ws, claim).unwrap_or_else(|| claim.to_string()));
            let mut report = serde_json::json!({
                "format_version": "taisan.worker.report/2",
                "request_id": request.get("request_id").cloned().unwrap_or(serde_json::Value::Null),
                "invocation_id": request.get("invocation_id").cloned().unwrap_or(serde_json::Value::Null),
                "request_digest": request.get("request_digest").cloned().unwrap_or(serde_json::Value::Null),
                "role": request.get("role").cloned().unwrap_or(serde_json::Value::Null),
                "status": status,
                "reason": {"code": reason_code},
                "claimed_head": claimed_head,
                "claimed_checks": [],
                "findings": member_claims(&args.findings, &args.findings_file, "--findings")
                    .unwrap_or_else(|| serde_json::json!([])),
                "invariant_items": member_claims(
                    &args.invariant_items,
                    &args.invariant_items_file,
                    "--invariant-items",
                )
                .unwrap_or_else(|| serde_json::json!([])),
                "continuation": {"workspace_commit": null, "report_refs": []},
                "runtime_usage": {
                    "turns": 1,
                    "elapsed_ms": 1,
                    "runtime_product": "fixture-runtime",
                },
                "log": {
                    "path": "runtime.log",
                    "bytes": log_bytes,
                    "truncated": false,
                    "digest": log_digest,
                },
            });
            if mode == "wrong_identity" {
                report["invocation_id"] = serde_json::Value::String("inv-not-this-one".to_string());
            }
            if mode == "oversize" {
                // Pad past the request's own `max_report_bytes` — the
                // supervisor must classify `invalid(report.oversize)`
                // before parsing.
                let bound = request
                    .pointer("/budget/max_report_bytes")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(1 << 20);
                report["findings"] = serde_json::json!([
                    {"pad": "x".repeat((bound as usize).min(64 << 20))}
                ]);
            }
            let digest = workloop_core::worker_v2::report_v2_digest(
                &workloop_core::worker_v2::report_canonical_body(&report),
            );
            report["report_digest"] = serde_json::Value::String(digest);
            std::fs::write(&report_path, workloop_core::domain::canonical_json(&report))
                .expect("write report.json");
        }
    }
    // A producing remote run closes with the custody manifest —
    // `report.json` and `handoff.json` are both on disk before the
    // process exits or (for `hang`) parks.
    if remote && !read_only {
        write_remote_handoff(&request, &out, ws);
    }
    // `hang` is the only behavior left: the report is already on disk
    // — the stop paths collect it after the proven stop.
    if behavior == "hang" {
        loop {
            std::thread::sleep(Duration::from_secs(3600));
        }
    }
}

/// Whether this run is under managed custody: the remote endpoint
/// marks every Worker it launches with `TAISAN_REMOTE_INVOCATION=1`,
/// and the local supervisor marks every contained launch the same
/// way; only then does the custody contract apply — declared outputs
/// live in the produced commit, the reserved manifest slot rides
/// `out/artifact.json`, and `out/handoff.json` names it
/// (`docs/handoff-manifest-custody.md`). An uncontained local launch
/// never sees the marker.
fn remote_invocation() -> bool {
    std::env::var_os("TAISAN_REMOTE_INVOCATION").is_some()
}

/// The mode of the committed `HEAD:name` tree entry, if the entry
/// exists — the committed tree, not object resolution and not the
/// index, says whether the slot is repository content. `ls-tree`
/// answers for every entry type: a gitlink's recorded commit need
/// not be fetched, where `cat-file -e` would misreport an unfetched
/// submodule as "absent". The reported path is compared verbatim so
/// a pathspec metacharacter in `name` cannot match a different entry.
fn head_entry_mode(ws: &Path, name: &str) -> Option<String> {
    Command::new("git")
        .arg("-C")
        .arg(ws)
        .args(["ls-tree", "HEAD", "--", name])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .and_then(|o| {
            String::from_utf8_lossy(&o.stdout).lines().find_map(|line| {
                let (meta, path) = line.split_once('\t')?;
                let mode = meta.split_whitespace().next()?;
                (path == name).then(|| mode.to_owned())
            })
        })
}

/// Whether `HEAD` carries `name` at all — "tracked" for custody
/// purposes means present in the committed tree: the committed entry
/// is the repository content the runtime cannot rewrite. A merely
/// staged (index-only) entry is runtime state, never repository
/// content.
fn head_tracks(ws: &Path, name: &str) -> bool {
    head_entry_mode(ws, name).is_some()
}

/// Whether the committed `HEAD:name` entry is a regular-file blob —
/// the debris probe's type half. A committed symlink (mode `120000`)
/// stores its link-target text as the blob body, which `cat-file
/// blob` would return verbatim — a target that happens to be
/// manifest-shaped JSON must never classify the symlink as debris.
fn head_regular_blob(ws: &Path, name: &str) -> bool {
    head_entry_mode(ws, name).is_some_and(|mode| mode == "100644" || mode == "100755")
}

/// Whether the committed `HEAD:name` blob is manifest-shaped — the
/// debris probe's committed-tree half, applied to `git cat-file`
/// output under the same 8192-byte bound the workspace probe used.
/// The bound gates the read itself: a blob over the bound, an absent
/// slot, or a non-regular entry (symlink, gitlink, tree) is never
/// manifest-shaped.
fn head_manifest_shaped(ws: &Path, name: &str) -> bool {
    let spec = format!("HEAD:{name}");
    let cat = |args: &[&str]| -> Option<Vec<u8>> {
        Command::new("git")
            .arg("-C")
            .arg(ws)
            .args(args)
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| o.stdout)
    };
    let bounded = cat(&["cat-file", "-s", &spec])
        .and_then(|out| String::from_utf8_lossy(&out).trim().parse::<u64>().ok())
        .is_some_and(|size| size <= 8192);
    bounded
        && head_regular_blob(ws, name)
        && cat(&["cat-file", "blob", &spec])
            .and_then(|bytes| {
                serde_json::from_slice::<serde_json::Value>(&bytes)
                    .ok()
                    .and_then(|v| v["format_version"].as_str().map(str::to_owned))
            })
            .as_deref()
            == Some("taisan.worker.artifact/1")
}

/// The reserved slot's custody classification, captured from the
/// HEAD tree *before the fixture touches the workspace* and threaded
/// through the post-run gates. The workspace file, the index, and
/// post-run HEAD are all runtime-writable: a gate that re-reads any
/// of them lets an untrusted runtime reclassify tracked repository
/// content as manifest debris — by staging the overwrite, or by
/// committing it — and have the fixture overwrite the slot and the
/// produced sweep launder the overwrite into a silent `D` of tracked
/// content.
#[derive(Clone, Copy)]
enum SlotCustody {
    /// HEAD carries no entry: the slot is free evidence space.
    Absent,
    /// HEAD carries a manifest-shaped regular-file entry: superseded
    /// shim evidence the write supersedes and the sweep drops.
    Debris,
    /// HEAD carries any other entry: repository content the fixture
    /// never rewrites and the sweep never strips.
    Content,
}

/// Classify the slot from the HEAD tree as it stands now. Called
/// before the fixture touches the workspace. Only remote custody may
/// treat a committed manifest-shaped entry as superseded debris — a
/// local launch commits no manifest, so a tracked slot there is
/// always repository content.
fn slot_custody_at_head(ws: &Path, name: &str) -> SlotCustody {
    slot_custody_classify(ws, name, remote_invocation())
}

fn slot_custody_classify(ws: &Path, name: &str, remote: bool) -> SlotCustody {
    if !head_tracks(ws, name) {
        SlotCustody::Absent
    } else if remote && head_manifest_shaped(ws, name) {
        SlotCustody::Debris
    } else {
        SlotCustody::Content
    }
}

/// Replace `path` without ever following a link — the reference
/// shim's `write_no_follow`: unlink whatever sits there, then create
/// exclusively — a symlink (or any entry) planted between the two
/// calls fails the exclusive create instead of redirecting the write
/// outside `out/`.
fn write_no_follow(path: &Path, body: &[u8]) -> std::io::Result<()> {
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .and_then(|mut f| f.write_all(body))
}

/// The `taisan.worker.artifact/1` manifest bound to this exact
/// request and invocation — the worker shim's own handoff file.
fn bound_manifest(request: &serde_json::Value) -> String {
    serde_json::json!({
        "format_version": "taisan.worker.artifact/1",
        "worker": "workloop-fixture-worker",
        "request_id": request.get("request_id").cloned().unwrap_or(serde_json::Value::Null),
        "invocation_id": request.get("invocation_id").cloned().unwrap_or(serde_json::Value::Null),
    })
    .to_string()
}

/// `out/handoff.json`: the `taisan.remote.handoff/1` manifest the
/// endpoint's collection requires for a producing role — the produced
/// commit plus the descriptor set the collection carries. The
/// declared `artifact.json` slot rides the channel itself as
/// `out/artifact.json` — the produced commit never carries it (#788).
/// Built from the request bytes and the observed HEAD alone.
fn write_remote_handoff(request: &serde_json::Value, out_dir: &Path, ws: &Path) {
    let Some(produced) = git_rev_parse(ws, "HEAD") else {
        eprintln!("handoff.json: no produced HEAD — manifest unwritten");
        return;
    };
    let mut artifacts = Vec::new();
    let manifest_path = ws.join("artifact.json");
    let regular = std::fs::symlink_metadata(&manifest_path)
        .map(|m| m.is_file() && !m.file_type().is_symlink())
        .unwrap_or(false);
    if regular {
        match std::fs::read(&manifest_path) {
            Ok(bytes) => {
                artifacts.push(serde_json::json!({
                    "path": "artifact.json",
                    "bytes": bytes.len(),
                    "claimed_sha256": workloop_core::domain::sha256_hex("artifact-v1", &bytes),
                }));
                // The descriptor bytes travel as their own whitelisted
                // out member; the workspace file stays uncommitted
                // evidence. A planted symlink at the out path is
                // replaced, never followed.
                if let Err(e) = write_no_follow(&out_dir.join("artifact.json"), &bytes) {
                    eprintln!("artifact.json out member: {e}");
                }
            }
            Err(e) => eprintln!("handoff.json: artifact.json unreadable: {e}"),
        }
    }
    let handoff = serde_json::json!({
        "format_version": "taisan.remote.handoff/1",
        "request_id": request.get("request_id").cloned().unwrap_or(serde_json::Value::Null),
        "invocation_id": request.get("invocation_id").cloned().unwrap_or(serde_json::Value::Null),
        "repository": {
            "host": request.pointer("/repository/host").cloned().unwrap_or(serde_json::Value::Null),
            "repository": request.pointer("/repository/repository").cloned().unwrap_or(serde_json::Value::Null),
        },
        "base_commit": request.pointer("/base/object").and_then(|v| v.as_str()).unwrap_or(""),
        "produced_commit": produced,
        "artifacts": artifacts,
    });
    std::fs::write(
        out_dir.join("handoff.json"),
        workloop_core::domain::canonical_json(&handoff),
    )
    .expect("write handoff.json");
}

fn main() {
    workloop_orphan_guard::capture_startup_guardian();
    let args = parse();
    let ws = workspace();
    match args.subcommand.as_deref() {
        Some("describe") => {
            declare(&args);
            return;
        }
        Some("run") => {
            run_request(&args, &ws);
            return;
        }
        _ => {}
    }
    match args.mode.as_str() {
        // Write the required artifact, report evidence on stdout, exit 0.
        "clean-exit" => {
            write_artifact(
                &ws.join(&args.file),
                "{\"status\":\"done\",\"worker\":\"fixture\"}\n",
            );
            println!(
                "{}",
                serde_json::json!({
                    "evidence": "clean-exit",
                    "artifact": args.file,
                })
            );
        }
        // Exit 0 without the artifact — triggers bounded artifact recovery.
        "exit-no-artifact" => {
            println!("{}", serde_json::json!({"evidence": "exit-no-artifact"}));
        }
        // Waits without a bound — the stop target — but exits if the
        // launching process dies. Default signal disposition:
        // SIGTERM/SIGKILL end it.
        "hang" => {
            workloop_orphan_guard::exit_when_orphaned(workloop_orphan_guard::Guardian::Parent);
            loop {
                std::thread::sleep(Duration::from_secs(3600));
            }
        }
        // A `setsid` child keeps writing after the leader exits: it
        // survives a process-group signal, so only the descendant snapshot
        // recorded at stop-intent time covers it.
        "setsid-escape" => {
            let mut cmd = Command::new(self_exe());
            cmd.args(["escaped-writer", "--file", "heartbeat.log"]);
            unsafe {
                cmd.pre_exec(|| {
                    libc_setsid();
                    Ok(())
                });
            }
            cmd.spawn().expect("spawn escaped writer");
            // Bounded leader lifetime: long enough for a stop-intent
            // snapshot to catch the escapee while it is still a child,
            // then the leader exits and the escapee keeps writing.
            std::thread::sleep(args.interval * 20);
        }
        // Leader exits while a same-group child keeps writing — the
        // reparenting case the snapshot exists for.
        "orphan-writer" => {
            Command::new(self_exe())
                .args(["escaped-writer", "--file", "heartbeat.log"])
                .spawn()
                .expect("spawn orphan writer");
            std::thread::sleep(args.interval * 20);
        }
        // Exits while holding an unreaped child in Z state.
        "zombie" => {
            Command::new(self_exe())
                .arg("exit-now")
                .spawn()
                .expect("spawn short-lived child");
            // Deliberately never wait: the child stays a zombie of this
            // process while it hangs.
            workloop_orphan_guard::exit_when_orphaned(workloop_orphan_guard::Guardian::Parent);
            loop {
                std::thread::sleep(Duration::from_secs(3600));
            }
        }
        // Reopen the workspace path on an interval; `makedirs-writer`
        // also recreates it — documenting why rename is not a fence.
        "path-reopen" | "makedirs-writer" => {
            let recreate = args.mode == "makedirs-writer";
            workloop_orphan_guard::exit_when_orphaned(workloop_orphan_guard::Guardian::Parent);
            loop {
                let path = ws.join("heartbeat.log");
                if recreate {
                    let _ = std::fs::create_dir_all(&ws);
                }
                if let Ok(mut f) = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&path)
                {
                    let _ = writeln!(f, "beat {}", std::process::id());
                }
                std::thread::sleep(args.interval);
            }
        }
        // Internal modes used by the parent modes above. It deliberately
        // outlives its fixture leader, so it watches the harness above
        // that leader rather than its direct parent.
        "escaped-writer" => {
            workloop_orphan_guard::exit_when_orphaned(workloop_orphan_guard::Guardian::Grandparent);
            let path = ws.join(&args.file);
            loop {
                if let Ok(mut f) = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&path)
                {
                    let _ = writeln!(f, "beat {}", std::process::id());
                    let _ = f.flush();
                }
                std::thread::sleep(args.interval);
            }
        }
        "exit-now" => std::process::exit(0),
        // Dump the environment this process was launched under into
        // `env.json` in the workspace — the contract suite's audit of
        // what the launch environment actually contained.
        "env-report" => {
            let vars: serde_json::Map<String, serde_json::Value> = std::env::vars()
                .map(|(k, v)| (k, serde_json::Value::String(v)))
                .collect();
            write_artifact(
                &ws.join(&args.file),
                &serde_json::json!({"vars": vars}).to_string(),
            );
        }
        // Effect-free capability declaration. One adapter identity may be
        // probed with different runtime versions to prove that a version
        // change is a configuration repair rather than a silent upgrade.
        "describe" => declare(&args),
        "run" => run_request(&args, &ws),
        other => {
            eprintln!("unknown mode {other}\n{USAGE}");
            std::process::exit(2);
        }
    }
}

fn libc_setsid() {
    // Calling setsid() directly — we are in a pre_exec context in a
    // freshly forked child.
    unsafe {
        // extern without libc dependency churn: link the libc symbol.
        unsafe extern "C" {
            fn setsid() -> i32;
        }
        setsid();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "workloop-fixture-worker-test-{tag}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// `--file` normalizes `.` components to the git tree-path spelling
    /// and refuses paths that escape the workspace.
    #[test]
    fn declared_file_normalizes_dot_components_and_refuses_escapes() {
        assert_eq!(declared_file("./artifact.json").unwrap(), "artifact.json");
        assert_eq!(declared_file("./notes.json").unwrap(), "notes.json");
        assert_eq!(declared_file("dir/./notes.json").unwrap(), "dir/notes.json");
        assert!(declared_file("../escape.txt").is_err());
        assert!(declared_file("/tmp/escape.txt").is_err());
        assert!(declared_file(".").is_err());
    }

    /// The HEAD-blob shape probe never buffers a committed blob past
    /// the bound: an oversized slot is refused by size before any
    /// read, and a non-blob or absent entry is never manifest-shaped.
    #[test]
    fn head_manifest_shaped_refuses_oversized_and_non_blob_slots() {
        let dir = temp_dir("head-manifest-shape");
        let git = |args: &[&str]| {
            let status = std::process::Command::new("git")
                .arg("-C")
                .arg(&dir)
                .args(args)
                .status()
                .unwrap();
            assert!(status.success(), "git {args:?} failed");
        };
        git(&["init", "-b", "main"]);
        git(&["config", "user.email", "t@t"]);
        git(&["config", "user.name", "t"]);
        let slot = dir.join("artifact.json");

        // Absent at HEAD — never shaped.
        std::fs::write(&slot, b"seed\n").unwrap();
        git(&["add", "artifact.json"]);
        git(&["commit", "-m", "seed"]);
        git(&["rm", "-q", "artifact.json"]);
        assert!(!head_manifest_shaped(&dir, "artifact.json"));

        // A committed manifest-shaped blob is shaped.
        std::fs::write(&slot, b"{\"format_version\":\"taisan.worker.artifact/1\"}").unwrap();
        git(&["add", "artifact.json"]);
        git(&["commit", "-m", "commit a manifest"]);
        assert!(head_manifest_shaped(&dir, "artifact.json"));

        // Non-manifest committed bytes are not.
        std::fs::write(&slot, b"real repository content\n").unwrap();
        git(&["add", "artifact.json"]);
        git(&["commit", "-m", "commit content"]);
        assert!(!head_manifest_shaped(&dir, "artifact.json"));

        // An oversized committed blob is refused by size without
        // being read — manifest-shaped bytes too large to be one.
        let oversized = format!(
            "{{\"format_version\":\"taisan.worker.artifact/1\",\"pad\":\"{}\"}}",
            "x".repeat(16384)
        );
        std::fs::write(&slot, &oversized).unwrap();
        git(&["add", "artifact.json"]);
        git(&["commit", "-m", "oversize the slot"]);
        assert!(!head_manifest_shaped(&dir, "artifact.json"));

        // A committed symlink is a blob whose body is the link target
        // — never manifest-shaped.
        std::fs::remove_file(&slot).unwrap();
        std::os::unix::fs::symlink("target.json", &slot).unwrap();
        git(&["add", "artifact.json"]);
        git(&["commit", "-m", "link the slot"]);
        assert!(!head_manifest_shaped(&dir, "artifact.json"));

        // Even a symlink whose link-target text is manifest-shaped
        // JSON stays repository content: the mode check — not the
        // blob body — decides.
        std::fs::remove_file(&slot).unwrap();
        std::os::unix::fs::symlink("{\"format_version\":\"taisan.worker.artifact/1\"}", &slot)
            .unwrap();
        git(&["add", "artifact.json"]);
        git(&["commit", "-m", "link the slot to manifest text"]);
        assert!(!head_manifest_shaped(&dir, "artifact.json"));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A planted symlink at the out-member path is replaced, never
    /// followed: the write lands as a regular file and the symlink's
    /// target outside `out/` is untouched.
    #[test]
    fn write_no_follow_replaces_a_symlink_without_touching_its_target() {
        let dir = temp_dir("write-no-follow");
        let outside = dir.join("outside.txt");
        std::fs::write(&outside, b"keep-me").unwrap();
        let member = dir.join("out").join("artifact.json");
        std::fs::create_dir_all(member.parent().unwrap()).unwrap();
        std::os::unix::fs::symlink(&outside, &member).unwrap();

        write_no_follow(&member, b"member-bytes").unwrap();

        assert_eq!(std::fs::read(&outside).unwrap(), b"keep-me");
        let meta = std::fs::symlink_metadata(&member).unwrap();
        assert!(meta.is_file() && !meta.file_type().is_symlink());
        assert_eq!(std::fs::read(&member).unwrap(), b"member-bytes");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The remote manifest write never rewrites a slot whose pre-run
    /// HEAD tree holds repository content: committed manifest-shaped
    /// debris is superseded, any other committed entry is
    /// untouchable, and an untracked path always takes the write. The
    /// classification is captured before the fixture touches the
    /// workspace, so a runtime overwrite — staged or committed —
    /// cannot launder tracked content into debris.
    #[test]
    fn slot_custody_classifies_the_prerun_head_tree() {
        let dir = temp_dir("tracked-slot");
        let git = |args: &[&str]| {
            let status = std::process::Command::new("git")
                .arg("-C")
                .arg(&dir)
                .args(args)
                .status()
                .unwrap();
            assert!(status.success(), "git {args:?} failed");
        };
        git(&["init", "-b", "main"]);
        git(&["config", "user.email", "t@t"]);
        git(&["config", "user.name", "t"]);
        let slot = dir.join("artifact.json");

        // An untracked slot always takes the write.
        std::fs::write(&slot, b"{\"real\":true}").unwrap();
        assert!(matches!(
            slot_custody_at_head(&dir, "artifact.json"),
            SlotCustody::Absent
        ));

        // Committed repository content is refused.
        git(&["add", "artifact.json"]);
        git(&["commit", "-m", "track slot"]);
        assert!(matches!(
            slot_custody_at_head(&dir, "artifact.json"),
            SlotCustody::Content
        ));

        // A runtime overwrite cannot launder the slot into the
        // debris class: manifest-shaped worktree bytes over committed
        // non-manifest content stay repository content — refused. A
        // committed overwrite moves HEAD into the debris class, which
        // is exactly why the gates read the pre-run capture instead of
        // the post-run tree.
        std::fs::write(&slot, b"{\"format_version\":\"taisan.worker.artifact/1\"}").unwrap();
        assert!(matches!(
            slot_custody_at_head(&dir, "artifact.json"),
            SlotCustody::Content
        ));
        git(&["add", "artifact.json"]);
        git(&["commit", "-m", "runtime commits the overwrite"]);
        // A manifest-shaped committed blob is superseded debris only
        // under remote custody; an uncontained local launch commits no
        // manifest, so the tracked slot stays repository content.
        assert!(matches!(
            slot_custody_at_head(&dir, "artifact.json"),
            SlotCustody::Content
        ));
        assert!(matches!(
            slot_custody_classify(&dir, "artifact.json", true),
            SlotCustody::Debris
        ));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
