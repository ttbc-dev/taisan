//! The endpoint-side verifier's run loop (`#383`): one staged
//! `verify-task/1` body drives the declared command set inside the
//! managed workspace, under the task's own per-command bounds. Each
//! command's evidence lands in `verification.json` as it finishes —
//! an interrupted run still yields honest partial evidence, and a
//! provisioned-path refusal is recorded `refused`, never a silent
//! environment change. The verifier installs nothing: toolchain and
//! caches are pre-provisioned endpoint configuration digested into
//! the environment report.

use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use workloop_core::executor::{
    MAX_DIAGNOSTIC_CHARS, MAX_VERIFY_RESULT_BYTES, VERIFY_RESULT_V1_FORMAT, VerifyCommandEvidence,
    VerifyDependencyMountReport, VerifyEnvironmentReport, VerifyResultV1, VerifyTaskV1,
    executor_canonical_json, item_content_digest, verify_argv_digest, verify_command_set_digest,
    verify_environment_digest, verify_result_set_digest,
};
use workloop_core::ports::WorkerEnv;
use workloop_core::verification_output::{
    failure_identities, merge_failure_identities, retained_excerpt,
};
use workloop_exec::verify_cmd::{
    VerificationRun, read_log_failure_identities, read_log_tail, run_verification_command,
    verification_path_digest,
};

use crate::state::write_atomic;

/// The verifier's runtime surface — the pieces endpoint
/// configuration supplies per run.
pub struct VerifyRun {
    /// The staged canonical `verify-task/1` body.
    pub task_path: PathBuf,
    /// The managed workspace: a detached checkout of the task's
    /// produced commit.
    pub workspace: PathBuf,
    /// The Invocation-owned output dir — `verification.json` and the
    /// bounded log live here.
    pub out_dir: PathBuf,
    /// `contained` when the launch runs inside the profile's sandbox
    /// primitive, `hygiene` for the recorded no-sandbox baseline.
    pub enforcement: String,
    /// The endpoint's provisioned toolchain path, if any.
    pub toolchain: Option<PathBuf>,
    /// The endpoint's provisioned caches, in configured order.
    pub caches: Vec<PathBuf>,
    /// The declared egress proxy URL, when the task's hosts were
    /// granted — the commands' HTTP(S)_PROXY surface.
    pub egress_proxy: Option<String>,
    /// The endpoint-written per-command containment spec — a JSON
    /// `argv_prefix` each declared argv is appended to. Present only
    /// on a contained launch: the verifier stays host-side so every
    /// evidence write is outside the produced tree's reach.
    pub sandbox: Option<PathBuf>,
}

/// The format tag of the endpoint-written per-command containment
/// spec. `SandboxSpec` is the single (de)serialization seam for the
/// runner↔verifier exchange so a field-name or tag drift refuses
/// loudly on either side instead of silently unwrapping a command.
pub const SANDBOX_SPEC_FORMAT: &str = "taisan.verify-sandbox/1";

/// The `taisan.verify-sandbox/1` spec body. `argv_prefix` is the
/// `<bwrap> <flags> <binds> --chdir <cwd> --` prefix each declared
/// argv is appended to; `relay_exe` is the in-sandbox path of the
/// verifier binary the egress relay re-execs — the launch writes the
/// gate-resolved verifier path and binds it read-only, so a
/// declared-egress spec without it refuses before any command.
/// `argv_prefixes` (#672) is the per-command form — index i is the
/// prefix for task argv i, carrying that command's own writable
/// scratch binds and out dir; when present it must cover the whole
/// command set, and it takes precedence over the shared
/// `argv_prefix`. When the launch's plan carries per-command binds at
/// all (a declared writable path or a resolved dependency mount), the
/// shared `argv_prefix` is emitted empty (#677): EVERY reader
/// predating #678 — including the #672 generation that honors
/// `argv_prefixes` — refuses the spec at parse with a typed exit,
/// where silently running the tree-bind-free read-only plan would
/// mint verdicts for an environment that was never applied. The
/// refusal is deliberate: a stale verifier paired with a #678
/// launcher is a deployment skew, and a loud refusal surfaces it
/// where a degrade never would. `dependency_mounts` is the resolved
/// dependency identity the launch bound — echoed into the
/// environment report so the evidence binds what the commands
/// actually read.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct SandboxSpec {
    pub format: String,
    pub argv_prefix: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub argv_prefixes: Vec<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay_exe: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dependency_mounts: Vec<VerifyDependencyMountReport>,
}

impl SandboxSpec {
    /// Write the spec — the launch path's serialization seam.
    pub fn write(&self, path: &Path) -> std::io::Result<()> {
        std::fs::write(
            path,
            serde_json::to_vec(self).map_err(std::io::Error::other)?,
        )
    }

    /// Read and validate a spec — a malformed body, an unknown format
    /// tag, or a spec carrying neither prefix form is a refusal,
    /// never a partial spec.
    pub fn read(path: &Path) -> Result<Self, String> {
        let bytes = std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?;
        let spec: Self =
            serde_json::from_slice(&bytes).map_err(|e| format!("sandbox spec: {e}"))?;
        if spec.format != SANDBOX_SPEC_FORMAT {
            return Err("sandbox spec: unknown format".into());
        }
        // The shared prefix may be withheld when the spec carries the
        // per-command form (#677) — a spec with neither is unusable.
        if spec.argv_prefix.is_empty() && spec.argv_prefixes.is_empty() {
            return Err("sandbox spec: argv_prefix missing".into());
        }
        if spec.argv_prefixes.iter().any(|prefix| prefix.is_empty()) {
            return Err("sandbox spec: argv_prefixes carries an empty prefix".into());
        }
        Ok(spec)
    }

    /// Whether a spec of this shape withholds the shared
    /// `argv_prefix` — true only when per-command binds exist AND
    /// there is at least one command to prefix. The launch consults
    /// the same predicate to skip building the tree-bind-free plan a
    /// withheld spec would never emit; both decisions live here so
    /// they cannot drift.
    pub fn withholds_shared_prefix(bind_rels: &[PathBuf], command_count: usize) -> bool {
        !bind_rels.is_empty() && command_count > 0
    }

    /// The spec body a launch hands the verifier — the single writer
    /// the remote launch and `mint_verify_spec` both assemble through,
    /// so the shared-prefix withholding cannot drift between them
    /// (#677). `bind_rels` is the resolved set of per-command bind
    /// destinations (declared writable paths plus dependency mounts);
    /// `base_prefix` is the tree-bind-free shared plan — pass
    /// `Vec::new()` when `withholds_shared_prefix` says it will not be
    /// emitted anyway.
    pub fn for_launch(
        bind_rels: &[PathBuf],
        base_prefix: Vec<String>,
        argv_prefixes: Vec<Vec<String>>,
        relay_exe: Option<String>,
        dep_mounts: &[workloop_exec::verify_mounts::ResolvedDependencyMount],
    ) -> Self {
        Self {
            format: SANDBOX_SPEC_FORMAT.to_string(),
            argv_prefix: if Self::withholds_shared_prefix(bind_rels, argv_prefixes.len()) {
                Vec::new()
            } else {
                base_prefix
            },
            argv_prefixes,
            relay_exe,
            dependency_mounts: dep_mounts
                .iter()
                .map(|mount| VerifyDependencyMountReport {
                    tree_path: mount.tree_path.clone(),
                    key_file: mount.key_file.clone(),
                    key_sha256: mount.key_sha256.clone(),
                    content_digest: mount.content_digest.clone(),
                })
                .collect(),
        }
    }
}

static INTERRUPT: AtomicBool = AtomicBool::new(false);

extern "C" fn on_interrupt(_signal: libc::c_int) {
    INTERRUPT.store(true, Ordering::SeqCst);
}

/// Run the task and return the process exit code: `0` whenever the
/// evidence body committed — even a `refused` or `interrupted`
/// result is honest evidence — and `2` only when no evidence could be
/// produced at all (the staged task itself unreadable).
pub fn run(params: &VerifyRun) -> i32 {
    let task = match std::fs::read(&params.task_path)
        .map_err(|e| format!("{}: {e}", params.task_path.display()))
        .and_then(|bytes| VerifyTaskV1::parse(&bytes).map_err(|e| e.to_string()))
    {
        Ok(task) => task,
        Err(detail) => {
            eprintln!("taisan-verifier: staged task refused: {detail}");
            return 2;
        }
    };

    unsafe {
        libc::signal(
            libc::SIGTERM,
            on_interrupt as *const () as libc::sighandler_t,
        );
        libc::signal(
            libc::SIGINT,
            on_interrupt as *const () as libc::sighandler_t,
        );
    }

    let sandbox_spec = match &params.sandbox {
        Some(path) => match SandboxSpec::read(path) {
            Ok(spec) => Some(spec),
            Err(detail) => {
                eprintln!("taisan-verifier: {detail}");
                return 2;
            }
        },
        None => None,
    };

    let command_set_digest = match verify_command_set_digest(&task.argv) {
        Ok(d) => d,
        Err(e) => {
            eprintln!("taisan-verifier: command set digest: {e}");
            return 2;
        }
    };

    // The provisioned environment digests into the report — a
    // configured path that does not exist refuses the run, never a
    // network install.
    let mut refusal: Option<String> = None;
    let toolchain_digest = match &params.toolchain {
        Some(path) => match verification_path_digest(path) {
            Ok(d) => Some(d),
            Err(e) => {
                refusal = Some(format!(
                    "verification.toolchain_unavailable: {}: {e}",
                    path.display()
                ));
                None
            }
        },
        None => None,
    };
    let mut cache_digests = Vec::new();
    if refusal.is_none() {
        for cache in &params.caches {
            match verification_path_digest(cache) {
                Ok(d) => cache_digests.push(d),
                Err(e) => {
                    refusal = Some(format!(
                        "verification.cache_unavailable: {}: {e}",
                        cache.display()
                    ));
                    break;
                }
            }
        }
    }

    // #672: a contained spec with a declared writable set or resolved
    // dependency mounts must carry the per-command plan those grants
    // ride on. Falling back to the shared prefix would run the whole
    // command set under the legacy read-only plan while the evidence
    // echoes the declaration as applied.
    if let Some(spec) = &sandbox_spec
        && spec.argv_prefixes.is_empty()
        && (!task.environment.writable_paths.is_empty() || !spec.dependency_mounts.is_empty())
    {
        eprintln!(
            "taisan-verifier: sandbox spec carries no per-command plan \
             but the environment declares writable paths or dependency mounts"
        );
        return 2;
    }
    // A contained run always carries the launch-staged spec — absent
    // means the launch state is broken and commands would run
    // unwrapped while the evidence echoes `contained` for a
    // containment that was never applied. The refusal holds with or
    // without a writable-path declaration; the hygiene variant of a
    // declaration is the refused-evidence path below
    // (`writable_paths_uncontained`), which produces durable evidence
    // rather than a bare exit.
    if sandbox_spec.is_none() && params.enforcement == "contained" {
        eprintln!("taisan-verifier: a contained run carries no sandbox spec");
        return 2;
    }

    // #672: a spec whose per-command prefixes do not cover the whole
    // command set refuses before any command — running a command under
    // a sibling's binds would share its scratch.
    if let Some(spec) = &sandbox_spec
        && !spec.argv_prefixes.is_empty()
        && spec.argv_prefixes.len() != task.argv.len()
    {
        eprintln!(
            "taisan-verifier: sandbox spec: argv_prefixes covers {} commands, task declares {}",
            spec.argv_prefixes.len(),
            task.argv.len()
        );
        return 2;
    }

    // #672: the applied writable/dependency environment the evidence
    // binds — the task's declared writable set echoed verbatim (the
    // coordinator's declared-vs-reported check turns drift into
    // refused evidence), and the resolved dependency mounts the
    // launch carried in the spec.
    let environment = VerifyEnvironmentReport {
        profile_id: task.environment.profile_id.clone(),
        enforcement: params.enforcement.clone(),
        egress_hosts: task.environment.egress_hosts.clone(),
        toolchain_digest,
        cache_digests,
        writable_paths: task.environment.writable_paths.clone(),
        dependency_mounts: sandbox_spec
            .as_ref()
            .map(|spec| spec.dependency_mounts.clone())
            .unwrap_or_default(),
    };

    // The command environment: allowlisted, never inherited — PATH
    // (plus the provisioned toolchain's bin), git config scrubbed,
    // and the declared egress proxy when one was granted. HOME/TMPDIR
    // are per-command (#672): a hygiene run gives each argv its own
    // host directories under the request's out dir so one command's
    // state can never leak into a sibling's; a contained run maps
    // both onto the sandbox's fresh tmpfs, which is already
    // per-command independent.
    let env_root = params.out_dir.join("verify-env");
    let mut path_value = std::env::var("PATH").unwrap_or_default();
    if let Some(toolchain) = &params.toolchain {
        let bin = toolchain.join("bin");
        if bin.is_dir() {
            path_value = format!("{}:{path_value}", bin.display());
        }
    }
    let mut env = WorkerEnv {
        vars: vec![
            ("PATH".to_string(), path_value),
            ("GIT_CONFIG_NOSYSTEM".to_string(), "1".to_string()),
            ("GIT_CONFIG_GLOBAL".to_string(), "/dev/null".to_string()),
        ],
    };
    if let Some(proxy) = &params.egress_proxy {
        for name in ["HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"] {
            env.vars.push((name.to_string(), proxy.clone()));
        }
    }

    let mut results: Vec<VerifyCommandEvidence> = Vec::new();
    // Failure identities per command, extracted from a bounded
    // prefix of the log — no larger than the negotiated output cap
    // and the scanner's 8 MiB ceiling (`read_log_tail` keeps only the
    // end, so an early failing test is otherwise out of reach for
    // every later consumer).
    let mut identity_lists: Vec<Vec<String>> = Vec::new();
    let mut status = "complete";
    let mut refusal_reason = refusal;
    if refusal_reason.is_none() {
        // #672: a task's writable-path declaration can only be honored
        // by a contained launch — the hygiene runner mounts nothing
        // and cannot keep tracked inputs read-only. The launch
        // refuses such tasks upstream; this is the same honesty
        // backstop on the verifier side, recorded as refused evidence
        // rather than a silent downgrade.
        if params.enforcement != "contained" && !task.environment.writable_paths.is_empty() {
            refusal_reason = Some(
                "verification.writable_paths_uncontained: the task declares writable \
                 output areas but this run applies no containment"
                    .to_string(),
            );
        }
    }
    if refusal_reason.is_some() {
        status = "refused";
    }

    if status == "complete" {
        for (i, argv) in task.argv.iter().enumerate() {
            if INTERRUPT.load(Ordering::SeqCst) {
                status = "interrupted";
                refusal_reason = Some("run interrupted before all commands finished".into());
                break;
            }
            let log_path = params.out_dir.join(format!("verify-cmd-{i}.log"));
            // #854: strip the typed exit-contract marker before any
            // execution wrapping; the declared argv (marker included)
            // stays verbatim in the task, digests and evidence.
            let (contract, exec_command) =
                workloop_core::domain::verification_outcome_contract(argv);
            // A contained launch appends the command to the spec's
            // bwrap prefix — the verifier binary relays declared
            // egress inside the sandbox — and hands the rewritten
            // in-sandbox environment. The verifier itself never
            // enters the sandbox: the command's writable mounts are
            // the workspace and a scratch dir, so no produced-tree
            // code can author or block verification.json.
            let (exec_argv, command_env) = match &sandbox_spec {
                Some(spec) => {
                    let inner = match &params.egress_proxy {
                        Some(_) => {
                            // The relay re-execs the verifier binary at the
                            // path the launch bound read-only — the spec
                            // carries that exact spelling, never a
                            // `current_exe` resolution that could land on
                            // an unbound path inside the sandbox.
                            let Some(relay) = spec.relay_exe.as_deref() else {
                                eprintln!(
                                    "taisan-verifier: sandbox spec: relay_exe missing for declared egress"
                                );
                                return 2;
                            };
                            workloop_exec::containment::relay_wrapped(
                                exec_command,
                                Path::new(relay),
                            )
                        }
                        None => exec_command.to_vec(),
                    };
                    // #672: the per-command prefix — this command's own
                    // scratch binds and out dir — when the spec carries
                    // it; the shared prefix is the legacy fallback.
                    let prefix = spec.argv_prefixes.get(i).unwrap_or(&spec.argv_prefix);
                    let mut full = prefix.clone();
                    full.extend(inner);
                    (
                        full,
                        workloop_exec::containment::contained_env(
                            &env,
                            params.egress_proxy.as_deref(),
                        ),
                    )
                }
                None => {
                    // #672: per-command HOME/TMPDIR — a hygiene run's
                    // directories are the only isolation boundary it
                    // has; sharing them across the command set would
                    // leak one command's state into the next.
                    let home = env_root.join(format!("home-{i}"));
                    let tmp = env_root.join(format!("tmp-{i}"));
                    let _ = std::fs::create_dir_all(&home);
                    let _ = std::fs::create_dir_all(&tmp);
                    let mut command_env = env.clone();
                    command_env
                        .vars
                        .push(("HOME".to_string(), home.to_string_lossy().into_owned()));
                    command_env
                        .vars
                        .push(("TMPDIR".to_string(), tmp.to_string_lossy().into_owned()));
                    (exec_command.to_vec(), command_env)
                }
            };
            // The log path is fixed per command index and can outlive a
            // prior attempt in the same out dir. Clear it before this
            // attempt can inherit it: a contained command can fchmod its
            // inherited log descriptor read-only, so a re-driven attempt's
            // `File::create` would fail and leave a stale regular log
            // readable as current evidence. Remove the entry itself,
            // never follow a link.
            match std::fs::symlink_metadata(&log_path) {
                Ok(meta) if meta.is_dir() => {
                    let _ = std::fs::remove_dir_all(&log_path);
                }
                Ok(_) => {
                    let _ = std::fs::remove_file(&log_path);
                }
                Err(_) => {}
            }
            let started = Instant::now();
            let run = run_verification_command(
                &exec_argv,
                &params.workspace,
                &log_path,
                &command_env,
                Duration::from_millis(task.bounds.per_command_timeout_ms),
            );
            let elapsed_ms = started.elapsed().as_millis() as u64;
            // Only a run that actually produced this attempt's log may
            // supply captured bytes or failure identities: a spawn failure
            // before the log is created must not read a prior attempt's
            // file back.
            let log_produced = matches!(
                &run,
                VerificationRun::Finished(_) | VerificationRun::TimedOut
            );
            let output_bytes = if log_produced {
                std::fs::symlink_metadata(&log_path)
                    .ok()
                    .filter(|meta| meta.is_file())
                    .map(|meta| meta.len())
                    .unwrap_or(0)
            } else {
                0
            };
            // A retained window can never outsize the wire result
            // bound the body answers to, so the capture is capped by
            // it even when the task negotiates a larger output cap.
            let mut output_tail = if log_produced {
                read_log_tail(
                    &log_path,
                    task.bounds.output_cap_bytes.min(MAX_VERIFY_RESULT_BYTES),
                )
            } else {
                String::new()
            };
            // The lossy UTF-8 rendering expands each invalid byte to a
            // three-byte replacement char — the recorded tail must
            // stay inside the declared byte count the wire validator
            // checks, so bound the encoded length to the smaller of
            // the capture cap and the true log size on a char boundary.
            let tail_cap = task.bounds.output_cap_bytes.min(output_bytes) as usize;
            if output_tail.len() > tail_cap {
                let mut end = tail_cap;
                while !output_tail.is_char_boundary(end) {
                    end -= 1;
                }
                output_tail.truncate(end);
            }
            let (outcome, detail, exit_code, signal) = match &run {
                // The machinery could not run the command — a typed
                // pre-launch refusal, a spawn failure, or a
                // relay-reported infrastructure failure is
                // `unavailable`, never a genuine `fail` (#602 Stage C,
                // M06/M16). A forged relay sentinel only downgrades
                // fail → unavailable, never fabricates pass.
                VerificationRun::Finished(status)
                    if status.code().is_some_and(|c| c != 0)
                        && (workloop_exec::egress::relay_status(&output_tail).is_some()
                            || workloop_exec::containment::bwrap_setup_failure(&output_tail)) =>
                {
                    // The machinery could not run the command — a
                    // relay failure or bwrap's own pre-exec diagnostic
                    // (#672). Machinery unavailability, never a
                    // verdict the command earned.
                    (
                        "unavailable",
                        workloop_exec::egress::relay_status(&output_tail)
                            .map(|s| format!("relay: {s}"))
                            .unwrap_or_else(|| {
                                output_tail.lines().next().unwrap_or_default().to_string()
                            }),
                        status.code().map(|c| c as i64),
                        status.signal().map(|s| s as i64),
                    )
                }
                VerificationRun::Finished(status) => {
                    let (outcome, detail) = match status.code() {
                        Some(0) => ("pass", String::new()),
                        Some(1) => ("fail", String::new()),
                        Some(2)
                            if contract
                                == workloop_core::domain::VerificationExitContract::TypedV1 =>
                        {
                            ("insufficient", String::new())
                        }
                        Some(3)
                            if contract
                                == workloop_core::domain::VerificationExitContract::TypedV1 =>
                        {
                            ("infrastructure_error", String::new())
                        }
                        Some(_)
                            if contract
                                == workloop_core::domain::VerificationExitContract::Legacy =>
                        {
                            ("fail", String::new())
                        }
                        Some(code) => (
                            "inconclusive",
                            format!(
                                "exit code {code} is outside the typed verification exit contract"
                            ),
                        ),
                        None => ("inconclusive", String::new()),
                    };
                    (
                        outcome,
                        detail,
                        status.code().map(|c| c as i64),
                        status.signal().map(|s| s as i64),
                    )
                }
                VerificationRun::TimedOut => (
                    "inconclusive",
                    format!("runner exceeded {}ms", task.bounds.per_command_timeout_ms),
                    None,
                    None,
                ),
                VerificationRun::SpawnFailed(e) => {
                    ("unavailable", format!("spawn: {e}"), None, None)
                }
                VerificationRun::Refused(reason) => ("unavailable", reason.clone(), None, None),
            };
            let argv_digest = match verify_argv_digest(argv) {
                Ok(d) => d,
                Err(_) => break,
            };
            let identities = if outcome == "pass" || !log_produced {
                Vec::new()
            } else {
                // The prefix scan covers an early failing test; the
                // already-captured tail may carry a diagnostic past the
                // scan cap. Merge both so `render_body`'s equal-share
                // trim never drops a failure identity the capture
                // already held.
                let scanned = read_log_failure_identities(&log_path, task.bounds.output_cap_bytes);
                let captured = failure_identities(&output_tail);
                merge_failure_identities(&scanned, &captured)
            };
            identity_lists.push(identities);
            results.push(VerifyCommandEvidence {
                argv_digest,
                argv: argv.clone(),
                outcome: outcome.to_string(),
                detail: detail.chars().take(MAX_DIAGNOSTIC_CHARS).collect(),
                exit_code,
                signal,
                elapsed_ms,
                output_bytes,
                output_digest: item_content_digest(output_tail.as_bytes()),
                output_tail,
            });
            // Incremental commit: the evidence written so far is the
            // honest record a killed verifier leaves behind.
            if let Err(code) = commit(
                &params.out_dir,
                &task,
                &command_set_digest,
                &environment,
                if i + 1 == task.argv.len() {
                    status
                } else {
                    "interrupted"
                },
                refusal_reason.clone(),
                &results,
                &identity_lists,
            ) {
                return code;
            }
        }
    }

    match commit(
        &params.out_dir,
        &task,
        &command_set_digest,
        &environment,
        status,
        refusal_reason,
        &results,
        &identity_lists,
    ) {
        Ok(()) => 0,
        Err(code) => code,
    }
}

/// Write `out/verification.json` atomically with every member
/// self-consistent — the self-digests the collection validates are
/// computed here, never trusted from a prior write.
#[allow(clippy::too_many_arguments)]
fn commit(
    out_dir: &Path,
    task: &VerifyTaskV1,
    command_set_digest: &str,
    environment: &VerifyEnvironmentReport,
    status: &str,
    refusal_reason: Option<String>,
    results: &[VerifyCommandEvidence],
    identity_lists: &[Vec<String>],
) -> Result<(), i32> {
    let bytes = render_body(
        task,
        command_set_digest,
        environment,
        status,
        refusal_reason,
        results,
        identity_lists,
    )?;
    write_atomic(&out_dir.join("verification.json"), &bytes).map_err(|_| 2)
}

/// Serialize the evidence body under the wire `verify-result/1`
/// bound (`MAX_VERIFY_RESULT_BYTES`). The negotiated `output_cap`
/// bounds each command's *capture*, not the collected body: the
/// retained excerpts are the slack — the tail-less body is measured
/// first, then every command keeps bounded failure-identity lines
/// scanned from a bounded prefix of its log (within the negotiated
/// per-command output cap) ahead of the largest trailing window its
/// equal share of the remaining budget buys. `output_bytes` stays the
/// honest total and `output_digest` covers the retained excerpt, so a
/// trimmed tail is recorded, never silent, and the incremental commits
/// divide the same declared-command budget rather than drifting with
/// how much has run. A body whose members alone exceed the bound
/// cannot carry per-command evidence at all — the verdict degrades to
/// a bounded `refused` body instead of an unparseable collection
/// member.
#[allow(clippy::too_many_arguments)]
fn render_body(
    task: &VerifyTaskV1,
    command_set_digest: &str,
    environment: &VerifyEnvironmentReport,
    status: &str,
    refusal_reason: Option<String>,
    results: &[VerifyCommandEvidence],
    identity_lists: &[Vec<String>],
) -> Result<Vec<u8>, i32> {
    let environment_digest = verify_environment_digest(
        environment,
        &task.artifact_id,
        &task.produced_commit,
        command_set_digest,
        &task.verification_id,
    )
    .map_err(|_| 2)?;
    let serialize = |results: &[VerifyCommandEvidence],
                     status: &str,
                     refusal_reason: Option<String>|
     -> Result<Vec<u8>, i32> {
        let result_set_digest = verify_result_set_digest(results).map_err(|_| 2)?;
        let result = VerifyResultV1 {
            format_version: VERIFY_RESULT_V1_FORMAT.to_string(),
            verification_id: task.verification_id.clone(),
            artifact_id: task.artifact_id.clone(),
            repository: task.repository.clone(),
            produced_commit: task.produced_commit.clone(),
            command_set_digest: command_set_digest.to_string(),
            environment: environment.clone(),
            environment_digest: environment_digest.clone(),
            status: status.to_string(),
            refusal_reason,
            results: results.to_vec(),
            result_set_digest,
        };
        result.to_canonical_bytes().map_err(|_| 2)
    };
    let refused = |reason: &str| serialize(&[], "refused", Some(reason.to_string()));

    // First pass: the tail-less members measure the fixed surface the
    // bound must cover — identity, repository, digests, per-command
    // argv echo, and bounded details. If even that exceeds the bound
    // the evidence cannot carry per-command results at all.
    let mut trimmed = results.to_vec();
    for entry in &mut trimmed {
        entry.output_tail.clear();
    }
    let fixed_len = serialize(&trimmed, status, refusal_reason.clone())?.len() as u64;
    if fixed_len > MAX_VERIFY_RESULT_BYTES {
        return refused(
            "verification evidence members exceed the result bound; per-command evidence withheld",
        );
    }
    // Every declared command gets an equal share of the slack —
    // stable across the incremental commits, which re-derive this
    // division identically. The retained window is the largest
    // trailing suffix whose JSON-serialized cost fits the share, so
    // escaped renderings cannot drift the body over the bound.
    let share = (MAX_VERIFY_RESULT_BYTES - fixed_len) / task.argv.len().max(1) as u64;
    let canonical_cost = |s: &str| {
        executor_canonical_json(&serde_json::json!(s))
            .map(|w| w.len() as u64 - 2)
            .unwrap_or(u64::MAX)
    };
    for (index, (entry, source)) in trimmed.iter_mut().zip(results.iter()).enumerate() {
        if source.output_tail.is_empty() {
            continue;
        }
        let identities = identity_lists.get(index).map(Vec::as_slice).unwrap_or(&[]);
        let kept = retained_excerpt(
            &source.output_tail,
            identities,
            share,
            usize::try_from(source.output_bytes).unwrap_or(usize::MAX),
            canonical_cost,
        );
        entry.output_digest = item_content_digest(kept.as_bytes());
        entry.output_tail = kept;
    }
    let body = serialize(&trimmed, status, refusal_reason)?;
    if body.len() as u64 > MAX_VERIFY_RESULT_BYTES {
        return refused(
            "verification evidence members exceed the result bound; per-command evidence withheld",
        );
    }
    Ok(body)
}

/// Test shim over the shared suffix selector: the verifier's
/// production path composes identities through `retained_excerpt`,
/// while the suffix-cost contract stays pinned here.
#[cfg(test)]
fn retained_tail(tail: &str, serialized_budget: u64) -> String {
    let cost = |s: &str| {
        executor_canonical_json(&serde_json::json!(s))
            .map(|w| w.len() as u64 - 2)
            .unwrap_or(u64::MAX)
    };
    workloop_core::verification_output::retained_suffix(tail, serialized_budget, usize::MAX, cost)
}

/// The in-sandbox relay entry point — `taisan-verifier
/// __sandbox-relay <proxy-sock> <listen> -- <command>`. The endpoint
/// mounts the egress proxy's socket at the fixed sandbox path; the
/// relay bridges loopback TCP to it, exactly the shape
/// `workloop-exec`'s relay serves the coordinator-side runner.
pub fn relay(args: &[String]) -> i32 {
    let Some(pos) = args.iter().position(|a| a == "--") else {
        return 2;
    };
    let (relay_args, command) = (&args[..pos], &args[pos + 1..]);
    if relay_args.len() != 2 || command.is_empty() {
        return 2;
    }
    workloop_exec::egress::relay_main(Path::new(&relay_args[0]), &relay_args[1], command)
}

#[cfg(test)]
mod tests {
    use super::*;
    use workloop_core::executor::{VERIFY_TASK_V1_FORMAT, VerifyBounds, VerifyTaskEnvironment};

    fn fixture_dir(tag: &str) -> PathBuf {
        std::env::temp_dir().join(format!("verify-run-test-{}-{tag}", std::process::id()))
    }

    fn task(argv_set: Vec<Vec<String>>) -> VerifyTaskV1 {
        VerifyTaskV1 {
            format_version: VERIFY_TASK_V1_FORMAT.into(),
            verification_id: "verify/inv-t/patch".into(),
            artifact_id: "inv-t/patch".into(),
            repository: workloop_core::executor::HandoffRepository {
                host: "local".into(),
                repository: "inv-t/patch".into(),
            },
            base_commit: "a".repeat(40),
            produced_commit: "b".repeat(40),
            argv: argv_set,
            environment: VerifyTaskEnvironment {
                profile_id: "fixture-worker-v0.1".into(),
                egress_hosts: vec![],
                writable_paths: vec![],
            },
            bounds: VerifyBounds {
                per_command_timeout_ms: 30_000,
                output_cap_bytes: 64 * 1024,
            },
        }
    }

    fn stage(dir: &Path, task: &VerifyTaskV1) -> VerifyRun {
        let workspace = dir.join("workspace");
        let out_dir = dir.join("out");
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::create_dir_all(&out_dir).unwrap();
        let task_path = dir.join("task.json");
        std::fs::write(&task_path, task.to_canonical_bytes().unwrap()).unwrap();
        VerifyRun {
            task_path,
            workspace,
            out_dir,
            enforcement: "hygiene".into(),
            toolchain: None,
            caches: vec![],
            egress_proxy: None,
            sandbox: None,
        }
    }

    fn evidence(dir: &Path) -> VerifyResultV1 {
        let bytes = std::fs::read(dir.join("out").join("verification.json")).unwrap();
        VerifyResultV1::parse(&bytes, 64).expect("the verifier's own evidence validates")
    }

    #[test]
    fn non_utf8_output_records_self_consistent_evidence() {
        // Invalid UTF-8 expands under the lossy rendering — the
        // recorded tail must still fit inside the declared byte count
        // or the wire validator refuses the verifier's own evidence.
        let dir = fixture_dir("nonutf8");
        let task = task(vec![vec![
            "sh".into(),
            "-c".into(),
            "printf '\\377\\376x' ; exit 1".into(),
        ]]);
        let params = stage(&dir, &task);
        assert_eq!(run(&params), 0);
        let result = evidence(&dir);
        assert_eq!(result.status, "complete");
        let entry = &result.results[0];
        assert_eq!(entry.outcome, "fail");
        assert_eq!(entry.output_bytes, 3);
        assert!(
            entry.output_tail.len() as u64 <= entry.output_bytes,
            "tail {} inside declared {} bytes",
            entry.output_tail.len(),
            entry.output_bytes
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_sandbox_spec_wraps_every_command_in_the_prefix() {
        // The spec's argv_prefix leads each command — a neutral
        // wrapper proves the wiring end to end without a real bwrap.
        // Writing through `SandboxSpec` doubles as the launch↔verifier
        // round-trip: the runner serializes with the same type.
        let dir = fixture_dir("sandbox");
        let spec_path = dir.join("verify-sandbox.json");
        std::fs::create_dir_all(&dir).unwrap();
        let spec = SandboxSpec {
            format: SANDBOX_SPEC_FORMAT.to_string(),
            argv_prefix: vec![
                "/usr/bin/env".into(),
                "-i".into(),
                "PATH=/usr/bin:/bin".into(),
            ],
            argv_prefixes: vec![],
            relay_exe: None,
            dependency_mounts: vec![],
        };
        spec.write(&spec_path).unwrap();
        let task = task(vec![vec!["sh".into(), "-c".into(), "exit 0".into()]]);
        let mut params = stage(&dir, &task);
        params.sandbox = Some(spec_path);
        assert_eq!(run(&params), 0);
        let result = evidence(&dir);
        assert_eq!(result.status, "complete");
        assert_eq!(result.results[0].outcome, "pass");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_declared_egress_spec_without_relay_exe_refuses() {
        // The relay re-execs the verifier at the spec's bound path —
        // a spec that names egress but no relay_exe would leave every
        // command spawning an unbound binary, so the run refuses
        // before any command.
        let dir = fixture_dir("norelay");
        let spec_path = dir.join("verify-sandbox.json");
        std::fs::create_dir_all(&dir).unwrap();
        let spec = SandboxSpec {
            format: SANDBOX_SPEC_FORMAT.to_string(),
            argv_prefix: vec!["/usr/bin/env".into()],
            argv_prefixes: vec![],
            relay_exe: None,
            dependency_mounts: vec![],
        };
        spec.write(&spec_path).unwrap();
        let task = task(vec![vec!["sh".into(), "-c".into(), "exit 0".into()]]);
        let mut params = stage(&dir, &task);
        params.sandbox = Some(spec_path);
        params.egress_proxy = Some("http://127.0.0.1:9".into());
        assert_eq!(run(&params), 2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_malformed_sandbox_spec_refuses_before_any_command() {
        let dir = fixture_dir("badspec");
        let spec_path = dir.join("verify-sandbox.json");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(&spec_path, b"{\"format\":\"other\"}").unwrap();
        let task = task(vec![vec!["sh".into(), "-c".into(), "exit 0".into()]]);
        let mut params = stage(&dir, &task);
        params.sandbox = Some(spec_path);
        assert_eq!(run(&params), 2);
        assert!(
            !dir.join("out").join("verification.json").exists(),
            "no evidence is authored without a spec"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_declaration_bearing_spec_withholds_the_shared_prefix() {
        // #677: when the launch's per-command plan carries binds, the
        // spec emits `argv_prefix` empty — a reader that predates
        // `argv_prefixes` refuses at parse instead of silently running
        // the tree-bind-free read-only plan and minting verdicts for an
        // environment that was never applied. The current reader
        // accepts the spec and wraps every command in its own prefix.
        let dir = fixture_dir("withheld-prefix");
        let spec_path = dir.join("verify-sandbox.json");
        std::fs::create_dir_all(&dir).unwrap();
        let spec = SandboxSpec {
            format: SANDBOX_SPEC_FORMAT.to_string(),
            argv_prefix: vec![],
            argv_prefixes: vec![vec!["/usr/bin/env".into(), "-i".into()]],
            relay_exe: None,
            dependency_mounts: vec![],
        };
        spec.write(&spec_path).unwrap();
        let read =
            SandboxSpec::read(&spec_path).expect("per-command prefixes satisfy the spec contract");
        assert!(read.argv_prefix.is_empty());
        // The launch's own writer emits the same withheld shape — the
        // spec is read back through the wire contract, not the struct.
        let launch_spec = SandboxSpec::for_launch(
            &[PathBuf::from("dist")],
            vec!["/bwrap".into(), "--ro-bind".into()],
            vec![vec!["/bwrap".into(), "--bind".into()]],
            None,
            &[],
        );
        let launch_path = dir.join("verify-sandbox-launch.json");
        launch_spec.write(&launch_path).unwrap();
        let relaunch =
            SandboxSpec::read(&launch_path).expect("the launch-written withheld spec parses");
        assert!(relaunch.argv_prefix.is_empty());
        // Declaration-free and zero-command specs keep the shared
        // prefix — a pre-#678 reader must still parse them.
        let plain = SandboxSpec::for_launch(
            &[],
            vec!["/bwrap".into()],
            vec![vec!["/bwrap".into()]],
            None,
            &[],
        );
        assert_eq!(plain.argv_prefix, vec!["/bwrap".to_string()]);
        let idle = SandboxSpec::for_launch(
            &[PathBuf::from("dist")],
            vec!["/bwrap".into()],
            vec![],
            None,
            &[],
        );
        assert_eq!(idle.argv_prefix, vec!["/bwrap".to_string()]);
        let task = task(vec![vec!["sh".into(), "-c".into(), "exit 0".into()]]);
        let mut params = stage(&dir, &task);
        params.sandbox = Some(spec_path);
        assert_eq!(run(&params), 0);
        let result = evidence(&dir);
        assert_eq!(result.results[0].outcome, "pass");
        // A spec carrying neither prefix form stays unusable.
        let bare_path = dir.join("verify-sandbox-empty.json");
        SandboxSpec {
            format: SANDBOX_SPEC_FORMAT.to_string(),
            argv_prefix: vec![],
            argv_prefixes: vec![],
            relay_exe: None,
            dependency_mounts: vec![],
        }
        .write(&bare_path)
        .unwrap();
        assert!(SandboxSpec::read(&bare_path).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_verbose_command_set_records_bounded_evidence() {
        // The negotiated output cap bounds each command's capture,
        // not the collected body: commands whose combined tails
        // exceed MAX_VERIFY_RESULT_BYTES still land parseable
        // evidence — the retained windows trim to fit while
        // output_bytes stays the honest total, so collection never
        // sees an over-bound verification.json.
        let dir = fixture_dir("verbose");
        let mut task = task(vec![
            vec!["sh".into(), "-c".into(), "yes a | head -c 800000".into()],
            vec!["sh".into(), "-c".into(), "yes b | head -c 800000".into()],
        ]);
        task.bounds.output_cap_bytes = 8 * 1024 * 1024;
        let params = stage(&dir, &task);
        assert_eq!(run(&params), 0);
        let bytes = std::fs::read(dir.join("out").join("verification.json")).unwrap();
        assert!(
            bytes.len() as u64 <= MAX_VERIFY_RESULT_BYTES,
            "the collected member fits the wire result bound: {} bytes",
            bytes.len()
        );
        let result = VerifyResultV1::parse(&bytes, 64).unwrap();
        assert_eq!(result.status, "complete");
        assert_eq!(result.results.len(), 2);
        for entry in &result.results {
            assert_eq!(entry.outcome, "pass");
            assert_eq!(entry.output_bytes, 800_000);
            assert!(
                (entry.output_tail.len() as u64) < entry.output_bytes,
                "the retained window trims while the true total stays honest"
            );
            assert!(!entry.output_tail.is_empty());
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_long_noisy_test_failure_retains_its_identity_within_the_result_bound() {
        // #913: the failing TAP line sits ~0.7 MB into a 1.5 MB log —
        // far outside the retained trailing window once two commands
        // share the result bound. The stored evidence must still carry
        // the failing test identity alongside the hidden summary tail.
        let dir = fixture_dir("long-failure-identity");
        let noisy_fail = "head -c 700000 /dev/zero | tr '\\0' x; \
            printf '\\nnot ok 1 - long noisy failing test\\n'; \
            head -c 800000 /dev/zero | tr '\\0' y; \
            printf '\\n# tests 2\\n# pass 1\\n# fail 1\\n'; exit 1";
        let mut task = task(vec![
            vec!["sh".into(), "-c".into(), noisy_fail.into()],
            vec!["sh".into(), "-c".into(), "exit 0".into()],
        ]);
        task.bounds.output_cap_bytes = 8 * 1024 * 1024;
        let params = stage(&dir, &task);
        assert_eq!(run(&params), 0);
        let bytes = std::fs::read(dir.join("out").join("verification.json")).unwrap();
        assert!(
            bytes.len() as u64 <= MAX_VERIFY_RESULT_BYTES,
            "the collected member fits the wire result bound: {} bytes",
            bytes.len()
        );
        let result = VerifyResultV1::parse(&bytes, 64).unwrap();
        assert_eq!(result.status, "complete");
        assert_eq!(result.results[0].outcome, "fail");
        let kept = &result.results[0].output_tail;
        assert!(
            kept.contains("not ok 1 - long noisy failing test"),
            "the failing test identity survives retention: {kept:?}"
        );
        assert!(kept.contains("# fail 1"), "summary stays: {kept:?}");
        assert!(
            kept.len() as u64 <= result.results[0].output_bytes,
            "excerpt stays inside the command's honest output byte count"
        );
        assert_eq!(result.results[1].outcome, "pass");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn failure_identity_scan_stays_inside_the_negotiated_output_cap() {
        // #917 shadow verdict: a task that negotiated a 64 KiB output
        // cap must not make the verifier scan up to the 8 MiB ceiling
        // or inject identities from beyond the declared capture.
        let dir = fixture_dir("identity-cap");
        let script = "printf 'not ok 1 - early within cap\\n'; \
            head -c 65536 /dev/zero | tr '\\0' a; \
            printf '\\nnot ok 2 - beyond scan cap\\n'; \
            head -c 131072 /dev/zero | tr '\\0' b; exit 1";
        let task = task(vec![vec!["sh".into(), "-c".into(), script.into()]]);
        assert_eq!(task.bounds.output_cap_bytes, 64 * 1024);
        let params = stage(&dir, &task);
        assert_eq!(run(&params), 0);
        let result = evidence(&dir);
        assert_eq!(result.status, "complete");
        let entry = &result.results[0];
        assert_eq!(entry.outcome, "fail");
        assert!(
            entry.output_bytes > 2 * 65536,
            "the log spans past the scan cap: {}",
            entry.output_bytes
        );
        assert!(
            entry.output_tail.contains("not ok 1 - early within cap"),
            "an identity inside the negotiated cap is retained: {:?}",
            &entry.output_tail[..entry.output_tail.len().min(200)]
        );
        assert!(
            !entry.output_tail.contains("beyond scan cap"),
            "an identity past the negotiated cap is never injected"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_redriven_attempt_never_attributes_a_prior_log_to_this_command() {
        // #917 shadow verdict: the per-command log path is reused across
        // attempts. A contained command can fchmod its inherited log fd
        // read-only, so on a re-driven attempt `File::create` would fail
        // while the stale regular log stays readable. The verifier clears
        // the path before running and only reads a log this attempt
        // produced, so the prior failure is never recorded as current
        // evidence and the fresh attempt runs normally.
        let dir = fixture_dir("stale-log");
        let task = task(vec![vec!["sh".into(), "-c".into(), "exit 0".into()]]);
        let params = stage(&dir, &task);
        let stale = params.out_dir.join("verify-cmd-0.log");
        std::fs::write(&stale, "not ok 1 - previous attempt failure\n# fail 1\n").unwrap();
        let mut perms = std::fs::metadata(&stale).unwrap().permissions();
        std::os::unix::fs::PermissionsExt::set_mode(&mut perms, 0o444);
        std::fs::set_permissions(&stale, perms).unwrap();
        assert_eq!(run(&params), 0);
        let result = evidence(&dir);
        assert_eq!(result.status, "complete");
        let entry = &result.results[0];
        assert_eq!(entry.outcome, "pass");
        assert_eq!(
            entry.output_bytes, 0,
            "a fresh empty log, not the stale file's length"
        );
        assert!(
            !entry.output_tail.contains("previous attempt failure"),
            "stale output is never attributed to the current command: {:?}",
            entry.output_tail
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_spawn_failure_after_a_prior_log_records_no_stale_evidence() {
        // Same re-driven shape with a command that cannot spawn: the log
        // this attempt creates stays empty, and the stale prior content
        // must not become current output or failure identities.
        let dir = fixture_dir("stale-log-spawn-fail");
        let task = task(vec![vec!["/nonexistent-verify-bin-7c1d".into()]]);
        let params = stage(&dir, &task);
        let stale = params.out_dir.join("verify-cmd-0.log");
        std::fs::write(&stale, "not ok 1 - previous attempt failure\n# fail 1\n").unwrap();
        let mut perms = std::fs::metadata(&stale).unwrap().permissions();
        std::os::unix::fs::PermissionsExt::set_mode(&mut perms, 0o444);
        std::fs::set_permissions(&stale, perms).unwrap();
        assert_eq!(run(&params), 0);
        let result = evidence(&dir);
        assert_eq!(result.status, "complete");
        let entry = &result.results[0];
        assert_eq!(entry.outcome, "unavailable");
        assert_eq!(entry.output_bytes, 0);
        assert!(
            !entry.output_tail.contains("previous attempt failure"),
            "stale output is never attributed to the failed spawn: {:?}",
            entry.output_tail
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_tail_only_failure_identity_survives_the_result_share_trim() {
        // #917 shadow verdict: a failure identity inside the captured
        // tail but outside the prefix scan must still be retained when
        // `render_body` shrinks each command's `output_tail` to its
        // equal share of the 1 MiB result bound.
        let dir = fixture_dir("tail-only-identity");
        let script = "head -c 80000 /dev/zero | tr '\\0' x; \
            printf '\\nnot ok 1 - tail-only failure\\n'; \
            head -c 30000 /dev/zero | tr '\\0' y; \
            printf '\\n# tests 2\\n# pass 1\\n# fail 1\\n'; exit 1";
        let padding = "p".repeat(3000);
        let mut argvs = vec![vec![
            "sh".into(),
            "-c".into(),
            script.into(),
            padding.clone(),
        ]];
        for _ in 1..64 {
            argvs.push(vec![
                "sh".into(),
                "-c".into(),
                "exit 0".into(),
                padding.clone(),
            ]);
        }
        let task = task(argvs);
        assert_eq!(task.bounds.output_cap_bytes, 64 * 1024);
        let params = stage(&dir, &task);
        assert_eq!(run(&params), 0);
        let bytes = std::fs::read(dir.join("out").join("verification.json")).unwrap();
        assert!(
            bytes.len() as u64 <= MAX_VERIFY_RESULT_BYTES,
            "the collected member fits the wire result bound: {} bytes",
            bytes.len()
        );
        let result = VerifyResultV1::parse(&bytes, 64).unwrap();
        assert_eq!(result.status, "complete");
        let entry = &result.results[0];
        assert_eq!(entry.outcome, "fail");
        assert!(
            entry.output_bytes > 100_000,
            "the identity sits past the prefix scan: {}",
            entry.output_bytes
        );
        assert!(
            entry.output_tail.contains("not ok 1 - tail-only failure"),
            "an identity captured in the tail survives the share trim: {:?}",
            &entry.output_tail[..entry.output_tail.len().min(400)]
        );
        assert!(
            entry.output_tail.contains("# fail 1"),
            "the summary identity survives too: {:?}",
            &entry.output_tail[..entry.output_tail.len().min(400)]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn endpoint_timeout_records_millisecond_detail_separate_from_raw_tail() {
        // #917 shadow verdict: the endpoint's timeout reason is the
        // `detail` member (`runner exceeded <ms>ms`), not a prefix on
        // `output_tail`; remote collection joins them after the
        // bounded body is collected.
        let dir = fixture_dir("timeout-detail");
        let script = "printf 'not ok 1 - timeout identity\\n'; \
            head -c 70000 /dev/zero | tr '\\0' x; sleep 5";
        let mut task = task(vec![vec!["sh".into(), "-c".into(), script.into()]]);
        task.bounds.per_command_timeout_ms = 500;
        let params = stage(&dir, &task);
        assert_eq!(run(&params), 0);
        let result = evidence(&dir);
        assert_eq!(result.status, "complete");
        let entry = &result.results[0];
        assert_eq!(entry.outcome, "inconclusive");
        assert_eq!(entry.detail, "runner exceeded 500ms");
        assert!(
            !entry.output_tail.starts_with("runner exceeded"),
            "the synthetic diagnostic stays in detail, not output_tail"
        );
        assert!(
            entry.output_tail.contains("not ok 1 - timeout identity"),
            "the failure identity is retained ahead of the tail"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_lint_failure_retains_its_typescript_diagnostic() {
        let dir = fixture_dir("lint-identity");
        let task = task(vec![vec![
            "sh".into(),
            "-c".into(),
            "printf \"src/worker.ts(42,7): error TS6133: 'outDir' is declared but its value is never read.\\n\"; exit 1"
                .into(),
        ]]);
        let params = stage(&dir, &task);
        assert_eq!(run(&params), 0);
        let result = evidence(&dir);
        assert_eq!(result.results[0].outcome, "fail");
        assert!(
            result.results[0].output_tail.contains("error TS6133"),
            "lint diagnostic survives: {:?}",
            result.results[0].output_tail
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn evidence_members_alone_over_the_bound_refuse_bounded() {
        // The floor: fixed members alone — a maximal argv echo plus
        // bounded details — over the wire bound yields a `refused`
        // verdict with per-command results withheld: bounded,
        // parseable evidence, never an oversized collection member.
        let dir = fixture_dir("floor");
        let argv: Vec<String> = (0..32).map(|i| "x".repeat(1000) + &i.to_string()).collect();
        let mut task = task(vec![argv]);
        task.bounds.output_cap_bytes = 64 * 1024;
        let environment = VerifyEnvironmentReport {
            profile_id: task.environment.profile_id.clone(),
            enforcement: "hygiene".into(),
            egress_hosts: vec![],
            toolchain_digest: None,
            cache_digests: vec![],
            writable_paths: vec![],
            dependency_mounts: vec![],
        };
        let results: Vec<VerifyCommandEvidence> = (0..64)
            .map(|_| VerifyCommandEvidence {
                argv_digest: verify_argv_digest(&task.argv[0]).unwrap(),
                argv: task.argv[0].clone(),
                outcome: "pass".into(),
                detail: "d".repeat(MAX_DIAGNOSTIC_CHARS),
                exit_code: Some(0),
                signal: None,
                elapsed_ms: 1,
                output_bytes: 4,
                output_digest: item_content_digest(b"tail".as_slice()),
                output_tail: "tail".into(),
            })
            .collect();
        let command_set_digest = verify_command_set_digest(&task.argv).unwrap();
        let body = render_body(
            &task,
            &command_set_digest,
            &environment,
            "complete",
            None,
            &results,
            &[],
        )
        .unwrap();
        assert!(
            body.len() as u64 <= MAX_VERIFY_RESULT_BYTES,
            "the floor still lands inside the bound: {} bytes",
            body.len()
        );
        let result = VerifyResultV1::parse(&body, 64).unwrap();
        assert_eq!(result.status, "refused");
        assert!(result.results.is_empty());
        assert!(
            result
                .refusal_reason
                .as_deref()
                .unwrap_or_default()
                .contains("result bound")
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_unspawnable_command_records_unavailable_without_losing_siblings() {
        // A command the machinery never ran is `unavailable` — the
        // honest operational outcome (#602 Stage C, M06/M16). The
        // collector's own parse must admit it: before the vocabulary
        // landed in the wire validator, one operational failure made
        // the whole body unparseable and took the sibling's real
        // verdict down with it.
        let dir = fixture_dir("unavailable");
        let task = task(vec![
            vec!["sh".into(), "-c".into(), "exit 0".into()],
            vec!["/nonexistent-verify-bin-9f2c".into()],
        ]);
        let params = stage(&dir, &task);
        assert_eq!(run(&params), 0);
        let result = evidence(&dir);
        assert_eq!(result.status, "complete");
        assert_eq!(result.results.len(), 2);
        assert_eq!(result.results[0].outcome, "pass");
        let entry = &result.results[1];
        assert_eq!(entry.outcome, "unavailable");
        assert_eq!(entry.exit_code, None);
        assert_eq!(entry.signal, None);
        assert!(
            entry.detail.starts_with("spawn:"),
            "the operational class survives in detail: {:?}",
            entry.detail
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_multi_byte_tail_keeps_the_largest_fitting_window() {
        // The retained window is the largest suffix whose canonical
        // cost fits the share — a probe landing inside a multi-byte
        // char must not shrink it past a feasible boundary start.
        assert_eq!(retained_tail("ééé", 4), "éé");
        assert_eq!(retained_tail("ééé", 2), "é");
        assert_eq!(retained_tail("ééé", 1), "");
        assert_eq!(retained_tail("ééé", 6), "ééé");
        // A probe rounding *up* to a boundary inside a multi-byte char
        // still lands the smallest feasible start.
        assert_eq!(retained_tail("aéa", 2), "a");
        assert_eq!(retained_tail("ああ", 3), "あ");
        // Escaped members cost their wire rendering: `\n` renders as
        // `\u000a` (6 bytes) under the canonical form.
        assert_eq!(retained_tail("ab\n", 6), "\n");
        assert_eq!(retained_tail("ab\n", 7), "b\n");
        assert_eq!(retained_tail("ab\n", 8), "ab\n");
    }
}
