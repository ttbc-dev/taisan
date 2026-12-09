//! #672 evidence tool: mint a `taisan.verify-sandbox/1` spec through
//! the same code path the remote verify launch uses —
//! `verify_mounts::check_writable_paths`,
//! `verify_mounts::resolve_dependency_mounts`,
//! `verify_mounts::materialize_mountpoints`,
//! `Runner::verify_command_plan`, `containment::plan_denial`, and
//! `containment::bwrap_args` — so a `taisan-verifier run --sandbox`
//! invocation on a Linux/bwrap host exercises the real mount-plan
//! shape the launch path emits, not a hand-written approximation.
//!
//! Usage:
//!   mint_verify_spec \
//!     --workspace <dir> --commit <sha> --bwrap <path> \
//!     --scratch-root <dir> --out <dir> --gitconfig <path> \
//!     --mask-root <dir> --commands <n> --spec-out <path> \
//!     [--writable <rel>]... [--dep <tree_path=key_file=source_root>]... \
//!     [--toolchain <dir>] [--cache <dir>]... [--relay-exe <path>]
//!
//! `--dep` repeats one `tree_path=key_file=source_root` triple per
//! installation declaration — the same `DependencyMountDecl` the
//! endpoint config parses.

use std::path::{Path, PathBuf};

use workloop_executor::runner::Runner;
use workloop_executor::verify_run::{SANDBOX_SPEC_FORMAT, SandboxSpec};

struct Args {
    workspace: PathBuf,
    commit: String,
    bwrap: PathBuf,
    scratch_root: PathBuf,
    out: PathBuf,
    gitconfig: PathBuf,
    mask_root: PathBuf,
    commands: usize,
    spec_out: PathBuf,
    writable: Vec<String>,
    deps: Vec<workloop_exec::verify_mounts::DependencyMountDecl>,
    toolchain: Option<PathBuf>,
    caches: Vec<PathBuf>,
    relay_exe: Option<PathBuf>,
}

fn parse() -> Result<Args, String> {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let mut args = Args {
        workspace: PathBuf::new(),
        commit: String::new(),
        bwrap: PathBuf::new(),
        scratch_root: PathBuf::new(),
        out: PathBuf::new(),
        gitconfig: PathBuf::new(),
        mask_root: PathBuf::new(),
        commands: 0,
        spec_out: PathBuf::new(),
        writable: Vec::new(),
        deps: Vec::new(),
        toolchain: None,
        caches: Vec::new(),
        relay_exe: None,
    };
    let mut i = 0;
    while i < argv.len() {
        let value = argv
            .get(i + 1)
            .ok_or_else(|| format!("{} requires a value", argv[i]))?;
        match argv[i].as_str() {
            "--workspace" => args.workspace = PathBuf::from(value),
            "--commit" => args.commit = value.clone(),
            "--bwrap" => args.bwrap = PathBuf::from(value),
            "--scratch-root" => args.scratch_root = PathBuf::from(value),
            "--out" => args.out = PathBuf::from(value),
            "--gitconfig" => args.gitconfig = PathBuf::from(value),
            "--mask-root" => args.mask_root = PathBuf::from(value),
            "--commands" => {
                args.commands = value.parse().map_err(|_| "--commands: not a number")?
            }
            "--spec-out" => args.spec_out = PathBuf::from(value),
            "--writable" => args.writable.push(value.clone()),
            "--dep" => {
                // Three separate values so `=` inside a grammar-legal
                // tree_path/key_file/source_root is inexpressible no
                // longer — positional args carry it verbatim.
                let key_file = argv.get(i + 2).ok_or_else(|| {
                    "--dep expects three values: <tree_path> <key_file> <source_root>".to_string()
                })?;
                let source_root = argv.get(i + 3).ok_or_else(|| {
                    "--dep expects three values: <tree_path> <key_file> <source_root>".to_string()
                })?;
                args.deps
                    .push(workloop_exec::verify_mounts::DependencyMountDecl {
                        tree_path: value.clone(),
                        key_file: key_file.clone(),
                        source_root: PathBuf::from(source_root),
                    });
                i += 2;
            }
            "--toolchain" => args.toolchain = Some(PathBuf::from(value)),
            "--cache" => args.caches.push(PathBuf::from(value)),
            "--relay-exe" => args.relay_exe = Some(PathBuf::from(value)),
            other => return Err(format!("unknown argument {other:?}")),
        }
        i += 2;
    }
    if args.workspace.as_os_str().is_empty()
        || args.commit.is_empty()
        || args.bwrap.as_os_str().is_empty()
        || args.scratch_root.as_os_str().is_empty()
        || args.out.as_os_str().is_empty()
        || args.gitconfig.as_os_str().is_empty()
        || args.mask_root.as_os_str().is_empty()
        || args.commands == 0
        || args.spec_out.as_os_str().is_empty()
    {
        return Err(
            "required: --workspace --commit --bwrap --scratch-root --out \
             --gitconfig --mask-root --commands --spec-out"
                .into(),
        );
    }
    Ok(args)
}

fn main() {
    let args = match parse() {
        Ok(args) => args,
        Err(detail) => {
            eprintln!("mint_verify_spec: {detail}");
            std::process::exit(2);
        }
    };
    if let Err(detail) = run(&args) {
        eprintln!("mint_verify_spec: {detail}");
        std::process::exit(1);
    }
}

fn run(args: &Args) -> Result<(), String> {
    // The produced commit's tracked tree is the collision authority —
    // the same resolution the remote launch performs.
    let git_dir = args.workspace.join(".git");
    let writable_rels =
        workloop_exec::verify_mounts::check_writable_paths(&git_dir, &args.commit, &args.writable)
            .map_err(|reason| format!("verification.writable_paths: {reason}"))?;
    let dep_mounts = workloop_exec::verify_mounts::resolve_dependency_mounts(
        &git_dir,
        &args.commit,
        &args.deps,
        &writable_rels,
    )
    .map_err(|reason| format!("verification.dependency_mounts: {reason}"))?;

    let mut bind_rels = writable_rels.clone();
    bind_rels.extend(
        dep_mounts
            .iter()
            .map(|mount| PathBuf::from(&mount.tree_path)),
    );
    workloop_exec::verify_mounts::materialize_mountpoints(&args.workspace, &bind_rels)
        .map_err(|reason| format!("verification.mount_setup_failed: {reason}"))?;

    let scratch_out = args.scratch_root.join("verify-env");
    std::fs::create_dir_all(&scratch_out).map_err(|e| format!("verify scratch dir: {e}"))?;

    let extra_binds: Vec<PathBuf> = args.relay_exe.iter().cloned().collect();
    // The shared legacy prefix renders the tree-bind-free plan — a
    // reader that predates `argv_prefixes` gets exactly the old
    // read-only behavior, never a shared scratch bind.
    let base_plan = Runner::verify_command_plan(
        &args.workspace,
        &scratch_out,
        &args.gitconfig,
        None,
        args.toolchain.clone(),
        args.caches.clone(),
        vec![],
        extra_binds.clone(),
        vec![],
        args.mask_root.clone(),
    );
    if let Some(reason) = workloop_exec::containment::plan_denial(&base_plan) {
        return Err(format!("mount plan denied: {reason}"));
    }
    let base_prefix = workloop_exec::containment::bwrap_args(
        &args.bwrap,
        &base_plan,
        &[],
        workloop_exec::containment::SANDBOX_WORKSPACE,
    );

    // One plan per command — each carries that command's own `out`
    // dir and writable-scratch tree binds, matching the launch path
    // verbatim.
    let mut argv_prefixes = Vec::with_capacity(args.commands);
    for i in 0..args.commands {
        let command_out = scratch_out.join(format!("cmd-{i}"));
        let scratch_i = args.out.join(format!("verify-scratch-{i}"));
        // Fresh per attempt — mirrors the launch path's wipe,
        // including its symlink branch: a dangling link reports
        // `exists() == false` yet still blocks `create_dir_all`.
        for stale in [&scratch_i, &command_out] {
            match std::fs::symlink_metadata(stale) {
                Ok(meta) if meta.file_type().is_symlink() => {
                    std::fs::remove_file(stale)
                        .map_err(|e| format!("verify scratch reset: {e}"))?;
                }
                Ok(_) => {
                    std::fs::remove_dir_all(stale)
                        .map_err(|e| format!("verify scratch reset: {e}"))?;
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(format!("verify scratch reset: {e}")),
            }
        }
        let mut binds: Vec<workloop_exec::containment::TreeBind> =
            Vec::with_capacity(bind_rels.len());
        for rel in &writable_rels {
            let host = scratch_i.join("tree").join(rel);
            std::fs::create_dir_all(&host)
                .map_err(|e| format!("writable scratch {}: {e}", host.display()))?;
            let host = host.canonicalize().unwrap_or(host);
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
            binds.push(workloop_exec::containment::TreeBind {
                host,
                dest: Path::new(workloop_exec::containment::SANDBOX_WORKSPACE).join(rel),
                writable: true,
            });
        }
        for mount in &dep_mounts {
            binds.push(workloop_exec::containment::TreeBind {
                host: mount.source.clone(),
                dest: Path::new(workloop_exec::containment::SANDBOX_WORKSPACE)
                    .join(&mount.tree_path),
                writable: false,
            });
        }
        std::fs::create_dir_all(&command_out)
            .map_err(|e| format!("verify command out dir: {e}"))?;
        let plan = Runner::verify_command_plan(
            &args.workspace,
            &command_out,
            &args.gitconfig,
            None,
            args.toolchain.clone(),
            args.caches.clone(),
            vec![],
            extra_binds.clone(),
            binds,
            args.mask_root.clone(),
        );
        if let Some(reason) = workloop_exec::containment::plan_denial(&plan) {
            return Err(format!("mount plan denied: {reason}"));
        }
        argv_prefixes.push(workloop_exec::containment::bwrap_args(
            &args.bwrap,
            &plan,
            &[],
            workloop_exec::containment::SANDBOX_WORKSPACE,
        ));
    }

    let spec = SandboxSpec {
        format: SANDBOX_SPEC_FORMAT.to_string(),
        argv_prefix: base_prefix,
        argv_prefixes,
        relay_exe: args
            .relay_exe
            .as_ref()
            .map(|p| p.to_string_lossy().into_owned()),
        dependency_mounts: dep_mounts
            .iter()
            .map(
                |mount| workloop_core::executor::VerifyDependencyMountReport {
                    tree_path: mount.tree_path.clone(),
                    key_file: mount.key_file.clone(),
                    key_sha256: mount.key_sha256.clone(),
                    content_digest: mount.content_digest.clone(),
                },
            )
            .collect(),
    };
    spec.write(&args.spec_out)
        .map_err(|e| format!("verify sandbox spec: {e}"))?;
    println!("{}", args.spec_out.display());
    Ok(())
}
