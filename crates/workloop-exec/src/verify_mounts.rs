//! Shared verification mount machinery (#672): the path validation,
//! tracked-tree collision checks, dependency-mount resolution, and
//! mount-point materialization both verification runners — the
//! coordinator-side per-command runner (`handoff`) and the remote
//! endpoint's verify launch (`workloop-executor`) — apply identically,
//! so a declaration can never resolve to different permissions on the
//! two paths.
//!
//! The produced commit's `git ls-tree` output is the authority for
//! tracked content — never filesystem existence alone: an untracked
//! tree entry can be materialized as a mount point, but a tracked one
//! refuses before launch rather than being shadowed by a bind.

use std::path::{Path, PathBuf};

use workloop_core::domain::validate_verification_writable_paths;

/// One installation-owned dependency mount declaration (#672): the
/// provisioned subtree under `source_root` keyed by the workspace's
/// `key_file` content digest binds read-only at `tree_path` inside the
/// workspace — `node_modules` as a read-only dependency input, never a
/// writable output. The grammar is toolchain-agnostic; nothing here
/// knows npm. The type itself lives in `workloop_core::domain` so
/// every configuration face — coordinator installation record,
/// remote endpoint config — resolves the same declaration shape.
pub use workloop_core::domain::DependencyMountDecl;

/// One resolved dependency mount: the validated destination, the
/// provisioned source, and the key material the mount was selected by
/// — everything the environment report binds.
#[derive(Debug, Clone)]
pub struct ResolvedDependencyMount {
    /// Normalized relative in-tree destination.
    pub tree_path: String,
    pub key_file: String,
    /// `sha256` over the workspace's `key_file` bytes (hex).
    pub key_sha256: String,
    /// The provisioned subtree bound at the destination.
    pub source: PathBuf,
    /// `verification_path_digest` over the provisioned subtree — the
    /// measured identity the environment evidence binds.
    pub content_digest: String,
}

/// The supervisor's own git invocations run under the same sealed
/// rules the supervisor's workspace path applies (#672): an
/// allowlisted environment, no prompting, `file`-only transport —
/// worker-controlled repository content never reaches the runner's
/// ambient configuration.
fn git_env() -> workloop_core::ports::WorkerEnv {
    let mut env = crate::bounded::selector_env();
    env.vars.push(("GIT_TERMINAL_PROMPT".into(), "0".into()));
    env.vars.push(("GIT_ALLOW_PROTOCOL".into(), "file".into()));
    env.vars.push(("GIT_CONFIG_NOSYSTEM".into(), "1".into()));
    env
}

const GIT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// `git ls-tree -r -t -z` emits ~100 bytes per tracked entry — 16 MiB
/// covers trees far past any real produced commit (~150k entries)
/// while a hostile object set cannot grow the runner's memory
/// unboundedly.
const LS_TREE_BOUNDS: crate::bounded::ExchangeBounds = crate::bounded::ExchangeBounds {
    max_stdin: 0,
    max_stdout: 16 * 1024 * 1024,
    max_stderr: 8 * 1024,
};

/// A key file is lockfile-class content — 8 MiB is generous for the
/// largest real lockfiles while a giant blob refuses rather than
/// buffering into memory.
const KEY_FILE_BOUNDS: crate::bounded::ExchangeBounds = crate::bounded::ExchangeBounds {
    max_stdin: 0,
    max_stdout: 8 * 1024 * 1024,
    max_stderr: 8 * 1024,
};

/// One bounded git invocation: capped drains, owned process group,
/// deadline — a worker-controlled repository gets a typed refusal,
/// never an unbounded buffer or a child the bound cannot stop.
fn git_out(
    args: &[&str],
    git_dir: &Path,
    bounds: crate::bounded::ExchangeBounds,
    what: &str,
) -> Result<Vec<u8>, String> {
    let argv: Vec<String> = std::iter::once("git".to_string())
        .chain([
            "--git-dir".to_string(),
            git_dir.to_string_lossy().into_owned(),
        ])
        .chain(args.iter().map(|s| s.to_string()))
        .collect();
    match crate::bounded::exchange(&argv, git_dir, &git_env(), &[], &bounds, GIT_TIMEOUT) {
        Ok(out) if out.exit_code == Some(0) => Ok(out.stdout),
        Ok(out) => Err(format!("{what}: git exited {:?}", out.exit_code)),
        Err(crate::bounded::ExchangeError::OutputOverflow) => Err(format!(
            "{what}: git output exceeds the {} byte bound",
            bounds.max_stdout
        )),
        Err(e) => Err(format!("{what}: git: {e:?}")),
    }
}

/// The tracked content of one commit: file/symlink entries, tracked
/// directory entries, and the tracked-symlink set — the collision
/// authority `check_*` rules evaluate declared paths against.
#[derive(Default)]
struct TrackedTree {
    /// Every tracked blob/submodule path.
    files: std::collections::BTreeSet<String>,
    /// Every tracked directory path (`-t` tree entries).
    dirs: std::collections::BTreeSet<String>,
    /// Every tracked symlink path (mode 120000) — a path component
    /// resolving through one is refused outright.
    symlinks: std::collections::BTreeSet<String>,
}

fn tracked_tree(git_dir: &Path, commit: &str) -> Result<TrackedTree, String> {
    // `-r` recurses, `-t` keeps tree entries, `-z` makes the output
    // byte-exact — a path containing a newline or a quote cannot
    // smuggle a second record past the parser.
    let output = git_out(
        &["ls-tree", "-r", "-t", "-z", commit],
        git_dir,
        LS_TREE_BOUNDS,
        "git ls-tree",
    )?;
    let mut tree = TrackedTree {
        files: std::collections::BTreeSet::new(),
        dirs: std::collections::BTreeSet::new(),
        symlinks: std::collections::BTreeSet::new(),
    };
    for record in output.split(|b| *b == 0) {
        if record.is_empty() {
            continue;
        }
        // `<mode> <type> <object>\t<path>` — the path is raw bytes; a
        // non-UTF-8 path can never equal a declared (UTF-8) string, so
        // lossy decoding only widens a refusal, never opens a hole.
        let Some(tab) = record.iter().position(|b| *b == b'\t') else {
            return Err("git ls-tree: unparseable record".into());
        };
        let meta = String::from_utf8_lossy(&record[..tab]).into_owned();
        let path = String::from_utf8_lossy(&record[tab + 1..]).into_owned();
        let mode = meta.split(' ').next().unwrap_or_default();
        let kind = meta.split(' ').nth(1).unwrap_or_default();
        match kind {
            "tree" => {
                tree.dirs.insert(path);
            }
            _ if mode == "120000" => {
                tree.symlinks.insert(path.clone());
                tree.files.insert(path);
            }
            _ => {
                tree.files.insert(path);
            }
        }
    }
    Ok(tree)
}

/// Every proper ancestor of `path` as path strings (`a/b/c` →
/// `["a", "a/b"]`).
fn ancestors(path: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut offset = 0;
    while let Some(pos) = path[offset..].find('/') {
        let end = offset + pos;
        out.push(&path[..end]);
        offset = end + 1;
    }
    out
}

/// Validate a normalized path set against the tracked tree (#672):
/// nothing declared may shadow a tracked input — an exact match, an
/// ancestor of a tracked path (the mount would cover it), a path
/// beneath a tracked file, or any component resolving through a
/// tracked symlink.
fn check_against_tree(tree: &TrackedTree, paths: &[String], what: &str) -> Result<(), String> {
    for path in paths {
        if tree.files.contains(path) || tree.dirs.contains(path) || tree.symlinks.contains(path) {
            return Err(format!(
                "{what} {path:?} collides with a tracked input — \
                 a mount there would shadow source under verification"
            ));
        }
        for ancestor in ancestors(path) {
            if tree.files.contains(ancestor) || tree.symlinks.contains(ancestor) {
                return Err(format!(
                    "{what} {path:?} descends from tracked entry {ancestor:?} — \
                     it cannot become a mount point"
                ));
            }
        }
        for tracked in tree.files.iter().chain(tree.dirs.iter()) {
            if tracked.starts_with(&format!("{path}/")) {
                return Err(format!(
                    "{what} {path:?} is an ancestor of tracked path {tracked:?} — \
                     a mount there would shadow source under verification"
                ));
            }
        }
    }
    Ok(())
}

/// Validate the declared writable paths for `commit` in `git_dir` and
/// return the normalized relative destinations (#672). Grammar
/// refusals come first (the same rules admission applied — defense in
/// depth for locally-staged tasks), then the tracked-tree collision
/// rules; either class is a typed refusal, never a rewrite.
pub fn check_writable_paths(
    git_dir: &Path,
    commit: &str,
    declared: &[String],
) -> Result<Vec<PathBuf>, String> {
    let normalized = validate_verification_writable_paths(declared)?;
    if normalized.is_empty() {
        return Ok(Vec::new());
    }
    let tree = tracked_tree(git_dir, commit)?;
    check_against_tree(&tree, &normalized, "writable path")?;
    Ok(normalized.into_iter().map(PathBuf::from).collect())
}

/// The coordinator-staged overlay inputs a declared mount destination
/// must not shadow (#672): workspace-items entries split by kind —
/// directories are containers a mount may descend beneath, files are
/// the content it must never cover. Mirrors the tracked tree's
/// files/dirs split so a staged directory is not misread as a file.
#[derive(Debug, Default)]
pub struct StagedInputs {
    /// Staged regular files (relative workspace paths).
    pub files: Vec<String>,
    /// Staged directories (relative workspace paths).
    pub dirs: Vec<String>,
}

/// The same shadow rules against coordinator-staged overlay inputs
/// (#672): workspace-items entries are untracked content a mount
/// would still cover. A declared destination equal to, ancestor of,
/// or descending from a staged file refuses; a destination beneath a
/// staged directory resolves — the same contract `check_against_tree`
/// applies to the tracked tree.
pub fn check_against_staged(
    staged: &StagedInputs,
    dests: &[String],
    what: &str,
) -> Result<(), String> {
    if (staged.files.is_empty() && staged.dirs.is_empty()) || dests.is_empty() {
        return Ok(());
    }
    let mut tree = TrackedTree::default();
    for rel in &staged.files {
        tree.files.insert(rel.clone());
        for ancestor in ancestors(rel) {
            tree.dirs.insert(ancestor.to_string());
        }
    }
    for rel in &staged.dirs {
        tree.dirs.insert(rel.clone());
        for ancestor in ancestors(rel) {
            tree.dirs.insert(ancestor.to_string());
        }
    }
    check_against_tree(&tree, dests, what)
}

/// Resolve the installation's dependency-mount declarations against
/// the produced commit (#672): the key material is read from the
/// commit itself — `git show <commit>:<key_file>` — so the selector is
/// authoritative tracked content, never whatever a symlink or checkout
/// state would hand a filesystem read. A declaration whose `key_file`
/// is absent from the commit simply does not provision — nothing
/// mounts. A `key_file` present but unprovisioned is a provisioning
/// failure — the typed refusal distinguishes environment from verdict.
/// Each resolved destination then takes the same tracked-tree and
/// cross-declaration collision rules writable paths get, plus the
/// writable set it must not nest with.
pub fn resolve_dependency_mounts(
    git_dir: &Path,
    commit: &str,
    decls: &[DependencyMountDecl],
    writable_paths: &[PathBuf],
) -> Result<Vec<ResolvedDependencyMount>, String> {
    if decls.is_empty() {
        return Ok(Vec::new());
    }
    let tree = tracked_tree(git_dir, commit)?;
    let mut resolved = Vec::with_capacity(decls.len());
    for decl in decls {
        // Grammar checks re-run host-side — a config member that
        // slipped past validation refuses here, never mounts.
        let dest = workloop_core::domain::validate_verification_writable_path(&decl.tree_path)
            .map_err(|e| format!("dependency mount tree_path: {e}"))?;
        let key = workloop_core::domain::validate_verification_writable_path(&decl.key_file)
            .map_err(|e| format!("dependency mount key_file: {e}"))?;
        if !decl.source_root.is_absolute() {
            return Err("dependency mount source_root is not absolute".into());
        }
        if decl.source_root.is_symlink() {
            return Err(format!(
                "dependency mount source_root {} is a symlink",
                decl.source_root.display()
            ));
        }
        // The tracked tree classifies the key file before any read:
        // a regular blob is selectable, a symlink or directory key is
        // a configuration defect, and a path the commit does not
        // carry declares no dependency selection — nothing provisions.
        if tree.symlinks.contains(&key) {
            return Err(format!(
                "dependency mount key_file {key:?} is a symlink — \
                 the selection key must be a regular tracked file"
            ));
        }
        if tree.dirs.contains(&key) {
            return Err(format!(
                "dependency mount key_file {key:?} is a directory — \
                 the selection key must be a regular tracked file"
            ));
        }
        if !tree.files.contains(&key) {
            continue;
        }
        // A tracked blob whose read fails is a repository or runtime
        // fault — never silently an unprovisioned environment. The
        // read is bounded before allocation: an oversized blob is a
        // typed refusal, not a memory drain.
        let key_bytes = git_out(
            &["show", &format!("{commit}:{key}")],
            git_dir,
            KEY_FILE_BOUNDS,
            &format!("dependency mount key_file {key:?}"),
        )?;
        let key_sha256 = workloop_core::domain::sha256_hex("verify-dep-key", &key_bytes);
        let source = decl.source_root.join(&key_sha256).join(&dest);
        // Every component of the resolved source is symlink-checked —
        // a link anywhere below source_root must not resolve a bound
        // host directory outside the configured root.
        let mut cursor = decl.source_root.clone();
        let mut absent = false;
        for component in source
            .strip_prefix(&decl.source_root)
            .unwrap_or(&source)
            .components()
        {
            cursor = cursor.join(component);
            match std::fs::symlink_metadata(&cursor) {
                Ok(meta) if meta.file_type().is_symlink() => {
                    return Err(format!(
                        "dependency mount source component {} is a symlink",
                        cursor.display()
                    ));
                }
                Ok(meta) if !meta.is_dir() => {
                    return Err(format!(
                        "dependency mount source component {} is not a directory",
                        cursor.display()
                    ));
                }
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    absent = true;
                    break;
                }
                Err(e) => return Err(format!("dependency mount source {}: {e}", cursor.display())),
            }
        }
        if absent {
            return Err(format!(
                "dependency mount for {dest:?} keyed by {key:?}: provisioned subtree \
                 {key_sha256} is absent under {}",
                decl.source_root.display()
            ));
        }
        let content_digest = crate::verify_cmd::verification_path_digest(&source)
            .map_err(|e| format!("dependency mount {} unreadable: {e}", source.display()))?;
        resolved.push(ResolvedDependencyMount {
            tree_path: dest,
            key_file: key,
            key_sha256,
            source,
            content_digest,
        });
    }
    if resolved.is_empty() {
        return Ok(resolved);
    }
    let dests: Vec<String> = resolved.iter().map(|m| m.tree_path.clone()).collect();
    check_against_tree(&tree, &dests, "dependency mount")?;
    // A dependency mount may never nest with another dependency mount
    // or a writable output area — the shadow order would let one
    // mount's content decide another's visibility.
    let writable: Vec<String> = writable_paths
        .iter()
        .map(|p| p.to_string_lossy().into_owned())
        .collect();
    for (i, dest) in dests.iter().enumerate() {
        for other in dests.iter().skip(i + 1).chain(writable.iter()) {
            if other == dest
                || other.starts_with(&format!("{dest}/"))
                || dest.starts_with(&format!("{other}/"))
            {
                return Err(format!(
                    "dependency mount {dest:?} nests with mount destination {other:?}"
                ));
            }
        }
    }
    Ok(resolved)
}

/// Materialize the in-workspace mount points a plan's tree binds land
/// on (#672): empty directories — `mkdir -p` — created host-side in
/// the supervisor-owned workspace so the ro-bound tree carries a real
/// directory the bind can shadow. Every component is `symlink_metadata`
/// checked: a symlink where a directory belongs refuses instead of
/// escaping the workspace.
pub fn materialize_mountpoints(workspace: &Path, rels: &[PathBuf]) -> Result<(), String> {
    for rel in rels {
        let target = workspace.join(rel);
        // Walk each component so a planted symlink surfaces before
        // `create_dir_all` could follow it.
        let mut cursor = workspace.to_path_buf();
        for component in rel.components() {
            cursor = cursor.join(component);
            match std::fs::symlink_metadata(&cursor) {
                Ok(meta) if meta.file_type().is_symlink() => {
                    return Err(format!(
                        "mount point component {} is a symlink",
                        cursor.display()
                    ));
                }
                Ok(meta) if !meta.is_dir() => {
                    return Err(format!(
                        "mount point component {} is not a directory",
                        cursor.display()
                    ));
                }
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(format!("mount point {}: {e}", cursor.display())),
            }
        }
        std::fs::create_dir_all(&target)
            .map_err(|e| format!("mount point {}: {e}", target.display()))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;

    /// Unique scratch root — no tempfile dependency in this crate.
    struct Scratch(PathBuf);
    impl Scratch {
        fn new(tag: &str) -> Self {
            static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let dir = std::env::temp_dir().join(format!(
                "verify-mounts-test-{}-{}-{}",
                tag,
                std::process::id(),
                SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }
        fn path(&self) -> &Path {
            &self.0
        }
    }
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn git(dir: &Path, args: &[&str]) {
        let out = Command::new("git")
            .arg("-C")
            .arg(dir)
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
    }

    /// One commit whose tree carries a tracked file, a tracked
    /// directory with content, a tracked symlink, and a key file —
    /// every collision class `check_*` rules evaluate.
    fn repo() -> (Scratch, String) {
        let root = Scratch::new("repo");
        git(root.path(), &["init", "-b", "main"]);
        std::fs::create_dir_all(root.path().join("src")).unwrap();
        std::fs::write(root.path().join("src/main.ts"), "export {}").unwrap();
        std::fs::create_dir_all(root.path().join("dist")).unwrap();
        std::fs::write(root.path().join("dist/bundle.js"), "// built").unwrap();
        std::fs::create_dir_all(root.path().join("vendor")).unwrap();
        std::fs::write(root.path().join("vendor/lib.js"), "// vendored").unwrap();
        std::fs::write(root.path().join("package-lock.json"), "{}").unwrap();
        std::os::unix::fs::symlink("src", root.path().join("link")).unwrap();
        git(root.path(), &["add", "-A"]);
        git(root.path(), &["commit", "-m", "tree"]);
        let out = Command::new("git")
            .args(["-C", &root.path().to_string_lossy(), "rev-parse", "HEAD"])
            .output()
            .unwrap();
        let commit = String::from_utf8(out.stdout).unwrap().trim().to_string();
        (root, commit)
    }

    /// The produced commit's tracked tree is the collision authority:
    /// a declaration covering a tracked file, a tracked directory, an
    /// ancestor of tracked content, or a path resolving through a
    /// tracked symlink refuses — an untracked destination, including
    /// one nested inside a tracked directory, resolves.
    #[test]
    fn writable_paths_check_against_the_tracked_tree() {
        let (root, commit) = repo();
        let git_dir = root.path().join(".git");
        let ok = check_writable_paths(&git_dir, &commit, &["out".into(), "src/generated".into()])
            .expect("untracked destinations resolve");
        assert_eq!(
            ok,
            vec![PathBuf::from("out"), PathBuf::from("src/generated")]
        );
        for (decl, why) in [
            ("src/main.ts", "tracked file"),
            ("dist", "tracked directory"),
            ("vendor", "ancestor of a tracked path"),
            ("link/inside", "descends through a tracked symlink"),
            ("link", "the tracked symlink itself"),
            (".git/hooks", "git metadata"),
        ] {
            let err = check_writable_paths(&git_dir, &commit, &[decl.into()])
                .expect_err(&format!("{decl:?} ({why}) must refuse"));
            assert!(!err.is_empty());
        }
    }

    /// A dependency mount resolves against the commit's key-file
    /// bytes: absent key material provisions nothing, a provisioned
    /// subtree binds by sha256, a tracked destination refuses, and a
    /// destination nested with a writable area refuses.
    #[test]
    fn dependency_mounts_resolve_by_key_digest() {
        let (root, commit) = repo();
        let git_dir = root.path().join(".git");
        let provision = Scratch::new("provision");
        let decl = |tree_path: &str, key_file: &str| DependencyMountDecl {
            tree_path: tree_path.into(),
            key_file: key_file.into(),
            source_root: provision.path().to_path_buf(),
        };
        // A key file absent from the commit provisions nothing — the
        // artifact simply declares no dependency selection.
        let none = resolve_dependency_mounts(
            &git_dir,
            &commit,
            &[decl("node_modules", "no-such-lock")],
            &[],
        )
        .expect("absent key file provisions nothing");
        assert!(none.is_empty());
        // A present key file without a provisioned subtree is a
        // provisioning failure — an environment refusal, not a verdict.
        let err = resolve_dependency_mounts(
            &git_dir,
            &commit,
            &[decl("node_modules", "package-lock.json")],
            &[],
        )
        .expect_err("unprovisioned key must refuse");
        assert!(err.contains("absent"), "{err}");
        // Provision the keyed subtree: <root>/<sha256(lock bytes)>/node_modules.
        let lock = std::fs::read(root.path().join("package-lock.json")).unwrap();
        let key_sha = workloop_core::domain::sha256_hex("verify-dep-key", &lock);
        let staged = provision.path().join(&key_sha).join("node_modules");
        std::fs::create_dir_all(&staged).unwrap();
        std::fs::write(staged.join("mod.js"), "// dep").unwrap();
        let mounts = resolve_dependency_mounts(
            &git_dir,
            &commit,
            &[decl("node_modules", "package-lock.json")],
            &[],
        )
        .expect("provisioned subtree resolves");
        assert_eq!(mounts.len(), 1);
        assert_eq!(mounts[0].tree_path, "node_modules");
        assert_eq!(mounts[0].key_sha256, key_sha);
        assert!(mounts[0].source.ends_with("node_modules"));
        assert!(!mounts[0].content_digest.is_empty());
        // A tracked destination refuses — the mount would shadow
        // source under verification. The subtree is provisioned so
        // the refusal lands on the collision rule, not the
        // provisioning check that precedes it.
        std::fs::create_dir_all(provision.path().join(&key_sha).join("dist")).unwrap();
        let err =
            resolve_dependency_mounts(&git_dir, &commit, &[decl("dist", "package-lock.json")], &[])
                .expect_err("a tracked destination must refuse");
        assert!(err.contains("collides"), "{err}");
        // A destination nested with a declared writable area refuses —
        // provisioned so the nesting rule is the exercised refusal.
        std::fs::create_dir_all(provision.path().join(&key_sha).join("out/inner")).unwrap();
        let err = resolve_dependency_mounts(
            &git_dir,
            &commit,
            &[decl("out/inner", "package-lock.json")],
            &[PathBuf::from("out")],
        )
        .expect_err("a nested destination must refuse");
        assert!(err.contains("nests"), "{err}");
    }

    /// `source_root` is installation-owned and absolute — a relative
    /// or symlinked root refuses before any mount.
    #[test]
    fn dependency_mount_source_root_is_checked() {
        let (root, commit) = repo();
        let git_dir = root.path().join(".git");
        let relative = DependencyMountDecl {
            tree_path: "node_modules".into(),
            key_file: "package-lock.json".into(),
            source_root: PathBuf::from("relative/root"),
        };
        assert!(resolve_dependency_mounts(&git_dir, &commit, &[relative], &[]).is_err());
        let target = Scratch::new("target");
        let link = target.path().join("link");
        std::os::unix::fs::symlink(target.path().join("real"), &link).unwrap();
        let symlinked = DependencyMountDecl {
            tree_path: "node_modules".into(),
            key_file: "package-lock.json".into(),
            source_root: link,
        };
        assert!(resolve_dependency_mounts(&git_dir, &commit, &[symlinked], &[]).is_err());
    }

    /// The selection key must be a regular tracked blob: a symlink or
    /// directory key file is a configuration defect — refused, never
    /// hashed into a mount identity the artifact did not declare.
    #[test]
    fn a_non_blob_key_file_refuses() {
        let (root, commit) = repo();
        let git_dir = root.path().join(".git");
        let provision = Scratch::new("provision-nonblob");
        let decl = |key_file: &str| DependencyMountDecl {
            tree_path: "node_modules".into(),
            key_file: key_file.into(),
            source_root: provision.path().to_path_buf(),
        };
        // `link` is a tracked symlink; `src` is a tracked directory.
        let err = resolve_dependency_mounts(&git_dir, &commit, &[decl("link")], &[])
            .expect_err("a symlink key must refuse");
        assert!(err.contains("symlink"), "{err}");
        let err = resolve_dependency_mounts(&git_dir, &commit, &[decl("src")], &[])
            .expect_err("a directory key must refuse");
        assert!(err.contains("directory"), "{err}");
    }

    /// A symlinked component inside the resolved provision path
    /// refuses — the bound host directory must stay inside the
    /// configured source root.
    #[test]
    fn a_symlinked_provision_component_refuses() {
        let (root, commit) = repo();
        let git_dir = root.path().join(".git");
        let provision = Scratch::new("provision-symlinked");
        let lock = std::fs::read(root.path().join("package-lock.json")).unwrap();
        let key_sha = workloop_core::domain::sha256_hex("verify-dep-key", &lock);
        // The keyed subtree exists — but behind a symlink that
        // resolves outside the configured root.
        let real = Scratch::new("provision-real");
        std::fs::create_dir_all(real.path().join("node_modules")).unwrap();
        std::os::unix::fs::symlink(real.path(), provision.path().join(&key_sha)).unwrap();
        let decl = DependencyMountDecl {
            tree_path: "node_modules".into(),
            key_file: "package-lock.json".into(),
            source_root: provision.path().to_path_buf(),
        };
        let err = resolve_dependency_mounts(&git_dir, &commit, &[decl], &[])
            .expect_err("a symlinked provision component must refuse");
        assert!(err.contains("symlink"), "{err}");
    }

    /// Staged overlay inputs take the same shadow rules the tracked
    /// tree gets — a mount destination may not cover them.
    #[test]
    fn staged_inputs_take_the_same_shadow_rules() {
        let staged = StagedInputs {
            files: vec!["dist/preseed.txt".to_string(), "conf/app.toml".to_string()],
            dirs: vec!["vendor".to_string()],
        };
        // Unrelated destinations resolve.
        check_against_staged(&staged, &["out".into()], "mount destination")
            .expect("an unrelated destination resolves");
        // A destination covering a staged file refuses.
        assert!(check_against_staged(&staged, &["dist".into()], "mount destination").is_err());
        // A destination equal to a staged path refuses.
        assert!(
            check_against_staged(&staged, &["conf/app.toml".into()], "mount destination").is_err()
        );
        // A destination descending through a staged file refuses.
        assert!(
            check_against_staged(&staged, &["conf/app.toml/x".into()], "mount destination")
                .is_err()
        );
        // A destination inside a staged directory that covers no
        // staged entry resolves — the mount shadows nothing staged.
        check_against_staged(&staged, &["conf/inner".into()], "mount destination")
            .expect("a destination shadowing no staged entry resolves");
        // A staged DIRECTORY is a container, not coverable content:
        // a destination beneath it resolves, the directory itself
        // refuses only when covering it would shadow the entry.
        check_against_staged(&staged, &["vendor/inner".into()], "mount destination")
            .expect("a destination beneath a staged directory resolves");
        assert!(check_against_staged(&staged, &["vendor".into()], "mount destination").is_err());
        // An empty staged set or empty destination set is a no-op.
        check_against_staged(
            &StagedInputs::default(),
            &["dist".into()],
            "mount destination",
        )
        .unwrap();
        check_against_staged(&staged, &[], "mount destination").unwrap();
    }

    /// Mount points materialize as empty directories — and a symlink
    /// where a component belongs refuses instead of being followed.
    #[test]
    fn mountpoints_materialize_and_refuse_symlinks() {
        let ws = Scratch::new("ws");
        materialize_mountpoints(ws.path(), &[PathBuf::from("build/out")]).unwrap();
        assert!(ws.path().join("build/out").is_dir());
        // A symlinked component never becomes the mount point.
        let ws2 = Scratch::new("ws2");
        let real = Scratch::new("real");
        std::os::unix::fs::symlink(real.path(), ws2.path().join("esc")).unwrap();
        assert!(materialize_mountpoints(ws2.path(), &[PathBuf::from("esc/inner")]).is_err());
        // A regular file where a directory belongs refuses too.
        let ws3 = Scratch::new("ws3");
        std::fs::write(ws3.path().join("file"), "x").unwrap();
        assert!(materialize_mountpoints(ws3.path(), &[PathBuf::from("file/inner")]).is_err());
    }
}
