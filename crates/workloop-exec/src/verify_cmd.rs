//! Shared bounded verification-command mechanics (`docs/v0.3.md`
//! §14.5). The coordinator-side `handoff::verify` path and the
//! endpoint-side verifier binary (`#383`) run the same primitive: an
//! argv under a bounded wall clock, output to a log file rather than
//! a pipe, a process-group kill on timeout, and a bounded tail read
//! back. Both sides derive the same honest evidence vocabulary —
//! `Pass`/`Fail` from an exit code, `Inconclusive` for everything
//! else; an invented exit code is never evidence. An argv that opts
//! into the typed exit-code contract maps exit 2/3 to the distinct
//! `Insufficient`/`InfrastructureError` classes instead of `Fail`.

use std::io::{Read, Seek, SeekFrom};
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use workloop_core::domain::{
    VerificationExitContract, VerificationOutcome, canonical_json, sha256_hex,
};
use workloop_core::ports::WorkerEnv;
use workloop_core::verification_output::FailureIdentityCollector;

use crate::spawn_retry::spawn_with_retry;

pub enum VerificationRun {
    Finished(std::process::ExitStatus),
    TimedOut,
    SpawnFailed(std::io::Error),
    /// A typed pre-launch refusal — missing toolchain/cache, a
    /// containment-gate refusal, an unavailable proxy, or a failed
    /// toolchain preflight. Recorded `Inconclusive` like every other
    /// non-run outcome; the reason is the durable evidence.
    Refused(String),
}

/// Run `argv` with a bounded wall clock under the caller-built
/// environment. Output goes to `log_path`, not a pipe — a runner that
/// writes more than the pipe buffer would block on write and never
/// finish (the captured tail is read back after the child settles). A
/// timed-out runner is killed and recorded `Inconclusive`; a
/// signal-killed runner is `Inconclusive` too — an invented exit code
/// is not evidence.
pub fn run_verification_command(
    argv: &[String],
    cwd: &Path,
    log_path: &Path,
    env: &WorkerEnv,
    timeout: Duration,
) -> VerificationRun {
    let Some(program) = argv.first() else {
        return VerificationRun::SpawnFailed(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "empty verification argv",
        ));
    };
    let log = match std::fs::File::create(log_path) {
        Ok(f) => f,
        Err(e) => return VerificationRun::SpawnFailed(e),
    };
    let log_err = match log.try_clone() {
        Ok(f) => f,
        Err(e) => return VerificationRun::SpawnFailed(e),
    };
    // Anchored before the spawn: a retried `ETXTBSY` spends the
    // runner's own wall clock.
    let deadline = Instant::now() + timeout;
    let mut command = Command::new(program);
    command
        .args(&argv[1..])
        .current_dir(cwd)
        .env_clear()
        .envs(env.vars.iter().map(|(k, v)| (k.as_str(), v.as_str())))
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(log_err))
        // Own process group so a timeout kill reaches grandchildren
        // the runner spawned — the same containment the supervisor's
        // own spawn applies.
        .process_group(0);
    let mut child = match spawn_with_retry(&mut command, Some(deadline)) {
        Ok(child) => child,
        Err(e) => return VerificationRun::SpawnFailed(e),
    };
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return VerificationRun::Finished(status),
            Ok(None) if Instant::now() >= deadline => {
                // The runner is its group leader: a group SIGKILL
                // reaps every descendant it spawned, then the leader
                // itself is reaped through the handle.
                unsafe { libc::kill(-(child.id() as i32), libc::SIGKILL) };
                let _ = child.kill();
                let _ = child.wait();
                return VerificationRun::TimedOut;
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(25)),
            Err(e) => return VerificationRun::SpawnFailed(e),
        }
    }
}

/// Ceiling for the prefix of a verification log scanned for failure
/// identities. Callers pass their negotiated `output_cap`, and the
/// scan reads at most `min(output_cap, MAX_FAILURE_IDENTITY_SCAN_BYTES)`:
/// the log is written by artifact-controlled process output, so a
/// huge or sparse file must neither hold the verifier outside the
/// command's own timeout nor widen the declared per-command capture.
pub const MAX_FAILURE_IDENTITY_SCAN_BYTES: u64 = 8 * 1024 * 1024;
/// Wall-clock bound for the identity scan, independent of the byte cap
/// (a slow or hostile filesystem must not stall evidence collection).
const MAX_FAILURE_IDENTITY_SCAN_TIME: Duration = Duration::from_secs(2);

/// Open the verification log as one regular file without following a
/// link and without blocking on a swapped-in FIFO. The verifier owns
/// the log path, but the command inherits its descriptor and may race
/// the path on an uncontained run; every read path uses this gate.
fn open_log_regular(log_path: &Path) -> Option<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(log_path)
        .ok()?;
    if !file.metadata().ok()?.is_file() {
        return None;
    }
    Some(file)
}

/// Read back only the bounded tail of a verification log — never the
/// whole file: a large writer must not size the caller's memory.
pub fn read_log_tail(log_path: &Path, output_cap: u64) -> String {
    let Some(f) = open_log_regular(log_path) else {
        return String::new();
    };
    let len = f.metadata().map(|m| m.len()).unwrap_or(0);
    let mut r = std::io::BufReader::new(f);
    let _ = r.seek(SeekFrom::Start(len.saturating_sub(output_cap)));
    let mut bytes = Vec::new();
    let _ = r.take(output_cap).read_to_end(&mut bytes);
    String::from_utf8_lossy(&bytes).into_owned()
}

/// Read a bounded prefix of the verification log in bounded chunks
/// and collect its bounded failure identities. Unlike [`read_log_tail`],
/// this scans the head too — a failing test can sit megabytes before
/// the final summary — while keeping memory, bytes read and elapsed
/// time bounded. The prefix is capped by `scan_cap` (the caller's
/// negotiated output cap) and never exceeds
/// [`MAX_FAILURE_IDENTITY_SCAN_BYTES`].
pub fn read_log_failure_identities(log_path: &Path, scan_cap: u64) -> Vec<String> {
    const CHUNK: usize = 8 * 1024;
    let Some(file) = open_log_regular(log_path) else {
        return Vec::new();
    };
    let max_scan = scan_cap.min(MAX_FAILURE_IDENTITY_SCAN_BYTES);
    let deadline = Instant::now() + MAX_FAILURE_IDENTITY_SCAN_TIME;
    let mut reader = std::io::BufReader::new(file);
    let mut collector = FailureIdentityCollector::default();
    let mut chunk = [0u8; CHUNK];
    // One line may span the whole scan prefix; its buffer is bounded
    // by `max_scan` (at most 8 MiB) rather than a smaller per-line
    // cap so a diagnostic marker late in a long line is still found.
    let mut line = Vec::with_capacity(256);
    let mut scanned = 0u64;
    loop {
        if scanned >= max_scan || Instant::now() >= deadline {
            break;
        }
        let remaining = (max_scan - scanned).min(CHUNK as u64) as usize;
        let n = match reader.read(&mut chunk[..remaining]) {
            Ok(0) => break,
            Ok(n) => n,
            Err(_) => break,
        };
        scanned += n as u64;
        for &byte in &chunk[..n] {
            if byte == b'\n' {
                let text = String::from_utf8_lossy(&line);
                collector.push_line(&text);
                line.clear();
            } else {
                line.push(byte);
            }
        }
    }
    if !line.is_empty() {
        let text = String::from_utf8_lossy(&line);
        collector.push_line(&text);
    }
    collector.finish()
}

/// The honest `(outcome, output)` a settled [`VerificationRun`]
/// yields: `Pass`/`Fail` from a real exit code, `Inconclusive` for a
/// signal kill, timeout, spawn failure, or typed refusal — each with
/// the bounded captured tail as evidence. Under the typed exit-code
/// contract (#854), exit 2 is `Insufficient` and exit 3 is
/// `InfrastructureError`; an exit outside the declared contract is
/// `Inconclusive` rather than a fabricated `Fail`. A timeout or an
/// out-of-contract exit prepends the short synthetic diagnostic that
/// [`workloop_core::verification_output::split_synthetic_diagnostic`]
/// recognises ahead of the captured body.
pub fn settle_outcome(
    run: VerificationRun,
    captured: &str,
    timeout: Duration,
    contract: VerificationExitContract,
) -> (VerificationOutcome, String) {
    match run {
        VerificationRun::Finished(status) => match status.code() {
            Some(0) => (VerificationOutcome::Pass, captured.to_string()),
            Some(1) => (VerificationOutcome::Fail, captured.to_string()),
            Some(2) if contract == VerificationExitContract::TypedV1 => {
                (VerificationOutcome::Insufficient, captured.to_string())
            }
            Some(3) if contract == VerificationExitContract::TypedV1 => (
                VerificationOutcome::InfrastructureError,
                captured.to_string(),
            ),
            Some(_) if contract == VerificationExitContract::Legacy => {
                (VerificationOutcome::Fail, captured.to_string())
            }
            Some(code) => (
                VerificationOutcome::Inconclusive,
                format!(
                    "exit code {code} is outside the typed verification exit contract\n{captured}"
                ),
            ),
            // A signal-killed runner is incomplete, never a
            // fabricated exit code.
            None => (VerificationOutcome::Inconclusive, captured.to_string()),
        },
        VerificationRun::TimedOut => (
            VerificationOutcome::Inconclusive,
            format!("runner exceeded {}s\n{captured}", timeout.as_secs()),
        ),
        VerificationRun::SpawnFailed(e) => {
            (VerificationOutcome::Inconclusive, format!("spawn: {e}"))
        }
        VerificationRun::Refused(reason) => (VerificationOutcome::Inconclusive, reason),
    }
}

/// Bounded content digest of one toolchain/cache path for the
/// environment identity: a file hashes its bytes (capped); a
/// directory hashes a sorted manifest that pins member names, kinds,
/// sizes, mtimes, per-file content digests (capped), and symlink
/// targets — enough that an edit re-identifies the environment
/// without hashing unbounded trees.
pub fn verification_path_digest(path: &Path) -> Result<String, std::io::Error> {
    const MAX_FILE: u64 = 1024 * 1024;
    // Same entry bound the bind-source special-file walk keeps: a
    // tree the manifest cannot fully cover is an error, never a
    // silently truncated measurement.
    const MAX_ENTRIES: usize = 65_536;
    let metadata = std::fs::symlink_metadata(path)?;
    if metadata.is_file() {
        let file = std::fs::File::open(path)?;
        let mut buf = Vec::new();
        file.take(MAX_FILE).read_to_end(&mut buf)?;
        // Size and mtime ride the digest input so a tail edit past the
        // content cap still re-identifies the path — the same
        // resolution directory entries carry per member.
        let mtime = metadata
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let mut keyed = format!("{}:{}\n", metadata.len(), mtime).into_bytes();
        keyed.extend_from_slice(&buf);
        return Ok(sha256_hex("verification-path-file-v2", &keyed));
    }
    if !metadata.is_dir() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "not a file or directory",
        ));
    }
    let mut manifest = Vec::new();
    collect_path_manifest(path, path, &mut manifest, MAX_ENTRIES)?;
    manifest.sort();
    Ok(sha256_hex(
        "verification-path-dir-v2",
        &canonical_json(&serde_json::json!(manifest)),
    ))
}

fn collect_path_manifest(
    root: &Path,
    dir: &Path,
    out: &mut Vec<String>,
    budget: usize,
) -> Result<(), std::io::Error> {
    const MAX_FILE: u64 = 1024 * 1024;
    if out.len() >= budget {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "path manifest exceeds the entry bound — the tree is \
             larger than the measured identity can cover",
        ));
    }
    for entry in std::fs::read_dir(dir)? {
        if out.len() >= budget {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "path manifest exceeds the entry bound — the tree is \
                 larger than the measured identity can cover",
            ));
        }
        let entry = entry?;
        let path = entry.path();
        let rel = path
            .strip_prefix(root)
            .unwrap_or(&path)
            .to_string_lossy()
            .into_owned();
        // `DirEntry::metadata` never traverses a link — a symlinked
        // member is recorded as a link, not descended into the
        // target's tree.
        let metadata = entry.metadata()?;
        let mtime = metadata
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let kind = metadata.file_type();
        if kind.is_symlink() {
            let target = std::fs::read_link(&path)?;
            out.push(format!(
                "link:{rel}:{mtime}:{}",
                sha256_hex(
                    "verification-path-link-v1",
                    target.as_os_str().as_encoded_bytes()
                )
            ));
        } else if kind.is_dir() {
            out.push(format!("dir:{rel}:{mtime}"));
            collect_path_manifest(root, &path, out, budget)?;
        } else if kind.is_file() {
            let file = std::fs::File::open(&path)?;
            let mut buf = Vec::new();
            file.take(MAX_FILE).read_to_end(&mut buf)?;
            out.push(format!(
                "file:{rel}:{}:{mtime}:{}",
                metadata.len(),
                sha256_hex("verification-path-entry-v1", &buf)
            ));
        } else {
            // A special file is a manifest fact, not a follow.
            out.push(format!("special:{rel}"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::process::ExitStatusExt;
    use std::process::ExitStatus;

    use super::*;
    use workloop_core::domain::{
        VERIFICATION_TYPED_EXIT_CONTRACT_TOKEN, VerificationExitContract,
        verification_outcome_contract,
    };

    fn exited(code: i32) -> VerificationRun {
        VerificationRun::Finished(ExitStatus::from_raw(code << 8))
    }

    fn signaled(signal: i32) -> VerificationRun {
        VerificationRun::Finished(ExitStatus::from_raw(signal))
    }

    #[test]
    fn legacy_exit_contract_maps_every_nonzero_exit_to_fail() {
        let captured = "out";
        for code in [0, 1, 2, 3, 4, 127, 255] {
            let (outcome, output) = settle_outcome(
                exited(code),
                captured,
                Duration::from_secs(10),
                VerificationExitContract::Legacy,
            );
            assert_eq!(
                outcome,
                if code == 0 {
                    VerificationOutcome::Pass
                } else {
                    VerificationOutcome::Fail
                },
                "legacy exit {code}"
            );
            assert_eq!(output, captured);
        }
        // Signal, timeout, spawn failure, and typed refusal stay
        // Inconclusive under the legacy contract too.
        for run in [
            signaled(9),
            VerificationRun::TimedOut,
            VerificationRun::SpawnFailed(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "missing",
            )),
            VerificationRun::Refused("refused".into()),
        ] {
            let (outcome, _) = settle_outcome(
                run,
                captured,
                Duration::from_secs(10),
                VerificationExitContract::Legacy,
            );
            assert_eq!(outcome, VerificationOutcome::Inconclusive);
        }
    }

    #[test]
    fn typed_exit_contract_maps_1_2_3_to_distinct_outcomes_and_strips_marker() {
        let declared: Vec<String> = [
            VERIFICATION_TYPED_EXIT_CONTRACT_TOKEN,
            "npm",
            "run",
            "verify:shadow-read-only",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let (contract, exec) = verification_outcome_contract(&declared);
        assert_eq!(contract, VerificationExitContract::TypedV1);
        assert_eq!(exec, &declared[1..], "the marker is stripped before exec");

        for (argv, expected) in [
            (
                vec!["npm".to_string(), "test".to_string()],
                VerificationExitContract::Legacy,
            ),
            (
                vec![
                    "taisan-verify-exit-contract=v2".to_string(),
                    "true".to_string(),
                ],
                VerificationExitContract::Legacy,
            ),
            (
                vec![
                    "true".to_string(),
                    VERIFICATION_TYPED_EXIT_CONTRACT_TOKEN.to_string(),
                ],
                VerificationExitContract::Legacy,
            ),
        ] {
            let (contract, exec) = verification_outcome_contract(&argv);
            assert_eq!(contract, expected, "{argv:?}");
            assert_eq!(exec, &argv[..], "legacy argv runs verbatim");
        }

        let captured = "verifier output";
        for (code, expected) in [
            (0, VerificationOutcome::Pass),
            (1, VerificationOutcome::Fail),
            (2, VerificationOutcome::Insufficient),
            (3, VerificationOutcome::InfrastructureError),
            (4, VerificationOutcome::Inconclusive),
            (255, VerificationOutcome::Inconclusive),
        ] {
            let (outcome, output) = settle_outcome(
                exited(code),
                captured,
                Duration::from_secs(10),
                VerificationExitContract::TypedV1,
            );
            assert_eq!(outcome, expected, "typed exit {code}");
            if code <= 3 {
                assert_eq!(output, captured);
            } else {
                assert!(output.contains("outside the typed verification exit contract"));
            }
        }
        for run in [
            signaled(9),
            VerificationRun::TimedOut,
            VerificationRun::SpawnFailed(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "missing",
            )),
            VerificationRun::Refused("refused".into()),
        ] {
            let (outcome, _) = settle_outcome(
                run,
                captured,
                Duration::from_secs(10),
                VerificationExitContract::TypedV1,
            );
            assert_eq!(outcome, VerificationOutcome::Inconclusive);
        }
    }
    use crate::spawn_retry::{ETXTBSY_RETRIES, ETXTBSY_RETRY_DELAY, hold_program_busy};

    /// #530: the runner's retry gate reads the runner's own wall
    /// clock. Without the deadline a permanently busy program would
    /// spend the whole retry count (250 ms); under a 60 ms timeout the
    /// refusal has to arrive well inside that.
    #[test]
    fn a_busy_verification_program_is_refused_inside_the_timeout() {
        let dir = std::env::temp_dir().join(format!("verify-cmd-busy-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let program = dir.join("verify.sh");
        std::fs::write(&program, "#!/bin/sh\nexit 0\n").unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700)).unwrap();
        let Some(_hold) = hold_program_busy(&program) else {
            return;
        };
        let started = Instant::now();
        let run = run_verification_command(
            &[program.display().to_string()],
            &dir,
            &dir.join("verify.log"),
            &WorkerEnv::default(),
            Duration::from_millis(60),
        );
        let refused = started.elapsed();
        match run {
            VerificationRun::SpawnFailed(e) => {
                assert_eq!(e.raw_os_error(), Some(libc::ETXTBSY));
            }
            _ => panic!("a program held open for writing cannot start"),
        }
        assert!(
            refused < ETXTBSY_RETRIES * ETXTBSY_RETRY_DELAY,
            "the retry stopped at the runner's timeout, not at the retry count: {refused:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn failure_identity_scan_refuses_symlinks_and_non_regular_files() {
        let dir = std::env::temp_dir().join(format!(
            "verify-cmd-identities-unsafe-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let target = dir.join("target.log");
        std::fs::write(&target, "not ok 1 - symlinked failure\n# fail 1\n").unwrap();
        let link = dir.join("link.log");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        assert!(read_log_failure_identities(&link, MAX_FAILURE_IDENTITY_SCAN_BYTES).is_empty());
        assert!(read_log_failure_identities(&dir, MAX_FAILURE_IDENTITY_SCAN_BYTES).is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn failure_identity_scan_stops_at_its_byte_cap_even_on_a_sparse_file() {
        use std::io::{Seek, Write};
        let dir = std::env::temp_dir().join(format!(
            "verify-cmd-identities-sparse-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let log = dir.join("verify.log");
        let mut file = std::fs::File::create(&log).unwrap();
        file.write_all(b"not ok 1 - early failure\n").unwrap();
        // Extend the file far past the scan cap, with a late failure
        // identity beyond it. The scan returns the early identity and
        // never reads the late bytes, even though the file is huge.
        file.seek(SeekFrom::Start(MAX_FAILURE_IDENTITY_SCAN_BYTES + 4096))
            .unwrap();
        file.write_all(b"not ok 2 - late failure\n# fail 1\n")
            .unwrap();
        drop(file);
        let identities = read_log_failure_identities(&log, MAX_FAILURE_IDENTITY_SCAN_BYTES);
        assert!(
            identities
                .iter()
                .any(|line| line == "not ok 1 - early failure"),
            "{identities:?}"
        );
        assert!(
            !identities.iter().any(|line| line.contains("late failure")),
            "bytes past the cap are never scanned: {identities:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn streaming_scan_keeps_a_diagnostic_marker_beyond_a_long_line() {
        use std::io::Write;
        let dir = std::env::temp_dir().join(format!(
            "verify-cmd-identities-long-line-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let log = dir.join("verify.log");
        let mut file = std::fs::File::create(&log).unwrap();
        let mut line = String::from("src/");
        line.push_str(&"a/".repeat(5000));
        line.push_str("worker.ts(42,7): error TS6133: 'outDir' is never read\n");
        assert!(line.len() > 8 * 1024);
        file.write_all(line.as_bytes()).unwrap();
        drop(file);
        let identities = read_log_failure_identities(&log, 64 * 1024);
        assert!(
            identities
                .iter()
                .any(|id| id.contains("error TS6133") && id.starts_with("src/")),
            "a marker past the old 8 KiB line cap is still found: {identities:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn failure_identity_scan_honors_a_smaller_caller_output_cap() {
        use std::io::Write;
        let dir = std::env::temp_dir().join(format!(
            "verify-cmd-identities-caller-cap-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let log = dir.join("verify.log");
        let mut file = std::fs::File::create(&log).unwrap();
        file.write_all(b"not ok 1 - inside cap\n").unwrap();
        // Pad the identity beyond a small negotiated cap but well
        // inside the 8 MiB ceiling.
        file.write_all(&vec![b'x'; 4096]).unwrap();
        file.write_all(b"\nnot ok 2 - beyond cap\n").unwrap();
        drop(file);
        let capped = read_log_failure_identities(&log, 1024);
        assert!(
            capped.iter().any(|line| line == "not ok 1 - inside cap"),
            "{capped:?}"
        );
        assert!(
            !capped.iter().any(|line| line.contains("beyond cap")),
            "an identity past the negotiated output cap is not injected: {capped:?}"
        );
        let wider = read_log_failure_identities(&log, 8192);
        assert!(
            wider.iter().any(|line| line == "not ok 2 - beyond cap"),
            "a wider cap includes it again: {wider:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
