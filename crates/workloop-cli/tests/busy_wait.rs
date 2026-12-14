//! Operator-command busy wait (#742): a mutating command issued while
//! the run loop holds the store writer lock retries internally on a
//! bounded backoff and commits once the writer releases — it never
//! surfaces `store error: database is locked` to the operator. A
//! `SqliteStore` handle in the test process stands in for `taisan-run`
//! holding the writer mid-pass, and read-only commands keep the old
//! fail-fast behavior.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{Duration, Instant};

use workloop_core::store::Store;
use workloop_store::sqlite::SqliteStore;

fn bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_workloop-cli"))
}

fn root(tag: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("workloop-cli-busy-{}-{}", tag, std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn output_at(root: &Path, args: &[&str]) -> Output {
    let db = root.join("workloop.db");
    let config = root.join("config.json");
    let mut full = vec![
        "--db".into(),
        db.to_string_lossy().into_owned(),
        "--config".into(),
        config.to_string_lossy().into_owned(),
    ];
    full.extend(args.iter().map(|s| s.to_string()));
    Command::new(bin())
        .args(&full)
        .output()
        .expect("taisan runs")
}

fn envelope(output: &Output) -> serde_json::Value {
    let stdout = String::from_utf8_lossy(&output.stdout);
    serde_json::from_str(&stdout)
        .unwrap_or_else(|e| panic!("stdout is one JSON object ({e}): {stdout}"))
}

/// Spawn a thread holding the store writer for `hold` — the in-process
/// stand-in for the run loop's per-phase commits — and return the
/// handle once the lock is actually held.
fn hold_writer(root: &Path, hold: Duration) -> std::thread::JoinHandle<()> {
    let holder = SqliteStore::open(&root.join("workloop.db"), 1).expect("store opens");
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let writer = std::thread::spawn(move || {
        holder
            .transact(|tx| -> Result<(), workloop_core::store::StoreError> {
                tx.alloc_seq()?;
                ready_tx.send(()).unwrap();
                std::thread::sleep(hold);
                Ok(())
            })
            .unwrap();
    });
    ready_rx.recv().unwrap();
    writer
}

/// `submit` under a writer held longer than the store's default 5 s
/// wait must not fail with `store`: the mutating command's connection
/// waits on the operator bound, then commits. The recorded decision is
/// read back under the replay key — proof the write landed, not just
/// that the error went away.
#[test]
fn mutating_command_waits_out_a_held_writer_lock() {
    let root = root("mutating");
    // Stamped before the writer's hold can begin, so setup and
    // signaling latency can only inflate `elapsed`, never shrink it.
    let started = Instant::now();
    // Well past the default 5 s bound, well under the operator bound.
    let writer = hold_writer(&root, Duration::from_secs(8));

    let output = output_at(
        &root,
        &[
            "submit",
            "--intent",
            "queued work",
            "--idempotency-key",
            "k-busy",
        ],
    );
    let elapsed = started.elapsed();
    writer.join().unwrap();

    let env = envelope(&output);
    assert!(
        elapsed >= Duration::from_secs(5),
        "the command committed before waiting out the old 5 s bound \
         ({elapsed:?}) — the operator wait did not engage"
    );
    assert_ne!(
        env["reason"]["code"].as_str(),
        Some("store"),
        "a transient writer lock must not surface as a store refusal: {env}"
    );
    assert!(
        matches!(env["status"].as_str(), Some("accepted") | Some("rejected")),
        "the command produced a decision envelope: {env}"
    );

    // The decision is durable: replay under the idempotency key finds it.
    let found = output_at(
        &root,
        &[
            "command-result",
            "--origin",
            "cli",
            "--replay-key",
            "k-busy",
        ],
    );
    let env = envelope(&found);
    assert!(
        env["result"]["command_id"].is_string(),
        "the waited-out command persisted its decision: {env}"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// A mutating command nested one level down is classified the same
/// way: `retention cleanup --execute` writes through the two-phase
/// plan and the maintenance lease, so it waits out the writer on the
/// operator bound too.
#[test]
fn retention_cleanup_execute_waits_out_a_held_writer_lock() {
    let root = root("retention");
    let started = Instant::now();
    let writer = hold_writer(&root, Duration::from_secs(8));

    let output = output_at(&root, &["retention", "cleanup", "--execute"]);
    let elapsed = started.elapsed();
    writer.join().unwrap();

    let env = envelope(&output);
    assert!(
        elapsed >= Duration::from_secs(5),
        "the command committed before waiting out the old 5 s bound \
         ({elapsed:?}) — the operator wait did not engage"
    );
    assert_ne!(
        env["reason"]["code"].as_str(),
        Some("store"),
        "a transient writer lock must not surface as a store refusal: {env}"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// Read-only commands are unchanged: they contend for the writer lock
/// only through `init`'s housekeeping writes, so they keep the default
/// wait — under a writer held past it, the open still refuses with
/// the typed `store` reason rather than waiting out the operator bound.
#[test]
fn read_only_command_still_fails_fast_on_a_held_writer() {
    let root = root("readonly");
    // The writer holds until `done` releases it — the read-only
    // command must refuse at the 5 s default while the lock is still
    // held, never by racing the end of a fixed-length hold.
    let holder = SqliteStore::open(&root.join("workloop.db"), 1).expect("store opens");
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let writer = std::thread::spawn(move || {
        holder
            .transact(|tx| -> Result<(), workloop_core::store::StoreError> {
                tx.alloc_seq()?;
                ready_tx.send(()).unwrap();
                let _ = done_rx.recv_timeout(Duration::from_secs(30));
                Ok(())
            })
            .unwrap();
    });
    ready_rx.recv().unwrap();

    // `started` covers only the command — the ready handshake sits
    // outside the measured interval — so the upper bound proves the
    // refusal returned while the writer still held the lock.
    let started = Instant::now();
    let output = output_at(&root, &["work-list"]);
    let elapsed = started.elapsed();
    done_tx.send(()).unwrap();

    let env = envelope(&output);
    assert_eq!(
        env["reason"]["code"].as_str(),
        Some("store"),
        "a read-only command keeps the typed store refusal: {env}"
    );
    assert!(
        elapsed >= Duration::from_secs(4) && elapsed < Duration::from_secs(8),
        "the read-only command neither honored the default bound nor \
         waited out the writer ({elapsed:?})"
    );

    writer.join().unwrap();
    let _ = std::fs::remove_dir_all(&root);
}
