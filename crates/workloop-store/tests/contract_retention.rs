//! Retention-sweep contract: bounded, cadence-gated reclamation of
//! catalogued bodies. Metadata survives every pass, pins are never
//! deleted, unattributed or foreign paths are refused, and each pass
//! bound stops before the cost is paid.

use std::path::{Path, PathBuf};

use workloop_store::retention::{
    CatalogBody, CategoryLimits, CategorySettings, PinState, SweepParams,
};
use workloop_store::sqlite::SqliteStore;

const NOW: i64 = 1_700_000_000;

fn root(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("workloop-retention-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn params() -> SweepParams {
    SweepParams {
        interval_seconds: 10,
        max_bodies: 256,
        max_bytes: 1 << 30,
        delete_error_limit: 3,
        protected: Vec::new(),
    }
}

/// A registered body whose file exists under `root`.
fn register(
    store: &SqliteStore,
    root: &Path,
    body_id: &str,
    registered_at: i64,
    eligible_after: Option<i64>,
    pinned: bool,
    bytes: u64,
) -> PathBuf {
    let path = root.join(format!("{body_id}.blob"));
    std::fs::write(&path, vec![0u8; bytes.min(64) as usize]).unwrap();
    store
        .register_body(&CatalogBody {
            body_id: body_id.into(),
            category: "cas".into(),
            path: path.to_string_lossy().into_owned(),
            bytes,
            registered_unix_seconds: registered_at,
            eligible_after_unix_seconds: eligible_after,
            pinned,
        })
        .unwrap();
    path
}

#[test]
fn an_eligible_unpinned_body_is_reclaimed_and_metadata_survives() {
    let dir = root("reclaim");
    let store = SqliteStore::in_memory(1).unwrap();
    let path = register(&store, &dir, "b1", NOW - 100, Some(NOW - 10), false, 8);
    assert!(path.exists());

    let report = store
        .retention_sweep(&params(), &dir, NOW, None, &mut || NOW)
        .unwrap();
    assert!(report.ran);
    assert_eq!(report.reclaimed.len(), 1);
    assert_eq!(report.reclaimed[0].reason, "age_expired");
    assert!(!path.exists(), "the body file is gone");
    // Durable metadata is never reclaimed with the body.
    let (state, reason, _) = store.body_state("b1").unwrap().unwrap();
    assert_eq!(state, "reclaimed");
    assert_eq!(reason.as_deref(), Some("age_expired"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn re_observing_a_reclaimed_body_restores_presence() {
    let dir = root("restore");
    let store = SqliteStore::in_memory(1).unwrap();
    let path = register(&store, &dir, "b1", NOW - 100, Some(NOW - 10), false, 8);
    let report = store
        .retention_sweep(&params(), &dir, NOW, None, &mut || NOW)
        .unwrap();
    assert_eq!(report.reclaimed.len(), 1);
    assert_eq!(store.body_state("b1").unwrap().unwrap().0, "reclaimed");

    // The dispatch path re-observed the body — write_at re-created
    // the file, then the catalogue registration replays with the same
    // metadata. A row that stays `reclaimed` resolves the live body
    // as permanently Unavailable, so the replay must restore
    // `present` (and only then may the eligibility horizon extend).
    std::fs::write(&path, vec![0u8; 8]).unwrap();
    use workloop_core::store::{BodyCatalog, NewCatalogBody};
    BodyCatalog::register_body(
        &store,
        &NewCatalogBody {
            body_id: "b1".into(),
            category: "cas".into(),
            path: path.to_string_lossy().into_owned(),
            bytes: 8,
            registered_unix_seconds: NOW,
            eligible_after_unix_seconds: Some(NOW + 1000),
            pinned: false,
        },
    )
    .unwrap();
    let (state, reason, _) = store.body_state("b1").unwrap().unwrap();
    assert_eq!(state, "present");
    assert!(reason.is_none(), "the stale reclaim reason clears");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn the_cadence_gate_holds_a_second_pass_within_the_interval() {
    let dir = root("cadence");
    let store = SqliteStore::in_memory(1).unwrap();
    let path = register(&store, &dir, "b1", NOW - 100, Some(NOW - 10), false, 8);

    let first = store
        .retention_sweep(&params(), &dir, NOW, None, &mut || NOW)
        .unwrap();
    assert!(first.ran);
    assert_eq!(first.reclaimed.len(), 1);

    let second = store
        .retention_sweep(&params(), &dir, NOW + 5, None, &mut || NOW)
        .unwrap();
    assert!(!second.ran);
    assert_eq!(second.defer_reason.as_deref(), Some("cadence"));

    // After the interval a new pass runs again (nothing left to do).
    let third = store
        .retention_sweep(&params(), &dir, NOW + 20, None, &mut || NOW)
        .unwrap();
    assert!(third.ran);
    assert!(third.reclaimed.is_empty());
    let _ = std::fs::remove_dir_all(&dir);
    let _ = path;
}

#[test]
fn a_pinned_body_is_never_reclaimed() {
    let dir = root("pin");
    let store = SqliteStore::in_memory(1).unwrap();
    let path = register(&store, &dir, "b1", NOW - 100, Some(NOW - 10), true, 8);

    let report = store
        .retention_sweep(&params(), &dir, NOW, None, &mut || NOW)
        .unwrap();
    assert!(report.reclaimed.is_empty());
    assert!(
        report
            .held
            .iter()
            .any(|h| h.body_id == "b1" && h.reason == "pinned")
    );
    assert!(path.exists(), "protective pin blocks the delete");
    assert_eq!(store.body_state("b1").unwrap().unwrap().0, "present");

    // Once the pin is discharged the same body becomes reclaimable.
    store.set_body_pin("b1", "registered", false).unwrap();
    let after = store
        .retention_sweep(&params(), &dir, NOW + 20, None, &mut || NOW)
        .unwrap();
    assert_eq!(after.reclaimed.len(), 1);
    assert!(!path.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn pin_creation_is_refused_once_the_body_leaves_present() {
    let dir = root("pin-refuse");
    let store = SqliteStore::in_memory(1).unwrap();

    // A `reclaimed` body: the normal sweep path.
    register(&store, &dir, "gone", NOW - 100, Some(NOW - 10), false, 8);
    let report = store
        .retention_sweep(&params(), &dir, NOW, None, &mut || NOW)
        .unwrap();
    assert_eq!(report.reclaimed.len(), 1);
    assert_eq!(store.body_state("gone").unwrap().unwrap().0, "reclaimed");
    let err = store.set_body_pin("gone", "gate:test", true).unwrap_err();
    assert!(format!("{err}").contains("unavailable"), "{err}");

    // A `reclaiming` body: its delete always fails (the parent is a
    // regular file), so the row sits in the two-phase middle state a
    // pin must never be able to enter. Refusing the pin here is what
    // closes the eligibility-marking vs deletion race: a pin can never
    // land on a body the sweep has already claimed.
    let blocker = dir.join("not-a-dir");
    std::fs::write(&blocker, "block").unwrap();
    store
        .register_body(&CatalogBody {
            body_id: "stuck".into(),
            category: "cas".into(),
            path: blocker.join("child.blob").to_string_lossy().into_owned(),
            bytes: 8,
            registered_unix_seconds: NOW - 100,
            eligible_after_unix_seconds: Some(NOW - 10),
            pinned: false,
        })
        .unwrap();
    let mut p = params();
    p.interval_seconds = 1;
    let second = store
        .retention_sweep(&p, &dir, NOW + 5, None, &mut || NOW)
        .unwrap();
    assert_eq!(
        second.failed.len(),
        1,
        "the delete fails, leaving reclaiming"
    );
    assert_eq!(store.body_state("stuck").unwrap().unwrap().0, "reclaiming");
    let err = store.set_body_pin("stuck", "gate:test", true).unwrap_err();
    assert!(format!("{err}").contains("reclaiming"), "{err}");

    // Clearing stays allowed in any state — it can only un-protect.
    store.set_body_pin("gone", "gate:test", false).unwrap();
    // A body that was never registered keeps the original error.
    let err = store.set_body_pin("nope", "gate:test", true).unwrap_err();
    assert!(format!("{err}").contains("not registered"), "{err}");

    // Pin creation on a `present` body still succeeds and protects it.
    let live = register(&store, &dir, "live", NOW - 100, Some(NOW - 10), false, 8);
    store.set_body_pin("live", "gate:test", true).unwrap();
    let third = store
        .retention_sweep(&p, &dir, NOW + 10, None, &mut || NOW)
        .unwrap();
    assert!(
        third
            .held
            .iter()
            .any(|h| h.body_id == "live" && h.reason == "pinned"),
        "a pin created while present blocks the sweep: {:?}",
        third.held
    );
    assert!(live.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn young_and_unattributed_bodies_are_not_eligible() {
    let dir = root("young");
    let store = SqliteStore::in_memory(1).unwrap();
    let young = register(&store, &dir, "young", NOW - 5, Some(NOW + 1000), false, 8);
    let unattributed = register(&store, &dir, "unattributed", NOW - 5, None, false, 8);

    let report = store
        .retention_sweep(&params(), &dir, NOW, None, &mut || NOW)
        .unwrap();
    assert!(report.ran);
    assert!(report.reclaimed.is_empty());
    assert!(young.exists());
    assert!(
        unattributed.exists(),
        "unattributable bodies are never swept"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn the_body_bound_stops_the_pass_and_reports_the_remainder() {
    let dir = root("bound-bodies");
    let store = SqliteStore::in_memory(1).unwrap();
    let a = register(&store, &dir, "a", NOW - 300, Some(NOW - 10), false, 8);
    let b = register(&store, &dir, "b", NOW - 200, Some(NOW - 10), false, 8);
    let c = register(&store, &dir, "c", NOW - 100, Some(NOW - 10), false, 8);

    let mut p = params();
    p.max_bodies = 2;
    let report = store
        .retention_sweep(&p, &dir, NOW, None, &mut || NOW)
        .unwrap();
    assert_eq!(report.reclaimed.len(), 2, "exactly the bound is reclaimed");
    assert_eq!(report.eligible_remaining, 1);
    // Oldest-first: a and b are gone, c waits for the next pass.
    assert!(!a.exists() && !b.exists());
    assert!(c.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn the_body_bound_counts_failed_delete_attempts() {
    let dir = root("bound-failures");
    let store = SqliteStore::in_memory(1).unwrap();
    // A parent that is a regular file makes every delete fail.
    let blocker = dir.join("not-a-dir");
    std::fs::write(&blocker, "block").unwrap();
    for (i, id) in ["f0", "f1", "f2"].iter().enumerate() {
        store
            .register_body(&CatalogBody {
                body_id: (*id).into(),
                category: "cas".into(),
                path: blocker
                    .join(format!("child-{i}.blob"))
                    .to_string_lossy()
                    .into_owned(),
                bytes: 8,
                registered_unix_seconds: NOW - 300 + i as i64,
                eligible_after_unix_seconds: Some(NOW - 10),
                pinned: false,
            })
            .unwrap();
    }

    let mut p = params();
    p.max_bodies = 2;
    let report = store
        .retention_sweep(&p, &dir, NOW, None, &mut || NOW)
        .unwrap();
    assert_eq!(
        report.failed.len(),
        2,
        "the bound counts deletion attempts, not only successes"
    );
    assert_eq!(report.eligible_remaining, 1);
    assert_eq!(
        store.body_state("f0").unwrap().unwrap().2,
        1,
        "the oldest body was attempted"
    );
    assert_eq!(
        store.body_state("f1").unwrap().unwrap().2,
        1,
        "the second body was attempted"
    );
    assert_eq!(
        store.body_state("f2").unwrap().unwrap().2,
        0,
        "the body past the bound was not attempted"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn the_byte_bound_stops_before_paying_for_the_next_body() {
    let dir = root("bound-bytes");
    let store = SqliteStore::in_memory(1).unwrap();
    let a = register(&store, &dir, "a", NOW - 300, Some(NOW - 10), false, 60);
    let b = register(&store, &dir, "b", NOW - 200, Some(NOW - 10), false, 60);

    let mut p = params();
    p.max_bytes = 100;
    let report = store
        .retention_sweep(&p, &dir, NOW, None, &mut || NOW)
        .unwrap();
    assert_eq!(report.reclaimed.len(), 1);
    assert_eq!(report.bytes_reclaimed, 60);
    assert_eq!(report.eligible_remaining, 1);
    assert!(!a.exists());
    assert!(
        b.exists(),
        "the bound is checked before the next body's cost is paid"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn the_byte_bound_stops_the_pass_without_reordering_to_a_smaller_body() {
    let dir = root("bound-bytes-order");
    let store = SqliteStore::in_memory(1).unwrap();
    let oldest = register(&store, &dir, "oldest", NOW - 300, Some(NOW - 10), false, 60);
    let blocked = register(
        &store,
        &dir,
        "blocked",
        NOW - 200,
        Some(NOW - 10),
        false,
        60,
    );
    let smaller = register(
        &store,
        &dir,
        "smaller",
        NOW - 100,
        Some(NOW - 10),
        false,
        10,
    );

    let mut p = params();
    p.max_bytes = 100;
    let report = store
        .retention_sweep(&p, &dir, NOW, None, &mut || NOW)
        .unwrap();
    assert_eq!(report.reclaimed.len(), 1);
    assert_eq!(report.bytes_reclaimed, 60);
    assert_eq!(
        report.eligible_remaining, 2,
        "the blocked body and every later body wait for the next pass"
    );
    assert!(!oldest.exists());
    assert!(
        blocked.exists(),
        "the bound stops the pass rather than reordering around the blocked body"
    );
    assert!(
        smaller.exists(),
        "a newer smaller body is not reclaimed ahead of an older blocked one"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_missing_body_is_committed_as_reclaimed_missing() {
    let dir = root("missing");
    let store = SqliteStore::in_memory(1).unwrap();
    let path = register(&store, &dir, "b1", NOW - 100, Some(NOW - 10), false, 8);
    std::fs::remove_file(&path).unwrap();

    let report = store
        .retention_sweep(&params(), &dir, NOW, None, &mut || NOW)
        .unwrap();
    assert_eq!(report.reclaimed.len(), 1);
    assert_eq!(report.reclaimed[0].reason, "missing");
    let (state, reason, _) = store.body_state("b1").unwrap().unwrap();
    assert_eq!(state, "reclaimed");
    assert_eq!(reason.as_deref(), Some("missing"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn foreign_and_traversing_paths_are_refused_untouched() {
    let dir = root("foreign");
    let outside = std::env::temp_dir().join(format!("workloop-ret-outside-{}", std::process::id()));
    std::fs::create_dir_all(&outside).unwrap();
    let foreign_file = outside.join("precious.txt");
    std::fs::write(&foreign_file, "keep me").unwrap();

    let store = SqliteStore::in_memory(1).unwrap();
    store
        .register_body(&CatalogBody {
            body_id: "foreign".into(),
            category: "cas".into(),
            path: foreign_file.to_string_lossy().into_owned(),
            bytes: 7,
            registered_unix_seconds: NOW - 100,
            eligible_after_unix_seconds: Some(NOW - 10),
            pinned: false,
        })
        .unwrap();
    store
        .register_body(&CatalogBody {
            body_id: "traversal".into(),
            category: "cas".into(),
            path: dir.join("../escape.blob").to_string_lossy().into_owned(),
            bytes: 7,
            registered_unix_seconds: NOW - 90,
            eligible_after_unix_seconds: Some(NOW - 10),
            pinned: false,
        })
        .unwrap();

    let report = store
        .retention_sweep(&params(), &dir, NOW, None, &mut || NOW)
        .unwrap();
    assert!(report.reclaimed.is_empty());
    assert!(
        report
            .held
            .iter()
            .any(|h| h.body_id == "foreign" && h.reason == "outside_root")
    );
    assert!(
        report
            .held
            .iter()
            .any(|h| h.body_id == "traversal" && h.reason == "unsafe_path")
    );
    assert!(foreign_file.exists(), "a foreign body is never touched");
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&outside);
}

#[test]
fn protected_installation_paths_are_held_not_reclaimed() {
    let dir = root("protected");
    let store = SqliteStore::in_memory(1).unwrap();

    // The installation's own files, catalogued like any body: the
    // store and the config both live under the state root, so only
    // the explicit exclusion keeps the sweep from deleting them.
    let db = dir.join("workloop.db");
    std::fs::write(&db, b"store").unwrap();
    store
        .register_body(&CatalogBody {
            body_id: "store".into(),
            category: "cas".into(),
            path: db.to_string_lossy().into_owned(),
            bytes: 5,
            registered_unix_seconds: NOW - 100,
            eligible_after_unix_seconds: Some(NOW - 10),
            pinned: false,
        })
        .unwrap();
    let config = dir.join("config.json");
    std::fs::write(&config, b"{}").unwrap();
    store
        .register_body(&CatalogBody {
            body_id: "config".into(),
            category: "cas".into(),
            path: config.to_string_lossy().into_owned(),
            bytes: 2,
            registered_unix_seconds: NOW - 100,
            eligible_after_unix_seconds: Some(NOW - 10),
            pinned: false,
        })
        .unwrap();
    // An ordinary managed body beside them.
    let path = register(&store, &dir, "b1", NOW - 90, Some(NOW - 10), false, 8);
    // The same store reached through a symlinked directory spelling:
    // lexical equality misses it, the canonical path must not.
    let link = dir.join("root-link");
    std::os::unix::fs::symlink(dir.as_path(), &link).unwrap();
    store
        .register_body(&CatalogBody {
            body_id: "store-via-link".into(),
            category: "cas".into(),
            path: link.join("workloop.db").to_string_lossy().into_owned(),
            bytes: 5,
            registered_unix_seconds: NOW - 100,
            eligible_after_unix_seconds: Some(NOW - 10),
            pinned: false,
        })
        .unwrap();

    let mut p = params();
    p.protected = vec![db.clone(), config.clone()];
    // The body bound counts deletion attempts: a held protected
    // candidate costs no attempt, so the one allowed attempt is still
    // spent on the ordinary body.
    p.max_bodies = 1;
    let report = store
        .retention_sweep(&p, &dir, NOW, None, &mut || NOW)
        .unwrap();

    assert_eq!(report.reclaimed.len(), 1, "the ordinary body is reclaimed");
    assert_eq!(report.reclaimed[0].body_id, "b1");
    assert!(!path.exists());
    for id in ["store", "config", "store-via-link"] {
        assert!(
            report
                .held
                .iter()
                .any(|h| h.body_id == id && h.reason == "protected_path"),
            "{id} is held, not reclaimed: {:?}",
            report.held
        );
        assert_eq!(store.body_state(id).unwrap().unwrap().0, "present");
    }
    assert!(db.exists(), "the store survives the pass");
    assert!(config.exists(), "the config survives the pass");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A protected entry whose spelling differs from the catalogue form —
/// `std::path::absolute` preserves `..`, so `--db <root>/../<root>/db`
/// produces entries no recorded path can equal lexically — must still
/// hold a sidecar row whose file does not exist. The `-journal`
/// sidecar is routinely absent; SQLite creates it for the duration of
/// a write transaction, so the check cannot depend on the file being
/// present at sweep time.
#[test]
fn an_absent_sidecar_is_held_under_an_alternate_spelling() {
    let dir = root("protected-absent");
    let store = SqliteStore::in_memory(1).unwrap();
    // Rows recorded relative to the state root — the form producers
    // use for managed paths. `workloop.db-journal` intentionally has
    // no file on disk.
    for (i, name) in ["workloop.db", "workloop.db-journal"].iter().enumerate() {
        store
            .register_body(&CatalogBody {
                body_id: format!("install-{i}"),
                category: "cas".into(),
                path: name.to_string(),
                bytes: 4,
                registered_unix_seconds: NOW - 100,
                eligible_after_unix_seconds: Some(NOW - 10),
                pinned: false,
            })
            .unwrap();
    }
    let path = register(&store, &dir, "b1", NOW - 90, Some(NOW - 10), false, 8);

    // Protected entries spelled through a `..`-bearing form of the
    // same directory — what `std::path::absolute` yields for a
    // `--db`/`--config` argument containing `..`.
    let dir_name = dir.file_name().unwrap().to_os_string();
    let alt_root = dir.join("..").join(&dir_name);
    let mut p = params();
    p.protected = vec![
        alt_root.join("workloop.db"),
        alt_root.join("workloop.db-wal"),
        alt_root.join("workloop.db-shm"),
        alt_root.join("workloop.db-journal"),
        alt_root.join("config.json"),
    ];
    let report = store
        .retention_sweep(&p, &dir, NOW, None, &mut || NOW)
        .unwrap();

    assert_eq!(
        report.reclaimed.len(),
        1,
        "only the ordinary body is reclaimed"
    );
    assert!(!path.exists());
    for id in ["install-0", "install-1"] {
        assert!(
            report
                .held
                .iter()
                .any(|h| h.body_id == id && h.reason == "protected_path"),
            "{id} is held under the alternate spelling: {:?}",
            report.held
        );
        assert_eq!(store.body_state(id).unwrap().unwrap().0, "present");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// The same absent-sidecar hold must survive a symlinked-directory
/// spelling: `--db <link>/workloop.db` produces protected entries a
/// canonical catalogue row never equals lexically, and an absent
/// sidecar cannot be file-canonicalized. The canonical parent
/// directory still identifies it.
#[test]
fn an_absent_sidecar_is_held_through_a_symlinked_directory() {
    let dir = root("protected-symlink");
    let store = SqliteStore::in_memory(1).unwrap();
    store
        .register_body(&CatalogBody {
            body_id: "journal-row".into(),
            category: "cas".into(),
            path: "workloop.db-journal".into(),
            bytes: 4,
            registered_unix_seconds: NOW - 100,
            eligible_after_unix_seconds: Some(NOW - 10),
            pinned: false,
        })
        .unwrap();
    let path = register(&store, &dir, "b1", NOW - 90, Some(NOW - 10), false, 8);

    let link = dir.join("root-link");
    std::os::unix::fs::symlink(dir.as_path(), &link).unwrap();
    let mut p = params();
    p.protected = vec![
        link.join("workloop.db"),
        link.join("workloop.db-wal"),
        link.join("workloop.db-shm"),
        link.join("workloop.db-journal"),
        link.join("config.json"),
    ];
    let report = store
        .retention_sweep(&p, &dir, NOW, None, &mut || NOW)
        .unwrap();

    assert_eq!(
        report.reclaimed.len(),
        1,
        "only the ordinary body is reclaimed"
    );
    assert!(!path.exists());
    assert!(
        report
            .held
            .iter()
            .any(|h| h.body_id == "journal-row" && h.reason == "protected_path"),
        "the absent journal row is held under the symlinked spelling: {:?}",
        report.held
    );
    assert_eq!(
        store.body_state("journal-row").unwrap().unwrap().0,
        "present"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_managed_directory_body_is_removed_with_its_contents() {
    let dir = root("dirbody");
    let store = SqliteStore::in_memory(1).unwrap();
    let body_dir = dir.join("ws-body");
    std::fs::create_dir_all(body_dir.join("nested")).unwrap();
    std::fs::write(body_dir.join("nested/file.txt"), "x").unwrap();
    store
        .register_body(&CatalogBody {
            body_id: "ws".into(),
            category: "workspace".into(),
            path: body_dir.to_string_lossy().into_owned(),
            bytes: 1024,
            registered_unix_seconds: NOW - 100,
            eligible_after_unix_seconds: Some(NOW - 10),
            pinned: false,
        })
        .unwrap();

    let report = store
        .retention_sweep(&params(), &dir, NOW, None, &mut || NOW)
        .unwrap();
    assert_eq!(report.reclaimed.len(), 1);
    assert!(!body_dir.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn delete_failures_retry_then_stop_at_the_limit_without_forcing() {
    let dir = root("delete-fail");
    let store = SqliteStore::in_memory(1).unwrap();
    // A path whose parent is a regular file: the delete always fails.
    let blocker = dir.join("not-a-dir");
    std::fs::write(&blocker, "block").unwrap();
    store
        .register_body(&CatalogBody {
            body_id: "stuck".into(),
            category: "cas".into(),
            path: blocker.join("child.blob").to_string_lossy().into_owned(),
            bytes: 8,
            registered_unix_seconds: NOW - 100,
            eligible_after_unix_seconds: Some(NOW - 10),
            pinned: false,
        })
        .unwrap();

    let mut p = params();
    p.interval_seconds = 1;
    for (i, at) in [NOW, NOW + 10, NOW + 20, NOW + 30].into_iter().enumerate() {
        let report = store
            .retention_sweep(&p, &dir, at, None, &mut || at)
            .unwrap();
        if i < 3 {
            assert_eq!(report.failed.len(), 1, "pass {i} records the failure");
            let (_, _, failures) = store.body_state("stuck").unwrap().unwrap();
            assert_eq!(failures, i as i64 + 1);
        } else {
            assert!(
                report
                    .held
                    .iter()
                    .any(|h| h.body_id == "stuck" && h.reason == "delete_error_limit"),
                "after the limit the automatic sweep stops attempting"
            );
            assert_eq!(report.failed.len(), 0);
        }
        assert!(blocker.exists(), "a failing delete is never forced");
    }
    let (state, _, failures) = store.body_state("stuck").unwrap().unwrap();
    assert_eq!(state, "reclaiming", "failure leaves the row retryable");
    assert_eq!(failures, 3);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn zero_bounds_are_refused_before_any_work() {
    let dir = root("zero");
    let store = SqliteStore::in_memory(1).unwrap();
    let mut p = params();
    p.max_bodies = 0;
    assert!(
        store
            .retention_sweep(&p, &dir, NOW, None, &mut || NOW)
            .is_err()
    );
    let mut p = params();
    p.max_bytes = 0;
    assert!(
        store
            .retention_sweep(&p, &dir, NOW, None, &mut || NOW)
            .is_err()
    );
    let mut p = params();
    p.interval_seconds = 0;
    assert!(
        store
            .retention_sweep(&p, &dir, NOW, None, &mut || NOW)
            .is_err()
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn two_dependencies_discharge_independently() {
    let dir = root("pin-deps");
    let store = SqliteStore::in_memory(1).unwrap();
    let path = register(&store, &dir, "b1", NOW - 100, Some(NOW - 10), false, 8);
    store.set_body_pin("b1", "handoff:ah-1", true).unwrap();
    store.set_body_pin("b1", "gate:judgment-1", true).unwrap();

    // Discharging one dependency must not drop the other's protection:
    // the ledger keeps one row per dependency, not one boolean.
    store.set_body_pin("b1", "handoff:ah-1", false).unwrap();
    let report = store
        .retention_sweep(&params(), &dir, NOW, None, &mut || NOW)
        .unwrap();
    assert!(
        report.reclaimed.is_empty(),
        "the remaining dependency still protects the body"
    );
    assert!(
        report
            .held
            .iter()
            .any(|h| h.body_id == "b1" && h.reason == "pinned"),
        "{:?}",
        report.held
    );
    assert!(path.exists());

    // Discharging the last dependency makes the body eligible again.
    store.set_body_pin("b1", "gate:judgment-1", false).unwrap();
    let after = store
        .retention_sweep(&params(), &dir, NOW + 20, None, &mut || NOW)
        .unwrap();
    assert_eq!(after.reclaimed.len(), 1);
    assert!(!path.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn an_oversized_body_is_held_without_starving_the_sweep() {
    let dir = root("oversized");
    let store = SqliteStore::in_memory(1).unwrap();
    let oversized = register(
        &store,
        &dir,
        "oversized",
        NOW - 300,
        Some(NOW - 10),
        false,
        200,
    );
    let small = register(&store, &dir, "small", NOW - 200, Some(NOW - 10), false, 10);

    // A body larger than the whole pass bound can never fit any pass;
    // stopping on it would starve every later body forever.
    let mut p = params();
    p.max_bytes = 100;
    let report = store
        .retention_sweep(&p, &dir, NOW, None, &mut || NOW)
        .unwrap();
    assert_eq!(report.reclaimed.len(), 1, "the smaller body is reclaimed");
    assert_eq!(report.reclaimed[0].body_id, "small");
    assert!(
        report.bytes_reclaimed <= p.max_bytes,
        "the byte bound is never exceeded"
    );
    assert!(
        report
            .held
            .iter()
            .any(|h| h.body_id == "oversized" && h.reason == "exceeds_max_bytes"),
        "the oversized body is held with its reason: {:?}",
        report.held
    );
    assert_eq!(
        report.eligible_remaining, 0,
        "a held body is examined and dispositioned — not a bound-stopped \
         remainder; the durable `present` row still sees a raised bound"
    );
    assert!(oversized.exists());
    assert!(!small.exists());

    // The next pass keeps making progress instead of tripping on the
    // same oldest candidate again.
    let mut p2 = params();
    p2.interval_seconds = 1;
    p2.max_bytes = 100;
    let again = store
        .retention_sweep(&p2, &dir, NOW + 5, None, &mut || NOW)
        .unwrap();
    assert!(again.reclaimed.is_empty());
    assert!(
        again
            .held
            .iter()
            .any(|h| h.body_id == "oversized" && h.reason == "exceeds_max_bytes"),
        "{:?}",
        again.held
    );
    assert!(oversized.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_pre_ledger_pin_survives_the_upgrade_and_beats_an_unrelated_clear() {
    let dir = root("legacy-pin");
    let db = dir.join("store.db");
    let store = SqliteStore::open(&db, 1).unwrap();
    let path = register(&store, &dir, "legacy", NOW - 100, Some(NOW - 10), true, 8);
    drop(store);

    // Roll the file back to the previous release's shape and its v1
    // stamp: protection was the bare `pinned` boolean, with no
    // dependency ledger.
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute_batch("DROP TABLE body_pins; PRAGMA user_version=1;")
            .unwrap();
    }
    let store = SqliteStore::open(&db, 1).expect("the previous-release shape upgrades");

    // Clearing a dependency the body never had must not un-protect it:
    // the upgrade reconstructed the ledger row from the boolean.
    store
        .set_body_pin("legacy", "gate:unrelated", false)
        .unwrap();
    let report = store
        .retention_sweep(&params(), &dir, NOW, None, &mut || NOW)
        .unwrap();
    assert!(report.reclaimed.is_empty());
    assert!(
        report
            .held
            .iter()
            .any(|h| h.body_id == "legacy" && h.reason == "pinned"),
        "{:?}",
        report.held
    );
    assert!(path.exists());

    // The reconstructed dependency discharges normally.
    store.set_body_pin("legacy", "registered", false).unwrap();
    let after = store
        .retention_sweep(&params(), &dir, NOW + 20, None, &mut || NOW)
        .unwrap();
    assert_eq!(after.reclaimed.len(), 1);
    assert!(!path.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// The caller's deadline is re-checked between deletions, never
/// mid-delete (#329): an exhausted window stops the pass at a
/// candidate boundary, counts the untouched `present` tail into
/// `eligible_remaining`, and the next pass resumes oldest-first —
/// the same checkpoint a body or byte bound reports.
#[test]
fn a_deadline_cut_stops_between_candidates_and_the_next_pass_resumes() {
    let dir = root("deadline-cut");
    let store = SqliteStore::in_memory(1).unwrap();
    let b1 = register(&store, &dir, "d1", NOW - 300, Some(NOW - 10), false, 8);
    let b2 = register(&store, &dir, "d2", NOW - 200, Some(NOW - 10), false, 8);
    let b3 = register(&store, &dir, "d3", NOW - 100, Some(NOW - 10), false, 8);

    // The first candidate's deadline check lands inside the window;
    // every later check is past it.
    let mut calls = 0u32;
    let report = store
        .retention_sweep(&params(), &dir, NOW, Some(NOW + 5), &mut || {
            calls += 1;
            if calls == 1 { NOW } else { NOW + 10 }
        })
        .unwrap();
    assert!(report.ran);
    assert!(report.deadline_cut, "the cut is reported: {report:?}");
    assert_eq!(report.reclaimed.len(), 1);
    assert_eq!(report.reclaimed[0].body_id, "d1");
    assert_eq!(
        report.eligible_remaining, 2,
        "the untouched present tail is counted: {report:?}"
    );
    assert!(!b1.exists());
    assert!(b2.exists());
    assert!(b3.exists());

    // The next pass — past the cadence gate — resumes oldest-first
    // and drains the remainder; a pass that was not cut reports no
    // deadline cut.
    let again = store
        .retention_sweep(&params(), &dir, NOW + 20, None, &mut || NOW + 20)
        .unwrap();
    assert!(again.ran);
    assert!(!again.deadline_cut);
    assert_eq!(again.reclaimed.len(), 2);
    assert_eq!(again.eligible_remaining, 0);
    assert!(!b2.exists());
    assert!(!b3.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A bound-stopped sweep is not a completed sweep (#329 review):
/// `retention_last_sweep_at` records completion only, so a
/// deadline-cut remainder keeps the cadence gate open and resumes on
/// the next pass — inside the interval, not after it.
#[test]
fn a_deadline_cut_sweep_does_not_advance_the_cadence() {
    let dir = root("cut-cadence");
    let store = SqliteStore::in_memory(1).unwrap();
    let b1 = register(&store, &dir, "c1", NOW - 300, Some(NOW - 10), false, 8);
    let b2 = register(&store, &dir, "c2", NOW - 200, Some(NOW - 10), false, 8);

    let mut calls = 0u32;
    let report = store
        .retention_sweep(&params(), &dir, NOW, Some(NOW + 5), &mut || {
            calls += 1;
            if calls == 1 { NOW } else { NOW + 10 }
        })
        .unwrap();
    assert!(report.deadline_cut, "{report:?}");
    assert_eq!(report.eligible_remaining, 1, "{report:?}");

    // Two seconds later — inside the 10 s interval — the remainder
    // resumes instead of cadence-deferring.
    let again = store
        .retention_sweep(&params(), &dir, NOW + 2, None, &mut || NOW + 2)
        .unwrap();
    assert!(again.ran, "a cut sweep keeps the gate open: {again:?}");
    assert_eq!(again.reclaimed.len(), 1);
    assert_eq!(again.eligible_remaining, 0);
    assert!(!b1.exists());
    assert!(!b2.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A bound-stopped sweep is not a completed sweep even when the
/// untouched tail carries no `present` candidates (#329 review):
/// `eligible_remaining` counts `present` rows only, so a tail of
/// `reclaiming` rows is invisible to it — the stop itself, not the
/// remainder count, must keep the cadence gate open.
#[test]
fn a_bound_stopped_sweep_with_a_reclaiming_tail_does_not_advance_the_cadence() {
    let dir = root("reclaiming-tail-cadence");
    let store = SqliteStore::in_memory(1).unwrap();
    // The older body sweeps out cleanly; the younger one's delete can
    // never succeed (its parent is a regular file), so the first pass
    // leaves it `reclaiming` — unfinished work that is not a `present`
    // candidate.
    let good = register(&store, &dir, "good", NOW - 300, Some(NOW - 10), false, 8);
    let blocker = dir.join("not-a-dir");
    std::fs::write(&blocker, "block").unwrap();
    store
        .register_body(&CatalogBody {
            body_id: "stuck".into(),
            category: "cas".into(),
            path: blocker.join("stuck.blob").to_string_lossy().into_owned(),
            bytes: 8,
            registered_unix_seconds: NOW - 200,
            eligible_after_unix_seconds: Some(NOW - 10),
            pinned: false,
        })
        .unwrap();

    // Pass 1 completes: `good` is reclaimed, `stuck` fails its delete
    // and stays `reclaiming` for a later pass to resume.
    let first = store
        .retention_sweep(&params(), &dir, NOW, None, &mut || NOW)
        .unwrap();
    assert!(first.ran);
    assert_eq!(first.reclaimed.len(), 1);
    assert!(!good.exists());
    assert_eq!(store.body_state("stuck").unwrap().unwrap().0, "reclaiming");

    // Pass 2 is deadline-cut on its first candidate: the tail is a
    // `reclaiming` row, so `eligible_remaining` reads 0 even though
    // the pass stopped before finishing.
    let cut = store
        .retention_sweep(&params(), &dir, NOW + 10, Some(NOW + 10), &mut || NOW + 10)
        .unwrap();
    assert!(cut.deadline_cut, "{cut:?}");
    assert_eq!(cut.eligible_remaining, 0, "{cut:?}");

    // Inside the interval the unfinished reclaim resumes instead of
    // cadence-deferring for a full interval.
    let again = store
        .retention_sweep(&params(), &dir, NOW + 11, None, &mut || NOW + 11)
        .unwrap();
    assert!(
        again.ran,
        "a bound-stopped sweep keeps the gate open: {again:?}"
    );
    assert_eq!(
        again.failed.len(),
        1,
        "the reclaiming row is resumed, not left for the interval: {again:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// #329 review: where the byte bound and the window both govern the
/// same remainder the item bound takes precedence — the same
/// attribution rule the body bound already applies. A candidate that
/// would trip both stops the pass as a bound stop: `deadline_cut`
/// stays false, the untouched tail still counts, and the unfinished
/// sweep keeps the cadence gate open.
#[test]
fn a_byte_bound_stop_past_the_window_is_not_a_deadline_cut() {
    let dir = root("byte-bound-past-window");
    let store = SqliteStore::in_memory(1).unwrap();
    let a = register(&store, &dir, "a", NOW - 300, Some(NOW - 10), false, 60);
    let b = register(&store, &dir, "b", NOW - 200, Some(NOW - 10), false, 60);

    let mut p = params();
    p.max_bytes = 100;
    // The first candidate's deadline check lands inside the window;
    // every later read is past it — the byte bound trips on `b` while
    // the window is also closed, and the bound takes the attribution.
    let mut calls = 0u32;
    let report = store
        .retention_sweep(&p, &dir, NOW, Some(NOW + 5), &mut || {
            calls += 1;
            if calls == 1 { NOW } else { NOW + 10 }
        })
        .unwrap();
    assert!(report.ran);
    assert_eq!(report.reclaimed.len(), 1);
    assert!(
        !report.deadline_cut,
        "the byte bound, not the window, stopped the pass: {report:?}"
    );
    assert_eq!(
        report.eligible_remaining, 1,
        "the bound-held remainder still counts: {report:?}"
    );
    assert!(!a.exists());
    assert!(b.exists());

    // A bound stop is still an unfinished sweep: the cadence gate
    // stays open and the remainder resumes inside the interval.
    let again = store
        .retention_sweep(&p, &dir, NOW + 2, None, &mut || NOW + 2)
        .unwrap();
    assert!(again.ran, "{again:?}");
    assert_eq!(again.reclaimed.len(), 1);
    assert!(!b.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// #329 review: a completed sweep that examined every candidate and
/// held the oversized one IS complete — the hold is a disposition,
/// not an unexamined remainder. The cadence stamp records the
/// completion so the next pass honors the interval instead of
/// re-sweeping the same hold every pass.
#[test]
fn a_completed_sweep_holding_an_oversized_body_advances_the_cadence() {
    let dir = root("oversized-cadence");
    let store = SqliteStore::in_memory(1).unwrap();
    let oversized = register(
        &store,
        &dir,
        "oversized",
        NOW - 300,
        Some(NOW - 10),
        false,
        200,
    );

    let mut p = params();
    p.max_bytes = 100;
    let report = store
        .retention_sweep(&p, &dir, NOW, None, &mut || NOW)
        .unwrap();
    assert!(report.ran);
    assert_eq!(report.reclaimed.len(), 0);
    assert!(
        report
            .held
            .iter()
            .any(|h| h.body_id == "oversized" && h.reason == "exceeds_max_bytes"),
        "{:?}",
        report.held
    );
    assert!(oversized.exists());

    // Inside the interval the next pass is cadence-deferred: the
    // sweep completed, the held body is already dispositioned.
    let again = store
        .retention_sweep(&p, &dir, NOW + 2, None, &mut || NOW + 2)
        .unwrap();
    assert!(
        !again.ran && again.defer_reason.as_deref() == Some("cadence"),
        "a completed sweep honors its interval: {again:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// #329 review: a bound-stopped pass persists a resume checkpoint, so
/// the next pass continues at the first unserviced candidate — a held
/// prefix the previous pass already dispositioned is not re-walked
/// under the next window. Without the checkpoint a persistent held
/// prefix could consume every pass's window while reclaimable bodies
/// behind it starve and the cadence gate stays open forever.
#[test]
fn a_deadline_cut_resumes_the_unserviced_remainder_past_held_bodies() {
    let dir = root("resume-past-held");
    let store = SqliteStore::in_memory(1).unwrap();
    let oversized = register(
        &store,
        &dir,
        "oversized",
        NOW - 300,
        Some(NOW - 10),
        false,
        200,
    );
    let t1 = register(&store, &dir, "tail1", NOW - 200, Some(NOW - 10), false, 8);
    let t2 = register(&store, &dir, "tail2", NOW - 100, Some(NOW - 10), false, 8);

    let mut p = params();
    p.max_bytes = 100;

    // Pass 1: the window covers the oversized hold, then closes before
    // the reclaimable tail — the cut persists the checkpoint at tail1.
    let mut calls = 0u32;
    let report = store
        .retention_sweep(&p, &dir, NOW, Some(NOW + 5), &mut || {
            calls += 1;
            if calls == 1 { NOW } else { NOW + 10 }
        })
        .unwrap();
    assert!(report.deadline_cut, "{report:?}");
    assert_eq!(report.eligible_remaining, 2, "{report:?}");
    assert!(
        report
            .held
            .iter()
            .any(|h| h.body_id == "oversized" && h.reason == "exceeds_max_bytes"),
        "{:?}",
        report.held
    );

    // Pass 2 — inside the interval on the open gate — resumes at the
    // checkpoint: the tail is reclaimed and the already-held prefix is
    // not re-examined under this pass's window.
    let again = store
        .retention_sweep(&p, &dir, NOW + 2, None, &mut || NOW + 2)
        .unwrap();
    assert!(again.ran);
    assert!(!again.deadline_cut);
    assert_eq!(again.reclaimed.len(), 2, "{again:?}");
    assert!(
        !again.held.iter().any(|h| h.body_id == "oversized"),
        "the serviced prefix is not re-walked on the resumed pass: {:?}",
        again.held
    );
    assert!(!t1.exists());
    assert!(!t2.exists());

    // The resumed pass completed the sweep, so the checkpoint cleared:
    // after the interval a fresh pass re-examines the held prefix
    // from the head instead of skipping it forever.
    let fresh = store
        .retention_sweep(&p, &dir, NOW + 30, None, &mut || NOW + 30)
        .unwrap();
    assert!(fresh.ran);
    assert!(
        fresh
            .held
            .iter()
            .any(|h| h.body_id == "oversized" && h.reason == "exceeds_max_bytes"),
        "the next rotation re-examines the held body: {:?}",
        fresh.held
    );
    assert!(oversized.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// The resume checkpoint is durable state, not an in-process cursor:
/// a store closed and reopened between passes resumes at the recorded
/// position exactly as a restarted loop would.
#[test]
fn the_resume_checkpoint_survives_a_store_reopen() {
    let dir = root("resume-reopen");
    let db = dir.join("store.db");
    let oversized = {
        let store = SqliteStore::open(&db, 1).unwrap();
        let oversized = register(
            &store,
            &dir,
            "oversized",
            NOW - 300,
            Some(NOW - 10),
            false,
            200,
        );
        let tail = register(&store, &dir, "tail", NOW - 200, Some(NOW - 10), false, 8);

        let mut p = params();
        p.max_bytes = 100;
        let mut calls = 0u32;
        let report = store
            .retention_sweep(&p, &dir, NOW, Some(NOW + 5), &mut || {
                calls += 1;
                if calls == 1 { NOW } else { NOW + 10 }
            })
            .unwrap();
        assert!(report.deadline_cut, "{report:?}");
        assert!(tail.exists());
        oversized
    };

    // A reopened store resumes at the persisted checkpoint: the tail
    // is reclaimed without re-examining the held prefix.
    let store = SqliteStore::open(&db, 1).unwrap();
    let mut p = params();
    p.max_bytes = 100;
    let again = store
        .retention_sweep(&p, &dir, NOW + 2, None, &mut || NOW + 2)
        .unwrap();
    assert!(again.ran);
    assert_eq!(again.reclaimed.len(), 1, "{again:?}");
    assert_eq!(again.reclaimed[0].body_id, "tail");
    assert!(
        !again.held.iter().any(|h| h.body_id == "oversized"),
        "the checkpoint survives the reopen: {:?}",
        again.held
    );
    assert!(oversized.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A corrupt or undecodable checkpoint degrades to a full pass — it
/// re-scans the head rather than skipping unserviced work (#329).
#[test]
fn a_corrupt_resume_checkpoint_falls_back_to_a_full_pass() {
    let dir = root("resume-corrupt");
    let db = dir.join("store.db");
    let oversized;
    {
        let store = SqliteStore::open(&db, 1).unwrap();
        oversized = register(
            &store,
            &dir,
            "oversized",
            NOW - 300,
            Some(NOW - 10),
            false,
            200,
        );
        register(&store, &dir, "tail", NOW - 200, Some(NOW - 10), false, 8);

        let mut p = params();
        p.max_bytes = 100;
        let mut calls = 0u32;
        let report = store
            .retention_sweep(&p, &dir, NOW, Some(NOW + 5), &mut || {
                calls += 1;
                if calls == 1 { NOW } else { NOW + 10 }
            })
            .unwrap();
        assert!(report.deadline_cut, "{report:?}");
    }

    // Corrupt the persisted checkpoint value directly.
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute(
            "UPDATE store_meta SET value='not json' \
             WHERE key='retention_sweep_resume'",
            [],
        )
        .unwrap();
    }

    // The undecodable checkpoint falls back to a full oldest-first
    // pass: the held prefix is re-examined and the tail reclaimed in
    // the same pass.
    let store = SqliteStore::open(&db, 1).unwrap();
    let mut p = params();
    p.max_bytes = 100;
    let report = store
        .retention_sweep(&p, &dir, NOW + 2, None, &mut || NOW + 2)
        .unwrap();
    assert!(report.ran);
    assert_eq!(report.reclaimed.len(), 1, "{report:?}");
    assert!(
        report
            .held
            .iter()
            .any(|h| h.body_id == "oversized" && h.reason == "exceeds_max_bytes"),
        "a corrupt checkpoint re-scans, never skips: {:?}",
        report.held
    );
    assert!(oversized.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// #329 review: the resume checkpoint bounds the *dispositioned*
/// prefix only — it never skips unfinished work. A `reclaiming` row
/// before the checkpoint (a delete that failed last pass) is retried
/// on the very next pass — the contract's idempotent-retry rule — and
/// a `present` body that became eligible after the checkpoint was
/// written is walked in position instead of waiting for the tail to
/// drain. The already-held prefix stays skipped.
#[test]
fn a_resume_checkpoint_still_retries_reclaiming_rows_and_newly_eligible_bodies() {
    let dir = root("resume-unfinished");
    let store = SqliteStore::in_memory(1).unwrap();
    // `flaky` can never delete (its parent is a regular file), `held`
    // is oversized under the byte bound, `tail` is plain reclaimable.
    // `late` sorts before `tail` but only becomes eligible after
    // pass 1's checkpoint write — new work, not a serviced prefix row.
    let blocker = dir.join("not-a-dir");
    std::fs::write(&blocker, "block").unwrap();
    store
        .register_body(&CatalogBody {
            body_id: "flaky".into(),
            category: "cas".into(),
            path: blocker.join("flaky.blob").to_string_lossy().into_owned(),
            bytes: 8,
            registered_unix_seconds: NOW - 400,
            eligible_after_unix_seconds: Some(NOW - 10),
            pinned: false,
        })
        .unwrap();
    let held = register(&store, &dir, "held", NOW - 300, Some(NOW - 10), false, 200);
    let late = register(&store, &dir, "late", NOW - 200, Some(NOW + 1), false, 8);
    let tail = register(&store, &dir, "tail", NOW - 100, Some(NOW - 10), false, 8);

    let mut p = params();
    p.max_bytes = 100;

    // Pass 1: the window covers the failed delete and the oversized
    // hold, then closes before `tail` — the checkpoint lands at tail.
    let mut calls = 0u32;
    let report = store
        .retention_sweep(&p, &dir, NOW, Some(NOW + 5), &mut || {
            calls += 1;
            if calls <= 2 { NOW } else { NOW + 10 }
        })
        .unwrap();
    assert!(report.deadline_cut, "{report:?}");
    assert_eq!(report.failed.len(), 1, "{report:?}");
    assert!(
        report
            .held
            .iter()
            .any(|h| h.body_id == "held" && h.reason == "exceeds_max_bytes"),
        "{:?}",
        report.held
    );
    assert_eq!(store.body_state("flaky").unwrap().unwrap().0, "reclaiming");
    assert!(late.exists());

    // Pass 2 — inside the interval on the open gate — resumes at the
    // checkpoint but still walks the unfinished marked set first and
    // the body that became eligible after the write.
    let again = store
        .retention_sweep(&p, &dir, NOW + 2, None, &mut || NOW + 2)
        .unwrap();
    assert!(again.ran);
    assert!(
        again.failed.iter().any(|h| h.body_id == "flaky"),
        "the reclaiming row is retried immediately, not after the tail: {:?}",
        again.failed
    );
    assert!(
        !again.held.iter().any(|h| h.body_id == "held"),
        "the dispositioned held prefix stays skipped: {:?}",
        again.held
    );
    let reclaimed: Vec<&str> = again.reclaimed.iter().map(|r| r.body_id.as_str()).collect();
    assert!(
        reclaimed.contains(&"late"),
        "a body that became eligible after the checkpoint is new work: {reclaimed:?}"
    );
    assert!(reclaimed.contains(&"tail"), "{reclaimed:?}");
    assert!(!late.exists());
    assert!(!tail.exists());
    assert!(held.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// #329 review: a body that was pinned when a bound-stopped pass wrote
/// its resume checkpoint was absent from that pass's candidate query —
/// it was never dispositioned. Discharging the pin after the write must
/// make the body serviceable on the next pass even though its old
/// `eligible_after` sorts before the checkpoint.
#[test]
fn a_checkpoint_does_not_skip_a_body_unpinned_after_it_was_written() {
    let dir = root("resume-unpin");
    let store = SqliteStore::in_memory(1).unwrap();
    let pinned = register(&store, &dir, "pinned", NOW - 400, Some(NOW - 10), true, 8);
    let held = register(&store, &dir, "held", NOW - 300, Some(NOW - 10), false, 200);
    let tail = register(&store, &dir, "tail", NOW - 200, Some(NOW - 10), false, 8);

    let mut p = params();
    p.max_bytes = 100;
    let mut calls = 0u32;
    let report = store
        .retention_sweep(&p, &dir, NOW, Some(NOW + 5), &mut || {
            calls += 1;
            if calls == 1 { NOW } else { NOW + 10 }
        })
        .unwrap();
    assert!(report.deadline_cut, "{report:?}");
    assert!(pinned.exists());

    store.set_body_pin("pinned", "registered", false).unwrap();

    let again = store
        .retention_sweep(&p, &dir, NOW + 2, None, &mut || NOW + 2)
        .unwrap();
    assert!(again.ran);
    let reclaimed: Vec<&str> = again.reclaimed.iter().map(|r| r.body_id.as_str()).collect();
    assert!(
        reclaimed.contains(&"pinned"),
        "the newly serviceable unpinned body is reclaimed: {reclaimed:?} / {again:?}"
    );
    assert!(reclaimed.contains(&"tail"), "{reclaimed:?}");
    assert!(!pinned.exists());
    assert!(!tail.exists());
    assert!(held.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// #329 review: the pin-state path is a second way a pre-checkpoint
/// body becomes serviceable without a newer `eligible_after`.
#[test]
fn a_checkpoint_does_not_skip_a_body_unpinned_through_pin_state() {
    let dir = root("resume-unpin-state");
    let store = SqliteStore::in_memory(1).unwrap();
    let pinned = register(&store, &dir, "pinned", NOW - 400, Some(NOW - 10), false, 8);
    store.set_pin_state("pinned", PinState::Active).unwrap();
    let held = register(&store, &dir, "held", NOW - 300, Some(NOW - 10), false, 200);
    let tail = register(&store, &dir, "tail", NOW - 200, Some(NOW - 10), false, 8);

    let mut p = params();
    p.max_bytes = 100;
    let mut calls = 0u32;
    let report = store
        .retention_sweep(&p, &dir, NOW, Some(NOW + 5), &mut || {
            calls += 1;
            if calls == 1 { NOW } else { NOW + 10 }
        })
        .unwrap();
    assert!(report.deadline_cut, "{report:?}");
    assert!(pinned.exists());

    store.set_pin_state("pinned", PinState::None).unwrap();

    let again = store
        .retention_sweep(&p, &dir, NOW + 2, None, &mut || NOW + 2)
        .unwrap();
    assert!(again.ran);
    let reclaimed: Vec<&str> = again.reclaimed.iter().map(|r| r.body_id.as_str()).collect();
    assert!(
        reclaimed.contains(&"pinned"),
        "a pin_state-cleared body is reclaimed: {reclaimed:?} / {again:?}"
    );
    assert!(reclaimed.contains(&"tail"), "{reclaimed:?}");
    assert!(!pinned.exists());
    assert!(!tail.exists());
    assert!(held.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// #329 review: a row reclaimed before the checkpoint pass was absent
/// from its candidate query; re-observing it after the write restores
/// `present` with the old eligibility horizon. It must be walked on the
/// next pass rather than skipped by the checkpoint's write-time test.
#[test]
fn a_checkpoint_does_not_skip_a_body_restored_after_it_was_written() {
    let dir = root("resume-restore");
    let store = SqliteStore::in_memory(1).unwrap();
    let restored = register(
        &store,
        &dir,
        "restored",
        NOW - 400,
        Some(NOW - 10),
        false,
        8,
    );
    let held = register(&store, &dir, "held", NOW - 300, Some(NOW - 10), false, 200);
    let tail = register(&store, &dir, "tail", NOW - 200, Some(NOW - 10), false, 8);

    let mut p = params();
    p.max_bytes = 100;
    let settings: CategorySettings = [("cas".to_string(), CategoryLimits::new(Some(10), None))]
        .into_iter()
        .collect();
    let reclaim = store
        .reclaim_catalogue_body("restored", &settings, &dir, &[], NOW)
        .unwrap();
    assert!(reclaim.reclaimed, "{reclaim:?}");
    assert!(!restored.exists());

    let mut calls = 0u32;
    let report = store
        .retention_sweep(&p, &dir, NOW, Some(NOW + 5), &mut || {
            calls += 1;
            if calls == 1 { NOW } else { NOW + 10 }
        })
        .unwrap();
    assert!(report.deadline_cut, "{report:?}");

    // Re-observe after the checkpoint write: the horizon extends to
    // NOW - 5, still not newer than the checkpoint's NOW.
    std::fs::write(&restored, vec![0u8; 8]).unwrap();
    workloop_core::store::BodyCatalog::register_body(
        &store,
        &workloop_core::store::NewCatalogBody {
            body_id: "restored".into(),
            category: "cas".into(),
            path: restored.to_string_lossy().into_owned(),
            bytes: 8,
            registered_unix_seconds: NOW - 400,
            eligible_after_unix_seconds: Some(NOW - 5),
            pinned: false,
        },
    )
    .unwrap();
    assert_eq!(store.body_state("restored").unwrap().unwrap().0, "present");

    let again = store
        .retention_sweep(&p, &dir, NOW + 2, None, &mut || NOW + 2)
        .unwrap();
    assert!(again.ran);
    let reclaimed: Vec<&str> = again.reclaimed.iter().map(|r| r.body_id.as_str()).collect();
    assert!(
        reclaimed.contains(&"restored"),
        "the restored body is reclaimed: {reclaimed:?} / {again:?}"
    );
    assert!(reclaimed.contains(&"tail"), "{reclaimed:?}");
    assert!(!restored.exists());
    assert!(!tail.exists());
    assert!(held.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A body registered after the checkpoint write is new work even when
/// its backdated registration key sorts before the checkpoint and its
/// eligibility horizon is older than the checkpoint clock.
#[test]
fn a_checkpoint_does_not_skip_a_body_registered_after_it_was_written() {
    let dir = root("resume-register");
    let store = SqliteStore::in_memory(1).unwrap();
    let held = register(&store, &dir, "held", NOW - 300, Some(NOW - 10), false, 200);
    let tail = register(&store, &dir, "tail", NOW - 200, Some(NOW - 10), false, 8);

    let mut p = params();
    p.max_bytes = 100;
    let mut calls = 0u32;
    let report = store
        .retention_sweep(&p, &dir, NOW, Some(NOW + 5), &mut || {
            calls += 1;
            if calls == 1 { NOW } else { NOW + 10 }
        })
        .unwrap();
    assert!(report.deadline_cut, "{report:?}");

    let new = register(&store, &dir, "new", NOW - 500, Some(NOW - 5), false, 8);
    let again = store
        .retention_sweep(&p, &dir, NOW + 2, None, &mut || NOW + 2)
        .unwrap();
    assert!(again.ran);
    let reclaimed: Vec<&str> = again.reclaimed.iter().map(|r| r.body_id.as_str()).collect();
    assert!(
        reclaimed.contains(&"new"),
        "the newly registered body is walked: {reclaimed:?} / {again:?}"
    );
    assert!(reclaimed.contains(&"tail"), "{reclaimed:?}");
    assert!(!new.exists());
    assert!(!tail.exists());
    assert!(held.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// #329 review: a pre-checkpoint body whose eligibility horizon is
/// newer than the checkpoint write time is already retained by the
/// `eligible_after > written` arm of the filter. Discharging its pin
/// must not clear the checkpoint — otherwise the already-serviced held
/// prefix is re-walked and the starvation protection is lost.
#[test]
fn a_checkpoint_survives_unpinning_a_pre_checkpoint_body_with_newer_eligible_after() {
    let dir = root("resume-unpin-future");
    let store = SqliteStore::in_memory(1).unwrap();
    let pinned = register(&store, &dir, "pinned", NOW - 400, Some(NOW + 100), true, 8);
    let held = register(&store, &dir, "held", NOW - 300, Some(NOW - 10), false, 200);
    let tail = register(&store, &dir, "tail", NOW - 200, Some(NOW - 10), false, 8);

    let mut p = params();
    p.max_bytes = 100;
    let mut calls = 0u32;
    let report = store
        .retention_sweep(&p, &dir, NOW, Some(NOW + 5), &mut || {
            calls += 1;
            if calls == 1 { NOW } else { NOW + 10 }
        })
        .unwrap();
    assert!(report.deadline_cut, "{report:?}");
    assert!(pinned.exists());

    store.set_body_pin("pinned", "registered", false).unwrap();

    let again = store
        .retention_sweep(&p, &dir, NOW + 2, None, &mut || NOW + 2)
        .unwrap();
    assert!(again.ran);
    assert!(
        !again.held.iter().any(|h| h.body_id == "held"),
        "a future-horizon unpin must not clear the checkpoint: {:?}",
        again.held
    );
    let reclaimed: Vec<&str> = again.reclaimed.iter().map(|r| r.body_id.as_str()).collect();
    assert!(reclaimed.contains(&"tail"), "{reclaimed:?}");
    assert!(!tail.exists());
    assert!(held.exists());
    assert!(pinned.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// #329 review: a serviceability transition concurrent with a sweep
/// whose key sorts at or after the checkpoint's resume key is retained
/// by the next pass's normal key comparison; it must not discard the
/// checkpoint and force a held-prefix re-walk.
#[test]
fn a_checkpoint_survives_concurrent_registration_after_resume_key() {
    let dir = root("resume-concurrent-after");
    let store = SqliteStore::in_memory(1).unwrap();
    let held = register(&store, &dir, "held", NOW - 300, Some(NOW - 10), false, 200);
    let tail = register(&store, &dir, "tail", NOW - 200, Some(NOW - 10), false, 8);
    let new_path = dir.join("new.blob");
    let mut registered = false;

    let mut p = params();
    p.max_bytes = 100;
    let mut calls = 0u32;
    let report = store
        .retention_sweep(&p, &dir, NOW, Some(NOW + 5), &mut || {
            calls += 1;
            if calls == 1 {
                std::fs::write(&new_path, vec![0u8; 8]).unwrap();
                store
                    .register_body(&CatalogBody {
                        body_id: "new".into(),
                        category: "cas".into(),
                        path: new_path.to_string_lossy().into_owned(),
                        bytes: 8,
                        registered_unix_seconds: NOW - 100,
                        eligible_after_unix_seconds: Some(NOW - 10),
                        pinned: false,
                    })
                    .unwrap();
                registered = true;
                NOW
            } else {
                NOW + 10
            }
        })
        .unwrap();
    assert!(registered);
    assert!(report.deadline_cut, "{report:?}");

    let again = store
        .retention_sweep(&p, &dir, NOW + 2, None, &mut || NOW + 2)
        .unwrap();
    assert!(again.ran);
    assert!(
        !again.held.iter().any(|h| h.body_id == "held"),
        "a transition after the resume key keeps the checkpoint: {:?}",
        again.held
    );
    let reclaimed: Vec<&str> = again.reclaimed.iter().map(|r| r.body_id.as_str()).collect();
    assert!(reclaimed.contains(&"tail"), "{reclaimed:?}");
    assert!(reclaimed.contains(&"new"), "{reclaimed:?}");
    assert!(!tail.exists());
    assert!(!new_path.exists());
    assert!(held.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// #329 review: a serviceability transition concurrent with a sweep
/// whose key sorts before the checkpoint's resume key must discard the
/// checkpoint so the next pass walks the new work instead of skipping
/// it behind the checkpoint.
#[test]
fn a_concurrent_registration_before_the_resume_key_discards_the_checkpoint() {
    let dir = root("resume-concurrent-before");
    let store = SqliteStore::in_memory(1).unwrap();
    let _held = register(&store, &dir, "held", NOW - 300, Some(NOW - 10), false, 200);
    let tail = register(&store, &dir, "tail", NOW - 200, Some(NOW - 10), false, 8);
    let new_path = dir.join("before.blob");
    let mut registered = false;

    let mut p = params();
    p.max_bytes = 100;
    let mut calls = 0u32;
    let report = store
        .retention_sweep(&p, &dir, NOW, Some(NOW + 5), &mut || {
            calls += 1;
            if calls == 1 {
                std::fs::write(&new_path, vec![0u8; 8]).unwrap();
                store
                    .register_body(&CatalogBody {
                        body_id: "before".into(),
                        category: "cas".into(),
                        path: new_path.to_string_lossy().into_owned(),
                        bytes: 8,
                        registered_unix_seconds: NOW - 400,
                        eligible_after_unix_seconds: Some(NOW - 5),
                        pinned: false,
                    })
                    .unwrap();
                registered = true;
                NOW
            } else {
                NOW + 10
            }
        })
        .unwrap();
    assert!(registered);
    assert!(report.deadline_cut, "{report:?}");

    let again = store
        .retention_sweep(&p, &dir, NOW + 2, None, &mut || NOW + 2)
        .unwrap();
    assert!(again.ran);
    let reclaimed: Vec<&str> = again.reclaimed.iter().map(|r| r.body_id.as_str()).collect();
    assert!(
        reclaimed.contains(&"before"),
        "the concurrent pre-checkpoint registration is walked: {reclaimed:?} / {again:?}"
    );
    assert!(reclaimed.contains(&"tail"), "{reclaimed:?}");
    assert!(!new_path.exists());
    assert!(!tail.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// #329 review: a concurrent unpin during Phase B of a row whose
/// eligibility horizon is newer than the checkpoint write time is
/// already retained by the filter's `eligible_after > written` arm;
/// it must not discard the checkpoint and re-walk the held prefix.
#[test]
fn a_checkpoint_survives_concurrent_unpinning_of_a_row_with_newer_eligible_after() {
    let dir = root("resume-concurrent-unpin-future");
    let store = SqliteStore::in_memory(1).unwrap();
    let pinned = register(&store, &dir, "pinned", NOW - 400, Some(NOW + 100), true, 8);
    let held = register(&store, &dir, "held", NOW - 300, Some(NOW - 10), false, 200);
    let tail = register(&store, &dir, "tail", NOW - 200, Some(NOW - 10), false, 8);
    let mut unpinned = false;

    let mut p = params();
    p.max_bytes = 100;
    let mut calls = 0u32;
    let report = store
        .retention_sweep(&p, &dir, NOW, Some(NOW + 5), &mut || {
            calls += 1;
            if calls == 1 {
                store.set_body_pin("pinned", "registered", false).unwrap();
                unpinned = true;
                NOW
            } else {
                NOW + 10
            }
        })
        .unwrap();
    assert!(unpinned);
    assert!(report.deadline_cut, "{report:?}");

    let again = store
        .retention_sweep(&p, &dir, NOW + 2, None, &mut || NOW + 2)
        .unwrap();
    assert!(again.ran);
    assert!(
        !again.held.iter().any(|h| h.body_id == "held"),
        "a future-horizon concurrent unpin keeps the checkpoint: {:?}",
        again.held
    );
    let reclaimed: Vec<&str> = again.reclaimed.iter().map(|r| r.body_id.as_str()).collect();
    assert!(reclaimed.contains(&"tail"), "{reclaimed:?}");
    assert!(!tail.exists());
    assert!(held.exists());
    assert!(pinned.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// #329 review: exercise `restore_body_presence` directly (not only via
/// the register replay) with an old horizon — the restored row must be
/// walked on the next pass instead of being skipped by the checkpoint.
#[test]
fn restore_body_presence_clears_a_covering_checkpoint_for_an_old_horizon() {
    let dir = root("resume-restore-direct-old");
    let store = SqliteStore::in_memory(1).unwrap();
    let restored = register(
        &store,
        &dir,
        "restored",
        NOW - 400,
        Some(NOW - 10),
        false,
        8,
    );
    let held = register(&store, &dir, "held", NOW - 300, Some(NOW - 10), false, 200);
    let tail = register(&store, &dir, "tail", NOW - 200, Some(NOW - 10), false, 8);
    let settings: CategorySettings = [("cas".to_string(), CategoryLimits::new(Some(10), None))]
        .into_iter()
        .collect();
    store
        .reclaim_catalogue_body("restored", &settings, &dir, &[], NOW)
        .unwrap();
    assert_eq!(
        store.body_state("restored").unwrap().unwrap().0,
        "reclaimed"
    );

    let mut p = params();
    p.max_bytes = 100;
    let mut calls = 0u32;
    let report = store
        .retention_sweep(&p, &dir, NOW, Some(NOW + 5), &mut || {
            calls += 1;
            if calls == 1 { NOW } else { NOW + 10 }
        })
        .unwrap();
    assert!(report.deadline_cut, "{report:?}");

    std::fs::write(&restored, vec![0u8; 8]).unwrap();
    store.restore_body_presence("restored").unwrap();
    assert_eq!(store.body_state("restored").unwrap().unwrap().0, "present");

    let again = store
        .retention_sweep(&p, &dir, NOW + 2, None, &mut || NOW + 2)
        .unwrap();
    assert!(again.ran);
    let reclaimed: Vec<&str> = again.reclaimed.iter().map(|r| r.body_id.as_str()).collect();
    assert!(
        reclaimed.contains(&"restored"),
        "restore_body_presence clears the covering checkpoint: {reclaimed:?} / {again:?}"
    );
    assert!(reclaimed.contains(&"tail"), "{reclaimed:?}");
    assert!(!restored.exists());
    assert!(!tail.exists());
    assert!(held.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// #329 review: `restore_body_presence` on a row with a future horizon
/// keeps the checkpoint because the row is already retained by
/// `eligible_after > written`; the dispositioned held prefix stays
/// skipped until the horizon matures.
#[test]
fn restore_body_presence_keeps_a_checkpoint_for_a_future_horizon() {
    let dir = root("resume-restore-direct-future");
    let db = dir.join("store.db");
    let restored;
    {
        let store = SqliteStore::open(&db, 1).unwrap();
        restored = register(
            &store,
            &dir,
            "restored",
            NOW - 400,
            Some(NOW - 10),
            false,
            8,
        );
        let settings: CategorySettings = [("cas".to_string(), CategoryLimits::new(Some(10), None))]
            .into_iter()
            .collect();
        store
            .reclaim_catalogue_body("restored", &settings, &dir, &[], NOW)
            .unwrap();
    }
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute(
            "UPDATE body_catalog SET eligible_after_unix_seconds=?1 WHERE body_id='restored'",
            rusqlite::params![NOW + 100],
        )
        .unwrap();
    }
    let store = SqliteStore::open(&db, 1).unwrap();
    let held = register(&store, &dir, "held", NOW - 300, Some(NOW - 10), false, 200);
    let tail = register(&store, &dir, "tail", NOW - 200, Some(NOW - 10), false, 8);

    let mut p = params();
    p.max_bytes = 100;
    let mut calls = 0u32;
    let report = store
        .retention_sweep(&p, &dir, NOW, Some(NOW + 5), &mut || {
            calls += 1;
            if calls == 1 { NOW } else { NOW + 10 }
        })
        .unwrap();
    assert!(report.deadline_cut, "{report:?}");

    std::fs::write(&restored, vec![0u8; 8]).unwrap();
    store.restore_body_presence("restored").unwrap();
    assert_eq!(store.body_state("restored").unwrap().unwrap().0, "present");

    let again = store
        .retention_sweep(&p, &dir, NOW + 2, None, &mut || NOW + 2)
        .unwrap();
    assert!(again.ran);
    assert!(
        !again.held.iter().any(|h| h.body_id == "held"),
        "a future-horizon restore keeps the checkpoint: {:?}",
        again.held
    );
    let reclaimed: Vec<&str> = again.reclaimed.iter().map(|r| r.body_id.as_str()).collect();
    assert!(reclaimed.contains(&"tail"), "{reclaimed:?}");
    assert!(!tail.exists());
    assert!(held.exists());
    assert!(restored.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// #329 review: the risky set must retain every transition's
/// eligible_after, not just the smallest or the latest key. A
/// future-horizon transition with the smallest key and another with the
/// largest key must not mask an old-horizon transition in between: the
/// checkpoint is discarded and the old-horizon row is reclaimed.
#[test]
fn concurrent_transitions_with_a_newer_horizon_smaller_key_do_not_mask_an_old_horizon_entry() {
    let dir = root("resume-concurrent-mixed-horizon");
    let store = SqliteStore::in_memory(1).unwrap();
    let future_min = register(
        &store,
        &dir,
        "future-min",
        NOW - 500,
        Some(NOW + 100),
        true,
        8,
    );
    let old_mid = register(&store, &dir, "old-mid", NOW - 450, Some(NOW - 10), true, 8);
    let future_max = register(
        &store,
        &dir,
        "future-max",
        NOW - 400,
        Some(NOW + 100),
        true,
        8,
    );
    let held = register(&store, &dir, "held", NOW - 300, Some(NOW - 10), false, 200);
    let tail = register(&store, &dir, "tail", NOW - 200, Some(NOW - 10), false, 8);

    let mut p = params();
    p.max_bytes = 100;
    let mut calls = 0u32;
    let report = store
        .retention_sweep(&p, &dir, NOW, Some(NOW + 5), &mut || {
            calls += 1;
            if calls == 1 {
                store
                    .set_body_pin("future-min", "registered", false)
                    .unwrap();
                store.set_body_pin("old-mid", "registered", false).unwrap();
                store
                    .set_body_pin("future-max", "registered", false)
                    .unwrap();
                NOW
            } else {
                NOW + 10
            }
        })
        .unwrap();
    assert!(report.deadline_cut, "{report:?}");

    let again = store
        .retention_sweep(&p, &dir, NOW + 2, None, &mut || NOW + 2)
        .unwrap();
    assert!(again.ran);
    let reclaimed: Vec<&str> = again.reclaimed.iter().map(|r| r.body_id.as_str()).collect();
    assert!(
        reclaimed.contains(&"old-mid"),
        "the old-horizon transition is not masked by future-horizon entries: {reclaimed:?} / {again:?}"
    );
    assert!(reclaimed.contains(&"tail"), "{reclaimed:?}");
    assert!(!old_mid.exists());
    assert!(!tail.exists());
    assert!(future_min.exists());
    assert!(future_max.exists());
    assert!(held.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// #329 review: more than 64 distinct serviceability transitions in
/// one pass overflow the bounded risky set, which conservatively
/// discards the checkpoint so the next pass full-scans.
#[test]
fn risky_set_overflow_discards_the_checkpoint_conservatively() {
    let dir = root("resume-risky-overflow");
    let store = SqliteStore::in_memory(1).unwrap();
    let held = register(&store, &dir, "held", NOW - 300, Some(NOW - 10), false, 200);
    let tail = register(&store, &dir, "tail", NOW - 200, Some(NOW - 10), false, 8);
    let mut registered = 0u32;

    let mut p = params();
    p.max_bytes = 100;
    let mut calls = 0u32;
    let report = store
        .retention_sweep(&p, &dir, NOW, Some(NOW + 5), &mut || {
            calls += 1;
            if calls == 1 {
                for i in 0..65 {
                    register(
                        &store,
                        &dir,
                        &format!("bulk-{i}"),
                        NOW - 3000 + i,
                        Some(NOW + 100),
                        false,
                        8,
                    );
                    registered += 1;
                }
                NOW
            } else {
                NOW + 10
            }
        })
        .unwrap();
    assert_eq!(registered, 65);
    assert!(report.deadline_cut, "{report:?}");

    let again = store
        .retention_sweep(&p, &dir, NOW + 2, None, &mut || NOW + 2)
        .unwrap();
    assert!(again.ran);
    assert!(
        again
            .held
            .iter()
            .any(|h| h.body_id == "held" && h.reason == "exceeds_max_bytes"),
        "overflow falls back to a full pass: {again:?}"
    );
    let reclaimed: Vec<&str> = again.reclaimed.iter().map(|r| r.body_id.as_str()).collect();
    assert!(reclaimed.contains(&"tail"), "{reclaimed:?}");
    assert!(!tail.exists());
    assert!(held.exists());
    let _ = std::fs::remove_dir_all(&dir);
}
