//! Durable artifact-handoff contract (docs/worker-protocol.md):
//! `export_started → bundle → quarantine import → ref → acknowledged`,
//! driven by real git repositories. Crash windows resume from the last
//! committed row; absent, invalid, and acknowledged artifacts stay
//! distinguishable; the workspace and bundle are reclaimable only after
//! the row is acknowledged *and* the ref resolves to `produced`.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use workloop_core::command::{CommandBody, CommandDecision, CommandEffect, CommandRequest};
use workloop_core::domain::*;
use workloop_core::identity::*;
use workloop_core::observation::{IssueState, Observation, ObservationFact};
use workloop_core::ports::{ProcessControlPort, ProcessEvidence, SignalOutcome, WorkerEnv};
use workloop_core::store::{Effect, Store, StoreError};
use workloop_core::work::{
    HostTemplate, WorkloopConfig, admit_queued, handle_command, handle_observation,
};
use workloop_exec::handoff::{self, HandoffLayout, HandoffSeed, artifact_ref};
use workloop_exec::supervisor::{ExecError, PosixProcessControl, Supervisor};
use workloop_store::sqlite::SqliteStore;

const NOW: i64 = 1_700_000_000;

fn fixture_bin() -> String {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/debug/workloop-fixture-worker")
        .to_string_lossy()
        .into_owned()
}

fn tmp_root(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("workloop-handoff-{}-{}", tag, std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn host() -> HostInstanceId {
    HostInstanceId::trusted("fixture")
}

fn repo() -> RepositoryRef {
    RepositoryRef {
        host: host(),
        repository: RepositoryId::trusted("repo"),
    }
}

fn config() -> WorkloopConfig {
    WorkloopConfig {
        placement: Ok(workloop_core::placement::PlacementPolicy::default()),
        reviewer: workloop_core::stage::Reviewer::Both,
        review_arm_revisit_seconds: 3600,
        review_arm_debounce_seconds: 300,
        host: HostTemplate {
            adapter: AdapterId::trusted("fixture"),
            repository: repo(),
            contract_version: 1,
            actors: vec![RoleBinding {
                role: ActorRole::Publication,
                actor: HostActorRef {
                    host: host(),
                    actor: HostActorId::trusted("pub-agent"),
                },
                credential_ref: CredentialRef::trusted("cred-publication"),
            }],
        },
        declared_capabilities: BTreeSet::from([
            HostCapability::RepositoryRead,
            HostCapability::PushRef,
            HostCapability::ChangeRequestCreate,
            HostCapability::ChangeRequestRead,
            HostCapability::ChecksRead,
            HostCapability::ReviewFindingsRead,
        ]),
        lanes: LanePolicy::default(),
        required_checks: vec![],
        invariant_set: None,
        invariant_sets: vec![],
        invariant_set_error: None,
        allowed_effects: AllowedEffects {
            workspace_write: true,
            host_write: false,
            network: false,
        },
        budget: ExecutionBudget {
            artifact_recovery_attempts: 3,
            artifact_recovery_seconds: 60,
            ..ExecutionBudget::default()
        },
        policy: WorkPolicy::default(),
    }
}

fn actor() -> Actor {
    Actor {
        kind: ActorKind::Human,
        external_id: "op".into(),
    }
}

/// Submit+admit so `works`/`executions` rows exist for FK integrity.
fn admit(store: &SqliteStore, key: &str) -> (WorkId, ExecutionId) {
    admit_with_verification(store, key, vec![], vec![])
}

/// `admit` with a caller-declared spec argv — the verification commands
/// the handoff seed reads for a v1 dispatch.
fn admit_with_verification(
    store: &SqliteStore,
    key: &str,
    verification_argv: Vec<Vec<String>>,
    verification_writable_paths: Vec<String>,
) -> (WorkId, ExecutionId) {
    let req = CommandRequest {
        actor: actor(),
        origin: Origin("cli".into()),
        idempotency_key: key.into(),
        body: CommandBody::Submit {
            intent: "produce an artifact".into(),
            sources: vec![],
            constraints: vec![],
            verification_argv,
            verification_writable_paths,
        },
    };
    let d = handle_command(store, &config(), &req, NOW).unwrap();
    let (work_id, eid) = match d {
        CommandDecision::Accepted {
            work_id, effect, ..
        } => {
            let eid = match effect {
                CommandEffect::WorkCreated { execution_id } => execution_id,
                other => panic!("unexpected effect {other:?}"),
            };
            (work_id.unwrap(), eid)
        }
        other => panic!("submit rejected: {other:?}"),
    };
    let admitted = store
        .transact(|tx| admit_queued(tx, &config(), &eid, NOW))
        .unwrap();
    assert!(admitted.is_some(), "execution admitted");
    (work_id, eid)
}

fn done_invocation(eid: &ExecutionId, id: &str) -> Invocation {
    Invocation {
        id: InvocationId(id.into()),
        request_id: format!("{}:inv:0", eid.0),
        execution_id: eid.clone(),
        role: InvocationRole::Coding,
        state: InvocationState::Done,
        process_identity: None,
        required_artifacts: vec![RequiredArtifact {
            kind: "patch".into(),
            path: "artifact.json".into(),
            expected_digest: None,
        }],
        evidence_refs: vec![],
        descendants: vec![],
    }
}

/// A plain git helper for fixture setup (the implementation's own git
/// wrapper applies the hardened export profile; tests need identity
/// config too).
fn git(dir: &Path, args: &[&str]) -> String {
    let out = std::process::Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {}: {}",
        args.join(" "),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

/// Whether `reference` resolves at all inside `repo_dir`.
fn ref_exists(repo_dir: &Path, reference: &str) -> bool {
    std::process::Command::new("git")
        .arg("-C")
        .arg(repo_dir)
        .args(["rev-parse", "--verify", reference])
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

/// Workspace repo: base commit on the default branch, then a produced
/// commit on `work/<work_id>`; returns `(base, produced)`.
fn git_workspace(ws: &Path, work_id: &WorkId) -> (String, String) {
    std::fs::create_dir_all(ws).unwrap();
    git(ws, &["init", "-b", "main"]);
    git(ws, &["config", "user.email", "t@t"]);
    git(ws, &["config", "user.name", "t"]);
    std::fs::write(ws.join("seed.txt"), "base").unwrap();
    git(ws, &["add", "."]);
    git(ws, &["commit", "-m", "base"]);
    let base = git(ws, &["rev-parse", "HEAD"]);
    let branch = format!("work/{}", work_id.0);
    git(ws, &["checkout", "-b", &branch]);
    std::fs::write(ws.join("artifact.json"), "{\"ok\":true}").unwrap();
    git(ws, &["add", "."]);
    git(ws, &["commit", "-m", "produced"]);
    let produced = git(ws, &["rev-parse", "HEAD"]);
    (base, produced)
}

fn bare_repo(dir: &Path) -> PathBuf {
    let repo = dir.join("handoff.git");
    git(dir, &["init", "--bare", repo.to_str().unwrap()]);
    repo
}

/// `(layout, workspace dir)` under `root` for `work_id`.
fn layout(root: &Path, work_id: &WorkId) -> (HandoffLayout, PathBuf) {
    let ws_root = root.join("ws");
    let out_root = root.join("out");
    std::fs::create_dir_all(&ws_root).unwrap();
    std::fs::create_dir_all(&out_root).unwrap();
    (
        HandoffLayout {
            repository: bare_repo(root),
            workspace_root: ws_root.clone(),
            out_root,
            state_root: None,
            verification: None,
            verification_placement: workloop_core::placement::PlacementTarget::Local,
            remote_verification_executor: None,
            remote_verify: None,
        },
        ws_root.join(format!("ws-{}", work_id.0)),
    )
}

fn seed(invocation: &Invocation, work_id: &WorkId, base: &str) -> HandoffSeed {
    HandoffSeed {
        invocation: invocation.clone(),
        base: base.to_string(),
        branch_start: String::new(),
        branch: format!("work/{}", work_id.0),
        work_id: work_id.clone(),
        request_digest: String::new(),
        verification_argv: vec![],
        verification_writable_paths: vec![],
        verification_egress_hosts: vec![],
    }
}

fn insert_invocation(store: &SqliteStore, invocation: &Invocation) {
    store
        .transact(|tx| {
            tx.apply(&Effect::InsertInvocation {
                invocation: invocation.clone(),
            })
        })
        .unwrap();
}

fn artifact_id(invocation: &Invocation) -> String {
    format!("{}/patch", invocation.id.0)
}

fn row(store: &SqliteStore, artifact_id: &str) -> Option<ArtifactHandoff> {
    store
        .transact(|tx| tx.artifact_handoff(artifact_id))
        .unwrap()
}

fn persist(store: &SqliteStore, handoff: &ArtifactHandoff) {
    store
        .transact(|tx| {
            // Test rewinds write whatever the current row is — the
            // compare-and-set expects the seq the row sits at now.
            let expected_seq = tx
                .artifact_handoff(&handoff.artifact_id)?
                .map(|h| h.recorded_seq)
                .unwrap_or(0);
            tx.apply(&Effect::UpsertHandoff {
                handoff: handoff.clone(),
                expected_seq,
            })
        })
        .unwrap();
}

/// The crash residue: only the `export_started` row is committed.
fn seed_export_started(store: &SqliteStore, invocation: &Invocation, w: &WorkId, base: &str) {
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertHandoff {
                handoff: ArtifactHandoff {
                    artifact_id: artifact_id(invocation),
                    invocation_id: invocation.id.clone(),
                    request_id: invocation.request_id.clone(),
                    work_id: w.clone(),
                    execution_id: invocation.execution_id.clone(),
                    base: base.to_string(),
                    produced: None,
                    manifest_digest: None,
                    state: HandoffState::ExportStarted,
                    invalid_reason: None,
                    attempt: 1,
                    verification_placement: None,
                    recorded_seq: seq,
                },
                expected_seq: 0,
            })
        })
        .unwrap();
}

/// Full happy path: export → verify → import → ref → acknowledged; the
/// durable acknowledgement is row *and* ref resolving to produced.
#[test]
fn a_complete_handoff_acknowledges_row_and_ref() {
    let root = tmp_root("complete");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-complete");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-h1");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);

    let h = handoff::drive(
        &store,
        &layout,
        &aid,
        &seed(&invocation, &w, &base),
        3,
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(h.state, HandoffState::Acknowledged);
    assert_eq!(h.produced.as_deref(), Some(produced.as_str()));
    assert!(h.manifest_digest.is_some());
    assert_eq!(
        git(&layout.repository, &["rev-parse", &artifact_ref(&aid)]),
        produced
    );
    assert!(handoff::reclaimable(&layout, &h));
}

/// Absent (no row), invalid (row + closed reason), and acknowledged are
/// three distinguishable answers — never collapsed.
#[test]
fn absent_invalid_and_acknowledged_stay_distinguishable() {
    let root = tmp_root("distinguish");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-dist");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-h2");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);

    assert!(row(&store, &aid).is_none(), "absent is no row");

    let h = handoff::drive(
        &store,
        &layout,
        &aid,
        &seed(&invocation, &w, &base),
        3,
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(h.state, HandoffState::Acknowledged);
    assert!(handoff::reclaimable(&layout, &h));

    let mut invalid = h.clone();
    invalid.state = HandoffState::Invalid;
    invalid.invalid_reason = Some("digest_mismatch".into());
    persist(&store, &invalid);
    let reread = row(&store, &aid).unwrap();
    assert_eq!(reread.state, HandoffState::Invalid);
    assert_eq!(reread.invalid_reason.as_deref(), Some("digest_mismatch"));
    assert!(!handoff::reclaimable(&layout, &reread));
}

/// A produced commit that does not descend from the recorded base is a
/// stale artifact — closed as `invalid(stale_base)`, never exported.
#[test]
fn a_stale_base_is_invalid() {
    let root = tmp_root("stale");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-stale");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, _produced) = git_workspace(&ws_dir, &w);
    // An orphan produced line that does not descend from `base`.
    let branch = format!("work/{}", w.0);
    git(&ws_dir, &["checkout", "--orphan", "orphan-line"]);
    std::fs::write(ws_dir.join("other.txt"), "orphan").unwrap();
    git(&ws_dir, &["add", "."]);
    git(&ws_dir, &["commit", "-m", "orphan produced"]);
    git(&ws_dir, &["branch", "-f", &branch, "orphan-line"]);
    let invocation = done_invocation(&e, "inv-h3");
    insert_invocation(&store, &invocation);

    let h = handoff::drive(
        &store,
        &layout,
        &artifact_id(&invocation),
        &seed(&invocation, &w, &base),
        3,
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(h.state, HandoffState::Invalid);
    assert_eq!(h.invalid_reason.as_deref(), Some("stale_base"));
    assert!(!ref_exists(
        &layout.repository,
        &artifact_ref(&h.artifact_id)
    ));
}

/// Crash after `export_started` with no bundle: the resume re-exports
/// from the retained workspace; nothing is lost or invented.
#[test]
fn crash_after_export_started_resumes_from_the_row() {
    let root = tmp_root("crash-export");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-crash-e");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-h4");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    seed_export_started(&store, &invocation, &w, &base);

    let h = handoff::drive(
        &store,
        &layout,
        &aid,
        &seed(&invocation, &w, &base),
        3,
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(h.state, HandoffState::Acknowledged);
    assert_eq!(h.produced.as_deref(), Some(produced.as_str()));
}

/// A produced commit survives the workspace rebuild a retried request
/// performs: the retry displaced this row's tree into `.archive` and
/// rebuilt `ws-<work>` at its own pin, so the row's export source is
/// the archived copy the producing request's receipt-bound digest
/// names. Reading the rebuilt tree instead would record
/// `nothing_produced` and lose the commit the refusal path preserved.
#[test]
fn an_archived_workspace_still_exports_its_produced_commit() {
    let root = tmp_root("archived-export");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-arch-exp");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-arch");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    seed_export_started(&store, &invocation, &w, &base);

    // The retried request's prepare displaced this row's tree: the
    // archive entry's name carries the displaced receipt's digest —
    // the producing request's own — and `ws-<work>` is rebuilt at the
    // retry's pin.
    let request_digest = "d".repeat(64);
    let work_archive = layout
        .workspace_root
        .join(".archive")
        .join(format!("ws-{}", w.0));
    std::fs::create_dir_all(&work_archive).unwrap();
    std::fs::rename(
        &ws_dir,
        work_archive.join(format!(
            "preserved-{:020}-000042-{}",
            7,
            &request_digest[..16]
        )),
    )
    .unwrap();
    // The rebuilt tree's `work/<work>` carries the retry's own commit —
    // a source read there settles `nothing_produced` only when that tip
    // equals the row's recorded branch start, so give the retry a
    // distinct tip.
    let (_rebuilt_base, _rebuilt_produced) = git_workspace(&ws_dir, &w);
    std::fs::write(ws_dir.join("retry.txt"), "retry").unwrap();
    git(&ws_dir, &["add", "."]);
    git(&ws_dir, &["commit", "-m", "rebuilt"]);
    let rebuilt_tip = git(&ws_dir, &["rev-parse", "HEAD"]);

    let mut s = seed(&invocation, &w, &base);
    s.branch_start = rebuilt_tip;
    s.request_digest = request_digest;
    let h = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(
        h.state,
        HandoffState::Acknowledged,
        "invalid_reason={:?}",
        h.invalid_reason
    );
    assert_eq!(h.produced.as_deref(), Some(produced.as_str()));
    assert_eq!(
        git(&layout.repository, &["rev-parse", &artifact_ref(&aid)]),
        produced,
        "the produced commit was exported from the archived tree"
    );
}

/// A `.archive` area that exists but is not a plain directory is
/// corrupt managed state — charged as a transport failure against the
/// bound, never silently read as 'no archive' so a different attempt's
/// rebuilt tree settles `nothing_produced` under a false claim.
#[test]
fn a_symlinked_archive_area_is_a_transport_fault_not_a_source() {
    let root = tmp_root("archive-symlink");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-arsl");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-arsl");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    seed_export_started(&store, &invocation, &w, &base);

    // The archive root is real but this Work's archive area is a
    // planted symlink — even pointing at a live tree, it is never
    // followed and never read as 'absent'.
    let archive_root = layout.workspace_root.join(".archive");
    std::fs::create_dir_all(&archive_root).unwrap();
    std::os::unix::fs::symlink(&ws_dir, archive_root.join(format!("ws-{}", w.0))).unwrap();

    let mut s = seed(&invocation, &w, &base);
    s.request_digest = "d".repeat(64);
    let h = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(
        h.state,
        HandoffState::ExportStarted,
        "the corrupt area is a transport charge, not invalid({:?})",
        h.invalid_reason
    );
    assert_eq!(
        h.attempt, 2,
        "the transport failure is charged to the bound"
    );
}

/// A truncated bundle left by a crash is not evidence: it is deleted
/// and re-exported rather than trusted or retained.
#[test]
fn a_corrupt_bundle_is_reexported_not_trusted() {
    let root = tmp_root("corrupt");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-corrupt");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-h5");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    seed_export_started(&store, &invocation, &w, &base);

    let bundle = layout
        .out_root
        .join(&e.0)
        .join(&invocation.id.0)
        .join("export.bundle");
    std::fs::create_dir_all(bundle.parent().unwrap()).unwrap();
    std::fs::write(&bundle, b"not-a-bundle").unwrap();

    let h = handoff::drive(
        &store,
        &layout,
        &aid,
        &seed(&invocation, &w, &base),
        3,
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(h.state, HandoffState::Acknowledged);
    assert_eq!(h.produced.as_deref(), Some(produced.as_str()));
    assert_eq!(
        git(&layout.repository, &["rev-parse", &artifact_ref(&aid)]),
        produced,
        "the re-exported bundle lands the real produced commit"
    );
}

/// Crash between the durable ref write and the ack commit: an
/// `imported` row whose ref already resolves to produced acknowledges;
/// one with no ref recreates it under the expected-absent guard after
/// re-verifying the stored manifest.
#[test]
fn imported_rows_recover_both_sides_of_the_ref_write() {
    let root = tmp_root("crash-ack");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-crash-a");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-h6");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let s = seed(&invocation, &w, &base);

    let complete = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(complete.state, HandoffState::Acknowledged);

    // Side A: crash after the ref write — row still `imported`, ref
    // already resolves to produced.
    let mut row_a = complete.clone();
    row_a.state = HandoffState::Imported;
    persist(&store, &row_a);
    let h = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(h.state, HandoffState::Acknowledged);

    // Side B: crash before the ref write — `imported` row, no ref.
    git(
        &layout.repository,
        &["update-ref", "-d", &artifact_ref(&aid)],
    );
    let mut row_b = complete.clone();
    row_b.state = HandoffState::Imported;
    persist(&store, &row_b);
    let h = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(h.state, HandoffState::Acknowledged);
    assert_eq!(
        git(&layout.repository, &["rev-parse", &artifact_ref(&aid)]),
        produced
    );
}

/// A ref the handoff did not write occupying the artifact name is a
/// conflict — invalid, never overwritten.
#[test]
fn a_foreign_ref_is_never_overwritten() {
    let root = tmp_root("refconflict");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-refconf");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-h7");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let s = seed(&invocation, &w, &base);

    let complete = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    // Hand the artifact's ref to a different object.
    let foreign = git(&layout.repository, &["rev-parse", &format!("{produced}^")]);
    git(
        &layout.repository,
        &["update-ref", &artifact_ref(&aid), &foreign],
    );
    let mut imported = complete.clone();
    imported.state = HandoffState::Imported;
    persist(&store, &imported);

    let h = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(h.state, HandoffState::Invalid);
    assert_eq!(h.invalid_reason.as_deref(), Some("ref_conflict"));
    assert_eq!(
        git(&layout.repository, &["rev-parse", &artifact_ref(&aid)]),
        foreign,
        "the foreign ref is untouched"
    );
}

/// A stored manifest that no longer matches the imported objects is a
/// digest mismatch — invalid, never acknowledged, no ref established.
#[test]
fn a_manifest_mismatch_is_invalid() {
    let root = tmp_root("digest");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-digest");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, _p) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-h8");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let s = seed(&invocation, &w, &base);

    let complete = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    // Tamper the stored digest and drop the ref so the recreate path
    // must re-verify the manifest first.
    git(
        &layout.repository,
        &["update-ref", "-d", &artifact_ref(&aid)],
    );
    let mut tampered = complete.clone();
    tampered.state = HandoffState::Imported;
    tampered.manifest_digest = Some("tampered".into());
    persist(&store, &tampered);

    let h = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(h.state, HandoffState::Invalid);
    assert_eq!(h.invalid_reason.as_deref(), Some("digest_mismatch"));
    assert!(
        !ref_exists(&layout.repository, &artifact_ref(&aid)),
        "no ref is established for an invalid artifact"
    );
}

/// Bounded recovery: a workspace whose produced branch never resolves
/// charges one attempt per pass and closes `recovery_exhausted` at the
/// bound — distinct from a corrupt bundle or a stale base.
#[test]
fn recovery_exhaustion_is_a_distinct_reason() {
    let root = tmp_root("exhausted");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-exhaust");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, _p) = git_workspace(&ws_dir, &w);
    // Remove the produced branch: the workspace cannot produce.
    let branch = format!("work/{}", w.0);
    git(&ws_dir, &["checkout", "main"]);
    git(&ws_dir, &["branch", "-D", &branch]);
    let invocation = done_invocation(&e, "inv-h9");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let s = seed(&invocation, &w, &base);

    let mut last = None;
    for _ in 0..4 {
        last = Some(handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap());
    }
    let h = last.unwrap();
    assert_eq!(h.state, HandoffState::Invalid);
    assert_eq!(h.invalid_reason.as_deref(), Some("recovery_exhausted"));
}

/// Verification runs on the exact handed-off commit in an independent
/// worktree — the result binds artifact, argv, and produced commit.
#[test]
fn verification_runs_on_the_handed_off_commit() {
    let root = tmp_root("verify");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-verify");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-h10");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let s = seed(&invocation, &w, &base);
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();

    let scratch = root.join("scratch");
    std::fs::create_dir_all(&scratch).unwrap();
    let pass = handoff::verify(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &["git".into(), "rev-parse".into(), "HEAD".into()],
        &scratch,
        &[],
        &[],
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(pass.result, VerificationOutcome::Pass);
    assert_eq!(pass.produced, produced);
    assert!(pass.output.contains(&produced));

    let fail = handoff::verify(
        &store,
        &layout,
        &aid,
        "verification_argv[1]",
        &["sh".into(), "-c".into(), "exit 3".into()],
        &scratch,
        &[],
        &[],
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(fail.result, VerificationOutcome::Fail);

    // Verification never runs before acknowledgement.
    assert!(
        handoff::verify(
            &store,
            &layout,
            "missing-artifact",
            "verification_argv[0]",
            &["true".into()],
            &scratch,
            &[],
            &[],
            &Ok(None),
            &mut || 0,
        )
        .is_err()
    );
}

/// #913 shadow review: coordinator-side local verification also
/// records the failure identity for a noisy run even when the failing
/// test precedes the 64 KiB retained tail.
#[test]
fn local_verification_keeps_failure_identity_beyond_the_retained_tail() {
    let root = tmp_root("verify-identity");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-verify-identity");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-h-identity");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let s = seed(&invocation, &w, &base);
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();

    let scratch = root.join("scratch");
    std::fs::create_dir_all(&scratch).unwrap();
    let noise = "head -c 70000 /dev/zero | tr '\\0' x";
    let command = format!(
        "printf 'not ok 1 - local early failure\\n'; {noise}; printf '\\n# tests 2\\n# pass 1\\n# fail 1\\n'; exit 1"
    );
    let res = handoff::verify(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &["sh".into(), "-c".into(), command],
        &scratch,
        &[],
        &[],
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(res.result, VerificationOutcome::Fail, "{res:?}");
    assert_eq!(res.produced, produced);
    assert!(
        res.output.len() <= 64 * 1024,
        "the excerpt stays inside the v1 output cap: {} bytes",
        res.output.len()
    );
    assert!(
        res.output.contains("not ok 1 - local early failure"),
        "the early failure identity survives: {:?}",
        res.output
    );
    assert!(
        res.output.contains("# fail 1"),
        "the trailing summary survives: {:?}",
        res.output
    );
}

#[test]
fn local_identity_scan_stays_inside_the_negotiated_output_cap() {
    let root = tmp_root("verify-identity-cap");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-verify-identity-cap");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-h-identity-cap");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let s = seed(&invocation, &w, &base);
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();

    let scratch = root.join("scratch");
    std::fs::create_dir_all(&scratch).unwrap();
    let command = "head -c 70000 /dev/zero | tr '\\0' a; \
        printf '\\nnot ok 1 - beyond scan cap\\n'; \
        head -c 70000 /dev/zero | tr '\\0' b; \
        printf '\\n# fail 1\\n'; exit 1";
    let res = handoff::verify(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &["sh".into(), "-c".into(), command.into()],
        &scratch,
        &[],
        &[],
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(res.result, VerificationOutcome::Fail, "{res:?}");
    assert!(
        res.output.len() <= 64 * 1024,
        "the excerpt stays inside the v1 output cap: {} bytes",
        res.output.len()
    );
    assert!(
        !res.output.contains("beyond scan cap"),
        "an identity outside the negotiated cap and the retained tail is never injected"
    );
}

#[test]
fn local_inconclusive_verification_keeps_its_synthetic_diagnostic_in_the_excerpt() {
    let root = tmp_root("verify-timeout-diagnostic");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-verify-timeout-diagnostic");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-h-timeout-diagnostic");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let s = seed(&invocation, &w, &base);
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();

    let scratch = root.join("scratch");
    std::fs::create_dir_all(&scratch).unwrap();
    let noise = "head -c 70000 /dev/zero | tr '\\0' x";
    let command = format!("printf 'not ok 1 - timed out local failure\\n'; {noise}; sleep 5");
    let res = handoff::verify_with_timeout(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &["sh".into(), "-c".into(), command],
        &scratch,
        Duration::from_millis(500),
        64 * 1024,
        &[],
        &[],
        &Ok(None),
    )
    .unwrap();
    assert_eq!(res.result, VerificationOutcome::Inconclusive, "{res:?}");
    assert!(
        res.output.starts_with("runner exceeded "),
        "the synthetic diagnostic stays ahead of the excerpt: {:?}",
        &res.output[..res.output.len().min(120)]
    );
    assert!(
        res.output.contains("not ok 1 - timed out local failure"),
        "the early failure identity survives: {:?}",
        &res.output[..res.output.len().min(240)]
    );
    assert!(
        res.output.len() <= 64 * 1024,
        "the excerpt including the diagnostic stays inside the cap: {} bytes",
        res.output.len()
    );
}

/// #917 shadow review: a retry with the same requirement reuses the
/// tag-derived log path. A refusal or pre-log spawn failure must not
/// prepend stale failure identities from the previous attempt's log.
#[test]
fn local_verification_does_not_read_a_prior_attempts_log() {
    let root = tmp_root("verify-stale-log");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-verify-stale-log");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-h-stale-log");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let s = seed(&invocation, &w, &base);
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();

    let scratch = root.join("scratch");
    std::fs::create_dir_all(&scratch).unwrap();
    let first = handoff::verify(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &[
            "sh".into(),
            "-c".into(),
            "printf 'not ok 1 - previous attempt failure\n# fail 1\n'; exit 1".into(),
        ],
        &scratch,
        &[],
        &[],
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(first.result, VerificationOutcome::Fail, "{first:?}");
    assert!(
        first.output.contains("previous attempt failure"),
        "the first attempt records its own failure identity: {:?}",
        first.output
    );

    // An empty argv fails before `File::create` truncates the log, so
    // this retry never writes a fresh log of its own.
    let retry = handoff::verify_with_timeout(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &[],
        &scratch,
        Duration::from_secs(5),
        64 * 1024,
        &[],
        &[],
        &Ok(None),
    )
    .unwrap();
    assert_eq!(retry.result, VerificationOutcome::Inconclusive, "{retry:?}");
    assert_eq!(retry.output, "spawn: empty verification argv");
    assert!(
        !retry.output.contains("previous attempt failure"),
        "stale failure identities from the prior attempt are never prepended: {:?}",
        retry.output
    );
}

/// #917 shadow review: a timeout with no recognised failure identity
/// still owns the selected output budget — the synthetic diagnostic
/// must not push the captured tail past the cap.
#[test]
fn local_timeout_without_a_failure_identity_stays_inside_the_output_cap() {
    let root = tmp_root("verify-timeout-budget");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-verify-timeout-budget");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-h-timeout-budget");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let s = seed(&invocation, &w, &base);
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();

    let scratch = root.join("scratch");
    std::fs::create_dir_all(&scratch).unwrap();
    let command = "head -c 70000 /dev/zero | tr '\\0' x; sleep 5";
    let res = handoff::verify_with_timeout(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &["sh".into(), "-c".into(), command.into()],
        &scratch,
        Duration::from_millis(500),
        64 * 1024,
        &[],
        &[],
        &Ok(None),
    )
    .unwrap();
    assert_eq!(res.result, VerificationOutcome::Inconclusive, "{res:?}");
    assert!(
        res.output.starts_with("runner exceeded "),
        "the synthetic diagnostic is kept: {:?}",
        &res.output[..res.output.len().min(120)]
    );
    assert!(
        res.output.len() <= 64 * 1024,
        "the diagnostic plus captured tail stay inside the cap: {} bytes",
        res.output.len()
    );
}

/// #917 shadow review: the same output-budget composition holds for an
/// out-of-contract exit with no recognised failure identity.
#[test]
fn local_out_of_contract_exit_without_an_identity_stays_inside_the_output_cap() {
    let root = tmp_root("verify-exit-budget");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-verify-exit-budget");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-h-exit-budget");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let s = seed(&invocation, &w, &base);
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();

    let scratch = root.join("scratch");
    std::fs::create_dir_all(&scratch).unwrap();
    let command = "head -c 70000 /dev/zero | tr '\\0' x; exit 123";
    let res = handoff::verify_with_timeout(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &[
            VERIFICATION_TYPED_EXIT_CONTRACT_TOKEN.to_string(),
            "sh".into(),
            "-c".into(),
            command.into(),
        ],
        &scratch,
        Duration::from_secs(5),
        64 * 1024,
        &[],
        &[],
        &Ok(None),
    )
    .unwrap();
    assert_eq!(res.result, VerificationOutcome::Inconclusive, "{res:?}");
    assert!(
        res.output
            .starts_with("exit code 123 is outside the typed verification exit contract"),
        "the synthetic diagnostic is kept: {:?}",
        &res.output[..res.output.len().min(120)]
    );
    assert!(
        res.output.len() <= 64 * 1024,
        "the diagnostic plus captured tail stay inside the cap: {} bytes",
        res.output.len()
    );
}

/// #854: the typed exit-code contract opt-in is honored by the local
/// runner — the reserved marker is stripped before execution, exits
/// 0/1/2/3/4 record Pass/Fail/Insufficient/InfrastructureError/
/// Inconclusive, the declared argv stays verbatim, and a non-verdict
/// class on the base degrades the baseline rather than mislabeling
/// inherited failures.
#[test]
fn typed_non_verdict_outcomes_degrade_the_base_baseline() {
    // Arm 1 — a work slot holding a typed non-verdict is not settled
    // evidence, so the baseline defers to a drive where every declared
    // slot has a verdict (it shares the deadline with those re-runs).
    {
        let root = tmp_root("typed-exit-deferred");
        let store = SqliteStore::in_memory(1).unwrap();
        let (w, e) = admit(&store, "h-typed-deferred");
        let (layout, ws_dir) = layout(&root, &w);
        let (base, _produced) = git_workspace(&ws_dir, &w);
        let invocation = done_invocation(&e, "inv-typed-deferred");
        insert_invocation(&store, &invocation);
        let aid = artifact_id(&invocation);
        let mut s = seed(&invocation, &w, &base);
        s.verification_argv = vec![vec![
            VERIFICATION_TYPED_EXIT_CONTRACT_TOKEN.to_string(),
            "sh".to_string(),
            "-c".to_string(),
            "exit 2".to_string(),
        ]];
        handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
        let results = store.transact(|tx| tx.verification_results(&aid)).unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].result, VerificationOutcome::Insufficient);
        let baselines = store
            .transact(|tx| tx.verification_baselines("fixture/repo", &base))
            .unwrap();
        assert!(
            baselines.is_empty(),
            "a re-runnable typed slot defers the baseline: {baselines:?}"
        );
    }

    // Arm 2 — every work slot settles a verdict; the base run of the
    // same declared argv yields the typed outcomes. Typed 2/3 leave
    // the base verdict unknown (legacy exit 3 is a conclusive Fail),
    // so the baseline degrades rather than classifying inherited
    // failures.
    let root = tmp_root("typed-exit-local");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-typed");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-typed");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let mut s = seed(&invocation, &w, &base);
    // The produced tree carries `artifact.json`, the base tree does
    // not — so each command settles a verdict on the work tree while
    // the base run lands its typed outcome.
    let on_work = |typed: bool, code: &str| {
        let mut argv = Vec::new();
        if typed {
            argv.push(VERIFICATION_TYPED_EXIT_CONTRACT_TOKEN.to_string());
        }
        argv.extend([
            "sh".to_string(),
            "-c".to_string(),
            format!("test -f artifact.json && exit 0; exit {code}"),
        ]);
        argv
    };
    let declared = vec![on_work(true, "2"), on_work(true, "3"), on_work(false, "3")];
    s.verification_argv = declared.clone();

    let h = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(h.state, HandoffState::Acknowledged);
    let results = store.transact(|tx| tx.verification_results(&aid)).unwrap();
    assert_eq!(results.len(), declared.len());
    let by_req: std::collections::HashMap<_, _> = results
        .iter()
        .map(|r| (r.requirement.as_str(), r))
        .collect();
    for i in 0..declared.len() {
        let r = by_req[format!("verification_argv[{i}]").as_str()];
        assert_eq!(r.result, VerificationOutcome::Pass, "slot {i}: {r:?}");
        assert_eq!(r.produced, produced);
        assert_eq!(
            r.argv, declared[i],
            "the declared argv stays verbatim, marker included"
        );
        assert!(
            !is_bound_marker(&r.environment_digest),
            "a real command resolution binds a resolved environment: {r:?}"
        );
    }
    let baselines = store
        .transact(|tx| tx.verification_baselines("fixture/repo", &base))
        .unwrap();
    assert_eq!(baselines.len(), 1);
    assert_eq!(baselines[0].state, VerificationBaselineState::Degraded);
    assert_eq!(
        baselines[0].known_base_failures,
        vec!["verification_argv[2]".to_string()],
        "only the legacy Fail is a known base failure: {:?}",
        baselines[0]
    );
    assert!(
        baselines[0]
            .detail
            .as_deref()
            .unwrap_or_default()
            .contains("baseline_inconclusive"),
        "{:?}",
        baselines[0]
    );
}

/// #854 (shadow review round 2): a typed non-verdict row holds no
/// finality over its binding — after the operator repairs the
/// verifier's input/infrastructure, the next drive pass re-runs the
/// same binding and the landed verdict supersedes the typed row
/// (never a skipped slot, never a contest).
#[test]
fn a_repaired_typed_verification_re_drives_and_lands_the_verdict() {
    let root = tmp_root("typed-exit-redrive");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-typed-redrive");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-typed-redrive");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let mut s = seed(&invocation, &w, &base);
    // The verifier reports insufficient input on its first run (exit
    // 2). The operator's repair is modelled by the marker file the
    // hygiene runner's HOME keeps across drives: the re-run of the
    // exact same binding then reports Pass (exit 0).
    let declared = vec![
        VERIFICATION_TYPED_EXIT_CONTRACT_TOKEN.to_string(),
        "sh".to_string(),
        "-c".to_string(),
        "test -e \"$HOME/repaired\" && exit 0; touch \"$HOME/repaired\"; exit 2".to_string(),
    ];
    s.verification_argv = vec![declared.clone()];

    let h = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(h.state, HandoffState::Acknowledged);
    let first = store.transact(|tx| tx.verification_results(&aid)).unwrap();
    assert_eq!(first.len(), 1, "one row per slot: {first:?}");
    assert_eq!(
        first[0].result,
        VerificationOutcome::Insufficient,
        "the verifier's own insufficiency is recorded distinctly: {first:?}"
    );
    assert_eq!(first[0].produced, produced);
    assert_eq!(first[0].argv, declared, "the declared argv stays verbatim");

    // Second drive pass over the same artifact and binding: the typed
    // row is not settled evidence, so the slot re-runs and the
    // post-repair verdict supersedes it.
    let h = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(h.state, HandoffState::Acknowledged);
    let second = store.transact(|tx| tx.verification_results(&aid)).unwrap();
    assert_eq!(
        second.len(),
        1,
        "one row per (artifact, requirement): {second:?}"
    );
    assert_eq!(
        second[0].result,
        VerificationOutcome::Pass,
        "the repaired re-run lands its verdict over the typed row: {second:?}"
    );
    assert_eq!(second[0].produced, produced);
    assert_eq!(second[0].argv, declared);
    assert!(
        !is_bound_marker(&second[0].environment_digest),
        "a real command resolution binds a resolved environment: {second:?}"
    );
}

/// #672: a spec declaring writable output areas under a hygiene-only
/// runner refuses as environment evidence — the read-only tracked
/// guarantee cannot be honored, so the command never runs and the
/// recorded outcome is typed `Inconclusive`, never a verdict.
#[test]
fn writable_paths_refuse_under_the_hygiene_runner() {
    let root = tmp_root("verify-wp-hygiene");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-wp-hygiene");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-wp1");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let s = seed(&invocation, &w, &base);
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();

    let scratch = root.join("scratch");
    std::fs::create_dir_all(&scratch).unwrap();
    let res = handoff::verify(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        // The command would pass trivially — proof the refusal is the
        // environment, never a verdict on it.
        &["/usr/bin/true".into()],
        &scratch,
        &[],
        &["dist".into()],
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(res.result, VerificationOutcome::Inconclusive, "{res:?}");
    assert!(
        res.output.contains("writable_paths_uncontained"),
        "typed refusal names the unmet guarantee: {}",
        res.output
    );
}

/// Verification output bounded at 64 KiB is truncated at the byte level
/// before lossy decoding — a multibyte codepoint straddling the bound
/// must not panic String::truncate. `yes 'ああ'` emits a 7-byte line, so
/// byte 65536 always lands mid-codepoint.
#[test]
fn multibyte_verification_output_truncates_without_a_panic() {
    let root = tmp_root("verifyutf8");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-utf8");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-h11");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let s = seed(&invocation, &w, &base);
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();

    let scratch = root.join("scratch");
    std::fs::create_dir_all(&scratch).unwrap();
    let res = handoff::verify(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &[
            "sh".into(),
            "-c".into(),
            "yes 'ああ' | head -c 70000".into(),
        ],
        &scratch,
        &[],
        &[],
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(res.result, VerificationOutcome::Pass);
    assert_eq!(res.produced, produced);
    assert!(
        res.output.len() <= 64 * 1024 + 8,
        "bounded output: {} bytes",
        res.output.len()
    );
}

/// #917 shadow verdict: a passing local run still owns the output
/// budget. `read_log_tail` decodes up to `output_cap` bytes with
/// `from_utf8_lossy`, and invalid bytes expand threefold, so a pass
/// built from invalid UTF-8 must be trimmed back inside the cap rather
/// than persisted at up to ~3x the selected v1/v2 budget.
#[test]
fn local_passing_verification_output_stays_inside_the_output_cap() {
    let root = tmp_root("verify-pass-budget");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-verify-pass-budget");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-h-pass-budget");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let s = seed(&invocation, &w, &base);
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();

    let scratch = root.join("scratch");
    std::fs::create_dir_all(&scratch).unwrap();
    let command = "head -c 70000 /dev/zero | LC_ALL=C tr '\\000' '\\377'; exit 0";
    let res = handoff::verify(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &["sh".into(), "-c".into(), command.into()],
        &scratch,
        &[],
        &[],
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(res.result, VerificationOutcome::Pass, "{res:?}");
    assert!(
        res.output.len() <= 64 * 1024,
        "the lossy-decoded passing output stays inside the v1 cap: {} bytes",
        res.output.len()
    );
    assert!(
        res.output.contains('\u{fffd}'),
        "the invalid bytes were rendered lossily before trimming"
    );
}

/// A writer that may still be live blocks export entirely: `Done` is a
/// record, not stop proof — an unverified done claim resolves the
/// Invocation while the writer may still run. A handoff row opens only
/// after every recorded identity inspects stopped. Workspaces without
/// git objects keep the file-artifact path untouched.
#[test]
fn only_a_proven_dead_invocation_exports() {
    let root = tmp_root("live-writer");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-live");
    let ws_root = root.join("ws");
    std::fs::create_dir_all(&ws_root).unwrap();
    let ws_dir = ws_root.join(format!("ws-{}", w.0));
    let (_base, _produced) = git_workspace(&ws_dir, &w);
    let layout = HandoffLayout {
        repository: bare_repo(&root),
        workspace_root: ws_root.clone(),
        out_root: root.join("out"),
        state_root: None,
        verification: None,
        verification_placement: workloop_core::placement::PlacementTarget::Local,
        remote_verification_executor: None,
        remote_verify: None,
    };
    let sup = Supervisor::new(PosixProcessControl, ws_root.clone(), vec![], config())
        .with_handoff(layout);
    let port = PosixProcessControl;

    // A live recorded writer blocks export even when the Invocation is
    // recorded `Done` (an unverified done claim resolves it the same).
    let live_identity = port
        .spawn(
            &[fixture_bin(), "hang".into()],
            &ws_dir,
            &WorkerEnv::default(),
        )
        .expect("spawn live writer");
    let mut live = done_invocation(&e, "inv-live");
    live.process_identity = Some(live_identity.clone());
    insert_invocation(&store, &live);
    sup.drive_handoffs(&store).unwrap();
    assert!(
        row(&store, &artifact_id(&live)).is_none(),
        "a Done record over a live writer opens no handoff row"
    );

    // Once the recorded identity inspects stopped the row opens and
    // acknowledges.
    assert_eq!(port.signal_verified(&live_identity, 9), SignalOutcome::Sent);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !matches!(
        port.inspect(&live_identity),
        ProcessEvidence::Stopped { .. }
    ) {
        assert!(
            std::time::Instant::now() < deadline,
            "live writer did not stop"
        );
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    sup.drive_handoffs(&store).unwrap();
    let h = row(&store, &artifact_id(&live)).expect("handoff row opened");
    assert_eq!(h.state, HandoffState::Acknowledged);
    assert!(h.produced.is_some());
}

/// A persistent transport failure — `git bundle create` cannot write —
/// is charged against the artifact-recovery bound: the row settles
/// `invalid(recovery_exhausted)` instead of wedging `export_started`
/// while the workspace stays retained forever.
#[test]
fn transport_failure_charges_the_recovery_bound() {
    let root = tmp_root("transport-bound");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-tbound");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-tb");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);

    // The out directory exists but is not writable: every
    // `git bundle create` into it fails as a transport error.
    let out_dir = layout.out_root.join(&e.0).join(&invocation.id.0);
    std::fs::create_dir_all(&out_dir).unwrap();
    let mut perms = std::fs::metadata(&out_dir).unwrap().permissions();
    perms.set_readonly(true);
    std::fs::set_permissions(&out_dir, perms).unwrap();

    let s = seed(&invocation, &w, &base);
    handoff::drive(&store, &layout, &aid, &s, 2, &Ok(None), &mut || 0).unwrap();
    let first = row(&store, &aid).expect("row");
    assert_eq!(first.state, HandoffState::ExportStarted);
    assert_eq!(first.attempt, 1, "one charged failure, one attempt used");

    handoff::drive(&store, &layout, &aid, &s, 2, &Ok(None), &mut || 0).unwrap();
    let second = row(&store, &aid).expect("row");
    assert_eq!(second.state, HandoffState::ExportStarted);
    assert_eq!(second.attempt, 2, "the second attempt still runs");

    // The bound refuses attempt N+1 — N charged failures settle the row
    // without a further transport call.
    handoff::drive(&store, &layout, &aid, &s, 2, &Ok(None), &mut || 0).unwrap();
    let h = row(&store, &aid).unwrap();
    assert_eq!(h.state, HandoffState::Invalid);
    assert_eq!(h.invalid_reason.as_deref(), Some("recovery_exhausted"));
    assert_eq!(h.attempt, 2, "a bound of 2 performs 2 transport attempts");
}

/// An Invocation declaring several required artifacts gets one durable
/// handoff row per artifact — a second artifact is never silently
/// dropped behind the first's row.
#[test]
fn each_required_artifact_gets_its_own_handoff() {
    let root = tmp_root("multi-artifact");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-multi");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, produced) = git_workspace(&ws_dir, &w);
    let mut invocation = done_invocation(&e, "inv-multi");
    invocation.required_artifacts.push(RequiredArtifact {
        kind: "log".into(),
        path: "run.log".into(),
        expected_digest: None,
    });
    insert_invocation(&store, &invocation);
    let s = seed(&invocation, &w, &base);
    for kind in ["patch", "log"] {
        let aid = format!("{}/{kind}", invocation.id.0);
        let h = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
        assert_eq!(h.state, HandoffState::Acknowledged);
        assert_eq!(h.artifact_id, aid);
        assert_eq!(
            git(&layout.repository, &["rev-parse", &artifact_ref(&aid)]),
            produced
        );
    }
}

/// Once the artifact is acknowledged, every declared verification argv
/// runs on the handed-off commit and is recorded; re-driving skips
/// recorded requirements instead of duplicating rows.
#[test]
fn an_acknowledged_handoff_runs_declared_verification() {
    let root = tmp_root("verify-wired");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-vwired");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-vw");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let mut s = seed(&invocation, &w, &base);
    s.verification_argv = vec![vec!["git".into(), "rev-parse".into(), "HEAD".into()]];

    let h = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(h.state, HandoffState::Acknowledged);
    let results = store.transact(|tx| tx.verification_results(&aid)).unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].requirement, "verification_argv[0]");
    assert_eq!(results[0].result, VerificationOutcome::Pass);
    assert_eq!(results[0].produced, produced);

    // Re-driving the acknowledged row records nothing twice.
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(
        store
            .transact(|tx| tx.verification_results(&aid))
            .unwrap()
            .len(),
        1
    );
}

/// #693: after the artifact's own verification runs, the declared
/// argv set runs once on the unmodified base tree and the recorded
/// baseline names the requirement slots the base already fails —
/// `artifact.json` exists only on the produced commit, `never-there`
/// on neither. The drive pins the artifact's verify environment so
/// the settle-side split can join on it. A re-drive does not
/// duplicate either row, and a second artifact sharing the base
/// reuses the recorded baseline.
#[test]
fn an_acknowledged_handoff_baselines_the_declared_verification() {
    let root = tmp_root("baseline");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-baseline");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-baseline");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let mut s = seed(&invocation, &w, &base);
    s.verification_argv = vec![
        vec!["sh".into(), "-c".into(), "test -f artifact.json".into()],
        vec!["sh".into(), "-c".into(), "test -f never-there".into()],
    ];

    let h = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(h.state, HandoffState::Acknowledged);

    // The work's own results stand: slot 0 fails on base but passes
    // on the produced commit, slot 1 fails on both.
    let results = store.transact(|tx| tx.verification_results(&aid)).unwrap();
    assert_eq!(results[0].result, VerificationOutcome::Pass);
    assert_eq!(results[1].result, VerificationOutcome::Fail);

    let baselines = store
        .transact(|tx| tx.verification_baselines("fixture/repo", &base))
        .unwrap();
    assert_eq!(baselines.len(), 1, "one baseline per key set");
    let baseline = &baselines[0];
    assert_eq!(baseline.repository, "fixture/repo");
    assert_eq!(baseline.base, base);
    assert_eq!(baseline.state, VerificationBaselineState::Recorded);
    assert_eq!(
        baseline.known_base_failures,
        vec![
            "verification_argv[0]".to_string(),
            "verification_argv[1]".to_string()
        ],
        "both declared argv fail on the unmodified base tree"
    );

    // The drive pinned, per requirement slot, the environment the
    // artifact's verify ran under — the join the settle-side split
    // reads.
    let envs = store.transact(|tx| tx.artifact_verify_envs(&aid)).unwrap();
    assert_eq!(envs.len(), 2, "one pin per declared slot");
    assert!(
        envs.iter()
            .all(|e| e.environment_key == baseline.environment_key),
        "every slot's pin names the drive's environment"
    );

    // A re-drive records nothing twice — the durable key absorbs it.
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(
        store
            .transact(|tx| tx.verification_baselines("fixture/repo", &base))
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        store
            .transact(|tx| tx.artifact_verify_envs(&aid))
            .unwrap()
            .iter()
            .map(|e| e.environment_key.as_str())
            .collect::<std::collections::BTreeSet<_>>(),
        envs.iter()
            .map(|e| e.environment_key.as_str())
            .collect::<std::collections::BTreeSet<_>>(),
        "a re-drive re-pins the identical environments"
    );
    let _ = produced;
}

/// #693: an artifact whose terminal results predate the pin — an
/// upgraded store, or a drive that crashed between the last result
/// and the pin write — still gets pinned on the next drive so the
/// settle-side join is never empty forever. The settled row keeps
/// the drive from re-running the slot.
#[test]
fn a_pre_pin_artifact_is_pinned_on_the_next_drive() {
    let root = tmp_root("baseline-prepin");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-prepin");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-prepin");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let mut s = seed(&invocation, &w, &base);
    let argv = vec!["sh".into(), "-c".into(), "true".into()];
    s.verification_argv = vec![argv.clone()];

    // The v25-upgrade shape: an acknowledged handoff plus a settled
    // terminal row, no environment pin.
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertHandoff {
                handoff: ArtifactHandoff {
                    artifact_id: aid.clone(),
                    invocation_id: invocation.id.clone(),
                    request_id: invocation.request_id.clone(),
                    work_id: w.clone(),
                    execution_id: e.clone(),
                    base: base.clone(),
                    produced: Some(produced.clone()),
                    manifest_digest: Some("ab".repeat(32)),
                    state: HandoffState::Acknowledged,
                    invalid_reason: None,
                    attempt: 0,
                    verification_placement: None,
                    recorded_seq: seq,
                },
                expected_seq: 0,
            })?;
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id: "vr-prepin".into(),
                    artifact_id: aid.clone(),
                    requirement: "verification_argv[0]".into(),
                    argv: argv.clone(),
                    produced: produced.clone(),
                    // The digest a hygiene-run result under the current
                    // environment carries — the backfill pins only a
                    // result provably recorded under this drive's key.
                    environment_digest: hygiene_verification_env_digest(
                        &argv,
                        &produced,
                        &artifact_ref(&aid),
                    ),
                    result: VerificationOutcome::Pass,
                    output: "ok".into(),
                    recorded_seq: seq,
                },
            })
        })
        .unwrap();

    let h = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(h.state, HandoffState::Acknowledged);
    assert_eq!(
        store
            .transact(|tx| tx.verification_results(&aid))
            .unwrap()
            .len(),
        1,
        "the settled row absorbs the slot — nothing re-ran"
    );
    let envs = store.transact(|tx| tx.artifact_verify_envs(&aid)).unwrap();
    assert_eq!(
        envs.iter()
            .map(|e| e.requirement.as_str())
            .collect::<Vec<_>>(),
        vec!["verification_argv[0]"],
        "a drive observing results mints the missing pin"
    );
    let baselines = store
        .transact(|tx| tx.verification_baselines("fixture/repo", &base))
        .unwrap();
    assert_eq!(envs[0].environment_key, baselines[0].environment_key);
}

/// #693: the pre-pin backfill never assigns the current drive's key
/// to a settled row whose digest it cannot reproduce — a result left
/// over from a drifted environment stays unpinned, so the settle-side
/// split reads it unclassified rather than crediting a baseline
/// measured under the foreign environment.
#[test]
fn a_settled_row_from_a_foreign_environment_is_never_pinned() {
    let root = tmp_root("baseline-foreign");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-foreign");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-foreign");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let mut s = seed(&invocation, &w, &base);
    let argv = vec!["sh".into(), "-c".into(), "true".into()];
    s.verification_argv = vec![argv.clone()];

    // A settled row whose digest names an environment this drive
    // cannot reproduce — the v25-era shape after a toolchain drift.
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertHandoff {
                handoff: ArtifactHandoff {
                    artifact_id: aid.clone(),
                    invocation_id: invocation.id.clone(),
                    request_id: invocation.request_id.clone(),
                    work_id: w.clone(),
                    execution_id: e.clone(),
                    base: base.clone(),
                    produced: Some(produced.clone()),
                    manifest_digest: Some("ab".repeat(32)),
                    state: HandoffState::Acknowledged,
                    invalid_reason: None,
                    attempt: 0,
                    verification_placement: None,
                    recorded_seq: seq,
                },
                expected_seq: 0,
            })?;
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id: "vr-foreign".into(),
                    artifact_id: aid.clone(),
                    requirement: "verification_argv[0]".into(),
                    argv: argv.clone(),
                    produced: produced.clone(),
                    environment_digest: "ab".repeat(32),
                    result: VerificationOutcome::Fail,
                    output: "failed under the old toolchain".into(),
                    recorded_seq: seq,
                },
            })
        })
        .unwrap();

    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert!(
        store
            .transact(|tx| tx.artifact_verify_envs(&aid))
            .unwrap()
            .is_empty(),
        "an unproven environment earns no pin"
    );
}

/// #693: a `Recorded` baseline minted under a *different* environment
/// key does not satisfy the idempotency guard — the settle-side split
/// joins on the artifact's pinned key, so a drive under a drifted
/// environment must mint that environment's own row even when the
/// artifact's own slots are fully settled.
#[test]
fn a_baseline_under_a_different_environment_does_not_cover_this_drive() {
    let root = tmp_root("baseline-envdrift");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-envdrift");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-envdrift");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let mut s = seed(&invocation, &w, &base);
    s.verification_argv = vec![vec!["sh".into(), "-c".into(), "true".into()]];

    // The env-A measurement a previous toolchain generation left
    // behind — same command set, different environment key.
    let command_set_digest =
        workloop_core::executor::verify_command_set_digest(&s.verification_argv).unwrap();
    store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertVerificationBaseline {
                baseline: VerificationBaseline {
                    id: "vb-env-a".into(),
                    repository: "fixture/repo".into(),
                    base: base.clone(),
                    environment_key: "cc".repeat(32),
                    command_set_digest,
                    known_base_failures: vec![],
                    state: VerificationBaselineState::Recorded,
                    detail: None,
                    recorded_seq: seq,
                },
            })
        })
        .unwrap();

    let h = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(h.state, HandoffState::Acknowledged);

    let baselines = store
        .transact(|tx| tx.verification_baselines("fixture/repo", &base))
        .unwrap();
    assert_eq!(baselines.len(), 2, "the drifted environment keys a new row");
    let envs = store.transact(|tx| tx.artifact_verify_envs(&aid)).unwrap();
    assert!(
        envs.iter().any(|e| {
            baselines.iter().any(|b| {
                b.environment_key == e.environment_key
                    && b.state == VerificationBaselineState::Recorded
            })
        }),
        "this drive's environment earns its own Recorded row: {:?}",
        baselines
    );
}

/// #693: a baseline the environment refuses to run records `degraded`
/// with the typed refusal — declared writable paths under the
/// hygiene-only runner — rather than silently absent, so the
/// classification read stays explicit.
#[test]
fn a_refused_baseline_records_degraded() {
    let root = tmp_root("baseline-deg");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-bdeg");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-bdeg");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let mut s = seed(&invocation, &w, &base);
    s.verification_argv = vec![vec!["sh".into(), "-c".into(), "true".into()]];
    s.verification_writable_paths = vec!["out".into()];

    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();

    let baselines = store
        .transact(|tx| tx.verification_baselines("fixture/repo", &base))
        .unwrap();
    assert_eq!(baselines.len(), 1);
    assert_eq!(baselines[0].state, VerificationBaselineState::Degraded);
    assert!(
        baselines[0]
            .detail
            .as_deref()
            .is_some_and(|d| d.contains("writable_paths_uncontained")),
        "detail names the refusal: {:?}",
        baselines[0].detail
    );
}

/// #693: the baseline defers while a declared slot still owes a
/// terminal result — it shares the Execution deadline, so running it
/// early could consume the budget a re-drive of the pending slot
/// needs. The drive that settles the last slot mints the row.
#[test]
fn a_pending_slot_defers_the_baseline_until_it_settles() {
    let root = tmp_root("baseline-defer");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-bdefer");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-bdefer");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let mut s = seed(&invocation, &w, &base);
    s.verification_argv = vec![
        vec!["no-such-verification-binary".into()],
        vec!["sh".into(), "-c".into(), "true".into()],
    ];

    // Slot 0 cannot spawn (Inconclusive — unsettled), slot 1 passes.
    // The baseline defers rather than spending budget slot 0's
    // re-drive still needs.
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(
        store
            .transact(|tx| tx.verification_results(&aid))
            .unwrap()
            .len(),
        2
    );
    assert!(
        store
            .transact(|tx| tx.verification_baselines("fixture/repo", &base))
            .unwrap()
            .is_empty(),
        "a pending slot defers the baseline"
    );

    // The spec revision points slot 0 at a runnable command; the
    // drive that settles it is the drive that mints the baseline.
    s.verification_argv = vec![
        vec!["git".into(), "rev-parse".into(), "HEAD".into()],
        vec!["sh".into(), "-c".into(), "true".into()],
    ];
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    let baselines = store
        .transact(|tx| tx.verification_baselines("fixture/repo", &base))
        .unwrap();
    assert_eq!(baselines.len(), 1, "the settled drive mints the baseline");
    assert_eq!(baselines[0].state, VerificationBaselineState::Recorded);
}

/// A Coding/Fix branch that never moved past base produced nothing —
/// `nothing_produced` is a distinct classification, not an exportable
/// artifact (docs/worker-protocol.md evidence table).
#[test]
fn a_branch_that_never_moved_is_nothing_produced() {
    let root = tmp_root("nothingprod");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-noprod");
    let (layout, ws_dir) = layout(&root, &w);
    // Work branch exists but holds no commit beyond base.
    std::fs::create_dir_all(&ws_dir).unwrap();
    git(&ws_dir, &["init", "-b", "main"]);
    git(&ws_dir, &["config", "user.email", "t@t"]);
    git(&ws_dir, &["config", "user.name", "t"]);
    std::fs::write(ws_dir.join("seed.txt"), "base").unwrap();
    git(&ws_dir, &["add", "."]);
    git(&ws_dir, &["commit", "-m", "base"]);
    let base = git(&ws_dir, &["rev-parse", "HEAD"]);
    git(&ws_dir, &["checkout", "-b", &format!("work/{}", w.0)]);

    let invocation = done_invocation(&e, "inv-noprod");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let s = seed(&invocation, &w, &base);
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    let h = row(&store, &aid).unwrap();
    assert_eq!(h.state, HandoffState::Invalid);
    assert_eq!(h.invalid_reason.as_deref(), Some("nothing_produced"));
    assert!(
        !ref_exists(&layout.repository, &artifact_ref(&aid)),
        "an unchanged branch installs no artifact ref"
    );
}

/// A Fix workspace branches at its predecessor's produced commit, not
/// the recorded fork point: a branch that sits exactly on that start
/// moved nothing and is `nothing_produced`, even though its HEAD
/// descends past base.
#[test]
fn a_fix_branch_sitting_on_its_start_is_nothing_produced() {
    let root = tmp_root("noprod-start");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-nostart");
    let (layout, ws_dir) = layout(&root, &w);
    std::fs::create_dir_all(&ws_dir).unwrap();
    git(&ws_dir, &["init", "-b", "main"]);
    git(&ws_dir, &["config", "user.email", "t@t"]);
    git(&ws_dir, &["config", "user.name", "t"]);
    std::fs::write(ws_dir.join("seed.txt"), "base").unwrap();
    git(&ws_dir, &["add", "."]);
    git(&ws_dir, &["commit", "-m", "base"]);
    let base = git(&ws_dir, &["rev-parse", "HEAD"]);
    git(&ws_dir, &["checkout", "-b", &format!("work/{}", w.0)]);
    // The predecessor produced one commit; the Fix branch starts at
    // it and the writer commits nothing.
    std::fs::write(ws_dir.join("artifact.txt"), "predecessor").unwrap();
    git(&ws_dir, &["add", "."]);
    git(&ws_dir, &["commit", "-m", "predecessor"]);
    let start = git(&ws_dir, &["rev-parse", "HEAD"]);

    let invocation = done_invocation(&e, "inv-nostart");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let mut s = seed(&invocation, &w, &base);
    s.branch_start = start;
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    let h = row(&store, &aid).unwrap();
    assert_eq!(h.state, HandoffState::Invalid);
    assert_eq!(h.invalid_reason.as_deref(), Some("nothing_produced"));
    assert!(
        !ref_exists(&layout.repository, &artifact_ref(&aid)),
        "an unmoved Fix branch installs no artifact ref"
    );
}

/// `imported` row + a present ref is not enough: the stored manifest
/// digest must still match. A crashed pass that wrote the ref under a
/// stale digest is classified invalid, never acknowledged.
#[test]
fn a_present_ref_with_a_stale_digest_is_not_acknowledged() {
    let root = tmp_root("staledigest");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-sd");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-sd");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let s = seed(&invocation, &w, &base);
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert!(ref_exists(&layout.repository, &artifact_ref(&aid)));

    // The crash window: ref present, row still `imported` — with a
    // corrupted manifest digest.
    let mut h = row(&store, &aid).unwrap();
    h.state = HandoffState::Imported;
    h.manifest_digest = Some("stale".into());
    persist(&store, &h);
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    let h = row(&store, &aid).unwrap();
    assert_eq!(h.state, HandoffState::Invalid);
    assert_eq!(h.invalid_reason.as_deref(), Some("digest_mismatch"));
}

/// A crashed verification leaves a registered worktree whose directory
/// was swept: the next run prunes the stale registration instead of
/// failing `worktree add` forever.
#[test]
fn a_stale_worktree_registration_does_not_wedge_verification() {
    let root = tmp_root("stalewt");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-swt");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-swt");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let s = seed(&invocation, &w, &base);
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();

    // Recreate the crash residue: `worktree add` registered the path,
    // then the process died before `worktree remove`; the directory was
    // swept but the registration remains.
    let scratch = layout.out_root.join(&e.0).join(&invocation.id.0);
    let worktree = scratch.join(format!(
        "verify-{}-{}",
        aid.replace('/', "-"),
        "verification_argv[0]".replace(['/', '[', ']'], "-")
    ));
    git(
        &layout.repository,
        &[
            "worktree",
            "add",
            "--detach",
            worktree.to_str().unwrap(),
            &produced,
        ],
    );
    std::fs::remove_dir_all(&worktree).unwrap();

    let res = handoff::verify(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &["git".into(), "rev-parse".into(), "HEAD".into()],
        &scratch,
        &[],
        &[],
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(res.result, VerificationOutcome::Pass);
    assert_eq!(res.produced, produced);
}

/// An inconclusive run (spawn failure) is retried on the next pass —
/// it neither satisfies nor exhausts the requirement. The retried
/// result replaces the row; a terminal result is final.
#[test]
fn an_inconclusive_verification_is_retried() {
    let root = tmp_root("inconclusive");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-inc");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-inc");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);

    let mut s = seed(&invocation, &w, &base);
    s.verification_argv = vec![vec!["no-such-verification-binary".into()]];
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    let results = store.transact(|tx| tx.verification_results(&aid)).unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].result, VerificationOutcome::Inconclusive);

    s.verification_argv = vec![vec!["git".into(), "rev-parse".into(), "HEAD".into()]];
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    let results = store.transact(|tx| tx.verification_results(&aid)).unwrap();
    assert_eq!(results.len(), 1, "one row per requirement");
    assert_eq!(results[0].result, VerificationOutcome::Pass);
    assert_eq!(results[0].produced, produced);
}

/// A timed-out or signal-killed runner is `Inconclusive` — never a
/// fabricated exit code (worker-protocol runner contract).
#[test]
fn a_timed_out_or_killed_runner_is_inconclusive() {
    let root = tmp_root("verifyrun");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-vt");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-vt");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let s = seed(&invocation, &w, &base);
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();

    let scratch = root.join("scratch");
    std::fs::create_dir_all(&scratch).unwrap();
    let timed_out = handoff::verify_with_timeout(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &["sh".into(), "-c".into(), "sleep 5".into()],
        &scratch,
        Duration::from_millis(200),
        64 * 1024,
        &[],
        &[],
        &Ok(None),
    )
    .unwrap();
    assert_eq!(timed_out.result, VerificationOutcome::Inconclusive);
    assert!(timed_out.output.contains("timeout") || timed_out.output.contains("exceeded"));

    let killed = handoff::verify_with_timeout(
        &store,
        &layout,
        &aid,
        "verification_argv[1]",
        &["sh".into(), "-c".into(), "kill -9 $$".into()],
        &scratch,
        Duration::from_secs(10),
        64 * 1024,
        &[],
        &[],
        &Ok(None),
    )
    .unwrap();
    assert_eq!(killed.result, VerificationOutcome::Inconclusive);

    // An empty argv is a spec defect — recorded Inconclusive like any
    // other non-terminating attempt, never a panic.
    let empty = handoff::verify_with_timeout(
        &store,
        &layout,
        &aid,
        "verification_argv[2]",
        &[],
        &scratch,
        Duration::from_secs(10),
        64 * 1024,
        &[],
        &[],
        &Ok(None),
    )
    .unwrap();
    assert_eq!(empty.result, VerificationOutcome::Inconclusive);

    // A large writer cannot size the recorded output — only the
    // bounded tail is retained, never the whole log.
    let loud = handoff::verify_with_timeout(
        &store,
        &layout,
        &aid,
        "verification_argv[3]",
        &[
            "sh".into(),
            "-c".into(),
            "head -c 200000 /dev/zero | tr '\\0' 'x'; echo tail-marker".into(),
        ],
        &scratch,
        Duration::from_secs(30),
        64 * 1024,
        &[],
        &[],
        &Ok(None),
    )
    .unwrap();
    assert_eq!(loud.result, VerificationOutcome::Pass);
    assert!(
        loud.output.len() <= 66 * 1024,
        "retained output is bounded: {}",
        loud.output.len()
    );
    assert!(
        loud.output.contains("tail-marker"),
        "the tail is the retained portion"
    );

    // A timed-out runner's whole process group dies with it — a
    // grandchild it spawned never survives past the recorded
    // Inconclusive to keep writing.
    let sentinel = scratch.join("grandchild-survived");
    let group = handoff::verify_with_timeout(
        &store,
        &layout,
        &aid,
        "verification_argv[4]",
        &[
            "sh".into(),
            "-c".into(),
            format!("(sleep 2 && touch '{}') & wait", sentinel.display()),
        ],
        &scratch,
        Duration::from_millis(200),
        64 * 1024,
        &[],
        &[],
        &Ok(None),
    )
    .unwrap();
    assert_eq!(group.result, VerificationOutcome::Inconclusive);
    std::thread::sleep(Duration::from_secs(3));
    assert!(
        !sentinel.exists(),
        "the runner's grandchildren are killed with it"
    );
}

/// A bound spent before the run starts permits no run at all: zero
/// timeout records `Inconclusive` without a worktree or a spawned
/// command — the marker the argv would write is never created.
#[test]
fn a_spent_deadline_runs_no_command_at_all() {
    let root = tmp_root("verifyzero");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-vz");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-vz");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let s = seed(&invocation, &w, &base);
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();

    let scratch = root.join("scratch");
    std::fs::create_dir_all(&scratch).unwrap();
    let marker = scratch.join("command-ran");
    let res = handoff::verify_with_timeout(
        &store,
        &layout,
        &aid,
        "verification_argv[9]",
        &[
            "sh".into(),
            "-c".into(),
            format!("touch '{}'", marker.display()),
        ],
        &scratch,
        Duration::ZERO,
        64 * 1024,
        &[],
        &[],
        &Ok(None),
    )
    .unwrap();
    assert_eq!(res.result, VerificationOutcome::Inconclusive);
    assert!(
        !marker.exists(),
        "a spent bound spawns no verification command"
    );
    assert!(
        std::fs::read_dir(&scratch).unwrap().all(|e| !e
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("verify-")),
        "no detached worktree or run log is created for a spent bound"
    );
}

/// The spent bound is checked before `prepare_enforcement` and before
/// `git worktree prune` / `remove_dir_all`: a missing toolchain would
/// refuse and a stale worktree registration would be pruned if either
/// ran on that path.
#[test]
fn a_spent_deadline_short_circuits_before_enforcement_and_worktree_maintenance() {
    let root = tmp_root("verifyzeroorder");
    let (store, mut layout, scratch, aid) = acknowledged(&root, "vzorder");
    std::fs::create_dir_all(&scratch).unwrap();
    let port = workloop_exec::scripted::ScriptedProcessControl::new();
    let (_bwrap, _relay, bwrap_log, _relay_log) =
        install_sandbox(&mut layout, &root, port, vec![], vec![]);
    // A missing toolchain is an enforcement refusal if anything
    // resolves enforcement; the spent bound must never reach it.
    if let Some(sandbox) = layout.verification.as_mut() {
        sandbox.toolchain = Some(root.join("absent-toolchain"));
    }
    let produced = row(&store, &aid).unwrap().produced.unwrap();
    // Crash residue a normal verification run would prune: the
    // directory is gone but the registration remains.
    let stale = scratch.join("stale-verify-worktree");
    git(
        &layout.repository,
        &[
            "worktree",
            "add",
            "--detach",
            stale.to_str().unwrap(),
            &produced,
        ],
    );
    std::fs::remove_dir_all(&stale).unwrap();
    let stale_path = stale.to_string_lossy().into_owned();
    assert!(
        git(&layout.repository, &["worktree", "list", "--porcelain"]).contains(&stale_path),
        "the stale registration exists before the call"
    );

    let argv = vec!["/bin/sh".into(), "-c".into(), "true".into()];
    let res = handoff::verify_with_timeout(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &argv,
        &scratch,
        Duration::ZERO,
        64 * 1024,
        &[],
        &[],
        &Ok(None),
    )
    .unwrap();
    assert_eq!(res.result, VerificationOutcome::Inconclusive);
    assert_eq!(
        res.output,
        "execution deadline elapsed before verification started"
    );
    assert!(
        !res.output.contains("toolchain"),
        "the spent bound ran enforcement resolution: {}",
        res.output
    );
    assert!(!bwrap_log.exists(), "no sandbox launch on a spent bound");
    assert_eq!(res.environment_digest, handoff::deadline_bound_marker());
    assert!(
        handoff::is_bound_marker(&res.environment_digest),
        "the evidence carries the dedicated bound marker"
    );
    assert!(
        !(res.environment_digest.len() == 64
            && res
                .environment_digest
                .chars()
                .all(|c| c.is_ascii_hexdigit())),
        "the marker must not be presentable as a real environment_digest"
    );
    // The refused-enforcement identity for this exact subject is not
    // the marker.
    let refused = sha256_hex(
        "verification-env-v1",
        &canonical_json(&serde_json::json!({
            "argv": argv,
            "produced": res.produced,
            "ref": artifact_ref(&aid),
            "enforcement": {"kind": "refused"},
        })),
    );
    assert_ne!(res.environment_digest, refused);
    let after = git(&layout.repository, &["worktree", "list", "--porcelain"]);
    assert!(
        after.contains(&stale_path),
        "the spent bound must not prune worktrees:\n{after}"
    );
    assert!(
        std::fs::read_dir(&scratch).unwrap().all(|e| !e
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("verify-")),
        "no verification worktree or log is created for a spent bound"
    );
}

/// The spent-deadline evidence marker has a defined shape and is
/// structurally distinct from every real `environment_digest`.
#[test]
fn a_spent_deadline_marker_cannot_masquerade_as_an_environment_digest() {
    let marker = handoff::deadline_bound_marker();
    let expected = format!(
        "{}deadline:{}",
        handoff::BOUND_MARKER_PREFIX,
        sha256_hex(
            "verification-bound-marker-v1",
            &canonical_json(&serde_json::json!({"kind": "deadline"})),
        )
    );
    assert_eq!(marker, expected, "the documented marker shape");
    assert_eq!(marker, handoff::deadline_bound_marker(), "deterministic");
    assert!(handoff::is_bound_marker(&marker));
    let (prefix, hex) = marker.rsplit_once(':').expect("marker has a digest");
    assert_eq!(prefix, "bound-marker-v1:deadline");
    assert_eq!(hex.len(), 64);
    assert!(
        hex.chars()
            .all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c)),
        "the digest is lowercase hex: {hex}"
    );
    // A real environment digest is exactly 64 lowercase hex with no
    // marker prefix, so the two shapes cannot be confused.
    let real = sha256_hex("verification-env-v1", b"real-environment");
    assert_eq!(real.len(), 64);
    assert!(!handoff::is_bound_marker(&real));
    assert_ne!(marker, real);
    assert!(!(marker.len() == 64 && marker.chars().all(|c| c.is_ascii_hexdigit())));
}

/// `source_revision` is a host issue-version token, not a git commit:
/// a source-bound Work derives the handoff base from the managed
/// branch's fork point in the workspace, and a valid produced commit
/// acknowledges instead of exhausting retries as invalid.
#[test]
fn a_source_bound_work_derives_base_from_the_workspace() {
    let root = tmp_root("sourcebound");
    let store = SqliteStore::in_memory(1).unwrap();
    let mut cfg = config();
    cfg.declared_capabilities.insert(HostCapability::IssueRead);
    let source = SourceSnapshot {
        issue: IssueRef {
            repository: repo(),
            issue: IssueId::trusted("issue-1"),
            display_number: Some(1),
        },
        source_revision: "issue-version-token".into(),
        content_digest: "cd-1".into(),
    };
    let req = CommandRequest {
        actor: Actor {
            kind: ActorKind::Human,
            external_id: "op".into(),
        },
        origin: Origin("cli".into()),
        idempotency_key: "h-srcb".into(),
        body: CommandBody::Submit {
            intent: "produce an artifact".into(),
            sources: vec![source.clone()],
            constraints: vec![],
            verification_argv: vec![],
            verification_writable_paths: vec![],
        },
    };
    let d = handle_command(&store, &cfg, &req, NOW).unwrap();
    let (w, e) = match d {
        CommandDecision::Accepted {
            work_id, effect, ..
        } => (
            work_id.unwrap(),
            match effect {
                CommandEffect::WorkCreated { execution_id } => execution_id,
                other => panic!("unexpected effect {other:?}"),
            },
        ),
        other => panic!("submit rejected: {other:?}"),
    };
    // The matching authoritative read settles the source gate.
    handle_observation(
        &store,
        &cfg,
        &Observation {
            delivery: None,
            subject_work_id: Some(w.clone()),
            subject_execution_id: None,
            fact: ObservationFact::Issue {
                issue: source.issue.clone(),
                source_revision: source.source_revision.clone(),
                content_digest: source.content_digest.clone(),
                state: IssueState::Open,
            },
            observed_unix_seconds: NOW,
        },
        NOW,
    )
    .unwrap();
    assert!(
        store
            .transact(|tx| admit_queued(tx, &cfg, &e, NOW))
            .unwrap()
            .is_some(),
        "execution admitted"
    );

    let ws_root = root.join("ws");
    std::fs::create_dir_all(&ws_root).unwrap();
    let ws_dir = ws_root.join(format!("ws-{}", w.0));
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let layout = HandoffLayout {
        repository: bare_repo(&root),
        workspace_root: ws_root.clone(),
        out_root: root.join("out"),
        state_root: None,
        verification: None,
        verification_placement: workloop_core::placement::PlacementTarget::Local,
        remote_verification_executor: None,
        remote_verify: None,
    };
    let sup = Supervisor::new(PosixProcessControl, ws_root.clone(), vec![], cfg)
        .with_handoff(layout.clone());

    let invocation = done_invocation(&e, "inv-srcb");
    insert_invocation(&store, &invocation);
    sup.drive_handoffs(&store).unwrap();
    let h = row(&store, &artifact_id(&invocation)).expect("handoff row opened");
    assert_eq!(
        h.base, base,
        "the fork point of the managed branch, not the issue version token"
    );
    assert_eq!(h.state, HandoffState::Acknowledged);
}

/// The requirement slot is an index into the *current* spec's argv —
/// a spec revision that changes the command behind `verification_argv[0]`
/// creates a new requirement the recorded Pass does not cover. The new
/// argv runs against the produced commit and replaces the stale row.
#[test]
fn a_changed_verification_argv_is_rerun() {
    let root = tmp_root("argvchange");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-argv");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-argv");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let mut s = seed(&invocation, &w, &base);
    s.verification_argv = vec![vec!["sh".into(), "-c".into(), "true".into()]];
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    let results = store.transact(|tx| tx.verification_results(&aid)).unwrap();
    assert_eq!(results[0].result, VerificationOutcome::Pass);

    // The spec now declares a different command for the same slot.
    s.verification_argv = vec![vec!["sh".into(), "-c".into(), "exit 7".into()]];
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    let results = store.transact(|tx| tx.verification_results(&aid)).unwrap();
    assert_eq!(results.len(), 1, "the new argv replaces the stale row");
    assert_eq!(results[0].argv, vec!["sh", "-c", "exit 7"]);
    assert_eq!(
        results[0].result,
        VerificationOutcome::Fail,
        "the changed argv ran — the old Pass never covers it"
    );
}

/// A workspace whose git metadata is unreadable rides the bounded
/// recovery path — never a sweep-aborting error and never a silently
/// empty base that would skip the stale-base and nothing-produced
/// checks and acknowledge a foreign commit.
#[test]
fn an_unreadable_workspace_base_wedges_the_recovery_bound() {
    let root = tmp_root("badbase");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-badbase");
    let ws_root = root.join("ws");
    let ws_dir = ws_root.join(format!("ws-{}", w.0));
    std::fs::create_dir_all(ws_dir.join(".git")).unwrap();
    let layout = HandoffLayout {
        repository: bare_repo(&root),
        workspace_root: ws_root.clone(),
        out_root: root.join("out"),
        state_root: None,
        verification: None,
        verification_placement: workloop_core::placement::PlacementTarget::Local,
        remote_verification_executor: None,
        remote_verify: None,
    };
    let sup = Supervisor::new(PosixProcessControl, ws_root, vec![], config()).with_handoff(layout);
    let invocation = done_invocation(&e, "inv-badbase");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    // Each pass charges a transport attempt; the sweep itself never
    // aborts (other rows and the recovery pass still run), and the
    // workspace never gets an empty base.
    for _ in 0..3 {
        sup.drive_handoffs(&store).unwrap();
    }
    let h = row(&store, &aid).expect("handoff row opened");
    assert_eq!(h.state, HandoffState::ExportStarted);
    assert_eq!(h.attempt, 3, "each failed pass charged an attempt");
    sup.drive_handoffs(&store).unwrap();
    let h = row(&store, &aid).unwrap();
    assert_eq!(h.state, HandoffState::Invalid);
    assert_eq!(
        h.invalid_reason.as_deref(),
        Some("recovery_exhausted"),
        "a lost workspace converges on the bound, not on a crashed sweep"
    );
}

/// Two supervisors must not clobber one row: a write carrying a stale
/// expected seq is a conflict, never a silent regression — the loser's
/// write is refused and the committed state stands.
#[test]
fn a_stale_handoff_write_is_a_conflict_not_a_regression() {
    let root = tmp_root("cas");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-cas");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-cas");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let s = seed(&invocation, &w, &base);
    let h = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(h.state, HandoffState::Acknowledged);

    // A writer holding a stale read writes back a regressed row — the
    // compare-and-set refuses it.
    let mut stale = h.clone();
    stale.state = HandoffState::ExportStarted;
    let err = store
        .transact(|tx| {
            tx.apply(&Effect::UpsertHandoff {
                handoff: stale,
                expected_seq: h.recorded_seq - 1,
            })
        })
        .unwrap_err();
    assert!(
        matches!(err, StoreError::ConstraintConflict { .. }),
        "stale write is a conflict: {err:?}"
    );
    let h2 = row(&store, &aid).unwrap();
    assert_eq!(h2.state, HandoffState::Acknowledged);
    assert_eq!(h2.recorded_seq, h.recorded_seq);
}

// ---------------------------------------------------------------------
// §14.5 contained verification (docs/v0.3.md)
// ---------------------------------------------------------------------

/// A fake `bwrap`/`relay` pair for the contained-verification contract:
/// each script logs its argv — bwrap also logs the proxy env — to a
/// per-test file, then execs the argv after `--`. The containment
/// gate's negative probes ran through the scripted port; this proves
/// the composed outer argv, environment, and relay wrap end-to-end on
/// hosts without the real primitive.
fn fake_sandbox_scripts(dir: &Path) -> (PathBuf, PathBuf, PathBuf, PathBuf) {
    let bwrap_log = dir.join("bwrap.log");
    let relay_log = dir.join("relay.log");
    let bwrap = dir.join("fake-bwrap");
    let relay = dir.join("fake-relay");
    let script = |log: &Path, dump_env: bool| {
        let mut text = format!(
            "#!/bin/sh\nlog='{}'\n: > \"$log\"\nfor a in \"$@\"; do printf '%s\\n' \"$a\" >> \"$log\"; done\n",
            log.display()
        );
        if dump_env {
            text.push_str("env | grep -i proxy >> \"$log\" || true\n");
        }
        text.push_str(
            "while [ $# -gt 0 ] && [ \"$1\" != \"--\" ]; do shift; done\n\
             [ \"$1\" = \"--\" ] && shift\nexec \"$@\"\n",
        );
        text
    };
    // Write-then-rename: executing a file whose inode was just opened
    // for writing fails ETXTBUSY on Linux; the renamed inode never was.
    let bwrap_tmp = dir.join("fake-bwrap.tmp");
    let relay_tmp = dir.join("fake-relay.tmp");
    std::fs::write(&bwrap_tmp, script(&bwrap_log, true)).unwrap();
    std::fs::write(&relay_tmp, script(&relay_log, false)).unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        for f in [&bwrap_tmp, &relay_tmp] {
            std::fs::set_permissions(f, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
    }
    std::fs::rename(&bwrap_tmp, &bwrap).unwrap();
    std::fs::rename(&relay_tmp, &relay).unwrap();
    (bwrap, relay, bwrap_log, relay_log)
}

/// The profile the contained-verification tests bind: the sandbox
/// primitive is named by absolute path so the host's real `bwrap` —
/// or its absence — can never change which executable the gate
/// resolves.
fn contained_profile(primitive: &Path) -> workloop_core::worker::IsolationProfile {
    workloop_core::worker::IsolationProfile {
        id: "test-verification-contained",
        env_passthrough: &["PATH"],
        sandbox_primitive: Some(Box::leak(
            primitive.to_string_lossy().into_owned().into_boxed_str(),
        )),
        ca_trust_paths: &[],
        commit_identity: None,
    }
}

/// Admit, hand off, and acknowledge one artifact; returns the store,
/// layout, scratch dir, and artifact id for `verify` calls.
fn acknowledged(root: &Path, tag: &str) -> (SqliteStore, HandoffLayout, PathBuf, String) {
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, &format!("h-{tag}"));
    let (layout, ws_dir) = layout(root, &w);
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, &format!("inv-{tag}"));
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let s = seed(&invocation, &w, &base);
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    (store, layout, root.join("scratch"), aid)
}

/// Install the §14.5 sandbox on `layout` with the fake primitive and
/// relay; returns the argv/env evidence logs.
fn install_sandbox(
    layout: &mut HandoffLayout,
    root: &Path,
    port: workloop_exec::scripted::ScriptedProcessControl,
    egress_allowlist: Vec<String>,
    model_api_hosts: Vec<String>,
) -> (PathBuf, PathBuf, PathBuf, PathBuf) {
    let (bwrap, relay, bwrap_log, relay_log) = fake_sandbox_scripts(root);
    let toolchain = root.join("toolchain");
    let cache = root.join("deps-cache");
    std::fs::create_dir_all(&toolchain).unwrap();
    std::fs::create_dir_all(&cache).unwrap();
    layout.verification = Some(workloop_exec::handoff::VerificationSandbox {
        port: std::sync::Arc::new(port),
        profile: contained_profile(&bwrap),
        toolchain: Some(toolchain),
        caches: vec![cache],
        egress_allowlist,
        model_api_hosts,
        egress_dir: root.join("egress"),
        relay_exe: relay.clone(),
        dependency_mounts: vec![],
    });
    (bwrap, relay, bwrap_log, relay_log)
}

/// A refused enforcement boundary records Inconclusive without ever
/// registering a worktree in the handoff repository — registering the
/// checkout is part of the cost the refusal exists to avoid, and the
/// post-run `worktree remove` is only best-effort.
#[test]
fn a_refused_enforcement_boundary_registers_no_worktree() {
    let root = tmp_root("enfrefuse");
    let (store, mut layout, scratch, aid) = acknowledged(&root, "vnoadd");
    std::fs::create_dir_all(&scratch).unwrap();
    let port = workloop_exec::scripted::ScriptedProcessControl::new();
    install_sandbox(
        &mut layout,
        &root,
        port,
        vec!["deps.example".into()],
        vec!["model.example".into()],
    );
    // A declared egress host that names a model-API host is refused at
    // the enforcement boundary (§14.5).
    let res = handoff::verify(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &["git".into(), "rev-parse".into(), "HEAD".into()],
        &scratch,
        &["model.example".into()],
        &[],
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(res.result, VerificationOutcome::Inconclusive);
    assert!(res.output.contains("egress_denied"), "{}", res.output);
    let listed = git(&layout.repository, &["worktree", "list", "--porcelain"]);
    assert!(
        !listed.contains("verify-"),
        "the refused boundary registered a worktree:\n{listed}"
    );
}

#[test]
fn contained_verification_binds_the_declared_sandbox_shape() {
    let root = tmp_root("verify-contained");
    let (store, mut layout, scratch, aid) = acknowledged(&root, "vc-shape");
    std::fs::create_dir_all(&scratch).unwrap();
    let port = workloop_exec::scripted::ScriptedProcessControl::new();
    let (_bwrap, _relay, bwrap_log, relay_log) = install_sandbox(
        &mut layout,
        &root,
        port,
        vec!["deps.example".into()],
        vec!["model.example".into()],
    );
    let marker = root.join("proof-marker.txt");
    let argv = vec![
        "/bin/sh".into(),
        "-c".into(),
        format!("echo verified > '{}'", marker.display()),
    ];
    let res = handoff::verify(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &argv,
        &scratch,
        &["extra.example".into()],
        &[],
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(res.result, VerificationOutcome::Pass, "{}", res.output);
    assert_eq!(
        std::fs::read_to_string(&marker).unwrap().trim(),
        "verified",
        "the declared argv ran to completion"
    );

    let log = std::fs::read_to_string(&bwrap_log).unwrap();
    let ws = layout.workspace_root.clone();
    // Toolchain and caches bind read-only — the toolchain at both its
    // own path and the profile-owned /taisan/toolchain.
    assert!(
        log.contains(&format!(
            "--ro-bind\n{}\n/taisan/toolchain",
            root.join("toolchain").display()
        )),
        "toolchain canonical bind missing:\n{log}"
    );
    assert!(
        log.contains(&format!(
            "--ro-bind\n{}\n{}",
            root.join("deps-cache").display(),
            root.join("deps-cache").display()
        )),
        "cache own-path bind missing:\n{log}"
    );
    // The produced tree and handoff repository bind read-only at
    // their own paths; the worktree's own gitdir is the single
    // writable metadata bind.
    assert!(
        log.contains(&format!(
            "--ro-bind\n{}\n{}",
            layout.repository.display(),
            layout.repository.display()
        )),
        "repository read-only bind missing:\n{log}"
    );
    assert!(
        log.contains("--bind\n") && log.contains("worktrees"),
        "the worktree gitdir writable bind is missing:\n{log}"
    );
    // The separate verification proxy binds its own socket — never
    // the Worker model-API proxy, never a runtime credential mount.
    assert!(
        log.contains("/taisan/proxy.sock"),
        "the verification proxy socket bind is missing:\n{log}"
    );
    assert!(
        !log.contains("runtime-auth"),
        "no runtime credential mount:\n{log}"
    );
    assert!(
        !log.contains("provider-config"),
        "no provider config mount:\n{log}"
    );
    // Egress variables point at the in-sandbox relay only.
    assert!(log.contains("HTTPS_PROXY=http://127.0.0.1:18080"), "{log}");
    assert!(log.contains("https_proxy=http://127.0.0.1:18080"), "{log}");

    // The relay wrap carries the sandbox socket path and listen
    // address, then the declared argv verbatim.
    let relay_log = std::fs::read_to_string(&relay_log).unwrap();
    for expected in [
        "__sandbox-relay",
        "/taisan/proxy.sock",
        "127.0.0.1:18080",
        "/bin/sh",
        "-c",
    ] {
        assert!(
            relay_log.contains(expected),
            "relay argv missing {expected}:\n{relay_log}"
        );
    }
    let _ = ws;
    let _ = std::fs::remove_dir_all(&root);
}

/// #672: the local runner mounts the worktree at its own host path
/// (no `/workspace` member in its plan), so a declared writable path's
/// tree bind must land at `<worktree>/<rel>` — a `/workspace/<rel>`
/// destination is beneath no granted root and would refuse the run.
#[test]
fn contained_verification_binds_writable_paths_at_the_worktree_path() {
    let root = tmp_root("verify-wp");
    let (store, mut layout, scratch, aid) = acknowledged(&root, "vc-wp");
    std::fs::create_dir_all(&scratch).unwrap();
    let port = workloop_exec::scripted::ScriptedProcessControl::new();
    let (_bwrap, _relay, bwrap_log, _relay_log) = install_sandbox(
        &mut layout,
        &root,
        port,
        vec!["deps.example".into()],
        vec!["model.example".into()],
    );
    let marker = root.join("proof-marker.txt");
    let argv = vec![
        "/bin/sh".into(),
        "-c".into(),
        format!("echo verified > '{}'", marker.display()),
    ];
    let res = handoff::verify(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &argv,
        &scratch,
        &["extra.example".into()],
        &["dist".into()],
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(res.result, VerificationOutcome::Pass, "{}", res.output);

    let log = std::fs::read_to_string(&bwrap_log).unwrap();
    // The writable bind's host half is this command's scratch (the
    // canonicalized `/tree/dist` under `verify-scratch-<tag>`); its
    // destination is the worktree's own-path spelling — strictly
    // beneath the supervised bind the plan carries.
    let worktree = scratch.join(format!(
        "verify-{}-verification_argv-0-",
        aid.replace('/', "-")
    ));
    assert!(
        log.contains(&format!("/tree/dist\n{}", worktree.join("dist").display())),
        "writable bind must land at <worktree>/dist, not /workspace/dist:\n{log}"
    );
    assert!(
        !log.contains("/workspace/dist"),
        "no /workspace spelling in the local plan:\n{log}"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// A resolved `file:` credential source rides the verification mount
/// plans as a `masked_files` entry: placed beneath the cache's own-path
/// bind it is visible inside the sandbox at its own spelling, so both
/// the toolchain preflight plan and the run plan must shadow it with a
/// `/dev/null` bind — the same mask the contained launch applies.
#[test]
fn contained_verification_shadows_the_credential_source() {
    let root = tmp_root("verify-credmask");
    let (store, mut layout, scratch, aid) = acknowledged(&root, "vc-cred");
    std::fs::create_dir_all(&scratch).unwrap();
    let port = workloop_exec::scripted::ScriptedProcessControl::new();
    let (_bwrap, _relay, bwrap_log, _relay_log) =
        install_sandbox(&mut layout, &root, port.clone(), vec![], vec![]);
    // The source lives inside a bound ancestor, never at a bound root:
    // it stays a regular file beneath the cache's own-path bind, so the
    // plan can shadow it — nothing about it forces a refusal.
    let credential = root.join("deps-cache").join("credential-source");
    std::fs::write(&credential, "sentinel").unwrap();
    let res = handoff::verify(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &["/bin/sh".into(), "-c".into(), "true".into()],
        &scratch,
        &[],
        &[],
        &Ok(Some(credential.clone())),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(res.result, VerificationOutcome::Pass, "{}", res.output);

    let mask = |argv: &[String]| {
        argv.windows(3).any(|w| {
            w[0] == "--ro-bind" && w[1] == "/dev/null" && w[2] == credential.to_string_lossy()
        })
    };
    // The preflight probe's own mount plan carries the mask — the gate
    // battery's probes build no masked plan, so the masked probe is the
    // preflight's.
    let probes = port.probe_commands();
    assert!(
        probes.iter().any(|argv| mask(argv)),
        "no probe carried the credential mask:\n{probes:?}"
    );
    // The run plan renders the mask after every plan bind — an earlier
    // emission would be re-mounted by the cache's own-path bind.
    let log = std::fs::read_to_string(&bwrap_log).unwrap();
    let cache = root.join("deps-cache");
    let cache_bind = format!("--ro-bind\n{}\n{}", cache.display(), cache.display());
    let mask_text = format!("--ro-bind\n/dev/null\n{}", credential.display());
    let bind_at = log
        .find(&cache_bind)
        .unwrap_or_else(|| panic!("cache own-path bind missing:\n{log}"));
    let mask_at = log
        .find(&mask_text)
        .unwrap_or_else(|| panic!("credential mask missing:\n{log}"));
    assert!(
        mask_at > bind_at,
        "the mask renders after the plan binds:\n{log}"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// A boundary that cannot produce a credential mask source fails the
/// verification closed: the refusal records `Inconclusive` and never
/// launches the sandbox — an unmasked plan is never admitted.
#[test]
fn a_refused_credential_mask_source_records_inconclusive() {
    let root = tmp_root("verify-credrefuse");
    let (store, mut layout, scratch, aid) = acknowledged(&root, "vc-cref");
    std::fs::create_dir_all(&scratch).unwrap();
    let port = workloop_exec::scripted::ScriptedProcessControl::new();
    let (_bwrap, _relay, bwrap_log, _relay_log) =
        install_sandbox(&mut layout, &root, port, vec![], vec![]);
    let res = handoff::verify(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &["/bin/sh".into(), "-c".into(), "true".into()],
        &scratch,
        &[],
        &[],
        &Err("boundary cannot produce a credential mask".to_string()),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(res.result, VerificationOutcome::Inconclusive);
    assert!(
        res.output
            .contains("boundary cannot produce a credential mask"),
        "{}",
        res.output
    );
    assert!(!bwrap_log.exists(), "no sandbox launch on a refused mask");
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn contained_verification_without_egress_grants_no_proxy() {
    let root = tmp_root("verify-noegress");
    let (store, mut layout, scratch, aid) = acknowledged(&root, "vc-noegress");
    std::fs::create_dir_all(&scratch).unwrap();
    let port = workloop_exec::scripted::ScriptedProcessControl::new();
    let (_bwrap, _relay, bwrap_log, relay_log) =
        install_sandbox(&mut layout, &root, port, vec![], vec![]);
    let marker = root.join("proof-marker.txt");
    let argv = vec![
        "/bin/sh".into(),
        "-c".into(),
        format!("echo verified > '{}'", marker.display()),
    ];
    let res = handoff::verify(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &argv,
        &scratch,
        &[],
        &[],
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(res.result, VerificationOutcome::Pass, "{}", res.output);

    let log = std::fs::read_to_string(&bwrap_log).unwrap();
    assert!(!log.contains("/taisan/proxy.sock"), "no proxy bind:\n{log}");
    assert!(!log.contains("HTTPS_PROXY"), "no proxy env:\n{log}");
    assert!(!log.contains("https_proxy"), "no proxy env:\n{log}");
    // No relay wrap: the declared argv follows `--` directly.
    let tail = log.rsplit("--\n").next().unwrap_or("");
    assert!(tail.starts_with("/bin/sh\n-c\n"), "unwrapped argv:\n{log}");
    assert!(
        !relay_log.exists(),
        "the relay never ran without an egress grant"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// The submission's argv is not a mount declaration: an
/// absolute-path element that exists on the host is never bound
/// into the verification sandbox — the sandbox's mount set is the
/// installation-declared surface (worktree, repository, toolchain,
/// caches) and nothing the submitted argv names.
#[test]
fn contained_verification_never_binds_a_path_the_submission_argv_names() {
    let root = tmp_root("verify-noargbind");
    let (store, mut layout, scratch, aid) = acknowledged(&root, "vc-noargbind");
    std::fs::create_dir_all(&scratch).unwrap();
    let port = workloop_exec::scripted::ScriptedProcessControl::new();
    let (_bwrap, _relay, bwrap_log, _relay_log) =
        install_sandbox(&mut layout, &root, port, vec![], vec![]);
    let canary = root.join("host-only-canary.txt");
    std::fs::write(&canary, "host bytes").unwrap();
    let argv = vec![
        "/bin/sh".into(),
        "-c".into(),
        format!("cat '{}'", canary.display()),
        canary.to_string_lossy().into_owned(),
    ];
    let res = handoff::verify(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &argv,
        &scratch,
        &[],
        &[],
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(res.result, VerificationOutcome::Pass, "{}", res.output);
    let log = std::fs::read_to_string(&bwrap_log).unwrap();
    assert!(
        !log.contains(&format!("--ro-bind\n{}", canary.display())),
        "the submission argv element mounted a host file:\n{log}"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// A supervisor-produced bind tree is trusted content: the bare
/// repository is mounted read-only without the declared-source tree
/// certification, so a fifo planted inside it — or a repository
/// larger than the scan's entry bound — cannot refuse the
/// verification. Declared sources keep the guard: the next test
/// proves a cache holding the same special file still refuses.
#[test]
fn contained_verification_admits_the_supervisor_produced_tree() {
    let root = tmp_root("verify-suptree");
    let (store, mut layout, scratch, aid) = acknowledged(&root, "vc-suptree");
    std::fs::create_dir_all(&scratch).unwrap();
    let port = workloop_exec::scripted::ScriptedProcessControl::new();
    let (_bwrap, _relay, _bwrap_log, _relay_log) =
        install_sandbox(&mut layout, &root, port, vec![], vec![]);
    let st = std::process::Command::new("mkfifo")
        .arg(layout.repository.join("planted.fifo"))
        .status()
        .unwrap();
    assert!(st.success());
    let marker = root.join("proof-marker.txt");
    let argv = vec![
        "/bin/sh".into(),
        "-c".into(),
        format!("echo verified > '{}'", marker.display()),
    ];
    let res = handoff::verify(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &argv,
        &scratch,
        &[],
        &[],
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(res.result, VerificationOutcome::Pass, "{}", res.output);
    assert_eq!(
        std::fs::read_to_string(&marker).unwrap().trim(),
        "verified",
        "the declared argv ran to completion"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// The exemption is scoped to supervisor-produced trees: a declared
/// cache directory holding a fifo is still refused — the declared
/// spelling could name a host IPC endpoint, so the deep
/// certification still guards it.
#[test]
fn contained_verification_still_refuses_a_declared_cache_holding_a_special_file() {
    let root = tmp_root("verify-cache-fifo");
    let (store, mut layout, scratch, aid) = acknowledged(&root, "vc-cachefifo");
    std::fs::create_dir_all(&scratch).unwrap();
    let port = workloop_exec::scripted::ScriptedProcessControl::new();
    let (_bwrap, _relay, bwrap_log, _relay_log) =
        install_sandbox(&mut layout, &root, port, vec![], vec![]);
    let st = std::process::Command::new("mkfifo")
        .arg(root.join("deps-cache/daemon.fifo"))
        .status()
        .unwrap();
    assert!(st.success());
    let res = handoff::verify(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &["/bin/sh".into(), "-c".into(), "true".into()],
        &scratch,
        &[],
        &[],
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(res.result, VerificationOutcome::Inconclusive);
    assert!(
        res.output.contains("holding a socket, device, or fifo"),
        "{}",
        res.output
    );
    assert!(
        !bwrap_log.exists(),
        "the sandbox never launched on a refused cache"
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn contained_verification_refuses_a_model_api_egress_host() {
    let root = tmp_root("verify-denied");
    let (store, mut layout, scratch, aid) = acknowledged(&root, "vc-denied");
    std::fs::create_dir_all(&scratch).unwrap();
    let port = workloop_exec::scripted::ScriptedProcessControl::new();
    let (_bwrap, _relay, bwrap_log, _relay_log) = install_sandbox(
        &mut layout,
        &root,
        port,
        vec!["deps.example".into()],
        vec!["model.example".into()],
    );
    let res = handoff::verify(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &["/bin/sh".into(), "-c".into(), "true".into()],
        &scratch,
        // A declared host that names a Worker model-API destination is
        // an admission gap — refused, never granted.
        &["model.example".into()],
        &[],
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(res.result, VerificationOutcome::Inconclusive);
    assert!(
        res.output.contains("verification.egress_denied"),
        "{}",
        res.output
    );
    assert!(
        !bwrap_log.exists(),
        "the sandbox never launched on a refused egress host"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// A request declaring verification egress hosts while the
/// installation configures no verification sandbox is refused, never
/// run with the host's unrestricted network — a declared grant with
/// no proxy to honour it is an open-network fallback (§14.5).
#[test]
fn declared_egress_hosts_without_a_sandbox_are_refused() {
    let root = tmp_root("verify-egress-nosb");
    let (store, layout, scratch, aid) = acknowledged(&root, "vc-egress-nosb");
    std::fs::create_dir_all(&scratch).unwrap();
    let res = handoff::verify(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &["/bin/sh".into(), "-c".into(), "echo never".into()],
        &scratch,
        &["deps.example".into()],
        &[],
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(res.result, VerificationOutcome::Inconclusive);
    assert!(
        res.output
            .contains("verification.egress_declared_without_sandbox"),
        "{}",
        res.output
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn contained_verification_refuses_a_missing_toolchain() {
    let root = tmp_root("verify-notoolchain");
    let (store, mut layout, scratch, aid) = acknowledged(&root, "vc-notoolchain");
    std::fs::create_dir_all(&scratch).unwrap();
    let port = workloop_exec::scripted::ScriptedProcessControl::new();
    let (_bwrap, _relay, bwrap_log, _relay_log) =
        install_sandbox(&mut layout, &root, port, vec![], vec![]);
    // Point the toolchain at a path that does not exist: a missing
    // toolchain is a preflight failure, never a download at
    // verification time.
    if let Some(sandbox) = layout.verification.as_mut() {
        sandbox.toolchain = Some(root.join("absent-toolchain"));
    }
    let res = handoff::verify(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &["/bin/sh".into(), "-c".into(), "true".into()],
        &scratch,
        &[],
        &[],
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(res.result, VerificationOutcome::Inconclusive);
    assert!(
        res.output.contains("verification.toolchain_missing"),
        "{}",
        res.output
    );
    assert!(!bwrap_log.exists(), "no launch on a missing toolchain");
    let _ = std::fs::remove_dir_all(&root);
}

/// A declared cache path that is a symlink resolves on the host —
/// `exists()` follows it — but the sandbox binds the declared path,
/// never the link target, so the boundary dangles inside. The refusal
/// names the symlink shape, not the misleading unreadable-path code
/// the boundary digest would emit (#469).
#[test]
fn contained_verification_refuses_a_symlinked_cache() {
    let root = tmp_root("verify-cachelink");
    let (store, mut layout, scratch, aid) = acknowledged(&root, "vc-cachelink");
    std::fs::create_dir_all(&scratch).unwrap();
    let port = workloop_exec::scripted::ScriptedProcessControl::new();
    let (_bwrap, _relay, bwrap_log, _relay_log) =
        install_sandbox(&mut layout, &root, port, vec![], vec![]);
    // The real cache directory exists; the declared path is a symlink
    // to it — the pilot's exact defect shape.
    let link = root.join("cache-link");
    std::os::unix::fs::symlink(root.join("deps-cache"), &link).unwrap();
    if let Some(sandbox) = layout.verification.as_mut() {
        sandbox.caches = vec![link];
    }
    let res = handoff::verify(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &["/bin/sh".into(), "-c".into(), "true".into()],
        &scratch,
        &[],
        &[],
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(res.result, VerificationOutcome::Inconclusive);
    assert!(
        res.output.contains("verification.cache_symlink"),
        "{}",
        res.output
    );
    assert!(!bwrap_log.exists(), "no launch on a linked cache path");
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn contained_verification_refuses_when_the_containment_gate_fails() {
    let root = tmp_root("verify-gatefail");
    let (store, mut layout, scratch, aid) = acknowledged(&root, "vc-gatefail");
    std::fs::create_dir_all(&scratch).unwrap();
    let port = workloop_exec::scripted::ScriptedProcessControl::new();
    // Every probe — version and battery — fails: the negative
    // preflight cannot be skipped by trusting the profile name.
    port.set_default_probe(Ok(workloop_core::ports::ProbeOutcome::Exited {
        stdout: vec![],
        success: false,
        exit_code: Some(1),
        stderr: Vec::new(),
        stderr_truncated: false,
    }));
    let (_bwrap, _relay, bwrap_log, _relay_log) =
        install_sandbox(&mut layout, &root, port, vec![], vec![]);
    let res = handoff::verify(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &["/bin/sh".into(), "-c".into(), "true".into()],
        &scratch,
        &[],
        &[],
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(res.result, VerificationOutcome::Inconclusive);
    assert!(
        res.output.contains("verification.containment"),
        "{}",
        res.output
    );
    assert!(
        !bwrap_log.exists(),
        "the declared argv never ran under a failed gate"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// A real relay listen failure on the local verify path is
/// operational, never a terminal `Fail` (#602 Stage D final, L1):
/// the spawned `taisan-executor __sandbox-relay` fails its bind,
/// emits the typed `TAISAN-RELAY-STATUS:listen-failed` sentinel into
/// the command log, and exits nonzero — the recorded row carries the
/// operational bound marker with `Inconclusive`, the same shape the
/// remote collector records for `unavailable`. Machinery failure is
/// never a legitimate negative verdict.
#[test]
fn a_local_relay_operational_failure_is_not_a_terminal_fail() {
    let root = tmp_root("relayop");
    let (store, layout, scratch, aid) = acknowledged(&root, "relayop");
    std::fs::create_dir_all(&scratch).unwrap();
    let blocker = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let listen = blocker.local_addr().unwrap().to_string();
    let relay = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/debug/taisan-executor")
        .to_string_lossy()
        .into_owned();
    let res = handoff::verify_with_timeout(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &[
            relay,
            "__sandbox-relay".into(),
            scratch.join("proxy.sock").to_string_lossy().into_owned(),
            listen,
            "--".into(),
            "sh".into(),
            "-c".into(),
            "exit 0".into(),
        ],
        &scratch,
        Duration::from_secs(30),
        64 * 1024,
        &[],
        &[],
        &Ok(None),
    )
    .unwrap();
    assert_eq!(
        res.result,
        VerificationOutcome::Inconclusive,
        "an operational failure is never a terminal Fail: {res:?}"
    );
    assert_eq!(
        res.environment_digest,
        workloop_core::domain::operational_bound_marker(),
        "the operational marker, not a resolved environment: {res:?}"
    );
    assert!(
        res.output.contains("TAISAN-RELAY-STATUS:listen-failed"),
        "the relay's typed class is the retained evidence: {}",
        res.output
    );
    drop(blocker);

    // Legitimate sibling evidence is untouched: a genuine pass and a
    // genuine fail record under their real resolved environments.
    let pass = handoff::verify_with_timeout(
        &store,
        &layout,
        &aid,
        "verification_argv[1]",
        &["sh".into(), "-c".into(), "exit 0".into()],
        &scratch,
        Duration::from_secs(30),
        64 * 1024,
        &[],
        &[],
        &Ok(None),
    )
    .unwrap();
    assert_eq!(pass.result, VerificationOutcome::Pass);
    assert!(
        !workloop_core::domain::is_bound_marker(&pass.environment_digest),
        "a genuine run resolves a real environment: {pass:?}"
    );
    let fail = handoff::verify_with_timeout(
        &store,
        &layout,
        &aid,
        "verification_argv[2]",
        &["sh".into(), "-c".into(), "exit 1".into()],
        &scratch,
        Duration::from_secs(30),
        64 * 1024,
        &[],
        &[],
        &Ok(None),
    )
    .unwrap();
    assert_eq!(fail.result, VerificationOutcome::Fail);
    assert!(
        !workloop_core::domain::is_bound_marker(&fail.environment_digest),
        "a genuine fail keeps its real environment: {fail:?}"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// The separate verification placement (#379): a remote-placed
/// verification never runs the local runner — each declared
/// requirement records one bounded `Inconclusive` naming the bound
/// executor's marker, written exactly once, unproven until the remote
/// verification machinery (#383) dispatches the run.
#[test]
fn remote_placed_verification_records_the_bound_marker_without_running() {
    let root = tmp_root("verify-remote");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-vremote");
    let (mut layout, ws_dir) = layout(&root, &w);
    layout.verification_placement = workloop_core::placement::PlacementTarget::Remote;
    layout.remote_verification_executor = Some("edge-1".into());
    let (base, produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-vremote");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let mut s = seed(&invocation, &w, &base);
    // An argv that would pass locally — a passing local run would be
    // silent-local proof under a remote placement.
    s.verification_argv = vec![
        vec!["git".into(), "rev-parse".into(), "HEAD".into()],
        vec!["true".into()],
    ];

    let h = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(h.state, HandoffState::Acknowledged);

    let marker = workloop_core::domain::deferred_bound_marker("drive_unwired", "edge-1");
    let results = store.transact(|tx| tx.verification_results(&aid)).unwrap();
    assert_eq!(results.len(), 2, "one bounded record per requirement");
    for (i, r) in results.iter().enumerate() {
        assert_eq!(r.requirement, format!("verification_argv[{i}]"));
        assert_eq!(r.result, VerificationOutcome::Inconclusive);
        assert_eq!(r.environment_digest, marker);
        assert_eq!(r.produced, produced);
        assert_eq!(r.argv, s.verification_argv[i]);
        assert!(
            r.output.contains("edge-1"),
            "the marker names the bound executor: {}",
            r.output
        );
    }

    // Re-driving records nothing twice — the bound is exactly once
    // per (artifact, requirement, produced, executor).
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(
        store
            .transact(|tx| tx.verification_results(&aid))
            .unwrap()
            .len(),
        2
    );

    // A produced-commit change is a new evidence basis: the markers
    // re-record under the new produced value, still never running.
    std::fs::write(ws_dir.join("artifact.json"), "{\"ok\":\"rework\"}").unwrap();
    git(&ws_dir, &["add", "."]);
    git(&ws_dir, &["commit", "-m", "reworked"]);
    let reworked = git(&ws_dir, &["rev-parse", "HEAD"]);
    assert_ne!(reworked, produced);
    let mut moved = row(&store, &aid).unwrap();
    moved.produced = Some(reworked.clone());
    persist(&store, &moved);
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    let results = store.transact(|tx| tx.verification_results(&aid)).unwrap();
    assert_eq!(results.len(), 2, "one bounded record per requirement");
    assert!(
        results
            .iter()
            .all(|r| r.result == VerificationOutcome::Inconclusive
                && r.environment_digest == marker
                && r.produced == reworked),
        "the markers re-record under the new produced value, never running locally"
    );
}

/// A remote placement with no bound executor is refused when the row is
/// created: fabricating an executor identity would pin a phantom
/// endpoint whose marker could never match a real one, so the pin fails
/// closed instead (#506 review).
#[test]
fn remote_placement_without_bound_executor_refuses_to_pin() {
    let root = tmp_root("verify-remote-no-executor");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-vremote-no-executor");
    let (mut layout, ws_dir) = layout(&root, &w);
    layout.verification_placement = workloop_core::placement::PlacementTarget::Remote;
    layout.remote_verification_executor = None;
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-vremote-no-executor");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let s = seed(&invocation, &w, &base);

    let err = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0)
        .expect_err("a remote placement without a bound executor is refused");
    assert!(
        matches!(err, handoff::HandoffError::PlacementConflict(_)),
        "unexpected error: {err}"
    );
    assert!(
        row(&store, &aid).is_none(),
        "no handoff row is pinned to a fabricated executor"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// The placement and bound executor are pinned on the handoff row
/// (#506): a config reload after the row exists cannot retarget the
/// pending remote verification to local or another executor.
#[test]
fn remote_placement_pin_survives_config_reload_and_executor_change() {
    let root = tmp_root("verify-remote-pin");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-vremote-pin");
    let (mut layout, ws_dir) = layout(&root, &w);
    layout.verification_placement = workloop_core::placement::PlacementTarget::Remote;
    layout.remote_verification_executor = Some("edge-1".into());
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-vremote-pin");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let mut s = seed(&invocation, &w, &base);
    s.verification_argv = vec![vec!["true".into()]];

    let h = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(h.state, HandoffState::Acknowledged);
    assert_eq!(
        h.verification_placement,
        Some(VerificationPlacement {
            target: workloop_core::placement::PlacementTarget::Remote,
            executor: "edge-1".into(),
        })
    );
    let marker = workloop_core::domain::deferred_bound_marker("drive_unwired", "edge-1");
    assert_eq!(
        store.transact(|tx| tx.verification_results(&aid)).unwrap()[0].environment_digest,
        marker
    );

    // A reload to local must not run the argv locally or replace the
    // pending remote evidence.
    layout.verification_placement = workloop_core::placement::PlacementTarget::Local;
    layout.remote_verification_executor = None;
    let h = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(
        h.verification_placement
            .as_ref()
            .map(|p| p.executor.as_str()),
        Some("edge-1"),
        "the durable pin is unchanged by the reload"
    );
    let results = store.transact(|tx| tx.verification_results(&aid)).unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].environment_digest, marker);
    assert_eq!(results[0].result, VerificationOutcome::Inconclusive);

    // A reload to a different executor must not re-record under the
    // new executor's marker either.
    layout.verification_placement = workloop_core::placement::PlacementTarget::Remote;
    layout.remote_verification_executor = Some("edge-2".into());
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    let results = store.transact(|tx| tx.verification_results(&aid)).unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].environment_digest, marker);
    assert!(
        results
            .iter()
            .all(|r| r.environment_digest != handoff::placement_bound_marker("edge-2")),
        "the second executor's marker never replaces the pinned one"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// A local placement pinned at handoff creation is equally durable:
/// a later remote config cannot turn an already-bound local run into a
/// deferred remote marker.
#[test]
fn local_placement_pin_does_not_follow_later_remote_config() {
    let root = tmp_root("verify-local-pin");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-vlocal-pin");
    let (mut layout, ws_dir) = layout(&root, &w);
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-vlocal-pin");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let mut s = seed(&invocation, &w, &base);
    s.verification_argv = vec![vec!["true".into()]];

    let h = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(
        h.verification_placement,
        Some(VerificationPlacement {
            target: workloop_core::placement::PlacementTarget::Local,
            executor: "local".into(),
        })
    );
    assert_eq!(
        store.transact(|tx| tx.verification_results(&aid)).unwrap()[0].result,
        VerificationOutcome::Pass
    );

    layout.verification_placement = workloop_core::placement::PlacementTarget::Remote;
    layout.remote_verification_executor = Some("edge-2".into());
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    let results = store.transact(|tx| tx.verification_results(&aid)).unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].result, VerificationOutcome::Pass);
    assert!(
        !handoff::is_placement_bound_marker(&results[0].environment_digest),
        "a pinned local run never becomes a remote-pending marker"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// A pre-pin row that already carries a local terminal result keeps it:
/// enabling remote verification on upgrade must not replace valid local
/// Pass/Fail evidence with a remote-pending marker (#506 follow-up).
#[test]
fn legacy_local_terminal_result_survives_remote_placement_binding() {
    let root = tmp_root("verify-legacy-local-terminal");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-vlegacy-local-terminal");
    let (mut layout, ws_dir) = layout(&root, &w);
    let (base, produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-vlegacy-local-terminal");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let mut s = seed(&invocation, &w, &base);
    s.verification_argv = vec![vec!["true".into()]];

    // Local verification records terminal evidence while the row has
    // not yet been pinned.
    let h = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(h.state, HandoffState::Acknowledged);
    let mut legacy = row(&store, &aid).unwrap();
    legacy.verification_placement = None;
    persist(&store, &legacy);
    let recorded = store.transact(|tx| tx.verification_results(&aid)).unwrap();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].result, VerificationOutcome::Pass);
    let local_digest = recorded[0].environment_digest.clone();

    // Upgrade + enable remote verification: the pin binds remote but the
    // existing local Pass is preserved, never overwritten by a marker.
    layout.verification_placement = workloop_core::placement::PlacementTarget::Remote;
    layout.remote_verification_executor = Some("edge-1".into());
    let h = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(
        h.verification_placement.as_ref().map(|p| p.target),
        Some(workloop_core::placement::PlacementTarget::Remote)
    );
    let results = store.transact(|tx| tx.verification_results(&aid)).unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].result, VerificationOutcome::Pass);
    assert_eq!(results[0].environment_digest, local_digest);
    assert_eq!(results[0].produced, produced);
    assert!(
        !handoff::is_placement_bound_marker(&results[0].environment_digest),
        "valid local evidence never becomes a remote-pending marker"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// A pre-pin row that already carries remote-pending evidence refuses
/// a changed placement instead of reinterpreting those markers under a
/// new executor or silently running local. The same placement may
/// still be re-bound.
#[test]
fn legacy_remote_pending_row_refuses_a_changed_placement() {
    let root = tmp_root("verify-legacy-pin");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-vlegacy-pin");
    let (mut layout, ws_dir) = layout(&root, &w);
    layout.verification_placement = workloop_core::placement::PlacementTarget::Remote;
    layout.remote_verification_executor = Some("edge-1".into());
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-vlegacy-pin");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let mut s = seed(&invocation, &w, &base);
    s.verification_argv = vec![vec!["true".into()]];

    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    let marker = workloop_core::domain::deferred_bound_marker("drive_unwired", "edge-1");

    // Simulate a row written before the pin existed.
    let mut legacy = row(&store, &aid).unwrap();
    legacy.verification_placement = None;
    persist(&store, &legacy);

    // The same placement re-binds the pin without recording anything.
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    let rebound = row(&store, &aid).unwrap();
    assert_eq!(
        rebound
            .verification_placement
            .as_ref()
            .map(|p| p.executor.as_str()),
        Some("edge-1")
    );

    // A changed placement refuses before any local run.
    let mut changed = rebound;
    changed.verification_placement = None;
    persist(&store, &changed);
    layout.verification_placement = workloop_core::placement::PlacementTarget::Local;
    layout.remote_verification_executor = None;
    let err = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0)
        .expect_err("a changed placement over remote-pending evidence is refused");
    match err {
        handoff::HandoffError::PlacementConflict(detail) => {
            assert!(
                detail.contains("verification placement changed"),
                "{detail}"
            );
        }
        other => panic!("unexpected error: {other}"),
    }
    // The permanent conflict is never swallowed as a retryable
    // transport hiccup by the sweep: it surfaces as an infrastructure
    // fault an operator can see.
    let results = store.transact(|tx| tx.verification_results(&aid)).unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].environment_digest, marker);
    assert!(
        results
            .iter()
            .all(|r| r.result == VerificationOutcome::Inconclusive),
        "no local result was recorded"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// Binding a pre-pin row writes with the same compare-and-set as
/// `advance`: losing that write to a concurrent supervisor is retryable,
/// so `drive` returns the row and the next sweep re-reads, binds the pin
/// once, and records the verification (#506 follow-up review).
#[test]
fn a_conflict_binding_the_pre_pin_row_is_retryable() {
    use std::cell::Cell;
    use workloop_core::store::TxView;

    struct ConflictOnNth<'a> {
        inner: &'a SqliteStore,
        calls: Cell<usize>,
        fail_at: usize,
    }
    impl Store for ConflictOnNth<'_> {
        fn transact<R>(
            &self,
            f: impl FnOnce(&mut dyn TxView) -> Result<R, StoreError>,
        ) -> Result<R, StoreError> {
            let call = self.calls.get() + 1;
            self.calls.set(call);
            if call == self.fail_at {
                return Err(StoreError::ConstraintConflict {
                    detail: "racing pin write".into(),
                });
            }
            self.inner.transact(f)
        }
    }

    let root = tmp_root("verify-pin-conflict");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-pin-conflict");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-pin-conflict");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);

    // Acknowledge with no declared argv, then rewind the row so it is
    // exactly the pre-pin shape: no placement and no verification.
    handoff::drive(
        &store,
        &layout,
        &aid,
        &seed(&invocation, &w, &base),
        3,
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    let mut legacy = row(&store, &aid).unwrap();
    legacy.verification_placement = None;
    persist(&store, &legacy);

    // The next drive reads the row (1), reads its results (2), then
    // loses the pin's compare-and-set (3).
    let conflicting = ConflictOnNth {
        inner: &store,
        calls: Cell::new(0),
        fail_at: 3,
    };
    let mut s = seed(&invocation, &w, &base);
    s.verification_argv = vec![vec!["true".into()]];
    let returned = handoff::drive(&conflicting, &layout, &aid, &s, 3, &Ok(None), &mut || 0)
        .expect("a lost pin compare-and-set is retryable, not a sweep abort");
    assert!(
        returned.verification_placement.is_some(),
        "the retryable result carries the would-be pin"
    );
    assert!(
        row(&store, &aid).unwrap().verification_placement.is_none(),
        "the losing write never lands"
    );
    assert!(
        store
            .transact(|tx| tx.verification_results(&aid))
            .unwrap()
            .is_empty(),
        "nothing was recorded under the losing pass"
    );

    // The next sweep re-reads and binds the pin exactly once.
    let pinned = handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    assert_eq!(
        pinned
            .verification_placement
            .as_ref()
            .map(|p| p.executor.as_str()),
        Some("local")
    );
    let results = store.transact(|tx| tx.verification_results(&aid)).unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].result, VerificationOutcome::Pass);
    let _ = std::fs::remove_dir_all(&root);
}

/// Two supervisors backfilling the same pre-pin row must not lose an
/// update: the transaction that pins first wins and the stale pass is a
/// retryable conflict — it never overwrites the winner's pin with its
/// own stale placement, and it records no local evidence. The next pass
/// resolves the durable pin, not the live layout (#506 follow-up
/// review).
#[test]
fn a_concurrent_pin_backfill_is_not_overwritten() {
    use std::cell::Cell;
    use workloop_core::store::TxView;

    struct PinOnNth<'a> {
        inner: &'a SqliteStore,
        artifact_id: String,
        winner: VerificationPlacement,
        calls: Cell<usize>,
        pin_at: usize,
    }
    impl Store for PinOnNth<'_> {
        fn transact<R>(
            &self,
            f: impl FnOnce(&mut dyn TxView) -> Result<R, StoreError>,
        ) -> Result<R, StoreError> {
            let call = self.calls.get() + 1;
            self.calls.set(call);
            if call == self.pin_at {
                // A racing supervisor pins the row between this pass's
                // read and its backfill.
                self.inner.transact(|tx| {
                    let mut row = tx
                        .artifact_handoff(&self.artifact_id)?
                        .expect("the legacy row exists");
                    let expected_seq = row.recorded_seq;
                    row.verification_placement = Some(self.winner.clone());
                    tx.apply(&Effect::UpsertHandoff {
                        handoff: row,
                        expected_seq,
                    })
                })?;
            }
            self.inner.transact(f)
        }
    }

    let root = tmp_root("verify-pin-lost-update");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-pin-lost-update");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-pin-lost-update");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);

    // Acknowledge with no declared argv, then rewind the row so it is
    // exactly the pre-pin shape: no placement and no verification.
    handoff::drive(
        &store,
        &layout,
        &aid,
        &seed(&invocation, &w, &base),
        3,
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    let mut legacy = row(&store, &aid).unwrap();
    legacy.verification_placement = None;
    persist(&store, &legacy);

    let winner = VerificationPlacement {
        target: workloop_core::placement::PlacementTarget::Remote,
        executor: "edge-1".into(),
    };
    // Reads the row (1), reads its results (2), then pins concurrently
    // before the losing backfill (3).
    let racing = PinOnNth {
        inner: &store,
        artifact_id: aid.clone(),
        winner: winner.clone(),
        calls: Cell::new(0),
        pin_at: 3,
    };
    let mut s = seed(&invocation, &w, &base);
    s.verification_argv = vec![vec!["true".into()]];
    let returned = handoff::drive(&racing, &layout, &aid, &s, 3, &Ok(None), &mut || 0)
        .expect("a lost pin backfill is retryable, not a sweep abort");
    assert_eq!(
        returned
            .verification_placement
            .as_ref()
            .map(|p| p.executor.as_str()),
        Some("local"),
        "the losing pass carries its would-be pin"
    );
    assert_eq!(
        row(&store, &aid).unwrap().verification_placement,
        Some(winner.clone()),
        "the first pin is never overwritten by the stale pass"
    );
    assert!(
        store
            .transact(|tx| tx.verification_results(&aid))
            .unwrap()
            .is_empty(),
        "the losing pass records no local evidence"
    );

    // The next pass resolves the durable remote pin even though the
    // live layout is local: it records the remote-pending marker, never
    // a local result.
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    let results = store.transact(|tx| tx.verification_results(&aid)).unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].result, VerificationOutcome::Inconclusive);
    assert_eq!(
        results[0].environment_digest,
        workloop_core::domain::deferred_bound_marker("drive_unwired", "edge-1")
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// Backfilling the pin on a legacy row must not advance its
/// `recorded_seq`: that sequence is the recency order
/// `latest_acknowledged_handoff` uses to pick a Work's predecessor
/// artifact, so a pin write that allocated a new seq would promote an
/// older produced commit above a newer one (#506 follow-up review).
#[test]
fn binding_a_pre_pin_row_preserves_its_recorded_seq() {
    let root = tmp_root("verify-pin-recorded-seq");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-pin-recorded-seq");
    let (layout, ws_dir) = layout(&root, &w);
    let (base, _produced) = git_workspace(&ws_dir, &w);
    let invocation = done_invocation(&e, "inv-pin-recorded-seq");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);

    // Acknowledge with no declared argv, then rewind the row to the
    // pre-pin shape while keeping the seq it was acknowledged at.
    handoff::drive(
        &store,
        &layout,
        &aid,
        &seed(&invocation, &w, &base),
        3,
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    let mut legacy = row(&store, &aid).unwrap();
    legacy.verification_placement = None;
    persist(&store, &legacy);
    let legacy_seq = row(&store, &aid).unwrap().recorded_seq;

    // A newer acknowledged artifact of the same Work, ordered after the
    // legacy row — the predecessor a follow-on role must keep binding.
    let newer_aid = format!("{}/later", invocation.id.0);
    let newer_seq = store
        .transact(|tx| {
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertHandoff {
                handoff: ArtifactHandoff {
                    artifact_id: newer_aid.clone(),
                    invocation_id: invocation.id.clone(),
                    request_id: invocation.request_id.clone(),
                    work_id: w.clone(),
                    execution_id: e.clone(),
                    base: base.clone(),
                    produced: Some("cd".repeat(20)),
                    manifest_digest: Some("ef".repeat(32)),
                    state: HandoffState::Acknowledged,
                    invalid_reason: None,
                    attempt: 0,
                    verification_placement: Some(VerificationPlacement {
                        target: workloop_core::placement::PlacementTarget::Local,
                        executor: "local".into(),
                    }),
                    recorded_seq: seq,
                },
                expected_seq: 0,
            })?;
            Ok(seq)
        })
        .unwrap();
    assert!(newer_seq > legacy_seq);

    let mut s = seed(&invocation, &w, &base);
    s.verification_argv = vec![vec!["true".into()]];
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();

    let rebound = row(&store, &aid).unwrap();
    assert!(
        rebound.verification_placement.is_some(),
        "the legacy row is bound by the pass"
    );
    assert_eq!(
        rebound.recorded_seq, legacy_seq,
        "backfilling the pin never re-orders the older artifact"
    );
    assert!(
        row(&store, &newer_aid).unwrap().recorded_seq > rebound.recorded_seq,
        "the newer produced artifact stays the Work's predecessor"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// One artifact whose legacy row disagrees with its recorded
/// remote-pending markers must not starve every later seed: the pass
/// drives the remaining artifacts, then surfaces the permanent conflict
/// as a fault (#506 follow-up review).
#[test]
fn a_placement_conflict_does_not_starve_later_handoffs() {
    let root = tmp_root("placement-conflict-isolation");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit_with_verification(&store, "h-conflict-isolation", vec![vec![]], vec![]);
    let ws_root = root.join("ws");
    std::fs::create_dir_all(&ws_root).unwrap();
    let ws_dir = ws_root.join(format!("ws-{}", w.0));
    let (base, produced) = git_workspace(&ws_dir, &w);
    let layout = HandoffLayout {
        repository: bare_repo(&root),
        workspace_root: ws_root.clone(),
        out_root: root.join("out"),
        state_root: None,
        verification: None,
        verification_placement: workloop_core::placement::PlacementTarget::Remote,
        remote_verification_executor: Some("edge-1".into()),
        remote_verify: None,
    };
    let sup = Supervisor::new(PosixProcessControl, ws_root.clone(), vec![], config())
        .with_handoff(layout);

    let mut invocation = done_invocation(&e, "inv-conflict-isolation");
    invocation.required_artifacts.push(RequiredArtifact {
        kind: "patch2".into(),
        path: "artifact.json".into(),
        expected_digest: None,
    });
    insert_invocation(&store, &invocation);

    let conflicting_aid = format!("{}/patch", invocation.id.0);
    let later_aid = format!("{}/patch2", invocation.id.0);
    store
        .transact(|tx| {
            // A pre-pin row already carrying a marker for a *different*
            // executor: reinterpreting it under edge-1 is refused.
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertHandoff {
                handoff: ArtifactHandoff {
                    artifact_id: conflicting_aid.clone(),
                    invocation_id: invocation.id.clone(),
                    request_id: invocation.request_id.clone(),
                    work_id: w.clone(),
                    execution_id: e.clone(),
                    base: base.clone(),
                    produced: Some(produced.clone()),
                    manifest_digest: Some("ab".repeat(32)),
                    state: HandoffState::Acknowledged,
                    invalid_reason: None,
                    attempt: 0,
                    verification_placement: None,
                    recorded_seq: seq,
                },
                expected_seq: 0,
            })?;
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::InsertVerificationResult {
                result: VerificationResult {
                    id: "vr-legacy".into(),
                    artifact_id: conflicting_aid.clone(),
                    requirement: "verification_argv[0]".into(),
                    argv: vec![String::new()],
                    produced: produced.clone(),
                    environment_digest: handoff::placement_bound_marker("edge-2"),
                    result: VerificationOutcome::Inconclusive,
                    output: "deferred to edge-2".into(),
                    recorded_seq: seq,
                },
            })?;
            // A second, healthy pre-pin artifact in the same pass.
            let seq = tx.alloc_seq()?;
            tx.apply(&Effect::UpsertHandoff {
                handoff: ArtifactHandoff {
                    artifact_id: later_aid.clone(),
                    invocation_id: invocation.id.clone(),
                    request_id: invocation.request_id.clone(),
                    work_id: w.clone(),
                    execution_id: e.clone(),
                    base: base.clone(),
                    produced: None,
                    manifest_digest: None,
                    state: HandoffState::Acknowledged,
                    invalid_reason: None,
                    attempt: 0,
                    verification_placement: None,
                    recorded_seq: seq,
                },
                expected_seq: 0,
            })?;
            Ok(())
        })
        .unwrap();

    let err = sup
        .drive_handoffs_scoped(&store, None, &mut || NOW, None)
        .expect_err("the permanent conflict still surfaces");
    match err {
        ExecError::Fault(detail) => assert!(
            detail.contains("verification placement changed"),
            "{detail}"
        ),
        other => panic!("unexpected error: {other}"),
    }

    // The later seed was driven in the same pass: its pre-pin row is
    // bound without waiting for the conflicting artifact to heal.
    let later = row(&store, &later_aid).unwrap();
    assert_eq!(
        later.verification_placement,
        Some(VerificationPlacement {
            target: workloop_core::placement::PlacementTarget::Remote,
            executor: "edge-1".into(),
        })
    );
    let conflicting = row(&store, &conflicting_aid).unwrap();
    assert!(
        conflicting.verification_placement.is_none(),
        "the conflicting row is never reinterpreted"
    );
    assert_eq!(
        store
            .transact(|tx| tx.verification_results(&conflicting_aid))
            .unwrap()
            .len(),
        1,
        "no evidence was rewritten under the changed placement"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// #672 Stage B2: the LOCAL contained verify path over the host's
/// real `bwrap` — `handoff::verify` with the profile's primitive
/// resolved to the real bubblewrap binary, a declared writable path
/// bound to a fresh per-command scratch, and an
/// installation-provisioned dependency mount bound read-only. The
/// command runs for real inside the sandbox: it writes under the
/// declared area, reads the dep mount, and cannot touch the tracked
/// tree. Linux-only; skips where `bwrap` is absent.
#[test]
#[cfg(target_os = "linux")]
fn contained_verification_runs_declared_mounts_under_the_real_bwrap() {
    let bwrap = Path::new("/usr/bin/bwrap");
    if !bwrap.is_file() {
        eprintln!("no /usr/bin/bwrap on this host — real-containment local verify skipped");
        return;
    }
    let root = tmp_root("verify-real-bwrap");
    let store = SqliteStore::in_memory(1).unwrap();
    let (w, e) = admit(&store, "h-realbwrap");
    let (mut layout, ws_dir) = layout(&root, &w);
    // The produced tree carries the dep key file and tracked source —
    // the mount resolution reads this tree as authority.
    std::fs::create_dir_all(&ws_dir).unwrap();
    git(&ws_dir, &["init", "-b", "main"]);
    git(&ws_dir, &["config", "user.email", "t@t"]);
    git(&ws_dir, &["config", "user.name", "t"]);
    std::fs::write(ws_dir.join("seed.txt"), "base").unwrap();
    git(&ws_dir, &["add", "."]);
    git(&ws_dir, &["commit", "-m", "base"]);
    let base = git(&ws_dir, &["rev-parse", "HEAD"]);
    git(&ws_dir, &["checkout", "-b", &format!("work/{}", w.0)]);
    let dep_key: &[u8] = b"dep-lock-v1\n";
    std::fs::write(ws_dir.join("dep.key"), dep_key).unwrap();
    std::fs::create_dir_all(ws_dir.join("src")).unwrap();
    std::fs::write(ws_dir.join("src/tracked.txt"), b"tracked\n").unwrap();
    std::fs::write(ws_dir.join("artifact.json"), "{\"ok\":true}").unwrap();
    git(&ws_dir, &["add", "."]);
    git(&ws_dir, &["commit", "-m", "produced"]);
    let produced = git(&ws_dir, &["rev-parse", "HEAD"]);
    let _ = produced;

    let invocation = done_invocation(&e, "inv-realbwrap");
    insert_invocation(&store, &invocation);
    let aid = artifact_id(&invocation);
    let s = seed(&invocation, &w, &base);
    handoff::drive(&store, &layout, &aid, &s, 3, &Ok(None), &mut || 0).unwrap();
    let scratch = root.join("scratch");
    std::fs::create_dir_all(&scratch).unwrap();

    // The provisioned dependency subtree, keyed like production
    // provisioning: <source_root>/<sha256("verify-dep-key", key)>/<tree_path>.
    let prov = root.join("prov");
    let key_sha = workloop_core::domain::sha256_hex("verify-dep-key", dep_key);
    std::fs::create_dir_all(prov.join(&key_sha).join("deps")).unwrap();
    std::fs::write(
        prov.join(&key_sha).join("deps/marker.txt"),
        b"dep-present\n",
    )
    .unwrap();

    layout.verification = Some(workloop_exec::handoff::VerificationSandbox {
        port: std::sync::Arc::new(PosixProcessControl),
        profile: contained_profile(bwrap),
        toolchain: None,
        caches: vec![],
        egress_allowlist: vec![],
        model_api_hosts: vec![],
        egress_dir: root.join("egress"),
        // No egress hosts are declared — the relay is never spawned.
        relay_exe: bwrap.to_path_buf(),
        dependency_mounts: vec![workloop_core::domain::DependencyMountDecl {
            tree_path: "deps".into(),
            key_file: "dep.key".into(),
            source_root: prov,
        }],
    });

    let argv = vec![
        "sh".into(),
        "-c".into(),
        "test -f deps/marker.txt \
         && echo produced-output > dist/out.txt \
         && ! touch src/evil.txt \
         && ! touch deps/evil.txt \
         && echo verify-ok"
            .into(),
    ];
    let res = handoff::verify(
        &store,
        &layout,
        &aid,
        "verification_argv[0]",
        &argv,
        &scratch,
        &[],
        &["dist".into()],
        &Ok(None),
        &mut || 0,
    )
    .unwrap();
    assert_eq!(
        res.result,
        VerificationOutcome::Pass,
        "the declared command did not pass under real bwrap: {}",
        res.output
    );
    // The writable landing spot is the per-command scratch, never the
    // worktree: the command's real output sits under supervisor
    // custody at `verify-scratch-<tag>/tree/dist/`, while the
    // worktree's materialized mountpoint stays empty.
    let tag = format!("{}-verification_argv-0-", aid.replace('/', "-"));
    let worktree = scratch.join(format!("verify-{tag}"));
    let scratch_out = scratch.join(format!("verify-scratch-{tag}"));
    assert!(
        !worktree.join("dist/out.txt").exists(),
        "a command's writable output must not persist into the host worktree"
    );
    assert_eq!(
        std::fs::read_to_string(scratch_out.join("tree/dist/out.txt"))
            .unwrap()
            .trim(),
        "produced-output",
        "the command's declared-area output lands in the per-command scratch"
    );
    let _ = std::fs::remove_dir_all(&root);
}
